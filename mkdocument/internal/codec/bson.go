package codec

import (
	"encoding/binary"
	"math"
	"strconv"
	"unicode/utf8"
	"unsafe"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Hand-rolled BSON codec (task M2-01).
//
// Design notes:
//   - Only the public EncodeBSON/DecodeBSON are zero-copy-free: decoded strings
//     and binary payloads are copied into owned memory so pooled wire buffers can
//     be reused safely.
//   - Untrusted input checks the document length cap BEFORE allocating, verifies
//     every length/key/UTF-8/NUL terminator, rejects trailing garbage, and caps
//     nesting depth at core.MaxBSONNestingDepth.
//   - Element types cover the full BSON 1.1 set used by mkdocument: double, string,
//     document, array, binary (incl. old subtype 2), ObjectID, bool, datetime,
//     null, regex, int32, timestamp, int64, decimal128, min/max key. Deprecated
//     undefined/DBPointer/symbol/code types are rejected with a clear error.
//   - MinKey is type 0xFF and MaxKey is 0x7F per the BSON specification.

// MaxBSONBytes is the BSON spec document cap (16 MiB); the engine may enforce a
// lower per-collection cap from core.Config/CollectionOptions.
const MaxBSONBytes = 16 * 1024 * 1024

const (
	bsonDouble        byte = 0x01
	bsonString        byte = 0x02
	bsonDocument      byte = 0x03
	bsonArray         byte = 0x04
	bsonBinary        byte = 0x05
	bsonUndefined     byte = 0x06
	bsonObjectID      byte = 0x07
	bsonBool          byte = 0x08
	bsonDateTime      byte = 0x09
	bsonNull          byte = 0x0A
	bsonRegex         byte = 0x0B
	bsonDBPointer     byte = 0x0C
	bsonCode          byte = 0x0D
	bsonSymbol        byte = 0x0E
	bsonCodeWithScope byte = 0x0F
	bsonInt32         byte = 0x10
	bsonTimestamp     byte = 0x11
	bsonInt64         byte = 0x12
	bsonDecimal128    byte = 0x13
	bsonMaxKey        byte = 0x7F
	bsonMinKey        byte = 0xFF
)

func bsonTypeFor(kind core.ValueKind) (byte, bool) {
	switch kind {
	case core.KindDouble:
		return bsonDouble, true
	case core.KindString:
		return bsonString, true
	case core.KindDocument:
		return bsonDocument, true
	case core.KindArray:
		return bsonArray, true
	case core.KindBinary:
		return bsonBinary, true
	case core.KindObjectIDValue:
		return bsonObjectID, true
	case core.KindBool:
		return bsonBool, true
	case core.KindDateTime:
		return bsonDateTime, true
	case core.KindNull:
		return bsonNull, true
	case core.KindRegex:
		return bsonRegex, true
	case core.KindInt32:
		return bsonInt32, true
	case core.KindTimestamp:
		return bsonTimestamp, true
	case core.KindInt64:
		return bsonInt64, true
	case core.KindDecimal128:
		return bsonDecimal128, true
	case core.KindMaxKey:
		return bsonMaxKey, true
	case core.KindMinKey:
		return bsonMinKey, true
	default:
		return 0, false
	}
}

type bsonEncoder struct {
	buf       []byte
	max       int
	countOnly bool
	count     int
}

func (e *bsonEncoder) grow(n int) error {
	if n < 0 {
		return core.Newf(core.KindValidation, "negative BSON allocation %d", n)
	}
	if e.max > 0 && n > e.max-e.len() {
		return core.Newf(core.KindValidation, "BSON document size exceeds limit %d", e.max)
	}
	return nil
}

func (e *bsonEncoder) len() int {
	if e.countOnly {
		return e.count
	}
	return len(e.buf)
}

func (e *bsonEncoder) string(s string) error {
	if err := e.grow(len(s)); err != nil {
		return err
	}
	if e.countOnly {
		e.count += len(s)
	} else {
		e.buf = append(e.buf, s...)
	}
	return nil
}

func (e *bsonEncoder) byte(b byte) error {
	if err := e.grow(1); err != nil {
		return err
	}
	if e.countOnly {
		e.count += 1
		return nil
	}
	e.buf = append(e.buf, b)
	return nil
}

func (e *bsonEncoder) bytes(b []byte) error {
	if err := e.grow(len(b)); err != nil {
		return err
	}
	if e.countOnly {
		e.count += len(b)
		return nil
	}
	e.buf = append(e.buf, b...)
	return nil
}

func (e *bsonEncoder) int32(v int32) error {
	if err := e.grow(4); err != nil {
		return err
	}
	if e.countOnly {
		e.count += 4
		return nil
	}
	var tmp [4]byte
	binary.LittleEndian.PutUint32(tmp[:], uint32(v))
	e.buf = append(e.buf, tmp[:]...)
	return nil
}

func (e *bsonEncoder) int64(v int64) error {
	if err := e.grow(8); err != nil {
		return err
	}
	if e.countOnly {
		e.count += 8
		return nil
	}
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], uint64(v))
	e.buf = append(e.buf, tmp[:]...)
	return nil
}

func (e *bsonEncoder) uint64(v uint64) error {
	if err := e.grow(8); err != nil {
		return err
	}
	if e.countOnly {
		e.count += 8
		return nil
	}
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], v)
	e.buf = append(e.buf, tmp[:]...)
	return nil
}

func (e *bsonEncoder) uint32(v uint32) error {
	if err := e.grow(4); err != nil {
		return err
	}
	if e.countOnly {
		e.count += 4
		return nil
	}
	var tmp [4]byte
	binary.LittleEndian.PutUint32(tmp[:], v)
	e.buf = append(e.buf, tmp[:]...)
	return nil
}

func (e *bsonEncoder) cstring(s string) error {
	if !utf8.ValidString(s) {
		return core.Newf(core.KindValidation, "BSON cstring is not valid UTF-8")
	}
	for i := 0; i < len(s); i++ {
		if s[i] == 0 {
			return core.Newf(core.KindValidation, "BSON cstring contains NUL byte")
		}
	}
	if err := e.string(s); err != nil {
		return err
	}
	return e.byte(0)
}

func (e *bsonEncoder) document(doc core.Document, depth int) error {
	if err := core.ValidateBSONNestingDepth(depth); err != nil {
		return err
	}
	if len(doc) > 0 {
		// Each element takes at least type(1)+key(1)+size/terminator; cheap
		// lower-bound check without allocating.
		if err := e.grow(len(doc) * 2); err != nil {
			return err
		}
	}
	sizePos := e.len()
	if err := e.int32(0); err != nil { // placeholder for document size
		return err
	}
	for _, f := range doc {
		if err := core.ValidateFieldName(f.Key); err != nil {
			return err
		}
		if !utf8.ValidString(f.Key) {
			return core.Newf(core.KindValidation, "BSON field name is not valid UTF-8")
		}
		typ, ok := bsonTypeFor(f.Value.Kind)
		if !ok {
			return core.Newf(core.KindValidation, "cannot encode value kind %d (%s) as BSON", f.Value.Kind, f.Value.TypeName())
		}
		if err := e.byte(typ); err != nil {
			return err
		}
		if err := e.cstring(f.Key); err != nil {
			return err
		}
		if err := e.value(f.Value, depth); err != nil {
			return err
		}
	}
	if err := e.byte(0); err != nil { // document terminator
		return err
	}
	size := e.len() - sizePos
	if size > math.MaxInt32 {
		return core.Newf(core.KindValidation, "BSON document too large: %d bytes", size)
	}
	if e.max > 0 && size > e.max {
		return core.Newf(core.KindValidation, "BSON document size %d exceeds limit %d", size, e.max)
	}
	if !e.countOnly {
		binary.LittleEndian.PutUint32(e.buf[sizePos:sizePos+4], uint32(size))
	}
	return nil
}

func (e *bsonEncoder) value(v core.Value, depth int) error {
	switch v.Kind {
	case core.KindDouble:
		return e.uint64(math.Float64bits(v.Double))
	case core.KindString:
		if !utf8.ValidString(v.Str) {
			return core.Newf(core.KindValidation, "BSON string is not valid UTF-8")
		}
		n := len(v.Str) + 1
		if n > math.MaxInt32 {
			return core.Newf(core.KindValidation, "BSON string too long: %d bytes", len(v.Str))
		}
		if err := e.int32(int32(n)); err != nil {
			return err
		}
		if err := e.string(v.Str); err != nil {
			return err
		}
		return e.byte(0)
	case core.KindDocument:
		return e.document(v.Doc, depth+1)
	case core.KindArray:
		if err := core.ValidateArrayElements(len(v.Array)); err != nil {
			return err
		}
		if err := core.ValidateBSONNestingDepth(depth + 1); err != nil {
			return err
		}
		sizePos := e.len()
		if err := e.int32(0); err != nil {
			return err
		}
		for i, elem := range v.Array {
			typ, ok := bsonTypeFor(elem.Kind)
			if !ok {
				return core.Newf(core.KindValidation, "cannot encode array element kind %d as BSON", elem.Kind)
			}
			if err := e.byte(typ); err != nil {
				return err
			}
			var index [20]byte
			if err := e.bytes(strconv.AppendInt(index[:0], int64(i), 10)); err != nil {
				return err
			}
			if err := e.byte(0); err != nil {
				return err
			}
			if err := e.value(elem, depth+1); err != nil {
				return err
			}
		}
		if err := e.byte(0); err != nil {
			return err
		}
		size := e.len() - sizePos
		if size > math.MaxInt32 {
			return core.Newf(core.KindValidation, "BSON array too large: %d bytes", size)
		}
		if e.max > 0 && size > e.max {
			return core.Newf(core.KindValidation, "BSON array size %d exceeds limit %d", size, e.max)
		}
		if !e.countOnly {
			binary.LittleEndian.PutUint32(e.buf[sizePos:sizePos+4], uint32(size))
		}
		return nil
	case core.KindBinary:
		if v.Subtype == 2 {
			// BSON binary subtype 2 (Old Binary) carries an inner int32 length.
			if len(v.Bytes) > math.MaxInt32-4 {
				return core.Newf(core.KindValidation, "BSON binary too large: %d bytes", len(v.Bytes))
			}
			if err := e.int32(int32(len(v.Bytes) + 4)); err != nil {
				return err
			}
			if err := e.byte(v.Subtype); err != nil {
				return err
			}
			if err := e.int32(int32(len(v.Bytes))); err != nil {
				return err
			}
			return e.bytes(v.Bytes)
		}
		if len(v.Bytes) > math.MaxInt32 {
			return core.Newf(core.KindValidation, "BSON binary too large: %d bytes", len(v.Bytes))
		}
		if err := e.int32(int32(len(v.Bytes))); err != nil {
			return err
		}
		if err := e.byte(v.Subtype); err != nil {
			return err
		}
		return e.bytes(v.Bytes)
	case core.KindObjectIDValue:
		return e.bytes(v.OID[:])
	case core.KindBool:
		if v.Bool {
			return e.byte(1)
		}
		return e.byte(0)
	case core.KindDateTime:
		return e.int64(v.TimeMs)
	case core.KindNull:
		return nil
	case core.KindRegex:
		if err := e.cstring(v.Regex); err != nil {
			return err
		}
		return e.cstring(v.RegexOptions)
	case core.KindInt32:
		return e.int32(v.Int32)
	case core.KindTimestamp:
		return e.uint64(v.Timestamp)
	case core.KindInt64:
		return e.int64(v.Int64)
	case core.KindDecimal128:
		return e.bytes(v.Decimal[:])
	case core.KindMinKey, core.KindMaxKey:
		return nil
	default:
		return core.Newf(core.KindValidation, "cannot encode value kind %d as BSON", v.Kind)
	}
}

// EncodeBSON encodes a document to BSON bytes (16 MiB cap).
func EncodeBSON(doc core.Document) ([]byte, error) {
	return EncodeBSONWithLimit(doc, MaxBSONBytes)
}

// EncodeBSONWithLimit encodes a document enforcing a custom byte cap.
func EncodeBSONWithLimit(doc core.Document, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = MaxBSONBytes
	}
	if maxBytes > MaxBSONBytes {
		maxBytes = MaxBSONBytes
	}
	enc := &bsonEncoder{max: maxBytes}
	if err := enc.document(doc, 0); err != nil {
		return nil, err
	}
	out := make([]byte, len(enc.buf))
	copy(out, enc.buf)
	return out, nil
}

// CanonicalBSON returns the canonical encoding of doc.
func CanonicalBSON(doc core.Document) ([]byte, error) { return EncodeBSON(doc) }

// CanonicalizeBSON decodes and re-encodes raw BSON in canonical form.
func CanonicalizeBSON(b []byte) ([]byte, error) {
	doc, err := DecodeBSON(b)
	if err != nil {
		return nil, err
	}
	return EncodeBSON(doc)
}

// DecodeBSON decodes BSON bytes into a document (copies strings/binary).
func DecodeBSON(b []byte) (core.Document, error) {
	return DecodeBSONWithLimit(b, MaxBSONBytes)
}

// DecodeBSONWithLimit decodes BSON enforcing a custom byte cap. The declared
// length is validated BEFORE any allocation sized from it.
func DecodeBSONWithLimit(b []byte, maxBytes int) (core.Document, error) {
	if maxBytes <= 0 {
		maxBytes = MaxBSONBytes
	}
	if maxBytes > MaxBSONBytes {
		maxBytes = MaxBSONBytes
	}
	doc, _, err := decodeDocument(b, 0, maxBytes)
	if err != nil {
		return nil, err
	}
	return doc, nil
}

// DecodeBSONInto decodes b into *dst, replacing its previous contents.
func DecodeBSONInto(b []byte, dst *core.Document) error {
	if dst == nil {
		return core.Newf(core.KindValidation, "nil destination document")
	}
	doc, err := DecodeBSON(b)
	if err != nil {
		return err
	}
	*dst = doc
	return nil
}

func bsonCorrupt(format string, args ...any) error {
	return core.Newf(core.KindCorrupt, "BSON: "+format, args...)
}

func readCStringRaw(b []byte, pos int, end int) (int, int, error) {
	start := pos
	for pos < end && b[pos] != 0 {
		pos++
	}
	if pos >= end {
		return 0, 0, bsonCorrupt("unterminated cstring at offset %d", start)
	}
	if !utf8.Valid(b[start:pos]) {
		return 0, 0, bsonCorrupt("cstring at offset %d is not valid UTF-8", start)
	}
	return start, pos + 1, nil
}

func readCString(b []byte, pos int, end int) (string, int, error) {
	start := pos
	for pos < end && b[pos] != 0 {
		pos++
	}
	if pos >= end {
		return "", 0, bsonCorrupt("unterminated cstring at offset %d", start)
	}
	raw := b[start:pos]
	if !utf8.Valid(raw) {
		return "", 0, bsonCorrupt("cstring at offset %d is not valid UTF-8", start)
	}
	return string(raw), pos + 1, nil
}

// decodeDocument decodes exactly one document starting at b[0]. It returns the
// document and the number of bytes consumed (equals the document length).
func decodeDocument(b []byte, depth int, maxBytes int) (core.Document, int, error) {
	if depth > core.MaxBSONNestingDepth {
		return nil, 0, core.Newf(core.KindValidation, "BSON nesting depth exceeds limit %d", core.MaxBSONNestingDepth)
	}
	if len(b) < 5 {
		return nil, 0, bsonCorrupt("document too short: %d bytes", len(b))
	}
	declared := int32(binary.LittleEndian.Uint32(b[0:4]))
	if declared < 5 {
		return nil, 0, bsonCorrupt("invalid document length %d", declared)
	}
	if int64(declared) > int64(maxBytes) {
		return nil, 0, core.Newf(core.KindValidation, "BSON document length %d exceeds limit %d", declared, maxBytes)
	}
	if int64(declared) > int64(len(b)) {
		return nil, 0, bsonCorrupt("document length %d exceeds available bytes %d", declared, len(b))
	}
	if int(declared) != len(b) {
		return nil, 0, bsonCorrupt("trailing garbage after document: declared %d, available %d", declared, len(b))
	}
	end := int(declared) - 1
	if b[end] != 0 {
		return nil, 0, bsonCorrupt("document missing terminator byte")
	}
	pos := 4
	doc := make(core.Document, 0, 8)
	for pos < end {
		typ := b[pos]
		pos++
		if typ == 0 {
			return nil, 0, bsonCorrupt("premature terminator at offset %d", pos-1)
		}
		key, next, err := readCString(b, pos, end)
		if err != nil {
			return nil, 0, err
		}
		if err := core.ValidateFieldName(key); err != nil {
			return nil, 0, core.Wrap(core.KindCorrupt, err, "BSON invalid field name")
		}
		pos = next
		val, npos, err := decodeValue(b, pos, end, typ, depth, maxBytes)
		if err != nil {
			return nil, 0, err
		}
		pos = npos
		doc = append(doc, core.Field{Key: key, Value: val})
	}
	if pos != end {
		return nil, 0, bsonCorrupt("document element overruns terminator")
	}
	return doc, int(declared), nil
}

func decodeValue(b []byte, pos int, end int, typ byte, depth int, maxBytes int) (core.Value, int, error) {
	need := func(n int) error {
		if n < 0 || pos+n > end {
			return bsonCorrupt("element type 0x%02x truncated: need %d bytes at offset %d", typ, n, pos)
		}
		return nil
	}
	switch typ {
	case bsonDouble:
		if err := need(8); err != nil {
			return core.Value{}, 0, err
		}
		f := math.Float64frombits(binary.LittleEndian.Uint64(b[pos : pos+8]))
		return core.Value{Kind: core.KindDouble, Double: f}, pos + 8, nil
	case bsonString:
		if err := need(4); err != nil {
			return core.Value{}, 0, err
		}
		n := int32(binary.LittleEndian.Uint32(b[pos : pos+4]))
		if n < 1 {
			return core.Value{}, 0, bsonCorrupt("invalid string length %d", n)
		}
		if int64(n) > int64(maxBytes) {
			return core.Value{}, 0, core.Newf(core.KindValidation, "BSON string length %d exceeds limit", n)
		}
		if int64(pos)+4+int64(n) > int64(end) {
			return core.Value{}, 0, bsonCorrupt("string length %d exceeds remaining bytes", n)
		}
		raw := b[pos+4 : pos+4+int(n)]
		if raw[len(raw)-1] != 0 {
			return core.Value{}, 0, bsonCorrupt("string missing NUL terminator")
		}
		if !utf8.Valid(raw[:len(raw)-1]) {
			return core.Value{}, 0, bsonCorrupt("string is not valid UTF-8")
		}
		s := string(raw[:len(raw)-1]) // copies into owned string
		return core.Value{Kind: core.KindString, Str: s}, pos + 4 + int(n), nil
	case bsonDocument:
		if err := need(4); err != nil {
			return core.Value{}, 0, err
		}
		n := int32(binary.LittleEndian.Uint32(b[pos : pos+4]))
		if n < 5 {
			return core.Value{}, 0, bsonCorrupt("invalid nested document length %d", n)
		}
		if int64(n) > int64(maxBytes) {
			return core.Value{}, 0, core.Newf(core.KindValidation, "BSON nested document length %d exceeds limit", n)
		}
		if pos+int(n) > end {
			return core.Value{}, 0, bsonCorrupt("nested document length %d exceeds remaining bytes", n)
		}
		sub, _, err := decodeDocument(b[pos:pos+int(n)], depth+1, maxBytes)
		if err != nil {
			return core.Value{}, 0, err
		}
		return core.Value{Kind: core.KindDocument, Doc: sub}, pos + int(n), nil
	case bsonArray:
		if err := need(4); err != nil {
			return core.Value{}, 0, err
		}
		n := int32(binary.LittleEndian.Uint32(b[pos : pos+4]))
		if n < 5 {
			return core.Value{}, 0, bsonCorrupt("invalid array length %d", n)
		}
		if int64(n) > int64(maxBytes) {
			return core.Value{}, 0, core.Newf(core.KindValidation, "BSON array length %d exceeds limit", n)
		}
		if pos+int(n) > end {
			return core.Value{}, 0, bsonCorrupt("array length %d exceeds remaining bytes", n)
		}
		sub, _, err := decodeDocument(b[pos:pos+int(n)], depth+1, maxBytes)
		if err != nil {
			return core.Value{}, 0, err
		}
		if len(sub) > core.MaxArrayElements {
			return core.Value{}, 0, core.Newf(core.KindValidation, "BSON array elements %d exceeds limit", len(sub))
		}
		arr := make([]core.Value, len(sub))
		for i, f := range sub {
			if f.Key != strconv.Itoa(i) {
				return core.Value{}, 0, bsonCorrupt("array key %q at index %d is not canonical", f.Key, i)
			}
			arr[i] = f.Value
		}
		return core.Value{Kind: core.KindArray, Array: arr}, pos + int(n), nil
	case bsonBinary:
		if err := need(5); err != nil {
			return core.Value{}, 0, err
		}
		n := int32(binary.LittleEndian.Uint32(b[pos : pos+4]))
		if n < 0 {
			return core.Value{}, 0, bsonCorrupt("negative binary length %d", n)
		}
		if int64(n) > int64(maxBytes) {
			return core.Value{}, 0, core.Newf(core.KindValidation, "BSON binary length %d exceeds limit", n)
		}
		if int64(pos)+5+int64(n) > int64(end) {
			return core.Value{}, 0, bsonCorrupt("binary length %d exceeds remaining bytes", n)
		}
		subtype := b[pos+4]
		data := b[pos+5 : pos+5+int(n)]
		if subtype == 2 {
			if len(data) < 4 {
				return core.Value{}, 0, bsonCorrupt("old binary subtype payload too short")
			}
			inner := int32(binary.LittleEndian.Uint32(data[0:4]))
			if inner < 0 || int(inner) != len(data)-4 {
				return core.Value{}, 0, bsonCorrupt("old binary inner length %d does not match outer %d", inner, len(data)-4)
			}
			data = data[4:]
		}
		cp := append([]byte(nil), data...)
		return core.Value{Kind: core.KindBinary, Subtype: subtype, Bytes: cp}, pos + 5 + int(n), nil
	case bsonObjectID:
		if err := need(12); err != nil {
			return core.Value{}, 0, err
		}
		var oid core.ObjectID
		copy(oid[:], b[pos:pos+12])
		return core.Value{Kind: core.KindObjectIDValue, OID: oid}, pos + 12, nil
	case bsonBool:
		if err := need(1); err != nil {
			return core.Value{}, 0, err
		}
		switch b[pos] {
		case 0:
			return core.Value{Kind: core.KindBool, Bool: false}, pos + 1, nil
		case 1:
			return core.Value{Kind: core.KindBool, Bool: true}, pos + 1, nil
		default:
			return core.Value{}, 0, bsonCorrupt("invalid boolean value 0x%02x", b[pos])
		}
	case bsonDateTime:
		if err := need(8); err != nil {
			return core.Value{}, 0, err
		}
		v := int64(binary.LittleEndian.Uint64(b[pos : pos+8]))
		return core.Value{Kind: core.KindDateTime, TimeMs: v}, pos + 8, nil
	case bsonNull:
		return core.Value{Kind: core.KindNull}, pos, nil
	case bsonRegex:
		pattern, p1, err := readCString(b, pos, end)
		if err != nil {
			return core.Value{}, 0, err
		}
		opts, p2, err := readCString(b, p1, end)
		if err != nil {
			return core.Value{}, 0, err
		}
		return core.Value{Kind: core.KindRegex, Regex: pattern, RegexOptions: opts}, p2, nil
	case bsonInt32:
		if err := need(4); err != nil {
			return core.Value{}, 0, err
		}
		v := int32(binary.LittleEndian.Uint32(b[pos : pos+4]))
		return core.Value{Kind: core.KindInt32, Int32: v}, pos + 4, nil
	case bsonTimestamp:
		if err := need(8); err != nil {
			return core.Value{}, 0, err
		}
		v := binary.LittleEndian.Uint64(b[pos : pos+8])
		return core.Value{Kind: core.KindTimestamp, Timestamp: v}, pos + 8, nil
	case bsonInt64:
		if err := need(8); err != nil {
			return core.Value{}, 0, err
		}
		v := int64(binary.LittleEndian.Uint64(b[pos : pos+8]))
		return core.Value{Kind: core.KindInt64, Int64: v}, pos + 8, nil
	case bsonDecimal128:
		if err := need(16); err != nil {
			return core.Value{}, 0, err
		}
		var d core.Decimal128
		copy(d[:], b[pos:pos+16])
		return core.Value{Kind: core.KindDecimal128, Decimal: d}, pos + 16, nil
	case bsonUndefined:
		return core.Value{}, 0, core.Newf(core.KindValidation, "BSON deprecated type undefined (0x06) is not supported")
	case bsonDBPointer:
		return core.Value{}, 0, core.Newf(core.KindValidation, "BSON deprecated type DBPointer (0x0C) is not supported")
	case bsonCode, bsonSymbol, bsonCodeWithScope:
		return core.Value{}, 0, core.Newf(core.KindValidation, "BSON deprecated/unsupported type 0x%02x", typ)
	case bsonMinKey:
		return core.Value{Kind: core.KindMinKey}, pos, nil
	case bsonMaxKey:
		return core.Value{Kind: core.KindMaxKey}, pos, nil
	default:
		return core.Value{}, 0, bsonCorrupt("unknown element type 0x%02x at offset %d", typ, pos)
	}
}

// DecodeBSONField reads a top-level field without building a document slice.
// It validates the whole document and uses the same value decoder as DecodeBSON.
func DecodeBSONField(b []byte, field string) (core.Value, bool, error) {
	if len(b) < 5 || len(b) > MaxBSONBytes || int(binary.LittleEndian.Uint32(b[:4])) != len(b) || b[len(b)-1] != 0 {
		_, err := DecodeBSON(b)
		return core.Value{}, false, err
	}
	end := len(b) - 1
	var selected core.Value
	found := false
	for pos := 4; pos < end; {
		typ := b[pos]
		if typ == 0 {
			return core.Value{}, false, bsonCorrupt("premature terminator at offset %d", pos)
		}
		name, offset, err := readCString(b, pos+1, end)
		if err != nil {
			return core.Value{}, false, err
		}
		if err = core.ValidateFieldName(name); err != nil {
			return core.Value{}, false, core.Wrap(core.KindCorrupt, err, "BSON invalid field name")
		}
		value, next, err := decodeValue(b, offset, end, typ, 0, MaxBSONBytes)
		if err != nil {
			return core.Value{}, false, err
		}
		if !found && name == field {
			selected, found = value, true
		}
		pos = next
	}
	return selected, found, nil
}

// DecodeBSONProjection decodes only the listed top-level fields (plus _id when
// present), validating the document structure and skipping other values
// without copying strings or binary payloads. Callers pass nil to decode the
// full document.
func DecodeBSONProjection(b []byte, fields map[string]bool) (core.Document, error) {
	return DecodeBSONProjectionInto(b, fields, nil)
}

// DecodeBSONProjectionInto is DecodeBSONProjection reusing doc's backing array
// when non-nil. The returned document is overwritten on the next call.
func DecodeBSONProjectionInto(b []byte, fields map[string]bool, doc core.Document) (core.Document, error) {
	if len(fields) == 0 {
		return DecodeBSON(b)
	}
	if len(b) < 5 {
		return nil, bsonCorrupt("document too short: %d bytes", len(b))
	}
	declared := int32(binary.LittleEndian.Uint32(b[0:4]))
	if declared < 5 {
		return nil, bsonCorrupt("invalid document length %d", declared)
	}
	if int64(declared) > int64(MaxBSONBytes) {
		return nil, core.Newf(core.KindValidation, "BSON document length %d exceeds limit %d", declared, MaxBSONBytes)
	}
	if int64(declared) > int64(len(b)) {
		return nil, bsonCorrupt("document length %d exceeds available bytes %d", declared, len(b))
	}
	if int(declared) != len(b) {
		return nil, bsonCorrupt("trailing garbage after document: declared %d, available %d", declared, len(b))
	}
	end := int(declared) - 1
	if b[end] != 0 {
		return nil, bsonCorrupt("document missing terminator byte")
	}
	pos := 4
	if doc == nil {
		doc = make(core.Document, 0, len(fields)+1)
	} else {
		doc = doc[:0]
	}
	for pos < end {
		typ := b[pos]
		pos++
		if typ == 0 {
			return nil, bsonCorrupt("premature terminator at offset %d", pos-1)
		}
		keyStart, next, err := readCStringRaw(b, pos, end)
		if err != nil {
			return nil, err
		}
		rawKey := b[keyStart : next-1]
		var keyLookup string
		if len(rawKey) > 0 {
			keyLookup = unsafe.String(&rawKey[0], len(rawKey))
		}
		if err := core.ValidateFieldName(keyLookup); err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "BSON invalid field name")
		}
		pos = next
		if fields[keyLookup] || keyLookup == "_id" {
			val, npos, err := decodeValue(b, pos, end, typ, 0, MaxBSONBytes)
			if err != nil {
				return nil, err
			}
			pos = npos
			doc = append(doc, core.Field{Key: string(rawKey), Value: val})
		} else {
			npos, err := skipBSONValue(b, pos, end, typ, 0)
			if err != nil {
				return nil, err
			}
			pos = npos
		}
	}
	if pos != end {
		return nil, bsonCorrupt("document element overruns terminator")
	}
	return doc, nil
}

func skipBSONValue(b []byte, pos, end int, typ byte, depth int) (int, error) {
	if depth > core.MaxBSONNestingDepth {
		return 0, core.Newf(core.KindValidation, "BSON nesting depth exceeds limit %d", core.MaxBSONNestingDepth)
	}
	need := func(n int) error {
		if n < 0 || pos+n > end {
			return bsonCorrupt("element type 0x%02x truncated: need %d bytes at offset %d", typ, n, pos)
		}
		return nil
	}
	switch typ {
	case bsonDouble, bsonDateTime, bsonTimestamp, bsonInt64:
		if err := need(8); err != nil {
			return 0, err
		}
		return pos + 8, nil
	case bsonInt32:
		if err := need(4); err != nil {
			return 0, err
		}
		return pos + 4, nil
	case bsonDecimal128:
		if err := need(16); err != nil {
			return 0, err
		}
		return pos + 16, nil
	case bsonObjectID:
		if err := need(12); err != nil {
			return 0, err
		}
		return pos + 12, nil
	case bsonBool:
		if err := need(1); err != nil {
			return 0, err
		}
		if b[pos] > 1 {
			return 0, bsonCorrupt("invalid boolean value 0x%02x", b[pos])
		}
		return pos + 1, nil
	case bsonNull, bsonMinKey, bsonMaxKey:
		return pos, nil
	case bsonString:
		if err := need(4); err != nil {
			return 0, err
		}
		n := int32(binary.LittleEndian.Uint32(b[pos : pos+4]))
		if n < 1 {
			return 0, bsonCorrupt("invalid string length %d", n)
		}
		if int64(pos)+4+int64(n) > int64(end) {
			return 0, bsonCorrupt("string length %d exceeds remaining bytes", n)
		}
		raw := b[pos+4 : pos+4+int(n)]
		if raw[len(raw)-1] != 0 {
			return 0, bsonCorrupt("string missing NUL terminator")
		}
		if !utf8.Valid(raw[:len(raw)-1]) {
			return 0, bsonCorrupt("string is not valid UTF-8")
		}
		return pos + 4 + int(n), nil
	case bsonDocument, bsonArray:
		if err := need(4); err != nil {
			return 0, err
		}
		n := int32(binary.LittleEndian.Uint32(b[pos : pos+4]))
		if n < 5 {
			return 0, bsonCorrupt("invalid nested document length %d", n)
		}
		if pos+int(n) > end {
			return 0, bsonCorrupt("nested document length %d exceeds remaining bytes", n)
		}
		subEnd := pos + int(n) - 1
		if b[subEnd] != 0 {
			return 0, bsonCorrupt("nested document missing terminator byte")
		}
		subPos := pos + 4
		for subPos < subEnd {
			t := b[subPos]
			subPos++
			if t == 0 {
				return 0, bsonCorrupt("premature terminator at offset %d", subPos-1)
			}
			_, next, err := readCStringRaw(b, subPos, subEnd)
			if err != nil {
				return 0, err
			}
			next, err = skipBSONValue(b, next, subEnd, t, depth+1)
			if err != nil {
				return 0, err
			}
			subPos = next
		}
		return pos + int(n), nil
	case bsonBinary:
		if err := need(5); err != nil {
			return 0, err
		}
		n := int32(binary.LittleEndian.Uint32(b[pos : pos+4]))
		if n < 0 {
			return 0, bsonCorrupt("negative binary length %d", n)
		}
		if int64(pos)+5+int64(n) > int64(end) {
			return 0, bsonCorrupt("binary length %d exceeds remaining bytes", n)
		}
		return pos + 5 + int(n), nil
	case bsonRegex:
		_, p1, err := readCStringRaw(b, pos, end)
		if err != nil {
			return 0, err
		}
		_, p2, err := readCStringRaw(b, p1, end)
		if err != nil {
			return 0, err
		}
		return p2, nil
	case bsonUndefined, bsonDBPointer, bsonCode, bsonSymbol, bsonCodeWithScope:
		return 0, core.Newf(core.KindValidation, "BSON deprecated/unsupported type 0x%02x", typ)
	default:
		return 0, bsonCorrupt("unknown element type 0x%02x at offset %d", typ, pos)
	}
}
