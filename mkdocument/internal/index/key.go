package index

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/big"
	"strconv"
	"strings"
	"unicode/utf8"
	"unsafe"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/collation"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type IndexKey struct{ Bytes []byte }

func Compare(a, b IndexKey) int           { return bytes.Compare(a.Bytes, b.Bytes) }
func (k IndexKey) Compare(b IndexKey) int { return Compare(k, b) }

func EncodeKey(values []core.Value) (IndexKey, error) { return EncodeTuple(values, nil) }
func EncodeTuple(values []core.Value, dirs []SortDir) (IndexKey, error) {
	return EncodeTupleCollation(values, dirs, collation.SimpleCollation())
}

func direction(dirs []SortDir, i int) SortDir {
	if len(dirs) == 0 {
		return Asc
	}
	return dirs[i]
}

func EncodeTupleCollation(values []core.Value, dirs []SortDir, c collation.Collation) (IndexKey, error) {
	if err := core.ValidateCompoundIndexFields(len(values)); err != nil {
		return IndexKey{}, err
	}
	if len(dirs) != 0 && len(dirs) != len(values) {
		return IndexKey{}, core.Newf(core.KindValidation, "index direction count mismatch")
	}
	if err := c.Validate(); err != nil {
		return IndexKey{}, err
	}
	e := keyEncoder{collation: c, b: make([]byte, 0, 64)}
	for i, v := range values {
		start := len(e.b)
		if err := e.value(v, 0); err != nil {
			return IndexKey{}, err
		}
		e.b = append(e.b, 0)
		switch direction(dirs, i) {
		case Asc:
		case Desc:
			invert(e.b[start:])
		default:
			return IndexKey{}, core.Newf(core.KindValidation, "invalid index direction")
		}
		if err := core.ValidateIndexKeySize(len(e.b)); err != nil {
			return IndexKey{}, err
		}
	}
	return IndexKey{e.b}, nil
}

type keyEncoder struct {
	b         []byte
	collation collation.Collation
}

func invert(b []byte) {
	for i := range b {
		b[i] = ^b[i]
	}
}

// Variable-length strings escape 00 as 00 ff and end with 00 00.
// Compound values are recursively self-delimiting even before the tuple separator.
func (e *keyEncoder) text(s []byte) error {
	if err := core.ValidateIndexKeySize(len(e.b) + len(s) + 2); err != nil {
		return err
	}
	for _, b := range s {
		e.b = append(e.b, b)
		if b == 0 {
			e.b = append(e.b, 0xff)
		}
	}
	e.b = append(e.b, 0, 0)
	return core.ValidateIndexKeySize(len(e.b))
}

func (e *keyEncoder) value(v core.Value, depth int) error {
	if err := core.ValidateBSONNestingDepth(depth); err != nil {
		return err
	}
	if err := core.ValidateIndexKeySize(len(e.b) + 1); err != nil {
		return err
	}
	order := v.TypeOrder()
	if order > 12 {
		return core.Newf(core.KindValidation, "unsupported index value %d", v.Kind)
	}
	tag := byte(order + 1)
	if v.Kind == core.KindMaxKey {
		tag = 255
	}
	e.b = append(e.b, tag)
	switch v.Kind {
	case core.KindInt32, core.KindInt64, core.KindDouble, core.KindDecimal128:
		e.number(v)
	case core.KindString:
		if len(v.Str) > core.MaxDocumentBytes || !utf8.ValidString(v.Str) {
			return core.Newf(core.KindValidation, "invalid index string")
		}
		if e.collation.IsSimple() && len(v.Str) > core.MaxIndexKeyBytes {
			return core.ValidateIndexKeySize(len(v.Str))
		}
		return e.text(e.collation.SortKey(v.Str))
	case core.KindDocument:
		for _, f := range v.Doc {
			if !utf8.ValidString(f.Key) {
				return core.Newf(core.KindValidation, "invalid index field name")
			}
			if err := core.ValidateFieldName(f.Key); err != nil {
				return err
			}
			e.b = append(e.b, 1)
			if err := e.text([]byte(f.Key)); err != nil {
				return err
			}
			if err := e.value(f.Value, depth+1); err != nil {
				return err
			}
		}
		e.b = append(e.b, 0)
	case core.KindArray:
		for _, child := range v.Array {
			if err := e.value(child, depth+1); err != nil {
				return err
			}
		}
		e.b = append(e.b, 0)
	case core.KindBinary:
		if len(v.Bytes) > core.MaxIndexKeyBytes {
			return core.ValidateIndexKeySize(len(v.Bytes))
		}
		e.b = binary.BigEndian.AppendUint16(e.b, uint16(len(v.Bytes)))
		e.b = append(e.b, v.Subtype)
		e.b = append(e.b, v.Bytes...)
	case core.KindObjectIDValue:
		e.b = append(e.b, v.OID[:]...)
	case core.KindBool:
		if v.Bool {
			e.b = append(e.b, 1)
		} else {
			e.b = append(e.b, 0)
		}
	case core.KindDateTime:
		e.b = binary.BigEndian.AppendUint64(e.b, uint64(v.TimeMs)^1<<63)
	case core.KindTimestamp:
		e.b = binary.BigEndian.AppendUint64(e.b, v.Timestamp)
	case core.KindRegex:
		if err := e.text([]byte(v.Regex)); err != nil {
			return err
		}
		return e.text([]byte(v.RegexOptions))
	}
	return core.ValidateIndexKeySize(len(e.b))
}

// Numbers share a decimal scientific representation regardless of BSON type.
// Finite nonzero magnitudes store the biased exponent, significant digits
// and a terminator. For doubles, a denominator of 2^k is converted to 10^k
// by multiplying by 5^k. Complementing negative magnitudes reverses order.
func (e *keyEncoder) number(v core.Value) {
	var coefficient *big.Int
	var exponent int
	var negative bool
	if v.Kind == core.KindDecimal128 {
		var finite bool
		negative, coefficient, exponent, finite = core.Decimal128Components(v.Decimal)
		if !finite {
			class := byte(0)
			if v.Decimal.IsInf() {
				class = 5
				if v.Decimal[15]&0x80 != 0 {
					class = 1
				}
			}
			e.b = append(e.b, class)
			return
		}
	} else {
		r, finite := core.NumericRat(v)
		if !finite {
			class := byte(0)
			if math.IsInf(v.Double, -1) {
				class = 1
			}
			if math.IsInf(v.Double, 1) {
				class = 5
			}
			e.b = append(e.b, class)
			return
		}
		negative = r.Sign() < 0
		coefficient = new(big.Int).Abs(r.Num())
		k := r.Denom().BitLen() - 1
		if k > 0 {
			coefficient.Mul(coefficient, new(big.Int).Exp(big.NewInt(5), big.NewInt(int64(k)), nil))
			exponent = -k
		}
	}
	if coefficient.Sign() == 0 {
		e.b = append(e.b, 3)
		return
	}
	digits := coefficient.String()
	exponent += len(digits) - 1
	digits = strings.TrimRight(digits, "0")
	class := byte(4)
	if negative {
		class = 2
	}
	e.b = append(e.b, class)
	start := len(e.b)
	e.b = binary.BigEndian.AppendUint16(e.b, uint16(exponent+32768))
	e.b = append(e.b, digits...)
	e.b = append(e.b, 0)
	if negative {
		invert(e.b[start:])
	}
}

func invalidKey() error { return core.Newf(core.KindCorrupt, "invalid encoded index key") }

type keyReader struct {
	b    []byte
	mask byte
}

func (r *keyReader) read(n int) ([]byte, error) {
	if len(r.b) < n {
		return nil, invalidKey()
	}
	raw := r.b[:n]
	r.b = r.b[n:]
	if r.mask == 0 {
		return raw, nil
	}
	out := make([]byte, n)
	for i, b := range raw {
		out[i] = b ^ r.mask
	}
	return out, nil
}
func (r *keyReader) byte() (byte, error) {
	if len(r.b) == 0 {
		return 0, invalidKey()
	}
	b := r.b[0] ^ r.mask
	r.b = r.b[1:]
	return b, nil
}
func (r *keyReader) text() (string, error) {
	var out []byte
	for {
		b, err := r.byte()
		if err != nil {
			return "", err
		}
		if b == 0 {
			suffix, err := r.byte()
			if err != nil {
				return "", err
			}
			if suffix == 0 {
				return string(out), nil
			}
			if suffix != 255 {
				return "", invalidKey()
			}
		}
		out = append(out, b)
	}
}

func (r *keyReader) value(depth int) (core.Value, error) {
	if depth > core.MaxBSONNestingDepth {
		return core.Value{}, invalidKey()
	}
	tag, err := r.byte()
	if err != nil {
		return core.Value{}, err
	}
	var v core.Value
	switch tag {
	case 1:
		v.Kind = core.KindMinKey
	case 2:
		v.Kind = core.KindNull
	case 3:
		return r.number()
	case 4:
		v.Kind = core.KindString
		v.Str, err = r.text()
	case 5:
		v.Kind = core.KindDocument
		for {
			marker, e := r.byte()
			if e != nil {
				return v, e
			}
			if marker == 0 {
				break
			}
			if marker != 1 {
				return v, invalidKey()
			}
			key, e := r.text()
			if e != nil {
				return v, e
			}
			value, e := r.value(depth + 1)
			if e != nil {
				return v, e
			}
			v.Doc = append(v.Doc, core.Field{Key: key, Value: value})
		}
	case 6:
		v.Kind = core.KindArray
		for {
			if len(r.b) == 0 {
				return v, invalidKey()
			}
			if r.b[0] == r.mask {
				r.b = r.b[1:]
				break
			}
			elem, e := r.value(depth + 1)
			if e != nil {
				return v, e
			}
			v.Array = append(v.Array, elem)
		}
	case 7:
		v.Kind = core.KindBinary
		prefix, e := r.read(3)
		if e != nil {
			return v, e
		}
		v.Subtype = prefix[2]
		b, e := r.read(int(binary.BigEndian.Uint16(prefix)))
		if e != nil {
			return v, e
		}
		v.Bytes = bytes.Clone(b)
	case 8:
		v.Kind = core.KindObjectIDValue
		b, e := r.read(12)
		if e != nil {
			return v, e
		}
		copy(v.OID[:], b)
	case 9:
		v.Kind = core.KindBool
		b, e := r.byte()
		if e != nil || b > 1 {
			return v, invalidKey()
		}
		v.Bool = b == 1
	case 10, 11:
		b, e := r.read(8)
		if e != nil {
			return v, e
		}
		n := binary.BigEndian.Uint64(b)
		if tag == 10 {
			v.Kind = core.KindDateTime
			v.TimeMs = int64(n ^ 1<<63)
		} else {
			v.Kind = core.KindTimestamp
			v.Timestamp = n
		}
	case 12:
		v.Kind = core.KindRegex
		v.Regex, err = r.text()
		if err == nil {
			v.RegexOptions, err = r.text()
		}
	case 255:
		v.Kind = core.KindMaxKey
	default:
		return v, invalidKey()
	}
	return v, err
}

func (r *keyReader) number() (core.Value, error) {
	class, err := r.byte()
	if err != nil {
		return core.Value{}, err
	}
	switch class {
	case 0:
		return core.Value{Kind: core.KindDouble, Double: math.NaN()}, nil
	case 1:
		return core.Value{Kind: core.KindDouble, Double: math.Inf(-1)}, nil
	case 3:
		return core.Value{Kind: core.KindInt64}, nil
	case 5:
		return core.Value{Kind: core.KindDouble, Double: math.Inf(1)}, nil
	case 2, 4:
	default:
		return core.Value{}, invalidKey()
	}
	if class == 2 {
		r.mask ^= 255
		defer func() { r.mask ^= 255 }()
	}
	exp, err := r.read(2)
	if err != nil {
		return core.Value{}, err
	}
	var digits []byte
	for {
		b, e := r.byte()
		if e != nil {
			return core.Value{}, e
		}
		if b == 0 {
			break
		}
		if b < '0' || b > '9' {
			return core.Value{}, invalidKey()
		}
		digits = append(digits, b)
	}
	if len(digits) == 0 || digits[0] == '0' || digits[len(digits)-1] == '0' {
		return core.Value{}, invalidKey()
	}
	exponent := int(binary.BigEndian.Uint16(exp)) - 32768
	if exponent < -6176 || exponent > 6145 {
		return core.Value{}, invalidKey()
	}
	sign := ""
	if class == 2 {
		sign = "-"
	}
	decimal := sign + string(digits) + "e" + strconv.Itoa(exponent-len(digits)+1)
	var v core.Value
	if n, e := strconv.ParseInt(sign+string(digits), 10, 64); e == nil && exponent == len(digits)-1 {
		v = core.Value{Kind: core.KindInt64, Int64: n}
	} else if len(digits) <= 34 {
		n, e := core.ParseDecimal128(decimal)
		if e != nil {
			return v, invalidKey()
		}
		v = core.Value{Kind: core.KindDecimal128, Decimal: n}
	} else if len(digits) == 35 {
		// Raw BSON can carry coefficients occupying all 113 bits, including
		// coefficients outside the range accepted by the decimal string parser.
		coefficient, _ := new(big.Int).SetString(string(digits), 10)
		scale := exponent - len(digits) + 1
		if coefficient.BitLen() <= 113 && scale >= -6176 && scale <= 6111 {
			var decimal core.Decimal128
			high := new(big.Int).Rsh(new(big.Int).Set(coefficient), 64).Uint64()
			high |= uint64(scale+6176) << 49
			if class == 2 {
				high |= 1 << 63
			}
			binary.LittleEndian.PutUint64(decimal[:], coefficient.Uint64())
			binary.LittleEndian.PutUint64(decimal[8:], high)
			v = core.Value{Kind: core.KindDecimal128, Decimal: decimal}
		} else {
			n, e := strconv.ParseFloat(decimal, 64)
			if e != nil {
				return v, invalidKey()
			}
			v = core.Value{Kind: core.KindDouble, Double: n}
		}
	} else {
		n, e := strconv.ParseFloat(decimal, 64)
		if e != nil {
			return v, invalidKey()
		}
		v = core.Value{Kind: core.KindDouble, Double: n}
	}

	// Reject noncanonical or rounded numbers in malformed index keys.
	encoded := keyEncoder{}
	encoded.number(v)
	expected := binary.BigEndian.AppendUint16(nil, uint16(exponent+32768))
	expected = append(expected, digits...)
	expected = append(expected, 0)
	if class == 2 {
		invert(expected)
	}
	if encoded.b[0] != class || !bytes.Equal(encoded.b[1:], expected) {
		return core.Value{}, invalidKey()
	}
	return v, nil
}

// Decode reconstructs comparison-equivalent values. A numeric value's input
// BSON type is normalized. Non-simple collation returns string sort-key bytes.
func (k IndexKey) Decode(dirs []SortDir) ([]core.Value, error) {
	if len(k.Bytes) == 0 || len(k.Bytes) > core.MaxIndexKeyBytes {
		return nil, invalidKey()
	}
	r := keyReader{b: k.Bytes}
	var out []core.Value
	for len(r.b) > 0 {
		i := len(out)
		if i >= core.MaxCompoundIndexFields || (len(dirs) > 0 && i >= len(dirs)) {
			return nil, invalidKey()
		}
		if err := r.setDirection(direction(dirs, i)); err != nil {
			return nil, err
		}
		v, err := r.value(0)
		if err != nil {
			return nil, err
		}
		if b, err := r.byte(); err != nil || b != 0 {
			return nil, invalidKey()
		}
		out = append(out, v)
	}
	if len(dirs) > 0 && len(out) != len(dirs) {
		return nil, invalidKey()
	}
	return out, nil
}

func (r *keyReader) setDirection(dir SortDir) error {
	switch dir {
	case Asc:
		r.mask = 0
	case Desc:
		r.mask = 255
	default:
		return invalidKey()
	}
	return nil
}

// Prefix returns the first fields as a bound without splitting an escape or
// value. Its exclusive upper bound is PrefixUpperBound(prefix).
func (k IndexKey) Prefix(fields int, dirs []SortDir) (IndexKey, error) {
	if fields < 0 || fields > core.MaxCompoundIndexFields || len(k.Bytes) > core.MaxIndexKeyBytes || (len(dirs) > 0 && fields > len(dirs)) {
		return IndexKey{}, invalidKey()
	}
	r := keyReader{b: k.Bytes}
	for i := range fields {
		if err := r.setDirection(direction(dirs, i)); err != nil {
			return IndexKey{}, err
		}
		if _, err := r.value(0); err != nil {
			return IndexKey{}, err
		}
		if b, err := r.byte(); err != nil || b != 0 {
			return IndexKey{}, invalidKey()
		}
	}
	return IndexKey{bytes.Clone(k.Bytes[:len(k.Bytes)-len(r.b)])}, nil
}

func PrefixUpperBound(prefix IndexKey) (IndexKey, bool) {
	for i := len(prefix.Bytes) - 1; i >= 0; i-- {
		if prefix.Bytes[i] != 255 {
			b := bytes.Clone(prefix.Bytes[:i+1])
			b[i]++
			return IndexKey{b}, true
		}
	}
	return IndexKey{}, false
}

// FieldSegment returns the raw encoded bytes (value plus trailing separator)
// of one field in a compound index key without decoding or allocating. It is
// used to evaluate indexed predicates directly against stored key bytes.
func FieldSegmentString(key string, field int, dirs []SortDir) ([]byte, bool) {
	if len(key) == 0 {
		return nil, false
	}
	b := unsafe.Slice(unsafe.StringData(key), len(key))
	return FieldSegment(IndexKey{Bytes: b}, field, dirs)
}

func FieldSegment(k IndexKey, field int, dirs []SortDir) ([]byte, bool) {
	if len(k.Bytes) == 0 || field < 0 {
		return nil, false
	}
	pos := 0
	for i := 0; ; i++ {
		dir := direction(dirs, i)
		if dir != Asc && dir != Desc {
			return nil, false
		}
		mask := byte(0)
		if dir == Desc {
			mask = 255
		}
		start := pos
		end, ok := skipKeyValue(k.Bytes, pos, mask, 0)
		if !ok || end >= len(k.Bytes) || k.Bytes[end] != mask {
			return nil, false
		}
		end++
		if i == field {
			return k.Bytes[start:end], true
		}
		pos = end
		if pos >= len(k.Bytes) {
			return nil, false
		}
		if len(dirs) > 0 && i+1 >= len(dirs) {
			return nil, false
		}
	}
}

func skipKeyValue(b []byte, pos int, mask byte, depth int) (int, bool) {
	if depth > core.MaxBSONNestingDepth {
		return 0, false
	}
	read := func() (byte, bool) {
		if pos >= len(b) {
			return 0, false
		}
		v := b[pos] ^ mask
		pos++
		return v, true
	}
	need := func(n int) bool {
		if n < 0 || pos+n > len(b) {
			return false
		}
		pos += n
		return true
	}
	var skipText func() bool
	skipText = func() bool {
		for {
			c, ok := read()
			if !ok {
				return false
			}
			if c == 0 {
				suffix, ok := read()
				if !ok {
					return false
				}
				if suffix == 0 {
					return true
				}
				if suffix != 255 {
					return false
				}
			}
		}
	}
	tag, ok := read()
	if !ok {
		return 0, false
	}
	switch tag {
	case 1, 2, 255: // MinKey, Null, MaxKey
		return pos, true
	case 3: // number
		class, ok := read()
		if !ok {
			return 0, false
		}
		switch class {
		case 0, 1, 3, 5:
			return pos, true
		case 2, 4:
			m := mask
			if class == 2 {
				m ^= 255
			}
			if pos+2 > len(b) {
				return 0, false
			}
			pos += 2
			for {
				if pos >= len(b) {
					return 0, false
				}
				d := b[pos] ^ m
				pos++
				if d == 0 {
					break
				}
				if d < '0' || d > '9' {
					return 0, false
				}
			}
			return pos, true
		default:
			return 0, false
		}
	case 4: // string
		if !skipText() {
			return 0, false
		}
		return pos, true
	case 5: // document
		for {
			marker, ok := read()
			if !ok {
				return 0, false
			}
			if marker == 0 {
				return pos, true
			}
			if marker != 1 {
				return 0, false
			}
			if !skipText() {
				return 0, false
			}
			next, ok := skipKeyValue(b, pos, mask, depth+1)
			if !ok {
				return 0, false
			}
			pos = next
		}
	case 6: // array
		for {
			if pos >= len(b) {
				return 0, false
			}
			if b[pos] == mask {
				pos++
				return pos, true
			}
			next, ok := skipKeyValue(b, pos, mask, depth+1)
			if !ok {
				return 0, false
			}
			pos = next
		}
	case 7: // binary
		if pos+3 > len(b) {
			return 0, false
		}
		n := int(binary.BigEndian.Uint16(b[pos : pos+2]))
		if !need(3 + n) {
			return 0, false
		}
		return pos, true
	case 8: // object id
		if !need(12) {
			return 0, false
		}
		return pos, true
	case 9: // bool
		if !need(1) {
			return 0, false
		}
		return pos, true
	case 10, 11: // date, timestamp
		if !need(8) {
			return 0, false
		}
		return pos, true
	case 12: // regex
		if !skipText() || !skipText() {
			return 0, false
		}
		return pos, true
	default:
		return 0, false
	}
}
