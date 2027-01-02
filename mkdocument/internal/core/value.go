package core

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"strings"
)

// ValueKind enumerates BSON-compatible document value kinds.
type ValueKind uint8

const (
	KindNull ValueKind = iota
	KindBool
	KindInt32
	KindInt64
	KindDouble
	KindDecimal128
	KindString
	KindObjectIDValue
	KindDateTime
	KindBinary
	KindArray
	KindDocument
	KindRegex
	// Additional BSON 1.1 kinds (M1-01).
	KindMinKey
	KindMaxKey
	KindTimestamp
)

// Value is the canonical in-memory BSON-like value.
//
// Numeric values (Int32, Int64, Double, Decimal128) compare with exact
// cross-type arithmetic semantics in CompareBSON. Decimal holds the 16-byte
// IEEE 754-2008 decimal128 representation (see decimal.go).
type Value struct {
	Kind         ValueKind
	Bool         bool
	Int32        int32
	Int64        int64
	Double       float64
	Decimal      Decimal128
	Str          string
	OID          ObjectID
	TimeMs       int64 // milliseconds since Unix epoch (BSON DateTime)
	Timestamp    uint64
	Bytes        []byte
	Subtype      byte // BSON binary subtype (only for KindBinary)
	Array        []Value
	Doc          Document
	Regex        string
	RegexOptions string
}

// Document is an ordered list of fields (order preserved for BSON round-trip).
type Document []Field

// Field is one key/value pair of a document.
type Field struct {
	Key   string
	Value Value
}

// TypeName returns the Mongo/BSON type name for this value.
func (v Value) TypeName() string {
	switch v.Kind {
	case KindNull:
		return "null"
	case KindBool:
		return "bool"
	case KindInt32:
		return "int"
	case KindInt64:
		return "long"
	case KindDouble:
		return "double"
	case KindDecimal128:
		return "decimal"
	case KindString:
		return "string"
	case KindObjectIDValue:
		return "objectId"
	case KindDateTime:
		return "date"
	case KindBinary:
		return "binData"
	case KindArray:
		return "array"
	case KindDocument:
		return "object"
	case KindRegex:
		return "regex"
	case KindMinKey:
		return "minKey"
	case KindMaxKey:
		return "maxKey"
	case KindTimestamp:
		return "timestamp"
	default:
		return fmt.Sprintf("unknown(%d)", v.Kind)
	}
}

// TypeOrder returns the BSON comparison-order rank of a value kind:
// MinKey < Null < Numbers < String < Document < Array < Binary < ObjectID <
// Bool < Date < Timestamp < Regex < MaxKey.
func TypeOrder(k ValueKind) int {
	switch k {
	case KindMinKey:
		return 0
	case KindNull:
		return 1
	case KindInt32, KindInt64, KindDouble, KindDecimal128:
		return 2
	case KindString:
		return 3
	case KindDocument:
		return 4
	case KindArray:
		return 5
	case KindBinary:
		return 6
	case KindObjectIDValue:
		return 7
	case KindBool:
		return 8
	case KindDateTime:
		return 9
	case KindTimestamp:
		return 10
	case KindRegex:
		return 11
	case KindMaxKey:
		return 12
	default:
		return 100 + int(k)
	}
}

// TypeOrder is the method form of the BSON type-order helper.
func (v Value) TypeOrder() int { return TypeOrder(v.Kind) }

// IsNumberKind reports whether k is one of the BSON numeric kinds.
func IsNumberKind(k ValueKind) bool {
	switch k {
	case KindInt32, KindInt64, KindDouble, KindDecimal128:
		return true
	default:
		return false
	}
}

// IsNumber reports whether v is a BSON numeric value.
func (v Value) IsNumber() bool { return IsNumberKind(v.Kind) }

// CompareBSON implements the BSON total ordering:
// MinKey < Null < Numbers < String < Document < Array < Binary < ObjectId <
// Bool < Date < Timestamp < Regex < MaxKey.
//
// Numeric comparison is exact across Int32/Int64/Double/Decimal128. Per the
// chosen BSON/MongoDB semantics: -0 == 0; all NaN values compare equal and sort
// before all other numbers (including -Infinity).
func CompareBSON(a, b Value) int {
	ta, tb := TypeOrder(a.Kind), TypeOrder(b.Kind)
	if ta != tb {
		return cmpInt(ta, tb)
	}
	switch a.Kind {
	case KindMinKey, KindMaxKey, KindNull:
		return 0
	case KindBool:
		return cmpBool(a.Bool, b.Bool)
	case KindInt32, KindInt64, KindDouble, KindDecimal128:
		return compareNumericValues(a, b)
	case KindString:
		return strings.Compare(a.Str, b.Str)
	case KindDocument:
		return compareDocuments(a.Doc, b.Doc)
	case KindArray:
		return compareArrays(a.Array, b.Array)
	case KindBinary:
		return compareBinary(a, b)
	case KindObjectIDValue:
		return bytes.Compare(a.OID[:], b.OID[:])
	case KindDateTime:
		return cmpInt64(a.TimeMs, b.TimeMs)
	case KindTimestamp:
		return cmpUint64(a.Timestamp, b.Timestamp)
	case KindRegex:
		if c := strings.Compare(a.Regex, b.Regex); c != 0 {
			return c
		}
		return strings.Compare(a.RegexOptions, b.RegexOptions)
	default:
		return 0
	}
}

// EqualBSON reports whether a and b are equal under BSON comparison semantics.
func EqualBSON(a, b Value) bool { return CompareBSON(a, b) == 0 }

// Clone returns a deep copy of v. Immutable scalar fields are copied by value;
// slices and nested documents are copied recursively.
func (v Value) Clone() Value {
	out := v
	switch v.Kind {
	case KindBinary:
		if v.Bytes != nil {
			out.Bytes = append([]byte(nil), v.Bytes...)
		}
	case KindArray:
		if v.Array != nil {
			out.Array = make([]Value, len(v.Array))
			for i := range v.Array {
				out.Array[i] = v.Array[i].Clone()
			}
		}
	case KindDocument:
		if v.Doc != nil {
			out.Doc = make(Document, len(v.Doc))
			for i := range v.Doc {
				out.Doc[i] = Field{Key: v.Doc[i].Key, Value: v.Doc[i].Value.Clone()}
			}
		}
	default:
		// Still copy slices if a caller populated them on a mismatched kind.
		if v.Bytes != nil {
			out.Bytes = append([]byte(nil), v.Bytes...)
		}
		if v.Array != nil {
			out.Array = make([]Value, len(v.Array))
			for i := range v.Array {
				out.Array[i] = v.Array[i].Clone()
			}
		}
		if v.Doc != nil {
			out.Doc = make(Document, len(v.Doc))
			for i := range v.Doc {
				out.Doc[i] = Field{Key: v.Doc[i].Key, Value: v.Doc[i].Value.Clone()}
			}
		}
	}
	return out
}

// CloneValue is the function form of Value.Clone.
func CloneValue(v Value) Value { return v.Clone() }

// Clone returns a deep copy of the document.
func (d Document) Clone() Document {
	if d == nil {
		return nil
	}
	out := make(Document, len(d))
	for i := range d {
		out[i] = Field{Key: d[i].Key, Value: d[i].Value.Clone()}
	}
	return out
}

// HashValue returns a stable canonical hash for grouping and hash tables.
// Values that are EqualBSON produce the same hash (in particular 1, 1.0, 1L and
// Decimal128(1) all hash identically). The hash is process-independent.
// CanonicalKey returns a byte-string key such that two values produce the
// same key exactly when EqualBSON reports them equal. It is used by in-memory
// primary maps to avoid retaining full Value structs per document.
func CanonicalKey(v Value) string {
	var stack [128]byte
	b := appendCanonicalKey(stack[:0], v)
	return string(b)
}

func appendCanonicalKey(b []byte, v Value) []byte {
	writeUvarint := func(u uint64) {
		var tmp [binary.MaxVarintLen64]byte
		n := binary.PutUvarint(tmp[:], u)
		b = append(b, tmp[:n]...)
	}
	writeBytes := func(p []byte) {
		writeUvarint(uint64(len(p)))
		b = append(b, p...)
	}
	if IsNumberKind(v.Kind) {
		n, _ := numericOf(v)
		switch n.class {
		case numNaN:
			b = append(b, 'q')
		case numNegInf:
			b = append(b, 'm')
		case numPosInf:
			b = append(b, 'p')
		default:
			s := n.rat().RatString()
			b = append(b, 'n')
			writeUvarint(uint64(len(s)))
			b = append(b, s...)
		}
		return b
	}
	b = append(b, byte(TypeOrder(v.Kind)))
	switch v.Kind {
	case KindMinKey, KindMaxKey, KindNull:
	case KindBool:
		if v.Bool {
			b = append(b, 1)
		} else {
			b = append(b, 0)
		}
	case KindString:
		writeBytes([]byte(v.Str))
	case KindObjectIDValue:
		b = append(b, v.OID[:]...)
	case KindDateTime:
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], uint64(v.TimeMs))
		b = append(b, tmp[:]...)
	case KindTimestamp:
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], v.Timestamp)
		b = append(b, tmp[:]...)
	case KindBinary:
		b = append(b, v.Subtype)
		writeBytes(v.Bytes)
	case KindRegex:
		writeBytes([]byte(v.Regex))
		writeBytes([]byte(v.RegexOptions))
	case KindDocument:
		writeUvarint(uint64(len(v.Doc)))
		for _, f := range v.Doc {
			writeBytes([]byte(f.Key))
			b = appendCanonicalKey(b, f.Value)
		}
	case KindArray:
		writeUvarint(uint64(len(v.Array)))
		for _, e := range v.Array {
			b = appendCanonicalKey(b, e)
		}
	}
	return b
}

func HashValue(v Value) uint64 {
	h := fnv64a{state: 14695981039346656037}
	hashValueInto(&h, v)
	return h.state
}

type fnv64a struct {
	state uint64
}

func (f *fnv64a) byte(b byte) {
	f.state ^= uint64(b)
	f.state *= 1099511628211
}

func (f *fnv64a) bytes(p []byte) {
	for _, b := range p {
		f.byte(b)
	}
}

func (f *fnv64a) str(s string) {
	// Length-prefix strings so concatenated fields cannot alias.
	f.u64(uint64(len(s)))
	for i := 0; i < len(s); i++ {
		f.byte(s[i])
	}
}

func (f *fnv64a) u64(v uint64) {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], v)
	f.bytes(b[:])
}

func hashValueInto(h *fnv64a, v Value) {
	if IsNumberKind(v.Kind) {
		h.byte('N')
		hashNumericInto(h, v)
		return
	}
	h.byte(byte(TypeOrder(v.Kind)))
	switch v.Kind {
	case KindMinKey, KindMaxKey, KindNull:
		return
	case KindBool:
		if v.Bool {
			h.byte(1)
		} else {
			h.byte(0)
		}
	case KindString:
		h.str(v.Str)
	case KindDocument:
		h.u64(uint64(len(v.Doc)))
		for _, f := range v.Doc {
			h.str(f.Key)
			hashValueInto(h, f.Value)
		}
	case KindArray:
		h.u64(uint64(len(v.Array)))
		for _, e := range v.Array {
			hashValueInto(h, e)
		}
	case KindBinary:
		h.byte(v.Subtype)
		h.str(string(v.Bytes))
	case KindObjectIDValue:
		h.bytes(v.OID[:])
	case KindDateTime:
		h.u64(uint64(v.TimeMs))
	case KindTimestamp:
		h.u64(v.Timestamp)
	case KindRegex:
		h.str(v.Regex)
		h.str(v.RegexOptions)
	}
}

// --- numeric comparison/normalization helpers ---

// NumericRat returns the exact rational value of a finite numeric Value.
// It returns ok=false for non-numeric values, NaN, and infinities.
func NumericRat(v Value) (*big.Rat, bool) {
	n, ok := numericOf(v)
	if !ok || n.class != numFinite {
		return nil, false
	}
	return n.rat(), true
}

type numClass uint8

const (
	numFinite numClass = iota
	numPosInf
	numNegInf
	numNaN
)

type numeric struct {
	class numClass
	kind  ValueKind
	i64   int64
	f64   float64
	dec   Decimal128
}

func numericOf(v Value) (numeric, bool) {
	n := numeric{kind: v.Kind}
	switch v.Kind {
	case KindInt32:
		n.i64 = int64(v.Int32)
		return n, true
	case KindInt64:
		n.i64 = v.Int64
		return n, true
	case KindDouble:
		n.f64 = v.Double
		switch {
		case math.IsNaN(v.Double):
			n.class = numNaN
		case math.IsInf(v.Double, 1):
			n.class = numPosInf
		case math.IsInf(v.Double, -1):
			n.class = numNegInf
		default:
			n.class = numFinite
		}
		return n, true
	case KindDecimal128:
		d := decodeDecimal128(v.Decimal)
		switch d.class {
		case decNaN:
			n.class = numNaN
		case decInf:
			if d.neg {
				n.class = numNegInf
			} else {
				n.class = numPosInf
			}
		default:
			n.class = numFinite
		}
		n.dec = v.Decimal
		return n, true
	default:
		return numeric{}, false
	}
}

func (n numeric) rat() *big.Rat {
	switch n.kind {
	case KindInt32, KindInt64:
		return new(big.Rat).SetInt64(n.i64)
	case KindDouble:
		if n.f64 == 0 {
			// Normalize -0 to 0.
			return new(big.Rat)
		}
		r := new(big.Rat).SetFloat64(n.f64)
		if r == nil {
			return new(big.Rat)
		}
		return r
	case KindDecimal128:
		d := decodeDecimal128(n.dec)
		if d.class != decFinite || d.coef.Sign() == 0 {
			return new(big.Rat)
		}
		r := new(big.Rat).SetInt(d.coef)
		if d.exp > 0 {
			r.Mul(r, new(big.Rat).SetInt(pow10(d.exp)))
		} else if d.exp < 0 {
			r.Quo(r, new(big.Rat).SetInt(pow10(-d.exp)))
		}
		if d.neg {
			r.Neg(r)
		}
		return r
	default:
		return new(big.Rat)
	}
}

func pow10(n int) *big.Int {
	if n <= 0 {
		return big.NewInt(1)
	}
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
}

func compareNumericValues(a, b Value) int {
	na, _ := numericOf(a)
	nb, _ := numericOf(b)
	// NaN sorts before every other number; NaN == NaN.
	aNaN, bNaN := na.class == numNaN, nb.class == numNaN
	if aNaN || bNaN {
		switch {
		case aNaN && bNaN:
			return 0
		case aNaN:
			return -1
		default:
			return 1
		}
	}
	// Infinities order naturally: -Inf < finite < +Inf.
	ra, rb := na.class, nb.class
	if ra != numFinite || rb != numFinite {
		return cmpInt(numRank(ra), numRank(rb))
	}
	return na.rat().Cmp(nb.rat())
}

func numRank(c numClass) int {
	switch c {
	case numNegInf:
		return -1
	case numFinite:
		return 0
	case numPosInf:
		return 1
	default:
		return -2
	}
}

func hashNumericInto(h *fnv64a, v Value) {
	n, _ := numericOf(v)
	switch n.class {
	case numNaN:
		h.str("nan")
	case numNegInf:
		h.str("-inf")
	case numPosInf:
		h.str("+inf")
	default:
		h.str(n.rat().RatString())
	}
}

// decodeDecimal128 decodes the IEEE 754-2008 BID decimal128 fields. The bit
// layout matches BSON/Decimal128 (little-endian 16 bytes).
type decClass uint8

const (
	decFinite decClass = iota
	decInf
	decNaN
)

type decodedDecimal struct {
	class decClass
	neg   bool
	coef  *big.Int
	exp   int
}

const (
	decimalMinExp     = -6176
	decimalExpBias    = -decimalMinExp
	decimalCombNaN    = 0x1F
	decimalCombInf    = 0x1E
	decimalHighMask49 = 1<<49 - 1
)

func decodeDecimal128(d Decimal128) decodedDecimal {
	low := binary.LittleEndian.Uint64(d[0:8])
	high := binary.LittleEndian.Uint64(d[8:16])
	neg := high>>63&1 != 0
	comb := high >> 58 & 0x1F
	switch comb {
	case decimalCombNaN:
		return decodedDecimal{class: decNaN, neg: neg}
	case decimalCombInf:
		return decodedDecimal{class: decInf, neg: neg}
	}
	var exp int
	if high>>61&3 == 3 {
		// Bits: 1*sign 2*ignored 14*exponent 111*significand.
		// The spec treats this range as out of range / zero coefficient.
		exp = int(high >> 47 & (1<<14 - 1))
		high, low = 0, 0
	} else {
		// Bits: 1*sign 14*exponent 113*significand.
		exp = int(high >> 49 & (1<<14 - 1))
		high &= decimalHighMask49
	}
	exp += decimalMinExp
	coef := new(big.Int).SetUint64(high)
	coef.Lsh(coef, 64)
	coef.Or(coef, new(big.Int).SetUint64(low))
	return decodedDecimal{class: decFinite, neg: neg, coef: coef, exp: exp}
}

func compareBinary(a, b Value) int {
	if c := cmpInt(len(a.Bytes), len(b.Bytes)); c != 0 {
		return c
	}
	if c := cmpInt(int(a.Subtype), int(b.Subtype)); c != 0 {
		return c
	}
	return bytes.Compare(a.Bytes, b.Bytes)
}

func compareDocuments(a, b Document) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if c := strings.Compare(a[i].Key, b[i].Key); c != 0 {
			return c
		}
		if c := CompareBSON(a[i].Value, b[i].Value); c != 0 {
			return c
		}
	}
	return cmpInt(len(a), len(b))
}

func compareArrays(a, b []Value) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if c := CompareBSON(a[i], b[i]); c != 0 {
			return c
		}
	}
	return cmpInt(len(a), len(b))
}

func cmpInt(a, b int) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func cmpInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func cmpUint64(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func cmpBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case !a:
		return -1
	default:
		return 1
	}
}
