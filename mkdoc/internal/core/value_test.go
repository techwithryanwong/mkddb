package core

import (
	"encoding/binary"
	"math"
	"math/big"
	"math/rand"
	"sort"
	"testing"
)

func encDec(neg bool, coef *big.Int, exp int) Decimal128 {
	var d Decimal128
	mask64 := new(big.Int).SetUint64(math.MaxUint64)
	low := new(big.Int).And(coef, mask64)
	highCoef := new(big.Int).Rsh(coef, 64)
	biased := uint64(exp - decimalMinExp)
	high := biased<<49 | (highCoef.Uint64() & decimalHighMask49)
	if neg {
		high |= 1 << 63
	}
	binary.LittleEndian.PutUint64(d[0:8], low.Uint64())
	binary.LittleEndian.PutUint64(d[8:16], high)
	return d
}

func decInt(n int64, exp int) Decimal128 {
	neg := n < 0
	if neg {
		n = -n
	}
	return encDec(neg, big.NewInt(n), exp)
}

func decFromStringDigits(s string, exp int) Decimal128 {
	bi, ok := new(big.Int).SetString(s, 10)
	if !ok {
		panic("bad decimal digits: " + s)
	}
	neg := bi.Sign() < 0
	if neg {
		bi.Neg(bi)
	}
	return encDec(neg, bi, exp)
}

func decSpecial(neg bool) Decimal128 {
	var d Decimal128
	high := uint64(decimalCombInf) << 58
	if neg {
		high |= 1 << 63
	}
	binary.LittleEndian.PutUint64(d[8:16], high)
	return d
}

func makeDecNaN() Decimal128 {
	var d Decimal128
	binary.LittleEndian.PutUint64(d[8:16], uint64(decimalCombNaN)<<58)
	return d
}

func TestTypeOrderAndNames(t *testing.T) {
	order := []ValueKind{
		KindMinKey, KindNull, KindInt32, KindInt64, KindDouble, KindDecimal128,
		KindString, KindDocument, KindArray, KindBinary, KindObjectIDValue,
		KindBool, KindDateTime, KindTimestamp, KindRegex, KindMaxKey,
	}
	for i := 0; i < len(order)-1; i++ {
		if TypeOrder(order[i]) >= TypeOrder(order[i+1]) {
			// Numeric kinds intentionally share one rank.
			if !(IsNumberKind(order[i]) && IsNumberKind(order[i+1])) {
				t.Fatalf("TypeOrder(%v)=%d should be < TypeOrder(%v)=%d",
					order[i], TypeOrder(order[i]), order[i+1], TypeOrder(order[i+1]))
			}
		}
	}
	names := map[ValueKind]string{
		KindMinKey:     "minKey",
		KindMaxKey:     "maxKey",
		KindTimestamp:  "timestamp",
		KindDecimal128: "decimal",
		KindBinary:     "binData",
	}
	for k, want := range names {
		if got := (Value{Kind: k}).TypeName(); got != want {
			t.Errorf("TypeName(%v)=%q want %q", k, got, want)
		}
	}
}

func TestCompareBSONTypeOrdering(t *testing.T) {
	// Strictly increasing sequence across all BSON types.
	seq := []Value{
		{Kind: KindMinKey},
		{Kind: KindNull},
		{Kind: KindInt32, Int32: 42},
		{Kind: KindString, Str: "abc"},
		{Kind: KindDocument, Doc: Document{{Key: "a", Value: Value{Kind: KindInt32, Int32: 1}}}},
		{Kind: KindArray, Array: []Value{{Kind: KindInt32, Int32: 1}}},
		{Kind: KindBinary, Bytes: []byte{1, 2}},
		{Kind: KindObjectIDValue, OID: ObjectID{1, 2, 3}},
		{Kind: KindBool, Bool: true},
		{Kind: KindDateTime, TimeMs: 1},
		{Kind: KindTimestamp, Timestamp: 1},
		{Kind: KindRegex, Regex: "a"},
		{Kind: KindMaxKey},
	}
	for i := 0; i < len(seq); i++ {
		for j := 0; j < len(seq); j++ {
			got := CompareBSON(seq[i], seq[j])
			want := 0
			if i < j {
				want = -1
			} else if i > j {
				want = 1
			}
			if got != want {
				t.Fatalf("CompareBSON(seq[%d]=%v, seq[%d]=%v)=%d want %d", i, seq[i], j, seq[j], got, want)
			}
			if EqualBSON(seq[i], seq[j]) != (i == j) {
				t.Fatalf("EqualBSON(seq[%d],seq[%d]) wrong", i, j)
			}
		}
	}
}

func TestCompareBSONWithinTypes(t *testing.T) {
	cases := []struct {
		name string
		a, b Value
		want int
	}{
		{"string less", Value{Kind: KindString, Str: "a"}, Value{Kind: KindString, Str: "b"}, -1},
		{"bool false<true", Value{Kind: KindBool}, Value{Kind: KindBool, Bool: true}, -1},
		{"date order", Value{Kind: KindDateTime, TimeMs: 5}, Value{Kind: KindDateTime, TimeMs: 7}, -1},
		{"timestamp order", Value{Kind: KindTimestamp, Timestamp: 9}, Value{Kind: KindTimestamp, Timestamp: 3}, 1},
		{"objectid bytes", Value{Kind: KindObjectIDValue, OID: ObjectID{1}}, Value{Kind: KindObjectIDValue, OID: ObjectID{2}}, -1},
		{"regex pattern", Value{Kind: KindRegex, Regex: "a"}, Value{Kind: KindRegex, Regex: "b"}, -1},
		{"regex options", Value{Kind: KindRegex, Regex: "a", RegexOptions: "i"}, Value{Kind: KindRegex, Regex: "a", RegexOptions: "m"}, -1},
		{"doc field name", Value{Kind: KindDocument, Doc: Document{{Key: "a"}}}, Value{Kind: KindDocument, Doc: Document{{Key: "b"}}}, -1},
		{"doc field value", Value{Kind: KindDocument, Doc: Document{{Key: "a", Value: Value{Kind: KindInt32, Int32: 1}}}}, Value{Kind: KindDocument, Doc: Document{{Key: "a", Value: Value{Kind: KindInt32, Int32: 2}}}}, -1},
		{"doc prefix shorter", Value{Kind: KindDocument, Doc: Document{{Key: "a"}}}, Value{Kind: KindDocument, Doc: Document{{Key: "a"}, {Key: "b"}}}, -1},
		{"array elem", Value{Kind: KindArray, Array: []Value{{Kind: KindInt32, Int32: 1}}}, Value{Kind: KindArray, Array: []Value{{Kind: KindInt32, Int32: 2}}}, -1},
		{"array prefix shorter", Value{Kind: KindArray, Array: []Value{{Kind: KindInt32, Int32: 1}}}, Value{Kind: KindArray, Array: []Value{{Kind: KindInt32, Int32: 1}, {Kind: KindInt32, Int32: 2}}}, -1},
		{"binary length first", Value{Kind: KindBinary, Bytes: []byte{9}}, Value{Kind: KindBinary, Bytes: []byte{1, 2}}, -1},
		{"binary subtype", Value{Kind: KindBinary, Bytes: []byte{1}, Subtype: 0}, Value{Kind: KindBinary, Bytes: []byte{0}, Subtype: 1}, -1},
		{"binary bytes", Value{Kind: KindBinary, Bytes: []byte{1}}, Value{Kind: KindBinary, Bytes: []byte{2}}, -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := CompareBSON(tc.a, tc.b); got != tc.want {
				t.Fatalf("CompareBSON = %d want %d", got, tc.want)
			}
			if got := CompareBSON(tc.b, tc.a); got != -tc.want {
				t.Fatalf("CompareBSON reversed = %d want %d", got, -tc.want)
			}
		})
	}
}

func TestCompareBSONNumericCrossType(t *testing.T) {
	one := []Value{
		{Kind: KindInt32, Int32: 1},
		{Kind: KindInt64, Int64: 1},
		{Kind: KindDouble, Double: 1.0},
		{Kind: KindDecimal128, Decimal: decInt(1, 0)},
		{Kind: KindDecimal128, Decimal: decInt(10, -1)},
	}
	for i := range one {
		for j := range one {
			if c := CompareBSON(one[i], one[j]); c != 0 {
				t.Errorf("one[%d] vs one[%d] = %d, want 0", i, j, c)
			}
			if HashValue(one[i]) != HashValue(one[j]) {
				t.Errorf("hash mismatch for equal numeric values one[%d]=%x one[%d]=%x",
					i, HashValue(one[i]), j, HashValue(one[j]))
			}
		}
	}

	zeros := []Value{
		{Kind: KindInt32, Int32: 0},
		{Kind: KindInt64, Int64: 0},
		{Kind: KindDouble, Double: 0},
		{Kind: KindDouble, Double: math.Copysign(0, -1)},
		{Kind: KindDecimal128, Decimal: decInt(0, 0)},
		{Kind: KindDecimal128, Decimal: encDec(true, big.NewInt(0), -5)},
	}
	for i := range zeros {
		for j := range zeros {
			if c := CompareBSON(zeros[i], zeros[j]); c != 0 {
				t.Errorf("zero[%d] vs zero[%d] = %d want 0", i, j, c)
			}
			if HashValue(zeros[i]) != HashValue(zeros[j]) {
				t.Errorf("zero hash mismatch %d %d", i, j)
			}
		}
	}

	// Exact int64 vs double comparison beyond float64 precision.
	bigInt := Value{Kind: KindInt64, Int64: 9007199254740993}
	nearDouble := Value{Kind: KindDouble, Double: 9007199254740992}
	if c := CompareBSON(bigInt, nearDouble); c <= 0 {
		t.Fatalf("exact int64 vs double = %d, want > 0", c)
	}
	// Decimal 0.1 is not exactly equal to binary double 0.1.
	decPoint1 := Value{Kind: KindDecimal128, Decimal: decInt(1, -1)}
	dblPoint1 := Value{Kind: KindDouble, Double: 0.1}
	if c := CompareBSON(decPoint1, dblPoint1); c >= 0 {
		t.Fatalf("decimal 0.1 vs double 0.1 = %d, want < 0 (exact rational order)", c)
	}
	// 1.5 is exactly representable in both.
	dec15 := Value{Kind: KindDecimal128, Decimal: decInt(15, -1)}
	dbl15 := Value{Kind: KindDouble, Double: 1.5}
	if c := CompareBSON(dec15, dbl15); c != 0 {
		t.Fatalf("decimal 1.5 vs double 1.5 = %d, want 0", c)
	}
}

func TestCompareBSONNaNAndDecimalEdges(t *testing.T) {
	nanD := Value{Kind: KindDouble, Double: math.NaN()}
	nanDec := Value{Kind: KindDecimal128, Decimal: makeDecNaN()}
	negInfD := Value{Kind: KindDouble, Double: math.Inf(-1)}
	posInfD := Value{Kind: KindDouble, Double: math.Inf(1)}
	negInfDec := Value{Kind: KindDecimal128, Decimal: decSpecial(true)}
	posInfDec := Value{Kind: KindDecimal128, Decimal: decSpecial(false)}
	zero := Value{Kind: KindInt32}
	maxFinite := Value{Kind: KindDecimal128, Decimal: decFromStringDigits("9999999999999999999999999999999999", 6111-33)}
	minFinite := Value{Kind: KindDecimal128, Decimal: decFromStringDigits("-9999999999999999999999999999999999", 6111-33)}

	if CompareBSON(nanD, nanDec) != 0 {
		t.Fatal("NaN double should equal NaN decimal")
	}
	if CompareBSON(nanD, negInfD) >= 0 {
		t.Fatal("NaN must sort before -Inf")
	}
	if CompareBSON(nanD, minFinite) >= 0 {
		t.Fatal("NaN must sort before finite numbers")
	}
	if CompareBSON(nanD, posInfD) >= 0 {
		t.Fatal("NaN must sort before +Inf")
	}
	if CompareBSON(negInfD, negInfDec) != 0 || CompareBSON(posInfD, posInfDec) != 0 {
		t.Fatal("double/decimal infinities should compare equal")
	}
	if CompareBSON(negInfDec, zero) >= 0 || CompareBSON(zero, posInfDec) >= 0 {
		t.Fatal("infinities out of order")
	}
	if CompareBSON(maxFinite, zero) <= 0 || CompareBSON(minFinite, zero) >= 0 {
		t.Fatal("decimal edge finite values out of order")
	}
	if CompareBSON(maxFinite, minFinite) <= 0 {
		t.Fatal("maxFinite should be > minFinite")
	}
}

func TestHashValueCanonicalAndStable(t *testing.T) {
	a := Value{Kind: KindDocument, Doc: Document{
		{Key: "x", Value: Value{Kind: KindInt32, Int32: 1}},
		{Key: "y", Value: Value{Kind: KindArray, Array: []Value{
			{Kind: KindString, Str: "hi"},
			{Kind: KindBool, Bool: true},
		}}},
	}}
	b := Value{Kind: KindDocument, Doc: Document{
		{Key: "x", Value: Value{Kind: KindDecimal128, Decimal: decInt(1, 0)}},
		{Key: "y", Value: Value{Kind: KindArray, Array: []Value{
			{Kind: KindString, Str: "hi"},
			{Kind: KindBool, Bool: true},
		}}},
	}}
	if !EqualBSON(a, b) {
		t.Fatal("expected documents equal")
	}
	if HashValue(a) != HashValue(b) {
		t.Fatal("equal documents must hash identically")
	}
	if HashValue(a) != HashValue(a.Clone()) {
		t.Fatal("clone must hash identically")
	}
	// Field order is significant.
	c := Value{Kind: KindDocument, Doc: Document{
		{Key: "y", Value: a.Doc[1].Value},
		{Key: "x", Value: a.Doc[0].Value},
	}}
	if HashValue(a) == HashValue(c) {
		t.Fatal("reordered document should hash differently")
	}
}

func TestCloneDeepCopies(t *testing.T) {
	orig := Value{Kind: KindDocument, Doc: Document{
		{Key: "bin", Value: Value{Kind: KindBinary, Bytes: []byte{1, 2, 3}}},
		{Key: "arr", Value: Value{Kind: KindArray, Array: []Value{
			{Kind: KindDocument, Doc: Document{{Key: "s", Value: Value{Kind: KindString, Str: "orig"}}}},
		}}},
	}}
	cp := orig.Clone()
	cp.Doc[0].Value.Bytes[0] = 99
	cp.Doc[1].Value.Array[0].Doc[0].Value.Str = "changed"
	if orig.Doc[0].Value.Bytes[0] != 1 {
		t.Fatal("Clone shares Binary backing array")
	}
	if orig.Doc[1].Value.Array[0].Doc[0].Value.Str != "orig" {
		t.Fatal("Clone shares nested document")
	}
	if !EqualBSON(orig, orig.Clone()) {
		t.Fatal("deep clone should equal original")
	}
}

func randomDecl(t *testing.T, r *rand.Rand) Decimal128 {
	switch r.Intn(6) {
	case 0:
		return makeDecNaN()
	case 1:
		return decSpecial(r.Intn(2) == 0)
	case 2:
		return encDec(true, big.NewInt(0), r.Intn(20)-10)
	default:
		digits := make([]byte, 1+r.Intn(34))
		digits[0] = byte('1' + r.Intn(9))
		for i := 1; i < len(digits); i++ {
			digits[i] = byte('0' + r.Intn(10))
		}
		bi, _ := new(big.Int).SetString(string(digits), 10)
		if r.Intn(3) == 0 {
			return encDec(r.Intn(2) == 0, bi, 0)
		}
		return encDec(r.Intn(2) == 0, bi, r.Intn(21)-10)
	}
}

func randomValue(r *rand.Rand, depth int) Value {
	kinds := []ValueKind{
		KindMinKey, KindMaxKey, KindNull, KindBool, KindInt32, KindInt64,
		KindDouble, KindDecimal128, KindString, KindBinary, KindObjectIDValue,
		KindDateTime, KindTimestamp, KindRegex,
	}
	if depth < 2 {
		kinds = append(kinds, KindDocument, KindArray)
	}
	k := kinds[r.Intn(len(kinds))]
	v := Value{Kind: k}
	switch k {
	case KindBool:
		v.Bool = r.Intn(2) == 0
	case KindInt32:
		v.Int32 = int32(r.Intn(7) - 3)
	case KindInt64:
		v.Int64 = int64(r.Intn(7) - 3)
	case KindDouble:
		switch r.Intn(8) {
		case 0:
			v.Double = math.NaN()
		case 1:
			v.Double = math.Inf(1)
		case 2:
			v.Double = math.Inf(-1)
		default:
			v.Double = float64(r.Intn(7)-3) / float64(1+r.Intn(4))
		}
	case KindDecimal128:
		v.Decimal = randomDecl(nil, r)
	case KindString:
		v.Str = string(rune('a' + r.Intn(4)))
	case KindBinary:
		v.Bytes = []byte{byte(r.Intn(3)), byte(r.Intn(2))}
		v.Subtype = byte(r.Intn(2))
	case KindObjectIDValue:
		v.OID = ObjectID{byte(r.Intn(3))}
	case KindDateTime:
		v.TimeMs = int64(r.Intn(5) - 2)
	case KindTimestamp:
		v.Timestamp = uint64(r.Intn(5))
	case KindRegex:
		v.Regex = string(rune('a' + r.Intn(2)))
		if r.Intn(2) == 0 {
			v.RegexOptions = "i"
		}
	case KindDocument:
		n := r.Intn(3)
		v.Doc = make(Document, n)
		for i := 0; i < n; i++ {
			v.Doc[i] = Field{
				Key:   string(rune('A' + r.Intn(3))),
				Value: randomValue(r, depth+1),
			}
		}
	case KindArray:
		n := r.Intn(3)
		v.Array = make([]Value, n)
		for i := 0; i < n; i++ {
			v.Array[i] = randomValue(r, depth+1)
		}
	}
	return v
}

func TestCompareBSONProperties(t *testing.T) {
	r := rand.New(rand.NewSource(0xC0FFEE))
	vals := make([]Value, 400)
	for i := range vals {
		vals[i] = randomValue(r, 0)
	}
	// Antisymmetry + hash consistency.
	for i := range vals {
		for j := range vals {
			c1 := CompareBSON(vals[i], vals[j])
			c2 := CompareBSON(vals[j], vals[i])
			if c1 != -c2 {
				t.Fatalf("antisymmetry failed: Compare(%v,%v)=%d Compare(%v,%v)=%d",
					vals[i], vals[j], c1, vals[j], vals[i], c2)
			}
			if c1 == 0 {
				if HashValue(vals[i]) != HashValue(vals[j]) {
					t.Fatalf("equal values hash differently: %v vs %v", vals[i], vals[j])
				}
			}
		}
	}
	// Transitivity via sorting a copy (sort must produce a total order).
	sorted := append([]Value(nil), vals...)
	sort.SliceStable(sorted, func(i, j int) bool {
		return CompareBSON(sorted[i], sorted[j]) < 0
	})
	for i := 0; i < len(sorted)-1; i++ {
		if CompareBSON(sorted[i], sorted[i+1]) > 0 {
			t.Fatalf("sort produced out-of-order pair at %d: %v > %v", i, sorted[i], sorted[i+1])
		}
	}
	// Random triples: a<=b && b<=c => a<=c.
	for i := 0; i < 5000; i++ {
		a, b, c := vals[r.Intn(len(vals))], vals[r.Intn(len(vals))], vals[r.Intn(len(vals))]
		if CompareBSON(a, b) <= 0 && CompareBSON(b, c) <= 0 {
			if CompareBSON(a, c) > 0 {
				t.Fatalf("transitivity failed: %v <= %v <= %v but %v > %v", a, b, c, a, c)
			}
		}
	}
	// Clone equality.
	for _, v := range vals {
		if CompareBSON(v, v.Clone()) != 0 {
			t.Fatalf("clone of %v not equal", v)
		}
	}
}

func TestNumericRatHelper(t *testing.T) {
	r, ok := NumericRat(Value{Kind: KindInt32, Int32: 3})
	if !ok || r.Sign() <= 0 {
		t.Fatalf("NumericRat(int32 3) = %v ok=%v", r, ok)
	}
	if _, ok := NumericRat(Value{Kind: KindDouble, Double: math.NaN()}); ok {
		t.Fatal("NaN should not yield a rational")
	}
	r2, ok := NumericRat(Value{Kind: KindDecimal128, Decimal: decInt(15, -1)})
	if !ok || r2.RatString() != "3/2" {
		t.Fatalf("NumericRat(1.5 decimal) = %q ok=%v", r2.RatString(), ok)
	}
	numberVal := Value{Kind: KindInt64}
	stringVal := Value{Kind: KindString}
	if !numberVal.IsNumber() || stringVal.IsNumber() {
		t.Fatal("IsNumber mismatch")
	}
}
