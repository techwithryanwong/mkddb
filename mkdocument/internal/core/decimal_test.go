package core

import (
	"errors"
	"math"
	"math/big"
	"testing"
)

func mustDec(t *testing.T, s string) Decimal128 {
	t.Helper()
	d, err := ParseDecimal128(s)
	if err != nil {
		t.Fatalf("ParseDecimal128(%q): %v", s, err)
	}
	return d
}

func TestDecimal128ParseStringAndPreservation(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"0", "0"},
		{"-0", "-0"},
		{"1.00", "1.00"},
		{"123.45", "123.45"},
		{".5", "0.5"},
		{"1.", "1"},
		{"1e3", "1E+3"},
		{"1.23E-4", "0.000123"},
		{"1234567890123456789012345678901234", "1234567890123456789012345678901234"},
		{"NaN", "NaN"},
		{"Infinity", "Infinity"},
		{"-Infinity", "-Infinity"},
		{"-0.001", "-0.001"},
		{"0.000000", "0.000000"},
	}
	for _, tc := range cases {
		d := mustDec(t, tc.in)
		if got := d.String(); got != tc.want {
			t.Errorf("Parse(%q).String() = %q, want %q", tc.in, got, tc.want)
		}
		// Round-trip parse of canonical string yields same bits for finite values.
		if !d.IsNaN() {
			d2 := mustDec(t, d.String())
			if d2 != d {
				t.Errorf("round-trip %q changed bits: %x vs %x", tc.in, d, d2)
			}
		}
	}
	for _, bad := range []string{"", ".", "1e", "1e+", "12.3.4", "abc", "1_000", " 1"} {
		if _, err := ParseDecimal128(bad); !IsKind(err, KindValidation) {
			t.Errorf("ParseDecimal128(%q) err=%v, want validation", bad, err)
		}
	}
	// More than 34 digits rounds half-even on parse.
	if got := mustDec(t, "99999999999999999999999999999999995").String(); got != "1.000000000000000000000000000000000E+35" {
		t.Errorf("round-up parse = %q", got)
	}
	if got := mustDec(t, "100000000000000000000000000000000005").String(); got != "1.000000000000000000000000000000000E+35" {
		t.Errorf("half-even even parse = %q", got)
	}
	if got := mustDec(t, "100000000000000000000000000000000015").String(); got != "1.000000000000000000000000000000000E+35" {
		t.Errorf("half-even odd parse = %q", got)
	}
}

func TestDecimal128CompareAndValueIntegration(t *testing.T) {
	order := []string{"NaN", "-Infinity", "-10", "0", "0.1", "1", "1.5", "10", "Infinity"}
	for i := 0; i < len(order); i++ {
		for j := 0; j < len(order); j++ {
			a, b := mustDec(t, order[i]), mustDec(t, order[j])
			got := CompareDecimal128(a, b)
			want := 0
			if i < j {
				want = -1
			} else if i > j {
				want = 1
			}
			if got != want {
				t.Errorf("Compare(%s,%s)=%d want %d", order[i], order[j], got, want)
			}
			if CompareBSON(DecimalValue(a), DecimalValue(b)) != want {
				t.Errorf("CompareBSON mismatch for %s,%s", order[i], order[j])
			}
		}
	}
	if CompareDecimal128(decNaNValue, decNaNValue) != 0 {
		t.Fatal("NaN must equal NaN")
	}
	if !mustDec(t, "-0").IsNegative() || !mustDec(t, "-0").IsZero() {
		t.Fatal("-0 sign/zero flags wrong")
	}
}

func TestDecimal128ArithmeticVectors(t *testing.T) {
	add := []struct{ a, b, want string }{
		{"1", "2", "3"},
		{"0.1", "0.2", "0.3"},
		{"1.500", "2.50", "4.000"},
		{"-5", "3", "-2"},
		{"1", "Infinity", "Infinity"},
		{"-Infinity", "1", "-Infinity"},
		{"0", "-0", "0"},
		{"-0", "-0", "-0"},
	}
	for _, tc := range add {
		got, err := AddDecimal128(mustDec(t, tc.a), mustDec(t, tc.b))
		if err != nil {
			t.Fatalf("Add(%s,%s): %v", tc.a, tc.b, err)
		}
		if got.String() != tc.want {
			t.Errorf("Add(%s,%s)=%s want %s", tc.a, tc.b, got, tc.want)
		}
	}
	nan, err := AddDecimal128(mustDec(t, "Infinity"), mustDec(t, "-Infinity"))
	if err != nil || !nan.IsNaN() {
		t.Fatalf("Inf + -Inf = %v err=%v, want NaN", nan, err)
	}
	sub, err := SubDecimal128(mustDec(t, "10.5"), mustDec(t, "0.5"))
	if err != nil || sub.String() != "10.0" {
		t.Fatalf("10.5-0.5 = %v err=%v", sub, err)
	}
	mul, err := MulDecimal128(mustDec(t, "1.5"), mustDec(t, "-2"))
	if err != nil || mul.String() != "-3.0" {
		t.Fatalf("1.5*-2 = %v err=%v", mul, err)
	}
	div, err := DivDecimal128(mustDec(t, "1"), mustDec(t, "4"))
	if err != nil || div.String() != "0.25" {
		t.Fatalf("1/4 = %v err=%v", div, err)
	}
	// 1/3 rounded half-even to 34 significant digits.
	div3, err := DivDecimal128(mustDec(t, "1"), mustDec(t, "3"))
	if err != nil {
		t.Fatal(err)
	}
	wantDiv3 := "0." + "3333333333333333333333333333333333"
	if div3.String() != wantDiv3 {
		t.Errorf("1/3 = %s want %s", div3, wantDiv3)
	}
	// 2/3 last digit rounds to 7.
	div23, err := DivDecimal128(mustDec(t, "2"), mustDec(t, "3"))
	if err != nil {
		t.Fatal(err)
	}
	wantDiv23 := "0." + "6666666666666666666666666666666667"
	if div23.String() != wantDiv23 {
		t.Errorf("2/3 = %s want %s", div23, wantDiv23)
	}
	// Division by zero follows IEEE semantics.
	z := mustDec(t, "0")
	inf, _ := DivDecimal128(mustDec(t, "1"), z)
	if !inf.IsInf() || inf.IsNegative() {
		t.Errorf("1/0 = %v want +Inf", inf)
	}
	nan2, _ := DivDecimal128(z, z)
	if !nan2.IsNaN() {
		t.Errorf("0/0 = %v want NaN", nan2)
	}
	infOverInf, _ := DivDecimal128(mustDec(t, "Infinity"), mustDec(t, "-Infinity"))
	if !infOverInf.IsNaN() {
		t.Errorf("Inf/-Inf = %v want NaN", infOverInf)
	}
	infTimesZero, _ := MulDecimal128(mustDec(t, "Infinity"), z)
	if !infTimesZero.IsNaN() {
		t.Errorf("Inf*0 = %v want NaN", infTimesZero)
	}
}

func TestDecimal128RoundingAndOverflow(t *testing.T) {
	// 34-digit result rounds half-even.
	a := mustDec(t, "9999999999999999999999999999999999")
	one := mustDec(t, "1")
	got, err := AddDecimal128(a, one)
	if err != nil {
		t.Fatal(err)
	}
	// 10^34 is representable as 1E+34.
	if got.String() != "1.000000000000000000000000000000000E+34" {
		t.Errorf("max+1 = %s want 1.000...E+34", got)
	}
	// Overflow above max decimal128 finite returns Infinity + error.
	big := mustDec(t, "9.999999999999999999999999999999999E+6144")
	res, err := AddDecimal128(big, big)
	if err == nil || !errors.Is(err, ErrDecimalOverflow) {
		t.Fatalf("overflow err=%v, want ErrDecimalOverflow", err)
	}
	if !res.IsInf() || res.IsNegative() {
		t.Errorf("overflow result=%v want +Inf", res)
	}
	// Underflow to zero at the minimum quantum.
	tiny, err := ParseDecimal128("1E-7000")
	if err != nil {
		t.Fatalf("tiny parse: %v", err)
	}
	if !tiny.IsZero() {
		t.Errorf("1E-7000 = %v want zero (underflow)", tiny)
	}
	// Exact minimum subnormal: 1E-6176 survives.
	minSub, err := ParseDecimal128("1E-6176")
	if err != nil || minSub.IsZero() {
		t.Fatalf("1E-6176 = %v err=%v", minSub, err)
	}
	// 4.999...E-6177 rounds to 0; 5.0E-6177 rounds half-even to 0; 1.5E-6176 round to 2E-6176?
	half, _ := ParseDecimal128("1.5E-6176")
	if half.String() != "2E-6176" {
		t.Errorf("1.5E-6176 = %s", half)
	}
	// Negative zero sign from arithmetic.
	negMul, _ := MulDecimal128(mustDec(t, "-1"), mustDec(t, "0"))
	if !negMul.IsNegative() || !negMul.IsZero() {
		t.Errorf("-1*0 = %v want -0", negMul)
	}
}

func TestDecimal128Components(t *testing.T) {
	d := mustDec(t, "-12.34")
	neg, coef, exp, ok := Decimal128Components(d)
	if !ok || !neg || coef.String() != "1234" || exp != -2 {
		t.Fatalf("components = %v %v %v %v", neg, coef, exp, ok)
	}
	built, err := Decimal128FromComponents(true, big.NewInt(1234), -2)
	if err != nil || built != d {
		t.Fatalf("from components = %v err=%v", built, err)
	}
	if _, _, _, ok := Decimal128Components(mustDec(t, "NaN")); ok {
		t.Fatal("NaN should have no finite components")
	}
}

func TestDecimal128PromotionTable(t *testing.T) {
	// Int32+Int32 stays Int32 when it fits; promotes to Int64 on overflow.
	v, err := NumericAdd(Value{Kind: KindInt32, Int32: 1}, Value{Kind: KindInt32, Int32: 2})
	if err != nil || v.Kind != KindInt32 || v.Int32 != 3 {
		t.Fatalf("int32+int32 = %+v err=%v", v, err)
	}
	v, err = NumericAdd(Value{Kind: KindInt32, Int32: math.MaxInt32}, Value{Kind: KindInt32, Int32: 1})
	if err != nil || v.Kind != KindInt64 || v.Int64 != math.MaxInt32+1 {
		t.Fatalf("int32 overflow = %+v err=%v", v, err)
	}
	// Int64 overflow promotes to Double.
	v, err = NumericAdd(Value{Kind: KindInt64, Int64: math.MaxInt64}, Value{Kind: KindInt64, Int64: 1})
	if err != nil || v.Kind != KindDouble {
		t.Fatalf("int64 overflow = %+v err=%v", v, err)
	}
	// Double dominates integers.
	v, err = NumericMul(Value{Kind: KindInt32, Int32: 2}, Value{Kind: KindDouble, Double: 1.5})
	if err != nil || v.Kind != KindDouble || v.Double != 3 {
		t.Fatalf("int32*double = %+v err=%v", v, err)
	}
	// Decimal128 dominates everything and preserves precision.
	v, err = NumericAdd(DecimalValue(mustDec(t, "0.1")), Value{Kind: KindInt32, Int32: 2})
	if err != nil || v.Kind != KindDecimal128 || v.Decimal.String() != "2.1" {
		t.Fatalf("decimal+int = %+v err=%v", v, err)
	}
	v, err = NumericToDecimalValue(Value{Kind: KindDouble, Double: 0.1})
	if err != nil || v.Kind != KindDecimal128 || v.Decimal.String() != "0.1" {
		t.Fatalf("toDecimal(0.1) = %+v err=%v", v, err)
	}
	avg, err := NumericAvg([]Value{{Kind: KindInt32, Int32: 1}, {Kind: KindInt32, Int32: 2}})
	if err != nil || avg.Kind != KindDouble || avg.Double != 1.5 {
		t.Fatalf("avg ints = %+v err=%v", avg, err)
	}
	avgDec, err := NumericAvg([]Value{DecimalValue(mustDec(t, "1")), DecimalValue(mustDec(t, "2"))})
	if err != nil || avgDec.Kind != KindDecimal128 || avgDec.Decimal.String() != "1.5" {
		t.Fatalf("avg decimals = %+v err=%v", avgDec, err)
	}
	for _, bad := range []Value{{Kind: KindString, Str: "x"}, {Kind: KindNull}} {
		if _, err := NumericAdd(bad, Value{Kind: KindInt32, Int32: 1}); !IsKind(err, KindValidation) {
			t.Errorf("NumericAdd(%v) err=%v want validation", bad.Kind, err)
		}
	}
}
