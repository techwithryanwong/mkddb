package core

import (
	"errors"
	"math"
	"math/big"
	"strconv"
	"strings"
)

// Decimal128 is the 16-byte IEEE 754-2008 decimal floating-point value used by
// BSON Decimal128 (task M1-27, audit G8).
//
// Numeric arithmetic follows IEEE 754 decimal128 with a 34-digit coefficient,
// round-half-even, exponent range [-6176, 6111] (adjusted exponent range
// [-6143, 6144]) and the standard special values NaN, +Infinity, -Infinity and
// signed zero.
//
// Numeric promotion table (used by update operators and aggregation):
//
//	operands                     result
//	---------------------------- -----------------------------
//	Int32 + Int32 (fits int32)   Int32
//	Int32/Int64 integer overflow Int64, then Double on int64 overflow
//	any Double + integer/Double  Double
//	any Decimal128               Decimal128 (other operand converted via ToDecimal)
//	$avg of integers             Double; any Decimal128 -> Decimal128
//
// Helpers below implement both the Decimal128 primitives and the promotion
// helpers used by $inc/$mul/$sum/$avg/$toDecimal.
type Decimal128 [16]byte

// Decimal128 arithmetic errors. They wrap deterministic core Errors.
var (
	ErrDecimalOverflow  = errors.New("decimal128 overflow")
	ErrDecimalUnderflow = errors.New("decimal128 underflow")
	ErrDecimalInvalid   = errors.New("decimal128 invalid operation")
)

const (
	decPrecision    = 34
	decMaxStoredExp = 6111
	decMinStoredExp = decimalMinExp // -6176
	decMaxAdjExp    = decMaxStoredExp + decPrecision - 1
	decMinAdjExp    = -6143
)

var (
	decMaxCoef = func() *big.Int {
		p := new(big.Int).Exp(big.NewInt(10), big.NewInt(decPrecision), nil)
		return p.Sub(p, big.NewInt(1))
	}()
	decNaNValue = func() Decimal128 {
		var d Decimal128
		hi := uint64(decimalCombNaN) << 58
		d[8], d[9], d[10], d[11], d[12], d[13], d[14], d[15] = byte(hi), byte(hi>>8), byte(hi>>16), byte(hi>>24), byte(hi>>32), byte(hi>>40), byte(hi>>48), byte(hi>>56)
		return d
	}()
	decPosInf = encodeDecimalSpecial(false, decimalCombInf)
	decNegInf = encodeDecimalSpecial(true, decimalCombInf)
)

func encodeDecimalSpecial(neg bool, comb uint64) Decimal128 {
	var d Decimal128
	hi := comb << 58
	if neg {
		hi |= 1 << 63
	}
	for i := 0; i < 8; i++ {
		d[8+i] = byte(hi >> (8 * i))
	}
	return d
}

func encodeDecimalFinite(neg bool, coef *big.Int, exp int) Decimal128 {
	var d Decimal128
	low := new(big.Int).And(coef, new(big.Int).SetUint64(math.MaxUint64)).Uint64()
	highCoef := new(big.Int).Rsh(coef, 64).Uint64()
	biased := uint64(exp - decimalMinExp)
	high := biased<<49 | (highCoef & decimalHighMask49)
	if neg {
		high |= 1 << 63
	}
	for i := 0; i < 8; i++ {
		d[i] = byte(low >> (8 * i))
		d[8+i] = byte(high >> (8 * i))
	}
	return d
}

func decimalDigits(n *big.Int) int {
	if n.Sign() == 0 {
		return 1
	}
	return len(n.String())
}

// roundDrop divides coef by 10^drop with round-half-even. sticky reports that
// there are non-zero digits beyond coef's last digit (used by division).
// It returns the rounded quotient.
func roundDrop(coef *big.Int, drop int, sticky bool) *big.Int {
	if drop <= 0 {
		return new(big.Int).Set(coef)
	}
	digits := decimalDigits(coef)
	if drop > digits+1 {
		return new(big.Int)
	}
	div := pow10(drop)
	q, r := new(big.Int).QuoRem(coef, div, new(big.Int))
	if r.Sign() == 0 {
		return q
	}
	twice := new(big.Int).Lsh(r, 1)
	cmp := twice.Cmp(div)
	roundUp := cmp > 0 || (cmp == 0 && (sticky || q.Bit(0) == 1))
	if roundUp {
		q.Add(q, big.NewInt(1))
	}
	return q
}

// fitDecimal rounds an exact signed coefficient/exponent into decimal128 range.
func fitDecimal(neg bool, coef *big.Int, exp int, sticky bool) (Decimal128, error) {
	if coef == nil {
		coef = new(big.Int)
	}
	if coef.Sign() == 0 {
		if exp < decMinStoredExp {
			exp = decMinStoredExp
		}
		if exp > decMaxStoredExp {
			exp = decMaxStoredExp
		}
		return encodeDecimalFinite(neg, coef, exp), nil
	}
	digits := decimalDigits(coef)
	adjusted := exp + digits - 1
	if adjusted > decMaxAdjExp {
		if neg {
			return decNegInf, Wrap(KindValidation, ErrDecimalOverflow, "decimal128 overflow")
		}
		return decPosInf, Wrap(KindValidation, ErrDecimalOverflow, "decimal128 overflow")
	}
	// Move an over-large stored exponent down by shifting the coefficient.
	if exp > decMaxStoredExp {
		shift := exp - decMaxStoredExp
		coef = new(big.Int).Mul(coef, pow10(shift))
		exp = decMaxStoredExp
		digits = decimalDigits(coef)
	}
	// Underflow/clamp to the smallest quantum first.
	if exp < decMinStoredExp {
		drop := decMinStoredExp - exp
		if drop > digits+1 {
			coef = new(big.Int)
			sticky = false
		} else {
			coef = roundDrop(coef, drop, sticky)
			sticky = false
		}
		exp = decMinStoredExp
		if coef.Sign() == 0 {
			return encodeDecimalFinite(neg, coef, exp), nil
		}
		digits = decimalDigits(coef)
	}
	// Round to precision.
	for digits > decPrecision {
		drop := digits - decPrecision
		coef = roundDrop(coef, drop, sticky)
		sticky = false
		exp += drop
		if exp > decMaxStoredExp {
			if neg {
				return decNegInf, Wrap(KindValidation, ErrDecimalOverflow, "decimal128 overflow")
			}
			return decPosInf, Wrap(KindValidation, ErrDecimalOverflow, "decimal128 overflow")
		}
		if coef.Sign() == 0 {
			break
		}
		digits = decimalDigits(coef)
	}
	// A carry out of the precision rounding can exceed the adjusted exponent.
	if adjusted := exp + decimalDigits(coef) - 1; coef.Sign() != 0 && adjusted > decMaxAdjExp {
		if neg {
			return decNegInf, Wrap(KindValidation, ErrDecimalOverflow, "decimal128 overflow")
		}
		return decPosInf, Wrap(KindValidation, ErrDecimalOverflow, "decimal128 overflow")
	}
	if exp < decMinStoredExp {
		exp = decMinStoredExp
	}
	if exp > decMaxStoredExp {
		// This can only happen after a rounding carry.
		if neg {
			return decNegInf, Wrap(KindValidation, ErrDecimalOverflow, "decimal128 overflow")
		}
		return decPosInf, Wrap(KindValidation, ErrDecimalOverflow, "decimal128 overflow")
	}
	if coef.Cmp(decMaxCoef) > 0 {
		// Should have been rounded above; guard defensively.
		drop := decimalDigits(coef) - decPrecision
		coef = roundDrop(coef, drop, false)
		exp += drop
		if exp > decMaxStoredExp {
			return decPosInf, Wrap(KindValidation, ErrDecimalOverflow, "decimal128 overflow")
		}
	}
	return encodeDecimalFinite(neg, coef, exp), nil
}

// IsNaN reports whether d is NaN.
func (d Decimal128) IsNaN() bool { return decodeDecimal128(d).class == decNaN }

// IsInf reports whether d is an infinity.
func (d Decimal128) IsInf() bool { return decodeDecimal128(d).class == decInf }

// IsZero reports whether d is a (positive or negative) zero.
func (d Decimal128) IsZero() bool {
	dec := decodeDecimal128(d)
	return dec.class == decFinite && dec.coef.Sign() == 0
}

// IsNegative reports whether the sign bit of d is set.
func (d Decimal128) IsNegative() bool { return d[15]>>7 != 0 }

// DecimalIsNaN etc. are convenience function forms.
func DecimalIsNaN(d Decimal128) bool { return d.IsNaN() }
func DecimalIsInf(d Decimal128) bool { return d.IsInf() }

// Decimal128NaN returns the canonical quiet NaN.
func Decimal128NaN() Decimal128 { return decNaNValue }

// Decimal128Infinity returns +Infinity or -Infinity.
func Decimal128Infinity(neg bool) Decimal128 {
	if neg {
		return decNegInf
	}
	return decPosInf
}

// String renders the Decimal128 in canonical scientific/plain notation.
func (d Decimal128) String() string {
	dec := decodeDecimal128(d)
	switch dec.class {
	case decNaN:
		return "NaN"
	case decInf:
		if dec.neg {
			return "-Infinity"
		}
		return "Infinity"
	}
	digits := dec.coef.String()
	if dec.coef.Sign() == 0 {
		digits = "0"
	}
	sign := ""
	if dec.neg {
		sign = "-"
	}
	exp := dec.exp
	adjusted := exp + len(digits) - 1
	if exp <= 0 && adjusted >= -6 {
		if exp == 0 {
			return sign + digits
		}
		point := len(digits) + exp
		if point > 0 {
			return sign + digits[:point] + "." + digits[point:]
		}
		return sign + "0." + strings.Repeat("0", -point) + digits
	}
	// Scientific notation: one digit before the point, exponent after E.
	mant := digits[:1]
	if len(digits) > 1 {
		mant += "." + digits[1:]
	}
	expSign := "+"
	absExp := adjusted
	if absExp < 0 {
		expSign = "-"
		absExp = -absExp
	}
	return sign + mant + "E" + expSign + strconv.Itoa(absExp)
}

// ParseDecimal128 parses a decimal string into Decimal128. It accepts optional
// leading sign, decimal point, exponent (e/E), NaN and Infinity (also Inf).
func ParseDecimal128(s string) (Decimal128, error) {
	orig := s
	if s == "" {
		return Decimal128{}, Newf(KindValidation, "empty decimal128 string")
	}
	neg := false
	switch s[0] {
	case '+':
		s = s[1:]
	case '-':
		neg = true
		s = s[1:]
	}
	if s == "" {
		return Decimal128{}, Newf(KindValidation, "invalid decimal128 %q", orig)
	}
	low := strings.ToLower(s)
	switch low {
	case "nan", "snan":
		return decNaNValue, nil
	case "inf", "infinity":
		return Decimal128Infinity(neg), nil
	}
	if len(orig) > 100000 {
		return Decimal128{}, Newf(KindValidation, "decimal128 string too long")
	}
	// Split exponent.
	mant := s
	expPart := ""
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		mant = s[:i]
		expPart = s[i+1:]
		if expPart == "" {
			return Decimal128{}, Newf(KindValidation, "invalid decimal128 exponent in %q", orig)
		}
		if expPart[0] == '+' || expPart[0] == '-' {
			expPart = expPart[1:]
		}
		if expPart == "" {
			return Decimal128{}, Newf(KindValidation, "invalid decimal128 exponent in %q", orig)
		}
		for i := 0; i < len(expPart); i++ {
			if expPart[i] < '0' || expPart[i] > '9' {
				return Decimal128{}, Newf(KindValidation, "invalid decimal128 exponent in %q", orig)
			}
		}
	}
	// Split decimal point.
	intPart, fracPart := mant, ""
	if i := strings.IndexByte(mant, '.'); i >= 0 {
		if strings.IndexByte(mant[i+1:], '.') >= 0 {
			return Decimal128{}, Newf(KindValidation, "invalid decimal128 %q", orig)
		}
		intPart = mant[:i]
		fracPart = mant[i+1:]
	}
	if intPart == "" && fracPart == "" {
		return Decimal128{}, Newf(KindValidation, "invalid decimal128 %q", orig)
	}
	digits := intPart + fracPart
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return Decimal128{}, Newf(KindValidation, "invalid decimal128 %q", orig)
		}
	}
	exp := int64(-len(fracPart))
	if expPart != "" {
		ev, err := strconv.ParseInt(expPart, 10, 64)
		if err != nil || ev > 1<<30 || ev < -(1<<30) {
			return Decimal128{}, Newf(KindValidation, "decimal128 exponent out of range in %q", orig)
		}
		// Determine exponent sign from the original exponent text before stripping.
		epSign := int64(1)
		raw := s[strings.IndexAny(s, "eE")+1:]
		if strings.HasPrefix(raw, "-") {
			epSign = -1
		}
		exp += epSign * ev
	}
	// Leading zeros in the digit sequence are not significant digits and must
	// not count toward the 34-digit coefficient or be dropped by rounding.
	trimmed := strings.TrimLeft(digits, "0")
	if trimmed == "" {
		trimmed = "0"
	}
	digits = trimmed
	coef, ok := new(big.Int).SetString(digits, 10)
	if !ok {
		return Decimal128{}, Newf(KindValidation, "invalid decimal128 %q", orig)
	}
	if len(digits) > decPrecision {
		drop := len(digits) - decPrecision
		coef = roundDrop(coef, drop, false)
		exp += int64(drop)
	}
	if exp > 1<<30 {
		return fitDecimal(neg, coef, decMaxStoredExp+1000, false)
	}
	if exp < -(1 << 30) {
		if coef.Sign() == 0 {
			return encodeDecimalFinite(neg, coef, 0), nil
		}
		return encodeDecimalFinite(neg, new(big.Int), decMinStoredExp), nil
	}
	return fitDecimal(neg, coef, int(exp), false)
}

// CompareDecimal128 orders two Decimal128 values (-1, 0, +1) using numeric
// comparison. NaN equals NaN and sorts before all other values (including
// -Infinity), matching CompareBSON's pinned NaN semantics.
func CompareDecimal128(a, b Decimal128) int {
	da, db := decodeDecimal128(a), decodeDecimal128(b)
	aNaN, bNaN := da.class == decNaN, db.class == decNaN
	if aNaN || bNaN {
		if aNaN && bNaN {
			return 0
		}
		if aNaN {
			return -1
		}
		return 1
	}
	return compareDecodedDecimal(da, db)
}

func compareDecodedDecimal(a, b decodedDecimal) int {
	// Order classes: -Inf < finite < +Inf.
	rank := func(d decodedDecimal) int {
		if d.class == decInf {
			if d.neg {
				return -1
			}
			return 1
		}
		return 0
	}
	ra, rb := rank(a), rank(b)
	if ra != rb {
		return cmpInt(ra, rb)
	}
	if ra != 0 {
		return 0
	}
	// Both finite; exact rational comparison.
	av := decimalToRat(a)
	bv := decimalToRat(b)
	return av.Cmp(bv)
}

func decimalToRat(d decodedDecimal) *big.Rat {
	if d.coef.Sign() == 0 {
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
}

func finiteOperands(a, b Decimal128) (decodedDecimal, decodedDecimal, Decimal128, error) {
	da, db := decodeDecimal128(a), decodeDecimal128(b)
	if da.class == decNaN || db.class == decNaN {
		return da, db, decNaNValue, nil
	}
	return da, db, Decimal128{}, nil
}

func signedInf(neg bool) Decimal128 { return Decimal128Infinity(neg) }

func signedZero(neg bool) Decimal128 { return encodeDecimalFinite(neg, new(big.Int), 0) }

// AddDecimal128 adds two Decimal128 values with decimal128 rounding rules.
func AddDecimal128(a, b Decimal128) (Decimal128, error) {
	da, db, special, err := finiteOperands(a, b)
	if special != (Decimal128{}) || err != nil {
		return special, err
	}
	if da.class == decInf || db.class == decInf {
		if da.class == decInf && db.class == decInf && da.neg != db.neg {
			return decNaNValue, nil
		}
		if da.class == decInf {
			return signedInf(da.neg), nil
		}
		return signedInf(db.neg), nil
	}
	// Signed zero handling.
	if da.coef.Sign() == 0 && db.coef.Sign() == 0 {
		return signedZero(da.neg && db.neg), nil
	}
	if da.coef.Sign() == 0 {
		return b, nil
	}
	if db.coef.Sign() == 0 {
		return a, nil
	}
	exp := da.exp
	if db.exp < exp {
		exp = db.exp
	}
	ca := new(big.Int).Set(da.coef)
	cb := new(big.Int).Set(db.coef)
	if da.exp > exp {
		ca.Mul(ca, pow10(da.exp-exp))
	}
	if db.exp > exp {
		cb.Mul(cb, pow10(db.exp-exp))
	}
	if da.neg {
		ca.Neg(ca)
	}
	if db.neg {
		cb.Neg(cb)
	}
	sum := new(big.Int).Add(ca, cb)
	if sum.Sign() == 0 {
		// Exact cancellation produces +0 under round-half-even.
		return signedZero(false), nil
	}
	neg := sum.Sign() < 0
	if neg {
		sum.Neg(sum)
	}
	return fitDecimal(neg, sum, exp, false)
}

// SubDecimal128 subtracts b from a.
func SubDecimal128(a, b Decimal128) (Decimal128, error) {
	if db := decodeDecimal128(b); db.class == decNaN {
		return decNaNValue, nil
	}
	return AddDecimal128(a, NegateDecimal128(b))
}

// NegateDecimal128 flips the sign bit.
func NegateDecimal128(d Decimal128) Decimal128 {
	if decodeDecimal128(d).class == decNaN {
		return d
	}
	d[15] ^= 0x80
	return d
}

// MulDecimal128 multiplies two Decimal128 values.
func MulDecimal128(a, b Decimal128) (Decimal128, error) {
	da, db, special, err := finiteOperands(a, b)
	if special != (Decimal128{}) || err != nil {
		return special, err
	}
	neg := da.neg != db.neg
	if da.class == decInf || db.class == decInf {
		other := da
		if da.class == decInf {
			other = db
		}
		if other.class == decFinite && other.coef.Sign() == 0 {
			return decNaNValue, nil
		}
		return signedInf(neg), nil
	}
	if da.coef.Sign() == 0 || db.coef.Sign() == 0 {
		// Preserve exponent sum for zero scale where in range.
		exp := da.exp + db.exp
		if exp < decMinStoredExp {
			exp = decMinStoredExp
		}
		if exp > decMaxStoredExp {
			exp = decMaxStoredExp
		}
		return encodeDecimalFinite(neg, new(big.Int), exp), nil
	}
	prod := new(big.Int).Mul(da.coef, db.coef)
	exp := da.exp + db.exp
	return fitDecimal(neg, prod, exp, false)
}

// DivDecimal128 divides a by b using a 34-digit quotient rounded half-even.
func DivDecimal128(a, b Decimal128) (Decimal128, error) {
	da, db, special, err := finiteOperands(a, b)
	if special != (Decimal128{}) || err != nil {
		return special, err
	}
	neg := da.neg != db.neg
	if da.class == decInf {
		if db.class == decInf {
			return decNaNValue, nil
		}
		return signedInf(neg), nil
	}
	if db.class == decInf {
		return signedZero(neg), nil
	}
	if db.coef.Sign() == 0 {
		if da.coef.Sign() == 0 {
			return decNaNValue, nil
		}
		return signedInf(neg), nil
	}
	if da.coef.Sign() == 0 {
		return signedZero(neg), nil
	}
	// Choose shift so the integer quotient has at least decPrecision+2 digits.
	digitsA := decimalDigits(da.coef)
	digitsB := decimalDigits(db.coef)
	shift := decPrecision + 2 + digitsB - digitsA
	num := new(big.Int).Set(da.coef)
	den := new(big.Int).Set(db.coef)
	if shift > 0 {
		num.Mul(num, pow10(shift))
	} else if shift < 0 {
		den.Mul(den, pow10(-shift))
	}
	q, r := new(big.Int).QuoRem(num, den, new(big.Int))
	exp := da.exp - db.exp - shift
	sticky := r.Sign() != 0
	if !sticky {
		// Exact division: trim trailing zeros so terminating results get the
		// preferred (shortest) representation (0.25 rather than 0.2500...).
		ten := big.NewInt(10)
		rem := new(big.Int)
		for q.Sign() != 0 {
			qq, rr := new(big.Int).QuoRem(q, ten, rem)
			if rr.Sign() != 0 {
				break
			}
			q = qq
			exp++
		}
	}
	res, err := fitDecimal(neg, q, exp, sticky)
	if err != nil && KindOf(err) == KindValidation && errors.Is(err, ErrDecimalOverflow) {
		return res, err
	}
	return res, err
}

// Decimal128FromComponents builds a Decimal128 from sign, non-negative
// coefficient and base-10 exponent using decimal128 rounding.
func Decimal128FromComponents(neg bool, coef *big.Int, exp int) (Decimal128, error) {
	if coef == nil {
		coef = new(big.Int)
	}
	if coef.Sign() < 0 {
		coef = new(big.Int).Neg(coef)
		neg = !neg
	}
	return fitDecimal(neg, coef, exp, false)
}

// Decimal128Components returns the sign, absolute coefficient and exponent of
// a finite Decimal128. For special values ok is false.
func Decimal128Components(d Decimal128) (neg bool, coef *big.Int, exp int, ok bool) {
	dec := decodeDecimal128(d)
	if dec.class != decFinite {
		return false, nil, 0, false
	}
	return dec.neg, new(big.Int).Set(dec.coef), dec.exp, true
}

// ToDecimal converts any BSON numeric value to Decimal128.
func ToDecimal(v Value) (Decimal128, error) {
	switch v.Kind {
	case KindDecimal128:
		return v.Decimal, nil
	case KindInt32:
		return ParseDecimal128(strconv.FormatInt(int64(v.Int32), 10))
	case KindInt64:
		return ParseDecimal128(strconv.FormatInt(v.Int64, 10))
	case KindDouble:
		f := v.Double
		switch {
		case math.IsNaN(f):
			return decNaNValue, nil
		case math.IsInf(f, 1):
			return decPosInf, nil
		case math.IsInf(f, -1):
			return decNegInf, nil
		case f == 0:
			return signedZero(math.Signbit(f)), nil
		default:
			return ParseDecimal128(strconv.FormatFloat(f, 'g', -1, 64))
		}
	default:
		return Decimal128{}, Newf(KindValidation, "cannot convert %s to decimal128", v.TypeName())
	}
}

// DecimalValue wraps a Decimal128 in a BSON Value.
func DecimalValue(d Decimal128) Value { return Value{Kind: KindDecimal128, Decimal: d} }

// NumericToDecimalValue implements $toDecimal.
func NumericToDecimalValue(v Value) (Value, error) {
	d, err := ToDecimal(v)
	if err != nil {
		return Value{}, err
	}
	return DecimalValue(d), nil
}

func numericKind(v Value) bool { return IsNumberKind(v.Kind) }

// NumericAdd adds two BSON numeric values following the numeric promotion table.
func NumericAdd(a, b Value) (Value, error) {
	if !numericKind(a) || !numericKind(b) {
		return Value{}, Newf(KindValidation, "arithmetic requires numeric operands")
	}
	if a.Kind == KindDecimal128 || b.Kind == KindDecimal128 {
		da, err := ToDecimal(a)
		if err != nil {
			return Value{}, err
		}
		db, err := ToDecimal(b)
		if err != nil {
			return Value{}, err
		}
		r, err := AddDecimal128(da, db)
		if err != nil {
			return Value{}, err
		}
		return DecimalValue(r), nil
	}
	if a.Kind == KindDouble || b.Kind == KindDouble {
		return Value{Kind: KindDouble, Double: numericFloat(a) + numericFloat(b)}, nil
	}
	// Integer path: Int32 -> Int32 when it fits, else Int64; Int64 overflow -> Double.
	ia, ib := numericInt(a), numericInt(b)
	sum, overflow := addInt64Overflow(ia, ib)
	if overflow {
		return Value{Kind: KindDouble, Double: float64(ia) + float64(ib)}, nil
	}
	if a.Kind == KindInt32 && b.Kind == KindInt32 && sum >= math.MinInt32 && sum <= math.MaxInt32 {
		return Value{Kind: KindInt32, Int32: int32(sum)}, nil
	}
	return Value{Kind: KindInt64, Int64: sum}, nil
}

// NumericSub subtracts b from a following the numeric promotion table.
func NumericSub(a, b Value) (Value, error) {
	if !numericKind(a) || !numericKind(b) {
		return Value{}, Newf(KindValidation, "arithmetic requires numeric operands")
	}
	// Subtract as add with negated b for decimal/double; handle ints directly.
	if a.Kind == KindDecimal128 || b.Kind == KindDecimal128 {
		da, err := ToDecimal(a)
		if err != nil {
			return Value{}, err
		}
		db, err := ToDecimal(b)
		if err != nil {
			return Value{}, err
		}
		r, err := SubDecimal128(da, db)
		if err != nil {
			return Value{}, err
		}
		return DecimalValue(r), nil
	}
	if a.Kind == KindDouble || b.Kind == KindDouble {
		return Value{Kind: KindDouble, Double: numericFloat(a) - numericFloat(b)}, nil
	}
	ia, ib := numericInt(a), numericInt(b)
	diff, overflow := subInt64Overflow(ia, ib)
	if overflow {
		return Value{Kind: KindDouble, Double: float64(ia) - float64(ib)}, nil
	}
	if a.Kind == KindInt32 && b.Kind == KindInt32 && diff >= math.MinInt32 && diff <= math.MaxInt32 {
		return Value{Kind: KindInt32, Int32: int32(diff)}, nil
	}
	return Value{Kind: KindInt64, Int64: diff}, nil
}

// NumericMul multiplies two BSON numeric values following the promotion table.
func NumericMul(a, b Value) (Value, error) {
	if !numericKind(a) || !numericKind(b) {
		return Value{}, Newf(KindValidation, "arithmetic requires numeric operands")
	}
	if a.Kind == KindDecimal128 || b.Kind == KindDecimal128 {
		da, err := ToDecimal(a)
		if err != nil {
			return Value{}, err
		}
		db, err := ToDecimal(b)
		if err != nil {
			return Value{}, err
		}
		r, err := MulDecimal128(da, db)
		if err != nil {
			return Value{}, err
		}
		return DecimalValue(r), nil
	}
	if a.Kind == KindDouble || b.Kind == KindDouble {
		return Value{Kind: KindDouble, Double: numericFloat(a) * numericFloat(b)}, nil
	}
	ia, ib := numericInt(a), numericInt(b)
	prod, overflow := mulInt64Overflow(ia, ib)
	if overflow {
		return Value{Kind: KindDouble, Double: float64(ia) * float64(ib)}, nil
	}
	if a.Kind == KindInt32 && b.Kind == KindInt32 && prod >= math.MinInt32 && prod <= math.MaxInt32 {
		return Value{Kind: KindInt32, Int32: int32(prod)}, nil
	}
	return Value{Kind: KindInt64, Int64: prod}, nil
}

// NumericDiv divides a by b. Decimal operands stay decimal128; doubles and
// integer operands produce a Double (matching aggregation $divide semantics).
func NumericDiv(a, b Value) (Value, error) {
	if !numericKind(a) || !numericKind(b) {
		return Value{}, Newf(KindValidation, "arithmetic requires numeric operands")
	}
	if a.Kind == KindDecimal128 || b.Kind == KindDecimal128 {
		da, err := ToDecimal(a)
		if err != nil {
			return Value{}, err
		}
		db, err := ToDecimal(b)
		if err != nil {
			return Value{}, err
		}
		r, err := DivDecimal128(da, db)
		if err != nil {
			return Value{}, err
		}
		return DecimalValue(r), nil
	}
	return Value{Kind: KindDouble, Double: numericFloat(a) / numericFloat(b)}, nil
}

// NumericAvg computes the average of numeric values: Decimal128 if any input
// is Decimal128, otherwise Double. It is used by the $avg accumulator.
func NumericAvg(vals []Value) (Value, error) {
	if len(vals) == 0 {
		return Value{Kind: KindNull}, nil
	}
	hasDec := false
	for _, v := range vals {
		if !numericKind(v) {
			return Value{}, Newf(KindValidation, "average requires numeric operands")
		}
		if v.Kind == KindDecimal128 {
			hasDec = true
		}
	}
	if hasDec {
		acc := DecimalValue(signedZero(false))
		for _, v := range vals {
			next, err := NumericAdd(acc, v)
			if err != nil {
				return Value{}, err
			}
			acc = next
		}
		n, err := ParseDecimal128(strconv.Itoa(len(vals)))
		if err != nil {
			return Value{}, err
		}
		r, err := DivDecimal128(acc.Decimal, n)
		if err != nil {
			return Value{}, err
		}
		return DecimalValue(r), nil
	}
	var sum float64
	for _, v := range vals {
		sum += numericFloat(v)
	}
	return Value{Kind: KindDouble, Double: sum / float64(len(vals))}, nil
}

func numericFloat(v Value) float64 {
	switch v.Kind {
	case KindInt32:
		return float64(v.Int32)
	case KindInt64:
		return float64(v.Int64)
	case KindDouble:
		return v.Double
	default:
		return 0
	}
}

func numericInt(v Value) int64 {
	if v.Kind == KindInt32 {
		return int64(v.Int32)
	}
	return v.Int64
}

func addInt64Overflow(a, b int64) (int64, bool) {
	sum := a + b
	if (b > 0 && sum < a) || (b < 0 && sum > a) {
		return sum, true
	}
	return sum, false
}

func subInt64Overflow(a, b int64) (int64, bool) {
	diff := a - b
	if (b < 0 && diff < a) || (b > 0 && diff > a) {
		return diff, true
	}
	return diff, false
}

func mulInt64Overflow(a, b int64) (int64, bool) {
	if a == 0 || b == 0 {
		return 0, false
	}
	if a == math.MinInt64 && b == -1 || b == math.MinInt64 && a == -1 {
		return 0, true
	}
	p := a * b
	if p/b != a {
		return p, true
	}
	return p, false
}
