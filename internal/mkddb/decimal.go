package mkddb

import (
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
)

// Decimal is an exact fixed-scale decimal value used for high-precision
// DECIMAL columns where float64 would lose significant digits.
type Decimal struct {
	Scaled    int64
	Scale     int
	Precision int
}

func pow10i64(n int) int64 {
	v := int64(1)
	for i := 0; i < n; i++ {
		if v > math.MaxInt64/10 {
			return 0
		}
		v *= 10
	}
	return v
}

// String renders the exact decimal with full scale digits.
func (d Decimal) String() string {
	neg := d.Scaled < 0
	abs := d.Scaled
	if abs == -abs && abs < 0 {
		abs = math.MaxInt64
	} else if neg {
		abs = -abs
	}
	digits := strconv.FormatInt(abs, 10)
	scale := d.Scale
	if scale < 0 {
		scale = 0
	}
	if len(digits) <= scale {
		digits = strings.Repeat("0", scale-len(digits)+1) + digits
	}
	if scale > 0 {
		cut := len(digits) - scale
		digits = digits[:cut] + "." + digits[cut:]
	}
	if neg && d.Scaled != 0 {
		digits = "-" + digits
	}
	return digits
}

// Float64 converts to the nearest float64.
func (d Decimal) Float64() float64 {
	f, _ := strconv.ParseFloat(d.String(), 64)
	return f
}

func decimalFromScaled(scaled int64, scale int) Decimal {
	prec := len(strconv.FormatInt(scaled, 10))
	if prec < 0 {
		prec = -prec
	}
	if scaled < 0 {
		prec--
	}
	if prec <= scale {
		prec = scale + 1
	}
	return Decimal{Scaled: scaled, Scale: scale, Precision: prec}
}

func parseExactDecimal(s string) (Decimal, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return Decimal{}, false
	}
	neg := false
	if s[0] == '+' || s[0] == '-' {
		neg = s[0] == '-'
		s = s[1:]
	}
	if s == "" {
		return Decimal{}, false
	}
	parts := strings.SplitN(s, ".", 2)
	intPart := parts[0]
	fracPart := ""
	if len(parts) == 2 {
		fracPart = parts[1]
	}
	if intPart == "" {
		intPart = "0"
	}
	for _, c := range intPart + fracPart {
		if c < '0' || c > '9' {
			return Decimal{}, false
		}
	}
	scale := len(fracPart)
	digits := strings.TrimLeft(intPart+fracPart, "0")
	if digits == "" {
		return Decimal{Scaled: 0, Scale: scale, Precision: 1}, true
	}
	if len(digits) > 18 {
		return Decimal{}, false
	}
	scaled, err := strconv.ParseInt(digits, 10, 64)
	if err != nil {
		return Decimal{}, false
	}
	if neg {
		scaled = -scaled
	}
	return decimalFromScaled(scaled, scale), true
}

func decimalFromAny(v any) (Decimal, bool) {
	switch x := v.(type) {
	case Decimal:
		return x, true
	case int:
		return Decimal{Scaled: int64(x), Precision: 19}, true
	case int64:
		return Decimal{Scaled: x, Precision: 19}, true
	case int32:
		return Decimal{Scaled: int64(x), Precision: 10}, true
	case int16:
		return Decimal{Scaled: int64(x), Precision: 5}, true
	case int8:
		return Decimal{Scaled: int64(x), Precision: 3}, true
	case uint64:
		if x > math.MaxInt64 {
			return Decimal{}, false
		}
		return Decimal{Scaled: int64(x), Precision: 19}, true
	case uint32:
		return Decimal{Scaled: int64(x), Precision: 10}, true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return Decimal{}, false
		}
		return parseExactDecimal(strconv.FormatFloat(x, 'f', -1, 64))
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return Decimal{}, false
		}
		return parseExactDecimal(strconv.FormatFloat(f, 'f', -1, 64))
	case string:
		return parseExactDecimal(x)
	case []byte:
		u := binaryBytesUint64(x)
		if u > math.MaxInt64 {
			return Decimal{}, false
		}
		return Decimal{Scaled: int64(u), Precision: 19}, true
	}
	return Decimal{}, false
}

func alignDecimal(a, b Decimal) (*big.Int, *big.Int, int) {
	scale := a.Scale
	if b.Scale > scale {
		scale = b.Scale
	}
	ai := big.NewInt(a.Scaled)
	bi := big.NewInt(b.Scaled)
	ten := big.NewInt(10)
	if d := scale - a.Scale; d > 0 {
		ai.Mul(ai, new(big.Int).Exp(ten, big.NewInt(int64(d)), nil))
	}
	if d := scale - b.Scale; d > 0 {
		bi.Mul(bi, new(big.Int).Exp(ten, big.NewInt(int64(d)), nil))
	}
	return ai, bi, scale
}

func compareDecimals(a, b Decimal) int {
	if a.Scale == b.Scale {
		switch {
		case a.Scaled < b.Scaled:
			return -1
		case a.Scaled > b.Scaled:
			return 1
		default:
			return 0
		}
	}
	ai, bi, _ := alignDecimal(a, b)
	return ai.Cmp(bi)
}

func decimalBinaryOp(a, b Decimal, op string) (Decimal, bool) {
	ai, bi, scale := alignDecimal(a, b)
	res := new(big.Int)
	switch op {
	case "+":
		res.Add(ai, bi)
	case "-":
		res.Sub(ai, bi)
	case "*":
		// Multiply raw scaled values; scales add.
		res.Mul(big.NewInt(a.Scaled), big.NewInt(b.Scaled))
		scale = a.Scale + b.Scale
	default:
		return Decimal{}, false
	}
	if !res.IsInt64() {
		return Decimal{}, false
	}
	scaled := res.Int64()
	prec := scale
	if p := len(strings.TrimLeft(strconv.FormatInt(scaled, 10), "-")); p > prec {
		prec = p
	}
	if prec > 65 {
		return Decimal{}, false
	}
	return Decimal{Scaled: scaled, Scale: scale, Precision: prec}, true
}

func decimalIsInt(v any) bool {
	d, ok := v.(Decimal)
	return ok && d.Scale == 0
}

func pow10Big(n int) *big.Int {
	if n <= 0 {
		return big.NewInt(1)
	}
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
}

func decimalQuantize(d Decimal, scale int) Decimal {
	if scale < 0 {
		scale = 0
	}
	if d.Scale == scale {
		return d
	}
	if d.Scale < scale {
		mul := pow10i64(scale - d.Scale)
		if mul == 0 {
			return d
		}
		out := d.Scaled * mul
		return decimalFromScaled(out, scale)
	}
	div := pow10i64(d.Scale - scale)
	if div == 0 {
		return d
	}
	neg := d.Scaled < 0
	abs := d.Scaled
	if neg {
		abs = -abs
	}
	q := abs / div
	rem := abs % div
	if rem*2 >= div {
		q++
	}
	if neg {
		q = -q
	}
	return decimalFromScaled(q, scale)
}

func decimalDivision(a, b Decimal, inc int) (Decimal, bool) {
	if b.Scaled == 0 || inc < 0 || inc > 30 {
		return Decimal{}, false
	}
	ts := a.Scale + inc
	if ts < 0 || ts > 30 {
		return Decimal{}, false
	}
	num := new(big.Int).SetInt64(a.Scaled)
	num.Mul(num, pow10Big(b.Scale+ts))
	den := new(big.Int).SetInt64(b.Scaled)
	den.Mul(den, pow10Big(a.Scale))
	if den.Sign() == 0 {
		return Decimal{}, false
	}
	neg := num.Sign()*den.Sign() < 0
	an := new(big.Int).Abs(num)
	ad := new(big.Int).Abs(den)
	q := new(big.Int)
	r := new(big.Int)
	q.QuoRem(an, ad, r)
	r2 := new(big.Int).Lsh(r, 1)
	if r2.Cmp(ad) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	if neg {
		q.Neg(q)
	}
	if !q.IsInt64() {
		return Decimal{}, false
	}
	out := decimalFromScaled(q.Int64(), ts)
	return out, true
}

func decimalIntDiv(a, b Decimal) (int64, bool) {
	if b.Scaled == 0 {
		return 0, false
	}
	num := new(big.Int).SetInt64(a.Scaled)
	num.Mul(num, pow10Big(b.Scale))
	den := new(big.Int).SetInt64(b.Scaled)
	den.Mul(den, pow10Big(a.Scale))
	q := new(big.Int).Quo(num, den)
	if !q.IsInt64() {
		return 0, false
	}
	return q.Int64(), true
}

func decimalMod(a, b Decimal) (Decimal, bool) {
	if b.Scaled == 0 {
		return Decimal{}, false
	}
	ai, bi, scale := alignDecimal(a, b)
	if bi.Sign() == 0 {
		return Decimal{}, false
	}
	r := new(big.Int).Rem(ai, bi)
	if !r.IsInt64() {
		return Decimal{}, false
	}
	return decimalFromScaled(r.Int64(), scale), true
}

func decimalRoundPlaces(d Decimal, places int) Decimal {
	if places >= d.Scale {
		mul := pow10i64(places - d.Scale)
		if mul == 0 {
			return d
		}
		return decimalFromScaled(d.Scaled*mul, places)
	}
	if places >= 0 {
		div := pow10i64(d.Scale - places)
		if div == 0 {
			return d
		}
		neg := d.Scaled < 0
		abs := d.Scaled
		if neg {
			abs = -abs
		}
		q := abs / div
		rem := abs % div
		if rem*2 >= div {
			q++
		}
		if neg {
			q = -q
		}
		return decimalFromScaled(q, places)
	}
	shift := -places
	div := pow10i64(d.Scale + shift)
	if div == 0 {
		return d
	}
	neg := d.Scaled < 0
	abs := d.Scaled
	if neg {
		abs = -abs
	}
	q := abs / div
	rem := abs % div
	if rem*2 >= div {
		q++
	}
	mul := pow10i64(shift)
	if mul == 0 {
		return d
	}
	scaled := q * mul
	if neg {
		scaled = -scaled
	}
	return Decimal{Scaled: scaled, Scale: 0, Precision: len(strconv.FormatInt(absInt64(scaled), 10))}
}

func absInt64(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}

func decimalTruncatePlaces(d Decimal, places int) Decimal {
	if places >= d.Scale {
		mul := pow10i64(places - d.Scale)
		if mul == 0 {
			return d
		}
		return decimalFromScaled(d.Scaled*mul, places)
	}
	if places >= 0 {
		div := pow10i64(d.Scale - places)
		if div == 0 {
			return d
		}
		return decimalFromScaled(d.Scaled/div, places)
	}
	shift := -places
	div := pow10i64(d.Scale + shift)
	if div == 0 {
		return d
	}
	q := d.Scaled / div
	mul := pow10i64(shift)
	if mul == 0 {
		return d
	}
	return Decimal{Scaled: q * mul, Scale: 0}
}

var _ = fmt.Sprintf

// divPrecisionIncrement returns the session div_precision_increment value
// (default 4) used for DECIMAL division/AVG result scale.
func (db *DB) divPrecisionIncrement() int {
	if db != nil && db.sessionVars != nil {
		if v, ok := db.sessionVars["div_precision_increment"]; ok {
			if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n >= 0 && n <= 30 {
				return n
			}
		}
	}
	return 4
}
