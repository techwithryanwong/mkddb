package core

// Decimal128 is the 16-byte IEEE 754-2008 decimal floating-point value used by
// BSON Decimal128 (task M1-27, audit G8).
type Decimal128 [16]byte

// TODO(M1-27): implement parse/format, compare, add/sub/mul/div with 34-digit
// precision, round-half-even, NaN/Inf/-0, overflow rules, and the numeric
// promotion table for Int32/Int64/Double/Decimal128 used by update operators and
// aggregation expressions.

// String renders the Decimal128 in canonical scientific/plain notation.
func (d Decimal128) String() string {
	panic("TODO(M1-27): Decimal128 string")
}

// ParseDecimal128 parses a decimal string into Decimal128.
func ParseDecimal128(s string) (Decimal128, error) {
	panic("TODO(M1-27): Decimal128 parse")
}

// CompareDecimal128 orders two Decimal128 values (-1, 0, +1) using numeric
// comparison (NaN handling pinned by M1-27 tests).
func CompareDecimal128(a, b Decimal128) int {
	panic("TODO(M1-27): Decimal128 compare")
}

// AddDecimal128 adds two Decimal128 values with decimal128 rounding rules.
func AddDecimal128(a, b Decimal128) (Decimal128, error) {
	panic("TODO(M1-27): Decimal128 add")
}
