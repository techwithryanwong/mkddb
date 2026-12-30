package mkddb

import (
	"fmt"
	"strconv"
	"strings"
)

var decimalDig2Bytes = [10]int{0, 1, 1, 2, 2, 3, 3, 4, 4, 4}

// binaryDecimalSize returns the fixed binary size for DECIMAL(precision,scale).
func binaryDecimalSize(precision, scale int) int {
	intg := precision - scale
	intg0 := intg / 9
	intg0x := intg - intg0*9
	frac0 := scale / 9
	frac0x := scale - frac0*9
	return intg0*4 + decimalDig2Bytes[intg0x] + frac0*4 + decimalDig2Bytes[frac0x]
}

// encodeBinaryDecimal packs a scaled int64 (value * 10^scale) using MySQL's
// binary DECIMAL representation.
func encodeBinaryDecimal(scaled int64, precision, scale int) []byte {
	if precision <= 0 || scale < 0 || scale > precision {
		precision, scale = 10, 0
	}
	neg := scaled < 0
	var abs uint64
	if neg {
		abs = uint64(-scaled)
	} else {
		abs = uint64(scaled)
	}
	digits := strconv.FormatUint(abs, 10)
	if len(digits) < precision {
		digits = strings.Repeat("0", precision-len(digits)) + digits
	}
	if len(digits) > precision {
		// Overflow values are clamped to the largest representable magnitude.
		digits = strings.Repeat("9", precision)
	}
	intg := precision - scale
	intDigits := digits[:intg]
	fracDigits := digits[intg:]

	out := make([]byte, 0, binaryDecimalSize(precision, scale))
	writeGroups := func(s string, leadingPartial bool) {
		first := len(s) % 9
		if !leadingPartial {
			first = 0
		}
		pos := 0
		if first > 0 {
			val, _ := strconv.ParseUint(s[:first], 10, 64)
			n := decimalDig2Bytes[first]
			for i := n - 1; i >= 0; i-- {
				out = append(out, byte(val>>(8*uint(i))))
			}
			pos = first
		}
		for pos+9 <= len(s) {
			val, _ := strconv.ParseUint(s[pos:pos+9], 10, 64)
			out = append(out, byte(val>>24), byte(val>>16), byte(val>>8), byte(val))
			pos += 9
		}
		if pos < len(s) {
			rem := len(s) - pos
			val, _ := strconv.ParseUint(s[pos:], 10, 64)
			n := decimalDig2Bytes[rem]
			for i := n - 1; i >= 0; i-- {
				out = append(out, byte(val>>(8*uint(i))))
			}
		}
	}
	writeGroups(intDigits, true)
	writeGroups(fracDigits, false)
	if neg {
		for i := range out {
			out[i] ^= 0xFF
		}
	}
	if len(out) > 0 {
		out[0] ^= 0x80
	}
	return out
}

// decodeBinaryDecimal unpacks MySQL's binary DECIMAL representation into its
// canonical text value (with fixed scale digits).
func decodeBinaryDecimal(data []byte, precision, scale int) (string, error) {
	if precision <= 0 || scale < 0 || scale > precision {
		return "", fmt.Errorf("invalid decimal precision/scale %d,%d", precision, scale)
	}
	need := binaryDecimalSize(precision, scale)
	if len(data) < need {
		return "", fmt.Errorf("short binary decimal: %d < %d", len(data), need)
	}
	data = data[:need]
	positive := data[0]&0x80 != 0
	buf := append([]byte(nil), data...)
	buf[0] ^= 0x80
	var mask byte
	if !positive {
		mask = 0xFF
		for i := range buf {
			buf[i] ^= mask
		}
	}
	intg := precision - scale
	intg0 := intg / 9
	intg0x := intg - intg0*9
	frac0 := scale / 9
	frac0x := scale - frac0*9
	pos := 0
	readNum := func(n int) uint64 {
		var v uint64
		for i := 0; i < n; i++ {
			v = (v << 8) | uint64(buf[pos+i])
		}
		pos += n
		return v
	}
	var intBuilder strings.Builder
	if intg0x > 0 {
		v := readNum(decimalDig2Bytes[intg0x])
		intBuilder.WriteString(strconv.FormatUint(v, 10))
	}
	for i := 0; i < intg0; i++ {
		v := readNum(4)
		if intBuilder.Len() > 0 {
			intBuilder.WriteString(fmt.Sprintf("%09d", v))
		} else {
			intBuilder.WriteString(strconv.FormatUint(v, 10))
		}
	}
	intPart := strings.TrimLeft(intBuilder.String(), "0")
	if intPart == "" {
		intPart = "0"
	}
	var fracBuilder strings.Builder
	for i := 0; i < frac0; i++ {
		v := readNum(4)
		fracBuilder.WriteString(fmt.Sprintf("%09d", v))
	}
	if frac0x > 0 {
		v := readNum(decimalDig2Bytes[frac0x])
		// The trailing partial group occupies the high digits of a 9-digit
		// group; the remaining low digits are zero.
		fracBuilder.WriteString(fmt.Sprintf("%09d", v*ipow10(9-frac0x)))
	}
	fracPart := fracBuilder.String()
	if len(fracPart) > scale {
		fracPart = fracPart[:scale]
	}
	for len(fracPart) < scale {
		fracPart += "0"
	}
	sign := ""
	if !positive {
		allZero := strings.Trim(intPart+fracPart, "0") == ""
		if !allZero {
			sign = "-"
		}
	}
	if scale == 0 {
		return sign + intPart, nil
	}
	return sign + intPart + "." + fracPart, nil
}

func ipow10(n int) uint64 {
	r := uint64(1)
	for i := 0; i < n; i++ {
		r *= 10
	}
	return r
}

// encodeBinaryDecimalFromRaw converts the mkddb fixed-width DECIMAL column
// representation (little-endian int64 scaled) into the MySQL binary format.
func encodeBinaryDecimalFromRaw(field []byte, precision, scale int) []byte {
	var scaled int64
	for i := 0; i < 8 && i < len(field); i++ {
		scaled |= int64(field[i]) << (8 * uint(i))
	}
	return encodeBinaryDecimal(scaled, precision, scale)
}

// decimalStringFromScaled formats a scaled integer as a plain decimal string.
func decimalStringFromScaled(scaled int64, scale int) string {
	neg := scaled < 0
	var abs uint64
	if neg {
		abs = uint64(-scaled)
	} else {
		abs = uint64(scaled)
	}
	digits := strconv.FormatUint(abs, 10)
	var out string
	if scale <= 0 {
		out = digits
	} else {
		for len(digits) <= scale {
			digits = "0" + digits
		}
		out = digits[:len(digits)-scale] + "." + digits[len(digits)-scale:]
	}
	if neg && abs != 0 {
		out = "-" + out
	}
	return out
}
