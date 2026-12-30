package mkddb

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// parseDecimalScaled parses a decimal string exactly into a scale-scaled int64
// (rounding half away from zero beyond the requested scale).
func parseDecimalScaled(s string, scale int) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("invalid DECIMAL value %q", s)
	}
	neg := false
	if s[0] == '+' || s[0] == '-' {
		neg = s[0] == '-'
		s = s[1:]
	}
	intPart := s
	fracPart := ""
	if i := strings.IndexByte(s, '.'); i >= 0 {
		intPart = s[:i]
		fracPart = s[i+1:]
	}
	if intPart == "" {
		intPart = "0"
	}
	for _, c := range intPart {
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("invalid DECIMAL value %q", s)
		}
	}
	for _, c := range fracPart {
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("invalid DECIMAL value %q", s)
		}
	}
	digits := intPart + fracPart
	if len(fracPart) <= scale {
		digits += strings.Repeat("0", scale-len(fracPart))
	} else {
		roundUp := fracPart[scale] >= '5'
		digits = intPart + fracPart[:scale]
		if roundUp {
			var carry byte = 1
			b := []byte(digits)
			for i := len(b) - 1; i >= 0 && carry > 0; i-- {
				d := b[i] - '0' + carry
				b[i] = '0' + d%10
				carry = d / 10
			}
			if carry > 0 {
				digits = "1" + string(b)
			} else {
				digits = string(b)
			}
		}
	}
	digits = strings.TrimLeft(digits, "0")
	if digits == "" {
		return 0, nil
	}
	if len(digits) > 19 {
		return 0, fmt.Errorf("DECIMAL overflow: %q", s)
	}
	n, err := strconv.ParseUint(digits, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("DECIMAL overflow: %q", s)
	}
	if n > uint64(math.MaxInt64)+1 {
		return 0, fmt.Errorf("DECIMAL overflow: %q", s)
	}
	if neg {
		if n == uint64(math.MaxInt64)+1 {
			return math.MinInt64, nil
		}
		return -int64(n), nil
	}
	if n > math.MaxInt64 {
		return 0, fmt.Errorf("DECIMAL overflow: %q", s)
	}
	return int64(n), nil
}

func timeParseDate(s string) (time.Time, error) {
	if y, m, d, ok := parseYMDDigits(s); ok {
		return time.Date(y, time.Month(m), d, 0, 0, 0, 0, time.UTC), nil
	}
	return time.Parse("2006-01-02", s)
}

func parse2Digits(s string) (int, bool) {
	if len(s) < 2 || s[0] < '0' || s[0] > '9' || s[1] < '0' || s[1] > '9' {
		return 0, false
	}
	return int(s[0]-'0')*10 + int(s[1]-'0'), true
}

func parseYMDDigits(s string) (int, int, int, bool) {
	if len(s) != 10 || s[4] != '-' || s[7] != '-' {
		return 0, 0, 0, false
	}
	if len(s) > 4 {
		for i := 0; i < 4; i++ {
			if s[i] < '0' || s[i] > '9' {
				return 0, 0, 0, false
			}
		}
	}
	y := int(s[0]-'0')*1000 + int(s[1]-'0')*100 + int(s[2]-'0')*10 + int(s[3]-'0')
	m, ok1 := parse2Digits(s[5:7])
	d, ok2 := parse2Digits(s[8:10])
	if !ok1 || !ok2 || m < 1 || m > 12 || d < 1 || d > daysInGregorianMonth(y, m) {
		return 0, 0, 0, false
	}
	return y, m, d, true
}

func daysInGregorianMonth(y, m int) int {
	switch m {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	case 2:
		if (y%4 == 0 && y%100 != 0) || y%400 == 0 {
			return 29
		}
		return 28
	}
	return 0
}

// parseDateTimeFastMicros parses the common MySQL datetime forms without
// time.Parse's per-attempt layout/error allocations:
//
//	YYYY-MM-DD
//	YYYY-MM-DD[ T]HH:MM:SS[.fraction]
func parseDateTimeFastMicros(s string) (int64, bool) {
	if len(s) == 10 {
		y, m, d, ok := parseYMDDigits(s)
		if !ok {
			return 0, false
		}
		return time.Date(y, time.Month(m), d, 0, 0, 0, 0, time.UTC).UnixMicro(), true
	}
	if len(s) < 19 || s[4] != '-' || s[7] != '-' || (s[10] != ' ' && s[10] != 'T') || s[13] != ':' || s[16] != ':' {
		return 0, false
	}
	y, m, d, ok := parseYMDDigits(s[:10])
	if !ok {
		return 0, false
	}
	hh, okh := parse2Digits(s[11:13])
	mi, okm := parse2Digits(s[14:16])
	ss, oks := parse2Digits(s[17:19])
	if !okh || !okm || !oks || hh > 23 || mi > 59 || ss > 59 {
		return 0, false
	}
	var micros int64
	if len(s) > 19 {
		if s[19] != '.' || len(s) == 20 || len(s) > 29 {
			return 0, false
		}
		ndigits := 0
		for i := 20; i < len(s); i++ {
			c := s[i]
			if c < '0' || c > '9' {
				return 0, false
			}
			ndigits++
			if ndigits <= 6 {
				micros = micros*10 + int64(c-'0')
			}
		}
		if ndigits < 6 {
			for i := ndigits; i < 6; i++ {
				micros *= 10
			}
		}
	}
	return time.Date(y, time.Month(m), d, hh, mi, ss, 0, time.UTC).UnixMicro() + micros, true
}

func isZeroDateString(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" {
		return false
	}
	datePart := s
	if i := strings.IndexAny(datePart, " T"); i >= 0 {
		datePart = datePart[:i]
	}
	parts := strings.Split(datePart, "-")
	if len(parts) != 3 {
		return false
	}
	for _, p := range parts {
		if strings.Trim(p, "0") != "" {
			return false
		}
	}
	return true
}

func parseDateTimeString(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if isZeroDateString(s) {
		return 0, nil
	}
	if us, ok := parseDateTimeFastMicros(s); ok {
		return us, nil
	}
	layouts := []string{
		time.RFC3339Nano,
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02T15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04",
		"2006-01-02",
	}
	var firstErr error
	for _, lay := range layouts {
		tm, err := time.Parse(lay, s)
		if err == nil {
			return tm.UTC().UnixMicro(), nil
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	return 0, firstErr
}

func unsignedKindMax(k TypeKind) (uint64, bool) {
	switch k {
	case TypeTinyInt:
		return math.MaxUint8, true
	case TypeSmallInt:
		return math.MaxUint16, true
	case TypeMediumInt:
		return 1<<24 - 1, true
	case TypeInt:
		return math.MaxUint32, true
	case TypeBigInt:
		return math.MaxUint64, true
	case TypeYear:
		return 2155, true
	}
	return 0, false
}

func uint64FromAny(v any) (uint64, error) {
	switch x := v.(type) {
	case uint64:
		return x, nil
	case uint:
		return uint64(x), nil
	case uint32:
		return uint64(x), nil
	case uint16:
		return uint64(x), nil
	case uint8:
		return uint64(x), nil
	case int64:
		if x < 0 {
			return 0, fmt.Errorf("negative value %d for unsigned column", x)
		}
		return uint64(x), nil
	case int:
		if x < 0 {
			return 0, fmt.Errorf("negative value %d for unsigned column", x)
		}
		return uint64(x), nil
	case int32:
		if x < 0 {
			return 0, fmt.Errorf("negative value %d for unsigned column", x)
		}
		return uint64(x), nil
	case bool:
		if x {
			return 1, nil
		}
		return 0, nil
	case float64:
		if x < 0 || math.Trunc(x) != x {
			return 0, fmt.Errorf("invalid unsigned integer %v", x)
		}
		return uint64(x), nil
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return 0, nil
		}
		if strings.HasPrefix(s, "-") {
			return 0, fmt.Errorf("negative value %q for unsigned column", x)
		}
		u, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid unsigned integer %q", x)
		}
		return u, nil
	case []byte:
		return uint64FromAny(string(x))
	}
	return 0, fmt.Errorf("expected unsigned integer, got %T", v)
}

// EncodeColumnValue encodes a value honoring column UNSIGNED metadata.
func EncodeColumnValue(col *Column, v any) ([]byte, error) {
	if col == nil {
		return nil, fmt.Errorf("nil column")
	}
	if col.Type.isTextFamily() {
		data, err := varValueBytes(col.Type, v)
		if err != nil {
			return nil, err
		}
		return encodeFixedVarSlot(col.Type, data)
	}
	if !col.Unsigned {
		return EncodeValue(col.Type, v)
	}
	max, ok := unsignedKindMax(col.Type.Kind)
	if !ok {
		return EncodeValue(col.Type, v)
	}
	u, err := uint64FromAny(v)
	if err != nil {
		return nil, err
	}
	if u > max {
		return nil, fmt.Errorf("%s UNSIGNED out of range: %d", col.Type.String(), u)
	}
	buf := make([]byte, col.Type.Width())
	switch col.Type.Kind {
	case TypeTinyInt:
		buf[0] = byte(u)
	case TypeSmallInt:
		binary.LittleEndian.PutUint16(buf, uint16(u))
	case TypeMediumInt:
		binary.LittleEndian.PutUint32(buf, uint32(u))
	case TypeInt:
		binary.LittleEndian.PutUint32(buf, uint32(u))
	case TypeBigInt:
		binary.LittleEndian.PutUint64(buf, u)
	case TypeYear:
		binary.LittleEndian.PutUint16(buf, uint16(u))
	}
	return buf, nil
}

// DecodeColumnValue decodes a value honoring column UNSIGNED metadata.
func DecodeColumnValue(col *Column, b []byte) (any, error) {
	if col == nil {
		return nil, fmt.Errorf("nil column")
	}
	if col.Type.isTextFamily() {
		data, err := decodeFixedVarSlot(col.Type, b)
		if err != nil {
			return nil, err
		}
		return varValueFromBytes(col.Type, data), nil
	}
	if !col.Unsigned {
		return DecodeValue(col.Type, b)
	}
	if _, ok := unsignedKindMax(col.Type.Kind); !ok {
		return DecodeValue(col.Type, b)
	}
	if len(b) < col.Type.Width() {
		return nil, fmt.Errorf("short field buffer for %s: %d < %d", col.Type.String(), len(b), col.Type.Width())
	}
	var u uint64
	switch col.Type.Kind {
	case TypeTinyInt:
		u = uint64(b[0])
	case TypeSmallInt:
		u = uint64(binary.LittleEndian.Uint16(b))
	case TypeMediumInt:
		u = uint64(binary.LittleEndian.Uint32(b))
	case TypeInt:
		u = uint64(binary.LittleEndian.Uint32(b))
	case TypeBigInt:
		u = binary.LittleEndian.Uint64(b)
	case TypeYear:
		u = uint64(binary.LittleEndian.Uint16(b))
	}
	if u > math.MaxInt64 {
		return u, nil
	}
	return int64(u), nil
}
