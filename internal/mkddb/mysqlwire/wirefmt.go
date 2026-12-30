package mysqlwire

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb"
)

func charsetForCollation(coll string) uint16 {
	switch strings.ToLower(coll) {
	case "binary":
		return charsetBinary
	case "utf8mb4_bin":
		return 46
	case "utf8mb4_unicode_ci":
		return 224
	case "utf8mb4_0900_ai_ci":
		return 255
	case "latin1_swedish_ci", "latin1_bin":
		return 8
	case "ascii_general_ci", "ascii_bin":
		return 11
	default:
		return charsetUtf8mb4General
	}
}

func columnDefFromMeta(m mkddb.ColumnMeta) columnDef {
	cd := columnDef{
		Schema: m.OrgTable, Table: m.Table, OrgTable: m.OrgTable,
		Name: m.Name, OrgName: m.OrgName,
		Charset: charsetUtf8mb4General, Length: 1024, Type: typeVarString,
	}
	if cd.Table == "" {
		cd.Table = m.OrgTable
	}
	if !m.Nullable {
		cd.Flags |= flagNotNull
	}
	if m.Primary {
		cd.Flags |= 0x0002
	} else if m.Unique {
		cd.Flags |= 0x0004
	}
	if m.Unsigned {
		cd.Flags |= flagUnsigned
	}
	if !m.HasType {
		return cd
	}
	t := m.Type
	switch t.Kind {
	case mkddb.TypeBool, mkddb.TypeTinyInt:
		cd.Type = typeTiny
		cd.Charset = charsetBinary
		cd.Length = 4
	case mkddb.TypeSmallInt:
		cd.Type = typeShort
		cd.Charset = charsetBinary
		cd.Length = 6
	case mkddb.TypeMediumInt:
		cd.Type = typeInt24
		cd.Charset = charsetBinary
		cd.Length = 9
	case mkddb.TypeInt:
		cd.Type = typeLong
		cd.Charset = charsetBinary
		cd.Length = 11
	case mkddb.TypeBigInt:
		cd.Type = typeLongLong
		cd.Charset = charsetBinary
		cd.Length = 20
	case mkddb.TypeYear:
		cd.Type = typeYear
		cd.Charset = charsetBinary
		cd.Length = 4
	case mkddb.TypeFloat:
		cd.Type = typeFloat
		cd.Charset = charsetBinary
		cd.Length = 12
	case mkddb.TypeDouble:
		cd.Type = typeDouble
		cd.Charset = charsetBinary
		cd.Length = 22
	case mkddb.TypeDecimal:
		cd.Type = typeNewDecimal
		cd.Charset = charsetBinary
		cd.Length = uint32(t.Precision + 2)
		cd.Decimals = byte(t.Scale)
	case mkddb.TypeDate:
		cd.Type = typeDate
		cd.Charset = charsetBinary
		cd.Length = 10
	case mkddb.TypeTime:
		cd.Type = typeTime
		cd.Charset = charsetBinary
		cd.Length = uint32(10 + t.Precision)
	case mkddb.TypeDateTime:
		cd.Type = typeDateTime
		cd.Charset = charsetBinary
		cd.Length = 19
		cd.Decimals = byte(t.Precision)
		if t.Precision > 0 {
			cd.Length += uint32(1 + t.Precision)
		}
	case mkddb.TypeChar:
		cd.Type = typeString
		cd.Length = uint32(t.Length)
		cd.Charset = charsetForCollation(m.Collation)
	case mkddb.TypeVarchar:
		cd.Type = typeVarString
		cd.Length = uint32(t.Length)
		cd.Charset = charsetForCollation(m.Collation)
	case mkddb.TypeBinary:
		cd.Type = typeString
		cd.Length = uint32(t.Length)
		cd.Charset = charsetBinary
		cd.Flags |= flagBinary
	case mkddb.TypeVarBinary:
		cd.Type = typeVarString
		cd.Length = uint32(t.Length)
		cd.Charset = charsetBinary
		cd.Flags |= flagBinary
	case mkddb.TypeText:
		cd.Type = typeBlob
		cd.Length = blobWireLength(t.Length)
		cd.Charset = charsetForCollation(m.Collation)
	case mkddb.TypeBlob:
		cd.Type = typeBlob
		cd.Length = blobWireLength(t.Length)
		cd.Charset = charsetBinary
		cd.Flags |= flagBinary
	case mkddb.TypeJSON:
		cd.Type = typeJSON
		cd.Length = 0xFFFFFFFF
		cd.Charset = charsetBinary
	case mkddb.TypeEnum:
		cd.Type = typeString
		cd.Length = uint32(t.Width())
		cd.Charset = charsetForCollation(m.Collation)
		cd.Flags |= flagEnum
	case mkddb.TypeSet:
		cd.Type = typeString
		cd.Length = uint32(t.Width())
		cd.Charset = charsetForCollation(m.Collation)
		cd.Flags |= flagSet
	case mkddb.TypeGeometry:
		cd.Type = typeGeometry
		cd.Length = 0xFFFFFFFF
		cd.Charset = charsetBinary
		cd.Flags |= flagBinary
	}
	return cd
}

func blobWireLength(n int) uint32 {
	if n <= 0 || n > 0xFFFFFFFF {
		return 0xFFFFFFFF
	}
	return uint32(n)
}

func maxMemberLen(vals []string) int {
	max := 0
	for _, v := range vals {
		if len(v) > max {
			max = len(v)
		}
	}
	if max == 0 {
		max = 1
	}
	return max
}

func metaForColumn(cols []mkddb.ColumnMeta, i int) *mkddb.ColumnMeta {
	if i >= 0 && i < len(cols) && cols[i].HasType {
		return &cols[i]
	}
	return nil
}

func formatFraction(micro int64, fsp int) string {
	if micro < 0 {
		micro = -micro
	}
	frac := fmt.Sprintf("%06d", micro%1_000_000)
	if fsp > 0 {
		if fsp > 6 {
			fsp = 6
		}
		return "." + frac[:fsp]
	}
	frac = strings.TrimRight(frac, "0")
	if frac == "" {
		return ""
	}
	return "." + frac
}

func formatDateDays(days int64) string {
	return time.Unix(days*86400, 0).UTC().Format("2006-01-02")
}

func formatDateTimeMicros(us int64, fsp int) string {
	tm := time.UnixMicro(us).UTC()
	return tm.Format("2006-01-02 15:04:05") + formatFraction(us, fsp)
}

func formatTimeMicros(us int64, fsp int) string {
	neg := us < 0
	if neg {
		us = -us
	}
	totalSec := us / 1_000_000
	frac := us % 1_000_000
	hours := totalSec / 3600
	mins := (totalSec % 3600) / 60
	secs := totalSec % 60
	s := fmt.Sprintf("%02d:%02d:%02d", hours, mins, secs)
	if fsp > 0 {
		if fsp > 6 {
			fsp = 6
		}
		s += "." + fmt.Sprintf("%06d", frac)[:fsp]
	} else if frac != 0 {
		fs := strings.TrimRight(fmt.Sprintf("%06d", frac), "0")
		if fs != "" {
			s += "." + fs
		}
	}
	if neg {
		s = "-" + s
	}
	return s
}

func textValueMeta(v any, meta *mkddb.ColumnMeta) []byte {
	if v == nil {
		return nil
	}
	if meta == nil {
		return textValue(v)
	}
	t := meta.Type
	switch t.Kind {
	case mkddb.TypeDate:
		switch x := v.(type) {
		case int64:
			return []byte(formatDateDays(x))
		case int:
			return []byte(formatDateDays(int64(x)))
		}
	case mkddb.TypeDateTime:
		switch x := v.(type) {
		case int64:
			return []byte(formatDateTimeMicros(x, t.Precision))
		case int:
			return []byte(formatDateTimeMicros(int64(x), t.Precision))
		}
	case mkddb.TypeTime:
		switch x := v.(type) {
		case int64:
			return []byte(formatTimeMicros(x, t.Precision))
		case int:
			return []byte(formatTimeMicros(int64(x), t.Precision))
		}
	case mkddb.TypeDecimal:
		switch x := v.(type) {
		case mkddb.Decimal:
			return []byte(x.String())
		case float64:
			return []byte(strconv.FormatFloat(x, 'f', t.Scale, 64))
		case float32:
			return []byte(strconv.FormatFloat(float64(x), 'f', t.Scale, 64))
		}
	}
	return textValue(v)
}

func appendLenEncString(b []byte, s string) []byte {
	b = appendLenEncInt(b, uint64(len(s)))
	return append(b, s...)
}

func appendTextColumnValue(dst []byte, v any, meta *mkddb.ColumnMeta) []byte {
	if v == nil {
		return append(dst, 0xfb)
	}
	if meta != nil {
		switch meta.Type.Kind {
		case mkddb.TypeDate:
			switch x := v.(type) {
			case int64:
				return appendLenEncString(dst, formatDateDays(x))
			case int:
				return appendLenEncString(dst, formatDateDays(int64(x)))
			}
		case mkddb.TypeDateTime:
			switch x := v.(type) {
			case int64:
				return appendLenEncString(dst, formatDateTimeMicros(x, meta.Type.Precision))
			case int:
				return appendLenEncString(dst, formatDateTimeMicros(int64(x), meta.Type.Precision))
			}
		case mkddb.TypeTime:
			switch x := v.(type) {
			case int64:
				return appendLenEncString(dst, formatTimeMicros(x, meta.Type.Precision))
			case int:
				return appendLenEncString(dst, formatTimeMicros(int64(x), meta.Type.Precision))
			}
		case mkddb.TypeDecimal:
			switch x := v.(type) {
			case mkddb.Decimal:
				return appendLenEncString(dst, x.String())
			case float64:
				return appendLenEncString(dst, strconv.FormatFloat(x, 'f', meta.Type.Scale, 64))
			case float32:
				return appendLenEncString(dst, strconv.FormatFloat(float64(x), 'f', meta.Type.Scale, 64))
			}
		}
	}
	switch x := v.(type) {
	case string:
		return appendLenEncString(dst, x)
	case []byte:
		return appendLenEncBytes(dst, x)
	case int64:
		var tmp [24]byte
		b := strconv.AppendInt(tmp[:0], x, 10)
		dst = appendLenEncInt(dst, uint64(len(b)))
		return append(dst, b...)
	case int:
		var tmp [24]byte
		b := strconv.AppendInt(tmp[:0], int64(x), 10)
		dst = appendLenEncInt(dst, uint64(len(b)))
		return append(dst, b...)
	case int32:
		var tmp [24]byte
		b := strconv.AppendInt(tmp[:0], int64(x), 10)
		dst = appendLenEncInt(dst, uint64(len(b)))
		return append(dst, b...)
	case uint64:
		var tmp [24]byte
		b := strconv.AppendUint(tmp[:0], x, 10)
		dst = appendLenEncInt(dst, uint64(len(b)))
		return append(dst, b...)
	case uint32:
		var tmp [24]byte
		b := strconv.AppendUint(tmp[:0], uint64(x), 10)
		dst = appendLenEncInt(dst, uint64(len(b)))
		return append(dst, b...)
	case bool:
		if x {
			return append(dst, 1, '1')
		}
		return append(dst, 1, '0')
	case mkddb.Decimal:
		return appendLenEncString(dst, x.String())
	case float64:
		var tmp [64]byte
		b := strconv.AppendFloat(tmp[:0], x, 'g', -1, 64)
		dst = appendLenEncInt(dst, uint64(len(b)))
		return append(dst, b...)
	case float32:
		var tmp [64]byte
		b := strconv.AppendFloat(tmp[:0], float64(x), 'g', -1, 32)
		dst = appendLenEncInt(dst, uint64(len(b)))
		return append(dst, b...)
	default:
		return appendLenEncString(dst, fmt.Sprint(v))
	}
}

func appendTextRowWithMeta(dst []byte, vals []any, meta []mkddb.ColumnMeta) []byte {
	for i, v := range vals {
		dst = appendTextColumnValue(dst, v, metaForColumn(meta, i))
	}
	return dst
}

func textRowWithMeta(vals []any, meta []mkddb.ColumnMeta) []byte {
	b := make([]byte, 0, len(vals)*8)
	return appendTextRowWithMeta(b, vals, meta)
}

func parseWireTime(v any) (time.Time, bool) {
	switch x := v.(type) {
	case string:
		layouts := []string{"2006-01-02 15:04:05.999999999", "2006-01-02 15:04:05", "2006-01-02", time.RFC3339Nano}
		for _, l := range layouts {
			if tm, err := time.Parse(l, strings.TrimSpace(x)); err == nil {
				return tm.UTC(), true
			}
		}
	case []byte:
		return parseWireTime(string(x))
	}
	return time.Time{}, false
}

func appendBinaryDate(b []byte, v any) []byte {
	var tm time.Time
	ok := false
	switch x := v.(type) {
	case int64:
		tm = time.Unix(x*86400, 0).UTC()
		ok = true
	case int:
		tm = time.Unix(int64(x)*86400, 0).UTC()
		ok = true
	default:
		tm, ok = parseWireTime(v)
	}
	if !ok {
		return append(b, 0)
	}
	b = append(b, 4)
	var tmp [2]byte
	binary.LittleEndian.PutUint16(tmp[:], uint16(tm.Year()))
	return append(b, tmp[0], tmp[1], byte(tm.Month()), byte(tm.Day()))
}

func appendBinaryDateTime(b []byte, v any) []byte {
	var tm time.Time
	var micro int
	ok := false
	switch x := v.(type) {
	case int64:
		tm = time.UnixMicro(x).UTC()
		micro = int(x % 1_000_000)
		if micro < 0 {
			micro += 1_000_000
		}
		ok = true
	case int:
		return appendBinaryDateTime(b, int64(x))
	default:
		tm, ok = parseWireTime(v)
		if ok {
			micro = tm.Nanosecond() / 1000
		}
	}
	if !ok {
		return append(b, 0)
	}
	var tmp [4]byte
	binary.LittleEndian.PutUint16(tmp[:2], uint16(tm.Year()))
	if micro == 0 {
		b = append(b, 7)
		b = append(b, tmp[0], tmp[1], byte(tm.Month()), byte(tm.Day()), byte(tm.Hour()), byte(tm.Minute()), byte(tm.Second()))
		return b
	}
	b = append(b, 11)
	b = append(b, tmp[0], tmp[1], byte(tm.Month()), byte(tm.Day()), byte(tm.Hour()), byte(tm.Minute()), byte(tm.Second()))
	binary.LittleEndian.PutUint32(tmp[:], uint32(micro))
	return append(b, tmp[:]...)
}

func appendBinaryTime(b []byte, v any) []byte {
	micros := int64(0)
	switch x := v.(type) {
	case int64:
		micros = x
	case int:
		micros = int64(x)
	default:
		return append(b, 0)
	}
	neg := micros < 0
	if neg {
		micros = -micros
	}
	totalSec := micros / 1_000_000
	frac := int(micros % 1_000_000)
	days := uint32(totalSec / 86400)
	rem := totalSec % 86400
	hours := byte(rem / 3600)
	mins := byte((rem % 3600) / 60)
	secs := byte(rem % 60)
	negByte := byte(0)
	if neg {
		negByte = 1
	}
	var tmp [4]byte
	binary.LittleEndian.PutUint32(tmp[:], days)
	if frac == 0 {
		b = append(b, 8, negByte)
		b = append(b, tmp[:]...)
		b = append(b, hours, mins, secs)
		return b
	}
	b = append(b, 12, negByte)
	b = append(b, tmp[:]...)
	b = append(b, hours, mins, secs)
	binary.LittleEndian.PutUint32(tmp[:], uint32(frac))
	return append(b, tmp[:]...)
}

func binaryEncodeValue(col columnDef, v any) []byte {
	return appendBinaryValue(make([]byte, 0, 16), col, v)
}

func appendBinaryValue(b []byte, col columnDef, v any) []byte {
	unsigned := col.Flags&flagUnsigned != 0
	switch col.Type {
	case typeTiny:
		var n int64
		if unsigned {
			u, _ := binaryUint64(v)
			b = append(b, byte(u))
		} else {
			n, _ = toBinaryInt64(v)
			b = append(b, byte(int8(n)))
		}
	case typeShort, typeYear:
		if unsigned || col.Type == typeYear {
			u, _ := binaryUint64(v)
			var tmp [2]byte
			binary.LittleEndian.PutUint16(tmp[:], uint16(u))
			b = append(b, tmp[:]...)
		} else {
			n, _ := toBinaryInt64(v)
			var tmp [2]byte
			binary.LittleEndian.PutUint16(tmp[:], uint16(int16(n)))
			b = append(b, tmp[:]...)
		}
	case typeInt24, typeLong:
		if unsigned {
			u, _ := binaryUint64(v)
			var tmp [4]byte
			binary.LittleEndian.PutUint32(tmp[:], uint32(u))
			b = append(b, tmp[:]...)
		} else {
			n, _ := toBinaryInt64(v)
			var tmp [4]byte
			binary.LittleEndian.PutUint32(tmp[:], uint32(int32(n)))
			b = append(b, tmp[:]...)
		}
	case typeLongLong:
		if unsigned {
			u, _ := binaryUint64(v)
			var tmp [8]byte
			binary.LittleEndian.PutUint64(tmp[:], u)
			b = append(b, tmp[:]...)
		} else {
			n, ok := toBinaryInt64(v)
			if !ok {
				n, _ = wireInt(v)
			}
			var tmp [8]byte
			binary.LittleEndian.PutUint64(tmp[:], uint64(n))
			b = append(b, tmp[:]...)
		}
	case typeFloat:
		f, ok := toBinaryFloat(v)
		if !ok {
			f, _ = wireFloat(v)
		}
		var tmp [4]byte
		binary.LittleEndian.PutUint32(tmp[:], math.Float32bits(float32(f)))
		b = append(b, tmp[:]...)
	case typeDouble:
		f, ok := toBinaryFloat(v)
		if !ok {
			f, _ = wireFloat(v)
		}
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], math.Float64bits(f))
		b = append(b, tmp[:]...)
	case typeNewDecimal:
		var s string
		switch x := v.(type) {
		case mkddb.Decimal:
			s = x.String()
		case float64:
			s = strconv.FormatFloat(x, 'f', int(col.Decimals), 64)
		case float32:
			s = strconv.FormatFloat(float64(x), 'f', int(col.Decimals), 64)
		default:
			s = string(textValue(v))
		}
		b = appendLenEncBytes(b, []byte(s))
	case typeDate:
		return appendBinaryDate(b, v)
	case typeDateTime, typeTimestamp:
		return appendBinaryDateTime(b, v)
	case typeTime:
		return appendBinaryTime(b, v)
	default:
		return appendTextColumnValue(b, v, nil)
	}
	return b
}

func binaryUint64(v any) (uint64, bool) {
	switch x := v.(type) {
	case uint64:
		return x, true
	case uint32:
		return uint64(x), true
	case uint16:
		return uint64(x), true
	case uint8:
		return uint64(x), true
	case int64:
		if x < 0 {
			return uint64(x), true
		}
		return uint64(x), true
	case int:
		if x < 0 {
			return uint64(x), true
		}
		return uint64(x), true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	case string:
		if u, err := strconv.ParseUint(strings.TrimSpace(x), 10, 64); err == nil {
			return u, true
		}
		if n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64); err == nil {
			return uint64(n), true
		}
	case []byte:
		return binaryUint64(string(x))
	}
	if f, ok := toBinaryFloat(v); ok {
		return uint64(f), true
	}
	return 0, false
}
