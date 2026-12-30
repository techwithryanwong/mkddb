package mkddb

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const zeroDateSentinel = int32(math.MinInt32)

func signedRangeForKind(k TypeKind) (int64, int64, bool) {
	switch k {
	case TypeTinyInt:
		return math.MinInt8, math.MaxInt8, true
	case TypeSmallInt:
		return math.MinInt16, math.MaxInt16, true
	case TypeMediumInt:
		return -8388608, 8388607, true
	case TypeInt:
		return math.MinInt32, math.MaxInt32, true
	case TypeBigInt:
		return math.MinInt64, math.MaxInt64, true
	case TypeYear:
		return 0, 2155, true
	}
	return 0, 0, false
}

func datePartHasZero(s string) (allZero bool, partialZero bool) {
	s = strings.TrimSpace(s)
	if i := strings.IndexAny(s, " T"); i >= 0 {
		s = s[:i]
	}
	parts := strings.Split(s, "-")
	if len(parts) != 3 {
		return false, false
	}
	zeros := 0
	for _, p := range parts {
		if p == "" {
			continue
		}
		if strings.Trim(p, "0") == "" {
			zeros++
		}
	}
	if zeros == len(parts) {
		return true, true
	}
	return false, zeros > 0 || strings.HasPrefix(parts[0], "00")
}

func (db *DB) strictConvertError(code int, msg string) error {
	return &mysqlDiagnosticError{code: code, message: msg}
}

type mysqlDiagnosticError struct {
	code    int
	message string
	state   string
}

func (e *mysqlDiagnosticError) Error() string  { return e.message }
func (e *mysqlDiagnosticError) MySQLCode() int { return e.code }
func errorValueText(v any) string {
	if v == nil {
		return "NULL"
	}
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case bool:
		if x {
			return "1"
		}
		return "0"
	}
	return stringSQL(v)
}

func duplicateEntryError(table, keyName string, value any) error {
	return &mysqlDiagnosticError{code: 1062, message: fmt.Sprintf("Duplicate entry '%s' for key '%s.%s'", errorValueText(value), table, keyName)}
}

func isDuplicateKeyError(err error) bool {
	var diag interface{ MySQLCode() int }
	return err != nil && errors.As(err, &diag) && diag.MySQLCode() == 1062
}

func uniqueIndexNameForColumn(s *Schema, col string) string {
	for _, idx := range s.Indexes {
		if idx.Unique && len(idx.Columns) == 1 && len(idx.Expressions) == 0 && strings.EqualFold(idx.Columns[0], col) && idx.Name != "" {
			return idx.Name
		}
	}
	return col
}

func bestDuplicateError(s *Schema, values map[string]any) error {
	if s.PrimaryKey != "" {
		pk := s.ColumnByName(s.PrimaryKey)
		if pk != nil {
			return duplicateEntryError(s.Name, "PRIMARY", values[s.PrimaryKey])
		}
	}
	for _, col := range indexedColumns(s) {
		v := values[col.Name]
		if v == nil {
			continue
		}
		key := col.Name
		if col.Primary {
			key = "PRIMARY"
		} else {
			key = uniqueIndexNameForColumn(s, col.Name)
		}
		return duplicateEntryError(s.Name, key, v)
	}
	for _, group := range s.UniqueGroups {
		if len(group) > 0 {
			return duplicateEntryError(s.Name, group[0], values[group[0]])
		}
	}
	return &mysqlDiagnosticError{code: 1062, message: fmt.Sprintf("Duplicate entry '' for key '%s.PRIMARY'", s.Name)}
}

func checkConstraintError(s *Schema, idx int) error {
	name := ""
	if idx < len(s.CheckNames) {
		name = s.CheckNames[idx]
	}
	if name == "" {
		name = fmt.Sprintf("%s_chk_%d", s.Name, idx+1)
	}
	return &mysqlDiagnosticError{code: 3819, message: fmt.Sprintf("Check constraint '%s' is violated.", name)}
}

func (e *mysqlDiagnosticError) MySQLState() string {
	if e.state != "" {
		return e.state
	}
	return mysqlStateForCode(e.code)
}

// mysqlStateForCode returns the SQLSTATE MySQL associates with common server
// error numbers.
func mysqlStateForCode(code int) string {
	switch code {
	case 1048, 1052, 1062, 1451, 1452:
		return "23000"
	case 1265:
		return "01000"
	case 3140, 3141:
		return "22032"
	case 1416:
		return "22003"
	case 3037:
		return "22023"
	case 3516:
		return "22S01"
	case 3726:
		return "22S00"
	case 1264, 1406, 1690:
		if code == 1406 {
			return "22001"
		}
		return "22003"
	case 1292:
		return "22007"
	case 1366:
		return "HY000"
	case 1365:
		return "22012"
	case 1055, 1064, 1049, 1142, 1044, 1061, 1067, 1115, 1231, 1253, 3143, 1370, 1227, 1235, 1583, 3632:
		return "42000"
	case 1298, 3024, 3650, 3651, 3652, 3653, 3655, 3686, 3688, 3691, 3693, 3696:
		return "HY000"
	case 1449, 1126, 1127, 1524, 1968, 1238:
		return "HY000"
	case 1050:
		return "42S01"
	case 1146, 1051:
		return "42S02"
	case 1054:
		return "42S22"
	case 1060:
		return "42S21"
	case 1136:
		return "21S01"
	case 1213:
		return "40001"
	case 1329:
		return "02000"
	case 1644:
		return "45000"
	default:
		return "HY000"
	}
}

// prepareRowWrite applies MySQL-style assignment conversions, strict-mode
// errors and non-strict warnings to a row value map before encoding.
func (db *DB) prepareRowWrite(schema *Schema, values map[string]any, rowNum int) error {
	for i := range schema.Columns {
		col := &schema.Columns[i]
		if col.GeneratedSQL != "" {
			continue
		}
		v, ok := values[col.Name]
		if !ok || v == nil {
			continue
		}
		nv, err := db.prepareColumnWrite(col, v, rowNum)
		if err != nil {
			return err
		}
		values[col.Name] = nv
	}
	if schema.Partition != nil && len(schema.Partition.Parts) > 0 {
		if err := validateRowPartitionAssignment(schema, values); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) prepareColumnWrite(col *Column, v any, rowNum int) (any, error) {
	strict := db.strictMode() || !db.sqlModeSet
	switch col.Type.Kind {
	case TypeBool, TypeTinyInt, TypeSmallInt, TypeMediumInt, TypeInt, TypeBigInt, TypeYear:
		if col.Type.Kind == TypeBool {
			n, ok := intSQL(v)
			if !ok {
				if strict {
					return nil, db.strictConvertError(1366, fmt.Sprintf("Incorrect integer value: '%v' for column '%s' at row %d", v, col.Name, rowNum))
				}
				db.addWarning("Warning", 1366, fmt.Sprintf("Incorrect integer value: '%v' for column '%s' at row %d", v, col.Name, rowNum))
				return int64(0), nil
			}
			if n != 0 && n != 1 {
				if strict {
					return nil, db.strictConvertError(1264, fmt.Sprintf("Out of range value for column '%s' at row %d", col.Name, rowNum))
				}
				db.addWarning("Warning", 1264, fmt.Sprintf("Out of range value for column '%s' at row %d", col.Name, rowNum))
				if n != 0 {
					n = 1
				}
			}
			return n, nil
		}
		if col.Unsigned {
			max, _ := unsignedKindMax(col.Type.Kind)
			u, err := uint64FromAny(v)
			if err != nil {
				if strict {
					return nil, db.strictConvertError(1264, fmt.Sprintf("Out of range value for column '%s' at row %d", col.Name, rowNum))
				}
				db.addWarning("Warning", 1264, fmt.Sprintf("Out of range value for column '%s' at row %d", col.Name, rowNum))
				return int64(0), nil
			}
			if u > max {
				if strict {
					return nil, db.strictConvertError(1264, fmt.Sprintf("Out of range value for column '%s' at row %d", col.Name, rowNum))
				}
				db.addWarning("Warning", 1264, fmt.Sprintf("Out of range value for column '%s' at row %d", col.Name, rowNum))
				if max > math.MaxInt64 {
					return uint64(max), nil
				}
				return int64(max), nil
			}
			if u > math.MaxInt64 {
				return u, nil
			}
			return int64(u), nil
		}
		minV, maxV, hasRange := signedRangeForKind(col.Type.Kind)
		if !hasRange {
			return v, nil
		}
		var n int64
		var parseOK bool
		switch x := v.(type) {
		case int64, int, int32, int16, int8, uint64, uint32, uint16, uint8, bool:
			n, parseOK = intSQL(x)
		case float64, float32:
			f, ok := floatSQL(x)
			if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
				parseOK = false
			} else {
				rn := math.Round(f)
				if rn != f {
					db.addWarning("Warning", 1265, fmt.Sprintf("Data truncated for column '%s' at row %d", col.Name, rowNum))
				}
				n = int64(rn)
				parseOK = true
			}
		case string, []byte:
			s := strings.TrimSpace(stringSQL(x))
			if s == "" {
				n, parseOK = 0, true
			} else if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
				n, parseOK = iv, true
			} else if fv, trailing, ok := parseIntPrefixFloat(s); ok && !strict {
				n = int64(fv)
				parseOK = true
				if trailing || fv != math.Trunc(fv) {
					db.addWarning("Warning", 1265, fmt.Sprintf("Data truncated for column '%s' at row %d", col.Name, rowNum))
				}
			}
		default:
			n, parseOK = intSQL(v)
		}
		if !parseOK {
			if strict {
				return nil, db.strictConvertError(1366, fmt.Sprintf("Incorrect integer value: '%v' for column '%s' at row %d", v, col.Name, rowNum))
			}
			db.addWarning("Warning", 1366, fmt.Sprintf("Incorrect integer value: '%v' for column '%s' at row %d", v, col.Name, rowNum))
			return int64(0), nil
		}
		if n < minV || n > maxV {
			if strict {
				return nil, db.strictConvertError(1264, fmt.Sprintf("Out of range value for column '%s' at row %d", col.Name, rowNum))
			}
			db.addWarning("Warning", 1264, fmt.Sprintf("Out of range value for column '%s' at row %d", col.Name, rowNum))
			if n < minV {
				n = minV
			} else {
				n = maxV
			}
		}
		return n, nil
	case TypeDecimal:
		if s, ok := v.(string); ok {
			if _, err := parseDecimalScaled(s, col.Type.Scale); err != nil {
				if strict {
					return nil, db.strictConvertError(1366, fmt.Sprintf("Incorrect decimal value: '%s' for column '%s' at row %d", s, col.Name, rowNum))
				}
				db.addWarning("Warning", 1366, fmt.Sprintf("Incorrect decimal value: '%s' for column '%s' at row %d", s, col.Name, rowNum))
				return int64(0), nil
			}
		}
		if d, ok := decimalFromAny(v); ok && d.Scale > col.Type.Scale {
			if div := pow10i64(d.Scale - col.Type.Scale); div > 0 && d.Scaled%div != 0 {
				db.addWarning("Note", 1265, fmt.Sprintf("Data truncated for column '%s' at row %d", col.Name, rowNum))
			}
		}
		return v, nil
	case TypeFloat, TypeDouble:
		switch v.(type) {
		case float64, float32, int64, int, int32, int8, bool:
			return v, nil
		case string, []byte:
			if _, ok := floatSQL(v); !ok {
				if strict {
					return nil, db.strictConvertError(1366, fmt.Sprintf("Incorrect double value: '%v' for column '%s' at row %d", stringSQL(v), col.Name, rowNum))
				}
				db.addWarning("Warning", 1366, fmt.Sprintf("Incorrect double value: '%v' for column '%s' at row %d", stringSQL(v), col.Name, rowNum))
				return int64(0), nil
			}
		}
		return v, nil
	case TypeDate, TypeDateTime:
		str, ok := v.(string)
		if !ok {
			if b, ok2 := v.([]byte); ok2 {
				str = string(b)
			} else {
				return v, nil
			}
		}
		allZero, partialZero := datePartHasZero(str)
		if allZero || partialZero {
			// Validate the time part if present for datetime zero-ish values.
			check := false
			if allZero && db.noZeroDate() {
				check = true
			}
			if partialZero && !allZero && db.noZeroInDate() {
				check = true
			}
			if allZero && partialZero && db.noZeroInDate() {
				check = true
			}
			if check {
				msg := fmt.Sprintf("Incorrect date value: '%s' for column '%s' at row %d", str, col.Name, rowNum)
				if strict {
					return nil, db.strictConvertError(1292, msg)
				}
				db.addWarning("Warning", 1292, msg)
			}
			if col.Type.Kind == TypeDate {
				return string([]byte{}) + "0000-00-00", nil
			}
			return "0000-00-00 00:00:00", nil
		}
		var perr error
		allowInvalid := db.sqlModeHas("ALLOW_INVALID_DATES")
		if col.Type.Kind == TypeDate {
			trimmed := strings.TrimSpace(str)
			if i := strings.IndexAny(trimmed, " T"); i >= 0 {
				trimmed = trimmed[:i]
			}
			if _, perr = timeParseDate(trimmed); perr != nil && allowInvalid {
				if days, ok := parseLooseDateDays(trimmed); ok {
					return days, nil
				}
			}
		} else {
			us, derr := parseDateTimeString(str)
			perr = derr
			if perr != nil && allowInvalid {
				if micros, ok := parseLooseDateTimeMicros(str); ok {
					return quantizeMicrosToFSP(micros, col.Type.Precision, db.sqlModeHas("TIME_TRUNCATE_FRACTIONAL")), nil
				}
			}
			if perr == nil && col.Type.Precision < 6 {
				return quantizeMicrosToFSP(us, col.Type.Precision, db.sqlModeHas("TIME_TRUNCATE_FRACTIONAL")), nil
			}
		}
		if perr != nil {
			msg := fmt.Sprintf("Incorrect %s value: '%s' for column '%s' at row %d", map[TypeKind]string{TypeDate: "date", TypeDateTime: "datetime"}[col.Type.Kind], str, col.Name, rowNum)
			if strict {
				return nil, db.strictConvertError(1292, msg)
			}
			db.addWarning("Warning", 1292, msg)
			if col.Type.Kind == TypeDate {
				return "0000-00-00", nil
			}
			return "0000-00-00 00:00:00", nil
		}
		return v, nil
	case TypeTime:
		if s, ok := v.(string); ok {
			if us, err := parseTimeOfDayMicros(s); err != nil {
				msg := fmt.Sprintf("Incorrect time value: '%s' for column '%s' at row %d", s, col.Name, rowNum)
				if strict {
					return nil, db.strictConvertError(1292, msg)
				}
				db.addWarning("Warning", 1292, msg)
				return int64(0), nil
			} else if col.Type.Precision < 6 {
				return quantizeMicrosToFSP(us, col.Type.Precision, db.sqlModeHas("TIME_TRUNCATE_FRACTIONAL")), nil
			}
		}
		return v, nil
	case TypeChar, TypeVarchar:
		str := stringSQL(v)
		lim := col.Type.Length
		if lim > 0 && len(str) > lim {
			if strict {
				return nil, db.strictConvertError(1406, fmt.Sprintf("column %s: value length %d exceeds %s fixed slot width %d", col.Name, len(str), col.Type.String(), lim))
			}
			db.addWarning("Warning", 1265, fmt.Sprintf("Data truncated for column '%s' at row %d", col.Name, rowNum))
			str = str[:lim]
		}
		return str, nil
	case TypeBinary, TypeVarBinary:
		b := byteSQL(v)
		lim := col.Type.Length
		if lim > 0 && len(b) > lim {
			if strict {
				return nil, db.strictConvertError(1406, fmt.Sprintf("column %s: value length %d exceeds %s fixed slot width %d", col.Name, len(b), col.Type.String(), lim))
			}
			db.addWarning("Warning", 1265, fmt.Sprintf("Data truncated for column '%s' at row %d", col.Name, rowNum))
			b = b[:lim]
		}
		return b, nil
	case TypeText:
		str := stringSQL(v)
		lim := col.Type.Width()
		if len(str) > lim {
			msg := fmt.Sprintf("Data too long for column '%s' at row %d", col.Name, rowNum)
			if strict {
				return nil, db.strictConvertError(1406, msg)
			}
			db.addWarning("Warning", 1406, msg)
			str = str[:lim]
		}
		return str, nil
	case TypeBlob:
		b := byteSQL(v)
		lim := col.Type.Width()
		if len(b) > lim {
			msg := fmt.Sprintf("Data too long for column '%s' at row %d", col.Name, rowNum)
			if strict {
				return nil, db.strictConvertError(1406, msg)
			}
			db.addWarning("Warning", 1406, msg)
			b = b[:lim]
		}
		return b, nil
	case TypeJSON:
		rawJSON := stringSQL(v)
		s, err := canonicalJSONText(rawJSON)
		if err != nil {
			msg, pos := jsonTextErrorMessage(rawJSON)
			tableCol := col.Name
			if col.schema != nil && col.schema.Name != "" {
				tableCol = col.schema.Name + "." + col.Name
			}
			return nil, db.strictConvertError(3140, fmt.Sprintf("Invalid JSON text: %q at position %d in value for column '%s'.", msg, pos, tableCol))
		}
		if len(s) > col.Type.Width() {
			return nil, db.strictConvertError(1406, fmt.Sprintf("Data too long for column '%s' at row %d", col.Name, rowNum))
		}
		return s, nil
	case TypeEnum:
		if s, ok := normalizeEnumValue(col.Type, v); ok {
			return s, nil
		}
		msg := fmt.Sprintf("Data truncated for column '%s' at row %d", col.Name, rowNum)
		if strict {
			return nil, db.strictConvertError(1265, msg)
		}
		db.addWarning("Warning", 1265, msg)
		return "", nil
	case TypeSet:
		if s, ok := normalizeSetValue(col.Type, v); ok {
			return s, nil
		}
		msg := fmt.Sprintf("Data truncated for column '%s' at row %d", col.Name, rowNum)
		if strict {
			return nil, db.strictConvertError(1265, msg)
		}
		db.addWarning("Warning", 1265, msg)
		return "", nil
	case TypeGeometry:
		s, ok := normalizeGeometryValue(col.Type, v)
		if ok {
			if col.SRID != nil {
				got := geometrySRIDOf(s)
				if got != *col.SRID {
					return nil, db.strictConvertError(3643, fmt.Sprintf("The SRID of the geometry does not match the SRID of the column '%s'. The SRID of the geometry is %d, but the SRID of the column is %d. Consider changing the SRID of the geometry or the SRID property of the column.", col.Name, got, *col.SRID))
				}
			}
			if len(s) > col.Type.Width() {
				return nil, db.strictConvertError(1406, fmt.Sprintf("Data too long for column '%s' at row %d", col.Name, rowNum))
			}
			return s, nil
		}
		msg := "Cannot get geometry object from data you send to the GEOMETRY field"
		if strict {
			return nil, db.strictConvertError(1416, msg)
		}
		db.addWarning("Warning", 1416, msg)
		return "", nil
	}
	return v, nil
}

var reLooseDate = regexp.MustCompile(`^(\d{4})-(\d{1,2})-(\d{1,2})$`)
var reLooseDateTime = regexp.MustCompile(`^(\d{4})-(\d{1,2})-(\d{1,2})[ T](\d{1,2}):(\d{1,2})(?::(\d{1,2})(?:\.(\d+))?)?$`)

// parseLooseDateDays accepts range-valid but calendar-invalid dates (for
// ALLOW_INVALID_DATES), normalizing them to the nearest calendar date for
// fixed-width storage.
func parseLooseDateDays(s string) (int64, bool) {
	m := reLooseDate.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil {
		return 0, false
	}
	y, _ := strconv.Atoi(m[1])
	mo, _ := strconv.Atoi(m[2])
	d, _ := strconv.Atoi(m[3])
	if mo < 1 || mo > 12 || d < 1 || d > 31 || y < 0 || y > 9999 {
		return 0, false
	}
	norm := time.Date(y, time.Month(mo), d, 0, 0, 0, 0, time.UTC)
	return norm.Unix() / 86400, true
}

func parseLooseDateTimeMicros(s string) (int64, bool) {
	m := reLooseDateTime.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil {
		return 0, false
	}
	y, _ := strconv.Atoi(m[1])
	mo, _ := strconv.Atoi(m[2])
	d, _ := strconv.Atoi(m[3])
	h, _ := strconv.Atoi(m[4])
	mi, _ := strconv.Atoi(m[5])
	sec := 0
	if m[6] != "" {
		sec, _ = strconv.Atoi(m[6])
	}
	if mo < 1 || mo > 12 || d < 1 || d > 31 || h > 23 || mi > 59 || sec > 59 || y < 0 || y > 9999 {
		return 0, false
	}
	frac := int64(0)
	if m[7] != "" {
		f := m[7]
		for len(f) < 6 {
			f += "0"
		}
		if len(f) > 6 {
			f = f[:6]
		}
		frac, _ = strconv.ParseInt(f, 10, 64)
	}
	norm := time.Date(y, time.Month(mo), d, h, mi, sec, int(frac*1000), time.UTC)
	return norm.UnixMicro(), true
}

func quantizeMicrosToFSP(us int64, fsp int, truncate bool) int64 {
	if fsp >= 6 {
		return us
	}
	if fsp < 0 {
		fsp = 0
	}
	div := int64(ipow10(6 - fsp))
	if truncate {
		return (us / div) * div
	}
	if us >= 0 {
		return ((us + div/2) / div) * div
	}
	return -(((-us + div/2) / div) * div)
}

func parseIntPrefixFloat(s string) (float64, bool, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, false, false
	}
	i := 0
	if s[i] == '+' || s[i] == '-' {
		i++
	}
	digits := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
		digits++
	}
	if i < len(s) && s[i] == '.' {
		j := i + 1
		frac := 0
		for j < len(s) && s[j] >= '0' && s[j] <= '9' {
			j++
			frac++
		}
		if digits > 0 || frac > 0 {
			i = j
			digits += frac
		}
	}
	if digits == 0 {
		return 0, false, false
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		j := i + 1
		if j < len(s) && (s[j] == '+' || s[j] == '-') {
			j++
		}
		expDigits := 0
		for j < len(s) && s[j] >= '0' && s[j] <= '9' {
			j++
			expDigits++
		}
		if expDigits > 0 {
			i = j
		}
	}
	f, err := strconv.ParseFloat(s[:i], 64)
	if err != nil {
		return 0, false, false
	}
	return f, true, i < len(s)
}
