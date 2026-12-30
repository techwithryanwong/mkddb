package mkddb

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// TypeKind enumerates the SQL types supported by the engine. Every type is
// stored inline in a fixed-width row slot; TEXT/BLOB/JSON/ENUM/SET/GEOMETRY
// columns have an explicit or default fixed byte width.
type TypeKind int

const (
	TypeBool TypeKind = iota
	TypeTinyInt
	TypeSmallInt
	TypeInt
	TypeBigInt
	TypeFloat
	TypeDouble
	TypeDecimal
	TypeDate
	TypeDateTime
	TypeChar
	TypeVarchar
	TypeBinary
	TypeVarBinary
	TypeYear
	TypeTime
	TypeMediumInt
	TypeText
	TypeBlob
	TypeJSON
	TypeEnum
	TypeSet
	TypeGeometry
)

// ColumnType describes a column's SQL type. Values holds ENUM/SET labels and
// SubType records the concrete TEXT/BLOB/geometry spelling (e.g. MEDIUMTEXT,
// POINT).
type ColumnType struct {
	Kind        TypeKind `json:"-"`
	Length      int      `json:"length,omitempty"`       // CHAR/VARCHAR/BINARY/VARBINARY/TEXT/BLOB byte length
	Precision   int      `json:"precision,omitempty"`    // DECIMAL/DOUBLE precision
	Scale       int      `json:"scale,omitempty"`        // DECIMAL scale
	Values      []string `json:"values,omitempty"`       // ENUM/SET members
	SubType     string   `json:"subtype,omitempty"`      // TEXT/BLOB/geometry variant
	IsTimestamp bool     `json:"is_timestamp,omitempty"` // TIMESTAMP (stored as UTC epoch, binlogged as TIMESTAMP2)
}

const (
	fixedTextDefaultWidth = 65535
	fixedTextMaxWidth     = 16 << 20
)

func textBlobType(kind TypeKind, subtype string, width int) ColumnType {
	return ColumnType{Kind: kind, Length: width, SubType: subtype}
}

func defaultTextBlobWidth(subType string) int {
	if strings.HasPrefix(strings.ToUpper(subType), "TINY") {
		return 255
	}
	return fixedTextDefaultWidth
}

func enumFixedWidth(vals []string) int {
	max := 0
	for _, v := range vals {
		if len(v) > max {
			max = len(v)
		}
	}
	if max < 1 {
		return 1
	}
	return max
}

func setFixedWidth(vals []string) int {
	n := 0
	for i, v := range vals {
		if i > 0 {
			n++
		}
		n += len(v)
	}
	if n < 1 {
		return 1
	}
	return n
}

func parseFixedWidthArg(b string, args []int, strArgs []string, defaultW int) (int, error) {
	if len(strArgs) > 0 {
		return 0, fmt.Errorf("%s accepts a numeric fixed width only", b)
	}
	if len(args) == 0 {
		return defaultW, nil
	}
	if len(args) != 1 || args[0] <= 0 || args[0] > fixedTextMaxWidth {
		return 0, fmt.Errorf("%s fixed width must be in 1..%d", b, fixedTextMaxWidth)
	}
	return args[0], nil
}

// ParseColumnType parses a base type name and numeric arguments into ColumnType.
func ParseColumnType(base string, args []int) (ColumnType, error) {
	return ParseColumnTypeSpec(base, args, nil)
}

// ParseColumnTypeSpec parses a base type name with numeric and string
// arguments (string arguments carry ENUM/SET labels and VARCHAR(MAX)).
func ParseColumnTypeSpec(base string, args []int, strArgs []string) (ColumnType, error) {
	b := strings.ToUpper(strings.TrimSpace(base))
	switch b {
	case "BOOL", "BOOLEAN":
		if len(args) != 0 {
			return ColumnType{}, fmt.Errorf("type %s takes no arguments", b)
		}
		return ColumnType{Kind: TypeBool}, nil
	case "TINYINT":
		if len(args) > 1 {
			return ColumnType{}, fmt.Errorf("type TINYINT accepts at most a display width")
		}
		return ColumnType{Kind: TypeTinyInt}, nil
	case "SMALLINT":
		if len(args) > 1 {
			return ColumnType{}, fmt.Errorf("type SMALLINT accepts at most a display width")
		}
		return ColumnType{Kind: TypeSmallInt}, nil
	case "MEDIUMINT":
		if len(args) > 1 {
			return ColumnType{}, fmt.Errorf("type MEDIUMINT accepts at most a display width")
		}
		return ColumnType{Kind: TypeMediumInt}, nil
	case "INT", "INTEGER":
		if len(args) > 1 {
			return ColumnType{}, fmt.Errorf("type %s accepts at most a display width", b)
		}
		return ColumnType{Kind: TypeInt}, nil
	case "BIGINT":
		if len(args) > 1 {
			return ColumnType{}, fmt.Errorf("type BIGINT accepts at most a display width")
		}
		return ColumnType{Kind: TypeBigInt}, nil
	case "FLOAT4", "FLOAT":
		if len(args) > 2 {
			return ColumnType{}, fmt.Errorf("type FLOAT accepts (p) or (M,D)")
		}
		if len(args) == 1 && args[0] > 24 {
			return ColumnType{Kind: TypeDouble}, nil
		}
		return ColumnType{Kind: TypeFloat}, nil
	case "DOUBLE", "DOUBLE PRECISION", "REAL", "FLOAT8":
		if len(args) > 2 {
			return ColumnType{}, fmt.Errorf("type %s accepts (M,D) at most", b)
		}
		return ColumnType{Kind: TypeDouble}, nil
	case "DECIMAL", "DEC", "NUMERIC", "FIXED":
		if len(args) != 0 && len(args) != 1 && len(args) != 2 {
			return ColumnType{}, fmt.Errorf("%s requires (p) or (p,s)", b)
		}
		p, s := 10, 0
		if len(args) >= 1 {
			p = args[0]
		}
		if len(args) == 2 {
			s = args[1]
		}
		if p < 1 || p > 18 {
			return ColumnType{}, fmt.Errorf("DECIMAL precision must be 1..18")
		}
		if s < 0 || s > p {
			return ColumnType{}, fmt.Errorf("DECIMAL scale must be 0..p")
		}
		return ColumnType{Kind: TypeDecimal, Precision: p, Scale: s}, nil
	case "DATE":
		if len(args) != 0 {
			return ColumnType{}, fmt.Errorf("DATE takes no arguments")
		}
		return ColumnType{Kind: TypeDate}, nil
	case "DATETIME", "TIMESTAMP":
		if len(args) > 1 || (len(args) == 1 && (args[0] < 0 || args[0] > 6)) {
			return ColumnType{}, fmt.Errorf("%s accepts optional fractional precision 0..6", b)
		}
		fsp := 0
		if len(args) == 1 {
			fsp = args[0]
		}
		return ColumnType{Kind: TypeDateTime, Precision: fsp, IsTimestamp: b == "TIMESTAMP"}, nil
	case "YEAR":
		if len(args) > 1 {
			return ColumnType{}, fmt.Errorf("YEAR accepts at most a display width")
		}
		return ColumnType{Kind: TypeYear}, nil
	case "TIME":
		if len(args) > 1 || (len(args) == 1 && (args[0] < 0 || args[0] > 6)) {
			return ColumnType{}, fmt.Errorf("TIME accepts optional fractional precision 0..6")
		}
		fsp := 0
		if len(args) == 1 {
			fsp = args[0]
		}
		return ColumnType{Kind: TypeTime, Precision: fsp}, nil
	case "BIT":
		if len(args) > 1 || (len(args) == 1 && (args[0] < 1 || args[0] > 64)) {
			return ColumnType{}, fmt.Errorf("BIT accepts precision 1..64")
		}
		return ColumnType{Kind: TypeBigInt}, nil
	case "CHAR", "NCHAR", "CHARACTER", "NATIONAL CHAR", "NATIONAL CHARACTER", "VARCHAR", "NVARCHAR", "CHARACTER VARYING", "NATIONAL VARCHAR", "LONG VARCHAR":
		isVarchar := strings.Contains(b, "VARCHAR") || strings.HasPrefix(b, "NCHAR") && strings.HasPrefix(b, "NVARCHAR") || strings.HasPrefix(b, "CHARACTER VARYING") || strings.HasPrefix(b, "NATIONAL VARCHAR") || strings.HasPrefix(b, "LONG VARCHAR")
		if len(strArgs) == 1 && strings.EqualFold(strings.TrimSpace(strArgs[0]), "MAX") && isVarchar && len(args) == 0 {
			return textBlobType(TypeText, "LONGTEXT", defaultTextBlobWidth("LONGTEXT")), nil
		}
		if len(strArgs) > 0 {
			return ColumnType{}, fmt.Errorf("%s accepts numeric length arguments only", b)
		}
		if len(args) == 0 {
			if b == "LONG VARCHAR" {
				return textBlobType(TypeText, "MEDIUMTEXT", defaultTextBlobWidth("MEDIUMTEXT")), nil
			}
			if isVarchar {
				return ColumnType{}, fmt.Errorf("%s requires a single length in 1..65535", b)
			}
			return ColumnType{Kind: TypeChar, Length: 1}, nil
		}
		lenLimit := 65535
		if len(args) != 1 || args[0] <= 0 || args[0] > lenLimit {
			return ColumnType{}, fmt.Errorf("%s requires a single length in 1..65535", b)
		}
		k := TypeChar
		if isVarchar {
			k = TypeVarchar
		}
		return ColumnType{Kind: k, Length: args[0]}, nil
	case "BINARY", "VARBINARY", "LONG VARBINARY":
		if len(strArgs) == 1 && strings.EqualFold(strings.TrimSpace(strArgs[0]), "MAX") && len(args) == 0 && b != "BINARY" {
			return textBlobType(TypeBlob, "LONGBLOB", defaultTextBlobWidth("LONGBLOB")), nil
		}
		if len(strArgs) > 0 {
			return ColumnType{}, fmt.Errorf("%s accepts numeric length arguments only", b)
		}
		if len(args) == 0 {
			if b == "BINARY" {
				return ColumnType{Kind: TypeBinary, Length: 1}, nil
			}
			if b == "LONG VARBINARY" {
				return textBlobType(TypeBlob, "MEDIUMBLOB", defaultTextBlobWidth("MEDIUMBLOB")), nil
			}
			return ColumnType{}, fmt.Errorf("%s requires a single length in 1..65535", b)
		}
		lenLimit := 65535
		if len(args) != 1 || args[0] <= 0 || args[0] > lenLimit {
			return ColumnType{}, fmt.Errorf("%s requires a single length in 1..65535", b)
		}
		k := TypeBinary
		if strings.HasPrefix(b, "VARBINARY") || b == "LONG VARBINARY" {
			k = TypeVarBinary
		}
		return ColumnType{Kind: k, Length: args[0]}, nil
	case "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT":
		width, err := parseFixedWidthArg(b, args, strArgs, defaultTextBlobWidth(b))
		if err != nil {
			return ColumnType{}, err
		}
		return textBlobType(TypeText, b, width), nil
	case "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB":
		width, err := parseFixedWidthArg(b, args, strArgs, defaultTextBlobWidth(b))
		if err != nil {
			return ColumnType{}, err
		}
		return textBlobType(TypeBlob, b, width), nil
	case "JSON":
		width, err := parseFixedWidthArg(b, args, strArgs, fixedTextDefaultWidth)
		if err != nil {
			return ColumnType{}, err
		}
		return ColumnType{Kind: TypeJSON, Length: width}, nil
	case "ENUM", "SET":
		if len(args) > 0 {
			return ColumnType{}, fmt.Errorf("%s requires quoted string members", b)
		}
		if len(strArgs) == 0 {
			return ColumnType{}, fmt.Errorf("%s requires at least one member", b)
		}
		if b == "SET" && len(strArgs) > 64 {
			return ColumnType{}, fmt.Errorf("SET column cannot have more then 64 members")
		}
		if b == "ENUM" && len(strArgs) > 65535 {
			return ColumnType{}, fmt.Errorf("ENUM column cannot have more then 65535 members")
		}
		kind := TypeEnum
		width := enumFixedWidth(strArgs)
		if b == "SET" {
			kind = TypeSet
			width = setFixedWidth(strArgs)
		}
		vals := append([]string(nil), strArgs...)
		return ColumnType{Kind: kind, Length: width, Values: vals, SubType: b}, nil
	case "GEOMETRY", "GEOMCOLLECTION", "GEOMETRYCOLLECTION", "POINT", "LINESTRING", "POLYGON", "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON":
		width, err := parseFixedWidthArg(b, args, strArgs, fixedTextDefaultWidth)
		if err != nil {
			return ColumnType{}, err
		}
		return ColumnType{Kind: TypeGeometry, Length: width, SubType: b}, nil
	default:
		return ColumnType{}, fmt.Errorf("unknown column type %q", base)
	}
}

// Width returns the fixed byte width of the type.
func (t ColumnType) Width() int {
	switch t.Kind {
	case TypeBool, TypeTinyInt:
		return 1
	case TypeSmallInt, TypeYear:
		return 2
	case TypeInt, TypeMediumInt, TypeFloat, TypeDate:
		return 4
	case TypeBigInt, TypeDouble, TypeDecimal, TypeDateTime, TypeTime:
		return 8
	case TypeChar, TypeVarchar, TypeBinary, TypeVarBinary:
		return t.Length
	case TypeText, TypeBlob:
		if t.Length > 0 {
			return t.Length
		}
		return defaultTextBlobWidth(t.SubType)
	case TypeJSON, TypeGeometry:
		if t.Length > 0 {
			return t.Length
		}
		return fixedTextDefaultWidth
	case TypeEnum:
		if t.Length > 0 {
			return t.Length
		}
		return enumFixedWidth(t.Values)
	case TypeSet:
		if t.Length > 0 {
			return t.Length
		}
		return setFixedWidth(t.Values)
	}
	return 0
}

func (k TypeKind) isTextFamily() bool {
	switch k {
	case TypeText, TypeBlob, TypeJSON, TypeEnum, TypeSet, TypeGeometry:
		return true
	}
	return false
}

// isTextFamily reports whether this column is one of the fixed-width
// TEXT/BLOB/JSON/ENUM/SET/GEOMETRY types.
func (t ColumnType) isTextFamily() bool {
	return t.Kind.isTextFamily()
}

// IsCharacter reports whether the type carries a character set/collation.
func (t ColumnType) IsCharacter() bool {
	switch t.Kind {
	case TypeChar, TypeVarchar, TypeText, TypeEnum, TypeSet:
		return true
	}
	return false
}

// IsInteger reports whether the type is an integer family type.
func (t ColumnType) IsInteger() bool {
	switch t.Kind {
	case TypeBool, TypeTinyInt, TypeSmallInt, TypeMediumInt, TypeInt, TypeBigInt:
		return true
	}
	return false
}

// IsNumeric reports whether values compare/order numerically.
func (t ColumnType) IsNumeric() bool {
	return t.IsInteger() || t.Kind == TypeFloat || t.Kind == TypeDouble || t.Kind == TypeDecimal
}

// IsBinary reports whether the type compares as binary data.
func (t ColumnType) IsBinary() bool {
	return t.Kind == TypeBinary || t.Kind == TypeVarBinary || t.Kind == TypeBlob || t.Kind == TypeGeometry
}

// String returns the canonical SQL type name.
func (t ColumnType) String() string {
	switch t.Kind {
	case TypeBool:
		return "BOOL"
	case TypeTinyInt:
		return "TINYINT"
	case TypeSmallInt:
		return "SMALLINT"
	case TypeMediumInt:
		return "MEDIUMINT"
	case TypeInt:
		return "INT"
	case TypeBigInt:
		return "BIGINT"
	case TypeFloat:
		return "FLOAT"
	case TypeDouble:
		return "DOUBLE"
	case TypeDecimal:
		if t.Scale > 0 || t.Precision > 0 {
			return fmt.Sprintf("DECIMAL(%d,%d)", t.Precision, t.Scale)
		}
		return "DECIMAL"
	case TypeDate:
		return "DATE"
	case TypeDateTime:
		base := "DATETIME"
		if t.IsTimestamp {
			base = "TIMESTAMP"
		}
		if t.Precision > 0 {
			return fmt.Sprintf("%s(%d)", base, t.Precision)
		}
		return base
	case TypeYear:
		return "YEAR"
	case TypeTime:
		if t.Precision > 0 {
			return fmt.Sprintf("TIME(%d)", t.Precision)
		}
		return "TIME"
	case TypeChar:
		return fmt.Sprintf("CHAR(%d)", t.Length)
	case TypeVarchar:
		return fmt.Sprintf("VARCHAR(%d)", t.Length)
	case TypeBinary:
		return fmt.Sprintf("BINARY(%d)", t.Length)
	case TypeVarBinary:
		return fmt.Sprintf("VARBINARY(%d)", t.Length)
	case TypeText:
		base := t.SubType
		if base == "" {
			base = "TEXT"
		}
		if t.Length > 0 && t.Length != defaultTextBlobWidth(base) {
			return fmt.Sprintf("%s(%d)", base, t.Length)
		}
		return base
	case TypeBlob:
		base := t.SubType
		if base == "" {
			base = "BLOB"
		}
		if t.Length > 0 && t.Length != defaultTextBlobWidth(base) {
			return fmt.Sprintf("%s(%d)", base, t.Length)
		}
		return base
	case TypeJSON:
		if t.Length > 0 && t.Length != fixedTextDefaultWidth {
			return fmt.Sprintf("JSON(%d)", t.Length)
		}
		return "JSON"
	case TypeEnum:
		return "ENUM(" + formatTypeValueList(t.Values) + ")"
	case TypeSet:
		return "SET(" + formatTypeValueList(t.Values) + ")"
	case TypeGeometry:
		base := t.SubType
		if base == "" {
			base = "GEOMETRY"
		}
		if t.Length > 0 && t.Length != fixedTextDefaultWidth {
			return fmt.Sprintf("%s(%d)", base, t.Length)
		}
		return base
	}
	return "UNKNOWN"
}

func quoteTypeLabel(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "'", "''")
	return "'" + v + "'"
}

func formatTypeValueList(vals []string) string {
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = quoteTypeLabel(v)
	}
	return strings.Join(parts, ",")
}

func (t ColumnType) MarshalJSON() ([]byte, error) { return json.Marshal(t.String()) }

func (t *ColumnType) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	parsed, err := ParseTypeString(s)
	if err != nil {
		return err
	}
	*t = parsed
	return nil
}

// ParseTypeString parses canonical type strings such as "VARCHAR(32)" or
// "ENUM('a','b')".
func ParseTypeString(s string) (ColumnType, error) {
	s = strings.TrimSpace(s)
	i := strings.IndexByte(s, '(')
	if i < 0 {
		return ParseColumnType(s, nil)
	}
	rest := strings.TrimSpace(s[i+1:])
	if !strings.HasSuffix(rest, ")") {
		return ColumnType{}, fmt.Errorf("invalid type string %q", s)
	}
	base := strings.TrimSpace(s[:i])
	inner := rest[:len(rest)-1]
	parts, err := splitTypeArgs(inner)
	if err != nil {
		return ColumnType{}, fmt.Errorf("invalid type string %q: %w", s, err)
	}
	var args []int
	var strArgs []string
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			return ColumnType{}, fmt.Errorf("invalid type string %q: empty argument", s)
		}
		if p[0] == '\'' || p[0] == '"' {
			v, err := parseQuotedTypeArg(p)
			if err != nil {
				return ColumnType{}, fmt.Errorf("invalid type string %q: %w", s, err)
			}
			strArgs = append(strArgs, v)
			continue
		}
		n, err := strconv.Atoi(p)
		if err != nil {
			strArgs = append(strArgs, p)
			continue
		}
		args = append(args, n)
	}
	return ParseColumnTypeSpec(base, args, strArgs)
}

func splitTypeArgs(inner string) ([]string, error) {
	if strings.TrimSpace(inner) == "" {
		return nil, nil
	}
	var parts []string
	var cur strings.Builder
	var quote byte
	depth := 0
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		if quote != 0 {
			cur.WriteByte(c)
			if c == '\\' && i+1 < len(inner) {
				i++
				cur.WriteByte(inner[i])
				continue
			}
			if c == quote {
				if i+1 < len(inner) && inner[i+1] == quote {
					i++
					cur.WriteByte(inner[i])
					continue
				}
				quote = 0
			}
			continue
		}
		switch c {
		case '\'', '"':
			quote = c
			cur.WriteByte(c)
		case '(':
			depth++
			cur.WriteByte(c)
		case ')':
			if depth > 0 {
				depth--
			}
			cur.WriteByte(c)
		case ',':
			if depth == 0 {
				parts = append(parts, cur.String())
				cur.Reset()
				continue
			}
			cur.WriteByte(c)
		default:
			cur.WriteByte(c)
		}
	}
	if quote != 0 {
		return nil, fmt.Errorf("unterminated quoted type argument")
	}
	parts = append(parts, cur.String())
	return parts, nil
}

func parseQuotedTypeArg(p string) (string, error) {
	q := p[0]
	if len(p) < 2 || p[len(p)-1] != q {
		return "", fmt.Errorf("unterminated type argument %q", p)
	}
	body := p[1 : len(p)-1]
	var b strings.Builder
	for i := 0; i < len(body); i++ {
		c := body[i]
		if c == '\\' && i+1 < len(body) {
			i++
			b.WriteByte(body[i])
			continue
		}
		if c == q {
			if i+1 < len(body) && body[i+1] == q {
				b.WriteByte(q)
				i++
				continue
			}
			return "", fmt.Errorf("unexpected quote in type argument %q", p)
		}
		b.WriteByte(c)
	}
	return b.String(), nil
}

// EncodeValue encodes a Go value into the fixed-width representation.
func EncodeValue(t ColumnType, v any) ([]byte, error) {
	buf := make([]byte, t.Width())
	switch t.Kind {
	case TypeBool:
		n, err := toInt64(v)
		if err != nil {
			return nil, fmt.Errorf("BOOL expects bool/integer: %w", err)
		}
		if n != 0 && n != 1 {
			return nil, fmt.Errorf("BOOL value must be 0 or 1, got %d", n)
		}
		buf[0] = byte(n)
	case TypeTinyInt:
		n, err := toInt64(v)
		if err != nil {
			return nil, err
		}
		if n < math.MinInt8 || n > math.MaxInt8 {
			return nil, fmt.Errorf("TINYINT out of range: %d", n)
		}
		buf[0] = byte(int8(n))
	case TypeSmallInt:
		n, err := toInt64(v)
		if err != nil {
			return nil, err
		}
		if n < math.MinInt16 || n > math.MaxInt16 {
			return nil, fmt.Errorf("SMALLINT out of range: %d", n)
		}
		binary.LittleEndian.PutUint16(buf, uint16(int16(n)))
	case TypeYear:
		n, err := toInt64(v)
		if err != nil {
			return nil, err
		}
		if n != 0 && (n < 1901 || n > 2155) {
			return nil, fmt.Errorf("YEAR out of range: %d", n)
		}
		binary.LittleEndian.PutUint16(buf, uint16(n))
	case TypeMediumInt:
		n, err := toInt64(v)
		if err != nil {
			return nil, err
		}
		if n < -8388608 || n > 8388607 {
			return nil, fmt.Errorf("MEDIUMINT out of range: %d", n)
		}
		binary.LittleEndian.PutUint32(buf, uint32(int32(n)))
	case TypeInt:
		n, err := toInt64(v)
		if err != nil {
			return nil, err
		}
		if n < math.MinInt32 || n > math.MaxInt32 {
			return nil, fmt.Errorf("INT out of range: %d", n)
		}
		binary.LittleEndian.PutUint32(buf, uint32(int32(n)))
	case TypeBigInt:
		n, err := toInt64(v)
		if err != nil {
			return nil, err
		}
		binary.LittleEndian.PutUint64(buf, uint64(n))
	case TypeTime:
		switch x := v.(type) {
		case int64:
			binary.LittleEndian.PutUint64(buf, uint64(x))
		case int:
			binary.LittleEndian.PutUint64(buf, uint64(int64(x)))
		case string:
			micros, err := parseTimeOfDayMicros(x)
			if err != nil {
				return nil, err
			}
			binary.LittleEndian.PutUint64(buf, uint64(micros))
		default:
			return nil, fmt.Errorf("TIME expects int microseconds or HH:MM:SS string, got %T", v)
		}
	case TypeFloat:
		f, err := toFloat64(v)
		if err != nil {
			return nil, err
		}
		binary.LittleEndian.PutUint32(buf, math.Float32bits(float32(f)))
	case TypeDouble:
		f, err := toFloat64(v)
		if err != nil {
			return nil, err
		}
		binary.LittleEndian.PutUint64(buf, math.Float64bits(f))
	case TypeDecimal:
		scale := math.Pow10(t.Scale)
		var scaled int64
		if d, ok := v.(Decimal); ok {
			if d.Scale <= t.Scale {
				mul := pow10i64(t.Scale - d.Scale)
				if mul == 0 {
					return nil, fmt.Errorf("DECIMAL scale overflow")
				}
				scaled = d.Scaled * mul
			} else {
				div := pow10i64(d.Scale - t.Scale)
				if div == 0 {
					return nil, fmt.Errorf("DECIMAL scale overflow")
				}
				scaled = d.Scaled / div
			}
		} else if s, ok := v.(string); ok {
			n, err := parseDecimalScaled(s, t.Scale)
			if err != nil {
				return nil, err
			}
			scaled = n
		} else {
			f, err := toFloat64(v)
			if err != nil {
				return nil, err
			}
			scaled = int64(math.Round(f * scale))
		}
		max := math.Pow10(t.Precision) - 1
		if math.Abs(float64(scaled)) > max+1e-9 {
			return nil, fmt.Errorf("DECIMAL(%d,%d) overflow: %v", t.Precision, t.Scale, v)
		}
		binary.LittleEndian.PutUint64(buf, uint64(scaled))
	case TypeDate:
		switch x := v.(type) {
		case int64:
			binary.LittleEndian.PutUint32(buf, uint32(int32(x)))
		case int:
			binary.LittleEndian.PutUint32(buf, uint32(int32(x)))
		case string:
			if isZeroDateString(x) {
				z := int32(zeroDateSentinel)
				binary.LittleEndian.PutUint32(buf, uint32(z))
				break
			}
			tm, err := timeParseDate(strings.TrimSpace(strings.SplitN(strings.TrimSpace(x), " ", 2)[0]))
			if err != nil {
				return nil, fmt.Errorf("DATE expects int days or YYYY-MM-DD: %w", err)
			}
			days := int32(tm.UTC().Unix() / 86400)
			binary.LittleEndian.PutUint32(buf, uint32(days))
		default:
			return nil, fmt.Errorf("unsupported DATE value %T", v)
		}
	case TypeDateTime:
		switch x := v.(type) {
		case int64:
			binary.LittleEndian.PutUint64(buf, uint64(x))
		case int:
			binary.LittleEndian.PutUint64(buf, uint64(int64(x)))
		case string:
			us, err := parseDateTimeString(x)
			if err != nil {
				return nil, fmt.Errorf("DATETIME expects int microseconds or timestamp string: %w", err)
			}
			binary.LittleEndian.PutUint64(buf, uint64(us))
		default:
			return nil, fmt.Errorf("unsupported DATETIME value %T", v)
		}
	case TypeChar, TypeVarchar:
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("%s expects string, got %T", t.String(), v)
		}
		if len(s) > t.Length {
			return nil, fmt.Errorf("value length %d exceeds %s fixed slot width %d", len(s), t.String(), t.Length)
		}
		copy(buf, []byte(s))
	case TypeBinary, TypeVarBinary:
		var b []byte
		switch x := v.(type) {
		case []byte:
			b = x
		case string:
			b = []byte(x)
		default:
			return nil, fmt.Errorf("%s expects bytes/string, got %T", t.String(), v)
		}
		if len(b) > t.Length {
			return nil, fmt.Errorf("value length %d exceeds %s fixed slot width %d", len(b), t.String(), t.Length)
		}
		copy(buf, b)
	case TypeText, TypeBlob, TypeJSON, TypeEnum, TypeSet, TypeGeometry:
		data, err := varValueBytes(t, v)
		if err != nil {
			return nil, err
		}
		return encodeFixedVarSlot(t, data)
	default:
		return nil, fmt.Errorf("cannot encode unknown type")
	}
	return buf, nil
}

// DecodeValue decodes a fixed-width representation into a Go value.
func DecodeValue(t ColumnType, b []byte) (any, error) {
	if len(b) < t.Width() {
		return nil, fmt.Errorf("short field buffer for %s: %d < %d", t.String(), len(b), t.Width())
	}
	switch t.Kind {
	case TypeBool:
		if b[0] > 1 {
			return nil, fmt.Errorf("invalid BOOL byte %d", b[0])
		}
		return int64(b[0]), nil
	case TypeTinyInt:
		return int64(int8(b[0])), nil
	case TypeSmallInt:
		return int64(int16(binary.LittleEndian.Uint16(b))), nil
	case TypeYear:
		return int64(binary.LittleEndian.Uint16(b)), nil
	case TypeMediumInt:
		return int64(int32(binary.LittleEndian.Uint32(b))), nil
	case TypeInt:
		return int64(int32(binary.LittleEndian.Uint32(b))), nil
	case TypeBigInt:
		return int64(binary.LittleEndian.Uint64(b)), nil
	case TypeTime:
		return int64(binary.LittleEndian.Uint64(b)), nil
	case TypeFloat:
		return float64(math.Float32frombits(binary.LittleEndian.Uint32(b))), nil
	case TypeDouble:
		return math.Float64frombits(binary.LittleEndian.Uint64(b)), nil
	case TypeDecimal:
		scaled := int64(binary.LittleEndian.Uint64(b))
		if t.Precision > 15 {
			return Decimal{Scaled: scaled, Scale: t.Scale, Precision: t.Precision}, nil
		}
		return float64(scaled) / math.Pow10(t.Scale), nil
	case TypeDate:
		d := int64(int32(binary.LittleEndian.Uint32(b)))
		if d == int64(zeroDateSentinel) {
			return int64(0), nil
		}
		return d, nil
	case TypeDateTime:
		return int64(binary.LittleEndian.Uint64(b)), nil
	case TypeChar, TypeVarchar:
		end := len(b)
		for end > 0 && b[end-1] == 0 {
			end--
		}
		return string(b[:end]), nil
	case TypeBinary, TypeVarBinary:
		out := make([]byte, len(b))
		copy(out, b)
		return out, nil
	case TypeText, TypeBlob, TypeJSON, TypeEnum, TypeSet, TypeGeometry:
		data, err := decodeFixedVarSlot(t, b)
		if err != nil {
			return nil, err
		}
		return varValueFromBytes(t, data), nil
	}
	return nil, fmt.Errorf("cannot decode unknown type")
}

func toInt64(v any) (int64, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case int:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case uint64:
		if x > math.MaxInt64 {
			return 0, fmt.Errorf("unsigned integer overflow: %d", x)
		}
		return int64(x), nil
	case Decimal:
		f := x.Float64()
		if math.Trunc(f) != f {
			return 0, fmt.Errorf("expected integer, got %v", f)
		}
		return int64(f), nil
	case float64:
		if math.Trunc(x) != x {
			return 0, fmt.Errorf("expected integer, got %v", x)
		}
		return int64(x), nil
	case bool:
		if x {
			return 1, nil
		}
		return 0, nil
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid integer string %q", x)
		}
		return n, nil
	default:
		return 0, fmt.Errorf("expected integer, got %T", v)
	}
}

func toFloat64(v any) (float64, error) {
	switch x := v.(type) {
	case Decimal:
		return x.Float64(), nil
	case float64:
		return x, nil
	case float32:
		return float64(x), nil
	case int64:
		return float64(x), nil
	case int:
		return float64(x), nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		if err != nil {
			return 0, fmt.Errorf("invalid numeric string %q", x)
		}
		return f, nil
	default:
		return 0, fmt.Errorf("expected number, got %T", v)
	}
}

func parseTimeOfDayMicros(s string) (int64, error) {
	s = strings.TrimSpace(s)
	neg := false
	if strings.HasPrefix(s, "-") {
		neg = true
		s = s[1:]
	}
	parts := strings.SplitN(s, ".", 2)
	hms := strings.Split(parts[0], ":")
	if len(hms) < 2 || len(hms) > 3 {
		return 0, fmt.Errorf("TIME expects HH:MM:SS, got %q", s)
	}
	h, _ := strconv.ParseInt(hms[0], 10, 64)
	m, _ := strconv.ParseInt(hms[1], 10, 64)
	sec := int64(0)
	if len(hms) == 3 {
		sec, _ = strconv.ParseInt(hms[2], 10, 64)
	}
	micros := ((h*60+m)*60 + sec) * 1_000_000
	if len(parts) == 2 {
		frac := parts[1]
		for len(frac) < 6 {
			frac += "0"
		}
		if len(frac) > 6 {
			frac = frac[:6]
		}
		u, _ := strconv.ParseInt(frac, 10, 64)
		micros += u
	}
	if neg {
		micros = -micros
	}
	return micros, nil
}
