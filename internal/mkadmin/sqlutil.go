package mkadmin

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/query"
)

// QuoteIdent quotes a MySQL identifier with backticks.
func QuoteIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// QuoteStringLiteral returns a single-quoted SQL string literal.
func QuoteStringLiteral(s string) string {
	var b strings.Builder
	b.WriteByte('\'')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '\'':
			b.WriteString(`\'`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		case 0:
			b.WriteString(`\0`)
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('\'')
	return b.String()
}

// SQLValueLiteral formats a Go value as a SQL literal (used for dumps).
func SQLValueLiteral(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case bool:
		if x {
			return "1"
		}
		return "0"
	case int:
		return strconv.FormatInt(int64(x), 10)
	case int8:
		return strconv.FormatInt(int64(x), 10)
	case int16:
		return strconv.FormatInt(int64(x), 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint:
		return strconv.FormatUint(uint64(x), 10)
	case uint8:
		return strconv.FormatUint(uint64(x), 10)
	case uint16:
		return strconv.FormatUint(uint64(x), 10)
	case uint32:
		return strconv.FormatUint(uint64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "NULL"
		}
		return strconv.FormatFloat(f, 'g', -1, 32)
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return "NULL"
		}
		return strconv.FormatFloat(x, 'g', -1, 64)
	case string:
		return QuoteStringLiteral(x)
	case []byte:
		return QuoteStringLiteral(string(x))
	case time.Time:
		return QuoteStringLiteral(x.Format("2006-01-02 15:04:05"))
	case fmt.Stringer:
		return QuoteStringLiteral(x.String())
	default:
		return QuoteStringLiteral(fmt.Sprint(x))
	}
}

// NormalizeValue converts engine values to JSON-friendly primitives.
func NormalizeValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case []byte:
		return string(x)
	case string, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return x
	case float32:
		return float64(x)
	case float64:
		return x
	case time.Time:
		return x.UTC().Format("2006-01-02 15:04:05")
	case fmt.Stringer:
		return x.String()
	default:
		return fmt.Sprint(x)
	}
}

func normalizeRow(cols []string, row []any) []any {
	out := make([]any, len(cols))
	for i := range cols {
		if i < len(row) {
			out[i] = NormalizeValue(row[i])
		}
	}
	return out
}

// IsReadKind reports whether a parsed statement kind is read-only.
func IsReadKind(kind string) bool {
	switch strings.ToLower(kind) {
	case "select", "with_select", "values", "explain", "explain_other", "show", "describe", "desc", "vexplain":
		return true
	}
	return false
}

// ClassifySQL parses sql and reports whether it is read-only.
func ClassifySQL(sql string) (read bool, err error) {
	st, err := query.Parse(sql)
	if err != nil {
		return false, normalizeErr(err)
	}
	return IsReadKind(st.Kind), nil
}

// SplitStatements splits a SQL script into statements, respecting quotes,
// backticks, and comments.
func SplitStatements(sql string) []string {
	var stmts []string
	var cur strings.Builder
	n := len(sql)
	flush := func() {
		s := strings.TrimSpace(cur.String())
		if StatementMeaningful(s) {
			stmts = append(stmts, s)
		}
		cur.Reset()
	}
	inSingle, inDouble, inBacktick := false, false, false
	i := 0
	for i < n {
		c := sql[i]
		if inSingle || inDouble {
			cur.WriteByte(c)
			if c == '\\' && i+1 < n {
				i++
				cur.WriteByte(sql[i])
			} else if (inSingle && c == '\'') || (inDouble && c == '"') {
				if i+1 < n && sql[i+1] == c {
					i++
					cur.WriteByte(sql[i])
				} else {
					inSingle, inDouble = false, false
				}
			}
			i++
			continue
		}
		if inBacktick {
			cur.WriteByte(c)
			if c == '`' {
				if i+1 < n && sql[i+1] == '`' {
					i++
					cur.WriteByte(sql[i])
				} else {
					inBacktick = false
				}
			}
			i++
			continue
		}
		if c == '-' && i+1 < n && sql[i+1] == '-' && (i+2 >= n || sql[i+2] == ' ' || sql[i+2] == '\t' || sql[i+2] == '\n' || sql[i+2] == '\r') {
			for i < n && sql[i] != '\n' {
				cur.WriteByte(sql[i])
				i++
			}
			continue
		}
		if c == '#' {
			for i < n && sql[i] != '\n' {
				cur.WriteByte(sql[i])
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && sql[i+1] == '*' {
			cur.WriteString("/*")
			i += 2
			for i < n {
				if sql[i] == '*' && i+1 < n && sql[i+1] == '/' {
					cur.WriteString("*/")
					i += 2
					break
				}
				cur.WriteByte(sql[i])
				i++
			}
			continue
		}
		switch c {
		case '\'':
			inSingle = true
			cur.WriteByte(c)
		case '"':
			inDouble = true
			cur.WriteByte(c)
		case '`':
			inBacktick = true
			cur.WriteByte(c)
		case ';':
			flush()
		default:
			cur.WriteByte(c)
		}
		i++
	}
	flush()
	return stmts
}

// StatementMeaningful reports whether s contains anything other than
// whitespace and comments.
func StatementMeaningful(s string) bool {
	i, n := 0, len(s)
	for i < n {
		c := s[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			i++
			continue
		}
		if c == '-' && i+1 < n && s[i+1] == '-' {
			for i < n && s[i] != '\n' {
				i++
			}
			continue
		}
		if c == '#' {
			for i < n && s[i] != '\n' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && s[i+1] == '*' {
			i += 2
			for i+1 < n && !(s[i] == '*' && s[i+1] == '/') {
				i++
			}
			if i+1 < n {
				i += 2
			}
			continue
		}
		return true
	}
	return false
}

func coerceBaseType(dataType string) string {
	dt := strings.ToLower(strings.TrimSpace(dataType))
	if i := strings.IndexByte(dt, '('); i >= 0 {
		dt = strings.TrimSpace(dt[:i])
	}
	return dt
}

func coerceIsInteger(dt string) bool {
	switch coerceBaseType(dt) {
	case "bool", "boolean", "tinyint", "smallint", "mediumint", "int", "integer", "bigint", "year":
		return true
	}
	return false
}

func coerceIsFloat(dt string) bool {
	switch coerceBaseType(dt) {
	case "float", "float4", "double", "double precision", "real", "float8", "decimal", "dec", "numeric", "fixed":
		return true
	}
	return false
}

// CoerceValue converts a JSON-provided value for a column data type.
func CoerceValue(v any, dataType string) any {
	if v == nil {
		return nil
	}
	dt := coerceBaseType(dataType)
	isInt := coerceIsInteger(dt)
	isFloat := coerceIsFloat(dt)
	switch x := v.(type) {
	case float64:
		if isInt {
			return int64(x)
		}
		return x
	case json.Number:
		if isInt {
			if i, err := x.Int64(); err == nil {
				return i
			}
		}
		if isFloat {
			if f, err := x.Float64(); err == nil {
				return f
			}
		}
		return x.String()
	case string:
		if isInt && x != "" {
			if i, err := strconv.ParseInt(x, 10, 64); err == nil {
				return i
			}
		}
		if isFloat && x != "" {
			if f, err := strconv.ParseFloat(x, 64); err == nil {
				return f
			}
		}
		return x
	default:
		return v
	}
}
