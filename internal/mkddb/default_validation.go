package mkddb

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

func invalidDefaultValueError(column string) error {
	return &mysqlDiagnosticError{code: 1067, state: "42000", message: fmt.Sprintf("Invalid default value for '%s'", column)}
}

// validateSchemaDefaults verifies literal column DEFAULT values against their
// column type, matching MySQL's 1067 invalid-default diagnostic. Non-literal
// expression defaults that cannot be statically evaluated are left untouched.
func (db *DB) validateSchemaDefaults(s *Schema) error {
	if db == nil || s == nil {
		return nil
	}
	for i := range s.Columns {
		col := &s.Columns[i]
		if !col.HasDefault || strings.TrimSpace(col.DefaultSQL) == "" {
			continue
		}
		v, err := evalSQLExpr(newEvalCtx(db, nil, nil), col.DefaultSQL)
		if err != nil {
			continue
		}
		if v == nil {
			if !col.Nullable {
				return invalidDefaultValueError(col.Name)
			}
			continue
		}
		if !defaultValueValidForColumn(col, v) {
			return invalidDefaultValueError(col.Name)
		}
	}
	return nil
}

func defaultValueValidForColumn(col *Column, v any) bool {
	switch col.Type.Kind {
	case TypeBool, TypeTinyInt, TypeSmallInt, TypeMediumInt, TypeInt, TypeBigInt, TypeYear:
		n, ok := intSQL(v)
		if !ok {
			return false
		}
		if col.Unsigned && n < 0 {
			return false
		}
		minV, maxV, hasRange := signedRangeForKind(col.Type.Kind)
		if hasRange && col.Type.Kind != TypeBool {
			if col.Unsigned {
				if n < 0 {
					return false
				}
			} else if n < minV || n > maxV {
				return false
			}
		}
		return true
	case TypeFloat, TypeDouble:
		_, ok := floatSQL(v)
		return ok
	case TypeDecimal:
		d, ok := decimalFromAny(v)
		if !ok {
			return false
		}
		if d.Scale != col.Type.Scale {
			d = decimalQuantize(d, col.Type.Scale)
		}
		p := col.Type.Precision
		if p <= 0 {
			p = 10
		}
		max := pow10i64(p) - 1
		if max <= 0 {
			return true
		}
		return d.Scaled <= max && d.Scaled >= -max
	case TypeChar, TypeVarchar, TypeText:
		s := stringSQL(v)
		limit := col.Type.Length
		if limit <= 0 {
			limit = col.Type.Width()
		}
		return utf8.RuneCountInString(s) <= limit
	case TypeBinary, TypeVarBinary, TypeBlob:
		s := stringSQL(v)
		limit := col.Type.Length
		if limit <= 0 {
			limit = col.Type.Width()
		}
		return len(s) <= limit
	case TypeDate, TypeDateTime, TypeTime:
		_, ok := parseTimeSQL(v)
		return ok
	case TypeJSON:
		_, err := canonicalJSONText(stringSQL(v))
		return err == nil
	case TypeEnum:
		_, ok := normalizeEnumValue(col.Type, v)
		return ok
	case TypeSet:
		_, ok := normalizeSetValue(col.Type, v)
		return ok
	case TypeGeometry:
		s, ok := v.(string)
		if !ok {
			return true
		}
		_, valid := normalizeGeometryValue(col.Type, s)
		return valid
	}
	return true
}
