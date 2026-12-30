package mkddb

import (
	"strings"

	"world.local/playground/internal/mkddb/query"
)

func schemaResultMeta(s *Schema, names []string) []ColumnMeta {
	if s == nil {
		return nil
	}
	out := make([]ColumnMeta, len(names))
	for i, name := range names {
		out[i] = ColumnMeta{Name: name, OrgName: name, Table: s.Name, OrgTable: s.Name}
		if col := s.ColumnByName(strings.ToLower(name)); col != nil {
			out[i] = ColumnMeta{
				Table: s.Name, OrgTable: s.Name, Name: name, OrgName: col.Name,
				Type: col.Type, HasType: true, Unsigned: col.Unsigned, Collation: col.Collation,
				Nullable: col.Nullable, Primary: col.Primary, Unique: col.Unique,
			}
		}
	}
	return out
}

func columnMetaFromColumn(c Column) ColumnMeta {
	return ColumnMeta{
		Name: c.Name, OrgName: c.Name, Type: c.Type, HasType: true, Unsigned: c.Unsigned,
		Collation: c.Collation, Nullable: c.Nullable, Primary: c.Primary, Unique: c.Unique,
	}
}

// DescribeStatementColumns derives result-column metadata for a prepared
// statement without executing it (best-effort for simple single-table SELECTs).
func (db *DB) DescribeStatementColumns(st *query.Statement) []ColumnMeta {
	if st == nil || st.Select == nil || db == nil {
		return nil
	}
	sel := st.Select
	type tblInfo struct {
		name  string
		alias string
	}
	var tables []tblInfo
	switch from := sel.From.(type) {
	case *query.TableName:
		if from != nil {
			tables = append(tables, tblInfo{name: cleanTableToken(from.Name), alias: strings.ToLower(from.Alias)})
		}
	case *query.JoinedTable:
		var walk func(query.TableExpr)
		walk = func(te query.TableExpr) {
			switch x := te.(type) {
			case *query.TableName:
				if x != nil {
					tables = append(tables, tblInfo{name: cleanTableToken(x.Name), alias: strings.ToLower(x.Alias)})
				}
			case *query.JoinedTable:
				walk(x.Left)
				walk(x.Right)
			}
		}
		walk(from)
	default:
		if sel.Table != "" {
			tables = append(tables, tblInfo{name: cleanTableToken(sel.Table), alias: cleanTableToken(sel.Table)})
		}
	}
	if len(tables) == 0 {
		return nil
	}
	schemas := make([]*Schema, len(tables))
	db.mu.RLock()
	for i, ti := range tables {
		if si, ok := db.lookupSchemaLocked(ti.name); ok {
			cp := *si
			schemas[i] = &cp
		}
	}
	db.mu.RUnlock()
	var src relation
	for i, table := range tables {
		if schemas[i] == nil {
			continue
		}
		alias := table.alias
		if alias == "" {
			alias = table.name
		}
		src.cols = append(src.cols, schemaRelColumnsFor(schemas[i], alias, nil)...)
	}
	items := sel.Items
	if len(items) == 0 {
		if sel.Star {
			items = []query.SelectItem{{Star: true}}
		} else {
			for _, c := range sel.Columns {
				items = append(items, query.SelectItem{Expr: &query.ColumnRef{Name: c}})
			}
		}
	}
	var out []ColumnMeta
	for _, it := range items {
		if it.Star {
			qual := ""
			if len(it.Qualifiers) > 0 {
				qual = strings.ToLower(it.Qualifiers[len(it.Qualifiers)-1])
			}
			for i, ti := range tables {
				if qual != "" && qual != ti.alias && qual != ti.name {
					continue
				}
				s := schemas[i]
				if s == nil {
					continue
				}
				for _, c := range s.Columns {
					m := columnMetaFromColumn(c)
					m.Table = ti.alias
					m.OrgTable = s.Name
					out = append(out, m)
				}
			}
			continue
		}
		name := it.Alias
		if !it.HasAlias {
			name = exprDisplayName(it.Expr)
		}
		meta := ColumnMeta{Name: name, OrgName: name}
		if cr, ok := it.Expr.(*query.ColumnRef); ok {
			qual := ""
			if len(cr.Qualifiers) > 0 {
				qual = strings.ToLower(cr.Qualifiers[len(cr.Qualifiers)-1])
			}
			for i, ti := range tables {
				if qual != "" && qual != ti.alias && qual != ti.name {
					continue
				}
				s := schemas[i]
				if s == nil {
					continue
				}
				if col := s.ColumnByName(strings.ToLower(cr.Name)); col != nil {
					meta = columnMetaFromColumn(*col)
					meta.Table = ti.alias
					meta.OrgTable = s.Name
					meta.Name = name
					meta.OrgName = col.Name
					break
				}
			}
		}
		if !meta.HasType {
			db.mu.RLock()
			meta.Type, meta.HasType = db.scalarSubqueryColumnType(it.Expr)
			if !meta.HasType {
				meta.Type, meta.HasType = averageColumnType(db, &src, it.Expr)
			}
			db.mu.RUnlock()
			meta.Nullable = meta.HasType
		}
		out = append(out, meta)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// scalarSubqueryColumnType resolves a single base-table column without executing the subquery.
func (db *DB) scalarSubqueryColumnType(expr query.Expr) (ColumnType, bool) {
	sub, ok := expr.(*query.SubqueryExpr)
	if !ok || sub.Query == nil || sub.Query.With != nil || len(sub.Query.Unions) != 0 || len(sub.Query.Items) != 1 {
		return ColumnType{}, false
	}
	table, ok := sub.Query.From.(*query.TableName)
	if !ok {
		return ColumnType{}, false
	}
	schema, ok := db.lookupSchemaLocked(cleanTableToken(table.Name))
	if !ok || len(table.ColumnAliases) != 0 {
		return ColumnType{}, false
	}
	projection := sub.Query.Items[0].Expr
	switch ref := projection.(type) {
	case *query.ColumnRef:
		if n := len(ref.Qualifiers); n > 0 {
			qualifier := ref.Qualifiers[n-1]
			if !strings.EqualFold(qualifier, table.Name) && !strings.EqualFold(qualifier, table.Alias) {
				return ColumnType{}, false
			}
		}
		return schemaExprColumnType(schema, ref)
	case *query.FuncCall:
		alias := table.Alias
		if alias == "" {
			alias = table.Name
		}
		src := &relation{cols: schemaRelColumnsFor(schema, alias, nil)}
		if strings.EqualFold(ref.Name, "AVG") {
			return averageColumnType(db, src, projection)
		}
		if t, ok := exprColumnTypeForSource(src, projection); ok {
			return t, true
		}
	}
	return ColumnType{}, false
}

func averageColumnType(db *DB, src *relation, expr query.Expr) (ColumnType, bool) {
	fc, ok := expr.(*query.FuncCall)
	if !ok || !strings.EqualFold(fc.Name, "AVG") || len(fc.Args) != 1 {
		return ColumnType{}, false
	}
	input, ok := exprColumnTypeForSource(src, fc.Args[0])
	if !ok {
		return ColumnType{}, false
	}
	if input.Kind == TypeDouble || input.Kind == TypeFloat {
		return ColumnType{Kind: TypeDouble}, true
	}
	precision := input.Precision
	switch input.Kind {
	case TypeBool, TypeTinyInt:
		precision = 3
	case TypeSmallInt:
		precision = 5
	case TypeMediumInt:
		precision = 7
	case TypeInt:
		precision = 10
	case TypeBigInt:
		precision = 19
	case TypeDecimal:
	default:
		return ColumnType{}, false
	}
	increment := 4
	if db != nil {
		increment = db.divPrecisionIncrement()
	}
	return ColumnType{Kind: TypeDecimal, Precision: min(65, precision+increment), Scale: min(30, input.Scale+increment)}, true
}
