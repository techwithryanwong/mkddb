package adminhttp

import (
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"world.local/playground/internal/mkadmin"
)

// Fixed-width admin UI type policy. Every supported type occupies a fixed inline
// slot: TEXT/BLOB/JSON/geometry accept an optional fixed byte width (1..16 MiB;
// defaults 255 for TINY*, 65,535 otherwise); ENUM/SET widths derive from members.
var fixedWidthTypes = map[string]string{
	"BOOL":               "plain",
	"BOOLEAN":            "plain",
	"TINYINT":            "plain",
	"SMALLINT":           "plain",
	"MEDIUMINT":          "plain",
	"INT":                "plain",
	"INTEGER":            "plain",
	"BIGINT":             "plain",
	"YEAR":               "plain",
	"FLOAT":              "plain",
	"FLOAT4":             "plain",
	"DOUBLE":             "plain",
	"REAL":               "plain",
	"FLOAT8":             "plain",
	"DATE":               "plain",
	"DATETIME":           "plain",
	"TIMESTAMP":          "plain",
	"TIME":               "plain",
	"DECIMAL":            "decimal",
	"NUMERIC":            "decimal",
	"FIXED":              "decimal",
	"CHAR":               "string",
	"VARCHAR":            "string",
	"NCHAR":              "string",
	"NVARCHAR":           "string",
	"BINARY":             "string",
	"VARBINARY":          "string",
	"TINYTEXT":           "textblob",
	"TEXT":               "textblob",
	"MEDIUMTEXT":         "textblob",
	"LONGTEXT":           "textblob",
	"TINYBLOB":           "textblob",
	"BLOB":               "textblob",
	"MEDIUMBLOB":         "textblob",
	"LONGBLOB":           "textblob",
	"JSON":               "textblob",
	"GEOMETRY":           "textblob",
	"GEOMCOLLECTION":     "textblob",
	"GEOMETRYCOLLECTION": "textblob",
	"POINT":              "textblob",
	"LINESTRING":         "textblob",
	"POLYGON":            "textblob",
	"MULTIPOINT":         "textblob",
	"MULTILINESTRING":    "textblob",
	"MULTIPOLYGON":       "textblob",
	"ENUM":               "enumset",
	"SET":                "enumset",
}

const fixedTextMaxWidth = 16 << 20

var (
	digitsRe  = regexp.MustCompile(`^\d+$`)
	decimalRe = regexp.MustCompile(`^\d{1,2}(,\d{1,2})?$`)
)

func defaultFixedTextWidth(t string) int {
	if strings.HasPrefix(t, "TINY") {
		return 255
	}
	return 65535
}

func fixedWidthTypeSQL(typeName, length string, values []string) (string, error) {
	t := strings.ToUpper(strings.TrimSpace(typeName))
	length = strings.TrimSpace(length)
	if t == "" {
		return "", &mkadmin.SQLAdminError{Message: "column type is required"}
	}
	if i := strings.IndexByte(t, '('); i >= 0 {
		if !strings.HasSuffix(t, ")") {
			return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("invalid column type %q", typeName)}
		}
		inline := strings.TrimSpace(t[i+1 : len(t)-1])
		t = strings.TrimSpace(t[:i])
		if length == "" && inline != "" {
			length = inline
		}
	}
	kind, ok := fixedWidthTypes[t]
	if !ok {
		return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("column type %q is not supported in the admin UI", typeName)}
	}
	switch kind {
	case "plain":
		if length != "" {
			return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("type %s does not take a length", t)}
		}
		if len(values) > 0 {
			return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("type %s does not take member values", t)}
		}
		return t, nil
	case "decimal":
		if len(values) > 0 {
			return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("type %s does not take member values", t)}
		}
		if length == "" {
			return "DECIMAL", nil
		}
		if !decimalRe.MatchString(length) {
			return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("invalid DECIMAL precision/scale %q (use p or p,s)", length)}
		}
		parts := strings.Split(length, ",")
		p, _ := strconv.Atoi(parts[0])
		if p < 1 || p > 18 {
			return "", &mkadmin.SQLAdminError{Message: "DECIMAL precision must be 1..18"}
		}
		if len(parts) == 2 {
			s, _ := strconv.Atoi(parts[1])
			if s < 0 || s > p {
				return "", &mkadmin.SQLAdminError{Message: "DECIMAL scale must be 0..precision"}
			}
		}
		return "DECIMAL(" + length + ")", nil
	case "string":
		if len(values) > 0 {
			return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("type %s does not take member values", t)}
		}
		if length == "" {
			return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("type %s requires a length", t)}
		}
		if !digitsRe.MatchString(length) {
			return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("invalid length %q for %s", length, t)}
		}
		n, _ := strconv.Atoi(length)
		if n < 1 || n > 65535 {
			return "", &mkadmin.SQLAdminError{Message: "column length must be 1..65535"}
		}
		return t + "(" + length + ")", nil
	case "textblob":
		if len(values) > 0 {
			return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("type %s does not take member values", t)}
		}
		if length == "" {
			return t, nil
		}
		if !digitsRe.MatchString(length) {
			return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("invalid fixed width %q for %s (use a numeric byte width)", length, t)}
		}
		n, err := strconv.Atoi(length)
		if err != nil || n < 1 || n > fixedTextMaxWidth {
			return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("%s fixed width must be 1..%d", t, fixedTextMaxWidth)}
		}
		if n == defaultFixedTextWidth(t) {
			return t, nil
		}
		return t + "(" + strconv.Itoa(n) + ")", nil
	default: // "enumset"
		if length != "" {
			return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("%s width is derived from its member values and does not take a length", t)}
		}
		if len(values) == 0 {
			return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("type %s requires at least one member value", t)}
		}
		if t == "SET" && len(values) > 64 {
			return "", &mkadmin.SQLAdminError{Message: "SET column cannot have more than 64 members"}
		}
		labels := make([]string, len(values))
		for i, v := range values {
			if strings.ContainsRune(v, 0) {
				return "", &mkadmin.SQLAdminError{Message: "ENUM/SET member values cannot contain NUL bytes"}
			}
			labels[i] = mkadmin.QuoteStringLiteral(v)
		}
		return t + "(" + strings.Join(labels, ", ") + ")", nil
	}
}

type alterColumnSpec struct {
	Name          string   `json:"name"`
	Type          string   `json:"type"`
	Length        string   `json:"length,omitempty"`
	Values        []string `json:"values,omitempty"`
	Nullable      *bool    `json:"nullable,omitempty"`
	AutoIncrement bool     `json:"auto_increment,omitempty"`
	Default       *string  `json:"default,omitempty"`
}

func columnDefSQL(spec alterColumnSpec) (string, error) {
	name := strings.TrimSpace(spec.Name)
	if name == "" || len(name) > 64 || strings.ContainsRune(name, 0) {
		return "", &mkadmin.SQLAdminError{Message: "invalid column name"}
	}
	typeSQL, err := fixedWidthTypeSQL(spec.Type, spec.Length, spec.Values)
	if err != nil {
		return "", err
	}
	nullable := true
	if spec.Nullable != nil {
		nullable = *spec.Nullable
	}
	var b strings.Builder
	b.WriteString(mkadmin.QuoteIdent(name))
	b.WriteByte(' ')
	b.WriteString(typeSQL)
	if !nullable {
		b.WriteString(" NOT NULL")
	}
	if spec.AutoIncrement {
		b.WriteString(" AUTO_INCREMENT")
	}
	if spec.Default != nil {
		raw := strings.TrimSpace(*spec.Default)
		if raw != "" {
			upper := strings.ToUpper(raw)
			switch {
			case upper == "NULL":
				b.WriteString(" DEFAULT NULL")
			case regexp.MustCompile(`^-?\d+(\.\d+)?$`).MatchString(raw):
				b.WriteString(" DEFAULT ")
				b.WriteString(raw)
			case upper == "CURRENT_TIMESTAMP" || upper == "CURRENT_TIMESTAMP()":
				b.WriteString(" DEFAULT CURRENT_TIMESTAMP")
			default:
				b.WriteString(" DEFAULT ")
				b.WriteString(mkadmin.QuoteStringLiteral(raw))
			}
		}
	}
	return b.String(), nil
}

func findColumnInfo(st *mkadmin.TableStructure, name string) (mkadmin.ColumnInfo, bool) {
	for _, c := range st.Columns {
		if strings.EqualFold(c.Name, name) {
			return c, true
		}
	}
	return mkadmin.ColumnInfo{}, false
}

func findIndexInfo(st *mkadmin.TableStructure, name string) (mkadmin.IndexInfo, bool) {
	for _, idx := range st.Indexes {
		if strings.EqualFold(idx.Name, name) {
			return idx, true
		}
	}
	return mkadmin.IndexInfo{}, false
}

func (s *Server) handleAlterTable(w http.ResponseWriter, r *http.Request) {
	if s.writeForbidden(w, r) {
		return
	}
	ctx := r.Context()
	canonical, err := s.resolveTable(ctx, r.PathValue("name"))
	if err != nil {
		writeServerError(w, err)
		return
	}
	st, err := mkadmin.GetTableStructure(ctx, s.cfg.Engine, canonical)
	if err != nil {
		writeServerError(w, err)
		return
	}
	var body struct {
		Action     string           `json:"action"`
		Column     *alterColumnSpec `json:"column,omitempty"`
		Name       string           `json:"name,omitempty"`
		OldName    string           `json:"old_name,omitempty"`
		NewName    string           `json:"new_name,omitempty"`
		Columns    []string         `json:"columns,omitempty"`
		RefTable   string           `json:"ref_table,omitempty"`
		RefColumns []string         `json:"ref_columns,omitempty"`
		OnDelete   string           `json:"on_delete,omitempty"`
		OnUpdate   string           `json:"on_update,omitempty"`
		Comment    string           `json:"comment,omitempty"`
		Unique     bool             `json:"unique,omitempty"`
		After      string           `json:"after,omitempty"`
		Value      string           `json:"value,omitempty"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeServerError(w, err)
		return
	}
	table := mkadmin.QuoteIdent(canonical)
	var sqlText string
	switch strings.ToLower(strings.TrimSpace(body.Action)) {
	case "add_column":
		if body.Column == nil {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "column definition is required"})
			return
		}
		def, err := columnDefSQL(*body.Column)
		if err != nil {
			writeServerError(w, err)
			return
		}
		if _, exists := findColumnInfo(st, body.Column.Name); exists {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("column %q already exists", body.Column.Name)})
			return
		}
		sqlText = "ALTER TABLE " + table + " ADD COLUMN " + def
		if after := strings.TrimSpace(body.After); after != "" {
			col, ok := findColumnInfo(st, after)
			if !ok {
				writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("unknown AFTER column %q", after)})
				return
			}
			sqlText += " AFTER " + mkadmin.QuoteIdent(col.Name)
		}
	case "modify_column":
		if body.Column == nil {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "column definition is required"})
			return
		}
		col, ok := findColumnInfo(st, body.Column.Name)
		if !ok {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("column %q does not exist", body.Column.Name)})
			return
		}
		spec := *body.Column
		spec.Name = col.Name
		def, err := columnDefSQL(spec)
		if err != nil {
			writeServerError(w, err)
			return
		}
		sqlText = "ALTER TABLE " + table + " MODIFY COLUMN " + def
	case "drop_column":
		name := strings.TrimSpace(body.Name)
		if name == "" {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "column name is required"})
			return
		}
		col, ok := findColumnInfo(st, name)
		if !ok {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("column %q does not exist", name)})
			return
		}
		if len(st.Columns) <= 1 {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "cannot drop the only column of a table"})
			return
		}
		sqlText = "ALTER TABLE " + table + " DROP COLUMN " + mkadmin.QuoteIdent(col.Name)
	case "rename_column":
		oldCol, ok := findColumnInfo(st, body.OldName)
		if !ok {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("column %q does not exist", body.OldName)})
			return
		}
		newName := strings.TrimSpace(body.NewName)
		if newName == "" || len(newName) > 64 || strings.ContainsAny(newName, "`\x00") {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "invalid new column name"})
			return
		}
		if _, exists := findColumnInfo(st, newName); exists {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("column %q already exists", newName)})
			return
		}
		sqlText = "ALTER TABLE " + table + " RENAME COLUMN " + mkadmin.QuoteIdent(oldCol.Name) + " TO " + mkadmin.QuoteIdent(newName)
	case "add_index":
		if len(body.Columns) == 0 {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "at least one index column is required"})
			return
		}
		var cols []string
		for _, name := range body.Columns {
			col, ok := findColumnInfo(st, name)
			if !ok {
				writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("column %q does not exist", name)})
				return
			}
			cols = append(cols, mkadmin.QuoteIdent(col.Name))
		}
		idxName := strings.TrimSpace(body.Name)
		if idxName == "" {
			idxName = "idx_" + strings.Join(strings.FieldsFunc(strings.ToLower(strings.Join(body.Columns, "_")), func(r rune) bool { return r == ' ' || r == '`' }), "_")
			if len(idxName) > 60 {
				idxName = idxName[:60]
			}
		}
		if len(idxName) > 64 || strings.ContainsAny(idxName, "`\x00") {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "invalid index name"})
			return
		}
		if _, exists := findIndexInfo(st, idxName); exists {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("index %q already exists", idxName)})
			return
		}
		prefix := "ALTER TABLE " + table + " ADD "
		if body.Unique {
			prefix += "UNIQUE "
		}
		sqlText = prefix + "INDEX " + mkadmin.QuoteIdent(idxName) + " (" + strings.Join(cols, ", ") + ")"
	case "drop_index":
		name := strings.TrimSpace(body.Name)
		if name == "" {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "index name is required"})
			return
		}
		if strings.EqualFold(name, "PRIMARY") {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "dropping PRIMARY KEY is not supported in the structure editor; use the SQL console"})
			return
		}
		idx, ok := findIndexInfo(st, name)
		if !ok {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("index %q does not exist", name)})
			return
		}
		sqlText = "ALTER TABLE " + table + " DROP INDEX " + mkadmin.QuoteIdent(idx.Name)
	case "add_foreign_key":
		if len(body.Columns) == 0 {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "at least one foreign-key column is required"})
			return
		}
		var cols []string
		for _, name := range body.Columns {
			col, ok := findColumnInfo(st, name)
			if !ok {
				writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("column %q does not exist", name)})
				return
			}
			cols = append(cols, mkadmin.QuoteIdent(col.Name))
		}
		refTableName := strings.TrimSpace(body.RefTable)
		if refTableName == "" {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "referenced table is required"})
			return
		}
		tables, err := mkadmin.ListTables(ctx, s.cfg.Engine)
		if err != nil {
			writeServerError(w, err)
			return
		}
		refInfo, ok := mkadmin.FindTableInfo(tables, refTableName)
		if !ok {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("referenced table %q does not exist", refTableName)})
			return
		}
		refSt, err := mkadmin.GetTableStructure(ctx, s.cfg.Engine, refInfo.Name)
		if err != nil {
			writeServerError(w, err)
			return
		}
		refColsIn := body.RefColumns
		if len(refColsIn) == 0 {
			refColsIn = refSt.PrimaryKey
		}
		if len(refColsIn) == 0 {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "referenced table has no primary key; specify referenced columns"})
			return
		}
		if len(refColsIn) != len(cols) {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "foreign-key columns and referenced columns counts must match"})
			return
		}
		var refCols []string
		for _, name := range refColsIn {
			col, ok := findColumnInfo(refSt, name)
			if !ok {
				writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("referenced column %q does not exist", name)})
				return
			}
			refCols = append(refCols, mkadmin.QuoteIdent(col.Name))
		}
		fkName := strings.TrimSpace(body.Name)
		if fkName == "" {
			fkName = "fk_" + canonical + "_" + strings.Join(body.Columns, "_")
			if len(fkName) > 60 {
				fkName = fkName[:60]
			}
		}
		if len(fkName) > 64 || strings.ContainsAny(fkName, "`\x00") {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "invalid constraint name"})
			return
		}
		for _, existing := range st.ForeignKeys {
			if strings.EqualFold(existing.Name, fkName) {
				writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("foreign key %q already exists", fkName)})
				return
			}
		}
		normRule := func(r string) (string, error) {
			r = strings.ToUpper(strings.Join(strings.Fields(r), " "))
			switch r {
			case "", "RESTRICT", "NO ACTION":
				return r, nil
			case "CASCADE", "SET NULL", "SET DEFAULT":
				return r, nil
			}
			return "", &mkadmin.SQLAdminError{Message: fmt.Sprintf("invalid foreign-key action %q", r)}
		}
		onDelete, err := normRule(body.OnDelete)
		if err != nil {
			writeServerError(w, err)
			return
		}
		onUpdate, err := normRule(body.OnUpdate)
		if err != nil {
			writeServerError(w, err)
			return
		}
		sqlText = "ALTER TABLE " + table + " ADD CONSTRAINT " + mkadmin.QuoteIdent(fkName) +
			" FOREIGN KEY (" + strings.Join(cols, ", ") + ") REFERENCES " + mkadmin.QuoteIdent(refInfo.Name) +
			" (" + strings.Join(refCols, ", ") + ")"
		if onDelete != "" {
			sqlText += " ON DELETE " + onDelete
		}
		if onUpdate != "" {
			sqlText += " ON UPDATE " + onUpdate
		}
	case "drop_foreign_key":
		name := strings.TrimSpace(body.Name)
		if name == "" {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "foreign-key name is required"})
			return
		}
		found := ""
		for _, fk := range st.ForeignKeys {
			if strings.EqualFold(fk.Name, name) {
				found = fk.Name
				break
			}
		}
		if found == "" {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("foreign key %q does not exist", name)})
			return
		}
		sqlText = "ALTER TABLE " + table + " DROP FOREIGN KEY " + mkadmin.QuoteIdent(found)
	case "set_table_comment":
		comment := body.Comment
		if len(comment) > 1024 || strings.ContainsRune(comment, 0) {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "invalid table comment"})
			return
		}
		sqlText = "ALTER TABLE " + table + " COMMENT=" + mkadmin.QuoteStringLiteral(comment)
	case "rename_table":
		newName := strings.TrimSpace(body.NewName)
		if newName == "" || len(newName) > 64 || strings.ContainsAny(newName, "`\x00") {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: "invalid new table name"})
			return
		}
		tables, err := mkadmin.ListTables(ctx, s.cfg.Engine)
		if err != nil {
			writeServerError(w, err)
			return
		}
		if _, exists := mkadmin.FindTableInfo(tables, newName); exists {
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("table %q already exists", newName)})
			return
		}
		sqlText = "RENAME TABLE " + table + " TO " + mkadmin.QuoteIdent(newName)
	case "truncate":
		sqlText = "TRUNCATE TABLE " + table
	case "truncaterow":
		sqlText = "TRUNCATEROW TABLE " + table
	case "set_backfill_row":
		val := strings.ToLower(strings.TrimSpace(body.Value))
		switch val {
		case "inherit", "default", "":
			val = "DEFAULT"
		case "on", "1", "true":
			val = "1"
		case "off", "0", "false":
			val = "0"
		default:
			writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("invalid BACKFILL_ROW value %q (use on, off, or inherit)", body.Value)})
			return
		}
		sqlText = "ALTER TABLE " + table + " BACKFILL_ROW=" + val
	default:
		writeError(w, http.StatusBadRequest, &mkadmin.SQLAdminError{Message: fmt.Sprintf("unsupported alter action %q", body.Action)})
		return
	}
	setAuditDetail(r, sqlText)
	res, err := s.cfg.Engine.Exec(ctx, sqlText, nil)
	if err != nil {
		writeServerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}
