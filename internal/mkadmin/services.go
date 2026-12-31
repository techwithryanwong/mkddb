package mkadmin

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

// FileInfo describes one file in a data directory.
type FileInfo struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

// TableInfo summarizes a table or view.
type TableInfo struct {
	Name     string           `json:"name"`
	Schema   string           `json:"schema,omitempty"`
	Type     string           `json:"type"`
	Engine   string           `json:"engine,omitempty"`
	Rows     int64            `json:"rows"`
	Columns  int              `json:"columns,omitempty"`
	RowWidth int              `json:"row_width,omitempty"`
	Files    map[string]int64 `json:"files,omitempty"`
}

func currentDatabase(ctx context.Context, eng Engine) string {
	res, err := eng.Query(ctx, "SELECT DATABASE()", nil, QueryOptions{MaxRows: 1, Timeout: 10e9})
	if err != nil || len(res.Rows) == 0 || len(res.Rows[0]) == 0 {
		return ""
	}
	s := cellString(res.Rows[0][0])
	if s == "" || strings.EqualFold(s, "NULL") {
		return ""
	}
	return s
}

// ColumnInfo describes one column for the structure editor.
type ColumnInfo struct {
	Name          string `json:"name"`
	Type          string `json:"type"`
	DataType      string `json:"data_type"`
	Nullable      bool   `json:"nullable"`
	Default       any    `json:"default"`
	Key           string `json:"key"`
	Extra         string `json:"extra"`
	Charset       string `json:"charset,omitempty"`
	Collation     string `json:"collation,omitempty"`
	Primary       bool   `json:"primary"`
	AutoIncrement bool   `json:"auto_increment"`
}

// IndexInfo describes one index column entry.
type IndexInfo struct {
	Name   string `json:"name"`
	Unique bool   `json:"unique"`
	Column string `json:"column"`
	Seq    int64  `json:"seq"`
	Type   string `json:"type"`
}

// ForeignKeyInfo describes one foreign-key constraint on a table.
type ForeignKeyInfo struct {
	Name       string   `json:"name"`
	Columns    []string `json:"columns"`
	RefTable   string   `json:"ref_table"`
	RefColumns []string `json:"ref_columns"`
	OnDelete   string   `json:"on_delete,omitempty"`
	OnUpdate   string   `json:"on_update,omitempty"`
}

// TableStructure is the full schema view of a table.
type TableStructure struct {
	Name              string           `json:"name"`
	Columns           []ColumnInfo     `json:"columns"`
	Indexes           []IndexInfo      `json:"indexes"`
	ForeignKeys       []ForeignKeyInfo `json:"foreign_keys"`
	PrimaryKey        []string         `json:"primary_key"`
	CreateSQL         string           `json:"create_sql,omitempty"`
	Comment           string           `json:"comment,omitempty"`
	BackfillRow       *bool            `json:"backfill_row"`
	BackfillEffective bool             `json:"backfill_effective"`
	BackfillGlobal    bool             `json:"backfill_global"`
	HasSlotStats      bool             `json:"has_slot_stats,omitempty"`
	Slots             uint64           `json:"slots,omitempty"`
	LiveRows          int64            `json:"live_rows,omitempty"`
	DeletedSlots      int64            `json:"deleted_slots,omitempty"`
	EmptySlots        int64            `json:"empty_slots,omitempty"`
	FreeSlots         uint64           `json:"free_slots,omitempty"`
	DataBytes         int64            `json:"data_bytes,omitempty"`
}

// UserInfo describes a MySQL account.
type UserInfo struct {
	User   string `json:"user"`
	Host   string `json:"host"`
	Plugin string `json:"plugin,omitempty"`
	Locked string `json:"locked,omitempty"`
	IsRole bool   `json:"is_role,omitempty"`
}

// ListTables returns user tables and views for the current database.
func ListTables(ctx context.Context, eng Engine) ([]TableInfo, error) {
	q := `SELECT TABLE_NAME, TABLE_TYPE, ENGINE, TABLE_ROWS, TABLE_SCHEMA FROM information_schema.tables ` +
		`WHERE TABLE_SCHEMA NOT IN ('information_schema','performance_schema','mysql','sys')`
	if dbName := currentDatabase(ctx, eng); dbName != "" {
		q += ` AND TABLE_SCHEMA = ` + QuoteStringLiteral(dbName)
	}
	q += ` ORDER BY TABLE_NAME`
	res, err := eng.Query(ctx, q, nil, QueryOptions{MaxRows: 100000, Timeout: 30e9})
	if err != nil {
		return nil, err
	}
	local, _ := eng.(*LocalEngine)
	var out []TableInfo
	for _, row := range res.Rows {
		if len(row) < 4 {
			continue
		}
		ti := TableInfo{
			Name:   cellString(row[0]),
			Type:   cellString(row[1]),
			Engine: cellString(row[2]),
			Rows:   asInt64(row[3]),
		}
		if len(row) > 4 {
			ti.Schema = cellString(row[4])
		}
		if local != nil {
			if sch, err := local.DB().TableSchema(ti.Name); err == nil && sch != nil {
				ti.RowWidth = sch.RowWidth
				ti.Columns = len(sch.Columns)
				if files, err := local.TableFiles(ti.Name); err == nil {
					ti.Files = files
				}
			}
		}
		out = append(out, ti)
	}
	return out, nil
}

func asInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case string:
		var n int64
		_, _ = fmt.Sscan(x, &n)
		return n
	default:
		return 0
	}
}

// FindTableInfo finds a table by case-insensitive name.
func FindTableInfo(tables []TableInfo, name string) (TableInfo, bool) {
	for _, t := range tables {
		if strings.EqualFold(t.Name, name) {
			return t, true
		}
	}
	return TableInfo{}, false
}

// GetTableStructure reads columns, indexes and DDL for a table.
func GetTableStructure(ctx context.Context, eng Engine, table string) (*TableStructure, error) {
	tables, err := ListTables(ctx, eng)
	if err != nil {
		return nil, err
	}
	info, ok := FindTableInfo(tables, table)
	if !ok {
		return nil, &SQLAdminError{Code: 1146, State: "42S02", Message: fmt.Sprintf("table %q does not exist", table)}
	}
	canonical := info.Name
	st := &TableStructure{Name: canonical, Columns: []ColumnInfo{}, Indexes: []IndexInfo{}, ForeignKeys: []ForeignKeyInfo{}, PrimaryKey: []string{}}
	lit := QuoteStringLiteral(canonical)
	schemaFilter := ""
	if info.Schema != "" {
		schemaFilter = " AND TABLE_SCHEMA = " + QuoteStringLiteral(info.Schema)
	}
	colRes, err := eng.Query(ctx,
		`SELECT COLUMN_NAME, COLUMN_TYPE, DATA_TYPE, IS_NULLABLE, COLUMN_DEFAULT, COLUMN_KEY, EXTRA, CHARACTER_SET_NAME, COLLATION_NAME `+
			`FROM information_schema.columns WHERE TABLE_NAME = `+lit+schemaFilter+` ORDER BY ORDINAL_POSITION`,
		nil, QueryOptions{MaxRows: 10000, Timeout: 30e9})
	if err != nil {
		return nil, err
	}
	for _, row := range colRes.Rows {
		if len(row) < 7 {
			continue
		}
		key := cellString(row[5])
		extra := cellString(row[6])
		ci := ColumnInfo{
			Name:          cellString(row[0]),
			Type:          cellString(row[1]),
			DataType:      strings.ToLower(cellString(row[2])),
			Nullable:      strings.EqualFold(cellString(row[3]), "YES"),
			Default:       row[4],
			Key:           key,
			Extra:         extra,
			Primary:       strings.EqualFold(key, "PRI"),
			AutoIncrement: strings.Contains(strings.ToLower(extra), "auto_increment"),
		}
		if len(row) > 7 && row[7] != nil {
			ci.Charset = cellString(row[7])
		}
		if len(row) > 8 && row[8] != nil {
			ci.Collation = cellString(row[8])
		}
		st.Columns = append(st.Columns, ci)
	}
	idxRes, err := eng.Query(ctx,
		`SELECT INDEX_NAME, NON_UNIQUE, SEQ_IN_INDEX, COLUMN_NAME, INDEX_TYPE FROM information_schema.statistics `+
			`WHERE TABLE_NAME = `+lit+schemaFilter+` ORDER BY INDEX_NAME, SEQ_IN_INDEX`,
		nil, QueryOptions{MaxRows: 10000, Timeout: 30e9})
	if err == nil {
		for _, row := range idxRes.Rows {
			if len(row) < 5 {
				continue
			}
			ii := IndexInfo{
				Name:   cellString(row[0]),
				Unique: asInt64(row[1]) == 0,
				Seq:    asInt64(row[2]),
				Column: cellString(row[3]),
				Type:   cellString(row[4]),
			}
			st.Indexes = append(st.Indexes, ii)
			if strings.EqualFold(ii.Name, "PRIMARY") && ii.Column != "" {
				st.PrimaryKey = append(st.PrimaryKey, ii.Column)
			}
		}
	}
	if len(st.PrimaryKey) == 0 {
		for _, c := range st.Columns {
			if c.Primary {
				st.PrimaryKey = append(st.PrimaryKey, c.Name)
			}
		}
	}
	fkRes, fkErr := eng.Query(ctx,
		`SELECT CONSTRAINT_NAME, COLUMN_NAME, REFERENCED_TABLE_NAME, REFERENCED_COLUMN_NAME, ORDINAL_POSITION `+
			`FROM information_schema.key_column_usage WHERE TABLE_NAME = `+lit+schemaFilter+
			` AND REFERENCED_TABLE_NAME IS NOT NULL ORDER BY CONSTRAINT_NAME, ORDINAL_POSITION`,
		nil, QueryOptions{MaxRows: 10000, Timeout: 30e9})
	if fkErr == nil {
		byName := map[string]int{}
		for _, row := range fkRes.Rows {
			if len(row) < 4 {
				continue
			}
			name := cellString(row[0])
			idx, ok := byName[name]
			if !ok {
				st.ForeignKeys = append(st.ForeignKeys, ForeignKeyInfo{
					Name:     name,
					RefTable: cellString(row[2]),
				})
				idx = len(st.ForeignKeys) - 1
				byName[name] = idx
			}
			fk := &st.ForeignKeys[idx]
			fk.Columns = append(fk.Columns, cellString(row[1]))
			fk.RefColumns = append(fk.RefColumns, cellString(row[3]))
		}
	}
	ct, err := eng.Query(ctx, "SHOW CREATE TABLE "+QuoteIdent(canonical), nil, QueryOptions{MaxRows: 1, Timeout: 30e9})
	if err == nil && len(ct.Rows) == 1 && len(ct.Rows[0]) >= 2 {
		st.CreateSQL = cellString(ct.Rows[0][1])
	} else if info.Type == "VIEW" {
		cv, verr := eng.Query(ctx, "SHOW CREATE VIEW "+QuoteIdent(canonical), nil, QueryOptions{MaxRows: 1, Timeout: 30e9})
		if verr == nil && len(cv.Rows) == 1 && len(cv.Rows[0]) >= 2 {
			st.CreateSQL = cellString(cv.Rows[0][1])
		}
	}
	if st.CreateSQL != "" {
		if i := strings.LastIndex(st.CreateSQL, " COMMENT='"); i >= 0 {
			rest := st.CreateSQL[i+len(" COMMENT='"):]
			if j := strings.IndexByte(rest, '\''); j >= 0 {
				st.Comment = rest[:j]
			}
		}
	}
	if len(st.ForeignKeys) > 0 && st.CreateSQL != "" {
		for i := range st.ForeignKeys {
			fk := &st.ForeignKeys[i]
			fk.OnDelete = parseForeignKeyRule(st.CreateSQL, fk.Name, "DELETE")
			fk.OnUpdate = parseForeignKeyRule(st.CreateSQL, fk.Name, "UPDATE")
		}
	}
	if le, ok := eng.(*LocalEngine); ok {
		if override, effective, global, berr := le.DB().TableBackfillRowInfo(canonical); berr == nil {
			st.BackfillRow = override
			st.BackfillEffective = effective
			st.BackfillGlobal = global
		}
		if stats, serr := le.DB().TableSlotStats(canonical); serr == nil && stats != nil {
			st.HasSlotStats = true
			st.Slots = stats.Slots
			st.LiveRows = stats.Live
			st.DeletedSlots = stats.Deleted
			st.EmptySlots = stats.Empty
			st.FreeSlots = stats.Free
			st.DataBytes = stats.DataBytes
		}
	} else {
		st.BackfillRow = parseBackfillRowDDL(st.CreateSQL)
		gs, _ := GetGlobalSettings(ctx, eng)
		if gs != nil {
			st.BackfillGlobal = gs.BackfillRow
		}
		st.BackfillEffective = st.BackfillGlobal
		if st.BackfillRow != nil {
			st.BackfillEffective = *st.BackfillRow
		}
	}
	return st, nil
}

// GlobalSettings captures the server-level row-reclamation settings.
type GlobalSettings struct {
	BackfillRow          bool `json:"backfill_row"`
	TruncateRowOnCompact bool `json:"truncaterow_on_compact"`
}

var allowedGlobalSettings = map[string]bool{
	"backfill_row":           true,
	"truncaterow_on_compact": true,
}

func parseSettingBool(v any) bool {
	s := strings.ToUpper(strings.TrimSpace(cellString(v)))
	switch s {
	case "1", "ON", "TRUE", "YES":
		return true
	}
	return false
}

func globalSettingBool(ctx context.Context, eng Engine, name string) bool {
	res, err := eng.Query(ctx, "SHOW VARIABLES LIKE "+QuoteStringLiteral(name), nil, QueryOptions{MaxRows: 10, Timeout: 10e9})
	if err != nil || res == nil {
		return false
	}
	for _, row := range res.Rows {
		if len(row) >= 2 && strings.EqualFold(cellString(row[0]), name) {
			return parseSettingBool(row[1])
		}
	}
	return false
}

// GetGlobalSettings reads the global row-reclamation settings.
func GetGlobalSettings(ctx context.Context, eng Engine) (*GlobalSettings, error) {
	gs := &GlobalSettings{
		BackfillRow:          globalSettingBool(ctx, eng, "backfill_row"),
		TruncateRowOnCompact: globalSettingBool(ctx, eng, "truncaterow_on_compact"),
	}
	return gs, nil
}

// SetGlobalSetting updates one global row-reclamation setting via SET GLOBAL or
// SET PERSIST.
func SetGlobalSetting(ctx context.Context, eng Engine, name string, on bool, persist bool) error {
	name = strings.ToLower(strings.TrimSpace(name))
	if !allowedGlobalSettings[name] {
		return &SQLAdminError{Message: fmt.Sprintf("unsupported setting %q", name)}
	}
	val := "0"
	if on {
		val = "1"
	}
	scope := "GLOBAL"
	if persist {
		scope = "PERSIST"
	}
	_, err := eng.Exec(ctx, "SET "+scope+" "+name+" = "+val, nil)
	return err
}

func parseForeignKeyRule(createSQL, constraint, action string) string {
	// Restrict the search to the CONSTRAINT `<name>` ... block of SHOW CREATE TABLE.
	needle := "`" + constraint + "`"
	up := strings.ToUpper(createSQL)
	idx := strings.Index(up, strings.ToUpper(needle))
	if idx < 0 {
		return ""
	}
	rest := createSQL[idx+len(needle):]
	upper := strings.ToUpper(rest)
	// Stop at the next constraint line (best effort) or closing parenthesis.
	if end := strings.Index(upper, "\n  CONSTRAINT "); end >= 0 {
		rest = rest[:end]
		upper = upper[:end]
	}
	if end := strings.Index(upper, ",\n  "); end >= 0 {
		// Keep scanning only if another clause precedes the comma; FK clauses end here.
		if strings.Contains(upper[:end], "FOREIGN KEY") {
			rest = rest[:end]
			upper = upper[:end]
		}
	}
	marker := "ON " + strings.ToUpper(action) + " "
	p := strings.Index(upper, marker)
	if p < 0 {
		return ""
	}
	val := strings.TrimSpace(rest[p+len(marker):])
	parts := strings.Fields(val)
	if len(parts) == 0 {
		return ""
	}
	rule := strings.ToUpper(parts[0])
	if (rule == "SET" || rule == "NO") && len(parts) > 1 {
		rule += " " + strings.ToUpper(parts[1])
	}
	return rule
}

func parseBackfillRowDDL(createSQL string) *bool {
	s := strings.ToUpper(createSQL)
	i := strings.Index(s, "BACKFILL_ROW")
	if i < 0 {
		return nil
	}
	rest := strings.TrimSpace(s[i+len("BACKFILL_ROW"):])
	rest = strings.TrimSpace(strings.TrimPrefix(rest, "="))
	if strings.HasPrefix(rest, "1") || strings.HasPrefix(rest, "ON") || strings.HasPrefix(rest, "TRUE") {
		b := true
		return &b
	}
	if strings.HasPrefix(rest, "0") || strings.HasPrefix(rest, "OFF") || strings.HasPrefix(rest, "FALSE") {
		b := false
		return &b
	}
	return nil
}

// ListUsers lists accounts from mysql.user.
func ListUsers(ctx context.Context, eng Engine) ([]UserInfo, error) {
	res, err := eng.Query(ctx, "SELECT User, Host, plugin, account_locked FROM mysql.user ORDER BY User, Host", nil, QueryOptions{MaxRows: 5000, Timeout: 30e9})
	if err != nil {
		return nil, err
	}
	var out []UserInfo
	for _, row := range res.Rows {
		if len(row) < 2 {
			continue
		}
		u := UserInfo{User: cellString(row[0]), Host: cellString(row[1])}
		if len(row) > 2 {
			u.Plugin = cellString(row[2])
		}
		if len(row) > 3 {
			u.Locked = cellString(row[3])
		}
		out = append(out, u)
	}
	return out, nil
}

// UserGrants returns SHOW GRANTS rows for an account.
func UserGrants(ctx context.Context, eng Engine, user, host string) ([]string, error) {
	if host == "" {
		host = "localhost"
	}
	q := "SHOW GRANTS FOR " + QuoteStringLiteral(user) + "@" + QuoteStringLiteral(host)
	res, err := eng.Query(ctx, q, nil, QueryOptions{MaxRows: 1000, Timeout: 30e9})
	if err != nil {
		return nil, err
	}
	var out []string
	for _, row := range res.Rows {
		if len(row) > 0 {
			out = append(out, cellString(row[0]))
		}
	}
	return out, nil
}

// Processlist returns information_schema.processlist rows.
func Processlist(ctx context.Context, eng Engine) (*QueryResult, error) {
	return eng.Query(ctx,
		"SELECT ID, USER, HOST, DB, COMMAND, TIME, STATE, INFO FROM information_schema.processlist ORDER BY ID",
		nil, QueryOptions{MaxRows: 1000, Timeout: 30e9})
}

// ServerVersion returns the database server version string.
func ServerVersion(ctx context.Context, eng Engine) string {
	res, err := eng.Query(ctx, "SELECT VERSION()", nil, QueryOptions{MaxRows: 1, Timeout: 10e9})
	if err != nil || len(res.Rows) == 0 || len(res.Rows[0]) == 0 {
		return ""
	}
	return cellString(res.Rows[0][0])
}

// SortedTableNames returns canonical table names sorted.
func SortedTableNames(tables []TableInfo) []string {
	names := make([]string, 0, len(tables))
	for _, t := range tables {
		names = append(names, t.Name)
	}
	sort.Strings(names)
	return names
}
