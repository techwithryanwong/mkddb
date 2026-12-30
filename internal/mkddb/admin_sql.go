package mkddb

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

func (db *DB) truncateTableLocked(name string) error {
	name = strings.ToLower(name)
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		name = name[i+1:]
	}
	t, ok := db.tables[name]
	if !ok {
		return fmt.Errorf("table %q does not exist", name)
	}
	schema := t.Schema
	for _, idx := range db.indexes[name] {
		_ = os.Remove(idx.path)
	}
	if err := t.Close(); err != nil {
		return err
	}
	delete(db.tables, name)
	delete(db.indexes, name)
	db.invalidateTableStatsLocked(name)
	for _, ext := range []string{".fdb", ".wal", ".lock", ".hist", ".used", ".stats"} {
		if err := os.Remove(t.dir + "/" + fileBase(name) + ext); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	if err := CreateTableFile(db.dir, schema); err != nil {
		return err
	}
	nt, err := openTableWithOptions(db.dir, schema, db.core.historyDisabled)
	if err != nil {
		return err
	}
	db.configureTableHistory(nt)
	nt.asyncWAL.Store(db.asyncWALEnabled)
	nt.perfCore = db.core
	nt.startFlusher()
	db.tables[name] = nt
	idxMap := map[string]*HashIndex{}
	for _, col := range indexedColumns(schema) {
		idxMap[col.Name] = newHashIndex(db.dir, schema, col)
	}
	db.indexes[name] = idxMap
	return nil
}

func (db *DB) renameTableLocked(oldName, newName string) error {
	oldName = strings.ToLower(oldName)
	newName = strings.ToLower(newName)
	if i := strings.LastIndexByte(oldName, '.'); i >= 0 {
		oldName = oldName[i+1:]
	}
	if i := strings.LastIndexByte(newName, '.'); i >= 0 {
		newName = newName[i+1:]
	}
	if oldName == newName {
		return nil
	}
	if _, exists := db.cat.Tables[newName]; exists {
		return fmt.Errorf("table %q already exists", newName)
	}
	src, err := db.tableSchemaLocked(oldName)
	if err != nil {
		return err
	}
	t, ok := db.tables[oldName]
	if !ok {
		return fmt.Errorf("table %q does not exist", oldName)
	}
	var rows []map[string]any
	err = t.Scan(func(slot uint64, raw []byte) error {
		if raw[0] != StatusLive {
			return nil
		}
		m, err := DecodeRow(src, raw)
		if err != nil {
			return err
		}
		rows = append(rows, m)
		return nil
	})
	if err != nil {
		return err
	}
	cp := cloneSchema(src)
	cp.Name = newName
	cp.SchemaHash = ""
	h, err := cp.computeHash()
	if err != nil {
		return err
	}
	cp.SchemaHash = h
	if err := db.createTableLocked(cp); err != nil {
		return err
	}
	if len(rows) > 0 {
		if _, err := db.insertRowMapsLocked(cp, rows, nil, false, nil); err != nil {
			_ = db.dropTableLocked(newName, true)
			return err
		}
	}
	if err := db.dropTableLocked(oldName, true); err != nil {
		return err
	}
	return nil
}

// removeTableColdSidecars deletes persisted secondary-index sidecars for a
// table whose schema/data are being rebuilt. Width or type changes alter the
// tuple key size, so old .btree files must not be reused.
func removeTableColdSidecars(dir, table string) {
	base := fileBase(strings.ToLower(table))
	patterns := []string{
		filepath.Join(dir, base+".*.btree"),
		filepath.Join(dir, "ft-"+base+"-*.json"),
		filepath.Join(dir, "sp-"+base+"-*.json"),
	}
	for _, pattern := range patterns {
		matches, _ := filepath.Glob(pattern)
		for _, path := range matches {
			_ = os.Remove(path)
		}
	}
}

// invalidateTableCachesLocked clears per-table index caches and bumps query
// cache generations after a table rebuild. Caller holds db.mu.
func (db *DB) invalidateTableCachesLocked(table string) {
	table = strings.ToLower(table)
	if db.secIdxMu != nil {
		db.secIdxMu.Lock()
		if db.secIdx != nil {
			delete(db.secIdx, table)
		}
		db.secIdxMu.Unlock()
	}
	if db.ftIdxMu != nil {
		db.ftIdxMu.Lock()
		if db.ftIdx != nil {
			delete(db.ftIdx, table)
		}
		db.ftIdxMu.Unlock()
	}
	if db.spIdxMu != nil {
		db.spIdxMu.Lock()
		if db.spIdx != nil {
			delete(db.spIdx, table)
		}
		db.spIdxMu.Unlock()
	}
	if db.core != nil {
		db.core.genMu.Lock()
		db.core.schemaGen++
		if db.tableGen == nil {
			db.tableGen = map[string]uint64{}
		}
		db.tableGen[table]++
		db.core.genMu.Unlock()
	}
}

func (db *DB) rebuildTableWithSchemaLocked(oldName string, newSchema *Schema, rows []map[string]any) error {
	oldName = strings.ToLower(oldName)
	newName := strings.ToLower(newSchema.Name)
	t, ok := db.tables[oldName]
	if !ok {
		return fmt.Errorf("table %q does not exist", oldName)
	}
	for _, idx := range db.indexes[oldName] {
		_ = os.Remove(idx.path)
	}
	db.dropCompositeIndexesLocked(oldName)
	if err := t.Close(); err != nil {
		return err
	}
	delete(db.tables, oldName)
	delete(db.indexes, oldName)
	db.invalidateTableStatsLocked(oldName)
	db.invalidateTableStatsLocked(newName)
	for _, ext := range []string{".fdb", ".wal", ".lock", ".hist", ".used", ".stats"} {
		_ = os.Remove(db.dir + "/" + fileBase(oldName) + ext)
	}
	removeTableColdSidecars(db.dir, oldName)
	db.invalidateTableCachesLocked(oldName)
	delete(db.cat.Tables, oldName)
	newSchema.SchemaHash = ""
	h, err := newSchema.computeHash()
	if err != nil {
		return err
	}
	newSchema.SchemaHash = h
	if err := newSchema.Validate(); err != nil {
		return err
	}
	if err := db.createTableLocked(newSchema); err != nil {
		return err
	}
	if len(rows) > 0 {
		if _, err := db.insertRowMapsLocked(newSchema, rows, nil, false, nil); err != nil {
			_ = db.dropTableLocked(newName, true)
			return err
		}
	}
	return nil
}

// ---- query-like admin statements ----

func (db *DB) adminShowResult(sql string) (*ResultSet, error) {
	rs, ok, err := db.showResultSQL(sql)
	if err != nil {
		return nil, err
	}
	if ok {
		return rs, nil
	}
	// Permissive empty result for less common SHOW families (tools only need
	// a valid empty schema rather than an error).
	return &ResultSet{Columns: []string{"Result"}, Rows: [][]any{}}, nil
}

func columnTypeDisplay(c Column) string {
	var s string
	if c.Type.Kind == TypeEnum || c.Type.Kind == TypeSet {
		kw := "enum"
		if c.Type.Kind == TypeSet {
			kw = "set"
		}
		parts := make([]string, len(c.Type.Values))
		for i, v := range c.Type.Values {
			parts[i] = quoteTypeLabel(v)
		}
		s = kw + "(" + strings.Join(parts, ",") + ")"
	} else {
		s = strings.ToLower(c.Type.String())
	}
	if c.Unsigned && c.Type.IsNumeric() {
		s += " unsigned"
	}
	if c.Zerofill {
		s += " zerofill"
	}
	return s
}

func showColumnsFullResult(db *DB, table string) (*ResultSet, error) {
	table = cleanTableToken(table)
	s, err := db.tableSchemaLocked(table)
	if err != nil {
		return nil, fmt.Errorf("Table '%s.%s' doesn't exist", baseDirName(db.dir), table)
	}
	rows := make([][]any, 0, len(s.Columns))
	for _, c := range s.Columns {
		key := ""
		if c.Primary {
			key = "PRI"
		} else if c.Unique {
			key = "UNI"
		}
		nullable := "YES"
		if !c.Nullable {
			nullable = "NO"
		}
		extra := ""
		if c.AutoIncrement {
			extra = "auto_increment"
		}
		var def any
		if c.HasDefault {
			if v, err := evalSQLExpr(newEvalCtx(db, nil, nil), c.DefaultSQL); err == nil {
				def = valueToText(v)
			}
		}
		var coll any
		if c.Collation != "" {
			coll = c.Collation
		}
		rows = append(rows, []any{c.Name, columnTypeDisplay(c), coll, nullable, key, def, extra, "select,insert,update,references", ""})
	}
	return &ResultSet{Columns: []string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"}, Rows: rows}, nil
}

func (db *DB) showColumnsResult(table string) (*ResultSet, error) {
	table = cleanTableToken(table)
	s, err := db.tableSchemaLocked(table)
	if err != nil {
		return nil, fmt.Errorf("Table '%s.%s' doesn't exist", baseDirName(db.dir), table)
	}
	rows := make([][]any, 0, len(s.Columns))
	for _, c := range s.Columns {
		key := ""
		if c.Primary {
			key = "PRI"
		} else if c.Unique {
			key = "UNI"
		}
		nullable := "YES"
		if !c.Nullable {
			nullable = "NO"
		}
		extra := ""
		if c.AutoIncrement {
			extra = "auto_increment"
		}
		var def any
		if c.HasDefault {
			if v, err := evalSQLExpr(newEvalCtx(db, nil, nil), c.DefaultSQL); err == nil {
				def = valueToText(v)
			}
		}
		rows = append(rows, []any{c.Name, columnTypeDisplay(c), nullable, key, def, extra})
	}
	return &ResultSet{Columns: []string{"Field", "Type", "Null", "Key", "Default", "Extra"}, Rows: rows}, nil
}

func valueToText(v any) any {
	if v == nil {
		return nil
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
	default:
		return fmt.Sprint(x)
	}
}

func readQualifiedSQLToken(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	var last string
	for {
		s = strings.TrimSpace(s)
		if s == "" {
			break
		}
		var part string
		if s[0] == '`' {
			i := 1
			var b strings.Builder
			for i < len(s) {
				if s[i] == '`' {
					if i+1 < len(s) && s[i+1] == '`' {
						b.WriteByte('`')
						i += 2
						continue
					}
					i++
					break
				}
				b.WriteByte(s[i])
				i++
			}
			part = b.String()
			s = s[i:]
		} else if s[0] == '\'' || s[0] == '"' {
			q := s[0]
			i := 1
			for i < len(s) && s[i] != q {
				i++
			}
			part = s[1:i]
			if i < len(s) {
				i++
			}
			s = s[i:]
		} else {
			i := 0
			for i < len(s) && s[i] != ' ' && s[i] != '\t' && s[i] != '\n' && s[i] != '\r' && s[i] != ';' && s[i] != ',' {
				i++
			}
			part = s[:i]
			s = s[i:]
		}
		if part != "" {
			last = part
		}
		s = strings.TrimSpace(s)
		if strings.HasPrefix(s, ".") {
			s = s[1:]
			continue
		}
		break
	}
	return strings.ToLower(last)
}

func cleanTableToken(tok string) string {
	tok = strings.TrimSpace(tok)
	tok = strings.Trim(tok, "`'\"")
	if i := strings.LastIndexByte(tok, '.'); i >= 0 {
		tok = tok[i+1:]
	}
	return strings.ToLower(strings.Trim(tok, "`'\""))
}

func parseFirstTableAfter(sql string, marker string) string {
	low := strings.ToLower(sql)
	i := strings.Index(low, marker)
	if i < 0 {
		return ""
	}
	rest := strings.TrimSpace(sql[i+len(marker):])
	up := strings.ToUpper(rest)
	if strings.HasPrefix(up, "IF NOT EXISTS ") {
		rest = strings.TrimSpace(rest[len("IF NOT EXISTS "):])
	}
	return readQualifiedSQLToken(rest)
}

func parseQuotedPattern(sql string) string {
	low := strings.ToLower(sql)
	i := strings.Index(low, " like ")
	if i < 0 {
		return ""
	}
	rest := strings.TrimSpace(sql[i+6:])
	if rest == "" {
		return ""
	}
	q := rest[0]
	if q != '\'' && q != '"' {
		return ""
	}
	var b strings.Builder
	for j := 1; j < len(rest); j++ {
		c := rest[j]
		if c == '\\' && j+1 < len(rest) {
			b.WriteByte(rest[j+1])
			j++
			continue
		}
		if c == q {
			if j+1 < len(rest) && rest[j+1] == q {
				b.WriteByte(q)
				j++
				continue
			}
			break
		}
		b.WriteByte(c)
	}
	return b.String()
}

func likeSQL(pattern, s string) bool {
	return likeMatchSQLCore(pattern, '\\', true, s)
}

var systemVarNames = []string{
	"version", "version_comment", "version_compile_os", "version_compile_machine", "protocol_version",
	"max_allowed_packet", "autocommit", "sql_mode", "init_connect", "character_set_server",
	"character_set_client", "character_set_connection", "character_set_results", "character_set_database",
	"collation_server", "collation_connection", "collation_database", "lower_case_table_names",
	"time_zone", "system_time_zone", "transaction_isolation", "tx_isolation", "transaction_read_only",
	"license", "default_storage_engine", "default_tmp_storage_engine", "have_ssl", "have_openssl",
	"performance_schema", "local_infile", "sql_auto_is_null", "foreign_key_checks", "unique_checks",
	"group_concat_max_len", "div_precision_increment", "warning_count", "error_count", "last_insert_id", "identity",
	"auto_increment_increment", "auto_increment_offset", "sql_select_limit", "sql_safe_updates",
	"interactive_timeout", "wait_timeout", "net_read_timeout", "net_write_timeout", "query_cache_size",
	"query_cache_type", "session_track_gtids", "gtid_mode", "innodb_version",
	"binlog_checksum", "max_binlog_size", "binlog_row_metadata", "binlog_format", "gtid_executed",
	"gtid_purged", "enforce_gtid_consistency", "server_uuid", "server_id", "log_bin", "sync_binlog",
	"binlog_expire_logs_seconds", "rpl_semi_sync_source_enabled", "rpl_semi_sync_master_enabled",
	"rpl_semi_sync_source_timeout", "rpl_semi_sync_master_timeout",
	"rpl_semi_sync_source_wait_for_replica_count", "rpl_semi_sync_source_wait_point",
	"require_secure_transport", "gtid_next", "session_track_schema", "session_track_state_change",
	"session_track_system_variables", "session_track_transaction_info", "session_track_transaction_info",
	"resultset_metadata", "optimizer_trace", "optimizer_trace_max_mem_size",
	"optimizer_trace_features", "end_markers_in_json",
}

var reShowTablesSQL = regexp.MustCompile(`(?is)^\s*show\s+(?:full\s+|temporary\s+)?tables?(?:\s+(?:from|in|like|where)\b|\s*;?\s*$)`)
var reShowVariablesSQL = regexp.MustCompile(`(?is)^\s*show\s+(?:(?:global|session|local)\s+)?variables\b`)

func (db *DB) showResultSQL(sql string) (*ResultSet, bool, error) {
	s := strings.TrimSpace(sql)
	low := strings.ToLower(s)
	has := func(sub string) bool { return strings.Contains(low, sub) }
	switch {
	case strings.HasPrefix(low, "show") && has(" databases") || strings.HasPrefix(low, "show schemas") || has("show databases") || has("show schemas"):
		return &ResultSet{Columns: []string{"Database"}, Rows: [][]any{{baseDirName(db.dir)}}}, true, nil
	case reShowTablesSQL.MatchString(s):
		colName := "Tables_in_" + baseDirName(db.dir)
		// Extract FROM/IN database if present for column label.
		rest := s
		if i := strings.Index(strings.ToLower(rest), " from "); i >= 0 {
			part := strings.TrimSpace(rest[i+6:])
			if j := strings.IndexAny(part, " \t\r\n"); j >= 0 {
				part = part[:j]
			}
			if part != "" {
				colName = "Tables_in_" + cleanTableToken(part)
			}
		} else if i := strings.Index(strings.ToLower(rest), " in "); i >= 0 {
			part := strings.TrimSpace(rest[i+4:])
			if j := strings.IndexAny(part, " \t\r\n"); j >= 0 {
				part = part[:j]
			}
			if part != "" {
				colName = "Tables_in_" + cleanTableToken(part)
			}
		}
		pat := parseQuotedPattern(sql)
		cols := []string{colName}
		if strings.Contains(low, "show full") {
			cols = append(cols, "Table_type")
		}
		var rows [][]any
		seen := map[string]bool{}
		full := strings.Contains(low, "show full")
		for _, name := range db.TableNames() {
			if pat != "" && !likeSQL(pat, name) {
				continue
			}
			seen[name] = true
			row := []any{name}
			if full {
				row = append(row, "BASE TABLE")
			}
			rows = append(rows, row)
		}
		vnames := make([]string, 0, len(db.views))
		for n := range db.views {
			vnames = append(vnames, n)
		}
		sort.Strings(vnames)
		for _, name := range vnames {
			if seen[name] || (pat != "" && !likeSQL(pat, name)) {
				continue
			}
			row := []any{name}
			if full {
				row = append(row, "VIEW")
			}
			rows = append(rows, row)
		}
		return &ResultSet{Columns: cols, Rows: rows}, true, nil
	case has(" columns from") || has(" columns in") || has(" fields from") || has(" fields in"):
		tbl := parseColumnsTable(s)
		if strings.Contains(low, "show full") {
			rs, err := showColumnsFullResult(db, tbl)
			return rs, true, err
		}
		rs, err := db.showColumnsResult(tbl)
		return rs, true, err
	case has("show index") || has("show indexes") || has("show keys"):
		tbl := parseFirstTableAfter(s, " from ")
		if tbl == "" {
			tbl = parseFirstTableAfter(s, " in ")
		}
		rs, err := db.showIndexesResult(tbl)
		return rs, true, err
	case strings.Contains(low, "show create tablespace"):
		name := strings.ToLower(strings.TrimSpace(strings.TrimSuffix(parseFirstTableAfter(s, "show create tablespace"), ";")))
		def, ok := db.tablespaceDef(name)
		if !ok {
			return nil, true, &mysqlDiagnosticError{code: 3118, state: "HY000", message: fmt.Sprintf("Tablespace '%s' does not exist", name)}
		}
		eng := def.Engine
		if eng == "" {
			eng = "InnoDB"
		}
		create := fmt.Sprintf("CREATE TABLESPACE `%s` ADD DATAFILE '%s' ENGINE=%s", def.Name, def.File, eng)
		if def.FileBlockSize > 0 {
			create += fmt.Sprintf(" FILE_BLOCK_SIZE=%d", def.FileBlockSize)
		}
		if def.Encryption != "" {
			create += fmt.Sprintf(" ENCRYPTION='%s'", def.Encryption)
		}
		if def.Comment != "" {
			create += fmt.Sprintf(" COMMENT='%s'", strings.ReplaceAll(def.Comment, "'", "''"))
		}
		return &ResultSet{Columns: []string{"Tablespace", "Create Tablespace"}, Rows: [][]any{{def.Name, create}}}, true, nil
	case strings.Contains(low, "show create table"):
		tbl := parseFirstTableAfter(s, "show create table")
		tbl = strings.TrimPrefix(tbl, "if not exists ")
		schema, err := db.tableSchemaLocked(tbl)
		if err != nil {
			return nil, true, fmt.Errorf("Table '%s.%s' doesn't exist", baseDirName(db.dir), tbl)
		}
		create := createTableSQLFromSchema(schema)
		return &ResultSet{Columns: []string{"Table", "Create Table"}, Rows: [][]any{{schema.Name, create}}}, true, nil
	case strings.Contains(low, "show create database") || strings.Contains(low, "show create schema"):
		name := baseDirName(db.dir)
		return &ResultSet{Columns: []string{"Database", "Create Database"}, Rows: [][]any{{name, "CREATE DATABASE `" + name + "`"}}}, true, nil
	case strings.Contains(low, "show create view"):
		name := parseFirstTableAfter(s, "show create view")
		name = cleanTableToken(name)
		vd := db.views[name]
		if vd == nil {
			return nil, true, fmt.Errorf("Table '%s.%s' doesn't exist", baseDirName(db.dir), name)
		}
		colList := ""
		if len(vd.Columns) > 0 {
			quoted := make([]string, len(vd.Columns))
			for i, c := range vd.Columns {
				quoted[i] = "`" + c + "`"
			}
			colList = " (" + strings.Join(quoted, ",") + ")"
		}
		sec := vd.Security
		if sec == "" {
			sec = "DEFINER"
		}
		create := fmt.Sprintf("CREATE ALGORITHM=%s DEFINER=`root`@`localhost` SQL SECURITY %s VIEW `%s`%s AS %s",
			func() string {
				if vd.Algorithm != "" {
					return strings.ToUpper(vd.Algorithm)
				}
				return "UNDEFINED"
			}(), sec, vd.Name, colList, vd.QuerySQL)
		return &ResultSet{Columns: []string{"View", "Create View", "character_set_client", "collation_connection"}, Rows: [][]any{{vd.Name, create, "utf8mb4", db.Collation()}}}, true, nil
	case strings.Contains(low, "show create user"):
		name := parseFirstTableAfter(s, "show create user")
		return &ResultSet{Columns: []string{"CREATE USER for " + name}, Rows: [][]any{{"CREATE USER `" + name + "`@`%` IDENTIFIED BY ''"}}}, true, nil
	case strings.Contains(low, "show tablespaces"):
		cols := []string{"Tablespace", "Engine", "Status", "Row_format", "Page_size", "Tablespace_comment"}
		defs := db.sortedTablespaceDefs()
		rows := make([][]any, 0, len(defs))
		for _, d := range defs {
			eng := d.Engine
			if eng == "" {
				eng = "InnoDB"
			}
			rows = append(rows, []any{d.Name, eng, "NORMAL", "Fixed", int64(16384), d.Comment})
		}
		return &ResultSet{Columns: cols, Rows: rows}, true, nil
	case strings.Contains(low, "show procedure status") || strings.Contains(low, "show function status"):
		kind := "PROCEDURE"
		colType := "PROCEDURE"
		if strings.Contains(low, "function") {
			kind = "function"
			colType = "FUNCTION"
		}
		pat := parseQuotedPattern(sql)
		nameFilter := ""
		if m := regexp.MustCompile(`(?i)\bname\s*=\s*'([^']*)'`).FindStringSubmatch(sql); m != nil {
			nameFilter = m[1]
		}
		cols := []string{"Db", "Name", "Type", "Language", "Definer", "Modified", "Created", "Security_type", "Comment", "character_set_client", "collation_connection", "Database Collation"}
		names := make([]string, 0, len(db.routines))
		for n, rd := range db.routines {
			if rd.Kind != kind {
				continue
			}
			if pat != "" && !likeSQL(pat, n) {
				continue
			}
			if nameFilter != "" && !strings.EqualFold(nameFilter, n) {
				continue
			}
			names = append(names, n)
		}
		sort.Strings(names)
		now := time.Now().UTC().Format("2006-01-02 15:04:05")
		rows := make([][]any, 0, len(names))
		for _, n := range names {
			rd := db.routines[n]
			sec := rd.Security
			if sec == "" {
				sec = "DEFINER"
			}
			def := routineDefinerTextDef(rd.Definer)
			rows = append(rows, []any{baseDirName(db.dir), rd.Name, colType, "SQL", def, now, now, strings.ToUpper(sec), rd.Comment, "utf8mb4", db.Collation(), db.Collation()})
		}
		return &ResultSet{Columns: cols, Rows: rows}, true, nil
	case strings.Contains(low, "show create procedure") || strings.Contains(low, "show create function") || strings.Contains(low, "show create trigger") || strings.Contains(low, "show create event"):
		colName := "Create Procedure"
		if strings.Contains(low, "procedure") {
			name := cleanTableToken(parseFirstTableAfter(s, "show create procedure"))
			rd := db.routines[name]
			if rd == nil || rd.Kind != "procedure" {
				return nil, true, routineMissingErr("PROCEDURE", name, false, "")
			}
			return &ResultSet{Columns: []string{colName}, Rows: [][]any{{db.showCreateRoutineSQL("procedure", name)}}}, true, nil
		}
		if strings.Contains(low, "function") {
			colName = "Create Function"
			name := cleanTableToken(parseFirstTableAfter(s, "show create function"))
			rd := db.routines[name]
			if rd == nil || (rd.Kind != "function" && rd.Kind != "udf") {
				return nil, true, routineMissingErr("FUNCTION", name, false, "")
			}
			return &ResultSet{Columns: []string{colName}, Rows: [][]any{{db.showCreateRoutineSQL("function", name)}}}, true, nil
		} else if strings.Contains(low, "trigger") {
			colName = "Create Trigger"
			name := parseFirstTableAfter(s, "show create trigger")
			return &ResultSet{Columns: []string{colName}, Rows: [][]any{{db.showCreateTriggerSQL(name)}}}, true, nil
		} else if strings.Contains(low, "event") {
			colName = "Create Event"
			name := parseFirstTableAfter(s, "show create event")
			return &ResultSet{Columns: []string{colName}, Rows: [][]any{{db.showCreateEventSQL(name)}}}, true, nil
		}
		return &ResultSet{Columns: []string{colName}, Rows: [][]any{{""}}}, true, nil
	case strings.Contains(low, " table status"):
		return db.showTableStatusResult(sql)
	case reShowVariablesSQL.MatchString(s):
		pat := parseQuotedPattern(sql)
		globalScope := strings.Contains(low, "global variables") || strings.HasPrefix(low, "show global")
		keys := append([]string(nil), systemVarNames...)
		keys = append(keys, db.GroupVariableNames()...)
		keys = append(keys, db.serverVariableNames()...)
		sort.Strings(keys)
		seenVar := map[string]bool{}
		var rows [][]any
		for _, k := range keys {
			if seenVar[k] {
				continue
			}
			seenVar[k] = true
			if globalScope && k == "resultset_metadata" {
				continue
			}
			if pat != "" && !likeSQL(pat, k) {
				continue
			}
			val, ok := db.serverVarValue(k)
			if !ok {
				val = systemVarValueSQL(k)
			}
			if strings.HasPrefix(k, "group_replication_") {
				if sv, ok2 := db.GroupShowVariable(k); ok2 {
					val = sv
				}
			}
			rows = append(rows, []any{k, varDisplayText(k, val)})
		}
		return &ResultSet{Columns: []string{"Variable_name", "Value"}, Rows: rows}, true, nil
	case strings.Contains(low, "show status"):
		pat := parseQuotedPattern(sql)
		return &ResultSet{Columns: []string{"Variable_name", "Value"}, Rows: db.showStatusRows(pat)}, true, nil
	case strings.Contains(low, "show count") && (strings.Contains(low, "warnings") || strings.Contains(low, "errors")):
		if strings.Contains(low, "errors") {
			return &ResultSet{Columns: []string{"@@session.error_count"}, Rows: [][]any{{db.errorCount()}}}, true, nil
		}
		return &ResultSet{Columns: []string{"@@session.warning_count"}, Rows: [][]any{{db.warningCount()}}}, true, nil
	case strings.Contains(low, "show warnings") || strings.Contains(low, "show errors"):
		ws := db.Warnings()
		onlyErrors := strings.Contains(low, "show errors")
		rows := make([][]any, 0, len(ws))
		for _, w := range ws {
			if onlyErrors && !strings.EqualFold(w.Level, "Error") {
				continue
			}
			rows = append(rows, []any{w.Level, int64(w.Code), w.Message})
		}
		return &ResultSet{Columns: []string{"Level", "Code", "Message"}, Rows: rows}, true, nil
	case strings.Contains(low, "show engine"):
		return &ResultSet{Columns: []string{"Type", "Name", "Status"}, Rows: [][]any{{"mkddb", "", "mkddb fixed-width engine: status OK"}}}, true, nil
	case strings.Contains(low, "show engines") || strings.Contains(low, "storage engines"):
		return &ResultSet{Columns: []string{"Engine", "Support", "Comment", "Transactions", "XA", "Savepoints"}, Rows: [][]any{{"mkddb", "DEFAULT", "mkddb fixed-width engine", "YES", "YES", "YES"}}}, true, nil
	case strings.Contains(low, "show processlist"):
		cmd := db.lastCommand
		if cmd == "" {
			cmd = "Sleep"
		}
		id := db.ownerID
		if id == 0 {
			id = 1
		}
		return &ResultSet{Columns: []string{"Id", "User", "Host", "db", "Command", "Time", "State", "Info"}, Rows: [][]any{{int64(id), "root", "localhost", baseDirName(db.dir), cmd, int64(0), "", db.lastSQL}}}, true, nil
	case strings.Contains(low, "show grants"):
		user := "root@localhost"
		target := "root"
		if i := strings.Index(low, " for "); i >= 0 {
			user = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(s[i+5:]), ";"))
			target = cleanTableToken(user)
		}
		rows := db.AuthzGrantsRows(target)
		if len(rows) == 0 {
			rows = []string{"GRANT ALL PRIVILEGES ON *.* TO `" + target + "`@`localhost` WITH GRANT OPTION"}
		}
		out := make([][]any, 0, len(rows))
		for _, r := range rows {
			out = append(out, []any{r})
		}
		return &ResultSet{Columns: []string{"Grants for " + user}, Rows: out}, true, nil
	case strings.Contains(low, "show collation"):
		return db.showCollationResult(sql), true, nil
	case strings.Contains(low, "show character set") || strings.Contains(low, "show charset"):
		pat := parseQuotedPattern(sql)
		defs := append([]mysqlCharsetDef(nil), mysqlCharsetDefs...)
		sort.Slice(defs, func(i, j int) bool { return defs[i].Name < defs[j].Name })
		rows := make([][]any, 0, len(defs))
		for _, d := range defs {
			if pat != "" && !likeSQL(pat, d.Name) {
				continue
			}
			rows = append(rows, []any{d.Name, d.Description, d.DefaultCollation, int64(d.MaxLen)})
		}
		return &ResultSet{Columns: []string{"Charset", "Description", "Default collation", "Maxlen"}, Rows: rows}, true, nil
	case strings.Contains(low, "show profiles") || strings.Contains(low, "show profile"):
		return &ResultSet{Columns: []string{"Query_ID", "Duration", "Query"}, Rows: [][]any{}}, true, nil
	case strings.Contains(low, "show master status") || strings.Contains(low, "show binary log status"):
		return db.showMasterStatusResult(), true, nil
	case strings.Contains(low, "show binary logs") || strings.Contains(low, "show master logs"):
		return db.showBinaryLogsResult(), true, nil
	case strings.Contains(low, "show binlog events") || strings.Contains(low, "show relaylog events"):
		if strings.Contains(low, "relaylog") {
			return &ResultSet{Columns: []string{"Log_name", "Pos", "Event_type", "Server_id", "End_log_pos", "Info"}, Rows: [][]any{}}, true, nil
		}
		rs, err := db.showBinlogEventsResult(sql)
		return rs, true, err
	case strings.Contains(low, "show replication channels"):
		return db.showReplicationChannelsResult(), true, nil
	case strings.Contains(low, "show replica status") || strings.Contains(low, "show slave status") || strings.Contains(low, "show all slaves status"):
		return db.showReplicaStatusForSQL(sql), true, nil
	case strings.Contains(low, "show replicas"):
		rs := db.showReplicaStatusForSQL(sql)
		return rs, true, nil
	case strings.Contains(low, "show slave hosts") || strings.Contains(low, "show replica hosts"):
		return &ResultSet{Columns: []string{"Server_id", "Host", "Port", "Master_id", "Slave_UUID"}, Rows: [][]any{}}, true, nil
	case strings.Contains(low, "show open tables"):
		return db.showOpenTablesResult(), true, nil
	case strings.Contains(low, "show triggers"):
		return db.showTriggersResult(), true, nil
	case strings.Contains(low, "show events"):
		return db.showEventsResult(), true, nil
	case strings.Contains(low, "show plugins"):
		var rows [][]any
		for _, pl := range db.activePlugins() {
			rows = append(rows, []any{pl.Name, "ACTIVE", pl.Type, pl.Library, pl.License})
		}
		return &ResultSet{Columns: []string{"Name", "Status", "Type", "Library", "License"}, Rows: rows}, true, nil
	case strings.Contains(low, "show privileges"):
		return &ResultSet{Columns: []string{"Privilege", "Context", "Comment"}, Rows: [][]any{}}, true, nil
	case strings.Contains(low, "show transaction status"):
		return &ResultSet{Columns: []string{"Transaction_status"}, Rows: [][]any{{"NONE"}}}, true, nil
	case strings.Contains(low, "show vschema") || strings.Contains(low, "show vitess"):
		return &ResultSet{Columns: []string{"Keyspace", "Name", "Value"}, Rows: [][]any{}}, true, nil
	}
	return nil, false, nil
}

func systemVarText(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func parseColumnsTable(sql string) string {
	low := strings.ToLower(sql)
	for _, marker := range []string{" columns from ", " columns in ", " fields from ", " fields in "} {
		if i := strings.Index(low, marker); i >= 0 {
			rest := strings.TrimSpace(sql[i+len(marker):])
			return readQualifiedSQLToken(rest)
		}
	}
	return ""
}

func (db *DB) showIndexesResult(table string) (*ResultSet, error) {
	table = cleanTableToken(table)
	s, err := db.tableSchemaLocked(table)
	if err != nil {
		return nil, fmt.Errorf("Table '%s.%s' doesn't exist", baseDirName(db.dir), table)
	}
	rows := [][]any{}
	for _, c := range s.Columns {
		key := ""
		nonUnique := int64(1)
		if c.Primary {
			key = "PRIMARY"
			nonUnique = 0
		} else if c.Unique {
			key = c.Name
			nonUnique = 0
		}
		if key == "" {
			continue
		}
		nullable := ""
		if c.Nullable {
			nullable = "YES"
		}
		rows = append(rows, []any{s.Name, nonUnique, key, int64(1), c.Name, "A", int64(0), nil, nil, nullable, "BTREE", "", "", "YES", nil})
	}
	seenGroup := map[string]bool{}
	for _, g := range s.UniqueGroups {
		seenGroup[strings.Join(g, ",")] = true
		for i, col := range g {
			rows = append(rows, []any{s.Name, int64(0), g[0], int64(i + 1), col, "A", int64(0), nil, nil, "", "BTREE", "", "", "YES", nil})
		}
	}
	for _, idx := range s.Indexes {
		if idx.Unique && seenGroup[strings.Join(idx.Columns, ",")] {
			continue
		}
		nonUnique := int64(1)
		if idx.Unique {
			nonUnique = 0
		}
		typ := "BTREE"
		if idx.Fulltext {
			typ = "FULLTEXT"
		} else if idx.Spatial {
			typ = "SPATIAL"
		}
		visible := "YES"
		if idx.Invisible {
			visible = "NO"
		}
		n := len(idx.Columns)
		if len(idx.Expressions) > n {
			n = len(idx.Expressions)
		}
		if len(idx.PrefixLen) > n {
			n = len(idx.PrefixLen)
		}
		for i := 0; i < n; i++ {
			var colName, exprVal, subPart any
			if i < len(idx.Columns) && idx.Columns[i] != "" {
				colName = idx.Columns[i]
			}
			if i < len(idx.Expressions) && strings.TrimSpace(idx.Expressions[i]) != "" {
				exprVal = idx.Expressions[i]
			}
			if i < len(idx.PrefixLen) && idx.PrefixLen[i] > 0 {
				subPart = int64(idx.PrefixLen[i])
			}
			var coll any = "A"
			if colName == nil {
				coll = nil
			}
			rows = append(rows, []any{s.Name, nonUnique, idx.Name, int64(i + 1), colName, coll, int64(0), subPart, nil, "", typ, "", "", visible, exprVal})
		}
	}
	return &ResultSet{Columns: []string{"Table", "Non_unique", "Key_name", "Seq_in_index", "Column_name", "Collation", "Cardinality", "Sub_part", "Packed", "Null", "Index_type", "Comment", "Index_comment", "Visible", "Expression"}, Rows: rows}, nil
}

// ShowIndexesResult exposes SHOW INDEX metadata with lock handling for callers
// outside the SQL executor (e.g. the MySQL wire SHOW path).
func (db *DB) ShowIndexesResult(table string) (*ResultSet, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.showIndexesResult(table)
}

func createTableSQLFromSchema(s *Schema) string {
	var b strings.Builder
	b.WriteString("CREATE TABLE `" + s.Name + "` (\n")
	first := true
	tableCharset := s.Charset
	tableColl := s.Collation
	if tableCharset == "" {
		if tableColl != "" {
			tableCharset = charsetOfCollation(tableColl)
		} else {
			tableCharset = "utf8mb4"
		}
	}
	if tableColl == "" {
		tableColl = defaultCollationForCharset(tableCharset)
	}
	for _, c := range s.Columns {
		if !first {
			b.WriteString(",\n")
		}
		first = false
		b.WriteString("  `" + c.Name + "` " + c.Type.String())
		if c.SRID != nil && c.Type.Kind == TypeGeometry {
			b.WriteString(fmt.Sprintf(" /*!80003 SRID %d */", *c.SRID))
		}
		if c.Unsigned {
			b.WriteString(" UNSIGNED")
		}
		if c.Zerofill {
			b.WriteString(" ZEROFILL")
		}
		if !c.Nullable {
			b.WriteString(" NOT NULL")
		}
		if c.Type.IsCharacter() && c.Collation != "" {
			if c.Charset != "" && c.Charset != tableCharset {
				b.WriteString(" CHARACTER SET " + c.Charset)
			}
			if c.Collation != tableColl {
				b.WriteString(" COLLATE " + c.Collation)
			}
		}
		if c.HasDefault {
			b.WriteString(" DEFAULT " + c.DefaultSQL)
		}
		if c.OnUpdateSQL != "" {
			b.WriteString(" ON UPDATE " + c.OnUpdateSQL)
		}
		if c.GeneratedSQL != "" {
			b.WriteString(" GENERATED ALWAYS AS (" + c.GeneratedSQL + ") STORED")
		}
		if c.AutoIncrement {
			b.WriteString(" AUTO_INCREMENT")
		}
		if c.Unique && !c.Primary {
			b.WriteString(" UNIQUE")
		}
	}
	if s.PrimaryKey != "" {
		b.WriteString(",\n  PRIMARY KEY (`" + s.PrimaryKey + "`)")
	} else if len(s.PrimaryColumns) > 0 {
		var parts []string
		for _, cn := range s.PrimaryColumns {
			parts = append(parts, "`"+cn+"`")
		}
		b.WriteString(",\n  PRIMARY KEY (" + strings.Join(parts, ",") + ")")
	}
	for _, g := range s.UniqueGroups {
		var parts []string
		for _, cn := range g {
			parts = append(parts, "`"+cn+"`")
		}
		b.WriteString(",\n  UNIQUE KEY (" + strings.Join(parts, ",") + ")")
	}
	for _, chk := range s.CheckSQL {
		b.WriteString(",\n  ")
		idx := len(s.CheckSQL)
		for i, c := range s.CheckSQL {
			if c == chk {
				idx = i
				break
			}
		}
		if idx < len(s.CheckNames) && s.CheckNames[idx] != "" {
			b.WriteString("CONSTRAINT `" + s.CheckNames[idx] + "` ")
		}
		b.WriteString("CHECK (" + chk + ")")
	}
	for _, idx := range s.Indexes {
		n := len(idx.Columns)
		if len(idx.Expressions) > n {
			n = len(idx.Expressions)
		}
		var parts []string
		for i := 0; i < n; i++ {
			col := ""
			if i < len(idx.Columns) {
				col = idx.Columns[i]
			}
			expr := ""
			if i < len(idx.Expressions) {
				expr = idx.Expressions[i]
			}
			if col != "" {
				part := "`" + col + "`"
				if i < len(idx.PrefixLen) && idx.PrefixLen[i] > 0 {
					part += fmt.Sprintf("(%d)", idx.PrefixLen[i])
				}
				parts = append(parts, part)
			} else if expr != "" {
				parts = append(parts, "("+expr+")")
			}
		}
		if len(parts) == 0 {
			continue
		}
		kind := "KEY"
		if idx.Unique {
			kind = "UNIQUE KEY"
		} else if idx.Fulltext {
			kind = "FULLTEXT KEY"
		} else if idx.Spatial {
			kind = "SPATIAL KEY"
		}
		b.WriteString(",\n  " + kind + " `" + idx.Name + "` (" + strings.Join(parts, ",") + ")")
		if idx.Invisible {
			b.WriteString(" /*!80000 INVISIBLE */")
		}
	}
	for _, fk := range s.ForeignKeys {
		cols := make([]string, len(fk.Columns))
		for i, cn := range fk.Columns {
			cols[i] = "`" + cn + "`"
		}
		refCols := fk.RefColumns
		var refParts []string
		for _, cn := range refCols {
			refParts = append(refParts, "`"+cn+"`")
		}
		refName := "`" + fk.RefTable + "`"
		b.WriteString(",\n  ")
		if fk.Name != "" {
			b.WriteString("CONSTRAINT `" + fk.Name + "` ")
		}
		b.WriteString("FOREIGN KEY (" + strings.Join(cols, ",") + ") REFERENCES " + refName)
		if len(refParts) > 0 {
			b.WriteString(" (" + strings.Join(refParts, ",") + ")")
		}
		if a := normalizeFKAction(fk.OnDelete); a != "" && a != "RESTRICT" && a != "NO ACTION" {
			b.WriteString(" ON DELETE " + a)
		}
		if a := normalizeFKAction(fk.OnUpdate); a != "" && a != "RESTRICT" && a != "NO ACTION" {
			b.WriteString(" ON UPDATE " + a)
		}
	}
	b.WriteString("\n) ENGINE=" + func() string {
		if s.Engine != "" {
			return s.Engine
		}
		return "InnoDB"
	}() + " DEFAULT CHARSET=" + tableCharset + " COLLATE=" + tableColl)
	if s.RowFormat != "" {
		b.WriteString(" ROW_FORMAT=" + s.RowFormat)
	}
	if s.Tablespace != "" {
		b.WriteString(" TABLESPACE `" + s.Tablespace + "`")
	}
	if s.Compression != "" {
		b.WriteString(" COMPRESSION='" + s.Compression + "'")
	}
	if s.Encryption != "" {
		b.WriteString(" ENCRYPTION='" + s.Encryption + "'")
	}
	if s.Comment != "" {
		b.WriteString(" COMMENT='" + strings.ReplaceAll(s.Comment, "'", "''") + "'")
	}
	if s.DataDirectory != "" {
		b.WriteString(" DATA DIRECTORY='" + strings.ReplaceAll(s.DataDirectory, "'", "''") + "'")
	}
	if s.IndexDirectory != "" {
		b.WriteString(" INDEX DIRECTORY='" + strings.ReplaceAll(s.IndexDirectory, "'", "''") + "'")
	}
	if s.BackfillRow != nil {
		if *s.BackfillRow {
			b.WriteString(" BACKFILL_ROW=1")
		} else {
			b.WriteString(" BACKFILL_ROW=0")
		}
	}
	if pm := s.Partition; pm != nil {
		engine := s.Engine
		if engine == "" {
			engine = "InnoDB"
		}
		expr := pm.ExprSQL
		if pm.Column != "" {
			expr = "`" + pm.Column + "`"
		} else if pm.ColumnsForm && expr != "" {
			parts := splitTopLevelCSV(expr)
			for i, p := range parts {
				p = strings.TrimSpace(p)
				if rePartitionIdent.MatchString(p) && !strings.HasPrefix(p, "`") {
					p = "`" + p + "`"
				}
				parts[i] = p
			}
			expr = strings.Join(parts, ",")
		}
		version := "/*!50100 "
		if pm.ColumnsForm {
			version = "/*!50500 "
		}
		if pm.ColumnsForm {
			b.WriteString(" " + version + "PARTITION BY " + pm.Kind + "  COLUMNS(" + expr + ")")
		} else {
			b.WriteString(" " + version + "PARTITION BY " + pm.Kind + " (" + expr + ")")
		}
		if pm.SubKind != "" {
			subExpr := pm.SubExprSQL
			if pm.SubColumn != "" {
				subExpr = "`" + pm.SubColumn + "`"
			}
			b.WriteString("\nSUBPARTITION BY " + pm.SubKind + " (" + subExpr + ")")
			if pm.SubPartitions > 0 {
				b.WriteString(fmt.Sprintf("\nSUBPARTITIONS %d", pm.SubPartitions))
			}
		}
		if strings.EqualFold(pm.Kind, "HASH") {
			if len(pm.Parts) > 0 {
				b.WriteString(fmt.Sprintf("\nPARTITIONS %d ", len(pm.Parts)))
			} else {
				b.WriteString(" ")
			}
			b.WriteString("*/")
			return b.String()
		}
		if len(pm.Parts) > 0 {
			var entries []string
			for _, pe := range pm.Parts {
				ent := "PARTITION " + pe.Name
				switch pm.Kind {
				case "RANGE":
					if strings.EqualFold(strings.TrimSpace(pe.LessThan), "MAXVALUE") {
						ent += " VALUES LESS THAN MAXVALUE"
					} else {
						ent += " VALUES LESS THAN (" + pe.LessThan + ")"
					}
				case "LIST":
					ent += " VALUES IN (" + strings.Join(pe.Values, ",") + ")"
				}
				if len(pe.SubParts) > 0 {
					var sps []string
					for _, sp := range pe.SubParts {
						spText := "SUBPARTITION `" + sp.Name + "`"
						switch pm.SubKind {
						case "RANGE":
							if strings.EqualFold(strings.TrimSpace(sp.LessThan), "MAXVALUE") {
								spText += " VALUES LESS THAN MAXVALUE"
							} else {
								spText += " VALUES LESS THAN (" + sp.LessThan + ")"
							}
						case "LIST":
							spText += " VALUES IN (" + strings.Join(sp.Values, ",") + ")"
						}
						spText += " ENGINE = " + engine
						sps = append(sps, spText)
					}
					ent += " (" + strings.Join(sps, ", ") + ")"
				}
				ent += " ENGINE = " + engine
				entries = append(entries, ent)
			}
			b.WriteString("\n(" + strings.Join(entries, ",\n ") + ") */")
		} else {
			b.WriteString(" */")
		}
	}
	return b.String()
}

func (db *DB) showTableStatusResult(sql string) (*ResultSet, bool, error) {
	cols := []string{"Name", "Engine", "Version", "Row_format", "Rows", "Avg_row_length", "Data_length", "Max_data_length", "Index_length", "Data_free", "Auto_increment", "Create_time", "Update_time", "Check_time", "Collation", "Checksum", "Create_options", "Comment"}
	var rows [][]any
	for _, name := range db.TableNames() {
		t := db.tables[name]
		if t == nil {
			continue
		}
		var live int64
		_ = t.Scan(func(slot uint64, raw []byte) error {
			if raw[0] == StatusLive {
				live++
			}
			return nil
		})
		coll := t.Schema.Collation
		if coll == "" {
			coll = db.collationOrDefault()
		}
		eng := t.Schema.Engine
		if eng == "" {
			eng = "InnoDB"
		}
		rf := t.Schema.RowFormat
		if rf == "" {
			rf = "Fixed"
		}
		rows = append(rows, []any{name, eng, int64(10), rf, live, int64(t.Schema.RowWidth), int64(t.SlotCount()) * int64(t.Schema.RowWidth), nil, int64(0), int64(0), nil, nil, nil, nil, coll, nil, "", t.Schema.Comment})
	}
	return &ResultSet{Columns: cols, Rows: rows}, true, nil
}

func (db *DB) adminDescribeResult(sql string) (*ResultSet, error) {
	rest := strings.TrimSpace(stripSQLComments(sql))
	low := strings.ToLower(rest)
	if strings.HasPrefix(low, "describe") {
		rest = strings.TrimSpace(rest[len("describe"):])
	} else if strings.HasPrefix(low, "desc") {
		rest = strings.TrimSpace(rest[len("desc"):])
	}
	if rest == "" {
		return nil, fmt.Errorf("DESCRIBE requires a table name")
	}
	lowRest := strings.ToLower(rest)
	if strings.HasPrefix(lowRest, "select") || strings.HasPrefix(lowRest, "with") || strings.HasPrefix(lowRest, "explain") || strings.HasPrefix(lowRest, "insert") || strings.HasPrefix(lowRest, "update") || strings.HasPrefix(lowRest, "delete") {
		return &ResultSet{Columns: []string{"plan"}, Rows: [][]any{{"DESCRIBE/EXPLAIN statement (planning details not expanded)"}}}, nil
	}
	tok := readQualifiedSQLToken(rest)
	return db.showColumnsResult(tok)
}

func (db *DB) adminVExplainResult(sql string) (*ResultSet, error) {
	return &ResultSet{Columns: []string{"plan"}, Rows: [][]any{{"VEXPLAIN is a Vitess extension; mkddb executes queries directly without Vitess routing"}}}, nil
}
