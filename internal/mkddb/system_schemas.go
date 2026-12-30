package mkddb

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

func relFromRows(alias string, cols []relColumn, rows [][]any) *relation {
	rel := &relation{cols: cols, rows: rows}
	if rel.rows == nil {
		rel.rows = [][]any{}
	}
	for i := range rel.cols {
		rel.cols[i].Table = alias
		rel.cols[i].OrgTable = alias
	}
	return rel
}

func unixToMySQLTime(sec int64) any {
	if sec <= 0 {
		return nil
	}
	return time.Unix(sec, 0).UTC().Format("2006-01-02 15:04:05")
}

// mysqlSchemaRelation exposes the MySQL system schema tables (mysql.user,
// mysql.db, mysql.tables_priv, mysql.proc, mysql.event, ...) backed by live
// engine authorization/routine/event metadata.
func (db *DB) mysqlSchemaRelation(name, alias string) (*relation, bool, error) {
	dbName := baseDirName(db.dir)
	switch strings.ToLower(name) {
	case "user":
		cols := []relColumn{
			vcol("Host", TypeVarchar, 255), vcol("User", TypeVarchar, 32),
			vcol("Select_priv", TypeVarchar, 1), vcol("Insert_priv", TypeVarchar, 1),
			vcol("Update_priv", TypeVarchar, 1), vcol("Delete_priv", TypeVarchar, 1),
			vcol("Create_priv", TypeVarchar, 1), vcol("Drop_priv", TypeVarchar, 1),
			vcol("Reload_priv", TypeVarchar, 1), vcol("Shutdown_priv", TypeVarchar, 1),
			vcol("Process_priv", TypeVarchar, 1), vcol("File_priv", TypeVarchar, 1),
			vcol("Grant_priv", TypeVarchar, 1), vcol("References_priv", TypeVarchar, 1),
			vcol("Index_priv", TypeVarchar, 1), vcol("Alter_priv", TypeVarchar, 1),
			vcol("Show_db_priv", TypeVarchar, 1), vcol("Super_priv", TypeVarchar, 1),
			vcol("Create_tmp_table_priv", TypeVarchar, 1), vcol("Lock_tables_priv", TypeVarchar, 1),
			vcol("Execute_priv", TypeVarchar, 1), vcol("Repl_slave_priv", TypeVarchar, 1),
			vcol("Repl_client_priv", TypeVarchar, 1), vcol("Create_view_priv", TypeVarchar, 1),
			vcol("Show_view_priv", TypeVarchar, 1), vcol("Create_routine_priv", TypeVarchar, 1),
			vcol("Alter_routine_priv", TypeVarchar, 1), vcol("Create_user_priv", TypeVarchar, 1),
			vcol("Event_priv", TypeVarchar, 1), vcol("Trigger_priv", TypeVarchar, 1),
			vcol("Create_tablespace_priv", TypeVarchar, 1),
			vcol("ssl_type", TypeVarchar, 16), vcol("ssl_cipher", TypeVarchar, 255),
			vcol("x509_issuer", TypeVarchar, 255), vcol("x509_subject", TypeVarchar, 255),
			vcolInt("max_questions"), vcolInt("max_updates"), vcolInt("max_connections"), vcolInt("max_user_connections"),
			vcol("plugin", TypeVarchar, 64), vcol("authentication_string", TypeVarchar, 255),
			vcol("password_expired", TypeVarchar, 1), vcol("password_last_changed", TypeVarchar, 32),
			vcolInt("password_lifetime"), vcol("account_locked", TypeVarchar, 1), vcol("User_attributes", TypeVarchar, 512),
		}
		const userPrivCols = 29
		userPrivOrder := []string{
			"SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "RELOAD", "SHUTDOWN", "PROCESS", "FILE",
			"GRANT OPTION", "REFERENCES", "INDEX", "ALTER", "SHOW DATABASES", "SUPER", "CREATE TEMPORARY TABLES",
			"LOCK TABLES", "EXECUTE", "REPLICATION SLAVE", "REPLICATION CLIENT", "CREATE VIEW", "SHOW VIEW",
			"CREATE ROUTINE", "ALTER ROUTINE", "CREATE USER", "EVENT", "TRIGGER", "CREATE TABLESPACE",
		}
		var rows [][]any
		for _, u := range db.authzUsersWithImplicitRoot() {
			privs := db.effectivePrivileges(u)
			row := []any{"localhost", u.User}
			for i := 0; i < userPrivCols; i++ {
				if hasPrivilegeSet(privs, userPrivOrder[i]) {
					row = append(row, "Y")
				} else {
					row = append(row, "N")
				}
			}
			plugin := u.Plugin
			if plugin == "" {
				plugin = "mysql_native_password"
			}
			locked := "N"
			if u.Locked {
				locked = "Y"
			}
			row = append(row, "", "", "", "", int64(0), int64(0), int64(0), int64(0),
				plugin, "", "N", nil, nil, locked, "")
			rows = append(rows, row)
		}
		return relFromRows(alias, cols, rows), true, nil
	case "db":
		cols := []relColumn{
			vcol("Host", TypeVarchar, 255), vcol("Db", TypeVarchar, 64), vcol("User", TypeVarchar, 32),
			vcol("Select_priv", TypeVarchar, 1), vcol("Insert_priv", TypeVarchar, 1),
			vcol("Update_priv", TypeVarchar, 1), vcol("Delete_priv", TypeVarchar, 1),
			vcol("Create_priv", TypeVarchar, 1), vcol("Drop_priv", TypeVarchar, 1),
			vcol("Grant_priv", TypeVarchar, 1), vcol("References_priv", TypeVarchar, 1),
			vcol("Index_priv", TypeVarchar, 1), vcol("Alter_priv", TypeVarchar, 1),
			vcol("Create_tmp_table_priv", TypeVarchar, 1), vcol("Lock_tables_priv", TypeVarchar, 1),
			vcol("Create_view_priv", TypeVarchar, 1), vcol("Show_view_priv", TypeVarchar, 1),
			vcol("Create_routine_priv", TypeVarchar, 1), vcol("Alter_routine_priv", TypeVarchar, 1),
			vcol("Execute_priv", TypeVarchar, 1), vcol("Event_priv", TypeVarchar, 1), vcol("Trigger_priv", TypeVarchar, 1),
		}
		var rows [][]any
		for _, u := range db.authzUsersWithImplicitRoot() {
			privs := db.effectivePrivileges(u)
			for _, g := range u.Grants {
				if g.Table != "" && g.Table != "*" {
					continue
				}
				d := g.Database
				if d == "" {
					d = "*"
				}
				row := []any{"localhost", d, u.User}
				for _, p := range dbPrivOrder {
					if hasPrivilegeSet(privs, p) {
						row = append(row, "Y")
					} else {
						row = append(row, "N")
					}
				}
				rows = append(rows, row)
			}
		}
		return relFromRows(alias, cols, rows), true, nil
	case "tables_priv":
		cols := []relColumn{
			vcol("Host", TypeVarchar, 255), vcol("Db", TypeVarchar, 64), vcol("User", TypeVarchar, 32),
			vcol("Table_name", TypeVarchar, 64), vcol("Grantor", TypeVarchar, 128),
			vcol("Timestamp", TypeVarchar, 32), vcol("Table_priv", TypeVarchar, 512), vcol("Column_priv", TypeVarchar, 256),
		}
		var rows [][]any
		for _, u := range db.authzUsersWithImplicitRoot() {
			for _, g := range u.Grants {
				if g.Table == "" || g.Table == "*" {
					continue
				}
				d := g.Database
				if d == "" {
					d = "*"
				}
				rows = append(rows, []any{"localhost", d, u.User, g.Table, "root@localhost", "", strings.Join(g.Privileges, ","), ""})
			}
		}
		return relFromRows(alias, cols, rows), true, nil
	case "columns_priv":
		cols := []relColumn{
			vcol("Host", TypeVarchar, 255), vcol("Db", TypeVarchar, 64), vcol("User", TypeVarchar, 32),
			vcol("Table_name", TypeVarchar, 64), vcol("Column_name", TypeVarchar, 64),
			vcol("Timestamp", TypeVarchar, 32), vcol("Column_priv", TypeVarchar, 256),
		}
		return relFromRows(alias, cols, nil), true, nil
	case "resource_groups":
		cols := []relColumn{
			vcol("RESOURCE_GROUP_NAME", TypeVarchar, 64),
			{Name: "RESOURCE_GROUP_TYPE", HasType: true, Type: ColumnType{Kind: TypeEnum, Values: []string{"SYSTEM", "USER"}}},
			vcolInt("RESOURCE_GROUP_ENABLED"),
			vcol("VCPU_IDS", TypeBlob, 0),
			vcolInt("THREAD_PRIORITY"),
		}
		return relFromRows(alias, cols, db.resourceGroupRows()), true, nil
	case "procs_priv":
		cols := []relColumn{
			vcol("Host", TypeVarchar, 255), vcol("Db", TypeVarchar, 64), vcol("User", TypeVarchar, 32),
			vcol("Routine_name", TypeVarchar, 64), vcol("Routine_type", TypeVarchar, 32),
			vcol("Grantor", TypeVarchar, 128), vcol("Proc_priv", TypeVarchar, 256), vcol("Timestamp", TypeVarchar, 32),
		}
		var rows [][]any
		for _, u := range db.AuthzUsersInfo() {
			for _, g := range u.Grants {
				if g.ObjectType == "" {
					continue
				}
				rows = append(rows, []any{"%", g.Database, u.User, g.Table, g.ObjectType, "", strings.Join(g.Privileges, ","), ""})
			}
		}
		return relFromRows(alias, cols, rows), true, nil
	case "proc":
		cols := []relColumn{
			vcol("db", TypeVarchar, 64), vcol("name", TypeVarchar, 64), vcol("type", TypeVarchar, 9),
			vcol("specific_name", TypeVarchar, 64), vcol("language", TypeVarchar, 3),
			vcol("sql_data_access", TypeVarchar, 17), vcol("is_deterministic", TypeVarchar, 3),
			vcol("security_type", TypeVarchar, 9), vcol("param_list", TypeVarchar, 512), vcol("returns", TypeVarchar, 128),
			vcol("body", TypeVarchar, 2048), vcol("definer", TypeVarchar, 128), vcol("created", TypeVarchar, 32),
			vcol("modified", TypeVarchar, 32), vcol("sql_mode", TypeVarchar, 256), vcol("comment", TypeVarchar, 256),
			vcol("character_set_client", TypeVarchar, 32), vcol("collation_connection", TypeVarchar, 64),
			vcol("db_collation", TypeVarchar, 64), vcol("body_utf8", TypeVarchar, 2048),
		}
		names := make([]string, 0, len(db.routines))
		for n := range db.routines {
			names = append(names, n)
		}
		sort.Strings(names)
		var rows [][]any
		for _, n := range names {
			rd := db.routines[n]
			if rd.Kind == "udf" {
				continue
			}
			rtype := "PROCEDURE"
			if rd.Kind == "function" {
				rtype = "FUNCTION"
			}
			dataAccess := rd.DataAccess
			if dataAccess == "" {
				dataAccess = "CONTAINS SQL"
			}
			security := rd.Security
			if security == "" {
				security = "DEFINER"
			}
			det := "NO"
			if rd.Deterministic {
				det = "YES"
			}
			rows = append(rows, []any{dbName, rd.Name, rtype, rd.Name, "SQL", dataAccess, det, security,
				rd.ParamsSQL, strings.ToLower(rd.ReturnType), rd.BodySQL, routineDefinerTextDef(rd.Definer), "", "", db.SQLMode(), rd.Comment, "utf8mb4", db.Collation(), db.Collation(), rd.BodySQL})
		}
		return relFromRows(alias, cols, rows), true, nil
	case "func":
		cols := []relColumn{
			vcol("name", TypeChar, 64), vcol("ret", TypeTinyInt, 1), vcol("dl", TypeChar, 128), vcol("type", TypeVarchar, 16),
		}
		names := make([]string, 0, len(db.routines))
		for n, rd := range db.routines {
			if rd.Kind == "udf" {
				names = append(names, n)
			}
		}
		sort.Strings(names)
		var rows [][]any
		for _, n := range names {
			rd := db.routines[n]
			ftype := "function"
			if rd.Aggregate {
				ftype = "aggregate"
			}
			rows = append(rows, []any{rd.Name, udfReturnCode(rd.ReturnType), rd.Library, ftype})
		}
		return relFromRows(alias, cols, rows), true, nil
	case "event":
		cols := []relColumn{
			vcol("db", TypeVarchar, 64), vcol("name", TypeVarchar, 64), vcol("body", TypeVarchar, 2048),
			vcol("definer", TypeVarchar, 128), vcol("execute_at", TypeVarchar, 32),
			vcolInt("interval_value"), vcol("interval_field", TypeVarchar, 32), vcol("created", TypeVarchar, 32),
			vcol("modified", TypeVarchar, 32), vcol("last_executed", TypeVarchar, 32), vcol("starts", TypeVarchar, 32),
			vcol("ends", TypeVarchar, 32), vcol("status", TypeVarchar, 16), vcol("on_completion", TypeVarchar, 16),
			vcol("sql_mode", TypeVarchar, 256), vcol("comment", TypeVarchar, 256), vcolInt("originator"),
			vcol("time_zone", TypeVarchar, 64), vcol("character_set_client", TypeVarchar, 32),
			vcol("collation_connection", TypeVarchar, 64), vcol("db_collation", TypeVarchar, 64), vcol("body_utf8", TypeVarchar, 2048),
		}
		names := make([]string, 0, len(db.events))
		for n := range db.events {
			names = append(names, n)
		}
		sort.Strings(names)
		var rows [][]any
		for _, n := range names {
			ed := db.events[n]
			status := "DISABLED"
			if ed.Enabled {
				status = "ENABLED"
			}
			var starts, ends, lastExec any
			if ed.StartsMs > 0 {
				starts = unixToMySQLTime(ed.StartsMs / 1000)
			}
			if ed.EndsMs > 0 {
				ends = unixToMySQLTime(ed.EndsMs / 1000)
			}
			if ed.LastRunMs > 0 {
				lastExec = unixToMySQLTime(ed.LastRunMs / 1000)
			}
			rows = append(rows, []any{dbName, ed.Name, ed.BodySQL, "root@localhost", nil, int64(ed.IntervalValue),
				strings.ToUpper(ed.IntervalField), "", "", lastExec, starts, ends, status, "NOT PRESERVE",
				db.SQLMode(), ed.Comment, int64(1), "SYSTEM", "utf8mb4", db.Collation(), db.Collation(), ed.BodySQL})
		}
		return relFromRows(alias, cols, rows), true, nil
	case "servers":
		cols := []relColumn{
			vcol("Server_name", TypeVarchar, 64), vcol("Host", TypeVarchar, 64), vcol("Db", TypeVarchar, 64),
			vcol("Username", TypeVarchar, 64), vcol("Password", TypeVarchar, 64), vcolInt("Port"),
			vcol("Socket", TypeVarchar, 64), vcol("Wrapper", TypeVarchar, 64), vcol("Owner", TypeVarchar, 64),
		}
		return relFromRows(alias, cols, nil), true, nil
	case "tablespaces", "innodb_tablespaces":
		cols := []relColumn{vcol("NAME", TypeVarchar, 64), vcol("ENGINE", TypeVarchar, 64), vcol("FILE", TypeVarchar, 255), vcolInt("FILE_BLOCK_SIZE"), vcol("ENCRYPTION", TypeVarchar, 1), vcol("COMMENT", TypeVarchar, 255)}
		var rows [][]any
		if db.cat != nil {
			names := make([]string, 0, len(db.cat.Tablespaces))
			for n := range db.cat.Tablespaces {
				names = append(names, n)
			}
			sort.Strings(names)
			for _, n := range names {
				d := db.cat.Tablespaces[n]
				rows = append(rows, []any{d.Name, d.Engine, d.File, d.FileBlockSize, d.Encryption, d.Comment})
			}
		}
		return relFromRows(alias, cols, rows), true, nil
	case "plugin":
		cols := []relColumn{vcol("name", TypeVarchar, 64), vcol("dl", TypeVarchar, 128), vcol("status", TypeVarchar, 16), vcol("type", TypeVarchar, 16), vcol("library", TypeVarchar, 128), vcol("license", TypeVarchar, 64)}
		var rows [][]any
		for _, pl := range db.activePlugins() {
			rows = append(rows, []any{pl.Name, "", "ACTIVE", pl.Type, pl.Library, pl.License})
		}
		return relFromRows(alias, cols, rows), true, nil
	case "role_edges":
		cols := []relColumn{vcol("FROM_HOST", TypeVarchar, 255), vcol("FROM_USER", TypeVarchar, 32), vcol("TO_HOST", TypeVarchar, 255), vcol("TO_USER", TypeVarchar, 32), vcol("WITH_ADMIN_OPTION", TypeVarchar, 1)}
		var rows [][]any
		for _, r := range db.AuthzRolesInfo() {
			for _, m := range r.Roles {
				rows = append(rows, []any{"%", r.Name, "localhost", m, "N"})
			}
		}
		for _, u := range db.AuthzUsersInfo() {
			for _, r := range u.Roles {
				rows = append(rows, []any{"%", r, "localhost", u.User, "N"})
			}
		}
		return relFromRows(alias, cols, rows), true, nil
	case "default_roles":
		cols := []relColumn{vcol("HOST", TypeVarchar, 255), vcol("USER", TypeVarchar, 32), vcol("DEFAULT_ROLE_HOST", TypeVarchar, 255), vcol("DEFAULT_ROLE_USER", TypeVarchar, 32)}
		return relFromRows(alias, cols, nil), true, nil
	case "global_grants":
		cols := []relColumn{vcol("USER", TypeVarchar, 32), vcol("HOST", TypeVarchar, 255), vcol("PRIV", TypeVarchar, 32), vcol("WITH_GRANT_OPTION", TypeVarchar, 1)}
		return relFromRows(alias, cols, nil), true, nil
	case "time_zone_name":
		cols := []relColumn{vcol("Name", TypeVarchar, 64), vcolInt("Time_zone_id")}
		return relFromRows(alias, cols, loadTimezoneCatalog().names), true, nil
	case "time_zone":
		cols := []relColumn{vcolInt("Time_zone_id"), vcol("Use_leap_seconds", TypeVarchar, 1)}
		return relFromRows(alias, cols, loadTimezoneCatalog().zones), true, nil
	case "time_zone_transition":
		cols := []relColumn{vcolInt("Time_zone_id"), vcolInt("Transition_time"), vcolInt("Transition_type_id")}
		return relFromRows(alias, cols, loadTimezoneCatalog().trans), true, nil
	case "time_zone_transition_type":
		cols := []relColumn{vcolInt("Time_zone_id"), vcolInt("Transition_type_id"), vcolInt("Offset"), vcolInt("Is_DST"), vcol("Abbreviation", TypeVarchar, 8)}
		return relFromRows(alias, cols, loadTimezoneCatalog().types), true, nil
	case "time_zone_leap_second":
		cols := []relColumn{vcolInt("Transition_time"), vcolInt("Correction")}
		return relFromRows(alias, cols, nil), true, nil
	case "user_attributes":
		cols := []relColumn{vcol("User", TypeVarchar, 32), vcol("Host", TypeVarchar, 255), vcol("Attr_name", TypeVarchar, 64), vcol("Attr_value", TypeVarchar, 1024), vcol("Timestamp", TypeVarchar, 32)}
		return relFromRows(alias, cols, nil), true, nil
	default:
		if rel, ok := db.mysqlExtraSchemaRelation(strings.ToLower(name), alias); ok {
			return rel, true, nil
		}
	}
	return nil, false, nil
}

var dbPrivOrder = []string{"SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "GRANT OPTION", "REFERENCES", "INDEX", "ALTER", "CREATE TEMPORARY TABLES", "LOCK TABLES", "CREATE VIEW", "SHOW VIEW", "CREATE ROUTINE", "ALTER ROUTINE", "EXECUTE", "EVENT", "TRIGGER"}

func (db *DB) effectivePrivileges(u AuthzUserInfo) map[string]bool {
	out := map[string]bool{}
	addGrants := func(gs []AuthGrant) {
		for _, g := range gs {
			for _, p := range g.Privileges {
				out[strings.ToUpper(strings.TrimSpace(p))] = true
			}
		}
	}
	addGrants(u.Grants)
	if db.authz != nil {
		roles := append([]string(nil), u.Roles...)
		for len(roles) > 0 {
			r := roles[0]
			roles = roles[1:]
			if rp, ok := db.authz.Roles[strings.ToLower(r)]; ok && rp != nil {
				addGrants(rp.Grants)
				roles = append(roles, rp.Roles...)
			}
		}
	}
	return out
}

func hasPrivilegeSet(privs map[string]bool, p string) bool {
	if privs["ALL"] || privs["ALL PRIVILEGES"] {
		return true
	}
	if privs[p] {
		return true
	}
	switch p {
	case "CREATE TEMPORARY TABLES":
		return privs["CREATE TEMPORARY TABLES"] || privs["CREATE TMP TABLES"]
	case "GRANT OPTION":
		return privs["GRANT OPTION"]
	}
	return false
}

func (db *DB) authzUsersWithImplicitRoot() []AuthzUserInfo {
	users := db.AuthzUsersInfo()
	if len(users) == 0 {
		return []AuthzUserInfo{{User: "root", Plugin: "mysql_native_password", Grants: []AuthGrant{{Database: "*", Table: "*", Privileges: []string{"ALL"}}}}}
	}
	return users
}

// sysSchemaRelation exposes common sys schema views computed from live engine
// metadata and performance_schema/data dictionary state.
func (db *DB) sysSchemaRelation(name, alias string) (*relation, bool, error) {
	dbName := baseDirName(db.dir)
	switch strings.ToLower(name) {
	case "version":
		cols := []relColumn{vcol("sys_version", TypeVarchar, 64), vcol("mysql_version", TypeVarchar, 64)}
		return relFromRows(alias, cols, [][]any{{"2.0.0", ServerVersion}}), true, nil
	case "processlist":
		cols := []relColumn{
			vcolInt("thd_id"), vcolInt("conn_id"), vcol("user", TypeVarchar, 32), vcol("db", TypeVarchar, 64),
			vcol("command", TypeVarchar, 32), vcol("state", TypeVarchar, 64), vcolInt("time"),
			vcol("current_statement", TypeVarchar, 1024), vcol("statement_latency", TypeVarchar, 32),
			vcol("progress", TypeVarchar, 32), vcol("lock_latency", TypeVarchar, 32),
			vcolInt("rows_examined"), vcolInt("rows_sent"), vcolInt("rows_affected"),
			vcolInt("tmp_tables"), vcolInt("tmp_disk_tables"), vcol("full_scan", TypeVarchar, 3),
			vcol("last_statement", TypeVarchar, 1024), vcol("last_statement_latency", TypeVarchar, 32),
		}
		tid := db.ownerID
		if tid == 0 {
			tid = 1
		}
		cmd := db.lastCommand
		if cmd == "" {
			cmd = "Sleep"
		}
		rows := [][]any{{int64(tid), int64(tid), "root", dbName, cmd, "", int64(0), db.lastSQL, nil, nil, nil,
			int64(0), int64(0), int64(0), int64(0), int64(0), "NO", db.lastSQL, nil}}
		return relFromRows(alias, cols, rows), true, nil
	case "schema_table_statistics":
		cols := []relColumn{
			vcol("table_schema", TypeVarchar, 64), vcol("table_name", TypeVarchar, 128),
			vcol("total_latency", TypeVarchar, 32), vcolInt("rows_fetched"), vcol("fetch_latency", TypeVarchar, 32),
			vcolInt("rows_inserted"), vcol("insert_latency", TypeVarchar, 32),
			vcolInt("rows_updated"), vcol("update_latency", TypeVarchar, 32),
			vcolInt("rows_deleted"), vcol("delete_latency", TypeVarchar, 32),
			vcolInt("io_read_requests"), vcol("io_read", TypeVarchar, 32), vcol("io_read_latency", TypeVarchar, 32),
			vcolInt("io_write_requests"), vcol("io_write", TypeVarchar, 32), vcol("io_write_latency", TypeVarchar, 32),
			vcolInt("io_misc_requests"), vcol("io_misc_latency", TypeVarchar, 32),
		}
		var rows [][]any
		for _, tn := range db.TableNames() {
			var live int64
			if t := db.tables[tn]; t != nil {
				_ = t.Scan(func(slot uint64, raw []byte) error {
					if raw[0] == StatusLive {
						live++
					}
					return nil
				})
			}
			rows = append(rows, []any{dbName, tn, "0 ps", live, "0 ps", int64(0), "0 ps", int64(0), "0 ps", int64(0), "0 ps",
				int64(0), "0", "0 ps", int64(0), "0", "0 ps", int64(0), "0 ps"})
		}
		return relFromRows(alias, cols, rows), true, nil
	case "schema_index_statistics":
		cols := []relColumn{
			vcol("table_schema", TypeVarchar, 64), vcol("table_name", TypeVarchar, 128), vcol("index_name", TypeVarchar, 128),
			vcolInt("rows_selected"), vcol("select_latency", TypeVarchar, 32),
			vcolInt("rows_inserted"), vcol("insert_latency", TypeVarchar, 32),
			vcolInt("rows_updated"), vcol("update_latency", TypeVarchar, 32),
			vcolInt("rows_deleted"), vcol("delete_latency", TypeVarchar, 32),
		}
		var rows [][]any
		for _, tn := range db.TableNames() {
			s, err := db.tableSchemaLocked(tn)
			if err != nil {
				continue
			}
			for _, idx := range s.Indexes {
				rows = append(rows, []any{dbName, tn, idx.Name, int64(0), "0 ps", int64(0), "0 ps", int64(0), "0 ps", int64(0), "0 ps"})
			}
		}
		return relFromRows(alias, cols, rows), true, nil
	case "statements_with_errors_or_warnings":
		cols := []relColumn{
			vcol("db", TypeVarchar, 64), vcolInt("exec_count"), vcolInt("errors"), vcolInt("warnings"),
			vcol("first_seen", TypeVarchar, 32), vcol("last_seen", TypeVarchar, 32),
			vcol("digest", TypeVarchar, 64), vcol("digest_text", TypeVarchar, 1024),
		}
		var rows [][]any
		for _, d := range db.perfSnapshotDigests() {
			if d.SumErrors == 0 && d.SumWarnings == 0 {
				continue
			}
			var fs, ls any
			if !d.FirstSeen.IsZero() {
				fs = d.FirstSeen.UTC().Format("2006-01-02 15:04:05")
			}
			if !d.LastSeen.IsZero() {
				ls = d.LastSeen.UTC().Format("2006-01-02 15:04:05")
			}
			rows = append(rows, []any{d.Schema, d.Count, d.SumErrors, d.SumWarnings, fs, ls, d.Digest, d.DigestText})
		}
		return relFromRows(alias, cols, rows), true, nil
	case "schema_object_overview":
		cols := []relColumn{vcol("db", TypeVarchar, 64), vcol("object_type", TypeVarchar, 32), vcolInt("count")}
		rows := [][]any{
			{dbName, "BASE TABLE", int64(len(db.TableNames()))},
			{dbName, "VIEW", int64(len(db.views))},
			{dbName, "PROCEDURE", int64(countRoutines(db.routines, "procedure"))},
			{dbName, "FUNCTION", int64(countRoutines(db.routines, "function"))},
			{dbName, "TRIGGER", int64(len(db.triggers))},
			{dbName, "EVENT", int64(len(db.events))},
		}
		return relFromRows(alias, cols, rows), true, nil
	case "io_global_by_file_by_bytes":
		cols := []relColumn{
			vcol("file", TypeVarchar, 512), vcolInt("count_read"), vcol("read", TypeVarchar, 32), vcol("read_latency", TypeVarchar, 32),
			vcolInt("count_write"), vcol("write", TypeVarchar, 32), vcol("write_latency", TypeVarchar, 32),
			vcolInt("count_misc"), vcol("misc", TypeVarchar, 32), vcol("misc_latency", TypeVarchar, 32),
		}
		rows := [][]any{{db.dir, int64(0), "0", "0 ps", int64(0), "0", "0 ps", int64(0), "0", "0 ps"}}
		return relFromRows(alias, cols, rows), true, nil
	case "user_summary":
		cols := []relColumn{
			vcol("user", TypeVarchar, 32), vcolInt("statements"), vcol("statement_latency", TypeVarchar, 32),
			vcolInt("statement_avg_latency"), vcol("table_scans", TypeVarchar, 32), vcolInt("current_connections"), vcolInt("total_connections"),
		}
		rows := [][]any{{"root", db.core.statQuestions.Load(), "0 ps", int64(0), "0", int64(1), int64(1)}}
		return relFromRows(alias, cols, rows), true, nil
	case "host_summary":
		cols := []relColumn{vcol("host", TypeVarchar, 64), vcolInt("statements"), vcol("statement_latency", TypeVarchar, 32), vcolInt("current_connections"), vcolInt("total_connections")}
		rows := [][]any{{"localhost", db.core.statQuestions.Load(), "0 ps", int64(1), int64(1)}}
		return relFromRows(alias, cols, rows), true, nil
	case "sys_config":
		cols := []relColumn{vcol("variable", TypeVarchar, 128), vcol("value", TypeVarchar, 128), vcol("set_time", TypeVarchar, 32), vcol("set_by", TypeVarchar, 128)}
		return relFromRows(alias, cols, nil), true, nil
	case "session":
		return db.sysSchemaRelation("processlist", alias)
	case "innodb_buffer_pool_stats":
		cols := []relColumn{
			vcolInt("pool_id"), vcolInt("pool_size"), vcolInt("free_buffers"), vcolInt("database_pages"),
			vcolInt("modified_database_pages"), vcolInt("pending_decompress"), vcolInt("pending_reads"),
			vcolInt("pending_flush_lru"), vcolInt("pending_flush_list"), vcolInt("pages_made_young"),
			vcolInt("pages_not_made_young"), vcolInt("pages_made_young_rate"), vcolInt("pages_not_made_young_rate"),
			vcolInt("number_pages_read"), vcolInt("number_pages_created"), vcolInt("number_pages_written"),
			vcolInt("number_pages_flushed"), vcolInt("number_pages_get"), vcolInt("hit_rate"), vcolInt("memory_allocated"),
		}
		bp := db.bufferPoolCounters()
		rows := [][]any{{int64(0), bp.totalPages, bp.freePages, bp.dataPages, bp.dirtyPages, int64(0), int64(0),
			int64(0), int64(0), int64(0), int64(0), int64(0), int64(0), bp.reads, bp.writeReqs,
			bp.writeReqs, bp.flushed, bp.readReqs, int64(bp.hitRate()), bp.bytes}}
		return relFromRows(alias, cols, rows), true, nil
	case "memory_global_by_current_bytes":
		cols := []relColumn{vcol("event_name", TypeVarchar, 128), vcolInt("current_count"), vcol("current_alloc", TypeVarchar, 32), vcol("current_avg_alloc", TypeVarchar, 32), vcol("high_count", TypeVarchar, 32), vcol("high_alloc", TypeVarchar, 32)}
		var tableBytes int64
		for _, s := range db.fkCatalogSchemasLocked() {
			if t := db.tables[s.Name]; t != nil {
				tableBytes += int64(t.SlotCount()) * int64(s.RowWidth)
			}
		}
		bp := db.bufferPoolCounters()
		rows := [][]any{
			{"memory/innodb/mkddb_rows", int64(1), fmt.Sprintf("%d bytes", tableBytes), fmt.Sprintf("%d bytes", tableBytes), int64(1), fmt.Sprintf("%d bytes", tableBytes)},
			{"memory/innodb/buf_buf_pool", int64(1), fmt.Sprintf("%d bytes", bp.bytes), fmt.Sprintf("%d bytes", bp.bytes), int64(1), fmt.Sprintf("%d bytes", bp.bytes)},
		}
		return relFromRows(alias, cols, rows), true, nil
	default:
		if rel, ok := db.sysExtraSchemaRelation(strings.ToLower(name), alias); ok {
			return rel, true, nil
		}
	}
	return nil, false, nil
}

func countRoutines(routines map[string]*RoutineDef, kind string) int {
	n := 0
	for _, r := range routines {
		if strings.EqualFold(r.Kind, kind) {
			n++
		}
	}
	return n
}

func udfReturnCode(retType string) int64 {
	switch strings.ToLower(strings.TrimSpace(retType)) {
	case "string":
		return 0
	case "real":
		return 1
	case "integer", "int":
		return 2
	case "decimal", "dec":
		return 3
	default:
		return 2
	}
}
