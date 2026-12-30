package mkddb

import "strings"

// mysqlExtraSchemaRelation serves the remaining mysql.* catalog tables with
// live or seeded rows where applicable and schema-correct empty tables for
// rarely populated diagnostics tables.
func (db *DB) mysqlExtraSchemaRelation(name, alias string) (*relation, bool) {
	switch strings.ToLower(name) {
	case "help_topic":
		cols := []relColumn{
			vcolInt("help_topic_id"), vcol("name", TypeVarchar, 64), vcolInt("help_category_id"),
			vcol("description", TypeText, 0), vcol("example", TypeText, 0), vcol("url", TypeVarchar, 128),
		}
		rows := [][]any{
			{int64(1), "INT", int64(1), "A 32-bit integer data type.", "CREATE TABLE t (i INT);", "https://dev.mysql.com/doc/refman/8.4/en/integer-types.html"},
			{int64(2), "VARCHAR", int64(1), "A variable-length character string.", "CREATE TABLE t (s VARCHAR(64));", "https://dev.mysql.com/doc/refman/8.4/en/char.html"},
			{int64(3), "SELECT", int64(2), "Retrieves rows from tables.", "SELECT 1;", "https://dev.mysql.com/doc/refman/8.4/en/select.html"},
		}
		return relFromRows(alias, cols, rows), true
	case "help_category":
		cols := []relColumn{vcolInt("help_category_id"), vcol("name", TypeVarchar, 64), vcolInt("parent_category_id"), vcol("url", TypeVarchar, 128)}
		rows := [][]any{{int64(1), "Data Types", int64(0), ""}, {int64(2), "SQL Statements", int64(0), ""}}
		return relFromRows(alias, cols, rows), true
	case "help_keyword":
		cols := []relColumn{vcolInt("help_keyword_id"), vcol("name", TypeVarchar, 64)}
		rows := [][]any{{int64(1), "INT"}, {int64(2), "SELECT"}}
		return relFromRows(alias, cols, rows), true
	case "help_relation":
		cols := []relColumn{vcolInt("help_topic_id"), vcolInt("help_keyword_id")}
		rows := [][]any{{int64(1), int64(1)}, {int64(3), int64(2)}}
		return relFromRows(alias, cols, rows), true
	case "component":
		cols := []relColumn{vcolInt("component_id"), vcolInt("component_group_id"), vcolInt("component_urn")}
		cols[2] = vcol("component_urn", TypeText, 0)
		return relFromRows(alias, cols, nil), true
	case "password_history":
		cols := []relColumn{vcol("Host", TypeVarchar, 255), vcol("User", TypeVarchar, 32), vcol("Password_timestamp", TypeVarchar, 32), vcol("Password", TypeVarchar, 255)}
		return relFromRows(alias, cols, nil), true
	case "replication_asynchronous_connection_failover":
		cols := []relColumn{
			vcol("CHANNEL_NAME", TypeVarchar, 64), vcol("HOST", TypeVarchar, 255), vcolInt("PORT"),
			vcol("NETWORK_NAMESPACE", TypeVarchar, 64), vcolInt("WEIGHT"), vcol("MANAGED_NAME", TypeVarchar, 128), vcolInt("CHANGE_SOURCE"),
		}
		return relFromRows(alias, cols, nil), true
	case "replication_asynchronous_connection_failover_managed":
		cols := []relColumn{
			vcol("CHANNEL_NAME", TypeVarchar, 64), vcol("MANAGED_NAME", TypeVarchar, 128),
			vcol("MANAGED_TYPE", TypeVarchar, 64), vcol("CONFIGURATION", TypeText, 0),
		}
		return relFromRows(alias, cols, nil), true
	case "proxies_priv":
		cols := []relColumn{
			vcol("Host", TypeVarchar, 255), vcol("User", TypeVarchar, 32), vcol("Proxied_host", TypeVarchar, 255),
			vcol("Proxied_user", TypeVarchar, 32), vcol("With_grant", TypeVarchar, 1), vcol("Grantor", TypeVarchar, 255), vcol("Timestamp", TypeVarchar, 32),
		}
		return relFromRows(alias, cols, nil), true
	case "server_cost":
		cols := []relColumn{vcol("cost_name", TypeVarchar, 64), vcol("cost_value", TypeDouble, 0), vcol("last_update", TypeVarchar, 32), vcol("comment", TypeVarchar, 1024), vcol("default_value", TypeDouble, 0)}
		rows := [][]any{
			{"disk_temptable_create_cost", float64(20), "0000-00-00 00:00:00", nil, float64(20)},
			{"disk_temptable_row_cost", float64(1), "0000-00-00 00:00:00", nil, float64(1)},
			{"key_compare_cost", float64(0.1), "0000-00-00 00:00:00", nil, float64(0.1)},
			{"memory_temptable_create_cost", float64(2), "0000-00-00 00:00:00", nil, float64(2)},
			{"memory_temptable_row_cost", float64(0.2), "0000-00-00 00:00:00", nil, float64(0.2)},
			{"row_evaluate_cost", float64(0.2), "0000-00-00 00:00:00", nil, float64(0.2)},
		}
		return relFromRows(alias, cols, rows), true
	case "engine_cost":
		cols := []relColumn{
			vcol("engine_name", TypeVarchar, 64), vcolInt("device_type"), vcol("cost_name", TypeVarchar, 64),
			vcol("cost_value", TypeDouble, 0), vcol("last_update", TypeVarchar, 32), vcol("comment", TypeVarchar, 1024), vcol("default_value", TypeDouble, 0),
		}
		rows := [][]any{
			{"InnoDB", int64(0), "io_block_read_cost", float64(1), "0000-00-00 00:00:00", nil, float64(1)},
			{"InnoDB", int64(0), "memory_block_read_cost", float64(0.25), "0000-00-00 00:00:00", nil, float64(0.25)},
		}
		return relFromRows(alias, cols, rows), true
	case "gtid_executed":
		cols := []relColumn{vcol("source_uuid", TypeVarchar, 36), vcolInt("interval_start"), vcolInt("interval_end")}
		return relFromRows(alias, cols, nil), true
	case "innodb_index_stats":
		cols := []relColumn{
			vcol("database_name", TypeVarchar, 64), vcol("table_name", TypeVarchar, 64), vcol("index_name", TypeVarchar, 64),
			vcol("stat_name", TypeVarchar, 64), vcolInt("stat_value"), vcolInt("sample_size"), vcol("stat_description", TypeVarchar, 1024), vcol("last_update", TypeVarchar, 32),
		}
		var rows [][]any
		for _, tn := range db.TableNames() {
			s, err := db.tableSchemaLocked(tn)
			if err != nil || s == nil {
				continue
			}
			for _, idx := range s.Indexes {
				rows = append(rows, []any{baseDirName(db.dir), tn, idx.Name, "n_leaf_pages", int64(1), int64(1), "Number of leaf pages in the index", "0000-00-00 00:00:00"})
				rows = append(rows, []any{baseDirName(db.dir), tn, idx.Name, "size", int64(1), int64(1), "Number of pages in the index", "0000-00-00 00:00:00"})
			}
		}
		return relFromRows(alias, cols, rows), true
	case "innodb_table_stats":
		cols := []relColumn{
			vcol("database_name", TypeVarchar, 64), vcol("table_name", TypeVarchar, 64), vcol("last_update", TypeVarchar, 32),
			vcolInt("n_rows"), vcolInt("clustered_index_size"), vcolInt("sum_of_other_index_sizes"),
		}
		var rows [][]any
		for _, tn := range db.TableNames() {
			var nRows int64
			if st := db.stats[tn]; st != nil {
				nRows = int64(st.RowCount)
			}
			rows = append(rows, []any{baseDirName(db.dir), tn, "0000-00-00 00:00:00", nRows, int64(1), int64(0)})
		}
		return relFromRows(alias, cols, rows), true
	case "general_log":
		cols := []relColumn{
			vcol("event_time", TypeVarchar, 32), vcol("user_host", TypeVarchar, 255), vcol("thread_id", TypeBigInt, 0),
			vcol("server_id", TypeInt, 0), vcol("command_type", TypeVarchar, 64), vcol("argument", TypeText, 0),
		}
		return relFromRows(alias, cols, nil), true
	case "slow_log":
		cols := []relColumn{
			vcol("start_time", TypeVarchar, 32), vcol("user_host", TypeVarchar, 255), vcol("query_time", TypeVarchar, 32),
			vcol("lock_time", TypeVarchar, 32), vcolInt("rows_sent"), vcolInt("rows_examined"), vcol("db", TypeVarchar, 64),
			vcolInt("last_insert_id"), vcolInt("insert_id"), vcolInt("server_id"), vcol("sql_text", TypeText, 0), vcolInt("thread_id"),
		}
		return relFromRows(alias, cols, nil), true
	case "bind_info":
		cols := []relColumn{vcol("BIND_NAME", TypeVarchar, 64), vcol("BIND_INFO", TypeText, 0)}
		return relFromRows(alias, cols, nil), true
	}
	return nil, false
}
