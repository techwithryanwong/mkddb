package mkddb

import (
	"strings"
	"testing"
)

func TestMySQLAndSysExtraCatalogTables(t *testing.T) {
	db := testDB(t)
	mysqlTables := []string{
		"help_topic", "help_category", "help_keyword", "help_relation", "component", "password_history",
		"replication_asynchronous_connection_failover", "replication_asynchronous_connection_failover_managed",
		"proxies_priv", "server_cost", "engine_cost", "gtid_executed", "innodb_index_stats",
		"innodb_table_stats", "general_log", "slow_log", "bind_info",
	}
	for _, name := range mysqlTables {
		rs, err := db.Query(`SELECT * FROM mysql.` + name + ` LIMIT 1`)
		if err != nil {
			t.Fatalf("mysql.%s: %v", name, err)
		}
		if len(rs.Columns) == 0 {
			t.Fatalf("mysql.%s has no columns", name)
		}
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM mysql.help_topic`)); got < 1 {
		t.Fatalf("mysql.help_topic rows=%d", got)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM mysql.server_cost`)); got < 4 {
		t.Fatalf("mysql.server_cost rows=%d", got)
	}
	testExec(t, db, `CREATE TABLE tcat (id INT PRIMARY KEY)`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM mysql.innodb_table_stats WHERE table_name='tcat'`)); got != 1 {
		t.Fatalf("innodb_table_stats tcat count=%d", got)
	}

	sysViews := []string{
		"metrics", "host_summary_by_statement_type", "host_summary_by_statement_latency",
		"user_summary_by_statement_type", "user_summary_by_statement_latency", "statement_analysis",
		"statements_with_full_table_scans", "statements_with_sorting", "statements_with_temp_tables",
		"statements_with_runtimes_in_95th_percentile", "schema_table_statistics_with_buffer",
		"schema_table_lock_waits", "schema_tables_with_full_table_scans", "schema_redundant_indexes",
		"schema_unused_indexes", "schema_auto_increment_columns", "innodb_buffer_stats_by_schema",
		"innodb_buffer_stats_by_table", "innodb_lock_waits", "waits_global_by_latency",
		"wait_classes_global_by_latency", "io_global_by_wait_by_latency", "io_global_by_wait_by_bytes",
		"memory_global_total", "memory_by_host", "memory_by_thread", "session_ssl_status",
		"ps_check_lost_instrumentation", "x$metrics", "x$statement_analysis", "x$schema_table_statistics_with_buffer",
	}
	for _, name := range sysViews {
		rs, err := db.Query(`SELECT * FROM sys.` + name + ` LIMIT 1`)
		if err != nil {
			t.Fatalf("sys.%s: %v", name, err)
		}
		if len(rs.Columns) == 0 {
			t.Fatalf("sys.%s has no columns", name)
		}
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM sys.metrics`)); got < 1 {
		t.Fatalf("sys.metrics rows=%d", got)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM sys.x$metrics`)); got < 1 {
		t.Fatalf("sys.x$metrics rows=%d", got)
	}
}

func TestUseVirtualSchemaUnqualifiedResolution(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE user (id INT PRIMARY KEY)`)
	testExec(t, db, `INSERT INTO user VALUES (7)`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT id FROM user`)); got != 7 {
		t.Fatalf("local user table shadowed before USE: got %d", got)
	}
	testExec(t, db, `USE mysql`)
	rs, err := db.Query(`SELECT Host, User FROM user`)
	if err != nil {
		t.Fatalf("USE mysql then SELECT FROM user: %v", err)
	}
	if len(rs.Columns) < 2 || !strings.EqualFold(rs.Columns[0], "Host") || !strings.EqualFold(rs.Columns[1], "User") {
		t.Fatalf("unqualified user after USE mysql resolved to wrong relation: cols=%v", rs.Columns)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM help_topic`)); got < 1 {
		t.Fatalf("unqualified help_topic after USE mysql rows=%d", got)
	}
	testExec(t, db, `USE information_schema`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM tables`)); got < 1 {
		t.Fatalf("unqualified information_schema.tables rows=%d", got)
	}
	testExec(t, db, `USE sys`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM metrics`)); got < 1 {
		t.Fatalf("unqualified sys.metrics rows=%d", got)
	}
	testExec(t, db, "USE `"+baseDirName(db.dir)+"`")
	if got := asI64(t, mustQueryOne(t, db, `SELECT id FROM user`)); got != 7 {
		t.Fatalf("local table after USE base: got %d", got)
	}
}
