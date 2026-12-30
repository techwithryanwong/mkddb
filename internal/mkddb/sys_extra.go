package mkddb

import (
	"fmt"
	"strings"
)

var sysExtraSpecs = map[string][]string{
	"metrics": {
		"VARIABLE_NAME", "VARIABLE_VALUE", "VARIABLE_TYPE", "VARIABLE_SOURCE", "VARIABLE_PATH", "DEFAULT_VALUE",
	},
	"host_summary_by_statement_type": {
		"host", "statement", "total", "total_latency", "max_latency", "lock_latency", "rows_sent", "rows_examined", "rows_affected", "full_scans",
	},
	"host_summary_by_statement_latency": {
		"host", "total", "total_latency", "max_latency", "lock_latency", "rows_sent", "rows_examined", "rows_affected", "full_scans",
	},
	"user_summary_by_statement_type": {
		"user", "statement", "total", "total_latency", "max_latency", "lock_latency", "rows_sent", "rows_examined", "rows_affected", "full_scans",
	},
	"user_summary_by_statement_latency": {
		"user", "total", "total_latency", "max_latency", "lock_latency", "rows_sent", "rows_examined", "rows_affected", "full_scans",
	},
	"statement_analysis": {
		"query", "db", "exec_count", "err_count", "warn_count", "total_latency", "max_latency", "avg_latency", "lock_latency",
		"rows_sent", "rows_sent_avg", "rows_examined", "rows_examined_avg", "created_tmp_tables", "created_tmp_disk_tables",
		"created_tmp_files", "digest", "digest_text",
	},
	"statements_with_full_table_scans": {
		"query", "db", "exec_count", "total_latency", "no_index_used_count", "no_good_index_used_count", "no_index_used_pct",
		"rows_sent", "rows_examined", "digest", "digest_text",
	},
	"statements_with_sorting": {
		"query", "db", "exec_count", "exec_time", "total_latency", "sort_merge_passes", "avg_sort_merges",
		"sorts_using_scans", "sort_using_range", "rows_sorted", "avg_rows_sorted", "first_seen", "last_seen", "digest", "digest_text",
	},
	"statements_with_temp_tables": {
		"query", "db", "exec_count", "total_latency", "memory_tmp_tables", "disk_tmp_tables", "avg_tmp_tables_per_query",
		"tmp_tables_to_disk_pct", "first_seen", "last_seen", "digest", "digest_text",
	},
	"statements_with_runtimes_in_95th_percentile": {
		"query", "db", "exec_count", "total_latency", "max_latency", "avg_latency", "rows_sent", "rows_examined", "digest", "digest_text",
	},
	"schema_table_statistics_with_buffer": {
		"table_schema", "table_name", "rows_fetched", "fetch_latency", "rows_inserted", "insert_latency", "rows_updated", "update_latency",
		"rows_deleted", "delete_latency", "io_read_requests", "io_read", "io_read_latency", "io_write_requests", "io_write", "io_write_latency",
		"io_misc_requests", "io_misc_latency", "innodb_buffer_allocated", "innodb_buffer_data", "innodb_buffer_free", "innodb_buffer_pages",
		"innodb_buffer_pages_hashed", "innodb_buffer_pages_old", "innodb_buffer_rows_cached",
	},
	"schema_table_lock_waits": {
		"object_schema", "object_name", "waiting_thread", "waiting_query", "waiting_lock_type", "waiting_lock_duration",
		"waiting_age", "sql_kill_blocking_query", "sql_kill_blocking_connection",
	},
	"schema_tables_with_full_table_scans": {"object_schema", "object_name", "rows_full_scanned", "latency"},
	"schema_redundant_indexes": {
		"table_schema", "table_name", "redundant_index_name", "redundant_index_columns", "redundant_index_non_unique",
		"dominant_index_name", "dominant_index_columns", "dominant_index_non_unique", "subpart_exists", "sql_drop_index",
	},
	"schema_unused_indexes": {"object_schema", "object_name", "index_name"},
	"schema_auto_increment_columns": {
		"table_schema", "table_name", "column_name", "data_type", "column_type", "is_signed", "is_unsigned",
		"max_value", "auto_increment", "auto_increment_ratio",
	},
	"innodb_buffer_stats_by_schema": {"object_schema", "allocated", "data", "pages", "pages_hashed", "pages_old", "rows_cached"},
	"innodb_buffer_stats_by_table":  {"object_schema", "object_name", "allocated", "data", "pages", "pages_hashed", "pages_old", "rows_cached"},
	"innodb_lock_waits": {
		"wait_started", "wait_age", "wait_age_secs", "locked_table", "locked_index", "locked_type", "waiting_trx_id",
		"waiting_trx_started", "waiting_trx_age", "waiting_trx_rows_locked", "waiting_trx_rows_modified", "waiting_pid",
		"waiting_query", "waiting_lock_id", "waiting_lock_mode", "blocking_trx_id", "blocking_pid", "blocking_query",
		"blocking_lock_id", "blocking_lock_mode", "blocking_trx_started", "blocking_trx_age", "blocking_trx_rows_locked",
		"blocking_trx_rows_modified", "sql_kill_blocking_query", "sql_kill_blocking_connection",
	},
	"waits_global_by_latency":        {"events", "total", "total_latency", "avg_latency", "max_latency"},
	"wait_classes_global_by_latency": {"event_class", "total", "total_latency", "min_latency", "avg_latency", "max_latency"},
	"io_global_by_wait_by_latency": {
		"event_name", "total", "total_latency", "read_latency", "write_latency", "misc_latency", "count_read", "count_write", "count_misc",
	},
	"io_global_by_wait_by_bytes": {
		"event_name", "total", "total_latency", "count_read", "read_latency", "count_write", "write_latency",
		"count_misc", "misc_latency", "total_bytes", "avg_bytes_per_io",
	},
	"memory_global_total": {"total_allocated"},
	"memory_by_host":      {"host", "current_count_used", "current_allocated", "current_avg_alloc", "current_max_alloc", "total_allocated"},
	"memory_by_thread":    {"thread_id", "user", "current_count_used", "current_allocated", "current_avg_alloc", "current_max_alloc", "total_allocated"},
	"session_ssl_status": {
		"thread_id", "ssl_version", "ssl_cipher", "ssl_sessions_reused", "ssl_session_cache_mode", "ssl_session_cache_size",
		"ssl_session_cache_timeout", "ssl_session_cache_hits", "ssl_session_cache_misses", "ssl_session_cache_overflows",
		"ssl_session_cache_size_hits", "ssl_session_cache_timeouts", "ssl_session_cache_timeout_hits", "ssl_session_cache_timeout_misses",
	},
	"ps_check_lost_instrumentation": {"variable_name", "variable_value"},
}

func (db *DB) sysExtraSchemaRelation(name, alias string) (*relation, bool) {
	low := strings.ToLower(name)
	base := strings.TrimPrefix(low, "x$")
	cols, ok := sysExtraSpecs[base]
	if !ok {
		return nil, false
	}
	relCols := make([]relColumn, len(cols))
	for i, c := range cols {
		relCols[i] = vcol(c, TypeVarchar, 512)
	}
	var rows [][]any
	switch base {
	case "metrics":
		var q, conns int64
		if db.core != nil {
			q = db.core.statQuestions.Load()
			conns = db.core.statConnections.Load()
		}
		rows = [][]any{
			{"total_questions", fmt.Sprint(q), "integer", "performance_schema", "", "0"},
			{"total_connections", fmt.Sprint(conns), "integer", "performance_schema", "", "0"},
			{"server_version", ServerVersion, "string", "server", "", ServerVersion},
		}
	case "statement_analysis", "statements_with_full_table_scans", "statements_with_sorting", "statements_with_temp_tables", "statements_with_runtimes_in_95th_percentile":
		for _, d := range db.perfSnapshotDigests() {
			m := map[string]any{
				"query": d.DigestText, "db": d.Schema, "exec_count": d.Count, "err_count": d.SumErrors, "warn_count": d.SumWarnings,
				"total_latency": fmt.Sprintf("%d ps", d.SumTimer), "max_latency": fmt.Sprintf("%d ps", d.MaxTimer),
				"avg_latency": fmt.Sprintf("%d ps", d.SumTimer), "lock_latency": "0 ps",
				"rows_sent": d.SumRowsSent, "rows_examined": d.SumRowsExamined, "digest": d.Digest, "digest_text": d.DigestText,
				"first_seen": d.FirstSeen, "last_seen": d.LastSeen,
				"no_index_used_count": int64(0), "no_good_index_used_count": int64(0), "no_index_used_pct": "0",
				"memory_tmp_tables": int64(0), "disk_tmp_tables": int64(0),
			}
			row := make([]any, len(cols))
			for i, c := range cols {
				row[i] = m[strings.ToLower(c)]
			}
			rows = append(rows, row)
		}
	case "session_ssl_status":
		row := []any{int64(1), "", "", int64(0), "OFF", int64(0), int64(0), int64(0), int64(0), int64(0), int64(0), int64(0), int64(0), int64(0)}
		rows = [][]any{row[:len(cols)]}
	case "ps_check_lost_instrumentation":
		rows = [][]any{{"wait/synch/mutex", int64(0)}, {"wait/io/file", int64(0)}}
	}
	return relFromRows(alias, relCols, rows), true
}
