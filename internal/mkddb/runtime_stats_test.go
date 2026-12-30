package mkddb

import (
	"strconv"
	"testing"
)

func TestRuntimeBufferPoolCounters(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `CREATE TABLE buf_t (id INT PRIMARY KEY, v INT)`)
	mustExec(t, db, `INSERT INTO buf_t VALUES (1, 10), (2, 20), (3, 30)`)
	testQuery(t, db, `SELECT v FROM buf_t WHERE id = 2`)

	statusInt := func(name string) int64 {
		t.Helper()
		rows := db.ShowStatusRows("")
		for _, r := range rows {
			if len(r) >= 2 && asStr(r[0]) == name {
				n, err := strconv.ParseInt(asStr(r[1]), 10, 64)
				if err != nil {
					t.Fatalf("status %s non-int: %v", name, r[1])
				}
				return n
			}
		}
		t.Fatalf("status %s missing", name)
		return 0
	}
	if got := statusInt("Innodb_buffer_pool_read_requests"); got <= 0 {
		t.Fatalf("read_requests=%d", got)
	}
	if got := statusInt("Innodb_buffer_pool_write_requests"); got <= 0 {
		t.Fatalf("write_requests=%d", got)
	}
	if got := statusInt("Innodb_buffer_pool_pages_total"); got <= 0 {
		t.Fatalf("pages_total=%d", got)
	}
	if got := statusInt("Innodb_buffer_pool_pages_dirty"); got <= 0 {
		t.Fatalf("pages_dirty before checkpoint=%d", got)
	}
	if got := statusInt("Innodb_buffer_pool_pages_data"); got <= 0 {
		t.Fatalf("pages_data=%d", got)
	}
	if err := db.CheckpointAllParallel(); err != nil {
		t.Fatal(err)
	}
	if got := statusInt("Innodb_buffer_pool_pages_flushed"); got <= 0 {
		t.Fatalf("pages_flushed after checkpoint=%d", got)
	}
	if got := statusInt("Innodb_buffer_pool_pages_dirty"); got != 0 {
		t.Fatalf("pages_dirty after checkpoint=%d", got)
	}

	// performance_schema.global_status exposes the same real counters.
	rs := testQuery(t, db, `SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_buffer_pool_read_requests'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) <= 0 {
		t.Fatalf("global_status buffer reads=%v", rs.Rows)
	}
	// information_schema.INNODB_BUFFER_POOL_STATS and sys view report real pages.
	rs = testQuery(t, db, `SELECT DATABASE_PAGES, NUMBER_PAGES_GET, NUMBER_PAGES_FLUSHED, HIT_RATE FROM information_schema.INNODB_BUFFER_POOL_STATS`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) <= 0 || asI64(t, cell(t, rs, 0, 1)) <= 0 || asI64(t, cell(t, rs, 0, 2)) <= 0 {
		t.Fatalf("innodb_buffer_pool_stats=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*), SUM(NUMBER_PAGES_GET) FROM sys.innodb_buffer_pool_stats`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[0][1]) <= 0 {
		t.Fatalf("sys.innodb_buffer_pool_stats=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT CURRENT_NUMBER_OF_BYTES_USED FROM performance_schema.memory_summary_global_by_event_name WHERE EVENT_NAME = 'memory/innodb/buf_buf_pool'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) <= 0 {
		t.Fatalf("buf_buf_pool memory row=%v", rs.Rows)
	}
}
