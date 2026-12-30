package mkddb

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestQueryMemoryBudgetSpillsOrderAndJoin(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "spill.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	testExec(t, db, `CREATE TABLE sp_order (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `CREATE TABLE sp_join (id BIGINT PRIMARY KEY, label CHAR(16))`)
	for i := 0; i < 60; i++ {
		testExec(t, db, `INSERT INTO sp_order (id, v) VALUES (?, ?)`, i+1, (i*37)%60)
		testExec(t, db, `INSERT INTO sp_join (id, label) VALUES (?, ?)`, i+1, "l"+itoaTest(i+1))
	}
	db.SetQueryMemoryBudget(512)
	rs := testQuery(t, db, `SELECT id, v FROM sp_order ORDER BY v ASC, id ASC`)
	if len(rs.Rows) != 60 {
		t.Fatalf("order rows=%d want 60", len(rs.Rows))
	}
	prev := int64(-1)
	for i, row := range rs.Rows {
		v := asI64(t, row[1])
		if v < prev {
			t.Fatalf("row %d out of order: %d < %d", i, v, prev)
		}
		prev = v
	}
	rs2 := testQuery(t, db, `SELECT o.id, j.label FROM sp_order o JOIN sp_join j ON o.id = j.id WHERE o.v < 10 ORDER BY o.id`)
	if len(rs2.Rows) == 0 {
		t.Fatal("join with spill budget returned no rows")
	}
	for _, row := range rs2.Rows {
		id := asI64(t, row[0])
		if asStr(row[1]) != "l"+itoaTest(int(id)) {
			t.Fatalf("join row mismatch id=%d label=%v", id, row[1])
		}
	}
	spills, bytes := db.QuerySpillStats()
	if spills == 0 || bytes == 0 {
		t.Fatalf("expected spill stats, got spills=%d bytes=%d", spills, bytes)
	}
	entries, _ := os.ReadDir(filepath.Join(db.Dir(), "tmp", "spill"))
	if len(entries) != 0 {
		t.Fatalf("spill temp files were not cleaned up: %d left", len(entries))
	}
}

func itoaTest(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func TestSlowQueryLogAndMetricsSnapshot(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ops.db")
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	logPath := filepath.Join(t.TempDir(), "slow.log")
	db.SetSlowQueryLog(logPath, 0)
	testExec(t, db, `CREATE TABLE sm (id BIGINT PRIMARY KEY)`)
	rs := testQuery(t, db, `SELECT 1`)
	if len(rs.Rows) != 1 {
		t.Fatalf("select rows=%v", rs.Rows)
	}
	data, err := os.ReadFile(logPath)
	if err != nil || len(data) == 0 {
		t.Fatalf("slow log not written: %v %q", err, data)
	}
	m := db.MetricsSnapshot()
	if m["questions_total"] < 2 || m["tables"] != 1 {
		t.Fatalf("unexpected metrics snapshot: %v", m)
	}
	if !strings.Contains(db.MetricsText(), "mkddb_questions_total") {
		t.Fatalf("metrics text missing counter: %s", db.MetricsText())
	}
}

func TestVirtualInformationAndPerformanceSchemaTables(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "virt.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	testExec(t, db, `CREATE TABLE vt_demo (id BIGINT PRIMARY KEY, name CHAR(12))`)
	rs := testQuery(t, db, `SELECT table_name, table_type FROM information_schema.tables WHERE table_name = 'vt_demo'`)
	if len(rs.Rows) != 1 || asStr(rs.Rows[0][0]) != "vt_demo" || asStr(rs.Rows[0][1]) != "BASE TABLE" {
		t.Fatalf("information_schema.tables rows=%v", rs.Rows)
	}
	cols := testQuery(t, db, `SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'vt_demo' ORDER BY ordinal_position`)
	if len(cols.Rows) != 2 || asStr(cols.Rows[0][0]) != "id" {
		t.Fatalf("information_schema.columns rows=%v", cols.Rows)
	}
	stats := testQuery(t, db, `SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema LIKE '%' AND table_name = 'vt_demo'`)
	if len(stats.Rows) != 1 {
		t.Fatalf("information_schema.statistics rows=%v", stats.Rows)
	}
	db.SetConnectionAttrs(map[string]string{"program_name": "virt-test"})
	attrs := testQuery(t, db, `SELECT attr_name, attr_value FROM performance_schema.session_connect_attrs WHERE attr_name = 'program_name'`)
	if len(attrs.Rows) != 1 || asStr(attrs.Rows[0][1]) != "virt-test" {
		t.Fatalf("performance_schema.session_connect_attrs rows=%v", attrs.Rows)
	}
	status := testQuery(t, db, `SELECT COUNT(*) FROM performance_schema.session_status`)
	if len(status.Rows) == 0 {
		t.Fatal("performance_schema.session_status returned no rows")
	}
}

func TestLogicalPartitionDataMovementAndFiltering(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "part.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	testExec(t, db, `CREATE TABLE pt (id BIGINT PRIMARY KEY, v INT) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (MAXVALUE))`)
	testExec(t, db, `CREATE TABLE other_t (id BIGINT PRIMARY KEY, v INT)`)
	for _, id := range []int{1, 5, 15, 25} {
		testExec(t, db, `INSERT INTO pt VALUES (?, ?)`, id, id*2)
	}
	testExec(t, db, `INSERT INTO other_t VALUES (7, 70)`)
	rs := testQuery(t, db, `SELECT id FROM pt PARTITION(p0) ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 5 {
		t.Fatalf("partition p0 filter rows=%v", rs.Rows)
	}
	parts := testQuery(t, db, `SELECT partition_name, partition_method FROM information_schema.partitions WHERE table_name = 'pt' ORDER BY partition_ordinal_position`)
	if len(parts.Rows) != 2 || asStr(parts.Rows[0][0]) != "p0" {
		t.Fatalf("information_schema.partitions rows=%v", parts.Rows)
	}
	// Validating exchange into p0: other_t id=7 belongs in p0.
	testExec(t, db, `ALTER TABLE pt EXCHANGE PARTITION p0 WITH TABLE other_t`)
	rs = testQuery(t, db, `SELECT id FROM pt PARTITION(p0) ORDER BY id`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 7 {
		t.Fatalf("after exchange p0 rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM other_t ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 5 {
		t.Fatalf("other_t after exchange rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM pt ORDER BY id`)
	if len(rs.Rows) != 3 {
		t.Fatalf("pt total rows after exchange=%v", rs.Rows)
	}
	// Non-matching row fails validation, succeeds with WITHOUT VALIDATION.
	testExec(t, db, `DELETE FROM other_t`)
	testExec(t, db, `INSERT INTO other_t VALUES (50, 500)`)
	if _, err := db.Exec(`ALTER TABLE pt EXCHANGE PARTITION p0 WITH TABLE other_t`); err == nil {
		t.Fatal("expected exchange validation failure")
	}
	testExec(t, db, `ALTER TABLE pt EXCHANGE PARTITION p0 WITH TABLE other_t WITHOUT VALIDATION`)
	testExec(t, db, `ALTER TABLE pt REBUILD PARTITION p1`)
	testExec(t, db, `INSERT INTO pt VALUES (3, 30)`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM pt`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 4 {
		t.Fatalf("pt count after rebuild=%v", rs.Rows)
	}
	// Truncate p1 removes all rows with key >= 10, leaving p0's id=3.
	testExec(t, db, `ALTER TABLE pt TRUNCATE PARTITION p1`)
	rs = testQuery(t, db, `SELECT id FROM pt ORDER BY id`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 3 {
		t.Fatalf("pt rows after truncate p1=%v", rs.Rows)
	}
	// Drop p1 metadata, re-add it, then drop p0 data.
	testExec(t, db, `ALTER TABLE pt DROP PARTITION p1`)
	testExec(t, db, `ALTER TABLE pt ADD PARTITION (PARTITION p1 VALUES LESS THAN (MAXVALUE))`)
	testExec(t, db, `ALTER TABLE pt DROP PARTITION p0`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM pt`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 0 {
		t.Fatalf("pt count after drop p0=%v", rs.Rows)
	}
}

func TestListAndHashMapPartitionFiltering(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "part2.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	testExec(t, db, `CREATE TABLE plist (id BIGINT PRIMARY KEY, v INT) PARTITION BY LIST (id) (PARTITION pa VALUES IN (1,2), PARTITION pb VALUES IN (3,4))`)
	for i := 1; i <= 4; i++ {
		testExec(t, db, `INSERT INTO plist VALUES (?, ?)`, i, i)
	}
	rs := testQuery(t, db, `SELECT id FROM plist PARTITION(pa) ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 2 {
		t.Fatalf("list partition rows=%v", rs.Rows)
	}
	testExec(t, db, `CREATE TABLE phash (id BIGINT PRIMARY KEY, v INT) PARTITION BY HASH (id) PARTITIONS 4`)
	for i := 1; i <= 8; i++ {
		testExec(t, db, `INSERT INTO phash VALUES (?, ?)`, i, i)
	}
	rs = testQuery(t, db, `SELECT id FROM phash PARTITION(p1) ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 5 {
		t.Fatalf("hash partition rows=%v", rs.Rows)
	}
}
