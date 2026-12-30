package mkddb

import (
	"os"
	"path/filepath"
	"testing"

	"world.local/playground/internal/mkddb/query"
)

func TestStaticPartitionPruning(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ppt (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (v) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20), PARTITION p2 VALUES LESS THAN MAXVALUE)`)
	testExec(t, db, `INSERT INTO ppt VALUES (1,1),(2,5),(3,10),(4,15),(5,25)`)

	tbl := db.tableOrNil("ppt")
	if tbl == nil {
		t.Fatalf("missing ppt")
	}
	checkPrune := func(whereSQL string, want []string) {
		t.Helper()
		st, err := query.Parse("SELECT * FROM ppt WHERE " + whereSQL)
		if err != nil {
			t.Fatalf("parse %s: %v", whereSQL, err)
		}
		got := prunePartitionsForSelect(tbl.Schema, st.Select.Where, nil)
		if len(got) != len(want) {
			t.Fatalf("prune(%s)=%v want %v", whereSQL, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("prune(%s)=%v want %v", whereSQL, got, want)
			}
		}
	}
	checkPrune(`v < 10`, []string{"p0"})
	checkPrune(`v = 15`, []string{"p1"})
	checkPrune(`v >= 20`, []string{"p2"})
	checkPrune(`v BETWEEN 10 AND 19`, []string{"p1"})

	rs := testQuery(t, db, `SELECT id FROM ppt WHERE v < 10 ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 2 {
		t.Fatalf("pruned scan v<10 rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM ppt WHERE v = 15`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 4 {
		t.Fatalf("pruned scan v=15 rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM ppt PARTITION (p0) WHERE v >= 10`)
	if len(rs.Rows) != 0 {
		t.Fatalf("explicit+pruned intersection rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM ppt WHERE v >= 20`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 5 {
		t.Fatalf("pruned scan v>=20 rows=%v", rs.Rows)
	}

	testExec(t, db, `CREATE TABLE plt (id INT PRIMARY KEY, v INT) PARTITION BY LIST (v) (PARTITION a VALUES IN (1,2), PARTITION b VALUES IN (3,4))`)
	testExec(t, db, `INSERT INTO plt VALUES (1,1),(2,3),(3,2)`)
	rs = testQuery(t, db, `SELECT id FROM plt WHERE v = 1`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 1 {
		t.Fatalf("list prune v=1 rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM plt WHERE v IN (2,4) ORDER BY id`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 3 {
		t.Fatalf("list prune IN rows=%v", rs.Rows)
	}
	if st, err := query.Parse(`SELECT * FROM plt WHERE v = 99`); err == nil {
		if got := prunePartitionsForSelect(db.tableOrNil("plt").Schema, st.Select.Where, nil); got == nil || len(got) != 0 {
			t.Fatalf("list unmatched prune=%v want empty non-nil", got)
		}
	}

	testExec(t, db, `CREATE TABLE hpt (id INT PRIMARY KEY, v INT) PARTITION BY HASH (v) PARTITIONS 3`)
	testExec(t, db, `INSERT INTO hpt VALUES (1,1),(2,2),(3,3)`)
	rs = testQuery(t, db, `SELECT id FROM hpt WHERE v = 2`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("hash prune rows=%v", rs.Rows)
	}
}

func TestTablespacePhysicalDatafiles(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	testExec(t, db, `CREATE TABLESPACE ts_phys ADD DATAFILE 'ts_phys.ibd' FILE_BLOCK_SIZE=8192 ENGINE=InnoDB`)
	path := filepath.Join(dir, "tablespaces", "ts_phys.ibd")
	st, err := os.Stat(path)
	if err != nil {
		t.Fatalf("datafile not created: %v", err)
	}
	if st.Size() != tablespaceInitialSize {
		t.Fatalf("datafile size=%d want %d", st.Size(), tablespaceInitialSize)
	}
	rs := testQuery(t, db, `SELECT NAME, FILE_SIZE FROM information_schema.INNODB_TABLESPACES WHERE NAME LIKE '%ts_phys%'`)
	if len(rs.Rows) != 1 || asText(rs.Rows[0][0]) != "mkddb/ts_phys" || asI64(t, rs.Rows[0][1]) != int64(tablespaceInitialSize) {
		t.Fatalf("innodb tablespace row=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT FILE_NAME FROM information_schema.FILES WHERE TABLESPACE_NAME='ts_phys'`)
	if len(rs.Rows) != 1 || asText(rs.Rows[0][0]) != path {
		t.Fatalf("FILES row=%v want %s", rs.Rows, path)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove: %v", err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("datafile not recreated on reopen: %v", err)
	}
	testExec(t, db2, `DROP TABLESPACE ts_phys`)
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("datafile still present after drop: %v", err)
	}
}
