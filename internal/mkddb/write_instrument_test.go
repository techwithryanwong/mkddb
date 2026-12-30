package mkddb

import "testing"

func TestWritePathCountersRecordCommitBreakdown(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE t (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	before := db.WritePathCounters()
	testExec(t, db, `INSERT INTO t VALUES (1, 10)`)
	after := db.WritePathCounters()
	if after.WALAppendBytes <= before.WALAppendBytes {
		t.Fatalf("WAL append bytes not counted: before=%+v after=%+v", before, after)
	}
	if after.WALApplyNS <= before.WALApplyNS {
		t.Fatalf("WAL apply time not counted: before=%+v after=%+v", before, after)
	}
	if after.CommitCount <= before.CommitCount || after.CommitTables <= before.CommitTables {
		t.Fatalf("commit count/tables not counted: before=%+v after=%+v", before, after)
	}
	status := db.showStatusRows("mkddb_write_%")
	if len(status) == 0 {
		t.Fatal("SHOW STATUS write-path counters missing")
	}
}
