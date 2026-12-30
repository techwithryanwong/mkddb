package mkddb

import (
	"strings"
	"testing"
)

func TestWritePathCountersBaseline(t *testing.T) {
	db := testDB(t)
	mustExec(t, db, `CREATE TABLE wp1_ctr (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	before := db.WritePathCounters()
	for i := 1; i <= 50; i++ {
		mustExec(t, db, `INSERT INTO wp1_ctr VALUES (?, ?)`, i, i*3)
	}
	after := db.WritePathCounters()
	if after.WALApplyNS <= before.WALApplyNS {
		t.Fatalf("WALApplyNS did not advance: before=%d after=%d", before.WALApplyNS, after.WALApplyNS)
	}
	if after.WALSyncCalls <= before.WALSyncCalls {
		t.Fatalf("WALSyncCalls did not advance: before=%d after=%d", before.WALSyncCalls, after.WALSyncCalls)
	}
	if after.WALReadbackBytes != 0 {
		t.Fatalf("WALReadbackBytes = %d, want 0", after.WALReadbackBytes)
	}
	if after.CommitCount-before.CommitCount < 50 {
		t.Fatalf("commit count delta = %d, want >= 50", after.CommitCount-before.CommitCount)
	}
	if after.AllocBytesTotal <= 0 || after.GCPauseNS < 0 {
		t.Fatalf("memory counters not populated: %+v", after)
	}
	status := db.showStatusRows("mkddb_write_%")
	seen := map[string]string{}
	for _, row := range status {
		if len(row) >= 2 {
			seen[asStr(row[0])] = asStr(row[1])
		}
	}
	for _, key := range []string{
		"mkddb_write_wal_readback_bytes",
		"mkddb_write_fdb_write_calls",
		"mkddb_write_hist_write_calls",
		"mkddb_write_db_mu_hold_ns",
		"mkddb_write_alloc_bytes_total",
		"mkddb_write_gc_pause_ns",
	} {
		if _, ok := seen[key]; !ok {
			t.Fatalf("SHOW STATUS missing %s (have keys %s)", key, strings.Join(statusKeys(seen), ","))
		}
	}
}

func statusKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
