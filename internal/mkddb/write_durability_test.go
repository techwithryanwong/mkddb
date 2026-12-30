package mkddb

import (
	"os"
	"strings"
	"testing"
)

// TestGTIDAppendJournalSurvivesRestart verifies that the append-only
// gtid_executed journal produces the same GTID set after a reopen as the
// previous temp-file+fsync+rename implementation.
func TestGTIDAppendJournalSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE gj (id BIGINT PRIMARY KEY, v INT)`)
	for i := 1; i <= 8; i++ {
		mustExec(t, db, `INSERT INTO gj VALUES (?, ?)`, i, i*10)
	}
	want := db.core.gtidExecuted.String()
	if want == "" {
		t.Fatal("expected non-empty executed GTID set")
	}
	journal, err := os.ReadFile(gtidExecutedPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(journal), "\n") != 9 {
		t.Fatalf("expected 9 append-only GTID lines, got %q", journal)
	}
	// Force compaction to the canonical single-line format, then append again.
	db.core.binlogMu.Lock()
	db.core.compactGTIDJournalLocked(dir)
	db.core.binlogMu.Unlock()
	mustExec(t, db, `INSERT INTO gj VALUES (?, ?)`, 9, 90)
	want = db.core.gtidExecuted.String()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	canonical, err := os.ReadFile(gtidExecutedPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.TrimSpace(string(canonical)), "\n") {
		t.Fatalf("expected canonical single-line gtid_executed after Close, got %q", canonical)
	}
	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := reopened.core.gtidExecuted.String(); got != want {
		t.Fatalf("reloaded GTID set %q != %q", got, want)
	}
	rs := mustQuery(t, reopened, `SELECT COUNT(*) FROM gj`)
	if asI64(t, rs.Rows[0][0]) != 9 {
		t.Fatalf("expected 9 rows after restart, got %v", rs.Rows[0][0])
	}
}

// TestOrderedWALSyncMode checks that commits use the cheap ordered barrier by
// default on macOS, that --wal-sync strict restores full fsync, and that
// committed rows survive a reopen.
func TestOrderedWALSyncMode(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE ow (id BIGINT PRIMARY KEY)`)
	mustExec(t, db, `INSERT INTO ow VALUES (1)`)
	if got := db.core.orderedWALSync.Load(); got != defaultOrderedWALSyncOnHost {
		t.Fatalf("orderedWALSync=%v want %v", got, defaultOrderedWALSyncOnHost)
	}
	db.SetStrictWALSync(true)
	if db.core.orderedWALSync.Load() {
		t.Fatal("strict mode should disable ordered WAL sync")
	}
	mustExec(t, db, `INSERT INTO ow VALUES (2)`)
	db.SetStrictWALSync(false)
	counters := db.WritePathCounters()
	if counters.WALSyncCalls < 2 || counters.GTIDSyncCalls < 2 {
		t.Fatalf("expected WAL+GTID sync counters populated, got %+v", counters)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	rs := mustQuery(t, reopened, `SELECT COUNT(*) FROM ow`)
	if asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("expected 2 rows after restart, got %v", rs.Rows[0][0])
	}
}
