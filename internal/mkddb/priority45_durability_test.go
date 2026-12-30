package mkddb

import (
	"errors"
	"os"
	"testing"
	"time"
)

func countFullSyncs(t *testing.T, fn func()) int {
	t.Helper()
	prev := durabilityFullSync
	calls := 0
	durabilityFullSync = func(f *os.File) error {
		calls++
		return prev(f)
	}
	defer func() { durabilityFullSync = prev }()
	fn()
	return calls
}

// TestDurabilityFlusherCoalescesFullSyncs verifies that the periodic full sync
// covers every dirty table WAL with a single device-cache-draining sync instead
// of one F_FULLFSYNC per table.
func TestDurabilityFlusherCoalescesFullSyncs(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true, DisableBinlog: true})
	if err != nil {
		t.Fatal(err)
	}
	db.stopDurabilityFlusher()
	defer db.Close()
	for _, tb := range []string{"fa", "fb", "fc"} {
		if _, err := db.Exec("CREATE TABLE " + tb + " (id BIGINT PRIMARY KEY, v INT)"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec("INSERT INTO " + tb + " VALUES (1, 1)"); err != nil {
			t.Fatal(err)
		}
	}
	// Use async WAL so the per-insert commits leave the full-sync watermark
	// behind while still producing dirty WAL bytes.
	db.SetAsyncWAL(time.Hour)
	for _, tb := range []string{"fa", "fb", "fc"} {
		if _, err := db.Exec("INSERT INTO " + tb + " VALUES (2, 2)"); err != nil {
			t.Fatal(err)
		}
	}
	db.mu.RLock()
	tabs := []*Table{db.tables["fa"], db.tables["fb"], db.tables["fc"]}
	ends := make([]int64, len(tabs))
	for i, tb := range tabs {
		ends[i] = tb.CurrentWALSize()
	}
	db.mu.RUnlock()
	before := 0
	for i, tb := range tabs {
		if ends[i] > 0 && tb.needsFullSync(ends[i]) {
			before++
		}
	}
	if before != len(tabs) {
		t.Fatalf("expected %d tables needing full sync, got %d", len(tabs), before)
	}
	calls := countFullSyncs(t, db.flushDurability)
	if calls != 1 {
		t.Fatalf("flushDurability issued %d full syncs, want 1", calls)
	}
	for i, tb := range tabs {
		if tb.needsFullSync(ends[i]) {
			t.Fatalf("table %d not marked full-synced", i)
		}
	}
	// A second pass with no new writes must not issue a full device sync.
	if idleCalls := countFullSyncs(t, db.flushDurability); idleCalls != 0 {
		t.Fatalf("idle durability flusher issued %d full syncs, want 0", idleCalls)
	}
}

// TestDurabilityFlusherRetriesAfterFullSyncFailure ensures a failed full sync
// does not advance the full-sync watermark and silently weaken durability.
func TestDurabilityFlusherRetriesAfterFullSyncFailure(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true, DisableBinlog: true})
	if err != nil {
		t.Fatal(err)
	}
	db.stopDurabilityFlusher()
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE fr (id BIGINT PRIMARY KEY, v INT)"); err != nil {
		t.Fatal(err)
	}
	db.SetAsyncWAL(time.Hour)
	if _, err := db.Exec("INSERT INTO fr VALUES (1, 1)"); err != nil {
		t.Fatal(err)
	}
	tb := db.tableOrNil("fr")
	end := tb.CurrentWALSize()
	if end <= 0 || !tb.needsFullSync(end) {
		t.Fatal("expected unsynced WAL bytes before flush")
	}
	prev := durabilityFullSync
	durabilityFullSync = func(*os.File) error { return errors.New("injected sync failure") }
	db.flushDurability()
	durabilityFullSync = prev
	if !tb.needsFullSync(end) {
		t.Fatal("failed full sync advanced the full-sync watermark")
	}
	if calls := countFullSyncs(t, db.flushDurability); calls != 1 {
		t.Fatalf("retry flusher issued %d full syncs, want 1", calls)
	}
	if tb.needsFullSync(end) {
		t.Fatal("successful retry did not advance the full-sync watermark")
	}
}

// TestCheckpointUsesSingleFullSync verifies checkpoint ordering without the
// previous four full device syncs per table (history, data, used bitmap, WAL).
func TestCheckpointUsesSingleFullSync(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	db.stopDurabilityFlusher()
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE cp (id BIGINT PRIMARY KEY, v INT, KEY idx_cp_v (v))"); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 20; i++ {
		if _, err := db.Exec("INSERT INTO cp VALUES (?, ?)", i, i%5); err != nil {
			t.Fatal(err)
		}
	}
	// Materialize the secondary index sidecar before timing the checkpoint.
	if _, err := db.Query("SELECT COUNT(*) FROM cp WHERE v = 2"); err != nil {
		t.Fatal(err)
	}
	tb := db.tableOrNil("cp")
	if tb == nil || tb.CurrentWALSize() <= 0 {
		t.Fatal("expected dirty WAL before checkpoint")
	}
	calls := countFullSyncs(t, func() {
		if err := tb.Checkpoint(); err != nil {
			t.Fatalf("checkpoint: %v", err)
		}
	})
	if calls != 1 {
		t.Fatalf("checkpoint issued %d full syncs, want 1", calls)
	}
	if tb.CurrentWALSize() != 0 {
		t.Fatalf("WAL size after checkpoint = %d, want 0", tb.CurrentWALSize())
	}
}

// TestRebuildableSidecarWritesDoNotFullSync verifies sidecar publication and
// invalidation use ordered barriers rather than the full device sync helper.
func TestRebuildableSidecarWritesDoNotFullSync(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	db.stopDurabilityFlusher()
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE sc (id BIGINT PRIMARY KEY, v INT, KEY idx_sc_v (v))"); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 60; i++ {
		if _, err := db.Exec("INSERT INTO sc VALUES (?, ?)", i, i%7); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Query("SELECT COUNT(*) FROM sc WHERE v = 3"); err != nil {
		t.Fatal(err)
	}
	// Updating an indexed column invalidates the sidecar before edits.
	calls := countFullSyncs(t, func() {
		if _, err := db.Exec("UPDATE sc SET v = 6 WHERE id = 1"); err != nil {
			t.Fatal(err)
		}
	})
	if calls != 0 {
		t.Fatalf("sidecar invalidation used %d full syncs, want 0", calls)
	}
}
