package mkddb

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func TestHistoryMaxBytesAutoPrune(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{HistoryMaxBytes: 512})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	testExec(t, db, `CREATE TABLE cap_t (id BIGINT PRIMARY KEY, v INT)`)
	for i := 1; i <= 50; i++ {
		testExec(t, db, `INSERT INTO cap_t VALUES (`+strconv.Itoa(i)+`, `+strconv.Itoa(i*10)+`)`)
		testExec(t, db, `UPDATE cap_t SET v = v + 1 WHERE id = `+strconv.Itoa(i))
	}
	histPath := filepath.Join(dir, "cap_t.hist")
	st, err := os.Stat(histPath)
	if err != nil {
		t.Fatalf("stat hist: %v", err)
	}
	if st.Size() > 512 {
		t.Fatalf("history size %d exceeds cap 512", st.Size())
	}
	rs := testQuery(t, db, `SELECT COUNT(*), SUM(v) FROM cap_t`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 50 || asI64(t, rs.Rows[0][1]) != 12800 {
		t.Fatalf("rows after autoprune: %v", rs.Rows)
	}
}

func TestDisableHistoryAndCompact(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	testExec(t, db, `CREATE TABLE hist_t (id BIGINT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO hist_t VALUES (1, 10), (2, 20), (3, 30)`)
	testExec(t, db, `UPDATE hist_t SET v = 11 WHERE id = 1`)
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	histPath := filepath.Join(dir, "hist_t.hist")
	st, err := os.Stat(histPath)
	if err != nil {
		t.Fatalf("stat hist: %v", err)
	}
	if st.Size() == 0 {
		t.Fatal("expected persisted history with default Open")
	}
	histBefore := st.Size()

	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open no history: %v", err)
	}
	defer db2.Close()
	if !db2.HistoryDisabled() {
		t.Fatal("HistoryDisabled() = false")
	}
	if got := len(db2.TableNames()); got != 1 {
		t.Fatalf("tables = %d", got)
	}
	testExec(t, db2, `INSERT INTO hist_t VALUES (4, 40)`)
	st2, err := os.Stat(histPath)
	if err != nil {
		t.Fatalf("stat hist 2: %v", err)
	}
	if st2.Size() != histBefore {
		t.Fatalf("history grew while disabled: %d -> %d", histBefore, st2.Size())
	}
	if err := db2.Compact(false); err != nil {
		t.Fatalf("compact: %v", err)
	}
	st3, err := os.Stat(histPath)
	if err != nil {
		t.Fatalf("stat hist 3: %v", err)
	}
	if st3.Size() != 0 {
		t.Fatalf("history size after compact = %d, want 0", st3.Size())
	}
	rs := testQuery(t, db2, `SELECT COUNT(*) FROM hist_t`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 4 {
		t.Fatalf("rows after compact: %v", rs.Rows)
	}
	if len(db2.ViewNames()) != 0 {
		t.Fatalf("ViewNames = %v", db2.ViewNames())
	}
}
