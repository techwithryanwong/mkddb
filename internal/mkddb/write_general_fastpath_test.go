package mkddb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRawGeneralInsertUpdateDeleteConstraints(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE rg_parent (
		id BIGINT PRIMARY KEY AUTO_INCREMENT,
		code VARCHAR(32) NOT NULL,
		active TINYINT NOT NULL DEFAULT 1,
		UNIQUE KEY uq_rg_parent_code (code)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	testExec(t, db, `CREATE TABLE rg_child (
		id BIGINT PRIMARY KEY AUTO_INCREMENT,
		parent_id BIGINT NOT NULL,
		score INT NOT NULL DEFAULT 0,
		note VARCHAR(32) NOT NULL DEFAULT 'n',
		created_at DATETIME NOT NULL,
		updated_at DATETIME NOT NULL,
		CONSTRAINT fk_rg_child_parent FOREIGN KEY (parent_id) REFERENCES rg_parent(id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	res := testExec(t, db, `INSERT INTO rg_parent (code) VALUES ('a'), ('b')`)
	if res.RowsAffected != 2 || res.LastInsertID != 1 {
		t.Fatalf("parent insert affected=%d lastID=%d", res.RowsAffected, res.LastInsertID)
	}
	res = testExec(t, db, `INSERT INTO rg_child (parent_id, created_at, updated_at) VALUES (1, '2026-12-20 00:00:00', '2026-12-20 00:00:00')`)
	if res.RowsAffected != 1 {
		t.Fatalf("child insert affected=%d", res.RowsAffected)
	}
	if _, err := db.Exec(`INSERT INTO rg_child (parent_id, created_at, updated_at) VALUES (999, '2026-12-20 00:00:00', '2026-12-20 00:00:00')`); err == nil {
		t.Fatal("expected FK violation on missing parent")
	}
	if _, err := db.Exec(`INSERT INTO rg_parent (code) VALUES ('a')`); !isDuplicateKeyError(err) {
		t.Fatalf("expected duplicate unique code error, got %v", err)
	}

	for i := 2; i <= 5; i++ {
		testExec(t, db, fmt.Sprintf(`INSERT INTO rg_child (parent_id, score, note, created_at, updated_at) VALUES (1, %d, 'keep', '2026-12-20 00:00:00', '2026-12-20 00:00:00')`, i*10))
	}
	r := testExec(t, db, `UPDATE rg_child SET score = score + 1, note = IF(score >= 40, 'hit', note)
		WHERE parent_id = 1 AND note LIKE 'k%' ORDER BY id ASC LIMIT 2`)
	if r.RowsAffected != 2 {
		t.Fatalf("ordered update affected=%d want 2", r.RowsAffected)
	}
	rs := testQuery(t, db, `SELECT score, note FROM rg_child WHERE parent_id = 1 ORDER BY id`)
	if asI64(t, rs.Rows[0][0]) != 0 || asI64(t, rs.Rows[1][0]) != 21 || asI64(t, rs.Rows[2][0]) != 31 ||
		asI64(t, rs.Rows[3][0]) != 40 || asI64(t, rs.Rows[4][0]) != 50 ||
		asStr(rs.Rows[1][1]) != "keep" || asStr(rs.Rows[2][1]) != "keep" {
		t.Fatalf("unexpected ordered update rows: %v", rs.Rows)
	}
	// Sequential SET evaluation: note observes the score assigned earlier in
	// the same statement (7, not the old 21).
	testExec(t, db, `UPDATE rg_child SET score = 7, note = CONCAT('s', score) WHERE id = 2`)
	if got := mustQueryOne(t, db, `SELECT CONCAT(score, ':', note) FROM rg_child WHERE id = 2`); asStr(got) != "7:s7" {
		t.Fatalf("sequential assignment result=%v want 7:s7", got)
	}

	if _, err := db.Exec(`DELETE FROM rg_parent WHERE id = 1`); err == nil {
		t.Fatal("expected inbound FK restriction")
	}
	testExec(t, db, `DELETE FROM rg_parent WHERE code = 'b' ORDER BY id LIMIT 1`)
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM rg_parent`); asI64(t, got) != 1 {
		t.Fatalf("parent count after delete=%v want 1", got)
	}

	testExec(t, db, `CREATE TABLE rg_del (id BIGINT PRIMARY KEY, name VARCHAR(32) NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	testExec(t, db, `INSERT INTO rg_del VALUES (1,'drop-a'),(2,'keep-b'),(3,'drop-c')`)
	dr := testExec(t, db, `DELETE FROM rg_del WHERE name LIKE 'drop-%' ORDER BY id DESC LIMIT 1`)
	if dr.RowsAffected != 1 {
		t.Fatalf("raw LIKE delete affected=%d want 1", dr.RowsAffected)
	}
	if got := mustQueryOne(t, db, `SELECT id FROM rg_del ORDER BY id DESC LIMIT 1`); asI64(t, got) != 2 {
		t.Fatalf("raw LIKE delete removed wrong row, max id=%v", got)
	}
}

func TestRawGeneralPathsReduceAllocations(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE rg_fast (
		id BIGINT PRIMARY KEY AUTO_INCREMENT,
		email VARCHAR(64) NOT NULL,
		v INT NOT NULL DEFAULT 0,
		UNIQUE KEY uq_rg_fast_email (email)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	testExec(t, db, `CREATE TABLE rg_slow (
		id BIGINT PRIMARY KEY AUTO_INCREMENT,
		email VARCHAR(64) NOT NULL,
		v INT NOT NULL DEFAULT 0,
		CONSTRAINT chk_rg_slow_v CHECK (v >= 0)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	testExec(t, db, `INSERT INTO rg_fast (email, v) VALUES ('seed', 1)`)
	testExec(t, db, `INSERT INTO rg_slow (email, v) VALUES ('seed', 1)`)
	fastUpdate := `UPDATE rg_fast SET v = v + 1 WHERE id = 1`
	slowUpdate := `UPDATE rg_slow SET v = v + 1 WHERE id = 1`
	fastAllocs := testing.AllocsPerRun(30, func() {
		if _, err := db.Exec(fastUpdate); err != nil {
			t.Fatal(err)
		}
	})
	slowAllocs := testing.AllocsPerRun(30, func() {
		if _, err := db.Exec(slowUpdate); err != nil {
			t.Fatal(err)
		}
	})
	if fastAllocs >= slowAllocs {
		t.Fatalf("raw general update allocs=%v not lower than fallback map path=%v", fastAllocs, slowAllocs)
	}
}

func TestWALGroupRepairBeforeOpen(t *testing.T) {
	dir := t.TempDir()
	frame1 := encodeSingleRowFrameInto(nil, 1, 0, walSingleFlagEmpty, nil, []byte("row-one"))
	write1, err := encodeWALGroupRecord(walGroupKindWrite, "repair_t", 0, frame1)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint, err := encodeWALGroupRecord(walGroupKindCheckpoint, "repair_t", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	frame2 := encodeSingleRowFrameInto(nil, 2, 1, walSingleFlagEmpty, nil, []byte("row-two"))
	write2, err := encodeWALGroupRecord(walGroupKindWrite, "repair_t", 0, frame2)
	if err != nil {
		t.Fatal(err)
	}
	journal := append(append(write1, checkpoint...), write2...)
	journal = append(journal, make([]byte, 4096)...) // zero preallocated tail
	if err := os.WriteFile(walGroupPath(dir), journal, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := repairWALGroup(dir, map[string]bool{"repair_t": true}); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(walGroupPath(dir))
	if err != nil || st.Size() != 0 {
		t.Fatalf("wal.group not reset after repair: stat=%v err=%v", st, err)
	}
	walData, err := os.ReadFile(filepath.Join(dir, fileBase("repair_t")+".wal"))
	if err != nil {
		t.Fatal(err)
	}
	if string(walData) != string(frame2) {
		t.Fatalf("repaired WAL payload mismatch: got %d bytes want %d", len(walData), len(frame2))
	}
}

func TestWALRecoveryIgnoresPreallocatedZeroTail(t *testing.T) {
	if !walPreallocationSupported {
		t.Skip("preallocated WAL tail is Linux-only")
	}
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE pre_tail (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	mustExec(t, db, `INSERT INTO pre_tail VALUES (1, 42)`)
	tbl := db.tables["pre_tail"]
	logical := tbl.CurrentWALSize()
	st, err := os.Stat(tbl.walPath)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() < logical {
		t.Fatalf("wal file size %d < logical %d", st.Size(), logical)
	}
	data, err := os.ReadFile(tbl.walPath)
	if err != nil {
		t.Fatal(err)
	}
	if !allZeroBytes(data[logical:]) {
		t.Fatalf("preallocated WAL tail is not zero-filled")
	}
	crashDir := copyDBDirForCrash(t, dir)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(crashDir)
	if err != nil {
		t.Fatalf("open crash copy with preallocated WAL tail: %v", err)
	}
	defer db2.Close()
	if got := mustQueryOne(t, db2, `SELECT v FROM pre_tail WHERE id = 1`); got != int64(42) {
		t.Fatalf("recovered v=%v want 42", got)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = os.Stat(filepath.Join(crashDir, "pre_tail.wal"))
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() != 0 {
		t.Fatalf("clean close left WAL size %d, want 0", st.Size())
	}
}

func TestRawGeneralFKDiagnosticCode(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE rg_p (id BIGINT PRIMARY KEY) ENGINE=InnoDB`)
	testExec(t, db, `CREATE TABLE rg_c (id BIGINT PRIMARY KEY, pid BIGINT NOT NULL, CONSTRAINT fk_rg_c FOREIGN KEY (pid) REFERENCES rg_p(id)) ENGINE=InnoDB`)
	testExec(t, db, `INSERT INTO rg_p VALUES (1)`)
	testExec(t, db, `INSERT INTO rg_c VALUES (1, 1)`)
	_, err := db.Exec(`INSERT INTO rg_c VALUES (2, 999)`)
	var diag interface{ MySQLCode() int }
	if !errors.As(err, &diag) || diag.MySQLCode() != 1452 {
		t.Fatalf("missing-parent FK error=%v, want MySQL 1452", err)
	}
	if !strings.Contains(err.Error(), "FOREIGN KEY") {
		t.Fatalf("FK error message=%q", err.Error())
	}
	if _, delErr := db.Exec(`DELETE FROM rg_p WHERE id = 1`); delErr == nil {
		t.Fatal("expected inbound RESTRICT delete failure")
	}
}
