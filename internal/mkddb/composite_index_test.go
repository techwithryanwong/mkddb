package mkddb

import (
	"strings"
	"testing"
)

func TestCompositePrimaryKeyIndexMaintenance(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE members (
		tenant_id BIGINT NOT NULL,
		email VARCHAR(64) NOT NULL,
		label VARCHAR(32) NOT NULL,
		PRIMARY KEY (tenant_id, email)
	)`)
	testExec(t, db, `INSERT INTO members VALUES (11, 'a@x', 'seed1')`)

	// Existing duplicate must fail.
	if _, err := db.Exec(`INSERT INTO members VALUES (11, 'a@x', 'dup')`); !isDuplicateKeyError(err) {
		t.Fatalf("existing duplicate err=%v want duplicate-key", err)
	}
	// Same-batch duplicate must fail and roll back the statement.
	if _, err := db.Exec(`INSERT INTO members VALUES (11, 'b@x', 'b1'), (11, 'b@x', 'b2')`); !isDuplicateKeyError(err) {
		t.Fatalf("batch duplicate err=%v want duplicate-key", err)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM members`)); got != 1 {
		t.Fatalf("failed batch inserted rows: count=%d", got)
	}

	// IGNORE skips duplicates against existing and pending rows.
	res := testExec(t, db, `INSERT IGNORE INTO members VALUES
		(11, 'a@x', 'dup-existing'),
		(12, 'b@x', 'keep-b'),
		(12, 'b@x', 'dup-pending'),
		(12, 'c@x', 'keep-c')`)
	if res.RowsAffected != 2 {
		t.Fatalf("ignore affected=%d want 2", res.RowsAffected)
	}

	// ON DUPLICATE KEY UPDATE resolves via the composite index.
	testExec(t, db, `INSERT INTO members VALUES (11, 'a@x', 'updated') ON DUPLICATE KEY UPDATE label = 'updated'`)
	if got := asStr(mustQueryOne(t, db, `SELECT label FROM members WHERE tenant_id = 11 AND email = 'a@x'`)); got != "updated" {
		t.Fatalf("on duplicate label=%q", got)
	}

	// UPDATE moving a composite key must reject a conflict and maintain keys.
	if _, err := db.Exec(`UPDATE members SET email = 'c@x' WHERE tenant_id = 12 AND email = 'b@x'`); !isDuplicateKeyError(err) {
		t.Fatalf("update duplicate err=%v want duplicate-key", err)
	}
	testExec(t, db, `UPDATE members SET email = 'moved@x' WHERE tenant_id = 12 AND email = 'b@x'`)
	res = testExec(t, db, `INSERT INTO members VALUES (12, 'b@x', 'reuse-old')`)
	if res.RowsAffected != 1 {
		t.Fatalf("reuse old composite key affected=%d", res.RowsAffected)
	}

	// DELETE releases the key for reuse.
	testExec(t, db, `DELETE FROM members WHERE tenant_id = 12 AND email = 'b@x'`)
	testExec(t, db, `INSERT INTO members VALUES (12, 'b@x', 'after-delete')`)
}

func TestCompositePrimaryKeyIndexDeleteAndInsertNoScan(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE likes (
		post_id BIGINT NOT NULL,
		user_id BIGINT NOT NULL,
		reaction VARCHAR(8) NOT NULL,
		PRIMARY KEY (post_id, user_id)
	)`)
	testExec(t, db, `INSERT INTO likes VALUES (1, 1, 'like')`)
	before := db.perfSnapshotTableIO()["likes"].RowsRead
	for i := 2; i <= 50; i++ {
		testExec(t, db, `INSERT INTO likes VALUES (?, ?, 'like')`, 1, i)
	}
	after := db.perfSnapshotTableIO()["likes"].RowsRead
	if after-before > 50 {
		t.Fatalf("composite-key inserts read %d rows; expected index lookups and point reads only", after-before)
	}
	// Delete key and ensure it can be reinserted without a duplicate error.
	testExec(t, db, `DELETE FROM likes WHERE post_id = 1 AND user_id = 50`)
	testExec(t, db, `INSERT INTO likes VALUES (1, 50, 'love')`)

	// Reopen the database: the lazily rebuilt composite index must still reject
	// an existing duplicate and accept a fresh key.
	dir := t.TempDir()
	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	testExec(t, db2, `CREATE TABLE c (a BIGINT NOT NULL, b BIGINT NOT NULL, PRIMARY KEY (a, b))`)
	testExec(t, db2, `INSERT INTO c VALUES (1, 1)`)
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	db3, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db3.Close()
	if _, err := db3.Exec(`INSERT INTO c VALUES (1, 1)`); !isDuplicateKeyError(err) {
		t.Fatalf("reopen duplicate err=%v want duplicate-key", err)
	}
	testExec(t, db3, `INSERT INTO c VALUES (1, 2)`)
}

func TestCompositeUniqueIndexCSVImport(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE members (
		tenant_id BIGINT NOT NULL,
		email VARCHAR(64) NOT NULL,
		label VARCHAR(32) NOT NULL,
		PRIMARY KEY (tenant_id, email)
	)`)
	good := "tenant_id,email,label\n11,a@x,seed1\n12,b@x,seed2\n"
	res, err := db.ImportCSV("members", strings.NewReader(good))
	if err != nil {
		t.Fatalf("good csv import: %v", err)
	}
	if res.RowsAffected != 2 {
		t.Fatalf("imported rows=%d want 2", res.RowsAffected)
	}
	bad := "tenant_id,email,label\n13,c@x,seed3\n11,a@x,dupexisting\n"
	if _, err := db.ImportCSV("members", strings.NewReader(bad)); err == nil {
		t.Fatalf("duplicate csv import unexpectedly succeeded")
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM members WHERE tenant_id = 13`)); got != 0 {
		t.Fatalf("failed csv import partially inserted rows=%d", got)
	}
	dupBatch := "tenant_id,email,label\n14,d@x,one\n14,d@x,two\n"
	if _, err := db.ImportCSV("members", strings.NewReader(dupBatch)); err == nil {
		t.Fatalf("same-batch duplicate csv import unexpectedly succeeded")
	}
	if _, err := db.Exec(`INSERT INTO members VALUES (11, 'a@x', 'sql-dup')`); !isDuplicateKeyError(err) {
		t.Fatalf("sql duplicate after csv err=%v", err)
	}
	testExec(t, db, `INSERT INTO members VALUES (13, 'c@x', 'sql-ok')`)
}
