package mkddb

import (
	"errors"
	"fmt"
	"testing"
)

func diagCodeOf(err error) int {
	var d *mysqlDiagnosticError
	if errors.As(err, &d) {
		return d.code
	}
	return 0
}

func TestForeignKeyBatchCascadeStateParityAndRecovery(t *testing.T) {
	dir := t.TempDir()
	db1, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = db1.Close()
		}
	})
	db2 := testDB(t)
	ddl := []string{
		`CREATE TABLE fkc_posts (id BIGINT PRIMARY KEY, status VARCHAR(12) NOT NULL,
			deleted_at DATETIME NULL, KEY idx_fkc_posts_status (status, deleted_at))`,
		`CREATE TABLE fkc_media (id BIGINT PRIMARY KEY, post_id BIGINT NOT NULL,
			storage_key VARCHAR(32) NOT NULL, status VARCHAR(12) NOT NULL,
			CONSTRAINT fk_fkc_media_post FOREIGN KEY (post_id) REFERENCES fkc_posts(id) ON DELETE CASCADE)`,
		`CREATE TABLE fkc_comments (id BIGINT PRIMARY KEY, post_id BIGINT NOT NULL,
			body VARCHAR(32) NOT NULL, KEY idx_fkc_comments_post (post_id),
			CONSTRAINT fk_fkc_comments_post FOREIGN KEY (post_id) REFERENCES fkc_posts(id) ON DELETE CASCADE)`,
		`CREATE TABLE fkc_meta (id BIGINT PRIMARY KEY, post_id BIGINT NULL, note VARCHAR(16) NOT NULL,
			CONSTRAINT fk_fkc_meta_post FOREIGN KEY (post_id) REFERENCES fkc_posts(id) ON DELETE SET NULL)`,
	}
	for _, d := range []*DB{db1, db2} {
		for _, s := range ddl {
			testExec(t, d, s)
		}
	}
	var posts, media, comments, meta []string
	for i := 1; i <= 100; i++ {
		status, deletedAt := "published", "NULL"
		if i <= 50 {
			status, deletedAt = "deleted", "'2024-06-01 00:00:00'"
		}
		posts = append(posts, fmt.Sprintf("(%d,'%s',%s)", i, status, deletedAt))
		for j := 1; j <= 3; j++ {
			media = append(media, fmt.Sprintf("(%d,%d,'k/%d/%d.jpg','ready')", i*10+j, i, i, j))
		}
		for j := 1; j <= 2; j++ {
			comments = append(comments, fmt.Sprintf("(%d,%d,'comment %d-%d')", i*10+j, i, i, j))
		}
		meta = append(meta, fmt.Sprintf("(%d,%d,'meta-%d')", i, i, i))
	}
	for _, d := range []*DB{db1, db2} {
		testExec(t, d, "INSERT INTO fkc_posts VALUES "+joinComma(posts))
		testExec(t, d, "INSERT INTO fkc_media (id, post_id, storage_key, status) VALUES "+joinComma(media))
		testExec(t, d, "INSERT INTO fkc_comments VALUES "+joinComma(comments))
		testExec(t, d, "INSERT INTO fkc_meta VALUES "+joinComma(meta))
	}

	res := testExec(t, db1, `DELETE FROM fkc_posts
		WHERE status = 'deleted' AND deleted_at IS NOT NULL AND deleted_at < '2025-01-01 00:00:00'
		ORDER BY id LIMIT 50`)
	if res.RowsAffected != 50 {
		t.Fatalf("cascade delete affected=%d want 50", res.RowsAffected)
	}
	// Equivalent manual deletes/updates on the twin database.
	testExec(t, db2, `DELETE FROM fkc_media WHERE post_id <= 50`)
	testExec(t, db2, `DELETE FROM fkc_comments WHERE post_id <= 50`)
	testExec(t, db2, `UPDATE fkc_meta SET post_id = NULL WHERE post_id <= 50`)
	testExec(t, db2, `DELETE FROM fkc_posts WHERE id <= 50`)
	digestQ := []string{
		`SELECT * FROM fkc_posts ORDER BY id`,
		`SELECT * FROM fkc_media ORDER BY id`,
		`SELECT * FROM fkc_comments ORDER BY id`,
		`SELECT * FROM fkc_meta ORDER BY id`,
	}
	if d1, d2 := dmlStateDigest(t, db1, digestQ...), dmlStateDigest(t, db2, digestQ...); d1 != d2 {
		t.Fatalf("batch FK cascade state digest mismatch")
	}
	if got := asI64(t, mustQueryOne(t, db1, `SELECT COUNT(*) FROM fkc_media`)); got != 150 {
		t.Fatalf("remaining media=%d want 150", got)
	}
	if got := asI64(t, mustQueryOne(t, db1, `SELECT COUNT(*) FROM fkc_comments`)); got != 100 {
		t.Fatalf("remaining comments=%d want 100", got)
	}
	if got := asI64(t, mustQueryOne(t, db1, `SELECT COUNT(*) FROM fkc_meta WHERE post_id IS NULL`)); got != 50 {
		t.Fatalf("nulled meta rows=%d want 50", got)
	}

	// Batched WAL frames must recover cleanly after closing and reopening.
	beforeReopen := dmlStateDigest(t, db1, digestQ...)
	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}
	closed = true
	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if afterReopen := dmlStateDigest(t, reopened, digestQ...); afterReopen != beforeReopen {
		t.Fatalf("reopened state digest mismatch")
	}
}

func TestForeignKeyDeleteActions(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE fk_parent (id INT PRIMARY KEY, name VARCHAR(16))`)
	testExec(t, db, `CREATE TABLE fk_child (id INT PRIMARY KEY, pid INT,
		CONSTRAINT fk_child_parent FOREIGN KEY (pid) REFERENCES fk_parent(id) ON DELETE CASCADE)`)
	var _ = db
	testExec(t, db, `INSERT INTO fk_parent VALUES (1, 'one'), (2, 'two')`)
	testExec(t, db, `INSERT INTO fk_child VALUES (10, 1), (11, 1), (12, 2)`)
	res := testExec(t, db, `DELETE FROM fk_parent WHERE id = 1`)
	if res.RowsAffected != 1 {
		t.Fatalf("delete affected=%d want 1", res.RowsAffected)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM fk_child`); got != int64(1) {
		t.Fatalf("child rows after cascade=%v want 1", got)
	}
	if got := mustQueryOne(t, db, `SELECT pid FROM fk_child WHERE id = 12`); got != int64(2) {
		t.Fatalf("remaining child pid=%v", got)
	}

	// SET NULL
	testExec(t, db, `CREATE TABLE fk_sn_parent (id INT PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE fk_sn_child (id INT PRIMARY KEY, pid INT NULL,
		FOREIGN KEY (pid) REFERENCES fk_sn_parent(id) ON DELETE SET NULL)`)
	testExec(t, db, `INSERT INTO fk_sn_parent VALUES (1), (2)`)
	testExec(t, db, `INSERT INTO fk_sn_child VALUES (5, 1), (6, 2)`)
	testExec(t, db, `DELETE FROM fk_sn_parent WHERE id = 1`)
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM fk_sn_child WHERE pid IS NULL`); got != int64(1) {
		t.Fatalf("set null child count=%v", got)
	}

	// NOT NULL child with SET NULL should fail with ER_BAD_NULL_ERROR (1048).
	testExec(t, db, `CREATE TABLE fk_sn_nn_parent (id INT PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE fk_sn_nn_child (id INT PRIMARY KEY, pid INT NOT NULL,
		FOREIGN KEY (pid) REFERENCES fk_sn_nn_parent(id) ON DELETE SET NULL)`)
	testExec(t, db, `INSERT INTO fk_sn_nn_parent VALUES (1)`)
	testExec(t, db, `INSERT INTO fk_sn_nn_child VALUES (1, 1)`)
	if _, err := db.Exec(`DELETE FROM fk_sn_nn_parent WHERE id = 1`); err == nil || diagCodeOf(err) != 1048 {
		t.Fatalf("expected 1048 for SET NULL on NOT NULL column, got %v", err)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM fk_sn_nn_parent`); got != int64(1) {
		t.Fatalf("failed cascade must leave parent intact, count=%v", got)
	}

	// SET DEFAULT
	testExec(t, db, `CREATE TABLE fk_sd_parent (id INT PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE fk_sd_child (id INT PRIMARY KEY, pid INT DEFAULT 2,
		FOREIGN KEY (pid) REFERENCES fk_sd_parent(id) ON DELETE SET DEFAULT)`)
	testExec(t, db, `INSERT INTO fk_sd_parent VALUES (1), (2)`)
	testExec(t, db, `INSERT INTO fk_sd_child VALUES (7, 1)`)
	testExec(t, db, `DELETE FROM fk_sd_parent WHERE id = 1`)
	if got := mustQueryOne(t, db, `SELECT pid FROM fk_sd_child WHERE id = 7`); got != int64(2) {
		t.Fatalf("set default pid=%v want 2", got)
	}

	// RESTRICT / NO ACTION reject while referenced.
	testExec(t, db, `CREATE TABLE fk_r_parent (id INT PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE fk_r_child (id INT PRIMARY KEY, pid INT,
		FOREIGN KEY (pid) REFERENCES fk_r_parent(id) ON DELETE RESTRICT)`)
	testExec(t, db, `INSERT INTO fk_r_parent VALUES (1), (2)`)
	testExec(t, db, `INSERT INTO fk_r_child VALUES (1, 1)`)
	if _, err := db.Exec(`DELETE FROM fk_r_parent WHERE id = 1`); err == nil || diagCodeOf(err) != 1451 {
		t.Fatalf("expected 1451 RESTRICT failure, got %v", err)
	}
	if _, err := db.Exec(`DELETE FROM fk_r_parent WHERE id = 2`); err != nil {
		t.Fatalf("delete unreferenced parent: %v", err)
	}
	testExec(t, db, `CREATE TABLE fk_na_parent (id INT PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE fk_na_child (id INT PRIMARY KEY, pid INT,
		FOREIGN KEY (pid) REFERENCES fk_na_parent(id) ON DELETE NO ACTION)`)
	testExec(t, db, `INSERT INTO fk_na_parent VALUES (3)`)
	testExec(t, db, `INSERT INTO fk_na_child VALUES (9, 3)`)
	if _, err := db.Exec(`DELETE FROM fk_na_parent WHERE id = 3`); err == nil || diagCodeOf(err) != 1451 {
		t.Fatalf("expected 1451 NO ACTION failure, got %v", err)
	}

	// Child insert with missing parent reports 1452 and canonical message.
	if _, err := db.Exec(`INSERT INTO fk_r_child VALUES (2, 999)`); err == nil || diagCodeOf(err) != 1452 {
		t.Fatalf("expected 1452 for missing parent, got %v", err)
	}
}

func TestForeignKeyMultiLevelAndSelfCascade(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE l1 (id INT PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE l2 (id INT PRIMARY KEY, p INT,
		FOREIGN KEY (p) REFERENCES l1(id) ON DELETE CASCADE)`)
	testExec(t, db, `CREATE TABLE l3 (id INT PRIMARY KEY, p INT,
		FOREIGN KEY (p) REFERENCES l2(id) ON DELETE CASCADE)`)
	testExec(t, db, `INSERT INTO l1 VALUES (1), (2)`)
	testExec(t, db, `INSERT INTO l2 VALUES (10, 1), (11, 1), (20, 2)`)
	testExec(t, db, `INSERT INTO l3 VALUES (100, 10), (101, 11), (200, 20)`)
	testExec(t, db, `DELETE FROM l1 WHERE id = 1`)
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM l2`); got != int64(1) {
		t.Fatalf("l2 count=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM l3`); got != int64(1) {
		t.Fatalf("l3 count=%v", got)
	}

	// Self-referencing CASCADE.
	testExec(t, db, `CREATE TABLE emp (id INT PRIMARY KEY, mgr INT NULL,
		FOREIGN KEY (mgr) REFERENCES emp(id) ON DELETE CASCADE)`)
	testExec(t, db, `INSERT INTO emp VALUES (1, NULL), (2, 1), (3, 2), (4, NULL)`)
	testExec(t, db, `DELETE FROM emp WHERE id = 1`)
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM emp`); got != int64(1) {
		t.Fatalf("self cascade remaining=%v want 1", got)
	}
}

func TestForeignKeyUpdateActions(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE up_parent (code VARCHAR(8) PRIMARY KEY, v INT)`)
	testExec(t, db, `CREATE TABLE up_child (id INT PRIMARY KEY, pcode VARCHAR(8),
		FOREIGN KEY (pcode) REFERENCES up_parent(code) ON UPDATE CASCADE ON DELETE RESTRICT)`)
	testExec(t, db, `CREATE TABLE up_grand (id INT PRIMARY KEY, ccode INT,
		FOREIGN KEY (ccode) REFERENCES up_child(id) ON UPDATE CASCADE)`)
	testExec(t, db, `INSERT INTO up_parent VALUES ('a', 1), ('b', 2)`)
	testExec(t, db, `INSERT INTO up_child VALUES (10, 'a'), (11, 'b'), (12, 'a')`)
	testExec(t, db, `INSERT INTO up_grand VALUES (100, 10), (101, 12)`)
	res := testExec(t, db, `UPDATE up_parent SET code = 'z' WHERE code = 'a'`)
	if res.RowsAffected != 1 {
		t.Fatalf("parent update affected=%d", res.RowsAffected)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM up_child WHERE pcode = 'z'`); got != int64(2) {
		t.Fatalf("update cascade children with z=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM up_child WHERE pcode = 'a'`); got != int64(0) {
		t.Fatalf("stale children with a=%v", got)
	}

	// ON UPDATE SET NULL.
	testExec(t, db, `CREATE TABLE un_parent (code VARCHAR(8) PRIMARY KEY, v INT)`)
	testExec(t, db, `CREATE TABLE un_child (id INT PRIMARY KEY, pcode VARCHAR(8) NULL,
		FOREIGN KEY (pcode) REFERENCES un_parent(code) ON UPDATE SET NULL)`)
	testExec(t, db, `INSERT INTO un_parent VALUES ('a', 1)`)
	testExec(t, db, `INSERT INTO un_child VALUES (1, 'a')`)
	testExec(t, db, `UPDATE un_parent SET code = 'b' WHERE code = 'a'`)
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM un_child WHERE pcode IS NULL`); got != int64(1) {
		t.Fatalf("update set null count=%v", got)
	}

	// ON UPDATE SET DEFAULT.
	testExec(t, db, `CREATE TABLE ud_parent (code VARCHAR(8) PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE ud_child (id INT PRIMARY KEY, pcode VARCHAR(8) DEFAULT 'keep',
		FOREIGN KEY (pcode) REFERENCES ud_parent(code) ON UPDATE SET DEFAULT)`)
	testExec(t, db, `INSERT INTO ud_parent VALUES ('keep'), ('gone')`)
	testExec(t, db, `INSERT INTO ud_child VALUES (1, 'gone')`)
	testExec(t, db, `UPDATE ud_parent SET code = 'new' WHERE code = 'gone'`)
	if got := mustQueryOne(t, db, `SELECT pcode FROM ud_child WHERE id = 1`); got != "keep" {
		t.Fatalf("update set default pcode=%v", got)
	}

	// ON UPDATE RESTRICT.
	testExec(t, db, `CREATE TABLE ur_parent (code VARCHAR(8) PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE ur_child (id INT PRIMARY KEY, pcode VARCHAR(8),
		FOREIGN KEY (pcode) REFERENCES ur_parent(code) ON UPDATE RESTRICT)`)
	testExec(t, db, `INSERT INTO ur_parent VALUES ('x')`)
	testExec(t, db, `INSERT INTO ur_child VALUES (1, 'x')`)
	if _, err := db.Exec(`UPDATE ur_parent SET code = 'y' WHERE code = 'x'`); err == nil || diagCodeOf(err) != 1451 {
		t.Fatalf("expected 1451 for update restrict, got %v", err)
	}
}
