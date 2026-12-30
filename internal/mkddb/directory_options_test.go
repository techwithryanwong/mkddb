package mkddb

import (
	"path/filepath"
	"strings"
	"testing"
)

func showCreateText(t *testing.T, db *DB, table string) string {
	t.Helper()
	rs := testQuery(t, db, `SHOW CREATE TABLE `+table)
	if len(rs.Rows) != 1 || len(rs.Rows[0]) < 2 {
		t.Fatalf("SHOW CREATE %s rows=%v", table, rs.Rows)
	}
	return asText(rs.Rows[0][1])
}

func TestDataAndIndexDirectoryOptions(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "diropt.db")
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}

	// Valid absolute directory options are stored and shown.
	testExec(t, db, `CREATE TABLE dd (id INT PRIMARY KEY) DATA DIRECTORY='/var/lib/mysql/dd' INDEX DIRECTORY='/var/lib/mysql/idx'`)
	sc := showCreateText(t, db, "dd")
	if !strings.Contains(sc, "DATA DIRECTORY='/var/lib/mysql/dd'") || !strings.Contains(sc, "INDEX DIRECTORY='/var/lib/mysql/idx'") {
		t.Fatalf("SHOW CREATE missing directories:\n%s", sc)
	}

	// Relative path is rejected with MySQL error 1525.
	if _, err := db.Exec(`CREATE TABLE rel (id INT) DATA DIRECTORY='relative/path'`); err == nil || diagCode(err) != 1525 || !strings.Contains(err.Error(), "Incorrect path value: 'relative/path'") {
		t.Fatalf("relative DATA DIRECTORY err=%v code=%d", err, diagCode(err))
	}
	if _, err := db.Exec(`CREATE TABLE rel2 (id INT) INDEX DIRECTORY='relative/idx'`); err == nil || diagCode(err) != 1525 {
		t.Fatalf("relative INDEX DIRECTORY err=%v code=%d", err, diagCode(err))
	}

	// ALTER updates and validates directory metadata.
	testExec(t, db, `ALTER TABLE dd DATA DIRECTORY='/var/lib/mysql/dd2'`)
	sc = showCreateText(t, db, "dd")
	if !strings.Contains(sc, "DATA DIRECTORY='/var/lib/mysql/dd2'") {
		t.Fatalf("ALTER DATA DIRECTORY not reflected:\n%s", sc)
	}
	if _, err := db.Exec(`ALTER TABLE dd INDEX DIRECTORY='rel/idx'`); err == nil || diagCode(err) != 1525 {
		t.Fatalf("ALTER relative INDEX DIRECTORY err=%v code=%d", err, diagCode(err))
	}

	// CREATE TABLE LIKE does not inherit data/index directories.
	testExec(t, db, `CREATE TABLE dd_like LIKE dd`)
	scLike := showCreateText(t, db, "dd_like")
	if strings.Contains(scLike, "DIRECTORY") {
		t.Fatalf("LIKE inherited directories:\n%s", scLike)
	}

	// Persistence across reopen.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	sc = showCreateText(t, db2, "dd")
	if !strings.Contains(sc, "DATA DIRECTORY='/var/lib/mysql/dd2'") || !strings.Contains(sc, "INDEX DIRECTORY='/var/lib/mysql/idx'") {
		t.Fatalf("reopen SHOW CREATE:\n%s", sc)
	}
}

func TestNoDirInCreateIgnoresDirectoryOptions(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `SET SESSION sql_mode='NO_DIR_IN_CREATE'`)
	testExec(t, db, `CREATE TABLE nd (id INT) DATA DIRECTORY='/var/lib/mysql/x' INDEX DIRECTORY='/var/lib/mysql/y'`)
	sc := showCreateText(t, db, "nd")
	if strings.Contains(sc, "DIRECTORY") {
		t.Fatalf("NO_DIR_IN_CREATE did not ignore directories:\n%s", sc)
	}
	// Even relative paths are ignored when the mode is active.
	testExec(t, db, `CREATE TABLE nd_rel (id INT) DATA DIRECTORY='relative/path'`)
	testExec(t, db, `CREATE TABLE nd_part (id INT) PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (10) DATA DIRECTORY='relative/path', PARTITION p1 VALUES LESS THAN MAXVALUE)`)

	// ALTER under NO_DIR_IN_CREATE ignores the options.
	testExec(t, db, `ALTER TABLE nd DATA DIRECTORY='/var/lib/mysql/z'`)
	sc = showCreateText(t, db, "nd")
	if strings.Contains(sc, "DIRECTORY") {
		t.Fatalf("NO_DIR_IN_CREATE ALTER stored directory:\n%s", sc)
	}

	// Without the mode, partition-level relative directories are rejected.
	testExec(t, db, `SET SESSION sql_mode=''`)
	if _, err := db.Exec(`CREATE TABLE p_rel (id INT) PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (10) DATA DIRECTORY='relative/path', PARTITION p1 VALUES LESS THAN MAXVALUE)`); err == nil || diagCode(err) != 1525 {
		t.Fatalf("partition relative DATA DIRECTORY err=%v code=%d", err, diagCode(err))
	}
	testExec(t, db, `CREATE TABLE p_ok (id INT) PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (10) DATA DIRECTORY='/var/lib/mysql/p0', PARTITION p1 VALUES LESS THAN MAXVALUE)`)
}
