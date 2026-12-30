package mkddb

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSelectIntoVariablesAndFiles(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "into.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	testExec(t, db, `CREATE TABLE into_t (id BIGINT PRIMARY KEY, name CHAR(16))`)
	testExec(t, db, `INSERT INTO into_t VALUES (1, 'alice'), (2, 'bob')`)
	if _, err := db.Query(`SELECT id, name INTO @a, @b FROM into_t WHERE id = 1`); err != nil {
		t.Fatalf("SELECT INTO vars: %v", err)
	}
	rs := testQuery(t, db, `SELECT @a, @b`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 1 || asStr(rs.Rows[0][1]) != "alice" {
		t.Fatalf("user vars after INTO = %v", rs.Rows)
	}
	// More than one row must fail.
	if _, err := db.Query(`SELECT id INTO @x FROM into_t`); err == nil {
		t.Fatal("expected more-than-one-row error for SELECT INTO")
	}
	// Empty result sets warning and leaves variables untouched.
	if _, err := db.Query(`SELECT id INTO @x FROM into_t WHERE id = 999`); err != nil {
		t.Fatalf("empty SELECT INTO: %v", err)
	}
	rs = testQuery(t, db, `SHOW WARNINGS`)
	if len(rs.Rows) == 0 {
		t.Fatalf("expected warning after empty SELECT INTO")
	}

	out := filepath.Join(t.TempDir(), "out.tsv")
	if _, err := db.Query(`SELECT id, name INTO OUTFILE '` + out + `' FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n' FROM into_t ORDER BY id`); err != nil {
		t.Fatalf("SELECT INTO OUTFILE: %v", err)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read outfile: %v", err)
	}
	if string(data) != "1,alice\n2,bob\n" {
		t.Fatalf("outfile content=%q", data)
	}
	if _, err := db.Query(`SELECT id INTO OUTFILE '` + out + `' FROM into_t`); err == nil {
		t.Fatal("expected existing-file error")
	}
	dump := filepath.Join(t.TempDir(), "dump.bin")
	if _, err := db.Query(`SELECT name INTO DUMPFILE '` + dump + `' FROM into_t WHERE id = 2`); err != nil {
		t.Fatalf("SELECT INTO DUMPFILE: %v", err)
	}
	raw, err := os.ReadFile(dump)
	if err != nil || string(raw) != "bob" {
		t.Fatalf("dumpfile=%q err=%v", raw, err)
	}
}
