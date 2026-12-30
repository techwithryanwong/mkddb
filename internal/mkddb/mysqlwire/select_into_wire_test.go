package mysqlwire

import (
	"path/filepath"
	"testing"
)

func TestWireSelectIntoVariablesAndOutfile(t *testing.T) {
	sqlDB, _, _ := startWireTestServer(t)
	if _, err := sqlDB.Exec(`CREATE TABLE wire_into (id BIGINT PRIMARY KEY, name CHAR(16))`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := sqlDB.Exec(`INSERT INTO wire_into VALUES (7, 'grace')`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, err := sqlDB.Exec(`SELECT id, name INTO @wid, @wname FROM wire_into WHERE id = 7`); err != nil {
		t.Fatalf("SELECT INTO vars via wire: %v", err)
	}
	var id int64
	var name string
	if err := sqlDB.QueryRow(`SELECT @wid, @wname`).Scan(&id, &name); err != nil {
		t.Fatalf("read user vars: %v", err)
	}
	if id != 7 || name != "grace" {
		t.Fatalf("vars=%d,%q", id, name)
	}
	out := filepath.Join(t.TempDir(), "wire-out.csv")
	if _, err := sqlDB.Exec(`SELECT id, name INTO OUTFILE '` + out + `' FIELDS TERMINATED BY ',' FROM wire_into`); err != nil {
		t.Fatalf("SELECT INTO OUTFILE via wire: %v", err)
	}
}
