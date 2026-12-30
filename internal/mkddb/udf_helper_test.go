package mkddb

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeFakeHelper(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "fake-udf-helper.sh")
	script := "#!/bin/sh\n" + body + "\n"
	if err := os.WriteFile(p, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestUDFHelperAndRegistries(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE udft (id INT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO udft VALUES (1, 1), (2, 2)`)
	defer SetUDFHelperCommand("")

	// Scalar helper invocation.
	scalarHelper := writeFakeHelper(t, `cat >/dev/null; echo '{"value":42,"type":"int"}'`)
	SetUDFHelperCommand(scalarHelper)
	testExec(t, db, `CREATE FUNCTION udf_ok RETURNS INTEGER SONAME 'fake.so'`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT udf_ok(5)`)); got != 42 {
		t.Fatalf("helper scalar udf=%d want 42", got)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT udf_ok(5) + 1`)); got != 43 {
		t.Fatalf("helper scalar arithmetic=%d want 43", got)
	}

	// Helper error mapping (missing symbol -> 1127).
	symHelper := writeFakeHelper(t, `cat >/dev/null; echo '{"error":"Cannot find symbol foo in library","error_code":1127}'`)
	SetUDFHelperCommand(symHelper)
	testExec(t, db, `CREATE FUNCTION udf_sym RETURNS INTEGER SONAME 'sym.so'`)
	if _, err := db.Query(`SELECT udf_sym(1)`); err == nil || diagCode(err) != 1127 {
		t.Fatalf("helper symbol error err=%v code=%d want 1127", err, diagCode(err))
	}

	// No helper configured: in-process fallback still required, else 1126.
	SetUDFHelperCommand("")
	if _, err := db.Query(`SELECT udf_ok(5)`); err == nil || diagCode(err) != 1126 || !strings.Contains(err.Error(), "Can't open shared library") {
		t.Fatalf("missing helper err=%v code=%d want 1126", err, diagCode(err))
	}

	// Library-keyed in-process registration resolves by SONAME+name first.
	RegisterUDFLibrary("libkey.so", "udf_lib", func(args []any) (any, error) {
		n, _ := intSQL(args[0])
		return n + 100, nil
	})
	defer UnregisterUDFLibrary("libkey.so", "udf_lib")
	testExec(t, db, `CREATE FUNCTION udf_lib RETURNS INTEGER SONAME 'libkey.so'`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT udf_lib(7)`)); got != 107 {
		t.Fatalf("library-keyed udf=%d want 107", got)
	}

	// Aggregate helper receives all group rows.
	capture := filepath.Join(t.TempDir(), "agg-request.json")
	aggHelper := writeFakeHelper(t, `out="`+capture+`"; cat > "$out"; echo '{"value":99,"type":"int"}'`)
	SetUDFHelperCommand(aggHelper)
	testExec(t, db, `CREATE AGGREGATE FUNCTION udf_agg RETURNS INTEGER SONAME 'agg.so'`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT udf_agg(v) FROM udft`)); got != 99 {
		t.Fatalf("aggregate helper udf=%d want 99", got)
	}
	raw, err := os.ReadFile(capture)
	if err != nil {
		t.Fatalf("aggregate helper request not captured: %v", err)
	}
	var req struct {
		Aggregate bool    `json:"aggregate"`
		Rows      [][]any `json:"rows"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		t.Fatalf("aggregate request JSON: %v (%s)", err, raw)
	}
	if !req.Aggregate || len(req.Rows) != 2 || len(req.Rows[0]) != 1 {
		t.Fatalf("aggregate request content=%s", raw)
	}

	// In-process aggregate UDF registry.
	RegisterAggregateUDF("inagg", func(rows [][]any) (any, error) {
		var sum int64
		for _, r := range rows {
			n, _ := intSQL(r[0])
			sum += n
		}
		return sum, nil
	})
	defer UnregisterAggregateUDF("inagg")
	SetUDFHelperCommand("")
	testExec(t, db, `CREATE AGGREGATE FUNCTION inagg RETURNS INTEGER SONAME 'inagg.so'`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT inagg(v) FROM udft`)); got != 3 {
		t.Fatalf("in-process aggregate udf=%d want 3", got)
	}
}
