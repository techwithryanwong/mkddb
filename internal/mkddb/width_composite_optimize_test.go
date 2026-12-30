package mkddb

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOptimizeTableWidthsPreservesCompositeAndFKMetadata(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()
	testExec(t, db, `CREATE TABLE wparent (
		tenant INT NOT NULL,
		code VARCHAR(60) NOT NULL,
		note VARCHAR(120) NOT NULL,
		PRIMARY KEY (tenant, code)
	)`)
	testExec(t, db, `CREATE TABLE wchild (
		id BIGINT PRIMARY KEY,
		ptenant INT NOT NULL,
		pcode VARCHAR(60) NOT NULL,
		extra VARCHAR(80) NOT NULL DEFAULT '',
		CONSTRAINT fk_wc_parent FOREIGN KEY (ptenant, pcode) REFERENCES wparent(tenant, code) ON DELETE CASCADE
	)`)
	testExec(t, db, `INSERT INTO wparent VALUES (1, 'A', 'note-a'), (2, 'BB', 'note-b')`)
	testExec(t, db, `INSERT INTO wchild VALUES (1, 1, 'A', 'c1'), (2, 1, 'A', 'c2'), (3, 2, 'BB', 'c3')`)
	// Build the composite ordered index cache and hash uniqueness index.
	_ = testQuery(t, db, `SELECT code, note FROM wparent WHERE tenant = 1 ORDER BY code`)
	if _, err := db.Exec(`INSERT INTO wparent VALUES (1, 'A', 'dup')`); !isDuplicateKeyError(err) {
		t.Fatalf("expected duplicate composite PK before optimize, err=%v", err)
	}
	oldSchema, err := db.TableSchema("wparent")
	if err != nil {
		t.Fatal(err)
	}
	oldRows := testQuery(t, db, `SELECT tenant, code, note FROM wparent ORDER BY tenant, code`).Rows

	rep, err := db.OptimizeTableWidths("wparent", OptimizeWidthOptions{Apply: true})
	if err != nil {
		t.Fatalf("optimize: %v", err)
	}
	if !rep.Applied || !rep.Changed {
		t.Fatalf("optimize report: %+v", rep)
	}
	if rep.OldRowWidth != oldSchema.RowWidth {
		t.Fatalf("old row width=%d want %d", rep.OldRowWidth, oldSchema.RowWidth)
	}
	wantAfter := int64(HeaderSize) + int64(rep.Rows)*int64(rep.NewRowWidth)
	if rep.EstimatedDataBytesAfter != wantAfter {
		t.Fatalf("estimated data bytes after=%d want %d", rep.EstimatedDataBytesAfter, wantAfter)
	}
	if rep.EstimatedFileBytesSaved <= 0 {
		t.Fatalf("expected positive estimated file savings: %+v", rep)
	}
	if p := widthPlanFor(t, rep, "code"); p.NewType != "VARCHAR(2)" || p.Action != "shrink" {
		t.Fatalf("code plan=%+v want VARCHAR(2) shrink", p)
	}
	if p := widthPlanFor(t, rep, "note"); p.NewType != "VARCHAR(6)" || p.Action != "shrink" {
		t.Fatalf("note plan=%+v want VARCHAR(6) shrink", p)
	}
	// Fixed-width layout, IDs/PK values, metadata, and FK enforcement preserved.
	newSchema, err := db.TableSchema("wparent")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(newSchema.PrimaryColumns, ",") != "tenant,code" || newSchema.PKMode != "composite" {
		t.Fatalf("composite PK metadata lost: %+v", newSchema)
	}
	if len(newSchema.ForeignKeys) != 0 {
		t.Fatalf("unexpected parent FKs: %+v", newSchema.ForeignKeys)
	}
	childSchema, err := db.TableSchema("wchild")
	if err != nil {
		t.Fatal(err)
	}
	if len(childSchema.ForeignKeys) != 1 || childSchema.ForeignKeys[0].RefTable != "wparent" {
		t.Fatalf("child FK metadata lost: %+v", childSchema.ForeignKeys)
	}
	fdbInfo, err := os.Stat(filepath.Join(dir, "wparent.fdb"))
	if err != nil {
		t.Fatal(err)
	}
	if fdbInfo.Size() != wantAfter {
		t.Fatalf("wparent.fdb size=%d want %d (4096 + %d*%d)", fdbInfo.Size(), wantAfter, rep.Rows, rep.NewRowWidth)
	}
	gotRows := testQuery(t, db, `SELECT tenant, code, note FROM wparent ORDER BY tenant, code`).Rows
	if len(gotRows) != len(oldRows) || fmtRows(gotRows) != fmtRows(oldRows) {
		t.Fatalf("PK/row values changed by optimize: got=%v want=%v", gotRows, oldRows)
	}
	// Composite sidecars were rebuilt for the new schema widths/hash.
	newKeyLen, err := compositeKeyLen(newSchema, newSchema.PrimaryColumns)
	if err != nil {
		t.Fatalf("composite key len: %v", err)
	}
	cidxFiles, _ := filepath.Glob(filepath.Join(dir, "wparent.*.cidx"))
	if len(cidxFiles) != 1 {
		t.Fatalf("expected rebuilt composite hash sidecar, got %v", cidxFiles)
	}
	cidxData, err := os.ReadFile(cidxFiles[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(cidxData) < compositeIndexHeaderSize || string(cidxData[0:8]) != compositeIndexMagic {
		t.Fatalf("invalid rebuilt composite hash header")
	}
	if got := int(binary.LittleEndian.Uint32(cidxData[12:16])); got != newKeyLen {
		t.Fatalf("rebuilt composite hash keyLen=%d want %d", got, newKeyLen)
	}
	if got := string(cidxData[32:96]); got != newSchema.SchemaHash {
		t.Fatalf("rebuilt composite hash schemaHash=%q want %q", got, newSchema.SchemaHash)
	}
	// Composite prefix query works on the rebuilt ordered sidecar.
	rs := testQuery(t, db, `SELECT code, note FROM wparent WHERE tenant = 2 AND code = 'BB'`)
	if len(rs.Rows) != 1 || asStr(rs.Rows[0][1]) != "note-b" {
		t.Fatalf("composite prefix after optimize rows=%v", rs.Rows)
	}
	if _, err := db.Exec(`INSERT INTO wparent VALUES (1, 'A', 'dup')`); !isDuplicateKeyError(err) {
		t.Fatalf("duplicate composite PK accepted after optimize: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO wchild VALUES (4, 9, 'zz', 'bad')`); err == nil {
		t.Fatal("invalid FK accepted after optimize")
	}
	// FK cascade still works through the rebuilt tables/derived sidecars.
	testExec(t, db, `DELETE FROM wparent WHERE tenant = 1 AND code = 'A'`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM wchild`)); got != 1 {
		t.Fatalf("child rows after cascade=%d want 1", got)
	}
	if files, _ := filepath.Glob(filepath.Join(dir, "*.ovf")); len(files) != 0 {
		t.Fatalf("unexpected overflow sidecar files: %v", files)
	}
	// Query rebuilds sidecars after optimize; reopen remains valid.
	_ = testQuery(t, db, `SELECT code FROM wparent WHERE tenant = 2 ORDER BY code`)
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	closed = true
	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()
	rs = testQuery(t, db2, `SELECT code, note FROM wparent WHERE tenant = 2 ORDER BY code`)
	if len(rs.Rows) != 1 || asStr(rs.Rows[0][0]) != "BB" {
		t.Fatalf("reopen rows=%v", rs.Rows)
	}
}
