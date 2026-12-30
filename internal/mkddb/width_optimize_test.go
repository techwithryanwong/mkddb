package mkddb

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func widthPlanFor(t *testing.T, rep *TableWidthReport, col string) ColumnWidthPlan {
	t.Helper()
	for _, p := range rep.Columns {
		if strings.EqualFold(p.Column, col) {
			return p
		}
	}
	t.Fatalf("column %q missing from report %s", col, rep.Table)
	return ColumnWidthPlan{}
}

func widthColumnWidths(s *Schema) int {
	total := 1 + (len(s.Columns)+7)/8
	for _, c := range s.Columns {
		total += c.Width
	}
	return total
}

func TestOptimizeTableWidthsPlanAndApplyPersistence(t *testing.T) {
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
	testExec(t, db, `CREATE TABLE wide (
		id BIGINT PRIMARY KEY AUTO_INCREMENT,
		name VARCHAR(200) NOT NULL,
		code CHAR(100),
		note TEXT,
		raw BLOB,
		doc JSON,
		loc POINT(64),
		si SMALLINT,
		mi MEDIUMINT,
		bi BIGINT,
		ui INT UNSIGNED,
		ubi BIGINT UNSIGNED,
		ti TINYINT,
		flag BOOL,
		yr YEAR,
		decv DECIMAL(10,2),
		d DATE,
		dt DATETIME,
		tm TIME,
		level ENUM('a','b'),
		tags SET('x','y'),
		gen VARCHAR(100) GENERATED ALWAYS AS (name) STORED,
		deflong VARCHAR(50) DEFAULT 'fallback'
	)`)
	testExec(t, db, `INSERT INTO wide
		(name, code, note, raw, doc, loc, si, mi, bi, ui, ubi, ti, flag, yr, decv, d, dt, tm, level, tags, deflong)
		VALUES
		('alice', 'abc', 'hello', X'010203', '{"a": 1}', 'POINT(1 2)',
		 -120, 30000, 5000000000, 250, 3000000000, -5, 1, 2024, 12.50,
		 '2024-01-02', '2024-01-02 03:04:05', '12:34:56', 'a', 'x', 'x'),
		('bö', 'abcdefgh', NULL, X'00ff1020304050', '{"long": "value"}', 'POINT(10 20)',
		 127, -300, 42, 5, 9, 1, 0, 1999, 3.14,
		 '2023-05-06', '2023-05-06 07:08:09', '01:02:03', 'b', 'x,y', NULL)`)
	oldSchema, err := db.TableSchema("wide")
	if err != nil {
		t.Fatalf("schema: %v", err)
	}
	beforeRows := testQuery(t, db, `SELECT id, name, code, note, raw, doc, loc, si, mi, bi, ui, ubi, ti, flag, yr, decv, d, dt, tm, level, tags, gen, deflong FROM wide ORDER BY id`)
	beforeData := filepath.Join(dir, "wide.fdb")
	stBefore, err := os.Stat(beforeData)
	if err != nil {
		t.Fatalf("stat before: %v", err)
	}

	rep, err := db.OptimizeTableWidths("wide", OptimizeWidthOptions{})
	if err != nil {
		t.Fatalf("dry run: %v", err)
	}
	if rep.Table != "wide" || rep.Rows != 2 || !rep.Changed || rep.Applied {
		t.Fatalf("unexpected report header: %+v", rep)
	}
	if rep.OldRowWidth != oldSchema.RowWidth {
		t.Fatalf("old row width %d != schema %d", rep.OldRowWidth, oldSchema.RowWidth)
	}
	if rep.NewRowWidth != rep.OldRowWidth-rep.BytesSavedPerRow {
		t.Fatalf("new row width math: old=%d new=%d saved=%d", rep.OldRowWidth, rep.NewRowWidth, rep.BytesSavedPerRow)
	}
	if rep.DataBytesBefore != stBefore.Size() {
		t.Fatalf("data bytes before %d != stat %d", rep.DataBytesBefore, stBefore.Size())
	}

	docCanonical, cerr := canonicalJSONText(`{"long": "value"}`)
	if cerr != nil {
		t.Fatalf("canonical json: %v", cerr)
	}
	checks := map[string]struct {
		newType string
		oldWD   int
		newWD   int
		action  string
	}{
		"id":      {"BIGINT", 8, 8, "skip"},
		"name":    {"VARCHAR(5)", 200, 5, "shrink"},
		"code":    {"CHAR(8)", 100, 8, "shrink"},
		"note":    {"TEXT(5)", 65535, 5, "shrink"},
		"raw":     {"BLOB(7)", 65535, 7, "shrink"},
		"doc":     {fmt.Sprintf("JSON(%d)", len(docCanonical)), 65535, len(docCanonical), "shrink"},
		"loc":     {fmt.Sprintf("POINT(%d)", len("POINT(10 20)")), 64, len("POINT(10 20)"), "shrink"},
		"si":      {"TINYINT", 2, 1, "shrink"},
		"mi":      {"SMALLINT", 4, 2, "shrink"},
		"bi":      {"BIGINT", 8, 8, "keep"},
		"ui":      {"TINYINT", 4, 1, "shrink"},
		"ubi":     {"INT", 8, 4, "shrink"},
		"ti":      {"TINYINT", 1, 1, "keep"},
		"flag":    {"BOOL", 1, 1, "skip"},
		"yr":      {"YEAR", 2, 2, "skip"},
		"decv":    {"DECIMAL(10,2)", 8, 8, "skip"},
		"d":       {"DATE", 4, 4, "skip"},
		"dt":      {"DATETIME", 8, 8, "skip"},
		"tm":      {"TIME", 8, 8, "skip"},
		"level":   {"ENUM('a','b')", 1, 1, "skip"},
		"tags":    {"SET('x','y')", 3, 3, "skip"},
		"gen":     {"VARCHAR(100)", 100, 100, "skip"},
		"deflong": {"VARCHAR(8)", 50, 8, "shrink"},
	}
	for col, want := range checks {
		p := widthPlanFor(t, rep, col)
		if p.NewType != want.newType {
			t.Errorf("%s: new type %q want %q (old %q)", col, p.NewType, want.newType, p.OldType)
		}
		if p.OldWidth != want.oldWD || p.NewWidth != want.newWD {
			t.Errorf("%s: width %d->%d want %d->%d", col, p.OldWidth, p.NewWidth, want.oldWD, want.newWD)
		}
		if p.Action != want.action {
			t.Errorf("%s: action %q want %q (reason %q)", col, p.Action, want.action, p.Reason)
		}
		if want.action == "shrink" && p.BytesSavedPerRow != want.oldWD-want.newWD {
			t.Errorf("%s: saved %d want %d", col, p.BytesSavedPerRow, want.oldWD-want.newWD)
		}
		if want.action == "skip" && p.Reason == "" {
			t.Errorf("%s: skipped without a reason", col)
		}
	}
	if p := widthPlanFor(t, rep, "name"); p.ObservedMaxBytes != 5 {
		t.Errorf("name observed max bytes %d want 5", p.ObservedMaxBytes)
	}
	if p := widthPlanFor(t, rep, "si"); p.ObservedMin != "-120" || p.ObservedMax != "127" {
		t.Errorf("si observed range %q..%q", p.ObservedMin, p.ObservedMax)
	}
	// Dry run must not modify the schema or file.
	afterDry, err := db.TableSchema("wide")
	if err != nil || afterDry.RowWidth != oldSchema.RowWidth || afterDry.SchemaHash != oldSchema.SchemaHash {
		t.Fatalf("dry run changed schema: %+v err=%v", afterDry, err)
	}
	if st, err := os.Stat(beforeData); err != nil || st.Size() != stBefore.Size() {
		t.Fatalf("dry run changed data file size: %v err=%v", st, err)
	}

	rep2, err := db.OptimizeTableWidths("wide", OptimizeWidthOptions{Apply: true})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !rep2.Applied || !rep2.Changed || rep2.BytesSavedPerRow != rep.BytesSavedPerRow {
		t.Fatalf("unexpected apply report: %+v", rep2)
	}
	if rep2.DataBytesAfter <= 0 || rep2.DataBytesAfter >= rep2.DataBytesBefore {
		t.Fatalf("data file did not shrink: %d -> %d", rep2.DataBytesBefore, rep2.DataBytesAfter)
	}
	newSchema, err := db.TableSchema("wide")
	if err != nil {
		t.Fatalf("schema after apply: %v", err)
	}
	if newSchema.RowWidth != rep.NewRowWidth || newSchema.RowWidth != widthColumnWidths(newSchema) {
		t.Fatalf("row width %d want %d (sum %d)", newSchema.RowWidth, rep.NewRowWidth, widthColumnWidths(newSchema))
	}
	for i, c := range newSchema.Columns {
		want := rep.Columns[i].NewWidth
		if c.Width != want {
			t.Errorf("schema col %s width %d want %d", c.Name, c.Width, want)
		}
		if i == 0 && c.Offset != 1+newSchema.NullBitmapBytes {
			t.Errorf("first offset %d", c.Offset)
		}
	}
	if c := newSchema.ColumnByName("ui"); c == nil || !c.Unsigned || c.Type.Kind != TypeTinyInt {
		t.Fatalf("ui column lost UNSIGNED/TINYINT: %+v", c)
	}
	if c := newSchema.ColumnByName("ubi"); c == nil || !c.Unsigned || c.Type.Kind != TypeInt {
		t.Fatalf("ubi column lost UNSIGNED/INT: %+v", c)
	}
	if c := newSchema.ColumnByName("gen"); c == nil || c.GeneratedSQL == "" || c.Type.Length != 100 {
		t.Fatalf("generated column changed: %+v", c)
	}
	if c := newSchema.ColumnByName("deflong"); c == nil || !c.HasDefault || c.DefaultSQL == "" {
		t.Fatalf("default metadata lost: %+v", c)
	}
	// File size formula: slots 0..1 with new row width.
	stAfter, err := os.Stat(beforeData)
	if err != nil {
		t.Fatalf("stat after: %v", err)
	}
	wantSize := int64(HeaderSize) + int64(2*newSchema.RowWidth)
	if stAfter.Size() != wantSize {
		t.Fatalf("fdb size %d want %d", stAfter.Size(), wantSize)
	}
	// Rows must be unchanged after rebuild.
	afterRows := testQuery(t, db, `SELECT id, name, code, note, raw, doc, loc, si, mi, bi, ui, ubi, ti, flag, yr, decv, d, dt, tm, level, tags, gen, deflong FROM wide ORDER BY id`)
	if !reflect.DeepEqual(beforeRows.Rows, afterRows.Rows) {
		t.Fatalf("rows changed after optimize:\nbefore=%v\nafter=%v", beforeRows.Rows, afterRows.Rows)
	}
	// Reopen and confirm catalog + rows round-trip the explicit widths.
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	closed = true
	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	reopened, err := db2.TableSchema("wide")
	if err != nil {
		t.Fatalf("schema reopen: %v", err)
	}
	if reopened.RowWidth != newSchema.RowWidth {
		t.Fatalf("reopened row width %d want %d", reopened.RowWidth, newSchema.RowWidth)
	}
	for _, name := range []string{"name", "note", "raw", "doc", "loc", "deflong"} {
		c := reopened.ColumnByName(name)
		oldc := newSchema.ColumnByName(name)
		if c == nil || oldc == nil || c.Type.String() != oldc.Type.String() {
			t.Fatalf("reopened %s type %v want %v", name, c, oldc)
		}
	}
	rows2 := testQuery(t, db2, `SELECT id, name, code, note, raw, doc, loc, si, mi, bi, ui, ubi, ti, flag, yr, decv, d, dt, tm, level, tags, gen, deflong FROM wide ORDER BY id`)
	if !reflect.DeepEqual(beforeRows.Rows, rows2.Rows) {
		t.Fatalf("reopened rows differ")
	}
}

func TestOptimizeTableWidthsSlackDefaultsAllNullAndEmpty(t *testing.T) {
	db, _ := openTestDB(t)
	testExec(t, db, `CREATE TABLE slack_t (id INT PRIMARY KEY, name VARCHAR(50), note TEXT, n SMALLINT)`)
	testExec(t, db, `INSERT INTO slack_t VALUES (1, 'abc', 'hello world', 5), (2, 'abcde', NULL, 10)`)

	rep, err := db.OptimizeTableWidths("slack_t", OptimizeWidthOptions{Slack: 4})
	if err != nil {
		t.Fatalf("slack analysis: %v", err)
	}
	if p := widthPlanFor(t, rep, "name"); p.NewType != "VARCHAR(9)" || p.NewWidth != 9 {
		t.Fatalf("name slack plan: %+v", p)
	}
	if p := widthPlanFor(t, rep, "note"); p.NewType != "TEXT(15)" || p.NewWidth != 15 {
		t.Fatalf("note slack plan: %+v", p)
	}
	if p := widthPlanFor(t, rep, "n"); p.NewType != "TINYINT" || p.NewWidth != 1 {
		t.Fatalf("integer slack should not apply: %+v", p)
	}
	// Slack larger than the current width must never grow a column.
	repBig, err := db.OptimizeTableWidths("slack_t", OptimizeWidthOptions{Slack: 100})
	if err != nil {
		t.Fatalf("big slack: %v", err)
	}
	if p := widthPlanFor(t, repBig, "name"); p.Action != "keep" || p.NewWidth != 50 {
		t.Fatalf("big slack grew name: %+v", p)
	}
	if p := widthPlanFor(t, repBig, "note"); p.NewType != "TEXT(111)" || p.NewWidth != 111 {
		t.Fatalf("big slack note: %+v", p)
	}
	if _, err := db.OptimizeTableWidths("slack_t", OptimizeWidthOptions{Slack: -1}); err == nil {
		t.Fatal("expected negative slack error")
	}

	testExec(t, db, `CREATE TABLE def_t (
		id INT PRIMARY KEY,
		d VARCHAR(40) DEFAULT 'fallback',
		n INT DEFAULT 1000,
		un INT UNSIGNED DEFAULT 40000,
		allnull VARCHAR(30),
		nullint INT,
		badd VARCHAR(20) DEFAULT (nosuchfn())
	)`)
	testExec(t, db, `INSERT INTO def_t (id, d, n, un, allnull, nullint, badd) VALUES (1, 'x', 1, 1, NULL, NULL, 'ok'), (2, NULL, NULL, NULL, NULL, NULL, 'oknow')`)
	repDef, err := db.OptimizeTableWidths("def_t", OptimizeWidthOptions{})
	if err != nil {
		t.Fatalf("defaults analysis: %v", err)
	}
	if p := widthPlanFor(t, repDef, "d"); p.NewType != "VARCHAR(8)" || p.Action != "shrink" {
		t.Fatalf("default string floor: %+v", p)
	}
	if p := widthPlanFor(t, repDef, "n"); p.NewType != "SMALLINT" || p.Action != "shrink" {
		t.Fatalf("default integer floor: %+v", p)
	}
	if p := widthPlanFor(t, repDef, "un"); p.NewType != "SMALLINT" || p.Action != "shrink" {
		t.Fatalf("unsigned default floor: %+v", p)
	}
	if p := widthPlanFor(t, repDef, "allnull"); p.NewType != "VARCHAR(1)" || p.Action != "shrink" {
		t.Fatalf("all-null varchar: %+v", p)
	}
	if p := widthPlanFor(t, repDef, "nullint"); p.NewType != "TINYINT" || p.Action != "shrink" {
		t.Fatalf("all-null integer: %+v", p)
	}
	if p := widthPlanFor(t, repDef, "badd"); p.Action != "skip" || !strings.Contains(p.Reason, "default") {
		t.Fatalf("bad default should skip: %+v", p)
	}

	testExec(t, db, `CREATE TABLE empty_t (id INT PRIMARY KEY, name VARCHAR(50), bio TEXT)`)
	repEmpty, err := db.OptimizeTableWidths("empty_t", OptimizeWidthOptions{Apply: true})
	if err != nil {
		t.Fatalf("empty analysis: %v", err)
	}
	if repEmpty.Changed || repEmpty.Applied || repEmpty.Rows != 0 {
		t.Fatalf("empty table should be unchanged: %+v", repEmpty)
	}
	for _, p := range repEmpty.Columns {
		if p.Action != "skip" || !strings.Contains(p.Reason, "no live rows") {
			t.Fatalf("empty plan column %s: %+v", p.Column, p)
		}
	}
}

func TestOptimizeTableWidthsSkipsAndOtherTablesUntouched(t *testing.T) {
	db, _ := openTestDB(t)
	testExec(t, db, `CREATE TABLE other_t (id INT PRIMARY KEY, name VARCHAR(90), note TEXT)`)
	testExec(t, db, `INSERT INTO other_t VALUES (1, 'abc', 'hello')`)

	testExec(t, db, `CREATE TABLE skip_t (
		id INT PRIMARY KEY AUTO_INCREMENT,
		upd VARCHAR(30) DEFAULT 'x' ON UPDATE 'zz',
		gen VARCHAR(40) GENERATED ALWAYS AS (upd) STORED,
		flag BOOL,
		e ENUM('one','two')
	)`)
	testExec(t, db, `INSERT INTO skip_t (id, upd) VALUES (1, 'a'), (2, 'bb')`)
	skipBefore, err := db.TableSchema("skip_t")
	if err != nil {
		t.Fatalf("schema skip_t: %v", err)
	}
	rep, err := db.OptimizeTableWidths("skip_t", OptimizeWidthOptions{Apply: true})
	if err != nil {
		t.Fatalf("skip analysis: %v", err)
	}
	if rep.Changed || rep.Applied {
		t.Fatalf("skip table should not change: %+v", rep)
	}
	for _, col := range []string{"id", "upd", "gen", "flag", "e"} {
		p := widthPlanFor(t, rep, col)
		if p.Action != "skip" || p.Reason == "" {
			t.Fatalf("column %s should skip with reason: %+v", col, p)
		}
	}

	// Optimizing other_t applies only to other_t and leaves skip_t untouched.
	otherRep, err := db.OptimizeTableWidths("other_t", OptimizeWidthOptions{Apply: true})
	if err != nil {
		t.Fatalf("optimize other: %v", err)
	}
	if !otherRep.Applied {
		t.Fatalf("other_t should apply: %+v", otherRep)
	}
	skipAfter, err := db.TableSchema("skip_t")
	if err != nil || skipAfter.SchemaHash != skipBefore.SchemaHash {
		t.Fatalf("skip_t changed: %+v err=%v", skipAfter, err)
	}
}

func TestOptimizeTableWidthsBinaryIndexesAndReopen(t *testing.T) {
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
	testExec(t, db, `CREATE TABLE idx_t (
		id INT PRIMARY KEY,
		email VARCHAR(120) NOT NULL UNIQUE,
		name VARCHAR(80),
		bin VARBINARY(32)
	)`)
	testExec(t, db, `INSERT INTO idx_t VALUES
		(1, 'a@x', 'alice', X'0102030000'),
		(2, 'longer@example.com', 'bob', X'7f')`)
	testExec(t, db, `CREATE INDEX idx_name ON idx_t (name)`)
	// Force the persisted secondary B-tree sidecar to be written.
	rs := testQuery(t, db, `SELECT id FROM idx_t WHERE name = 'bob'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("pre-optimize secondary query: %v", rs.Rows)
	}
	btreesBefore, _ := filepath.Glob(filepath.Join(dir, "idx_t.*.btree"))
	if len(btreesBefore) == 0 {
		t.Fatal("expected persisted secondary btree before optimize")
	}

	rep, err := db.OptimizeTableWidths("idx_t", OptimizeWidthOptions{Apply: true})
	if err != nil {
		t.Fatalf("optimize idx_t: %v", err)
	}
	if !rep.Applied {
		t.Fatalf("expected applied report: %+v", rep)
	}
	if p := widthPlanFor(t, rep, "bin"); p.NewType != "VARBINARY(3)" || p.Action != "shrink" {
		t.Fatalf("binary plan: %+v", p)
	}
	if p := widthPlanFor(t, rep, "email"); p.NewType != "VARCHAR(18)" || p.Action != "shrink" {
		t.Fatalf("email plan: %+v", p)
	}
	if p := widthPlanFor(t, rep, "name"); p.NewType != "VARCHAR(5)" || p.Action != "shrink" {
		t.Fatalf("name plan: %+v", p)
	}
	btreesAfter, _ := filepath.Glob(filepath.Join(dir, "idx_t.*.btree"))
	for _, path := range btreesAfter {
		if strings.Contains(path, ".name.btree") || strings.Contains(path, ".email.btree") {
			t.Fatalf("stale secondary btree survived rebuild: %s", path)
		}
	}

	// Secondary index query after rebuild must return the right rows (and work
	// after reopening, where the persisted B-tree is revalidated/loaded).
	rs = testQuery(t, db, `SELECT id FROM idx_t WHERE name = 'bob'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("post-optimize secondary query: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM idx_t WHERE name >= 'a' ORDER BY name`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[1][0]) != 2 {
		t.Fatalf("post-optimize secondary range: %v", rs.Rows)
	}
	// Unique constraint still enforced after rebuild.
	if _, err := db.Exec(`INSERT INTO idx_t VALUES (3, 'a@x', 'carol', X'aa')`); err == nil {
		t.Fatal("expected duplicate email error after optimize")
	}
	// Binary values: trailing padding zeroes are trimmed from the used length;
	// first row keeps its 3 data bytes in the narrower slot.
	binRow := testQuery(t, db, `SELECT bin FROM idx_t WHERE id = 1`)
	if len(binRow.Rows) != 1 {
		t.Fatalf("binary row count: %v", binRow.Rows)
	}
	b, ok := binRow.Rows[0][0].([]byte)
	if !ok || len(b) != 3 || b[0] != 1 || b[1] != 2 || b[2] != 3 {
		t.Fatalf("binary value after shrink = %T %v", binRow.Rows[0][0], binRow.Rows[0][0])
	}

	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	closed = true
	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	rs = testQuery(t, db2, `SELECT id FROM idx_t WHERE name = 'bob'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("reopen secondary query: %v", rs.Rows)
	}
	schema, err := db2.TableSchema("idx_t")
	if err != nil {
		t.Fatalf("schema: %v", err)
	}
	if c := schema.ColumnByName("bin"); c == nil || c.Type.String() != "VARBINARY(3)" {
		t.Fatalf("reopened bin column: %+v", c)
	}
}

func TestOptimizeTableWidthsPreservesFKChecksAndMetadataAndOverflow(t *testing.T) {
	db, _ := openTestDB(t)
	testExec(t, db, `CREATE TABLE fk_parent (
		id INT PRIMARY KEY,
		code VARCHAR(40) NOT NULL UNIQUE,
		note TEXT,
		CHECK (id > 0)
	) COMMENT='parent table'`)
	testExec(t, db, `INSERT INTO fk_parent (id, code, note) VALUES (1, 'abc', 'hello'), (2, 'de', 'world!')`)
	testExec(t, db, `CREATE TABLE fk_child (
		id INT PRIMARY KEY,
		pcode VARCHAR(40),
		CONSTRAINT fk_child_parent FOREIGN KEY (pcode) REFERENCES fk_parent(code)
	)`)
	testExec(t, db, `INSERT INTO fk_child VALUES (1, 'abc')`)

	rep, err := db.OptimizeTableWidths("fk_parent", OptimizeWidthOptions{Apply: true})
	if err != nil {
		t.Fatalf("optimize parent: %v", err)
	}
	if !rep.Applied {
		t.Fatalf("expected applied: %+v", rep)
	}
	if p := widthPlanFor(t, rep, "code"); p.NewType != "VARCHAR(3)" {
		t.Fatalf("code plan: %+v", p)
	}
	if p := widthPlanFor(t, rep, "note"); p.NewType != "TEXT(6)" {
		t.Fatalf("note plan: %+v", p)
	}
	schema, err := db.TableSchema("fk_parent")
	if err != nil {
		t.Fatalf("schema: %v", err)
	}
	if schema.Comment != "parent table" {
		t.Fatalf("comment lost: %q", schema.Comment)
	}
	if len(schema.CheckSQL) != 1 || len(schema.ForeignKeys) != 0 {
		t.Fatalf("check metadata lost: checks=%v", schema.CheckSQL)
	}
	if c := schema.ColumnByName("code"); c == nil || !c.Unique || c.Nullable {
		t.Fatalf("code unique/nullable metadata lost: %+v", c)
	}
	childSchema, err := db.TableSchema("fk_child")
	if err != nil || len(childSchema.ForeignKeys) != 1 || childSchema.ForeignKeys[0].RefTable != "fk_parent" {
		t.Fatalf("child FK metadata lost: %+v err=%v", childSchema, err)
	}
	rs := testQuery(t, db, `SELECT p.id, c.id FROM fk_parent p JOIN fk_child c ON p.code = c.pcode`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 1 || asI64(t, rs.Rows[0][1]) != 1 {
		t.Fatalf("FK join after optimize: %v", rs.Rows)
	}

	// Exact-fit shrink means longer future values are rejected in strict mode.
	if _, err := db.Exec(`INSERT INTO fk_parent (id, code, note) VALUES (3, 'toolong', 'x')`); err == nil {
		t.Fatal("expected over-width insert to fail after exact-fit shrink")
	}
	testExec(t, db, `INSERT INTO fk_parent (id, code, note) VALUES (3, 'xyz', 'abc')`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM fk_parent`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 3 {
		t.Fatalf("count after fitting insert: %v", rs.Rows)
	}

	// Table with no shrinkable columns reports changed=false.
	testExec(t, db, `CREATE TABLE fixed_t (id INT PRIMARY KEY AUTO_INCREMENT, d DATE, b BOOL)`)
	testExec(t, db, `INSERT INTO fixed_t VALUES (1, '2024-01-01', 1)`)
	repFixed, err := db.OptimizeTableWidths("fixed_t", OptimizeWidthOptions{Apply: true})
	if err != nil {
		t.Fatalf("fixed analysis: %v", err)
	}
	if repFixed.Changed || repFixed.Applied {
		t.Fatalf("fixed_t should not change: %+v", repFixed)
	}
}
