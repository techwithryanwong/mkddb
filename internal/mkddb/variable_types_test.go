package mkddb

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func diagCode(err error) int {
	var me *mysqlDiagnosticError
	if errors.As(err, &me) {
		return me.code
	}
	return 0
}

func valueTextForTest(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprintf("%v", v)
	}
}

func colOffByName(t *testing.T, s *Schema, name string) int {
	t.Helper()
	c := s.ColumnByName(name)
	if c == nil {
		t.Fatalf("missing column %s", name)
	}
	return c.Offset
}

func TestFixedWidthVariableTypeParsing(t *testing.T) {
	cases := []struct {
		src   string
		want  string
		width int
	}{
		{"TINYTEXT", "TINYTEXT", 255},
		{"TEXT", "TEXT", 65535},
		{"MEDIUMTEXT", "MEDIUMTEXT", 65535},
		{"LONGTEXT", "LONGTEXT", 65535},
		{"TINYTEXT(32)", "TINYTEXT(32)", 32},
		{"TEXT(128)", "TEXT(128)", 128},
		{"MEDIUMTEXT(4096)", "MEDIUMTEXT(4096)", 4096},
		{"LONGTEXT(200000)", "LONGTEXT(200000)", 200000},
		{"TINYBLOB", "TINYBLOB", 255},
		{"BLOB", "BLOB", 65535},
		{"BLOB(64)", "BLOB(64)", 64},
		{"LONGBLOB(999)", "LONGBLOB(999)", 999},
		{"JSON", "JSON", 65535},
		{"JSON(256)", "JSON(256)", 256},
		{"GEOMETRY", "GEOMETRY", 65535},
		{"GEOMETRY(96)", "GEOMETRY(96)", 96},
		{"POINT", "POINT", 65535},
		{"POINT(64)", "POINT(64)", 64},
		{"ENUM('a','bbb')", "ENUM('a','bbb')", 3},
		{"SET('x','yy')", "SET('x','yy')", 4},
		{"ENUM('it''s','c,d')", "ENUM('it''s','c,d')", 4},
		{"ENUM('')", "ENUM('')", 1},
	}
	for _, tc := range cases {
		ct, err := ParseTypeString(tc.src)
		if err != nil {
			t.Fatalf("parse %q: %v", tc.src, err)
		}
		if got := ct.String(); got != tc.want {
			t.Fatalf("parse %q => %q want %q", tc.src, got, tc.want)
		}
		if ct.Width() != tc.width {
			t.Fatalf("type %s width=%d want %d", tc.src, ct.Width(), tc.width)
		}
		if ct.Width() <= 0 {
			t.Fatalf("type %s has non-positive fixed width", tc.src)
		}
		blob, err := ct.MarshalJSON()
		if err != nil {
			t.Fatal(err)
		}
		var back ColumnType
		if err := back.UnmarshalJSON(blob); err != nil {
			t.Fatalf("unmarshal %s: %v", tc.src, err)
		}
		if back.String() != ct.String() || back.Width() != ct.Width() || !reflect.DeepEqual(back.Values, ct.Values) {
			t.Fatalf("round trip %s => %s width=%d values=%v", tc.src, back.String(), back.Width(), back.Values)
		}
	}
	ct, err := ParseTypeString("ENUM('it''s','c,d')")
	if err != nil {
		t.Fatal(err)
	}
	if len(ct.Values) != 2 || ct.Values[0] != "it's" || ct.Values[1] != "c,d" {
		t.Fatalf("enum values=%#v", ct.Values)
	}
	for _, bad := range []string{"TEXT(0)", "JSON(0)", "GEOMETRY(0)", "BLOB(16777217)", "TEXT('x')"} {
		if _, err := ParseTypeString(bad); err == nil {
			t.Fatalf("expected invalid fixed width rejection for %s", bad)
		}
	}
	lm, err := ParseTypeString("LONG VARCHAR")
	if err != nil || lm.Kind != TypeText || lm.Width() != defaultTextBlobWidth("MEDIUMTEXT") {
		t.Fatalf("LONG VARCHAR => %+v width=%d err=%v", lm, lm.Width(), err)
	}
	vm, err := ParseTypeString("VARCHAR(MAX)")
	if err != nil || vm.Kind != TypeText || vm.Width() != defaultTextBlobWidth("LONGTEXT") {
		t.Fatalf("VARCHAR(MAX) => %+v width=%d err=%v", vm, vm.Width(), err)
	}
}

func TestFixedWidthProofForTextFamily(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	closeDB := func() {
		if err := db.Close(); err != nil {
			t.Fatalf("close db: %v", err)
		}
	}

	testExec(t, db, `CREATE TABLE fixed_proof (
		id INT PRIMARY KEY,
		tt TINYTEXT(32),
		tx TEXT(64),
		lg LONGTEXT(128),
		tb TINYBLOB(24),
		bl BLOB(48),
		js JSON(96),
		en ENUM('a','medium','large'),
		st SET('x','y','z'),
		geo POINT(64),
		geo2 GEOMETRY(80)
	)`)
	tbl := db.tables["fixed_proof"]
	if tbl == nil {
		t.Fatal("fixed_proof table not open")
	}
	wantWidths := map[string]int{
		"id": 4, "tt": 32, "tx": 64, "lg": 128, "tb": 24, "bl": 48,
		"js": 96, "en": 6, "st": 5, "geo": 64, "geo2": 80,
	}
	sumWidths := 0
	for _, c := range tbl.Schema.Columns {
		if c.Width != wantWidths[c.Name] {
			t.Fatalf("column %s width=%d want fixed width %d", c.Name, c.Width, wantWidths[c.Name])
		}
		if c.Width <= 0 {
			t.Fatalf("column %s has non-positive width", c.Name)
		}
		sumWidths += c.Width
	}
	nullBytes := (len(tbl.Schema.Columns) + 7) / 8
	wantRowWidth := 1 + nullBytes + sumWidths
	if tbl.Schema.RowWidth != wantRowWidth {
		t.Fatalf("row_width=%d want exact fixed formula %d", tbl.Schema.RowWidth, wantRowWidth)
	}
	if tbl.Schema.RowWidth != 554 {
		t.Fatalf("fixed_proof row_width=%d want 554", tbl.Schema.RowWidth)
	}
	t.Logf("fixed_proof fixed row_width=%d (status 1 + null bitmap %d + sum widths %d)", wantRowWidth, nullBytes, sumWidths)

	maxTT := strings.Repeat("t", 32)
	maxBlob := []byte{1, 0, 2, 0, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}
	testExec(t, db, `INSERT INTO fixed_proof VALUES (1, ?, ?, ?, ?, ?, '{"b":2,"a":1}', 'medium', 'z,x', 'POINT(1 2)', 'LINESTRING(0 0, 1 1)')`,
		maxTT, strings.Repeat("x", 60), strings.Repeat("l", 120), []byte{0, 1, 2, 3, 4, 5, 6, 7}, maxBlob)
	testExec(t, db, `INSERT INTO fixed_proof VALUES (2, 'short', 'small', 'tiny', X'00', X'00', '{"k":1}', 'a', 'y', 'POINT(3 4)', 'POINT(5 6)')`)

	// EncodeRow must return exactly RowWidth bytes with inline payload bytes.
	vals := map[string]any{
		"id": int64(3), "tt": "direct", "tx": "slice", "lg": "value", "tb": []byte{9, 8}, "bl": []byte{7, 6},
		"js": `{"z": 1}`, "en": "large", "st": "x,z", "geo": "POINT(7 8)", "geo2": "POINT(9 10)",
	}
	rawRow, err := EncodeRow(tbl.Schema, vals, StatusLive)
	if err != nil {
		t.Fatal(err)
	}
	if len(rawRow) != tbl.Schema.RowWidth {
		t.Fatalf("EncodeRow len=%d want fixed row_width %d", len(rawRow), tbl.Schema.RowWidth)
	}
	decoded, err := DecodeRow(tbl.Schema, rawRow)
	if err != nil {
		t.Fatal(err)
	}
	if decoded["tt"] != "direct" || decoded["js"] != `{"z": 1}` || decoded["en"] != "large" || decoded["st"] != "x,z" {
		t.Fatalf("DecodeRow inline mismatch: %#v", decoded)
	}

	closeDB()
	fdbPath := filepath.Join(dir, "fixed_proof.fdb")
	st, err := os.Stat(fdbPath)
	if err != nil {
		t.Fatal(err)
	}
	wantFileSize := int64(HeaderSize + 2*tbl.Schema.RowWidth)
	if st.Size() != wantFileSize {
		t.Fatalf("fixed_proof.fdb size=%d want %d (4096 + 2*%d)", st.Size(), wantFileSize, tbl.Schema.RowWidth)
	}
	t.Logf("fixed_proof.fdb size=%d = 4096 + 2 * row_width(%d)", st.Size(), tbl.Schema.RowWidth)
	ovfFiles, _ := filepath.Glob(filepath.Join(dir, "*.ovf"))
	if len(ovfFiles) != 0 {
		t.Fatalf("unexpected overflow sidecar files: %v", ovfFiles)
	}
	for _, name := range []string{"fixed_proof.ovf", "fixed_proof.overflow"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
			t.Fatalf("unexpected sidecar %s exists", name)
		}
	}

	// Inspect raw .fdb bytes: payloads must be inline at precomputed offsets.
	fileBytes, err := os.ReadFile(fdbPath)
	if err != nil {
		t.Fatal(err)
	}
	slot0 := fileBytes[HeaderSize : HeaderSize+tbl.Schema.RowWidth]
	if slot0[0] != StatusLive {
		t.Fatalf("slot0 status=%d", slot0[0])
	}
	colOff := func(name string) (int, int) {
		c := tbl.Schema.ColumnByName(name)
		if c == nil {
			t.Fatalf("missing column %s", name)
		}
		return c.Offset, c.Width
	}
	off, w := colOff("tt")
	if got := string(slot0[off : off+w]); got != maxTT {
		t.Fatalf("raw tt slot=%q want exact %q", got, maxTT)
	}
	off, w = colOff("tx")
	if !bytes.Equal(slot0[off:off+w], append([]byte(strings.Repeat("x", 60)), make([]byte, 4)...)) {
		t.Fatalf("raw tx slot not inline zero-padded: %q", slot0[off:off+w])
	}
	off, w = colOff("bl")
	if !bytes.Equal(slot0[off:off+len(maxBlob)], maxBlob) {
		t.Fatalf("raw blob slot mismatch: %x", slot0[off:off+len(maxBlob)])
	}
	for _, z := range slot0[off+len(maxBlob) : off+w] {
		if z != 0 {
			t.Fatalf("blob padding nonzero: %x", slot0[off:off+w])
		}
	}
	off, w = colOff("en")
	if !bytes.Equal(slot0[off:off+w], []byte("medium")) {
		t.Fatalf("raw enum slot=%q want %q", slot0[off:off+w], "medium")
	}
	off, w = colOff("st")
	if !bytes.Equal(slot0[off:off+3], []byte("x,z")) || slot0[off+3] != 0 || slot0[off+4] != 0 {
		t.Fatalf("raw set slot=%q", slot0[off:off+w])
	}
	t.Logf("raw slot inline proof: tt@%d len=%d bl@%d len=%d en@%d len=%d", colOffByName(t, tbl.Schema, "tt"), 32, colOffByName(t, tbl.Schema, "bl"), 48, colOffByName(t, tbl.Schema, "en"), 6)

	// Reopen and verify persisted values and fixed layout.
	db, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	rs := testQuery(t, db, `SELECT tt, tx, lg, tb, bl, js, en, st, geo, geo2 FROM fixed_proof WHERE id = 1`)
	if got := valueTextForTest(cell(t, rs, 0, 0)); got != maxTT {
		t.Fatalf("reopen tt=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 1)); got != strings.Repeat("x", 60) {
		t.Fatalf("reopen tx=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 2)); got != strings.Repeat("l", 120) {
		t.Fatalf("reopen lg len=%d", len(got))
	}
	if got := valueTextForTest(cell(t, rs, 0, 3)); got != string([]byte{0, 1, 2, 3, 4, 5, 6, 7}) {
		t.Fatalf("reopen tb=%x", got)
	}
	blobGot, ok := cell(t, rs, 0, 4).([]byte)
	if !ok || !reflect.DeepEqual(blobGot, maxBlob) {
		t.Fatalf("reopen blob mismatch %#v", cell(t, rs, 0, 4))
	}
	if got := valueTextForTest(cell(t, rs, 0, 5)); got != `{"a": 1, "b": 2}` {
		t.Fatalf("reopen json=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 6)); got != "medium" {
		t.Fatalf("reopen enum=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 7)); got != "x,z" {
		t.Fatalf("reopen set=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 8)); got != "POINT(1 2)" {
		t.Fatalf("reopen geo=%q", got)
	}

	// Oversized value is rejected with 1406 and cannot grow the file or spill.
	if _, err := db.Exec(`INSERT INTO fixed_proof (id, tt) VALUES (3, ?)`, strings.Repeat("z", 33)); diagCode(err) != 1406 {
		t.Fatalf("oversized fixed TEXT(32) code=%d err=%v", diagCode(err), err)
	}
	if _, err := db.Exec(`INSERT INTO fixed_proof (id, js) VALUES (3, ?)`, `{"long_key": "`+strings.Repeat("j", 100)+`"}`); diagCode(err) != 1406 {
		t.Fatalf("oversized fixed JSON(96) code=%d err=%v", diagCode(err), err)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM fixed_proof`)
	if asI64(t, cell(t, rs, 0, 0)) != 2 {
		t.Fatalf("count changed after rejected oversize: %v", rs.Rows)
	}
	closeDB()
	st, err = os.Stat(fdbPath)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() != wantFileSize {
		t.Fatalf("file size after rejected oversize=%d want unchanged %d", st.Size(), wantFileSize)
	}
	if files, _ := filepath.Glob(filepath.Join(dir, "*.ovf")); len(files) != 0 {
		t.Fatalf("unexpected overflow sidecar after oversize rejection: %v", files)
	}

	// Default (bare TEXT) also resolves to a concrete fixed width: 65535 bytes.
	db, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	testExec(t, db, `CREATE TABLE wide_default (id INT PRIMARY KEY, tx TEXT)`)
	testExec(t, db, `INSERT INTO wide_default VALUES (1, 'short value')`)
	wDef := db.tables["wide_default"].Schema
	if wDef.Columns[1].Width != 65535 {
		t.Fatalf("default TEXT width=%d want 65535", wDef.Columns[1].Width)
	}
	wantWideRow := 1 + 1 + 4 + 65535
	if wDef.RowWidth != wantWideRow {
		t.Fatalf("wide_default row_width=%d want %d", wDef.RowWidth, wantWideRow)
	}
	testExec(t, db, `UPDATE wide_default SET tx = 'changed' WHERE id = 1`)
	closeDB()
	wideSt, err := os.Stat(filepath.Join(dir, "wide_default.fdb"))
	if err != nil {
		t.Fatal(err)
	}
	if wideSt.Size() != int64(HeaderSize+wantWideRow) {
		t.Fatalf("wide_default.fdb size=%d want %d", wideSt.Size(), HeaderSize+wantWideRow)
	}
	if files, _ := filepath.Glob(filepath.Join(dir, "*.ovf")); len(files) != 0 {
		t.Fatalf("unexpected sidecar after default-width table: %v", files)
	}
}

func TestVariableTypeValidationSemantics(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE val (
		id INT PRIMARY KEY,
		tt TINYTEXT(255),
		tb TINYBLOB(255),
		js JSON(64),
		en ENUM('small','medium','large'),
		st SET('a','b','c'),
		pt POINT(64),
		geo GEOMETRY(128)
	)`)

	if _, err := db.Exec(`INSERT INTO val (id, tt) VALUES (1, ?)`, strings.Repeat("x", 300)); diagCode(err) != 1406 {
		t.Fatalf("TINYTEXT overflow code=%d err=%v", diagCode(err), err)
	}
	if _, err := db.Exec(`INSERT INTO val (id, tb) VALUES (1, ?)`, make([]byte, 300)); diagCode(err) != 1406 {
		t.Fatalf("TINYBLOB overflow code=%d err=%v", diagCode(err), err)
	}
	if _, err := db.Exec(`INSERT INTO val (id, js) VALUES (1, 'not json')`); diagCode(err) != 3140 {
		t.Fatalf("invalid JSON code=%d err=%v", diagCode(err), err)
	}
	if _, err := db.Exec(`INSERT INTO val (id, js) VALUES (1, ?)`, `{"key":"`+strings.Repeat("y", 100)+`"}`); diagCode(err) != 1406 {
		t.Fatalf("oversized JSON code=%d err=%v", diagCode(err), err)
	}
	if _, err := db.Exec(`INSERT INTO val (id, en) VALUES (1, 'huge')`); diagCode(err) != 1265 {
		t.Fatalf("invalid ENUM code=%d err=%v", diagCode(err), err)
	}
	if _, err := db.Exec(`INSERT INTO val (id, en) VALUES (1, 9)`); diagCode(err) != 1265 {
		t.Fatalf("out-of-range ENUM index code=%d err=%v", diagCode(err), err)
	}
	if _, err := db.Exec(`INSERT INTO val (id, st) VALUES (1, 'a,z')`); diagCode(err) != 1265 {
		t.Fatalf("invalid SET code=%d err=%v", diagCode(err), err)
	}
	if _, err := db.Exec(`INSERT INTO val (id, pt) VALUES (1, 'not a geometry')`); diagCode(err) != 1416 {
		t.Fatalf("invalid geometry code=%d err=%v", diagCode(err), err)
	}
	if _, err := db.Exec(`INSERT INTO val (id, pt) VALUES (1, 'LINESTRING(0 0, 1 1)')`); diagCode(err) != 1416 {
		t.Fatalf("geometry subtype mismatch code=%d err=%v", diagCode(err), err)
	}
	if _, err := db.Exec(`INSERT INTO val (id, geo) VALUES (1, ?)`, "POINT("+strings.Repeat("1 ", 80)+"1)"); diagCode(err) != 1406 {
		t.Fatalf("oversized geometry code=%d err=%v", diagCode(err), err)
	}

	testExec(t, db, `INSERT INTO val VALUES (1, 'ok', 'blob', '{"z": 1, "a": [true, null]}', 'Large', 'b,a', 'POINT(5 6)', 'LINESTRING(0 0, 1 1)')`)
	rs := testQuery(t, db, `SELECT en, st, js, ST_AsText(pt), ST_X(pt), ST_Y(pt), ST_GeometryType(geo) FROM val WHERE id = 1`)
	if got := valueTextForTest(cell(t, rs, 0, 0)); got != "large" {
		t.Fatalf("enum canonical=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 1)); got != "a,b" {
		t.Fatalf("set canonical=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 2)); got != `{"a": [true, null], "z": 1}` {
		t.Fatalf("json canonical=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 3)); got != "POINT(5 6)" {
		t.Fatalf("ST_AsText=%q", got)
	}
	if f, ok := cell(t, rs, 0, 4).(float64); !ok || f != 5 {
		t.Fatalf("ST_X=%v", cell(t, rs, 0, 4))
	}
	if got := valueTextForTest(cell(t, rs, 0, 6)); got != "ST_LineString" {
		t.Fatalf("ST_GeometryType=%q", got)
	}

	testExec(t, db, `SET sql_mode = ''`)
	testExec(t, db, `INSERT INTO val (id, tt, tb, en, st) VALUES (2, ?, ?, 'bogus', 'a,nope')`, strings.Repeat("y", 300), []byte(strings.Repeat("b", 300)))
	rs = testQuery(t, db, `SELECT LENGTH(tt), LENGTH(tb), en, st FROM val WHERE id = 2`)
	if n := asI64(t, cell(t, rs, 0, 0)); n != 255 {
		t.Fatalf("non-strict tinytext length=%d", n)
	}
	if n := asI64(t, cell(t, rs, 0, 1)); n != 255 {
		t.Fatalf("non-strict tinyblob length=%d", n)
	}
	if got := valueTextForTest(cell(t, rs, 0, 2)); got != "" {
		t.Fatalf("non-strict enum=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 3)); got != "" {
		t.Fatalf("non-strict set=%q", got)
	}
}

func TestVariableTypeDDLAlterIndexAndTableMetadata(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	testExec(t, db, `CREATE TABLE ddl (
		id INT PRIMARY KEY,
		code VARCHAR(64),
		note TEXT(128),
		status ENUM('new','done') DEFAULT 'new',
		tags SET('x','y') DEFAULT '',
		doc JSON(128),
		loc POINT(64)
	)`)
	testExec(t, db, `INSERT INTO ddl (id, code, note, status, tags, doc, loc) VALUES
		(1, 'alpha', 'short', 'new', 'x', '{"a": 1}', ST_GeomFromText('POINT(1 1)')),
		(2, 'beta', ?, 'done', 'x,y', '{"b": 2}', ST_GeomFromText('POINT(2 2)'))`, strings.Repeat("n", 100))

	testExec(t, db, `ALTER TABLE ddl MODIFY COLUMN code TEXT(80)`)
	testExec(t, db, `ALTER TABLE ddl ADD COLUMN extra LONGTEXT(4096)`)
	testExec(t, db, `UPDATE ddl SET extra = ? WHERE id = 1`, strings.Repeat("e", 3000))
	rs := testQuery(t, db, `SELECT code, note, extra FROM ddl WHERE id = 1`)
	if got := valueTextForTest(cell(t, rs, 0, 0)); got != "alpha" {
		t.Fatalf("post-alter code=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 1)); got != "short" {
		t.Fatalf("post-alter note=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 2)); got != strings.Repeat("e", 3000) {
		t.Fatalf("post-alter extra len=%d", len(got))
	}

	cur := db.tables["ddl"].Schema
	wantW := map[string]int{"id": 4, "code": 80, "note": 128, "status": 4, "tags": 3, "doc": 128, "loc": 64, "extra": 4096}
	sum := 0
	for _, c := range cur.Columns {
		if c.Width != wantW[c.Name] {
			t.Fatalf("post-alter column %s width=%d want %d", c.Name, c.Width, wantW[c.Name])
		}
		sum += c.Width
	}
	wantRowWidth := 1 + (len(cur.Columns)+7)/8 + sum
	if cur.RowWidth != wantRowWidth {
		t.Fatalf("post-alter row_width=%d want %d", cur.RowWidth, wantRowWidth)
	}

	createRS := testQuery(t, db, `SHOW CREATE TABLE ddl`)
	createSQL := strings.ToLower(valueTextForTest(cell(t, createRS, 0, 1)))
	for _, want := range []string{"text(80)", "text(128)", "longtext(4096)", "enum('new','done')", "set('x','y')", "json(128)", "point(64)"} {
		if !strings.Contains(createSQL, want) {
			t.Fatalf("SHOW CREATE missing %q:\n%s", want, createSQL)
		}
	}
	colsRS := testQuery(t, db, `SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'ddl' ORDER BY ORDINAL_POSITION`)
	if len(colsRS.Rows) != 8 {
		t.Fatalf("columns rows=%d", len(colsRS.Rows))
	}
	dataTypes := map[string]string{}
	colTypes := map[string]string{}
	for _, row := range colsRS.Rows {
		dataTypes[valueTextForTest(row[0])] = valueTextForTest(row[1])
		colTypes[valueTextForTest(row[0])] = valueTextForTest(row[2])
	}
	if dataTypes["note"] != "text" || dataTypes["extra"] != "longtext" || dataTypes["doc"] != "json" ||
		dataTypes["status"] != "enum" || dataTypes["loc"] != "point" {
		t.Fatalf("information_schema data types=%v", dataTypes)
	}
	if colTypes["note"] != "text(128)" || colTypes["code"] != "text(80)" || colTypes["extra"] != "longtext(4096)" ||
		colTypes["doc"] != "json(128)" || colTypes["loc"] != "point(64)" || colTypes["status"] != "enum('new','done')" {
		t.Fatalf("information_schema column types=%v", colTypes)
	}

	testExec(t, db, `CREATE INDEX idx_note ON ddl (note)`)
	longNote := strings.Repeat("q", 64)
	testExec(t, db, `UPDATE ddl SET note = ? WHERE id = 2`, longNote)
	rs = testQuery(t, db, `SELECT id FROM ddl WHERE note = ?`, longNote)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 2 {
		t.Fatalf("text index lookup=%v", rs.Rows)
	}

	testExec(t, db, `CREATE TABLE uniq (id INT PRIMARY KEY, code TEXT(64) UNIQUE)`)
	dup := strings.Repeat("dup", 10)
	testExec(t, db, `INSERT INTO uniq VALUES (1, ?)`, dup)
	if _, err := db.Exec(`INSERT INTO uniq VALUES (2, ?)`, dup); diagCode(err) != 1062 {
		t.Fatalf("unique text duplicate code=%d err=%v", diagCode(err), err)
	}
	testExec(t, db, `INSERT INTO uniq VALUES (3, ?)`, strings.Repeat("other", 10))
	if _, err := db.Exec(`UPDATE uniq SET code = ? WHERE id = 3`, dup); diagCode(err) != 1062 {
		t.Fatalf("unique text update duplicate code=%d err=%v", diagCode(err), err)
	}
	testExec(t, db, `CREATE UNIQUE INDEX uq_text ON uniq (code)`)

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(filepath.Join(dir, "ddl.fdb"))
	if err != nil {
		t.Fatal(err)
	}
	wantSize := int64(HeaderSize + 2*cur.RowWidth)
	if st.Size() != wantSize {
		t.Fatalf("ddl.fdb size=%d want %d (4096 + 2*%d)", st.Size(), wantSize, cur.RowWidth)
	}
	if files, _ := filepath.Glob(filepath.Join(dir, "*.ovf")); len(files) != 0 {
		t.Fatalf("unexpected sidecar after DDL: %v", files)
	}

	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	rs = testQuery(t, db2, `SELECT id, note FROM ddl WHERE id = 2`)
	if got := valueTextForTest(cell(t, rs, 0, 1)); got != longNote {
		t.Fatalf("reopen indexed note=%q", got)
	}
	rs = testQuery(t, db2, `SELECT COUNT(*) FROM uniq`)
	if asI64(t, cell(t, rs, 0, 0)) != 2 {
		t.Fatalf("uniq count after reopen=%v", rs.Rows)
	}
}

func TestVariableTypesFulltextAndSpatialIndexes(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE docs (id INT PRIMARY KEY, body TEXT(128), geo POINT(64))`)
	testExec(t, db, `INSERT INTO docs VALUES (1, 'hello world text search value', 'POINT(1 1)')`)
	testExec(t, db, `CREATE FULLTEXT INDEX ft_body ON docs (body)`)
	rs := testQuery(t, db, `SELECT id FROM docs WHERE MATCH(body) AGAINST('hello')`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 1 {
		t.Fatalf("fulltext rows=%v", rs.Rows)
	}
	testExec(t, db, `CREATE SPATIAL INDEX sp_geo ON docs (geo)`)
	rs = testQuery(t, db, `SELECT id FROM docs WHERE ST_Within(geo, ST_GeomFromText('POLYGON((0 0, 0 2, 2 2, 2 0, 0 0))'))`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 1 {
		t.Fatalf("spatial rows=%v", rs.Rows)
	}
}

func TestVariableTypesTransactionsCSVImportAndBackup(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	testExec(t, db, `CREATE TABLE tx (id INT PRIMARY KEY, body LONGTEXT(2048), doc JSON(128))`)

	testExec(t, db, `BEGIN`)
	testExec(t, db, `INSERT INTO tx VALUES (1, ?, '{"x": 1}')`, strings.Repeat("r", 1000))
	testExec(t, db, `ROLLBACK`)
	rs := testQuery(t, db, `SELECT COUNT(*) FROM tx`)
	if asI64(t, cell(t, rs, 0, 0)) != 0 {
		t.Fatalf("rollback count=%v", rs.Rows)
	}
	testExec(t, db, `BEGIN`)
	testExec(t, db, `INSERT INTO tx VALUES (2, ?, '{"x": 2}')`, strings.Repeat("c", 1000))
	testExec(t, db, `COMMIT`)
	rs = testQuery(t, db, `SELECT body, doc FROM tx WHERE id = 2`)
	if got := valueTextForTest(cell(t, rs, 0, 0)); got != strings.Repeat("c", 1000) {
		t.Fatalf("committed body len=%d", len(got))
	}

	testExec(t, db, `CREATE TABLE imp (id INT PRIMARY KEY, body TEXT(512), doc JSON(128), status ENUM('a','b'), tags SET('x','y'))`)
	csv := "id,body,doc,status,tags\n1," + strings.Repeat("z", 300) + ",\"{\"\"k\"\": 9}\",b,\"y,x\"\n"
	res, err := db.ImportCSV("imp", strings.NewReader(csv))
	if err != nil {
		t.Fatalf("import: %v", err)
	}
	if res.RowsAffected != 1 {
		t.Fatalf("import affected=%d", res.RowsAffected)
	}
	rs = testQuery(t, db, `SELECT body, doc, status, tags FROM imp WHERE id = 1`)
	if got := valueTextForTest(cell(t, rs, 0, 0)); got != strings.Repeat("z", 300) {
		t.Fatalf("import body len=%d", len(got))
	}
	if got := valueTextForTest(cell(t, rs, 0, 1)); got != `{"k": 9}` {
		t.Fatalf("import json=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 2)); got != "b" {
		t.Fatalf("import enum=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 3)); got != "x,y" {
		t.Fatalf("import set=%q", got)
	}

	backupDir := t.TempDir()
	restoreDir := t.TempDir()
	if err := db.BackupTo(backupDir); err != nil {
		t.Fatalf("backup: %v", err)
	}
	if err := RestoreBackup(backupDir, restoreDir); err != nil {
		t.Fatalf("restore: %v", err)
	}
	rDB, err := Open(restoreDir)
	if err != nil {
		t.Fatalf("open restored: %v", err)
	}
	defer rDB.Close()
	rs = testQuery(t, rDB, `SELECT body FROM tx WHERE id = 2`)
	if got := valueTextForTest(cell(t, rs, 0, 0)); got != strings.Repeat("c", 1000) {
		t.Fatalf("restored body len=%d", len(got))
	}
	rs = testQuery(t, rDB, `SELECT body, tags FROM imp WHERE id = 1`)
	if got := valueTextForTest(cell(t, rs, 0, 0)); got != strings.Repeat("z", 300) {
		t.Fatalf("restored import body len=%d", len(got))
	}
	if got := valueTextForTest(cell(t, rs, 0, 1)); got != "x,y" {
		t.Fatalf("restored import set=%q", got)
	}
	if files, _ := filepath.Glob(filepath.Join(restoreDir, "*.ovf")); len(files) != 0 {
		t.Fatalf("unexpected sidecar in restored db: %v", files)
	}
	_ = db.Close()
}

func collectBinlogDecodedChanges(t *testing.T, db *DB) []binlogRowChangeDecoded {
	t.Helper()
	entries, err := readBinlogEntriesFromFile(db.dir, db.currentBinlogFile())
	if err != nil {
		t.Fatal(err)
	}
	builder := db.newBinlogBuilderFor(db.currentBinlogFile(), true)
	dec := newBinlogStreamDecoder()
	dec.checksumAlg = 1
	cache := map[string][]mysqlRowCol{}
	_ = builder.initialEvents(db.currentBinlogFile(), uint32(time.Now().Unix()))
	var out []binlogRowChangeDecoded
	for _, e := range entries {
		if len(e.Rows) == 0 {
			continue
		}
		for _, ev := range builder.eventsForEntry(e, uint32(e.TS), cache) {
			_, changes, derr := dec.DecodeForReplica(ev.data)
			if derr != nil {
				t.Fatalf("decode binlog variable event: %v", derr)
			}
			out = append(out, changes...)
		}
	}
	return out
}

func TestVariableTypeReplicaApply(t *testing.T) {
	src := testDB(t)
	schemaSQL := `CREATE TABLE bv (id INT PRIMARY KEY, txt TEXT(512), blb BLOB(128), doc JSON(128), en ENUM('a','b'), st SET('x','y'), geo POINT(64))`
	testExec(t, src, schemaSQL)
	longText := strings.Repeat("src", 100)
	testExec(t, src, `INSERT INTO bv VALUES (1, ?, ?, '{"v": 1}', 'a', 'y,x', 'POINT(1 2)')`, longText, []byte{1, 2, 3, 4})
	ch1 := collectBinlogDecodedChanges(t, src)

	dst := testDB(t)
	testExec(t, dst, schemaSQL)
	if err := applyRowChangesToDB(dst, ch1); err != nil {
		t.Fatalf("apply insert changes: %v", err)
	}
	rs := testQuery(t, dst, `SELECT txt, blb, doc, en, st, geo FROM bv WHERE id = 1`)
	if got := valueTextForTest(cell(t, rs, 0, 0)); got != longText {
		t.Fatalf("replica txt=%q", got)
	}
	if b, ok := cell(t, rs, 0, 1).([]byte); !ok || !reflect.DeepEqual(b, []byte{1, 2, 3, 4}) {
		t.Fatalf("replica blb=%#v", cell(t, rs, 0, 1))
	}
	if got := valueTextForTest(cell(t, rs, 0, 2)); got != `{"v": 1}` {
		t.Fatalf("replica doc=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 3)); got != "a" {
		t.Fatalf("replica en=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 4)); got != "x,y" {
		t.Fatalf("replica st=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 5)); got != "POINT(1 2)" {
		t.Fatalf("replica geo=%q", got)
	}

	newText := strings.Repeat("upd", 150)
	testExec(t, src, `UPDATE bv SET txt = ?, blb = ?, doc = '{"v": 2}', en = 'b', st = 'y', geo = 'POINT(3 4)' WHERE id = 1`, newText, []byte{9, 8, 7})
	ch2 := collectBinlogDecodedChanges(t, src)
	if len(ch2) <= len(ch1) {
		t.Fatalf("expected update change, got %d then %d", len(ch1), len(ch2))
	}
	if err := applyRowChangesToDB(dst, ch2[len(ch1):]); err != nil {
		t.Fatalf("apply update changes: %v", err)
	}
	rs = testQuery(t, dst, `SELECT txt, blb, doc, en, st, geo FROM bv WHERE id = 1`)
	if got := valueTextForTest(cell(t, rs, 0, 0)); got != newText {
		t.Fatalf("replica updated txt=%q", got)
	}
	if b, ok := cell(t, rs, 0, 1).([]byte); !ok || !reflect.DeepEqual(b, []byte{9, 8, 7}) {
		t.Fatalf("replica updated blb=%#v", cell(t, rs, 0, 1))
	}
	if got := valueTextForTest(cell(t, rs, 0, 2)); got != `{"v": 2}` {
		t.Fatalf("replica updated doc=%q", got)
	}
	if got := valueTextForTest(cell(t, rs, 0, 3)); got != "b" || valueTextForTest(cell(t, rs, 0, 4)) != "y" || valueTextForTest(cell(t, rs, 0, 5)) != "POINT(3 4)" {
		t.Fatalf("replica updated row=%v", rs.Rows[0])
	}
}

func TestVariableTypeBinlogRowRoundTrip(t *testing.T) {
	db, _ := openTestDB(t)
	testExec(t, db, `CREATE TABLE bv (
		id INT PRIMARY KEY,
		txt TEXT(256),
		blb BLOB(128),
		doc JSON(128),
		en ENUM('a','b'),
		st SET('x','y'),
		geo POINT(64)
	)`)
	oldText := strings.Repeat("old", 10)
	newText := strings.Repeat("new", 20)
	testExec(t, db, `INSERT INTO bv VALUES (1, ?, ?, '{"v": 1}', 'a', 'x', 'POINT(0 0)')`, oldText, []byte{0, 1, 2, 3})
	testExec(t, db, `UPDATE bv SET txt = ?, blb = ?, doc = '{"v": 2}', en = 'b', st = 'y', geo = 'POINT(1 1)' WHERE id = 1`, newText, []byte{9, 8, 7, 6, 5})
	testExec(t, db, `DELETE FROM bv WHERE id = 1`)

	entries, err := readBinlogEntriesFromFile(db.dir, db.currentBinlogFile())
	if err != nil {
		t.Fatal(err)
	}
	builder := db.newBinlogBuilderFor(db.currentBinlogFile(), true)
	dec := newBinlogStreamDecoder()
	dec.checksumAlg = 1
	cache := map[string][]mysqlRowCol{}
	_ = builder.initialEvents(db.currentBinlogFile(), uint32(time.Now().Unix()))
	var ops []string
	var insertVals, updateAfter, deleteBefore []any
	for _, e := range entries {
		if len(e.Rows) == 0 {
			continue
		}
		for _, ev := range builder.eventsForEntry(e, uint32(e.TS), cache) {
			_, changes, derr := dec.DecodeForReplica(ev.data)
			if derr != nil {
				t.Fatalf("decode binlog fixed text-family event: %v", derr)
			}
			for _, ch := range changes {
				ops = append(ops, ch.Op)
				switch ch.Op {
				case "insert":
					insertVals = ch.After.Vals
				case "update":
					updateAfter = ch.After.Vals
				case "delete":
					deleteBefore = ch.Before.Vals
				}
			}
		}
	}
	if strings.Join(ops, ",") != "insert,update,delete" {
		t.Fatalf("binlog ops=%v", ops)
	}
	if len(insertVals) != 7 {
		t.Fatalf("insert vals=%v", insertVals)
	}
	if got := valueTextForTest(insertVals[1]); got != oldText {
		t.Fatalf("insert txt=%q", got)
	}
	if b, ok := insertVals[2].([]byte); !ok || !reflect.DeepEqual(b, []byte{0, 1, 2, 3}) {
		t.Fatalf("insert blb=%#v", insertVals[2])
	}
	if got := valueTextForTest(insertVals[3]); got != `{"v": 1}` {
		t.Fatalf("insert json=%q", got)
	}
	if got := valueTextForTest(insertVals[4]); got != "a" {
		t.Fatalf("insert enum=%q", got)
	}
	if got := valueTextForTest(insertVals[5]); got != "x" {
		t.Fatalf("insert set=%q", got)
	}
	if got := valueTextForTest(insertVals[6]); got != "POINT(0 0)" {
		t.Fatalf("insert geo=%q", got)
	}
	if got := valueTextForTest(updateAfter[1]); got != newText {
		t.Fatalf("update txt=%q", got)
	}
	if b, ok := updateAfter[2].([]byte); !ok || !reflect.DeepEqual(b, []byte{9, 8, 7, 6, 5}) {
		t.Fatalf("update blb=%#v", updateAfter[2])
	}
	if got := valueTextForTest(deleteBefore[1]); got != newText {
		t.Fatalf("delete txt=%q", got)
	}
}
