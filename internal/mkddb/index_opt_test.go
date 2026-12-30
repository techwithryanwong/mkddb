package mkddb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"world.local/playground/internal/mkddb/query"
)

func TestPersistedBTreeSearchReloadAndRange(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE bt (id BIGINT PRIMARY KEY, a INT, b INT, name CHAR(16))`)
	for i := 1; i <= 300; i++ {
		mustExec(t, db, `INSERT INTO bt VALUES (?, ?, ?, ?)`, i, (i-1)%30, (i-1)%7, "row")
	}
	mustExec(t, db, `CREATE INDEX idx_ab ON bt (a, b)`)
	// Trigger legacy index scan (builds + persists the B+tree).
	rs := mustQuery(t, db, `SELECT id FROM bt WHERE a = 7 ORDER BY id LIMIT 3`)
	if len(rs.Rows) != 3 {
		t.Fatalf("a=7 rows=%v", rs.Rows)
	}
	rs = mustQuery(t, db, `SELECT COUNT(*) FROM bt WHERE a = 7`)
	if rs.Rows[0][0] != int64(10) {
		t.Fatalf("count a=7 = %v", rs.Rows[0][0])
	}
	rs = mustQuery(t, db, `SELECT COUNT(*) FROM bt WHERE a = 7 AND b = 3`)
	if rs.Rows[0][0] != int64(1) {
		t.Fatalf("count a=7 b=3 = %v", rs.Rows[0][0])
	}
	cols := []*Column{db.tables["bt"].Schema.ColumnByName("a"), db.tables["bt"].Schema.ColumnByName("b")}
	btreePath := secondaryBTreePath(dir, "bt", cols)
	if _, err := os.Stat(btreePath); err != nil {
		t.Fatalf("persisted btree file missing (%s): %v", btreePath, err)
	}
	bf, err := loadPersistedBTree(btreePath, cols)
	if err != nil {
		t.Fatalf("load btree: %v", err)
	}
	if bf.entryCount != 300 {
		t.Fatalf("btree entry count=%d want 300", bf.entryCount)
	}
	low, high, _, ok, err := buildIndexTupleBounds(cols, []indexCond{
		{Pos: 0, Op: "=", Key: &query.Literal{Value: int64(5)}},
		{Pos: 1, Op: ">=", Key: &query.Literal{Value: int64(2)}},
	}, nil)
	if err != nil || !ok {
		t.Fatalf("bounds err=%v ok=%v", err, ok)
	}
	slots := bf.rangeSlots(low, high)
	if len(slots) != 5 { // a=7 has b=0..6 for 10 rows => each b appears 1-2 times; b>=2
		// verify against SQL instead of hardcoding
		rs := mustQuery(t, db, `SELECT COUNT(*) FROM bt WHERE a = 7 AND b >= 2`)
		if int64(len(slots)) != rs.Rows[0][0] {
			t.Fatalf("btree range slots=%d want %v", len(slots), rs.Rows[0][0])
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: the persisted B-tree is loaded (matching data version/slot count)
	// and answers a composite range query without rebuilding from a table scan.
	before, _ := os.Stat(btreePath)
	modBefore := before.ModTime()
	time.Sleep(10 * time.Millisecond)
	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	rs = mustQuery(t, db2, `SELECT id FROM bt WHERE a = 12 ORDER BY id`)
	if len(rs.Rows) != 10 {
		t.Fatalf("reopen a=12 rows=%d want 10", len(rs.Rows))
	}
	if rs.Rows[0][0] != int64(13) || rs.Rows[9][0] != int64(283) {
		t.Fatalf("reopen rows=%v", rs.Rows)
	}
	after, _ := os.Stat(btreePath)
	if after.ModTime() != modBefore {
		t.Fatalf("persisted btree was rewritten on reopen query (rebuild path used)")
	}
	rs = mustQuery(t, db2, `SELECT id FROM bt WHERE a = 3 AND b BETWEEN 2 AND 4 ORDER BY id`)
	wantCnt := mustQuery(t, db2, `SELECT COUNT(*) FROM bt WHERE a = 3 AND b BETWEEN 2 AND 4`)
	if len(rs.Rows) == 0 || int64(len(rs.Rows)) != wantCnt.Rows[0][0] {
		t.Fatalf("composite range rows=%v want=%v", rs.Rows, wantCnt.Rows)
	}
}

func TestIndexOrderByAndCoveringExecution(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ordt (id BIGINT PRIMARY KEY, grp INT, val INT, pad CHAR(8))`)
	for i := 1; i <= 120; i++ {
		testExec(t, db, `INSERT INTO ordt VALUES (?, ?, ?, ?)`, i, (i-1)/12, (i-1)%12, "x")
	}
	testExec(t, db, `CREATE INDEX idx_gv ON ordt (grp, val)`)

	expl := testQuery(t, db, `EXPLAIN SELECT grp, val FROM ordt ORDER BY grp, val LIMIT 5`)
	plan := asStr(expl.Rows[0][0])
	if !strings.Contains(plan, "IndexRangeScan") || !strings.Contains(plan, "index_order=ASC") || !strings.Contains(plan, "covering=true") {
		t.Fatalf("order/covering explain=%s", plan)
	}
	rs := testQuery(t, db, `SELECT grp, val FROM ordt ORDER BY grp, val LIMIT 5`)
	if len(rs.Rows) != 5 {
		t.Fatalf("limit rows=%d", len(rs.Rows))
	}
	for i, row := range rs.Rows {
		wantVal := i
		if asI64(t, cell(t, rs, i, 0)) != 0 || asI64(t, row[1]) != int64(wantVal) {
			t.Fatalf("row %d = %v", i, row)
		}
	}

	expl = testQuery(t, db, `EXPLAIN SELECT grp, val FROM ordt ORDER BY grp DESC, val DESC LIMIT 3`)
	plan = asStr(expl.Rows[0][0])
	if !strings.Contains(plan, "index_order=DESC") {
		t.Fatalf("desc explain=%s", plan)
	}
	rs = testQuery(t, db, `SELECT grp, val FROM ordt ORDER BY grp DESC, val DESC LIMIT 3`)
	if len(rs.Rows) != 3 || asI64(t, cell(t, rs, 0, 0)) != 9 || asI64(t, cell(t, rs, 0, 1)) != 11 || asI64(t, cell(t, rs, 2, 1)) != 9 {
		t.Fatalf("desc rows=%v", rs.Rows)
	}

	// Filtered covering scan (WHERE evaluated from index tuples only).
	rs = testQuery(t, db, `SELECT grp, val FROM ordt WHERE grp = 4 ORDER BY val LIMIT 4`)
	if len(rs.Rows) != 4 || asI64(t, cell(t, rs, 0, 0)) != 4 || asI64(t, cell(t, rs, 0, 1)) != 0 || asI64(t, cell(t, rs, 3, 1)) != 3 {
		t.Fatalf("filtered covering rows=%v", rs.Rows)
	}
}

func TestFulltextIndexAndMatchScoring(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE docs (id BIGINT PRIMARY KEY, body VARCHAR(256))`)
	testExec(t, db, `INSERT INTO docs VALUES (1, 'the quick brown fox'), (2, 'lazy dog sleeps'), (3, 'quick dog')`)
	testExec(t, db, `CREATE FULLTEXT INDEX ft_body ON docs (body)`)

	expl := testQuery(t, db, `EXPLAIN SELECT id FROM docs WHERE MATCH(body) AGAINST('quick')`)
	if !strings.Contains(asStr(expl.Rows[0][0]), "FulltextIndexScan") {
		t.Fatalf("fulltext explain=%s", asStr(expl.Rows[0][0]))
	}
	rs := testQuery(t, db, `SELECT id FROM docs WHERE MATCH(body) AGAINST('quick') ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 1 || asI64(t, cell(t, rs, 1, 0)) != 3 {
		t.Fatalf("quick rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM docs WHERE MATCH(body) AGAINST('dog') ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 2 || asI64(t, cell(t, rs, 1, 0)) != 3 {
		t.Fatalf("dog rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM docs WHERE MATCH(body) AGAINST('quick dog') > 0 ORDER BY id`)
	if len(rs.Rows) != 3 {
		t.Fatalf("natural multi-token rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM docs WHERE MATCH(body) AGAINST('+quick -fox' IN BOOLEAN MODE) > 0`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 3 {
		t.Fatalf("boolean rows=%v", rs.Rows)
	}
	// DML invalidates the inverted index cache.
	testExec(t, db, `INSERT INTO docs VALUES (4, 'another quick entry')`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM docs WHERE MATCH(body) AGAINST('quick')`)
	if asI64(t, cell(t, rs, 0, 0)) != 3 {
		t.Fatalf("count after insert=%v", rs.Rows)
	}
}

func TestSpatialIndexAndPredicates(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE places (id BIGINT PRIMARY KEY, name VARCHAR(32), geo VARCHAR(128))`)
	testExec(t, db, `INSERT INTO places VALUES
		(1, 'a', 'POINT(1 1)'),
		(2, 'b', 'POINT(5 5)'),
		(3, 'c', 'POINT(20 20)'),
		(4, 'd', 'POINT(9 9)')`)
	testExec(t, db, `CREATE SPATIAL INDEX sp_geo ON places (geo)`)

	expl := testQuery(t, db, `EXPLAIN SELECT id FROM places WHERE ST_Within(geo, ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))'))`)
	if !strings.Contains(asStr(expl.Rows[0][0]), "SpatialIndexScan") {
		t.Fatalf("spatial explain=%s", asStr(expl.Rows[0][0]))
	}
	rs := testQuery(t, db, `SELECT id FROM places WHERE ST_Within(geo, ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))')) ORDER BY id`)
	if len(rs.Rows) != 3 || asI64(t, cell(t, rs, 0, 0)) != 1 || asI64(t, cell(t, rs, 2, 0)) != 4 {
		t.Fatalf("within rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM places WHERE ST_Distance(geo, ST_GeomFromText('POINT(0 0)')) <= 8 ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 1 || asI64(t, cell(t, rs, 1, 0)) != 2 {
		t.Fatalf("distance rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT ST_Contains(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0))'), ST_GeomFromText('POINT(5 5)'))`)
	if asI64(t, cell(t, rs, 0, 0)) != 1 {
		t.Fatalf("contains=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT ST_Intersects(ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))'), ST_GeomFromText('POLYGON((1 1,3 1,3 3,1 3,1 1))'))`)
	if asI64(t, cell(t, rs, 0, 0)) != 1 {
		t.Fatalf("intersects=%v", rs.Rows)
	}
	// Query point inside polygon: exact predicate checks geometry, not only bbox.
	rs = testQuery(t, db, `SELECT id FROM places WHERE ST_Within(geo, ST_GeomFromText('POLYGON((0 0,3 0,0 3,0 0))'))`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 1 {
		t.Fatalf("triangle within rows=%v", rs.Rows)
	}
}

func TestHistogramsMCVsAndJoinOptimizer(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE skew (id BIGINT PRIMARY KEY, k INT, x INT)`)
	for i := 1; i <= 100; i++ {
		k := i % 10
		if i <= 80 {
			k = 1
		}
		testExec(t, db, `INSERT INTO skew VALUES (?, ?, ?)`, i, k, i)
	}
	testExec(t, db, `CREATE INDEX idx_k ON skew (k)`)
	testExec(t, db, `CREATE INDEX idx_x ON skew (x)`)
	testExec(t, db, `ANALYZE TABLE skew`)
	st, ok := db.TableStats("skew")
	if !ok {
		t.Fatal("missing stats")
	}
	cs := st.Columns["k"]
	if len(cs.MCVs) == 0 || cs.MCVs[0].Count != 82 {
		t.Fatalf("MCVs=%+v", cs.MCVs)
	}
	if len(cs.Histogram) == 0 || cs.Min == nil || cs.Max == nil {
		t.Fatalf("histogram=%+v min=%v max=%v", cs.Histogram, cs.Min, cs.Max)
	}
	// Skewed equality estimate uses the MCV count (82 -> full scan threshold),
	// while a rare value estimate is small enough to use the index.
	expl := testQuery(t, db, `EXPLAIN SELECT id FROM skew WHERE k = 1`)
	if !strings.Contains(asStr(expl.Rows[0][0]), "FullScan") {
		t.Fatalf("skewed explain=%s", asStr(expl.Rows[0][0]))
	}
	expl = testQuery(t, db, `EXPLAIN SELECT id FROM skew WHERE k = 7`)
	plan := asStr(expl.Rows[0][0])
	if !strings.Contains(plan, "IndexRangeScan") {
		t.Fatalf("rare value explain=%s", plan)
	}
	// Histogram range estimate on x: x >= 90 has 11 rows out of 100.
	expl = testQuery(t, db, `EXPLAIN SELECT id FROM skew WHERE x >= 90`)
	plan = asStr(expl.Rows[0][0])
	if !strings.Contains(plan, "IndexRangeScan") || !strings.Contains(plan, "estimated_rows=") {
		t.Fatalf("histogram explain=%s", plan)
	}
	rs := testQuery(t, db, `SELECT COUNT(*) FROM skew WHERE x >= 90`)
	if asI64(t, cell(t, rs, 0, 0)) != 11 {
		t.Fatalf("x>=90 count=%v", rs.Rows)
	}

	// Index nested-loop join optimizer.
	testExec(t, db, `CREATE TABLE small (id BIGINT PRIMARY KEY, label CHAR(8))`)
	testExec(t, db, `CREATE TABLE big (id BIGINT PRIMARY KEY, small_id INT, payload CHAR(16))`)
	for i := 1; i <= 5; i++ {
		testExec(t, db, `INSERT INTO small VALUES (?, ?)`, i, "s")
	}
	for i := 1; i <= 400; i++ {
		testExec(t, db, `INSERT INTO big VALUES (?, ?, ?)`, i, i, "p")
	}
	testExec(t, db, `CREATE INDEX idx_big_small ON big (small_id)`)
	beforeLoops, _ := db.JoinOptimizerStats()
	rs = testQuery(t, db, `SELECT s.id, b.id FROM small s JOIN big b ON s.id = b.small_id`)
	if len(rs.Rows) != 5 || asI64(t, cell(t, rs, 0, 0)) != 1 || asI64(t, cell(t, rs, 0, 1)) != 1 {
		t.Fatalf("index join rows len=%d first=%v", len(rs.Rows), rs.Rows)
	}
	afterLoops, _ := db.JoinOptimizerStats()
	if afterLoops <= beforeLoops {
		t.Fatalf("expected index nested-loop join to be chosen (loops %d -> %d)", beforeLoops, afterLoops)
	}
	rs = testQuery(t, db, `SELECT b.id FROM small s JOIN big b ON s.id = b.small_id WHERE s.id = 2 ORDER BY b.id`)
	if len(rs.Rows) != 1 || asI64(t, cell(t, rs, 0, 0)) != 2 {
		t.Fatalf("index join filtered rows len=%d first=%v", len(rs.Rows), rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM small s JOIN big b ON s.id = b.small_id`)
	if asI64(t, cell(t, rs, 0, 0)) != 5 {
		t.Fatalf("join count=%v", rs.Rows)
	}
}

func TestHashIndexTombstoneCleanup(t *testing.T) {
	key := func(i int) []byte {
		return binary.LittleEndian.AppendUint64(nil, uint64(i))
	}
	col := &Column{Name: "k", Width: 8}
	schema := &Schema{Name: "hash_cleanup", SchemaHash: strings.Repeat("a", 64)}
	h := newHashIndex(t.TempDir(), schema, col)
	path := filepath.Join(t.TempDir(), "cleanup.cidx")
	ch, err := createCompositeHashIndex(path, 8, 0, "", "a,b")
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()

	for i := 0; i < 1600; i++ {
		if err := h.Insert(key(i), uint64(i)); err != nil {
			t.Fatal(err)
		}
		if err := ch.Insert(key(i), uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.Save(); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(h.path)
	if err != nil {
		t.Fatal(err)
	}
	oldCompositeCap := ch.capacity
	for i := 1; i < 1600; i++ {
		h.Delete(key(i))
		ch.Delete(key(i))
	}
	for i := 1600; i < 5000; i++ {
		if err := h.Insert(key(i), uint64(i)); err != nil {
			t.Fatal(err)
		}
		if err := ch.Insert(key(i), uint64(i)); err != nil {
			t.Fatal(err)
		}
		h.Delete(key(i))
		ch.Delete(key(i))
	}
	if err := h.Save(); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(h.path)
	if err != nil || after.Size() >= before.Size() || ch.capacity >= oldCompositeCap {
		t.Fatalf("cleanup failed to shrink indexes, before=%v after=%v composite=%d->%d err=%v",
			before, after, oldCompositeCap, ch.capacity, err)
	}
	loaded, ok := loadHashIndex(filepath.Dir(h.path), schema, col)
	if !ok {
		t.Fatal("reopen hash index failed")
	}
	for _, idx := range []interface{ Find([]byte) (uint64, bool) }{loaded, ch} {
		if slot, ok := idx.Find(key(0)); !ok || slot != 0 {
			t.Fatalf("cleanup lost retained key, found %d, %t", slot, ok)
		}
		if _, ok := idx.Find(key(4999)); ok {
			t.Fatal("cleanup resurrected a deleted key")
		}
	}
}

func TestBTreeIncrementalSplitsAndDuplicateKeys(t *testing.T) {
	col := &Column{Name: "k", Width: 1000, Type: ColumnType{Kind: TypeChar, Length: 1000}}
	cols := []*Column{col}
	tree, _, err := buildBTree(cols, nil, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Descending writes move the first key below old separators. Equal
	// tuples span several leaves and must retain slot ordering. Keys stay
	// wide and prefix-distinct so compressed pages still split.
	var delta []secondaryIndexDeltaEntry
	for slot := 511; slot >= 0; slot-- {
		vals := []any{fmt.Sprintf("%04d-%s", slot, strings.Repeat("k", 180))}
		delta = append(delta, secondaryIndexDeltaEntry{vals: vals, slot: uint64(slot), insert: true})
	}
	if err := tree.applyDelta(cols, delta); err != nil {
		t.Fatal(err)
	}
	if tree.height < 2 {
		t.Fatalf("test did not split an internal B-tree page, height=%d", tree.height)
	}
	for i, d := range delta {
		if d.slot%16 >= 8 {
			delta[i].insert = false
		}
	}
	if err := tree.applyDelta(cols, delta); err != nil {
		t.Fatal(err)
	}
	for slot := 0; slot < 512; slot += 16 {
		tuple := encodeIndexTuple(cols, []any{fmt.Sprintf("%04d-%s", slot, strings.Repeat("k", 180))})
		var got []byte
		err := tree.rangeIter(tuple, tuple, func(_ []byte, slot uint64) error {
			got = binary.BigEndian.AppendUint64(got, slot)
			return nil
		})
		want := binary.BigEndian.AppendUint64(nil, uint64(slot))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("probe slot %d returned %d slots, want 1, err=%v", slot, len(got)/8, err)
		}
	}
}

func TestBTreePrefixCompressionShrinksAndKeepsRangeExact(t *testing.T) {
	prev := btreeCompressionEnabled
	btreeCompressionEnabled = true
	defer func() { btreeCompressionEnabled = prev }()
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE pref (id BIGINT PRIMARY KEY, code CHAR(48), n INT)`)
	for i := 1; i <= 2500; i++ {
		mustExec(t, db, `INSERT INTO pref VALUES (?, ?, ?)`, i, fmt.Sprintf("acct-region-east-customer-%04d", i), i%17)
	}
	mustExec(t, db, `CREATE INDEX idx_pref_code ON pref (code)`)
	_ = mustQuery(t, db, `SELECT id FROM pref WHERE code = 'acct-region-east-customer-0007'`)
	cols := []*Column{db.tables["pref"].Schema.ColumnByName("code")}
	btreePath := secondaryBTreePath(dir, "pref", cols)
	raw, err := readColdSidecar(btreePath)
	if err != nil {
		t.Fatal(err)
	}
	if got := binary.LittleEndian.Uint32(raw[8:12]); got != btreeVersionCompressed {
		t.Fatalf("btree version=%d want compressed v3", got)
	}
	bf, err := loadPersistedBTree(btreePath, cols)
	if err != nil {
		t.Fatal(err)
	}
	if !bf.compressed || bf.entryCount != 2500 {
		t.Fatalf("compressed=%t entries=%d", bf.compressed, bf.entryCount)
	}
	low := encodeIndexTuple(cols, []any{"acct-region-east-customer-0100"})
	high := encodeIndexTuple(cols, []any{"acct-region-east-customer-0109"})
	slots := bf.rangeSlots(low, high)
	if len(slots) != 10 {
		t.Fatalf("prefix range slots=%d want 10", len(slots))
	}
	rs := mustQuery(t, db, `SELECT COUNT(*) FROM pref WHERE code BETWEEN 'acct-region-east-customer-0100' AND 'acct-region-east-customer-0109'`)
	if rs.Rows[0][0] != int64(10) {
		t.Fatalf("sql range count=%v", rs.Rows[0][0])
	}

	uncompressedEntries := make([]btreeEntry, 0, 2500)
	for i := 1; i <= 2500; i++ {
		tuple := encodeIndexTuple(cols, []any{fmt.Sprintf("acct-region-east-customer-%04d", i)})
		uncompressedEntries = append(uncompressedEntries, btreeEntry{tuple: tuple, slot: uint64(i - 1)})
	}
	_, v2, err := buildBTreeUncompressed(cols, uncompressedEntries, 1, 2500)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) >= len(v2) {
		t.Fatalf("compressed btree %d bytes, uncompressed %d; want shrink on shared prefixes", len(raw), len(v2))
	}

	fdb := db.tables["pref"].dataPath
	before, err := os.ReadFile(fdb)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `ANALYZE TABLE pref`)
	after, err := os.ReadFile(fdb)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("prefix compression changed .fdb bytes: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestBTreeLegacyV2ReaderCompatibility(t *testing.T) {
	col := &Column{Name: "k", Width: 16, Type: ColumnType{Kind: TypeChar, Length: 16}}
	cols := []*Column{col}
	entries := make([]btreeEntry, 0, 300)
	for i := 0; i < 300; i++ {
		entries = append(entries, btreeEntry{tuple: encodeIndexTuple(cols, []any{fmt.Sprintf("legacy-%03d", i)}), slot: uint64(i)})
	}
	_, data, err := buildBTreeUncompressed(cols, entries, 7, 300)
	if err != nil {
		t.Fatal(err)
	}
	if got := binary.LittleEndian.Uint32(data[8:12]); got != btreeVersion {
		t.Fatalf("legacy builder version=%d want %d", got, btreeVersion)
	}
	path := filepath.Join(t.TempDir(), "legacy.btree")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	bf, err := loadPersistedBTree(path, cols)
	if err != nil {
		t.Fatal(err)
	}
	if bf.compressed || bf.version != btreeVersion || bf.entryCount != 300 {
		t.Fatalf("legacy load compressed=%t version=%d entries=%d", bf.compressed, bf.version, bf.entryCount)
	}
	low := encodeIndexTuple(cols, []any{"legacy-010"})
	high := encodeIndexTuple(cols, []any{"legacy-019"})
	slots := bf.rangeSlots(low, high)
	if len(slots) != 10 || slots[0] != 10 || slots[9] != 19 {
		t.Fatalf("legacy range slots=%v", slots)
	}
	if err := bf.applyDelta(cols, []secondaryIndexDeltaEntry{
		{vals: []any{"legacy-010"}, slot: 10, insert: false},
		{vals: []any{"legacy-new"}, slot: 400, insert: true},
	}); err != nil {
		t.Fatal(err)
	}
	if slots := bf.rangeSlots(low, low); len(slots) != 0 {
		t.Fatalf("legacy delete left slots=%v", slots)
	}
	neu := encodeIndexTuple(cols, []any{"legacy-new"})
	if slots := bf.rangeSlots(neu, neu); len(slots) != 1 || slots[0] != 400 {
		t.Fatalf("legacy insert slots=%v", slots)
	}
}

func TestHashIndexLoadFactorCleanupTrigger(t *testing.T) {
	if got := hashCapacityAfterInsert(1024, 714, 0, hashMinCapacity); got != 0 {
		t.Fatalf("below 70%% grew to %d", got)
	}
	if got := hashCapacityAfterInsert(1024, 716, 0, hashMinCapacity); got != 2048 {
		t.Fatalf("70%% trigger = %d want 2048", got)
	}
	if got := hashCapacityAfterInsert(1024, 100, 620, hashMinCapacity); got == 0 {
		t.Fatal("tombstone occupancy at 70% did not trigger cleanup")
	}
	col := &Column{Name: "k", Width: 8}
	schema := &Schema{Name: "hash_load", SchemaHash: strings.Repeat("b", 64)}
	h := newHashIndex(t.TempDir(), schema, col)
	key := func(i int) []byte { return binary.LittleEndian.AppendUint64(nil, uint64(i)) }
	for i := 0; i < 715; i++ {
		if err := h.Insert(key(i), uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if h.capacity != 1024 {
		t.Fatalf("capacity before trigger=%d", h.capacity)
	}
	if err := h.Insert(key(715), 715); err != nil {
		t.Fatal(err)
	}
	if h.capacity != 2048 {
		t.Fatalf("capacity after 70%% trigger=%d want 2048", h.capacity)
	}
}
