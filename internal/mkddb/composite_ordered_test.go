package mkddb

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

func seedCompositeOrderedTables(t *testing.T, db *DB) {
	t.Helper()
	testExec(t, db, `CREATE TABLE co (
		tenant_id BIGINT NOT NULL,
		bucket INT NOT NULL,
		sub INT NOT NULL,
		label VARCHAR(8) NOT NULL,
		PRIMARY KEY (tenant_id, bucket, sub),
		KEY idx_co_bucket (bucket)
	)`)
	testExec(t, db, `CREATE TABLE co2 (
		tenant_id BIGINT NOT NULL,
		bucket INT NOT NULL,
		sub INT NOT NULL,
		label VARCHAR(8) NOT NULL
	)`)
	vals := make([]string, 0, 3000)
	for tenant := 0; tenant < 30; tenant++ {
		for bucket := 0; bucket < 10; bucket++ {
			for sub := 0; sub < 10; sub++ {
				vals = append(vals, fmt.Sprintf("(%d, %d, %d, 'l%d_%d_%d')", tenant, bucket, sub, tenant, bucket, sub))
			}
		}
	}
	testExec(t, db, "INSERT INTO co VALUES "+joinComma(vals))
	testExec(t, db, "INSERT INTO co2 VALUES "+joinComma(vals))
}

func TestCompositeOrderedIndexPrefixRangeDMLAndPersist(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	seedCompositeOrderedTables(t, db)

	// EXPLAIN shows the ordered composite prefix plan.
	expl := testQuery(t, db, `EXPLAIN SELECT sub, label FROM co WHERE tenant_id = 5 AND bucket = 2`)
	planText := asStr(expl.Rows[0][0])
	if !strings.Contains(planText, "CompositeIndexRangeScan") || !strings.Contains(planText, "tenant_id,bucket,sub") {
		t.Fatalf("EXPLAIN composite plan=%q", planText)
	}
	// Warm the base B-tree and cached prefix path.
	qPrefix := `SELECT sub, label FROM co WHERE tenant_id = 5 AND bucket = 2 ORDER BY sub`
	_ = testQuery(t, db, qPrefix)
	db.ClearQueryCache()
	beforeRead := db.perfSnapshotTableIO()["co"].RowsRead
	beforeCounters := db.ExecutionCounters()
	rs := testQuery(t, db, qPrefix)
	read := db.perfSnapshotTableIO()["co"].RowsRead - beforeRead
	if len(rs.Rows) != 10 {
		t.Fatalf("prefix rows=%d want 10", len(rs.Rows))
	}
	if read > 30 {
		t.Fatalf("prefix lookup read %d rows; expected only 10 composite-prefix candidates", read)
	}
	wantPrefix := testQuery(t, db, `SELECT sub, label FROM co2 WHERE tenant_id = 5 AND bucket = 2 ORDER BY sub`).Rows
	if fmt.Sprint(rs.Rows) != fmt.Sprint(wantPrefix) {
		t.Fatalf("prefix parity mismatch: got %v want %v", rs.Rows, wantPrefix)
	}

	// Leading-column range prefix scan.
	qRange := `SELECT tenant_id, bucket, sub FROM co WHERE tenant_id BETWEEN 1 AND 2 AND bucket >= 5 ORDER BY tenant_id, bucket, sub`
	_ = testQuery(t, db, qRange) // warm range path
	db.ClearQueryCache()
	beforeRead = db.perfSnapshotTableIO()["co"].RowsRead
	rs = testQuery(t, db, qRange)
	read = db.perfSnapshotTableIO()["co"].RowsRead - beforeRead
	if len(rs.Rows) != 100 {
		t.Fatalf("range prefix rows=%d want 100", len(rs.Rows))
	}
	if read >= 1000 {
		t.Fatalf("range prefix read %d rows; expected narrowed composite range", read)
	}
	wantRange := testQuery(t, db, `SELECT tenant_id, bucket, sub FROM co2 WHERE tenant_id BETWEEN 1 AND 2 AND bucket >= 5 ORDER BY tenant_id, bucket, sub`).Rows
	if fmt.Sprint(rs.Rows) != fmt.Sprint(wantRange) {
		t.Fatalf("range prefix parity mismatch: got len=%d want len=%d", len(rs.Rows), len(wantRange))
	}

	// Composite index order scan avoids a sort and returns expected rows.
	qOrder := `SELECT tenant_id, bucket, sub FROM co ORDER BY tenant_id DESC, bucket DESC, sub DESC LIMIT 5`
	_ = testQuery(t, db, qOrder)
	db.ClearQueryCache()
	beforeRead = db.perfSnapshotTableIO()["co"].RowsRead
	rs = testQuery(t, db, qOrder)
	read = db.perfSnapshotTableIO()["co"].RowsRead - beforeRead
	if read > 10 {
		t.Fatalf("index-ordered composite top-K read %d rows; expected 5", read)
	}
	if got := fmt.Sprint(rs.Rows); got != "[[29 9 9] [29 9 8] [29 9 7] [29 9 6] [29 9 5]]" {
		t.Fatalf("composite order rows=%s", got)
	}

	// Leading-column IN-list lookups use composite prefix probes.
	qIn := `SELECT tenant_id, bucket, sub, label FROM co WHERE tenant_id IN (3, 7) AND bucket = 2 ORDER BY tenant_id, bucket, sub`
	exIn := testQuery(t, db, `EXPLAIN `+qIn)
	if txt := asStr(exIn.Rows[0][0]); !strings.Contains(txt, "CompositeIndexRangeScan") || !strings.Contains(txt, "in_list=2") {
		t.Fatalf("composite IN EXPLAIN=%q", txt)
	}
	_ = testQuery(t, db, qIn)
	db.ClearQueryCache()
	beforeRead = db.perfSnapshotTableIO()["co"].RowsRead
	rs = testQuery(t, db, qIn)
	read = db.perfSnapshotTableIO()["co"].RowsRead - beforeRead
	if len(rs.Rows) != 20 {
		t.Fatalf("composite IN rows=%d want 20", len(rs.Rows))
	}
	if read <= 0 || read > 60 {
		t.Fatalf("composite IN read %d rows want <=60", read)
	}
	wantIn := testQuery(t, db, `SELECT tenant_id, bucket, sub, label FROM co2 WHERE tenant_id IN (3, 7) AND bucket = 2 ORDER BY tenant_id, bucket, sub`).Rows
	if fmt.Sprint(rs.Rows) != fmt.Sprint(wantIn) {
		t.Fatalf("composite IN parity mismatch")
	}

	// Uniqueness checks still use the O(1) composite hash index.
	if _, err := db.Exec(`INSERT INTO co VALUES (5, 2, 2, 'dup')`); !isDuplicateKeyError(err) {
		t.Fatalf("composite duplicate err=%v want duplicate-key", err)
	}

	// DML with composite prefix plans + incremental ordered-index deltas.
	beforeDML := db.ExecutionCounters()
	beforeRead = db.perfSnapshotTableIO()["co"].RowsRead
	res := testExec(t, db, fmt.Sprintf(`UPDATE %s SET label = 'upd' WHERE tenant_id = 5 AND bucket = 2`, "co"))
	if res.RowsAffected != 10 {
		t.Fatalf("composite prefix update affected=%d want 10", res.RowsAffected)
	}
	afterRead := db.perfSnapshotTableIO()["co"].RowsRead
	if afterRead-beforeRead > 60 {
		t.Fatalf("composite prefix update read %d rows; expected prefix candidate reads", afterRead-beforeRead)
	}
	testExec(t, db, `UPDATE co2 SET label = 'upd' WHERE tenant_id = 5 AND bucket = 2`)
	rs = testQuery(t, db, `SELECT sub, label FROM co WHERE tenant_id = 5 AND bucket = 2 ORDER BY sub`)
	wantUpd := testQuery(t, db, `SELECT sub, label FROM co2 WHERE tenant_id = 5 AND bucket = 2 ORDER BY sub`).Rows
	if fmt.Sprint(rs.Rows) != fmt.Sprint(wantUpd) || len(rs.Rows) != 10 {
		t.Fatalf("after composite update rows=%v want %v", rs.Rows, wantUpd)
	}
	// Delete prefix removes rows and updates delta.
	res = testExec(t, db, `DELETE FROM co WHERE tenant_id = 5 AND bucket = 3`)
	if res.RowsAffected != 10 {
		t.Fatalf("composite prefix delete affected=%d want 10", res.RowsAffected)
	}
	testExec(t, db, `DELETE FROM co2 WHERE tenant_id = 5 AND bucket = 3`)
	rs = testQuery(t, db, `SELECT sub FROM co WHERE tenant_id = 5 AND bucket = 3`)
	if len(rs.Rows) != 0 {
		t.Fatalf("deleted composite prefix still visible: %v", rs.Rows)
	}
	// Insert new prefix row visible via delta.
	testExec(t, db, `INSERT INTO co VALUES (5, 3, 99, 'new')`)
	testExec(t, db, `INSERT INTO co2 VALUES (5, 3, 99, 'new')`)
	rs = testQuery(t, db, `SELECT sub, label FROM co WHERE tenant_id = 5 AND bucket = 3`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 99 || asStr(rs.Rows[0][1]) != "new" {
		t.Fatalf("inserted prefix delta rows=%v", rs.Rows)
	}
	afterDML := db.ExecutionCounters()
	if afterDML.IndexBaseBuilds != beforeDML.IndexBaseBuilds {
		t.Fatalf("composite DML triggered base rebuilds: %d -> %d", beforeDML.IndexBaseBuilds, afterDML.IndexBaseBuilds)
	}
	if afterDML.IndexDeltaEntries <= beforeDML.IndexDeltaEntries {
		t.Fatalf("composite delta overlay did not grow: %d -> %d", beforeDML.IndexDeltaEntries, afterDML.IndexDeltaEntries)
	}
	_ = beforeCounters

	// Persisted ordered B-tree sidecar exists for the composite group.
	sch, err := db.TableSchema("co")
	if err != nil {
		t.Fatal(err)
	}
	groupCols := []*Column{sch.ColumnByName("tenant_id"), sch.ColumnByName("bucket"), sch.ColumnByName("sub")}
	btreePath := secondaryBTreePath(dir, "co", groupCols)
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if _, err := os.Stat(btreePath); err != nil {
		t.Fatalf("composite ordered index sidecar missing %s: %v", btreePath, err)
	}
	db2, err := OpenWithOptions(dir, OpenOptions{DisableHistory: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()
	rs = testQuery(t, db2, `SELECT sub, label FROM co WHERE tenant_id = 5 AND bucket = 2 ORDER BY sub`)
	if len(rs.Rows) != 10 || asStr(rs.Rows[0][1]) != "upd" {
		t.Fatalf("reopen composite prefix rows=%v", rs.Rows)
	}
	rs = testQuery(t, db2, `SELECT sub FROM co WHERE tenant_id = 5 AND bucket = 3`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 99 {
		t.Fatalf("reopen composite delta row=%v", rs.Rows)
	}
}

func TestCompositeOrderedIndexCompositeJoinLookup(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE pj_parent (id BIGINT PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE pj_child (
		parent_id BIGINT NOT NULL,
		seq INT NOT NULL,
		v VARCHAR(8) NOT NULL,
		PRIMARY KEY (parent_id, seq)
	)`)
	var pvals, vals []string
	for pid := 1; pid <= 100; pid++ {
		pvals = append(pvals, fmt.Sprintf("(%d)", pid))
		for seq := 1; seq <= 30; seq++ {
			vals = append(vals, fmt.Sprintf("(%d, %d, 'v%d_%d')", pid, seq, pid, seq))
		}
	}
	testExec(t, db, "INSERT INTO pj_parent VALUES "+joinComma(pvals))
	testExec(t, db, "INSERT INTO pj_child VALUES "+joinComma(vals))
	// Non-aggregate join goes through index nested-loop selection; the child's
	// composite PK leading prefix should resolve p.id lookups without scanning.
	q := `SELECT p.id, c.seq FROM pj_parent p JOIN pj_child c ON c.parent_id = p.id WHERE p.id = 2 ORDER BY c.seq`
	_ = testQuery(t, db, q) // warm composite cache + join planning
	db.ClearQueryCache()
	beforeChild := db.perfSnapshotTableIO()["pj_child"].RowsRead
	rs := testQuery(t, db, q)
	childRead := db.perfSnapshotTableIO()["pj_child"].RowsRead - beforeChild
	if len(rs.Rows) != 30 {
		t.Fatalf("composite join rows=%d want 30", len(rs.Rows))
	}
	if childRead > 100 {
		t.Fatalf("composite join lookup read %d child rows; expected ~30 composite-prefix candidates vs 3000 full scan", childRead)
	}
	loopsBefore, _ := db.JoinOptimizerStats()
	rs = testQuery(t, db, `SELECT p.id, COUNT(c.seq) FROM pj_parent p
		JOIN pj_child c ON c.parent_id = p.id GROUP BY p.id ORDER BY p.id LIMIT 3`)
	if len(rs.Rows) != 3 || asI64(t, rs.Rows[0][1]) != 30 {
		t.Fatalf("composite join aggregate rows=%v", rs.Rows)
	}
	loopsAfter, _ := db.JoinOptimizerStats()
	if loopsAfter < loopsBefore {
		t.Fatalf("join optimizer counters regressed")
	}
}

func TestFKChildLookupUsesCompositePrefixMetadataAndImplicitIndexes(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE fkp (id BIGINT PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE child_pk (
		parent_id BIGINT NOT NULL,
		seq INT NOT NULL,
		v VARCHAR(8) NOT NULL,
		PRIMARY KEY (parent_id, seq),
		CONSTRAINT fk_cpk_parent FOREIGN KEY (parent_id) REFERENCES fkp(id) ON DELETE CASCADE
	)`)
	testExec(t, db, `CREATE TABLE child_sec (
		id BIGINT PRIMARY KEY,
		parent_id BIGINT NOT NULL,
		created_at DATETIME NOT NULL,
		KEY idx_cs_parent (parent_id, created_at),
		CONSTRAINT fk_csec_parent FOREIGN KEY (parent_id) REFERENCES fkp(id) ON DELETE CASCADE
	)`)
	testExec(t, db, `CREATE TABLE child_imp (
		id BIGINT PRIMARY KEY,
		parent_id BIGINT NULL,
		created_at DATETIME NOT NULL,
		CONSTRAINT fk_cimp_parent FOREIGN KEY (parent_id) REFERENCES fkp(id) ON DELETE SET NULL
	)`)
	var pvals, pkVals, secVals, impVals []string
	for i := 1; i <= 100; i++ {
		pvals = append(pvals, fmt.Sprintf("(%d)", i))
	}
	for i := 1; i <= 500; i++ {
		pid := (i % 100) + 1
		pkVals = append(pkVals, fmt.Sprintf("(%d, %d, 'v%d')", pid, i, i))
		secVals = append(secVals, fmt.Sprintf("(%d, %d, '2026-01-01 00:00:00')", i, pid))
		impVals = append(impVals, fmt.Sprintf("(%d, %d, '2026-01-01 00:00:00')", i, pid))
	}
	testExec(t, db, "INSERT INTO fkp VALUES "+joinComma(pvals))
	testExec(t, db, "INSERT INTO child_pk VALUES "+joinComma(pkVals))
	testExec(t, db, "INSERT INTO child_sec VALUES "+joinComma(secVals))
	testExec(t, db, "INSERT INTO child_imp VALUES "+joinComma(impVals))

	// Warm metadata secondary cache; composite cache builds on prefix query.
	_ = testQuery(t, db, `SELECT parent_id, seq FROM child_pk WHERE parent_id = 1 ORDER BY seq`) // builds ordered composite via planner
	_ = testQuery(t, db, `SELECT id FROM child_sec WHERE parent_id = 1 ORDER BY id`)             // builds metadata secondary base
	// Delete parent 1: first implicit FK index build occurs here (full scan once).
	res := testExec(t, db, `DELETE FROM fkp WHERE id = 1`)
	if res.RowsAffected != 1 {
		t.Fatalf("delete parent 1 affected=%d", res.RowsAffected)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM child_pk WHERE parent_id = 1`)); got != 0 {
		t.Fatalf("child_pk cascade count=%d want 0", got)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM child_sec WHERE parent_id = 1`)); got != 0 {
		t.Fatalf("child_sec cascade count=%d want 0", got)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM child_imp WHERE parent_id IS NULL`)); got != 5 {
		t.Fatalf("child_imp set null count=%d want 5 (parent 1 rows)", got)
	}

	// Metadata secondary leading prefix should have been used instead of an
	// implicit single-column sidecar index.
	db.secIdxMu.Lock()
	secKeys := map[string]bool{}
	for k := range db.secIdx["child_sec"] {
		secKeys[k] = true
	}
	_, hasImplicit := secKeys["parent_id"]
	_, hasMeta := secKeys["parent_id,created_at"]
	db.secIdxMu.Unlock()
	if !hasMeta {
		t.Fatalf("metadata secondary index cache missing: %v", secKeys)
	}
	if hasImplicit {
		t.Fatalf("FK lookup built an unnecessary implicit single-column index alongside metadata index: %v", secKeys)
	}
	db.secIdxMu.Lock()
	_, hasImpIdx := db.secIdx["child_imp"]["parent_id"]
	db.secIdxMu.Unlock()
	if !hasImpIdx {
		t.Fatalf("expected implicit managed FK index cache for child_imp")
	}

	// Subsequent delete of another parent should only probe prefix indexes and
	// read matching child rows — no full table scans.
	beforePK := db.perfSnapshotTableIO()["child_pk"].RowsRead
	beforeSec := db.perfSnapshotTableIO()["child_sec"].RowsRead
	beforeImp := db.perfSnapshotTableIO()["child_imp"].RowsRead
	res = testExec(t, db, `DELETE FROM fkp WHERE id = 2`)
	if res.RowsAffected != 1 {
		t.Fatalf("delete parent 2 affected=%d", res.RowsAffected)
	}
	pkRead := db.perfSnapshotTableIO()["child_pk"].RowsRead - beforePK
	secRead := db.perfSnapshotTableIO()["child_sec"].RowsRead - beforeSec
	impRead := db.perfSnapshotTableIO()["child_imp"].RowsRead - beforeImp
	if pkRead > 15 || secRead > 15 || impRead > 15 {
		t.Fatalf("delete parent 2 scanned too many child rows: composite=%d metadata=%d implicit=%d (want <=10 matches each)", pkRead, secRead, impRead)
	}

	// Batch delete across 10 parents does zero full scans, O(matches) probes.
	beforePK = db.perfSnapshotTableIO()["child_pk"].RowsRead
	beforeSec = db.perfSnapshotTableIO()["child_sec"].RowsRead
	beforeImp = db.perfSnapshotTableIO()["child_imp"].RowsRead
	testExec(t, db, `DELETE FROM fkp WHERE id BETWEEN 10 AND 19`)
	pkRead = db.perfSnapshotTableIO()["child_pk"].RowsRead - beforePK
	secRead = db.perfSnapshotTableIO()["child_sec"].RowsRead - beforeSec
	impRead = db.perfSnapshotTableIO()["child_imp"].RowsRead - beforeImp
	if pkRead > 250 || secRead > 250 || impRead > 250 {
		t.Fatalf("batch parent delete read composite=%d metadata=%d implicit=%d; expected O(matches) probes far below a 500-row table scan", pkRead, secRead, impRead)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM child_pk`)); got != 440 {
		t.Fatalf("child_pk count after batch=%d want 440", got)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM child_sec`)); got != 440 {
		t.Fatalf("child_sec count after batch=%d want 440", got)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM child_imp WHERE parent_id IS NOT NULL`)); got != 440 {
		t.Fatalf("child_imp non-null count after batch=%d want 440", got)
	}

	// FK update cascade using composite ordered child cached index + rollback.
	testExec(t, db, `CREATE TABLE fkp2 (code VARCHAR(8) PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE child_ord (
		pcode VARCHAR(8) NOT NULL,
		seq INT NOT NULL,
		PRIMARY KEY (pcode, seq),
		CONSTRAINT fk_cord_parent FOREIGN KEY (pcode) REFERENCES fkp2(code) ON UPDATE CASCADE ON DELETE CASCADE
	)`)
	testExec(t, db, `INSERT INTO fkp2 VALUES ('A')`)
	testExec(t, db, `INSERT INTO child_ord VALUES ('A', 1), ('A', 2), ('A', 3)`)
	_ = testQuery(t, db, `SELECT seq FROM child_ord WHERE pcode = 'A' ORDER BY seq`) // build ordered cache
	if err := db.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	testExec(t, db, `UPDATE fkp2 SET code = 'B' WHERE code = 'A'`)
	rs := testQuery(t, db, `SELECT pcode, seq FROM child_ord ORDER BY seq`)
	if len(rs.Rows) != 3 || asStr(rs.Rows[0][0]) != "B" || asStr(rs.Rows[2][0]) != "B" {
		t.Fatalf("cascade update rows=%v want pcode B", rs.Rows)
	}
	if err := db.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	rs = testQuery(t, db, `SELECT pcode, seq FROM child_ord ORDER BY seq`)
	if len(rs.Rows) != 3 || asStr(rs.Rows[0][0]) != "A" || asStr(rs.Rows[2][0]) != "A" {
		t.Fatalf("rollback cascade rows=%v want pcode A", rs.Rows)
	}
	testExec(t, db, `UPDATE fkp2 SET code = 'C' WHERE code = 'A'`)
	rs = testQuery(t, db, `SELECT seq FROM child_ord WHERE pcode = 'C' ORDER BY seq`)
	if len(rs.Rows) != 3 {
		t.Fatalf("post-commit cascade rows=%v want 3", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT seq FROM child_ord WHERE pcode = 'A' ORDER BY seq`)
	if len(rs.Rows) != 0 {
		t.Fatalf("old composite prefix still returns rows: %v", rs.Rows)
	}
}

func TestCompositeOrderedBatchedInWithDeltaAndOrder(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE batched (a INT, b INT, label CHAR(12), PRIMARY KEY (a,b))`)
	testExec(t, db, `INSERT INTO batched VALUES (8,1,'eight'), (1,1,'one'), (5,2,'wrong-b'), (5,1,'five'), (9,1,'nine')`)
	sql := `SELECT a, label FROM batched WHERE a IN (?, ?, ?, ?, ?, ?) AND b = 1 ORDER BY a DESC LIMIT 4`
	args := []any{1, nil, 9, 8, 5, 1}
	if got := fmt.Sprint(testQuery(t, db, sql, args...).Rows); got != "[[9 nine] [8 eight] [5 five] [1 one]]" {
		t.Fatalf("initial IN result = %s", got)
	}
	testExec(t, db, `UPDATE batched SET a = 3 WHERE a = 8 AND b = 1`)
	testExec(t, db, `DELETE FROM batched WHERE a = 9 AND b = 1`)
	testExec(t, db, `INSERT INTO batched VALUES (8,1,'reused')`)
	if got := fmt.Sprint(testQuery(t, db, sql, args...).Rows); got != "[[8 reused] [5 five] [1 one]]" {
		t.Fatalf("IN result with delta = %s", got)
	}
}
