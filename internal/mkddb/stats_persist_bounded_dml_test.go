package mkddb

import (
	"os"
	"strings"
	"testing"
)

func parseSelectPlan(t *testing.T, db *DB, sql string) (*Plan, error) {
	t.Helper()
	st, err := db.ParseCached(sql)
	if err != nil {
		return nil, err
	}
	return db.planSelectParams(st.Select, nil)
}

func TestStatsSidecarPersistsAcrossRestartAndInvalidates(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE stats_side (id BIGINT PRIMARY KEY, bucket INT NOT NULL, label VARCHAR(24) NOT NULL)`)
	var vals []string
	for i := 1; i <= 100; i++ {
		vals = append(vals, "("+itoa(i)+","+itoa(i%4)+",'v"+itoa(i%10)+"')")
	}
	mustExec(t, db, "INSERT INTO stats_side VALUES "+strings.Join(vals, ","))
	mustExec(t, db, `CREATE INDEX idx_stats_bucket ON stats_side (bucket)`)
	mustExec(t, db, `ANALYZE TABLE stats_side`)

	before, ok := db.TableStats("stats_side")
	if !ok || before.RowCount != 100 {
		t.Fatalf("in-memory stats=%+v ok=%v", before, ok)
	}
	bucket := before.Columns["bucket"]
	if bucket.Distinct != 4 || bucket.Nulls != 0 {
		t.Fatalf("bucket stats=%+v", bucket)
	}
	if _, ok := bucket.Min.(int64); !ok {
		t.Fatalf("bucket Min dynamic type=%T want int64", bucket.Min)
	}
	if _, err := os.Stat(tableStatsPath(dir, "stats_side")); err != nil {
		t.Fatalf("stats sidecar not written: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Unchanged reopen must reload the persisted stats (including MCV value types).
	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	loaded, ok := db2.TableStats("stats_side")
	if !ok {
		t.Fatal("stats sidecar was not loaded after restart")
	}
	if loaded.RowCount != 100 || loaded.DataVersion != before.DataVersion {
		t.Fatalf("loaded stats=%+v want rowcount=100 version=%d", loaded, before.DataVersion)
	}
	lb := loaded.Columns["bucket"]
	if lb.Distinct != 4 || lb.Nulls != 0 {
		t.Fatalf("loaded bucket stats=%+v", lb)
	}
	if _, ok := lb.Min.(int64); !ok {
		t.Fatalf("loaded bucket Min dynamic type=%T want int64", lb.Min)
	}
	if len(lb.MCVs) == 0 {
		t.Fatal("loaded bucket stats missing MCVs")
	}
	if _, ok := lb.MCVs[0].Value.(int64); !ok {
		t.Fatalf("loaded MCV dynamic type=%T want int64", lb.MCVs[0].Value)
	}
	// Planner must see the loaded stats immediately after restart.
	expl := mustQuery(t, db2, `EXPLAIN SELECT id FROM stats_side WHERE bucket = 1`)
	if !strings.Contains(asStr(expl.Rows[0][0]), "stats=true") {
		t.Fatalf("loaded stats not used by planner: %v", expl.Rows[0][0])
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}

	// Data-version change invalidates the sidecar on the next open.
	db3, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db3, `INSERT INTO stats_side VALUES (101, 0, 'new')`)
	if err := db3.Close(); err != nil {
		t.Fatal(err)
	}
	db4, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := db4.TableStats("stats_side"); ok {
		t.Fatal("stale stats loaded after data version change")
	}
	// Explicit ANALYZE rebuilds the sidecar with updated rows.
	mustExec(t, db4, `ANALYZE TABLE stats_side`)
	st, ok := db4.TableStats("stats_side")
	if !ok || st.RowCount != 101 {
		t.Fatalf("re-analyzed stats=%+v ok=%v", st, ok)
	}
	if err := db4.Close(); err != nil {
		t.Fatal(err)
	}
	db5, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	st5, ok := db5.TableStats("stats_side")
	if !ok || st5.RowCount != 101 {
		t.Fatalf("refreshed sidecar not loaded: %+v ok=%v", st5, ok)
	}
	// Schema change invalidates stats and removes the stale sidecar.
	mustExec(t, db5, `ALTER TABLE stats_side ADD COLUMN extra INT NOT NULL DEFAULT 0`)
	if _, ok := db5.TableStats("stats_side"); ok {
		t.Fatal("stats still present after schema change")
	}
	if _, err := os.Stat(tableStatsPath(dir, "stats_side")); !os.IsNotExist(err) {
		t.Fatalf("stale stats sidecar still exists after schema change: %v", err)
	}
	if err := db5.Close(); err != nil {
		t.Fatal(err)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func TestBoundedRowidOrderLimitDMLPlanAndExecution(t *testing.T) {
	db := testDB(t)
	db.SetAutoAnalyzeThreshold(0)
	mustExec(t, db, `CREATE TABLE bounded_posts (
		id BIGINT PRIMARY KEY,
		status VARCHAR(12) NOT NULL,
		like_count INT NOT NULL,
		created_at DATETIME NOT NULL,
		deleted_at DATETIME NULL,
		KEY idx_bp_status_created (status, created_at),
		KEY idx_bp_like_count (like_count)
	)`)
	var vals []string
	for i := 1; i <= 3000; i++ {
		status := "published"
		deletedAt := "NULL"
		likeCount := 5
		if i <= 160 {
			status = "deleted"
			deletedAt = "'2024-12-01 00:00:00'"
			likeCount = 0
		}
		vals = append(vals, "("+itoa(i)+",'"+status+"',"+itoa(likeCount)+",'2024-01-01 00:00:00',"+deletedAt+")")
	}
	mustExec(t, db, "INSERT INTO bounded_posts VALUES "+strings.Join(vals, ","))

	// Even with a secondary index available and no stats, the bounded
	// ORDER BY id LIMIT plan must choose the rowid-slot-order scan.
	// Mark the planner request as a bounded DML scan (the DML streaming path
	// sets PreferPKOrderLimit) and verify it picks the PK-order full scan even
	// though a matching secondary index exists and no stats are present.
	stPlan, err := db.ParseCached(`SELECT id FROM bounded_posts WHERE status = 'deleted' AND deleted_at IS NOT NULL ORDER BY id LIMIT 100`)
	if err != nil {
		t.Fatal(err)
	}
	stPlan.Select.PreferPKOrderLimit = true
	plan, err := db.planSelectParams(stPlan.Select, nil)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Kind != planFullScan || !plan.IndexOrder {
		t.Fatalf("bounded ORDER BY id LIMIT plan kind=%v indexOrder=%v, want full scan in PK order", plan.Kind, plan.IndexOrder)
	}

	// Heavy Q0259-like statement: must not scan the whole table or rebuild an
	// unbounded secondary index.
	beforeIO := db.perfSnapshotTableIO()["bounded_posts"].RowsRead
	beforeBuilds := db.ExecutionCounters().IndexBaseBuilds
	res := testExec(t, db, `DELETE FROM bounded_posts
		WHERE status = 'deleted' AND deleted_at IS NOT NULL AND deleted_at < '2025-01-01 00:00:00'
		ORDER BY id LIMIT 100`)
	afterIO := db.perfSnapshotTableIO()["bounded_posts"].RowsRead
	afterBuilds := db.ExecutionCounters().IndexBaseBuilds
	if res.RowsAffected != 100 {
		t.Fatalf("bounded delete affected=%d want 100", res.RowsAffected)
	}
	if reads := afterIO - beforeIO; reads > 400 {
		t.Fatalf("bounded delete read %d rows from 3000-row table; expected early PK-order stop", reads)
	}
	if afterBuilds != beforeBuilds {
		t.Fatalf("bounded delete built %d secondary index bases", afterBuilds-beforeBuilds)
	}
	// Deleted IDs must be the lowest 100 matching rows (101..160 remain live).
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM bounded_posts WHERE status = 'deleted'`)); got != 60 {
		t.Fatalf("remaining deleted rows=%d want 60", got)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT MIN(id) FROM bounded_posts WHERE status = 'deleted'`)); got != 101 {
		t.Fatalf("remaining min deleted id=%d want 101", got)
	}

	// Q0270-like UPDATE with ORDER BY id LIMIT also uses the bounded path.
	beforeIO = db.perfSnapshotTableIO()["bounded_posts"].RowsRead
	res = testExec(t, db, `UPDATE bounded_posts SET like_count = 9
		WHERE like_count = 0 AND status = 'deleted' AND created_at < '2024-06-01 00:00:00'
		ORDER BY id LIMIT 10`)
	afterIO = db.perfSnapshotTableIO()["bounded_posts"].RowsRead
	if res.RowsAffected != 10 {
		t.Fatalf("bounded update affected=%d want 10", res.RowsAffected)
	}
	if reads := afterIO - beforeIO; reads > 400 {
		t.Fatalf("bounded update read %d rows from 3000-row table; expected early stop", reads)
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM bounded_posts WHERE like_count = 9`)); got != 10 {
		t.Fatalf("updated rows=%d want 10", got)
	}
	// The first 10 remaining matching rows were 101..110.
	if got := asI64(t, mustQueryOne(t, db, `SELECT MAX(id) FROM bounded_posts WHERE like_count = 9`)); got != 110 {
		t.Fatalf("max updated id=%d want 110", got)
	}

	// ANALYZE must not change the bounded PK-order access decision for DML.
	mustExec(t, db, `ANALYZE TABLE bounded_posts`)
	beforeIO = db.perfSnapshotTableIO()["bounded_posts"].RowsRead
	res = testExec(t, db, `DELETE FROM bounded_posts WHERE status = 'deleted' ORDER BY id LIMIT 5`)
	afterIO = db.perfSnapshotTableIO()["bounded_posts"].RowsRead
	if res.RowsAffected != 5 {
		t.Fatalf("analyzed bounded delete affected=%d want 5", res.RowsAffected)
	}
	if reads := afterIO - beforeIO; reads > 400 {
		t.Fatalf("analyzed bounded delete read %d rows; expected early PK-order stop", reads)
	}
}

func TestPersistedIndexPreloadAvoidsFKFullScanAfterRestart(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE fk_parent (
		id BIGINT PRIMARY KEY,
		status VARCHAR(12) NOT NULL,
		KEY idx_fkp_status (status)
	)`)
	mustExec(t, db, `CREATE TABLE fk_child (
		id BIGINT PRIMARY KEY,
		parent_id BIGINT NOT NULL,
		payload VARCHAR(64) NOT NULL,
		KEY idx_fkc_parent (parent_id),
		CONSTRAINT fk_fkc_parent FOREIGN KEY (parent_id) REFERENCES fk_parent(id) ON DELETE CASCADE
	)`)
	mustExec(t, db, `CREATE TABLE fk_other (id BIGINT PRIMARY KEY, v INT NOT NULL)`)
	var parents, children []string
	for i := 1; i <= 400; i++ {
		status := "published"
		if i <= 50 {
			status = "deleted"
		}
		parents = append(parents, "("+itoa(i)+",'"+status+"')")
		for j := 0; j < 4; j++ {
			children = append(children, "("+itoa((i-1)*4+j+1)+","+itoa(i)+",'child')")
		}
	}
	mustExec(t, db, "INSERT INTO fk_parent VALUES "+strings.Join(parents, ","))
	mustExec(t, db, "INSERT INTO fk_child VALUES "+strings.Join(children, ","))
	mustExec(t, db, "INSERT INTO fk_other VALUES (1, 0)")
	mustExec(t, db, `ANALYZE TABLE fk_parent, fk_child`)
	if _, err := os.Stat(secondaryBTreePath(dir, "fk_child", []*Column{db.tables["fk_child"].Schema.ColumnByName("parent_id")})); err != nil {
		t.Fatalf("expected persisted child FK index sidecar: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if _, ok := db2.TableStats("fk_parent"); !ok {
		t.Fatal("stats sidecar not loaded after restart")
	}
	// Advance the global version with an unrelated-table write. The child FK
	// index sidecar loaded at Open must stay incrementally valid instead of
	// being treated as stale and causing a full child scan.
	mustExec(t, db2, `UPDATE fk_other SET v = v + 1 WHERE id = 1`)
	beforeIO := db2.perfSnapshotTableIO()["fk_child"].RowsRead
	beforeBuilds := db2.ExecutionCounters().IndexBaseBuilds
	res := testExec(t, db2, `DELETE FROM fk_parent WHERE status = 'deleted' ORDER BY id LIMIT 50`)
	afterIO := db2.perfSnapshotTableIO()["fk_child"].RowsRead
	afterBuilds := db2.ExecutionCounters().IndexBaseBuilds
	if res.RowsAffected != 50 {
		t.Fatalf("parent delete affected=%d want 50", res.RowsAffected)
	}
	if reads := afterIO - beforeIO; reads > 600 {
		t.Fatalf("FK cascade read %d child rows from 1600-row table; expected index lookup", reads)
	}
	if afterBuilds != beforeBuilds {
		t.Fatalf("FK cascade rebuilt %d secondary index bases", afterBuilds-beforeBuilds)
	}
	if got := asI64(t, mustQueryOne(t, db2, `SELECT COUNT(*) FROM fk_child`)); got != 1400 {
		t.Fatalf("child rows=%d want 1400 after cascade", got)
	}
}

func TestBoundedRowidOrderLimitSelectStreamsInOrder(t *testing.T) {
	db := testDB(t)
	db.SetAutoAnalyzeThreshold(0)
	seedStreamTable(t, db, "bounded_sel", 1000)
	// SELECT with ORDER BY id LIMIT must return the lowest matching ids in order
	// and stop early in the zero-copy streaming path.
	rs := testQuery(t, db, `SELECT id, v FROM bounded_sel WHERE v >= 900 ORDER BY id LIMIT 5`)
	if len(rs.Rows) != 5 {
		t.Fatalf("rows=%d want 5", len(rs.Rows))
	}
	for i := 0; i < 5; i++ {
		if got := asI64(t, rs.Rows[i][0]); got != int64(900+i) {
			t.Fatalf("row %d id=%d want %d", i, got, 900+i)
		}
	}
	// Range scan with ORDER BY PK is reported as index-ordered (no sort).
	plan, err := parseSelectPlan(t, db,
		`SELECT id FROM bounded_sel WHERE id >= 10 AND id < 20 ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Kind != planRangeRowid || !plan.IndexOrder {
		t.Fatalf("range plan kind=%v indexOrder=%v", plan.Kind, plan.IndexOrder)
	}
}
