package mkddb

import (
	"path/filepath"
	"testing"
	"time"
)

func TestOnlineIndexBuildConcurrentWritesAndPersistence(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "online.db")
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	testExec(t, db, `CREATE TABLE oil (id INT PRIMARY KEY, v INT, name VARCHAR(16))`)
	for i := 1; i <= 5; i++ {
		testExec(t, db, `INSERT INTO oil VALUES (?, ?, ?)`, i, i*10, "n")
	}

	hookEntered := make(chan struct{})
	release := make(chan struct{})
	db.SetOnlineIndexBuildHook(func(table string) {
		if table != "oil" {
			return
		}
		close(hookEntered)
		<-release
	})

	done := make(chan error, 1)
	go func() {
		_, err := db.Exec(`CREATE INDEX idx_v ON oil (v)`)
		done <- err
	}()
	select {
	case <-hookEntered:
	case <-time.After(5 * time.Second):
		t.Fatalf("online build hook was not invoked (build was not concurrent)")
	}

	// Concurrent writes must complete while the build is paused mid-scan.
	writer := db.NewSession()
	writeDone := make(chan error, 1)
	go func() {
		if _, err := writer.Exec(`INSERT INTO oil VALUES (6, 60, 'w')`); err != nil {
			writeDone <- err
			return
		}
		if _, err := writer.Exec(`UPDATE oil SET v = 999 WHERE id = 2`); err != nil {
			writeDone <- err
			return
		}
		if _, err := writer.Exec(`DELETE FROM oil WHERE id = 3`); err != nil {
			writeDone <- err
			return
		}
		writeDone <- nil
	}()
	select {
	case err := <-writeDone:
		if err != nil {
			t.Fatalf("concurrent writer failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("concurrent writer blocked during online index build")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("online CREATE INDEX failed: %v", err)
	}
	db.SetOnlineIndexBuildHook(nil)

	schema, err := db.TableSchema("oil")
	if err != nil {
		t.Fatal(err)
	}
	idxMeta, ok := findSchemaIndex(schema, "idx_v")
	if !ok {
		t.Fatalf("index metadata missing: %+v", schema.Indexes)
	}
	// Directly verify the prebuilt secondary index cache merged the delta rows.
	db.mu.RLock()
	cols := make([]*Column, len(idxMeta.Columns))
	for i, cn := range idxMeta.Columns {
		cols[i] = schema.ColumnByName(cn)
	}
	cache, err := db.secondaryIndexForLocked("oil", cols)
	db.mu.RUnlock()
	if err != nil {
		t.Fatalf("secondary cache: %v", err)
	}
	if cache == nil {
		t.Fatal("online build did not install secondary cache")
	}
	gotSlots := map[uint64]int{}
	for _, e := range cache.entries {
		gotSlots[e.slot] = len(e.vals)
	}
	// Slots: 1,2,4,5 existing (id=3 deleted), 6 inserted concurrently.
	if len(gotSlots) != 5 {
		t.Fatalf("online secondary cache entries=%v (slots=%v)", cache.entries, gotSlots)
	}
	found999 := false
	for _, e := range cache.entries {
		if len(e.vals) == 1 {
			if v, ok := intSQL(e.vals[0]); ok && v == 999 {
				found999 = true
			}
		}
	}
	if !found999 {
		t.Fatalf("online index missed concurrent UPDATE v=999: %v", cache.entries)
	}
	// Query path returns matching row through the index.
	if got := mustQueryOne(t, writer, `SELECT id FROM oil WHERE v = 999`); got != int64(2) {
		t.Fatalf("indexed lookup=%v", got)
	}
	if got := mustQueryOne(t, writer, `SELECT COUNT(*) FROM oil`); got != int64(5) {
		t.Fatalf("row count after concurrent build=%v", got)
	}
	// Reopen validates the updated on-disk header/catalog hash and preserves data.
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen with online index: %v", err)
	}
	defer db2.Close()
	schema2, err := db2.TableSchema("oil")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := findSchemaIndex(schema2, "idx_v"); !ok {
		t.Fatalf("index metadata missing after reopen: %+v", schema2.Indexes)
	}
	if got := mustQueryOne(t, db2, `SELECT COUNT(*) FROM oil WHERE v = 999`); got != int64(1) {
		t.Fatalf("query after reopen=%v", got)
	}
}

func TestOnlineUniqueIndexBuildConcurrentWrites(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ouq (id INT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO ouq VALUES (1, 10), (2, 20), (3, 30)`)
	entered := make(chan struct{})
	release := make(chan struct{})
	db.SetOnlineIndexBuildHook(func(table string) {
		if table == "ouq" {
			close(entered)
			<-release
		}
	})
	done := make(chan error, 1)
	go func() {
		_, err := db.Exec(`ALTER TABLE ouq ADD UNIQUE INDEX uq_v (v)`)
		done <- err
	}()
	<-entered
	writer := db.NewSession()
	wd := make(chan error, 1)
	go func() {
		if _, err := writer.Exec(`INSERT INTO ouq VALUES (4, 40)`); err != nil {
			wd <- err
			return
		}
		if _, err := writer.Exec(`UPDATE ouq SET v = 25 WHERE id = 2`); err != nil {
			wd <- err
			return
		}
		wd <- nil
	}()
	select {
	case err := <-wd:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("writer blocked during online unique index build")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("online unique index build: %v", err)
	}
	db.SetOnlineIndexBuildHook(nil)
	// Unique enforcement now rejects duplicates (including against concurrent rows).
	if _, err := writer.Exec(`INSERT INTO ouq VALUES (5, 40)`); err == nil || diagCodeOf(err) != 1062 {
		t.Fatalf("expected 1062 duplicate after online unique build, got %v", err)
	}
	if _, err := writer.Exec(`UPDATE ouq SET v = 10 WHERE id = 4`); err == nil {
		t.Fatalf("expected duplicate update rejection")
	}
	if got := mustQueryOne(t, writer, `SELECT id FROM ouq WHERE v = 25`); got != int64(2) {
		t.Fatalf("unique index lookup after update=%v", got)
	}
	if got := mustQueryOne(t, writer, `SELECT id FROM ouq WHERE v = 40`); got != int64(4) {
		t.Fatalf("unique index lookup concurrent insert=%v", got)
	}

	// Duplicate data in a failed online build leaves the schema unchanged.
	testExec(t, db, `CREATE TABLE odup (id INT PRIMARY KEY, v INT)`)
	testExec(t, db, `INSERT INTO odup VALUES (1, 7), (2, 7)`)
	if _, err := db.Exec(`ALTER TABLE odup ADD UNIQUE INDEX uq_dup (v)`); err == nil || diagCodeOf(err) != 1062 {
		t.Fatalf("expected duplicate build error, got %v", err)
	}
	schema, _ := db.TableSchema("odup")
	if _, ok := findSchemaIndex(schema, "uq_dup"); ok {
		t.Fatalf("failed unique build left index metadata behind")
	}
}

func findSchemaIndex(s *Schema, name string) (IndexMeta, bool) {
	for _, idx := range s.Indexes {
		if idx.Name == name {
			return idx, true
		}
	}
	return IndexMeta{}, false
}
