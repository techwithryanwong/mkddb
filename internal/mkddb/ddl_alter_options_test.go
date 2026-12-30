package mkddb

import (
	"strings"
	"testing"
)

func TestShowCreateTableRoundTripAndMetadata(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ddl_full (
		id INT PRIMARY KEY,
		code VARCHAR(8) CHARACTER SET latin1 COLLATE latin1_bin,
		s VARCHAR(6),
		v INT,
		CONSTRAINT chk_v CHECK (v >= 0),
		KEY idx_code (code),
		FOREIGN KEY (v) REFERENCES ddl_full(id) ON DELETE CASCADE ON UPDATE SET NULL
	) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`)
	create := showCreateTableSQL(t, db, `SHOW CREATE TABLE ddl_full`)
	for _, want := range []string{
		"`code` VARCHAR(8) CHARACTER SET latin1 COLLATE latin1_bin",
		"COLLATE=utf8mb4_unicode_ci",
		"KEY `idx_code` (`code`)",
		"CONSTRAINT `chk_v` CHECK",
		"ON DELETE CASCADE",
		"ON UPDATE SET NULL",
	} {
		if !strings.Contains(create, want) {
			t.Fatalf("SHOW CREATE missing %q:\n%s", want, create)
		}
	}
	// Re-parse the SHOW CREATE output under a new table name.
	round := strings.Replace(create, "CREATE TABLE `ddl_full`", "CREATE TABLE `ddl_round`", 1)
	testExec(t, db, round)
	s1, err := db.TableSchema("ddl_full")
	if err != nil {
		t.Fatal(err)
	}
	s2, err := db.TableSchema("ddl_round")
	if err != nil {
		t.Fatal(err)
	}
	if s2.Charset != s1.Charset || s2.Collation != s1.Collation {
		t.Fatalf("roundtrip charset/collation=%q/%q want %q/%q", s2.Charset, s2.Collation, s1.Charset, s1.Collation)
	}
	c2 := s2.ColumnByName("code")
	if c2 == nil || c2.Charset != "latin1" || c2.Collation != "latin1_bin" {
		t.Fatalf("roundtrip column charset=%+v", c2)
	}
	if len(s2.ForeignKeys) != 1 || s2.ForeignKeys[0].OnDelete != "CASCADE" || s2.ForeignKeys[0].OnUpdate != "SET NULL" {
		t.Fatalf("roundtrip FK=%+v", s2.ForeignKeys)
	}
	if len(s2.CheckNames) != 1 || s2.CheckNames[0] != "chk_v" {
		t.Fatalf("roundtrip check names=%v", s2.CheckNames)
	}
	if len(s2.Indexes) != 1 || s2.Indexes[0].Name != "idx_code" {
		t.Fatalf("roundtrip indexes=%+v", s2.Indexes)
	}

	// Partitioned subpartition metadata round-trips too.
	testExec(t, db, `CREATE TABLE ddl_part (id INT PRIMARY KEY, v INT)
		PARTITION BY RANGE (id) SUBPARTITION BY HASH (v) SUBPARTITIONS 2 (
			PARTITION p0 VALUES LESS THAN (10),
			PARTITION p1 VALUES LESS THAN (MAXVALUE)
		)`)
	createPart := showCreateTableSQL(t, db, `SHOW CREATE TABLE ddl_part`)
	if !strings.Contains(createPart, "SUBPARTITION BY HASH") || !strings.Contains(createPart, "SUBPARTITION `p0sp1`") {
		t.Fatalf("partition SHOW CREATE=%s", createPart)
	}
	roundPart := strings.Replace(createPart, "CREATE TABLE `ddl_part`", "CREATE TABLE `ddl_part_rt`", 1)
	testExec(t, db, roundPart)
	rs := testQuery(t, db, `SELECT COUNT(*) FROM information_schema.partitions WHERE table_name = 'ddl_part_rt'`)
	if asI64(t, rs.Rows[0][0]) != 4 {
		t.Fatalf("recreated subpartition rows=%v", rs.Rows)
	}
}

func TestAlterDropRenameColumnAndIndexOptions(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE ren_t (id INT PRIMARY KEY, a INT, b INT, KEY idx_a (a), CONSTRAINT chk_a CHECK (a >= 0))`)
	testExec(t, db, `INSERT INTO ren_t VALUES (1, 5, 6)`)
	// Rename column propagates into index metadata and check expressions.
	testExec(t, db, `ALTER TABLE ren_t RENAME COLUMN a TO x`)
	if got := mustQueryOne(t, db, `SELECT x FROM ren_t WHERE id = 1`); got != int64(5) {
		t.Fatalf("renamed column select=%v", got)
	}
	schema, _ := db.TableSchema("ren_t")
	if schema.Indexes[0].Columns[0] != "x" {
		t.Fatalf("index column after rename=%v", schema.Indexes)
	}
	if !strings.Contains(schema.CheckSQL[0], "x") {
		t.Fatalf("check expression after rename=%v", schema.CheckSQL)
	}
	if _, err := db.Exec(`INSERT INTO ren_t VALUES (2, -1, 0)`); err == nil {
		t.Fatalf("check constraint should still reject negative x")
	}

	// Rename index and visibility toggles.
	testExec(t, db, `ALTER TABLE ren_t RENAME INDEX idx_a TO idx_x`)
	testExec(t, db, `ALTER TABLE ren_t ALTER INDEX idx_x INVISIBLE`)
	rs := testQuery(t, db, `SHOW INDEX FROM ren_t`)
	found := false
	for _, row := range rs.Rows {
		if asStr(row[2]) == "idx_x" {
			found = true
			if asStr(row[13]) != "NO" {
				t.Fatalf("invisible index Visible=%v", row[13])
			}
		}
	}
	if !found {
		t.Fatalf("renamed index not in SHOW INDEX: %v", rs.Rows)
	}
	if got := showCreateTableSQL(t, db, `SHOW CREATE TABLE ren_t`); !strings.Contains(got, "INVISIBLE") {
		t.Fatalf("SHOW CREATE missing INVISIBLE: %s", got)
	}
	testExec(t, db, `ALTER TABLE ren_t ALTER INDEX idx_x VISIBLE`)
	rs = testQuery(t, db, `SHOW INDEX FROM ren_t`)
	for _, row := range rs.Rows {
		if asStr(row[2]) == "idx_x" && asStr(row[13]) != "YES" {
			t.Fatalf("visible index Visible=%v", row[13])
		}
	}

	// DROP CHECK removes the named constraint.
	testExec(t, db, `ALTER TABLE ren_t DROP CHECK chk_a`)
	if _, err := db.Exec(`INSERT INTO ren_t VALUES (2, -1, 0)`); err != nil {
		t.Fatalf("insert after DROP CHECK: %v", err)
	}

	// DROP COLUMN cleans up indexes/unique groups.
	testExec(t, db, `CREATE TABLE dropc (id INT PRIMARY KEY, a INT, b INT, KEY idx_a (a), UNIQUE KEY uq_ab (a, b))`)
	testExec(t, db, `ALTER TABLE dropc DROP COLUMN a`)
	testExec(t, db, `INSERT INTO dropc VALUES (1, 10)`)
	if _, err := db.Exec(`INSERT INTO dropc VALUES (2, 10)`); err == nil {
		t.Fatalf("unique constraint on b should survive drop of a")
	}
	rs = testQuery(t, db, `SHOW INDEX FROM dropc`)
	for _, row := range rs.Rows {
		if asStr(row[2]) == "idx_a" {
			t.Fatalf("dropped column index remains: %v", rs.Rows)
		}
	}

	// DROP COLUMN in a FK fails with 1828.
	testExec(t, db, `CREATE TABLE fk_p (id INT PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE fk_c (id INT PRIMARY KEY, pid INT, CONSTRAINT fk_cp FOREIGN KEY (pid) REFERENCES fk_p(id))`)
	if _, err := db.Exec(`ALTER TABLE fk_c DROP COLUMN pid`); err == nil || diagCodeOf(err) != 1828 {
		t.Fatalf("drop FK column err=%v code=%d", err, diagCodeOf(err))
	}
	if _, err := db.Exec(`ALTER TABLE fk_p DROP COLUMN id`); err == nil || diagCodeOf(err) != 1828 {
		t.Fatalf("drop referenced column err=%v code=%d", err, diagCodeOf(err))
	}
	// DROP TABLE parent fails while child exists (3730), but dropping both succeeds.
	if _, err := db.Exec(`DROP TABLE fk_p`); err == nil || diagCodeOf(err) != 3730 {
		t.Fatalf("drop referenced table err=%v code=%d", err, diagCodeOf(err))
	}
	testExec(t, db, `DROP TABLE fk_c, fk_p`)

	// DROP CONSTRAINT handles FK and check constraints.
	testExec(t, db, `CREATE TABLE cons_p (id INT PRIMARY KEY)`)
	testExec(t, db, `CREATE TABLE cons_c (id INT PRIMARY KEY, pid INT, CONSTRAINT ck_pid CHECK (pid > 0), CONSTRAINT fk_cons FOREIGN KEY (pid) REFERENCES cons_p(id))`)
	testExec(t, db, `ALTER TABLE cons_c DROP CONSTRAINT fk_cons`)
	if _, err := db.Exec(`INSERT INTO cons_c VALUES (1, 999)`); err != nil {
		t.Fatalf("insert after dropping FK: %v", err)
	}
	testExec(t, db, `ALTER TABLE cons_c DROP CONSTRAINT ck_pid`)
	testExec(t, db, `INSERT INTO cons_c VALUES (2, -5)`)
}

func showCreateTableSQL(t *testing.T, db *DB, sql string) string {
	t.Helper()
	rs := testQuery(t, db, sql)
	if len(rs.Rows) != 1 || len(rs.Rows[0]) < 2 {
		t.Fatalf("%s rows=%v", sql, rs.Rows)
	}
	return normStr(rs.Rows[0][1])
}
