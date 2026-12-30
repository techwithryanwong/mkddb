package mkddb

import (
	"testing"
)

func TestSubpartitionMetadataAndFiltering(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE subp (id INT PRIMARY KEY, v INT)
		PARTITION BY RANGE (id) SUBPARTITION BY HASH (v) SUBPARTITIONS 2 (
			PARTITION p0 VALUES LESS THAN (10),
			PARTITION p1 VALUES LESS THAN (MAXVALUE)
		)`)
	testExec(t, db, `INSERT INTO subp VALUES (1, 2), (2, 3), (11, 4), (12, 5)`)
	rs := testQuery(t, db, `SELECT PARTITION_NAME, SUBPARTITION_NAME, PARTITION_ORDINAL_POSITION,
		SUBPARTITION_ORDINAL_POSITION, PARTITION_METHOD, SUBPARTITION_METHOD
		FROM information_schema.PARTITIONS WHERE TABLE_NAME = 'subp'
		ORDER BY PARTITION_ORDINAL_POSITION, SUBPARTITION_ORDINAL_POSITION`)
	if len(rs.Rows) != 4 {
		t.Fatalf("subpartition rows=%v", rs.Rows)
	}
	if asStr(rs.Rows[0][0]) != "p0" || asStr(rs.Rows[0][1]) != "p0sp0" || asStr(rs.Rows[0][4]) != "RANGE" {
		t.Fatalf("first subpartition row=%v", rs.Rows[0])
	}
	if asStr(rs.Rows[0][1]) != "p0sp0" || asStr(rs.Rows[1][1]) != "p0sp1" ||
		asStr(rs.Rows[2][1]) != "p1sp0" || asStr(rs.Rows[3][1]) != "p1sp1" {
		t.Fatalf("auto subpartition names=%v", rs.Rows)
	}
	if asStr(rs.Rows[0][5]) != "HASH" {
		t.Fatalf("subpartition method=%v", rs.Rows[0][5])
	}
	// Hash subpartition selection: v=2 -> p0sp0, v=3 -> p0sp1.
	rs = testQuery(t, db, `SELECT id FROM subp PARTITION(p0sp1) ORDER BY id`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("p0sp1 rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM subp PARTITION(p0) ORDER BY id`)
	if len(rs.Rows) != 2 {
		t.Fatalf("p0 rows=%v", rs.Rows)
	}

	// Explicit LIST subpartitions.
	testExec(t, db, `CREATE TABLE subp_list (id INT PRIMARY KEY, v INT)
		PARTITION BY RANGE (id) SUBPARTITION BY LIST (v) (
			PARTITION p0 VALUES LESS THAN (10) (
				SUBPARTITION sp0 VALUES IN (1, 2),
				SUBPARTITION sp1 VALUES IN (3, 4)
			),
			PARTITION p1 VALUES LESS THAN (MAXVALUE) (
				SUBPARTITION sp2 VALUES IN (5)
			)
		)`)
	testExec(t, db, `INSERT INTO subp_list VALUES (1, 1), (2, 3), (11, 5)`)
	rs = testQuery(t, db, `SELECT id FROM subp_list PARTITION(sp0)`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 1 {
		t.Fatalf("sp0 rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM subp_list PARTITION(sp2)`)
	if asI64(t, rs.Rows[0][0]) != 1 {
		t.Fatalf("sp2 count=%v", rs.Rows)
	}
	rows := testQuery(t, db, `SELECT SUBPARTITION_NAME, SUBPARTITION_DESCRIPTION FROM information_schema.PARTITIONS WHERE TABLE_NAME = 'subp_list' ORDER BY SUBPARTITION_ORDINAL_POSITION`)
	if len(rows.Rows) != 3 || asStr(rows.Rows[0][0]) != "sp0" || asStr(rows.Rows[0][1]) != "1, 2" && asStr(rows.Rows[0][1]) != "1,2" {
		t.Fatalf("explicit subpartition rows=%v", rows.Rows)
	}
}

func TestAdvancedPartitionAlterDDL(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE adv (id INT PRIMARY KEY, v INT)
		PARTITION BY RANGE (id) (
			PARTITION p0 VALUES LESS THAN (10),
			PARTITION p1 VALUES LESS THAN (MAXVALUE)
		)`)
	testExec(t, db, `INSERT INTO adv VALUES (3, 30), (7, 70), (20, 200)`)

	// REORGANIZE splits a partition.
	testExec(t, db, `ALTER TABLE adv REORGANIZE PARTITION p0 INTO (
		PARTITION p0a VALUES LESS THAN (5),
		PARTITION p0b VALUES LESS THAN (10)
	)`)
	rs := testQuery(t, db, `SELECT partition_name FROM information_schema.partitions WHERE table_name = 'adv' ORDER BY partition_ordinal_position`)
	if len(rs.Rows) != 3 || asStr(rs.Rows[0][0]) != "p0a" || asStr(rs.Rows[1][0]) != "p0b" || asStr(rs.Rows[2][0]) != "p1" {
		t.Fatalf("reorganize partitions=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM adv PARTITION(p0a)`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 3 {
		t.Fatalf("p0a rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT id FROM adv PARTITION(p0b)`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 7 {
		t.Fatalf("p0b rows=%v", rs.Rows)
	}

	// HASH COALESCE reduces partition count.
	testExec(t, db, `CREATE TABLE ahash (id INT PRIMARY KEY)
		PARTITION BY HASH (id) PARTITIONS 4`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM information_schema.partitions WHERE table_name = 'ahash'`)
	if asI64(t, rs.Rows[0][0]) != 4 {
		t.Fatalf("initial hash partitions=%v", rs.Rows)
	}
	testExec(t, db, `ALTER TABLE ahash COALESCE PARTITION 1`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM information_schema.partitions WHERE table_name = 'ahash'`)
	if asI64(t, rs.Rows[0][0]) != 3 {
		t.Fatalf("coalesced hash partitions=%v", rs.Rows)
	}
	if _, err := db.Exec(`ALTER TABLE ahash COALESCE PARTITION 9`); err == nil {
		t.Fatalf("expected coalesce too many partitions error")
	}

	// Repartition with ALTER TABLE ... PARTITION BY.
	testExec(t, db, `ALTER TABLE ahash PARTITION BY LIST (id) (
		PARTITION pa VALUES IN (1),
		PARTITION pb VALUES IN (2)
	)`)
	rs = testQuery(t, db, `SELECT partition_method FROM information_schema.partitions WHERE table_name = 'ahash' AND partition_name = 'pa'`)
	if len(rs.Rows) != 1 || asStr(rs.Rows[0][0]) != "LIST" {
		t.Fatalf("repartition method=%v", rs.Rows)
	}

	// REMOVE PARTITIONING clears metadata while preserving rows.
	testExec(t, db, `ALTER TABLE adv REMOVE PARTITIONING`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM information_schema.partitions WHERE table_name = 'adv'`)
	if asI64(t, rs.Rows[0][0]) != 0 {
		t.Fatalf("partitions after remove=%v", rs.Rows)
	}
	if got := mustQueryOne(t, db, `SELECT COUNT(*) FROM adv`); got != int64(3) {
		t.Fatalf("rows after remove partitioning=%v", got)
	}

	// ADD PARTITION with auto-generated HASH subpartitions.
	testExec(t, db, `CREATE TABLE asub (id INT PRIMARY KEY, v INT)
		PARTITION BY RANGE (id) SUBPARTITION BY HASH (v) SUBPARTITIONS 2 (
			PARTITION p0 VALUES LESS THAN (10)
		)`)
	testExec(t, db, `ALTER TABLE asub ADD PARTITION (PARTITION p1 VALUES LESS THAN (MAXVALUE))`)
	rs = testQuery(t, db, `SELECT SUBPARTITION_NAME FROM information_schema.partitions WHERE table_name = 'asub' AND PARTITION_NAME = 'p1' ORDER BY SUBPARTITION_ORDINAL_POSITION`)
	if len(rs.Rows) != 2 || asStr(rs.Rows[0][0]) != "p1sp0" || asStr(rs.Rows[1][0]) != "p1sp1" {
		t.Fatalf("added partition subparts=%v", rs.Rows)
	}
}
