package mkddb

import (
	"math"
	"path/filepath"
	"strings"
	"testing"
)

func TestICUCollationWeightsAndLocales(t *testing.T) {
	db := testDB(t)

	queries := []struct {
		sql  string
		want any
	}{
		{`SELECT _utf8mb4'ß' COLLATE utf8mb4_0900_ai_ci = 'ss'`, true},
		{`SELECT _utf8mb4'æ' = 'ae' COLLATE utf8mb4_0900_ai_ci`, true},
		{`SELECT _utf8mb4'œ' = 'oe' COLLATE utf8mb4_0900_ai_ci`, true},
		{`SELECT _utf8mb4'ø' = 'o' COLLATE utf8mb4_0900_ai_ci`, true},
		{`SELECT _utf8mb4'ß' = 'ss' COLLATE utf8mb4_general_ci`, false},
		{`SELECT _utf8mb4'ß' = 'ss' COLLATE utf8mb4_unicode_ci`, true},
		{`SELECT _utf8mb4'æ' = 'ae' COLLATE utf8mb4_unicode_ci`, false},
		{`SELECT _utf8mb4'æ' = 'ae' COLLATE utf8mb4_unicode_520_ci`, true},
		{`SELECT _utf8mb4'é' COLLATE utf8mb4_0900_as_ci = 'e'`, false},
		{`SELECT _utf8mb4'é' COLLATE utf8mb4_0900_ai_ci = 'E'`, true},
		{`SELECT _utf8mb4'é' COLLATE utf8mb4_0900_as_ci = 'É'`, true},
		{`SELECT _utf8mb4'é' COLLATE utf8mb4_0900_as_cs = 'É'`, false},
		{`SELECT _utf8mb4'ä' COLLATE utf8mb4_sv_0900_ai_ci > 'z'`, true},
		{`SELECT _utf8mb4'å' COLLATE utf8mb4_da_0900_ai_ci > 'z'`, true},
		{`SELECT _utf8mb4'ch' COLLATE utf8mb4_cs_0900_ai_ci > 'h'`, true},
		{`SELECT _utf8mb4'ch' COLLATE utf8mb4_cs_0900_ai_ci < 'i'`, true},
		{`SELECT _utf8mb4'ch' COLLATE utf8mb4_0900_ai_ci < 'i'`, true},
		{`SELECT _utf8mb4'ä' COLLATE utf8mb4_de_pb_0900_ai_ci = 'ae'`, true},
		{`SELECT _utf8mb4'i' COLLATE utf8mb4_tr_0900_ai_ci = 'I'`, false},
		{`SELECT _utf8mb4'ı' COLLATE utf8mb4_tr_0900_ai_ci = 'I'`, true},
		{`SELECT _utf8mb4'İ' COLLATE utf8mb4_tr_0900_ai_ci = 'i'`, true},
		{`SELECT _utf8mb4'ł' COLLATE utf8mb4_pl_0900_ai_ci > 'l'`, true},
		{`SELECT _utf8mb4'ł' COLLATE utf8mb4_pl_0900_ai_ci < 'm'`, true},
		{`SELECT _utf8mb4'å' COLLATE utf8mb4_0900_ai_ci = 'a'`, true},
		{`SELECT _utf8mb4'ß' COLLATE utf8mb4_0900_ai_ci LIKE 'ß'`, true},
		{`SELECT _utf8mb4'ß' COLLATE utf8mb4_0900_ai_ci LIKE 'ss'`, false},
		{`SELECT _utf8mb4'é' COLLATE utf8mb4_0900_ai_ci LIKE 'e'`, true},
		{`SELECT _utf8mb4'é' COLLATE utf8mb4_0900_as_ci LIKE 'e'`, false},
		{`SELECT _utf8mb4'α' COLLATE utf8mb4_0900_ai_ci = 'Α'`, true},
		{`SELECT _utf8mb4'д' COLLATE utf8mb4_0900_ai_ci = 'Д'`, true},
		{`SELECT HEX(WEIGHT_STRING(_utf8mb4'a' COLLATE utf8mb4_0900_ai_ci))`, "1C47"},
		{`SELECT HEX(WEIGHT_STRING(_utf8mb4'a' COLLATE utf8mb4_0900_as_ci))`, "1C4700000020"},
		{`SELECT HEX(WEIGHT_STRING(_utf8mb4'a' COLLATE utf8mb4_0900_as_cs))`, "1C470000002000000002"},
		{`SELECT HEX(WEIGHT_STRING(_utf8mb4'é' COLLATE utf8mb4_0900_as_cs))`, "1CAA000000200024000000020002"},
		{`SELECT HEX(WEIGHT_STRING(_utf8mb4'ch' COLLATE utf8mb4_cs_0900_ai_ci))`, "1D1854A5"},
		{`SELECT HEX(WEIGHT_STRING(_utf8mb4'a' COLLATE utf8mb4_general_ci))`, "0041"},
		{`SELECT HEX(WEIGHT_STRING(_utf8mb4'a ' COLLATE utf8mb4_general_ci AS CHAR(4)))`, "0041002000200020"},
		{`SELECT HEX(WEIGHT_STRING(_utf8mb4'abc' COLLATE utf8mb4_general_ci AS CHAR(2)))`, "00410042"},
		{`SELECT HEX(WEIGHT_STRING(_utf8mb4'a' COLLATE utf8mb4_unicode_ci))`, "0E33"},
		{`SELECT HEX(WEIGHT_STRING(_utf8mb4'ß' COLLATE utf8mb4_unicode_ci))`, "0FEA0FEA"},
		{`SELECT HEX(WEIGHT_STRING(_latin1'a' COLLATE latin1_swedish_ci))`, "41"},
		{`SELECT HEX(WEIGHT_STRING(_latin1'ä' COLLATE latin1_swedish_ci))`, "5C"},
		{`SELECT _latin1'ä' COLLATE latin1_swedish_ci > _latin1'z'`, true},
		{`SELECT _latin1'å' COLLATE latin1_swedish_ci > _latin1'z'`, true},
		{`SELECT _latin1'A' COLLATE latin1_general_cs < _latin1'a'`, true},
		{`SELECT _utf8mb4'a' COLLATE utf8mb4_bin = _utf8mb4'a '`, true},
		{`SELECT _utf8mb4'a' COLLATE utf8mb4_0900_bin = _utf8mb4'a '`, false},
	}
	for _, c := range queries {
		got, err := db.Query(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if len(got.Rows) != 1 || len(got.Rows[0]) == 0 {
			t.Fatalf("%s: no rows", c.sql)
		}
		v := got.Rows[0][0]
		switch want := c.want.(type) {
		case bool:
			b, ok := v.(bool)
			if !ok || b != want {
				t.Fatalf("%s = %#v (%T), want %v", c.sql, v, v, want)
			}
		case string:
			s := asText(v)
			if s != want {
				t.Fatalf("%s = %q, want %q", c.sql, s, want)
			}
		}
	}

	// ORDER BY under locale collations and grouping equivalence.
	testExec(t, db, `CREATE TABLE collsv (id INT PRIMARY KEY, s VARCHAR(16) COLLATE utf8mb4_sv_0900_ai_ci)`)
	testExec(t, db, `INSERT INTO collsv VALUES (1,'z'),(2,'ä'),(3,'a'),(4,'ö'),(5,'å')`)
	rs := testQuery(t, db, `SELECT s FROM collsv ORDER BY s, id`)
	got := asStr(rs.Rows[0][0]) + "," + asStr(rs.Rows[1][0]) + "," + asStr(rs.Rows[2][0]) + "," + asStr(rs.Rows[3][0]) + "," + asStr(rs.Rows[4][0])
	if got != "a,z,å,ä,ö" {
		t.Fatalf("swedish order=%s", got)
	}
	testExec(t, db, `CREATE TABLE collgrp (s VARCHAR(16) COLLATE utf8mb4_0900_ai_ci)`)
	testExec(t, db, `INSERT INTO collgrp VALUES ('ß'),('ss')`)
	if n := asI64(t, mustQueryOne(t, db, `SELECT COUNT(DISTINCT s) FROM collgrp`)); n != 1 {
		t.Fatalf("distinct ß/ss=%d", n)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM collgrp GROUP BY s`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("group ß/ss=%v", rs.Rows)
	}
}

func TestRoutineAndUDFMetadata(t *testing.T) {
	db := testDB(t)

	// Stored routine characteristics and metadata.
	testExec(t, db, `CREATE FUNCTION rf(x INT) RETURNS INT DETERMINISTIC READS SQL DATA SQL SECURITY INVOKER COMMENT 'hi' RETURN x + 1`)
	sc := asText(testQuery(t, db, `SHOW CREATE FUNCTION rf`).Rows[0][0])
	for _, want := range []string{"FUNCTION `rf`(x INT) RETURNS int", "DETERMINISTIC", "READS SQL DATA", "SQL SECURITY INVOKER", "COMMENT 'hi'", "RETURN x + 1"} {
		if !strings.Contains(sc, want) {
			t.Fatalf("show create function missing %q:\n%s", want, sc)
		}
	}
	rs := testQuery(t, db, `SELECT IS_DETERMINISTIC, SQL_DATA_ACCESS, SECURITY_TYPE, ROUTINE_COMMENT, DTD_IDENTIFIER FROM information_schema.ROUTINES WHERE ROUTINE_NAME='rf'`)
	if len(rs.Rows) != 1 || asStr(rs.Rows[0][0]) != "YES" || asStr(rs.Rows[0][1]) != "READS SQL DATA" || asStr(rs.Rows[0][2]) != "INVOKER" || asStr(rs.Rows[0][3]) != "hi" || asStr(rs.Rows[0][4]) != "int" {
		t.Fatalf("ROUTINES rf=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT ORDINAL_POSITION, PARAMETER_MODE, PARAMETER_NAME, DTD_IDENTIFIER FROM information_schema.PARAMETERS WHERE SPECIFIC_NAME='rf' ORDER BY ORDINAL_POSITION`)
	if len(rs.Rows) != 2 || asI64(t, rs.Rows[0][0]) != 0 || rs.Rows[0][1] != nil || asI64(t, rs.Rows[1][0]) != 1 || asStr(rs.Rows[1][1]) != "IN" || asStr(rs.Rows[1][2]) != "x" {
		t.Fatalf("PARAMETERS rf=%v", rs.Rows)
	}
	testExec(t, db, `ALTER FUNCTION rf COMMENT 'changed' SQL SECURITY DEFINER`)
	sc = asText(testQuery(t, db, `SHOW CREATE FUNCTION rf`).Rows[0][0])
	if !strings.Contains(sc, "COMMENT 'changed'") || strings.Contains(sc, "SQL SECURITY") {
		t.Fatalf("after alter show create:\n%s", sc)
	}
	if _, err := db.Exec(`ALTER FUNCTION rf DETERMINISTIC`); err == nil || diagCode(err) != 1064 {
		t.Fatalf("ALTER DETERMINISTIC err=%v code=%d", err, diagCode(err))
	}
	if _, err := db.Exec(`CREATE FUNCTION rf(x INT) RETURNS INT DETERMINISTIC RETURN 1`); err == nil || diagCode(err) != 1304 || !strings.Contains(err.Error(), "FUNCTION rf already exists") {
		t.Fatalf("duplicate function err=%v", err)
	}
	if st := testQuery(t, db, `SHOW FUNCTION STATUS WHERE Name = 'rf'`); len(st.Rows) != 1 || asStr(st.Rows[0][1]) != "rf" || asStr(st.Rows[0][2]) != "FUNCTION" {
		t.Fatalf("show function status=%v", st.Rows)
	}
	testExec(t, db, `CREATE PROCEDURE rp(IN a INT, OUT b INT) NO SQL BEGIN SET b = a; END`)
	ps := asText(testQuery(t, db, `SHOW CREATE PROCEDURE rp`).Rows[0][0])
	if !strings.Contains(ps, "PROCEDURE `rp`(IN a INT, OUT b INT)") || !strings.Contains(ps, "NO SQL") {
		t.Fatalf("show create procedure:\n%s", ps)
	}
	if n := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM information_schema.ROUTINES WHERE ROUTINE_NAME='rp' AND IS_DETERMINISTIC='NO' AND SQL_DATA_ACCESS='NO SQL'`)); n != 1 {
		t.Fatalf("ROUTINES rp count=%d", n)
	}
	dbName := baseDirName(db.dir)
	testExec(t, db, `CREATE DEFINER='app'@'localhost' PROCEDURE rdef() BEGIN SET @x = 1; END`)
	if dsc := asText(testQuery(t, db, `SHOW CREATE PROCEDURE rdef`).Rows[0][0]); !strings.Contains(dsc, "DEFINER=`app`@`localhost`") {
		t.Fatalf("show create definer=%q", dsc)
	}
	if got := testQuery(t, db, `SELECT DEFINER FROM information_schema.ROUTINES WHERE ROUTINE_NAME='rdef'`); len(got.Rows) != 1 || asStr(got.Rows[0][0]) != "app@localhost" {
		t.Fatalf("ROUTINES definer=%v", got.Rows)
	}
	testExec(t, db, `DROP PROCEDURE rdef`)
	if _, err := db.Exec(`DROP FUNCTION rp`); err == nil || diagCode(err) != 1305 || !strings.Contains(err.Error(), "FUNCTION "+dbName+".rp does not exist") {
		t.Fatalf("drop function on procedure err=%v", err)
	}
	if _, err := db.Exec(`DROP PROCEDURE rf`); err == nil || diagCode(err) != 1305 || !strings.Contains(err.Error(), "PROCEDURE "+dbName+".rf does not exist") {
		t.Fatalf("drop procedure on function err=%v", err)
	}
	testExec(t, db, `DROP FUNCTION IF EXISTS nope`)
	if _, err := db.Query(`SHOW CREATE FUNCTION nope2`); err == nil || diagCode(err) != 1305 {
		t.Fatalf("show create missing err=%v", err)
	}

	// UDF SONAME parsing, errors, metadata, invocation.
	testExec(t, db, `CREATE FUNCTION myudf RETURNS INT SONAME 'myudf.so'`)
	testExec(t, db, `CREATE AGGREGATE FUNCTION myagg RETURNS REAL SONAME 'myagg.so'`)
	funcs := testQuery(t, db, `SELECT name, ret, dl, type FROM mysql.func ORDER BY name`)
	if len(funcs.Rows) != 2 || asStr(funcs.Rows[0][0]) != "myagg" || asI64(t, funcs.Rows[0][1]) != 1 || asStr(funcs.Rows[0][2]) != "myagg.so" || asStr(funcs.Rows[0][3]) != "aggregate" {
		t.Fatalf("mysql.func=%v", funcs.Rows)
	}
	if funcs.Rows[1][0] != "myudf" || asI64(t, funcs.Rows[1][1]) != 2 || asStr(funcs.Rows[1][3]) != "function" {
		t.Fatalf("mysql.func myudf=%v", funcs.Rows[1])
	}
	if sc := asText(testQuery(t, db, `SHOW CREATE FUNCTION myagg`).Rows[0][0]); !strings.Contains(sc, "AGGREGATE FUNCTION") || !strings.Contains(sc, "SONAME 'myagg.so'") {
		t.Fatalf("show create udf=%q", sc)
	}
	if _, err := db.Exec(`CREATE FUNCTION myudf RETURNS INT SONAME 'x.so'`); err == nil || diagCode(err) != 1125 {
		t.Fatalf("duplicate udf err=%v code=%d", err, diagCode(err))
	}
	for _, bad := range []string{
		`CREATE FUNCTION badudf RETURNS VARCHAR(10) SONAME 'x.so'`,
		`CREATE FUNCTION badudf() RETURNS INT SONAME 'x.so'`,
		`CREATE FUNCTION compat.badudf RETURNS INT SONAME 'x.so'`,
		`CREATE FUNCTION badudf RETURNS INT SONAME 'x.so' COMMENT 'x'`,
	} {
		if _, err := db.Exec(bad); err == nil || diagCode(err) != 1064 {
			t.Fatalf("%s err=%v code=%d", bad, err, diagCode(err))
		}
	}
	if _, err := db.Query(`SELECT myudf(2)`); err == nil || diagCode(err) != 1126 {
		t.Fatalf("unregistered udf err=%v code=%d", err, diagCode(err))
	}
	RegisterUDF("myudf", func(args []any) (any, error) { return int64(9), nil })
	defer UnregisterUDF("myudf")
	if got := asI64(t, mustQueryOne(t, db, `SELECT myudf(2)`)); got != 9 {
		t.Fatalf("udf result=%d", got)
	}
	testExec(t, db, `DROP FUNCTION myagg`)
	if _, err := db.Exec(`DROP FUNCTION missing`); err == nil || diagCode(err) != 1305 || !strings.Contains(err.Error(), "FUNCTION "+dbName+".missing does not exist") {
		t.Fatalf("drop missing err=%v", err)
	}
	testExec(t, db, `DROP FUNCTION myudf`)
}

func TestPhysicalPartitionOperationsErrors(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE pt (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))`)
	testExec(t, db, `INSERT INTO pt VALUES (1,1),(15,15)`)
	if _, err := db.Exec(`INSERT INTO pt VALUES (25,25)`); err == nil || diagCode(err) != 1526 || !strings.Contains(err.Error(), "Table has no partition for value 25") {
		t.Fatalf("no partition insert err=%v code=%d", err, diagCode(err))
	}
	if _, err := db.Query(`SELECT id FROM pt PARTITION(nope)`); err == nil || diagCode(err) != 1735 || !strings.Contains(err.Error(), "Unknown partition 'nope' in table 'pt'") {
		t.Fatalf("unknown select partition err=%v", err)
	}
	if _, err := db.Exec(`ALTER TABLE pt TRUNCATE PARTITION nope`); err == nil || diagCode(err) != 1735 {
		t.Fatalf("truncate unknown err=%v", err)
	}
	if _, err := db.Exec(`ALTER TABLE pt DROP PARTITION nope`); err == nil || diagCode(err) != 1507 {
		t.Fatalf("drop unknown err=%v", err)
	}
	if _, err := db.Exec(`ALTER TABLE pt DROP PARTITION p0, p1`); err == nil || diagCode(err) != 1508 {
		t.Fatalf("drop all err=%v", err)
	}
	if _, err := db.Exec(`ALTER TABLE pt REBUILD PARTITION nope`); err == nil || diagCode(err) != 1507 || !strings.Contains(err.Error(), "Error in list of partitions to REBUILD") {
		t.Fatalf("rebuild unknown err=%v", err)
	}
	if _, err := db.Exec(`ALTER TABLE pt EXCHANGE PARTITION nope WITH TABLE other`); err == nil || diagCode(err) != 1735 {
		t.Fatalf("exchange unknown err=%v", err)
	}
	// Non-partitioned management operations.
	testExec(t, db, `CREATE TABLE nop (id INT PRIMARY KEY)`)
	for _, q := range []string{
		`ALTER TABLE nop TRUNCATE PARTITION p0`,
		`ALTER TABLE nop DROP PARTITION p0`,
		`ALTER TABLE nop ADD PARTITION (PARTITION p0 VALUES LESS THAN (10))`,
		`ALTER TABLE nop REORGANIZE PARTITION p0 INTO (PARTITION p1 VALUES LESS THAN (10))`,
		`ALTER TABLE nop REBUILD PARTITION p0`,
	} {
		if _, err := db.Exec(q); err == nil || diagCode(err) != 1505 {
			t.Fatalf("%s err=%v code=%d", q, err, diagCode(err))
		}
	}
	if _, err := db.Query(`SELECT * FROM nop PARTITION(p0)`); err == nil || diagCode(err) != 1747 {
		t.Fatalf("nonpartitioned select partition err=%v", err)
	}
	// HASH operations.
	testExec(t, db, `CREATE TABLE hp (id INT PRIMARY KEY) PARTITION BY HASH (id) PARTITIONS 2`)
	if _, err := db.Exec(`ALTER TABLE hp DROP PARTITION p0`); err == nil || diagCode(err) != 1512 {
		t.Fatalf("hash drop err=%v", err)
	}
	if _, err := db.Exec(`ALTER TABLE hp COALESCE PARTITION 2`); err == nil || diagCode(err) != 1508 {
		t.Fatalf("hash coalesce all err=%v", err)
	}
	testExec(t, db, `CREATE TABLE rp (id INT PRIMARY KEY) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10))`)
	if _, err := db.Exec(`ALTER TABLE rp COALESCE PARTITION 1`); err == nil || diagCode(err) != 1509 {
		t.Fatalf("range coalesce err=%v", err)
	}
	// Exchange structure / partitioned-target errors.
	testExec(t, db, `CREATE TABLE other (id INT PRIMARY KEY, v INT)`)
	testExec(t, db, `CREATE TABLE otherdiff (id INT PRIMARY KEY, v BIGINT)`)
	testExec(t, db, `CREATE TABLE otherp (id INT PRIMARY KEY, v INT) PARTITION BY HASH (id) PARTITIONS 2`)
	if _, err := db.Exec(`ALTER TABLE pt EXCHANGE PARTITION p0 WITH TABLE otherdiff`); err == nil || diagCode(err) != 1736 {
		t.Fatalf("exchange diff err=%v", err)
	}
	if _, err := db.Exec(`ALTER TABLE pt EXCHANGE PARTITION p0 WITH TABLE otherp`); err == nil || diagCode(err) != 1732 || !strings.Contains(err.Error(), "partitioned: 'otherp'") {
		t.Fatalf("exchange partitioned err=%v", err)
	}
	testExec(t, db, `INSERT INTO other VALUES (15, 15)`)
	if _, err := db.Exec(`ALTER TABLE pt EXCHANGE PARTITION p0 WITH TABLE other`); err == nil || diagCode(err) != 1737 || !strings.Contains(err.Error(), "Found a row that does not match the partition") {
		t.Fatalf("exchange nonmatching err=%v", err)
	}
	// INSERT PARTITION clause.
	if _, err := db.Exec(`INSERT INTO pt PARTITION(p0) VALUES (15, 99)`); err == nil || diagCode(err) != 1748 {
		t.Fatalf("insert partition mismatch err=%v", err)
	}
	if _, err := db.Exec(`INSERT INTO pt PARTITION(nope) VALUES (2, 2)`); err == nil || diagCode(err) != 1735 {
		t.Fatalf("insert partition unknown err=%v", err)
	}
	testExec(t, db, `INSERT INTO pt PARTITION(p0) VALUES (5, 50)`)
	testExec(t, db, `INSERT INTO pt PARTITION(p0, p1) VALUES (6, 60)`)
	// UPDATE/DELETE PARTITION filters.
	testExec(t, db, `UPDATE pt PARTITION(p1) SET v = 999 WHERE id = 1`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT v FROM pt WHERE id = 1`)); got != 1 {
		t.Fatalf("update wrong partition changed v=%d", got)
	}
	testExec(t, db, `UPDATE pt PARTITION(p0) SET v = 55 WHERE id = 5`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT v FROM pt WHERE id = 5`)); got != 55 {
		t.Fatalf("update p0 v=%d", got)
	}
	testExec(t, db, `DELETE FROM pt PARTITION(p1) WHERE id = 5`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM pt WHERE id = 5`)); got != 1 {
		t.Fatalf("delete wrong partition count=%d", got)
	}
	testExec(t, db, `DELETE FROM pt PARTITION(p1) WHERE id = 15`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM pt WHERE id = 15`)); got != 0 {
		t.Fatalf("delete p1 count=%d", got)
	}
	testExec(t, db, `DELETE FROM pt PARTITION(p0) WHERE id = 6`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT COUNT(*) FROM pt WHERE id = 6`)); got != 0 {
		t.Fatalf("delete p0 count=%d", got)
	}
	// RANGE COLUMNS with multiple tuple columns.
	testExec(t, db, `CREATE TABLE rc2 (id INT NOT NULL, v INT NOT NULL, PRIMARY KEY(id, v)) PARTITION BY RANGE COLUMNS (id, v) (PARTITION p0 VALUES LESS THAN (10, 10), PARTITION p1 VALUES LESS THAN (MAXVALUE, MAXVALUE))`)
	testExec(t, db, `INSERT INTO rc2 VALUES (5,5),(10,5),(10,15)`)
	if got := testQuery(t, db, `SELECT id, v FROM rc2 PARTITION(p0) ORDER BY id, v`); len(got.Rows) != 2 || asI64(t, got.Rows[1][0]) != 10 || asI64(t, got.Rows[1][1]) != 5 {
		t.Fatalf("range columns p0=%v", got.Rows)
	}
	if got := testQuery(t, db, `SELECT id, v FROM rc2 PARTITION(p1)`); len(got.Rows) != 1 || asI64(t, got.Rows[0][1]) != 15 {
		t.Fatalf("range columns p1=%v", got.Rows)
	}
	// LIST COLUMNS with multiple tuple columns.
	testExec(t, db, `CREATE TABLE lc2 (a VARCHAR(4) NOT NULL, b INT NOT NULL, PRIMARY KEY(a, b)) PARTITION BY LIST COLUMNS (a, b) (PARTITION p0 VALUES IN (('a',1),('b',2)), PARTITION p1 VALUES IN (('c',3)))`)
	testExec(t, db, `INSERT INTO lc2 VALUES ('a',1),('b',2),('c',3)`)
	if got := testQuery(t, db, `SELECT COUNT(*) FROM lc2 PARTITION(p0)`); asI64(t, got.Rows[0][0]) != 2 {
		t.Fatalf("list columns p0=%v", got.Rows)
	}
	if _, err := db.Exec(`INSERT INTO lc2 VALUES ('a',2)`); err == nil || diagCode(err) != 1526 {
		t.Fatalf("list columns multi mismatch err=%v", err)
	}
	// LIST COLUMNS and no-partition error message.
	testExec(t, db, `CREATE TABLE lc (id VARCHAR(8) NOT NULL, v INT, PRIMARY KEY(id)) PARTITION BY LIST COLUMNS (id) (PARTITION p0 VALUES IN ('a','b'), PARTITION p1 VALUES IN ('c'))`)
	testExec(t, db, `INSERT INTO lc VALUES ('a',1)`)
	if _, err := db.Exec(`INSERT INTO lc VALUES ('x',1)`); err == nil || diagCode(err) != 1526 || !strings.Contains(err.Error(), "from column_list") {
		t.Fatalf("list columns insert err=%v", err)
	}
	// SHOW CREATE formatting.
	sc := asText(testQuery(t, db, `SHOW CREATE TABLE pt`).Rows[0][1])
	for _, want := range []string{"/*!50100 PARTITION BY RANGE (`id`)", "PARTITION p0 VALUES LESS THAN (10) ENGINE = InnoDB", "PARTITION p1 VALUES LESS THAN (20) ENGINE = InnoDB"} {
		if !strings.Contains(sc, want) {
			t.Fatalf("show create pt missing %q:\n%s", want, sc)
		}
	}
	hc := asText(testQuery(t, db, `SHOW CREATE TABLE hp`).Rows[0][1])
	if !strings.Contains(hc, "PARTITION BY HASH (`id`)") || !strings.Contains(hc, "PARTITIONS 2 */") {
		t.Fatalf("show create hp:\n%s", hc)
	}
	lcc := asText(testQuery(t, db, `SHOW CREATE TABLE lc`).Rows[0][1])
	if !strings.Contains(lcc, "/*!50500 PARTITION BY LIST  COLUMNS(`id`)") {
		t.Fatalf("show create lc:\n%s", lcc)
	}
}

func TestJSONBinaryTypeAndSchemaSemantics(t *testing.T) {
	db := testDB(t)

	types := []struct {
		sql  string
		want string
	}{
		{`SELECT JSON_TYPE('1')`, "INTEGER"},
		{`SELECT JSON_TYPE('1.0')`, "DOUBLE"},
		{`SELECT JSON_TYPE('1e2')`, "DOUBLE"},
		{`SELECT JSON_TYPE('-1')`, "INTEGER"},
		{`SELECT JSON_TYPE('18446744073709551615')`, "UNSIGNED INTEGER"},
		{`SELECT JSON_TYPE(CAST('1.0' AS JSON))`, "DOUBLE"},
		{`SELECT JSON_TYPE(CAST(1.23 AS JSON))`, "DECIMAL"},
		{`SELECT JSON_TYPE(CAST(CAST('1.23' AS DECIMAL(5,2)) AS JSON))`, "DECIMAL"},
		{`SELECT JSON_TYPE(JSON_EXTRACT(JSON_ARRAY(1.5), '$[0]'))`, "DECIMAL"},
		{`SELECT JSON_TYPE(JSON_EXTRACT(JSON_OBJECT('a', 1.0), '$.a'))`, "DECIMAL"},
		{`SELECT JSON_TYPE('true')`, "BOOLEAN"},
		{`SELECT JSON_TYPE('null')`, "NULL"},
		{`SELECT CAST('1.0' AS JSON)`, "1.0"},
		{`SELECT CAST('1e2' AS JSON)`, "100.0"},
		{`SELECT CAST('1e-7' AS JSON)`, "0.0000001"},
		{`SELECT JSON_OBJECT('f', 1.0, 'i', 1)`, `{"f": 1.0, "i": 1}`},
		{`SELECT JSON_ARRAY(1.5, 1, 18446744073709551615)`, `[1.5, 1, 18446744073709551615]`},
		{`SELECT JSON_VALUE('{"a":1}','$.a')`, "1"},
		{`SELECT JSON_VALUE('{"a":1.5}','$.a')`, "1.5"},
		{`SELECT JSON_PRETTY('{"aa":1,"b":2,"c":3}')`, "{\n  \"b\": 2,\n  \"c\": 3,\n  \"aa\": 1\n}"},
		{`SELECT JSON_PRETTY('[]')`, "[]"},
		{`SELECT JSON_SEARCH('["ABC","abc"]', 'all', 'abc')`, `["$[1]"]`},
		{`SELECT JSON_SEARCH('{"b":"x","a":"x","aa":"x"}', 'all', 'x')`, `["$.a", "$.b", "$.aa"]`},
		{`SELECT JSON_SEARCH('["abc","abb"]', 'one', 'ab%')`, `"$[0]"`},
		{`SELECT JSON_EXTRACT('{"a":[1,2,3]}', '$.a[last]')`, "3"},
		{`SELECT JSON_EXTRACT('{"a":[1,2,3]}', '$.a[last-1]')`, "2"},
		{`SELECT JSON_SET('{"a":[1,2,3]}', '$.a[last]', 9)`, `{"a": [1, 2, 9]}`},
		{`SELECT JSON_SET('{"a":[1,2,3]}', '$.a[last-1]', 9)`, `{"a": [1, 9, 3]}`},
		{`SELECT JSON_STORAGE_SIZE('{"a": 1}')`, "13"},
		{`SELECT JSON_STORAGE_SIZE('[1,2,3]')`, "14"},
		{`SELECT JSON_STORAGE_SIZE('{"a":1,"b":2}')`, "21"},
		{`SELECT JSON_STORAGE_SIZE('"abcdefghijklmnop"')`, "18"},
		{`SELECT JSON_STORAGE_SIZE('18446744073709551615')`, "9"},
		{`SELECT JSON_STORAGE_SIZE('-9223372036854775808')`, "9"},
	}
	for _, c := range types {
		got, err := db.Query(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if len(got.Rows) != 1 || len(got.Rows[0]) == 0 {
			t.Fatalf("%s: no rows", c.sql)
		}
		if s := asText(got.Rows[0][0]); s != c.want {
			t.Fatalf("%s = %q, want %q", c.sql, s, c.want)
		}
	}

	// JSON structural comparison and type ordering.
	bools := []struct {
		sql  string
		want bool
	}{
		{`SELECT CAST('1' AS JSON) = CAST('1.0' AS JSON)`, true},
		{`SELECT CAST('{"a":1,"b":2}' AS JSON) = CAST('{"b":2,"a":1}' AS JSON)`, true},
		{`SELECT CAST('{"a":1}' AS JSON) = CAST('{"a":1.0}' AS JSON)`, true},
		{`SELECT CAST('{"a":1,"b":2}' AS JSON) = CAST('{"a":1}' AS JSON)`, false},
		{`SELECT CAST('1' AS JSON) < CAST('"a"' AS JSON)`, true},
		{`SELECT CAST('"a"' AS JSON) < CAST('{}' AS JSON)`, true},
		{`SELECT CAST('{}' AS JSON) < CAST('[]' AS JSON)`, true},
		{`SELECT CAST('[]' AS JSON) < CAST('false' AS JSON)`, true},
		{`SELECT CAST('false' AS JSON) < CAST('true' AS JSON)`, true},
		{`SELECT CAST('null' AS JSON) < CAST('0' AS JSON)`, true},
		{`SELECT CAST('{"a":1,"b":2}' AS JSON) < CAST('{"a":1}' AS JSON)`, false},
		{`SELECT CAST('{"a":1}' AS JSON) < CAST('{"a":1,"b":2}' AS JSON)`, true},
		{`SELECT CAST('{"a":2}' AS JSON) < CAST('{"b":1}' AS JSON)`, true},
		{`SELECT CAST('{"b":1}' AS JSON) < CAST('{"a":2}' AS JSON)`, false},
		{`SELECT CAST('{"aa":1}' AS JSON) < CAST('{"b":2}' AS JSON)`, true},
		{`SELECT CAST('{"b":2}' AS JSON) < CAST('{"aa":1}' AS JSON)`, false},
		{`SELECT CAST('[1,2]' AS JSON) < CAST('[1,3]' AS JSON)`, true},
		{`SELECT CAST('[1,2]' AS JSON) < CAST('[1,2,0]' AS JSON)`, true},
		{`SELECT CAST('[1,2,0]' AS JSON) < CAST('[1,2]' AS JSON)`, false},
		{`SELECT CAST('"a"' AS JSON) = '"a"'`, false},
		{`SELECT JSON_EXTRACT('{"a":1}','$.a') = 1`, true},
		{`SELECT JSON_EXTRACT('{"a":1}','$.a') = '1'`, false},
		{`SELECT JSON_EXTRACT('{"a":"x"}','$.a') = 'x'`, true},
		{`SELECT CAST('{"a":1,"b":2}' AS JSON) = CAST('{"b":2,"a":1}' AS JSON)`, true},
		{`SELECT JSON_EXTRACT('{"a":1}','$.a') IN (1, '1', 2)`, true},
		{`SELECT JSON_CONTAINS('{"a":1}', '1', '$.a')`, true},
		{`SELECT JSON_CONTAINS('{"a":1}', '{"a":1.0}')`, true},
		{`SELECT JSON_OVERLAPS('[1,2]', '[2.0,3]')`, true},
	}
	for _, c := range bools {
		got, err := db.Query(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		v := got.Rows[0][0]
		if b, ok := v.(bool); !ok || b != c.want {
			t.Fatalf("%s = %#v, want %v", c.sql, v, c.want)
		}
	}

	// ORDER BY on JSON column uses JSON type precedence.
	testExec(t, db, `CREATE TABLE jorder (id INT PRIMARY KEY, j JSON)`)
	testExec(t, db, `INSERT INTO jorder VALUES (1,'null'),(2,'-1'),(3,'0'),(4,'1'),(5,'1.5'),(6,'"a"'),(7,'"b"'),(8,'{}'),(9,'[0]'),(10,'[1]'),(11,'false'),(12,'true')`)
	rs := testQuery(t, db, `SELECT id FROM jorder ORDER BY j, id`)
	wantOrder := []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	if len(rs.Rows) != len(wantOrder) {
		t.Fatalf("json order rows=%v", rs.Rows)
	}
	for i, w := range wantOrder {
		if asI64(t, rs.Rows[i][0]) != w {
			t.Fatalf("json order[%d]=%v want %d (%v)", i, rs.Rows[i][0], w, rs.Rows)
		}
	}

	// Schema validation and reports.
	validCases := []struct {
		schema string
		doc    string
		want   bool
	}{
		{`{"type":"object","properties":{"a":{"type":"integer"}},"required":["a"]}`, `{"a":1}`, true},
		{`{"type":"object","properties":{"a":{"type":"integer"}},"required":["a"]}`, `{"a":"x"}`, false},
		{`{"type":"object","properties":{"a":{"type":"integer"}},"required":["a"]}`, `{}`, false},
		{`{"type":"array","items":{"type":"integer"}}`, `[1,"x"]`, false},
		{`{"enum":[1,2]}`, `3`, false},
		{`{"properties":{"a":{"type":"string"}},"additionalProperties":false}`, `{"a":"x","b":1}`, false},
	}
	for _, c := range validCases {
		sql := `SELECT JSON_SCHEMA_VALID('` + c.schema + `', '` + c.doc + `')`
		got, err := db.Query(sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		v := got.Rows[0][0]
		if b, ok := v.(bool); !ok || b != c.want {
			t.Fatalf("%s = %#v want %v", sql, v, c.want)
		}
	}
	report := asText(mustQueryOne(t, db, `SELECT JSON_SCHEMA_VALIDATION_REPORT('{"type":"object","properties":{"a":{"type":"integer"}},"required":["a"]}', '{"a":"x"}')`))
	wantReport := `{"valid": false, "reason": "The JSON document location '#/a' failed requirement 'type' at JSON Schema location '#/properties/a'", "schema-location": "#/properties/a", "document-location": "#/a", "schema-failed-keyword": "type"}`
	if report != wantReport {
		t.Fatalf("validation report=%s\nwant=%s", report, wantReport)
	}
	if got := asText(mustQueryOne(t, db, `SELECT JSON_SCHEMA_VALIDATION_REPORT('{"type":"object"}', '{}')`)); got != `{"valid": true}` {
		t.Fatalf("valid report=%s", got)
	}
}

func TestGeometrySRIDAndWKB(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "srid.db")
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	strCases := []struct {
		sql  string
		want string
	}{
		{`SELECT ST_AsText(ST_GeomFromText('POINT(1 2)', 4326))`, "POINT(1 2)"},
		{`SELECT ST_SRID(ST_GeomFromText('POINT(1 2)', 4326))`, "4326"},
		{`SELECT ST_SRID(ST_GeomFromText('POINT(1 2)'))`, "0"},
		{`SELECT ST_AsText(ST_SRID(ST_GeomFromText('POINT(1 2)', 4326), 3857))`, "POINT(2 1)"},
		{`SELECT ST_SRID(ST_SRID(ST_GeomFromText('POINT(1 2)', 4326), 3857))`, "3857"},
		{`SELECT HEX(ST_AsWKB(ST_GeomFromText('POINT(1 2)', 4326)))`, "0101000000000000000000F03F0000000000000040"},
		{`SELECT HEX(ST_AsBinary(ST_GeomFromText('POINT(1 2)', 4326)))`, "0101000000000000000000F03F0000000000000040"},
		{`SELECT HEX(ST_AsWKB(ST_GeomFromText('LINESTRING(0 0,1 2)', 4326)))`, "01020000000200000000000000000000000000000000000000000000000000F03F0000000000000040"},
		{`SELECT ST_AsText(ST_GeomFromWKB(ST_AsWKB(ST_GeomFromText('POINT(1 2)', 4326))))`, "POINT(1 2)"},
		{`SELECT ST_SRID(ST_GeomFromWKB(ST_AsWKB(ST_GeomFromText('POINT(1 2)', 4326))))`, "0"},
		{`SELECT ST_SRID(ST_GeomFromWKB(ST_AsWKB(ST_GeomFromText('POINT(1 2)', 4326)), 4326))`, "4326"},
		{`SELECT ST_AsGeoJSON(ST_GeomFromText('POINT(1 2)', 4326))`, `{"type": "Point", "coordinates": [2.0, 1.0]}`},
		{`SELECT ST_AsGeoJSON(ST_GeomFromText('POINT(1 2)', 3857))`, `{"type": "Point", "coordinates": [1.0, 2.0]}`},
		{`SELECT ST_AsGeoJSON(ST_GeomFromText('POINT(1 2)'))`, `{"type": "Point", "coordinates": [1.0, 2.0]}`},
		{`SELECT ST_AsGeoJSON(ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 1,0 0))', 4326))`, `{"type": "Polygon", "coordinates": [[[0.0, 0.0], [0.0, 1.0], [1.0, 1.0], [1.0, 0.0], [0.0, 0.0]]]}`},
		{`SELECT ST_Latitude(ST_GeomFromText('POINT(10 20)', 4326))`, "10"},
		{`SELECT ST_Longitude(ST_GeomFromText('POINT(10 20)', 4326))`, "20"},
	}
	for _, c := range strCases {
		got, err := db.Query(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if s := asText(got.Rows[0][0]); s != c.want {
			t.Fatalf("%s = %q want %q", c.sql, s, c.want)
		}
	}

	// Geodesic distance (Andoyer-Lambert on WGS 84; floating-point rounding may
	// differ from MySQL in the last decimal digits).
	for _, dc := range []struct {
		sql  string
		want float64
	}{
		{`SELECT ST_Distance(ST_GeomFromText('POINT(0 0)', 4326), ST_GeomFromText('POINT(1 0)', 4326))`, 110573.13812782218},
		{`SELECT ST_Distance(ST_GeomFromText('POINT(0 0)', 4326), ST_GeomFromText('POINT(0 1)', 4326))`, 111319.4907932264},
	} {
		v := mustQueryOne(t, db, dc.sql)
		f, ok := floatSQL(v)
		if !ok || math.Abs(f-dc.want) > 1e-6 {
			t.Fatalf("%s = %v want ~%v", dc.sql, v, dc.want)
		}
	}

	// Mixed SRID errors and geographic-only restrictions.
	if _, err := db.Query(`SELECT ST_Distance(ST_GeomFromText('POINT(0 0)', 4326), ST_GeomFromText('POINT(1 0)'))`); err == nil || diagCode(err) != 3033 || !strings.Contains(err.Error(), "Binary geometry function st_distance given two geometries of different srids: 4326 and 0") {
		t.Fatalf("mixed srid distance err=%v", err)
	}
	if _, err := db.Query(`SELECT ST_Within(ST_GeomFromText('POINT(0 0)', 4326), ST_GeomFromText('POINT(1 0)'))`); err == nil || diagCode(err) != 3033 {
		t.Fatalf("mixed srid within err=%v", err)
	}
	if _, err := db.Query(`SELECT ST_Latitude(ST_GeomFromText('POINT(1 2)'))`); err == nil || diagCode(err) != 3726 {
		t.Fatalf("latitude non-geographic err=%v", err)
	}
	if _, err := db.Query(`SELECT ST_GeomFromText('POINT(1 2)', 9999)`); err == nil || diagCode(err) != 3548 || !strings.Contains(err.Error(), "There's no spatial reference system with SRID 9999.") {
		t.Fatalf("invalid srid err=%v code=%d", err, diagCode(err))
	}
	if _, err := db.Exec(`CREATE TABLE badsrs (id INT PRIMARY KEY, g POINT SRID 9999)`); err == nil || diagCode(err) != 3548 {
		t.Fatalf("invalid column srid err=%v code=%d", err, diagCode(err))
	}

	// Geometry column SRID metadata, enforcement, persistence.
	testExec(t, db, `CREATE TABLE gs (id INT PRIMARY KEY, g POINT SRID 4326)`)
	sc := asText(testQuery(t, db, `SHOW CREATE TABLE gs`).Rows[0][1])
	if !strings.Contains(sc, "SRID 4326") {
		t.Fatalf("show create gs missing SRID:\n%s", sc)
	}
	rs := testQuery(t, db, `SELECT SRS_ID FROM information_schema.COLUMNS WHERE TABLE_NAME='gs' AND COLUMN_NAME='g'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 4326 {
		t.Fatalf("columns SRS_ID=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT SRS_ID, SRS_NAME, GEOMETRY_TYPE_NAME FROM information_schema.ST_GEOMETRY_COLUMNS WHERE TABLE_NAME='gs' AND COLUMN_NAME='g'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 4326 || asStr(rs.Rows[0][1]) != "WGS 84" || asStr(rs.Rows[0][2]) != "point" {
		t.Fatalf("ST_GEOMETRY_COLUMNS=%v", rs.Rows)
	}
	testExec(t, db, `INSERT INTO gs VALUES (1, ST_GeomFromText('POINT(1 2)', 4326))`)
	if _, err := db.Exec(`INSERT INTO gs VALUES (2, ST_GeomFromText('POINT(1 2)'))`); err == nil || diagCode(err) != 3643 || !strings.Contains(err.Error(), "The SRID of the geometry does not match the SRID of the column 'g'. The SRID of the geometry is 0, but the SRID of the column is 4326.") {
		t.Fatalf("srid column mismatch err=%v code=%d", err, diagCode(err))
	}
	if got := asI64(t, mustQueryOne(t, db, `SELECT ST_SRID(g) FROM gs WHERE id=1`)); got != 4326 {
		t.Fatalf("stored srid=%d", got)
	}
	if got := asStr(mustQueryOne(t, db, `SELECT ST_AsText(g) FROM gs WHERE id=1`)); got != "POINT(1 2)" {
		t.Fatalf("stored wkt=%q", got)
	}
	// Column without SRID accepts any SRID and preserves it.
	testExec(t, db, `CREATE TABLE gfree (id INT PRIMARY KEY, g GEOMETRY)`)
	testExec(t, db, `INSERT INTO gfree VALUES (1, ST_GeomFromText('POINT(3 4)', 4326))`)
	if got := asI64(t, mustQueryOne(t, db, `SELECT ST_SRID(g) FROM gfree WHERE id=1`)); got != 4326 {
		t.Fatalf("free srid=%d", got)
	}
	// Persistence across reopen.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if got := asI64(t, mustQueryOne(t, db2, `SELECT ST_SRID(g) FROM gs WHERE id=1`)); got != 4326 {
		t.Fatalf("reopen srid=%d", got)
	}
}
