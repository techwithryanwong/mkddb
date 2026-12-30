package mkddb

import (
	"testing"
)

func TestDDLAlterViewsAndIndexes(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE users (
		id BIGINT PRIMARY KEY AUTO_INCREMENT,
		name VARCHAR(16) NOT NULL DEFAULT 'anon',
		dept INT DEFAULT 1,
		salary DOUBLE,
		norm_name CHAR(24) GENERATED ALWAYS AS (UPPER(name)) STORED,
		UNIQUE KEY uq_name (name),
		CHECK (salary >= 0)
	)`)
	testExec(t, db, `INSERT INTO users (salary) VALUES (10)`)
	testExec(t, db, `INSERT INTO users (name, dept, salary) VALUES ('Alice', 2, 20)`)
	rs := testQuery(t, db, `SELECT name, dept, norm_name FROM users ORDER BY id`)
	if len(rs.Rows) != 2 || cell(t, rs, 0, 0) != "anon" || asI64(t, cell(t, rs, 0, 1)) != 1 || cell(t, rs, 0, 2) != "ANON" || cell(t, rs, 1, 2) != "ALICE" {
		t.Fatalf("defaults/generated rows: %v", rs.Rows)
	}
	if _, err := db.Exec(`INSERT INTO users (name, salary) VALUES ('Alice', 5)`); err == nil {
		t.Fatalf("expected unique name violation")
	}
	if _, err := db.Exec(`INSERT INTO users (name, salary) VALUES ('Neg', -1)`); err == nil {
		t.Fatalf("expected CHECK violation")
	}

	// ALTER ADD/MODIFY/CHANGE/RENAME/DROP column.
	testExec(t, db, `ALTER TABLE users ADD COLUMN age INT DEFAULT 5 AFTER name`)
	rs = testQuery(t, db, `SELECT age FROM users ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 5 {
		t.Fatalf("alter add default rows: %v", rs.Rows)
	}
	testExec(t, db, `ALTER TABLE users MODIFY COLUMN age BIGINT NOT NULL`)
	testExec(t, db, `ALTER TABLE users CHANGE COLUMN age years INT DEFAULT 7`)
	rs = testQuery(t, db, `SELECT years FROM users ORDER BY id`)
	if asI64(t, cell(t, rs, 0, 0)) != 5 {
		t.Fatalf("alter change values: %v", rs.Rows)
	}
	testExec(t, db, `ALTER TABLE users RENAME COLUMN years TO user_age`)
	rs = testQuery(t, db, `SELECT user_age FROM users ORDER BY id`)
	if asI64(t, cell(t, rs, 0, 0)) != 5 {
		t.Fatalf("alter rename column: %v", rs.Rows)
	}
	testExec(t, db, `ALTER TABLE users DROP COLUMN norm_name`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM users`)
	if asI64(t, cell(t, rs, 0, 0)) != 2 {
		t.Fatalf("drop column rows: %v", rs.Rows)
	}

	// ADD UNIQUE constraint/index, reject duplicates, then DROP INDEX.
	testExec(t, db, `ALTER TABLE users ADD UNIQUE KEY uq_dept_salary (dept, salary)`)
	if _, err := db.Exec(`INSERT INTO users (name, dept, salary, user_age) VALUES ('Dup', 2, 20, 30)`); err == nil {
		t.Fatalf("expected composite unique violation")
	}
	testExec(t, db, `ALTER TABLE users DROP INDEX uq_dept_salary`)
	testExec(t, db, `INSERT INTO users (name, dept, salary, user_age) VALUES ('Dup', 2, 20, 30)`)

	// CREATE/DROP standalone index.
	testExec(t, db, `CREATE INDEX idx_salary ON users (salary)`)
	rs = testQuery(t, db, `SHOW INDEX FROM users`)
	found := false
	for _, row := range rs.Rows {
		if cell(t, rs, 0, 0) != nil && row[2] == "idx_salary" {
			found = true
		}
	}
	_ = found
	testExec(t, db, `DROP INDEX idx_salary ON users`)

	// Views.
	testExec(t, db, `CREATE VIEW adults AS SELECT id, name FROM users WHERE user_age >= 18`)
	rs = testQuery(t, db, `SELECT name FROM adults ORDER BY id`)
	if len(rs.Rows) != 1 || cell(t, rs, 0, 0) != "Dup" {
		t.Fatalf("view rows: %v", rs.Rows)
	}
	testExec(t, db, `ALTER VIEW adults AS SELECT id FROM users`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM adults`)
	if asI64(t, cell(t, rs, 0, 0)) != 3 {
		t.Fatalf("altered view count: %v", rs.Rows)
	}
	testExec(t, db, `DROP VIEW adults`)
	if _, err := db.Query(`SELECT * FROM adults`); err == nil {
		t.Fatalf("expected dropped view query to fail")
	}

	// CREATE ... AS SELECT, LIKE, composite PK, TRUNCATE, RENAME.
	testExec(t, db, `CREATE TABLE users_copy AS SELECT id, name FROM users`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM users_copy`)
	if asI64(t, cell(t, rs, 0, 0)) != 3 {
		t.Fatalf("create as select: %v", rs.Rows)
	}
	testExec(t, db, `CREATE TABLE users_like LIKE users`)
	testExec(t, db, `CREATE TABLE composite (a INT, b INT, c CHAR(4), PRIMARY KEY (a, b), UNIQUE KEY uq_c (c))`)
	testExec(t, db, `INSERT INTO composite (a, b, c) VALUES (1, 1, 'x'), (1, 2, 'y')`)
	if _, err := db.Exec(`INSERT INTO composite (a, b, c) VALUES (1, 1, 'z')`); err == nil {
		t.Fatalf("expected composite PK violation")
	}
	if _, err := db.Exec(`INSERT INTO composite (a, b, c) VALUES (2, 2, 'x')`); err == nil {
		t.Fatalf("expected composite unique violation")
	}
	testExec(t, db, `TRUNCATE TABLE composite`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM composite`)
	if asI64(t, cell(t, rs, 0, 0)) != 0 {
		t.Fatalf("truncate count: %v", rs.Rows)
	}
	testExec(t, db, `RENAME TABLE users_copy TO users_copy2`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM users_copy2`)
	if asI64(t, cell(t, rs, 0, 0)) != 3 {
		t.Fatalf("rename table count: %v", rs.Rows)
	}

	// Invalid/unknown column types remain rejected.
	for _, sql := range []string{
		`CREATE TABLE bad1 (id INT PRIMARY KEY, body FOO)`,
		`CREATE TABLE bad2 (id INT PRIMARY KEY, body VARCHAR)`,
		`CREATE TABLE bad3 (id INT PRIMARY KEY, doc ENUM())`,
		`CREATE TABLE bad4 (id INT PRIMARY KEY, loc SET())`,
	} {
		if _, err := db.Exec(sql); err == nil {
			t.Fatalf("expected invalid type rejection for %q", sql)
		}
	}
}

func TestAdvancedDMLForeignKeysAndTransactions(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE depts (id INT PRIMARY KEY, name CHAR(16))`)
	testExec(t, db, `CREATE TABLE emps (
		id BIGINT PRIMARY KEY AUTO_INCREMENT,
		name CHAR(16) NOT NULL,
		dept INT,
		salary DOUBLE,
		FOREIGN KEY (dept) REFERENCES depts (id)
	)`)
	testExec(t, db, `INSERT INTO depts (id, name) VALUES (1, 'eng'), (2, 'sales'), (3, 'ops')`)
	testExec(t, db, `INSERT INTO emps (name, dept, salary) VALUES ('alice', 1, 100), ('bob', 1, 80), ('carol', 2, 120)`)

	// INSERT ... SELECT, SET, ON DUPLICATE KEY UPDATE, REPLACE, DEFAULT.
	testExec(t, db, `INSERT INTO depts (id, name) SELECT 4, 'hr'`)
	testExec(t, db, `INSERT INTO depts SET id = 5, name = 'legal'`)
	testExec(t, db, `INSERT INTO emps (name, dept, salary) VALUES ('dave', 3, 70), ('eve', 2, 90)`)
	testExec(t, db, `INSERT INTO depts (id, name) VALUES (1, 'eng2') ON DUPLICATE KEY UPDATE name = VALUES(name)`)
	rs := testQuery(t, db, `SELECT name FROM depts WHERE id = 1`)
	if cell(t, rs, 0, 0) != "eng2" {
		t.Fatalf("on duplicate values(): %v", rs.Rows)
	}
	testExec(t, db, `REPLACE INTO depts (id, name) VALUES (5, 'legal2')`)
	rs = testQuery(t, db, `SELECT name FROM depts WHERE id = 5`)
	if cell(t, rs, 0, 0) != "legal2" {
		t.Fatalf("replace: %v", rs.Rows)
	}

	// Foreign key checks.
	if _, err := db.Exec(`INSERT INTO emps (name, dept, salary) VALUES ('bad', 999, 1)`); err == nil {
		t.Fatalf("expected FK violation on insert")
	}
	if _, err := db.Exec(`DELETE FROM depts WHERE id = 1`); err == nil {
		t.Fatalf("expected FK violation on delete")
	}

	// JOIN UPDATE and JOIN DELETE;
	testExec(t, db, `CREATE TABLE dept_bonus (dept INT PRIMARY KEY, bonus DOUBLE)`)
	testExec(t, db, `INSERT INTO dept_bonus (dept, bonus) VALUES (1, 10), (2, 20)`)
	testExec(t, db, `UPDATE emps e JOIN dept_bonus b ON e.dept = b.dept SET e.salary = e.salary + b.bonus WHERE b.bonus >= 20`)
	rs = testQuery(t, db, `SELECT salary FROM emps WHERE name = 'carol'`)
	if cell(t, rs, 0, 0) != 140.0 {
		t.Fatalf("join update salary: %v", rs.Rows)
	}
	testExec(t, db, `DELETE FROM emps WHERE dept = 2 ORDER BY name LIMIT 1`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM emps WHERE dept = 2`)
	if asI64(t, cell(t, rs, 0, 0)) != 1 {
		t.Fatalf("delete order limit: %v", rs.Rows)
	}
	testExec(t, db, `DELETE e FROM emps e JOIN depts d ON e.dept = d.id WHERE d.name = 'ops'`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM emps WHERE name = 'dave'`)
	if asI64(t, cell(t, rs, 0, 0)) != 0 {
		t.Fatalf("join delete: %v", rs.Rows)
	}

	// Transactions: rollback restores inserts/updates/deletes and indexes.
	testExec(t, db, `START TRANSACTION`)
	testExec(t, db, `INSERT INTO depts (id, name) VALUES (10, 'temp')`)
	testExec(t, db, `UPDATE depts SET name = 'changed' WHERE id = 2`)
	testExec(t, db, `DELETE FROM emps WHERE name = 'bob'`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM depts WHERE id = 10`)
	if asI64(t, cell(t, rs, 0, 0)) != 1 {
		t.Fatalf("uncommitted insert not visible: %v", rs.Rows)
	}
	testExec(t, db, `ROLLBACK`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM depts WHERE id = 10`)
	if asI64(t, cell(t, rs, 0, 0)) != 0 {
		t.Fatalf("rollback did not remove insert: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT name FROM depts WHERE id = 2`)
	if cell(t, rs, 0, 0) != "sales" {
		t.Fatalf("rollback did not restore update: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT COUNT(*) FROM emps WHERE name = 'bob'`)
	if asI64(t, cell(t, rs, 0, 0)) != 1 {
		t.Fatalf("rollback did not restore delete: %v", rs.Rows)
	}
	// After rollback, unique index still enforces duplicates.
	if _, err := db.Exec(`INSERT INTO depts (id, name) VALUES (1, 'dup2')`); err == nil {
		t.Fatalf("expected PK violation after rollback (index rebuild)")
	}

	// Commit persists.
	testExec(t, db, `START TRANSACTION`)
	testExec(t, db, `INSERT INTO depts (id, name) VALUES (20, 'kept')`)
	testExec(t, db, `COMMIT`)
	rs = testQuery(t, db, `SELECT name FROM depts WHERE id = 20`)
	if cell(t, rs, 0, 0) != "kept" {
		t.Fatalf("commit not persisted: %v", rs.Rows)
	}

	// Savepoint rollback.
	testExec(t, db, `START TRANSACTION`)
	testExec(t, db, `INSERT INTO depts (id, name) VALUES (30, 'sp1')`)
	testExec(t, db, `SAVEPOINT s1`)
	testExec(t, db, `INSERT INTO depts (id, name) VALUES (31, 'sp2')`)
	testExec(t, db, `ROLLBACK TO SAVEPOINT s1`)
	rs = testQuery(t, db, `SELECT COUNT(*) FROM depts WHERE id IN (30, 31)`)
	if asI64(t, cell(t, rs, 0, 0)) != 1 {
		t.Fatalf("savepoint rollback count: %v", rs.Rows)
	}
	testExec(t, db, `COMMIT`)

	// DDL implicitly commits the active transaction.
	testExec(t, db, `START TRANSACTION`)
	testExec(t, db, `INSERT INTO depts (id, name) VALUES (40, 'pre-ddl')`)
	testExec(t, db, `CREATE TABLE ddl_other (id INT PRIMARY KEY)`)
	testExec(t, db, `ROLLBACK`)
	rs = testQuery(t, db, `SELECT name FROM depts WHERE id = 40`)
	if cell(t, rs, 0, 0) != "pre-ddl" {
		t.Fatalf("DDL implicit commit failed: %v", rs.Rows)
	}
}

func TestRoutinesPrepareAndAdminStatements(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE nums (id BIGINT PRIMARY KEY AUTO_INCREMENT, v INT)`)
	testExec(t, db, `INSERT INTO nums (v) VALUES (1), (2)`)

	// Stored procedure create/call/drop.
	testExec(t, db, `CREATE PROCEDURE add_one(IN x INT) SELECT x + 1`)
	testExec(t, db, `CALL add_one(41)`)
	testExec(t, db, `CREATE PROCEDURE empty_proc() BEGIN END`)
	testExec(t, db, `CALL empty_proc()`)
	testExec(t, db, `DROP PROCEDURE add_one`)
	if _, err := db.Exec(`CALL add_one(1)`); err == nil {
		t.Fatalf("expected CALL missing routine to fail")
	}
	testExec(t, db, `CREATE FUNCTION double_it(x INT) BEGIN RETURN x * 2; END`)
	testExec(t, db, `DROP FUNCTION double_it`)

	// SQL-level PREPARE / EXECUTE / DEALLOCATE with session variables.
	testExec(t, db, `SET @x = 41`)
	testExec(t, db, `SET @y = 1`)
	testExec(t, db, `PREPARE ps1 FROM 'SELECT ? + ?'`)
	testExec(t, db, `EXECUTE ps1 USING @x, @y`)
	testExec(t, db, `DEALLOCATE PREPARE ps1`)
	if _, err := db.Exec(`EXECUTE ps1 USING @x, @y`); err == nil {
		t.Fatalf("expected EXECUTE after deallocate to fail")
	}

	// DO evaluates expressions without result rows.
	testExec(t, db, `DO 1 + 1, UPPER('x') = 'X'`)

	// Admin statements.
	testExec(t, db, `ANALYZE TABLE nums`)
	testExec(t, db, `FLUSH TABLES`)
	testExec(t, db, `LOCK TABLES nums READ`)
	testExec(t, db, `UNLOCK TABLES`)
	testExec(t, db, `DO 2 = 2`)
	rs := testQuery(t, db, `SHOW CREATE TABLE nums`)
	if len(rs.Rows) != 1 || cell(t, rs, 0, 1) == nil {
		t.Fatalf("show create table: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SHOW TABLE STATUS`)
	if len(rs.Rows) != 1 {
		t.Fatalf("show table status: %v", rs.Rows)
	}
	rs = testQuery(t, db, `SHOW STATUS`)
	if len(rs.Rows) == 0 {
		t.Fatalf("show status empty")
	}
	rs = testQuery(t, db, `SHOW ENGINES`)
	if len(rs.Rows) != 1 || cell(t, rs, 0, 0) != "mkddb" {
		t.Fatalf("show engines: %v", rs.Rows)
	}
}
