package mysqlwire

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestWireMySQLErrorCodes(t *testing.T) {
	sqlDB, _, _ := startWireTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	stmts := []string{
		`CREATE TABLE parent (id BIGINT PRIMARY KEY, name CHAR(4), v INT NOT NULL)`,
		`INSERT INTO parent VALUES (1, 'a', 10), (2, 'b', 20)`,
		`CREATE TABLE child (id BIGINT PRIMARY KEY, pid BIGINT, FOREIGN KEY (pid) REFERENCES parent(id))`,
		`INSERT INTO child VALUES (1, 1)`,
	}
	for _, s := range stmts {
		if _, err := sqlDB.ExecContext(ctx, s); err != nil {
			t.Fatalf("setup %q: %v", s, err)
		}
	}
	expectCode := func(label, sqlText string, want uint16) {
		t.Helper()
		_, err := sqlDB.ExecContext(ctx, sqlText)
		if err == nil {
			t.Fatalf("%s: expected MySQL error %d, got nil", label, want)
		}
		var me *mysql.MySQLError
		if !errors.As(err, &me) {
			t.Fatalf("%s: expected *mysql.MySQLError, got %T %v", label, err, err)
		}
		if me.Number != want {
			t.Fatalf("%s: got MySQL code %d (state %q, %q), want %d", label, me.Number, string(me.SQLState[:]), me.Message, want)
		}
	}
	expectCode("empty query", ``, 1065)
	expectCode("syntax", `SELEC 1`, 1064)
	expectCode("unknown table", `SELECT * FROM missing_table`, 1146)
	expectCode("duplicate table", `CREATE TABLE parent (id BIGINT PRIMARY KEY)`, 1050)
	expectCode("unknown column", `SELECT nope FROM parent`, 1054)
	expectCode("duplicate key", `INSERT INTO parent VALUES (1, 'c', 30)`, 1062)
	expectCode("not null", `INSERT INTO parent VALUES (3, 'c', NULL)`, 1048)
	expectCode("value too long", `INSERT INTO parent VALUES (4, 'abcde', 40)`, 1406)
	expectCode("duplicate column", `CREATE TABLE dupcol (a INT, a INT)`, 1060)
	expectCode("fk missing parent", `INSERT INTO child VALUES (2, 999)`, 1452)
	expectCode("fk referenced delete", `DELETE FROM parent WHERE id = 1`, 1451)
	expectCode("scalar subquery cardinality", `SELECT (SELECT id FROM parent) FROM parent LIMIT 1`, 1242)
	expectCode("column count", `INSERT INTO parent (id, name, v) VALUES (9, 'x')`, 1136)
	expectCode("load data missing file", `LOAD DATA INFILE '/tmp/x' INTO TABLE parent`, 29)
	expectCode("division by zero", `UPDATE parent SET v = v / 0 WHERE id = 2`, 1365)
}
