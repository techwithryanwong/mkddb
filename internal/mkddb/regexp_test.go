package mkddb

import (
	"strings"
	"testing"
)

func queryOneErrCode(t *testing.T, db *DB, sql string) (int, string) {
	t.Helper()
	_, err := db.Query(sql)
	if err == nil {
		t.Fatalf("%s: expected error", sql)
	}
	code, state := ErrorCode(err)
	return code, state
}

func TestRegexpCollationAndSemantics(t *testing.T) {
	db := testDB(t)

	boolCases := []struct {
		sql  string
		want bool
	}{
		{`SELECT 'A' REGEXP 'a'`, true},
		{`SELECT 'A' COLLATE utf8mb4_bin REGEXP 'a'`, false},
		{`SELECT 'é' REGEXP 'e'`, false},
		{`SELECT 'é' COLLATE utf8mb4_0900_ai_ci REGEXP 'e'`, false},
		{`SELECT REGEXP_LIKE('A','a')`, true},
		{`SELECT REGEXP_LIKE('A','a','c')`, false},
		{`SELECT REGEXP_LIKE('a','A','i')`, true},
		{`SELECT REGEXP_LIKE('A' COLLATE utf8mb4_bin,'a')`, false},
		{`SELECT REGEXP_LIKE(CONCAT('a', CHAR(10), 'b'), 'a.b')`, false},
		{`SELECT REGEXP_LIKE(CONCAT('a', CHAR(10), 'b'), 'a.b', 'n')`, true},
		{`SELECT REGEXP_LIKE(CONCAT('a', CHAR(10), 'b'), '^b', 'm')`, true},
		{`SELECT REGEXP_LIKE(CONCAT('a', CHAR(10), 'b'), '^b')`, false},
	}
	for _, c := range boolCases {
		rs, err := db.Query(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		b, ok := rs.Rows[0][0].(bool)
		if !ok || b != c.want {
			t.Fatalf("%s = %#v want %v", c.sql, rs.Rows[0][0], c.want)
		}
	}

	strCases := []struct {
		sql  string
		want string
	}{
		{`SELECT REGEXP_SUBSTR('abcabc','b')`, "b"},
		{`SELECT REGEXP_SUBSTR('abcabc','b',2)`, "b"},
		{`SELECT REGEXP_SUBSTR('abcabc','b',1,2)`, "b"},
		{`SELECT REGEXP_REPLACE('abcabc','b','X')`, "aXcaXc"},
		{`SELECT REGEXP_REPLACE('abcabc','b','X',2)`, "aXcaXc"},
		{`SELECT REGEXP_REPLACE('abcabc','b','X',1,2)`, "abcaXc"},
		{`SELECT REGEXP_REPLACE('a1b2','([0-9])','[$1]')`, "a[1]b[2]"},
		{`SELECT REGEXP_REPLACE('abc','b','X',4)`, "abc"},
	}
	for _, c := range strCases {
		rs, err := db.Query(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if got := asText(rs.Rows[0][0]); got != c.want {
			t.Fatalf("%s = %q want %q", c.sql, got, c.want)
		}
	}

	intCases := []struct {
		sql  string
		want int64
	}{
		{`SELECT REGEXP_INSTR('abcabc','b')`, 2},
		{`SELECT REGEXP_INSTR('abcabc','b',2)`, 2},
		{`SELECT REGEXP_INSTR('abcabc','b',1,2)`, 5},
		{`SELECT REGEXP_INSTR('abcabc','b',1,1,1)`, 3},
		{`SELECT REGEXP_INSTR('abc','z')`, 0},
		{`SELECT REGEXP_INSTR('中a','a')`, 2},
		{`SELECT REGEXP_INSTR('abcabc','b',1,0)`, 2},
	}
	for _, c := range intCases {
		rs, err := db.Query(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if got := asI64(t, rs.Rows[0][0]); got != c.want {
			t.Fatalf("%s = %d want %d", c.sql, got, c.want)
		}
	}

	// No-match REGEXP_SUBSTR yields NULL.
	rs, err := db.Query(`SELECT REGEXP_SUBSTR('abcabc','z')`)
	if err != nil {
		t.Fatal(err)
	}
	if rs.Rows[0][0] != nil {
		t.Fatalf("no-match REGEXP_SUBSTR = %#v want NULL", rs.Rows[0][0])
	}
	for _, q := range []string{`SELECT 'a' REGEXP NULL`, `SELECT REGEXP_LIKE('a', NULL)`, `SELECT REGEXP_SUBSTR('a', NULL)`} {
		rs, err := db.Query(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if rs.Rows[0][0] != nil {
			t.Fatalf("%s = %#v want NULL", q, rs.Rows[0][0])
		}
	}

	errCases := []struct {
		sql   string
		code  int
		state string
		msg   string
	}{
		{`SELECT REGEXP_LIKE('a','a','x')`, 1210, "HY000", "Incorrect arguments to regexp_like"},
		{`SELECT REGEXP_LIKE('a','(')`, 3691, "HY000", "Mismatched parenthesis in regular expression."},
		{`SELECT REGEXP_LIKE('a','[')`, 3696, "HY000", "The regular expression contains an unclosed bracket expression."},
		{`SELECT REGEXP_LIKE('a','a{2,1}')`, 3693, "HY000", "The maximum is less than the minumum in a {min,max} interval."},
		{`SELECT REGEXP_LIKE('a','*a')`, 3688, "HY000", "Syntax error in regular expression on line 1, character 1."},
		{`SELECT 'a' REGEXP '('`, 3691, "HY000", "Mismatched parenthesis in regular expression."},
		{`SELECT REGEXP_SUBSTR('a','a','0')`, 1583, "42000", "Incorrect parameters in the call to native function 'regexp_substr'"},
		{`SELECT REGEXP_REPLACE('a','a','x',0)`, 1583, "42000", "Incorrect parameters in the call to native function 'regexp_replace'"},
		{`SELECT REGEXP_INSTR('a','a','0')`, 3686, "HY000", "Index out of bounds in regular expression search."},
		{`SELECT REGEXP_INSTR('a','a','x')`, 3686, "HY000", "Index out of bounds in regular expression search."},
	}
	for _, c := range errCases {
		_, err := db.Query(c.sql)
		if err == nil {
			t.Fatalf("%s: expected error %d", c.sql, c.code)
		}
		code, state := ErrorCode(err)
		if code != c.code || state != c.state || !strings.Contains(err.Error(), c.msg) {
			t.Fatalf("%s: got code=%d state=%q err=%q want code=%d state=%q msg=%q", c.sql, code, state, err.Error(), c.code, c.state, c.msg)
		}
	}
}
