package query

import "testing"

func FuzzParseSQL(f *testing.F) {
	seeds := []string{
		`SELECT 1`,
		`SELECT id, name FROM users WHERE id = 1 ORDER BY name DESC LIMIT 5`,
		`CREATE TABLE t (id BIGINT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(16), d DECIMAL(10,2)) ENGINE=InnoDB`,
		`INSERT INTO t (v) VALUES ('a'), ('b')`,
		`UPDATE t SET v = 'x' WHERE id IN (SELECT id FROM t2)`,
		`WITH RECURSIVE cte(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM cte WHERE n < 10) SELECT * FROM cte`,
		`SELECT SUM(amount) OVER (PARTITION BY grp ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM sales`,
		`SHOW VARIABLES LIKE 'binlog_%'`,
		`LOAD DATA INFILE 'x' REPLACE INTO TABLE t FIELDS TERMINATED BY ',' LINES STARTING BY 'ROW:'`,
		`XA START 'g','b',42`,
		`CREATE PROCEDURE p() BEGIN DECLARE x INT DEFAULT 0; WHILE x < 3 DO SET x = x + 1; END WHILE; END`,
		`SELECT * FROM t WHERE a = ? AND b = ?`,
		`SELECT JSON_EXTRACT(doc, '$.a[0]') FROM docs`,
		`SET SESSION sql_mode = 'STRICT_TRANS_TABLES,ONLY_FULL_GROUP_BY'`,
		`SELECT * FRM broken WHERE`,
		`SELECT ((((((((`,
		`CREATE TABLE`,
		`INSERT INTO t VALUES (1,2`,
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, sql string) {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("parser panicked on %q: %v", sql, r)
			}
		}()
		if len(sql) > 8192 {
			return
		}
		_, _ = Parse(sql)
	})
}
