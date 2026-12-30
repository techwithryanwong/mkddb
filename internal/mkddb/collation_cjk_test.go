package mkddb

import (
	"testing"
)

func TestCJKCollationWeightsAndBehavior(t *testing.T) {
	// Every previously-fallback CJK collation must now have a real plan.
	for _, pair := range cjkCollationPairs {
		for _, coll := range []string{pair.ci, pair.bin} {
			spec, ok := lookupCollationWeightSpec(coll)
			if !ok {
				t.Fatalf("%s: missing spec", coll)
			}
			if spec.kind == "fallback" {
				t.Fatalf("%s still uses fallback", coll)
			}
			if _, ok := collationPlanFor(coll); !ok {
				t.Fatalf("%s: nil collation plan", coll)
			}
		}
		if collationCJKWeightTable(pair.ci) == nil {
			t.Fatalf("%s: missing generated weight table", pair.ci)
		}
	}

	db := testDB(t)
	cases := []struct {
		sql  string
		want any
	}{
		{`SELECT 'a' COLLATE gbk_chinese_ci = 'A' COLLATE gbk_chinese_ci`, true},
		{`SELECT 'a' COLLATE gbk_bin = 'A' COLLATE gbk_bin`, false},
		{`SELECT 'a ' COLLATE gbk_chinese_ci = 'a' COLLATE gbk_chinese_ci`, true},
		// GBK weights: 啊=8454 > 阿=8453 (not Unicode order).
		{`SELECT '啊' COLLATE gbk_chinese_ci > '阿' COLLATE gbk_chinese_ci`, true},
		{`SELECT HEX(WEIGHT_STRING('a' COLLATE gbk_chinese_ci))`, "41"},
		{`SELECT HEX(WEIGHT_STRING('中' COLLATE gbk_chinese_ci))`, "D321"},
		{`SELECT HEX(WEIGHT_STRING('中' COLLATE gbk_bin))`, "D6D0"},
		{`SELECT HEX(WEIGHT_STRING('a' COLLATE gbk_bin))`, "61"},
		{`SELECT 'A' COLLATE gbk_chinese_ci LIKE 'a'`, true},
		{`SELECT 'A' COLLATE gbk_bin LIKE 'a'`, false},
		{`SELECT '中A' COLLATE gbk_chinese_ci LIKE '中_'`, true},
		{`SELECT '中' COLLATE gbk_chinese_ci LIKE '__'`, false},
		// Big5 / Shift-JIS / EUC-KR / GB18030 have plans too.
		{`SELECT 'a' COLLATE big5_chinese_ci = 'A' COLLATE big5_chinese_ci`, true},
		{`SELECT 'a' COLLATE sjis_japanese_ci = 'A' COLLATE sjis_japanese_ci`, true},
		{`SELECT 'a' COLLATE euckr_korean_ci = 'A' COLLATE euckr_korean_ci`, true},
		{`SELECT 'a' COLLATE gb18030_chinese_ci = 'A' COLLATE gb18030_chinese_ci`, true},
		{`SELECT '中' COLLATE gb18030_bin = '中' COLLATE gb18030_chinese_ci`, true},
	}
	for _, c := range cases {
		rs, err := db.Query(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if len(rs.Rows) != 1 || len(rs.Rows[0]) == 0 {
			t.Fatalf("%s: no rows", c.sql)
		}
		v := rs.Rows[0][0]
		switch want := c.want.(type) {
		case bool:
			b, ok := v.(bool)
			if !ok || b != want {
				t.Fatalf("%s = %#v (%T), want %v", c.sql, v, v, want)
			}
		case string:
			if got := asText(v); got != want {
				t.Fatalf("%s = %q, want %q", c.sql, got, want)
			}
		}
	}

	// ORDER BY uses GBK weights (阿 < 啊 < 中), not UTF-8/Unicode bytes.
	testExec(t, db, `CREATE TABLE cjk_order (id INT PRIMARY KEY, s VARCHAR(8) COLLATE gbk_chinese_ci)`)
	testExec(t, db, `INSERT INTO cjk_order VALUES (1,'中'),(2,'啊'),(3,'阿')`)
	rs := testQuery(t, db, `SELECT s FROM cjk_order ORDER BY s, id`)
	if len(rs.Rows) != 3 || asText(rs.Rows[0][0]) != "阿" || asText(rs.Rows[1][0]) != "啊" || asText(rs.Rows[2][0]) != "中" {
		t.Fatalf("gbk order=%v", rs.Rows)
	}

	// DISTINCT / GROUP BY folding under _ci vs _bin.
	testExec(t, db, `CREATE TABLE cjk_ci (s VARCHAR(8) COLLATE gbk_chinese_ci)`)
	testExec(t, db, `INSERT INTO cjk_ci VALUES ('A'),('a')`)
	if n := asI64(t, mustQueryOne(t, db, `SELECT COUNT(DISTINCT s) FROM cjk_ci`)); n != 1 {
		t.Fatalf("ci count distinct=%d want 1", n)
	}
	testExec(t, db, `DROP TABLE cjk_ci`)
	testExec(t, db, `CREATE TABLE cjk_bi (s VARCHAR(8) COLLATE gbk_bin)`)
	testExec(t, db, `INSERT INTO cjk_bi VALUES ('A'),('a')`)
	if n := asI64(t, mustQueryOne(t, db, `SELECT COUNT(DISTINCT s) FROM cjk_bi`)); n != 2 {
		t.Fatalf("bin count distinct=%d want 2", n)
	}
}
