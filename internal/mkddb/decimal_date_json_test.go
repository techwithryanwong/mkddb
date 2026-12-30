package mkddb

import (
	"strconv"
	"testing"
)

func TestDecimalDivisionAVGAndRounding(t *testing.T) {
	db := testDB(t)
	if got := mustQueryOne(t, db, `SELECT 1 / 3`); mustDecimalString(t, got) != "0.3333" {
		t.Fatalf("1/3=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT 7 / 2`); mustDecimalString(t, got) != "3.5000" {
		t.Fatalf("7/2=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT 1.5 / 3`); mustDecimalString(t, got) != "0.50000" {
		t.Fatalf("1.5/3=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT CAST(1.00 AS DECIMAL(10,2)) / 3`); mustDecimalString(t, got) != "0.333333" {
		t.Fatalf("dec/3=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT CAST(1.23456 AS DECIMAL(10,5)) / CAST(3 AS DECIMAL(10,0))`); mustDecimalString(t, got) != "0.411520000" {
		t.Fatalf("dec5/dec0=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT CAST(5.5 AS DECIMAL(10,1)) DIV CAST(2 AS DECIMAL(10,0))`); got != int64(2) {
		t.Fatalf("decimal DIV=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT CAST(5.5 AS DECIMAL(10,1)) MOD 2`); mustDecimalString(t, got) != "1.5" {
		t.Fatalf("decimal MOD=%v", got)
	}
	testExec(t, db, `SET div_precision_increment = 2`)
	if got := mustQueryOne(t, db, `SELECT CAST(1.00 AS DECIMAL(10,2)) / 4`); mustDecimalString(t, got) != "0.2500" {
		t.Fatalf("div_precision_increment=2 result=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT @@div_precision_increment`); got != int64(2) {
		t.Fatalf("@@div_precision_increment=%v", got)
	}
	testExec(t, db, `SET div_precision_increment = 4`)

	if got := mustQueryOne(t, db, `SELECT ROUND(CAST(1.25 AS DECIMAL(10,2)), 1)`); mustDecimalString(t, got) != "1.3" {
		t.Fatalf("ROUND decimal=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT ROUND(CAST(1.25 AS DECIMAL(10,2)))`); mustDecimalString(t, got) != "1" {
		t.Fatalf("ROUND decimal 0=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT TRUNCATE(CAST(1.259 AS DECIMAL(10,3)), 2)`); mustDecimalString(t, got) != "1.25" {
		t.Fatalf("TRUNCATE decimal=%v", got)
	}

	testExec(t, db, `CREATE TABLE dec_t (id INT PRIMARY KEY, d DECIMAL(10,2))`)
	testExec(t, db, `INSERT INTO dec_t VALUES (1, 1.00), (2, 2.00), (3, 4.00)`)
	if got := mustQueryOne(t, db, `SELECT AVG(d) FROM dec_t`); mustDecimalString(t, got) != "2.333333" {
		t.Fatalf("AVG decimal col=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT SUM(d) FROM dec_t`); mustDecimalString(t, got) != "7.00" {
		t.Fatalf("SUM decimal col=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT AVG(x) FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 2) t`); mustDecimalString(t, got) != "1.6667" {
		t.Fatalf("AVG int=%v", got)
	}
	testExec(t, db, `CREATE TABLE dec_big (id INT PRIMARY KEY, d DECIMAL(18,2))`)
	testExec(t, db, `INSERT INTO dec_big VALUES (1, '1.00'), (2, '2.00')`)
	if got := mustQueryOne(t, db, `SELECT AVG(d) FROM dec_big`); mustDecimalString(t, got) != "1.500000" {
		t.Fatalf("AVG big decimal=%v", got)
	}
}

func mustDecimalString(t *testing.T, v any) string {
	t.Helper()
	if d, ok := v.(Decimal); ok {
		return d.String()
	}
	t.Fatalf("value %v (%T) is not Decimal", v, v)
	return ""
}

func TestDateEdgeSemantics(t *testing.T) {
	db := testDB(t)
	// WEEK / YEARWEEK modes against MySQL oracle values.
	wantModes := []int64{0, 1, 53, 1, 1, 1, 1, 1}
	for mode, want := range wantModes {
		got := mustQueryOne(t, db, `SELECT WEEK('2024-01-01', `+strconv.Itoa(mode)+`)`)
		if got != want {
			t.Fatalf("WEEK(2024-01-01,%d)=%v want %d", mode, got, want)
		}
	}
	want2023 := []int64{1, 0, 1, 52, 1, 0, 1, 52}
	for mode, want := range want2023 {
		got := mustQueryOne(t, db, `SELECT WEEK('2023-01-01', `+strconv.Itoa(mode)+`)`)
		if got != want {
			t.Fatalf("WEEK(2023-01-01,%d)=%v want %d", mode, got, want)
		}
	}
	if got := mustQueryOne(t, db, `SELECT YEARWEEK('2024-01-01')`); got != int64(202353) {
		t.Fatalf("YEARWEEK default=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT YEARWEEK('2024-01-01', 1)`); got != int64(202401) {
		t.Fatalf("YEARWEEK mode1=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT YEARWEEK('2023-12-31', 1)`); got != int64(202352) {
		t.Fatalf("YEARWEEK 2023-12-31 mode1=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT YEARWEEK('2023-01-01', 0)`); got != int64(202301) {
		t.Fatalf("YEARWEEK 2023-01-01 mode0=%v", got)
	}

	// DATE_ADD month clamping and composite intervals.
	for _, tc := range []struct{ in, add, want string }{
		{`DATE_ADD('2024-01-31', INTERVAL 1 MONTH)`, "", "2024-02-29"},
		{`DATE_ADD('2023-01-31', INTERVAL 1 MONTH)`, "", "2023-02-28"},
		{`DATE_ADD('2024-03-31', INTERVAL 1 MONTH)`, "", "2024-04-30"},
		{`DATE_ADD('2024-01-01 00:00:00', INTERVAL '1:30' HOUR_MINUTE)`, "", "2024-01-01 01:30:00"},
		{`DATE_ADD('2024-01-01 00:00:00', INTERVAL '1 02:03:04' DAY_SECOND)`, "", "2024-01-02 02:03:04"},
	} {
		got := normStr(mustQueryOne(t, db, `SELECT `+tc.in))
		if got != tc.want {
			t.Fatalf("%s=%q want %q", tc.in, got, tc.want)
		}
	}
	if got := normStr(mustQueryOne(t, db, `SELECT TIMESTAMPADD(DAY, 1, '2024-01-01')`)); got != "2024-01-02" {
		t.Fatalf("TIMESTAMPADD date=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT TIMESTAMPADD(HOUR, 1, '2024-01-01')`)); got != "2024-01-01 01:00:00" {
		t.Fatalf("TIMESTAMPADD hour=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT TIMESTAMPADD(MONTH, 1, '2024-01-31 10:00:00')`)); got != "2024-02-29 10:00:00" {
		t.Fatalf("TIMESTAMPADD month clamp=%q", got)
	}

	// TIMESTAMPDIFF edge cases.
	if got := mustQueryOne(t, db, `SELECT TIMESTAMPDIFF(MONTH, '2024-02-01', '2024-01-31')`); got != int64(0) {
		t.Fatalf("tsdiff month reverse=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT TIMESTAMPDIFF(MONTH, '2024-02-15', '2024-01-10')`); got != int64(-1) {
		t.Fatalf("tsdiff month -1=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT TIMESTAMPDIFF(YEAR, '2023-03-01', '2024-02-28')`); got != int64(0) {
		t.Fatalf("tsdiff year=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT TIMESTAMPDIFF(QUARTER, '2024-04-01', '2024-03-31')`); got != int64(0) {
		t.Fatalf("tsdiff quarter=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT TIMESTAMPDIFF(MONTH, '2024-01-31', '2024-03-01')`); got != int64(1) {
		t.Fatalf("tsdiff jan31-mar1=%v", got)
	}

	// DATE_FORMAT specifiers and STR_TO_DATE.
	if got := normStr(mustQueryOne(t, db, `SELECT DATE_FORMAT('2024-01-02', '%D %W %w %j %U %u %V %v %X %x')`)); got != "2nd Tuesday 2 002 00 01 53 01 2023 2024" {
		t.Fatalf("DATE_FORMAT=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT STR_TO_DATE('2024-002', '%Y-%j')`)); got != "2024-01-02" {
		t.Fatalf("STR_TO_DATE %%j=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT STR_TO_DATE('2024-01-02 03:04:05', '%Y-%m-%d %H:%i:%s')`)); got != "2024-01-02 03:04:05" {
		t.Fatalf("STR_TO_DATE datetime=%q", got)
	}

	// Fractional UNIX_TIMESTAMP / FROM_UNIXTIME and alternate datetime formats.
	if got := mustQueryOne(t, db, `SELECT UNIX_TIMESTAMP('2024-01-01 00:00:00.5')`); mustDecimalString(t, got) != "1704067200.5" {
		t.Fatalf("UNIX_TIMESTAMP frac=%v", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT FROM_UNIXTIME(1704067200.5)`)); got != "2024-01-01 00:00:00.5" {
		t.Fatalf("FROM_UNIXTIME frac=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT DATE('2024-01-02T03:04:05')`)); got != "2024-01-02" {
		t.Fatalf("parse ISO T=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT DATE('20240102')`)); got != "2024-01-02" {
		t.Fatalf("parse compact date=%q", got)
	}
}

func TestJSONEdgeSemantics(t *testing.T) {
	db := testDB(t)
	// Quoted keys, wildcards, recursive descent.
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_EXTRACT('{"a.b":1}', '$."a.b"')`)); got != "1" {
		t.Fatalf("quoted key extract=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_EXTRACT('{"a.b":{"c d":7}}', '$."a.b"."c d"')`)); got != "7" {
		t.Fatalf("nested quoted key extract=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_EXTRACT('{"a":[1,2],"b":3}', '$.*')`)); got != "[1, 2], 3" && got != "[[1, 2], 3]" {
		t.Fatalf("wildcard extract=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_EXTRACT('{"a":{"b":1},"c":{"b":2}}', '$**.b')`)); got != "[1, 2]" {
		t.Fatalf("recursive extract=%q", got)
	}
	if got := mustQueryOne(t, db, `SELECT JSON_EXTRACT('{"a":1}', '$.missing')`); got != nil {
		t.Fatalf("missing path extract=%v want nil", got)
	}

	// Mutators with MySQL formatting and array behavior.
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_SET('{"b":1,"a":2}', '$.c', 3)`)); got != `{"a": 2, "b": 1, "c": 3}` {
		t.Fatalf("JSON_SET format=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_SET('{}', '$.a.b', 1)`)); got != "{}" {
		t.Fatalf("JSON_SET missing parent=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_SET('["a"]', '$[1]', 'b')`)); got != `["a", "b"]` {
		t.Fatalf("JSON_SET array append=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_SET('["a"]', '$[5]', 'z')`)); got != `["a", "z"]` {
		t.Fatalf("JSON_SET array beyond=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_ARRAY_APPEND('{"a":1}', '$.a', 2)`)); got != `{"a": [1, 2]}` {
		t.Fatalf("JSON_ARRAY_APPEND=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_ARRAY_INSERT('["a","c"]', '$[1]', 'b')`)); got != `["a", "b", "c"]` {
		t.Fatalf("JSON_ARRAY_INSERT=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_REMOVE('{"a":{"b":1}}', '$.a.b')`)); got != `{"a": {}}` {
		t.Fatalf("JSON_REMOVE nested=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_SET('{"a":1}', '$.a', '1')`)); got != `{"a": "1"}` {
		t.Fatalf("JSON_SET string value=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_SET('{}', '$.a', JSON_OBJECT('b', 1))`)); got != `{"a": {"b": 1}}` {
		t.Fatalf("JSON_SET nested doc=%q", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_SET('{}', '$.a', 1)`)); got != `{"a": 1}` {
		t.Fatalf("JSON_SET number=%q", got)
	}
	if _, err := db.Query(`SELECT JSON_SET('{}', '$.*', 1)`); err == nil {
		t.Fatalf("expected JSON_SET wildcard path error")
	}

	// CONTAINS / KEYS / CONTAINS_PATH with paths.
	if got := mustQueryOne(t, db, `SELECT JSON_CONTAINS('{"a":{"b":1}}', '1', '$.a.b')`); got != true {
		t.Fatalf("JSON_CONTAINS path=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT JSON_CONTAINS('{"a":1}', '1', '$.b')`); got != nil {
		t.Fatalf("JSON_CONTAINS missing path=%v want nil", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_KEYS('{"a":{"b":1}}', '$.a')`)); got != `["b"]` {
		t.Fatalf("JSON_KEYS path=%q", got)
	}
	if got := mustQueryOne(t, db, `SELECT JSON_KEYS('{"a":1}', '$.b')`); got != nil {
		t.Fatalf("JSON_KEYS missing=%v want nil", got)
	}
	if got := mustQueryOne(t, db, `SELECT JSON_CONTAINS_PATH('{"a":1}', 'one', '$.a.b')`); got != false {
		t.Fatalf("JSON_CONTAINS_PATH missing=%v", got)
	}
	if got := normStr(mustQueryOne(t, db, `SELECT JSON_OBJECT('b',1,'a',2,'aa',3)`)); got != `{"a": 2, "b": 1, "aa": 3}` {
		t.Fatalf("JSON_OBJECT format=%q", got)
	}
	if got := mustQueryOne(t, db, `SELECT JSON_LENGTH('{"a":{"b":[1,2]}}', '$.a.b')`); got != int64(2) {
		t.Fatalf("JSON_LENGTH path=%v", got)
	}
}
