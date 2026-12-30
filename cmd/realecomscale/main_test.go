package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func testMD(t *testing.T) string {
	t.Helper()
	path, err := filepath.Abs("../../../../REALECOMTEST.md")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Skipf("REALECOMTEST.md unavailable: %v", err)
	}
	return path
}

func TestCorpusExtractionManifestClassesAndDAG(t *testing.T) {
	md := testMD(t)
	data, err := os.ReadFile(md)
	if err != nil {
		t.Fatal(err)
	}
	m, err := buildManifest(md, data)
	if err != nil {
		t.Fatal(err)
	}
	if m.QueryCount != 1000 || m.ReadCount != 700 || m.WriteCount != 300 || m.Sections != 12 {
		t.Fatalf("counts q=%d read=%d write=%d sections=%d", m.QueryCount, m.ReadCount, m.WriteCount, m.Sections)
	}
	if len(m.Tables) != 20 {
		t.Fatalf("tables=%d", len(m.Tables))
	}
	if len(m.ReferenceCounts) != 20 {
		t.Fatalf("reference counts=%d", len(m.ReferenceCounts))
	}
	if m.ReferenceCounts["customers"] != 200000 || m.ReferenceCounts["daily_sales"] != 750000 {
		t.Fatalf("reference counts=%v", m.ReferenceCounts)
	}
	seen := map[string]bool{}
	classes := map[string]int{}
	for i, q := range m.Queries {
		wantID := "Q" + pad4(i+1)
		if q.ID != wantID {
			t.Fatalf("query[%d] id=%s want %s", i, q.ID, wantID)
		}
		if seen[q.ID] {
			t.Fatalf("duplicate id %s", q.ID)
		}
		seen[q.ID] = true
		if !strings.HasSuffix(strings.TrimSpace(q.Text), ";") {
			t.Fatalf("%s text not preserved with terminator: %q", q.ID, q.Text)
		}
		if q.SQL == "" || strings.HasSuffix(strings.TrimSpace(q.SQL), ";") {
			t.Fatalf("%s sql not trimmed: %q", q.ID, q.SQL)
		}
		if q.Class == "" || q.Tables == nil {
			t.Fatalf("%s missing class/tables", q.ID)
		}
		classes[q.Class]++
	}
	byID := map[string]CorpusQuery{}
	for _, q := range m.Queries {
		byID[q.ID] = q
	}
	for _, id := range []string{"Q0642", "Q0643"} {
		if byID[id].Class != "correlated_scalar_aggregate" {
			t.Fatalf("%s class=%s", id, byID[id].Class)
		}
	}
	for _, id := range []string{"Q0968", "Q0969", "Q0970"} {
		if byID[id].Class != "correlated_subquery_dml" {
			t.Fatalf("%s class=%s", id, byID[id].Class)
		}
	}
	if byID["Q0971"].Class != "rollup_recompute" {
		t.Fatalf("Q0971 class=%s", byID["Q0971"].Class)
	}
	for _, cls := range []string{
		"point_lookup", "index_range_prefix", "filtered_scan_pagination", "join", "grouped_aggregate",
		"semi_anti_subquery", "correlated_scalar_aggregate", "cte_window_setop",
		"single_row_insert", "multi_row_upsert_insert_select", "point_update_delete",
		"predicate_multirow_update_delete", "join_multitable_dml", "correlated_subquery_dml", "rollup_recompute",
	} {
		if classes[cls] == 0 {
			t.Fatalf("no queries classified as %s", cls)
		}
	}
	// Dependencies must be a DAG (all edges point to earlier writes).
	for _, q := range m.Queries {
		for _, dep := range q.DependsOn {
			depQ := byID[dep]
			if depQ.Index >= q.Index {
				t.Fatalf("dependency %s -> %s not earlier", dep, q.ID)
			}
		}
	}
}

func pad4(n int) string {
	s := "0000" + itoaInt(n)
	return s[len(s)-4:]
}

func itoaInt(n int) string {
	if n == 0 {
		return "0"
	}
	var b [16]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

func TestSeedSmokeDeterministicFixturesAndDenseRowids(t *testing.T) {
	md := testMD(t)
	dir1 := t.TempDir()
	dir2 := t.TempDir()
	_, info1, err := generateSeed(md, dir1, "smoke")
	if err != nil {
		t.Fatal(err)
	}
	_, info2, err := generateSeed(md, dir2, "smoke")
	if err != nil {
		t.Fatal(err)
	}
	if info1.TSVSHA256 != info2.TSVSHA256 {
		t.Fatalf("seed not deterministic: %s != %s", info1.TSVSHA256, info2.TSVSHA256)
	}
	if info1.TotalRows < 23000 || info1.TotalRows > 27000 {
		t.Fatalf("smoke total rows=%d not ~24k", info1.TotalRows)
	}
	// Every auto-id table must have dense sequential IDs 1..N with no sparse
	// high explicit rowid expanding mkddb's slot space.
	for table, count := range info1.RowidMaxID {
		if count != info1.Tables[table] {
			t.Fatalf("%s rowid max %d != rows %d", table, count, info1.Tables[table])
		}
		f, err := os.Open(filepath.Join(dir1, table+".tsv"))
		if err != nil {
			t.Fatal(err)
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<16), 1<<20)
		line := int64(0)
		for sc.Scan() {
			line++
			fields := strings.Split(sc.Text(), "\t")
			if len(fields) == 0 || fields[0] != itoaInt(int(line)) {
				f.Close()
				t.Fatalf("%s row %d id field=%q (sparse or non-contiguous)", table, line, fields[0])
			}
		}
		f.Close()
		if line != count {
			t.Fatalf("%s lines=%d want %d", table, line, count)
		}
	}
	// Mid and reference tier counts stay in the documented scale bands.
	data, _ := os.ReadFile(md)
	m, _ := buildManifest(md, data)
	bounds := map[string][2]int64{"mid": {800000, 1300000}, "reference": {9000000, 11000000}}
	for tier, band := range bounds {
		counts := seedCountsForTier(tier, m.ReferenceCounts)
		var total int64
		for _, n := range counts {
			total += n
		}
		if total < band[0] || total > band[1] {
			t.Fatalf("%s rows=%d not in [%d,%d]", tier, total, band[0], band[1])
		}
	}
	readFile := func(name string) string {
		b, err := os.ReadFile(filepath.Join(dir1, name+".tsv"))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	cust := readFile("customers")
	for _, want := range []string{"1\talice@example.test\t", "42\tfrank@example.test\t", "5001\tnoah@example.test\t"} {
		if !strings.Contains(cust, want) {
			t.Fatalf("customers missing fixture %q", want)
		}
	}
	addr := readFile("addresses")
	for _, want := range []string{"1\t1\t", "42\t42\t", "1001\t1001\t"} {
		if !strings.Contains(addr, want) {
			t.Fatalf("addresses missing fixture %q", want)
		}
	}
	if !strings.Contains(readFile("categories"), "electronics\telectronics") {
		t.Fatalf("categories root slugs missing")
	}
	if !strings.Contains(readFile("products"), "SKU-000001") || !strings.Contains(readFile("products"), "SKU-001001") {
		t.Fatalf("products SKU fixtures missing")
	}
	if !strings.Contains(readFile("product_variants"), "VAR-001200") || !strings.Contains(readFile("product_variants"), "BC-001200") {
		t.Fatalf("variant fixtures missing")
	}
	for _, code := range []string{"WH-USE", "WH-NL"} {
		if !strings.Contains(readFile("warehouses"), code) {
			t.Fatalf("warehouse fixture %s missing", code)
		}
	}
	for _, code := range []string{"WELCOME10", "APPONLY10", "PROMO-500"} {
		if !strings.Contains(readFile("coupons"), code) {
			t.Fatalf("coupon fixture %s missing", code)
		}
	}
	if !strings.Contains(readFile("carts"), "1\t1\t0000000000000000000000000000000000000000000000000000000000000001\t") {
		t.Fatalf("cart 1 session token fixture missing")
	}
	orders := readFile("orders")
	for _, num := range []string{"ORD-000001", "ORD-000042", "ORD-001001"} {
		if !strings.Contains(orders, num) {
			t.Fatalf("order fixture %s missing", num)
		}
	}
	ret := readFile("returns")
	for _, num := range []string{"RET-000001", "RET-000042"} {
		if !strings.Contains(ret, num) {
			t.Fatalf("return fixture %s missing", num)
		}
	}
	pay := readFile("payments")
	for _, want := range []string{"stripe_0000001", "paypal_0000002"} {
		if !strings.Contains(pay, want) {
			t.Fatalf("payment provider fixture %s missing", want)
		}
	}
	ds := readFile("daily_sales")
	if !strings.Contains(ds, "2026-12-19\t") || !strings.Contains(ds, "2026-12-14\t") || !strings.Contains(ds, "2024-01-01\t") {
		t.Fatalf("daily_sales missing recent/old seed dates")
	}
	// sql literal formatting sanity check for determinism/loader.
	if got := sqlFieldLiteral(`\N`, TableColumnDef{Type: "BIGINT"}); got != "NULL" {
		t.Fatalf("null literal=%q", got)
	}
	if got := sqlFieldLiteral("alice@example.test", TableColumnDef{Type: "VARCHAR(160)"}); got != "'alice@example.test'" {
		t.Fatalf("string literal=%q", got)
	}
	// Combined hash must be reproducible bytes, not path-dependent.
	if info1.TSVSHA256 == "" || len(info1.TSVSHA256) != 64 {
		t.Fatalf("bad sha=%q", info1.TSVSHA256)
	}
	if d := sha256.Sum256([]byte("x")); hex.EncodeToString(d[:]) == "" {
		t.Fatal("unreachable")
	}
}

func TestCheckedInManifestExpectationsAndSmokeBaselines(t *testing.T) {
	manifestPath, err := filepath.Abs("../../bench/realecom/manifest.json")
	if err != nil {
		t.Fatal(err)
	}
	m, err := loadManifest(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	md := testMD(t)
	data, _ := os.ReadFile(md)
	sum := sha256.Sum256(data)
	if m.SourceSHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("manifest source hash stale: %s != current", m.SourceSHA256)
	}
	if m.QueryCount != 1000 || m.ReadCount != 700 || m.WriteCount != 300 {
		t.Fatalf("manifest counts=%d/%d/%d", m.QueryCount, m.ReadCount, m.WriteCount)
	}
	readExpected, writeExpected := 0, 0
	for _, q := range m.Queries {
		if q.Kind == "read" {
			if len(q.ExpectedResultSHA256) != 64 {
				t.Fatalf("%s missing expected result digest", q.ID)
			}
			readExpected++
		} else {
			if q.ExpectedAffectedRows == nil {
				t.Fatalf("%s missing expected affected rows", q.ID)
			}
			writeExpected++
		}
	}
	if readExpected != 700 || writeExpected != 300 {
		t.Fatalf("expected fields read=%d write=%d", readExpected, writeExpected)
	}
	if len(m.ExpectedTableStateSHA256) != 20 {
		t.Fatalf("expected state hashes=%d", len(m.ExpectedTableStateSHA256))
	}
	baseDir, _ := filepath.Abs("../../bench/realecom/baselines")
	loadReport := func(name string) BenchmarkReport {
		b, err := os.ReadFile(filepath.Join(baseDir, name))
		if err != nil {
			t.Fatalf("baseline %s: %v", name, err)
		}
		var r BenchmarkReport
		if err := json.Unmarshal(b, &r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	mkRead := loadReport("smoke_mkddb_read.json")
	myRead := loadReport("smoke_mysql_read.json")
	if mkRead.QueryCount != 700 || len(mkRead.BaselineMismatches) != 0 {
		t.Fatalf("mkddb read baseline q=%d mismatches=%d", mkRead.QueryCount, len(mkRead.BaselineMismatches))
	}
	mkBy := map[string]QueryResult{}
	for _, q := range mkRead.QueryResults {
		mkBy[q.ID] = q
	}
	for _, q := range myRead.QueryResults {
		got := mkBy[q.ID]
		if got.RowsReturned != q.RowsReturned || got.ResultSHA256 != q.ResultSHA256 {
			t.Fatalf("%s smoke read mismatch mk=%v my=%v", q.ID, got, q)
		}
	}
	mkWrite := loadReport("smoke_mkddb_write.json")
	myWrite := loadReport("smoke_mysql_write.json")
	if mkWrite.QueryCount != 300 || len(mkWrite.BaselineMismatches) != 0 {
		t.Fatalf("mkddb write baseline q=%d mismatches=%d", mkWrite.QueryCount, len(mkWrite.BaselineMismatches))
	}
	if len(mkWrite.TableStateSHA256) != 20 {
		t.Fatalf("write baseline state tables=%d", len(mkWrite.TableStateSHA256))
	}
	for table, h := range m.ExpectedTableStateSHA256 {
		if mkWrite.TableStateSHA256[table] != h || myWrite.TableStateSHA256[table] != h {
			t.Fatalf("table %s state hash differs from manifest/baseline", table)
		}
	}
}
