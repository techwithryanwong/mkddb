package cli

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func openMigrated(t *testing.T, target string) (*doc.Catalog, *storage.DiskEngine) {
	t.Helper()
	cat, err := doc.OpenCatalog(target)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	cfg := core.DefaultConfig()
	cfg.DataDir = target
	cfg.ReservedDiskBytes = 0
	cfg.BackgroundMaintenance = false
	eng, err := storage.OpenDiskEngine(cfg)
	if err != nil {
		t.Fatalf("open disk engine: %v", err)
	}
	return cat, eng
}

func readFixtureDocs(t *testing.T, rel string) []migrationDoc {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", filepath.FromSlash(rel)))
	if err != nil {
		t.Fatal(err)
	}
	docs, err := decodeBSONStream(raw)
	if err != nil {
		t.Fatal(err)
	}
	return docs
}

func findIndexSpec(t *testing.T, specs []index.IndexSpec, name string) index.IndexSpec {
	t.Helper()
	for _, s := range specs {
		if s.Name == name {
			return s
		}
	}
	t.Fatalf("index %q not found in %+v", name, specs)
	return index.IndexSpec{}
}

func TestMigrateMongodumpFixtureFidelity(t *testing.T) {
	source := filepath.Join("testdata", "mongodump")
	target := t.TempDir()
	report, err := RunMigrateWithReport(MigrateOptions{
		Source: source, TargetDir: target, Format: "mongodump",
	})
	if err != nil {
		t.Fatalf("migrate mongodump: %v", err)
	}
	if report.Format != "mongodump" || report.Documents != 5 || len(report.Collections) != 2 || report.Indexes != 8 {
		t.Fatalf("report summary = format=%q docs=%d collections=%d indexes=%d",
			report.Format, report.Documents, len(report.Collections), report.Indexes)
	}
	var orders, events *CollectionReport
	for i := range report.Collections {
		switch report.Collections[i].Collection {
		case "orders":
			orders = &report.Collections[i]
		case "events":
			events = &report.Collections[i]
		}
	}
	if orders == nil || events == nil {
		t.Fatalf("missing expected collections: %+v", report.Collections)
	}
	if orders.Database != "shop" || orders.Documents != 3 {
		t.Fatalf("orders report = db=%q docs=%d", orders.Database, orders.Documents)
	}
	// Value type fidelity counts across the orders fixture (including nested
	// documents/arrays).
	wantTypes := map[string]int{
		"date":     3,
		"objectId": 2,
		"binData":  1,
		"long":     3,
		"double":   3,
		"int":      3,
		"array":    3,
		"object":   6,
		"bool":     3,
		"null":     3,
	}
	for typ, want := range wantTypes {
		if got := orders.TypeCounts[typ]; got != want {
			t.Errorf("orders type %s count = %d, want %d (all=%v)", typ, got, want, orders.TypeCounts)
		}
	}
	if orders.Validator == "" || !strings.Contains(orders.Validator, "$jsonSchema") {
		t.Fatalf("orders validator = %q", orders.Validator)
	}
	// Mapped index fidelity.
	if len(orders.Indexes) != 7 {
		t.Fatalf("mapped orders indexes = %d, want 7: %+v", len(orders.Indexes), orders.Indexes)
	}
	status := findIndexSpec(t, orders.Indexes, "status_1")
	if !status.Unique || status.PartialFilter == "" || status.Collation == "" || len(status.Keys) != 1 || status.Keys[0].Path != "status" {
		t.Fatalf("status_1 mapped spec = %+v", status)
	}
	ttl := findIndexSpec(t, orders.Indexes, "createdAt_ttl")
	if ttl.ExpireAfterSecs == nil || *ttl.ExpireAfterSecs != 3600 {
		t.Fatalf("createdAt_ttl mapped spec = %+v", ttl)
	}
	sparse := findIndexSpec(t, orders.Indexes, "code_sparse")
	if !sparse.Sparse {
		t.Fatalf("code_sparse mapped spec = %+v", sparse)
	}
	hidden := findIndexSpec(t, orders.Indexes, "region_hidden")
	if !hidden.Hidden {
		t.Fatalf("region_hidden mapped spec = %+v", hidden)
	}
	hashed := findIndexSpec(t, orders.Indexes, "code_hashed")
	if hashed.Kind != index.KindHash {
		t.Fatalf("code_hashed mapped spec = %+v", hashed)
	}
	text := findIndexSpec(t, orders.Indexes, "text_search")
	if text.Kind != index.KindText || text.DefaultLanguage != "english" || len(text.Weights) != 2 {
		t.Fatalf("text_search mapped spec = %+v", text)
	}
	weightByPath := map[string]uint32{}
	for _, w := range text.Weights {
		weightByPath[w.Path] = w.Weight
	}
	if weightByPath["title"] != 10 || weightByPath["body"] != 2 {
		t.Fatalf("text weights = %v", weightByPath)
	}
	wild := findIndexSpec(t, orders.Indexes, "wildcard_all")
	if wild.Kind != index.KindWildcard || len(wild.WildcardProjection) != 1 || wild.WildcardProjection[0] != "secret" {
		t.Fatalf("wildcard_all mapped spec = %+v", wild)
	}
	// Supported indexes are materialized; text/wildcard are mapped but skipped
	// by the runtime manager with a note.
	created := strings.Join(orders.CreatedIndexes, ",")
	for _, want := range []string{"status_1", "createdAt_ttl", "code_sparse", "region_hidden", "code_hashed"} {
		if !strings.Contains(created, want) {
			t.Errorf("orders created indexes %q missing %q", created, want)
		}
	}
	skipped := strings.Join(orders.SkippedIndexes, ",")
	if !strings.Contains(skipped, "text_search") || !strings.Contains(skipped, "wildcard_all") || len(orders.SkippedIndexes) != 2 {
		t.Fatalf("orders skipped indexes = %v", orders.SkippedIndexes)
	}

	if events.Database != "analytics" || events.Documents != 2 || events.TimeSeries == nil {
		t.Fatalf("events report = %+v", events)
	}
	if events.TimeSeries.TimeField != "ts" || events.TimeSeries.MetaField != "meta" ||
		events.TimeSeries.Granularity != "seconds" || events.TimeSeries.BucketSpanSecs != 3600 {
		t.Fatalf("events timeseries options = %+v", events.TimeSeries)
	}
	if len(events.Indexes) != 1 || events.Indexes[0].Name != "meta_1" || len(events.CreatedIndexes) != 1 {
		t.Fatalf("events indexes = %+v created=%v", events.Indexes, events.CreatedIndexes)
	}

	// Fidelity report rendering and JSON round-trip.
	textReport := report.String()
	if !strings.Contains(textReport, "collection=shop.orders documents=3") ||
		!strings.Contains(textReport, "collection=analytics.events documents=2") ||
		!strings.Contains(textReport, "date:3") {
		t.Fatalf("report rendering:\n%s", textReport)
	}
	reportPath := filepath.Join(t.TempDir(), "report.json")
	if err := report.WriteJSON(reportPath); err != nil {
		t.Fatal(err)
	}
	rawReport, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatal(err)
	}
	var decoded MigrateReport
	if err := json.Unmarshal(rawReport, &decoded); err != nil || decoded.Documents != 5 || len(decoded.Collections) != 2 {
		t.Fatalf("report JSON roundtrip: %+v err=%v", decoded, err)
	}

	// Reopen the migrated data directory and verify persisted catalog options
	// and byte-identical documents.
	cat, eng := openMigrated(t, target)
	savedOrders, err := cat.GetCollection("shop", "orders")
	if err != nil {
		t.Fatal(err)
	}
	if savedOrders.Options.Validator == "" || !strings.Contains(savedOrders.Options.Validator, "$jsonSchema") {
		t.Fatalf("persisted validator = %q", savedOrders.Options.Validator)
	}
	savedEvents, err := cat.GetCollection("analytics", "events")
	if err != nil {
		t.Fatal(err)
	}
	if savedEvents.Options.TimeSeries == nil || savedEvents.Options.TimeSeries.TimeField != "ts" ||
		savedEvents.Options.TimeSeries.BucketSpanSecs != 3600 {
		t.Fatalf("persisted timeseries options = %+v", savedEvents.Options.TimeSeries)
	}
	fixtureOrders := readFixtureDocs(t, "mongodump/shop/orders.bson")
	var stored [][]byte
	if err := eng.ScanDocs("shop.orders", storage.SnapshotTS(^uint64(0)), func(r storage.DocRecord) error {
		stored = append(stored, append([]byte(nil), r.Bytes...))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(stored) != len(fixtureOrders) {
		t.Fatalf("stored orders docs = %d, want %d", len(stored), len(fixtureOrders))
	}
	for i := range fixtureOrders {
		if !bytes.Equal(stored[i], fixtureOrders[i].raw) {
			t.Fatalf("stored order %d bytes differ from fixture", i)
		}
		decoded, err := codec.DecodeBSON(stored[i])
		if err != nil {
			t.Fatal(err)
		}
		if v, _ := codec.Get(decoded, "big"); v.Kind != core.KindInt64 {
			t.Fatalf("order %d big type = %s", i, v.TypeName())
		}
		if v, _ := codec.Get(decoded, "createdAt"); v.Kind != core.KindDateTime {
			t.Fatalf("order %d createdAt type = %s", i, v.TypeName())
		}
	}
	// Validator persisted is enforced on reopened handles.
	compiled, err := doc.CompileValidator(savedOrders.Options.Validator)
	if err != nil {
		t.Fatal(err)
	}
	if err := compiled.Validate(core.Document{{Key: "amount", Value: core.Value{Kind: core.KindDouble, Double: 1}}}); err == nil {
		t.Fatal("persisted validator accepted document missing required status")
	}

	// Materialized indexes reopen and report mapped specs.
	ordersDir, err := eng.CollectionDir("shop.orders")
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := index.OpenManager("shop.orders", ordersDir, eng)
	if err != nil {
		t.Fatal(err)
	}
	reopenedSpecs := mgr.ListIndexes()
	if len(reopenedSpecs) != len(orders.CreatedIndexes) {
		t.Fatalf("reopened index specs = %d, want %d: %+v", len(reopenedSpecs), len(orders.CreatedIndexes), reopenedSpecs)
	}
	if spec := findIndexSpec(t, reopenedSpecs, "status_1"); !spec.Unique || spec.PartialFilter == "" || spec.Collation == "" {
		t.Fatalf("reopened status_1 = %+v", spec)
	}
	if spec := findIndexSpec(t, reopenedSpecs, "region_hidden"); !spec.Hidden {
		t.Fatalf("reopened hidden index = %+v", spec)
	}
	if spec := findIndexSpec(t, reopenedSpecs, "code_hashed"); spec.Kind != index.KindHash {
		t.Fatalf("reopened hashed index = %+v", spec)
	}
	if idx, ok := mgr.GetIndex("createdAt_ttl"); !ok || idx.Stats().Entries != 3 {
		t.Fatalf("reopened TTL index entries = %+v ok=%v", idx, ok)
	}
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMigrateMongoexportJSONCSVRoundTrip(t *testing.T) {
	fixtureOrders := readFixtureDocs(t, "mongodump/shop/orders.bson")

	// JSON export (canonical extended JSON lines) preserves BSON types and
	// byte-level re-encoding.
	jsonTarget := t.TempDir()
	report, err := RunMigrateWithReport(MigrateOptions{
		Source:    filepath.Join("testdata", "mongoexport", "orders.json"),
		TargetDir: jsonTarget, Format: "mongoexport", Database: "shop", Collection: "orders_json",
	})
	if err != nil {
		t.Fatalf("migrate JSON export: %v", err)
	}
	if report.Format != "json" || report.Documents != 3 || len(report.Collections) != 1 {
		t.Fatalf("JSON report = format=%q docs=%d collections=%d", report.Format, report.Documents, len(report.Collections))
	}
	if report.Collections[0].Database != "shop" || report.Collections[0].Collection != "orders_json" {
		t.Fatalf("JSON target collection = %+v", report.Collections[0])
	}
	cat, eng := openMigrated(t, jsonTarget)
	_ = cat
	var stored [][]byte
	if err := eng.ScanDocs("shop.orders_json", storage.SnapshotTS(^uint64(0)), func(r storage.DocRecord) error {
		stored = append(stored, append([]byte(nil), r.Bytes...))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(stored) != len(fixtureOrders) {
		t.Fatalf("JSON imported docs = %d, want %d", len(stored), len(fixtureOrders))
	}
	for i := range stored {
		if !bytes.Equal(stored[i], fixtureOrders[i].raw) {
			t.Fatalf("JSON→BSON doc %d bytes differ from original BSON fixture", i)
		}
		decoded, err := codec.DecodeBSON(stored[i])
		if err != nil {
			t.Fatal(err)
		}
		expected := fixtureOrders[i].doc
		if len(decoded) != len(expected) {
			t.Fatalf("doc %d field count differ", i)
		}
		for j := range expected {
			if decoded[j].Key != expected[j].Key || !core.EqualBSON(decoded[j].Value, expected[j].Value) {
				t.Fatalf("doc %d field %s type/value differ: got %v want %v", i, expected[j].Key, decoded[j].Value, expected[j].Value)
			}
		}
	}
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}

	// JSON array export is also supported.
	arrayTarget := t.TempDir()
	arrayPath := filepath.Join(t.TempDir(), "orders_array.json")
	firstLine := strings.Split(strings.TrimSpace(readTestFile(t, filepath.Join("testdata", "mongoexport", "orders.json"))), "\n")[0]
	secondLine := strings.Split(strings.TrimSpace(readTestFile(t, filepath.Join("testdata", "mongoexport", "orders.json"))), "\n")[1]
	if err := os.WriteFile(arrayPath, []byte("["+firstLine+","+secondLine+"]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	repArray, err := RunMigrateWithReport(MigrateOptions{Source: arrayPath, TargetDir: arrayTarget, Format: "json", Collection: "array_docs"})
	if err != nil || repArray.Documents != 2 {
		t.Fatalf("JSON array import = %+v err=%v", repArray, err)
	}

	// CSV export imports all fields as strings.
	csvTarget := t.TempDir()
	repCSV, err := RunMigrateWithReport(MigrateOptions{
		Source:    filepath.Join("testdata", "mongoexport", "orders.csv"),
		TargetDir: csvTarget, Format: "csv", Database: "demo", Collection: "orders_csv",
	})
	if err != nil {
		t.Fatalf("migrate CSV export: %v", err)
	}
	if repCSV.Format != "csv" || repCSV.Documents != 2 {
		t.Fatalf("CSV report = format=%q docs=%d", repCSV.Format, repCSV.Documents)
	}
	cr := repCSV.Collections[0]
	if cr.TypeCounts["string"] != 10 || cr.TypeCounts["date"] != 0 {
		t.Fatalf("CSV type counts = %v (want 10 string fields, no typed date)", cr.TypeCounts)
	}
	catCSV, engCSV := openMigrated(t, csvTarget)
	_ = catCSV
	var csvDocs []core.Document
	if err := engCSV.ScanDocs("demo.orders_csv", storage.SnapshotTS(^uint64(0)), func(r storage.DocRecord) error {
		d, err := codec.DecodeBSON(r.Bytes)
		if err != nil {
			return err
		}
		csvDocs = append(csvDocs, d)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(csvDocs) != 2 {
		t.Fatalf("CSV stored docs = %d", len(csvDocs))
	}
	if v, ok := codec.Get(csvDocs[0], "status"); !ok || v.Kind != core.KindString || v.Str != "open" {
		t.Fatalf("CSV doc status = %+v", v)
	}
	if v, _ := codec.Get(csvDocs[0], "amount"); v.Kind != core.KindString || v.Str != "42.5" {
		t.Fatalf("CSV amount = %+v", v)
	}
	if err := engCSV.Close(); err != nil {
		t.Fatal(err)
	}
}

func readTestFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func gzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestMigrateGzipDropAndOptions(t *testing.T) {
	// Gzip-compressed mongodump BSON directory input.
	dumpRoot := t.TempDir()
	shopDir := filepath.Join(dumpRoot, "shop")
	if err := os.MkdirAll(shopDir, 0o755); err != nil {
		t.Fatal(err)
	}
	bsonData := readTestFile(t, filepath.Join("testdata", "mongodump", "shop", "orders.bson"))
	if err := os.WriteFile(filepath.Join(shopDir, "orders.bson.gz"), gzipBytes(t, []byte(bsonData)), 0o644); err != nil {
		t.Fatal(err)
	}
	metaData := readTestFile(t, filepath.Join("testdata", "mongodump", "shop", "orders.metadata.json"))
	if err := os.WriteFile(filepath.Join(shopDir, "orders.metadata.json.gz"), gzipBytes(t, []byte(metaData)), 0o644); err != nil {
		t.Fatal(err)
	}
	gzTarget := t.TempDir()
	rep, err := RunMigrateWithReport(MigrateOptions{Source: dumpRoot, TargetDir: gzTarget})
	if err != nil {
		t.Fatalf("gzip dump migrate: %v", err)
	}
	if rep.Documents != 3 || len(rep.Collections) != 1 || len(rep.Collections[0].Indexes) != 7 {
		t.Fatalf("gzip dump report = %+v", rep)
	}

	// Auto format detection for file sources.
	for _, tc := range []struct {
		rel    string
		format string
		docs   int
	}{
		{"mongoexport/orders.json", "json", 3},
		{"mongoexport/orders.csv", "csv", 2},
	} {
		target := t.TempDir()
		r, err := RunMigrateWithReport(MigrateOptions{Source: filepath.Join("testdata", filepath.FromSlash(tc.rel)), TargetDir: target})
		if err != nil {
			t.Fatalf("auto detect %s: %v", tc.rel, err)
		}
		if r.Format != tc.format || r.Documents != tc.docs {
			t.Fatalf("auto detect %s = format %q docs %d", tc.rel, r.Format, r.Documents)
		}
	}

	// Existing collection without Drop conflicts; Drop replaces deterministically.
	target := t.TempDir()
	src := filepath.Join("testdata", "mongodump", "shop")
	single := filepath.Join(t.TempDir(), "orders.bson")
	if err := os.WriteFile(single, []byte(bsonData), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := RunMigrateWithReport(MigrateOptions{Source: single, TargetDir: target, Format: "bson", Database: "shop", Collection: "orders"}); err != nil {
		t.Fatal(err)
	}
	if _, err := RunMigrateWithReport(MigrateOptions{Source: single, TargetDir: target, Format: "bson", Database: "shop", Collection: "orders"}); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("duplicate collection conflict err = %v", err)
	}
	repDrop, err := RunMigrateWithReport(MigrateOptions{Source: single, TargetDir: target, Format: "bson", Database: "shop", Collection: "orders", Drop: true})
	if err != nil || repDrop.Documents != 3 {
		t.Fatalf("drop re-import = %+v err=%v", repDrop, err)
	}
	// Metadata-less single BSON import uses defaults.
	noMetaTarget := t.TempDir()
	repNoMeta, err := RunMigrateWithReport(MigrateOptions{Source: single, TargetDir: noMetaTarget, Format: "bson", Database: "d", Collection: "plain"})
	if err != nil || repNoMeta.Documents != 3 {
		t.Fatalf("single bson import = %+v err=%v", repNoMeta, err)
	}
	_ = src

	// Unsupported archive format gives a clear error and does not create a target.
	archiveTarget := filepath.Join(t.TempDir(), "never-created")
	if _, err := RunMigrateWithReport(MigrateOptions{Source: filepath.Join("testdata", "mongodump", "unsupported.archive"), TargetDir: archiveTarget}); !core.IsKind(err, core.KindUnsupported) || !strings.Contains(err.Error(), ".archive") {
		t.Fatalf("archive err = %v", err)
	}
	if _, err := os.Stat(archiveTarget); !os.IsNotExist(err) {
		t.Fatalf("unsupported archive created target dir: %v", err)
	}
}

func writeDumpCase(t *testing.T, metadata string) string {
	t.Helper()
	root := t.TempDir()
	dbDir := filepath.Join(root, "db")
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		t.Fatal(err)
	}
	bsonData := readTestFile(t, filepath.Join("testdata", "mongodump", "shop", "orders.bson"))
	if err := os.WriteFile(filepath.Join(dbDir, "coll.bson"), []byte(bsonData), 0o644); err != nil {
		t.Fatal(err)
	}
	if metadata != "" {
		if err := os.WriteFile(filepath.Join(dbDir, "coll.metadata.json"), []byte(metadata), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestMigrateUnsupportedFeaturesAndErrors(t *testing.T) {
	if _, err := RunMigrateWithReport(MigrateOptions{}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("missing options err = %v", err)
	}
	if _, err := RunMigrateWithReport(MigrateOptions{Source: filepath.Join("testdata", "mongodump"), TargetDir: t.TempDir(), Format: "bogus"}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("unknown format err = %v", err)
	}
	if _, err := RunMigrateWithReport(MigrateOptions{Source: filepath.Join(t.TempDir(), "missing"), TargetDir: t.TempDir()}); err == nil {
		t.Fatal("missing source accepted")
	}

	cases := []struct {
		name     string
		metadata string
		kind     core.Kind
		contains string
	}{
		{"capped collection", `{"options":{"capped":true,"size":4096},"indexes":[]}`, core.KindUnsupported, "capped"},
		{"encrypted fields", `{"options":{"encryptedFields":{"fields":[]}},"indexes":[]}`, core.KindUnsupported, "encrypted"},
		{"non-jsonschema validator", `{"options":{"validator":{"status":"x"}},"indexes":[]}`, core.KindUnsupported, "$jsonSchema"},
		{"unknown index key type", `{"options":{},"indexes":[{"key":{"loc":"2dspherex"},"name":"bad"}]}`, core.KindUnsupported, "index key type"},
		{"compound hashed", `{"options":{},"indexes":[{"key":{"a":"hashed","b":1},"name":"bad"}]}`, core.KindUnsupported, "compound hashed"},
		{"invalid metadata json", `{"options":`, core.KindValidation, ""},
		{"invalid validator type", `{"options":{"validator":{"$jsonSchema":{"properties":"bad"}}},"indexes":[]}`, core.KindValidation, ""},
		{"invalid index direction", `{"options":{},"indexes":[{"key":{"a":2},"name":"bad"}]}`, core.KindValidation, "direction"},
		{"sparse plus partial", `{"options":{},"indexes":[{"key":{"a":1},"name":"bad","sparse":true,"partialFilterExpression":{"a":1}}]}`, core.KindValidation, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := writeDumpCase(t, tc.metadata)
			_, err := RunMigrateWithReport(MigrateOptions{Source: root, TargetDir: t.TempDir()})
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if tc.kind != 0 && !core.IsKind(err, tc.kind) {
				t.Fatalf("err kind = %v want %v (err=%v)", core.KindOf(err), tc.kind, err)
			}
			if tc.contains != "" && !strings.Contains(err.Error(), tc.contains) {
				t.Fatalf("err %q missing %q", err.Error(), tc.contains)
			}
			// Unsupported archive features should not leave a partial target
			// collection behind when rejected during metadata parsing.
			if tc.kind == core.KindUnsupported {
				target := t.TempDir()
				if _, err := RunMigrateWithReport(MigrateOptions{Source: root, TargetDir: target}); err == nil {
					t.Fatal("unsupported feature unexpectedly succeeded")
				}
				entries, _ := os.ReadDir(target)
				if len(entries) != 0 {
					// Loading/parsing happens before opening the target; verify
					// no collection was imported.
					for _, e := range entries {
						if e.IsDir() && e.Name() != "wal" {
							t.Fatalf("unsupported migration left target data behind: %v", e.Name())
						}
					}
				}
			}
		})
	}

	// Truncated BSON stream returns a clear corrupt error.
	truncDir := t.TempDir()
	dbDir := filepath.Join(truncDir, "db")
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		t.Fatal(err)
	}
	bsonData, err := os.ReadFile(filepath.Join("testdata", "mongodump", "shop", "orders.bson"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dbDir, "coll.bson"), bsonData[:len(bsonData)/2], 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := RunMigrateWithReport(MigrateOptions{Source: truncDir, TargetDir: t.TempDir()}); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("truncated BSON err = %v", err)
	}

	// Invalid JSON export line returns a validation error.
	badJSON := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(badJSON, []byte("{\"a\":1}\nnot json\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := RunMigrateWithReport(MigrateOptions{Source: badJSON, TargetDir: t.TempDir(), Format: "json"}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad JSON export err = %v", err)
	}
}
