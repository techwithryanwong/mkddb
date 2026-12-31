package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
)

var (
	cliBinOnce sync.Once
	cliBinPath string
	cliBinErr  error
)

func cliBinary(t *testing.T) string {
	t.Helper()
	cliBinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "mkdocument-cli-test-*")
		if err != nil {
			cliBinErr = err
			return
		}
		bin := filepath.Join(dir, "mkdocument")
		root, err := filepath.Abs(filepath.Join("..", ".."))
		if err != nil {
			cliBinErr = err
			return
		}
		cmd := exec.Command("go", "build", "-o", bin, "./cmd/mkdocument")
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			cliBinErr = fmt.Errorf("build mkdocument: %v: %s", err, out)
			return
		}
		cliBinPath = bin
	})
	if cliBinErr != nil {
		t.Fatalf("%v", cliBinErr)
	}
	return cliBinPath
}

type cliRun struct {
	stdout string
	stderr string
	code   int
}

func runCLI(t *testing.T, stdin string, args ...string) cliRun {
	t.Helper()
	cmd := exec.Command(cliBinary(t), args...)
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var out, errOut bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	err := cmd.Run()
	code := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else {
			t.Fatalf("run mkdocument %v: %v", args, err)
		}
	}
	return cliRun{stdout: out.String(), stderr: errOut.String(), code: code}
}

func mustCLI(t *testing.T, stdin string, args ...string) cliRun {
	t.Helper()
	res := runCLI(t, stdin, args...)
	if res.code != 0 {
		t.Fatalf("mkdocument %v exited %d\nstdout:\n%s\nstderr:\n%s", args, res.code, res.stdout, res.stderr)
	}
	return res
}

func jsonArray(t *testing.T, raw string) []core.Document {
	t.Helper()
	wrapped, err := codec.FromJSON(`{"docs":` + strings.TrimSpace(raw) + `}`)
	if err != nil {
		t.Fatalf("output is not JSON array: %v\n%s", err, raw)
	}
	arr, ok := codec.Get(wrapped, "docs")
	if !ok || arr.Kind != core.KindArray {
		t.Fatalf("output is not JSON array: %s", raw)
	}
	docs := make([]core.Document, 0, len(arr.Array))
	for _, ev := range arr.Array {
		if ev.Kind != core.KindDocument {
			t.Fatalf("array element not a doc: %+v", ev)
		}
		docs = append(docs, ev.Doc)
	}
	return docs
}

func TestCLIInitExecShellStatsDoctorExplainIndex(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	res := mustCLI(t, "", "init", "--data-dir", dataDir)
	if !strings.Contains(res.stdout, "initialized") {
		t.Fatalf("init output %q", res.stdout)
	}
	if fi, err := os.Stat(filepath.Join(dataDir, "catalog.json")); err != nil || fi.IsDir() {
		t.Fatalf("init did not create catalog.json: %v", err)
	}

	// One-shot exec: insert, find/projection/sort, update, aggregate.
	res = mustCLI(t, "", "--data-dir", dataDir, "exec", `db.users.insertOne({_id:1,name:"Ada",age:36})`, "--json")
	var insertRes map[string]json.RawMessage
	if err := json.Unmarshal([]byte(res.stdout), &insertRes); err != nil {
		t.Fatalf("insertOne output not JSON: %v: %s", err, res.stdout)
	}
	if string(insertRes["acknowledged"]) != "true" {
		t.Fatalf("insertOne ack: %s", res.stdout)
	}
	mustCLI(t, "", "--data-dir", dataDir, "exec", `db.users.insertMany([{_id:2,name:"Bob",age:24},{_id:3,name:"Cid",age:42}])`, "--json")
	res = mustCLI(t, "", "--data-dir", dataDir, "exec", `db.users.find({}, {sort:{age:-1}, limit:2, projection:{name:1,age:1,_id:0}})`, "--json")
	docs := jsonArray(t, res.stdout)
	if len(docs) != 2 {
		t.Fatalf("find sorted/limited got %d docs: %s", len(docs), res.stdout)
	}
	firstAge, _ := codec.Get(docs[0], "age")
	if firstAge.Int32 != 42 {
		t.Fatalf("sort desc first age=%+v", firstAge)
	}
	if _, ok := codec.Get(docs[0], "_id"); ok {
		t.Fatalf("projection excluded _id but present: %+v", docs[0])
	}
	mustCLI(t, "", "--data-dir", dataDir, "exec", `db.users.updateOne({_id:2}, {$set:{age:30}})`)
	res = mustCLI(t, "", "--data-dir", dataDir, "exec", `db.users.find({age:{$gte:30}}, {name:1})`, "--json")
	docs = jsonArray(t, res.stdout)
	if len(docs) != 3 {
		t.Fatalf("filter after update got %d: %s", len(docs), res.stdout)
	}
	res = mustCLI(t, "", "--data-dir", dataDir, "exec", `db.users.aggregate([{$group:{_id:null,total:{$sum:"$age"},n:{$count:{}}}}])`, "--json")
	docs = jsonArray(t, res.stdout)
	if len(docs) != 1 {
		t.Fatalf("aggregate output %s", res.stdout)
	}
	totalV, _ := codec.Get(docs[0], "total")
	if totalV.Int32 != 36+30+42 {
		t.Fatalf("aggregate total=%+v", totalV)
	}

	// REPL command script through stdin (multiline balanced statement).
	script := `use app
db.things.insertOne({_id:"t1", n:5, tags:["a","b"]})
db.things.insertMany([{_id:"t2", n:7}, {_id:"t3", n:9}])
show dbs
show collections
db.things.find({
  _id: "t1"
})
db.things.updateOne({_id:"t2"}, {$set:{n:8}})
db.things.countDocuments({n:{$gte:7}})
db.things.aggregate([{$group:{_id:null,total:{$sum:"$n"},c:{$count:{}}}}])
exit
`
	runCLIRes := mustCLI(t, script, "--data-dir", dataDir, "shell")
	for _, want := range []string{`"app"`, `"things"`, `"t1"`, `"total":{"$numberInt":"22"}`, `"c":{"$numberInt":"3"}`} {
		if !strings.Contains(runCLIRes.stdout, want) {
			t.Fatalf("shell script output missing %q:\n%s\nerr:\n%s", want, runCLIRes.stdout, runCLIRes.stderr)
		}
	}

	// Explain (command JSON and mongosh-style).
	res = mustCLI(t, "", "--data-dir", dataDir, "explain", `{"find":"users","filter":{"age":{"$gte":30}}}`, "--format", "json")
	var explainObj map[string]any
	if err := json.Unmarshal([]byte(res.stdout), &explainObj); err != nil {
		t.Fatalf("explain JSON invalid: %v\n%s", err, res.stdout)
	}
	if len(explainObj) == 0 {
		t.Fatalf("explain JSON empty")
	}
	res = mustCLI(t, "", "--data-dir", dataDir, "explain", `db.users.find({name:"Ada"})`)
	if !strings.Contains(res.stdout, "Scan") && !strings.Contains(res.stdout, "Filter") {
		t.Fatalf("explain text missing plan operators:\n%s", res.stdout)
	}

	// Index list/create/drop.
	idxCreate := mustCLI(t, "", "--data-dir", dataDir, "index", "create", "--collection", "users", "--field", "name:desc", "--name", "name_idx", "--unique")
	if !strings.Contains(idxCreate.stdout, "created index") {
		t.Fatalf("index create output %q", idxCreate.stdout)
	}
	res = mustCLI(t, "", "--data-dir", dataDir, "index", "list", "--collection", "users")
	var specs []index.IndexSpec
	if err := json.Unmarshal([]byte(res.stdout), &specs); err != nil {
		t.Fatalf("index list output not JSON: %v\n%s", err, res.stdout)
	}
	foundNameIdx := false
	for _, s := range specs {
		if s.Name == "name_idx" {
			foundNameIdx = true
			if !s.Unique || len(s.Keys) != 1 || s.Keys[0].Path != "name" || s.Keys[0].Dir != index.Desc {
				t.Fatalf("index spec mismatch: %+v", s)
			}
		}
	}
	if !foundNameIdx {
		t.Fatalf("created index not listed: %+v", specs)
	}
	mustCLI(t, "", "--data-dir", dataDir, "index", "drop", "--collection", "users", "--name", "name_idx")
	res = mustCLI(t, "", "--data-dir", dataDir, "index", "list", "--collection", "users")
	specs = nil
	if err := json.Unmarshal([]byte(res.stdout), &specs); err != nil {
		t.Fatalf("index list after drop: %v", err)
	}
	for _, s := range specs {
		if s.Name == "name_idx" {
			t.Fatalf("index not dropped: %+v", specs)
		}
	}

	// Stats JSON + exit codes.
	res = mustCLI(t, "", "--data-dir", dataDir, "stats", "--format", "json")
	var stats struct {
		DataDir     string `json:"data_dir"`
		Documents   uint64 `json:"documents"`
		Collections []struct {
			Name      string   `json:"name"`
			Documents uint64   `json:"documents"`
			Indexes   []string `json:"indexes"`
		} `json:"collections"`
	}
	if err := json.Unmarshal([]byte(res.stdout), &stats); err != nil {
		t.Fatalf("stats JSON invalid: %v\n%s", err, res.stdout)
	}
	if stats.DataDir != dataDir || stats.Documents < 6 {
		t.Fatalf("stats mismatch: %+v", stats)
	}
	missing := runCLI(t, "", "--data-dir", filepath.Join(tmp, "does-not-exist"), "stats")
	if missing.code == 0 {
		t.Fatalf("stats on missing dir returned exit 0")
	}
	badExec := runCLI(t, "", "--data-dir", dataDir, "exec", "not-an-mql-statement")
	if badExec.code == 0 {
		t.Fatalf("invalid exec returned exit 0")
	}

	// Doctor healthy then corrupt manifest detection.
	docOut := mustCLI(t, "", "--data-dir", dataDir, "doctor")
	if !strings.Contains(docOut.stdout, "OK") {
		t.Fatalf("doctor healthy output %q", docOut.stdout)
	}
	// Corrupt a collection manifest.json and confirm non-zero exit + message.
	var manifestPath string
	_ = filepath.WalkDir(dataDir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if filepath.Base(path) == "manifest.json" && manifestPath == "" {
			manifestPath = path
		}
		return nil
	})
	if manifestPath == "" {
		t.Fatalf("no collection manifest found in %s", dataDir)
	}
	if err := os.WriteFile(manifestPath, []byte("{corrupt manifest"), 0o644); err != nil {
		t.Fatal(err)
	}
	docBad := runCLI(t, "", "--data-dir", dataDir, "doctor")
	if docBad.code == 0 {
		t.Fatalf("doctor did not fail on corrupt manifest:\n%s\n%s", docBad.stdout, docBad.stderr)
	}
	if !strings.Contains(docBad.stdout, "manifest") && !strings.Contains(docBad.stdout, "failed") && !strings.Contains(docBad.stderr, "corrupt") {
		t.Fatalf("doctor corruption message missing:\n%s\n%s", docBad.stdout, docBad.stderr)
	}

}

func initDataDir(t *testing.T, root, name string) string {
	t.Helper()
	dir := filepath.Join(root, name)
	mustCLI(t, "", "init", "--data-dir", dir)
	return dir
}

func TestCLIImportExportRoundTripsAndMongoFixtures(t *testing.T) {
	tmp := t.TempDir()
	// JSON fixture with nested docs/arrays/numbers/types.
	inJSON := filepath.Join(tmp, "in.json")
	input := `{"_id":1,"name":"Ada","age":36,"score":1.5,"active":true,"tags":["a","b"],"nested":{"x":1}}
{"_id":2,"name":"Bob","age":20,"score":2.5,"active":false,"tags":["c"],"nested":{"x":2}}
`
	if err := os.WriteFile(inJSON, []byte(input), 0o644); err != nil {
		t.Fatal(err)
	}
	d1 := initDataDir(t, tmp, "json1")
	res := mustCLI(t, "", "--data-dir", d1, "import", "--collection", "users", "--file", inJSON, "--format", "json")
	if !strings.Contains(res.stdout, "imported 2") {
		t.Fatalf("import output %q", res.stdout)
	}
	outJSON1 := filepath.Join(tmp, "out1.json")
	mustCLI(t, "", "--data-dir", d1, "export", "--collection", "users", "--file", outJSON1, "--format", "json")
	// Re-import export into a fresh data dir and re-export byte-identically.
	d2 := initDataDir(t, tmp, "json2")
	mustCLI(t, "", "--data-dir", d2, "import", "--collection", "u2", "--file", outJSON1, "--format", "json")
	outJSON2 := filepath.Join(tmp, "out2.json")
	mustCLI(t, "", "--data-dir", d2, "export", "--collection", "u2", "--file", outJSON2, "--format", "json")
	b1, _ := os.ReadFile(outJSON1)
	b2, _ := os.ReadFile(outJSON2)
	if !bytes.Equal(b1, b2) {
		t.Fatalf("JSON roundtrip not byte-identical:\n%s\n---\n%s", b1, b2)
	}
	if !strings.Contains(string(b1), `"Ada"`) || !strings.Contains(string(b1), `"nested"`) {
		t.Fatalf("JSON export missing content: %s", b1)
	}

	// CSV round-trip byte-identical.
	outCSV1 := filepath.Join(tmp, "out1.csv")
	mustCLI(t, "", "--data-dir", d1, "export", "--collection", "users", "--file", outCSV1, "--format", "csv")
	csvRaw, _ := os.ReadFile(outCSV1)
	if len(csvRaw) == 0 || !strings.Contains(string(csvRaw), "name,age") {
		t.Fatalf("CSV export unexpected: %s", csvRaw)
	}
	d3 := initDataDir(t, tmp, "csv")
	mustCLI(t, "", "--data-dir", d3, "import", "--collection", "c2", "--file", outCSV1, "--format", "csv")
	outCSV2 := filepath.Join(tmp, "out2.csv")
	mustCLI(t, "", "--data-dir", d3, "export", "--collection", "c2", "--file", outCSV2, "--format", "csv")
	c2, _ := os.ReadFile(outCSV2)
	if !bytes.Equal(csvRaw, c2) {
		t.Fatalf("CSV roundtrip not byte-identical:\n%s\n---\n%s", csvRaw, c2)
	}

	// BSON round-trip byte-identical (format from arbitrary extension given explicitly).
	outBSON1 := filepath.Join(tmp, "out1.dat")
	mustCLI(t, "", "--data-dir", d1, "export", "--collection", "users", "--file", outBSON1, "--format", "bson")
	bson1, _ := os.ReadFile(outBSON1)
	d4 := initDataDir(t, tmp, "bson")
	mustCLI(t, "", "--data-dir", d4, "import", "--collection", "b2", "--file", outBSON1, "--format", "bson")
	outBSON2 := filepath.Join(tmp, "out2.dat")
	mustCLI(t, "", "--data-dir", d4, "export", "--collection", "b2", "--file", outBSON2, "--format", "bson")
	bson2, _ := os.ReadFile(outBSON2)
	if !bytes.Equal(bson1, bson2) {
		t.Fatalf("BSON roundtrip not byte-identical: sizes %d vs %d", len(bson1), len(bson2))
	}

	// mongoexport JSON fixture import/export fidelity.
	mongoJSON := filepath.Join("testdata", "mongoexport", "orders.json")
	d5 := initDataDir(t, tmp, "mexport")
	mustCLI(t, "", "--data-dir", d5, "import", "--collection", "orders", "--file", mongoJSON, "--format", "json")
	outOrders := filepath.Join(tmp, "orders-out.json")
	mustCLI(t, "", "--data-dir", d5, "export", "--collection", "orders", "--file", outOrders, "--format", "json")
	fixtureRaw, err := os.ReadFile(mongoJSON)
	if err != nil {
		t.Fatal(err)
	}
	fixtureDocs, err := parseExportJSON(fixtureRaw)
	if err != nil {
		t.Fatalf("parse fixture json: %v", err)
	}
	exportedRaw, _ := os.ReadFile(outOrders)
	exportedDocs, err := parseExportJSON(exportedRaw)
	if err != nil {
		t.Fatalf("parse exported json: %v", err)
	}
	if len(exportedDocs) != len(fixtureDocs) {
		t.Fatalf("mongo JSON fixture docs=%d exported=%d", len(fixtureDocs), len(exportedDocs))
	}
	for i := range fixtureDocs {
		want, _ := codec.ToExtendedJSON(fixtureDocs[i])
		got, _ := codec.ToExtendedJSON(exportedDocs[i])
		if want != got {
			t.Fatalf("mongo JSON doc %d differs:\nwant %s\ngot  %s", i, want, got)
		}
	}

	// mongoexport/mongodump BSON fixture import fidelity (concatenated BSON stream).
	mongoBSON := filepath.Join("testdata", "mongodump", "shop", "orders.bson")
	bsonFixtureRaw, err := os.ReadFile(mongoBSON)
	if err != nil {
		t.Fatal(err)
	}
	fixtureBSONDocs, err := decodeBSONStream(bsonFixtureRaw)
	if err != nil {
		t.Fatalf("decode fixture bson: %v", err)
	}
	d6 := initDataDir(t, tmp, "mbson")
	mustCLI(t, "", "--data-dir", d6, "import", "--collection", "orders", "--file", mongoBSON, "--format", "bson")
	outB := filepath.Join(tmp, "orders-out.bson")
	mustCLI(t, "", "--data-dir", d6, "export", "--collection", "orders", "--file", outB, "--format", "bson")
	outBRaw, _ := os.ReadFile(outB)
	outDocs, err := decodeBSONStream(outBRaw)
	if err != nil {
		t.Fatalf("decode exported fixture bson: %v", err)
	}
	if len(outDocs) != len(fixtureBSONDocs) {
		t.Fatalf("mongo BSON fixture docs=%d exported=%d", len(fixtureBSONDocs), len(outDocs))
	}
	for i := range fixtureBSONDocs {
		want, _ := codec.ToExtendedJSON(fixtureBSONDocs[i].doc)
		got, _ := codec.ToExtendedJSON(outDocs[i].doc)
		if want != got {
			t.Fatalf("mongo BSON doc %d differs:\nwant %s\ngot  %s", i, want, got)
		}
	}

	// Import append into an existing collection and duplicate _id rejection.
	inExtra := filepath.Join(tmp, "extra.json")
	if err := os.WriteFile(inExtra, []byte(`{"_id":3,"name":"Cid"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustCLI(t, "", "--data-dir", d1, "import", "--collection", "users", "--file", inExtra, "--format", "json")
	res = mustCLI(t, "", "--data-dir", d1, "exec", `db.users.countDocuments({})`, "--json")
	var countRes struct {
		Count uint64 `json:"count"`
	}
	if err := json.Unmarshal([]byte(res.stdout), &countRes); err != nil || countRes.Count != 3 {
		t.Fatalf("append import count=%+v err=%v out=%s", countRes, err, res.stdout)
	}
	dup := runCLI(t, "", "--data-dir", d1, "import", "--collection", "users", "--file", inExtra, "--format", "json")
	if dup.code == 0 {
		t.Fatalf("duplicate _id import unexpectedly succeeded")
	}
}

func TestCLIConfigFlagAndUsageExitCodes(t *testing.T) {
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "cfgdata")
	cfg := core.DefaultConfig()
	cfg.DataDir = dataDir
	cfg.ReservedDiskBytes = 0
	raw, err := core.MarshalConfig(cfg)
	if err != nil {
		t.Fatalf("MarshalConfig: %v", err)
	}
	cfgPath := filepath.Join(tmp, "mkdocument.json")
	if err := os.WriteFile(cfgPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	mustCLI(t, "", "--config", cfgPath, "init", "--quiet")
	res := mustCLI(t, "", "--config", cfgPath, "--format", "json", "stats", "--quiet")
	var obj map[string]any
	if err := json.Unmarshal([]byte(res.stdout), &obj); err != nil {
		t.Fatalf("stats via --config not JSON: %v\n%s", err, res.stdout)
	}
	if obj["data_dir"] != dataDir {
		t.Fatalf("config data_dir=%v want %s", obj["data_dir"], dataDir)
	}
	res = mustCLI(t, "", "--config", cfgPath, "exec", `db.x.insertOne({_id:1})`, "--format", "json")
	if !strings.Contains(res.stdout, "acknowledged") {
		t.Fatalf("exec via --config output %s", res.stdout)
	}
	unknown := runCLI(t, "", "definitely-not-a-command")
	if unknown.code != 2 {
		t.Fatalf("unknown command exit=%d want 2", unknown.code)
	}
	help := runCLI(t, "", "help")
	if help.code != 0 || !strings.Contains(help.stdout, "usage: mkdocument") {
		t.Fatalf("help exit=%d out=%s", help.code, help.stdout)
	}
}
