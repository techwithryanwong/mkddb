package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
)

func TestCLIBackupRestoreQuery(t *testing.T) {
	tmp := t.TempDir()
	dataDir := initDataDir(t, tmp, "src")
	mustCLI(t, "", "--data-dir", dataDir, "exec", `db.users.insertOne({_id:1,name:"Ada"})`, "--json")
	mustCLI(t, "", "--data-dir", dataDir, "exec", `db.users.insertOne({_id:2,name:"Bob"})`, "--json")
	mustCLI(t, "", "--data-dir", dataDir, "index", "create", "--collection", "users", "--field", "name", "--name", "name_idx")

	backupDir := filepath.Join(tmp, "bak")
	res := mustCLI(t, "", "--data-dir", dataDir, "backup", "--out", backupDir, "--include-indexes")
	if !strings.Contains(res.stdout, "backup ") {
		t.Fatalf("backup output %q", res.stdout)
	}
	if _, err := os.Stat(filepath.Join(backupDir, "manifest.json")); err != nil {
		t.Fatalf("backup manifest missing: %v", err)
	}

	restoreDir := filepath.Join(tmp, "restored")
	mustCLI(t, "", "restore", "--from", backupDir, "--to", restoreDir, "--verify")
	found := mustCLI(t, "", "--data-dir", restoreDir, "exec", `db.users.find({})`, "--json")
	docs := jsonArray(t, found.stdout)
	if len(docs) != 2 {
		t.Fatalf("restored query got %d docs: %s", len(docs), found.stdout)
	}
	names := map[string]bool{}
	for _, d := range docs {
		if v, ok := codec.Get(d, "name"); ok {
			names[v.Str] = true
		}
	}
	if !names["Ada"] || !names["Bob"] {
		t.Fatalf("restored documents missing names: %s", found.stdout)
	}

	idx := mustCLI(t, "", "--data-dir", restoreDir, "index", "list", "--collection", "users")
	if !strings.Contains(idx.stdout, "name_idx") {
		t.Fatalf("restored indexes missing name_idx: %s", idx.stdout)
	}

	healthy := mustCLI(t, "", "--data-dir", restoreDir, "doctor")
	if !strings.Contains(healthy.stdout, "OK") {
		t.Fatalf("doctor after restore: %s", healthy.stdout)
	}
}

func TestCLIDoctorDetectsCorruptFileWithRecommendation(t *testing.T) {
	tmp := t.TempDir()
	dataDir := initDataDir(t, tmp, "data")
	mustCLI(t, "", "--data-dir", dataDir, "exec", `db.users.insertOne({_id:1,name:"Ada",payload:"xxxxxxxx"})`, "--json")
	mustCLI(t, "", "--data-dir", dataDir, "doctor")

	var hotPath string
	_ = filepath.WalkDir(dataDir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, "hot-") && strings.HasSuffix(name, ".dat") && hotPath == "" {
			hotPath = path
		}
		return nil
	})
	if hotPath == "" {
		t.Fatal("no hot-tier data file found to corrupt")
	}
	raw, err := os.ReadFile(hotPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) < 64 {
		t.Fatalf("hot file too small to corrupt: %d", len(raw))
	}
	raw[len(raw)/2] ^= 0xff
	if err := os.WriteFile(hotPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	bad := runCLI(t, "", "--data-dir", dataDir, "doctor")
	if bad.code == 0 {
		t.Fatalf("doctor did not fail on corrupt file:\n%s\n%s", bad.stdout, bad.stderr)
	}
	combined := bad.stdout + bad.stderr
	if !strings.Contains(combined, "recommendation") && !strings.Contains(combined, "restore") {
		t.Fatalf("doctor missing recovery recommendation:\n%s\n%s", bad.stdout, bad.stderr)
	}
	if !strings.Contains(strings.ToLower(combined), "checksum") && !strings.Contains(strings.ToLower(combined), "corrupt") && !strings.Contains(combined, "hot-") {
		t.Fatalf("doctor missing corruption detail:\n%s\n%s", bad.stdout, bad.stderr)
	}

	jsonOut := runCLI(t, "", "--data-dir", dataDir, "doctor", "--format", "json")
	if jsonOut.code == 0 {
		t.Fatalf("doctor JSON unexpectedly succeeded")
	}
	var report struct {
		OK              bool     `json:"ok"`
		Recommendations []string `json:"recommendations"`
	}
	if err := json.Unmarshal([]byte(jsonOut.stdout), &report); err != nil {
		t.Fatalf("doctor JSON invalid: %v\n%s", err, jsonOut.stdout)
	}
	if report.OK || len(report.Recommendations) == 0 {
		t.Fatalf("doctor JSON missing recommendations: %+v", report)
	}
}

func TestCLIMigrateMongodumpFixture(t *testing.T) {
	tmp := t.TempDir()
	source, err := filepath.Abs(filepath.Join("testdata", "mongodump"))
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(tmp, "migrated")
	res := mustCLI(t, "", "migrate", "--from-mongodump", source, "--to", target)
	if !strings.Contains(res.stdout, "shop.orders") {
		t.Fatalf("migrate report missing shop.orders: %s", res.stdout)
	}
	if !strings.Contains(res.stdout, "documents=") {
		t.Fatalf("migrate report missing document counts: %s", res.stdout)
	}
	shell := mustCLI(t, "use shop\ndb.orders.find({})\nexit\n", "--data-dir", target, "shell")
	if !strings.Contains(shell.stdout, "status") && !strings.Contains(shell.stdout, "open") && !strings.Contains(shell.stdout, "paid") {
		t.Fatalf("migrated orders not queryable:\n%s\n%s", shell.stdout, shell.stderr)
	}
	idx := mustCLI(t, "", "--data-dir", target, "index", "list", "--collection", "shop.orders")
	if !strings.Contains(idx.stdout, "status_1") && !strings.Contains(idx.stdout, "createdAt_ttl") {
		t.Fatalf("migrated indexes missing mapped specs: %s", idx.stdout)
	}
}

func TestCLIPITRRequiresTargetAndRestoresBackupTime(t *testing.T) {
	tmp := t.TempDir()
	dataDir := initDataDir(t, tmp, "src")
	mustCLI(t, "", "--data-dir", dataDir, "exec", `db.users.insertOne({_id:1,name:"Ada"})`, "--json")
	backupDir := filepath.Join(tmp, "bak")
	res := mustCLI(t, "", "--data-dir", dataDir, "backup", "--out", backupDir, "--format", "json")
	var manifest struct {
		ClusterTime uint64 `json:"cluster_time"`
	}
	if err := json.Unmarshal([]byte(res.stdout), &manifest); err != nil {
		t.Fatalf("backup JSON: %v\n%s", err, res.stdout)
	}
	missing := runCLI(t, "", "pitr", "--from", backupDir, "--to", filepath.Join(tmp, "pitr-missing"))
	if missing.code == 0 {
		t.Fatalf("pitr without --target succeeded")
	}
	outDir := filepath.Join(tmp, "pitr")
	mustCLI(t, "", "pitr", "--from", backupDir, "--to", outDir, "--target", strconv.FormatUint(manifest.ClusterTime, 10))
	found := mustCLI(t, "", "--data-dir", outDir, "exec", `db.users.find({})`, "--json")
	docs := jsonArray(t, found.stdout)
	if len(docs) != 1 {
		t.Fatalf("pitr query got %d docs: %s", len(docs), found.stdout)
	}
}
