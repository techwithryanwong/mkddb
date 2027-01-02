package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseArgsAndAliases(t *testing.T) {
	opt, err := parseArgs([]string{"mysql", "server", "--listen", "127.0.0.1:3307"})
	if err != nil {
		t.Fatal(err)
	}
	if opt.engine != engineSQL || opt.action != actionServe || opt.listen != "127.0.0.1:3307" {
		t.Fatalf("got %+v", opt)
	}

	opt, err = parseArgs([]string{"redis"})
	if err != nil {
		t.Fatal(err)
	}
	if opt.engine != engineKV {
		t.Fatalf("engine = %q", opt.engine)
	}

	opt, err = parseArgs([]string{"document", "--", "--format", "json"})
	if err != nil {
		t.Fatal(err)
	}
	if opt.engine != engineDocument || strings.Join(opt.extra, " ") != "--format json" {
		t.Fatalf("got %+v", opt)
	}
}

func TestPlanLaunchDefaults(t *testing.T) {
	root := t.TempDir()
	plan, err := planLaunch(root, options{engine: engineSQL})
	if err != nil {
		t.Fatal(err)
	}
	if plan.action != actionCLI {
		t.Fatalf("action = %q", plan.action)
	}
	if !strings.HasSuffix(plan.dataDir, filepath.Join("data", "sql")) {
		t.Fatalf("dataDir = %q", plan.dataDir)
	}
	if got := strings.Join(plan.args, " "); !strings.Contains(got, "--db") {
		t.Fatalf("args = %v", plan.args)
	}

	plan, err = planLaunch(root, options{engine: engineKV})
	if err != nil {
		t.Fatal(err)
	}
	if plan.action != actionServe || plan.listen != "127.0.0.1:6379" {
		t.Fatalf("kv plan = %+v", plan)
	}

	plan, err = planLaunch(root, options{engine: engineDocument, action: actionServe})
	if err != nil {
		t.Fatal(err)
	}
	if plan.listen != "127.0.0.1:27017" || plan.initBinary == "" {
		t.Fatalf("document plan = %+v", plan)
	}

	plan, err = planLaunch(root, options{engine: engineDocument, extra: []string{"exec", "db.users.find({})"}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(plan.args[len(plan.args)-2:], " ") != "exec db.users.find({})" {
		t.Fatalf("document exec args = %v", plan.args)
	}
}

func TestChooseInteractively(t *testing.T) {
	in := strings.NewReader("3\n2\n")
	var out bytes.Buffer
	opt, err := chooseInteractively(in, &out, options{})
	if err != nil {
		t.Fatal(err)
	}
	if opt.engine != engineDocument || opt.action != actionServe {
		t.Fatalf("got %+v", opt)
	}
	if !strings.Contains(out.String(), "Choose an engine:") {
		t.Fatalf("menu missing: %s", out.String())
	}
}

func TestUsageIsEngineNeutral(t *testing.T) {
	text := usageText()
	for _, want := range []string{"sql", "kv", "document", "single starting point"} {
		if !strings.Contains(text, want) {
			t.Fatalf("usage missing %q", want)
		}
	}
	for _, avoid := range []string{"superior", "beat MongoDB", "WHY_US"} {
		if strings.Contains(text, avoid) {
			t.Fatalf("usage is product-focused: found %q", avoid)
		}
	}
}

func TestFindRepoRoot(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	root, err := findRepoRoot(wd)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "mkdocument", "go.mod")); err != nil {
		t.Fatalf("root %s missing mkdocument: %v", root, err)
	}
}

func TestNormalizeAll(t *testing.T) {
	for _, in := range []string{"all", "app", "stack"} {
		got, err := normalizeEngine(in)
		if err != nil || got != engineAll {
			t.Fatalf("%q => %q, %v", in, got, err)
		}
	}
}

func TestFormatAllCommands(t *testing.T) {
	root := t.TempDir()
	text := formatAllCommands(root, allEndpointsFrom(root, options{}))
	if !strings.Contains(text, "mkdocumentd") || !strings.Contains(text, "--engine both") {
		t.Fatalf("unexpected:\n%s", text)
	}
}

func TestKVRejectsCLI(t *testing.T) {
	_, err := planLaunch(t.TempDir(), options{engine: engineKV, action: actionCLI})
	if err == nil {
		t.Fatal("expected error")
	}
}
