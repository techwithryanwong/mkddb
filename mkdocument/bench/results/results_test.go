package results

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func testdata(t *testing.T, parts ...string) string {
	t.Helper()
	return filepath.Join(append([]string{"testdata"}, parts...)...)
}

func moduleRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

func TestValidateCommittedBaselines(t *testing.T) {
	for _, name := range []string{"doc-baseline.json", "search-baseline.json", "sync-baseline.json", "ts-baseline.json"} {
		if _, err := os.Stat(name); err != nil {
			if name == "ts-baseline.json" && os.IsNotExist(err) {
				continue
			}
			t.Errorf("%s: %v", name, err)
			continue
		}
		if err := ValidatePath(name); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestValidateRejectsInvalidFixtures(t *testing.T) {
	for _, name := range []string{"invalid-missing-results.json", "invalid-bad-metrics.json"} {
		if err := ValidatePath(testdata(t, name)); err == nil {
			t.Errorf("%s: expected schema error", name)
		}
	}
}

func TestCompareCleanFiveRunsPasses(t *testing.T) {
	report, err := ComparePaths(testdata(t, "baseline-5.json"), testdata(t, "candidate-clean-5.json"), DefaultGate())
	if err != nil {
		t.Fatal(err)
	}
	if !report.Passed {
		t.Fatalf("clean compare failed: %+v", report)
	}
}

func TestCompareThroughputRegressionDetected(t *testing.T) {
	report, err := ComparePaths(testdata(t, "baseline-5.json"), testdata(t, "candidate-qps-regress-5.json"), DefaultGate())
	if err != nil {
		t.Fatal(err)
	}
	if report.Passed || report.Regressions == 0 {
		t.Fatalf("expected throughput regression, got %+v", report)
	}
	found := false
	for _, c := range report.Comparisons {
		if c.Kind == "throughput" && c.Regressed {
			found = true
			if c.PValue >= DefaultAlpha {
				t.Errorf("throughput regression p=%v, want < %v", c.PValue, DefaultAlpha)
			}
		}
	}
	if !found {
		t.Fatal("no throughput regression row")
	}
}

func TestCompareP99RegressionDetected(t *testing.T) {
	report, err := ComparePaths(testdata(t, "baseline-5.json"), testdata(t, "candidate-p99-regress-5.json"), DefaultGate())
	if err != nil {
		t.Fatal(err)
	}
	if report.Passed {
		t.Fatalf("expected p99 regression, got %+v", report)
	}
	found := false
	for _, c := range report.Comparisons {
		if c.Kind == "p99" && c.Regressed {
			found = true
		}
	}
	if !found {
		t.Fatal("no p99 regression row")
	}
}

func TestCompareSmallDropBelowThresholdPasses(t *testing.T) {
	report, err := ComparePaths(testdata(t, "baseline-5.json"), testdata(t, "candidate-small-drop-5.json"), DefaultGate())
	if err != nil {
		t.Fatal(err)
	}
	if !report.Passed {
		t.Fatalf("4%% drop should stay under the 5%% gate: %s", FormatReport(report))
	}
}

func TestCompareDirectoryRuns(t *testing.T) {
	report, err := ComparePaths(testdata(t, "dir-baseline"), testdata(t, "dir-candidate-clean"), DefaultGate())
	if err != nil {
		t.Fatal(err)
	}
	if !report.Passed {
		t.Fatalf("directory compare failed: %s", FormatReport(report))
	}
}

func TestCompareSingleRunAppliesMedianThresholds(t *testing.T) {
	clean, err := ComparePaths(testdata(t, "single-baseline.json"), testdata(t, "single-candidate-clean.json"), DefaultGate())
	if err != nil {
		t.Fatal(err)
	}
	if !clean.Passed {
		t.Fatalf("single-run clean compare failed: %s", FormatReport(clean))
	}
	if len(clean.Warnings) == 0 {
		t.Fatal("expected warning that significance needs 5 runs")
	}
	reg, err := ComparePaths(testdata(t, "single-baseline.json"), testdata(t, "single-candidate-regress.json"), DefaultGate())
	if err != nil {
		t.Fatal(err)
	}
	if reg.Passed {
		t.Fatalf("single-run regression should fail median gate: %s", FormatReport(reg))
	}
}

func TestMannWhitneyCompleteSeparation(t *testing.T) {
	x := []float64{1, 2, 3, 4, 5}
	y := []float64{6, 7, 8, 9, 10}
	_, p := mannWhitneyTwoSided(x, y)
	if p >= 0.05 {
		t.Fatalf("complete separation p=%v, want < 0.05", p)
	}
	_, pSame := mannWhitneyTwoSided(x, x)
	if pSame < 0.05 {
		t.Fatalf("identical samples p=%v, want >= 0.05", pSame)
	}
}

func TestBenchCompareScriptFixtures(t *testing.T) {
	root := moduleRoot(t)
	script := filepath.Join(root, "scripts", "bench-compare.sh")
	if _, err := os.Stat(script); err != nil {
		t.Fatalf("missing compare script: %v", err)
	}

	run := func(args ...string) (int, string) {
		t.Helper()
		cmd := exec.Command(script, args...)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "GOPROXY=off")
		out, err := cmd.CombinedOutput()
		code := 0
		if err != nil {
			if ee, ok := err.(*exec.ExitError); ok {
				code = ee.ExitCode()
			} else {
				t.Fatalf("run %v: %v\n%s", args, err, out)
			}
		}
		return code, string(out)
	}

	fixture := func(name string) string {
		return filepath.Join("bench", "results", "testdata", name)
	}

	code, out := run(fixture("baseline-5.json"), fixture("candidate-clean-5.json"))
	if code != 0 {
		t.Fatalf("clean script exit %d\n%s", code, out)
	}
	code, out = run(fixture("baseline-5.json"), fixture("candidate-qps-regress-5.json"))
	if code != 1 {
		t.Fatalf("throughput regression script exit %d, want 1\n%s", code, out)
	}
	if !strings.Contains(out, "REGRESSION") && !strings.Contains(out, "FAIL") {
		t.Fatalf("regression output missing FAIL/REGRESSION:\n%s", out)
	}
	code, out = run(fixture("baseline-5.json"), fixture("candidate-p99-regress-5.json"))
	if code != 1 {
		t.Fatalf("p99 regression script exit %d, want 1\n%s", code, out)
	}
	code, out = run("--validate", fixture("invalid-missing-results.json"))
	if code != 2 {
		t.Fatalf("invalid schema script exit %d, want 2\n%s", code, out)
	}
	code, out = run("--self-test")
	if code != 0 {
		t.Fatalf("--self-test exit %d\n%s", code, out)
	}
}

func TestNoisyOverlapDoesNotFailWithoutSignificance(t *testing.T) {
	report, err := ComparePaths(testdata(t, "baseline-5.json"), testdata(t, "candidate-noisy-5.json"), DefaultGate())
	if err != nil {
		t.Fatal(err)
	}
	// Median may exceed 5%, but overlapping samples should not always trip the
	// p<0.05 gate. If this fixture becomes significant, the assertion below
	// still documents the actual gate behaviour.
	for _, c := range report.Comparisons {
		if c.Kind == "throughput" && c.DeltaPct < -5 && c.PValue >= DefaultAlpha && c.Regressed {
			t.Fatalf("non-significant median drop marked as regression: %+v", c)
		}
	}
}
