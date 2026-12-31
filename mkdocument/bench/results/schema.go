package results

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const ycsbGeneratedAt = "1970-01-01T00:00:00Z"

// SuiteReport is the canonical harness results document written by bench/*
// packages (search, doc, sync, and future suites).
type SuiteReport struct {
	GeneratedAt string            `json:"generated_at"`
	Environment map[string]string `json:"environment"`
	Results     []Result          `json:"results"`
}

// Result is one measured benchmark row.
type Result struct {
	Name       string             `json:"name"`
	Category   string             `json:"category,omitempty"`
	N          int                `json:"n,omitempty"`
	Params     map[string]any     `json:"params,omitempty"`
	Metrics    map[string]float64 `json:"metrics,omitempty"`
	Passed     bool               `json:"passed"`
	Target     string             `json:"target,omitempty"`
	Notes      string             `json:"notes,omitempty"`
	Skipped    bool               `json:"skipped,omitempty"`
	SkipReason string             `json:"skip_reason,omitempty"`
}

// RunSet is one or more measured suite reports that share a comparison identity
// (a committed baseline, a candidate run, or five repeated runs).
type RunSet struct {
	Source string
	Runs   []SuiteReport
}

type multiRunFile struct {
	GeneratedAt string            `json:"generated_at"`
	Environment map[string]string `json:"environment"`
	Runs        []SuiteReport     `json:"runs"`
}

type ycsbResult struct {
	Env        map[string]string `json:"env"`
	Workload   string            `json:"workload"`
	RecordSize int               `json:"record_size_bytes"`
	Threads    int               `json:"threads"`
	DurationS  float64           `json:"duration_s"`
	Ops        int64             `json:"ops"`
	OpsPerSec  float64           `json:"ops_per_sec"`
	P99Ms      float64           `json:"p99_ms"`
}

// LoadRunSet reads a results JSON file, a multi-run wrapper, a JSON array of
// suite reports, or a directory of per-run JSON files.
func LoadRunSet(path string) (RunSet, error) {
	info, err := os.Stat(path)
	if err != nil {
		return RunSet{}, err
	}
	if info.IsDir() {
		return loadDir(path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return RunSet{}, err
	}
	runs, err := parseResultsJSON(data)
	if err != nil {
		return RunSet{}, fmt.Errorf("%s: %w", path, err)
	}
	return RunSet{Source: path, Runs: runs}, nil
}

func loadDir(dir string) (RunSet, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return RunSet{}, err
	}
	var names []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if strings.HasSuffix(strings.ToLower(name), ".json") {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	if len(names) == 0 {
		return RunSet{}, fmt.Errorf("%s: no JSON result files", dir)
	}
	var runs []SuiteReport
	for _, name := range names {
		path := filepath.Join(dir, name)
		data, err := os.ReadFile(path)
		if err != nil {
			return RunSet{}, err
		}
		parsed, err := parseResultsJSON(data)
		if err != nil {
			return RunSet{}, fmt.Errorf("%s: %w", path, err)
		}
		runs = append(runs, parsed...)
	}
	return RunSet{Source: dir, Runs: runs}, nil
}

func parseResultsJSON(data []byte) ([]SuiteReport, error) {
	trim := strings.TrimSpace(string(data))
	if trim == "" {
		return nil, fmt.Errorf("empty JSON")
	}
	switch trim[0] {
	case '[':
		var arr []json.RawMessage
		if err := json.Unmarshal(data, &arr); err != nil {
			return nil, fmt.Errorf("decode array: %w", err)
		}
		if len(arr) == 0 {
			return nil, fmt.Errorf("empty results array")
		}
		var runs []SuiteReport
		for i, raw := range arr {
			parsed, err := parseResultsJSON(raw)
			if err != nil {
				return nil, fmt.Errorf("array[%d]: %w", i, err)
			}
			runs = append(runs, parsed...)
		}
		return runs, ValidateRuns(runs)
	case '{':
		var probe map[string]json.RawMessage
		if err := json.Unmarshal(data, &probe); err != nil {
			return nil, fmt.Errorf("decode object: %w", err)
		}
		if _, ok := probe["runs"]; ok {
			var multi multiRunFile
			if err := json.Unmarshal(data, &multi); err != nil {
				return nil, fmt.Errorf("decode multi-run file: %w", err)
			}
			if len(multi.Runs) == 0 {
				return nil, fmt.Errorf("multi-run file has empty runs")
			}
			runs := make([]SuiteReport, 0, len(multi.Runs))
			for i, run := range multi.Runs {
				if run.GeneratedAt == "" {
					run.GeneratedAt = multi.GeneratedAt
				}
				if len(run.Environment) == 0 {
					run.Environment = multi.Environment
				}
				if err := ValidateReport(run); err != nil {
					return nil, fmt.Errorf("runs[%d]: %w", i, err)
				}
				runs = append(runs, run)
			}
			return runs, nil
		}
		if _, ok := probe["results"]; ok {
			var report SuiteReport
			if err := json.Unmarshal(data, &report); err != nil {
				return nil, fmt.Errorf("decode suite report: %w", err)
			}
			if err := ValidateReport(report); err != nil {
				return nil, err
			}
			return []SuiteReport{report}, nil
		}
		if _, ok := probe["workload"]; ok {
			var y ycsbResult
			if err := json.Unmarshal(data, &y); err != nil {
				return nil, fmt.Errorf("decode YCSB result: %w", err)
			}
			report, err := ycsbToReport(y)
			if err != nil {
				return nil, err
			}
			return []SuiteReport{report}, nil
		}
		return nil, fmt.Errorf("unrecognized results JSON object (want results, runs, or YCSB workload)")
	default:
		return nil, fmt.Errorf("results JSON must be an object or array")
	}
}

func ycsbToReport(y ycsbResult) (SuiteReport, error) {
	if strings.TrimSpace(y.Workload) == "" {
		return SuiteReport{}, fmt.Errorf("YCSB result missing workload")
	}
	env := y.Env
	if env == nil {
		env = map[string]string{}
	}
	if env["go_version"] == "" {
		return SuiteReport{}, fmt.Errorf("YCSB result missing env.go_version")
	}
	name := fmt.Sprintf("ycsb_%s_size%d_c%d", strings.ToLower(y.Workload), y.RecordSize, y.Threads)
	report := SuiteReport{
		GeneratedAt: ycsbGeneratedAt,
		Environment: env,
		Results: []Result{{
			Name: name,
			N:    int(y.Ops),
			Metrics: map[string]float64{
				"ops_per_sec": y.OpsPerSec,
				"p99_ms":      y.P99Ms,
			},
			Passed: y.OpsPerSec >= 0,
		}},
	}
	if err := ValidateReport(report); err != nil {
		return SuiteReport{}, err
	}
	return report, nil
}

// ValidateRuns checks every suite report in a run set.
func ValidateRuns(runs []SuiteReport) error {
	if len(runs) == 0 {
		return fmt.Errorf("no runs")
	}
	for i, run := range runs {
		if err := ValidateReport(run); err != nil {
			return fmt.Errorf("run %d: %w", i+1, err)
		}
	}
	return nil
}

// ValidateReport checks the results JSON schema used by the regression gate.
func ValidateReport(r SuiteReport) error {
	if strings.TrimSpace(r.GeneratedAt) == "" {
		return fmt.Errorf("missing generated_at")
	}
	if _, err := time.Parse(time.RFC3339, r.GeneratedAt); err != nil {
		return fmt.Errorf("generated_at must be RFC3339: %w", err)
	}
	if len(r.Environment) == 0 {
		return fmt.Errorf("missing environment")
	}
	if strings.TrimSpace(r.Environment["go_version"]) == "" {
		return fmt.Errorf("environment.go_version is required")
	}
	if len(r.Results) == 0 {
		return fmt.Errorf("results must be a non-empty array")
	}
	seen := map[string]struct{}{}
	for i, res := range r.Results {
		if strings.TrimSpace(res.Name) == "" {
			return fmt.Errorf("results[%d]: missing name", i)
		}
		if _, ok := seen[res.Name]; ok {
			return fmt.Errorf("results[%d]: duplicate name %q", i, res.Name)
		}
		seen[res.Name] = struct{}{}
		if res.Skipped {
			continue
		}
		if len(res.Metrics) == 0 {
			return fmt.Errorf("results[%d] %s: missing metrics", i, res.Name)
		}
		for k, v := range res.Metrics {
			if strings.TrimSpace(k) == "" {
				return fmt.Errorf("results[%d] %s: empty metric name", i, res.Name)
			}
			if v != v { // NaN
				return fmt.Errorf("results[%d] %s: metric %s is NaN", i, res.Name, k)
			}
		}
	}
	return nil
}

// ValidatePath loads and schema-validates a results path.
func ValidatePath(path string) error {
	_, err := LoadRunSet(path)
	return err
}
