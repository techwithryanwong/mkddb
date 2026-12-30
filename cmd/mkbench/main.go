package main

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"world.local/playground/bench"
	"world.local/playground/internal/mkddb"
)

type checkResult struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail"`
}

type mkddbMetrics struct {
	RowWidth         int          `json:"row_width"`
	FDBFileBytes     int64        `json:"fdb_file_bytes"`
	FDBExpectedBytes int64        `json:"fdb_expected_bytes"`
	DatabaseDirBytes int64        `json:"database_dir_bytes"`
	BulkLoadSeconds  float64      `json:"bulk_load_seconds"`
	PointLookup      LatencyStats `json:"point_lookup"`
	ScanSeconds      float64      `json:"scan_seconds"`
	ScanCount        int64        `json:"scan_count"`
	BinaryPath       string       `json:"binary_path"`
	BinaryBytes      int64        `json:"binary_bytes"`
	StartupMs        float64      `json:"startup_ms"`
	MaxRSSKB         *int64       `json:"max_rss_kb"`
}

type baselineMetrics struct {
	Label           string       `json:"label"`
	Version         string       `json:"version"`
	DatadirBytes    int64        `json:"datadir_bytes"`
	BulkLoadSeconds float64      `json:"bulk_load_seconds"`
	PointLookup     LatencyStats `json:"point_lookup"`
	ScanSeconds     float64      `json:"scan_seconds"`
	ScanCount       int64        `json:"scan_count"`
}

type ratios struct {
	PointP50Speedup float64 `json:"point_p50_speedup"`
	PointP99Speedup float64 `json:"point_p99_speedup"`
	PointP99Us      float64 `json:"mkddb_point_p99_us"`
	ScanSpeedup     float64 `json:"scan_speedup"`
	BulkSpeedup     float64 `json:"bulk_speedup"`
	SizeRatio       float64 `json:"size_ratio_mkddb_over_baseline"`
}

type benchResults struct {
	Passed   bool            `json:"passed"`
	Error    string          `json:"error,omitempty"`
	Baseline string          `json:"baseline"`
	Rows     int64           `json:"rows"`
	Seed     int64           `json:"seed"`
	CSVBytes int64           `json:"csv_bytes"`
	Mkddb    mkddbMetrics    `json:"mkddb"`
	Base     baselineMetrics `json:"baseline_metrics"`
	Ratios   ratios          `json:"ratios"`
	Checks   []checkResult   `json:"checks"`
	Duration float64         `json:"duration_seconds"`
}

func main() {
	rootFlag := flag.String("root", "", "playground root")
	outFlag := flag.String("out", "", "results JSON path")
	rows := flag.Int64("rows", 1_000_000, "benchmark rows")
	lookups := flag.Int("lookups", 20000, "point lookup count")
	seed := flag.Int64("seed", 42, "dataset PRNG seed")
	gateBaseline := flag.String("gate-baseline", "", "prior results JSON to gate against")
	maxRegressionPct := flag.Float64("max-regression-pct", 20, "max allowed regression percent vs baseline")
	flag.Parse()
	if *rows <= 0 || *lookups <= 0 {
		fatal(errors.New("--rows and --lookups must be positive"))
	}
	root := *rootFlag
	if root == "" {
		cwd, err := os.Getwd()
		if err != nil {
			fatal(err)
		}
		root, err = findRoot(cwd)
		if err != nil {
			fatal(err)
		}
	}
	root, _ = filepath.Abs(root)
	outPath := *outFlag
	if outPath == "" {
		outPath = filepath.Join(root, ".world", "bench", "results.json")
	}
	start := time.Now()
	res := runBenchmark(root, *rows, *lookups, *seed, os.Stderr)
	res.Duration = time.Since(start).Seconds()
	if *gateBaseline != "" {
		if err := applyRegressionGate(&res, *gateBaseline, *maxRegressionPct); err != nil {
			res.Passed = false
			res.Checks = append(res.Checks, checkResult{Name: "regression_gate", Passed: false, Detail: err.Error()})
		}
	}
	if err := writeResults(outPath, res); err != nil {
		fatal(err)
	}
	enc, _ := json.MarshalIndent(res, "", "  ")
	fmt.Println(string(enc))
	if !res.Passed {
		os.Exit(1)
	}
}

func applyRegressionGate(res *benchResults, baselinePath string, maxPct float64) error {
	data, err := os.ReadFile(baselinePath)
	if err != nil {
		return fmt.Errorf("read baseline %s: %w", baselinePath, err)
	}
	var base benchResults
	if err := json.Unmarshal(data, &base); err != nil {
		return fmt.Errorf("parse baseline %s: %w", baselinePath, err)
	}
	checkPct := func(name string, cur, old float64) (string, bool) {
		if old <= 0 {
			return "", true
		}
		pct := (cur - old) / old * 100
		return fmt.Sprintf("%s %.4f vs %.4f (%+.2f%%; max +%.2f%%)", name, cur, old, pct, maxPct), pct <= maxPct
	}
	var details []string
	ok := true
	for _, pair := range []struct {
		name     string
		cur, old float64
	}{
		{"point_p50_us", res.Mkddb.PointLookup.P50Us, base.Mkddb.PointLookup.P50Us},
		{"point_p99_us", res.Mkddb.PointLookup.P99Us, base.Mkddb.PointLookup.P99Us},
		{"scan_seconds", res.Mkddb.ScanSeconds, base.Mkddb.ScanSeconds},
		{"bulk_load_seconds", res.Mkddb.BulkLoadSeconds, base.Mkddb.BulkLoadSeconds},
		{"startup_ms", res.Mkddb.StartupMs, base.Mkddb.StartupMs},
	} {
		d, passed := checkPct(pair.name, pair.cur, pair.old)
		if d != "" {
			details = append(details, d)
		}
		if !passed {
			ok = false
		}
	}
	res.Checks = append(res.Checks, checkResult{Name: "regression_gate", Passed: ok, Detail: strings.Join(details, "; ")})
	if !ok {
		res.Passed = false
	}
	return nil
}

func runBenchmark(root string, rows int64, lookups int, seed int64, log io.Writer) benchResults {
	res := benchResults{Rows: rows, Seed: seed}
	fail := func(err error) benchResults {
		res.Passed = false
		res.Error = err.Error()
		return res
	}
	benchDir := filepath.Join(root, ".world", "bench")
	if err := os.MkdirAll(benchDir, 0o755); err != nil {
		return fail(err)
	}
	csvPath := filepath.Join(benchDir, "users.csv")
	fmt.Fprintf(log, "mkbench: generating %d deterministic rows -> %s\n", rows, csvPath)
	info, err := bench.GenerateCSV(csvPath, rows, seed)
	if err != nil {
		return fail(fmt.Errorf("generate dataset: %w", err))
	}
	res.CSVBytes = info.CSVBytes

	// Build/verify the mkddb artifact (worldci normally builds it first).
	artifact := filepath.Join(root, ".world", "artifacts", "mkddb")
	if _, err := os.Stat(artifact); err != nil {
		fmt.Fprintln(log, "mkbench: building mkddb artifact...")
		if err := os.MkdirAll(filepath.Dir(artifact), 0o755); err != nil {
			return fail(err)
		}
		cmd := exec.Command("go", "build", "-o", artifact, "./cmd/mkddb")
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			return fail(fmt.Errorf("build mkddb: %v: %s", err, out))
		}
	}

	// ---- mkddb side ----
	dbDir := filepath.Join(benchDir, "mkddb-db")
	if err := os.RemoveAll(dbDir); err != nil {
		return fail(err)
	}
	db, err := mkddb.Open(dbDir)
	if err != nil {
		return fail(fmt.Errorf("open mkddb: %w", err))
	}
	fx := mkddbMetrics{BinaryPath: artifact}
	if _, err := db.Exec(`CREATE TABLE users (
		id BIGINT PRIMARY KEY AUTO_INCREMENT,
		name CHAR(32) NOT NULL,
		email CHAR(64) NOT NULL,
		age INT NOT NULL,
		score DOUBLE NOT NULL,
		created_at BIGINT NOT NULL
	)`); err != nil {
		db.Close()
		return fail(fmt.Errorf("create mkddb table: %w", err))
	}
	fmt.Fprintln(log, "mkbench: mkddb bulk loading CSV...")
	f, err := os.Open(csvPath)
	if err != nil {
		db.Close()
		return fail(err)
	}
	bulkStart := time.Now()
	importRes, err := db.ImportCSV("users", f)
	f.Close()
	fx.BulkLoadSeconds = time.Since(bulkStart).Seconds()
	if err != nil {
		db.Close()
		return fail(fmt.Errorf("mkddb import: %w", err))
	}
	if importRes.RowsAffected != rows {
		db.Close()
		return fail(fmt.Errorf("mkddb imported %d rows, want %d", importRes.RowsAffected, rows))
	}
	// Prepare and warm point lookups.
	rng := rand.New(rand.NewSource(seed + 1))
	ids := make([]int64, lookups)
	for i := range ids {
		ids[i] = 1 + rng.Int63n(rows)
	}
	stmt, err := db.Prepare(`SELECT name, age FROM users WHERE id = ?`)
	if err != nil {
		db.Close()
		return fail(err)
	}
	fmt.Fprintln(log, "mkbench: mkddb point lookups...")
	for i := 0; i < 1000 && i < len(ids); i++ {
		rs, err := stmt.Query(ids[i])
		if err != nil || len(rs.Rows) != 1 {
			db.Close()
			return fail(fmt.Errorf("mkddb warmup lookup id=%d: rows=%v err=%v", ids[i], rs, err))
		}
	}
	durs := make([]time.Duration, 0, len(ids))
	for _, id := range ids {
		start := time.Now()
		rs, err := stmt.Query(id)
		d := time.Since(start)
		if err != nil || len(rs.Rows) != 1 {
			db.Close()
			return fail(fmt.Errorf("mkddb lookup id=%d: err=%v", id, err))
		}
		durs = append(durs, d)
	}
	fx.PointLookup = summarize(durs)

	fmt.Fprintln(log, "mkbench: mkddb scan...")
	if _, err := db.Query(`SELECT COUNT(*) FROM users WHERE score > 0.5`); err != nil { // warm
		db.Close()
		return fail(err)
	}
	var bestScan time.Duration
	var scanCount int64
	for i := 0; i < 3; i++ {
		start := time.Now()
		rs, err := db.Query(`SELECT COUNT(*) FROM users WHERE score > 0.5`)
		d := time.Since(start)
		if err != nil {
			db.Close()
			return fail(err)
		}
		scanCount = rs.Rows[0][0].(int64)
		if i == 0 || d < bestScan {
			bestScan = d
		}
	}
	fx.ScanSeconds = bestScan.Seconds()
	fx.ScanCount = scanCount
	// Close checkpoints WAL and flushes data.
	if err := db.Close(); err != nil {
		return fail(fmt.Errorf("close mkddb: %w", err))
	}
	fdbPath := filepath.Join(dbDir, "users.fdb")
	fdbStat, err := os.Stat(fdbPath)
	if err != nil {
		return fail(err)
	}
	fx.FDBFileBytes = fdbStat.Size()
	hdr := make([]byte, 4096)
	hf, err := os.Open(fdbPath)
	if err != nil {
		return fail(err)
	}
	_, err = io.ReadFull(hf, hdr)
	hf.Close()
	if err != nil {
		return fail(err)
	}
	rw := int(binary.LittleEndian.Uint32(hdr[12:16]))
	fx.RowWidth = rw
	fx.FDBExpectedBytes = int64(4096) + rows*int64(rw)
	fx.DatabaseDirBytes = dirBytes(dbDir)

	astat, err := os.Stat(artifact)
	if err != nil {
		return fail(err)
	}
	fx.BinaryBytes = astat.Size()
	fx.StartupMs = measureStartup(artifact, 3)
	fx.MaxRSSKB = measureMaxRSS(artifact)
	fmt.Fprintf(log, "mkbench: mkddb done: row_width=%d fdb=%d bytes dir=%d bytes binary=%d bytes\n", rw, fx.FDBFileBytes, fx.DatabaseDirBytes, fx.BinaryBytes)
	res.Mkddb = fx

	// ---- baseline side ----
	fmt.Fprintln(log, "mkbench: starting MySQL-family baseline...")
	base, err := startBaseline(root, log)
	if err != nil {
		return fail(fmt.Errorf("baseline start: %w", err))
	}
	baseDone := false
	defer func() {
		if !baseDone {
			_ = base.Close()
		}
	}()
	bm := baselineMetrics{Label: base.Label(), Version: base.Version()}
	fmt.Fprintln(log, "mkbench: baseline bulk loading CSV...")
	blk, err := base.BulkLoadCSV(csvPath)
	if err != nil {
		_ = base.Close()
		baseDone = true
		return fail(fmt.Errorf("baseline bulk load: %w", err))
	}
	bm.BulkLoadSeconds = blk.Seconds()
	fmt.Fprintln(log, "mkbench: baseline point lookups...")
	bls, err := base.PointLookups(ids)
	if err != nil {
		_ = base.Close()
		baseDone = true
		return fail(fmt.Errorf("baseline point lookups: %w", err))
	}
	bm.PointLookup = bls
	fmt.Fprintln(log, "mkbench: baseline scan...")
	bscan, bcount, err := base.ScanCount()
	if err != nil {
		_ = base.Close()
		baseDone = true
		return fail(fmt.Errorf("baseline scan: %w", err))
	}
	bm.ScanSeconds = bscan.Seconds()
	bm.ScanCount = bcount
	dd, err := base.DatadirBytes()
	if err != nil {
		_ = base.Close()
		baseDone = true
		return fail(fmt.Errorf("baseline datadir size: %w", err))
	}
	bm.DatadirBytes = dd
	if err := base.Close(); err != nil {
		fmt.Fprintf(log, "mkbench: baseline close warning: %v\n", err)
	}
	baseDone = true

	res.Mkddb = fx
	res.Base = bm
	res.Baseline = fmt.Sprintf("%s [server %s]", bm.Label, bm.Version)

	ratio := func(num, den float64) float64 {
		if den == 0 {
			return 0
		}
		return num / den
	}
	res.Ratios = ratios{
		PointP50Speedup: ratio(bm.PointLookup.P50Us, fx.PointLookup.P50Us),
		PointP99Speedup: ratio(bm.PointLookup.P99Us, fx.PointLookup.P99Us),
		PointP99Us:      fx.PointLookup.P99Us,
		ScanSpeedup:     ratio(bm.ScanSeconds, fx.ScanSeconds),
		BulkSpeedup:     ratio(bm.BulkLoadSeconds, fx.BulkLoadSeconds),
		SizeRatio:       ratio(float64(fx.DatabaseDirBytes), float64(bm.DatadirBytes)),
	}
	addCheck := func(name string, passed bool, detail string) {
		res.Checks = append(res.Checks, checkResult{Name: name, Passed: passed, Detail: detail})
	}
	addCheck("point_lookup_p50_speedup_ge_5x", res.Ratios.PointP50Speedup >= 5,
		fmt.Sprintf("baseline p50=%.2fus mkddb p50=%.2fus speedup=%.2fx", bm.PointLookup.P50Us, fx.PointLookup.P50Us, res.Ratios.PointP50Speedup))
	addCheck("point_lookup_p99_le_500us", fx.PointLookup.P99Us <= 500,
		fmt.Sprintf("mkddb p99=%.2fus target<=500us", fx.PointLookup.P99Us))
	addCheck("scan_speedup_ge_2x", res.Ratios.ScanSpeedup >= 2,
		fmt.Sprintf("baseline=%.4fs mkddb=%.4fs speedup=%.2fx", bm.ScanSeconds, fx.ScanSeconds, res.Ratios.ScanSpeedup))
	addCheck("bulk_load_speedup_ge_2x", res.Ratios.BulkSpeedup >= 2,
		fmt.Sprintf("baseline=%.4fs mkddb=%.4fs speedup=%.2fx", bm.BulkLoadSeconds, fx.BulkLoadSeconds, res.Ratios.BulkSpeedup))
	addCheck("size_ratio_le_0.5x", res.Ratios.SizeRatio > 0 && res.Ratios.SizeRatio <= 0.5,
		fmt.Sprintf("mkddb dir=%d bytes baseline datadir=%d bytes ratio=%.4f", fx.DatabaseDirBytes, bm.DatadirBytes, res.Ratios.SizeRatio))
	addCheck("fdb_file_exact_math", fx.FDBFileBytes == fx.FDBExpectedBytes,
		fmt.Sprintf("fdb=%d expected=%d (4096 + %d*%d)", fx.FDBFileBytes, fx.FDBExpectedBytes, rows, rw))
	addCheck("binary_le_10MB", fx.BinaryBytes <= 10*1024*1024,
		fmt.Sprintf("binary=%d bytes target<=10MB", fx.BinaryBytes))
	addCheck("scan_counts_match", fx.ScanCount == bm.ScanCount,
		fmt.Sprintf("mkddb=%d baseline=%d generated_expected=%d", fx.ScanCount, bm.ScanCount, info.ScoreGtHalf))

	res.Passed = true
	for _, c := range res.Checks {
		if !c.Passed {
			res.Passed = false
		}
	}
	return res
}

func dirBytes(dir string) int64 {
	var total int64
	_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, err := d.Info(); err == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}

func measureStartup(artifact string, runs int) float64 {
	var ds []float64
	for i := 0; i < runs; i++ {
		start := time.Now()
		cmd := exec.Command(artifact, "version")
		_ = cmd.Run()
		ds = append(ds, float64(time.Since(start).Microseconds())/1000.0)
	}
	sort.Float64s(ds)
	if len(ds) == 0 {
		return 0
	}
	return ds[len(ds)/2]
}

func measureMaxRSS(artifact string) *int64 {
	if _, err := os.Stat("/usr/bin/time"); err != nil {
		return nil
	}
	out, err := exec.Command("/usr/bin/time", "-l", artifact, "version").CombinedOutput()
	if err != nil {
		return nil
	}
	for _, line := range strings.Split(string(out), "\n") {
		if strings.Contains(line, "maximum resident set size") {
			fields := strings.Fields(line)
			if len(fields) > 0 {
				if n, err := strconv.ParseInt(fields[0], 10, 64); err == nil {
					// macOS ru_maxrss is reported in bytes; record KiB.
					kb := n / 1024
					return &kb
				}
			}
		}
	}
	return nil
}

func writeResults(path string, res benchResults) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

func findRoot(start string) (string, error) {
	dir, err := filepath.Abs(start)
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "WORLD.md")); err == nil {
			if _, err2 := os.Stat(filepath.Join(dir, "go.mod")); err2 == nil {
				return dir, nil
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("could not find playground root; pass --root")
		}
		dir = parent
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "mkbench:", err)
	os.Exit(1)
}
