package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

type queryResult struct {
	ID           string           `json:"id"`
	Kind         string           `json:"kind"`
	Label        string           `json:"label"`
	Section      int              `json:"section,omitempty"`
	SQL          string           `json:"sql"`
	Plan         string           `json:"plan,omitempty"`
	PlanError    string           `json:"plan_error,omitempty"`
	Rows         int64            `json:"rows"`
	Affected     int64            `json:"affected"`
	LastInsertID int64            `json:"last_insert_id,omitempty"`
	Checksum     string           `json:"checksum,omitempty"`
	DurationsMs  []float64        `json:"durations_ms,omitempty"`
	ExplainMs    float64          `json:"explain_ms,omitempty"`
	DurationMs   float64          `json:"duration_ms"`
	Counters     map[string]int64 `json:"counters,omitempty"`
	Error        string           `json:"error,omitempty"`
}

type summaryStats struct {
	Queries int     `json:"queries"`
	Runs    int     `json:"runs"`
	Errors  int     `json:"errors"`
	TotalMs float64 `json:"total_ms"`
	MeanMs  float64 `json:"mean_ms"`
	P50Ms   float64 `json:"p50_ms"`
	P95Ms   float64 `json:"p95_ms"`
	P99Ms   float64 `json:"p99_ms"`
	MaxMs   float64 `json:"max_ms"`
}

type harnessReport struct {
	Label           string            `json:"label"`
	Workload        string            `json:"workload"`
	SeedScale       float64           `json:"seed_scale"`
	SeedRows        map[string]int64  `json:"seed_rows,omitempty"`
	SeedTotalRows   int64             `json:"seed_total_rows,omitempty"`
	SeedSeconds     float64           `json:"seed_seconds,omitempty"`
	SeedStatements  int               `json:"seed_statements,omitempty"`
	Explain         bool              `json:"explain"`
	Reps            int               `json:"reps"`
	Warmup          int               `json:"warmup"`
	ServerVersion   string            `json:"server_version"`
	Hostname        string            `json:"hostname"`
	GOMAXPROCS      int               `json:"gomaxprocs"`
	GOMEMLIMIT      string            `json:"gomemlimit,omitempty"`
	GOGC            string            `json:"gogc,omitempty"`
	StartedAt       string            `json:"started_at"`
	ExplainMs       float64           `json:"explain_total_ms,omitempty"`
	TotalDurationMs float64           `json:"total_duration_ms"`
	Summary         summaryStats      `json:"summary"`
	TableCounts     map[string]int64  `json:"table_counts,omitempty"`
	TableChecksums  map[string]string `json:"table_checksums,omitempty"`
	Results         []queryResult     `json:"results"`
	Baseline        string            `json:"baseline,omitempty"`
	Mismatches      []string          `json:"mismatches,omitempty"`
}

func mysqlDSN(addr, user, password, dbname string, timeout time.Duration) string {
	cfg := mysql.NewConfig()
	cfg.User = user
	cfg.Passwd = password
	cfg.Net = "tcp"
	cfg.Addr = addr
	cfg.DBName = dbname
	cfg.ParseTime = false
	cfg.InterpolateParams = true
	cfg.Timeout = timeout
	cfg.ReadTimeout = 0
	cfg.WriteTimeout = 0
	return cfg.FormatDSN()
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 1 {
		return sorted[len(sorted)-1]
	}
	idx := int(float64(len(sorted)-1) * p)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func median(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	mid := len(cp) / 2
	if len(cp)%2 == 1 {
		return cp[mid]
	}
	return (cp[mid-1] + cp[mid]) / 2
}

func checksumRows(rows [][]any, orderInsensitive bool) string {
	const sep = 0x1f
	rowHashes := make([]string, 0, len(rows))
	for _, row := range rows {
		h := sha256.New()
		for _, val := range row {
			switch x := val.(type) {
			case nil:
				h.Write([]byte{0})
			case []byte:
				h.Write([]byte{1})
				h.Write(x)
			case string:
				h.Write([]byte{2})
				h.Write([]byte(x))
			case time.Time:
				h.Write([]byte{3})
				h.Write([]byte(x.Format(time.RFC3339Nano)))
			default:
				h.Write([]byte{4})
				fmt.Fprintf(h, "%v", x)
			}
			h.Write([]byte{sep})
		}
		rowHashes = append(rowHashes, hex.EncodeToString(h.Sum(nil)))
	}
	if orderInsensitive {
		sort.Strings(rowHashes)
	}
	h := sha256.New()
	for _, rh := range rowHashes {
		h.Write([]byte(rh))
		h.Write([]byte{sep})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func queryRows(ctx context.Context, conn *sql.DB, sqlText string, timeout time.Duration) ([][]any, int64, string, error) {
	qctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	rows, err := conn.QueryContext(qctx, sqlText)
	if err != nil {
		return nil, 0, "", err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, 0, "", err
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	var out [][]any
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, 0, "", err
		}
		row := make([]any, len(cols))
		for i, v := range vals {
			if b, ok := v.([]byte); ok {
				cp := make([]byte, len(b))
				copy(cp, b)
				row[i] = cp
			} else {
				row[i] = v
			}
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, "", err
	}
	return out, int64(len(out)), checksumRows(out, true), nil
}

func explainQuery(ctx context.Context, conn *sql.DB, sqlText string, timeout time.Duration) (string, error) {
	qctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	rows, err := conn.QueryContext(qctx, "EXPLAIN "+sqlText)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return "", err
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	var lines []string
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return "", err
		}
		parts := make([]string, len(vals))
		for i, v := range vals {
			if b, ok := v.([]byte); ok {
				parts[i] = string(b)
			} else {
				parts[i] = fmt.Sprint(v)
			}
		}
		lines = append(lines, strings.Join(parts, " | "))
	}
	return strings.Join(lines, " ;; "), rows.Err()
}

func collectTableDigests(ctx context.Context, conn *sql.DB, timeout time.Duration) (map[string]int64, map[string]string) {
	counts := map[string]int64{}
	checks := map[string]string{}
	rows, err := conn.QueryContext(ctx, "SHOW TABLES")
	if err != nil {
		return counts, checks
	}
	var names []string
	for rows.Next() {
		var name sql.NullString
		if err := rows.Scan(&name); err == nil && name.Valid {
			names = append(names, name.String)
		}
	}
	rows.Close()
	sort.Strings(names)
	for _, name := range names {
		var c int64
		qctx, cancel := context.WithTimeout(ctx, timeout)
		err := conn.QueryRowContext(qctx, "SELECT COUNT(*) FROM `"+strings.ReplaceAll(name, "`", "``")+"`").Scan(&c)
		cancel()
		if err == nil {
			counts[name] = c
		}
		qctx, cancel = context.WithTimeout(ctx, timeout)
		crows, cerr := conn.QueryContext(qctx, "CHECKSUM TABLE `"+strings.ReplaceAll(name, "`", "``")+"`")
		if cerr == nil {
			cols, _ := crows.Columns()
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			for crows.Next() {
				if crows.Scan(ptrs...) == nil && len(vals) >= 2 {
					checks[name] = fmt.Sprintf("%v", asTextValue(vals[1]))
				}
			}
			crows.Close()
		}
		cancel()
	}
	return counts, checks
}

func asTextValue(v any) string {
	if v == nil {
		return "NULL"
	}
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return fmt.Sprint(v)
}

type harnessConfig struct {
	MD              string
	Addr            string
	User            string
	Password        string
	DBName          string
	Workload        string
	Reps            int
	Warmup          int
	Timeout         time.Duration
	Explain         bool
	SeedScale       float64
	Fresh           bool
	SeedBatch       int
	SeedOnly        bool
	QueryRegex      string
	Label           string
	BaselinePath    string
	ProfileCounters bool
}

func mysqlStatusCounters(ctx context.Context, conn *sql.DB) map[string]int64 {
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := conn.QueryContext(cctx, `SHOW STATUS LIKE 'mkddb_%'`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			return out
		}
		n, _ := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		out[k] = n
	}
	return out
}

func statusCounterDelta(before, after map[string]int64) map[string]int64 {
	if before == nil || after == nil {
		return nil
	}
	delta := map[string]int64{}
	for k, av := range after {
		if d := av - before[k]; d != 0 {
			delta[strings.TrimPrefix(k, "mkddb_")] = d
		}
	}
	if len(delta) == 0 {
		return nil
	}
	return delta
}

func runHarness(ctx context.Context, cfg harnessConfig) (*harnessReport, error) {
	md, err := os.ReadFile(cfg.MD)
	if err != nil {
		return nil, fmt.Errorf("read markdown: %w", err)
	}
	corpus, err := ParseQueryCorpus(md)
	if err != nil {
		return nil, err
	}
	if cfg.Workload != "all" && cfg.Workload != "read" && cfg.Workload != "write" {
		return nil, fmt.Errorf("invalid -workload %q (want all|read|write)", cfg.Workload)
	}
	if (cfg.Workload == "all" || cfg.Workload == "write") && cfg.Reps > 1 {
		return nil, fmt.Errorf("-reps > 1 is only supported for read workloads (write workload mutates state)")
	}
	var filterRe *regexp.Regexp
	if cfg.QueryRegex != "" {
		re, rerr := regexp.Compile(cfg.QueryRegex)
		if rerr != nil {
			return nil, fmt.Errorf("-query-regex: %w", rerr)
		}
		filterRe = re
	}
	dsn := mysqlDSN(cfg.Addr, cfg.User, cfg.Password, cfg.DBName, cfg.Timeout)
	conn, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if err := conn.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("ping %s: %w", cfg.Addr, err)
	}
	report := &harnessReport{
		Label:      cfg.Label,
		Workload:   cfg.Workload,
		SeedScale:  cfg.SeedScale,
		Explain:    cfg.Explain,
		Reps:       cfg.Reps,
		Warmup:     cfg.Warmup,
		StartedAt:  time.Now().UTC().Format(time.RFC3339),
		Hostname:   hostname(),
		GOMAXPROCS: runtime.GOMAXPROCS(0),
		GOMEMLIMIT: os.Getenv("GOMEMLIMIT"),
		GOGC:       os.Getenv("GOGC"),
		Baseline:   cfg.BaselinePath,
	}
	_ = conn.QueryRowContext(ctx, "SELECT VERSION()").Scan(&report.ServerVersion)
	if cfg.SeedScale > 0 {
		plan, perr := BuildSeedPlan(md, cfg.SeedScale)
		if perr != nil {
			return nil, perr
		}
		report.SeedRows = map[string]int64{}
		for _, td := range plan.Tables {
			report.SeedRows[td.Name] = plan.Counts[td.Name]
			report.SeedTotalRows += plan.Counts[td.Name]
		}
		if cfg.Fresh {
			for i := len(plan.Tables) - 1; i >= 0; i-- {
				if _, derr := conn.ExecContext(ctx, "DROP TABLE IF EXISTS "+plan.Tables[i].Name); derr != nil {
					return nil, fmt.Errorf("drop table %s: %w", plan.Tables[i].Name, derr)
				}
			}
		}
		for _, stmt := range plan.DDL {
			if _, derr := conn.ExecContext(ctx, stmt); derr != nil {
				return nil, fmt.Errorf("create schema: %w", derr)
			}
		}
		seedStart := time.Now()
		nStmts := 0
		if serr := plan.EmitSeedStatements(cfg.SeedBatch, func(stmt string) error {
			nStmts++
			if _, derr := conn.ExecContext(ctx, stmt); derr != nil {
				return fmt.Errorf("seed statement %d: %w", nStmts, derr)
			}
			return nil
		}); serr != nil {
			return nil, serr
		}
		report.SeedSeconds = time.Since(seedStart).Seconds()
		report.SeedStatements = nStmts
	}
	if cfg.SeedOnly {
		return report, nil
	}

	selected := make([]CorpusQuery, 0, len(corpus.Queries))
	for _, q := range corpus.Queries {
		if cfg.Workload == "read" && q.Kind != "read" {
			continue
		}
		if cfg.Workload == "write" && q.Kind != "write" {
			continue
		}
		if filterRe != nil && !filterRe.MatchString(q.ID) && !filterRe.MatchString(q.Label) {
			continue
		}
		selected = append(selected, q)
	}
	readQueries := make([]CorpusQuery, 0, len(selected))
	for _, q := range selected {
		if q.Kind == "read" {
			readQueries = append(readQueries, q)
		}
	}
	if cfg.Warmup > 0 && len(readQueries) > 0 {
		for w := 0; w < cfg.Warmup; w++ {
			for _, q := range readQueries {
				_, _, _, qerr := queryRows(ctx, conn, q.SQL, cfg.Timeout)
				if qerr != nil {
					return nil, fmt.Errorf("warmup %s: %w", q.ID, qerr)
				}
			}
		}
	}
	runStart := time.Now()
	var allDurations []float64
	for _, q := range selected {
		res := queryResult{ID: q.ID, Kind: q.Kind, Label: q.Label, Section: q.Section, SQL: q.SQL}
		if q.Kind == "read" && cfg.Explain {
			explainStart := time.Now()
			if plan, perr := explainQuery(ctx, conn, q.SQL, cfg.Timeout); perr == nil {
				res.Plan = plan
			} else {
				res.PlanError = perr.Error()
			}
			res.ExplainMs = float64(time.Since(explainStart).Microseconds()) / 1000
			report.ExplainMs += res.ExplainMs
		}
		runs := 1
		if q.Kind == "read" && cfg.Reps > 1 {
			runs = cfg.Reps
		}
		var firstChecksum string
		var checksumMismatch bool
		profileCounters := cfg.ProfileCounters && strings.Contains(strings.ToLower(report.ServerVersion), "mkddb")
		for r := 0; r < runs; r++ {
			var before map[string]int64
			if profileCounters {
				before = mysqlStatusCounters(ctx, conn)
			}
			start := time.Now()
			var qerr error
			if q.Kind == "read" {
				var rows int64
				var checksum string
				_, rows, checksum, qerr = queryRows(ctx, conn, q.SQL, cfg.Timeout)
				res.Rows = rows
				if r == 0 {
					firstChecksum = checksum
				} else if checksum != firstChecksum {
					checksumMismatch = true
				}
				res.Checksum = checksum
			} else {
				ectx, cancel := context.WithTimeout(ctx, cfg.Timeout)
				er, eerr := conn.ExecContext(ectx, q.SQL)
				cancel()
				qerr = eerr
				if eerr == nil {
					affected, _ := er.RowsAffected()
					lastID, _ := er.LastInsertId()
					res.Affected = affected
					res.LastInsertID = lastID
				}
			}
			durMs := float64(time.Since(start).Microseconds()) / 1000.0
			res.DurationsMs = append(res.DurationsMs, durMs)
			allDurations = append(allDurations, durMs)
			if profileCounters {
				res.Counters = statusCounterDelta(before, mysqlStatusCounters(ctx, conn))
			}
			if qerr != nil {
				res.Error = qerr.Error()
				break
			}
		}
		if checksumMismatch {
			res.Error = "result checksum changed across repeated runs"
		}
		res.DurationMs = median(res.DurationsMs)
		report.Results = append(report.Results, res)
	}
	report.TotalDurationMs = float64(time.Since(runStart).Microseconds()) / 1000.0
	sorted := append([]float64(nil), allDurations...)
	sort.Float64s(sorted)
	var total float64
	for _, d := range sorted {
		total += d
	}
	report.Summary = summaryStats{
		Queries: len(selected),
		Runs:    len(allDurations),
		TotalMs: total,
		MeanMs:  total / float64(maxInt(1, len(sorted))),
		P50Ms:   percentile(sorted, 0.50),
		P95Ms:   percentile(sorted, 0.95),
		P99Ms:   percentile(sorted, 0.99),
		MaxMs:   percentile(sorted, 1.0),
	}
	for _, r := range report.Results {
		if r.Error != "" {
			report.Summary.Errors++
		}
	}
	if cfg.Workload != "read" {
		report.TableCounts, report.TableChecksums = collectTableDigests(ctx, conn, cfg.Timeout)
	}
	if cfg.BaselinePath != "" {
		mismatches, cerr := compareBaseline(report, cfg.BaselinePath)
		if cerr != nil {
			return nil, cerr
		}
		report.Mismatches = mismatches
	}
	return report, nil
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return ""
	}
	return h
}

func compareBaseline(cur *harnessReport, baselinePath string) ([]string, error) {
	data, err := os.ReadFile(baselinePath)
	if err != nil {
		return nil, fmt.Errorf("read baseline: %w", err)
	}
	var base harnessReport
	if err := json.Unmarshal(data, &base); err != nil {
		return nil, fmt.Errorf("parse baseline: %w", err)
	}
	baseByID := map[string]queryResult{}
	for _, r := range base.Results {
		baseByID[r.ID] = r
	}
	var mismatches []string
	compareQuery := func(curRes, baseRes queryResult) {
		if curRes.Error != "" || baseRes.Error != "" {
			if (curRes.Error != "") != (baseRes.Error != "") {
				mismatches = append(mismatches, fmt.Sprintf("%s error mismatch: current=%q baseline=%q", curRes.ID, curRes.Error, baseRes.Error))
			}
			return
		}
		if curRes.Kind == "read" {
			if curRes.Rows != baseRes.Rows || curRes.Checksum != baseRes.Checksum {
				mismatches = append(mismatches, fmt.Sprintf("%s read mismatch: rows %d/%d checksum %s/%s", curRes.ID, curRes.Rows, baseRes.Rows, curRes.Checksum, baseRes.Checksum))
			}
		} else {
			if curRes.Affected != baseRes.Affected {
				mismatches = append(mismatches, fmt.Sprintf("%s affected mismatch: %d/%d", curRes.ID, curRes.Affected, baseRes.Affected))
			}
		}
	}
	for _, curRes := range cur.Results {
		if baseRes, ok := baseByID[curRes.ID]; ok {
			compareQuery(curRes, baseRes)
		}
	}
	if len(cur.TableCounts) > 0 && len(base.TableCounts) > 0 {
		keys := make([]string, 0, len(cur.TableCounts))
		for k := range cur.TableCounts {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if bv, ok := base.TableCounts[k]; ok && bv != cur.TableCounts[k] {
				mismatches = append(mismatches, fmt.Sprintf("table %s row count mismatch: %d/%d", k, cur.TableCounts[k], bv))
			}
		}
	}
	if len(cur.TableChecksums) > 0 && len(base.TableChecksums) > 0 {
		keys := make([]string, 0, len(cur.TableChecksums))
		for k := range cur.TableChecksums {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if bv, ok := base.TableChecksums[k]; ok && bv != cur.TableChecksums[k] {
				mismatches = append(mismatches, fmt.Sprintf("table %s checksum mismatch: %s/%s", k, cur.TableChecksums[k], bv))
			}
		}
	}
	return mismatches, nil
}

func writeJSONFile(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil && filepath.Dir(path) != "." {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

func main() {
	mdPath := flag.String("md", "../../REALHEAVYWRITETEST.md", "path to REALHEAVYWRITETEST.md")
	list := flag.Bool("list", false, "print parsed query corpus summary")
	extract := flag.String("extract", "", "write parsed query corpus JSON to path")
	addr := flag.String("addr", "127.0.0.1:33071", "MySQL-wire server address host:port")
	user := flag.String("user", "root", "MySQL user")
	password := flag.String("password", "", "MySQL password")
	dbname := flag.String("db", "social_heavy_bench", "MySQL database name")
	workload := flag.String("workload", "all", "workload filter: all|read|write")
	reps := flag.Int("reps", 1, "read repetitions per query (writes must use 1)")
	warmup := flag.Int("warmup", 0, "read warmup rounds before measuring")
	timeout := flag.Duration("timeout", 30*time.Second, "per-query timeout")
	explain := flag.Bool("explain", true, "capture EXPLAIN plan labels for reads")
	seedScale := flag.Float64("seed-scale", 0, "create schema and dense seed scaled from reference counts (e.g. 0.01)")
	fresh := flag.Bool("fresh", false, "drop schema tables before seeding")
	seedBatch := flag.Int("seed-batch", 500, "rows per generated INSERT statement")
	seedOnly := flag.Bool("seed-only", false, "create/seed only, do not run queries")
	queryRegex := flag.String("query-regex", "", "optional regex matching query ID/label")
	label := flag.String("label", "", "cell label recorded in report JSON")
	jsonOut := flag.String("json-out", "", "write report JSON to path")
	baseline := flag.String("baseline", "", "compare results to a baseline report JSON")
	profileCounters := flag.Bool("profile-counters", false, "capture per-query mkddb SHOW STATUS counter deltas")
	flag.Parse()

	md, err := os.ReadFile(*mdPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "heavywrite: %v\n", err)
		os.Exit(1)
	}
	corpus, err := ParseQueryCorpus(md)
	if err != nil {
		fmt.Fprintf(os.Stderr, "heavywrite: %v\n", err)
		os.Exit(1)
	}
	if *extract != "" {
		if err := writeJSONFile(*extract, corpus); err != nil {
			fmt.Fprintf(os.Stderr, "heavywrite: write corpus: %v\n", err)
			os.Exit(1)
		}
	}
	if *list {
		fmt.Printf("queries=%d reads=%d writes=%d sections=%d\n", len(corpus.Queries), corpus.Reads, corpus.Writes, corpus.Sections)
		return
	}
	cfg := harnessConfig{
		MD: *mdPath, Addr: *addr, User: *user, Password: *password, DBName: *dbname,
		Workload: *workload, Reps: *reps, Warmup: *warmup, Timeout: *timeout,
		Explain: *explain, SeedScale: *seedScale, Fresh: *fresh, SeedBatch: *seedBatch,
		SeedOnly: *seedOnly, QueryRegex: *queryRegex, Label: *label, BaselinePath: *baseline,
		ProfileCounters: *profileCounters,
	}
	report, err := runHarness(context.Background(), cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "heavywrite: %v\n", err)
		os.Exit(1)
	}
	if *jsonOut != "" {
		if err := writeJSONFile(*jsonOut, report); err != nil {
			fmt.Fprintf(os.Stderr, "heavywrite: write report: %v\n", err)
			os.Exit(1)
		}
	}
	fmt.Printf("label=%s workload=%s queries=%d runs=%d errors=%d total_ms=%.1f p50_ms=%.3f p95_ms=%.3f p99_ms=%.3f max_ms=%.3f\n",
		report.Label, report.Workload, report.Summary.Queries, report.Summary.Runs, report.Summary.Errors,
		report.Summary.TotalMs, report.Summary.P50Ms, report.Summary.P95Ms, report.Summary.P99Ms, report.Summary.MaxMs)
	if report.SeedTotalRows > 0 {
		fmt.Printf("seed rows=%d tables=%d statements=%d seconds=%.2f\n", report.SeedTotalRows, len(report.SeedRows), report.SeedStatements, report.SeedSeconds)
	}
	if len(report.Mismatches) > 0 {
		fmt.Printf("mismatches=%d\n", len(report.Mismatches))
		for i, m := range report.Mismatches {
			if i >= 10 {
				fmt.Printf("  ... %d more\n", len(report.Mismatches)-i)
				break
			}
			fmt.Printf("  %s\n", m)
		}
	}
	if report.Summary.Errors > 0 {
		os.Exit(2)
	}
}
