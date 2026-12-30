package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

type RunConfig struct {
	ManifestPath   string
	Addr           string
	User           string
	Password       string
	DBName         string
	Workload       string // read|write|mixed
	Clients        int
	Trials         int
	Warmup         int
	Order          string // original|shuffled
	Explain        bool
	ProfileCnt     bool
	StateHash      bool
	BaselinePath   string
	OutPath        string
	Label          string
	Cold           bool
	Timeout        time.Duration
	UpdateManifest bool
	MKDDDataDir    string
	WidthMode      string
}

type QueryResult struct {
	Engine                string           `json:"engine,omitempty"`
	ID                    string           `json:"id"`
	Index                 int              `json:"index"`
	Section               int              `json:"section"`
	Kind                  string           `json:"kind"`
	Class                 string           `json:"class"`
	Label                 string           `json:"label"`
	Plan                  string           `json:"plan,omitempty"`
	PlanError             string           `json:"plan_error,omitempty"`
	RowsReturned          int64            `json:"rows_returned"`
	AffectedRows          int64            `json:"affected_rows"`
	LastInsertID          int64            `json:"last_insert_id,omitempty"`
	BytesReturnedEstimate int64            `json:"bytes_returned_estimate,omitempty"`
	ResultSHA256          string           `json:"result_sha256,omitempty"`
	Error                 string           `json:"error,omitempty"`
	DurationsMs           []float64        `json:"durations_ms,omitempty"`
	MedianMs              float64          `json:"median_ms,omitempty"`
	MinMs                 float64          `json:"min_ms,omitempty"`
	MaxMs                 float64          `json:"max_ms,omitempty"`
	P95Ms                 float64          `json:"p95_ms,omitempty"`
	P99Ms                 float64          `json:"p99_ms,omitempty"`
	Counters              map[string]int64 `json:"counters,omitempty"`
}

type ClassSummary struct {
	Queries              int     `json:"queries"`
	Requests             int     `json:"requests"`
	TotalMs              float64 `json:"total_ms"`
	MedianMs             float64 `json:"median_ms"`
	P95Ms                float64 `json:"p95_ms"`
	P99Ms                float64 `json:"p99_ms"`
	MedianRatio          float64 `json:"median_ratio_to_baseline,omitempty"`
	TotalRatio           float64 `json:"total_ratio_to_baseline,omitempty"`
	OutlierExcludedRatio float64 `json:"outlier_excluded_ratio,omitempty"`
	Errors               int     `json:"errors,omitempty"`
}

type BenchmarkReport struct {
	Engine              string                  `json:"engine"`
	Label               string                  `json:"label"`
	Workload            string                  `json:"workload"`
	Order               string                  `json:"order"`
	Clients             int                     `json:"clients"`
	Trials              int                     `json:"trials"`
	Cold                bool                    `json:"cold"`
	DisableQueryCache   bool                    `json:"disable_query_cache"`
	Environment         map[string]string       `json:"environment,omitempty"`
	StartedAt           string                  `json:"started_at"`
	WallMs              float64                 `json:"wall_ms"`
	ThroughputQPS       float64                 `json:"throughput_qps"`
	QueryResults        []QueryResult           `json:"queries"`
	ClassSummary        map[string]ClassSummary `json:"class_summary"`
	QueryCount          int                     `json:"query_count"`
	ReadCount           int                     `json:"read_count"`
	WriteCount          int                     `json:"write_count"`
	ErrorCount          int                     `json:"error_count"`
	TableStateSHA256    map[string]string       `json:"table_state_sha256,omitempty"`
	BaselineMismatches  []string                `json:"baseline_mismatches,omitempty"`
	BaselinePath        string                  `json:"baseline_path,omitempty"`
	BaselineQueryRatios map[string]float64      `json:"baseline_query_ratios,omitempty"`
	BaselineClassRatios map[string]float64      `json:"baseline_class_ratios,omitempty"`
	WidthMode           string                  `json:"width_mode,omitempty"`
	TableFileBytes      map[string]int64        `json:"table_file_bytes,omitempty"`
	RowWidths           map[string]int          `json:"row_widths,omitempty"`
	TotalFileBytes      int64                   `json:"total_file_bytes,omitempty"`
}

func openSQL(cfg RunConfig) (*sql.DB, error) {
	mc := mysql.NewConfig()
	mc.User = cfg.User
	mc.Passwd = cfg.Password
	mc.Net = "tcp"
	mc.Addr = cfg.Addr
	mc.DBName = cfg.DBName
	mc.AllowNativePasswords = true
	mc.Timeout = 5 * time.Second
	mc.ReadTimeout = cfg.Timeout
	mc.WriteTimeout = cfg.Timeout
	return sql.Open("mysql", mc.FormatDSN())
}

func baseType(t string) string {
	t = strings.ToUpper(strings.TrimSpace(t))
	if i := strings.IndexByte(t, '('); i >= 0 {
		t = t[:i]
	}
	return strings.TrimSpace(t)
}

func unescapeTSV(s string) string {
	if s == `\N` {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			switch s[i] {
			case 't':
				b.WriteByte('\t')
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case '\\':
				b.WriteByte('\\')
			default:
				b.WriteByte(s[i])
			}
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func sqlFieldLiteral(raw string, col TableColumnDef) string {
	if raw == `\N` {
		return "NULL"
	}
	val := unescapeTSV(raw)
	bt := baseType(col.Type)
	switch bt {
	case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT", "YEAR":
		if _, err := strconv.ParseInt(strings.TrimSpace(val), 10, 64); err == nil {
			return strings.TrimSpace(val)
		}
	case "DECIMAL", "NUMERIC", "FLOAT", "DOUBLE", "REAL":
		if _, err := strconv.ParseFloat(strings.TrimSpace(val), 64); err == nil {
			return strings.TrimSpace(val)
		}
	case "DATE", "DATETIME", "TIMESTAMP", "TIME":
		return "'" + strings.ReplaceAll(val, "'", "''") + "'"
	}
	return "'" + strings.ReplaceAll(val, "'", "''") + "'"
}

func loadSeed(cfg RunConfig, manifest *Manifest, seedDir string, batchSize int, fresh bool) error {
	db, err := openSQL(cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		return err
	}
	if fresh {
		_, _ = db.ExecContext(ctx, "SET FOREIGN_KEY_CHECKS=0")
		for i := len(seedLoadOrder) - 1; i >= 0; i-- {
			_, _ = db.ExecContext(ctx, "DROP TABLE IF EXISTS "+seedLoadOrder[i])
		}
		_, _ = db.ExecContext(ctx, "SET FOREIGN_KEY_CHECKS=1")
	}
	for _, ts := range manifest.Tables {
		ddl := strings.TrimSpace(ts.DDL)
		ddl = strings.TrimSuffix(ddl, ";")
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			return fmt.Errorf("create table %s: %w", ts.Name, err)
		}
	}
	tablesByName := map[string]TableSchema{}
	for _, ts := range manifest.Tables {
		tablesByName[ts.Name] = ts
	}
	if batchSize <= 0 {
		batchSize = 500
	}
	for _, table := range seedLoadOrder {
		ts, ok := tablesByName[table]
		if !ok {
			return fmt.Errorf("manifest missing table %s", table)
		}
		path := filepath.Join(seedDir, table+".tsv")
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 64<<10), 4<<20)
		cols := make([]string, len(ts.Columns))
		for i, c := range ts.Columns {
			cols[i] = "`" + c.Name + "`"
		}
		colList := "(" + strings.Join(cols, ",") + ")"
		var rows []string
		lineNo := 0
		flush := func() error {
			if len(rows) == 0 {
				return nil
			}
			sqlText := "INSERT INTO `" + table + "` " + colList + " VALUES " + strings.Join(rows, ",")
			if _, err := db.ExecContext(ctx, sqlText); err != nil {
				return fmt.Errorf("insert into %s batch ending row %d: %w", table, lineNo, err)
			}
			rows = rows[:0]
			return nil
		}
		for sc.Scan() {
			line := sc.Text()
			if line == "" {
				continue
			}
			lineNo++
			fields := strings.Split(line, "\t")
			if len(fields) != len(ts.Columns) {
				f.Close()
				return fmt.Errorf("%s row %d: field count %d != %d", table, lineNo, len(fields), len(ts.Columns))
			}
			vals := make([]string, len(fields))
			for i, fld := range fields {
				vals[i] = sqlFieldLiteral(fld, ts.Columns[i])
			}
			rows = append(rows, "("+strings.Join(vals, ",")+")")
			if len(rows) >= batchSize {
				if err := flush(); err != nil {
					f.Close()
					return err
				}
			}
		}
		if err := sc.Err(); err != nil {
			f.Close()
			return err
		}
		if err := flush(); err != nil {
			f.Close()
			return err
		}
		f.Close()
	}
	return nil
}

func canonicalNumericText(s string) string {
	if s == "" {
		return s
	}
	neg := false
	body := s
	if body[0] == '-' {
		neg = true
		body = body[1:]
	} else if body[0] == '+' {
		body = body[1:]
	}
	for i := 0; i < len(body); i++ {
		c := body[i]
		if (c < '0' || c > '9') && c != '.' {
			return s
		}
	}
	parts := strings.SplitN(body, ".", 2)
	ip := strings.TrimLeft(parts[0], "0")
	if ip == "" {
		ip = "0"
	}
	if len(parts) == 2 {
		fp := strings.TrimRight(parts[1], "0")
		if fp != "" {
			if neg && (ip != "0" || fp != "") {
				return "-" + ip + "." + fp
			}
			return ip + "." + fp
		}
	}
	if neg && ip != "0" {
		return "-" + ip
	}
	return ip
}

func normalizeWireValue(v any) string {
	switch x := v.(type) {
	case nil:
		return "\x00NULL"
	case []byte:
		return canonicalNumericText(string(x))
	case string:
		return canonicalNumericText(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.FormatInt(int64(x), 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case uint32:
		return strconv.FormatUint(uint64(x), 10)
	case float64:
		return canonicalNumericText(strconv.FormatFloat(x, 'f', -1, 64))
	case float32:
		return canonicalNumericText(strconv.FormatFloat(float64(x), 'f', -1, 32))
	case time.Time:
		return x.Format("2006-01-02 15:04:05.999999")
	default:
		return fmt.Sprint(v)
	}
}

func execQueryRead(ctx context.Context, conn *sql.DB, q CorpusQuery) (rowsReturned int64, checksum string, approxBytes int64, durMs float64, err error) {
	start := time.Now()
	rows, err := conn.QueryContext(ctx, q.SQL)
	if err != nil {
		return 0, "", 0, float64(time.Since(start).Microseconds()) / 1000.0, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return 0, "", 0, float64(time.Since(start).Microseconds()) / 1000.0, err
	}
	h := sha256.New()
	ptrs := make([]any, len(cols))
	vals := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return 0, "", 0, float64(time.Since(start).Microseconds()) / 1000.0, err
		}
		rowsReturned++
		for _, v := range vals {
			nv := normalizeWireValue(v)
			approxBytes += int64(len(nv) + 16)
			_, _ = h.Write([]byte(nv))
			_, _ = h.Write([]byte{0x1f})
		}
		_, _ = h.Write([]byte{0x1e})
	}
	if err := rows.Err(); err != nil {
		return 0, "", 0, float64(time.Since(start).Microseconds()) / 1000.0, err
	}
	return rowsReturned, hex.EncodeToString(h.Sum(nil)), approxBytes, float64(time.Since(start).Microseconds()) / 1000.0, nil
}

func execQueryWrite(ctx context.Context, conn *sql.DB, q CorpusQuery) (affected, lastID int64, durMs float64, err error) {
	start := time.Now()
	res, err := conn.ExecContext(ctx, q.SQL)
	if err != nil {
		return 0, 0, float64(time.Since(start).Microseconds()) / 1000.0, err
	}
	aff, _ := res.RowsAffected()
	lid, _ := res.LastInsertId()
	return aff, lid, float64(time.Since(start).Microseconds()) / 1000.0, nil
}

func mysqlStatusCounters(ctx context.Context, db *sql.DB) (map[string]int64, error) {
	rows, err := db.QueryContext(ctx, `SHOW STATUS LIKE 'mkddb_%'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			return nil, err
		}
		n, _ := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		out[k] = n
	}
	return out, rows.Err()
}

func explainPlan(ctx context.Context, db *sql.DB, sqlText string) (string, string) {
	rows, err := db.QueryContext(ctx, "EXPLAIN "+sqlText)
	if err != nil {
		return "", err.Error()
	}
	defer rows.Close()
	var parts []string
	for rows.Next() {
		cols, _ := rows.Columns()
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return "", err.Error()
		}
		cell := make([]string, len(vals))
		for i, v := range vals {
			cell[i] = normalizeWireValue(v)
		}
		parts = append(parts, strings.Join(cell, " | "))
	}
	return strings.Join(parts, "\n"), ""
}

func determineEngine(ctx context.Context, db *sql.DB) string {
	var v any
	if err := db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&v); err != nil {
		return "unknown"
	}
	s := normalizeWireValue(v)
	if strings.Contains(strings.ToLower(s), "mkddb") {
		return "mkddb"
	}
	return "mysql"
}

func shuffleQueries(in []CorpusQuery, seed int64) []CorpusQuery {
	out := append([]CorpusQuery(nil), in...)
	st := uint64(seed)
	next := func() uint64 {
		st += 0x9e3779b97f4a7c15
		z := st
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		return z ^ (z >> 31)
	}
	for i := len(out) - 1; i > 0; i-- {
		j := int(next() % uint64(i+1))
		out[i], out[j] = out[j], out[i]
	}
	return out
}

func quantile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	pos := q * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sorted[lo]
	}
	frac := pos - float64(lo)
	return sorted[lo]*(1-frac) + sorted[hi]*frac
}

func finalizeQueryStats(qr *QueryResult) {
	if len(qr.DurationsMs) == 0 {
		return
	}
	s := append([]float64(nil), qr.DurationsMs...)
	sort.Float64s(s)
	qr.MinMs = s[0]
	qr.MaxMs = s[len(s)-1]
	qr.MedianMs = quantile(s, 0.5)
	qr.P95Ms = quantile(s, 0.95)
	qr.P99Ms = quantile(s, 0.99)
}

func computeTableStateHashes(ctx context.Context, db *sql.DB, manifest *Manifest) (map[string]string, error) {
	out := map[string]string{}
	for _, ts := range manifest.Tables {
		pk := ts.PrimaryColumns
		if len(pk) == 0 {
			continue
		}
		orderCols := make([]string, len(pk))
		for i, c := range pk {
			orderCols[i] = "`" + c + "`"
		}
		q := "SELECT * FROM `" + ts.Name + "` ORDER BY " + strings.Join(orderCols, ",")
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			return nil, fmt.Errorf("state hash %s: %w", ts.Name, err)
		}
		cols, _ := rows.Columns()
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		h := sha256.New()
		var n int64
		for rows.Next() {
			if err := rows.Scan(ptrs...); err != nil {
				rows.Close()
				return nil, err
			}
			n++
			for _, v := range vals {
				_, _ = h.Write([]byte(normalizeWireValue(v)))
				_, _ = h.Write([]byte{0x1f})
			}
			_, _ = h.Write([]byte{0x1e})
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
		out[ts.Name] = fmt.Sprintf("%d:%s", n, hex.EncodeToString(h.Sum(nil)))
	}
	return out, nil
}

func runBenchmark(cfg RunConfig, manifest *Manifest) (*BenchmarkReport, error) {
	db, err := openSQL(cfg)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		return nil, err
	}
	if cfg.Clients < 1 {
		cfg.Clients = 1
	}
	if cfg.Trials < 1 {
		cfg.Trials = 1
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 60 * time.Second
	}
	ctx := context.Background()
	engine := determineEngine(ctx, db)
	widthMode := cfg.WidthMode
	if widthMode == "" {
		widthMode = "declared"
	}
	report := &BenchmarkReport{
		Engine: engine, Label: cfg.Label, Workload: cfg.Workload, Order: cfg.Order, WidthMode: widthMode,
		Clients: cfg.Clients, Trials: cfg.Trials, Cold: cfg.Cold, DisableQueryCache: true,
		StartedAt: time.Now().UTC().Format(time.RFC3339Nano),
		Environment: map[string]string{
			"hostname": hostname(), "goos": runtime.GOOS, "goarch": runtime.GOARCH,
			"gomaxprocs": strconv.Itoa(runtime.GOMAXPROCS(0)), "gomemlimit": os.Getenv("GOMEMLIMIT"), "gogc": os.Getenv("GOGC"),
			"cpu_quota": os.Getenv("REALECOM_CPU_QUOTA"), "memory_limit": os.Getenv("REALECOM_MEMORY_LIMIT"),
			"seed_prng": strconv.Itoa(manifest.PRNGSeed), "anchor_date": manifest.AnchorDate,
		},
	}
	if engine == "mkddb" && cfg.MKDDDataDir != "" {
		if entries, derr := os.ReadDir(cfg.MKDDDataDir); derr == nil {
			report.TableFileBytes = map[string]int64{}
			report.RowWidths = map[string]int{}
			for _, e := range entries {
				if e.IsDir() || !strings.HasSuffix(e.Name(), ".fdb") {
					continue
				}
				info, ierr := e.Info()
				if ierr != nil {
					continue
				}
				table := strings.TrimSuffix(e.Name(), ".fdb")
				report.TableFileBytes[table] = info.Size()
				report.TotalFileBytes += info.Size()
				if f, oerr := os.Open(filepath.Join(cfg.MKDDDataDir, e.Name())); oerr == nil {
					var hdr [16]byte
					if n, _ := f.ReadAt(hdr[:], 0); n == 16 {
						report.RowWidths[table] = int(binary.LittleEndian.Uint32(hdr[12:16]))
					}
					f.Close()
				}
			}
		}
	}
	var reads, writes []CorpusQuery
	for _, q := range manifest.Queries {
		if q.Kind == "read" {
			reads = append(reads, q)
		} else {
			writes = append(writes, q)
		}
	}
	var selected []CorpusQuery
	switch cfg.Workload {
	case "read":
		selected = reads
	case "write":
		selected = writes
	case "mixed":
		// 80/20 closed-loop mix conservatively interleaved from the manifest.
		ri, wi := 0, 0
		for ri < len(reads) || wi < len(writes) {
			for k := 0; k < 4 && ri < len(reads); k++ {
				selected = append(selected, reads[ri])
				ri++
			}
			if wi < len(writes) {
				selected = append(selected, writes[wi])
				wi++
			}
		}
	default:
		return nil, fmt.Errorf("unknown workload %q", cfg.Workload)
	}
	if cfg.Order == "shuffled" && cfg.Workload == "read" {
		selected = shuffleQueries(selected, int64(manifest.PRNGSeed))
	}
	if cfg.Workload == "write" && cfg.Trials > 1 {
		return nil, fmt.Errorf("write trials require a fresh seed between trials")
	}
	results := make([]QueryResult, len(selected))
	for i, q := range selected {
		results[i] = QueryResult{ID: q.ID, Index: q.Index, Section: q.Section, Kind: q.Kind, Class: q.Class, Label: q.Label}
	}

	// EXPLAIN labels are captured once per read query outside the timed section.
	planByID := map[string]string{}
	planErrByID := map[string]string{}
	if cfg.Explain {
		for _, q := range selected {
			if q.Kind != "read" {
				continue
			}
			plan, perr := explainPlan(ctx, db, q.SQL)
			planByID[q.ID] = plan
			if perr != "" {
				planErrByID[q.ID] = perr
			}
		}
	}

	startWall := time.Now()
	if (cfg.Workload == "write" || cfg.Workload == "mixed") && cfg.Clients > 1 {
		// Dependency-safe concurrent execution: writes are ordered per table and
		// by manifest fixture dependencies while independent tables/chains run in
		// parallel; read requests in a mixed run execute concurrently against
		// snapshot reads.
		var writes []CorpusQuery
		var writeIdx []int
		for i, q := range selected {
			if q.Kind == "write" {
				writes = append(writes, q)
				writeIdx = append(writeIdx, i)
			}
		}
		// Build dependencies among consecutive write indices.
		deps := make([][]int, len(writes))
		dependents := make([][]int, len(writes))
		indeg := make([]int, len(writes))
		for i := range writes {
			pre := map[int]bool{}
			for _, depID := range writes[i].DependsOn {
				for j := 0; j < i; j++ {
					if writes[j].ID == depID {
						pre[j] = true
					}
				}
			}
			for j := 0; j < i; j++ {
				if tablesOverlap(writes[j].Tables, writes[i].Tables) {
					pre[j] = true
				}
			}
			for j := range pre {
				deps[i] = append(deps[i], j)
				dependents[j] = append(dependents[j], i)
				indeg[i]++
			}
		}
		mu := sync.Mutex{}
		ready := make(chan int, len(writes))
		for i, d := range indeg {
			if d == 0 {
				ready <- i
			}
		}
		var doneWrites atomic.Int64
		var wg sync.WaitGroup
		workers := cfg.Clients
		if workers > len(writes) {
			workers = len(writes)
		}
		// For mixed, also enqueue read queries on a separate atomic source.
		var readNext atomic.Int64
		var readIdx []int
		if cfg.Workload == "mixed" {
			for i, q := range selected {
				if q.Kind == "read" {
					readIdx = append(readIdx, i)
				}
			}
		}
		worker := func() {
			defer wg.Done()
			for {
				select {
				case wi, ok := <-ready:
					if !ok {
						return
					}
					idx := writeIdx[wi]
					qctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
					var before map[string]int64
					if cfg.ProfileCnt && engine == "mkddb" {
						before, _ = mysqlStatusCounters(ctx, db)
					}
					aff, lid, dur, werr := execQueryWrite(qctx, db, writes[wi])
					cancel()
					mu.Lock()
					results[idx].AffectedRows = aff
					results[idx].LastInsertID = lid
					results[idx].DurationsMs = append(results[idx].DurationsMs, dur)
					if werr != nil {
						results[idx].Error = werr.Error()
					}
					if cfg.ProfileCnt && engine == "mkddb" {
						after, _ := mysqlStatusCounters(ctx, db)
						delta := map[string]int64{}
						for k, av := range after {
							if av-before[k] != 0 {
								delta[strings.TrimPrefix(k, "mkddb_")] = av - before[k]
							}
						}
						if len(delta) > 0 {
							results[idx].Counters = delta
						}
					}
					for _, dep := range dependents[wi] {
						indeg[dep]--
						if indeg[dep] == 0 {
							ready <- dep
						}
					}
					mu.Unlock()
					doneWrites.Add(1)
				default:
					// Also drain read queries for mixed workload.
					if cfg.Workload == "mixed" && len(readIdx) > 0 {
						ri := int(readNext.Add(1) - 1)
						if ri < len(readIdx) && doneWrites.Load() < int64(len(writes)) {
							idx := readIdx[ri]
							qctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
							rr, sha, bytes, dur, rerr := execQueryRead(qctx, db, selected[idx])
							cancel()
							mu.Lock()
							results[idx].RowsReturned = rr
							results[idx].BytesReturnedEstimate = bytes
							results[idx].ResultSHA256 = sha
							results[idx].DurationsMs = append(results[idx].DurationsMs, dur)
							if rerr != nil {
								results[idx].Error = rerr.Error()
							}
							mu.Unlock()
							continue
						}
					}
					if doneWrites.Load() >= int64(len(writes)) {
						return
					}
					// Wait briefly for a write to become ready/complete.
					time.Sleep(time.Millisecond)
				}
			}
		}
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go worker()
		}
		// Close ready after all writes done; workers exit via doneWrites check.
		go func() {
			for int(doneWrites.Load()) < len(writes) {
				time.Sleep(time.Millisecond)
			}
			close(ready)
		}()
		wg.Wait()
		if cfg.Workload == "mixed" {
			// Execute remaining reads sequentially to keep coverage complete.
			for ri := int(readNext.Load()); ri < len(readIdx); ri++ {
				idx := readIdx[ri]
				qctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
				rr, sha, bytes, dur, rerr := execQueryRead(qctx, db, selected[idx])
				cancel()
				results[idx].RowsReturned = rr
				results[idx].BytesReturnedEstimate = bytes
				results[idx].ResultSHA256 = sha
				results[idx].DurationsMs = append(results[idx].DurationsMs, dur)
				if rerr != nil {
					results[idx].Error = rerr.Error()
				}
			}
		}
		if cfg.StateHash {
			hashes, herr := computeTableStateHashes(ctx, db, manifest)
			if herr != nil {
				return nil, herr
			}
			report.TableStateSHA256 = hashes
		}
	} else if cfg.Workload == "write" || (cfg.Workload == "mixed") {
		// Sequential write execution preserves the manifest's dependency chain.
		runSeq := func() error {
			for i, q := range selected {
				if q.Kind != "write" {
					if cfg.Workload == "mixed" {
						qctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
						rr, sha, bytes, dur, rerr := execQueryRead(qctx, db, q)
						cancel()
						results[i].RowsReturned = rr
						results[i].BytesReturnedEstimate = bytes
						results[i].ResultSHA256 = sha
						results[i].DurationsMs = append(results[i].DurationsMs, dur)
						if rerr != nil {
							results[i].Error = rerr.Error()
						}
					}
					continue
				}
				var before map[string]int64
				if cfg.ProfileCnt && engine == "mkddb" {
					before, _ = mysqlStatusCounters(ctx, db)
				}
				qctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
				aff, lid, dur, werr := execQueryWrite(qctx, db, q)
				cancel()
				results[i].AffectedRows = aff
				results[i].LastInsertID = lid
				results[i].DurationsMs = append(results[i].DurationsMs, dur)
				if cfg.ProfileCnt && engine == "mkddb" {
					after, _ := mysqlStatusCounters(ctx, db)
					delta := map[string]int64{}
					for k, av := range after {
						if av-before[k] != 0 {
							delta[strings.TrimPrefix(k, "mkddb_")] = av - before[k]
						}
					}
					if len(delta) > 0 {
						results[i].Counters = delta
					}
				}
				if werr != nil {
					results[i].Error = werr.Error()
					return werr
				}
			}
			return nil
		}
		if err := runSeq(); err != nil {
			// Record errors but don't abort report generation.
			_ = err
		}
		if cfg.StateHash {
			hashes, herr := computeTableStateHashes(ctx, db, manifest)
			if herr != nil {
				return nil, herr
			}
			report.TableStateSHA256 = hashes
		}
	} else {
		// Read workload: warmup passes then measured trials.
		runReadPass := func(record bool) {
			if cfg.Clients == 1 {
				for trial := 0; trial < cfg.Trials; trial++ {
					for i := range selected {
						var before map[string]int64
						if cfg.ProfileCnt && engine == "mkddb" {
							before, _ = mysqlStatusCounters(ctx, db)
						}
						qctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
						rr, sha, bytes, dur, rerr := execQueryRead(qctx, db, selected[i])
						cancel()
						if record {
							results[i].RowsReturned = rr
							results[i].BytesReturnedEstimate = bytes
							results[i].ResultSHA256 = sha
							if plan, ok := planByID[selected[i].ID]; ok {
								results[i].Plan = plan
							}
							if pe, ok := planErrByID[selected[i].ID]; ok {
								results[i].PlanError = pe
							}
							results[i].DurationsMs = append(results[i].DurationsMs, dur)
							if rerr != nil {
								results[i].Error = rerr.Error()
							}
							if cfg.ProfileCnt && engine == "mkddb" {
								after, _ := mysqlStatusCounters(ctx, db)
								delta := map[string]int64{}
								for k, av := range after {
									if av-before[k] != 0 {
										delta[strings.TrimPrefix(k, "mkddb_")] = av - before[k]
									}
								}
								if len(delta) > 0 {
									results[i].Counters = delta
								}
							}
						} else if rerr != nil {
							results[i].Error = rerr.Error()
						}
					}
				}
				return
			}
			// Concurrent read clients pull the same ordered query list.
			var next atomic.Int64
			var wg sync.WaitGroup
			var mu sync.Mutex
			workers := cfg.Clients
			if workers > len(selected) {
				workers = len(selected)
			}
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					// database/sql pool enforces at most cfg.Clients open connections.
					for {
						idx := int(next.Add(1) - 1)
						if idx >= len(selected) {
							return
						}
						qctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
						rr, sha, bytes, dur, rerr := execQueryRead(qctx, db, selected[idx])
						cancel()
						mu.Lock()
						if record {
							results[idx].RowsReturned = rr
							results[idx].BytesReturnedEstimate = bytes
							results[idx].ResultSHA256 = sha
							results[idx].DurationsMs = append(results[idx].DurationsMs, dur)
							if rerr != nil {
								results[idx].Error = rerr.Error()
							}
						} else if rerr != nil {
							results[idx].Error = rerr.Error()
						}
						mu.Unlock()
					}
				}()
			}
			wg.Wait()
		}
		db.SetMaxOpenConns(cfg.Clients)
		db.SetMaxIdleConns(cfg.Clients)
		for i := 0; i < cfg.Warmup; i++ {
			runReadPass(false)
		}
		// In concurrent mode, run the query set once per trial; each worker
		// pulls indices until all queries of that trial complete.
		if cfg.Clients == 1 {
			runReadPass(true)
		} else {
			for t := 0; t < cfg.Trials; t++ {
				// Reset durations for this trial? We append below by running the
				// concurrent pass with shared results.
				runConcurrentTrial := func() {
					var next atomic.Int64
					var wg sync.WaitGroup
					var mu sync.Mutex
					workers := cfg.Clients
					if workers > len(selected) {
						workers = len(selected)
					}
					for w := 0; w < workers; w++ {
						wg.Add(1)
						go func() {
							defer wg.Done()
							for {
								idx := int(next.Add(1) - 1)
								if idx >= len(selected) {
									return
								}
								qctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
								rr, sha, bytes, dur, rerr := execQueryRead(qctx, db, selected[idx])
								cancel()
								mu.Lock()
								results[idx].RowsReturned = rr
								results[idx].BytesReturnedEstimate = bytes
								results[idx].ResultSHA256 = sha
								results[idx].DurationsMs = append(results[idx].DurationsMs, dur)
								if rerr != nil {
									results[idx].Error = rerr.Error()
								}
								mu.Unlock()
							}
						}()
					}
					wg.Wait()
				}
				runConcurrentTrial()
			}
		}
	}
	report.WallMs = float64(time.Since(startWall).Microseconds()) / 1000.0
	if report.WallMs > 0 {
		report.ThroughputQPS = float64(len(selected)*cfg.Trials) / (report.WallMs / 1000.0)
	}

	// Finalize per-query stats and summary.
	for i := range results {
		results[i].Engine = engine
		if cfg.Explain && results[i].Kind == "read" {
			if p, ok := planByID[selected[i].ID]; ok {
				results[i].Plan = p
			}
			if pe, ok := planErrByID[selected[i].ID]; ok {
				results[i].PlanError = pe
			}
		}
		finalizeQueryStats(&results[i])
		if results[i].Error != "" {
			report.ErrorCount++
		}
		if results[i].Kind == "read" {
			report.ReadCount++
		} else {
			report.WriteCount++
		}
	}
	report.QueryResults = results
	report.QueryCount = len(results)

	// Per-query baseline ratios and mismatches.
	var baseline *BenchmarkReport
	if cfg.BaselinePath != "" {
		b, err := os.ReadFile(cfg.BaselinePath)
		if err != nil {
			return nil, fmt.Errorf("read baseline: %w", err)
		}
		var br BenchmarkReport
		if err := json.Unmarshal(b, &br); err != nil {
			return nil, fmt.Errorf("parse baseline: %w", err)
		}
		baseline = &br
		report.BaselinePath = cfg.BaselinePath
		report.BaselineQueryRatios = map[string]float64{}
		baseByID := map[string]QueryResult{}
		for _, r := range br.QueryResults {
			baseByID[r.ID] = r
		}
		for _, r := range results {
			base, ok := baseByID[r.ID]
			if !ok {
				continue
			}
			if r.Kind == "read" {
				if r.Error != base.Error || r.RowsReturned != base.RowsReturned || (r.ResultSHA256 != "" && base.ResultSHA256 != "" && r.ResultSHA256 != base.ResultSHA256) {
					report.BaselineMismatches = append(report.BaselineMismatches,
						fmt.Sprintf("%s: read mismatch rows=%d/%d sha=%s/%s err=%q/%q", r.ID, r.RowsReturned, base.RowsReturned, r.ResultSHA256, base.ResultSHA256, r.Error, base.Error))
				}
			} else if r.AffectedRows != base.AffectedRows {
				report.BaselineMismatches = append(report.BaselineMismatches,
					fmt.Sprintf("%s: affected rows mismatch %d/%d", r.ID, r.AffectedRows, base.AffectedRows))
			}
			if r.MedianMs > 0 && base.MedianMs > 0 {
				report.BaselineQueryRatios[r.ID] = r.MedianMs / base.MedianMs
			}
		}
		if len(report.TableStateSHA256) > 0 && len(br.TableStateSHA256) > 0 {
			for t, h := range report.TableStateSHA256 {
				if bh, ok := br.TableStateSHA256[t]; ok && h != bh {
					report.BaselineMismatches = append(report.BaselineMismatches, fmt.Sprintf("table %s state hash mismatch", t))
				}
			}
		}
	}

	// Class summaries and optional baseline class ratios.
	report.ClassSummary = map[string]ClassSummary{}
	byClass := map[string][]QueryResult{}
	for _, r := range results {
		byClass[r.Class] = append(byClass[r.Class], r)
	}
	baseClass := map[string]ClassSummary{}
	if baseline != nil {
		for k, v := range baseline.ClassSummary {
			baseClass[k] = v
		}
	}
	if baseline != nil {
		report.BaselineClassRatios = map[string]float64{}
	}
	for cls, rs := range byClass {
		var allDurs, medDurs, totals []float64
		total := 0.0
		reqs := 0
		errs := 0
		for _, r := range rs {
			allDurs = append(allDurs, r.DurationsMs...)
			if r.MedianMs > 0 {
				medDurs = append(medDurs, r.MedianMs)
			}
			totals = append(totals, r.MedianMs)
			total += r.MedianMs
			reqs += len(r.DurationsMs)
			if r.Error != "" {
				errs++
			}
		}
		sort.Float64s(allDurs)
		sort.Float64s(medDurs)
		sort.Float64s(totals)
		sum := ClassSummary{
			Queries: len(rs), Requests: reqs, TotalMs: total,
			MedianMs: quantile(medDurs, 0.5), P95Ms: quantile(allDurs, 0.95), P99Ms: quantile(allDurs, 0.99), Errors: errs,
		}
		if baseline != nil {
			if bc, ok := baseClass[cls]; ok {
				if bc.MedianMs > 0 {
					sum.MedianRatio = sum.MedianMs / bc.MedianMs
				}
				if bc.TotalMs > 0 {
					sum.TotalRatio = sum.TotalMs / bc.TotalMs
					report.BaselineClassRatios[cls] = sum.TotalRatio
				}
				// Exclude the single slowest outlier query from the class ratio.
				if len(totals) > 1 && bc.TotalMs > 0 {
					cut := totals[:len(totals)-1]
					ex := 0.0
					for _, x := range cut {
						ex += x
					}
					if ex > 0 && sum.TotalMs > 0 {
						outSum := sum.TotalMs - totals[len(totals)-1]
						if outSum > 0 {
							scale := ex / outSum
							baseNoOut := bc.TotalMs * scale
							if baseNoOut > 0 {
								sum.OutlierExcludedRatio = ex / baseNoOut
							}
						}
					}
				}
			}
		}
		report.ClassSummary[cls] = sum
	}
	if cfg.OutPath != "" {
		if err := saveReport(cfg.OutPath, report); err != nil {
			return nil, err
		}
	}
	return report, nil
}

func tablesOverlap(a, b []string) bool {
	if len(a) == 0 || len(b) == 0 {
		return true
	}
	set := map[string]bool{}
	for _, t := range a {
		set[strings.ToLower(t)] = true
	}
	for _, t := range b {
		if set[strings.ToLower(t)] {
			return true
		}
	}
	return false
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return ""
	}
	return h
}

func saveReport(path string, r *BenchmarkReport) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return os.WriteFile(path, b, 0o644)
}

func applyManifestExpectations(m *Manifest, r *BenchmarkReport) {
	byID := map[string]QueryResult{}
	for _, qr := range r.QueryResults {
		byID[qr.ID] = qr
	}
	for i := range m.Queries {
		q := &m.Queries[i]
		qr, ok := byID[q.ID]
		if !ok {
			continue
		}
		if q.Kind == "read" && qr.ResultSHA256 != "" && qr.Error == "" {
			q.ExpectedResultSHA256 = qr.ResultSHA256
		}
		if q.Kind == "write" && qr.Error == "" {
			aff := qr.AffectedRows
			q.ExpectedAffectedRows = &aff
		}
	}
	if len(r.TableStateSHA256) > 0 {
		m.ExpectedTableStateSHA256 = r.TableStateSHA256
	}
}
