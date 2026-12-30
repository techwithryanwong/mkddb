// Command writebench measures autocommit and explicit-batch write throughput
// under matched storage, durability and client-path settings. Each client runs
// an independent copy of the same dependency-ordered write corpus in its own
// schema, so concurrency > 1 preserves per-stream statement order while
// exercising WAL group-commit coalescing across sessions and tables.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

type stmt struct {
	ID  string
	SQL string
}

type clientReport struct {
	Client      int        `json:"client"`
	Statements  int        `json:"statements"`
	Errors      int        `json:"errors"`
	TotalMs     float64    `json:"total_ms"`
	P50Ms       float64    `json:"p50_ms"`
	P95Ms       float64    `json:"p95_ms"`
	P99Ms       float64    `json:"p99_ms"`
	P999Ms      float64    `json:"p999_ms"`
	AffectedSum int64      `json:"affected_sum"`
	FirstError  string     `json:"first_error,omitempty"`
	Slowest     []slowStmt `json:"slowest,omitempty"`
}

type slowStmt struct {
	ID string  `json:"id"`
	Ms float64 `json:"ms"`
}

type statusDelta struct {
	WALAppendMs   float64 `json:"wal_append_ms"`
	WALAppendMB   float64 `json:"wal_append_mb"`
	WALApplyMs    float64 `json:"wal_apply_ms"`
	WALSyncMs     float64 `json:"wal_sync_ms"`
	WALSyncCalls  int64   `json:"wal_sync_calls"`
	WALSyncMaxMs  float64 `json:"wal_sync_max_ms"`
	WALSyncMB     float64 `json:"wal_sync_mb"`
	CommitMs      float64 `json:"commit_ms"`
	CommitCount   int64   `json:"commit_count"`
	CommitTables  int64   `json:"commit_tables"`
	TablesPerCmt  float64 `json:"tables_per_commit"`
	LockWaitMs    float64 `json:"lock_wait_ms"`
	IndexMs       float64 `json:"index_ms"`
	FKMs          float64 `json:"fk_ms"`
	SyncPerCommit float64 `json:"wal_sync_calls_per_commit,omitempty"`
	// Raw holds the per-cell delta of every mkddb_write_* counter returned by
	// SHOW STATUS, keyed by lower-case counter name (e.g. mkddb_write_wal_sync_calls).
	Raw map[string]int64 `json:"raw_counters,omitempty"`
}

type cellReport struct {
	Suite         string         `json:"suite"`
	Topology      string         `json:"topology"`
	Engine        string         `json:"engine"`
	Mode          string         `json:"mode"`
	Clients       int            `json:"clients"`
	Trial         int            `json:"trial"`
	BatchSize     int            `json:"batch_size,omitempty"`
	Statements    int            `json:"statements"`
	WallMs        float64        `json:"wall_ms"`
	StmtP50Ms     float64        `json:"stmt_p50_ms"`
	StmtP95Ms     float64        `json:"stmt_p95_ms"`
	StmtP99Ms     float64        `json:"stmt_p99_ms"`
	StmtP999Ms    float64        `json:"stmt_p999_ms"`
	Throughput    float64        `json:"statements_per_sec"`
	Errors        int            `json:"errors"`
	StatusDelta   *statusDelta   `json:"status_delta,omitempty"`
	CoalesceProbe *statusDelta   `json:"coalesce_probe,omitempty"`
	ClientsRep    []clientReport `json:"clients_detail"`
	Slowest       []slowStmt     `json:"slowest,omitempty"`
}

type benchReport struct {
	Suite      string       `json:"suite"`
	Topology   string       `json:"topology"`
	Engine     string       `json:"engine"`
	Mode       string       `json:"mode"`
	Clients    int          `json:"clients"`
	BatchSize  int          `json:"batch_size,omitempty"`
	ServerVer  string       `json:"server_version"`
	GOMAXPROCS int          `json:"gomaxprocs"`
	StartedAt  string       `json:"started_at"`
	Trials     []cellReport `json:"trials"`
	WallMedian float64      `json:"wall_median_ms"`
	WallMin    float64      `json:"wall_min_ms"`
	WallMax    float64      `json:"wall_max_ms"`
}

var hdrRe = regexp.MustCompile(`^--\s*(Q\d{4})\s*\|\s*(read|write)\s*\|`)

func parseWrites(path string) ([]stmt, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(strings.ReplaceAll(string(b), "\r\n", "\n"), "\n")
	var out []stmt
	var cur *stmt
	seen := map[string]bool{}
	flush := func() {
		if cur != nil {
			s := strings.TrimSpace(cur.SQL)
			s = strings.TrimSuffix(s, ";")
			s = strings.TrimSpace(s)
			if s != "" && !seen[cur.ID] {
				seen[cur.ID] = true
				out = append(out, stmt{ID: cur.ID, SQL: s})
			}
			cur = nil
		}
	}
	for _, line := range lines {
		tr := strings.TrimSpace(line)
		if m := hdrRe.FindStringSubmatch(tr); m != nil {
			flush()
			if m[2] == "write" {
				cur = &stmt{ID: m[1]}
			}
			continue
		}
		if cur == nil {
			continue
		}
		if tr == "" || strings.HasPrefix(tr, "```") || strings.HasPrefix(tr, "--") {
			flush()
			continue
		}
		if cur.SQL != "" {
			cur.SQL += "\n"
		}
		cur.SQL += line
	}
	flush()
	return out, nil
}

func openDB(addr, user, pass, db string) (*sql.DB, error) {
	cfg := mysql.NewConfig()
	cfg.User = user
	cfg.Passwd = pass
	cfg.Net = "tcp"
	cfg.Addr = addr
	cfg.DBName = db
	cfg.ParseTime = false
	cfg.InterpolateParams = true
	cfg.Timeout = 30 * time.Second
	cfg.ReadTimeout = 0
	cfg.WriteTimeout = 0
	d, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return nil, err
	}
	d.SetMaxOpenConns(1)
	return d, nil
}

func runSQLFile(ctx context.Context, db *sql.DB, path string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var cur strings.Builder
	for _, line := range strings.Split(string(b), "\n") {
		tr := strings.TrimSpace(line)
		if tr == "" || strings.HasPrefix(tr, "--") {
			continue
		}
		cur.WriteString(line)
		cur.WriteByte('\n')
		if strings.HasSuffix(tr, ";") {
			s := strings.TrimSpace(cur.String())
			s = strings.TrimSuffix(s, ";")
			if s != "" {
				if _, err := db.ExecContext(ctx, s); err != nil {
					return fmt.Errorf("seed %q: %w", s[:min(100, len(s))], err)
				}
			}
			cur.Reset()
		}
	}
	return nil
}

func runSQLFileTransformed(ctx context.Context, db *sql.DB, path string, tables map[string]bool, suffix string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var cur strings.Builder
	flush := func() error {
		s := strings.TrimSpace(cur.String())
		cur.Reset()
		s = strings.TrimSuffix(s, ";")
		s = strings.TrimSpace(s)
		if s == "" {
			return nil
		}
		s = rewriteSQLIdentifiers(s, tables, suffix)
		if _, err := db.ExecContext(ctx, s); err != nil {
			head := s
			if len(head) > 100 {
				head = head[:100]
			}
			return fmt.Errorf("seed %q: %w", head, err)
		}
		return nil
	}
	for _, line := range strings.Split(string(b), "\n") {
		tr := strings.TrimSpace(line)
		if tr == "" || strings.HasPrefix(tr, "--") {
			continue
		}
		cur.WriteString(line)
		cur.WriteByte('\n')
		if strings.HasSuffix(tr, ";") {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if strings.TrimSpace(cur.String()) != "" {
		if err := flush(); err != nil {
			return err
		}
	}
	return nil
}

// analyzeTables refreshes planner statistics (and warms secondary indexes for
// mkddb) during untimed prepare so statistics survive template copies/restarts
// instead of being recomputed inside timed cells.
func analyzeTables(ctx context.Context, db *sql.DB, tables []string, suffix string) error {
	if len(tables) == 0 {
		return nil
	}
	parts := make([]string, 0, len(tables))
	for _, t := range tables {
		parts = append(parts, "`"+t+suffix+"`")
	}
	if _, err := db.ExecContext(ctx, "ANALYZE TABLE "+strings.Join(parts, ", ")); err != nil {
		return err
	}
	return nil
}

func mkddbStatus(ctx context.Context, db *sql.DB) (map[string]int64, error) {
	rows, err := db.QueryContext(ctx, "SHOW STATUS LIKE 'mkddb_write_%'")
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
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			out[strings.ToLower(k)] = n
		}
	}
	return out, rows.Err()
}

func diffStatus(before, after map[string]int64) *statusDelta {
	if len(before) == 0 || len(after) == 0 {
		return nil
	}
	get := func(k string) int64 { return after[k] - before[k] }
	ns := func(k string) float64 { return float64(get(k)) / 1e6 }
	bytesMB := func(k string) float64 { return float64(get(k)) / (1024 * 1024) }
	d := &statusDelta{
		WALAppendMs:  ns("mkddb_write_wal_append_ns"),
		WALAppendMB:  bytesMB("mkddb_write_wal_append_bytes"),
		WALApplyMs:   ns("mkddb_write_wal_apply_ns"),
		WALSyncMs:    ns("mkddb_write_wal_sync_ns"),
		WALSyncCalls: get("mkddb_write_wal_sync_calls"),
		WALSyncMaxMs: float64(after["mkddb_write_wal_sync_max_ns"]) / 1e6,
		WALSyncMB:    bytesMB("mkddb_write_wal_sync_bytes"),
		CommitMs:     ns("mkddb_write_commit_ns"),
		CommitCount:  get("mkddb_write_commit_count"),
		CommitTables: get("mkddb_write_commit_tables"),
		LockWaitMs:   ns("mkddb_write_lock_wait_ns"),
		IndexMs:      ns("mkddb_write_index_ns"),
		FKMs:         ns("mkddb_write_fk_ns"),
	}
	if d.CommitCount > 0 {
		d.TablesPerCmt = float64(d.CommitTables) / float64(d.CommitCount)
		d.SyncPerCommit = float64(d.WALSyncCalls) / float64(d.CommitCount)
	}
	d.Raw = map[string]int64{}
	for k, v := range after {
		d.Raw[k] = v - before[k]
	}
	return d
}

func mergeStatusDelta(acc *statusDelta, d *statusDelta) {
	if d == nil {
		return
	}
	acc.WALAppendMs += d.WALAppendMs
	acc.WALAppendMB += d.WALAppendMB
	acc.WALApplyMs += d.WALApplyMs
	acc.WALSyncMs += d.WALSyncMs
	acc.WALSyncCalls += d.WALSyncCalls
	if d.WALSyncMaxMs > acc.WALSyncMaxMs {
		acc.WALSyncMaxMs = d.WALSyncMaxMs
	}
	acc.WALSyncMB += d.WALSyncMB
	acc.CommitMs += d.CommitMs
	acc.CommitCount += d.CommitCount
	acc.CommitTables += d.CommitTables
	acc.LockWaitMs += d.LockWaitMs
	acc.IndexMs += d.IndexMs
	acc.FKMs += d.FKMs
	if d.Raw != nil {
		if acc.Raw == nil {
			acc.Raw = map[string]int64{}
		}
		for k, v := range d.Raw {
			acc.Raw[k] += v
		}
	}
}

func median(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	if len(s)%2 == 1 {
		return s[len(s)/2]
	}
	return (s[len(s)/2-1] + s[len(s)/2]) / 2
}

func percentile(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	idx := int(float64(len(s)-1) * p)
	return s[idx]
}

func main() {
	suite := flag.String("suite", "", "suite label")
	md := flag.String("md", "", "corpus markdown path")
	seedSQL := flag.String("seed-sql", "", "schema + seed SQL file to load per client database")
	engine := flag.String("engine", "mkddb", "mkddb|mysql")
	addr := flag.String("addr", "127.0.0.1:33071", "server address")
	user := flag.String("user", "root", "user")
	pass := flag.String("password", "", "password")
	dbPrefix := flag.String("db-prefix", "wb", "database name prefix (one database per client)")
	dbTag := flag.String("db-tag", "", "extra tag to keep database names unique across cells")
	portBase := flag.Int("port-base", 0, "if >0, client i connects to 127.0.0.1:(portBase+i) with a dedicated engine instance")
	clients := flag.Int("clients", 1, "number of concurrent client streams")
	trials := flag.Int("trials", 3, "number of timed trials")
	mode := flag.String("mode", "autocommit", "autocommit|batch")
	batchSize := flag.Int("batch-size", 20, "statements per explicit BEGIN/COMMIT batch")
	out := flag.String("out", "", "report JSON output path")
	topology := flag.String("topology", "isolated", "isolated (one engine process/DB per client) or shared (one mkddb process; clients use disjoint table copies)")
	skipSetup := flag.Bool("skip-setup", false, "assume database/table copies are already prepared (for snapshot-restored trials)")
	prepareOnly := flag.Bool("prepare-only", false, "create and seed database/table copies for one trial, then exit")
	requireCoalesce := flag.Bool("require-coalesce", false, "fail if the shared-server coalescing probe does not achieve sync_calls/commit_count < 1 at c>=4")
	flag.Parse()

	if *md == "" || *seedSQL == "" {
		fmt.Fprintln(os.Stderr, "writebench: -md and -seed-sql are required")
		os.Exit(2)
	}
	if *topology != "isolated" && *topology != "shared" {
		fmt.Fprintln(os.Stderr, "writebench: -topology must be isolated or shared")
		os.Exit(2)
	}
	if *topology == "shared" && *portBase > 0 {
		fmt.Fprintln(os.Stderr, "writebench: -topology shared requires a single address (port-base=0)")
		os.Exit(2)
	}
	stmts, err := parseWrites(*md)
	if err != nil {
		fmt.Fprintln(os.Stderr, "parse:", err)
		os.Exit(1)
	}
	if len(stmts) == 0 {
		fmt.Fprintln(os.Stderr, "no write statements found")
		os.Exit(1)
	}
	shared := *topology == "shared"
	seedTables, err := parseSeedTableNames(*seedSQL)
	if err != nil {
		fmt.Fprintln(os.Stderr, "seed tables:", err)
		os.Exit(1)
	}
	var seedTableSet map[string]bool
	if shared {
		seedTableSet = make(map[string]bool, len(seedTables))
		for _, t := range seedTables {
			seedTableSet[t] = true
		}
	}

	tagSuffix := ""
	if *dbTag != "" {
		tagSuffix = "_" + *dbTag
	}
	isolatedDBName := func(clientID, trial int) string {
		if *portBase == 0 {
			return fmt.Sprintf("%s_%s_c%d_t%d%s", *dbPrefix, *engine, clientID, trial, tagSuffix)
		}
		return fmt.Sprintf("%s%s_t%d", *dbPrefix, tagSuffix, trial)
	}
	sharedDBName := func(trial int) string {
		return fmt.Sprintf("%s_%s_shared_t%d%s", *dbPrefix, *engine, trial, tagSuffix)
	}
	clientAddrFn := func(clientID int) string {
		if *portBase > 0 && !shared {
			return fmt.Sprintf("127.0.0.1:%d", *portBase+clientID)
		}
		return *addr
	}
	clientStmts := make([][]stmt, *clients)
	for c := 0; c < *clients; c++ {
		if !shared {
			clientStmts[c] = stmts
			continue
		}
		suffix := fmt.Sprintf("_c%d", c)
		cs := make([]stmt, len(stmts))
		for i, st := range stmts {
			cs[i] = stmt{ID: st.ID, SQL: rewriteSQLIdentifiers(st.SQL, seedTableSet, suffix)}
		}
		clientStmts[c] = cs
	}
	setupShared := func(trial int) error {
		dbName := sharedDBName(trial)
		adm, err := openDB(*addr, *user, *pass, "")
		if err != nil {
			return err
		}
		_, err = adm.ExecContext(context.Background(), "DROP DATABASE IF EXISTS `"+dbName+"`")
		if err == nil {
			_, err = adm.ExecContext(context.Background(), "CREATE DATABASE `"+dbName+"` CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci")
		}
		adm.Close()
		if err != nil {
			return err
		}
		for c := 0; c < *clients; c++ {
			cdb, err := openDB(*addr, *user, *pass, dbName)
			if err != nil {
				return err
			}
			err = runSQLFileTransformed(context.Background(), cdb, *seedSQL, seedTableSet, fmt.Sprintf("_c%d", c))
			cdb.Close()
			if err != nil {
				return fmt.Errorf("client %d seed: %w", c, err)
			}
		}
		// Dedicated shared table used by the coalescing probe (all clients hit
		// the same table WAL on disjoint PK rows).
		cdb, err := openDB(*addr, *user, *pass, dbName)
		if err != nil {
			return err
		}
		_, err = cdb.ExecContext(context.Background(), "CREATE TABLE wb_coalesce_probe (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)")
		if err == nil {
			// Longer per-client probe window gives concurrent clients
			// enough overlap for group-commit coalescing at c=4/16 even
			// when individual durable commits are sub-millisecond.
			const probeRows = 150
			var b strings.Builder
			b.WriteString("INSERT INTO wb_coalesce_probe (id, v) VALUES ")
			n := *clients * probeRows
			for i := 0; i < n; i++ {
				if i > 0 {
					b.WriteByte(',')
				}
				fmt.Fprintf(&b, "(%d,0)", i+1)
			}
			_, err = cdb.ExecContext(context.Background(), b.String())
		}
		if err == nil {
			err = analyzeTables(context.Background(), cdb, []string{"wb_coalesce_probe"}, "")
		}
		cdb.Close()
		if err != nil {
			return fmt.Errorf("coalesce probe table: %w", err)
		}
		// ANALYZE after the probe INSERT so every persisted stats sidecar's
		// DataVersion equals the final prepared database version.
		for c := 0; c < *clients; c++ {
			cdb, err := openDB(*addr, *user, *pass, dbName)
			if err != nil {
				return err
			}
			err = analyzeTables(context.Background(), cdb, seedTables, fmt.Sprintf("_c%d", c))
			cdb.Close()
			if err != nil {
				return fmt.Errorf("client %d analyze: %w", c, err)
			}
		}
		return nil
	}
	runCoalesceProbe := func(dbName string) *statusDelta {
		if !shared || *engine != "mkddb" {
			return nil
		}
		const probeRows = 150
		adm, err := openDB(*addr, *user, *pass, "")
		if err != nil {
			return nil
		}
		before, _ := mkddbStatus(context.Background(), adm)
		adm.Close()
		startCh := make(chan struct{})
		var wg sync.WaitGroup
		for c := 0; c < *clients; c++ {
			wg.Add(1)
			go func(clientID int) {
				defer wg.Done()
				conn, err := openDB(*addr, *user, *pass, dbName)
				if err != nil {
					return
				}
				defer conn.Close()
				<-startCh
				base := clientID * probeRows
				for i := 0; i < probeRows; i++ {
					_, _ = conn.ExecContext(context.Background(), fmt.Sprintf("UPDATE wb_coalesce_probe SET v = v + 1 WHERE id = %d", base+i+1))
				}
			}(c)
		}
		close(startCh)
		wg.Wait()
		adm, err = openDB(*addr, *user, *pass, "")
		if err != nil {
			return nil
		}
		after, _ := mkddbStatus(context.Background(), adm)
		adm.Close()
		return diffStatus(before, after)
	}
	setupIsolatedClient := func(caddr string, clientID, trial int) error {
		dbName := isolatedDBName(clientID, trial)
		adm, err := openDB(caddr, *user, *pass, "")
		if err != nil {
			return err
		}
		_, err = adm.ExecContext(context.Background(), "DROP DATABASE IF EXISTS `"+dbName+"`")
		if err == nil {
			_, err = adm.ExecContext(context.Background(), "CREATE DATABASE `"+dbName+"` CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci")
		}
		if err == nil {
			adm.Close()
			adm, err = openDB(caddr, *user, *pass, dbName)
		}
		if err == nil {
			err = runSQLFile(context.Background(), adm, *seedSQL)
		}
		if err == nil {
			err = analyzeTables(context.Background(), adm, seedTables, "")
		}
		adm.Close()
		return err
	}
	if *prepareOnly {
		if shared {
			if err := setupShared(1); err != nil {
				fmt.Fprintln(os.Stderr, "prepare shared:", err)
				os.Exit(1)
			}
		} else {
			for c := 0; c < *clients; c++ {
				if err := setupIsolatedClient(clientAddrFn(c), c, 1); err != nil {
					fmt.Fprintln(os.Stderr, "prepare client", c, ":", err)
					os.Exit(1)
				}
			}
		}
		if *out != "" {
			rep := &benchReport{Suite: *suite, Topology: *topology, Engine: *engine, Mode: *mode, Clients: *clients, ServerVer: "prepared", StartedAt: time.Now().UTC().Format(time.RFC3339)}
			b, _ := json.MarshalIndent(rep, "", "  ")
			_ = os.WriteFile(*out, append(b, '\n'), 0644)
		}
		fmt.Printf("prepared topology=%s suite=%s engine=%s clients=%d\n", *topology, *suite, *engine, *clients)
		return
	}
	probe, err := openDB(*addr, *user, *pass, "")
	if err != nil {
		fmt.Fprintln(os.Stderr, "open:", err)
		os.Exit(1)
	}
	var serverVer string
	if err := probe.QueryRow("SELECT VERSION()").Scan(&serverVer); err != nil {
		fmt.Fprintln(os.Stderr, "version:", err)
		os.Exit(1)
	}
	probe.Close()

	rep := &benchReport{
		Suite: *suite, Topology: *topology, Engine: *engine, Mode: *mode, Clients: *clients,
		BatchSize: *batchSize, ServerVer: serverVer, GOMAXPROCS: runtime.GOMAXPROCS(0),
		StartedAt: time.Now().UTC().Format(time.RFC3339),
	}
	for trial := 1; trial <= *trials; trial++ {
		if shared && !*skipSetup {
			if err := setupShared(trial); err != nil {
				fmt.Fprintln(os.Stderr, "shared setup:", err)
				os.Exit(1)
			}
		}
		cell := cellReport{
			Suite: *suite, Topology: *topology, Engine: *engine, Mode: *mode, Clients: *clients,
			Trial: trial, BatchSize: *batchSize, Statements: len(stmts),
			ClientsRep: make([]clientReport, *clients),
		}
		clientAddr := clientAddrFn
		var probeDelta *statusDelta
		if shared && *engine == "mkddb" {
			probeDelta = runCoalesceProbe(sharedDBName(trial))
			cell.CoalesceProbe = probeDelta
		}
		var before []map[string]int64
		var beforeShared map[string]int64
		if *engine == "mkddb" {
			if shared {
				adm, err := openDB(*addr, *user, *pass, "")
				if err == nil {
					beforeShared, _ = mkddbStatus(context.Background(), adm)
					adm.Close()
				}
			} else {
				for c := 0; c < *clients; c++ {
					adm, err := openDB(clientAddr(c), *user, *pass, "")
					if err == nil {
						m, _ := mkddbStatus(context.Background(), adm)
						before = append(before, m)
						adm.Close()
					} else {
						before = append(before, nil)
					}
				}
			}
		}

		start := time.Now()
		var wg sync.WaitGroup
		for c := 0; c < *clients; c++ {
			wg.Add(1)
			go func(clientID int) {
				defer wg.Done()
				cr := clientReport{Client: clientID}
				caddr := clientAddr(clientID)
				dbName := isolatedDBName(clientID, trial)
				if shared {
					dbName = sharedDBName(trial)
				} else if !*skipSetup {
					if err := setupIsolatedClient(caddr, clientID, trial); err != nil {
						cr.Errors = len(stmts)
						cr.FirstError = err.Error()
						cell.ClientsRep[clientID] = cr
						return
					}
				}
				conn, err := openDB(caddr, *user, *pass, dbName)
				if err != nil {
					cr.Errors = len(stmts)
					cr.FirstError = err.Error()
					cell.ClientsRep[clientID] = cr
					return
				}
				defer conn.Close()
				execStmts := clientStmts[clientID]
				durs := make([]float64, 0, len(execStmts))
				var slow []slowStmt
				recordSlow := func(id string, ms float64) {
					slow = append(slow, slowStmt{ID: id, Ms: ms})
					sort.Slice(slow, func(i, j int) bool { return slow[i].Ms > slow[j].Ms })
					if len(slow) > 3 {
						slow = slow[:3]
					}
				}
				runStart := time.Now()
				if *mode == "autocommit" {
					for _, s := range execStmts {
						t0 := time.Now()
						res, err := conn.ExecContext(context.Background(), s.SQL)
						ms := float64(time.Since(t0).Microseconds()) / 1000
						recordSlow(s.ID, ms)
						durs = append(durs, ms)
						if err != nil {
							cr.Errors++
							if cr.FirstError == "" {
								cr.FirstError = fmt.Sprintf("%s: %v", s.ID, err)
							}
							continue
						}
						if n, _ := res.RowsAffected(); n > 0 {
							cr.AffectedSum += n
						}
					}
				} else {
					for i := 0; i < len(execStmts); i += *batchSize {
						end := i + *batchSize
						if end > len(execStmts) {
							end = len(execStmts)
						}
						t0 := time.Now()
						_, err := conn.ExecContext(context.Background(), "BEGIN")
						if err == nil {
							for _, s := range execStmts[i:end] {
								st := time.Now()
								res, serr := conn.ExecContext(context.Background(), s.SQL)
								ms := float64(time.Since(st).Microseconds()) / 1000
								recordSlow(s.ID, ms)
								durs = append(durs, ms)
								if serr != nil {
									err = fmt.Errorf("%s: %w", s.ID, serr)
									cr.Errors++
									if cr.FirstError == "" {
										cr.FirstError = err.Error()
									}
									break
								}
								if n, _ := res.RowsAffected(); n > 0 {
									cr.AffectedSum += n
								}
							}
						}
						if err == nil {
							_, err = conn.ExecContext(context.Background(), "COMMIT")
						} else {
							_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
						}
						if err != nil && cr.FirstError == "" {
							cr.FirstError = err.Error()
						}
						durs = append(durs, float64(time.Since(t0).Microseconds())/1000)
					}
				}
				cr.TotalMs = float64(time.Since(runStart).Microseconds()) / 1000
				cr.Statements = len(durs)
				cr.P50Ms = median(durs)
				cr.P95Ms = percentile(durs, 0.95)
				cr.P99Ms = percentile(durs, 0.99)
				cr.P999Ms = percentile(durs, 0.999)
				cr.Slowest = slow
				cell.ClientsRep[clientID] = cr
			}(c)
		}
		wg.Wait()
		var merged []slowStmt
		for i := range cell.ClientsRep {
			merged = append(merged, cell.ClientsRep[i].Slowest...)
			cell.ClientsRep[i].Slowest = nil
		}
		sort.Slice(merged, func(i, j int) bool { return merged[i].Ms > merged[j].Ms })
		if len(merged) > 5 {
			merged = merged[:5]
		}
		cell.Slowest = merged
		cell.WallMs = float64(time.Since(start).Microseconds()) / 1000
		for _, cr := range cell.ClientsRep {
			cell.Errors += cr.Errors
		}
		cell.StmtP50Ms = median(clientP50(cell.ClientsRep))
		cell.StmtP95Ms = median(clientP95(cell.ClientsRep))
		cell.StmtP99Ms = median(clientP99(cell.ClientsRep))
		cell.StmtP999Ms = median(clientP999(cell.ClientsRep))
		if cell.WallMs > 0 {
			cell.Throughput = float64(len(stmts)*(*clients)) / (cell.WallMs / 1000)
		}
		if *engine == "mkddb" {
			acc := statusDelta{}
			if shared {
				adm, err := openDB(*addr, *user, *pass, "")
				if err == nil {
					after, _ := mkddbStatus(context.Background(), adm)
					adm.Close()
					if d := diffStatus(beforeShared, after); d != nil {
						acc = *d
					}
				}
			} else {
				for c := 0; c < *clients; c++ {
					adm, err := openDB(clientAddr(c), *user, *pass, "")
					if err != nil {
						continue
					}
					after, _ := mkddbStatus(context.Background(), adm)
					adm.Close()
					if c < len(before) {
						mergeStatusDelta(&acc, diffStatus(before[c], after))
					}
				}
			}
			if acc.CommitCount > 0 {
				acc.TablesPerCmt = float64(acc.CommitTables) / float64(acc.CommitCount)
				acc.SyncPerCommit = float64(acc.WALSyncCalls) / float64(acc.CommitCount)
			}
			cell.StatusDelta = &acc
		}
		rep.Trials = append(rep.Trials, cell)
		fmt.Printf("%s %s %s topology=%s c=%d trial=%d wall=%.1fms p50=%.2fms p95=%.2fms errors=%d",
			*suite, *engine, *mode, *topology, *clients, trial, cell.WallMs, cell.StmtP50Ms, cell.StmtP95Ms, cell.Errors)
		if cell.StatusDelta != nil {
			d := cell.StatusDelta
			fmt.Printf(" sync=%.1fms/%dcalls(sync/cmt=%.3f) apply=%.1fms append=%.1fms/%.2fMB lock=%.1fms idx=%.1fms fk=%.1fms tables/cmt=%.2f",
				d.WALSyncMs, d.WALSyncCalls, d.SyncPerCommit, d.WALApplyMs, d.WALAppendMs, d.WALAppendMB,
				d.LockWaitMs, d.IndexMs, d.FKMs, d.TablesPerCmt)
		}
		if cell.CoalesceProbe != nil {
			d := cell.CoalesceProbe
			fmt.Printf(" coalesce_sync=%dcalls/%dcmt(ratio=%.3f coalesced=%v)",
				d.WALSyncCalls, d.CommitCount, d.SyncPerCommit, d.CommitCount > 0 && d.SyncPerCommit < 1)
		}
		if len(cell.Slowest) > 0 {
			fmt.Printf(" slowest=[")
			for i, sl := range cell.Slowest {
				if i > 0 {
					fmt.Printf(",")
				}
				fmt.Printf("%s:%.1fms", sl.ID, sl.Ms)
			}
			fmt.Printf("]")
		}
		fmt.Println()
		if *requireCoalesce && shared && *engine == "mkddb" && *clients >= 4 && cell.CoalesceProbe != nil {
			if cell.CoalesceProbe.CommitCount == 0 || cell.CoalesceProbe.SyncPerCommit >= 1 {
				fmt.Fprintf(os.Stderr, "writebench: coalescing assertion failed at c=%d: sync/cmt=%.3f\n", *clients, cell.CoalesceProbe.SyncPerCommit)
				os.Exit(1)
			}
		}
	}
	walls := make([]float64, 0, len(rep.Trials))
	for _, t := range rep.Trials {
		walls = append(walls, t.WallMs)
	}
	rep.WallMedian = median(walls)
	rep.WallMin, rep.WallMax = walls[0], walls[0]
	for _, v := range walls {
		if v < rep.WallMin {
			rep.WallMin = v
		}
		if v > rep.WallMax {
			rep.WallMax = v
		}
	}
	if *out != "" {
		b, err := json.MarshalIndent(rep, "", "  ")
		if err != nil {
			fmt.Fprintln(os.Stderr, "json:", err)
			os.Exit(1)
		}
		if err := os.WriteFile(*out, append(b, '\n'), 0644); err != nil {
			fmt.Fprintln(os.Stderr, "write:", err)
			os.Exit(1)
		}
	}
}

func clientP50(cs []clientReport) []float64 {
	out := make([]float64, 0, len(cs))
	for _, c := range cs {
		out = append(out, c.P50Ms)
	}
	return out
}

func clientP95(cs []clientReport) []float64 {
	out := make([]float64, 0, len(cs))
	for _, c := range cs {
		out = append(out, c.P95Ms)
	}
	return out
}

func clientP99(cs []clientReport) []float64 {
	out := make([]float64, 0, len(cs))
	for _, c := range cs {
		out = append(out, c.P99Ms)
	}
	return out
}

func clientP999(cs []clientReport) []float64 {
	out := make([]float64, 0, len(cs))
	for _, c := range cs {
		out = append(out, c.P999Ms)
	}
	return out
}
