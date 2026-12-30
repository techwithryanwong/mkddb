// Command oltpdriver runs one OLTP scorecard cell (or a prepare/ping/count/
// churn helper action) against MySQL 8.4, PostgreSQL 16+, or mkddb.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

type dbConn interface {
	exec(sql string) error
	queryRows(sql string) ([][]string, error)
	queryOne(sql string) ([]string, error)
	close() error
}

type mysqlConn struct {
	db   *sql.DB
	conn *sql.Conn
	ctx  context.Context
}

func openMySQL(addr, user, pass, dbname string) (*mysqlConn, error) {
	cfg := mysql.NewConfig()
	cfg.User = user
	cfg.Passwd = pass
	cfg.Net = "tcp"
	cfg.Addr = addr
	cfg.DBName = dbname
	cfg.ParseTime = false
	cfg.InterpolateParams = true
	cfg.MultiStatements = false
	cfg.Timeout = 30 * time.Second
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &mysqlConn{db: db, conn: conn, ctx: ctx}, nil
}

func (m *mysqlConn) exec(q string) error {
	_, err := m.conn.ExecContext(m.ctx, q)
	return err
}

func (m *mysqlConn) queryRows(q string) ([][]string, error) {
	rows, err := m.conn.QueryContext(m.ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	raw := make([]sql.RawBytes, len(cols))
	ptrs := make([]any, len(cols))
	for i := range raw {
		ptrs[i] = &raw[i]
	}
	var out [][]string
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		row := make([]string, len(cols))
		for i := range raw {
			row[i] = string(raw[i])
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func (m *mysqlConn) queryOne(q string) ([]string, error) {
	rows, err := m.conn.QueryContext(m.ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, nil
	}
	raw := make([]sql.RawBytes, len(cols))
	ptrs := make([]any, len(cols))
	for i := range raw {
		ptrs[i] = &raw[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil, err
	}
	row := make([]string, len(cols))
	for i := range raw {
		row[i] = string(raw[i])
	}
	return row, rows.Err()
}

func (m *mysqlConn) close() error {
	if m.conn != nil {
		_ = m.conn.Close()
	}
	if m.db != nil {
		return m.db.Close()
	}
	return nil
}

type pgDBConn struct {
	pc *pgConn
}

func (p *pgDBConn) exec(q string) error {
	_, _, err := p.pc.query(q)
	return err
}

func (p *pgDBConn) queryRows(q string) ([][]string, error) {
	rows, _, err := p.pc.query(q)
	return rows, err
}

func (p *pgDBConn) queryOne(q string) ([]string, error) {
	rows, _, err := p.pc.query(q)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	return rows[0], nil
}

func (p *pgDBConn) close() error {
	return p.pc.Close()
}

func openConn(engine, addr, user, pass, dbname string, timeout time.Duration) (dbConn, error) {
	switch engine {
	case "mysql", "mkddb":
		return openMySQL(addr, user, pass, dbname)
	case "postgres", "postgresql":
		pc, err := pgConnect(addr, user, pass, dbname, timeout)
		if err != nil {
			return nil, err
		}
		return &pgDBConn{pc: pc}, nil
	default:
		return nil, fmt.Errorf("unsupported engine %q", engine)
	}
}

func isPostgres(engine string) bool {
	return engine == "postgres" || engine == "postgresql"
}

func paddedValue(prefix string, a, b int64, n int) string {
	var sb strings.Builder
	sb.Grow(n + 16)
	sb.WriteString(prefix)
	sb.WriteByte('_')
	sb.WriteString(strconv.FormatInt(a, 10))
	sb.WriteByte('_')
	sb.WriteString(strconv.FormatInt(b, 10))
	sb.WriteByte('_')
	for i := 0; sb.Len() < n; i++ {
		sb.WriteByte(byte('a' + (int(a)+int(b)+i)%26))
	}
	return sb.String()[:n]
}

func createTables(c dbConn) error {
	stmts := []string{
		`DROP TABLE IF EXISTS ycsb`,
		`DROP TABLE IF EXISTS sbtest`,
		`DROP TABLE IF EXISTS churn`,
		`CREATE TABLE ycsb (id BIGINT PRIMARY KEY, f0 VARCHAR(100), f1 VARCHAR(100), f2 VARCHAR(100), f3 VARCHAR(100), f4 VARCHAR(100), f5 VARCHAR(100), f6 VARCHAR(100), f7 VARCHAR(100), f8 VARCHAR(100), f9 VARCHAR(100))`,
		`CREATE TABLE sbtest (id BIGINT PRIMARY KEY, k BIGINT, c VARCHAR(120), pad VARCHAR(60))`,
		`CREATE INDEX idx_sbtest_k ON sbtest(k)`,
		`CREATE TABLE churn (id BIGINT PRIMARY KEY, v VARCHAR(100))`,
	}
	for _, s := range stmts {
		if err := c.exec(s); err != nil {
			return fmt.Errorf("%s: %w", s[:min(80, len(s))], err)
		}
	}
	return nil
}

func seedYCSB(c dbConn, rows int) error {
	const batch = 100
	for start := 1; start <= rows; start += batch {
		end := start + batch - 1
		if end > rows {
			end = rows
		}
		var b strings.Builder
		b.WriteString("INSERT INTO ycsb (id,f0,f1,f2,f3,f4,f5,f6,f7,f8,f9) VALUES ")
		for id := start; id <= end; id++ {
			if id > start {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "(%d", id)
			for col := 0; col < 10; col++ {
				fmt.Fprintf(&b, ",'%s'", paddedValue("y", int64(id), int64(col), 60))
			}
			b.WriteByte(')')
		}
		if err := c.exec(b.String()); err != nil {
			return fmt.Errorf("seed ycsb rows %d-%d: %w", start, end, err)
		}
	}
	return nil
}

func seedSbtest(c dbConn, rows int) error {
	const batch = 200
	for start := 1; start <= rows; start += batch {
		end := start + batch - 1
		if end > rows {
			end = rows
		}
		var b strings.Builder
		b.WriteString("INSERT INTO sbtest (id,k,c,pad) VALUES ")
		for id := start; id <= end; id++ {
			if id > start {
				b.WriteByte(',')
			}
			k := (int64(id)*7919 + 13) % 100000
			fmt.Fprintf(&b, "(%d,%d,'%s','%s')", id, k,
				paddedValue("c", int64(id), 1, 120), paddedValue("p", int64(id), 2, 60))
		}
		if err := c.exec(b.String()); err != nil {
			return fmt.Errorf("seed sbtest rows %d-%d: %w", start, end, err)
		}
	}
	return nil
}

func seedChurn(c dbConn, rows int) error {
	const batch = 200
	for start := 1; start <= rows; start += batch {
		end := start + batch - 1
		if end > rows {
			end = rows
		}
		var b strings.Builder
		b.WriteString("INSERT INTO churn (id,v) VALUES ")
		for id := start; id <= end; id++ {
			if id > start {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "(%d,'%s')", id, paddedValue("ch", int64(id), 0, 80))
		}
		if err := c.exec(b.String()); err != nil {
			return fmt.Errorf("seed churn rows %d-%d: %w", start, end, err)
		}
	}
	return nil
}

type latencyStats struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
	P999  float64 `json:"p999"`
	Mean  float64 `json:"mean"`
	Max   float64 `json:"max"`
}

func computeLatency(durs []float64) latencyStats {
	if len(durs) == 0 {
		return latencyStats{}
	}
	sort.Float64s(durs)
	var sum float64
	for _, d := range durs {
		sum += d
	}
	at := func(p float64) float64 {
		i := int(float64(len(durs)-1) * p)
		if i < 0 {
			i = 0
		}
		if i >= len(durs) {
			i = len(durs) - 1
		}
		return durs[i]
	}
	return latencyStats{
		Count: len(durs),
		P50:   at(0.50),
		P95:   at(0.95),
		P99:   at(0.99),
		P999:  at(0.999),
		Mean:  sum / float64(len(durs)),
		Max:   durs[len(durs)-1],
	}
}

type clientReport struct {
	Client     int          `json:"client"`
	Ops        int64        `json:"ops"`
	Statements int64        `json:"statements"`
	Errors     int64        `json:"errors"`
	FirstError string       `json:"first_error,omitempty"`
	Latency    latencyStats `json:"latency_ms"`
	durs       []float64
	buckets    []int64
}

type cellReport struct {
	Engine            string             `json:"engine"`
	Workload          string             `json:"workload"`
	Action            string             `json:"action"`
	Clients           int                `json:"clients"`
	DurationS         float64            `json:"duration_s"`
	WarmupS           float64            `json:"warmup_s"`
	Trial             int                `json:"trial"`
	Cores             int                `json:"cores"`
	MemoryMB          int                `json:"memory_mb,omitempty"`
	HotRows           int                `json:"hot_rows,omitempty"`
	Seed              int64              `json:"seed"`
	InsertBase        int64              `json:"insert_base,omitempty"`
	Addr              string             `json:"addr"`
	ServerVersion     string             `json:"server_version"`
	StartedAt         string             `json:"started_at"`
	WallMs            float64            `json:"wall_ms"`
	TimedWallMs       float64            `json:"timed_wall_ms"`
	Ops               int64              `json:"ops"`
	Statements        int64              `json:"statements"`
	Errors            int64              `json:"errors"`
	FirstError        string             `json:"first_error,omitempty"`
	ThroughputOpsSec  float64            `json:"throughput_ops_sec"`
	ThroughputStmtSec float64            `json:"throughput_statements_sec"`
	Latency           latencyStats       `json:"latency_ms"`
	MeanMsPerOp       float64            `json:"mean_ms_per_op"`
	BucketsOpsSec     []float64          `json:"buckets_ops_sec,omitempty"`
	DriverAllocsPerOp float64            `json:"driver_allocs_per_op"`
	DriverBytesPerOp  float64            `json:"driver_alloc_bytes_per_op"`
	DriverGCPauseMs   float64            `json:"driver_gc_pause_ms"`
	DriverNumGC       uint32             `json:"driver_num_gc"`
	EngineStatusDelta map[string]float64 `json:"engine_status_delta,omitempty"`
	EngineAllocPerOp  *float64           `json:"engine_alloc_bytes_per_op,omitempty"`
	EngineGCPauseMs   *float64           `json:"engine_gc_pause_ms,omitempty"`
	ClientsDetail     []clientReport     `json:"clients_detail,omitempty"`
	Label             string             `json:"label,omitempty"`
}

type churnReport struct {
	Engine     string  `json:"engine"`
	Action     string  `json:"action"`
	ChurnRows  int     `json:"churn_rows"`
	Cycles     int     `json:"cycles"`
	Deleted    int64   `json:"deleted"`
	Inserted   int64   `json:"inserted"`
	Errors     int64   `json:"errors"`
	FirstError string  `json:"first_error,omitempty"`
	WallMs     float64 `json:"wall_ms"`
	RowsAfter  int64   `json:"rows_after"`
	StartedAt  string  `json:"started_at"`
	ServerVer  string  `json:"server_version"`
	Label      string  `json:"label,omitempty"`
}

type pingReport struct {
	Engine  string  `json:"engine"`
	Action  string  `json:"action"`
	Addr    string  `json:"addr"`
	Ready   bool    `json:"ready"`
	ReadyMs float64 `json:"ready_ms"`
	Error   string  `json:"error,omitempty"`
	Label   string  `json:"label,omitempty"`
}

type countReport struct {
	Engine string `json:"engine"`
	Action string `json:"action"`
	Table  string `json:"table"`
	Rows   int64  `json:"rows"`
	Error  string `json:"error,omitempty"`
}

const (
	ycsbFieldLen  = 60
	sbtestCLen    = 120
	sbtestPadLen  = 60
	churnValueLen = 80
)

type clientCtx struct {
	workload   string
	conn       dbConn
	rng        *rand.Rand
	zipf       *rand.Zipf
	rows       int
	sbtestRows int
	hotRows    int
	insertBase int64
	insertSeq  *int64
	clientID   int
	opCount    int64
	writeStart int
	writeSize  int
}

func (cc *clientCtx) pickYCSBKey() int64 {
	if cc.hotRows > 0 {
		return int64(1 + cc.rng.Intn(cc.hotRows))
	}
	if cc.zipf != nil {
		return int64(cc.zipf.Uint64() + 1)
	}
	return int64(1 + cc.rng.Intn(cc.rows))
}

func (cc *clientCtx) pickSbtestKey() int64 {
	if cc.hotRows > 0 {
		return int64(1 + cc.rng.Intn(cc.hotRows))
	}
	return int64(1 + cc.rng.Intn(cc.sbtestRows))
}

func (cc *clientCtx) pickWriteKey() int64 {
	if cc.hotRows > 0 {
		return int64(1 + cc.rng.Intn(cc.hotRows))
	}
	if cc.writeStart > 0 && cc.writeSize > 0 {
		return int64(cc.writeStart + cc.rng.Intn(cc.writeSize))
	}
	return int64(1 + cc.rng.Intn(cc.sbtestRows))
}

func (cc *clientCtx) nextInsertID() int64 {
	return cc.insertBase + atomic.AddInt64(cc.insertSeq, 1)
}

func (cc *clientCtx) readYCSB(id int64) error {
	row, err := cc.conn.queryOne(fmt.Sprintf(
		"SELECT f0,f1,f2,f3,f4,f5,f6,f7,f8,f9 FROM ycsb WHERE id = %d", id))
	if err != nil {
		return err
	}
	if len(row) != 10 {
		return fmt.Errorf("ycsb read id=%d: expected 10 columns, got %d", id, len(row))
	}
	return nil
}

func (cc *clientCtx) updateYCSB(id int64) error {
	col := cc.rng.Intn(10)
	val := paddedValue(fmt.Sprintf("u%d", cc.clientID), id, cc.opCount, ycsbFieldLen)
	return cc.conn.exec(fmt.Sprintf("UPDATE ycsb SET f%d = '%s' WHERE id = %d", col, val, id))
}

func (cc *clientCtx) insertYCSB() error {
	id := cc.nextInsertID()
	var b strings.Builder
	fmt.Fprintf(&b, "INSERT INTO ycsb (id,f0,f1,f2,f3,f4,f5,f6,f7,f8,f9) VALUES (%d", id)
	for col := 0; col < 10; col++ {
		fmt.Fprintf(&b, ",'%s'", paddedValue("yi", id, int64(col), ycsbFieldLen))
	}
	b.WriteByte(')')
	return cc.conn.exec(b.String())
}

func (cc *clientCtx) scanYCSB() error {
	maxStart := cc.rows - 100
	if maxStart < 1 {
		maxStart = 1
	}
	start := int64(1 + cc.rng.Intn(maxStart))
	rows, err := cc.conn.queryRows(fmt.Sprintf(
		"SELECT id,f0 FROM ycsb WHERE id >= %d AND id < %d ORDER BY id", start, start+100))
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return fmt.Errorf("ycsb scan start=%d returned no rows", start)
	}
	return nil
}

func (cc *clientCtx) pointSelectSbtest() error {
	id := cc.pickSbtestKey()
	row, err := cc.conn.queryOne(fmt.Sprintf("SELECT c FROM sbtest WHERE id = %d", id))
	if err != nil {
		return err
	}
	if len(row) != 1 {
		return fmt.Errorf("sbtest point select id=%d: got %d columns", id, len(row))
	}
	return nil
}

func (cc *clientCtx) execTxn(stmts []string) (int, error) {
	if err := cc.conn.exec("BEGIN"); err != nil {
		return 0, err
	}
	for _, s := range stmts {
		if err := cc.conn.exec(s); err != nil {
			_ = cc.conn.exec("ROLLBACK")
			return 0, err
		}
	}
	if err := cc.conn.exec("COMMIT"); err != nil {
		return 0, err
	}
	return len(stmts) + 2, nil
}

func (cc *clientCtx) updateIndexSbtest() (int, error) {
	id := cc.pickWriteKey()
	return cc.execTxn([]string{
		fmt.Sprintf("UPDATE sbtest SET k = k + 1 WHERE id = %d", id),
	})
}

func (cc *clientCtx) insertSbtest() (int, error) {
	id := cc.nextInsertID()
	k := id % 100000
	c := paddedValue(fmt.Sprintf("ci%d", cc.clientID), id, 1, sbtestCLen)
	pad := paddedValue("pi", id, 2, sbtestPadLen)
	return cc.execTxn([]string{
		fmt.Sprintf("INSERT INTO sbtest (id,k,c,pad) VALUES (%d,%d,'%s','%s')", id, k, c, pad),
	})
}

func (cc *clientCtx) readWriteTxn() (int, error) {
	stmts := make([]string, 0, 20)
	for i := 0; i < 10; i++ {
		id := cc.pickSbtestKey()
		stmts = append(stmts, fmt.Sprintf("SELECT c FROM sbtest WHERE id = %d", id))
	}
	rstart := cc.pickSbtestKey()
	if rstart > int64(cc.sbtestRows-20) {
		rstart = 1
	}
	stmts = append(stmts,
		fmt.Sprintf("SELECT c FROM sbtest WHERE id >= %d AND id < %d ORDER BY id LIMIT 20", rstart, rstart+20),
		fmt.Sprintf("SELECT SUM(k) FROM sbtest WHERE id >= %d AND id < %d", rstart, rstart+20),
		fmt.Sprintf("SELECT c FROM sbtest WHERE id >= %d AND id < %d ORDER BY c LIMIT 10", rstart, rstart+20),
		fmt.Sprintf("SELECT DISTINCT k FROM sbtest WHERE id >= %d AND id < %d ORDER BY k LIMIT 10", rstart, rstart+20),
	)
	uidx := cc.pickWriteKey()
	stmts = append(stmts,
		fmt.Sprintf("UPDATE sbtest SET k = k + 1 WHERE id = %d", uidx),
		fmt.Sprintf("UPDATE sbtest SET c = '%s' WHERE id = %d",
			paddedValue("rw", uidx, cc.opCount, sbtestCLen), uidx),
	)
	did := cc.pickWriteKey()
	c := paddedValue("di", did, cc.opCount, sbtestCLen)
	pad := paddedValue("dp", did, cc.opCount, sbtestPadLen)
	k := (did*7919 + 131 + cc.opCount) % 100000
	stmts = append(stmts,
		fmt.Sprintf("DELETE FROM sbtest WHERE id = %d", did),
		fmt.Sprintf("INSERT INTO sbtest (id,k,c,pad) VALUES (%d,%d,'%s','%s')", did, k, c, pad),
	)
	// Execute inside one explicit transaction; for SELECTs we use queryOne so
	// the server actually materializes/returns rows.
	if err := cc.conn.exec("BEGIN"); err != nil {
		return 0, err
	}
	nStmts := 2
	for i, s := range stmts {
		if i < 14 {
			row, err := cc.conn.queryOne(s)
			if err != nil {
				_ = cc.conn.exec("ROLLBACK")
				return 0, err
			}
			if row == nil && i < 10 {
				_ = cc.conn.exec("ROLLBACK")
				return 0, fmt.Errorf("read_write point select returned no rows: %s", s[:min(60, len(s))])
			}
		} else {
			if err := cc.conn.exec(s); err != nil {
				_ = cc.conn.exec("ROLLBACK")
				return 0, err
			}
		}
		nStmts++
	}
	if err := cc.conn.exec("COMMIT"); err != nil {
		return 0, err
	}
	nStmts++
	return nStmts, nil
}

func executeOp(cc *clientCtx) (int, error) {
	cc.opCount++
	switch cc.workload {
	case "ycsb_a":
		id := cc.pickYCSBKey()
		if cc.rng.Intn(100) < 50 {
			return 1, cc.readYCSB(id)
		}
		return 1, cc.updateYCSB(id)
	case "ycsb_b":
		id := cc.pickYCSBKey()
		if cc.rng.Intn(100) < 95 {
			return 1, cc.readYCSB(id)
		}
		return 1, cc.updateYCSB(id)
	case "ycsb_c":
		return 1, cc.readYCSB(cc.pickYCSBKey())
	case "ycsb_d":
		id := cc.pickYCSBKey()
		if cc.rng.Intn(100) < 95 {
			return 1, cc.readYCSB(id)
		}
		return 1, cc.insertYCSB()
	case "ycsb_e":
		if cc.rng.Intn(100) < 95 {
			return 1, cc.scanYCSB()
		}
		return 1, cc.insertYCSB()
	case "ycsb_f":
		id := cc.pickYCSBKey()
		if cc.rng.Intn(100) < 50 {
			return 1, cc.readYCSB(id)
		}
		if err := cc.readYCSB(id); err != nil {
			return 1, err
		}
		return 2, cc.updateYCSB(id)
	case "oltp_point_select":
		return 1, cc.pointSelectSbtest()
	case "oltp_update_index":
		return cc.updateIndexSbtest()
	case "oltp_insert":
		return cc.insertSbtest()
	case "oltp_read_write":
		return cc.readWriteTxn()
	default:
		return 0, fmt.Errorf("unknown workload %q", cc.workload)
	}
}

func scrapeStatus(engine, addr, user, pass, dbname string, timeout time.Duration) map[string]int64 {
	c, err := openConn(engine, addr, user, pass, dbname, timeout)
	if err != nil {
		return nil
	}
	defer c.close()
	out := map[string]int64{}
	parseKV := func(rows [][]string) {
		for _, r := range rows {
			if len(r) < 2 {
				continue
			}
			if v, err := strconv.ParseInt(r[1], 10, 64); err == nil {
				out[strings.ToLower(r[0])] = v
			}
		}
	}
	switch {
	case engine == "mkddb":
		rows, err := c.queryRows("SHOW STATUS LIKE 'mkddb_%'")
		if err == nil {
			parseKV(rows)
		}
	case engine == "mysql":
		rows, err := c.queryRows("SHOW GLOBAL STATUS")
		if err == nil {
			parseKV(rows)
		}
	case isPostgres(engine):
		rows, err := c.queryRows("SELECT COALESCE(SUM(xact_commit),0), COALESCE(SUM(xact_rollback),0), COALESCE(SUM(blks_read),0), COALESCE(SUM(blks_hit),0), COALESCE(SUM(tup_inserted),0), COALESCE(SUM(tup_updated),0), COALESCE(SUM(tup_deleted),0), COALESCE(SUM(deadlocks),0) FROM pg_stat_database")
		if err == nil && len(rows) > 0 && len(rows[0]) >= 8 {
			names := []string{"pg_xact_commit", "pg_xact_rollback", "pg_blks_read", "pg_blks_hit", "pg_tup_inserted", "pg_tup_updated", "pg_tup_deleted", "pg_deadlocks"}
			for i, n := range names {
				if v, err := strconv.ParseInt(rows[0][i], 10, 64); err == nil {
					out[n] = v
				}
			}
		}
	}
	return out
}

func diffStatus(before, after map[string]int64) map[string]float64 {
	if len(before) == 0 || len(after) == 0 {
		return nil
	}
	out := map[string]float64{}
	for k, v := range after {
		if bv, ok := before[k]; ok {
			out[k] = float64(v - bv)
		}
	}
	return out
}

func prepareAction(engine, addr, user, pass, dbname string, ycsbRows, sbtestRows, churnRows, trial int, timeout time.Duration, outPath string) error {
	if engine == "mysql" || engine == "mkddb" {
		admin, err := openConn(engine, addr, user, pass, "", timeout)
		if err != nil {
			return err
		}
		if err := admin.exec("DROP DATABASE IF EXISTS `" + dbname + "`"); err != nil {
			admin.close()
			return err
		}
		if err := admin.exec("CREATE DATABASE `" + dbname + "` CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci"); err != nil {
			admin.close()
			return err
		}
		admin.close()
	}
	c, err := openConn(engine, addr, user, pass, dbname, timeout)
	if err != nil {
		return err
	}
	defer c.close()
	start := time.Now()
	version := ""
	if isPostgres(engine) {
		if row, err := c.queryOne("SELECT version()"); err == nil && len(row) > 0 {
			version = row[0]
		}
	} else {
		if row, err := c.queryOne("SELECT VERSION()"); err == nil && len(row) > 0 {
			version = row[0]
		}
	}
	if err := createTables(c); err != nil {
		return err
	}
	if err := seedYCSB(c, ycsbRows); err != nil {
		return err
	}
	if err := seedSbtest(c, sbtestRows); err != nil {
		return err
	}
	if err := seedChurn(c, churnRows); err != nil {
		return err
	}
	// Refresh planner statistics during untimed prepare so auto-analyze does not
	// fire inside timed cells and stats persist across mkddb server restarts.
	if isPostgres(engine) {
		if err := c.exec("ANALYZE ycsb, sbtest, churn"); err != nil {
			return fmt.Errorf("analyze: %w", err)
		}
	} else if engine == "mysql" || engine == "mkddb" {
		if err := c.exec("ANALYZE TABLE ycsb, sbtest, churn"); err != nil {
			return fmt.Errorf("analyze: %w", err)
		}
	}
	rep := map[string]any{
		"engine":         engine,
		"action":         "prepare",
		"addr":           addr,
		"db":             dbname,
		"server_version": version,
		"ycsb_rows":      ycsbRows,
		"sbtest_rows":    sbtestRows,
		"churn_rows":     churnRows,
		"trial":          trial,
		"started_at":     start.UTC().Format(time.RFC3339),
		"wall_ms":        float64(time.Since(start).Microseconds()) / 1000.0,
		"ok":             true,
	}
	b, _ := json.MarshalIndent(rep, "", "  ")
	if outPath != "" {
		if err := os.WriteFile(outPath, append(b, '\n'), 0o644); err != nil {
			return err
		}
	} else {
		fmt.Println(string(b))
	}
	return nil
}

func churnAction(engine, addr, user, pass, dbname string, churnRows, cycles int, trial int, timeout time.Duration, label, outPath string) error {
	c, err := openConn(engine, addr, user, pass, dbname, timeout)
	if err != nil {
		return err
	}
	defer c.close()
	rep := &churnReport{
		Engine: engine, Action: "churn", ChurnRows: churnRows, Cycles: cycles,
		StartedAt: time.Now().UTC().Format(time.RFC3339), Label: label,
	}
	if isPostgres(engine) {
		if row, err := c.queryOne("SELECT version()"); err == nil && len(row) > 0 {
			rep.ServerVer = row[0]
		}
	} else {
		if row, err := c.queryOne("SELECT VERSION()"); err == nil && len(row) > 0 {
			rep.ServerVer = row[0]
		}
	}
	t0 := time.Now()
	const batch = 200
	recordErr := func(err error) {
		rep.Errors++
		if rep.FirstError == "" {
			rep.FirstError = err.Error()
		}
	}
	for cycle := 0; cycle < cycles; cycle++ {
		if err := c.exec("DELETE FROM churn"); err != nil {
			recordErr(err)
			break
		}
		rep.Deleted += int64(churnRows)
		base := int64(churnRows) * int64(cycle+1)
		for start := 1; start <= churnRows; start += batch {
			end := start + batch - 1
			if end > churnRows {
				end = churnRows
			}
			var b strings.Builder
			b.WriteString("INSERT INTO churn (id,v) VALUES ")
			for i := start; i <= end; i++ {
				if i > start {
					b.WriteByte(',')
				}
				id := base + int64(i)
				fmt.Fprintf(&b, "(%d,'%s')", id, paddedValue("churn", id, int64(cycle), churnValueLen))
			}
			if err := c.exec(b.String()); err != nil {
				recordErr(err)
				break
			}
			rep.Inserted += int64(end - start + 1)
		}
		if rep.Errors > 0 {
			break
		}
	}
	rep.WallMs = float64(time.Since(t0).Microseconds()) / 1000.0
	if row, err := c.queryOne("SELECT COUNT(*) FROM churn"); err == nil && len(row) > 0 {
		rep.RowsAfter, _ = strconv.ParseInt(row[0], 10, 64)
	} else if err != nil {
		recordErr(err)
	}
	b, _ := json.MarshalIndent(rep, "", "  ")
	if outPath != "" {
		if err := os.WriteFile(outPath, append(b, '\n'), 0o644); err != nil {
			return err
		}
	} else {
		fmt.Println(string(b))
	}
	if rep.Errors > 0 {
		return fmt.Errorf("churn errors=%d first=%s", rep.Errors, rep.FirstError)
	}
	return nil
}

func pingAction(engine, addr, user, pass, dbname, label, outPath string, timeout time.Duration) error {
	start := time.Now()
	rep := &pingReport{Engine: engine, Action: "ping", Addr: addr}
	for {
		c, err := openConn(engine, addr, user, pass, dbname, 2*time.Second)
		if err == nil {
			row, qerr := c.queryOne("SELECT 1")
			c.close()
			if qerr == nil && len(row) == 1 {
				rep.Ready = true
				rep.ReadyMs = float64(time.Since(start).Microseconds()) / 1000.0
				break
			}
			if qerr != nil {
				rep.Error = qerr.Error()
			}
		} else {
			rep.Error = err.Error()
		}
		if time.Since(start) >= timeout {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if label != "" {
		rep.Label = label
	}
	b, _ := json.MarshalIndent(rep, "", "  ")
	if outPath != "" {
		if err := os.WriteFile(outPath, append(b, '\n'), 0o644); err != nil {
			return err
		}
	} else {
		fmt.Println(string(b))
	}
	if !rep.Ready {
		return errors.New("not ready: " + rep.Error)
	}
	return nil
}

func countAction(engine, addr, user, pass, dbname, table, outPath string, timeout time.Duration) error {
	c, err := openConn(engine, addr, user, pass, dbname, timeout)
	if err != nil {
		return err
	}
	defer c.close()
	rep := &countReport{Engine: engine, Action: "count", Table: table}
	row, qerr := c.queryOne("SELECT COUNT(*) FROM " + table)
	if qerr != nil {
		rep.Error = qerr.Error()
	} else if len(row) > 0 {
		rep.Rows, _ = strconv.ParseInt(row[0], 10, 64)
	}
	b, _ := json.MarshalIndent(rep, "", "  ")
	if outPath != "" {
		if err := os.WriteFile(outPath, append(b, '\n'), 0o644); err != nil {
			return err
		}
	} else {
		fmt.Println(string(b))
	}
	if rep.Error != "" {
		return errors.New(rep.Error)
	}
	return nil
}

func runAction(flags *flag.FlagSet, engine, addr, user, pass, dbname, workload string,
	clients int, duration, warmup float64, trial, cores, memoryMB, hotRows int,
	seed, insertBase int64, ycsbRows, sbtestRows int, bucketSec float64,
	label, outPath string, timeout time.Duration) error {

	c, err := openConn(engine, addr, user, pass, dbname, timeout)
	if err != nil {
		return err
	}
	version := ""
	if isPostgres(engine) {
		if row, err := c.queryOne("SELECT version()"); err == nil && len(row) > 0 {
			version = row[0]
		}
	} else {
		if row, err := c.queryOne("SELECT VERSION()"); err == nil && len(row) > 0 {
			version = row[0]
		}
	}
	c.close()

	statusBefore := scrapeStatus(engine, addr, user, pass, dbname, timeout)
	conns := make([]dbConn, clients)
	for i := 0; i < clients; i++ {
		cc, err := openConn(engine, addr, user, pass, dbname, timeout)
		if err != nil {
			for j := 0; j < i; j++ {
				conns[j].close()
			}
			return fmt.Errorf("client %d connect: %w", i, err)
		}
		conns[i] = cc
	}

	if bucketSec <= 0 {
		bucketSec = 1.0
	}
	nBuckets := int(math.Ceil(duration / bucketSec))
	if nBuckets < 1 {
		nBuckets = 1
	}
	var insertSeq int64
	var wg sync.WaitGroup
	reports := make([]clientReport, clients)
	startCh := make(chan struct{})
	t0 := time.Now()
	warmupEnd := t0.Add(time.Duration(warmup * float64(time.Second)))
	timedEnd := warmupEnd.Add(time.Duration(duration * float64(time.Second)))
	var msBefore runtime.MemStats
	runtime.ReadMemStats(&msBefore)
	timedStartWall := t0

	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			cr := clientReport{Client: clientID, buckets: make([]int64, nBuckets)}
			cc := &clientCtx{
				workload: workload, conn: conns[clientID],
				rng:  rand.New(rand.NewSource(seed + int64(clientID)*7919 + 1)),
				rows: ycsbRows, sbtestRows: sbtestRows, hotRows: hotRows,
				insertBase: insertBase, insertSeq: &insertSeq, clientID: clientID,
			}
			if workload == "ycsb_a" || workload == "ycsb_b" || workload == "ycsb_c" ||
				workload == "ycsb_d" || workload == "ycsb_e" || workload == "ycsb_f" {
				if hotRows <= 0 && ycsbRows > 1 {
					cc.zipf = rand.NewZipf(cc.rng, 1.2, 1, uint64(ycsbRows-1))
				}
			}
			if sbtestRows > 0 {
				part := sbtestRows / clients
				if part < 1 {
					part = 1
				}
				cc.writeStart = 1 + clientID*part
				if cc.writeStart > sbtestRows {
					cc.writeStart = 1
				}
				cc.writeSize = part
			}
			<-startCh
			for {
				if !time.Now().Before(timedEnd) {
					break
				}
				opStart := time.Now()
				if !opStart.Before(timedEnd) {
					break
				}
				stmts, err := executeOp(cc)
				opEnd := time.Now()
				if !opStart.Before(warmupEnd) {
					cr.Ops++
					cr.Statements += int64(stmts)
					if err != nil {
						cr.Errors++
						if cr.FirstError == "" {
							cr.FirstError = err.Error()
						}
					} else {
						d := float64(opEnd.Sub(opStart).Microseconds()) / 1000.0
						cr.durs = append(cr.durs, d)
						bi := int(opStart.Sub(timedStartWall).Seconds() / bucketSec)
						if bi < 0 {
							bi = 0
						}
						if bi >= nBuckets {
							bi = nBuckets - 1
						}
						cr.buckets[bi]++
					}
				}
			}
			conns[clientID].close()
			reports[clientID] = cr
		}(i)
	}
	// Ensure all goroutines are ready; they block on startCh.
	runtime.Gosched()
	t0 = time.Now()
	warmupEnd = t0.Add(time.Duration(warmup * float64(time.Second)))
	timedEnd = warmupEnd.Add(time.Duration(duration * float64(time.Second)))
	timedStartWall = warmupEnd
	startCh <- struct{}{}
	close(startCh)
	wg.Wait()
	wallMs := float64(time.Since(t0).Microseconds()) / 1000.0
	timedWallMs := float64(time.Since(warmupEnd).Microseconds()) / 1000.0
	if timedWallMs < 1 {
		timedWallMs = 1
	}
	var msAfter runtime.MemStats
	runtime.ReadMemStats(&msAfter)
	statusAfter := scrapeStatus(engine, addr, user, pass, dbname, timeout)

	var totalOps, totalStmts, totalErrors int64
	var firstErr string
	var allDurs []float64
	buckets := make([]int64, nBuckets)
	for i := range reports {
		r := &reports[i]
		totalOps += r.Ops
		totalStmts += r.Statements
		totalErrors += r.Errors
		if firstErr == "" && r.FirstError != "" {
			firstErr = r.FirstError
		}
		allDurs = append(allDurs, r.durs...)
		r.Latency = computeLatency(r.durs)
		for j := 0; j < nBuckets; j++ {
			buckets[j] += r.buckets[j]
		}
	}
	lat := computeLatency(allDurs)
	bucketOps := make([]float64, nBuckets)
	for j := 0; j < nBuckets; j++ {
		width := bucketSec
		rem := duration - float64(j)*bucketSec
		if rem < width {
			width = rem
		}
		if width > 0 {
			bucketOps[j] = float64(buckets[j]) / width
		}
	}
	rep := &cellReport{
		Engine: engine, Workload: workload, Action: "run", Clients: clients,
		DurationS: duration, WarmupS: warmup, Trial: trial, Cores: cores,
		MemoryMB: memoryMB, HotRows: hotRows, Seed: seed, InsertBase: insertBase,
		Addr: addr, ServerVersion: version, StartedAt: t0.UTC().Format(time.RFC3339),
		WallMs: wallMs, TimedWallMs: timedWallMs, Ops: totalOps, Statements: totalStmts,
		Errors: totalErrors, FirstError: firstErr,
		ThroughputOpsSec:  float64(totalOps) / (timedWallMs / 1000.0),
		ThroughputStmtSec: float64(totalStmts) / (timedWallMs / 1000.0),
		Latency:           lat, MeanMsPerOp: lat.Mean, BucketsOpsSec: bucketOps,
		DriverAllocsPerOp: float64(msAfter.Mallocs-msBefore.Mallocs) / math.Max(1, float64(totalOps)),
		DriverBytesPerOp:  float64(msAfter.TotalAlloc-msBefore.TotalAlloc) / math.Max(1, float64(totalOps)),
		DriverGCPauseMs:   float64(msAfter.PauseTotalNs-msBefore.PauseTotalNs) / 1e6,
		DriverNumGC:       msAfter.NumGC - msBefore.NumGC,
		EngineStatusDelta: diffStatus(statusBefore, statusAfter),
		Label:             label,
	}
	if rep.EngineStatusDelta != nil {
		if v, ok := rep.EngineStatusDelta["mkddb_write_alloc_bytes_total"]; ok && totalOps > 0 {
			p := v / float64(totalOps)
			rep.EngineAllocPerOp = &p
		}
		if v, ok := rep.EngineStatusDelta["mkddb_write_gc_pause_ns"]; ok {
			p := v / 1e6
			rep.EngineGCPauseMs = &p
		}
	}
	for i := range reports {
		reports[i].durs = nil
		reports[i].buckets = nil
	}
	rep.ClientsDetail = reports
	b, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	if outPath != "" {
		if err := os.WriteFile(outPath, append(b, '\n'), 0o644); err != nil {
			return err
		}
	} else {
		fmt.Println(string(b))
	}
	fmt.Fprintf(os.Stderr, "%s %s c=%d cores=%d ops=%d ops/s=%.0f p50=%.3f p99=%.3f p999=%.3f errors=%d\n",
		engine, workload, clients, cores, totalOps, rep.ThroughputOpsSec, lat.P50, lat.P99, lat.P999, totalErrors)
	return nil
}

func main() {
	engine := flag.String("engine", "mkddb", "mysql|mkddb|postgres")
	addr := flag.String("addr", "127.0.0.1:33372", "server address")
	user := flag.String("user", "root", "user")
	password := flag.String("password", "", "password")
	dbName := flag.String("db", "oltp", "database")
	action := flag.String("action", "run", "run|prepare|churn|ping|count")
	workload := flag.String("workload", "ycsb_a", "workload name")
	clients := flag.Int("clients", 1, "concurrent clients")
	duration := flag.Float64("duration", 2.0, "measured duration seconds")
	warmup := flag.Float64("warmup", 0.5, "warmup seconds")
	trial := flag.Int("trial", 1, "trial number")
	cores := flag.Int("cores", 1, "cores label")
	memoryMB := flag.Int("memory-mb", 1024, "memory limit MB")
	hotRows := flag.Int("hot-rows", 0, "restrict key selection to first N rows")
	seed := flag.Int64("seed", 42, "RNG seed")
	insertBase := flag.Int64("insert-base", 1000000000, "first id for insert workloads")
	ycsbRows := flag.Int("ycsb-rows", 10000, "seed rows for ycsb")
	sbtestRows := flag.Int("sbtest-rows", 10000, "seed rows for sbtest")
	churnRows := flag.Int("churn-rows", 3000, "rows per churn cycle")
	churnCycles := flag.Int("churn-cycles", 4, "delete/reinsert cycles")
	table := flag.String("table", "churn", "table for count action")
	bucketSec := flag.Float64("bucket-seconds", 1.0, "throughput bucket width")
	label := flag.String("label", "", "label")
	out := flag.String("out", "", "JSON output path")
	timeout := flag.Duration("timeout", 30*time.Second, "connect/ready timeout")
	flag.Parse()

	switch *action {
	case "prepare":
		if err := prepareAction(*engine, *addr, *user, *password, *dbName, *ycsbRows, *sbtestRows, *churnRows, *trial, *timeout, *out); err != nil {
			fmt.Fprintln(os.Stderr, "prepare:", err)
			os.Exit(1)
		}
		return
	case "churn":
		if err := churnAction(*engine, *addr, *user, *password, *dbName, *churnRows, *churnCycles, *trial, *timeout, *label, *out); err != nil {
			fmt.Fprintln(os.Stderr, "churn:", err)
			os.Exit(1)
		}
		return
	case "ping":
		if err := pingAction(*engine, *addr, *user, *password, *dbName, *label, *out, *timeout); err != nil {
			fmt.Fprintln(os.Stderr, "ping:", err)
			os.Exit(1)
		}
		return
	case "count":
		if err := countAction(*engine, *addr, *user, *password, *dbName, *table, *out, *timeout); err != nil {
			fmt.Fprintln(os.Stderr, "count:", err)
			os.Exit(1)
		}
		return
	case "run":
		if err := runAction(nil, *engine, *addr, *user, *password, *dbName, *workload,
			*clients, *duration, *warmup, *trial, *cores, *memoryMB, *hotRows,
			*seed, *insertBase, *ycsbRows, *sbtestRows, *bucketSec,
			*label, *out, *timeout); err != nil {
			fmt.Fprintln(os.Stderr, "run:", err)
			os.Exit(1)
		}
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown action %q\n", *action)
		os.Exit(2)
	}
}
