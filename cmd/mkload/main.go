package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

type workloadInfo struct {
	ID          string
	Name        string
	Description string
	NeedsConns  bool
}

var workloads = map[string]workloadInfo{
	"Q1":    {"Q1", "text PK point lookup", "SELECT name, age FROM users WHERE id=N (COM_QUERY text)", true},
	"Q2":    {"Q2", "prepared PK point lookup", "SELECT name, age FROM users WHERE id=? reused prepared statement", true},
	"Q3":    {"Q3", "PK range scan LIMIT 100", "SELECT id,name FROM users WHERE id BETWEEN N AND N+100 LIMIT 100", true},
	"Q4":    {"Q4", "fast COUNT(*) filter", "SELECT COUNT(*) FROM users WHERE score > 0.5 (legacy fast predicate)", true},
	"Q5":    {"Q5", "full-scan aggregate", "SELECT COUNT(*),SUM(score),AVG(score),MIN(score),MAX(score) FROM users", true},
	"Q6":    {"Q6", "GROUP BY/HAVING", "SELECT dept,COUNT(*),AVG(score) FROM users GROUP BY dept HAVING COUNT(*)>100 ORDER BY dept", true},
	"Q7":    {"Q7", "expression projection + PK predicate", "SELECT id, age+1 AS next_age FROM users WHERE id=N (general fallback)", true},
	"Q8":    {"Q8", "ORDER BY score DESC LIMIT 10", "SELECT id,name,score FROM users ORDER BY score DESC LIMIT 10", true},
	"Q9":    {"Q9", "join + aggregate", "SELECT d.name,COUNT(*),AVG(u.score) FROM users u JOIN depts d ON u.dept=d.id GROUP BY d.name ORDER BY d.name", true},
	"Q10":   {"Q10", "window ROW_NUMBER partition", "SELECT id,dept,score,ROW_NUMBER() OVER (PARTITION BY dept ORDER BY score DESC) FROM users LIMIT 100", true},
	"Q11":   {"Q11", "scalar expressions + PK predicate", "SELECT CONCAT(name,':',CAST(age AS CHAR)),JSON_VALUE('{\"k\":7}','$.k') FROM users WHERE id=N", true},
	"Q12":   {"Q12", "trivial metadata/version", "SELECT VERSION()", true},
	"QSHOW": {"QSHOW", "SHOW TABLES metadata", "SHOW TABLES", true},
	"CHURN": {"CHURN", "connection churn", "connect + ping + close per operation", false},
	"W1":    {"W1", "autocommit INSERT", "prepared single-row INSERT INTO load_w", true},
	"W1U":   {"W1U", "point UPDATE", "prepared UPDATE load_w SET val=val+1 WHERE id=?", true},
	"W2":    {"W2", "bulk INSERT 100 rows", "one multi-row INSERT statement of 100 rows", true},
	"W3":    {"W3", "transaction batch COMMIT", "BEGIN; 10 INSERTs; COMMIT", true},
	"W3R":   {"W3R", "transaction batch ROLLBACK", "BEGIN; 10 INSERTs; ROLLBACK", true},
	"W4":    {"W4", "mixed 80% read / 20% write", "80% prepared PK lookup, 20% prepared INSERT", true},
}

type cellResult struct {
	Workload          string   `json:"workload"`
	Name              string   `json:"name"`
	Description       string   `json:"description"`
	Dataset           string   `json:"dataset"`
	Concurrency       int      `json:"concurrency"`
	DurationSec       float64  `json:"duration_sec"`
	WarmupSec         float64  `json:"warmup_sec"`
	Queries           int64    `json:"queries"`
	Errors            int64    `json:"errors"`
	ErrorSamples      []string `json:"error_samples,omitempty"`
	QPS               float64  `json:"qps"`
	MeanMs            float64  `json:"mean_ms"`
	P50Ms             float64  `json:"p50_ms"`
	P95Ms             float64  `json:"p95_ms"`
	P99Ms             float64  `json:"p99_ms"`
	MaxMs             float64  `json:"max_ms"`
	ServerMaxRSSKB    int64    `json:"server_max_rss_kb,omitempty"`
	ServerMaxCPU      float64  `json:"server_max_ps_cpu_percent,omitempty"`
	ServerSampleCount int      `json:"server_samples"`
	Workers           int      `json:"workers"`
	ServerPID         int      `json:"server_pid,omitempty"`
}

type workerResult struct {
	latencies []int64
	errors    int64
	samples   []string
}

type serverSample struct {
	mu      sync.Mutex
	maxRSS  int64
	maxCPU  float64
	samples int
}

func (s *serverSample) add(rss int64, cpu float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rss > s.maxRSS {
		s.maxRSS = rss
	}
	if cpu > s.maxCPU {
		s.maxCPU = cpu
	}
	s.samples++
}

func generateCSV(path string, rows int, seed int64) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := bufio.NewWriterSize(f, 1<<20)
	if _, err := w.WriteString("name,email,age,score,dept,created_at\n"); err != nil {
		return err
	}
	rng := rand.New(rand.NewSource(seed))
	var buf []byte
	for i := 1; i <= rows; i++ {
		age := 18 + rng.Intn(63)
		score := rng.Float64() * 10
		dept := 1 + rng.Intn(100)
		buf = buf[:0]
		buf = append(buf, "user"...)
		buf = strconv.AppendInt(buf, int64(i), 10)
		buf = append(buf, "@example.com,"...)
		buf = append(buf, "user"...)
		buf = strconv.AppendInt(buf, int64(i), 10)
		buf = append(buf, "@example.com,"...)
		buf = strconv.AppendInt(buf, int64(age), 10)
		buf = append(buf, ',')
		buf = strconv.AppendFloat(buf, score, 'f', 4, 64)
		buf = append(buf, ',')
		buf = strconv.AppendInt(buf, int64(dept), 10)
		buf = append(buf, ',')
		buf = strconv.AppendInt(buf, int64(1700000000+i), 10)
		buf = append(buf, '\n')
		if _, err := w.Write(buf); err != nil {
			return err
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	return f.Sync()
}

func makeDSN(addr, user, dbname string, timeout time.Duration) string {
	sec := int(timeout.Seconds())
	if sec < 1 {
		sec = 1
	}
	return fmt.Sprintf("%s@tcp(%s)/%s?timeout=%ds&readTimeout=%ds&writeTimeout=%ds&maxAllowedPacket=0", user, addr, dbname, sec, sec, sec)
}

func setupSchema(ctx context.Context, conn *sql.Conn) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS users (id BIGINT PRIMARY KEY AUTO_INCREMENT, name CHAR(32), email CHAR(64), age INT, score DOUBLE, dept INT, created_at BIGINT)`,
		`CREATE TABLE IF NOT EXISTS depts (id INT PRIMARY KEY, name CHAR(32))`,
		`CREATE TABLE IF NOT EXISTS load_w (id BIGINT PRIMARY KEY AUTO_INCREMENT, val INT, note CHAR(32))`,
	}
	for _, s := range stmts {
		if _, err := conn.ExecContext(ctx, s); err != nil {
			return err
		}
	}
	var b strings.Builder
	b.WriteString("REPLACE INTO depts (id, name) VALUES ")
	for i := 1; i <= 100; i++ {
		if i > 1 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d, 'dept%02d')", i, i)
	}
	if _, err := conn.ExecContext(ctx, b.String()); err != nil {
		return err
	}
	return nil
}

func prepareCell(ctx context.Context, conn *sql.Conn, workloadID string) error {
	if _, err := conn.ExecContext(ctx, `TRUNCATE TABLE load_w`); err != nil {
		return err
	}
	if workloadID == "W1U" {
		var b strings.Builder
		for chunk := 0; chunk < 2000; chunk += 500 {
			b.Reset()
			b.WriteString("INSERT INTO load_w (id, val, note) VALUES ")
			for i := chunk; i < chunk+500; i++ {
				if i > chunk {
					b.WriteByte(',')
				}
				fmt.Fprintf(&b, "(%d, %d, 'seed')", i+1, i+1)
			}
			if _, err := conn.ExecContext(ctx, b.String()); err != nil {
				return err
			}
		}
	}
	return nil
}

func sampleServer(ctx context.Context, pid int, st *serverSample, stop <-chan struct{}) {
	if pid <= 0 {
		return
	}
	ticker := time.NewTicker(300 * time.Millisecond)
	defer ticker.Stop()
	sample := func() {
		cctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		defer cancel()
		out, err := exec.CommandContext(cctx, "ps", "-o", "rss=,%cpu=", "-p", strconv.Itoa(pid)).Output()
		if err != nil {
			return
		}
		fields := strings.Fields(string(out))
		if len(fields) < 2 {
			return
		}
		rss, _ := strconv.ParseInt(fields[0], 10, 64)
		cpu, _ := strconv.ParseFloat(fields[1], 64)
		st.add(rss, cpu)
	}
	sample()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			sample()
		}
	}
}

func workerPrepare(ctx context.Context, conn *sql.Conn, workloadID string) (*sql.Stmt, error) {
	switch workloadID {
	case "Q2":
		return conn.PrepareContext(ctx, `SELECT name, age FROM users WHERE id = ?`)
	case "W1":
		return conn.PrepareContext(ctx, `INSERT INTO load_w (val, note) VALUES (?, ?)`)
	case "W1U":
		return conn.PrepareContext(ctx, `UPDATE load_w SET val = val + 1 WHERE id = ?`)
	case "W2":
		var b strings.Builder
		b.WriteString("INSERT INTO load_w (val, note) VALUES ")
		for i := 0; i < 100; i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString("(?, ?)")
		}
		return conn.PrepareContext(ctx, b.String())
	case "W4":
		return conn.PrepareContext(ctx, `SELECT name, age FROM users WHERE id = ?`)
	}
	return nil, nil
}

func runWorker(ctx context.Context, workerID int, workloadID string, dsn string, rows int, timeout time.Duration, start <-chan struct{}, ready chan<- error, dur time.Duration, res *workerResult) {
	if workloadID == "CHURN" {
		ready <- nil
		<-start
		deadline := time.Now().Add(dur)
		for {
			if !time.Now().Before(deadline) || ctx.Err() != nil {
				return
			}
			t0 := time.Now()
			db, err := sql.Open("mysql", dsn)
			if err == nil {
				db.SetMaxOpenConns(1)
				pctx, cancel := context.WithTimeout(ctx, timeout)
				err = db.PingContext(pctx)
				cancel()
				_ = db.Close()
			}
			elapsed := time.Since(t0).Nanoseconds()
			if err != nil {
				res.errors++
				if len(res.samples) < 5 {
					res.samples = append(res.samples, err.Error())
				}
			} else {
				res.latencies = append(res.latencies, elapsed)
			}
		}
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		ready <- fmt.Errorf("open: %w", err)
		return
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		ready <- fmt.Errorf("conn: %w", err)
		_ = db.Close()
		return
	}
	if err := conn.PingContext(ctx); err != nil {
		ready <- fmt.Errorf("ping: %w", err)
		_ = conn.Close()
		_ = db.Close()
		return
	}
	stmt, err := workerPrepare(ctx, conn, workloadID)
	if err != nil {
		ready <- fmt.Errorf("prepare: %w", err)
		_ = conn.Close()
		_ = db.Close()
		return
	}
	defer func() {
		if stmt != nil {
			_ = stmt.Close()
		}
		_ = conn.Close()
		_ = db.Close()
	}()
	ready <- nil
	<-start
	deadline := time.Now().Add(dur)
	rng := rand.New(rand.NewSource(int64(1000 + workerID)))
	opIndex := 0
	for {
		if !time.Now().Before(deadline) || ctx.Err() != nil {
			return
		}
		opIndex++
		t0 := time.Now()
		err := runOperation(ctx, conn, stmt, workloadID, rows, rng, workerID, opIndex, timeout)
		lat := time.Since(t0).Nanoseconds()
		if err != nil {
			res.errors++
			if len(res.samples) < 5 {
				res.samples = append(res.samples, err.Error())
			}
		} else {
			res.latencies = append(res.latencies, lat)
		}
	}
}

func ctxTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, timeout)
}

func runOperation(ctx context.Context, conn *sql.Conn, stmt *sql.Stmt, workloadID string, rows int, rng *rand.Rand, workerID, opIndex int, timeout time.Duration) error {
	switch workloadID {
	case "Q1":
		id := 1 + rng.Intn(rows)
		sqlStr := fmt.Sprintf("SELECT name, age FROM users WHERE id = %d", id)
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		var name string
		var age int64
		return conn.QueryRowContext(c, sqlStr).Scan(&name, &age)
	case "Q2":
		id := 1 + rng.Intn(rows)
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		var name string
		var age int64
		return stmt.QueryRowContext(c, id).Scan(&name, &age)
	case "Q3":
		id := 1 + rng.Intn(rows-101)
		sqlStr := fmt.Sprintf("SELECT id, name FROM users WHERE id BETWEEN %d AND %d LIMIT 100", id, id+100)
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		rs, err := conn.QueryContext(c, sqlStr)
		if err != nil {
			return err
		}
		defer rs.Close()
		var got int
		for rs.Next() {
			var idv int64
			var name string
			if err := rs.Scan(&idv, &name); err != nil {
				return err
			}
			got++
		}
		return rs.Err()
	case "Q4":
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		var n int64
		return conn.QueryRowContext(c, `SELECT COUNT(*) FROM users WHERE score > 0.5`).Scan(&n)
	case "Q5":
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		var count int64
		var sum, avg, minv, maxv sql.NullFloat64
		return conn.QueryRowContext(c, `SELECT COUNT(*), SUM(score), AVG(score), MIN(score), MAX(score) FROM users`).Scan(&count, &sum, &avg, &minv, &maxv)
	case "Q6":
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		rs, err := conn.QueryContext(c, `SELECT dept, COUNT(*), AVG(score) FROM users GROUP BY dept HAVING COUNT(*) > 100 ORDER BY dept`)
		if err != nil {
			return err
		}
		defer rs.Close()
		for rs.Next() {
			var dept, cnt int64
			var avg float64
			if err := rs.Scan(&dept, &cnt, &avg); err != nil {
				return err
			}
		}
		return rs.Err()
	case "Q7":
		id := 1 + rng.Intn(rows)
		sqlStr := fmt.Sprintf("SELECT id, age + 1 AS next_age FROM users WHERE id = %d", id)
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		var idv, next int64
		return conn.QueryRowContext(c, sqlStr).Scan(&idv, &next)
	case "Q8":
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		rs, err := conn.QueryContext(c, `SELECT id, name, score FROM users ORDER BY score DESC LIMIT 10`)
		if err != nil {
			return err
		}
		defer rs.Close()
		for rs.Next() {
			var id int64
			var name string
			var score float64
			if err := rs.Scan(&id, &name, &score); err != nil {
				return err
			}
		}
		return rs.Err()
	case "Q9":
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		rs, err := conn.QueryContext(c, `SELECT d.name, COUNT(*), AVG(u.score) FROM users u JOIN depts d ON u.dept = d.id GROUP BY d.name ORDER BY d.name`)
		if err != nil {
			return err
		}
		defer rs.Close()
		for rs.Next() {
			var name string
			var cnt int64
			var avg float64
			if err := rs.Scan(&name, &cnt, &avg); err != nil {
				return err
			}
		}
		return rs.Err()
	case "Q10":
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		rs, err := conn.QueryContext(c, `SELECT id, dept, score, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY score DESC) AS rn FROM users LIMIT 100`)
		if err != nil {
			return err
		}
		defer rs.Close()
		for rs.Next() {
			var id, dept, rn int64
			var score float64
			if err := rs.Scan(&id, &dept, &score, &rn); err != nil {
				return err
			}
		}
		return rs.Err()
	case "Q11":
		id := 1 + rng.Intn(rows)
		sqlStr := fmt.Sprintf(`SELECT CONCAT(name, ':', CAST(age AS CHAR)), JSON_VALUE('{"k":7}', '$.k') FROM users WHERE id = %d`, id)
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		var s string
		var jv int64
		return conn.QueryRowContext(c, sqlStr).Scan(&s, &jv)
	case "Q12":
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		var v string
		return conn.QueryRowContext(c, `SELECT VERSION()`).Scan(&v)
	case "QSHOW":
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		rs, err := conn.QueryContext(c, `SHOW TABLES`)
		if err != nil {
			return err
		}
		defer rs.Close()
		for rs.Next() {
			var s string
			if err := rs.Scan(&s); err != nil {
				return err
			}
		}
		return rs.Err()
	case "W1":
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		_, err := stmt.ExecContext(c, opIndex%1000, fmt.Sprintf("n%d", workerID*100000+opIndex))
		return err
	case "W1U":
		id := 1 + rng.Intn(2000)
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		_, err := stmt.ExecContext(c, id)
		return err
	case "W2":
		args := make([]any, 0, 200)
		for i := 0; i < 100; i++ {
			args = append(args, opIndex*100+i, fmt.Sprintf("b%d", (workerID*100+i)%1000000))
		}
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		_, err := stmt.ExecContext(c, args...)
		return err
	case "W3", "W3R":
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		tx, err := conn.BeginTx(c, nil)
		if err != nil {
			return err
		}
		s, err := tx.PrepareContext(c, `INSERT INTO load_w (val, note) VALUES (?, ?)`)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
		for i := 0; i < 10; i++ {
			if _, err := s.ExecContext(c, opIndex*10+i, fmt.Sprintf("t%d", i)); err != nil {
				_ = s.Close()
				_ = tx.Rollback()
				return err
			}
		}
		_ = s.Close()
		if workloadID == "W3R" {
			return tx.Rollback()
		}
		return tx.Commit()
	case "W4":
		if rng.Intn(10) < 2 {
			c, cancel := ctxTimeout(ctx, timeout)
			defer cancel()
			_, err := conn.ExecContext(c, `INSERT INTO load_w (val, note) VALUES (?, ?)`, opIndex%1000, fmt.Sprintf("m%d", opIndex%100000))
			return err
		}
		id := 1 + rng.Intn(rows)
		c, cancel := ctxTimeout(ctx, timeout)
		defer cancel()
		var name string
		var age int64
		return stmt.QueryRowContext(c, id).Scan(&name, &age)
	}
	return fmt.Errorf("unknown workload %s", workloadID)
}

func runCell(ctx context.Context, workloadID, dataset, addr, user, dbname string, concurrency int, warmup, duration, timeout time.Duration, rows int, serverPID int) (cellResult, error) {
	info := workloads[workloadID]
	dsn := makeDSN(addr, user, dbname, timeout)
	// Prepare schema/table state using a dedicated setup connection.
	sdb, err := sql.Open("mysql", dsn)
	if err != nil {
		return cellResult{}, err
	}
	sdb.SetMaxOpenConns(1)
	sconn, err := sdb.Conn(ctx)
	if err != nil {
		_ = sdb.Close()
		return cellResult{}, err
	}
	if err := setupSchema(ctx, sconn); err != nil {
		_ = sconn.Close()
		_ = sdb.Close()
		return cellResult{}, fmt.Errorf("setup schema: %w", err)
	}
	_ = sconn.Close()
	_ = sdb.Close()

	prepareSetupConn := func() error {
		d, err := sql.Open("mysql", dsn)
		if err != nil {
			return err
		}
		d.SetMaxOpenConns(1)
		c, err := d.Conn(ctx)
		if err != nil {
			_ = d.Close()
			return err
		}
		err = prepareCell(ctx, c, workloadID)
		_ = c.Close()
		_ = d.Close()
		return err
	}
	runWorkers := func(dur time.Duration) ([]workerResult, time.Duration, error) {
		workers := make([]workerResult, concurrency)
		ready := make(chan error, concurrency)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < concurrency; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				wctx, cancel := context.WithCancel(ctx)
				defer cancel()
				runWorker(wctx, id, workloadID, dsn, rows, timeout, start, ready, dur, &workers[id])
			}(i)
		}
		var firstErr error
		for i := 0; i < concurrency; i++ {
			if err := <-ready; err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if firstErr != nil {
			close(start)
			wg.Wait()
			return workers, 0, firstErr
		}
		startTime := time.Now()
		close(start)
		wg.Wait()
		return workers, time.Since(startTime), nil
	}
	var samples serverSample
	stopSample := make(chan struct{})
	sctx, cancelSample := context.WithCancel(ctx)
	if serverPID > 0 {
		go sampleServer(sctx, serverPID, &samples, stopSample)
	}
	defer func() {
		close(stopSample)
		cancelSample()
	}()

	// Only write workloads need load_w reset/seeding around cells. Read-only
	// cells must not mutate unrelated tables between warmup and measurement
	// (doing so would invalidate server-side query caches for no reason).
	needsSetupReset := strings.HasPrefix(workloadID, "W")
	if warmup > 0 {
		if needsSetupReset {
			if err := prepareSetupConn(); err != nil {
				return cellResult{}, err
			}
		}
		if _, _, err := runWorkers(warmup); err != nil {
			return cellResult{}, err
		}
	}
	if needsSetupReset {
		if err := prepareSetupConn(); err != nil {
			return cellResult{}, err
		}
	}
	workerRes, elapsed, err := runWorkers(duration)
	if err != nil {
		return cellResult{}, err
	}
	// Wait a moment for the last server sample.
	time.Sleep(350 * time.Millisecond)

	var lat []int64
	var errCount int64
	var errSamples []string
	for _, w := range workerRes {
		lat = append(lat, w.latencies...)
		errCount += w.errors
		for _, s := range w.samples {
			if len(errSamples) < 8 {
				errSamples = append(errSamples, s)
			}
		}
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	res := cellResult{
		Workload:          workloadID,
		Name:              info.Name,
		Description:       info.Description,
		Dataset:           dataset,
		Concurrency:       concurrency,
		DurationSec:       elapsed.Seconds(),
		WarmupSec:         warmup.Seconds(),
		Queries:           int64(len(lat) + int(errCount)),
		Errors:            errCount,
		ErrorSamples:      errSamples,
		Workers:           concurrency,
		ServerPID:         serverPID,
		ServerSampleCount: samples.samples,
	}
	if elapsed.Seconds() > 0 {
		res.QPS = float64(res.Queries) / elapsed.Seconds()
	}
	if len(lat) > 0 {
		pct := func(p float64) float64 {
			idx := int(float64(len(lat)-1) * p)
			return float64(lat[idx]) / 1e6
		}
		var sum int64
		for _, v := range lat {
			sum += v
		}
		res.MeanMs = float64(sum) / float64(len(lat)) / 1e6
		res.P50Ms = pct(0.50)
		res.P95Ms = pct(0.95)
		res.P99Ms = pct(0.99)
		res.MaxMs = float64(lat[len(lat)-1]) / 1e6
	}
	samples.mu.Lock()
	res.ServerMaxRSSKB = samples.maxRSS
	res.ServerMaxCPU = samples.maxCPU
	res.ServerSampleCount = samples.samples
	samples.mu.Unlock()
	return res, nil
}

func formatTableLine(r cellResult) string {
	return fmt.Sprintf("%-5s c=%-3d qps=%-9.1f p50=%-8.2fms p95=%-8.2fms p99=%-8.2fms err=%-4d n=%-7d dur=%.2fs rss=%dKB cpu=%.0f%%",
		r.Workload, r.Concurrency, r.QPS, r.P50Ms, r.P95Ms, r.P99Ms, r.Errors, r.Queries, r.DurationSec, r.ServerMaxRSSKB, r.ServerMaxCPU)
}

func parseCommaList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func parseConcurrency(s string) ([]int, error) {
	var out []int
	for _, p := range parseCommaList(s) {
		n, err := strconv.Atoi(p)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("invalid concurrency %q", p)
		}
		out = append(out, n)
	}
	return out, nil
}

func main() {
	var (
		genCSV        string
		genRows       int
		genSeed       int64
		addr          string
		dbname        string
		user          string
		workloadsCSV  string
		concurrencyCS string
		warmup        time.Duration
		duration      time.Duration
		timeout       time.Duration
		rows          int
		outPath       string
		dataset       string
		serverPID     int
	)
	flag.StringVar(&genCSV, "gen-csv", "", "generate deterministic users CSV at this path and exit")
	flag.IntVar(&genRows, "gen-rows", 1000000, "rows for -gen-csv")
	flag.Int64Var(&genSeed, "gen-seed", 42, "seed for -gen-csv")
	flag.StringVar(&addr, "addr", "127.0.0.1:3307", "mkddb wire server address")
	flag.StringVar(&dbname, "db", "mkddb", "database name")
	flag.StringVar(&user, "user", "root", "username")
	flag.StringVar(&workloadsCSV, "workloads", "Q1,Q2,Q3,Q4,Q12", "comma-separated workload IDs")
	flag.StringVar(&concurrencyCS, "concurrency", "1,4,8,16,32", "comma-separated concurrency levels")
	flag.DurationVar(&warmup, "warmup", 1*time.Second, "warmup duration per cell")
	flag.DurationVar(&duration, "duration", 5*time.Second, "measurement duration per cell")
	flag.DurationVar(&timeout, "timeout", 30*time.Second, "per-query timeout")
	flag.IntVar(&rows, "rows", 1000000, "user row count for random ids")
	flag.StringVar(&outPath, "out", "", "write results JSON to this path")
	flag.StringVar(&dataset, "dataset", "1m", "dataset label in results")
	flag.IntVar(&serverPID, "server-pid", 0, "optional mkddb server PID for RSS/CPU sampling")
	flag.Parse()

	if genCSV != "" {
		if err := generateCSV(genCSV, genRows, genSeed); err != nil {
			fmt.Fprintln(os.Stderr, "mkload:", err)
			os.Exit(1)
		}
		fmt.Printf("wrote %d rows to %s\n", genRows, genCSV)
		return
	}
	wlIDs := parseCommaList(workloadsCSV)
	for _, id := range wlIDs {
		if _, ok := workloads[id]; !ok {
			fmt.Fprintln(os.Stderr, "mkload: unknown workload", id)
			os.Exit(2)
		}
	}
	conc, err := parseConcurrency(concurrencyCS)
	if err != nil {
		fmt.Fprintln(os.Stderr, "mkload:", err)
		os.Exit(2)
	}
	ctx := context.Background()
	results := make([]cellResult, 0)
	for _, wid := range wlIDs {
		info := workloads[wid]
		// Connection churn and write workloads use smaller concurrency lists supplied by caller.
		for _, c := range conc {
			fmt.Printf("running %-5s (%s) dataset=%s concurrency=%d warmup=%s duration=%s ...\n", wid, info.Name, dataset, c, warmup, duration)
			res, err := runCell(ctx, wid, dataset, addr, user, dbname, c, warmup, duration, timeout, rows, serverPID)
			if err != nil {
				fmt.Fprintf(os.Stderr, "mkload: %s c=%d: %v\n", wid, c, err)
				continue
			}
			results = append(results, res)
			fmt.Println(formatTableLine(res))
		}
	}
	if outPath != "" {
		b, err := json.MarshalIndent(results, "", "  ")
		if err != nil {
			fmt.Fprintln(os.Stderr, "mkload: marshal:", err)
			os.Exit(1)
		}
		if err := os.WriteFile(outPath, append(b, '\n'), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "mkload: write:", err)
			os.Exit(1)
		}
		fmt.Println("results JSON:", outPath)
	}
}
