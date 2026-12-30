package main

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

const mysqlCreateTable = `CREATE TABLE users (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  name CHAR(32) NOT NULL,
  email CHAR(64) NOT NULL,
  age INT NOT NULL,
  score DOUBLE NOT NULL,
  created_at BIGINT NOT NULL
) ENGINE=InnoDB`

// Baseline is a running MySQL-family server used for head-to-head comparison.
type Baseline interface {
	Label() string
	Version() string
	BulkLoadCSV(csvPath string) (time.Duration, error)
	PointLookups(ids []int64) (LatencyStats, error)
	ScanCount() (time.Duration, int64, error)
	DatadirBytes() (int64, error)
	Close() error
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func runQuiet(dir string, name string, args ...string) ([]byte, error) {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	return cmd.CombinedOutput()
}

func startBaseline(root string, log io.Writer) (Baseline, error) {
	// Prefer Docker MySQL 8.4 if daemon is reachable.
	if out, err := runQuiet(root, "docker", "info", "--format", "{{.ServerVersion}}"); err == nil {
		fmt.Fprintf(log, "mkbench: docker available (%s), starting MySQL 8.4 baseline\n", strings.TrimSpace(string(out)))
		b, err := startDockerMySQL(root, log)
		if err == nil {
			return b, nil
		}
		fmt.Fprintf(log, "mkbench: docker MySQL baseline failed: %v; falling back to local MariaDB\n", err)
	}
	return startLocalMariaDB(root, log)
}

type dockerMySQL struct {
	name    string
	port    int
	db      *sql.DB
	label   string
	version string
}

func startDockerMySQL(root string, log io.Writer) (*dockerMySQL, error) {
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	name := fmt.Sprintf("mkbench-mysql-%d-%d", os.Getpid(), time.Now().UnixNano())
	args := []string{"run", "-d", "--name", name,
		"-e", "MYSQL_ROOT_PASSWORD=mkbench",
		"-e", "MYSQL_DATABASE=mkbench",
		"-p", fmt.Sprintf("127.0.0.1:%d:3306", port),
		"mysql:8.4"}
	out, err := runQuiet(root, "docker", args...)
	if err != nil {
		return nil, fmt.Errorf("docker run: %v: %s", err, strings.TrimSpace(string(out)))
	}
	b := &dockerMySQL{name: name, port: port, label: "Docker mysql:8.4 (MySQL 8.4, InnoDB defaults)"}
	cleanupOnErr := func() { _ = exec.Command("docker", "rm", "-f", name).Run() }

	// Poll the Go driver until MySQL finishes initialization and accepts a
	// connection to the created database. (mysqladmin ping can succeed during
	// the entrypoint's temporary init server before it restarts.)
	dsn := fmt.Sprintf("root:mkbench@tcp(127.0.0.1:%d)/mkbench?parseTime=false&tls=preferred", port)
	var db *sql.DB
	var version string
	deadline := time.Now().Add(150 * time.Second)
	for time.Now().Before(deadline) {
		cand, err := sql.Open("mysql", dsn)
		if err == nil {
			cand.SetMaxOpenConns(1)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err = cand.PingContext(ctx)
			if err == nil {
				err = cand.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version)
			}
			cancel()
			if err == nil {
				db = cand
				break
			}
			cand.Close()
		}
		time.Sleep(1 * time.Second)
	}
	if db == nil {
		cleanupOnErr()
		return nil, fmt.Errorf("MySQL container did not become ready in 150s")
	}
	b.db = db
	b.version = version
	if _, err := db.ExecContext(context.Background(), mysqlCreateTable); err != nil {
		db.Close()
		cleanupOnErr()
		return nil, fmt.Errorf("create MySQL table: %w", err)
	}
	return b, nil
}

func (b *dockerMySQL) Label() string   { return b.label }
func (b *dockerMySQL) Version() string { return b.version }

func (b *dockerMySQL) BulkLoadCSV(csvPath string) (time.Duration, error) {
	containerPath := "/var/lib/mysql-files/users.csv"
	if out, err := exec.Command("docker", "cp", csvPath, b.name+":"+containerPath).CombinedOutput(); err != nil {
		return 0, fmt.Errorf("docker cp csv: %v: %s", err, out)
	}
	if out, err := exec.Command("docker", "exec", b.name, "chmod", "644", containerPath).CombinedOutput(); err != nil {
		return 0, fmt.Errorf("chmod csv in container: %v: %s", err, out)
	}
	loadSQL := `SET unique_checks=0; SET foreign_key_checks=0; SET @@autocommit=0; LOAD DATA INFILE '` + containerPath + `' INTO TABLE users CHARACTER SET utf8mb4 FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' LINES TERMINATED BY '\n' IGNORE 1 LINES (name,email,age,score,created_at); COMMIT; SET @@autocommit=1;`
	start := time.Now()
	out, err := exec.Command("docker", "exec", b.name, "mysql", "-uroot", "-pmkbench", "-D", "mkbench", "-e", loadSQL).CombinedOutput()
	elapsed := time.Since(start)
	if err != nil {
		return elapsed, fmt.Errorf("LOAD DATA: %v: %s", err, strings.TrimSpace(string(out)))
	}
	return elapsed, nil
}

func (b *dockerMySQL) PointLookups(ids []int64) (LatencyStats, error) {
	ctx := context.Background()
	stmt, err := b.db.PrepareContext(ctx, `SELECT name, age FROM users WHERE id = ?`)
	if err != nil {
		return LatencyStats{}, err
	}
	defer stmt.Close()
	// Warmup (not measured).
	for i := 0; i < 1000 && i < len(ids); i++ {
		var name string
		var age int64
		if err := stmt.QueryRowContext(ctx, ids[i]).Scan(&name, &age); err != nil {
			return LatencyStats{}, fmt.Errorf("mysql warmup lookup: %w", err)
		}
	}
	durs := make([]time.Duration, 0, len(ids))
	for _, id := range ids {
		start := time.Now()
		var name string
		var age int64
		if err := stmt.QueryRowContext(ctx, id).Scan(&name, &age); err != nil {
			return LatencyStats{}, fmt.Errorf("mysql point lookup id=%d: %w", id, err)
		}
		durs = append(durs, time.Since(start))
	}
	return summarize(durs), nil
}

func (b *dockerMySQL) ScanCount() (time.Duration, int64, error) {
	ctx := context.Background()
	// Warmup.
	var warm int64
	if err := b.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM users WHERE score > 0.5`).Scan(&warm); err != nil {
		return 0, 0, err
	}
	var best time.Duration
	var count int64
	for i := 0; i < 3; i++ {
		start := time.Now()
		if err := b.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM users WHERE score > 0.5`).Scan(&count); err != nil {
			return 0, 0, err
		}
		d := time.Since(start)
		if i == 0 || d < best {
			best = d
		}
	}
	return best, count, nil
}

func (b *dockerMySQL) DatadirBytes() (int64, error) {
	out, err := exec.Command("docker", "exec", b.name, "du", "-sb", "/var/lib/mysql").CombinedOutput()
	if err != nil {
		return 0, fmt.Errorf("du in container: %v: %s", err, strings.TrimSpace(string(out)))
	}
	fields := strings.Fields(string(out))
	if len(fields) == 0 {
		return 0, fmt.Errorf("unexpected du output %q", string(out))
	}
	n, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse du bytes %q: %w", fields[0], err)
	}
	return n, nil
}

func (b *dockerMySQL) Close() error {
	if b.db != nil {
		_ = b.db.Close()
	}
	if b.name != "" {
		_ = exec.Command("docker", "rm", "-f", b.name).Run()
	}
	return nil
}

// ---- Local MariaDB fallback ----

type localMariaDB struct {
	port    int
	dir     string
	cmd     *exec.Cmd
	db      *sql.DB
	label   string
	version string
}

func findMariaDBBin(names ...string) string {
	for _, n := range names {
		if p, err := exec.LookPath(n); err == nil {
			return p
		}
		const base = "/usr/local/opt/mariadb/bin/"
		for _, candidate := range []string{base + n, base + "mariadbd"} {
			if _, err := os.Stat(candidate); err == nil {
				if candidate == base+"mariadbd" && n != "mysqld" && n != "mariadbd" {
					continue
				}
				return candidate
			}
		}
	}
	return ""
}

func startLocalMariaDB(root string, log io.Writer) (*localMariaDB, error) {
	installDB := findMariaDBBin("mariadb-install-db", "mysql_install_db")
	server := findMariaDBBin("mariadbd", "mysqld")
	if installDB == "" || server == "" {
		return nil, fmt.Errorf("no local MariaDB/MySQL server binaries found")
	}
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(root, ".world", "bench", "mariadb-data")
	if err := os.RemoveAll(dir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	out, err := runQuiet(root, installDB, "--datadir="+dir, "--auth-root-authentication-method=normal", "--skip-test-db")
	if err != nil {
		return nil, fmt.Errorf("mariadb-install-db: %v: %s", err, strings.TrimSpace(string(out)))
	}
	socket := filepath.Join(dir, "mysql.sock")
	pidFile := filepath.Join(dir, "mysql.pid")
	logErr := filepath.Join(root, ".world", "bench", "mariadb.log")
	args := []string{
		"--datadir=" + dir,
		fmt.Sprintf("--port=%d", port),
		"--bind-address=127.0.0.1",
		"--socket=" + socket,
		"--pid-file=" + pidFile,
		"--log-error=" + logErr,
		"--skip-networking=0",
	}
	cmd := exec.Command(server, args...)
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start mariadbd: %w", err)
	}
	b := &localMariaDB{port: port, dir: dir, cmd: cmd, label: "Local MariaDB 11.7.2 (MySQL-compatible, InnoDB defaults)"}
	cleanupOnErr := func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	}
	ready := false
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 500*time.Millisecond)
		if err == nil {
			_ = c.Close()
			ready = true
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if !ready {
		cleanupOnErr()
		return nil, fmt.Errorf("local MariaDB did not become ready")
	}
	dsn := fmt.Sprintf("root@tcp(127.0.0.1:%d)/", port)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		cleanupOnErr()
		return nil, err
	}
	db.SetMaxOpenConns(1)
	ctx := context.Background()
	var ver string
	if err := db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&ver); err != nil {
		db.Close()
		cleanupOnErr()
		return nil, fmt.Errorf("ping local MariaDB: %w", err)
	}
	if _, err := db.ExecContext(ctx, "CREATE DATABASE mkbench"); err != nil {
		db.Close()
		cleanupOnErr()
		return nil, err
	}
	if _, err := db.ExecContext(ctx, "USE mkbench"); err != nil {
		db.Close()
		cleanupOnErr()
		return nil, err
	}
	// Reopen with database selected.
	db.Close()
	db, err = sql.Open("mysql", fmt.Sprintf("root@tcp(127.0.0.1:%d)/mkbench", port))
	if err != nil {
		cleanupOnErr()
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, mysqlCreateTable); err != nil {
		db.Close()
		cleanupOnErr()
		return nil, err
	}
	b.db = db
	b.version = ver
	return b, nil
}

func (b *localMariaDB) Label() string   { return b.label }
func (b *localMariaDB) Version() string { return b.version }

func (b *localMariaDB) BulkLoadCSV(csvPath string) (time.Duration, error) {
	client := findMariaDBBin("mysql", "mariadb")
	if client == "" {
		return 0, fmt.Errorf("mysql client not found for local baseline")
	}
	abs, err := filepath.Abs(csvPath)
	if err != nil {
		return 0, err
	}
	loadSQL := `SET unique_checks=0; SET foreign_key_checks=0; SET @@autocommit=0; LOAD DATA LOCAL INFILE '` + strings.ReplaceAll(abs, "'", "''") + `' INTO TABLE users CHARACTER SET utf8mb4 FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' LINES TERMINATED BY '\n' IGNORE 1 LINES (name,email,age,score,created_at); COMMIT; SET @@autocommit=1;`
	args := []string{"--protocol=tcp", "-h127.0.0.1", fmt.Sprintf("-P%d", b.port), "-uroot", "--local-infile=1", "mkbench", "-e", loadSQL}
	start := time.Now()
	out, err := exec.Command(client, args...).CombinedOutput()
	elapsed := time.Since(start)
	if err != nil {
		return elapsed, fmt.Errorf("LOAD DATA LOCAL INFILE: %v: %s", err, strings.TrimSpace(string(out)))
	}
	return elapsed, nil
}

func (b *localMariaDB) PointLookups(ids []int64) (LatencyStats, error) {
	ctx := context.Background()
	stmt, err := b.db.PrepareContext(ctx, `SELECT name, age FROM users WHERE id = ?`)
	if err != nil {
		return LatencyStats{}, err
	}
	defer stmt.Close()
	for i := 0; i < 1000 && i < len(ids); i++ {
		var name string
		var age int64
		if err := stmt.QueryRowContext(ctx, ids[i]).Scan(&name, &age); err != nil {
			return LatencyStats{}, err
		}
	}
	durs := make([]time.Duration, 0, len(ids))
	for _, id := range ids {
		start := time.Now()
		var name string
		var age int64
		if err := stmt.QueryRowContext(ctx, id).Scan(&name, &age); err != nil {
			return LatencyStats{}, err
		}
		durs = append(durs, time.Since(start))
	}
	return summarize(durs), nil
}

func (b *localMariaDB) ScanCount() (time.Duration, int64, error) {
	ctx := context.Background()
	var warm int64
	if err := b.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM users WHERE score > 0.5`).Scan(&warm); err != nil {
		return 0, 0, err
	}
	var best time.Duration
	var count int64
	for i := 0; i < 3; i++ {
		start := time.Now()
		if err := b.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM users WHERE score > 0.5`).Scan(&count); err != nil {
			return 0, 0, err
		}
		d := time.Since(start)
		if i == 0 || d < best {
			best = d
		}
	}
	return best, count, nil
}

func (b *localMariaDB) DatadirBytes() (int64, error) {
	var total int64
	err := filepath.WalkDir(b.dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	return total, err
}

func (b *localMariaDB) Close() error {
	if b.db != nil {
		_ = b.db.Close()
	}
	if b.cmd != nil && b.cmd.Process != nil {
		_ = b.cmd.Process.Kill()
		_, _ = b.cmd.Process.Wait()
	}
	_ = os.RemoveAll(b.dir)
	return nil
}

var _ = bytes.Equal
