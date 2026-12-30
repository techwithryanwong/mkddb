package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"world.local/playground/internal/mkddb"
	"world.local/playground/internal/mkddb/mysqlwire"
)

type certCase struct {
	Name       string `json:"name"`
	Status     string `json:"status"` // passed | failed | skipped
	Detail     string `json:"detail,omitempty"`
	Error      string `json:"error,omitempty"`
	DurationMS int64  `json:"duration_ms"`
}

type certReport struct {
	StartedAt string     `json:"started_at"`
	MySQLAddr string     `json:"mysql_addr"`
	MySQLInfo string     `json:"mysql_info,omitempty"`
	Cases     []certCase `json:"cases"`
	Passed    bool       `json:"passed"`
}

type certConfig struct {
	MySQLAddr     string
	MySQLUser     string
	MySQLPassword string
	MySQLReplHost string
	Timeout       time.Duration
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	addr := flag.String("mysql-addr", envOr("MKDD_EXTERNAL_MYSQL_ADDR", "127.0.0.1:33062"), "external MySQL server address host:port")
	user := flag.String("mysql-user", envOr("MKDD_EXTERNAL_MYSQL_USER", "root"), "external MySQL user")
	password := flag.String("mysql-password", envOr("MKDD_EXTERNAL_MYSQL_PASSWORD", "mkddb"), "external MySQL password")
	replHost := flag.String("mysql-repl-host", envOr("MKDD_EXTERNAL_MYSQL_REPL_HOST", "host.docker.internal"), "address the external MySQL server uses to reach this process's mkddb wire server")
	timeout := flag.Duration("timeout", 30*time.Second, "per-scenario timeout")
	outPath := flag.String("out", "", "write JSON report to this path")
	flag.Parse()

	cfg := certConfig{MySQLAddr: *addr, MySQLUser: *user, MySQLPassword: *password, MySQLReplHost: *replHost, Timeout: *timeout}
	rep := runCertification(cfg)
	data, _ := json.MarshalIndent(rep, "", "  ")
	data = append(data, '\n')
	if *outPath != "" {
		if err := os.WriteFile(*outPath, data, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write report: %v\n", err)
			os.Exit(2)
		}
	}
	fmt.Print(string(data))
	if !rep.Passed {
		os.Exit(1)
	}
}

func runCertification(cfg certConfig) certReport {
	rep := certReport{StartedAt: time.Now().UTC().Format(time.RFC3339), MySQLAddr: cfg.MySQLAddr}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	dsn := fmt.Sprintf("%s:%s@tcp(%s)/?timeout=5s&readTimeout=10s&writeTimeout=10s&multiStatements=false", cfg.MySQLUser, cfg.MySQLPassword, cfg.MySQLAddr)
	admin, err := sql.Open("mysql", dsn)
	if err != nil {
		rep.Cases = append(rep.Cases, certCase{Name: "connect-external-mysql", Status: "failed", Error: err.Error()})
		rep.Passed = false
		return rep
	}
	defer admin.Close()
	if err := admin.PingContext(context.Background()); err != nil {
		rep.Cases = append(rep.Cases, certCase{Name: "connect-external-mysql", Status: "failed", Error: err.Error()})
		rep.Passed = false
		return rep
	}
	var version, gtidMode, serverID string
	_ = admin.QueryRow("SELECT VERSION(), @@gtid_mode, @@server_id").Scan(&version, &gtidMode, &serverID)
	rep.MySQLInfo = fmt.Sprintf("version=%s gtid_mode=%s server_id=%s", version, gtidMode, serverID)

	rep.Cases = append(rep.Cases, runCase("mysql-replica-of-mkddb", func() (string, error) {
		return certMySQLReplicaOfMkddb(cfg, admin, gtidMode)
	}))
	rep.Cases = append(rep.Cases, runCase("mkddb-replica-of-mysql", func() (string, error) {
		return certMkddbReplicaOfMySQL(cfg, admin)
	}))
	rep.Cases = append(rep.Cases, runCase("mkddb-network-group-metadata-failover", func() (string, error) {
		return certNetworkGroupMetadataFailover(cfg.Timeout)
	}))
	rep.Cases = append(rep.Cases, runCase("local-router-fencing-model", func() (string, error) {
		return certLocalRouterFencingModel(cfg.Timeout)
	}))
	if routerAddr := os.Getenv("MKDD_EXTERNAL_MYSQL_ROUTER_ADDR"); routerAddr != "" {
		rep.Cases = append(rep.Cases, runCase("external-innodb-router-fencing", func() (string, error) {
			return certExternalRouterFencing(routerAddr, cfg)
		}))
	}
	rep.Passed = true
	for _, c := range rep.Cases {
		if c.Status == "failed" {
			rep.Passed = false
		}
	}
	return rep
}

func runCase(name string, fn func() (string, error)) (res certCase) {
	res.Name = name
	start := time.Now()
	defer func() { res.DurationMS = time.Since(start).Milliseconds() }()
	detail, err := fn()
	if err != nil {
		res.Status = "failed"
		res.Error = err.Error()
		return res
	}
	if strings.HasPrefix(detail, "SKIP:") {
		res.Status = "skipped"
		res.Detail = detail
		return res
	}
	res.Status = "passed"
	res.Detail = detail
	return res
}

func startMkddbInProcess(dir string) (*mkddb.DB, *mysqlwire.Server, func(), error) {
	db, err := mkddb.Open(dir)
	if err != nil {
		return nil, nil, nil, err
	}
	srv := mysqlwire.NewServer(db, "127.0.0.1:0")
	if err := srv.Listen(); err != nil {
		_ = db.Close()
		return nil, nil, nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = srv.Serve(ctx)
		close(done)
	}()
	cleanup := func() {
		cancel()
		_ = srv.Close()
		<-done
		_ = db.Close()
	}
	return db, srv, cleanup, nil
}

func queryRowMap(db *sql.DB, query string) (map[string]string, error) {
	rows, err := db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	if !rows.Next() {
		if rerr := rows.Err(); rerr != nil {
			return nil, rerr
		}
		return nil, fmt.Errorf("no row returned for %q", query)
	}
	vals := make([]sql.NullString, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil, err
	}
	out := map[string]string{}
	for i, c := range cols {
		if vals[i].Valid {
			out[c] = vals[i].String
		}
	}
	return out, nil
}

func replicaStatus(db *sql.DB, channel string) (map[string]string, error) {
	st, err := queryRowMap(db, "SHOW REPLICA STATUS FOR CHANNEL '"+channel+"'")
	if err != nil {
		return nil, fmt.Errorf("replica status for channel %s: %w", channel, err)
	}
	return st, nil
}

func waitReplicaLive(db *sql.DB, channel string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var last map[string]string
	var lastErr error
	for {
		st, err := replicaStatus(db, channel)
		last, lastErr = st, err
		if err == nil {
			ioRun := st["Replica_IO_Running"]
			sqlRun := st["Replica_SQL_Running"]
			if ioRun == "Yes" && sqlRun == "Yes" {
				return nil
			}
		}
		if time.Now().After(deadline) {
			if lastErr != nil {
				return fmt.Errorf("replica status unavailable: %v", lastErr)
			}
			return fmt.Errorf("replica did not become healthy: IO=%q SQL=%q IOErr=%q SQLErr=%q",
				last["Replica_IO_Running"], last["Replica_SQL_Running"], last["Last_IO_Error"], last["Last_SQL_Error"])
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func waitIntQuery(db *sql.DB, query string, want int64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var last int64
	var lastErr error
	for {
		var n sql.NullInt64
		err := db.QueryRow(query).Scan(&n)
		last, lastErr = n.Int64, err
		if err == nil && n.Valid && n.Int64 == want {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("query %q did not reach %d (last=%d err=%v)", query, want, last, lastErr)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func quoteSQLValue(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func splitAddrPort(addr string) (string, int) {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return addr, 3306
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		port = 3306
	}
	return host, port
}

func certMySQLReplicaOfMkddb(cfg certConfig, admin *sql.DB, gtidMode string) (string, error) {
	if !strings.EqualFold(gtidMode, "ON") {
		return "SKIP: external MySQL gtid_mode=" + gtidMode + " (source mkddb advertises gtid_mode=ON; enable GTID on a disposable instance to certify)", nil
	}
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	dbName := "mkddb_cert_" + suffix
	channel := "mkddb_cert_" + suffix
	tmpRoot, err := os.MkdirTemp("", "mkddb-cert-src-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmpRoot)
	dbDir := filepath.Join(tmpRoot, dbName)
	srcDB, srv, cleanup, err := startMkddbInProcess(dbDir)
	if err != nil {
		return "", err
	}
	defer cleanup()
	if _, err := srcDB.Exec("SET GLOBAL server_id = 3001"); err != nil {
		return "", fmt.Errorf("set mkddb source server_id: %w", err)
	}
	if _, err := admin.Exec("CREATE DATABASE `" + dbName + "`"); err != nil {
		return "", fmt.Errorf("create target database: %w", err)
	}
	defer func() {
		_, _ = admin.Exec("STOP REPLICA FOR CHANNEL '" + channel + "'")
		_, _ = admin.Exec("RESET REPLICA ALL FOR CHANNEL '" + channel + "'")
		_, _ = admin.Exec("DROP DATABASE IF EXISTS `" + dbName + "`")
	}()
	_, wirePortStr, err := net.SplitHostPort(srv.Addr())
	if err != nil {
		return "", err
	}
	wirePort, _ := strconv.Atoi(wirePortStr)
	hosts := []string{cfg.MySQLReplHost}
	if cfg.MySQLReplHost != "127.0.0.1" && cfg.MySQLReplHost != "localhost" {
		hosts = append(hosts, "127.0.0.1")
	}
	if cfg.MySQLReplHost != "localhost" {
		hosts = append(hosts, "localhost")
	}
	var connectedHost string
	var lastErr error
	for _, host := range hosts {
		_, _ = admin.Exec("STOP REPLICA FOR CHANNEL '" + channel + "'")
		_, _ = admin.Exec("RESET REPLICA ALL FOR CHANNEL '" + channel + "'")
		chg := fmt.Sprintf(`CHANGE REPLICATION SOURCE TO SOURCE_HOST=%s, SOURCE_PORT=%d, SOURCE_USER='root', SOURCE_PASSWORD='', SOURCE_AUTO_POSITION=1, SOURCE_SSL=0, GET_SOURCE_PUBLIC_KEY=1 FOR CHANNEL '%s'`,
			quoteSQLValue(host), wirePort, channel)
		if _, err := admin.Exec(chg); err != nil {
			lastErr = err
			continue
		}
		if _, err := admin.Exec("START REPLICA FOR CHANNEL '" + channel + "'"); err != nil {
			lastErr = err
			continue
		}
		if err := waitReplicaLive(admin, channel, 6*time.Second); err != nil {
			st, _ := replicaStatus(admin, channel)
			lastErr = fmt.Errorf("%v (host %s, last IO error: %s)", err, host, st["Last_IO_Error"])
			continue
		}
		connectedHost = host
		break
	}
	if connectedHost == "" {
		return "", fmt.Errorf("could not connect external MySQL replica to mkddb source: %v", lastErr)
	}

	ddl := `CREATE TABLE cert_types (
		id BIGINT PRIMARY KEY,
		ti TINYINT, ii INT UNSIGNED, bi BIGINT,
		dec1 DECIMAL(12,2),
		dt DATETIME(3), ts TIMESTAMP NULL, d DATE,
		c CHAR(8), v VARCHAR(64),
		tx TEXT, bl BLOB, js JSON,
		en ENUM('a','b'), st SET('x','y'),
		geo POINT
	)`
	if _, err := srcDB.Exec(ddl); err != nil {
		return "", fmt.Errorf("source DDL: %w", err)
	}
	longText := strings.Repeat("repl", 80)
	if _, err := srcDB.Exec(`INSERT INTO cert_types VALUES (1, -5, 4000000000, -9000000000000, 12345.67,
		'2024-02-29 12:34:56.789', '2024-02-29 12:34:56', '2024-02-29',
		'abc', 'hello', ?, ?, '{"a": 1}', 'a', 'y,x', 'POINT(1 2)')`, longText, []byte{1, 2, 3, 4}); err != nil {
		return "", fmt.Errorf("source insert: %w", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO cert_types (id, v) VALUES (2, 'two')`); err != nil {
		return "", fmt.Errorf("source insert 2: %w", err)
	}
	if _, err := srcDB.Exec(`UPDATE cert_types SET v = 'updated', js = '{"a": 2}', en = 'b', st = 'y', geo = 'POINT(3 4)' WHERE id = 1`); err != nil {
		return "", fmt.Errorf("source update: %w", err)
	}
	if _, err := srcDB.Exec(`DELETE FROM cert_types WHERE id = 2`); err != nil {
		return "", fmt.Errorf("source delete: %w", err)
	}
	if _, err := srcDB.Exec(`CREATE TABLE cert_second (id INT PRIMARY KEY, v VARCHAR(16))`); err != nil {
		return "", fmt.Errorf("source second DDL: %w", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO cert_second VALUES (7, 'seven')`); err != nil {
		return "", fmt.Errorf("source second insert: %w", err)
	}

	verify := fmt.Sprintf(`SELECT COUNT(*) FROM %s.cert_types WHERE id=1 AND ti=-5 AND ii=4000000000 AND bi=-9000000000000 AND dec1=12345.67 AND dt='2024-02-29 12:34:56.789' AND ts='2024-02-29 12:34:56' AND d='2024-02-29' AND c='abc' AND v='updated' AND CHAR_LENGTH(tx)=%d AND HEX(bl)='01020304' AND CAST(JSON_EXTRACT(js,'$.a') AS SIGNED)=2 AND en='b' AND st='y' AND ST_AsText(geo)='POINT(3 4)'`, dbName, len(longText))
	if err := waitIntQuery(admin, verify, 1, cfg.Timeout); err != nil {
		return "", err
	}
	if err := waitIntQuery(admin, "SELECT COUNT(*) FROM "+dbName+".cert_types", 1, cfg.Timeout); err != nil {
		return "", err
	}
	if err := waitIntQuery(admin, "SELECT COUNT(*) FROM "+dbName+".cert_second WHERE id=7 AND v='seven'", 1, cfg.Timeout); err != nil {
		return "", err
	}
	return fmt.Sprintf("MySQL 8.4 replica of mkddb via %s:%d, GTID auto-position, DDL/DML/types verified", connectedHost, wirePort), nil
}

func certMkddbReplicaOfMySQL(cfg certConfig, admin *sql.DB) (string, error) {
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	dbName := "mkddb_ext_" + suffix
	if _, err := admin.Exec("CREATE DATABASE `" + dbName + "`"); err != nil {
		return "", fmt.Errorf("create source database: %w", err)
	}
	defer func() { _, _ = admin.Exec("DROP DATABASE IF EXISTS `" + dbName + "`") }()
	srcHost, srcPort := splitAddrPort(cfg.MySQLAddr)
	srcDSN := fmt.Sprintf("%s:%s@tcp(%s)/%s?timeout=5s&readTimeout=10s&writeTimeout=10s", cfg.MySQLUser, cfg.MySQLPassword, cfg.MySQLAddr, dbName)
	srcDB, err := sql.Open("mysql", srcDSN)
	if err != nil {
		return "", err
	}
	defer srcDB.Close()
	if err := srcDB.Ping(); err != nil {
		return "", err
	}
	ms, err := queryRowMap(srcDB, "SHOW MASTER STATUS")
	if err != nil {
		ms, err = queryRowMap(srcDB, "SHOW BINARY LOG STATUS")
	}
	if err != nil {
		return "", fmt.Errorf("show master status: %w", err)
	}
	file := ms["File"]
	pos, _ := strconv.ParseInt(ms["Position"], 10, 64)
	if file == "" || pos <= 0 {
		return "", fmt.Errorf("could not read source binlog file/position: %v", ms)
	}

	tmpRoot, err := os.MkdirTemp("", "mkddb-cert-rep-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmpRoot)
	repDB, err := mkddb.Open(filepath.Join(tmpRoot, "replica"))
	if err != nil {
		return "", err
	}
	defer repDB.Close()
	if _, err := repDB.Exec(fmt.Sprintf(`CHANGE REPLICATION SOURCE TO SOURCE_HOST='%s', SOURCE_PORT=%d, SOURCE_USER=%s, SOURCE_PASSWORD=%s, SOURCE_LOG_FILE=%s, SOURCE_LOG_POS=%d`,
		strings.ReplaceAll(srcHost, "'", "''"), srcPort,
		quoteSQLValue(cfg.MySQLUser), quoteSQLValue(cfg.MySQLPassword),
		quoteSQLValue(file), pos)); err != nil {
		return "", fmt.Errorf("configure mkddb replica: %w", err)
	}
	if _, err := repDB.Exec("START REPLICA"); err != nil {
		return "", fmt.Errorf("start mkddb replica: %w", err)
	}
	defer func() { _, _ = repDB.Exec("STOP REPLICA") }()

	ddl := `CREATE TABLE ext_types (
		id INT PRIMARY KEY,
		ts TIMESTAMP NULL,
		dt DATETIME(2),
		d DATE,
		v VARCHAR(32),
		dec1 DECIMAL(8,2),
		js JSON,
		en ENUM('a','b'),
		st SET('x','y'),
		geo POINT,
		tx TEXT,
		bl BLOB
	)`
	if _, err := srcDB.Exec(ddl); err != nil {
		return "", fmt.Errorf("mysql source DDL: %w", err)
	}
	longText := strings.Repeat("ext", 60)
	if _, err := srcDB.Exec(`INSERT INTO ext_types VALUES (1, '2024-03-01 01:02:03', '2024-03-01 01:02:03.45', '2024-03-01',
		'hello', 123.45, '{"k": 1}', 'a', 'x,y', ST_GeomFromText('POINT(5 6)'), ?, ?)`, longText, []byte{0xDE, 0xAD, 0xBE, 0xEF}); err != nil {
		return "", fmt.Errorf("mysql source insert: %w", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO ext_types (id, v) VALUES (2, 'temp')`); err != nil {
		return "", fmt.Errorf("mysql source insert 2: %w", err)
	}
	if _, err := srcDB.Exec(`UPDATE ext_types SET v='changed', js='{"k": 2}', en='b', st='y', geo=ST_GeomFromText('POINT(7 8)') WHERE id=1`); err != nil {
		return "", fmt.Errorf("mysql source update: %w", err)
	}
	if _, err := srcDB.Exec(`DELETE FROM ext_types WHERE id=2`); err != nil {
		return "", fmt.Errorf("mysql source delete: %w", err)
	}
	if _, err := srcDB.Exec(`CREATE TABLE ext_second (id INT PRIMARY KEY, v VARCHAR(16))`); err != nil {
		return "", fmt.Errorf("mysql source second DDL: %w", err)
	}
	if _, err := srcDB.Exec(`INSERT INTO ext_second VALUES (9, 'nine')`); err != nil {
		return "", fmt.Errorf("mysql source second insert: %w", err)
	}

	deadline := time.Now().Add(cfg.Timeout)
	var lastErr error
	for {
		rs, qerr := repDB.Query(`SELECT id, ts, dt, d, v, dec1, js, en, st, geo, tx, bl FROM ext_types WHERE id = 1`)
		if qerr == nil && len(rs.Rows) == 1 {
			row := rs.Rows[0]
			vals := make([]string, len(row))
			for i, v := range row {
				vals[i] = certValueText(v)
			}
			ok := vals[4] == "changed" && vals[5] == "123.45" && vals[7] == "b" && vals[8] == "y" &&
				vals[10] == longText && certValueText(row[11]) == string([]byte{0xDE, 0xAD, 0xBE, 0xEF}) &&
				strings.HasPrefix(vals[9], "POINT(") && strings.Contains(vals[6], `"k"`) && strings.Contains(vals[6], "2")
			if !ok {
				lastErr = fmt.Errorf("replicated row mismatch: %v", vals)
			} else {
				cnt, cerr := repDB.Query(`SELECT COUNT(*) FROM ext_types`)
				if cerr == nil && len(cnt.Rows) == 1 && certValueText(cnt.Rows[0][0]) == "1" {
					sec, serr := repDB.Query(`SELECT COUNT(*) FROM ext_second WHERE id = 9 AND v = 'nine'`)
					if serr == nil && len(sec.Rows) == 1 && certValueText(sec.Rows[0][0]) == "1" {
						status, _ := repDB.Query(`SHOW REPLICA STATUS`)
						_ = status
						return fmt.Sprintf("mkddb replica of MySQL %s:%d applied DDL/DML/types via file/pos binlog", srcHost, srcPort), nil
					}
					if serr != nil {
						lastErr = serr
					} else {
						lastErr = fmt.Errorf("second table row not replicated yet")
					}
				} else if cerr != nil {
					lastErr = cerr
				} else {
					lastErr = fmt.Errorf("ext_types row count mismatch")
				}
			}
		} else if qerr != nil {
			lastErr = qerr
		} else {
			lastErr = fmt.Errorf("ext_types row not replicated yet")
		}
		if time.Now().After(deadline) {
			st, _ := repDB.Query(`SHOW REPLICA STATUS`)
			return "", fmt.Errorf("mkddb replica did not catch up: %v (status rows=%v)", lastErr, func() any {
				if st == nil {
					return nil
				}
				return st.Rows
			}())
		}
		time.Sleep(75 * time.Millisecond)
	}
}

func certValueText(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(x)
	}
}
