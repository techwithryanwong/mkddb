package main

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"world.local/playground/internal/mkddb"
)

// certLocalRouterFencingModel verifies the Router-facing contract without an
// external MySQL Router binary: metadata discovery of the writable primary,
// Router-style routing after promotion, and fencing of the demoted primary.
func certLocalRouterFencingModel(timeout time.Duration) (string, error) {
	if timeout <= 0 {
		timeout = 20 * time.Second
	}
	addrs, err := allocCertAddrs(3)
	if err != nil {
		return "", err
	}
	root, err := os.MkdirTemp("", "mkddb-cert-router-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(root)
	seeds := strings.Join(addrs, ",")
	group := "55555555-6666-7777-8888-999999999999"
	members := make([]*certClusterMember, 3)
	defer func() {
		// Let in-flight replicated apply work drain before issuing STOP, which
		// briefly waits for the apply worker.
		time.Sleep(150 * time.Millisecond)
		for _, m := range members {
			if m != nil && m.db != nil {
				_, _ = m.db.Exec("STOP GROUP_REPLICATION")
				_ = m.db.Close()
			}
		}
	}()
	for i := 0; i < 3; i++ {
		dir := filepath.Join(root, fmt.Sprintf("m%d", i+1))
		db, err := mkddb.Open(dir)
		if err != nil {
			return "", err
		}
		members[i] = &certClusterMember{db: db, dir: dir, addr: addrs[i]}
		stmts := []string{
			"INSTALL PLUGIN group_replication SONAME 'group_replication.so'",
			"SET GLOBAL group_replication_group_name='" + group + "'",
			"SET GLOBAL group_replication_local_address='" + addrs[i] + "'",
			"SET GLOBAL group_replication_group_seeds='" + seeds + "'",
			"SET GLOBAL group_replication_member_expel_timeout=1",
			"SET GLOBAL group_replication_single_primary_mode=ON",
			"START GROUP_REPLICATION",
		}
		for _, s := range stmts {
			if _, err := db.Exec(s); err != nil {
				return "", fmt.Errorf("exec %q: %w", s, err)
			}
		}
		u, err := certQueryOneString(db, "SELECT @@server_uuid")
		if err != nil {
			return "", err
		}
		members[i].uuid = u
	}
	for _, m := range members {
		if err := certWaitFor(timeout, "router-model membership=3", func() bool {
			n, err := certQueryOneInt(m.db, "SELECT COUNT(*) FROM performance_schema.replication_group_members")
			return err == nil && n == 3
		}); err != nil {
			return "", err
		}
	}
	// Router discovers the writable primary from metadata.
	var primary, standby *certClusterMember
	if err := certWaitFor(timeout, "router primary discovery", func() bool {
		for _, m := range members {
			metaPrimary, err := certQueryOneString(m.db, "SELECT primary_member_id FROM mysql_innodb_cluster_metadata.replicasets")
			role, rerr := certQueryOneString(m.db, "SELECT @@group_replication_member_role")
			if err == nil && rerr == nil && role == "PRIMARY" && metaPrimary == m.uuid {
				primary = m
				return true
			}
		}
		return false
	}); err != nil {
		return "", err
	}
	for _, m := range members {
		if m != primary {
			standby = m
			break
		}
	}
	// Metadata router tables exist for Router self-registration.
	for _, tbl := range []string{"routers", "v2_router_instances"} {
		rs, qerr := primary.db.Query("SELECT * FROM mysql_innodb_cluster_metadata." + tbl + " LIMIT 1")
		if qerr != nil || len(rs.Columns) == 0 {
			return "", fmt.Errorf("router metadata table %s unavailable: %v", tbl, qerr)
		}
	}
	if _, err := primary.db.Exec("CREATE TABLE router_t (id BIGINT PRIMARY KEY, v INT)"); err != nil {
		return "", err
	}
	if _, err := primary.db.Exec("INSERT INTO router_t VALUES (1, 10)"); err != nil {
		return "", err
	}
	// Promote the standby (Router-style controlled switchover).
	if _, err := primary.db.Query("SELECT group_replication_set_as_primary('" + standby.uuid + "')"); err != nil {
		return "", err
	}
	if err := certWaitFor(timeout, "promoted router primary", func() bool {
		role, err := certQueryOneString(standby.db, "SELECT @@group_replication_member_role")
		metaPrimary, merr := certQueryOneString(standby.db, "SELECT primary_member_id FROM mysql_innodb_cluster_metadata.replicasets")
		return err == nil && merr == nil && role == "PRIMARY" && metaPrimary == standby.uuid
	}); err != nil {
		return "", err
	}
	if err := certWaitFor(timeout, "old primary fenced as SECONDARY", func() bool {
		role, err := certQueryOneString(primary.db, "SELECT @@group_replication_member_role")
		return err == nil && role == "SECONDARY"
	}); err != nil {
		return "", err
	}
	if _, err := primary.db.Exec("INSERT INTO router_t VALUES (2, 20)"); err == nil {
		return "", fmt.Errorf("demoted primary accepted a write")
	} else if code := certMySQLErrorNumber(err); code != 1290 && code != 1792 {
		return "", fmt.Errorf("demoted primary write error code=%d want fencing/read-only (err=%v)", code, err)
	}
	if _, err := standby.db.Exec("INSERT INTO router_t VALUES (2, 20)"); err != nil {
		return "", fmt.Errorf("new primary rejected write: %w", err)
	}
	return "metadata primary discovery + Router model switchover + old-primary fencing verified on 3-member mkddb group", nil
}

func certMySQLErrorNumber(err error) int {
	type numbered interface{ Number() uint16 }
	for e := err; e != nil; {
		if n, ok := e.(numbered); ok {
			return int(n.Number())
		}
		type unwrapper interface{ Unwrap() error }
		u, ok := e.(unwrapper)
		if !ok {
			break
		}
		e = u.Unwrap()
	}
	// Fall back to matching common error text used by mkddb's diagnostic errors.
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "super-read-only") || strings.Contains(msg, "read only") || strings.Contains(msg, "read-only") {
		return 1290
	}
	return 0
}

// certExternalRouterFencing runs against a real MySQL Router MySQL-protocol
// endpoint when MKDD_EXTERNAL_MYSQL_ROUTER_ADDR is configured.
func certExternalRouterFencing(routerAddr string, cfg certConfig) (string, error) {
	if routerAddr == "" {
		return "SKIP: MKDD_EXTERNAL_MYSQL_ROUTER_ADDR not configured", nil
	}
	dsn := fmt.Sprintf("%s:%s@tcp(%s)/?timeout=5s&readTimeout=10s&writeTimeout=10s", cfg.MySQLUser, cfg.MySQLPassword, routerAddr)
	router, err := sql.Open("mysql", dsn)
	if err != nil {
		return "", err
	}
	defer router.Close()
	if err := router.Ping(); err != nil {
		return "", fmt.Errorf("connect MySQL Router at %s: %w", routerAddr, err)
	}
	var primaryUUID, role string
	if err := router.QueryRow("SELECT @@server_uuid, @@group_replication_member_role").Scan(&primaryUUID, &role); err != nil {
		return "", fmt.Errorf("router route query: %w", err)
	}
	if role != "PRIMARY" {
		return "", fmt.Errorf("router landed on non-primary %s role=%s", primaryUUID, role)
	}
	rows, err := router.Query("SELECT mysql_server_uuid, address FROM mysql_innodb_cluster_metadata.v2_instances")
	if err != nil {
		return "", fmt.Errorf("router metadata query: %w", err)
	}
	var standbyUUID, standbyAddr string
	for rows.Next() {
		var u, a string
		if err := rows.Scan(&u, &a); err == nil && u != primaryUUID {
			standbyUUID, standbyAddr = u, a
			break
		}
	}
	rows.Close()
	if standbyUUID == "" {
		return "", fmt.Errorf("router metadata found no standby instance")
	}
	if _, err := router.Exec("SELECT group_replication_set_as_primary(?)", standbyUUID); err != nil {
		return "", fmt.Errorf("router switchover request: %w", err)
	}
	deadline := time.Now().Add(cfg.Timeout)
	for {
		var u string
		if err := router.QueryRow("SELECT @@server_uuid").Scan(&u); err == nil && u == standbyUUID {
			break
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("router did not route to promoted primary %s", standbyUUID)
		}
		time.Sleep(200 * time.Millisecond)
	}
	// After promotion, the old primary must reject writes (fencing).
	oldDSN := fmt.Sprintf("%s:%s@tcp(%s)/?timeout=5s", cfg.MySQLUser, cfg.MySQLPassword, standbyAddr)
	_ = oldDSN
	var oldDirect string
	if v := os.Getenv("MKDD_EXTERNAL_MYSQL_OLD_PRIMARY_ADDR"); v != "" {
		oldDirect = v
	}
	if oldDirect != "" {
		oldConn, err := sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s)/?timeout=5s", cfg.MySQLUser, cfg.MySQLPassword, oldDirect))
		if err != nil {
			return "", err
		}
		defer oldConn.Close()
		if _, err := oldConn.Exec("CREATE DATABASE IF NOT EXISTS mkdd_router_cert_probe"); err == nil {
			_, _ = oldConn.Exec("CREATE TABLE IF NOT EXISTS mkdd_router_cert_probe.t (id INT PRIMARY KEY)")
			if _, werr := oldConn.Exec("INSERT INTO mkdd_router_cert_probe.t VALUES (1)"); werr == nil {
				return "", fmt.Errorf("old primary %s accepted write after Router switchover", oldDirect)
			}
		}
	}
	return fmt.Sprintf("real MySQL Router %s routed to primary %s and switchover to %s verified", routerAddr, primaryUUID, standbyUUID), nil
}
