package main

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb"
)

func allocCertAddrs(n int) ([]string, error) {
	lns := make([]net.Listener, n)
	for i := range lns {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for _, l := range lns[:i] {
				_ = l.Close()
			}
			return nil, err
		}
		lns[i] = ln
	}
	out := make([]string, n)
	for i, ln := range lns {
		out[i] = ln.Addr().String()
		_ = ln.Close()
	}
	return out, nil
}

func certQueryOneString(db *mkddb.DB, query string) (string, error) {
	rs, err := db.Query(query)
	if err != nil {
		return "", err
	}
	if len(rs.Rows) != 1 || len(rs.Rows[0]) == 0 {
		return "", fmt.Errorf("query %q returned %d rows", query, len(rs.Rows))
	}
	return certValueText(rs.Rows[0][0]), nil
}

func certQueryOneInt(db *mkddb.DB, query string) (int64, error) {
	rs, err := db.Query(query)
	if err != nil {
		return 0, err
	}
	if len(rs.Rows) != 1 || len(rs.Rows[0]) == 0 {
		return 0, fmt.Errorf("query %q returned %d rows", query, len(rs.Rows))
	}
	switch v := rs.Rows[0][0].(type) {
	case int64:
		return v, nil
	case int:
		return int64(v), nil
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err == nil {
			return n, nil
		}
	}
	return 0, fmt.Errorf("query %q returned non-int %v (%T)", query, rs.Rows[0][0], rs.Rows[0][0])
}

func certWaitFor(timeout time.Duration, desc string, fn func() bool) error {
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for %s", desc)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

type certClusterMember struct {
	db   *mkddb.DB
	dir  string
	addr string
	uuid string
}

func certNetworkGroupMetadataFailover(timeout time.Duration) (string, error) {
	if timeout <= 0 {
		timeout = 20 * time.Second
	}
	addrs, err := allocCertAddrs(3)
	if err != nil {
		return "", err
	}
	root, err := os.MkdirTemp("", "mkddb-cert-cluster-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(root)
	seeds := strings.Join(addrs, ",")
	group := "44444444-5555-6666-7777-888888888888"
	members := make([]*certClusterMember, 3)
	defer func() {
		for _, m := range members {
			if m != nil && m.db != nil {
				_, _ = m.db.Exec("STOP GROUP_REPLICATION")
				_ = m.db.Close()
			}
		}
	}()
	configure := func(m *certClusterMember, single bool) error {
		stmts := []string{
			"INSTALL PLUGIN group_replication SONAME 'group_replication.so'",
			"SET GLOBAL group_replication_group_name='" + group + "'",
			"SET GLOBAL group_replication_local_address='" + m.addr + "'",
			"SET GLOBAL group_replication_group_seeds='" + seeds + "'",
			"SET GLOBAL group_replication_member_expel_timeout=1",
			"START GROUP_REPLICATION",
		}
		if single {
			stmts = append(stmts[:4], append([]string{"SET GLOBAL group_replication_single_primary_mode=ON"}, stmts[4:]...)...)
		} else {
			stmts = append(stmts[:4], append([]string{"SET GLOBAL group_replication_single_primary_mode=OFF"}, stmts[4:]...)...)
		}
		for _, s := range stmts {
			if _, err := m.db.Exec(s); err != nil {
				return fmt.Errorf("exec %q: %w", s, err)
			}
		}
		u, err := certQueryOneString(m.db, "SELECT @@server_uuid")
		if err != nil {
			return err
		}
		m.uuid = u
		return nil
	}
	waitOnline := func(m *certClusterMember) error {
		return certWaitFor(timeout, "member "+m.uuid+" ONLINE", func() bool {
			state, err := certQueryOneString(m.db, "SELECT MEMBER_STATE FROM performance_schema.replication_group_members WHERE MEMBER_ID='"+m.uuid+"'")
			return err == nil && state == "ONLINE"
		})
	}
	for i := 0; i < 3; i++ {
		dir := filepath.Join(root, fmt.Sprintf("m%d", i+1))
		db, err := mkddb.Open(dir)
		if err != nil {
			return "", err
		}
		members[i] = &certClusterMember{db: db, dir: dir, addr: addrs[i]}
		if err := configure(members[i], true); err != nil {
			return "", err
		}
		if err := waitOnline(members[i]); err != nil {
			return "", err
		}
	}
	for _, m := range members {
		if err := certWaitFor(timeout, "cluster membership=3", func() bool {
			n, err := certQueryOneInt(m.db, "SELECT COUNT(*) FROM performance_schema.replication_group_members")
			return err == nil && n == 3
		}); err != nil {
			return "", err
		}
	}
	primary := members[0]
	if _, err := primary.db.Exec("CREATE TABLE cluster_t (id BIGINT PRIMARY KEY, v INT)"); err != nil {
		return "", err
	}
	if _, err := primary.db.Exec("INSERT INTO cluster_t VALUES (1, 10)"); err != nil {
		return "", err
	}
	for _, m := range members[1:] {
		if err := certWaitFor(timeout, "replication to "+m.uuid, func() bool {
			n, err := certQueryOneInt(m.db, "SELECT COUNT(*) FROM cluster_t")
			return err == nil && n == 1
		}); err != nil {
			return "", err
		}
	}
	// Promote member[1] through the UDF and verify metadata surfaces.
	if _, err := primary.db.Query("SELECT group_replication_set_as_primary('" + members[1].uuid + "')"); err != nil {
		return "", err
	}
	if err := certWaitFor(timeout, "member2 promoted", func() bool {
		role, err := certQueryOneString(members[1].db, "SELECT @@group_replication_member_role")
		return err == nil && role == "PRIMARY"
	}); err != nil {
		return "", err
	}
	rs, err := members[1].db.Query("SELECT topology_mode, primary_member_id FROM mysql_innodb_cluster_metadata.replicasets")
	if err != nil || len(rs.Rows) != 1 || certValueText(rs.Rows[0][0]) != "single-primary" || certValueText(rs.Rows[0][1]) != members[1].uuid {
		return "", fmt.Errorf("cluster metadata after promotion mismatch: %v err=%v", func() any {
			if rs == nil {
				return nil
			}
			return rs.Rows
		}(), err)
	}
	instances, err := certQueryOneInt(members[1].db, "SELECT COUNT(*) FROM mysql_innodb_cluster_metadata.instances")
	if err != nil || instances != 3 {
		return "", fmt.Errorf("cluster metadata instances=%d err=%v", instances, err)
	}
	// Fail over: stop the current primary (graceful leave) and verify a survivor
	// becomes PRIMARY with updated metadata and accepts writes.
	oldPrimaryUUID := members[1].uuid
	if err := members[1].db.StopGroupReplication(); err != nil {
		return "", err
	}
	survivors := []*certClusterMember{members[0], members[2]}
	var newPrimary, follower *certClusterMember
	if err := certWaitFor(timeout, "post-failover primary election", func() bool {
		for _, cand := range survivors {
			role, err := certQueryOneString(cand.db, "SELECT @@group_replication_member_role")
			if err != nil || role != "PRIMARY" {
				continue
			}
			primaryMember, err := certQueryOneString(cand.db, "SELECT @@group_replication_primary_member")
			if err == nil && primaryMember == cand.uuid {
				newPrimary = cand
				if cand == members[0] {
					follower = members[2]
				} else {
					follower = members[0]
				}
				return true
			}
		}
		return false
	}); err != nil {
		return "", err
	}
	metaPrimary, err := certQueryOneString(newPrimary.db, "SELECT primary_member_id FROM mysql_innodb_cluster_metadata.replicasets")
	if err != nil || metaPrimary != newPrimary.uuid || metaPrimary == oldPrimaryUUID {
		return "", fmt.Errorf("metadata primary=%q want %s after failover (err=%v)", metaPrimary, newPrimary.uuid, err)
	}
	if _, err := newPrimary.db.Exec("INSERT INTO cluster_t VALUES (2, 20)"); err != nil {
		return "", err
	}
	if err := certWaitFor(timeout, "post-failover replication", func() bool {
		n, err := certQueryOneInt(follower.db, "SELECT COUNT(*) FROM cluster_t")
		return err == nil && n == 2
	}); err != nil {
		return "", err
	}
	return "3-member TCP Group Replication metadata + primary promotion + failover verified (mkddb network transport)", nil
}
