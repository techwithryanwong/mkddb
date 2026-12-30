package mkddb

import (
	"strings"
	"testing"
	"time"
)

func joinGroupMember(t *testing.T, db *DB, groupName, addr, seeds string, single bool) string {
	t.Helper()
	mustExec(t, db, `INSTALL PLUGIN group_replication SONAME 'group_replication.so'`)
	mustExec(t, db, `SET GLOBAL group_replication_group_name='`+groupName+`'`)
	mustExec(t, db, `SET GLOBAL group_replication_local_address='`+addr+`'`)
	if seeds != "" {
		mustExec(t, db, `SET GLOBAL group_replication_group_seeds='`+seeds+`'`)
	}
	if single {
		mustExec(t, db, `SET GLOBAL group_replication_single_primary_mode=ON`)
	} else {
		mustExec(t, db, `SET GLOBAL group_replication_single_primary_mode=OFF`)
	}
	mustExec(t, db, `START GROUP_REPLICATION`)
	rs := testQuery(t, db, `SELECT @@server_uuid`)
	if s, ok := rs.Rows[0][0].(string); ok {
		return s
	}
	t.Fatalf("server_uuid value=%v (%T)", rs.Rows[0][0], rs.Rows[0][0])
	return ""
}

func waitGroupMemberOnline(t *testing.T, db *DB, uuid string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		rs := testQuery(t, db, `SELECT MEMBER_STATE, MEMBER_ROLE FROM performance_schema.replication_group_members WHERE MEMBER_ID = '`+uuid+`'`)
		if len(rs.Rows) == 1 && rs.Rows[0][0] == "ONLINE" {
			return
		}
		if time.Now().After(deadline) {
			all := testQuery(t, db, `SELECT * FROM performance_schema.replication_group_members`)
			t.Fatalf("member %s did not become ONLINE: %v", uuid, all.Rows)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func waitTableRows(t *testing.T, db *DB, sql string, want int64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last any
	for {
		rs, err := db.Query(sql)
		if err == nil && len(rs.Rows) == 1 && asI64(t, rs.Rows[0][0]) == want {
			return
		}
		if rs != nil {
			last = rs.Rows
		}
		if time.Now().After(deadline) {
			t.Fatalf("query %q did not reach %d (last=%v err=%v)", sql, want, last, err)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestGroupReplicationMultiMemberReplicationAndFailover(t *testing.T) {
	groupName := "11111111-2222-3333-4444-555555555555"
	primary, _ := openTestDB(t)
	secondary, _ := openTestDB(t)
	pAddr := "127.0.0.1:34061"
	sAddr := "127.0.0.1:34062"
	pUUID := joinGroupMember(t, primary, groupName, pAddr, pAddr+","+sAddr, true)
	sUUID := joinGroupMember(t, secondary, groupName, sAddr, pAddr+","+sAddr, true)
	waitGroupMemberOnline(t, primary, sUUID, 3*time.Second)

	// Both members are visible from each member's performance_schema.
	rs := testQuery(t, primary, `SELECT COUNT(*) FROM performance_schema.replication_group_members`)
	if asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("expected 2 members on primary: %v", rs.Rows)
	}
	rs = testQuery(t, secondary, `SELECT MEMBER_ID, MEMBER_ROLE FROM performance_schema.replication_group_members WHERE MEMBER_ID = '`+pUUID+`'`)
	if len(rs.Rows) != 1 || rs.Rows[0][1] != "PRIMARY" {
		t.Fatalf("primary role row=%v", rs.Rows)
	}

	// Write on primary replicates to secondary.
	mustExec(t, primary, `CREATE TABLE gr_t (id BIGINT PRIMARY KEY, v INT)`)
	mustExec(t, primary, `INSERT INTO gr_t VALUES (1, 10)`)
	waitTableRows(t, secondary, `SELECT COUNT(*) FROM gr_t WHERE id = 1 AND v = 10`, 1, 3*time.Second)

	// Single-primary secondary rejects writes with 1290.
	if _, err := secondary.Exec(`INSERT INTO gr_t VALUES (2, 20)`); err == nil {
		t.Fatal("expected secondary write rejection")
	} else if !strings.Contains(err.Error(), "super-read-only") {
		t.Fatalf("unexpected secondary write error: %v", err)
	}

	// Promote the secondary via the Group Replication UDF. Roles swap and the
	// new primary can accept writes which then replicate back.
	if got := mustQueryOne(t, primary, `SELECT group_replication_set_as_primary('`+sUUID+`')`); got != int64(0) {
		t.Fatalf("set_as_primary=%v", got)
	}
	rs = testQuery(t, secondary, `SELECT MEMBER_ROLE FROM performance_schema.replication_group_members WHERE MEMBER_ID = '`+sUUID+`'`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "PRIMARY" {
		t.Fatalf("secondary not promoted: %v", rs.Rows)
	}
	if got := mustQueryOne(t, secondary, `SELECT @@group_replication_primary_member`); got != sUUID {
		t.Fatalf("primary_member=%v want %s", got, sUUID)
	}
	mustExec(t, secondary, `INSERT INTO gr_t VALUES (2, 20)`)
	waitTableRows(t, primary, `SELECT COUNT(*) FROM gr_t WHERE id = 2 AND v = 20`, 1, 3*time.Second)
	if _, err := primary.Exec(`INSERT INTO gr_t VALUES (3, 30)`); err == nil {
		t.Fatal("expected demoted member write rejection")
	}

	// Member stats record local proposals and remote applies.
	rs = testQuery(t, secondary, `SELECT COUNT_TRANSACTIONS_LOCAL_PROPOSED, COUNT_TRANSACTIONS_REMOTE_APPLIED FROM performance_schema.replication_group_member_stats WHERE MEMBER_ID = '`+sUUID+`'`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) < 1 || asI64(t, rs.Rows[0][1]) < 1 {
		t.Fatalf("member stats row=%v", rs.Rows)
	}

	// Stop the current primary: the remaining member is promoted automatically.
	mustExec(t, secondary, `STOP GROUP_REPLICATION`)
	waitGroupMemberOnline(t, primary, pUUID, 3*time.Second)
	rs = testQuery(t, primary, `SELECT MEMBER_ROLE FROM performance_schema.replication_group_members WHERE MEMBER_ID = '`+pUUID+`'`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "PRIMARY" {
		t.Fatalf("remaining member not promoted after primary stop: %v", rs.Rows)
	}
	mustExec(t, primary, `INSERT INTO gr_t VALUES (4, 40)`)
	rs = testQuery(t, primary, `SELECT COUNT(*) FROM gr_t WHERE id = 4`)
	if asI64(t, rs.Rows[0][0]) != 1 {
		t.Fatalf("promoted member write failed")
	}
}

func TestGroupReplicationRecoveryOnJoinAndMultiPrimary(t *testing.T) {
	groupName := "22222222-3333-4444-5555-666666666666"
	aAddr := "127.0.0.1:34071"
	bAddr := "127.0.0.1:34072"
	cAddr := "127.0.0.1:34073"
	seeds := aAddr + "," + bAddr + "," + cAddr

	a, _ := openTestDB(t)
	b, _ := openTestDB(t)
	aUUID := joinGroupMember(t, a, groupName, aAddr, seeds, false)
	bUUID := joinGroupMember(t, b, groupName, bAddr, seeds, false)
	waitGroupMemberOnline(t, a, bUUID, 3*time.Second)

	// Multi-primary: both members accept writes and replicate to each other.
	mustExec(t, a, `CREATE TABLE gr_m (id BIGINT PRIMARY KEY, v INT)`)
	mustExec(t, a, `INSERT INTO gr_m VALUES (1, 10)`)
	mustExec(t, b, `INSERT INTO gr_m VALUES (2, 20)`)
	waitTableRows(t, b, `SELECT COUNT(*) FROM gr_m WHERE id = 1`, 1, 3*time.Second)
	waitTableRows(t, a, `SELECT COUNT(*) FROM gr_m WHERE id = 2`, 1, 3*time.Second)
	rs := testQuery(t, a, `SELECT COUNT(*) FROM gr_m`)
	if asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("multi-primary a rows=%v", rs.Rows)
	}
	rs = testQuery(t, b, `SELECT COUNT(*) FROM gr_m`)
	if asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("multi-primary b rows=%v", rs.Rows)
	}

	// A new member joins later and recovers transactions from the group log.
	c, _ := openTestDB(t)
	cUUID := joinGroupMember(t, c, groupName, cAddr, seeds, false)
	waitGroupMemberOnline(t, a, cUUID, 5*time.Second)
	waitTableRows(t, c, `SELECT COUNT(*) FROM gr_m`, 2, 5*time.Second)

	// InnoDB Cluster metadata reflects the live topology.
	rs = testQuery(t, a, `SELECT topology_mode, primary_member_id FROM mysql_innodb_cluster_metadata.replicasets`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "multi-primary" {
		t.Fatalf("metadata replicaset rows=%v", rs.Rows)
	}
	rs = testQuery(t, a, `SELECT COUNT(*) FROM mysql_innodb_cluster_metadata.instances`)
	if asI64(t, rs.Rows[0][0]) != 3 {
		t.Fatalf("metadata instances=%v", rs.Rows)
	}

	// Explicit expel removes a member and updates the view.
	if err := a.GroupMemberExpel(bUUID); err != nil {
		t.Fatalf("expel: %v", err)
	}
	rs = testQuery(t, a, `SELECT COUNT(*) FROM performance_schema.replication_group_members`)
	if asI64(t, rs.Rows[0][0]) != 2 {
		t.Fatalf("members after expel=%v", rs.Rows)
	}
	_ = aUUID
	_ = cUUID
}
