package mkddb

import (
	"strings"
	"testing"
)

func TestGroupReplicationAndInnoDBClusterSurface(t *testing.T) {
	db, _ := openTestDB(t)
	mustExec(t, db, `INSTALL PLUGIN group_replication SONAME 'group_replication.so'`)
	mustExec(t, db, `SET GLOBAL group_replication_group_name='11111111-2222-3333-4444-555555555555'`)
	mustExec(t, db, `SET GLOBAL group_replication_single_primary_mode=ON`)
	mustExec(t, db, `START GROUP_REPLICATION`)

	rs := testQuery(t, db, `SELECT MEMBER_ID, MEMBER_STATE, MEMBER_ROLE, MEMBER_PORT FROM performance_schema.replication_group_members`)
	if len(rs.Rows) != 1 || rs.Rows[0][1] != "ONLINE" || rs.Rows[0][2] != "PRIMARY" {
		t.Fatalf("group members rows=%v", rs.Rows)
	}
	memberID := rs.Rows[0][0].(string)
	if !strings.Contains(memberID, "-") {
		t.Fatalf("member id=%q", memberID)
	}
	if got := mustQueryOne(t, db, `SELECT @@group_replication_group_name`); got != "11111111-2222-3333-4444-555555555555" {
		t.Fatalf("group name=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT @@group_replication_single_primary_mode`); got != int64(1) {
		t.Fatalf("single_primary_mode=%v (%T)", got, got)
	}
	if got := mustQueryOne(t, db, `SELECT group_replication_get_primary_member_uuid()`); got != memberID {
		t.Fatalf("primary uuid=%v want %v", got, memberID)
	}
	if got := mustQueryOne(t, db, `SELECT group_replication_set_as_primary('`+memberID+`')`); got != int64(0) {
		t.Fatalf("set_as_primary=%v", got)
	}
	if _, err := db.Exec(`SELECT group_replication_set_as_primary('99999999-9999-9999-9999-999999999999')`); err == nil {
		t.Fatal("expected unknown member error")
	}
	mustExec(t, db, `SET GLOBAL group_replication_single_primary_mode=OFF`)
	if got := mustQueryOne(t, db, `SELECT @@group_replication_single_primary_mode`); got != int64(0) {
		t.Fatalf("multi primary mode=%v", got)
	}
	if got := mustQueryOne(t, db, `SELECT group_replication_switch_to_single_primary_mode()`); got != int64(0) {
		t.Fatalf("switch mode=%v", got)
	}
	rs = testQuery(t, db, `SELECT COUNT_TRANSACTIONS_IN_QUEUE, MEMBER_ID FROM performance_schema.replication_group_member_stats`)
	if len(rs.Rows) != 1 {
		t.Fatalf("member stats rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SHOW STATUS LIKE 'group_replication_member_state'`)
	if len(rs.Rows) != 1 || rs.Rows[0][1] != "ONLINE" {
		t.Fatalf("status rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SHOW VARIABLES LIKE 'group_replication_group_name'`)
	if len(rs.Rows) != 1 || rs.Rows[0][1] != "11111111-2222-3333-4444-555555555555" {
		t.Fatalf("variables rows=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SHOW PLUGINS`)
	foundPlugin := false
	for _, row := range rs.Rows {
		if row[0] == "group_replication" {
			foundPlugin = true
		}
	}
	if !foundPlugin {
		t.Fatalf("group_replication plugin missing from SHOW PLUGINS: %v", rs.Rows)
	}
	for _, tbl := range []string{"clusters", "clustersets", "replicasets", "instances", "v2_clusters", "v2_replicasets", "v2_instances"} {
		q := "SELECT * FROM mysql_innodb_cluster_metadata." + tbl + " LIMIT 1"
		rs := testQuery(t, db, q)
		if len(rs.Columns) == 0 {
			t.Fatalf("cluster metadata table %s has no columns", tbl)
		}
	}
	mustExec(t, db, `STOP GROUP_REPLICATION`)
	rs = testQuery(t, db, `SELECT MEMBER_STATE FROM performance_schema.replication_group_members`)
	if len(rs.Rows) != 1 || rs.Rows[0][0] != "OFFLINE" {
		t.Fatalf("stopped member state=%v", rs.Rows)
	}
	mustExec(t, db, `UNINSTALL PLUGIN group_replication`)
}
