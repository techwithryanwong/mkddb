package mkddb

import (
	"encoding/json"
	"os"
	"testing"
	"time"
)

func rsColValue(t *testing.T, rs *ResultSet, col string) any {
	t.Helper()
	for i, c := range rs.Columns {
		if c == col {
			if len(rs.Rows) == 0 {
				return nil
			}
			return rs.Rows[0][i]
		}
	}
	t.Fatalf("column %q missing from %v", col, rs.Columns)
	return nil
}

func TestMultiSourceReplicationChannels(t *testing.T) {
	db := testDB(t)
	rs := testQuery(t, db, `SHOW REPLICATION CHANNELS`)
	if len(rs.Rows) != 0 {
		t.Fatalf("fresh SHOW REPLICATION CHANNELS rows=%v want empty", rs.Rows)
	}
	testExec(t, db, `CHANGE REPLICATION SOURCE TO SOURCE_HOST='h1', SOURCE_PORT=3307, SOURCE_USER='u1', SOURCE_PASSWORD='p1', SOURCE_SERVER_ID=11, SOURCE_LOG_FILE='f1', SOURCE_LOG_POS=4 FOR CHANNEL 'ChanA'`)
	testExec(t, db, `CHANGE REPLICATION SOURCE TO SOURCE_HOST='h2', SOURCE_PORT=3308, SOURCE_USER='u2', SOURCE_LOG_FILE='f2', SOURCE_LOG_POS=8, SOURCE_SERVER_ID=22 FOR CHANNEL 'ChanB'`)
	testExec(t, db, `CHANGE REPLICATION SOURCE TO SOURCE_HOST='h2', SOURCE_PORT=3308, SOURCE_USER='u2', SOURCE_SERVER_ID=37 FOR CHANNEL 'ChanB'`)

	rs = testQuery(t, db, `SHOW REPLICATION CHANNELS`)
	if len(rs.Rows) != 2 {
		t.Fatalf("channels rows=%v", rs.Rows)
	}
	hosts := map[string]string{}
	for _, row := range rs.Rows {
		name := asText(row[0])
		hosts[name] = asText(row[1])
	}
	if hosts["ChanA"] != "h1" || hosts["ChanB"] != "h2" {
		t.Fatalf("channel names/casing=%v", hosts)
	}

	rs = testQuery(t, db, `SHOW REPLICA STATUS FOR CHANNEL 'ChanB'`)
	if len(rs.Rows) != 1 {
		t.Fatalf("ChanB status rows=%v", rs.Rows)
	}
	if asText(rsColValue(t, rs, "Channel_Name")) != "ChanB" || asText(rsColValue(t, rs, "Source_Host")) != "h2" || asI64(t, rsColValue(t, rs, "Source_Server_Id")) != 37 {
		t.Fatalf("ChanB status=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT CHANNEL_NAME, SOURCE_HOST FROM performance_schema.replication_connection_status ORDER BY CHANNEL_NAME`)
	if len(rs.Rows) != 2 || asText(rs.Rows[0][0]) != "ChanA" || asText(rs.Rows[1][0]) != "ChanB" {
		t.Fatalf("connection_status=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SELECT CHANNEL_NAME, SERVICE_STATE FROM performance_schema.replication_applier_status ORDER BY CHANNEL_NAME`)
	if len(rs.Rows) != 2 || asText(rs.Rows[0][0]) != "ChanA" || asText(rs.Rows[1][1]) != "OFF" {
		t.Fatalf("applier_status=%v", rs.Rows)
	}

	// Persisted channel config preserves display casing and per-channel metadata.
	db.core.replMu.Lock()
	db.core.replChannels = map[string]*replChannel{}
	db.core.replMu.Unlock()
	db.core.loadReplication(db.dir)
	rs = testQuery(t, db, `SHOW REPLICATION CHANNELS`)
	if len(rs.Rows) != 2 || asText(rs.Rows[0][0]) != "ChanA" || asText(rs.Rows[1][0]) != "ChanB" {
		t.Fatalf("reloaded channels=%v", rs.Rows)
	}
	rs = testQuery(t, db, `SHOW REPLICA STATUS FOR CHANNEL 'ChanA'`)
	if asI64(t, rsColValue(t, rs, "Source_Server_Id")) != 11 {
		t.Fatalf("reloaded ChanA server id=%v", rs.Rows)
	}
}

func TestGroupConsensusLogPersistence(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	installAndStart := func(d *DB) {
		testExec(t, d, `INSTALL PLUGIN group_replication SONAME 'group_replication.so'`)
		testExec(t, d, `SET GLOBAL group_replication_group_name='aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'`)
		testExec(t, d, `SET GLOBAL group_replication_single_primary_mode=ON`)
		testExec(t, d, `SET GLOBAL group_replication_local_address='127.0.0.1:0'`)
		testExec(t, d, `START GROUP_REPLICATION`)
	}
	installAndStart(db)
	testExec(t, db, `CREATE TABLE glog (id INT PRIMARY KEY, v INT)`)
	testExec(t, db, `BEGIN`)
	testExec(t, db, `INSERT INTO glog VALUES (1, 10)`)
	testExec(t, db, `COMMIT`)
	db.core.groupMu.Lock()
	node := db.core.groupNode
	db.core.groupMu.Unlock()
	if node == nil {
		t.Fatalf("group node missing")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		node.mu.Lock()
		nlog := len(node.log)
		node.mu.Unlock()
		if nlog > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	node.mu.Lock()
	if len(node.log) == 0 {
		node.mu.Unlock()
		t.Fatalf("expected group log entries after committed transaction")
	}
	origTerm, origLen, origCommit := node.term, len(node.log), node.commitSeq
	node.mu.Unlock()
	testExec(t, db, `STOP GROUP_REPLICATION`)
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	raw, err := os.ReadFile(groupLogStatePath(dir))
	if err != nil {
		t.Fatalf("consensus log file missing: %v", err)
	}
	var st groupPersistState
	if err := json.Unmarshal(raw, &st); err != nil || len(st.Log) != origLen || st.CommitSeq != origCommit {
		t.Fatalf("persisted state invalid: err=%v len=%d commit=%d want len=%d commit=%d", err, len(st.Log), st.CommitSeq, origLen, origCommit)
	}

	db2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()
	installAndStart(db2)
	db2.core.groupMu.Lock()
	node2 := db2.core.groupNode
	db2.core.groupMu.Unlock()
	if node2 == nil {
		t.Fatalf("restarted node missing")
	}
	node2.mu.Lock()
	gotTerm, gotLen, gotCommit := node2.term, len(node2.log), node2.commitSeq
	gotUUID := node2.uuid
	node2.mu.Unlock()
	if gotUUID != node.uuid {
		t.Fatalf("restart used a different uuid %s vs %s", gotUUID, node.uuid)
	}
	if gotTerm != origTerm || gotLen != origLen || gotCommit != origCommit {
		t.Fatalf("restarted consensus state term=%d log=%d commit=%d want term=%d log=%d commit=%d",
			gotTerm, gotLen, gotCommit, origTerm, origLen, origCommit)
	}
	rs := testQuery(t, db2, `SELECT v FROM glog WHERE id=1`)
	if len(rs.Rows) != 1 || asI64(t, rs.Rows[0][0]) != 10 {
		t.Fatalf("data after restart=%v", rs.Rows)
	}
	testExec(t, db2, `STOP GROUP_REPLICATION`)
}
