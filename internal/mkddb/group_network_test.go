package mkddb

import (
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

func waitGroupCondition(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", desc)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func freeGroupTestAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func configureGroupTestNode(t *testing.T, db *DB, group, addr, seeds string, single bool) {
	t.Helper()
	mustExec(t, db, `INSTALL PLUGIN group_replication SONAME 'group_replication.so'`)
	mustExec(t, db, `SET GLOBAL group_replication_group_name='`+group+`'`)
	mustExec(t, db, `SET GLOBAL group_replication_local_address='`+addr+`'`)
	mustExec(t, db, `SET GLOBAL group_replication_group_seeds='`+seeds+`'`)
	if single {
		mustExec(t, db, `SET GLOBAL group_replication_single_primary_mode=ON`)
	} else {
		mustExec(t, db, `SET GLOBAL group_replication_single_primary_mode=OFF`)
	}
	mustExec(t, db, `SET GLOBAL group_replication_member_expel_timeout=1`)
	mustExec(t, db, `START GROUP_REPLICATION`)
}

func TestGroupNetworkConflictCertificationAndFlowControl(t *testing.T) {
	// --- write-set conflict certification ---
	db, _ := openTestDB(t)
	addr := freeGroupTestAddr(t)
	group := "77777777-8888-9999-aaaa-bbbbbbbbbbbb"
	configureGroupTestNode(t, db, group, addr, addr, true)
	node := db.core.currentGroupNode()
	if node == nil {
		t.Fatal("group node not found")
	}
	node.consensusMu.Lock()
	node.mu.Lock()
	node.uncommittedKeys["k-conflict"] = 42
	node.mu.Unlock()
	_, _, _, err := node.leaderProposeInternalLocked(binlogEntry{GTID: "11111111-2222-3333-4444-555555555555:1", SQL: "SELECT 1"}, []string{"k-conflict"}, "other-origin", false)
	node.consensusMu.Unlock()
	if err == nil || !strings.Contains(err.Error(), "rollback") {
		t.Fatalf("conflict certification err=%v", err)
	}
	node.mu.Lock()
	conflicts := node.members[node.uuid].Stats.Conflicts
	delete(node.uncommittedKeys, "k-conflict")
	node.mu.Unlock()
	if conflicts < 1 {
		t.Fatalf("conflict counter=%d", conflicts)
	}
	mustExec(t, db, `STOP GROUP_REPLICATION`)

	// --- write-set key extraction from captured binlog rows ---
	db2, _ := openTestDB(t)
	mustExec(t, db2, `CREATE TABLE key_t (id INT PRIMARY KEY, v INT)`)
	mustExec(t, db2, `INSERT INTO key_t VALUES (1, 10)`)
	mustExec(t, db2, `UPDATE key_t SET v = 11 WHERE id = 1`)
	entries, rerr := readBinlogEntriesFromFile(db2.dir, db2.currentBinlogFile())
	if rerr != nil {
		t.Fatal(rerr)
	}
	foundKey := false
	for _, e := range entries {
		for _, k := range entryWriteKeys(e) {
			if k == "t\x00key_t\x00id=1" {
				foundKey = true
			}
		}
	}
	if !foundKey {
		t.Fatal("entryWriteKeys did not derive primary-key write key for key_t.id=1")
	}

	// --- flow control backpressure and resume across two in-process members ---
	group2 := "88888888-9999-aaaa-bbbb-cccccccccccc"
	addrA, addrB := freeGroupTestAddr(t), freeGroupTestAddr(t)
	seeds := addrA + "," + addrB
	a, _ := openTestDB(t)
	b, _ := openTestDB(t)
	configureGroupTestNode(t, a, group2, addrA, seeds, true)
	uuidA := fmt.Sprint(mustQueryOne(t, a, `SELECT @@server_uuid`))
	configureGroupTestNode(t, b, group2, addrB, seeds, true)
	uuidB := fmt.Sprint(mustQueryOne(t, b, `SELECT @@server_uuid`))
	waitGroupMemberOnline(t, a, uuidB, 5*time.Second)

	mustExec(t, a, `CREATE TABLE fc_t (id BIGINT PRIMARY KEY, v INT)`)
	if !a.GroupWaitIdle(5 * time.Second) {
		t.Fatal("group did not become idle after CREATE TABLE")
	}
	mustExec(t, a, `INSERT INTO fc_t VALUES (1, 10)`)
	if !a.GroupWaitIdle(5 * time.Second) {
		t.Fatal("group did not become idle after first insert")
	}

	nodeA := a.core.currentGroupNode()
	nodeB := b.core.currentGroupNode()
	nodeA.mu.Lock()
	nextSeq := nodeA.commitSeq + 1
	nodeA.mu.Unlock()

	oldHigh := groupFlowHighWater
	groupFlowHighWater = 0
	defer func() { groupFlowHighWater = oldHigh }()

	blocked := make(chan struct{}, 1)
	unblock := make(chan struct{})
	var unblockOnce bool
	release := func() {
		if !unblockOnce {
			unblockOnce = true
			close(unblock)
		}
	}
	defer release()
	SetGroupApplyHook(func(uuid string, seq uint64) {
		if uuid == uuidB && seq == nextSeq {
			select {
			case blocked <- struct{}{}:
			default:
			}
			<-unblock
		}
	})
	defer SetGroupApplyHook(nil)

	insert2Done := make(chan error, 1)
	go func() {
		_, err := a.Exec(`INSERT INTO fc_t VALUES (2, 20)`)
		insert2Done <- err
	}()
	select {
	case <-blocked:
	case <-time.After(4 * time.Second):
		t.Fatal("follower did not reach blocked apply hook")
	}
	if err := <-insert2Done; err != nil {
		t.Fatalf("first insert under blocked follower: %v", err)
	}

	insert3Done := make(chan error, 1)
	go func() {
		_, err := a.Exec(`INSERT INTO fc_t VALUES (3, 30)`)
		insert3Done <- err
	}()
	waitGroupCondition(t, 3*time.Second, "flow control pause", func() bool {
		paused, waits := a.GroupFlowControlStats()
		return paused && waits > 0
	})
	select {
	case err := <-insert3Done:
		t.Fatalf("second insert completed while follower was blocked: err=%v", err)
	default:
	}
	release()
	if err := <-insert3Done; err != nil {
		t.Fatalf("second insert after resume: %v", err)
	}
	waitTableRows(t, b, `SELECT COUNT(*) FROM fc_t`, 3, 5*time.Second)
	if !a.GroupWaitIdle(5 * time.Second) {
		t.Fatal("group did not become idle after flow-controlled inserts")
	}
	if _, waits := a.GroupFlowControlStats(); waits < 1 {
		t.Fatalf("expected flow control wait counter, got %d", waits)
	}
	_ = uuidA
	nodeA.mu.Lock()
	applied := nodeB.appliedSeq
	nodeA.mu.Unlock()
	_ = applied
}
