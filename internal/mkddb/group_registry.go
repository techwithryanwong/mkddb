package mkddb

import (
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/query"
)

func groupAddressHostPort(addr string) (string, int64) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return "localhost", 33061
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		if i := strings.LastIndexByte(addr, ':'); i > 0 {
			host = addr[:i]
			portStr = addr[i+1:]
		} else {
			host = addr
			portStr = "33061"
		}
	}
	port, err := strconv.ParseInt(portStr, 10, 64)
	if err != nil || port <= 0 {
		port = 33061
	}
	if host == "" {
		host = "localhost"
	}
	return host, port
}

func parseGroupSeeds(seeds string) []string {
	seeds = strings.TrimSpace(seeds)
	if seeds == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(seeds, ",") {
		p := strings.TrimSpace(part)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func normalizeMemberUUID(u string) string {
	u = strings.ToLower(strings.TrimSpace(u))
	return strings.Trim(u, "`'\"")
}

func groupCoreState(db *DB) (name, uuid, localAddr, seeds string, single bool) {
	c := db.core
	c.groupMu.Lock()
	defer c.groupMu.Unlock()
	if !c.groupInited {
		c.groupInited = true
		c.groupSinglePrimary = true
		c.groupName = groupDefaultGroupName
		if c.serverUUID == "" {
			c.serverUUID = serverUUIDForDir(".")
		}
		c.groupPrimary = c.serverUUID
		c.groupViewID = 1
		c.groupVars = map[string]string{}
	}
	name = c.groupName
	uuid = c.serverUUID
	localAddr = c.groupVars["local_address"]
	if localAddr == "" {
		localAddr = "localhost:33061"
	}
	seeds = c.groupVars["group_seeds"]
	single = c.groupSinglePrimary
	return
}

func dbRootOf(db *DB) *DB {
	if db == nil {
		return nil
	}
	if db.root != nil {
		return db.root
	}
	return db
}

func (db *DB) groupNodeSnapshotInternal() (*groupNode, groupMemberSnapshot, bool) {
	if db == nil || db.core == nil {
		return nil, groupMemberSnapshot{}, false
	}
	node := db.core.currentGroupNode()
	if node == nil {
		return nil, groupMemberSnapshot{}, false
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if !node.running {
		return node, groupMemberSnapshot{}, false
	}
	return node, node.snapshotLocked(), true
}

func (db *DB) groupSnapshot() groupMemberSnapshot {
	name, uuid, localAddr, _, _ := groupCoreState(db)
	snap := groupMemberSnapshot{UUID: uuid, Name: name, Address: localAddr, SinglePrimary: true}
	node := db.core.currentGroupNode()
	if node == nil {
		return snap
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if !node.running {
		return snap
	}
	snap = node.snapshotLocked()
	snap.GroupFound = true
	return snap
}

func groupStmtIsWriteKind(kind string) bool {
	switch kind {
	case "insert", "replace", "update", "delete", "create_table", "drop_table", "alter_table",
		"create_index", "drop_index", "create_view", "drop_view", "alter_view", "truncate", "truncaterow",
		"rename_table", "create_procedure", "create_function", "drop_routine", "call", "load",
		"create_database", "drop_database", "alter_database":
		return true
	}
	return false
}

// checkGroupWriteAllowed enforces single-primary secondary read-only semantics
// and quorum availability for group writes.
func (db *DB) checkGroupWriteAllowed(st *query.Statement) error {
	if db == nil || db.core == nil || db.replicaApplying || st == nil {
		return nil
	}
	if !groupStmtIsWriteKind(st.Kind) {
		return nil
	}
	node := db.core.currentGroupNode()
	if node == nil {
		return nil
	}
	node.mu.Lock()
	running := node.running
	if !running {
		node.mu.Unlock()
		return nil
	}
	snap := node.snapshotLocked()
	quorum := node.hasQuorumLocked()
	node.mu.Unlock()
	if snap.SinglePrimary && snap.Role == "SECONDARY" {
		return &mysqlDiagnosticError{code: 1290, state: "HY000", message: "The MySQL server is running with the --super-read-only option so it cannot execute this statement"}
	}
	if snap.State != "ONLINE" {
		return &mysqlDiagnosticError{code: 1290, state: "HY000", message: "The MySQL server is running with the --super-read-only option so it cannot execute this statement"}
	}
	if !quorum {
		return &mysqlDiagnosticError{code: 1290, state: "HY000", message: "The MySQL server is running with the --super-read-only option so it cannot execute this statement"}
	}
	return nil
}

// GroupMemberExpel removes a member from the group and elects a new primary
// when needed.
func (db *DB) GroupMemberExpel(memberID string) error {
	node := db.core.currentGroupNode()
	if node == nil {
		return &mysqlDiagnosticError{code: 3099, state: "HY000", message: "The member is not in a group (group replication is not running)"}
	}
	uid := normalizeMemberUUID(memberID)
	node.mu.Lock()
	if !node.running {
		node.mu.Unlock()
		return &mysqlDiagnosticError{code: 3099, state: "HY000", message: "The member is not in a group (group replication is not running)"}
	}
	selfUUID := node.uuid
	node.mu.Unlock()
	if uid == selfUUID {
		return &mysqlDiagnosticError{code: 3099, state: "HY000", message: "The member is not in a group (group replication is not running)"}
	}
	req := groupExpelRequest{Group: node.name, UUID: uid}
	resp := node.handleExpelRPC(req)
	if !resp.OK {
		return groupRPCErrorFromResp(resp.groupRespBase)
	}
	return nil
}

// GroupWaitIdle waits until this member and all ONLINE peers have applied all
// records committed at the time of the call.
func (db *DB) GroupWaitIdle(timeout time.Duration) bool {
	node := db.core.currentGroupNode()
	if node == nil {
		return true
	}
	node.mu.Lock()
	if !node.running {
		node.mu.Unlock()
		return true
	}
	target := node.commitSeq
	node.mu.Unlock()
	deadline := time.Now().Add(timeout)
	for {
		node.mu.Lock()
		if !node.running {
			node.mu.Unlock()
			return true
		}
		localOK := node.appliedSeq >= target
		var peers []string
		for _, u := range node.order {
			if u == node.uuid {
				continue
			}
			if m := node.members[u]; m != nil && m.State == "ONLINE" && m.Address != "" {
				peers = append(peers, m.Address)
			}
		}
		node.mu.Unlock()
		allOK := localOK
		if allOK {
			for _, addr := range peers {
				var resp groupStatusResponse
				if err := groupSendRPC(addr, groupMsgStatus, groupStatusRequest{Group: node.name}, &resp, groupRPCTimeout); err != nil || !resp.OK {
					allOK = false
					break
				}
				if resp.AppliedSeq < target {
					allOK = false
					break
				}
			}
		}
		if allOK {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(15 * time.Millisecond)
	}
}

// GroupHasQuorum reports whether this member currently sees a majority of
// group members ONLINE.
func (db *DB) GroupHasQuorum() bool {
	node := db.core.currentGroupNode()
	if node == nil {
		return false
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	return node.running && node.hasQuorumLocked()
}

// GroupLeaderUUID returns the consensus leader UUID for diagnostics/tests.
func (db *DB) GroupLeaderUUID() string {
	node := db.core.currentGroupNode()
	if node == nil {
		return ""
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	return node.leader
}

// GroupFlowControlStats reports flow-control pause state and pause count.
func (db *DB) GroupFlowControlStats() (paused bool, waits int64) {
	node := db.core.currentGroupNode()
	if node == nil {
		return false, 0
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	return node.flowPaused, node.flowWaits
}

// GroupClusterMetadata returns cluster/cluster-set/replicaset/instance details
// derived from the live group topology, or ok=false when no group exists.
func (db *DB) GroupClusterMetadata() (clusterID, clusterName, topology, primary string, instances []groupInstanceRow, ok bool) {
	node := db.core.currentGroupNode()
	if node == nil {
		return "", "", "", "", nil, false
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if !node.running {
		return "", "", "", "", nil, false
	}
	clusterID = node.name
	if !isValidServerUUID(clusterID) {
		clusterID = serverUUIDForDir("cluster:" + node.name)
	}
	clusterName = "mkddb_cluster"
	topology = "single-primary"
	if !node.singlePrimary {
		topology = "multi-primary"
	}
	primary = node.primary
	order := append([]string(nil), node.order...)
	sort.Strings(order)
	for _, u := range order {
		m := node.members[u]
		if m == nil {
			continue
		}
		instances = append(instances, groupInstanceRow{
			ClusterID: clusterID, ReplicaSet: clusterID + "-rs", InstanceID: m.UUID,
			UUID: m.UUID, Address: m.Address, Version: "8.4.13",
		})
	}
	return clusterID, clusterName, topology, primary, instances, true
}

// GroupAllMembersSnapshot returns member rows for diagnostics/tests.
func (db *DB) GroupAllMembersSnapshot() []groupMemberSnapshot {
	node := db.core.currentGroupNode()
	if node == nil {
		return nil
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if !node.running {
		return nil
	}
	order := append([]string(nil), node.order...)
	sort.Strings(order)
	var out []groupMemberSnapshot
	for _, u := range order {
		m := node.members[u]
		if m == nil {
			continue
		}
		out = append(out, groupMemberSnapshot{
			UUID: m.UUID, Name: node.name, State: m.State, Role: m.Role, Primary: node.primary,
			SinglePrimary: node.singlePrimary, ViewID: node.viewID, Address: m.Address,
			MemberCount: len(node.members), GroupFound: true,
		})
	}
	return out
}

// groupRowsFromNode builds performance_schema.replication_group_members rows.
func (db *DB) groupMembersRowsFromNode() []map[string]any {
	node := db.core.currentGroupNode()
	name, selfUUID, _, _, _ := groupCoreState(db)
	if node == nil {
		return []map[string]any{{
			"CHANNEL_NAME": groupChannelName, "MEMBER_ID": selfUUID, "MEMBER_HOST": "localhost",
			"MEMBER_PORT": int64(3306), "MEMBER_STATE": "OFFLINE", "MEMBER_ROLE": "SECONDARY",
			"MEMBER_VERSION": "8.4.13", "MEMBER_COMMUNICATION_STACK": "MYSQL",
		}}
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if !node.running {
		return []map[string]any{{
			"CHANNEL_NAME": groupChannelName, "MEMBER_ID": selfUUID, "MEMBER_HOST": "localhost",
			"MEMBER_PORT": int64(3306), "MEMBER_STATE": "OFFLINE", "MEMBER_ROLE": "SECONDARY",
			"MEMBER_VERSION": "8.4.13", "MEMBER_COMMUNICATION_STACK": "MYSQL",
		}}
	}
	_ = name
	order := append([]string(nil), node.order...)
	sort.Strings(order)
	rows := make([]map[string]any, 0, len(order))
	for _, u := range order {
		m := node.members[u]
		if m == nil {
			continue
		}
		rows = append(rows, map[string]any{
			"CHANNEL_NAME": groupChannelName, "MEMBER_ID": m.UUID,
			"MEMBER_HOST": m.Host, "MEMBER_PORT": m.Port,
			"MEMBER_STATE": m.State, "MEMBER_ROLE": m.Role,
			"MEMBER_VERSION": "8.4.13", "MEMBER_COMMUNICATION_STACK": "MYSQL",
		})
	}
	return rows
}

// groupMemberStatsRowsFromNode builds replication_group_member_stats rows.
func (db *DB) groupMemberStatsRowsFromNode() []map[string]any {
	node := db.core.currentGroupNode()
	_, selfUUID, _, _, _ := groupCoreState(db)
	if node == nil {
		return []map[string]any{{
			"CHANNEL_NAME": groupChannelName, "VIEW_ID": "1:0", "MEMBER_ID": selfUUID,
			"COUNT_TRANSACTIONS_IN_QUEUE": int64(0), "COUNT_TRANSACTIONS_CHECKED": int64(0),
			"COUNT_CONFLICTS_DETECTED": int64(0), "COUNT_TRANSACTIONS_ROWS_VALIDATING": int64(0),
			"TRANSACTIONS_COMMITTED_ALL_MEMBERS": "", "LAST_CONFLICT_FREE_TRANSACTION": int64(0),
			"COUNT_TRANSACTIONS_REMOTE_IN_APPLIER_QUEUE": int64(0), "COUNT_TRANSACTIONS_REMOTE_APPLIED": int64(0),
			"COUNT_TRANSACTIONS_LOCAL_PROPOSED": int64(0), "COUNT_TRANSACTIONS_LOCAL_ROLLBACK": int64(0),
		}}
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	if !node.running {
		return []map[string]any{{
			"CHANNEL_NAME": groupChannelName, "VIEW_ID": "1:0", "MEMBER_ID": selfUUID,
			"COUNT_TRANSACTIONS_IN_QUEUE": int64(0), "COUNT_TRANSACTIONS_CHECKED": int64(0),
			"COUNT_CONFLICTS_DETECTED": int64(0), "COUNT_TRANSACTIONS_ROWS_VALIDATING": int64(0),
			"TRANSACTIONS_COMMITTED_ALL_MEMBERS": "", "LAST_CONFLICT_FREE_TRANSACTION": int64(0),
			"COUNT_TRANSACTIONS_REMOTE_IN_APPLIER_QUEUE": int64(0), "COUNT_TRANSACTIONS_REMOTE_APPLIED": int64(0),
			"COUNT_TRANSACTIONS_LOCAL_PROPOSED": int64(0), "COUNT_TRANSACTIONS_LOCAL_ROLLBACK": int64(0),
		}}
	}
	viewStr := fmt.Sprintf("%d:%d", node.viewID, len(node.members))
	committed := ""
	for _, rec := range node.log {
		if rec.Seq > node.commitSeq {
			break
		}
		if rec.Entry.GTID != "" {
			if committed != "" {
				committed += ","
			}
			committed += rec.Entry.GTID
		}
	}
	order := append([]string(nil), node.order...)
	sort.Strings(order)
	rows := make([]map[string]any, 0, len(order))
	for _, u := range order {
		m := node.members[u]
		if m == nil {
			continue
		}
		st := m.Stats
		rows = append(rows, map[string]any{
			"CHANNEL_NAME": groupChannelName, "VIEW_ID": viewStr, "MEMBER_ID": m.UUID,
			"COUNT_TRANSACTIONS_IN_QUEUE":                st.InQueue,
			"COUNT_TRANSACTIONS_CHECKED":                 st.Checked,
			"COUNT_CONFLICTS_DETECTED":                   st.Conflicts,
			"COUNT_TRANSACTIONS_ROWS_VALIDATING":         st.Validating,
			"TRANSACTIONS_COMMITTED_ALL_MEMBERS":         committed,
			"LAST_CONFLICT_FREE_TRANSACTION":             st.LastConflictFree,
			"COUNT_TRANSACTIONS_REMOTE_IN_APPLIER_QUEUE": st.RemoteInQueue,
			"COUNT_TRANSACTIONS_REMOTE_APPLIED":          st.RemoteApplied,
			"COUNT_TRANSACTIONS_LOCAL_PROPOSED":          st.LocalProposed,
			"COUNT_TRANSACTIONS_LOCAL_ROLLBACK":          st.LocalRollback,
		})
	}
	return rows
}
