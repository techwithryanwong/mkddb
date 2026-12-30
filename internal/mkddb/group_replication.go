package mkddb

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	groupChannelName      = "group_replication_applier"
	groupDefaultGroupName = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
)

func (c *dbCore) initGroupLocked() {
	if c.groupInited {
		return
	}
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

// groupAfterLocalCommit is called after a local transaction is appended to the
// binlog; it submits the transaction to the group consensus log.
func (db *DB) groupAfterLocalCommit(entry binlogEntry) {
	if db == nil || db.core == nil || db.replicaApplying {
		return
	}
	node := db.core.currentGroupNode()
	if node == nil {
		return
	}
	node.submitLocalEntry(entry)
}

// InstallGroupReplication toggles the group_replication plugin installation
// state.
func (db *DB) InstallGroupReplication(install bool) {
	if db == nil || db.core == nil {
		return
	}
	c := db.core
	c.groupMu.Lock()
	defer c.groupMu.Unlock()
	c.initGroupLocked()
	c.groupInstalled = install
	if !install {
		if c.groupRunning {
			c.groupMu.Unlock()
			_ = db.StopGroupReplication()
			c.groupMu.Lock()
		}
		c.groupRunning = false
	}
}

// StartGroupReplication joins the configured group (creating it if this is the
// first member) and enters ONLINE state once recovery completes.
func (db *DB) StartGroupReplication() error {
	if db == nil || db.core == nil {
		return nil
	}
	c := db.core
	c.groupMu.Lock()
	c.initGroupLocked()
	running := c.groupRunning
	c.groupMu.Unlock()
	if running {
		if node := c.currentGroupNode(); node != nil {
			node.mu.Lock()
			online := node.running && node.state == "ONLINE"
			node.mu.Unlock()
			if online {
				return nil
			}
			db.stopGroupNode()
		}
	}
	return db.groupJoin()
}

func (db *DB) StopGroupReplication() error {
	if db == nil || db.core == nil {
		return nil
	}
	db.stopGroupNode()
	return nil
}

func (db *DB) GroupSetAsPrimary(uuid string) error {
	if db == nil || db.core == nil {
		return nil
	}
	_, selfUUID, _, _, _ := groupCoreState(db)
	uid := normalizeMemberUUID(uuid)
	if uid == "" {
		uid = selfUUID
	}
	node := db.core.currentGroupNode()
	if node == nil || !db.groupRunningFlag() {
		return &mysqlDiagnosticError{code: 3099, state: "HY000", message: "The member is not in a group (group replication is not running)"}
	}
	resp := node.handleControlRPC(groupControlRequest{Group: node.name, Op: "set_primary", UUID: uid})
	if !resp.OK {
		return groupRPCErrorFromResp(resp.groupRespBase)
	}
	node.applyControlResponseSnapshot(resp.Leader, resp.LeaderAddr, resp.Primary, resp.SinglePrimary, resp.ViewID, resp.Term, resp.Members)
	return nil
}

func (n *groupNode) applyControlResponseSnapshot(leader, leaderAddr, primary string, single bool, viewID int64, term uint64, members []groupMemberView) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if leader != "" {
		n.leader = leader
		n.leaderAddr = leaderAddr
	}
	n.primary = primary
	n.singlePrimary = single
	if viewID > n.viewID {
		n.viewID = viewID
	}
	if term > n.term {
		n.term = term
	}
	if len(members) > 0 {
		n.applyMemberViewsLocked(members)
	}
	n.lastLeaderSeen = time.Now()
	n.recomputeRolesLocked()
	n.syncCoreLocked()
}

func (db *DB) groupRunningFlag() bool {
	if db == nil || db.core == nil {
		return false
	}
	db.core.groupMu.Lock()
	defer db.core.groupMu.Unlock()
	return db.core.groupRunning
}

func (db *DB) GroupSwitchPrimaryMode(single bool, uuid string) error {
	if db == nil || db.core == nil {
		return nil
	}
	uid := normalizeMemberUUID(uuid)
	node := db.core.currentGroupNode()
	if node == nil || !db.groupRunningFlag() {
		c := db.core
		c.groupMu.Lock()
		c.groupSinglePrimary = single
		c.groupMu.Unlock()
		return nil
	}
	resp := node.handleControlRPC(groupControlRequest{Group: node.name, Op: "switch_mode", UUID: uid, SinglePrimary: single, HasSingle: true})
	if !resp.OK {
		return groupRPCErrorFromResp(resp.groupRespBase)
	}
	node.applyControlResponseSnapshot(resp.Leader, resp.LeaderAddr, resp.Primary, resp.SinglePrimary, resp.ViewID, resp.Term, resp.Members)
	return nil
}

func (db *DB) GroupPrimaryUUID() any {
	if db == nil || db.core == nil {
		return nil
	}
	if !db.groupRunningFlag() {
		return nil
	}
	snap := db.groupSnapshot()
	if !snap.GroupFound {
		return nil
	}
	if snap.SinglePrimary {
		return snap.Primary
	}
	return ""
}

func (db *DB) GroupSetVariable(name, val string) error {
	if db == nil || db.core == nil {
		return nil
	}
	n := strings.ToLower(strings.TrimPrefix(strings.ToLower(strings.TrimSpace(name)), "group_replication_"))
	v := strings.TrimSpace(val)
	uv := strings.ToUpper(v)
	c := db.core
	c.groupMu.Lock()
	c.initGroupLocked()
	switch n {
	case "single_primary_mode":
		var single bool
		switch uv {
		case "ON", "TRUE", "1":
			single = true
		case "OFF", "FALSE", "0":
			single = false
		default:
			c.groupMu.Unlock()
			return &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'group_replication_single_primary_mode' can't be set to the value of '%s'", v)}
		}
		c.groupSinglePrimary = single
		running := c.groupRunning
		c.groupMu.Unlock()
		if running {
			node := db.core.currentGroupNode()
			if node != nil {
				resp := node.handleControlRPC(groupControlRequest{Group: node.name, Op: "set_single", SinglePrimary: single, HasSingle: true})
				if !resp.OK {
					return groupRPCErrorFromResp(resp.groupRespBase)
				}
				node.applyControlResponseSnapshot(resp.Leader, resp.LeaderAddr, resp.Primary, resp.SinglePrimary, resp.ViewID, resp.Term, resp.Members)
			}
		}
		return nil
	case "group_name":
		if v != "" {
			c.groupName = strings.Trim(v, "'\"")
		}
		c.groupMu.Unlock()
		return nil
	case "local_address", "group_seeds", "communication_stack", "communication_protocol", "consistency", "start_on_boot", "member_expel_timeout", "autorejoin_tries", "write_concurrency", "recovery_use_ssl", "paxos_single_leader", "flow_control_mode", "cloning_mode", "transaction_size_limit":
		c.groupVars[n] = strings.Trim(v, "'\"")
		c.groupMu.Unlock()
		return nil
	default:
		c.groupVars[n] = strings.Trim(v, "'\"")
		c.groupMu.Unlock()
		return nil
	}
}

func (db *DB) groupVarLocked(c *dbCore, name string) (any, bool) {
	n := strings.ToLower(strings.TrimPrefix(strings.ToLower(strings.TrimSpace(name)), "group_replication_"))
	switch n {
	case "group_name":
		return c.groupName, true
	case "single_primary_mode":
		if c.groupSinglePrimary {
			return int64(1), true
		}
		return int64(0), true
	case "start_on_boot":
		if v, ok := c.groupVars[n]; ok {
			return v, true
		}
		return "OFF", true
	case "local_address":
		if v, ok := c.groupVars[n]; ok {
			return v, true
		}
		return "localhost:33061", true
	case "group_seeds":
		if v, ok := c.groupVars[n]; ok {
			return v, true
		}
		return "", true
	case "communication_stack":
		if v, ok := c.groupVars[n]; ok {
			return v, true
		}
		return "MYSQL", true
	case "communication_protocol":
		if v, ok := c.groupVars[n]; ok {
			return v, true
		}
		return "8.0.27", true
	case "consistency":
		if v, ok := c.groupVars[n]; ok {
			return v, true
		}
		return "EVENTUAL", true
	case "member_expel_timeout":
		if v, ok := c.groupVars[n]; ok {
			if iv, err := strconv.ParseInt(v, 10, 64); err == nil {
				return iv, true
			}
		}
		return int64(5), true
	case "autorejoin_tries":
		if v, ok := c.groupVars[n]; ok {
			if iv, err := strconv.ParseInt(v, 10, 64); err == nil {
				return iv, true
			}
		}
		return int64(3), true
	case "write_concurrency":
		if v, ok := c.groupVars[n]; ok {
			if iv, err := strconv.ParseInt(v, 10, 64); err == nil {
				return iv, true
			}
		}
		return int64(10), true
	case "recovery_use_ssl":
		if v, ok := c.groupVars[n]; ok {
			up := strings.ToUpper(v)
			if up == "ON" || up == "1" || up == "TRUE" {
				return int64(1), true
			}
			return int64(0), true
		}
		return int64(1), true
	case "paxos_single_leader":
		if v, ok := c.groupVars[n]; ok {
			return v, true
		}
		return "ON", true
	case "cloning_mode", "flow_control_mode", "transaction_size_limit", "exit_state_action":
		if v, ok := c.groupVars[n]; ok {
			return v, true
		}
		if n == "flow_control_mode" {
			return "QUOTA", true
		}
		return "", true
	}
	if v, ok := c.groupVars[n]; ok {
		return v, true
	}
	return nil, false
}

func (db *DB) GroupVariable(name string) (any, bool) {
	if db == nil || db.core == nil || !strings.HasPrefix(strings.ToLower(strings.TrimSpace(name)), "group_replication_") {
		return nil, false
	}
	suffix := strings.ToLower(strings.TrimPrefix(strings.ToLower(strings.TrimSpace(name)), "group_replication_"))
	switch suffix {
	case "primary_member":
		snap := db.groupSnapshot()
		if !db.groupRunningFlag() || !snap.GroupFound {
			return nil, true
		}
		if snap.SinglePrimary {
			return snap.Primary, true
		}
		return "", true
	case "member_state":
		if !db.groupRunningFlag() {
			return "OFFLINE", true
		}
		snap := db.groupSnapshot()
		if snap.State == "" {
			return "OFFLINE", true
		}
		return snap.State, true
	case "member_role":
		if !db.groupRunningFlag() {
			return "", true
		}
		return db.groupSnapshot().Role, true
	case "member_id":
		_, uuid, _, _, _ := groupCoreState(db)
		return uuid, true
	case "view_id":
		if snap := db.groupSnapshot(); snap.GroupFound && snap.ViewID > 0 {
			return snap.ViewID, true
		}
		c := db.core
		c.groupMu.Lock()
		defer c.groupMu.Unlock()
		c.initGroupLocked()
		return c.groupViewID, true
	}
	c := db.core
	c.groupMu.Lock()
	defer c.groupMu.Unlock()
	c.initGroupLocked()
	return db.groupVarLocked(c, name)
}

func (db *DB) GroupVariableNames() []string {
	base := []string{
		"group_replication_group_name", "group_replication_single_primary_mode", "group_replication_start_on_boot",
		"group_replication_local_address", "group_replication_group_seeds", "group_replication_communication_stack",
		"group_replication_communication_protocol", "group_replication_consistency", "group_replication_member_expel_timeout",
		"group_replication_autorejoin_tries", "group_replication_write_concurrency", "group_replication_recovery_use_ssl",
		"group_replication_paxos_single_leader", "group_replication_flow_control_mode", "group_replication_cloning_mode",
		"group_replication_transaction_size_limit",
	}
	if db != nil && db.core != nil {
		c := db.core
		c.groupMu.Lock()
		for n := range c.groupVars {
			base = append(base, "group_replication_"+n)
		}
		c.groupMu.Unlock()
	}
	return base
}

func (db *DB) GroupShowVariable(name string) (string, bool) {
	v, ok := db.GroupVariable(name)
	if !ok {
		return "", false
	}
	switch x := v.(type) {
	case int64:
		n := strings.ToLower(strings.TrimPrefix(strings.ToLower(name), "group_replication_"))
		if n == "single_primary_mode" || n == "recovery_use_ssl" || n == "paxos_single_leader" {
			if x != 0 {
				return "ON", true
			}
			return "OFF", true
		}
		return strconv.FormatInt(x, 10), true
	case string:
		return x, true
	}
	return fmt.Sprint(v), true
}

func (db *DB) GroupStatusVals() map[string]string {
	out := map[string]string{}
	if db == nil || db.core == nil {
		return out
	}
	c := db.core
	c.groupMu.Lock()
	c.initGroupLocked()
	running := c.groupRunning
	selfUUID := c.serverUUID
	groupName := c.groupName
	localAddr := c.groupVars["local_address"]
	if localAddr == "" {
		localAddr = "localhost:33061"
	}
	c.groupMu.Unlock()
	snap := db.groupSnapshot()
	state := "OFFLINE"
	role := ""
	primary := ""
	if running && snap.GroupFound {
		state = snap.State
		if state == "" {
			state = "OFFLINE"
		}
		role = snap.Role
		if snap.SinglePrimary {
			primary = snap.Primary
		}
		if snap.Name != "" {
			groupName = snap.Name
		}
		if snap.Address != "" {
			localAddr = snap.Address
		}
	}
	out["group_replication_group_name"] = groupName
	out["group_replication_primary_member"] = primary
	out["group_replication_member_state"] = state
	out["group_replication_member_role"] = role
	out["group_replication_member_id"] = selfUUID
	out["group_replication_local_address"] = localAddr
	if running && snap.ViewID > 0 {
		out["group_replication_view_id"] = strconv.FormatInt(snap.ViewID, 10)
	}
	return out
}

func (db *DB) GroupMembersRows() []map[string]any {
	if db == nil || db.core == nil {
		return nil
	}
	return db.groupMembersRowsFromNode()
}

func (db *DB) GroupMemberStatsRows() []map[string]any {
	if db == nil || db.core == nil {
		return nil
	}
	return db.groupMemberStatsRowsFromNode()
}

// GroupVariableKeys returns sorted group variable suffixes for diagnostics.
func GroupVariableKeys() []string {
	keys := []string{"group_name", "single_primary_mode", "start_on_boot", "local_address", "group_seeds", "communication_stack", "communication_protocol", "consistency", "member_expel_timeout", "autorejoin_tries", "write_concurrency", "recovery_use_ssl", "paxos_single_leader", "flow_control_mode", "cloning_mode", "transaction_size_limit"}
	sort.Strings(keys)
	return keys
}

var _ = time.Now
