package repl

import (
	"context"
	"errors"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Replica set coordination (task M8-05).
//
// A replica set is an in-process coordinated group of members with a typed
// config (set name, members, priority/votes/arbiter/hidden/delayed/tags, term,
// version). It implements MongoDB-compatible commands (replSetInitiate,
// replSetReconfig, replSetGetStatus, replSetStepDown, replSetSyncFrom), role
// transitions and priority-driven elections, initial sync (snapshot + oplog
// catch-up), read-preference routing with maxStaleness/tags, majority write
// concern acknowledgements, hello topology fields, fencing errors
// NotPrimary/PrimarySteppedDown and member health.
//
// The data plane is represented by an in-process oplog; the storage/txn engine
// consumes apply commits through the same log entries. The Raft/2PC consensus
// engine (M8-01..M8-04) can drive elections and replication externally during
// integration tests; this type provides the replica-set semantics and the
// deterministic in-process cluster used for acceptance tests.

// CodeNotPrimary / CodePrimarySteppedDown are Mongo fencing error codes.
const (
	CodeNotPrimary         = 10107
	CodePrimarySteppedDown = 11602
)

// MemberRole is a replica set member role.
type MemberRole uint8

const (
	MemberPrimary MemberRole = iota
	MemberSecondary
	MemberArbiter
)

// ReplicaMember describes one configured replica set member.
type ReplicaMember struct {
	ID           int
	Host         string
	Priority     float64
	Votes        int
	ArbiterOnly  bool
	Hidden       bool
	DelaySeconds int64
	Tags         map[string]string
	// LatencyMS is a simulated heartbeat RTT used by nearest read preference.
	LatencyMS int
}

// ReplicaSetConfig is the replica set configuration document model.
type ReplicaSetConfig struct {
	Name            string
	Members         []ReplicaMember
	Term            uint64
	Version         uint64
	ProtocolVersion int
}

// ReplicaLogEntry is one replicated oplog record.
type ReplicaLogEntry struct {
	Index     uint64
	Term      uint64
	Timestamp time.Time
	Data      []byte
}

// ReplicaWriteConcern is the write concern accepted by replica set writes.
type ReplicaWriteConcern struct {
	W        int
	Majority bool
	Journal  bool
	WTimeout time.Duration
}

// ReplicaWriteResult reports the outcome of a replicated write.
type ReplicaWriteResult struct {
	Index       uint64
	Term        uint64
	Acks        int
	Needed      int
	Replicated  []int
	ChosenIndex uint64
}

// ReadPreferenceMode selects which members may serve reads.
type ReadPreferenceMode string

const (
	ReadPrimary            ReadPreferenceMode = "primary"
	ReadPrimaryPreferred   ReadPreferenceMode = "primaryPreferred"
	ReadSecondary          ReadPreferenceMode = "secondary"
	ReadSecondaryPreferred ReadPreferenceMode = "secondaryPreferred"
	ReadNearest            ReadPreferenceMode = "nearest"
)

// ReadPreference configures read routing, staleness bounds and tag sets.
type ReadPreference struct {
	Mode                ReadPreferenceMode
	MaxStalenessSeconds int64
	TagSets             []map[string]string
}

// ReplicaSetMetrics reports coordination counters.
type ReplicaSetMetrics struct {
	Elections         uint64
	Failovers         uint64
	Reconfigs         uint64
	StepDowns         uint64
	Writes            uint64
	WritesRejected    uint64
	InitialSyncs      uint64
	ReadsRouted       uint64
	ReadRoutingErrors uint64
}

// MemberStatus is one member's replica set status.
type MemberStatus struct {
	ID               int
	Host             string
	Role             MemberRole
	State            string
	Health           int
	Priority         float64
	Votes            int
	ArbiterOnly      bool
	Hidden           bool
	DelaySeconds     int64
	Tags             map[string]string
	LatencyMS        int
	Optime           uint64
	OptimeDate       time.Time
	LastHeartbeat    time.Time
	Syncing          bool
	SyncSource       int
	StalenessSeconds int64
	LastError        string
}

// ReplicaSetStatus is the replSetGetStatus response.
type ReplicaSetStatus struct {
	SetName       string
	Term          uint64
	ConfigVersion uint64
	Primary       int
	ElectionID    int64
	Members       []MemberStatus
}

type replicaMemberState struct {
	cfg           ReplicaMember
	healthy       bool
	role          MemberRole
	applied       uint64
	lastHeartbeat time.Time
	syncing       bool
	syncSource    int
	lastError     string
}

// ReplicaSet coordinates a replica set cluster.
type ReplicaSet struct {
	mu         sync.Mutex
	initiated  bool
	cfg        ReplicaSetConfig
	members    map[int]*replicaMemberState
	log        []ReplicaLogEntry
	primary    int
	term       uint64
	electionID int64
	nowF       func() time.Time
	waitCh     chan struct{}
	metrics    ReplicaSetMetrics

	stepDownFrom  int
	stepDownUntil time.Time
}

// NewReplicaSet creates an uninitialized replica set coordinator.
func NewReplicaSet() *ReplicaSet {
	return &ReplicaSet{members: make(map[int]*replicaMemberState), waitCh: make(chan struct{}), nowF: time.Now}
}

func (r *ReplicaSet) now() time.Time {
	if r.nowF != nil {
		return r.nowF()
	}
	return time.Now()
}

// SetClock overrides the replica set clock (tests/simulation).
func (r *ReplicaSet) SetClock(fn func() time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if fn == nil {
		r.nowF = time.Now
	} else {
		r.nowF = fn
	}
}

func (r *ReplicaSet) notifyLocked() {
	close(r.waitCh)
	r.waitCh = make(chan struct{})
}

func replicaNotPrimaryErr(msg string) error {
	return &core.Error{Kind: core.KindConflict, Msg: msg, Details: map[string]string{
		"reason": "not_primary", "mongo_code": "10107", "mongo_code_name": "NotPrimary",
	}}
}

func replicaSteppedDownErr(msg string) error {
	return &core.Error{Kind: core.KindConflict, Msg: msg, Details: map[string]string{
		"reason": "primary_stepped_down", "mongo_code": "11602", "mongo_code_name": "PrimarySteppedDown",
	}}
}

// IsNotPrimary reports whether err is a NotPrimary fencing error.
func IsNotPrimary(err error) bool {
	var ce *core.Error
	return errors.As(err, &ce) && ce.Details != nil && ce.Details["reason"] == "not_primary"
}

// IsPrimarySteppedDown reports whether err is a PrimarySteppedDown fencing error.
func IsPrimarySteppedDown(err error) bool {
	var ce *core.Error
	return errors.As(err, &ce) && ce.Details != nil && ce.Details["reason"] == "primary_stepped_down"
}

func validateReplicaSetConfig(cfg ReplicaSetConfig) error {
	if strings.TrimSpace(cfg.Name) == "" {
		return core.Newf(core.KindValidation, "replica set name is required")
	}
	if len(cfg.Members) == 0 {
		return core.Newf(core.KindValidation, "replica set requires at least one member")
	}
	if len(cfg.Members) > 50 {
		return core.Newf(core.KindValidation, "replica set supports at most 50 members")
	}
	seenID := map[int]bool{}
	seenHost := map[string]bool{}
	voters := 0
	dataBearing := 0
	for _, m := range cfg.Members {
		if m.ID < 0 {
			return core.Newf(core.KindValidation, "member _id must be non-negative")
		}
		if seenID[m.ID] {
			return core.Newf(core.KindValidation, "duplicate member _id %d", m.ID)
		}
		seenID[m.ID] = true
		if strings.TrimSpace(m.Host) == "" {
			return core.Newf(core.KindValidation, "member %d host is required", m.ID)
		}
		if seenHost[m.Host] {
			return core.Newf(core.KindValidation, "duplicate member host %q", m.Host)
		}
		seenHost[m.Host] = true
		if m.Priority < 0 || math.IsNaN(m.Priority) || math.IsInf(m.Priority, 0) {
			return core.Newf(core.KindValidation, "member %d priority must be >= 0", m.ID)
		}
		if m.Votes != 0 && m.Votes != 1 {
			return core.Newf(core.KindValidation, "member %d votes must be 0 or 1", m.ID)
		}
		if m.DelaySeconds < 0 {
			return core.Newf(core.KindValidation, "member %d delay must be >= 0", m.ID)
		}
		if m.ArbiterOnly {
			if m.Priority != 0 || m.Hidden || m.DelaySeconds != 0 {
				return core.Newf(core.KindValidation, "arbiter member %d must have priority 0 and cannot be hidden or delayed", m.ID)
			}
			if m.Votes != 1 {
				return core.Newf(core.KindValidation, "arbiter member %d must have votes:1", m.ID)
			}
		}
		if m.Hidden && m.Priority != 0 {
			return core.Newf(core.KindValidation, "hidden member %d must have priority 0", m.ID)
		}
		if m.Votes == 1 {
			voters++
		}
		if !m.ArbiterOnly {
			dataBearing++
		}
	}
	if voters == 0 {
		return core.Newf(core.KindValidation, "replica set requires at least one voting member")
	}
	if dataBearing == 0 {
		return core.Newf(core.KindValidation, "replica set requires at least one data-bearing member")
	}
	return nil
}

func cloneReplicaConfig(cfg ReplicaSetConfig) ReplicaSetConfig {
	out := cfg
	out.Members = make([]ReplicaMember, len(cfg.Members))
	for i, m := range cfg.Members {
		cp := m
		if m.Tags != nil {
			cp.Tags = make(map[string]string, len(m.Tags))
			for k, v := range m.Tags {
				cp.Tags[k] = v
			}
		}
		out.Members[i] = cp
	}
	return out
}

// Initiate initiates a replica set from config (replSetInitiate).
func (r *ReplicaSet) Initiate(config ReplicaSetConfig) error {
	if err := validateReplicaSetConfig(config); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.initiated {
		return core.Newf(core.KindConflict, "replica set already initiated")
	}
	if r.members == nil {
		r.members = make(map[int]*replicaMemberState)
	}
	if r.waitCh == nil {
		r.waitCh = make(chan struct{})
	}
	cfg := cloneReplicaConfig(config)
	if cfg.Version == 0 {
		cfg.Version = 1
	}
	if cfg.ProtocolVersion == 0 {
		cfg.ProtocolVersion = 1
	}
	now := r.now()
	r.cfg = cfg
	r.term = cfg.Term
	r.initiated = true
	r.members = make(map[int]*replicaMemberState, len(cfg.Members))
	for _, m := range cfg.Members {
		role := MemberSecondary
		if m.ArbiterOnly {
			role = MemberArbiter
		}
		r.members[m.ID] = &replicaMemberState{
			cfg: m, healthy: true, role: role, lastHeartbeat: now,
		}
	}
	r.primary = 0
	r.electLocked(now)
	return nil
}

// ReplSetInitiate is the command-style alias for Initiate.
func (r *ReplicaSet) ReplSetInitiate(cfg ReplicaSetConfig) error { return r.Initiate(cfg) }

// Reconfig replaces the replica set configuration (replSetReconfig).
func (r *ReplicaSet) Reconfig(config ReplicaSetConfig) error {
	if err := validateReplicaSetConfig(config); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.initiated {
		return core.Newf(core.KindValidation, "replica set is not initialized")
	}
	if config.Name == "" {
		config.Name = r.cfg.Name
	} else if config.Name != r.cfg.Name {
		return core.Newf(core.KindValidation, "replica set name cannot change")
	}
	if config.Version == 0 {
		config.Version = r.cfg.Version + 1
	} else if config.Version <= r.cfg.Version {
		return core.Newf(core.KindConflict, "replica set config version %d must be greater than current version %d", config.Version, r.cfg.Version)
	}
	now := r.now()
	oldCfg := r.cfg
	newMembers := make(map[int]*replicaMemberState, len(config.Members))
	var newMemberIDs []int
	for _, m := range config.Members {
		if old, ok := r.members[m.ID]; ok {
			old.cfg = m
			if m.ArbiterOnly {
				old.role = MemberArbiter
			} else if old.role == MemberArbiter {
				old.role = MemberSecondary
			}
			newMembers[m.ID] = old
		} else {
			// Newly added members require initial sync before serving/acking.
			role := MemberSecondary
			if m.ArbiterOnly {
				role = MemberArbiter
			}
			newMembers[m.ID] = &replicaMemberState{
				cfg: m, healthy: true, role: role, lastHeartbeat: now, syncing: !m.ArbiterOnly,
			}
			newMemberIDs = append(newMemberIDs, m.ID)
		}
	}
	// Members removed from config drop out.
	r.members = newMembers
	r.cfg = cloneReplicaConfig(config)
	r.cfg.ProtocolVersion = oldCfg.ProtocolVersion
	r.metrics.Reconfigs++
	// If the current primary is no longer eligible, step it down and elect.
	oldPrimary := r.primary
	if oldPrimary != 0 {
		st, ok := r.members[oldPrimary]
		if !ok || !st.healthy || st.cfg.ArbiterOnly || st.cfg.Hidden || st.cfg.Priority <= 0 || st.cfg.Votes == 0 {
			if ok {
				st.role = MemberSecondary
			}
			r.stepDownFrom = oldPrimary
			r.stepDownUntil = now.Add(60 * time.Second)
			r.primary = 0
			r.metrics.StepDowns++
			r.electLocked(now)
		}
	}
	if r.primary == 0 {
		r.electLocked(now)
	}
	r.notifyLocked()
	_ = newMemberIDs
	return nil
}

// ReplSetReconfig is the command-style alias for Reconfig.
func (r *ReplicaSet) ReplSetReconfig(cfg ReplicaSetConfig) error { return r.Reconfig(cfg) }

// electLocked chooses a primary from the healthy, data-bearing, non-hidden,
// non-arbiter voting members with priority > 0: most up-to-date applied index
// first, then highest priority, then lowest member ID. A quorum of healthy
// voting members is required.
func (r *ReplicaSet) electLocked(now time.Time) {
	totalVotes, healthyVotes := 0, 0
	var candidates []*replicaMemberState
	for _, st := range r.members {
		if st.cfg.Votes == 1 {
			totalVotes++
			if st.healthy {
				healthyVotes++
			}
		}
		if !st.healthy || st.cfg.ArbiterOnly || st.cfg.Hidden || st.cfg.Priority <= 0 || st.cfg.Votes == 0 || st.syncing {
			continue
		}
		if r.stepDownFrom == st.cfg.ID && now.Before(r.stepDownUntil) {
			continue
		}
		candidates = append(candidates, st)
	}
	if totalVotes == 0 || healthyVotes < totalVotes/2+1 || len(candidates) == 0 {
		// No quorum (or no eligible candidate): step down existing primary.
		if r.primary != 0 {
			if st := r.members[r.primary]; st != nil {
				st.role = MemberSecondary
			}
			r.primary = 0
		}
		return
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].applied != candidates[j].applied {
			return candidates[i].applied > candidates[j].applied
		}
		if candidates[i].cfg.Priority != candidates[j].cfg.Priority {
			return candidates[i].cfg.Priority > candidates[j].cfg.Priority
		}
		return candidates[i].cfg.ID < candidates[j].cfg.ID
	})
	best := candidates[0]
	old := r.primary
	if old != 0 && old != best.cfg.ID {
		if st := r.members[old]; st != nil {
			st.role = MemberSecondary
		}
		r.metrics.Failovers++
	}
	for _, st := range r.members {
		if st.cfg.ArbiterOnly {
			st.role = MemberArbiter
		} else if st.cfg.ID != best.cfg.ID {
			st.role = MemberSecondary
		}
	}
	best.role = MemberPrimary
	best.lastHeartbeat = now
	if old != best.cfg.ID || r.primary != best.cfg.ID || r.term == 0 {
		r.term++
		r.electionID++
		r.metrics.Elections++
	}
	r.primary = best.cfg.ID
	r.cfg.Term = r.term
}

// StepDown makes the current primary step down for duration and elects another
// primary among healthy eligible members.
func (r *ReplicaSet) StepDown(memberID int, duration time.Duration) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.initiated {
		return core.Newf(core.KindValidation, "replica set is not initialized")
	}
	st, ok := r.members[memberID]
	if !ok {
		return core.Newf(core.KindNotFound, "member %d does not exist", memberID)
	}
	if r.primary != memberID || st.role != MemberPrimary {
		return replicaNotPrimaryErr("member is not primary")
	}
	if duration <= 0 {
		duration = 60 * time.Second
	}
	now := r.now()
	st.role = MemberSecondary
	r.primary = 0
	r.stepDownFrom = memberID
	r.stepDownUntil = now.Add(duration)
	r.metrics.StepDowns++
	r.electLocked(now)
	r.notifyLocked()
	return nil
}

// ReplSetStepDown is the command-style alias for StepDown with seconds.
func (r *ReplicaSet) ReplSetStepDown(memberID int, seconds int) error {
	if seconds <= 0 {
		seconds = 60
	}
	return r.StepDown(memberID, time.Duration(seconds)*time.Second)
}

// SetMemberHealthy marks a member up or down and triggers an election when the
// primary fails or quorum is regained.
func (r *ReplicaSet) SetMemberHealthy(memberID int, healthy bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.initiated {
		return core.Newf(core.KindValidation, "replica set is not initialized")
	}
	st, ok := r.members[memberID]
	if !ok {
		return core.Newf(core.KindNotFound, "member %d does not exist", memberID)
	}
	if st.healthy == healthy {
		return nil
	}
	now := r.now()
	st.healthy = healthy
	if healthy {
		st.lastHeartbeat = now
		st.lastError = ""
		if r.primary != 0 && r.primary != memberID {
			// Catch up recovered member from the current log unless it is
			// waiting for an explicit initial sync.
			if !st.syncing {
				st.applied = uint64(len(r.log))
			}
		}
	} else {
		st.lastHeartbeat = now
		st.lastError = "member is down"
		if r.primary == memberID {
			st.role = MemberSecondary
			r.primary = 0
			r.metrics.Failovers++
			r.electLocked(now)
		}
	}
	// Losing quorum forces the primary to step down even if the failure was a
	// non-primary voter.
	if r.primary != 0 && !r.hasQuorumLocked() {
		if prim := r.members[r.primary]; prim != nil {
			prim.role = MemberSecondary
		}
		r.primary = 0
	}
	// If quorum/leadership status may have changed, make sure a primary exists.
	if r.primary == 0 {
		r.electLocked(now)
	}
	r.notifyLocked()
	return nil
}

// Fail marks a member unhealthy (alias for SetMemberHealthy false).
func (r *ReplicaSet) Fail(memberID int) error { return r.SetMemberHealthy(memberID, false) }

// Recover marks a member healthy (alias for SetMemberHealthy true).
func (r *ReplicaSet) Recover(memberID int) error { return r.SetMemberHealthy(memberID, true) }

// SyncFrom performs initial sync for memberID from sourceID: clone the source
// snapshot (up to its applied index) and catch up the oplog to the primary's
// latest applied index.
func (r *ReplicaSet) SyncFrom(memberID, sourceID int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.initiated {
		return core.Newf(core.KindValidation, "replica set is not initialized")
	}
	member, ok := r.members[memberID]
	if !ok {
		return core.Newf(core.KindNotFound, "member %d does not exist", memberID)
	}
	source, ok := r.members[sourceID]
	if !ok {
		return core.Newf(core.KindNotFound, "sync source member %d does not exist", sourceID)
	}
	if memberID == sourceID {
		return core.Newf(core.KindValidation, "sync source must be a different member")
	}
	if member.cfg.ArbiterOnly {
		return core.Newf(core.KindValidation, "arbiter members do not hold data and cannot sync")
	}
	if !member.healthy {
		return core.Newf(core.KindConflict, "member %d is not healthy", memberID)
	}
	if !source.healthy || source.cfg.ArbiterOnly {
		return core.Newf(core.KindValidation, "sync source member %d is unavailable or an arbiter", sourceID)
	}
	if member.role == MemberPrimary {
		return core.Newf(core.KindValidation, "cannot replSetSyncFrom the primary member")
	}
	now := r.now()
	member.syncing = true
	member.syncSource = sourceID
	member.lastHeartbeat = now
	// Snapshot phase: adopt source's applied log position.
	snapshotIndex := source.applied
	if snapshotIndex > uint64(len(r.log)) {
		snapshotIndex = uint64(len(r.log))
	}
	member.applied = snapshotIndex
	// Catch-up phase: replay oplog entries from snapshotIndex to the latest
	// primary applied index (or the latest log entry when there is no primary).
	target := snapshotIndex
	if r.primary != 0 {
		if prim := r.members[r.primary]; prim != nil {
			target = prim.applied
		}
	}
	if target > uint64(len(r.log)) {
		target = uint64(len(r.log))
	}
	if target > member.applied {
		member.applied = target
	}
	member.syncing = false
	r.metrics.InitialSyncs++
	r.notifyLocked()
	return nil
}

// ReplSetSyncFrom is the command-style alias for SyncFrom.
func (r *ReplicaSet) ReplSetSyncFrom(memberID, sourceID int) error {
	return r.SyncFrom(memberID, sourceID)
}

func (r *ReplicaSet) hasQuorumLocked() bool {
	total, healthy := 0, 0
	for _, st := range r.members {
		if st.cfg.Votes == 1 {
			total++
			if st.healthy {
				healthy++
			}
		}
	}
	return total > 0 && healthy >= total/2+1
}

func (r *ReplicaSet) isSteppedDownLocked(memberID int, now time.Time) bool {
	return r.stepDownFrom == memberID && !now.After(r.stepDownUntil)
}

func (r *ReplicaSet) checkWritableLocked(memberID int, now time.Time) error {
	if !r.initiated {
		return core.Newf(core.KindValidation, "replica set is not initialized")
	}
	st, ok := r.members[memberID]
	if !ok {
		return core.Newf(core.KindNotFound, "member %d does not exist", memberID)
	}
	if r.primary == memberID && st.role == MemberPrimary && st.healthy {
		return nil
	}
	if r.isSteppedDownLocked(memberID, now) {
		r.metrics.WritesRejected++
		return replicaSteppedDownErr("primary stepped down; retry on new primary")
	}
	r.metrics.WritesRejected++
	return replicaNotPrimaryErr("member is not primary")
}

// Write appends one op to the replica set log and waits for w:1 acknowledgement.
func (r *ReplicaSet) Write(memberID int, op []byte) (ReplicaWriteResult, error) {
	return r.WriteWithConcern(context.Background(), memberID, op, ReplicaWriteConcern{W: 1})
}

// WriteWithConcern appends one op, replicates to healthy data-bearing members
// and waits until the write concern is satisfied, the timeout/context expires,
// or leadership changes.
func (r *ReplicaSet) WriteWithConcern(ctx context.Context, memberID int, op []byte, wc ReplicaWriteConcern) (ReplicaWriteResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	if err := r.checkWritableLocked(memberID, r.now()); err != nil {
		r.mu.Unlock()
		return ReplicaWriteResult{}, err
	}
	now := r.now()
	entry := ReplicaLogEntry{Index: uint64(len(r.log) + 1), Term: r.term, Timestamp: now, Data: append([]byte(nil), op...)}
	r.log = append(r.log, entry)
	r.metrics.Writes++
	needed := 1
	if wc.Majority {
		totalVotes := 0
		for _, st := range r.members {
			if st.cfg.Votes == 1 {
				totalVotes++
			}
		}
		needed = totalVotes/2 + 1
	} else if wc.W > 0 {
		needed = wc.W
	} else {
		needed = 1
	}
	r.replicateLocked(entry.Index, now)
	res := ReplicaWriteResult{Index: entry.Index, Term: entry.Term, Needed: needed, ChosenIndex: entry.Index}
	acks, replicated := r.acksLocked(entry.Index)
	res.Acks = acks
	res.Replicated = replicated
	if acks >= needed {
		r.mu.Unlock()
		return res, nil
	}
	var timer *time.Timer
	var timerC <-chan time.Time
	if wc.WTimeout > 0 {
		timer = time.NewTimer(wc.WTimeout)
		defer timer.Stop()
		timerC = timer.C
	}
	for {
		waitCh := r.waitCh
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return res, core.Wrap(core.KindTimeout, ctx.Err(), "write concern wait canceled")
		case <-timerC:
			return res, core.Newf(core.KindTimeout, "write concern timed out waiting for %d acknowledgements (have %d)", needed, res.Acks)
		case <-waitCh:
		}
		r.mu.Lock()
		now = r.now()
		if err := r.checkWritableLocked(memberID, now); err != nil {
			r.mu.Unlock()
			return res, err
		}
		acks, replicated = r.acksLocked(entry.Index)
		res.Acks, res.Replicated = acks, replicated
		if acks >= needed {
			r.mu.Unlock()
			return res, nil
		}
	}
}

func (r *ReplicaSet) replicateLocked(index uint64, now time.Time) {
	for _, st := range r.members {
		if !st.healthy || st.cfg.ArbiterOnly || st.syncing {
			continue
		}
		if st.applied < index {
			st.applied = index
		}
		st.lastHeartbeat = now
	}
	// Primary always has the entry.
	if st := r.members[r.primary]; st != nil && st.healthy {
		if st.applied < index {
			st.applied = index
		}
	}
}

// acksLocked counts data-bearing voting members (plus primary if non-voting?
// primary must be voting) whose applied index covers index.
func (r *ReplicaSet) acksLocked(index uint64) (int, []int) {
	acks := 0
	var replicated []int
	ids := make([]int, 0, len(r.members))
	for id := range r.members {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	for _, id := range ids {
		st := r.members[id]
		if !st.healthy || st.cfg.ArbiterOnly {
			continue
		}
		if id == r.primary {
			// Primary has the entry once appended.
			acks++
			replicated = append(replicated, id)
			continue
		}
		if st.cfg.Votes == 1 && st.applied >= index && !st.syncing {
			acks++
			replicated = append(replicated, id)
		}
	}
	return acks, replicated
}

// MemberAppliedIndex returns the member's applied log index.
func (r *ReplicaSet) MemberAppliedIndex(memberID int) (uint64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	st, ok := r.members[memberID]
	if !ok {
		return 0, false
	}
	return st.applied, true
}

// AppliedOps returns the operations applied on memberID in index order.
func (r *ReplicaSet) AppliedOps(memberID int) ([][]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	st, ok := r.members[memberID]
	if !ok {
		return nil, core.Newf(core.KindNotFound, "member %d does not exist", memberID)
	}
	limit := st.applied
	if limit > uint64(len(r.log)) {
		limit = uint64(len(r.log))
	}
	out := make([][]byte, 0, limit)
	for i := uint64(0); i < limit; i++ {
		out = append(out, append([]byte(nil), r.log[i].Data...))
	}
	return out, nil
}

// Primary returns the current primary member ID (0 when none).
func (r *ReplicaSet) Primary() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.primary
}

// Term returns the current replica set term.
func (r *ReplicaSet) Term() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.term
}

// Config returns a copy of the current config.
func (r *ReplicaSet) Config() ReplicaSetConfig {
	r.mu.Lock()
	defer r.mu.Unlock()
	return cloneReplicaConfig(r.cfg)
}

// Metrics returns replica set counters.
func (r *ReplicaSet) Metrics() ReplicaSetMetrics {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.metrics
}

// Status returns the replSetGetStatus response.
func (r *ReplicaSet) Status() ReplicaSetStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	status := ReplicaSetStatus{
		SetName:       r.cfg.Name,
		Term:          r.term,
		ConfigVersion: r.cfg.Version,
		Primary:       r.primary,
		ElectionID:    r.electionID,
	}
	ids := make([]int, 0, len(r.members))
	for id := range r.members {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	primaryApplied := uint64(0)
	if prim := r.members[r.primary]; prim != nil {
		primaryApplied = prim.applied
	}
	for _, id := range ids {
		st := r.members[id]
		ms := MemberStatus{
			ID:               id,
			Host:             st.cfg.Host,
			Role:             st.role,
			Priority:         st.cfg.Priority,
			Votes:            st.cfg.Votes,
			ArbiterOnly:      st.cfg.ArbiterOnly,
			Hidden:           st.cfg.Hidden,
			DelaySeconds:     st.cfg.DelaySeconds,
			Tags:             cloneTags(st.cfg.Tags),
			LatencyMS:        st.cfg.LatencyMS,
			Optime:           st.applied,
			LastHeartbeat:    st.lastHeartbeat,
			Syncing:          st.syncing,
			SyncSource:       st.syncSource,
			LastError:        st.lastError,
			StalenessSeconds: r.stalenessLocked(st, primaryApplied, now),
		}
		if st.healthy {
			ms.Health = 1
		}
		if ms.Optime > 0 && ms.Optime <= uint64(len(r.log)) {
			ms.OptimeDate = r.log[ms.Optime-1].Timestamp
		}
		if !st.healthy {
			ms.State = "DOWN"
		} else if st.syncing {
			ms.State = "STARTUP2"
		} else {
			switch st.role {
			case MemberPrimary:
				ms.State = "PRIMARY"
			case MemberSecondary:
				ms.State = "SECONDARY"
			case MemberArbiter:
				ms.State = "ARBITER"
			}
		}
		status.Members = append(status.Members, ms)
	}
	return status
}

// ReplSetGetStatus is the command-style alias for Status.
func (r *ReplicaSet) ReplSetGetStatus() ReplicaSetStatus { return r.Status() }

func cloneTags(tags map[string]string) map[string]string {
	if tags == nil {
		return nil
	}
	out := make(map[string]string, len(tags))
	for k, v := range tags {
		out[k] = v
	}
	return out
}

func (r *ReplicaSet) stalenessLocked(st *replicaMemberState, primaryApplied uint64, now time.Time) int64 {
	if st.cfg.DelaySeconds > 0 {
		return st.cfg.DelaySeconds + 10
	}
	if st.applied >= primaryApplied {
		return 0
	}
	// Estimate staleness from the log entry timestamps of the lagging tail.
	if st.applied < uint64(len(r.log)) {
		ref := now
		if st.applied > 0 && st.applied <= uint64(len(r.log)) {
			ref = r.log[st.applied-1].Timestamp
			if ref.IsZero() {
				ref = now
			}
		}
		lag := now.Sub(ref).Seconds()
		if lag < 0 {
			lag = 0
		}
		return int64(math.Ceil(lag))
	}
	return 0
}

// SelectMember routes a read according to pref.
func (r *ReplicaSet) SelectMember(pref ReadPreference) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.initiated {
		return 0, core.Newf(core.KindValidation, "replica set is not initialized")
	}
	now := r.now()
	id, err := r.selectLocked(pref, now)
	if err != nil {
		r.metrics.ReadRoutingErrors++
		return 0, err
	}
	r.metrics.ReadsRouted++
	return id, nil
}

func (r *ReplicaSet) tagMatches(st *replicaMemberState, tagSets []map[string]string) bool {
	if len(tagSets) == 0 {
		return true
	}
	for _, set := range tagSets {
		ok := true
		for k, v := range set {
			if st.cfg.Tags[k] != v {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

func (r *ReplicaSet) readEligibleLocked(st *replicaMemberState, pref ReadPreference, now time.Time) bool {
	if !st.healthy || st.cfg.ArbiterOnly || st.cfg.Hidden || st.syncing {
		return false
	}
	if st.cfg.DelaySeconds > 0 && pref.MaxStalenessSeconds > 0 {
		if r.stalenessLocked(st, r.primaryAppliedLocked(), now) > pref.MaxStalenessSeconds {
			return false
		}
	}
	if pref.MaxStalenessSeconds > 0 {
		if r.stalenessLocked(st, r.primaryAppliedLocked(), now) > pref.MaxStalenessSeconds {
			return false
		}
	}
	return r.tagMatches(st, pref.TagSets)
}

func (r *ReplicaSet) primaryAppliedLocked() uint64 {
	if prim := r.members[r.primary]; prim != nil {
		return prim.applied
	}
	return 0
}

func (r *ReplicaSet) primarySelectableLocked(now time.Time) *replicaMemberState {
	st := r.members[r.primary]
	if st == nil || !st.healthy || st.role != MemberPrimary || st.cfg.ArbiterOnly {
		return nil
	}
	return st
}

func (r *ReplicaSet) selectLocked(pref ReadPreference, now time.Time) (int, error) {
	mode := pref.Mode
	if mode == "" {
		mode = ReadPrimary
	}
	switch mode {
	case ReadPrimary:
		if st := r.primarySelectableLocked(now); st != nil {
			return st.cfg.ID, nil
		}
		if r.isSteppedDownLocked(r.stepDownFrom, now) {
			return 0, replicaSteppedDownErr("primary stepped down")
		}
		return 0, replicaNotPrimaryErr("no primary available")
	case ReadPrimaryPreferred:
		if st := r.primarySelectableLocked(now); st != nil {
			return st.cfg.ID, nil
		}
		return r.selectSecondariesLocked(pref, now)
	case ReadSecondary, ReadSecondaryPreferred:
		id, err := r.selectSecondariesLocked(pref, now)
		if err == nil {
			return id, nil
		}
		if mode == ReadSecondaryPreferred {
			if st := r.primarySelectableLocked(now); st != nil {
				return st.cfg.ID, nil
			}
			return 0, replicaNotPrimaryErr("no primary available")
		}
		return 0, err
	case ReadNearest:
		var candidates []*replicaMemberState
		if st := r.primarySelectableLocked(now); st != nil && r.readEligibleLocked(st, pref, now) {
			candidates = append(candidates, st)
		}
		for _, st := range r.members {
			if st.cfg.ID == r.primary {
				continue
			}
			if st.role != MemberSecondary {
				continue
			}
			if r.readEligibleLocked(st, pref, now) {
				candidates = append(candidates, st)
			}
		}
		if len(candidates) == 0 {
			return 0, core.Newf(core.KindConflict, "no eligible member for nearest read preference")
		}
		sort.Slice(candidates, func(i, j int) bool {
			if candidates[i].cfg.LatencyMS != candidates[j].cfg.LatencyMS {
				return candidates[i].cfg.LatencyMS < candidates[j].cfg.LatencyMS
			}
			return candidates[i].cfg.ID < candidates[j].cfg.ID
		})
		return candidates[0].cfg.ID, nil
	default:
		return 0, core.Newf(core.KindValidation, "unsupported read preference mode %q", mode)
	}
}

func (r *ReplicaSet) selectSecondariesLocked(pref ReadPreference, now time.Time) (int, error) {
	var candidates []*replicaMemberState
	for _, st := range r.members {
		if st.cfg.ID == r.primary || st.role != MemberSecondary {
			continue
		}
		if r.readEligibleLocked(st, pref, now) {
			candidates = append(candidates, st)
		}
	}
	if len(candidates) == 0 {
		return 0, core.Newf(core.KindConflict, "no eligible secondary for read preference")
	}
	// Selection: most up-to-date (highest applied index), lowest latency, then ID.
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].applied != candidates[j].applied {
			return candidates[i].applied > candidates[j].applied
		}
		if candidates[i].cfg.LatencyMS != candidates[j].cfg.LatencyMS {
			return candidates[i].cfg.LatencyMS < candidates[j].cfg.LatencyMS
		}
		return candidates[i].cfg.ID < candidates[j].cfg.ID
	})
	return candidates[0].cfg.ID, nil
}

// HelloDocument returns the hello/isMaster topology fields for memberID.
func (r *ReplicaSet) HelloDocument(memberID int) (core.Document, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.initiated {
		return nil, core.Newf(core.KindValidation, "replica set is not initialized")
	}
	st, ok := r.members[memberID]
	if !ok {
		return nil, core.Newf(core.KindNotFound, "member %d does not exist", memberID)
	}
	strVal := func(s string) core.Value { return core.Value{Kind: core.KindString, Str: s} }
	boolVal := func(b bool) core.Value { return core.Value{Kind: core.KindBool, Bool: b} }
	hosts := make([]core.Value, 0, len(r.members))
	secondaries := []core.Value{}
	arbiters := []core.Value{}
	ids := make([]int, 0, len(r.members))
	for id := range r.members {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	primaryHost := ""
	for _, id := range ids {
		m := r.members[id]
		hosts = append(hosts, strVal(m.cfg.Host))
		if id == r.primary && m.healthy {
			primaryHost = m.cfg.Host
		}
		if m.cfg.ArbiterOnly {
			arbiters = append(arbiters, strVal(m.cfg.Host))
		} else if id != r.primary && m.healthy && !m.cfg.Hidden {
			secondaries = append(secondaries, strVal(m.cfg.Host))
		}
	}
	isPrimary := r.primary == memberID && st.healthy && st.role == MemberPrimary
	isSecondary := st.role == MemberSecondary && !st.cfg.ArbiterOnly && st.healthy
	doc := core.Document{
		{Key: "helloOk", Value: boolVal(true)},
		{Key: "setName", Value: strVal(r.cfg.Name)},
		{Key: "setVersion", Value: core.Value{Kind: core.KindInt32, Int32: int32(r.cfg.Version)}},
		{Key: "term", Value: core.Value{Kind: core.KindInt64, Int64: int64(r.term)}},
		{Key: "electionId", Value: core.Value{Kind: core.KindInt64, Int64: r.electionID}},
		{Key: "isWritablePrimary", Value: boolVal(isPrimary)},
		{Key: "ismaster", Value: boolVal(isPrimary)},
		{Key: "secondary", Value: boolVal(isSecondary)},
		{Key: "arbiterOnly", Value: boolVal(st.cfg.ArbiterOnly)},
		{Key: "hosts", Value: core.Value{Kind: core.KindArray, Array: hosts}},
		{Key: "me", Value: strVal(st.cfg.Host)},
	}
	if primaryHost != "" {
		doc = append(doc, core.Field{Key: "primary", Value: strVal(primaryHost)})
	}
	if len(secondaries) > 0 {
		doc = append(doc, core.Field{Key: "secondaries", Value: core.Value{Kind: core.KindArray, Array: secondaries}})
	}
	if len(arbiters) > 0 {
		doc = append(doc, core.Field{Key: "arbiters", Value: core.Value{Kind: core.KindArray, Array: arbiters}})
	}
	if st.cfg.Hidden {
		doc = append(doc, core.Field{Key: "hidden", Value: boolVal(true)})
	}
	return doc, nil
}

// PingMember updates a member's heartbeat timestamp.
func (r *ReplicaSet) PingMember(memberID int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	st, ok := r.members[memberID]
	if !ok {
		return core.Newf(core.KindNotFound, "member %d does not exist", memberID)
	}
	if st.healthy {
		st.lastHeartbeat = r.now()
	}
	return nil
}

var _ = sort.Strings
