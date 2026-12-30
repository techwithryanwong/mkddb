package mkddb

import (
	"bufio"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	groupHeartbeatInterval = 70 * time.Millisecond
	groupRPCTimeout        = 350 * time.Millisecond
	groupConsensusTimeout  = 4 * time.Second
	groupElectionTimeout   = 450 * time.Millisecond
	groupApplyQueueSize    = 4096
	groupWritePermitLease  = 5 * time.Second
)

var groupFlowHighWater = 512

const (
	groupMsgJoin        byte = 0x10
	groupMsgJoinReady   byte = 0x11
	groupMsgHeartbeat   byte = 0x12
	groupMsgAppend      byte = 0x13
	groupMsgCommit      byte = 0x14
	groupMsgVote        byte = 0x15
	groupMsgViewChange  byte = 0x16
	groupMsgPropose     byte = 0x17
	groupMsgInstallLog  byte = 0x18
	groupMsgLeave       byte = 0x19
	groupMsgExpel       byte = 0x1a
	groupMsgControl     byte = 0x1b
	groupMsgPermit      byte = 0x1c
	groupMsgPermitRel   byte = 0x1d
	groupMsgStatus      byte = 0x1e
	groupMsgExpelNotify byte = 0x1f
	groupMsgError       byte = 0xff
)

type groupMemberStats struct {
	InQueue          int64 `json:"in_queue"`
	Checked          int64 `json:"checked"`
	Conflicts        int64 `json:"conflicts"`
	Validating       int64 `json:"validating"`
	LastConflictFree int64 `json:"last_conflict_free"`
	RemoteInQueue    int64 `json:"remote_in_queue"`
	RemoteApplied    int64 `json:"remote_applied"`
	LocalProposed    int64 `json:"local_proposed"`
	LocalRollback    int64 `json:"local_rollback"`
}

type groupMember struct {
	UUID       string           `json:"uuid"`
	Host       string           `json:"host"`
	Port       int64            `json:"port"`
	Address    string           `json:"address"`
	State      string           `json:"state"`
	Role       string           `json:"role"`
	JoinSeq    uint64           `json:"join_seq"`
	ViewID     int64            `json:"view_id"`
	Stats      groupMemberStats `json:"stats"`
	appliedSeq uint64
	queued     int64
	lastSeen   time.Time
}

type groupMemberView struct {
	UUID       string           `json:"uuid"`
	Host       string           `json:"host"`
	Port       int64            `json:"port"`
	Address    string           `json:"address"`
	State      string           `json:"state"`
	Role       string           `json:"role"`
	JoinSeq    uint64           `json:"join_seq"`
	ViewID     int64            `json:"view_id"`
	Stats      groupMemberStats `json:"stats"`
	AppliedSeq uint64           `json:"applied_seq"`
	Queued     int64            `json:"queued"`
}

type groupLogRecord struct {
	Seq    uint64      `json:"seq"`
	Term   uint64      `json:"term"`
	Origin string      `json:"origin"`
	Entry  binlogEntry `json:"entry"`
}

type groupWritePermit struct {
	node       *groupNode
	uuid       string
	epoch      uint64
	leaderAddr string
	released   bool
}

type groupNode struct {
	dbRoot *DB
	core   *dbCore

	name    string
	uuid    string
	host    string
	port    int64
	address string
	seeds   []string

	mu                 sync.Mutex
	enqueueMu          sync.Mutex
	consensusMu        sync.Mutex
	localPermitMu      sync.Mutex
	running            bool
	state              string
	role               string
	singlePrimary      bool
	term               uint64
	viewID             int64
	leader             string
	leaderAddr         string
	primary            string
	joinSeq            uint64
	members            map[string]*groupMember
	order              []string
	log                []groupLogRecord
	commitSeq          uint64
	queuedSeq          uint64
	appliedSeq         uint64
	uncommittedKeys    map[string]uint64
	permitHolder       string
	permitSince        time.Time
	permitEpoch        uint64
	lastLeaderSeen     time.Time
	lastHeartbeatSent  time.Time
	lastElectionTry    time.Time
	electionInProgress bool
	voteFor            string
	lastApplyErr       string
	lastPersistKey     string
	persistMu          sync.Mutex
	persistCh          chan struct{}
	persistQueued      *groupPersistState
	persistQueuedGen   uint64
	persistWrittenGen  uint64
	removed            bool
	flowPaused         bool
	flowWaits          int64
	lastApplyHookErr   string

	listener  net.Listener
	applyCh   chan groupLogRecord
	applyStop chan struct{}
	stopCh    chan struct{}
	wg        sync.WaitGroup
	stopOnce  sync.Once
	applyOnce sync.Once
}

type groupMemberSnapshot struct {
	Name          string
	UUID          string
	State         string
	Role          string
	Primary       string
	SinglePrimary bool
	ViewID        int64
	Address       string
	MemberCount   int
	GroupFound    bool
}

type groupInstanceRow struct {
	ClusterID  string
	ReplicaSet string
	InstanceID string
	UUID       string
	Address    string
	Version    string
}

// groupApplyHook is an optional test hook invoked by the applier worker before
// applying a replicated record.
var groupApplyHook struct {
	mu sync.Mutex
	fn func(uuid string, seq uint64)
}

func SetGroupApplyHook(fn func(uuid string, seq uint64)) {
	groupApplyHook.mu.Lock()
	groupApplyHook.fn = fn
	groupApplyHook.mu.Unlock()
}

func invokeGroupApplyHook(uuid string, seq uint64) {
	groupApplyHook.mu.Lock()
	fn := groupApplyHook.fn
	groupApplyHook.mu.Unlock()
	if fn != nil {
		fn(uuid, seq)
	}
}

type groupRespBase struct {
	OK         bool   `json:"ok"`
	ErrorCode  int    `json:"error_code,omitempty"`
	ErrorState string `json:"error_state,omitempty"`
	Error      string `json:"error,omitempty"`
	Term       uint64 `json:"term,omitempty"`
	ViewID     int64  `json:"view_id,omitempty"`
}

func groupBaseError(err error) groupRespBase {
	b := groupRespBase{OK: false, Error: err.Error(), ErrorCode: 1105, ErrorState: "HY000"}
	var diag *mysqlDiagnosticError
	if errors.As(err, &diag) {
		b.ErrorCode = diag.code
		if diag.state != "" {
			b.ErrorState = diag.state
		}
		b.Error = diag.message
	}
	return b
}

func (n *groupNode) responseErrorLocked(err error) groupRespBase {
	b := groupBaseError(err)
	b.Term = n.term
	b.ViewID = n.viewID
	return b
}

func groupRPCErrorFromResp(base groupRespBase) error {
	if base.OK {
		return nil
	}
	code := base.ErrorCode
	if code == 0 {
		code = 1105
	}
	state := base.ErrorState
	if state == "" {
		state = "HY000"
	}
	msg := base.Error
	if msg == "" {
		msg = "group replication RPC failed"
	}
	return &mysqlDiagnosticError{code: code, state: state, message: msg}
}

// ---- wire framing / RPC ----

func groupWriteFrame(w io.Writer, typ byte, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	hdr := make([]byte, 9)
	copy(hdr[0:4], []byte("MKGR"))
	hdr[4] = typ
	binary.LittleEndian.PutUint32(hdr[5:9], uint32(len(body)))
	if _, err := w.Write(hdr); err != nil {
		return err
	}
	_, err = w.Write(body)
	return err
}

func groupReadFrame(r io.Reader) (byte, []byte, error) {
	var hdr [9]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	if string(hdr[0:4]) != "MKGR" {
		return 0, nil, fmt.Errorf("bad group replication frame magic")
	}
	typ := hdr[4]
	size := binary.LittleEndian.Uint32(hdr[5:9])
	if size > 128<<20 {
		return 0, nil, fmt.Errorf("group replication frame too large: %d", size)
	}
	body := make([]byte, size)
	if size > 0 {
		if _, err := io.ReadFull(r, body); err != nil {
			return 0, nil, err
		}
	}
	return typ, body, nil
}

func groupSendRPC(addr string, typ byte, req any, resp any, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = groupRPCTimeout
	}
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))
	if err := groupWriteFrame(conn, typ, req); err != nil {
		return err
	}
	rtyp, body, err := groupReadFrame(conn)
	if err != nil {
		return err
	}
	var base groupRespBase
	if err := json.Unmarshal(body, &base); err != nil {
		return err
	}
	if rtyp == groupMsgError {
		return groupRPCErrorFromResp(base)
	}
	if !base.OK && base.Error != "" {
		return groupRPCErrorFromResp(base)
	}
	if resp != nil {
		if err := json.Unmarshal(body, resp); err != nil {
			return err
		}
	}
	return nil
}

func (n *groupNode) listenAndServe() error {
	ln, err := net.Listen("tcp", n.address)
	if err != nil {
		return &mysqlDiagnosticError{code: 3096, state: "HY000", message: fmt.Sprintf("Unable to listen on group_replication_local_address %s: %v", n.address, err)}
	}
	n.listener = ln
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				select {
				case <-n.stopCh:
					return
				default:
				}
				if ne, ok := err.(net.Error); ok && ne.Temporary() {
					continue
				}
				return
			}
			n.wg.Add(1)
			go func(c net.Conn) {
				defer n.wg.Done()
				n.serveGroupConn(c)
			}(conn)
		}
	}()
	return nil
}

func (n *groupNode) serveGroupConn(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(6 * time.Second))
	typ, body, err := groupReadFrame(bufio.NewReader(conn))
	if err != nil {
		return
	}
	resp := n.dispatchGroupRPC(typ, body)
	if err := groupWriteFrame(conn, typ|0x80, resp); err != nil {
		return
	}
}

func (n *groupNode) dispatchGroupRPC(typ byte, body []byte) any {
	switch typ {
	case groupMsgJoin:
		var req groupJoinRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupJoinResponse{groupRespBase: groupBaseError(err)}
		}
		return n.handleJoinRPC(req)
	case groupMsgJoinReady:
		var req groupJoinReadyRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupJoinReadyResponse{groupRespBase: groupBaseError(err)}
		}
		return n.handleJoinReadyRPC(req)
	case groupMsgHeartbeat:
		var req groupHeartbeatRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupHeartbeatResponse{groupRespBase: groupBaseError(err)}
		}
		return n.handleHeartbeatRPC(req)
	case groupMsgAppend:
		var req groupAppendRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupAppendResponse{groupRespBase: groupBaseError(err)}
		}
		return n.handleAppendRPC(req)
	case groupMsgCommit:
		var req groupCommitRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupCommitResponse{groupRespBase: groupBaseError(err)}
		}
		return n.handleCommitRPC(req)
	case groupMsgVote:
		var req groupVoteRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupVoteResponse{groupRespBase: groupBaseError(err)}
		}
		return n.handleVoteRPC(req)
	case groupMsgViewChange:
		var req groupViewChangeRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupViewChangeResponse{groupRespBase: groupBaseError(err)}
		}
		return n.handleViewChangeRPC(req)
	case groupMsgPropose:
		var req groupProposeRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupProposeResponse{groupRespBase: groupBaseError(err)}
		}
		return n.handleProposeRPC(req)
	case groupMsgInstallLog:
		var req groupInstallLogRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupInstallLogResponse{groupRespBase: groupBaseError(err)}
		}
		return n.handleInstallLogRPC(req)
	case groupMsgLeave:
		var req groupLeaveRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupRespBase{OK: false, Error: err.Error()}
		}
		return n.handleLeaveRPC(req)
	case groupMsgExpel:
		var req groupExpelRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupExpelResponse{groupRespBase: groupBaseError(err)}
		}
		return n.handleExpelRPC(req)
	case groupMsgControl:
		var req groupControlRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupControlResponse{groupRespBase: groupBaseError(err)}
		}
		return n.handleControlRPC(req)
	case groupMsgPermit:
		var req groupPermitRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupPermitResponse{groupRespBase: groupBaseError(err)}
		}
		return n.handlePermitRPC(req)
	case groupMsgPermitRel:
		var req groupPermitReleaseRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupRespBase{OK: false, Error: err.Error()}
		}
		return n.handlePermitReleaseRPC(req)
	case groupMsgStatus:
		var req groupStatusRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupStatusResponse{groupRespBase: groupBaseError(err)}
		}
		return n.handleStatusRPC(req)
	case groupMsgExpelNotify:
		var req groupExpelNotifyRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return groupRespBase{OK: false, Error: err.Error()}
		}
		return n.handleExpelNotifyRPC(req)
	default:
		return groupRespBase{OK: false, ErrorCode: 1105, ErrorState: "HY000", Error: fmt.Sprintf("unknown group replication RPC 0x%02x", typ)}
	}
}

// ---- message types ----

type groupJoinRequest struct {
	Group         string   `json:"group"`
	UUID          string   `json:"uuid"`
	Host          string   `json:"host"`
	Port          int64    `json:"port"`
	Address       string   `json:"address"`
	Seeds         []string `json:"seeds"`
	SinglePrimary bool     `json:"single_primary"`
	LastSeq       uint64   `json:"last_seq"`
	LastTerm      uint64   `json:"last_term"`
}

type groupJoinResponse struct {
	groupRespBase
	GroupName     string            `json:"group_name"`
	Leader        string            `json:"leader"`
	LeaderAddr    string            `json:"leader_addr"`
	Primary       string            `json:"primary"`
	SinglePrimary bool              `json:"single_primary"`
	ViewID        int64             `json:"view_id"`
	CommitSeq     uint64            `json:"commit_seq"`
	Members       []groupMemberView `json:"members"`
	Log           []groupLogRecord  `json:"log"`
	SelfState     string            `json:"self_state"`
	SelfRole      string            `json:"self_role"`
}

type groupJoinReadyRequest struct {
	Group   string `json:"group"`
	UUID    string `json:"uuid"`
	Address string `json:"address"`
	Term    uint64 `json:"term"`
	ViewID  int64  `json:"view_id"`
}

type groupJoinReadyResponse struct {
	groupRespBase
	Leader        string            `json:"leader"`
	LeaderAddr    string            `json:"leader_addr"`
	Primary       string            `json:"primary"`
	SinglePrimary bool              `json:"single_primary"`
	ViewID        int64             `json:"view_id"`
	Term          uint64            `json:"term"`
	Members       []groupMemberView `json:"members"`
	SelfState     string            `json:"self_state"`
	SelfRole      string            `json:"self_role"`
	CommitSeq     uint64            `json:"commit_seq"`
}

type groupHeartbeatRequest struct {
	Group         string            `json:"group"`
	Term          uint64            `json:"term"`
	ViewID        int64             `json:"view_id"`
	Leader        string            `json:"leader"`
	LeaderAddr    string            `json:"leader_addr"`
	Primary       string            `json:"primary"`
	SinglePrimary bool              `json:"single_primary"`
	CommitSeq     uint64            `json:"commit_seq"`
	Members       []groupMemberView `json:"members"`
}

type groupHeartbeatResponse struct {
	groupRespBase
	UUID          string           `json:"uuid"`
	State         string           `json:"state"`
	Role          string           `json:"role"`
	Address       string           `json:"address"`
	AppliedSeq    uint64           `json:"applied_seq"`
	Queued        int64            `json:"queued"`
	Stats         groupMemberStats `json:"stats"`
	Leader        string           `json:"leader"`
	LeaderAddr    string           `json:"leader_addr"`
	Primary       string           `json:"primary"`
	SinglePrimary bool             `json:"single_primary"`
	LogSeq        uint64           `json:"log_seq"`
	LastErr       string           `json:"last_err,omitempty"`
}

type groupAppendRequest struct {
	Group         string         `json:"group"`
	Term          uint64         `json:"term"`
	ViewID        int64          `json:"view_id"`
	Leader        string         `json:"leader"`
	LeaderAddr    string         `json:"leader_addr"`
	Primary       string         `json:"primary"`
	SinglePrimary bool           `json:"single_primary"`
	PrevSeq       uint64         `json:"prev_seq"`
	PrevTerm      uint64         `json:"prev_term"`
	Record        groupLogRecord `json:"record"`
}

type groupAppendResponse struct {
	groupRespBase
	Seq        uint64 `json:"seq"`
	LastSeq    uint64 `json:"last_seq"`
	LastTerm   uint64 `json:"last_term"`
	NeedSync   bool   `json:"need_sync,omitempty"`
	Conflict   bool   `json:"conflict,omitempty"`
	AppliedSeq uint64 `json:"applied_seq"`
	Queued     int64  `json:"queued"`
}

type groupCommitRequest struct {
	Group         string            `json:"group"`
	Term          uint64            `json:"term"`
	ViewID        int64             `json:"view_id"`
	Leader        string            `json:"leader"`
	LeaderAddr    string            `json:"leader_addr"`
	Primary       string            `json:"primary"`
	SinglePrimary bool              `json:"single_primary"`
	CommitSeq     uint64            `json:"commit_seq"`
	Members       []groupMemberView `json:"members,omitempty"`
}

type groupCommitResponse struct {
	groupRespBase
	AppliedSeq uint64 `json:"applied_seq"`
	Queued     int64  `json:"queued"`
}

type groupVoteRequest struct {
	Group      string `json:"group"`
	Term       uint64 `json:"term"`
	Candidate  string `json:"candidate"`
	CandidateA string `json:"candidate_addr"`
	ViewID     int64  `json:"view_id"`
	LastSeq    uint64 `json:"last_seq"`
	LastTerm   uint64 `json:"last_term"`
}

type groupVoteResponse struct {
	groupRespBase
	Granted bool   `json:"granted"`
	Leader  string `json:"leader"`
}

type groupViewChangeRequest struct {
	Group         string            `json:"group"`
	Term          uint64            `json:"term"`
	ViewID        int64             `json:"view_id"`
	Leader        string            `json:"leader"`
	LeaderAddr    string            `json:"leader_addr"`
	Primary       string            `json:"primary"`
	SinglePrimary bool              `json:"single_primary"`
	Members       []groupMemberView `json:"members"`
	CommitSeq     uint64            `json:"commit_seq"`
	Reason        string            `json:"reason,omitempty"`
}

type groupViewChangeResponse struct {
	groupRespBase
	LastSeq    uint64 `json:"last_seq"`
	AppliedSeq uint64 `json:"applied_seq"`
	Queued     int64  `json:"queued"`
}

type groupProposeRequest struct {
	Group  string      `json:"group"`
	Origin string      `json:"origin"`
	Keys   []string    `json:"keys,omitempty"`
	Entry  binlogEntry `json:"entry"`
}

type groupProposeResponse struct {
	groupRespBase
	Seq           uint64            `json:"seq"`
	Term          uint64            `json:"term"`
	ViewID        int64             `json:"view_id"`
	CommitSeq     uint64            `json:"commit_seq"`
	Leader        string            `json:"leader"`
	LeaderAddr    string            `json:"leader_addr"`
	Primary       string            `json:"primary"`
	SinglePrimary bool              `json:"single_primary"`
	Record        groupLogRecord    `json:"record"`
	PrevSeq       uint64            `json:"prev_seq"`
	PrevTerm      uint64            `json:"prev_term"`
	Members       []groupMemberView `json:"members,omitempty"`
	NotLeader     bool              `json:"not_leader,omitempty"`
}

type groupInstallLogRequest struct {
	Group         string            `json:"group"`
	Term          uint64            `json:"term"`
	ViewID        int64             `json:"view_id"`
	Leader        string            `json:"leader"`
	LeaderAddr    string            `json:"leader_addr"`
	Primary       string            `json:"primary"`
	SinglePrimary bool              `json:"single_primary"`
	CommitSeq     uint64            `json:"commit_seq"`
	Records       []groupLogRecord  `json:"records"`
	Members       []groupMemberView `json:"members,omitempty"`
}

type groupInstallLogResponse struct {
	groupRespBase
	UUID       string `json:"uuid"`
	LastSeq    uint64 `json:"last_seq"`
	AppliedSeq uint64 `json:"applied_seq"`
	Queued     int64  `json:"queued"`
}

type groupLeaveRequest struct {
	Group  string `json:"group"`
	UUID   string `json:"uuid"`
	Term   uint64 `json:"term"`
	ViewID int64  `json:"view_id"`
	Reason string `json:"reason,omitempty"`
}

type groupExpelRequest struct {
	Group  string `json:"group"`
	UUID   string `json:"uuid"`
	Term   uint64 `json:"term"`
	ViewID int64  `json:"view_id"`
}

type groupExpelResponse struct {
	groupRespBase
	Leader        string            `json:"leader"`
	LeaderAddr    string            `json:"leader_addr"`
	Primary       string            `json:"primary"`
	SinglePrimary bool              `json:"single_primary"`
	ViewID        int64             `json:"view_id"`
	Term          uint64            `json:"term"`
	Members       []groupMemberView `json:"members"`
	NotLeader     bool              `json:"not_leader,omitempty"`
}

type groupControlRequest struct {
	Group         string `json:"group"`
	Op            string `json:"op"`
	UUID          string `json:"uuid,omitempty"`
	SinglePrimary bool   `json:"single_primary,omitempty"`
	HasSingle     bool   `json:"has_single,omitempty"`
	Term          uint64 `json:"term,omitempty"`
	ViewID        int64  `json:"view_id,omitempty"`
}

type groupControlResponse struct {
	groupRespBase
	Leader        string            `json:"leader"`
	LeaderAddr    string            `json:"leader_addr"`
	Primary       string            `json:"primary"`
	SinglePrimary bool              `json:"single_primary"`
	ViewID        int64             `json:"view_id"`
	Term          uint64            `json:"term"`
	Members       []groupMemberView `json:"members"`
	NotLeader     bool              `json:"not_leader,omitempty"`
}

type groupPermitRequest struct {
	Group  string `json:"group"`
	UUID   string `json:"uuid"`
	Term   uint64 `json:"term"`
	ViewID int64  `json:"view_id"`
}

type groupPermitResponse struct {
	groupRespBase
	Granted       bool   `json:"granted"`
	Busy          bool   `json:"busy,omitempty"`
	Epoch         uint64 `json:"epoch,omitempty"`
	CommitSeq     uint64 `json:"commit_seq,omitempty"`
	Leader        string `json:"leader,omitempty"`
	LeaderAddr    string `json:"leader_addr,omitempty"`
	Primary       string `json:"primary,omitempty"`
	SinglePrimary bool   `json:"single_primary,omitempty"`
	Term          uint64 `json:"term,omitempty"`
	ViewID        int64  `json:"view_id,omitempty"`
	NotLeader     bool   `json:"not_leader,omitempty"`
}

type groupPermitReleaseRequest struct {
	Group  string `json:"group"`
	UUID   string `json:"uuid"`
	Epoch  uint64 `json:"epoch"`
	Term   uint64 `json:"term"`
	ViewID int64  `json:"view_id"`
}

type groupStatusRequest struct {
	Group string `json:"group"`
	UUID  string `json:"uuid"`
}

type groupStatusResponse struct {
	groupRespBase
	UUID          string            `json:"uuid"`
	State         string            `json:"state"`
	Role          string            `json:"role"`
	Leader        string            `json:"leader"`
	LeaderAddr    string            `json:"leader_addr"`
	Primary       string            `json:"primary"`
	SinglePrimary bool              `json:"single_primary"`
	Term          uint64            `json:"term"`
	ViewID        int64             `json:"view_id"`
	CommitSeq     uint64            `json:"commit_seq"`
	AppliedSeq    uint64            `json:"applied_seq"`
	Queued        int64             `json:"queued"`
	LogSeq        uint64            `json:"log_seq"`
	Members       []groupMemberView `json:"members"`
	Stats         groupMemberStats  `json:"stats"`
}

type groupExpelNotifyRequest struct {
	Group string `json:"group"`
	UUID  string `json:"uuid"`
}

// ---- node helpers ----

func (c *dbCore) currentGroupNode() *groupNode {
	if c == nil {
		return nil
	}
	c.groupMu.Lock()
	n := c.groupNode
	c.groupMu.Unlock()
	return n
}

func (n *groupNode) setCoreNode(node *groupNode) {
	if n.core == nil {
		return
	}
	n.core.groupMu.Lock()
	n.core.groupNode = node
	n.core.groupMu.Unlock()
}

func (n *groupNode) syncCoreLocked() {
	c := n.core
	if c == nil {
		return
	}
	c.groupMu.Lock()
	c.groupRunning = n.running && n.state != "OFFLINE"
	c.groupPrimary = n.primary
	c.groupViewID = n.viewID
	c.groupSinglePrimary = n.singlePrimary
	c.groupName = n.name
	if c.groupVars == nil {
		c.groupVars = map[string]string{}
	}
	c.groupVars["local_address"] = n.address
	if c.serverUUID == "" {
		c.serverUUID = n.uuid
	}
	c.groupMu.Unlock()
	n.queueGroupPersistLocked()
}

func (n *groupNode) selfMemberLocked() *groupMember {
	m := n.members[n.uuid]
	if m == nil {
		m = &groupMember{UUID: n.uuid, Host: n.host, Port: n.port, Address: n.address, State: n.state, Role: n.role}
		if n.members == nil {
			n.members = map[string]*groupMember{}
		}
		n.members[n.uuid] = m
		if n.indexOfOrderLocked(n.uuid) < 0 {
			n.order = append(n.order, n.uuid)
		}
	}
	m.Host = n.host
	m.Port = n.port
	m.Address = n.address
	if m.State == "" {
		m.State = n.state
	}
	return m
}

func (n *groupNode) indexOfOrderLocked(uuid string) int {
	for i, u := range n.order {
		if u == uuid {
			return i
		}
	}
	return -1
}

func (n *groupNode) memberViewLocked(m *groupMember) groupMemberView {
	return groupMemberView{
		UUID: m.UUID, Host: m.Host, Port: m.Port, Address: m.Address,
		State: m.State, Role: m.Role, JoinSeq: m.JoinSeq, ViewID: m.ViewID,
		Stats: m.Stats, AppliedSeq: m.appliedSeq, Queued: m.queued,
	}
}

func (n *groupNode) membersViewLocked() []groupMemberView {
	order := append([]string(nil), n.order...)
	sort.Strings(order)
	out := make([]groupMemberView, 0, len(n.members))
	for _, u := range order {
		if m := n.members[u]; m != nil {
			out = append(out, n.memberViewLocked(m))
		}
	}
	return out
}

func groupMemberFromView(v groupMemberView) *groupMember {
	return &groupMember{UUID: v.UUID, Host: v.Host, Port: v.Port, Address: v.Address,
		State: v.State, Role: v.Role, JoinSeq: v.JoinSeq, ViewID: v.ViewID, Stats: v.Stats,
		appliedSeq: v.AppliedSeq, queued: v.Queued}
}

func (n *groupNode) applyMemberViewsLocked(views []groupMemberView) {
	if len(views) == 0 {
		return
	}
	old := n.members
	next := make(map[string]*groupMember, len(views))
	order := make([]string, 0, len(views))
	for _, v := range views {
		m := groupMemberFromView(v)
		if v.UUID == n.uuid {
			// Preserve locally tracked state and stats for the local member,
			// but adopt authoritative role/view changes from the leader.
			if cur := old[n.uuid]; cur != nil {
				cur.Host = v.Host
				cur.Port = v.Port
				cur.Address = v.Address
				cur.Role = v.Role
				cur.JoinSeq = v.JoinSeq
				cur.ViewID = v.ViewID
				if cur.State == "" {
					cur.State = v.State
				} else if v.State == "ONLINE" || v.State == "OFFLINE" || v.State == "ERROR" || cur.State != "ONLINE" {
					cur.State = v.State
				}
				m = cur
			} else {
				m.State = n.state
				m.Role = n.role
			}
		}
		next[v.UUID] = m
		order = append(order, v.UUID)
	}
	if self := next[n.uuid]; self == nil {
		// Keep local member presence; leader views may briefly omit us only if
		// we are being removed.
		n.removed = true
		n.state = "OFFLINE"
		n.role = ""
	} else {
		n.state = self.State
		n.role = self.Role
		self.appliedSeq = n.appliedSeq
	}
	n.members = next
	n.order = order
}

func (n *groupNode) leaveLocked() {
	oldMembers := n.members
	n.members = map[string]*groupMember{n.uuid: n.selfMemberLocked()}
	n.order = []string{n.uuid}
	_ = oldMembers
}

func (n *groupNode) recomputeRolesLocked() {
	if n.singlePrimary && n.leader == "" {
		n.primary = ""
		for _, m := range n.members {
			m.Role = ""
		}
		if self := n.members[n.uuid]; self != nil {
			n.state = self.State
			n.role = self.Role
		}
		return
	}
	if n.singlePrimary {
		cur := n.members[n.primary]
		if cur == nil || cur.State != "ONLINE" {
			var candidates []string
			for u, m := range n.members {
				if m.State == "ONLINE" {
					candidates = append(candidates, u)
				}
			}
			sort.Strings(candidates)
			if len(candidates) > 0 {
				n.primary = candidates[0]
			} else {
				n.primary = ""
			}
		}
		for u, m := range n.members {
			if m.State == "ONLINE" && u == n.primary {
				m.Role = "PRIMARY"
			} else if m.State == "ONLINE" {
				m.Role = "SECONDARY"
			} else {
				m.Role = ""
			}
		}
	} else {
		n.primary = ""
		for _, m := range n.members {
			if m.State == "ONLINE" {
				m.Role = "PRIMARY"
			} else {
				m.Role = ""
			}
		}
	}
	if self := n.members[n.uuid]; self != nil {
		n.state = self.State
		n.role = self.Role
	}
}

func (n *groupNode) quorumSizeLocked() int {
	if len(n.members) == 0 {
		return 1
	}
	return len(n.members)/2 + 1
}

func (n *groupNode) onlineCountLocked() int {
	c := 0
	for _, m := range n.members {
		if m.State == "ONLINE" {
			c++
		}
	}
	return c
}

func (n *groupNode) hasQuorumLocked() bool {
	return n.onlineCountLocked() >= n.quorumSizeLocked()
}

func (n *groupNode) expelTimeout() time.Duration {
	c := n.core
	if c == nil {
		return 5 * time.Second
	}
	c.groupMu.Lock()
	v := c.groupVars["member_expel_timeout"]
	c.groupMu.Unlock()
	if v != "" {
		if sec, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil && sec > 0 {
			return time.Duration(sec) * time.Second
		}
	}
	return 5 * time.Second
}

func (n *groupNode) lastLogTermLocked() uint64 {
	if len(n.log) == 0 {
		return 0
	}
	return n.log[len(n.log)-1].Term
}

func (n *groupNode) leaderAddrLocked() string {
	if n.leader == n.uuid {
		return n.address
	}
	if n.leaderAddr != "" {
		return n.leaderAddr
	}
	if m := n.members[n.leader]; m != nil {
		return m.Address
	}
	return ""
}

func (n *groupNode) peerAddressesLocked(includeStates map[string]bool) []string {
	var out []string
	for _, u := range n.order {
		if u == n.uuid {
			continue
		}
		m := n.members[u]
		if m == nil || m.Address == "" {
			continue
		}
		if includeStates == nil || includeStates[m.State] {
			out = append(out, m.Address)
		}
	}
	return out
}

func (n *groupNode) snapshotLocked() groupMemberSnapshot {
	snap := groupMemberSnapshot{
		Name: n.name, UUID: n.uuid, Address: n.address, SinglePrimary: n.singlePrimary,
		ViewID: n.viewID, Primary: n.primary, MemberCount: len(n.members), GroupFound: n.running,
	}
	if self := n.members[n.uuid]; self != nil {
		snap.State = self.State
		snap.Role = self.Role
		snap.Address = self.Address
		if snap.State == "" {
			snap.State = n.state
		}
		if snap.Role == "" {
			snap.Role = n.role
		}
	}
	if snap.State == "" {
		snap.State = n.state
	}
	if snap.Role == "" {
		snap.Role = n.role
	}
	return snap
}

func (n *groupNode) enqueueCommitted() {
	n.enqueueMu.Lock()
	defer n.enqueueMu.Unlock()
	n.mu.Lock()
	if !n.running || n.applyCh == nil || n.applyStop == nil {
		n.mu.Unlock()
		return
	}
	target := n.commitSeq
	if target > uint64(len(n.log)) {
		target = uint64(len(n.log))
	}
	if n.queuedSeq > target {
		n.queuedSeq = target
	}
	var recs []groupLogRecord
	for s := n.queuedSeq; s < target; s++ {
		recs = append(recs, n.log[s])
	}
	n.queuedSeq = target
	ch := n.applyCh
	stop := n.applyStop
	if self := n.members[n.uuid]; self != nil && n.leader == n.uuid {
		self.queued = int64(len(ch)) + int64(len(recs))
	}
	n.mu.Unlock()
	for _, rec := range recs {
		select {
		case ch <- rec:
		case <-stop:
			return
		case <-n.stopCh:
			return
		}
	}
}

func (n *groupNode) startApplyWorker() {
	n.applyCh = make(chan groupLogRecord, groupApplyQueueSize)
	n.applyStop = make(chan struct{})
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		for {
			select {
			case <-n.applyStop:
				return
			case <-n.stopCh:
				return
			case rec, ok := <-n.applyCh:
				if !ok {
					return
				}
				invokeGroupApplyHook(n.uuid, rec.Seq)
				err := n.applyRecord(rec)
				n.mu.Lock()
				if rec.Seq > n.appliedSeq {
					n.appliedSeq = rec.Seq
				}
				if self := n.members[n.uuid]; self != nil {
					self.appliedSeq = n.appliedSeq
					if rec.Entry.GTID != "" {
						self.Stats.LastConflictFree = int64(rec.Seq)
					}
					if rec.Origin == n.uuid {
						self.Stats.LocalProposed++
					} else if err == nil {
						self.Stats.RemoteApplied++
					}
				}
				n.syncCoreLocked()
				n.mu.Unlock()
				if err != nil {
					n.mu.Lock()
					n.lastApplyErr = err.Error()
					if self := n.members[n.uuid]; self != nil {
						self.Stats.Conflicts++
					}
					n.mu.Unlock()
				}
				n.mu.Lock()
				if n.leader == n.uuid && len(n.members) > 0 {
					// no-op; heartbeat reports appliedSeq
				}
				n.mu.Unlock()
			}
		}
	}()
}

func (n *groupNode) applyRecord(rec groupLogRecord) error {
	if strings.TrimSpace(rec.Entry.GTID) == "" && strings.TrimSpace(rec.Entry.SQL) == "" && len(rec.Entry.Rows) == 0 {
		return nil // noop/control record
	}
	root := n.dbRoot
	if root == nil {
		return nil
	}
	// Skip entries already executed on this member (own writes and recovery).
	if rec.Origin == n.uuid {
		return nil
	}
	if rec.Entry.GTID != "" {
		if executed := root.currentExecutedGTIDs(); executed.containsGTID(rec.Entry.GTID) {
			return nil
		}
	}
	applyDB, err := root.ensureGroupApplySession()
	if err != nil {
		return err
	}
	return applyGroupEntryToDB(applyDB, rec.Entry, n.core)
}

func (root *DB) ensureGroupApplySession() (*DB, error) {
	root.core.groupMu.Lock()
	applyDB := root.core.groupApplyDB
	root.core.groupMu.Unlock()
	if applyDB != nil {
		return applyDB, nil
	}
	cand := root.newSessionLocked()
	cand.replicaApplying = true
	root.core.groupMu.Lock()
	if root.core.groupApplyDB == nil {
		root.core.groupApplyDB = cand
		applyDB = cand
	} else {
		applyDB = root.core.groupApplyDB
	}
	root.core.groupMu.Unlock()
	return applyDB, nil
}

func applyGroupEntryToDB(db *DB, entry binlogEntry, core *dbCore) error {
	if len(entry.Rows) > 0 {
		berr := db.withTxnStateLock(func() error { return db.BeginTransaction() })
		if berr != nil {
			return berr
		}
		b := newMySQLBinlogBuilder()
		b.dbName = baseDirName(db.dir)
		b.checksum = false
		ts := uint32(entry.TS)
		if ts == 0 {
			ts = uint32(time.Now().Unix())
		}
		dec := newBinlogStreamDecoder()
		dec.checksumAlg = 0
		cache := map[string][]mysqlRowCol{}
		var changes []binlogRowChangeDecoded
		for _, ev := range b.eventsForEntry(entry, ts, cache) {
			_, ch, derr := dec.DecodeForReplica(ev.data)
			if derr != nil {
				_ = db.withTxnStateLock(func() error { return db.RollbackTransaction() })
				return derr
			}
			changes = append(changes, ch...)
		}
		if aerr := applyRowChangesToDB(db, changes); aerr != nil {
			_ = db.withTxnStateLock(func() error { return db.RollbackTransaction() })
			return aerr
		}
		cerr := db.withTxnStateLock(func() error { return db.CommitTransaction() })
		if cerr != nil {
			return cerr
		}
	} else if strings.TrimSpace(entry.SQL) != "" {
		if err := db.replicaExecSQL(entry.SQL); err != nil {
			return err
		}
	}
	if entry.GTID != "" && core != nil {
		core.binlogMu.Lock()
		if core.gtidExecuted == nil {
			core.gtidExecuted = newGTIDSet()
		}
		_ = core.gtidExecuted.addGTID(entry.GTID)
		core.appendGTIDJournalLocked(db.dir, entry.GTID)
		core.binlogMu.Unlock()
	}
	return nil
}

func (n *groupNode) stop() {
	n.stopOnce.Do(func() {
		n.mu.Lock()
		n.running = false
		n.state = "OFFLINE"
		n.role = ""
		n.syncCoreLocked()
		stop := n.stopCh
		ln := n.listener
		n.listener = nil
		n.mu.Unlock()
		if stop != nil {
			close(stop)
		}
		if ln != nil {
			_ = ln.Close()
		}
		n.mu.Lock()
		if n.applyStop != nil {
			select {
			case <-n.applyStop:
			default:
				close(n.applyStop)
			}
		}
		n.mu.Unlock()
		n.setCoreNode(nil)
		n.flushGroupPersist()
		if n.core != nil {
			n.core.groupMu.Lock()
			n.core.groupRunning = false
			n.core.groupApplyDB = nil
			n.core.groupMu.Unlock()
		}
		// When STOP GROUP_REPLICATION runs under db.mu (SQL execution), waiting
		// for an in-flight applier that needs db.mu would deadlock. Wait
		// synchronously only when the DB lock is free; otherwise let the worker
		// finish asynchronously after the caller releases the lock.
		if n.dbRoot != nil && n.dbRoot.mu.TryLock() {
			n.dbRoot.mu.Unlock()
			n.wg.Wait()
		} else {
			go n.wg.Wait()
		}
	})
}

// ---- join / start ----

func groupStateMarkerPath(dir string) string {
	return filepath.Join(dir, "group_replication.state")
}

func writeGroupStateMarker(dir, group, uuid string) {
	if dir == "" {
		return
	}
	_ = atomicWriteFile(groupStateMarkerPath(dir), []byte(group+"\n"+uuid+"\n"))
}

func groupHadStateMarker(dir string) bool {
	if dir == "" {
		return false
	}
	_, err := os.Stat(groupStateMarkerPath(dir))
	return err == nil
}

func groupLogStatePath(dir string) string {
	return filepath.Join(dir, "group_replication.log")
}

type groupPersistState struct {
	Group      string           `json:"group"`
	UUID       string           `json:"uuid"`
	Term       uint64           `json:"term"`
	ViewID     int64            `json:"view_id"`
	CommitSeq  uint64           `json:"commit_seq"`
	AppliedSeq uint64           `json:"applied_seq"`
	Log        []groupLogRecord `json:"log"`
}

func (n *groupNode) queueGroupPersistLocked() {
	if n == nil || n.dbRoot == nil || n.dbRoot.dir == "" || !n.running || n.removed {
		return
	}
	lastSeq, lastTerm, lastOrigin, lastGTID := uint64(0), uint64(0), "", ""
	if len(n.log) > 0 {
		e := n.log[len(n.log)-1]
		lastSeq, lastTerm, lastOrigin, lastGTID = e.Seq, e.Term, e.Origin, e.Entry.GTID
	}
	key := fmt.Sprintf("%d|%d|%d|%d|%d|%d|%s|%s", n.term, n.viewID, n.commitSeq, len(n.log), lastSeq, lastTerm, lastOrigin, lastGTID)
	if key == n.lastPersistKey {
		return
	}
	n.lastPersistKey = key
	n.persistQueuedGen++
	st := &groupPersistState{
		Group: n.name, UUID: n.uuid, Term: n.term, ViewID: n.viewID,
		CommitSeq: n.commitSeq, AppliedSeq: n.appliedSeq,
		Log: append([]groupLogRecord(nil), n.log...),
	}
	n.persistQueued = st
	if n.persistCh != nil {
		select {
		case n.persistCh <- struct{}{}:
		default:
		}
	}
}

func (n *groupNode) flushGroupPersist() {
	if n == nil || n.dbRoot == nil || n.dbRoot.dir == "" {
		return
	}
	n.persistMu.Lock()
	defer n.persistMu.Unlock()
	n.mu.Lock()
	if n.persistQueued == nil || n.persistQueuedGen <= n.persistWrittenGen {
		n.mu.Unlock()
		return
	}
	st := n.persistQueued
	gen := n.persistQueuedGen
	n.mu.Unlock()
	b, err := json.Marshal(st)
	if err != nil {
		return
	}
	if err := atomicWriteFile(groupLogStatePath(n.dbRoot.dir), b); err != nil {
		return
	}
	n.mu.Lock()
	if gen > n.persistWrittenGen {
		n.persistWrittenGen = gen
	}
	n.mu.Unlock()
}

func (n *groupNode) startPersistWorker() {
	if n.persistCh == nil {
		n.persistCh = make(chan struct{}, 1)
	}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		for {
			select {
			case <-n.persistCh:
				n.flushGroupPersist()
			case <-n.stopCh:
				n.flushGroupPersist()
				return
			}
		}
	}()
}

func readGroupPersistState(dir, group, uuid string) (*groupPersistState, bool) {
	if dir == "" {
		return nil, false
	}
	b, err := os.ReadFile(groupLogStatePath(dir))
	if err != nil {
		return nil, false
	}
	var st groupPersistState
	if err := json.Unmarshal(b, &st); err != nil {
		return nil, false
	}
	if !strings.EqualFold(st.Group, group) || !strings.EqualFold(st.UUID, uuid) {
		return nil, false
	}
	return &st, true
}

func (db *DB) groupJoin() error {
	name, uuid, localAddr, seedsStr, single := groupCoreState(db)
	root := dbRootOf(db)
	if root == nil {
		root = db
	}
	host, port := groupAddressHostPort(localAddr)
	addr := net.JoinHostPort(host, strconv.FormatInt(port, 10))
	seeds := parseGroupSeeds(seedsStr)

	persistedState, hasPersistedState := readGroupPersistState(db.dir, name, uuid)
	node := &groupNode{
		dbRoot: root, core: db.core,
		name: name, uuid: uuid, host: host, port: port, address: addr,
		seeds: seeds, singlePrimary: single,
		state: "RECOVERING", members: map[string]*groupMember{},
		uncommittedKeys: map[string]uint64{},
		persistCh:       make(chan struct{}, 1),
		stopCh:          make(chan struct{}),
		lastLeaderSeen:  time.Now(),
	}
	if hasPersistedState && persistedState != nil {
		node.term = persistedState.Term
		node.viewID = persistedState.ViewID
		node.log = append([]groupLogRecord(nil), persistedState.Log...)
		node.commitSeq = persistedState.CommitSeq
		if node.commitSeq > uint64(len(node.log)) {
			node.commitSeq = uint64(len(node.log))
		}
		node.appliedSeq = persistedState.AppliedSeq
		if node.appliedSeq > uint64(len(node.log)) {
			node.appliedSeq = uint64(len(node.log))
		}
	}
	node.selfMemberLocked()
	node.syncCoreLocked()
	node.setCoreNode(node)
	if err := node.listenAndServe(); err != nil {
		node.stop()
		return err
	}
	node.startApplyWorker()

	// Try configured seeds other than ourselves.
	ownAddr := node.address
	var otherSeeds []string
	ownInSeeds := len(seeds) == 0
	for _, s := range seeds {
		sh, sp := groupAddressHostPort(s)
		sa := net.JoinHostPort(sh, strconv.FormatInt(sp, 10))
		if sa == ownAddr {
			ownInSeeds = true
			continue
		}
		otherSeeds = append(otherSeeds, sa)
	}
	hadState := groupHadStateMarker(db.dir)
	tryJoinSeeds := func() (*groupJoinResponse, error) {
		var lastErr error
		for _, seed := range otherSeeds {
			req := groupJoinRequest{
				Group: name, UUID: uuid, Host: host, Port: port, Address: addr,
				Seeds: seeds, SinglePrimary: single,
			}
			var resp groupJoinResponse
			if err := groupSendRPC(seed, groupMsgJoin, req, &resp, 2*time.Second); err != nil {
				lastErr = err
				continue
			}
			if !resp.OK {
				lastErr = groupRPCErrorFromResp(resp.groupRespBase)
				continue
			}
			return &resp, nil
		}
		return nil, lastErr
	}
	joinResp, lastErr := tryJoinSeeds()
	if joinResp == nil && len(otherSeeds) > 0 && (hadState || !ownInSeeds) {
		// A previously joined member (or a member whose seeds omit itself) must
		// wait for an existing group rather than forking a solo group while the
		// survivors are electing a leader.
		waitLimit := 2 * time.Second
		if hadState {
			waitLimit = 8 * time.Second
		}
		deadline := time.Now().Add(waitLimit)
		for joinResp == nil && time.Now().Before(deadline) {
			select {
			case <-node.stopCh:
				joinResp = nil
			default:
			}
			if n := node.sleepStopping(150 * time.Millisecond); n {
				break
			}
			var jerr error
			joinResp, jerr = tryJoinSeeds()
			if jerr != nil {
				lastErr = jerr
			}
		}
	}
	if joinResp == nil && len(otherSeeds) > 0 && (hadState || !ownInSeeds) {
		node.stop()
		_ = lastErr
		return &mysqlDiagnosticError{code: 3096, state: "HY000", message: "The server is not configured properly to be an active member of the group. Please see more details on error log."}
	}

	if joinResp == nil {
		// Restarted single-node (or seedless) member: restore consensus log,
		// term/view and applied watermarks from disk instead of starting empty.
		if hasPersistedState && persistedState != nil && len(otherSeeds) == 0 && len(persistedState.Log) > 0 {
			node.mu.Lock()
			node.running = true
			node.state = "ONLINE"
			if node.term == 0 {
				node.term = 1
			}
			if node.viewID == 0 {
				node.viewID = 1
			}
			node.leader = uuid
			node.leaderAddr = addr
			node.singlePrimary = single
			if node.singlePrimary {
				node.primary = uuid
			}
			node.joinSeq = 1
			self := node.selfMemberLocked()
			self.State = "ONLINE"
			self.JoinSeq = 1
			self.ViewID = node.viewID
			self.lastSeen = time.Now()
			node.members = map[string]*groupMember{uuid: self}
			node.order = []string{uuid}
			node.recomputeRolesLocked()
			node.lastHeartbeatSent = time.Time{}
			node.syncCoreLocked()
			node.mu.Unlock()
			writeGroupStateMarker(db.dir, name, uuid)
			node.startMaintenanceLoops()
			return nil
		}
		// Bootstrap a new group as the founder.
		node.mu.Lock()
		node.running = true
		node.state = "ONLINE"
		node.term = 1
		node.viewID = 1
		node.leader = uuid
		node.leaderAddr = addr
		node.singlePrimary = single
		if node.singlePrimary {
			node.primary = uuid
		}
		node.joinSeq = 1
		self := node.selfMemberLocked()
		self.State = "ONLINE"
		self.JoinSeq = 1
		self.ViewID = 1
		self.lastSeen = time.Now()
		node.members = map[string]*groupMember{uuid: self}
		node.order = []string{uuid}
		node.recomputeRolesLocked()
		node.lastHeartbeatSent = time.Time{}
		node.syncCoreLocked()
		node.mu.Unlock()
		writeGroupStateMarker(db.dir, name, uuid)
		node.startMaintenanceLoops()
		return nil
	}

	// Joining an existing group: populate membership/log and recover committed
	// records before transitioning to ONLINE.
	node.mu.Lock()
	node.running = true
	node.term = joinResp.Term
	node.viewID = joinResp.ViewID
	node.leader = joinResp.Leader
	node.leaderAddr = joinResp.LeaderAddr
	node.primary = joinResp.Primary
	node.singlePrimary = joinResp.SinglePrimary
	node.log = append([]groupLogRecord(nil), joinResp.Log...)
	node.commitSeq = joinResp.CommitSeq
	if node.commitSeq > uint64(len(node.log)) {
		node.commitSeq = uint64(len(node.log))
	}
	node.queuedSeq = 0
	node.appliedSeq = 0
	node.members = map[string]*groupMember{}
	node.order = nil
	node.applyMemberViewsLocked(joinResp.Members)
	if self := node.members[uuid]; self != nil {
		self.State = "RECOVERING"
		self.Role = ""
		self.Host = host
		self.Port = port
		self.Address = addr
	}
	node.state = "RECOVERING"
	node.role = ""
	node.lastLeaderSeen = time.Now()
	node.syncCoreLocked()
	node.mu.Unlock()
	node.enqueueCommitted()
	node.startMaintenanceLoops()
	node.wg.Add(1)
	go func() {
		defer node.wg.Done()
		node.completeJoinRecovery(joinResp.LeaderAddr)
	}()
	return nil
}

func (n *groupNode) sleepStopping(d time.Duration) bool {
	select {
	case <-n.stopCh:
		return true
	case <-time.After(d):
		return false
	}
}

func (n *groupNode) completeJoinRecovery(leaderAddr string) {
	deadline := time.Now().Add(10 * time.Second)
	for {
		n.mu.Lock()
		done := n.appliedSeq >= n.commitSeq
		state := n.state
		n.mu.Unlock()
		if done {
			break
		}
		if state != "RECOVERING" || time.Now().After(deadline) {
			break
		}
		if n.sleepStopping(15 * time.Millisecond) {
			return
		}
	}
	for attempt := 0; attempt < 8; attempt++ {
		if n.removed {
			return
		}
		select {
		case <-n.stopCh:
			return
		default:
		}
		n.mu.Lock()
		addr := n.leaderAddrLocked()
		term := n.term
		view := n.viewID
		n.mu.Unlock()
		if addr == "" {
			addr = leaderAddr
		}
		if addr == "" {
			if n.sleepStopping(50 * time.Millisecond) {
				return
			}
			continue
		}
		req := groupJoinReadyRequest{Group: n.name, UUID: n.uuid, Address: n.address, Term: term, ViewID: view}
		var resp groupJoinReadyResponse
		if err := groupSendRPC(addr, groupMsgJoinReady, req, &resp, time.Second); err == nil && resp.OK {
			n.mu.Lock()
			n.term = resp.Term
			if resp.ViewID > n.viewID {
				n.viewID = resp.ViewID
			}
			n.leader = resp.Leader
			n.leaderAddr = resp.LeaderAddr
			n.primary = resp.Primary
			n.singlePrimary = resp.SinglePrimary
			if resp.CommitSeq > n.commitSeq && resp.CommitSeq <= uint64(len(n.log)) {
				n.commitSeq = resp.CommitSeq
			}
			n.applyMemberViewsLocked(resp.Members)
			if self := n.members[n.uuid]; self != nil {
				self.State = resp.SelfState
				self.Role = resp.SelfRole
			}
			if resp.SelfState == "" {
				resp.SelfState = "ONLINE"
			}
			n.state = resp.SelfState
			if n.state == "" {
				n.state = "ONLINE"
			}
			n.role = resp.SelfRole
			if self := n.members[n.uuid]; self != nil {
				self.State = n.state
				self.Role = n.role
			}
			n.lastLeaderSeen = time.Now()
			n.syncCoreLocked()
			n.mu.Unlock()
			if n.dbRoot != nil {
				writeGroupStateMarker(n.dbRoot.dir, n.name, n.uuid)
			}
			n.enqueueCommitted()
			return
		}
		if n.sleepStopping(100 * time.Millisecond) {
			return
		}
	}
}

func (n *groupNode) startMaintenanceLoops() {
	n.startPersistWorker()
	n.wg.Add(2)
	go func() {
		defer n.wg.Done()
		n.heartbeatLoop()
	}()
	go func() {
		defer n.wg.Done()
		n.maintenanceLoop()
	}()
}

func (n *groupNode) heartbeatLoop() {
	ticker := time.NewTicker(groupHeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
		}
		n.mu.Lock()
		if !n.running || n.state != "ONLINE" || n.leader != n.uuid {
			n.mu.Unlock()
			continue
		}
		if !n.lastHeartbeatSent.IsZero() && time.Since(n.lastHeartbeatSent) < groupHeartbeatInterval/2 {
			n.mu.Unlock()
			continue
		}
		term := n.term
		view := n.viewID
		primary := n.primary
		single := n.singlePrimary
		commit := n.commitSeq
		leaderAddr := n.address
		members := n.membersViewLocked()
		var peers []string
		for _, u := range n.order {
			if u == n.uuid {
				continue
			}
			m := n.members[u]
			if m == nil || m.Address == "" {
				continue
			}
			if m.State == "ONLINE" || m.State == "RECOVERING" || m.State == "UNREACHABLE" {
				peers = append(peers, m.Address)
			}
		}
		n.lastHeartbeatSent = time.Now()
		n.mu.Unlock()

		req := groupHeartbeatRequest{
			Group: n.name, Term: term, ViewID: view, Leader: n.uuid, LeaderAddr: leaderAddr,
			Primary: primary, SinglePrimary: single, CommitSeq: commit, Members: members,
		}
		var wg sync.WaitGroup
		for _, addr := range peers {
			wg.Add(1)
			go func(addr string) {
				defer wg.Done()
				var resp groupHeartbeatResponse
				if err := groupSendRPC(addr, groupMsgHeartbeat, req, &resp, groupRPCTimeout); err != nil || !resp.OK {
					return
				}
				n.mu.Lock()
				if n.leader != n.uuid || n.term != term {
					n.mu.Unlock()
					return
				}
				if resp.Term > n.term {
					n.stepDownLocked(resp.Term, resp.Leader, resp.LeaderAddr)
					n.mu.Unlock()
					return
				}
				m := n.members[resp.UUID]
				if m == nil {
					n.mu.Unlock()
					return
				}
				m.lastSeen = time.Now()
				if resp.AppliedSeq > m.appliedSeq {
					m.appliedSeq = resp.AppliedSeq
				}
				m.queued = resp.Queued
				if resp.UUID != n.uuid {
					m.Stats.RemoteApplied = resp.Stats.RemoteApplied
					m.Stats.RemoteInQueue = resp.Stats.RemoteInQueue
					m.Stats.LocalProposed = resp.Stats.LocalProposed
					m.Stats.Conflicts = resp.Stats.Conflicts
					m.Stats.Checked = resp.Stats.Checked
					m.Stats.Validating = resp.Stats.Validating
					m.Stats.LastConflictFree = resp.Stats.LastConflictFree
					m.Stats.LocalRollback = resp.Stats.LocalRollback
				}
				needSync := m.State == "ONLINE" && resp.LogSeq < uint64(len(n.log))
				n.mu.Unlock()
				if needSync {
					n.syncLogToPeer(addr)
				}
			}(addr)
		}
		wg.Wait()
	}
}

func (n *groupNode) stepDownLocked(newTerm uint64, leader, leaderAddr string) {
	if newTerm > n.term {
		n.term = newTerm
	}
	if leader == n.uuid {
		return
	}
	n.leader = leader
	n.leaderAddr = leaderAddr
	n.electionInProgress = false
	n.lastLeaderSeen = time.Now()
	n.recomputeRolesLocked()
	n.syncCoreLocked()
}

func (n *groupNode) maintenanceLoop() {
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
		}
		now := time.Now()
		n.mu.Lock()
		if !n.running || n.removed || n.state != "ONLINE" {
			n.mu.Unlock()
			continue
		}
		if n.leader == n.uuid {
			expel := n.expelTimeout()
			var failed []string
			for u, m := range n.members {
				if u == n.uuid || m.State != "ONLINE" {
					continue
				}
				if !m.lastSeen.IsZero() && now.Sub(m.lastSeen) > expel {
					failed = append(failed, u)
				}
			}
			if len(failed) > 0 && n.hasQuorumLocked() {
				for _, u := range failed {
					if m := n.members[u]; m != nil {
						m.State = "UNREACHABLE"
						m.Role = ""
					}
				}
				n.viewID++
				n.recomputeRolesLocked()
				view := n.viewChangeRequestLocked("member_unreachable")
				n.syncCoreLocked()
				n.mu.Unlock()
				n.broadcastViewChange(view, 1)
				continue
			}
			n.mu.Unlock()
			continue
		}
		// Follower: check leader liveness and start election if needed.
		missing := n.leader == "" || now.Sub(n.lastLeaderSeen) > groupElectionTimeout
		if missing && !n.electionInProgress && now.Sub(n.lastElectionTry) > groupElectionTimeout {
			n.electionInProgress = true
			n.lastElectionTry = now
			n.mu.Unlock()
			n.wg.Add(1)
			go func() {
				defer n.wg.Done()
				n.runElection()
			}()
			continue
		}
		n.mu.Unlock()
	}
}

func (n *groupNode) runElection() {
	if j := rand.Intn(220); j > 0 {
		if n.sleepStopping(time.Duration(j) * time.Millisecond) {
			n.mu.Lock()
			n.electionInProgress = false
			n.mu.Unlock()
			return
		}
	}
	n.mu.Lock()
	if !n.running || n.removed || n.state != "ONLINE" || n.leader == n.uuid {
		n.electionInProgress = false
		n.mu.Unlock()
		return
	}
	if n.leader != "" && time.Since(n.lastLeaderSeen) < groupElectionTimeout {
		n.electionInProgress = false
		n.mu.Unlock()
		return
	}
	n.term++
	term := n.term
	n.voteFor = n.uuid
	n.leader = ""
	n.leaderAddr = ""
	lastSeq := uint64(len(n.log))
	lastTerm := n.lastLogTermLocked()
	needed := n.quorumSizeLocked()
	var peers []string
	for _, u := range n.order {
		if u == n.uuid {
			continue
		}
		m := n.members[u]
		if m != nil && m.Address != "" && (m.State == "ONLINE" || m.State == "UNREACHABLE") {
			peers = append(peers, m.Address)
		}
	}
	n.mu.Unlock()

	votes := 1
	var vmu sync.Mutex
	var higherTerm uint64
	var wg sync.WaitGroup
	for _, addr := range peers {
		wg.Add(1)
		go func(addr string) {
			defer wg.Done()
			req := groupVoteRequest{Group: n.name, Term: term, Candidate: n.uuid, CandidateA: n.address,
				ViewID: 0, LastSeq: lastSeq, LastTerm: lastTerm}
			var resp groupVoteResponse
			if err := groupSendRPC(addr, groupMsgVote, req, &resp, groupRPCTimeout); err != nil || !resp.OK {
				return
			}
			vmu.Lock()
			if resp.Term > higherTerm {
				higherTerm = resp.Term
			}
			if resp.Granted {
				votes++
			}
			vmu.Unlock()
		}(addr)
	}
	wg.Wait()

	n.mu.Lock()
	if higherTerm > n.term {
		n.term = higherTerm
		n.electionInProgress = false
		n.lastLeaderSeen = time.Now()
		n.mu.Unlock()
		return
	}
	if n.term != term || !n.running || n.state != "ONLINE" {
		n.electionInProgress = false
		n.mu.Unlock()
		return
	}
	if votes < needed {
		n.electionInProgress = false
		n.lastLeaderSeen = time.Now()
		n.mu.Unlock()
		return
	}
	n.mu.Unlock()
	n.becomeLeader(term)
}

func (n *groupNode) becomeLeader(term uint64) {
	n.consensusMu.Lock()
	defer n.consensusMu.Unlock()
	n.mu.Lock()
	if n.term != term || !n.running || n.removed || n.state != "ONLINE" {
		n.electionInProgress = false
		n.mu.Unlock()
		return
	}
	n.leader = n.uuid
	n.leaderAddr = n.address
	n.viewID++
	n.voteFor = ""
	n.electionInProgress = false
	now := time.Now()
	for u, m := range n.members {
		if u != n.uuid && m.State == "ONLINE" && m.lastSeen.IsZero() {
			m.lastSeen = now
		}
	}
	if n.singlePrimary {
		n.primary = n.uuid
	}
	n.recomputeRolesLocked()
	view := n.viewChangeRequestLocked("leader_election")
	records := append([]groupLogRecord(nil), n.log...)
	commit := n.commitSeq
	var peers []string
	for _, u := range n.order {
		if u == n.uuid {
			continue
		}
		if m := n.members[u]; m != nil && m.Address != "" && m.State == "ONLINE" {
			peers = append(peers, m.Address)
		}
	}
	n.syncCoreLocked()
	n.mu.Unlock()

	// Reconcile followers with our log, then commit a no-op in the new term so
	// any previously replicated entries become committed.
	var wg sync.WaitGroup
	for _, addr := range peers {
		wg.Add(1)
		go func(addr string) {
			defer wg.Done()
			req := groupInstallLogRequest{
				Group: n.name, Term: term, ViewID: view.ViewID, Leader: n.uuid, LeaderAddr: n.address,
				Primary: view.Primary, SinglePrimary: view.SinglePrimary, CommitSeq: commit,
				Records: records, Members: view.Members,
			}
			var resp groupInstallLogResponse
			if err := groupSendRPC(addr, groupMsgInstallLog, req, &resp, 2*time.Second); err == nil && resp.OK {
				n.mu.Lock()
				if m := n.members[resp.UUID]; m != nil {
					m.lastSeen = time.Now()
				}
				n.mu.Unlock()
			}
		}(addr)
	}
	wg.Wait()
	n.broadcastViewChange(view, 1)
	n.leaderProposeInternalLocked(binlogEntry{}, nil, n.uuid, true)
}

func (n *groupNode) voteRequestPeer(addr string, term uint64, view int64) (bool, uint64) {
	req := groupVoteRequest{Group: n.name, Term: term, Candidate: n.uuid, CandidateA: n.address,
		ViewID: view, LastSeq: uint64(len(n.log)), LastTerm: n.lastLogTermLocked()}
	var resp groupVoteResponse
	if err := groupSendRPC(addr, groupMsgVote, req, &resp, groupRPCTimeout); err != nil || !resp.OK {
		return false, 0
	}
	return resp.Granted, resp.Term
}

func (n *groupNode) viewChangeRequestLocked(reason string) groupViewChangeRequest {
	return groupViewChangeRequest{
		Group: n.name, Term: n.term, ViewID: n.viewID, Leader: n.leader,
		LeaderAddr: n.leaderAddrLocked(), Primary: n.primary, SinglePrimary: n.singlePrimary,
		Members: n.membersViewLocked(), CommitSeq: n.commitSeq, Reason: reason,
	}
}

func (n *groupNode) broadcastViewChange(view groupViewChangeRequest, required int) int {
	var peers []string
	for _, m := range view.Members {
		if m.UUID == n.uuid || m.Address == "" {
			continue
		}
		if m.State == "ONLINE" || m.State == "RECOVERING" {
			peers = append(peers, m.Address)
		}
	}
	acked := 1
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, addr := range peers {
		wg.Add(1)
		go func(addr string) {
			defer wg.Done()
			var resp groupViewChangeResponse
			if err := groupSendRPC(addr, groupMsgViewChange, view, &resp, groupRPCTimeout); err == nil && resp.OK {
				mu.Lock()
				acked++
				mu.Unlock()
				n.mu.Lock()
				if m := n.memberByAddressLocked(addr); m != nil {
					m.lastSeen = time.Now()
					if resp.AppliedSeq > m.appliedSeq {
						m.appliedSeq = resp.AppliedSeq
					}
				}
				n.mu.Unlock()
			}
		}(addr)
	}
	wg.Wait()
	return acked
}

func (n *groupNode) syncLogToPeer(addr string) {
	n.mu.Lock()
	if !n.running || n.leader != n.uuid {
		n.mu.Unlock()
		return
	}
	req := groupInstallLogRequest{
		Group: n.name, Term: n.term, ViewID: n.viewID, Leader: n.uuid, LeaderAddr: n.address,
		Primary: n.primary, SinglePrimary: n.singlePrimary, CommitSeq: n.commitSeq,
		Records: append([]groupLogRecord(nil), n.log...), Members: n.membersViewLocked(),
	}
	n.mu.Unlock()
	var resp groupInstallLogResponse
	if err := groupSendRPC(addr, groupMsgInstallLog, req, &resp, time.Second); err == nil && resp.OK {
		n.mu.Lock()
		if m := n.memberByAddressLocked(addr); m != nil {
			m.lastSeen = time.Now()
			if resp.AppliedSeq > m.appliedSeq {
				m.appliedSeq = resp.AppliedSeq
			}
			m.queued = resp.Queued
		}
		n.mu.Unlock()
	}
}

func (n *groupNode) memberByAddressLocked(addr string) *groupMember {
	for _, m := range n.members {
		if m.Address == addr {
			return m
		}
	}
	return nil
}

// ---- RPC handlers ----

func (n *groupNode) handleJoinRPC(req groupJoinRequest) groupJoinResponse {
	if req.Group != "" && req.Group != n.name {
		return groupJoinResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "The server is not configured properly to be an active member of the group. Please see more details on error log."}}
	}
	n.mu.Lock()
	leader := n.leader
	addr := n.leaderAddrLocked()
	running := n.running
	n.mu.Unlock()
	if !running {
		return groupJoinResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3099, ErrorState: "HY000", Error: "The member is not in a group (group replication is not running)"}}
	}
	if leader == n.uuid {
		return n.leaderAcceptJoin(req)
	}
	if addr == "" {
		return groupJoinResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3099, ErrorState: "HY000", Error: "The member is not in a group (group replication is not running)"}}
	}
	var resp groupJoinResponse
	if err := groupSendRPC(addr, groupMsgJoin, req, &resp, 3*time.Second); err != nil {
		return groupJoinResponse{groupRespBase: groupBaseError(err)}
	}
	return resp
}

func (n *groupNode) leaderAcceptJoin(req groupJoinRequest) groupJoinResponse {
	n.consensusMu.Lock()
	defer n.consensusMu.Unlock()
	addr := net.JoinHostPort(req.Host, strconv.FormatInt(req.Port, 10))
	if req.Address != "" {
		addr = req.Address
	}
	n.mu.Lock()
	if !n.running || n.leader != n.uuid {
		base := n.responseErrorLocked(&mysqlDiagnosticError{code: 3099, message: "The member is not in a group (group replication is not running)"})
		n.mu.Unlock()
		return groupJoinResponse{groupRespBase: base}
	}
	// Validate that one of the requesting member's seeds matches us or an
	// existing online member address.
	if len(req.Seeds) > 0 {
		matched := false
		for _, s := range req.Seeds {
			sh, sp := groupAddressHostPort(s)
			sa := net.JoinHostPort(sh, strconv.FormatInt(sp, 10))
			if sa == n.address || sa == addr {
				matched = true
				break
			}
			for _, m := range n.members {
				if m.State == "ONLINE" && m.Address == sa {
					matched = true
					break
				}
			}
			if matched {
				break
			}
		}
		if !matched {
			n.mu.Unlock()
			return groupJoinResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "The server is not configured properly to be an active member of the group. Please see more details on error log."}}
		}
	}
	var oldOnline []string
	for _, u := range n.order {
		if u == req.UUID {
			continue
		}
		if m := n.members[u]; m != nil && m.State == "ONLINE" {
			oldOnline = append(oldOnline, u)
		}
	}
	if existing := n.members[req.UUID]; existing != nil && existing.State == "ONLINE" {
		resp := groupJoinResponse{
			groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
			GroupName:     n.name, Leader: n.leader, LeaderAddr: n.leaderAddrLocked(),
			Primary: n.primary, SinglePrimary: n.singlePrimary, ViewID: n.viewID,
			CommitSeq: n.commitSeq, Members: n.membersViewLocked(),
			Log: append([]groupLogRecord(nil), n.log...), SelfState: "ONLINE", SelfRole: existing.Role,
		}
		n.mu.Unlock()
		return resp
	}
	n.viewID++
	n.joinSeq++
	m := &groupMember{UUID: req.UUID, Host: req.Host, Port: req.Port, Address: addr,
		State: "RECOVERING", Role: "", JoinSeq: n.joinSeq, ViewID: n.viewID, lastSeen: time.Now()}
	if existing := n.members[req.UUID]; existing != nil {
		m.Stats = existing.Stats
	}
	n.members[req.UUID] = m
	if n.indexOfOrderLocked(req.UUID) < 0 {
		n.order = append(n.order, req.UUID)
	}
	n.recomputeRolesLocked()
	view := n.viewChangeRequestLocked("member_join")
	resp := groupJoinResponse{
		groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
		GroupName:     n.name, Leader: n.uuid, LeaderAddr: n.address,
		Primary: n.primary, SinglePrimary: n.singlePrimary, ViewID: n.viewID,
		CommitSeq: n.commitSeq, Members: view.Members,
		Log: append([]groupLogRecord(nil), n.log...), SelfState: "RECOVERING", SelfRole: "",
	}
	n.syncCoreLocked()
	n.mu.Unlock()
	// Notify existing online members of the new RECOVERING member.
	if len(oldOnline) > 0 {
		needed := len(oldOnline)/2 + 1
		if needed < 1 {
			needed = 1
		}
		view.Members = append([]groupMemberView(nil), view.Members...)
		// Exclude the joining member from the initial view notification list;
		// it receives its state in the join response.
		filtered := make([]groupMemberView, 0, len(view.Members))
		for _, mv := range view.Members {
			if mv.UUID != req.UUID {
				filtered = append(filtered, mv)
			}
		}
		view.Members = filtered
		acked := n.broadcastViewChange(view, needed)
		if acked < needed {
			n.mu.Lock()
			if cur := n.members[req.UUID]; cur != nil && cur.State == "RECOVERING" {
				delete(n.members, req.UUID)
				for i, u := range n.order {
					if u == req.UUID {
						n.order = append(n.order[:i], n.order[i+1:]...)
						break
					}
				}
				n.viewID++
				n.recomputeRolesLocked()
				n.syncCoreLocked()
			}
			n.mu.Unlock()
			return groupJoinResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "The server is not configured properly to be an active member of the group. Please see more details on error log."}}
		}
	}
	return resp
}

func (n *groupNode) handleJoinReadyRPC(req groupJoinReadyRequest) groupJoinReadyResponse {
	if req.Group != "" && req.Group != n.name {
		return groupJoinReadyResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "The server is not configured properly to be an active member of the group. Please see more details on error log."}}
	}
	n.mu.Lock()
	leader := n.leader
	addr := n.leaderAddrLocked()
	n.mu.Unlock()
	if leader != n.uuid && addr != "" {
		var resp groupJoinReadyResponse
		if err := groupSendRPC(addr, groupMsgJoinReady, req, &resp, 3*time.Second); err != nil {
			return groupJoinReadyResponse{groupRespBase: groupBaseError(err)}
		}
		return resp
	}
	return n.leaderHandleJoinReady(req)
}

func (n *groupNode) leaderHandleJoinReady(req groupJoinReadyRequest) groupJoinReadyResponse {
	n.consensusMu.Lock()
	defer n.consensusMu.Unlock()
	n.mu.Lock()
	if !n.running || n.leader != n.uuid {
		base := n.responseErrorLocked(&mysqlDiagnosticError{code: 3099, message: "The member is not in a group (group replication is not running)"})
		n.mu.Unlock()
		return groupJoinReadyResponse{groupRespBase: base}
	}
	m := n.members[req.UUID]
	if m == nil {
		base := n.responseErrorLocked(&mysqlDiagnosticError{code: 3105, message: "The member with the given UUID is not in the group"})
		n.mu.Unlock()
		return groupJoinReadyResponse{groupRespBase: base}
	}
	if m.State != "ONLINE" {
		m.State = "ONLINE"
		m.Role = ""
		m.JoinSeq = n.joinSeq
		m.ViewID = n.viewID
		m.lastSeen = time.Now()
		n.viewID++
		m.ViewID = n.viewID
		n.recomputeRolesLocked()
	}
	n.syncCoreLocked()
	view := n.viewChangeRequestLocked("member_online")
	self := n.members[req.UUID]
	selfState, selfRole := "ONLINE", ""
	if self != nil {
		selfState, selfRole = self.State, self.Role
	}
	resp := groupJoinReadyResponse{
		groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
		Leader:        n.uuid, LeaderAddr: n.address, Primary: n.primary, SinglePrimary: n.singlePrimary,
		ViewID: n.viewID, Term: n.term, Members: view.Members, SelfState: selfState, SelfRole: selfRole,
		CommitSeq: n.commitSeq,
	}
	n.mu.Unlock()
	needed := 1
	n.broadcastViewChange(view, needed)
	return resp
}

func (n *groupNode) handleHeartbeatRPC(req groupHeartbeatRequest) groupHeartbeatResponse {
	if req.Group != "" && req.Group != n.name {
		return groupHeartbeatResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "The server is not configured properly to be an active member of the group. Please see more details on error log."}}
	}
	n.mu.Lock()
	if !n.running {
		resp := groupHeartbeatResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3099, ErrorState: "HY000", Error: "The member is not in a group (group replication is not running)"}}
		n.mu.Unlock()
		return resp
	}
	if req.Term < n.term {
		resp := groupHeartbeatResponse{
			groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
			UUID:          n.uuid, State: n.state, Role: n.role, Address: n.address,
			AppliedSeq: n.appliedSeq, Queued: int64(len(n.applyCh)),
			Leader: n.leader, LeaderAddr: n.leaderAddrLocked(), Primary: n.primary, SinglePrimary: n.singlePrimary, LogSeq: uint64(len(n.log)),
		}
		n.mu.Unlock()
		return resp
	}
	if req.Term > n.term {
		n.term = req.Term
		n.leader = req.Leader
		n.leaderAddr = req.LeaderAddr
	}
	if req.Leader != "" && (n.leader == "" || n.leader == req.Leader || req.Term >= n.term) {
		n.leader = req.Leader
		n.leaderAddr = req.LeaderAddr
	}
	if req.ViewID > n.viewID {
		n.viewID = req.ViewID
	}
	n.lastLeaderSeen = time.Now()
	if req.Leader != "" {
		n.leader = req.Leader
		n.leaderAddr = req.LeaderAddr
	}
	n.primary = req.Primary
	n.singlePrimary = req.SinglePrimary
	if len(req.Members) > 0 {
		n.applyMemberViewsLocked(req.Members)
	}
	if req.CommitSeq > n.commitSeq && req.CommitSeq <= uint64(len(n.log)) {
		n.commitSeq = req.CommitSeq
	}
	n.syncCoreLocked()
	resp := groupHeartbeatResponse{
		groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
		UUID:          n.uuid, State: n.state, Role: n.role, Address: n.address,
		AppliedSeq: n.appliedSeq, Queued: int64(len(n.applyCh)),
		Leader: n.leader, LeaderAddr: n.leaderAddrLocked(), Primary: n.primary, SinglePrimary: n.singlePrimary, LogSeq: uint64(len(n.log)),
		LastErr: n.lastApplyErr,
	}
	if self := n.members[n.uuid]; self != nil {
		resp.Stats = self.Stats
	}
	n.mu.Unlock()
	n.enqueueCommitted()
	return resp
}

func (n *groupNode) handleAppendRPC(req groupAppendRequest) groupAppendResponse {
	if req.Group != "" && req.Group != n.name {
		return groupAppendResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "The server is not configured properly to be an active member of the group. Please see more details on error log."}}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if req.Term < n.term {
		return groupAppendResponse{groupRespBase: groupRespBase{OK: false, Term: n.term, ViewID: n.viewID, Error: "stale term"}}
	}
	if req.Term > n.term || req.Leader != "" {
		if req.Term > n.term {
			n.term = req.Term
		}
		n.leader = req.Leader
		n.leaderAddr = req.LeaderAddr
		n.lastLeaderSeen = time.Now()
	}
	if req.ViewID > n.viewID {
		n.viewID = req.ViewID
	}
	n.primary = req.Primary
	n.singlePrimary = req.SinglePrimary
	n.lastLeaderSeen = time.Now()
	rec := req.Record
	if rec.Seq == 0 {
		return groupAppendResponse{groupRespBase: groupRespBase{OK: false, Error: "invalid record seq"}}
	}
	if rec.Seq <= uint64(len(n.log)) {
		existing := n.log[rec.Seq-1]
		if existing.Seq == rec.Seq && existing.Term == rec.Term && existing.Origin == rec.Origin && existing.Entry.GTID == rec.Entry.GTID {
			return groupAppendResponse{
				groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
				Seq:           rec.Seq, LastSeq: uint64(len(n.log)), LastTerm: n.lastLogTermLocked(),
				AppliedSeq: n.appliedSeq, Queued: int64(len(n.applyCh)),
			}
		}
		return groupAppendResponse{
			groupRespBase: groupRespBase{OK: false, Term: n.term, ViewID: n.viewID, Error: "append conflict"},
			Seq:           rec.Seq, LastSeq: uint64(len(n.log)), LastTerm: n.lastLogTermLocked(),
			Conflict: true, AppliedSeq: n.appliedSeq, Queued: int64(len(n.applyCh)),
		}
	}
	if rec.Seq != uint64(len(n.log))+1 {
		return groupAppendResponse{
			groupRespBase: groupRespBase{OK: false, Term: n.term, ViewID: n.viewID, Error: "append gap"},
			Seq:           rec.Seq, LastSeq: uint64(len(n.log)), LastTerm: n.lastLogTermLocked(),
			NeedSync: true, AppliedSeq: n.appliedSeq, Queued: int64(len(n.applyCh)),
		}
	}
	if req.PrevSeq != 0 {
		if uint64(len(n.log)) < req.PrevSeq || n.log[req.PrevSeq-1].Seq != req.PrevSeq || n.log[req.PrevSeq-1].Term != req.PrevTerm {
			return groupAppendResponse{
				groupRespBase: groupRespBase{OK: false, Term: n.term, ViewID: n.viewID, Error: "prev mismatch"},
				Seq:           rec.Seq, LastSeq: uint64(len(n.log)), LastTerm: n.lastLogTermLocked(),
				Conflict: true, AppliedSeq: n.appliedSeq, Queued: int64(len(n.applyCh)),
			}
		}
	} else if len(n.log) != 0 {
		return groupAppendResponse{
			groupRespBase: groupRespBase{OK: false, Term: n.term, ViewID: n.viewID, Error: "prev mismatch"},
			Seq:           rec.Seq, LastSeq: uint64(len(n.log)), LastTerm: n.lastLogTermLocked(),
			Conflict: true, AppliedSeq: n.appliedSeq, Queued: int64(len(n.applyCh)),
		}
	}
	n.log = append(n.log, rec)
	if self := n.members[n.uuid]; self != nil {
		self.Stats.InQueue++
		self.Stats.RemoteInQueue++
	}
	n.syncCoreLocked()
	return groupAppendResponse{
		groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
		Seq:           rec.Seq, LastSeq: uint64(len(n.log)), LastTerm: n.lastLogTermLocked(),
		AppliedSeq: n.appliedSeq, Queued: int64(len(n.applyCh)),
	}
}

func (n *groupNode) handleCommitRPC(req groupCommitRequest) groupCommitResponse {
	if req.Group != "" && req.Group != n.name {
		return groupCommitResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "The server is not configured properly to be an active member of the group. Please see more details on error log."}}
	}
	n.mu.Lock()
	if req.Term < n.term {
		resp := groupCommitResponse{groupRespBase: groupRespBase{OK: false, Term: n.term, ViewID: n.viewID, Error: "stale term"}}
		n.mu.Unlock()
		return resp
	}
	if req.Term > n.term {
		n.term = req.Term
	}
	if req.Leader != "" {
		n.leader = req.Leader
		n.leaderAddr = req.LeaderAddr
	}
	if req.ViewID > n.viewID {
		n.viewID = req.ViewID
	}
	n.primary = req.Primary
	n.singlePrimary = req.SinglePrimary
	n.lastLeaderSeen = time.Now()
	if len(req.Members) > 0 {
		n.applyMemberViewsLocked(req.Members)
	}
	if req.CommitSeq > n.commitSeq && req.CommitSeq <= uint64(len(n.log)) {
		n.commitSeq = req.CommitSeq
	}
	if self := n.members[n.uuid]; self != nil {
		self.Stats.InQueue = int64(len(n.applyCh))
		if self.Stats.InQueue < 0 {
			self.Stats.InQueue = 0
		}
	}
	n.syncCoreLocked()
	resp := groupCommitResponse{
		groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
		AppliedSeq:    n.appliedSeq, Queued: int64(len(n.applyCh)),
	}
	n.mu.Unlock()
	n.enqueueCommitted()
	return resp
}

func (n *groupNode) handleVoteRPC(req groupVoteRequest) groupVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if req.Group != "" && req.Group != n.name {
		return groupVoteResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3096}, Granted: false}
	}
	if req.Term < n.term {
		return groupVoteResponse{groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID}, Granted: false, Leader: n.leader}
	}
	if req.Term > n.term {
		n.term = req.Term
		n.leader = ""
		n.leaderAddr = ""
		n.voteFor = ""
		n.electionInProgress = false
	}
	ourSeq := uint64(len(n.log))
	ourTerm := n.lastLogTermLocked()
	upToDate := req.LastSeq > ourSeq || (req.LastSeq == ourSeq && req.LastTerm >= ourTerm)
	granted := false
	if req.Term == n.term && (n.voteFor == "" || n.voteFor == req.Candidate) && upToDate {
		n.voteFor = req.Candidate
		n.lastLeaderSeen = time.Now()
		granted = true
	}
	return groupVoteResponse{groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID}, Granted: granted, Leader: n.leader}
}

func (n *groupNode) handleViewChangeRPC(req groupViewChangeRequest) groupViewChangeResponse {
	n.mu.Lock()
	if req.Term < n.term && req.ViewID < n.viewID {
		resp := groupViewChangeResponse{groupRespBase: groupRespBase{OK: false, Term: n.term, ViewID: n.viewID, Error: "stale view"}}
		n.mu.Unlock()
		return resp
	}
	if req.Term > n.term {
		n.term = req.Term
	}
	if req.ViewID >= n.viewID {
		n.viewID = req.ViewID
	}
	n.leader = req.Leader
	n.leaderAddr = req.LeaderAddr
	n.primary = req.Primary
	n.singlePrimary = req.SinglePrimary
	n.lastLeaderSeen = time.Now()
	n.applyMemberViewsLocked(req.Members)
	if req.CommitSeq > n.commitSeq && req.CommitSeq <= uint64(len(n.log)) {
		n.commitSeq = req.CommitSeq
	}
	n.syncCoreLocked()
	resp := groupViewChangeResponse{
		groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
		LastSeq:       uint64(len(n.log)), AppliedSeq: n.appliedSeq, Queued: int64(len(n.applyCh)),
	}
	n.mu.Unlock()
	n.enqueueCommitted()
	return resp
}

func (n *groupNode) handleInstallLogRPC(req groupInstallLogRequest) groupInstallLogResponse {
	if req.Group != "" && req.Group != n.name {
		return groupInstallLogResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "The server is not configured properly to be an active member of the group. Please see more details on error log."}}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if req.Term < n.term {
		return groupInstallLogResponse{groupRespBase: groupRespBase{OK: false, Term: n.term, ViewID: n.viewID, Error: "stale term"}}
	}
	n.term = req.Term
	n.leader = req.Leader
	n.leaderAddr = req.LeaderAddr
	if req.ViewID > n.viewID {
		n.viewID = req.ViewID
	}
	n.primary = req.Primary
	n.singlePrimary = req.SinglePrimary
	n.lastLeaderSeen = time.Now()
	if len(req.Members) > 0 {
		n.applyMemberViewsLocked(req.Members)
	}
	// Find common prefix by seq+term+origin.
	common := 0
	maxCommon := len(n.log)
	if len(req.Records) < maxCommon {
		maxCommon = len(req.Records)
	}
	for common < maxCommon {
		a, b := n.log[common], req.Records[common]
		if a.Seq != b.Seq || a.Term != b.Term || a.Origin != b.Origin || a.Entry.GTID != b.Entry.GTID {
			break
		}
		common++
	}
	if common < len(n.log) {
		n.log = append([]groupLogRecord(nil), n.log[:common]...)
		if n.queuedSeq > uint64(len(n.log)) {
			n.queuedSeq = uint64(len(n.log))
		}
		if n.commitSeq > uint64(len(n.log)) {
			n.commitSeq = uint64(len(n.log))
		}
		if n.appliedSeq > uint64(len(n.log)) {
			n.appliedSeq = uint64(len(n.log))
		}
	}
	if common < len(req.Records) {
		n.log = append(n.log, req.Records[common:]...)
	}
	if req.CommitSeq > n.commitSeq && req.CommitSeq <= uint64(len(n.log)) {
		n.commitSeq = req.CommitSeq
	}
	n.syncCoreLocked()
	resp := groupInstallLogResponse{
		groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
		UUID:          n.uuid, LastSeq: uint64(len(n.log)), AppliedSeq: n.appliedSeq, Queued: int64(len(n.applyCh)),
	}
	go n.enqueueCommitted()
	return resp
}

func (n *groupNode) handleProposeRPC(req groupProposeRequest) groupProposeResponse {
	if req.Group != "" && req.Group != n.name {
		return groupProposeResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "The server is not configured properly to be an active member of the group. Please see more details on error log."}}
	}
	n.mu.Lock()
	leader := n.leader
	addr := n.leaderAddrLocked()
	term := n.term
	view := n.viewID
	n.mu.Unlock()
	if leader != n.uuid {
		if addr != "" && addr != n.address {
			var resp groupProposeResponse
			if err := groupSendRPC(addr, groupMsgPropose, req, &resp, groupConsensusTimeout); err != nil {
				return groupProposeResponse{groupRespBase: groupBaseError(err)}
			}
			return resp
		}
		return groupProposeResponse{groupRespBase: groupRespBase{OK: false, Term: term, ViewID: view, Error: "not leader"}, NotLeader: true}
	}
	n.consensusMu.Lock()
	defer n.consensusMu.Unlock()
	rec, prevSeq, prevTerm, err := n.leaderProposeInternalLocked(req.Entry, req.Keys, req.Origin, false)
	if err != nil {
		base := groupBaseError(err)
		n.mu.Lock()
		base.Term = n.term
		base.ViewID = n.viewID
		n.mu.Unlock()
		return groupProposeResponse{groupRespBase: base}
	}
	n.mu.Lock()
	resp := groupProposeResponse{
		groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
		Seq:           rec.Seq, Term: rec.Term, ViewID: n.viewID, CommitSeq: n.commitSeq,
		Leader: n.leader, LeaderAddr: n.leaderAddrLocked(), Primary: n.primary,
		SinglePrimary: n.singlePrimary, Record: rec, PrevSeq: prevSeq, PrevTerm: prevTerm,
		Members: n.membersViewLocked(),
	}
	n.mu.Unlock()
	return resp
}

func (n *groupNode) handleStatusRPC(req groupStatusRequest) groupStatusResponse {
	if req.Group != "" && req.Group != n.name {
		return groupStatusResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "The server is not configured properly to be an active member of the group. Please see more details on error log."}}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.running {
		return groupStatusResponse{groupRespBase: groupRespBase{OK: false, Term: n.term, ViewID: n.viewID, Error: "group replication is not running"}}
	}
	resp := groupStatusResponse{
		groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
		UUID:          n.uuid, State: n.state, Role: n.role, Leader: n.leader, LeaderAddr: n.leaderAddrLocked(),
		Primary: n.primary, SinglePrimary: n.singlePrimary, Term: n.term, ViewID: n.viewID,
		CommitSeq: n.commitSeq, AppliedSeq: n.appliedSeq, Queued: int64(len(n.applyCh)),
		LogSeq: uint64(len(n.log)), Members: n.membersViewLocked(),
	}
	if self := n.members[n.uuid]; self != nil {
		resp.Stats = self.Stats
	}
	return resp
}

func (n *groupNode) handleLeaveRPC(req groupLeaveRequest) groupRespBase {
	n.mu.Lock()
	if req.Group != "" && req.Group != n.name {
		n.mu.Unlock()
		return groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "group name mismatch"}
	}
	if !n.running {
		n.mu.Unlock()
		return groupRespBase{OK: false, ErrorCode: 3099, ErrorState: "HY000", Error: "not running"}
	}
	completed := req.UUID != "" && req.UUID != n.uuid
	if _, ok := n.members[req.UUID]; ok && req.UUID != n.uuid {
		delete(n.members, req.UUID)
		for i, u := range n.order {
			if u == req.UUID {
				n.order = append(n.order[:i], n.order[i+1:]...)
				break
			}
		}
		if n.viewID <= req.ViewID {
			n.viewID = req.ViewID + 1
		} else {
			n.viewID++
		}
		if n.leader == req.UUID {
			n.leader = ""
			n.leaderAddr = ""
			n.term++
			n.lastLeaderSeen = time.Now()
			// If only this member remains, self-promote immediately.
			if n.onlineCountLocked() == 1 && n.state == "ONLINE" {
				n.leader = n.uuid
				n.leaderAddr = n.address
				n.viewID++
				if n.singlePrimary {
					n.primary = n.uuid
				}
			}
		}
		n.recomputeRolesLocked()
		n.syncCoreLocked()
		n.mu.Unlock()
		if completed {
			n.broadcastViewChange(n.viewChangeRequestLocked("member_leave"), 1)
		}
		// If we are a remaining member and lost the leader, start election.
		n.mu.Lock()
		needElection := n.leader == "" && n.state == "ONLINE" && n.onlineCountLocked() > 1
		if needElection && !n.electionInProgress {
			n.electionInProgress = true
			n.lastElectionTry = time.Now()
		}
		n.mu.Unlock()
		if needElection {
			n.wg.Add(1)
			go func() {
				defer n.wg.Done()
				n.runElection()
			}()
		}
		return groupRespBase{OK: true, Term: req.Term, ViewID: n.viewID}
	}
	n.mu.Unlock()
	return groupRespBase{OK: true, Term: req.Term, ViewID: req.ViewID}
}

func (n *groupNode) handleExpelRPC(req groupExpelRequest) groupExpelResponse {
	if req.Group != "" && req.Group != n.name {
		return groupExpelResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "group name mismatch"}}
	}
	n.mu.Lock()
	leader := n.leader
	addr := n.leaderAddrLocked()
	n.mu.Unlock()
	if leader != n.uuid && addr != "" && addr != n.address {
		var resp groupExpelResponse
		if err := groupSendRPC(addr, groupMsgExpel, req, &resp, 3*time.Second); err != nil {
			return groupExpelResponse{groupRespBase: groupBaseError(err)}
		}
		return resp
	}
	if leader != n.uuid {
		return groupExpelResponse{groupRespBase: groupRespBase{OK: false, Error: "not leader"}, NotLeader: true}
	}
	n.consensusMu.Lock()
	defer n.consensusMu.Unlock()
	uid := normalizeMemberUUID(req.UUID)
	n.mu.Lock()
	if !n.running || n.leader != n.uuid {
		base := n.responseErrorLocked(&mysqlDiagnosticError{code: 3099, message: "The member is not in a group (group replication is not running)"})
		n.mu.Unlock()
		return groupExpelResponse{groupRespBase: base}
	}
	if uid == n.uuid {
		base := n.responseErrorLocked(&mysqlDiagnosticError{code: 3099, message: "The member is not in a group (group replication is not running)"})
		n.mu.Unlock()
		return groupExpelResponse{groupRespBase: base}
	}
	if n.members[uid] == nil {
		base := n.responseErrorLocked(&mysqlDiagnosticError{code: 3105, message: "The member with the given UUID is not in the group"})
		n.mu.Unlock()
		return groupExpelResponse{groupRespBase: base}
	}
	removedAddr := n.members[uid].Address
	delete(n.members, uid)
	for i, u := range n.order {
		if u == uid {
			n.order = append(n.order[:i], n.order[i+1:]...)
			break
		}
	}
	n.viewID++
	n.recomputeRolesLocked()
	n.syncCoreLocked()
	view := n.viewChangeRequestLocked("member_expel")
	resp := groupExpelResponse{
		groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
		Leader:        n.uuid, LeaderAddr: n.address, Primary: n.primary, SinglePrimary: n.singlePrimary,
		ViewID: n.viewID, Term: n.term, Members: view.Members,
	}
	n.mu.Unlock()
	n.broadcastViewChange(view, 1)
	if removedAddr != "" {
		go groupSendRPC(removedAddr, groupMsgExpelNotify, groupExpelNotifyRequest{Group: n.name, UUID: uid}, nil, groupRPCTimeout)
	}
	return resp
}

func (n *groupNode) handleExpelNotifyRPC(req groupExpelNotifyRequest) groupRespBase {
	if req.Group != "" && req.Group != n.name {
		return groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "group name mismatch"}
	}
	n.mu.Lock()
	matched := req.UUID == n.uuid
	if matched {
		n.removed = true
		n.state = "OFFLINE"
		n.role = ""
		n.syncCoreLocked()
	}
	n.mu.Unlock()
	if matched {
		go n.stop()
	}
	return groupRespBase{OK: true}
}

func (n *groupNode) handleControlRPC(req groupControlRequest) groupControlResponse {
	if req.Group != "" && req.Group != n.name {
		return groupControlResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "group name mismatch"}}
	}
	n.mu.Lock()
	leader := n.leader
	addr := n.leaderAddrLocked()
	n.mu.Unlock()
	if leader != n.uuid && addr != "" && addr != n.address {
		var resp groupControlResponse
		if err := groupSendRPC(addr, groupMsgControl, req, &resp, 3*time.Second); err != nil {
			return groupControlResponse{groupRespBase: groupBaseError(err)}
		}
		return resp
	}
	if leader != n.uuid {
		return groupControlResponse{groupRespBase: groupRespBase{OK: false, Error: "not leader"}, NotLeader: true}
	}
	n.consensusMu.Lock()
	defer n.consensusMu.Unlock()
	n.mu.Lock()
	if !n.running || n.leader != n.uuid {
		base := n.responseErrorLocked(&mysqlDiagnosticError{code: 3099, message: "The member is not in a group (group replication is not running)"})
		n.mu.Unlock()
		return groupControlResponse{groupRespBase: base}
	}
	uid := normalizeMemberUUID(req.UUID)
	var err error
	newLeader := n.uuid
	switch req.Op {
	case "set_primary":
		if !n.singlePrimary {
			err = &mysqlDiagnosticError{code: 3104, state: "HY000", message: "group_replication_set_as_primary() is only valid in single-primary mode"}
			break
		}
		m := n.members[uid]
		if m == nil {
			err = &mysqlDiagnosticError{code: 3105, state: "HY000", message: "The member with the given UUID is not in the group"}
			break
		}
		if m.State != "ONLINE" {
			err = &mysqlDiagnosticError{code: 3106, state: "HY000", message: "The member with the given UUID is not ONLINE"}
			break
		}
		n.primary = uid
		newLeader = uid
		if uid != n.leader {
			n.term++
			n.leader = uid
			n.leaderAddr = m.Address
			n.voteFor = ""
		}
		n.viewID++
		n.recomputeRolesLocked()
	case "switch_mode", "set_single":
		single := req.SinglePrimary
		if req.Op == "switch_mode" && single && uid != "" {
			m := n.members[uid]
			if m == nil {
				err = &mysqlDiagnosticError{code: 3105, state: "HY000", message: "The member with the given UUID is not in the group"}
				break
			}
			if m.State != "ONLINE" {
				err = &mysqlDiagnosticError{code: 3106, state: "HY000", message: "The member with the given UUID is not ONLINE"}
				break
			}
		}
		n.singlePrimary = single
		n.viewID++
		if single {
			if uid != "" {
				n.primary = uid
			} else if m := n.members[n.primary]; m == nil || m.State != "ONLINE" {
				if m := n.members[n.uuid]; m != nil && m.State == "ONLINE" {
					n.primary = n.uuid
				} else {
					n.primary = ""
				}
			}
			if n.primary != "" && n.primary != n.leader {
				newLeader = n.primary
				if m := n.members[newLeader]; m != nil {
					n.term++
					n.leader = newLeader
					n.leaderAddr = m.Address
					n.voteFor = ""
				}
			}
		} else {
			n.primary = ""
		}
		n.recomputeRolesLocked()
	default:
		err = &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("unsupported group replication control operation %q", req.Op)}
	}
	if err != nil {
		base := n.responseErrorLocked(err)
		n.mu.Unlock()
		return groupControlResponse{groupRespBase: base}
	}
	n.lastLeaderSeen = time.Now()
	n.syncCoreLocked()
	view := n.viewChangeRequestLocked(req.Op)
	resp := groupControlResponse{
		groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
		Leader:        n.leader, LeaderAddr: n.leaderAddrLocked(), Primary: n.primary,
		SinglePrimary: n.singlePrimary, ViewID: n.viewID, Term: n.term, Members: view.Members,
	}
	n.mu.Unlock()
	n.broadcastViewChange(view, 1)
	_ = newLeader
	_ = uid
	return resp
}

func (n *groupNode) handlePermitRPC(req groupPermitRequest) groupPermitResponse {
	if req.Group != "" && req.Group != n.name {
		return groupPermitResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "group name mismatch"}}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.running || n.state == "OFFLINE" {
		return groupPermitResponse{groupRespBase: groupRespBase{OK: false, Term: n.term, ViewID: n.viewID, Error: "group replication is not running"}}
	}
	if n.leader != n.uuid {
		return groupPermitResponse{
			groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
			NotLeader:     true, Leader: n.leader, LeaderAddr: n.leaderAddrLocked(),
			Primary: n.primary, SinglePrimary: n.singlePrimary,
		}
	}
	if !n.hasQuorumLocked() {
		return groupPermitResponse{groupRespBase: groupRespBase{OK: false, ErrorCode: 1290, ErrorState: "HY000", Error: "The MySQL server is running with the --super-read-only option so it cannot execute this statement"}, Leader: n.leader, LeaderAddr: n.leaderAddrLocked(), Term: n.term, ViewID: n.viewID, SinglePrimary: n.singlePrimary, Primary: n.primary}
	}
	now := time.Now()
	expired := n.permitHolder != "" && n.permitHolder != req.UUID && now.Sub(n.permitSince) > groupWritePermitLease
	if n.permitHolder == "" || n.permitHolder == req.UUID || expired {
		if n.permitHolder != req.UUID || expired {
			n.permitEpoch++
		}
		n.permitHolder = req.UUID
		n.permitSince = now
		return groupPermitResponse{
			groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
			Granted:       true, Epoch: n.permitEpoch, CommitSeq: n.commitSeq,
			Leader: n.leader, LeaderAddr: n.leaderAddrLocked(), Primary: n.primary,
			SinglePrimary: n.singlePrimary,
		}
	}
	return groupPermitResponse{
		groupRespBase: groupRespBase{OK: true, Term: n.term, ViewID: n.viewID},
		Granted:       false, Busy: true, Leader: n.leader, LeaderAddr: n.leaderAddrLocked(),
		Primary: n.primary, SinglePrimary: n.singlePrimary,
	}
}

func (n *groupNode) handlePermitReleaseRPC(req groupPermitReleaseRequest) groupRespBase {
	n.mu.Lock()
	defer n.mu.Unlock()
	if req.Group != "" && req.Group != n.name {
		return groupRespBase{OK: false, ErrorCode: 3096, ErrorState: "HY000", Error: "group name mismatch"}
	}
	if n.leader == n.uuid && n.permitHolder == req.UUID && (req.Epoch == 0 || req.Epoch == n.permitEpoch) {
		n.permitHolder = ""
		n.permitSince = time.Time{}
	}
	return groupRespBase{OK: true, Term: n.term, ViewID: n.viewID}
}

// ---- consensus / proposals ----

func (n *groupNode) leaderProposeInternalLocked(entry binlogEntry, keys []string, origin string, noop bool) (groupLogRecord, uint64, uint64, error) {
	deadline := time.Now().Add(groupConsensusTimeout)
	for {
		n.mu.Lock()
		if !n.running || n.state != "ONLINE" {
			n.mu.Unlock()
			return groupLogRecord{}, 0, 0, &mysqlDiagnosticError{code: 3101, state: "HY000", message: "Group replication is not running"}
		}
		if n.leader != n.uuid {
			n.mu.Unlock()
			return groupLogRecord{}, 0, 0, &mysqlDiagnosticError{code: 3101, state: "HY000", message: "not group leader"}
		}
		if !n.hasQuorumLocked() {
			n.mu.Unlock()
			return groupLogRecord{}, 0, 0, &mysqlDiagnosticError{code: 1290, state: "HY000", message: "The MySQL server is running with the --super-read-only option so it cannot execute this statement"}
		}
		// Flow control: pause while any online peer is far behind.
		paused := false
		for _, m := range n.members {
			if m.UUID == n.uuid || m.State != "ONLINE" {
				continue
			}
			lag := uint64(0)
			if n.commitSeq > m.appliedSeq {
				lag = n.commitSeq - m.appliedSeq
			}
			if lag > uint64(groupFlowHighWater) || m.queued > int64(groupFlowHighWater) {
				paused = true
				break
			}
		}
		if paused && time.Now().Before(deadline) {
			n.flowPaused = true
			n.flowWaits++
			n.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			continue
		}
		n.flowPaused = false
		// Write-set conflict certification against in-flight proposals.
		if !noop {
			for _, k := range keys {
				if _, exists := n.uncommittedKeys[k]; exists {
					if self := n.members[n.uuid]; self != nil {
						self.Stats.Conflicts++
					}
					n.mu.Unlock()
					return groupLogRecord{}, 0, 0, &mysqlDiagnosticError{code: 3101, state: "HY000", message: "Plugin instructed the server to rollback the current transaction."}
				}
			}
		}
		seq := uint64(len(n.log)) + 1
		term := n.term
		var prevSeq, prevTerm uint64
		if seq > 1 {
			prev := n.log[seq-2]
			prevSeq, prevTerm = prev.Seq, prev.Term
		}
		rec := groupLogRecord{Seq: seq, Term: term, Origin: origin, Entry: entry}
		n.log = append(n.log, rec)
		if !noop {
			for _, k := range keys {
				n.uncommittedKeys[k] = seq
			}
			if self := n.members[n.uuid]; self != nil {
				self.Stats.Checked++
				if origin == n.uuid {
					self.Stats.LocalProposed++
				}
				if len(entry.Rows) > 0 {
					self.Stats.Validating += int64(len(entry.Rows))
				}
			}
		}
		viewID := n.viewID
		primary := n.primary
		single := n.singlePrimary
		needed := n.quorumSizeLocked()
		leaderAddr := n.address
		var peers []string
		for _, u := range n.order {
			if u == n.uuid {
				continue
			}
			if m := n.members[u]; m != nil && m.Address != "" && m.State == "ONLINE" {
				peers = append(peers, m.Address)
			}
		}
		n.mu.Unlock()

		type appendResult struct {
			addr    string
			ok      bool
			resp    groupAppendResponse
			needFix bool
		}
		results := make(chan appendResult, len(peers))
		for _, addr := range peers {
			go func(addr string) {
				req := groupAppendRequest{
					Group: n.name, Term: term, ViewID: viewID, Leader: n.uuid, LeaderAddr: leaderAddr,
					Primary: primary, SinglePrimary: single, PrevSeq: prevSeq, PrevTerm: prevTerm, Record: rec,
				}
				var resp groupAppendResponse
				if err := groupSendRPC(addr, groupMsgAppend, req, &resp, groupRPCTimeout); err != nil {
					results <- appendResult{addr: addr, ok: false}
					return
				}
				if resp.OK {
					results <- appendResult{addr: addr, ok: true, resp: resp}
					return
				}
				results <- appendResult{addr: addr, ok: false, resp: resp, needFix: resp.Conflict || resp.NeedSync}
			}(addr)
		}
		acks := 1
		for i := 0; i < len(peers); i++ {
			res := <-results
			if res.ok {
				acks++
				n.mu.Lock()
				if m := n.memberByAddressLocked(res.addr); m != nil {
					m.lastSeen = time.Now()
					if res.resp.AppliedSeq > m.appliedSeq {
						m.appliedSeq = res.resp.AppliedSeq
					}
				}
				n.mu.Unlock()
			}
		}
		committed := false
		if acks >= needed {
			n.mu.Lock()
			if n.term == term && n.leader == n.uuid && seq <= uint64(len(n.log)) && n.log[seq-1].Seq == seq && n.log[seq-1].Term == term {
				if seq > n.commitSeq {
					n.commitSeq = seq
				}
				for _, k := range keys {
					delete(n.uncommittedKeys, k)
				}
				if self := n.members[n.uuid]; self != nil {
					self.Stats.LastConflictFree = int64(seq)
				}
				committed = true
			}
			n.syncCoreLocked()
			commitSeq := n.commitSeq
			currentView := n.viewID
			currentPrimary := n.primary
			currentSingle := n.singlePrimary
			members := n.membersViewLocked()
			n.mu.Unlock()
			if committed {
				n.enqueueCommitted()
				// Notify followers of the new commit watermark.
				for _, addr := range peers {
					addr := addr
					go func() {
						creq := groupCommitRequest{
							Group: n.name, Term: term, ViewID: currentView, Leader: n.uuid,
							LeaderAddr: leaderAddr, Primary: currentPrimary, SinglePrimary: currentSingle,
							CommitSeq: commitSeq, Members: members,
						}
						var cresp groupCommitResponse
						_ = groupSendRPC(addr, groupMsgCommit, creq, &cresp, groupRPCTimeout)
					}()
				}
				return rec, prevSeq, prevTerm, nil
			}
		}
		// Not committed: release in-flight keys and retry if time remains.
		n.mu.Lock()
		for _, k := range keys {
			delete(n.uncommittedKeys, k)
		}
		n.mu.Unlock()
		if time.Now().After(deadline) {
			return groupLogRecord{}, 0, 0, &mysqlDiagnosticError{code: 1290, state: "HY000", message: "Group replication failed to reach consensus quorum"}
		}
		// If quorum is impossible now, fail fast.
		n.mu.Lock()
		okQuorum := n.hasQuorumLocked()
		n.mu.Unlock()
		if !okQuorum {
			return groupLogRecord{}, 0, 0, &mysqlDiagnosticError{code: 1290, state: "HY000", message: "The MySQL server is running with the --super-read-only option so it cannot execute this statement"}
		}
		time.Sleep(15 * time.Millisecond)
		// Remove failed record before retrying only if it was not replicated;
		// keep the log append idempotent by leaving it for the next proposal.
		// (Returning a fresh attempt will append another record after it; both
		// will commit in order if replication recovers.)
		return rec, prevSeq, prevTerm, &mysqlDiagnosticError{code: 1290, state: "HY000", message: "Group replication failed to reach consensus quorum"}
	}
}

func (n *groupNode) submitLocalEntry(entry binlogEntry) {
	if n == nil {
		return
	}
	n.mu.Lock()
	if !n.running || n.state != "ONLINE" {
		n.mu.Unlock()
		return
	}
	leader := n.leader
	addr := n.leaderAddrLocked()
	n.mu.Unlock()
	keys := entryWriteKeys(entry)
	deadline := time.Now().Add(groupConsensusTimeout)
	for {
		if time.Now().After(deadline) {
			n.mu.Lock()
			if self := n.members[n.uuid]; self != nil {
				self.Stats.LocalRollback++
			}
			n.mu.Unlock()
			return
		}
		n.mu.Lock()
		leader = n.leader
		addr = n.leaderAddrLocked()
		n.mu.Unlock()
		if leader == n.uuid {
			n.consensusMu.Lock()
			_, _, _, err := n.leaderProposeInternalLocked(entry, keys, n.uuid, false)
			n.consensusMu.Unlock()
			if err != nil {
				n.mu.Lock()
				if self := n.members[n.uuid]; self != nil && strings.Contains(err.Error(), "rollback") {
					self.Stats.LocalRollback++
				}
				n.mu.Unlock()
				// Retry on transient failures only if we still have time.
				if strings.Contains(err.Error(), "super-read-only") || strings.Contains(err.Error(), "rollback") || strings.Contains(err.Error(), "not running") {
					return
				}
			}
			return
		}
		if addr == "" {
			time.Sleep(15 * time.Millisecond)
			continue
		}
		req := groupProposeRequest{Group: n.name, Origin: n.uuid, Keys: keys, Entry: entry}
		var resp groupProposeResponse
		err := groupSendRPC(addr, groupMsgPropose, req, &resp, groupConsensusTimeout)
		if err != nil {
			n.mu.Lock()
			if self := n.members[n.uuid]; self != nil {
				self.Stats.LocalRollback++
			}
			n.mu.Unlock()
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if !resp.OK {
			if resp.NotLeader || resp.ErrorCode == 0 {
				time.Sleep(15 * time.Millisecond)
				continue
			}
			n.mu.Lock()
			if self := n.members[n.uuid]; self != nil {
				self.Stats.LocalRollback++
			}
			n.mu.Unlock()
			return
		}
		n.mu.Lock()
		if resp.Term > n.term {
			n.term = resp.Term
		}
		if resp.ViewID > n.viewID {
			n.viewID = resp.ViewID
		}
		n.leader = resp.Leader
		n.leaderAddr = resp.LeaderAddr
		n.primary = resp.Primary
		n.singlePrimary = resp.SinglePrimary
		if len(resp.Members) > 0 {
			n.applyMemberViewsLocked(resp.Members)
		}
		// Ensure our local log contains the committed record even if the
		// leader's append notification has not arrived yet.
		if resp.Record.Seq == uint64(len(n.log))+1 && (resp.PrevSeq == 0 || (uint64(len(n.log)) >= resp.PrevSeq && n.log[resp.PrevSeq-1].Term == resp.PrevTerm)) {
			n.log = append(n.log, resp.Record)
		}
		if resp.CommitSeq > n.commitSeq && resp.CommitSeq <= uint64(len(n.log)) {
			n.commitSeq = resp.CommitSeq
		}
		n.syncCoreLocked()
		n.mu.Unlock()
		n.enqueueCommitted()
		return
	}
}

func (n *groupNode) acquireWritePermit() (*groupWritePermit, error) {
	if n == nil {
		return nil, nil
	}
	n.localPermitMu.Lock()
	n.mu.Lock()
	if !n.running || n.state != "ONLINE" || n.removed {
		n.mu.Unlock()
		n.localPermitMu.Unlock()
		return nil, nil
	}
	// In single-primary mode only the primary may write; let the caller's
	// standard role check reject secondaries.
	if n.singlePrimary && n.role != "PRIMARY" {
		n.mu.Unlock()
		n.localPermitMu.Unlock()
		return nil, nil
	}
	if n.singlePrimary && n.leader == n.uuid {
		commitSeq := n.commitSeq
		n.permitHolder = n.uuid
		n.permitEpoch++
		epoch := n.permitEpoch
		n.mu.Unlock()
		if !n.waitApplied(commitSeq, 5*time.Second) {
			n.localPermitMu.Unlock()
			return nil, &mysqlDiagnosticError{code: 3101, state: "HY000", message: "Timed out waiting for group applier to catch up"}
		}
		return &groupWritePermit{node: n, uuid: n.uuid, epoch: epoch, leaderAddr: n.address}, nil
	}
	n.mu.Unlock()

	deadline := time.Now().Add(5 * time.Second)
	var grantedEpoch uint64
	var grantedCommit uint64
	var grantedLeader string
	for {
		if time.Now().After(deadline) {
			n.localPermitMu.Unlock()
			return nil, &mysqlDiagnosticError{code: 3101, state: "HY000", message: "Timed out acquiring group replication write permit"}
		}
		n.mu.Lock()
		leader := n.leader
		addr := n.leaderAddrLocked()
		term := n.term
		view := n.viewID
		n.mu.Unlock()
		if leader == n.uuid {
			n.mu.Lock()
			expired := n.permitHolder != "" && n.permitHolder != n.uuid && time.Since(n.permitSince) > groupWritePermitLease
			if n.permitHolder == "" || n.permitHolder == n.uuid || expired {
				if n.permitHolder != n.uuid || expired {
					n.permitEpoch++
				}
				n.permitHolder = n.uuid
				n.permitSince = time.Now()
				grantedEpoch = n.permitEpoch
				grantedCommit = n.commitSeq
				grantedLeader = n.address
				n.mu.Unlock()
				break
			}
			n.mu.Unlock()
			time.Sleep(5 * time.Millisecond)
			continue
		}
		if addr == "" {
			time.Sleep(15 * time.Millisecond)
			continue
		}
		req := groupPermitRequest{Group: n.name, UUID: n.uuid, Term: term, ViewID: view}
		var resp groupPermitResponse
		if err := groupSendRPC(addr, groupMsgPermit, req, &resp, groupRPCTimeout); err != nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if resp.NotLeader {
			n.mu.Lock()
			if resp.Term > n.term {
				n.term = resp.Term
			}
			if resp.ViewID > n.viewID {
				n.viewID = resp.ViewID
			}
			n.leader = resp.Leader
			n.leaderAddr = resp.LeaderAddr
			n.mu.Unlock()
			continue
		}
		if !resp.OK {
			n.localPermitMu.Unlock()
			return nil, groupRPCErrorFromResp(resp.groupRespBase)
		}
		if resp.Granted {
			grantedEpoch = resp.Epoch
			grantedCommit = resp.CommitSeq
			grantedLeader = resp.LeaderAddr
			n.mu.Lock()
			if resp.Term > n.term {
				n.term = resp.Term
			}
			n.mu.Unlock()
			break
		}
		if resp.Busy {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !n.waitApplied(grantedCommit, 5*time.Second) {
		_ = n.releaseWritePermit(&groupWritePermit{node: n, uuid: n.uuid, epoch: grantedEpoch, leaderAddr: grantedLeader})
		n.localPermitMu.Unlock()
		return nil, &mysqlDiagnosticError{code: 3101, state: "HY000", message: "Timed out waiting for group applier to catch up"}
	}
	return &groupWritePermit{node: n, uuid: n.uuid, epoch: grantedEpoch, leaderAddr: grantedLeader}, nil
}

func (n *groupNode) waitApplied(target uint64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		n.mu.Lock()
		done := n.appliedSeq >= target
		n.mu.Unlock()
		if done {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (p *groupWritePermit) Release() {
	if p == nil || p.node == nil || p.released {
		return
	}
	p.released = true
	_ = p.node.releaseWritePermit(p)
}

func (n *groupNode) releaseWritePermit(p *groupWritePermit) error {
	if n == nil {
		return nil
	}
	defer n.localPermitMu.Unlock()
	n.mu.Lock()
	leader := n.leader
	addr := n.leaderAddrLocked()
	term := n.term
	view := n.viewID
	if leader == n.uuid {
		if n.permitHolder == p.uuid && (p.epoch == 0 || p.epoch == n.permitEpoch) {
			n.permitHolder = ""
			n.permitSince = time.Time{}
		}
		n.mu.Unlock()
		return nil
	}
	n.mu.Unlock()
	if addr != "" && addr != n.address {
		req := groupPermitReleaseRequest{Group: n.name, UUID: p.uuid, Epoch: p.epoch, Term: term, ViewID: view}
		_ = groupSendRPC(addr, groupMsgPermitRel, req, nil, 200*time.Millisecond)
	}
	return nil
}

// ---- write-set key extraction ----

func valueKeyText(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case []byte:
		return "x'" + hex.EncodeToString(x) + "'"
	default:
		return fmt.Sprintf("%v", x)
	}
}

func entryWriteKeys(e binlogEntry) []string {
	if len(e.Rows) == 0 || len(e.Tables) == 0 {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	add := func(k string) {
		if k == "" || seen[k] {
			return
		}
		seen[k] = true
		out = append(out, k)
	}
	schemas := map[string]*Schema{}
	decode := func(table string, meta binlogTableMeta, rawB64 string) map[string]any {
		if rawB64 == "" {
			return nil
		}
		raw, err := base64.StdEncoding.DecodeString(rawB64)
		if err != nil || len(raw) == 0 {
			return nil
		}
		raw = append([]byte(nil), raw...)
		raw[0] = StatusLive
		s := schemas[table]
		if s == nil {
			s = schemaFromBinlogMeta(meta)
			schemas[table] = s
		}
		vals, derr := DecodeRow(s, raw)
		if derr != nil {
			return nil
		}
		return vals
	}
	for _, rc := range e.Rows {
		meta, ok := e.Tables[rc.Table]
		if !ok || len(meta.PrimaryCols) == 0 {
			key := "t\x00" + rc.Table + "\x00row\x00" + rc.New + rc.Old
			if key != "" {
				add(key)
			}
			continue
		}
		makeKey := func(vals map[string]any) string {
			if vals == nil {
				return ""
			}
			var b strings.Builder
			b.WriteString("t\x00")
			b.WriteString(rc.Table)
			for _, ci := range meta.PrimaryCols {
				if ci < 0 || ci >= len(meta.Columns) {
					continue
				}
				name := strings.ToLower(meta.Columns[ci].Name)
				b.WriteString("\x00")
				b.WriteString(name)
				b.WriteString("=")
				b.WriteString(valueKeyText(vals[name]))
			}
			return b.String()
		}
		switch rc.Op {
		case "insert":
			add(makeKey(decode(rc.Table, meta, rc.New)))
		case "delete":
			add(makeKey(decode(rc.Table, meta, rc.Old)))
		case "update":
			add(makeKey(decode(rc.Table, meta, rc.Old)))
			add(makeKey(decode(rc.Table, meta, rc.New)))
		}
	}
	return out
}

// ---- leave / stop ----

func (db *DB) stopGroupNode() {
	node := db.core.currentGroupNode()
	if node == nil {
		return
	}
	if !node.running {
		node.stop()
		return
	}
	node.mu.Lock()
	if !node.running {
		node.mu.Unlock()
		node.stop()
		return
	}
	// Announce graceful leave to all known peers.
	addr := node.leaderAddrLocked()
	single := node.singlePrimary
	_ = single
	view := node.viewID + 1
	term := node.term
	req := groupLeaveRequest{Group: node.name, UUID: node.uuid, Term: term, ViewID: view, Reason: "stop"}
	var peers []string
	for _, u := range node.order {
		if u == node.uuid {
			continue
		}
		if m := node.members[u]; m != nil && m.Address != "" && m.State != "OFFLINE" {
			peers = append(peers, m.Address)
		}
	}
	node.mu.Unlock()
	_ = addr
	var wg sync.WaitGroup
	for _, paddr := range peers {
		wg.Add(1)
		go func(a string) {
			defer wg.Done()
			var resp groupRespBase
			_ = groupSendRPC(a, groupMsgLeave, req, &resp, 400*time.Millisecond)
		}(paddr)
	}
	wg.Wait()
	node.stop()
}

// ---- permit / statement integration helpers ----

var groupWriteKinds = map[string]bool{
	"insert": true, "replace": true, "update": true, "delete": true,
	"create_table": true, "drop_table": true, "alter_table": true,
	"create_index": true, "drop_index": true, "create_view": true,
	"drop_view": true, "alter_view": true, "truncate": true, "truncaterow": true, "rename_table": true,
	"create_procedure": true, "create_function": true, "drop_routine": true, "call": true,
}

// dbGroupAcquireWritePermit is called by the executor before acquiring DB.mu
// for write statements while group replication is running.
func (db *DB) dbGroupAcquireWritePermit(stKind string) (*groupWritePermit, error) {
	if db == nil || db.core == nil || db.replicaApplying {
		return nil, nil
	}
	if !groupWriteKinds[stKind] {
		return nil, nil
	}
	node := db.core.currentGroupNode()
	if node == nil {
		return nil, nil
	}
	node.mu.Lock()
	running := node.running && node.state == "ONLINE" && !node.removed
	node.mu.Unlock()
	if !running {
		return nil, nil
	}
	return node.acquireWritePermit()
}

// currentExecutedGTIDs returns a copy of the executed GTID set.
func (db *DB) currentExecutedGTIDs() *gtidSet {
	if db == nil || db.core == nil {
		return newGTIDSet()
	}
	db.core.binlogMu.Lock()
	defer db.core.binlogMu.Unlock()
	if db.core.gtidExecuted == nil {
		return newGTIDSet()
	}
	return db.core.gtidExecuted.clone()
}
