package protocol

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

// SessionID is a 16-byte logical session id (UUID subtype 4).
type SessionID [16]byte

// String returns hex.
func (s SessionID) String() string { return fmt.Sprintf("%x", s[:]) }

// IsZero reports whether unset.
func (s SessionID) IsZero() bool { return bytes.Equal(s[:], make([]byte, 16)) }

// ValidateSessionID checks UUID version 4 / variant.
func ValidateSessionID(id SessionID) error {
	if id.IsZero() {
		return core.Newf(core.KindValidation, "lsid id must not be zero")
	}
	if (id[6]>>4)&0x0f != 4 {
		return core.Newf(core.KindValidation, "lsid must be UUID version 4")
	}
	if (id[8]>>6)&0x03 != 2 {
		return core.Newf(core.KindValidation, "lsid must be RFC4122 variant")
	}
	return nil
}

// CachedReply stores a retryable write result.
type CachedReply struct {
	TxnNumber uint64
	Reply     []byte // encoded response document (BSON)
	StoredAt  time.Time
}

// AdvanceTxnNumber updates the last seen txnNumber if greater; returns retry.
func (s *LogicalSession) AdvanceTxnNumber(n uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n <= s.TxnNumber {
		return n == s.TxnNumber
	}
	s.TxnNumber = n
	return false
}

// CausalToken is the per-session causal consistency token exposed by Mongo
// sessions: the latest seen clusterTime and the last operationTime produced by
// the server. Timestamps use the packed BSON timestamp layout
// (seconds<<32 | increment).
type CausalToken struct {
	ClusterTime    uint64
	OperationTime  uint64
	HasClusterTime bool
}

// LogicalSession tracks one client logical session.
type LogicalSession struct {
	mu        sync.Mutex
	ID        SessionID
	TxnNumber uint64
	LastUsed  time.Time
	Cache     map[uint64]CachedReply

	// Causal consistency state (M7-01).
	ClusterTime    uint64
	OperationTime  uint64
	HasClusterTime bool
	// ReadConcern/WriteConcern are the most recently parsed concerns attached
	// to commands on this session.
	ReadConcern  *ReadConcern
	WriteConcern *WriteConcern
}

// AdvanceClusterTime records an observed clusterTime (max) and returns the
// resulting latest value.
func (s *LogicalSession) AdvanceClusterTime(ts uint64) uint64 {
	if s == nil {
		return ts
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.HasClusterTime || ts > s.ClusterTime {
		s.ClusterTime = ts
		s.HasClusterTime = true
	}
	return s.ClusterTime
}

// ObserveOperationTime records the latest operationTime produced by the server.
func (s *LogicalSession) ObserveOperationTime(ts uint64) uint64 {
	if s == nil {
		return ts
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if ts > s.OperationTime {
		s.OperationTime = ts
	}
	if !s.HasClusterTime || s.OperationTime > s.ClusterTime {
		s.ClusterTime = s.OperationTime
		s.HasClusterTime = true
	}
	return s.OperationTime
}

// CausalToken returns a snapshot of the session's causal state.
func (s *LogicalSession) CausalToken() CausalToken {
	if s == nil {
		return CausalToken{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return CausalToken{ClusterTime: s.ClusterTime, OperationTime: s.OperationTime, HasClusterTime: s.HasClusterTime}
}

// SetConcerns records the latest read/write concern parsed on this session.
func (s *LogicalSession) SetConcerns(rc *ReadConcern, wc *WriteConcern) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if rc != nil {
		cp := *rc
		s.ReadConcern = &cp
	}
	if wc != nil {
		cp := *wc
		s.WriteConcern = &cp
	}
}

// Concerns returns copies of the session's last read/write concerns.
func (s *LogicalSession) Concerns() (*ReadConcern, *WriteConcern) {
	if s == nil {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var rc *ReadConcern
	var wc *WriteConcern
	if s.ReadConcern != nil {
		cp := *s.ReadConcern
		rc = &cp
	}
	if s.WriteConcern != nil {
		cp := *s.WriteConcern
		wc = &cp
	}
	return rc, wc
}

// SessionManager manages logical sessions and retryable writes.
type SessionManager struct {
	mu       sync.Mutex
	sessions map[SessionID]*LogicalSession
	timeout  time.Duration
	clock    func() time.Time
	store    RetryableWriteStore
}

// RetryableWriteStore persists retryable write results across restarts.
type RetryableWriteStore interface {
	Load(id SessionID, txnNumber uint64) ([]byte, bool, error)
	Save(id SessionID, txnNumber uint64, reply []byte) error
	DeleteBefore(id SessionID, txnNumber uint64) error
}

// NewSessionManager creates a manager with the given idle timeout.
func NewSessionManager(timeout time.Duration, store ...RetryableWriteStore) *SessionManager {
	if timeout <= 0 {
		timeout = 30 * time.Minute
	}
	sm := &SessionManager{sessions: make(map[SessionID]*LogicalSession), timeout: timeout, clock: time.Now}
	if len(store) > 0 {
		sm.store = store[0]
	}
	return sm
}

// SetClock sets clock for tests.
func (sm *SessionManager) SetClock(clock func() time.Time) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.clock = clock
}

func (sm *SessionManager) now() time.Time {
	if sm.clock != nil {
		return sm.clock()
	}
	return time.Now()
}

// Get returns an existing session without creating.
func (sm *SessionManager) Get(id SessionID) (*LogicalSession, bool) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	s, ok := sm.sessions[id]
	if !ok {
		return nil, false
	}
	if sm.isExpiredLocked(s) {
		delete(sm.sessions, id)
		return nil, false
	}
	s.LastUsed = sm.now()
	return s, true
}

// Create creates a new session (fails if exists).
func (sm *SessionManager) Create(id SessionID) (*LogicalSession, error) {
	if err := ValidateSessionID(id); err != nil {
		return nil, err
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if _, ok := sm.sessions[id]; ok {
		return sm.sessions[id], nil
	}
	s := &LogicalSession{ID: id, LastUsed: sm.now(), Cache: make(map[uint64]CachedReply)}
	sm.sessions[id] = s
	return s, nil
}

// GetOrCreate returns a session, creating if needed.
func (sm *SessionManager) GetOrCreate(id SessionID) (*LogicalSession, error) {
	if err := ValidateSessionID(id); err != nil {
		return nil, err
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	s, ok := sm.sessions[id]
	if !ok {
		s = &LogicalSession{ID: id, LastUsed: sm.now(), Cache: make(map[uint64]CachedReply)}
		sm.sessions[id] = s
	}
	if sm.isExpiredLocked(s) {
		delete(sm.sessions, id)
		return nil, core.Newf(core.KindNotFound, "session expired").WithDetail("resource", "session").WithDetail("lsid", id.String())
	}
	s.LastUsed = sm.now()
	return s, nil
}

// Touch updates last-used.
func (sm *SessionManager) Touch(id SessionID) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if s, ok := sm.sessions[id]; ok {
		s.LastUsed = sm.now()
	}
}

// EndSession removes one session.
func (sm *SessionManager) EndSession(id SessionID) { sm.EndSessions([]SessionID{id}) }

// EndSessions removes sessions.
func (sm *SessionManager) EndSessions(ids []SessionID) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	for _, id := range ids {
		delete(sm.sessions, id)
	}
}

// RefreshSessions touches sessions; returns expired ones.
func (sm *SessionManager) RefreshSessions(ids []SessionID) []SessionID {
	var expired []SessionID
	sm.mu.Lock()
	defer sm.mu.Unlock()
	for _, id := range ids {
		s, ok := sm.sessions[id]
		if !ok {
			continue
		}
		if sm.isExpiredLocked(s) {
			delete(sm.sessions, id)
			expired = append(expired, id)
			continue
		}
		s.LastUsed = sm.now()
	}
	return expired
}

func (sm *SessionManager) isExpiredLocked(s *LogicalSession) bool {
	return sm.now().Sub(s.LastUsed) > sm.timeout
}

// CheckTxnNumber validates txnNumber monotonicity and detects retries.
// Returns (isRetry bool, err error).
func (sm *SessionManager) CheckTxnNumber(sess *LogicalSession, txnNumber uint64) (bool, error) {
	if sess == nil {
		return false, core.Newf(core.KindValidation, "nil session")
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if txnNumber == 0 {
		return false, nil
	}
	if txnNumber < sess.TxnNumber {
		return false, core.Newf(core.KindNotFound, "txnNumber %d < last %d", txnNumber, sess.TxnNumber).WithDetail("resource", "transaction").WithDetail("code", "251")
	}
	if txnNumber == sess.TxnNumber {
		// retry
		return true, nil
	}
	// new
	sess.TxnNumber = txnNumber
	return false, nil
}

// CacheReply stores a reply for retry.
func (sm *SessionManager) CacheReply(sess *LogicalSession, txnNumber uint64, reply []byte) {
	if sess == nil {
		return
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	cp := append([]byte(nil), reply...)
	sess.Cache[txnNumber] = CachedReply{TxnNumber: txnNumber, Reply: cp, StoredAt: sm.now()}
	if sm.store != nil {
		_ = sm.store.Save(sess.ID, txnNumber, cp)
	}
}

// GetCachedReply returns a cached reply if present.
func (sm *SessionManager) GetCachedReply(sess *LogicalSession, txnNumber uint64) ([]byte, bool) {
	if sess == nil {
		return nil, false
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	cr, ok := sess.Cache[txnNumber]
	if ok {
		return append([]byte(nil), cr.Reply...), true
	}
	if sm.store != nil {
		b, ok, err := sm.store.Load(sess.ID, txnNumber)
		if err == nil && ok {
			return append([]byte(nil), b...), true
		}
	}
	return nil, false
}

// Sweep removes expired sessions.
func (sm *SessionManager) Sweep() int {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	now := sm.now()
	n := 0
	for id, s := range sm.sessions {
		s.mu.Lock()
		expired := now.Sub(s.LastUsed) > sm.timeout
		s.mu.Unlock()
		if expired {
			delete(sm.sessions, id)
			n++
		}
	}
	return n
}

// ParseSessionIDFromDoc extracts a 16-byte id from a BSON document's "id" field.
// Minimal: reads first 16 bytes after a binary marker. For tests, accept [16]byte.
func ParseSessionID(b []byte) (SessionID, error) {
	if len(b) < 16 {
		return SessionID{}, core.Newf(core.KindValidation, "lsid document too short")
	}
	var id SessionID
	copy(id[:], b[:16])
	if err := ValidateSessionID(id); err != nil {
		return SessionID{}, err
	}
	return id, nil
}

// Helper to encode a uint64 into bytes for cursor ids etc.
func uint64ToBytes(v uint64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, v)
	return b
}

var _ = bytes.Equal
var _ = core.KindInternal
var _ = fmt.Sprintf
var _ = time.Now
var _ = sync.Mutex{}
var _ = binary.LittleEndian

// ProtocolSessionState is the per-connection protocol metadata attached to a
// wire Session pointer: authenticated principal, causal timestamps and the
// most recent read/write concerns.
type ProtocolSessionState struct {
	Principal      security.Principal
	Authenticated  bool
	ClusterTime    uint64
	OperationTime  uint64
	HasClusterTime bool
	ReadConcern    *ReadConcern
	WriteConcern   *WriteConcern
}

var sessionStateMu sync.Mutex
var sessionStates = map[*Session]*ProtocolSessionState{}

func sessionStateLocked(s *Session) *ProtocolSessionState {
	if sessionStates == nil {
		sessionStates = map[*Session]*ProtocolSessionState{}
	}
	st := sessionStates[s]
	if st == nil {
		st = &ProtocolSessionState{}
		sessionStates[s] = st
	}
	return st
}

// SetSessionPrincipal records the authenticated principal for sess.
func SetSessionPrincipal(s *Session, p security.Principal, authenticated bool) {
	if s == nil {
		return
	}
	sessionStateMu.Lock()
	defer sessionStateMu.Unlock()
	st := sessionStateLocked(s)
	st.Principal = p
	st.Authenticated = authenticated
}

// GetSessionPrincipal returns the session's principal/authentication state.
func GetSessionPrincipal(s *Session) (security.Principal, bool) {
	if s == nil {
		return security.Principal{}, false
	}
	sessionStateMu.Lock()
	defer sessionStateMu.Unlock()
	st := sessionStates[s]
	if st == nil {
		return security.Principal{}, false
	}
	cp := st.Principal
	cp.Roles = append([]string(nil), st.Principal.Roles...)
	if st.Principal.Attributes != nil {
		cp.Attributes = make(map[string]string, len(st.Principal.Attributes))
		for k, v := range st.Principal.Attributes {
			cp.Attributes[k] = v
		}
	}
	return cp, st.Authenticated
}

// SetSessionConcerns attaches parsed concerns to sess.
func SetSessionConcerns(s *Session, rc *ReadConcern, wc *WriteConcern) {
	if s == nil {
		return
	}
	sessionStateMu.Lock()
	defer sessionStateMu.Unlock()
	st := sessionStateLocked(s)
	if rc != nil {
		cp := *rc
		st.ReadConcern = &cp
	}
	if wc != nil {
		cp := *wc
		st.WriteConcern = &cp
	}
}

// GetSessionConcerns returns copies of the concerns attached to sess.
func GetSessionConcerns(s *Session) (*ReadConcern, *WriteConcern) {
	if s == nil {
		return nil, nil
	}
	sessionStateMu.Lock()
	defer sessionStateMu.Unlock()
	st := sessionStates[s]
	if st == nil {
		return nil, nil
	}
	var rc *ReadConcern
	var wc *WriteConcern
	if st.ReadConcern != nil {
		cp := *st.ReadConcern
		rc = &cp
	}
	if st.WriteConcern != nil {
		cp := *st.WriteConcern
		wc = &cp
	}
	return rc, wc
}

// SetSessionClusterTimes records causal timestamps on sess.
func SetSessionClusterTimes(s *Session, clusterTime, operationTime uint64) {
	if s == nil {
		return
	}
	sessionStateMu.Lock()
	defer sessionStateMu.Unlock()
	st := sessionStateLocked(s)
	if clusterTime >= st.ClusterTime {
		st.ClusterTime = clusterTime
		st.HasClusterTime = true
	}
	if operationTime > st.OperationTime {
		st.OperationTime = operationTime
	}
	if st.OperationTime > st.ClusterTime {
		st.ClusterTime = st.OperationTime
		st.HasClusterTime = true
	}
}

// GetSessionCausalToken returns the causal token attached to sess.
func GetSessionCausalToken(s *Session) CausalToken {
	if s == nil {
		return CausalToken{}
	}
	sessionStateMu.Lock()
	defer sessionStateMu.Unlock()
	st := sessionStates[s]
	if st == nil {
		return CausalToken{}
	}
	return CausalToken{ClusterTime: st.ClusterTime, OperationTime: st.OperationTime, HasClusterTime: st.HasClusterTime}
}

// ClearSessionState releases protocol metadata for a closed session.
func ClearSessionState(s *Session) {
	if s == nil {
		return
	}
	sessionStateMu.Lock()
	delete(sessionStates, s)
	sessionStateMu.Unlock()
}
