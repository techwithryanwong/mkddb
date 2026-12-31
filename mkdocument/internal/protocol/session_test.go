package protocol

import (
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

func sessionTestID(seed byte) SessionID {
	var id SessionID
	for i := range id {
		id[i] = seed + byte(i)
	}
	id[6] = (id[6] & 0x0f) | 0x40
	id[8] = (id[8] & 0x3f) | 0x80
	return id
}

func TestSessionIDValidationAndParse(t *testing.T) {
	good := sessionTestID(1)
	if good.IsZero() {
		t.Fatal("good UUID reported zero")
	}
	if err := ValidateSessionID(good); err != nil {
		t.Fatalf("valid UUID rejected: %v", err)
	}
	if len(good.String()) != 32 {
		t.Fatalf("String length = %d", len(good.String()))
	}
	if err := ValidateSessionID(SessionID{}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("zero id err = %v", err)
	}
	badVersion := good
	badVersion[6] = (badVersion[6] & 0x0f) | 0x10 // version 1
	if err := ValidateSessionID(badVersion); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad version err = %v", err)
	}
	badVariant := good
	badVariant[8] = badVariant[8] & 0x3f // variant 0
	if err := ValidateSessionID(badVariant); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad variant err = %v", err)
	}
	parsed, err := ParseSessionID(good[:])
	if err != nil || parsed != good {
		t.Fatalf("ParseSessionID = %v %v", parsed, err)
	}
	if _, err := ParseSessionID(good[:8]); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("short ParseSessionID err = %v", err)
	}
}

func TestSessionManagerLifecycleExpiryAndRefresh(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}
	sm := NewSessionManager(10 * time.Minute)
	sm.SetClock(clock)
	id := sessionTestID(2)
	if _, ok := sm.Get(id); ok {
		t.Fatal("Get found nonexistent session")
	}
	created, err := sm.Create(id)
	if err != nil || created.ID != id || created.Cache == nil {
		t.Fatalf("Create = %+v %v", created, err)
	}
	// Creating again returns the existing session.
	again, err := sm.Create(id)
	if err != nil || again != created {
		t.Fatalf("Create duplicate = %p want %p", again, created)
	}
	if _, err := sm.Create(SessionID{}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("Create invalid err = %v", err)
	}
	if got, ok := sm.Get(id); !ok || got != created {
		t.Fatalf("Get after create = %p %v", got, ok)
	}
	// Touch keeps the session alive.
	advance(6 * time.Minute)
	sm.Touch(id)
	advance(6 * time.Minute)
	if _, ok := sm.Get(id); !ok {
		t.Fatal("touched session expired early")
	}
	// RefreshSessions reports expired sessions and removes them.
	alive := sessionTestID(3)
	if _, err := sm.GetOrCreate(alive); err != nil {
		t.Fatal(err)
	}
	advance(5 * time.Minute) // id idle 5m, alive idle 5m
	advance(6 * time.Minute) // both idle >10m now
	expired := sm.RefreshSessions([]SessionID{id, alive, sessionTestID(9)})
	if len(expired) != 2 {
		t.Fatalf("RefreshSessions expired = %v want 2", expired)
	}
	if _, ok := sm.Get(id); ok {
		t.Fatal("expired session still present after refresh")
	}
	// Expired GetOrCreate returns NoSuchSession error.
	expiredID := sessionTestID(4)
	if _, err := sm.GetOrCreate(expiredID); err != nil {
		t.Fatal(err)
	}
	advance(11 * time.Minute)
	_, err = sm.GetOrCreate(expiredID)
	if !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("expired GetOrCreate err = %v", err)
	}
	if code, _, _ := MapError(err); code != CodeNoSuchSession {
		t.Fatalf("expired session code = %d want %d", code, CodeNoSuchSession)
	}
	// Sweep removes idle sessions.
	s1, _ := sm.GetOrCreate(sessionTestID(5))
	_ = s1
	advance(11 * time.Minute)
	if n := sm.Sweep(); n < 1 {
		t.Fatalf("Sweep removed %d want >=1", n)
	}
	// New session after timeout; EndSessions removes by id.
	s2 := sessionTestID(6)
	if _, err := sm.GetOrCreate(s2); err != nil {
		t.Fatal(err)
	}
	sm.EndSession(s2)
	if _, ok := sm.Get(s2); ok {
		t.Fatal("EndSession did not remove session")
	}
}

func TestSessionManagerRetryableWritesAndStore(t *testing.T) {
	sm := NewSessionManager(time.Hour)
	sess, err := sm.GetOrCreate(sessionTestID(10))
	if err != nil {
		t.Fatal(err)
	}
	if retry, err := sm.CheckTxnNumber(sess, 1); err != nil || retry {
		t.Fatalf("first txnNumber retry=%v err=%v", retry, err)
	}
	if retry, err := sm.CheckTxnNumber(sess, 1); err != nil || !retry {
		t.Fatalf("duplicate txnNumber retry=%v err=%v", retry, err)
	}
	if retry, err := sm.CheckTxnNumber(sess, 2); err != nil || retry {
		t.Fatalf("next txnNumber retry=%v err=%v", retry, err)
	}
	if _, err := sm.CheckTxnNumber(sess, 1); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("stale txnNumber err = %v", err)
	} else if code, _, _ := MapError(err); code != CodeNoSuchTransaction {
		t.Fatalf("stale txn code = %d", code)
	}
	if retry, err := sm.CheckTxnNumber(nil, 1); !core.IsKind(err, core.KindValidation) || retry {
		t.Fatalf("nil session check err=%v retry=%v", err, retry)
	}
	if retry, err := sm.CheckTxnNumber(sess, 0); err != nil || retry {
		t.Fatalf("txnNumber 0 retry=%v err=%v", retry, err)
	}
	reply := []byte{1, 2, 3}
	sm.CacheReply(sess, 2, reply)
	got, ok := sm.GetCachedReply(sess, 2)
	if !ok || string(got) != string(reply) {
		t.Fatalf("cached reply = %v %v", got, ok)
	}
	// Returned copy is detached from the cache.
	got[0] = 9
	again, _ := sm.GetCachedReply(sess, 2)
	if again[0] != 1 {
		t.Fatal("GetCachedReply returned aliased slice")
	}
	if _, ok := sm.GetCachedReply(sess, 99); ok {
		t.Fatal("unexpected cached reply")
	}

	// Restart persistence through the RetryableWriteStore seam.
	store := &fakeRetryStore{data: map[string][]byte{}}
	sm2 := NewSessionManager(time.Hour, store)
	sess2, _ := sm2.GetOrCreate(sessionTestID(11))
	sm2.CacheReply(sess2, 7, []byte("durable"))
	sm3 := NewSessionManager(time.Hour, store)
	sess3, _ := sm3.GetOrCreate(sessionTestID(11))
	loaded, ok := sm3.GetCachedReply(sess3, 7)
	if !ok || string(loaded) != "durable" {
		t.Fatalf("durable cached reply = %q %v", loaded, ok)
	}
	if store.saveCalls == 0 {
		t.Fatal("store Save not called")
	}
}

type fakeRetryStore struct {
	mu        sync.Mutex
	data      map[string][]byte
	saveCalls int
}

func (s *fakeRetryStore) key(id SessionID, txn uint64) string {
	return id.String() + ":" + string(rune('0'+txn%10))
}

func (s *fakeRetryStore) Load(id SessionID, txnNumber uint64) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.data[s.key(id, txnNumber)]
	return append([]byte(nil), b...), ok, nil
}

func (s *fakeRetryStore) Save(id SessionID, txnNumber uint64, reply []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[s.key(id, txnNumber)] = append([]byte(nil), reply...)
	s.saveCalls++
	return nil
}

func (s *fakeRetryStore) DeleteBefore(id SessionID, txnNumber uint64) error { return nil }

func TestSessionManagerConcurrentRace(t *testing.T) {
	sm := NewSessionManager(time.Hour)
	id := sessionTestID(20)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				sess, err := sm.GetOrCreate(id)
				if err != nil {
					t.Errorf("GetOrCreate: %v", err)
					return
				}
				sm.Touch(id)
				sm.CacheReply(sess, 1, []byte{byte(g), byte(i)})
				_, _ = sm.GetCachedReply(sess, 1)
				sm.CheckTxnNumber(sess, 1)
				sm.RefreshSessions([]SessionID{id})
			}
		}(g)
	}
	wg.Wait()
	sm.Sweep()
}

func TestLogicalSessionCausalTokensAndConcerns(t *testing.T) {
	sm := NewSessionManager(time.Hour)
	sess, err := sm.GetOrCreate(sessionTestID(30))
	if err != nil {
		t.Fatal(err)
	}
	if tok := sess.CausalToken(); tok.HasClusterTime || tok.ClusterTime != 0 || tok.OperationTime != 0 {
		t.Fatalf("initial causal token = %+v", tok)
	}
	if got := sess.AdvanceClusterTime(100); got != 100 {
		t.Fatalf("AdvanceClusterTime = %d", got)
	}
	if got := sess.AdvanceClusterTime(50); got != 100 {
		t.Fatalf("AdvanceClusterTime moved backwards: %d", got)
	}
	if got := sess.ObserveOperationTime(80); got != 80 {
		t.Fatalf("ObserveOperationTime = %d", got)
	}
	if got := sess.ObserveOperationTime(120); got != 120 {
		t.Fatalf("ObserveOperationTime max = %d", got)
	}
	tok := sess.CausalToken()
	if !tok.HasClusterTime || tok.ClusterTime < 120 || tok.OperationTime != 120 {
		t.Fatalf("causal token = %+v", tok)
	}
	rc := &ReadConcern{Level: "majority", AfterClusterTime: new(uint64)}
	wc := &WriteConcern{WMajority: true}
	sess.SetConcerns(rc, wc)
	gotRC, gotWC := sess.Concerns()
	if gotRC == nil || gotRC.Level != "majority" || gotWC == nil || !gotWC.WMajority {
		t.Fatalf("Concerns = %+v %+v", gotRC, gotWC)
	}
	// Mutating the caller/returned copies does not mutate stored state.
	rc.Level = "local"
	gotRC.Level = "snapshot"
	againRC, _ := sess.Concerns()
	if againRC.Level != "majority" {
		t.Fatalf("stored concern mutated: %+v", againRC)
	}
	// Nil session helpers are safe.
	var nilSess *LogicalSession
	if nilSess.AdvanceClusterTime(5) != 5 || nilSess.CausalToken().HasClusterTime {
		t.Fatal("nil logical session helpers returned unexpected values")
	}
	nilSess.SetConcerns(rc, wc)
	_, _ = nilSess.Concerns()
}

func TestProtocolSessionStateHelpers(t *testing.T) {
	sess := &Session{ID: sessionTestID(40)}
	defer ClearSessionState(sess)
	if _, ok := GetSessionPrincipal(sess); ok {
		t.Fatal("fresh session authenticated")
	}
	p := security.Principal{Name: "alice", Roles: []string{"readWrite"}, Attributes: map[string]string{"tenant": "t1"}}
	SetSessionPrincipal(sess, p, true)
	got, auth := GetSessionPrincipal(sess)
	if !auth || got.Name != "alice" || len(got.Roles) != 1 || got.Attributes["tenant"] != "t1" {
		t.Fatalf("principal = %+v auth=%v", got, auth)
	}
	got.Roles[0] = "root"
	got.Attributes["tenant"] = "evil"
	again, _ := GetSessionPrincipal(sess)
	if again.Roles[0] != "readWrite" || again.Attributes["tenant"] != "t1" {
		t.Fatalf("principal alias mutated: %+v", again)
	}
	rc := &ReadConcern{Level: "snapshot"}
	wc := &WriteConcern{J: boolPtr(true)}
	SetSessionConcerns(sess, rc, wc)
	gotRC, gotWC := GetSessionConcerns(sess)
	if gotRC == nil || gotRC.Level != "snapshot" || gotWC == nil || gotWC.J == nil || !*gotWC.J {
		t.Fatalf("session concerns = %+v %+v", gotRC, gotWC)
	}
	SetSessionClusterTimes(sess, 100, 50)
	SetSessionClusterTimes(sess, 40, 120)
	tok := GetSessionCausalToken(sess)
	if !tok.HasClusterTime || tok.ClusterTime != 120 || tok.OperationTime != 120 {
		t.Fatalf("session causal token = %+v", tok)
	}
	ClearSessionState(sess)
	if _, ok := GetSessionPrincipal(sess); ok {
		t.Fatal("ClearSessionState did not clear principal")
	}
	// Nil sessions are tolerated.
	SetSessionPrincipal(nil, p, true)
	SetSessionConcerns(nil, rc, wc)
	SetSessionClusterTimes(nil, 1, 2)
	ClearSessionState(nil)
	if _, ok := GetSessionPrincipal(nil); ok {
		t.Fatal("nil session authenticated")
	}
}

func boolPtr(v bool) *bool { return &v }
