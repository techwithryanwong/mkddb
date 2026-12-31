package txn

import (
	"context"
	"encoding/binary"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type replicaWaitCall struct {
	acks    uint32
	lsn     core.LSN
	timeout time.Duration
}

type fakeReplica struct {
	mu          sync.Mutex
	size        uint32
	waits       []replicaWaitCall
	waitErr     error
	readIndex   ClusterTime
	readErr     error
	readCalls   int
	clusterWait []ClusterTime
	clusterErr  error
}

func (f *fakeReplica) ReplicaSetSize() uint32 {
	if f.size == 0 {
		return 3
	}
	return f.size
}

func (f *fakeReplica) WaitForAcks(ctx context.Context, acks uint32, lsn core.LSN, timeout time.Duration) error {
	f.mu.Lock()
	f.waits = append(f.waits, replicaWaitCall{acks: acks, lsn: lsn, timeout: timeout})
	err := f.waitErr
	f.mu.Unlock()
	if err != nil {
		return err
	}
	if ctx != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}
	return nil
}

func (f *fakeReplica) ReadIndex(ctx context.Context) (ClusterTime, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.readCalls++
	return f.readIndex, f.readErr
}

func (f *fakeReplica) WaitForClusterTime(ctx context.Context, target ClusterTime) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.clusterWait = append(f.clusterWait, target)
	return f.clusterErr
}

func (f *fakeReplica) lastWait() replicaWaitCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.waits) == 0 {
		return replicaWaitCall{}
	}
	return f.waits[len(f.waits)-1]
}

func (f *fakeReplica) waitCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.waits)
}

type levelRecordingStore struct {
	*MemStore
	mu     sync.Mutex
	levels []core.DurabilityLevel
}

func (s *levelRecordingStore) CommitWAL(payload []byte, level core.DurabilityLevel) (core.LSN, error) {
	s.mu.Lock()
	s.levels = append(s.levels, level)
	s.mu.Unlock()
	return s.MemStore.CommitWAL(payload, level)
}

func (s *levelRecordingStore) lastLevel() core.DurabilityLevel {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.levels) == 0 {
		return core.DurabilityEphemeral
	}
	return s.levels[len(s.levels)-1]
}

func TestWriteConcernRequiredAcksAndDurability(t *testing.T) {
	if got := DefaultWriteConcern().RequiredAcks(); got != 1 {
		t.Fatalf("default RequiredAcks = %d want 1", got)
	}
	// Majority must not panic and maps to the default 3-member quorum.
	maj := WriteConcern{Majority: true}
	if got := maj.RequiredAcks(); got != DefaultMajorityAcks {
		t.Fatalf("majority RequiredAcks = %d want %d", got, DefaultMajorityAcks)
	}
	cases := []struct {
		wc      WriteConcern
		members uint32
		want    uint32
	}{
		{WriteConcern{Majority: true}, 3, 2},
		{WriteConcern{Majority: true}, 5, 3},
		{WriteConcern{Majority: true}, 1, 1},
		{WriteConcern{Majority: true, W: 5}, 3, 5},
		{WriteConcern{Majority: true}, 0, DefaultMajorityAcks},
		{WriteConcern{W: 1}, 3, 1},
		{WriteConcern{W: 0}, 3, 0},
	}
	for _, tc := range cases {
		if got := tc.wc.RequiredAcksForMembers(tc.members); got != tc.want {
			t.Fatalf("%+v members=%d acks=%d want %d", tc.wc, tc.members, got, tc.want)
		}
	}
	if got := (WriteConcern{Journal: true}).DurabilityLevel(); got != core.DurabilityStrict {
		t.Fatalf("journal durability = %v want strict", got)
	}
	if got := (WriteConcern{W: 1}).DurabilityLevel(); got != core.DurabilityBalanced {
		t.Fatalf("w:1 durability = %v want balanced", got)
	}
	if got := (WriteConcern{W: 0}).DurabilityLevel(); got != core.DurabilityEphemeral {
		t.Fatalf("w:0 durability = %v want ephemeral", got)
	}
	if err := (WriteConcern{W: 2, Majority: true}).Validate(); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("majority+numeric validation err = %v", err)
	}
	if err := (WriteConcern{Majority: true}).Validate(); err != nil {
		t.Fatalf("majority validation: %v", err)
	}
	// ClusterTime helpers.
	ct := ClusterTimeFromTimestamp(ClusterTime{Time: 5000, Inc: 7}.Timestamp())
	if ct.Time != 5000 || ct.Inc != 7 {
		t.Fatalf("cluster time timestamp roundtrip = %+v", ct)
	}
	if CompareClusterTime(ClusterTime{Time: 1}, ClusterTime{Time: 2}) >= 0 {
		t.Fatal("cluster time compare failed")
	}
	if got := MaxClusterTime(ClusterTime{Time: 1}, ClusterTime{Time: 2}); got.Time != 2 {
		t.Fatalf("max cluster time = %+v", got)
	}
	if _, err := ParseReadConcern("bogus"); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad read concern err = %v", err)
	}
	for level, want := range map[string]ReadConcern{"local": ReadLocal, "majority": ReadMajority, "snapshot": ReadSnapshot, "linearizable": ReadLinearizable} {
		got, err := ParseReadConcern(level)
		if err != nil || got != want {
			t.Fatalf("ParseReadConcern(%q) = %v %v", level, got, err)
		}
	}
}

func TestWriteConcernReplicationAcksAndTimeout(t *testing.T) {
	replica := &fakeReplica{size: 3}
	store := &levelRecordingStore{MemStore: NewMemStore()}
	mgr := NewTxnManagerFromConfig(TxnManagerConfig{Store: store, Replica: replica})
	ctx := context.Background()

	tx, err := mgr.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Put("c", nil, []byte("m")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(WriteConcern{Majority: true, WTimeoutMS: 250}); err != nil {
		t.Fatal(err)
	}
	if replica.waitCount() != 1 {
		t.Fatalf("majority wait calls = %d want 1", replica.waitCount())
	}
	call := replica.lastWait()
	if call.acks != 2 || call.timeout != 250*time.Millisecond || call.lsn == 0 {
		t.Fatalf("majority wait call = %+v", call)
	}
	if tx.OperationTime.IsZero() {
		t.Fatal("commit did not assign operationTime")
	}
	if store.lastLevel() != core.DurabilityBalanced {
		t.Fatalf("majority WAL level = %v", store.lastLevel())
	}

	// Journal maps to Strict.
	tx2, _ := mgr.Begin(ctx)
	if _, err := tx2.Put("c", nil, []byte("j")); err != nil {
		t.Fatal(err)
	}
	if err := tx2.Commit(WriteConcern{W: 1, Journal: true}); err != nil {
		t.Fatal(err)
	}
	if store.lastLevel() != core.DurabilityStrict {
		t.Fatalf("journal WAL level = %v want strict", store.lastLevel())
	}
	// w:0 is fire-and-forget: ephemeral and no replication barrier wait.
	before := replica.waitCount()
	tx3, _ := mgr.Begin(ctx)
	if _, err := tx3.Put("c", nil, []byte("z")); err != nil {
		t.Fatal(err)
	}
	if err := tx3.Commit(WriteConcern{W: 0}); err != nil {
		t.Fatal(err)
	}
	if replica.waitCount() != before {
		t.Fatalf("w:0 unexpectedly waited for replication")
	}
	if store.lastLevel() != core.DurabilityEphemeral {
		t.Fatalf("w:0 WAL level = %v want ephemeral", store.lastLevel())
	}

	// Acknowledgement timeout surfaces UnknownTransactionCommitResult hint.
	replica.waitErr = core.Newf(core.KindTimeout, "replica ack timeout")
	tx4, _ := mgr.Begin(ctx)
	if _, err := tx4.Put("c", nil, []byte("t")); err != nil {
		t.Fatal(err)
	}
	err = tx4.Commit(WriteConcern{Majority: true, WTimeoutMS: 1})
	if !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("timeout commit err = %v", err)
	}
	if e, ok := core.AsError(err); !ok || e.Details["transaction_label"] != "UnknownTransactionCommitResult" {
		t.Fatalf("timeout commit detail = %+v", err)
	}
	if tx4.State != StateCommitted {
		t.Fatalf("tx state after local commit = %v want committed", tx4.State)
	}

	// Explicit w beyond available members without a replication hook fails
	// cleanly instead of panicking.
	noReplica := NewTxnManager(NewMemStore())
	tx5, _ := noReplica.Begin(ctx)
	if _, err := tx5.Put("c", nil, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := tx5.Commit(WriteConcern{W: 2}); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("w:2 without replica err = %v", err)
	}
}

func TestReadConcernsLinearizableMajorityAndCausalTokens(t *testing.T) {
	clock := &fakeClock{}
	clock.Set(100_000)
	replica := &fakeReplica{
		size:      3,
		readIndex: ClusterTime{Time: 150_000, Inc: 3},
	}
	var causalMu sync.Mutex
	var causalTargets []ClusterTime
	causal := func(ctx context.Context, target ClusterTime) error {
		causalMu.Lock()
		causalTargets = append(causalTargets, target)
		causalMu.Unlock()
		return nil
	}
	mgr := NewTxnManagerFromConfig(TxnManagerConfig{
		Store:      NewMemStore(),
		Clock:      clock,
		Replica:    replica,
		CausalWait: causal,
	})
	ctx := context.Background()
	// Seed a document.
	if err := mgr.Autocommit(ctx, func(tx *Transaction) error {
		_, err := tx.Put("c", nil, []byte("seed"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// Linearizable read calls ReadIndex and advances cluster time to its index.
	lin, err := mgr.Begin(ctx, ReadLinearizable)
	if err != nil {
		t.Fatal(err)
	}
	if replica.readCalls != 1 {
		t.Fatalf("linearizable ReadIndex calls = %d want 1", replica.readCalls)
	}
	if ct := mgr.ClusterTime(); CompareClusterTime(ct, replica.readIndex) < 0 {
		t.Fatalf("cluster time %+v did not advance to read index %+v", ct, replica.readIndex)
	}
	_ = lin.Abort()
	// Majority read also invokes the read-index barrier.
	maj, err := mgr.Begin(ctx, ReadMajority)
	if err != nil {
		t.Fatal(err)
	}
	if replica.readCalls != 2 {
		t.Fatalf("majority ReadIndex calls = %d want 2", replica.readCalls)
	}
	_ = maj.Abort()
	// ReadIndex error aborts Begin.
	replica.readErr = core.Newf(core.KindTimeout, "no quorum")
	if _, err := mgr.Begin(ctx, ReadLinearizable); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("ReadIndex failure err = %v", err)
	}
	replica.readErr = nil

	// afterClusterTime waits through the causal hook and advances the token.
	target := ClusterTime{Time: 500_000, Inc: 1}
	tx, err := mgr.Begin(ctx, BeginOptions{
		Isolation:        IsolationSnapshot,
		ReadConcern:      ReadSnapshot,
		AfterClusterTime: &target,
		MaxWait:          time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	causalMu.Lock()
	if len(causalTargets) != 1 || CompareClusterTime(causalTargets[0], target) != 0 {
		t.Fatalf("causal targets = %+v", causalTargets)
	}
	causalMu.Unlock()
	if CompareClusterTime(mgr.ClusterTime(), target) < 0 {
		t.Fatalf("manager cluster time did not reach afterClusterTime")
	}
	if _, err := tx.Put("c", nil, []byte("causal")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if tx.AfterClusterTime == nil || CompareClusterTime(*tx.AfterClusterTime, target) != 0 {
		t.Fatalf("tx afterClusterTime = %+v", tx.AfterClusterTime)
	}
	if CompareClusterTime(tx.OperationTime, target) < 0 {
		t.Fatalf("operationTime %+v < afterClusterTime %+v", tx.OperationTime, target)
	}

	// Monotonic operation times across sequential commits.
	prev := tx.OperationTime
	for i := 0; i < 5; i++ {
		txn, err := mgr.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := txn.Put("c", nil, []byte("m")); err != nil {
			t.Fatal(err)
		}
		if err := txn.Commit(); err != nil {
			t.Fatal(err)
		}
		if CompareClusterTime(txn.OperationTime, prev) <= 0 {
			t.Fatalf("operationTime not monotonic: %+v after %+v", txn.OperationTime, prev)
		}
		prev = txn.OperationTime
	}

	// Without causal/replication hooks an unsatisfied afterClusterTime times out.
	plain := NewTxnManager(NewMemStore())
	future := ClusterTime{Time: 1 << 40, Inc: 1}
	if _, err := plain.Begin(ctx, BeginOptions{AfterClusterTime: &future}); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("unsatisfied afterClusterTime err = %v", err)
	}
	// Replica WaitForClusterTime is used when no explicit CausalWait is set.
	r2 := &fakeReplica{size: 3}
	mgr2 := NewTxnManagerFromConfig(TxnManagerConfig{Store: NewMemStore(), Replica: r2})
	future2 := ClusterTime{Time: uint64(core.SystemClock{}.NowMs()) + 10_000_000, Inc: 2}
	if _, err := mgr2.Begin(ctx, BeginOptions{AfterClusterTime: &future2}); err != nil {
		t.Fatal(err)
	}
	r2.mu.Lock()
	n := len(r2.clusterWait)
	r2.mu.Unlock()
	if n != 1 {
		t.Fatalf("replica WaitForClusterTime calls = %d want 1", n)
	}
}

func TestReadCommittedRefresherSeesNewCommits(t *testing.T) {
	store := NewMemStore()
	mgr := NewTxnManager(store)
	ctx := context.Background()
	var id core.DocID
	if err := mgr.Autocommit(ctx, func(tx *Transaction) error {
		var err error
		id, err = tx.Put("c", nil, []byte("v1"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// Snapshot isolation keeps the transaction view fixed.
	snap, err := mgr.Begin(ctx, IsolationSnapshot, ReadLocal)
	if err != nil {
		t.Fatal(err)
	}
	// ReadCommitted refreshes its snapshot per statement.
	rc, err := mgr.Begin(ctx, IsolationReadCommitted, ReadLocal)
	if err != nil {
		t.Fatal(err)
	}
	get := func(tx *Transaction) string {
		rec, ok, err := tx.Get("c", id)
		if err != nil || !ok {
			t.Fatalf("get: ok=%v err=%v", ok, err)
		}
		return string(rec.Bytes)
	}
	if got := get(snap); got != "v1" {
		t.Fatalf("snapshot initial = %q", got)
	}
	if got := get(rc); got != "v1" {
		t.Fatalf("read committed initial = %q", got)
	}
	if err := mgr.Autocommit(ctx, func(tx *Transaction) error {
		_, err := tx.Put("c", &id, []byte("v2"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if got := get(rc); got != "v2" {
		t.Fatalf("read committed after commit = %q want v2", got)
	}
	if got := get(snap); got != "v1" {
		t.Fatalf("snapshot changed to %q want v1", got)
	}
	_ = snap.Abort()
	_ = rc.Abort()
}

func TestConditionalWriteCAS(t *testing.T) {
	store := NewMemStore()
	mgr := NewTxnManager(store)
	ctx := context.Background()
	var id core.DocID
	if err := mgr.Autocommit(ctx, func(tx *Transaction) error {
		var err error
		id, err = tx.Put("c", nil, []byte("v1"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// CAS with matching version succeeds.
	tx, _ := mgr.Begin(ctx)
	if err := tx.CompareAndSwap("c", id, 1, []byte("v2")); err != nil {
		t.Fatalf("CAS match: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	// Stale expected version conflicts with details.
	tx2, _ := mgr.Begin(ctx)
	err := tx2.PutIfVersion("c", id, 1, []byte("stale"))
	if !core.IsKind(err, core.KindConflict) {
		t.Fatalf("stale CAS err = %v want conflict", err)
	}
	if e, ok := core.AsError(err); !ok || e.Details["reason"] != "cas_version_mismatch" || e.Details["expected_version"] != "1" {
		t.Fatalf("CAS conflict details = %+v", e)
	}
	_ = tx2.Abort()
	// CAS on absent document with expected version 0 creates it.
	missing := core.DocID(999)
	tx3, _ := mgr.Begin(ctx)
	if err := tx3.PutIfVersion("c", missing, 0, []byte("new")); err != nil {
		t.Fatalf("insert CAS: %v", err)
	}
	if err := tx3.Commit(); err != nil {
		t.Fatal(err)
	}
	ro, _ := mgr.Begin(ctx)
	defer ro.Abort()
	rec, ok, err := ro.Get("c", missing)
	if err != nil || !ok || string(rec.Bytes) != "new" {
		t.Fatalf("CAS insert read: ok=%v rec=%+v err=%v", ok, rec, err)
	}
}

func TestTransferInvariantsUnderConcurrency(t *testing.T) {
	store := NewMemStore()
	mgr := NewTxnManager(store)
	ctx := context.Background()
	encode := func(v int64) []byte {
		b := make([]byte, 8)
		binary.LittleEndian.PutUint64(b, uint64(v))
		return b
	}
	decode := func(b []byte) int64 { return int64(binary.LittleEndian.Uint64(b)) }
	ids := []core.DocID{1, 2}
	for _, id := range ids {
		if err := mgr.Autocommit(ctx, func(tx *Transaction) error {
			_, err := tx.Put("acct", &id, encode(50))
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				from, to := ids[seed%2], ids[(seed+1)%2]
				if i%2 == 1 {
					from, to = to, from
				}
				err := RetryTx(ctx, mgr, func(tx *Transaction) error {
					a, ok, err := tx.Get("acct", from)
					if err != nil || !ok {
						return err
					}
					b, ok, err := tx.Get("acct", to)
					if err != nil || !ok {
						return err
					}
					av, bv := decode(a.Bytes), decode(b.Bytes)
					if av <= 0 {
						return nil
					}
					if _, err := tx.Put("acct", &from, encode(av-1)); err != nil {
						return err
					}
					if _, err := tx.Put("acct", &to, encode(bv+1)); err != nil {
						return err
					}
					return nil
				}, 100)
				if err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("transfer error: %v", err)
	}
	ro, _ := mgr.Begin(ctx)
	defer ro.Abort()
	total := int64(0)
	for _, id := range ids {
		rec, ok, err := ro.Get("acct", id)
		if err != nil || !ok {
			t.Fatalf("acct %d: ok=%v err=%v", id, ok, err)
		}
		v := decode(rec.Bytes)
		if v < 0 {
			t.Fatalf("negative balance %d", v)
		}
		total += v
	}
	if total != 100 {
		t.Fatalf("total balance = %d want 100", total)
	}
}

func TestCommitConflictCarriesTransientLabelDetail(t *testing.T) {
	mgr := NewTxnManager(NewMemStore())
	ctx := context.Background()
	tx1, _ := mgr.Begin(ctx)
	id, err := tx1.Put("c", nil, []byte("a"))
	if err != nil {
		t.Fatal(err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatal(err)
	}
	// A stale snapshot write conflicts with transient label detail.
	tx3, _ := mgr.Begin(ctx)
	_, _, _ = tx3.Get("c", id)
	_, _ = tx3.Put("c", &id, []byte("c"))
	if err := mgr.Autocommit(ctx, func(tx *Transaction) error {
		_, err := tx.Put("c", &id, []byte("winner"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	err = tx3.Commit()
	if !core.IsKind(err, core.KindConflict) {
		t.Fatalf("conflict err = %v", err)
	}
	if e, ok := core.AsError(err); !ok || e.Details["transaction_label"] != "TransientTransactionError" {
		t.Fatalf("conflict label detail = %+v", err)
	}
}
