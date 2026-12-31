package wal

import (
	"bytes"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// gcFakeWriter is a LogWriter test double that records appended frames and
// sync calls, with optional blocking/fault injection.
type gcFakeWriter struct {
	mu        sync.Mutex
	frames    [][]byte
	size      int64
	syncs     int
	appendErr func(n int, frame []byte) error
	syncErr   func(n int) error

	appendStarted chan struct{}
	appendRelease chan struct{}
	syncStarted   chan struct{}
	syncRelease   chan struct{}
	appendCalls   atomic.Int64
	syncCalls     atomic.Int64
}

func newGCFakeWriter() *gcFakeWriter { return &gcFakeWriter{} }

func (w *gcFakeWriter) Append(frame []byte) error {
	n := int(w.appendCalls.Add(1))
	if w.appendStarted != nil && n == 1 {
		close(w.appendStarted)
	}
	if w.appendRelease != nil && n == 1 {
		<-w.appendRelease
	}
	if w.appendErr != nil {
		if err := w.appendErr(n, frame); err != nil {
			return err
		}
	}
	cp := append([]byte(nil), frame...)
	w.mu.Lock()
	w.frames = append(w.frames, cp)
	w.size += int64(len(cp))
	w.mu.Unlock()
	return nil
}

func (w *gcFakeWriter) Sync() error {
	n := int(w.syncCalls.Add(1))
	if w.syncStarted != nil && n == 1 {
		close(w.syncStarted)
	}
	if w.syncRelease != nil && n == 1 {
		<-w.syncRelease
	}
	if w.syncErr != nil {
		if err := w.syncErr(n); err != nil {
			return err
		}
	}
	w.mu.Lock()
	w.syncs++
	w.mu.Unlock()
	return nil
}

func (w *gcFakeWriter) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.size
}

func (w *gcFakeWriter) frameCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.frames)
}

func (w *gcFakeWriter) syncCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.syncs
}

func (w *gcFakeWriter) frameLSNs(t *testing.T) []core.LSN {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]core.LSN, 0, len(w.frames))
	for i, f := range w.frames {
		rec, err := DecodeFrame(f)
		if err != nil {
			t.Fatalf("frame %d decode: %v", i, err)
		}
		if rec == nil {
			t.Fatalf("frame %d is truncated", i)
		}
		out = append(out, rec.LSN)
	}
	return out
}

func gcInsertFrame(t *testing.T, docID int) []byte {
	t.Helper()
	rec := &Record{
		LSN:          999999, // overwritten by the committer
		TxnID:        core.TxnID(docID),
		CollectionID: 7,
		HasTxn:       true,
		Type:         RecInsert,
		Payload:      EncodeInsertPayload(InsertPayload{DocID: core.DocID(docID), Version: 1, Locator: LocatorRef{Tier: 0, ClassBytes: 128, Slot: 3}, Data: []byte("body")}),
	}
	f := rec.EncodeFrame()
	if f == nil {
		t.Fatal("encode frame failed")
	}
	return f
}

func TestGroupCommitStrictFsyncPerCommit(t *testing.T) {
	w := newGCFakeWriter()
	cfg := DefaultBatchConfig()
	cfg.MaxBatchRecords = 16
	cfg.MaxDelay = 20 * time.Millisecond
	g := NewGroupCommitter(cfg, w)
	defer func() {
		if err := g.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()
	for i := 1; i <= 5; i++ {
		lsn, err := g.Commit(gcInsertFrame(t, i), core.DurabilityStrict)
		if err != nil {
			t.Fatalf("Strict commit %d: %v", i, err)
		}
		if lsn != core.LSN(i) {
			t.Fatalf("Strict commit %d lsn=%d want %d", i, lsn, i)
		}
		if got := w.syncCount(); got != i {
			t.Fatalf("after commit %d syncCount=%d want %d (strict = one fsync per commit)", i, got, i)
		}
	}
	if got := w.frameCount(); got != 5 {
		t.Fatalf("frame count=%d want 5", got)
	}
	// The frames written carry the assigned LSNs and preserve the record body.
	w.mu.Lock()
	frames := append([][]byte(nil), w.frames...)
	w.mu.Unlock()
	for i, f := range frames {
		rec, err := DecodeFrame(f)
		if err != nil || rec == nil {
			t.Fatalf("decode frame %d: rec=%v err=%v", i, rec, err)
		}
		if rec.LSN != core.LSN(i+1) || rec.Type != RecInsert || rec.CollectionID != 7 || rec.TxnID != core.TxnID(i+1) {
			t.Fatalf("frame %d metadata = %+v", i, rec)
		}
		ins, err := DecodeInsertPayload(rec.Payload)
		if err != nil || ins.DocID != core.DocID(i+1) || !bytes.Equal(ins.Data, []byte("body")) {
			t.Fatalf("frame %d payload = %+v err=%v", i, ins, err)
		}
	}
	m := g.Metrics()
	if m.Commits != 5 || m.Fsyncs != 5 || m.Batches != 5 || m.MaxBatchSize != 1 {
		t.Fatalf("metrics = %+v", m)
	}
}

func TestGroupCommitBalancedBatchesConcurrentCommits(t *testing.T) {
	w := newGCFakeWriter()
	cfg := BatchConfig{MaxBatchRecords: 256, MaxDelay: 25 * time.Millisecond}
	g := NewGroupCommitter(cfg, w)
	const n = 64
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, n)
	lsns := make(chan core.LSN, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			lsn, err := g.Commit(gcInsertFrame(t, i+1), core.DurabilityBalanced)
			if err != nil {
				errs <- err
				return
			}
			lsns <- lsn
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	close(lsns)
	for err := range errs {
		t.Fatalf("commit error: %v", err)
	}
	var got []core.LSN
	seen := map[core.LSN]bool{}
	for lsn := range lsns {
		if seen[lsn] {
			t.Fatalf("duplicate LSN %d", lsn)
		}
		seen[lsn] = true
		got = append(got, lsn)
	}
	sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
	for i := 1; i <= n; i++ {
		if got[i-1] != core.LSN(i) {
			t.Fatalf("LSNs are not contiguous 1..n: %v", got)
		}
	}
	syncs := w.syncCount()
	if syncs == 0 || syncs >= n/2 {
		t.Fatalf("Balanced sync count=%d for %d concurrent commits; expected far fewer fsyncs", syncs, n)
	}
	frameLSNs := w.frameLSNs(t)
	if len(frameLSNs) != n {
		t.Fatalf("frames=%d want %d", len(frameLSNs), n)
	}
	for i := 1; i < len(frameLSNs); i++ {
		if frameLSNs[i] <= frameLSNs[i-1] {
			t.Fatalf("frames not written in LSN order: %v", frameLSNs)
		}
	}
	m := g.Metrics()
	if m.Commits != n || m.Batches >= n || m.MaxBatchSize < 2 {
		t.Fatalf("metrics = %+v (expected batching)", m)
	}
	if err := g.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestGroupCommitEphemeralNoFsync(t *testing.T) {
	w := newGCFakeWriter()
	g := NewGroupCommitter(BatchConfig{MaxBatchRecords: 32, MaxDelay: 5 * time.Millisecond}, w)
	for i := 0; i < 10; i++ {
		if _, err := g.Commit(gcInsertFrame(t, i+1), core.DurabilityEphemeral); err != nil {
			t.Fatal(err)
		}
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	if sc := w.syncCount(); sc != 0 {
		t.Fatalf("Ephemeral performed %d fsyncs, want 0", sc)
	}
	if fc := w.frameCount(); fc != 10 {
		t.Fatalf("Ephemeral frames=%d want 10", fc)
	}
	if m := g.Metrics(); m.Fsyncs != 0 {
		t.Fatalf("metrics Fsyncs=%d want 0", m.Fsyncs)
	}
}

func TestGroupCommitFastAcksAfterWriteBackgroundSync(t *testing.T) {
	w := newGCFakeWriter()
	cfg := BatchConfig{MaxBatchRecords: 16, MaxDelay: 2 * time.Millisecond, FastSyncInterval: 40 * time.Millisecond}
	g := NewGroupCommitter(cfg, w)
	for i := 0; i < 5; i++ {
		if _, err := g.Commit(gcInsertFrame(t, i+1), core.DurabilityFast); err != nil {
			t.Fatalf("Fast commit: %v", err)
		}
	}
	// Fast acknowledges after write: no fsync should have been required before ack.
	if w.frameCount() != 5 {
		t.Fatalf("Fast frames=%d want 5 after ack", w.frameCount())
	}
	if sc := w.syncCount(); sc != 0 {
		t.Fatalf("Fast performed synchronous fsync (%d) before background interval", sc)
	}
	deadline := time.Now().Add(2 * time.Second)
	for w.syncCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if w.syncCount() == 0 {
		t.Fatal("Fast background syncer never fsynced")
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	if m := g.Metrics(); m.FastSyncs == 0 {
		t.Fatalf("FastSyncs metric=0: %+v", m)
	}
}

func TestGroupCommitCloseDrainsAndRejectsAfterClose(t *testing.T) {
	w := newGCFakeWriter()
	w.appendStarted = make(chan struct{})
	w.appendRelease = make(chan struct{})
	g := NewGroupCommitter(BatchConfig{MaxBatchRecords: 8, MaxDelay: time.Millisecond}, w)
	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := g.Commit(gcInsertFrame(t, i+1), core.DurabilityStrict); err != nil {
				errs <- err
			}
		}(i)
	}
	select {
	case <-w.appendStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("worker never called Append")
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- g.Close() }()
	select {
	case err := <-closeDone:
		t.Fatalf("Close returned before blocked append drained: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(w.appendRelease)
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not finish after releasing append")
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("in-flight commit failed during drain: %v", err)
	}
	if w.frameCount() != n {
		t.Fatalf("drained frames=%d want %d", w.frameCount(), n)
	}
	if _, err := g.Commit(gcInsertFrame(t, 99), core.DurabilityEphemeral); err == nil {
		t.Fatal("Commit after Close succeeded")
	}
	// Close is idempotent.
	if err := g.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if m := g.Metrics(); !m.Closed {
		t.Fatal("metrics Closed=false after Close")
	}
}

func TestGroupCommitQueueFullOverloaded(t *testing.T) {
	w := newGCFakeWriter()
	w.appendStarted = make(chan struct{})
	w.appendRelease = make(chan struct{})
	cfg := BatchConfig{MaxBatchRecords: 1, MaxDelay: time.Millisecond, QueueSize: 1}
	g := NewGroupCommitter(cfg, w)
	defer g.Close()

	firstDone := make(chan error, 1)
	go func() {
		_, err := g.Commit(gcInsertFrame(t, 1), core.DurabilityStrict)
		firstDone <- err
	}()
	select {
	case <-w.appendStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("first append did not start")
	}
	// Worker is blocked writing request 1; this one fills the single queue slot.
	secondDone := make(chan error, 1)
	go func() {
		_, err := g.Commit(gcInsertFrame(t, 2), core.DurabilityStrict)
		secondDone <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for g.QueueLen() != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	start := time.Now()
	_, err := g.Commit(gcInsertFrame(t, 3), core.DurabilityStrict)
	if !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("queue-full err=%v want KindOverloaded", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("queue-full rejection blocked instead of failing fast")
	}
	if m := g.Metrics(); m.Rejected != 1 {
		t.Fatalf("Rejected=%d want 1", m.Rejected)
	}
	close(w.appendRelease)
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
	if err := <-secondDone; err != nil {
		t.Fatal(err)
	}
}

func TestGroupCommitOrderingUnderConcurrentRace(t *testing.T) {
	w := newGCFakeWriter()
	cfg := BatchConfig{MaxBatchRecords: 32, MaxDelay: time.Millisecond}
	g := NewGroupCommitter(cfg, w)
	const n = 200
	levels := []core.DurabilityLevel{core.DurabilityEphemeral, core.DurabilityBalanced, core.DurabilityStrict}
	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]core.LSN, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i], errs[i] = g.Commit(gcInsertFrame(t, i+1), levels[i%len(levels)])
		}(i)
	}
	close(start)
	wg.Wait()
	seen := make(map[core.LSN]bool, n)
	for i, err := range errs {
		if err != nil {
			t.Fatalf("commit %d: %v", i, err)
		}
		if seen[results[i]] {
			t.Fatalf("duplicate LSN %d from commit %d", results[i], i)
		}
		seen[results[i]] = true
	}
	for lsn := core.LSN(1); lsn <= n; lsn++ {
		if !seen[lsn] {
			t.Fatalf("missing LSN %d", lsn)
		}
	}
	lsns := w.frameLSNs(t)
	if len(lsns) != n {
		t.Fatalf("frames=%d want %d", len(lsns), n)
	}
	for i := 1; i < len(lsns); i++ {
		if lsns[i] <= lsns[i-1] {
			t.Fatalf("frames not in LSN order at %d: %d <= %d", i, lsns[i], lsns[i-1])
		}
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestGroupCommitAppendAndSyncErrors(t *testing.T) {
	w := newGCFakeWriter()
	w.mu.Lock()
	w.appendErr = func(n int, frame []byte) error {
		if len(frame) > FrameHeaderSize && RecordType(frame[FrameHeaderSize]) == RecDelete {
			return core.Newf(core.KindIO, "injected append failure")
		}
		return nil
	}
	w.mu.Unlock()
	g := NewGroupCommitter(BatchConfig{MaxBatchRecords: 1, MaxDelay: time.Millisecond}, w)
	defer g.Close()
	bad := (&Record{LSN: 1, Type: RecDelete, Payload: EncodeDeletePayload(DeletePayload{DocID: 1, Version: 1})}).EncodeFrame()
	if _, err := g.Commit(bad, core.DurabilityStrict); !core.IsKind(err, core.KindIO) {
		t.Fatalf("append error surfaced as %v", err)
	}
	// The committer remains usable after a failed batch.
	if lsn, err := g.Commit(gcInsertFrame(t, 5), core.DurabilityStrict); err != nil || lsn == 0 {
		t.Fatalf("commit after append failure: lsn=%d err=%v", lsn, err)
	}

	w2 := newGCFakeWriter()
	w2.mu.Lock()
	w2.syncErr = func(n int) error { return core.Newf(core.KindIO, "injected fsync failure") }
	w2.mu.Unlock()
	g2 := NewGroupCommitter(BatchConfig{MaxBatchRecords: 4, MaxDelay: time.Millisecond}, w2)
	defer g2.Close()
	if _, err := g2.Commit(gcInsertFrame(t, 1), core.DurabilityBalanced); !core.IsKind(err, core.KindIO) {
		t.Fatalf("sync error surfaced as %v", err)
	}
	if m := g2.Metrics(); m.FsyncErrors != 1 {
		t.Fatalf("FsyncErrors=%d want 1", m.FsyncErrors)
	}
}

func TestGroupCommitRawPayloadAndValidation(t *testing.T) {
	w := newGCFakeWriter()
	g := NewGroupCommitter(DefaultBatchConfig(), w)
	defer g.Close()
	// Raw frame payload (common header + body, no 16-byte frame header).
	rec := &Record{LSN: 0, TxnID: 3, CollectionID: 9, Type: RecInsert, Payload: EncodeInsertPayload(InsertPayload{DocID: 4, Version: 2})}
	frame := rec.EncodeFrame()
	rawPayload := frame[FrameHeaderSize:]
	lsn, err := g.Commit(rawPayload, core.DurabilityBalanced)
	if err != nil {
		t.Fatalf("raw payload commit: %v", err)
	}
	if lsn != 1 {
		t.Fatalf("lsn=%d want 1", lsn)
	}
	w.mu.Lock()
	if len(w.frames) != 1 {
		w.mu.Unlock()
		t.Fatal("frame not written")
	}
	got, err := DecodeFrame(w.frames[0])
	w.mu.Unlock()
	if err != nil || got == nil || got.LSN != 1 || got.Type != RecInsert || got.TxnID != 3 || got.CollectionID != 9 {
		t.Fatalf("decoded raw payload frame = %+v err=%v", got, err)
	}
	if _, err := g.Commit([]byte("x"), core.DurabilityLevel("bogus")); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid durability err=%v", err)
	}
	if _, err := g.Commit(make([]byte, MaxFramePayload+1), core.DurabilityEphemeral); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("oversized payload err=%v", err)
	}
}

func TestGroupCommitDefaultMemoryWriter(t *testing.T) {
	g := NewGroupCommitter(DefaultBatchConfig())
	for i := 0; i < 3; i++ {
		lsn, err := g.Commit(gcInsertFrame(t, i+1), core.DurabilityBalanced)
		if err != nil || lsn != core.LSN(i+1) {
			t.Fatalf("commit %d: lsn=%d err=%v", i, lsn, err)
		}
	}
	if err := g.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	m := g.Metrics()
	if m.Commits != 3 || m.FramesWritten != 3 || m.BytesWritten == 0 {
		t.Fatalf("metrics = %+v", m)
	}
}

func TestGroupCommitWriterFaultPropagationFastViaSetWriter(t *testing.T) {
	g := NewGroupCommitter(BatchConfig{MaxBatchRecords: 4, MaxDelay: time.Millisecond, FastSyncInterval: 5 * time.Millisecond})
	w := newGCFakeWriter()
	g.SetWriter(w)
	if _, err := g.Commit(gcInsertFrame(t, 1), core.DurabilityFast); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for w.syncCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if w.syncCount() == 0 {
		t.Fatal("SetWriter writer did not receive background fast sync")
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
}
