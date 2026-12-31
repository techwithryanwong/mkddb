package server

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestCommandPoolLimitsAndReleases(t *testing.T) {
	p := NewCommandPool(CommandPoolConfig{MaxActive: 1, MaxWait: 20 * time.Millisecond})
	rel, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Acquire(context.Background()); core.KindOf(err) != core.KindOverloaded {
		t.Fatalf("second acquire err = %v, want KindOverloaded", err)
	}
	rel()
	rel2, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	rel2()
	st := p.Stats()
	if st.Acquired != 2 || st.Timeouts != 1 || st.Active != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestCommandPoolDisabled(t *testing.T) {
	p := NewCommandPool(CommandPoolConfig{})
	rel, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	rel()
}

func TestCommandPoolImmediateTimeoutWhenFull(t *testing.T) {
	p := NewCommandPool(CommandPoolConfig{MaxActive: 1, MaxWait: 0})
	rel, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = p.Acquire(context.Background())
	if core.KindOf(err) != core.KindOverloaded {
		t.Fatalf("immediate timeout err = %v, want KindOverloaded", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("MaxWait=0 blocked for %s instead of failing immediately", elapsed)
	}
	st := p.Stats()
	if st.Timeouts != 1 || st.Active != 1 || st.Acquired != 1 {
		t.Fatalf("stats = %+v", st)
	}
	rel()
	if st := p.Stats(); st.Active != 0 {
		t.Fatalf("active after release = %d", st.Active)
	}
}

func TestCommandPoolQueueFairnessNoStarvation(t *testing.T) {
	p := NewCommandPool(CommandPoolConfig{MaxActive: 2, MaxWait: 2 * time.Second})
	const workers = 16
	var wg sync.WaitGroup
	var successes atomic.Int64
	errCh := make(chan error, workers)
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			rel, err := p.Acquire(context.Background())
			if err != nil {
				errCh <- err
				return
			}
			successes.Add(1)
			time.Sleep(time.Millisecond)
			rel()
		}()
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("acquire failed (starvation/timeout): %v", err)
	}
	st := p.Stats()
	if successes.Load() != workers || st.Acquired != workers || st.Timeouts != 0 || st.Active != 0 || st.Queued != 0 {
		t.Fatalf("stats = %+v successes=%d", st, successes.Load())
	}
}

func TestCommandPoolContextCancellationWhileQueued(t *testing.T) {
	p := NewCommandPool(CommandPoolConfig{MaxActive: 1, MaxWait: 5 * time.Second})
	rel, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = p.Acquire(ctx)
	if err == nil {
		t.Fatal("queued acquire should fail when context expires")
	}
	if core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("context cancellation misclassified as pool timeout: %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("queued acquire ignored context deadline")
	}
	st := p.Stats()
	if st.Active != 1 || st.Queued != 0 {
		t.Fatalf("stats after canceled queue = %+v", st)
	}
	rel()
	if st := p.Stats(); st.Active != 0 {
		t.Fatalf("active after release = %d", st.Active)
	}
}

func TestCommandPoolConcurrentRaceSafeCounters(t *testing.T) {
	p := NewCommandPool(CommandPoolConfig{MaxActive: 4, MaxWait: 500 * time.Millisecond})
	var wg sync.WaitGroup
	var successes atomic.Int64
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				rel, err := p.Acquire(context.Background())
				if err != nil {
					continue
				}
				successes.Add(1)
				_ = p.Stats()
				rel()
			}
		}()
	}
	wg.Wait()
	st := p.Stats()
	if st.Active != 0 || st.Queued != 0 || int64(successes.Load()) != st.Acquired {
		t.Fatalf("race stats = %+v successes=%d", st, successes.Load())
	}
	if maxActive := int64(4); st.Active > maxActive {
		t.Fatalf("active exceeded cap: %d", st.Active)
	}
}

func TestBufferPoolReuseAndLeakTracking(t *testing.T) {
	pool := NewBufferPool(2048)
	const n = 20
	for i := 0; i < n; i++ {
		b := pool.Get()
		if cap(b) < 2048 || len(b) != 0 {
			t.Fatalf("buffer cap=%d len=%d", cap(b), len(b))
		}
		pool.Put(b)
	}
	st := pool.Stats()
	if st.Gets != n || st.Puts != n || st.Active != 0 {
		t.Fatalf("pool stats = %+v", st)
	}
	if st.Reused == 0 {
		t.Fatalf("buffer pool never reused a buffer: %+v", st)
	}
	// A discarded small buffer still clears active accounting.
	b := pool.Get()
	pool.Put(b[:0:1])
	if st := pool.Stats(); st.Active != 0 {
		t.Fatalf("active after discard = %+v", st)
	}
}

type bytesTestStream struct {
	data   []byte
	off    int
	closed bool
}

func (s *bytesTestStream) Read(p []byte) (int, error) {
	if s.off >= len(s.data) {
		return 0, context.Canceled
	}
	n := copy(p, s.data[s.off:])
	s.off += n
	return n, nil
}
func (s *bytesTestStream) Write(p []byte) (int, error) { return len(p), nil }
func (s *bytesTestStream) Close() error                { s.closed = true; return nil }

func TestPooledStreamBufferReuseAndBackpressure(t *testing.T) {
	inner := &bytesTestStream{data: []byte("abcdefghij")}
	pool := NewBufferPool(64)
	bp := NewBackpressure(4, 2)
	ps := NewPooledStream(inner, pool, context.Background(), bp.Wait)

	// Reading pauses while the backpressure valve is high.
	bp.Add(4)
	readCh := make(chan string, 1)
	go func() {
		buf := make([]byte, 10)
		n, _ := ps.Read(buf)
		readCh <- string(buf[:n])
	}()
	select {
	case got := <-readCh:
		t.Fatalf("read proceeded while paused: %q", got)
	case <-time.After(30 * time.Millisecond):
	}
	bp.Done(2)
	select {
	case got := <-readCh:
		if got != "abcdefghij" {
			t.Fatalf("pooled read = %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("read did not resume after backpressure drained")
	}
	if err := ps.Close(); err != nil {
		t.Fatal(err)
	}
	if !inner.closed {
		t.Fatal("underlying stream not closed")
	}
	st := pool.Stats()
	if st.Gets != 1 || st.Puts != 1 || st.Active != 0 {
		t.Fatalf("buffer stats after pooled stream = %+v", st)
	}
}

func TestBackpressureValveTransitionsAndCancel(t *testing.T) {
	bp := NewBackpressure(5, 2)
	if bp.Paused() || bp.Pending() != 0 {
		t.Fatalf("new valve paused=%v pending=%d", bp.Paused(), bp.Pending())
	}
	bp.Add(4)
	if bp.Paused() {
		t.Fatal("paused below high-water")
	}
	bp.Add(1)
	if !bp.Paused() || bp.HighWaterHits() != 1 {
		t.Fatalf("paused=%v hits=%d", bp.Paused(), bp.HighWaterHits())
	}
	bp.Done(2) // pending 3 > low 2, stays paused
	if !bp.Paused() {
		t.Fatal("resumed above low-water")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := bp.Wait(ctx); err == nil {
		t.Fatal("Wait returned nil while paused")
	}
	bp.Done(1) // pending 2 <= low 2, resumes
	if bp.Paused() {
		t.Fatal("did not resume at low-water")
	}
	if err := bp.Wait(context.Background()); err != nil {
		t.Fatalf("Wait after resume: %v", err)
	}
	// Context cancellation wakes a paused waiter.
	bp.SetPending(10)
	ctx2, cancel2 := context.WithCancel(context.Background())
	waitErr := make(chan error, 1)
	go func() { waitErr <- bp.Wait(ctx2) }()
	time.Sleep(10 * time.Millisecond)
	cancel2()
	select {
	case err := <-waitErr:
		if err == nil {
			t.Fatal("Wait returned nil after cancel")
		}
	case <-time.After(time.Second):
		t.Fatal("Wait did not wake on cancel")
	}
	bp.SetPending(0)
	if bp.Paused() {
		t.Fatal("SetPending(0) did not resume")
	}
	bp.Add(10)
	bp.Done(10)
	if bp.Pending() != 0 {
		t.Fatalf("pending after full drain = %d", bp.Pending())
	}
}
