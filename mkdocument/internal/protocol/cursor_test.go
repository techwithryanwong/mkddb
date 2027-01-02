package protocol

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type cursorFakeClock struct{ now atomic.Int64 }

func (c *cursorFakeClock) NowMs() int64        { return c.now.Load() }
func (c *cursorFakeClock) Set(ms int64)        { c.now.Store(ms) }
func (c *cursorFakeClock) Add(d time.Duration) { c.now.Add(d.Milliseconds()) }

func TestCursorRegistryBatchSizesAndExhaustion(t *testing.T) {
	cfg := DefaultCursorConfig()
	r := NewCursorRegistry(cfg)
	items := [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d"), []byte("e")}
	src := NewSliceSource(items)
	id, err := r.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	if r.ActiveCount() != 1 {
		t.Fatalf("active=%d", r.ActiveCount())
	}
	batch, err := r.GetMore(id, 2)
	if err != nil || len(batch) != 2 || string(batch[0]) != "a" || string(batch[1]) != "b" {
		t.Fatalf("batch1 = %q err=%v", batch, err)
	}
	batch, err = r.GetMore(id, 2)
	if err != nil || len(batch) != 2 || string(batch[0]) != "c" || string(batch[1]) != "d" {
		t.Fatalf("batch2 = %q err=%v", batch, err)
	}
	batch, err = r.GetMore(id, 2)
	if err != nil || len(batch) != 1 || string(batch[0]) != "e" {
		t.Fatalf("batch3 = %q err=%v", batch, err)
	}
	// Exhaustion closes the source and removes the cursor.
	if !src.Closed() {
		t.Fatal("source not closed on exhaustion")
	}
	if r.ActiveCount() != 0 {
		t.Fatal("cursor still active after exhaustion")
	}
	if _, err := r.GetMore(id, 2); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("getMore exhausted err=%v want not found", err)
	}
	m := r.Metrics()
	if m.Exhausted != 1 || m.GetMore != 3 || m.Documents != 5 || m.Closed == 0 {
		t.Fatalf("metrics = %+v", m)
	}
	// Default batch size when 0.
	id2, err := r.Open(NewSliceSource([][]byte{[]byte("x")}))
	if err != nil {
		t.Fatal(err)
	}
	batch, err = r.GetMore(id2, 0)
	if err != nil || len(batch) != 1 {
		t.Fatalf("default batch = %q err=%v", batch, err)
	}
	// Open with no source yields an immediately exhausted cursor.
	id3, err := r.Open()
	if err != nil {
		t.Fatal(err)
	}
	if b, err := r.GetMore(id3, 10); err != nil || len(b) != 0 {
		t.Fatalf("empty cursor batch=%q err=%v", b, err)
	}
}

func TestCursorRegistryKillAllAndMaxCap(t *testing.T) {
	cfg := CursorConfig{DefaultBatchSize: 5, IdleTimeoutMS: 1000, MaxOpenCursors: 2}
	r := NewCursorRegistry(cfg)
	s1, s2, s3 := NewSliceSource(nil), NewSliceSource(nil), NewSliceSource(nil)
	id1, err := r.Open(s1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Open(s2); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Open(s3); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("max cap err=%v want overloaded", err)
	}
	if err := r.Kill(id1); err != nil {
		t.Fatal(err)
	}
	if !s1.Closed() {
		t.Fatal("killed source not closed")
	}
	if err := r.Kill(id1); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("kill missing err=%v", err)
	}
	if err := r.Kill(999999); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("kill unknown err=%v", err)
	}
	if _, err := r.Open(s3); err != nil {
		t.Fatalf("open after kill: %v", err)
	}
	if n := r.KillAll(); n != 2 {
		t.Fatalf("KillAll=%d want 2", n)
	}
	if !s2.Closed() || !s3.Closed() {
		t.Fatal("KillAll did not close all sources")
	}
	if r.ActiveCount() != 0 {
		t.Fatal("cursors remain after KillAll")
	}
}

func TestCursorRegistryIdleTimeoutAndSweeper(t *testing.T) {
	clk := &cursorFakeClock{}
	clk.Set(1000)
	cfg := CursorConfig{DefaultBatchSize: 10, IdleTimeoutMS: 100, MaxOpenCursors: 10}
	r := NewCursorRegistryWithClock(cfg, clk)
	src := NewSliceSource([][]byte{[]byte("1"), []byte("2")})
	id, err := r.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	clk.Add(50 * time.Millisecond)
	if _, err := r.GetMore(id, 1); err != nil {
		t.Fatalf("getMore within timeout: %v", err)
	}
	// Access refreshed idle timer.
	clk.Add(80 * time.Millisecond)
	if _, err := r.GetMore(id, 1); err != nil {
		t.Fatalf("getMore after refresh: %v", err)
	}
	// Now let it expire.
	clk.Add(150 * time.Millisecond)
	if n := r.Sweep(); n != 1 {
		t.Fatalf("Sweep=%d want 1", n)
	}
	if !src.Closed() {
		t.Fatal("expired cursor source not closed")
	}
	if _, err := r.GetMore(id, 1); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("expired cursor err=%v want timeout", err)
	}
	if r.ActiveCount() != 0 {
		t.Fatal("expired cursor still active")
	}
	m := r.Metrics()
	if m.Expired != 1 {
		t.Fatalf("expired metric=%d", m.Expired)
	}
	// On-call expiry without sweep also returns timeout and closes source.
	id2, _ := r.Open(NewSliceSource([][]byte{[]byte("a")}))
	clk.Add(101 * time.Millisecond)
	if _, err := r.GetMore(id2, 1); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("on-call timeout err=%v", err)
	}
	// Background sweeper stops cleanly.
	stop := r.StartSweeper(time.Millisecond)
	time.Sleep(5 * time.Millisecond)
	stop()
}

func TestCursorRegistryCancelClosesSource(t *testing.T) {
	r := NewCursorRegistry(DefaultCursorConfig())
	blocking := &blockingSource{started: make(chan struct{}), closedCh: make(chan struct{})}
	id, err := r.Open(blocking)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := r.GetMoreContext(ctx, id, 1)
		done <- err
	}()
	<-blocking.started
	cancel()
	select {
	case err := <-done:
		if !core.IsKind(err, core.KindTimeout) {
			t.Fatalf("cancel err=%v want timeout kind", err)
		}
	case <-time.After(time.Second):
		t.Fatal("GetMoreContext did not return after cancel")
	}
	select {
	case <-blocking.closedCh:
	default:
		t.Fatal("source not closed after cancel")
	}
	if r.ActiveCount() != 0 {
		t.Fatal("cursor remains active after cancel")
	}
	// Source error also closes/removes cursor and propagates error.
	errSrc := &ErrSource{Err: errors.New("boom")}
	id2, _ := r.Open(errSrc)
	if _, err := r.GetMore(id2, 1); err == nil || !errSrc.Closed {
		t.Fatalf("source err=%v closed=%v", err, errSrc.Closed)
	}
}

type blockingSource struct {
	started   chan struct{}
	closedCh  chan struct{}
	closeOnce sync.Once
}

func (b *blockingSource) Next(ctx context.Context) ([]byte, bool, error) {
	select {
	case <-b.started:
	default:
		close(b.started)
	}
	<-ctx.Done()
	return nil, false, ctx.Err()
}
func (b *blockingSource) Close() error {
	b.closeOnce.Do(func() { close(b.closedCh) })
	return nil
}

type tailableSource struct {
	*SliceSource
	tailable bool
	await    bool
}

func (t *tailableSource) Tailable() bool  { return t.tailable }
func (t *tailableSource) AwaitData() bool { return t.await }

func TestCursorRegistryTailableHook(t *testing.T) {
	r := NewCursorRegistry(DefaultCursorConfig())
	src := &tailableSource{SliceSource: NewSliceSource(nil), tailable: true, await: true}
	id, err := r.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Tailable(id) || !r.AwaitData(id) {
		t.Fatal("tailable/awaitData hook not surfaced")
	}
	batch, err := r.GetMore(id, 2)
	if err != nil || len(batch) != 0 {
		t.Fatalf("tailable empty batch=%q err=%v", batch, err)
	}
	if r.ActiveCount() != 1 || src.Closed() {
		t.Fatal("tailable cursor should stay open on empty tail")
	}
	if err := r.Kill(id); err != nil {
		t.Fatal(err)
	}
	if !src.Closed() {
		t.Fatal("killed tailable source not closed")
	}
}

func TestCursorRegistryConcurrentRace(t *testing.T) {
	r := NewCursorRegistry(CursorConfig{DefaultBatchSize: 4, IdleTimeoutMS: 60_000, MaxOpenCursors: 128})
	var wg sync.WaitGroup
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			items := make([][]byte, 50)
			for i := range items {
				items[i] = []byte{byte(i)}
			}
			id, err := r.Open(NewSliceSource(items))
			if err != nil {
				if !core.IsKind(err, core.KindOverloaded) {
					t.Errorf("open: %v", err)
				}
				return
			}
			for i := 0; i < 20; i++ {
				_, _ = r.GetMore(id, 3)
				if i%5 == 0 {
					_ = r.Kill(id)
				}
				_ = r.Tailable(id)
				_ = r.ActiveCount()
				_ = r.Metrics()
			}
			_ = r.Sweep()
		}(g)
	}
	wg.Wait()
	r.KillAll()
	if r.ActiveCount() != 0 {
		t.Fatalf("active after KillAll=%d", r.ActiveCount())
	}
}

func TestCursorRegistryConnectionViewsShareCursors(t *testing.T) {
	base := NewCursorRegistry(CursorConfig{DefaultBatchSize: 1, IdleTimeoutMS: 60_000, MaxOpenCursors: 16})
	conn1 := base.view()
	conn2 := base.view()
	docs := [][]byte{[]byte("a"), []byte("b")}
	id, err := conn1.Open(NewSliceSource(docs))
	if err != nil {
		t.Fatal(err)
	}
	if conn1.ActiveCount() != 1 || conn2.ActiveCount() != 0 || base.ActiveCount() != 1 {
		t.Fatalf("counts conn1=%d conn2=%d base=%d", conn1.ActiveCount(), conn2.ActiveCount(), base.ActiveCount())
	}
	// getMore may arrive on another pooled connection for the same server.
	batch, err := conn2.GetMore(id, 1)
	if err != nil || len(batch) != 1 || string(batch[0]) != "a" {
		t.Fatalf("conn2 getMore batch=%q err=%v", batch, err)
	}
	// Closing conn2 must not close cursors opened by conn1.
	if killed := conn2.KillAll(); killed != 0 {
		t.Fatalf("conn2 KillAll killed %d", killed)
	}
	if conn1.ActiveCount() != 1 {
		t.Fatalf("conn1 cursor closed by conn2: active=%d", conn1.ActiveCount())
	}
	batch, err = conn2.GetMore(id, 1)
	if err != nil || len(batch) != 1 || string(batch[0]) != "b" {
		t.Fatalf("conn2 final getMore batch=%q err=%v", batch, err)
	}
	batch, err = conn2.GetMore(id, 1)
	if err != nil || len(batch) != 0 {
		t.Fatalf("final empty getMore batch=%q err=%v", batch, err)
	}
	if conn1.ActiveCount() != 0 || base.ActiveCount() != 0 {
		t.Fatalf("cursor not exhausted: conn1=%d base=%d", conn1.ActiveCount(), base.ActiveCount())
	}
}
