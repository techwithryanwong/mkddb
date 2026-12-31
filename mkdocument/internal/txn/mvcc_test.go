package txn

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type fakeClock struct{ now atomic.Int64 }

func (c *fakeClock) NowMs() int64        { return c.now.Load() }
func (c *fakeClock) Set(ms int64)        { c.now.Store(ms) }
func (c *fakeClock) Add(d time.Duration) { c.now.Add(d.Milliseconds()) }

func TestSnapshotRegistryLeaseExpiryRenewAndGC(t *testing.T) {
	clk := &fakeClock{}
	clk.Set(1000)
	r := NewSnapshotRegistryWithClock(clk)
	r.AdvanceCommit(50)

	h1, release1 := r.Register(10, 5*time.Second)
	if err := r.Check(h1); err != nil {
		t.Fatalf("fresh snapshot check failed: %v", err)
	}
	if got := r.SafeGCTs(); got != 10 {
		t.Fatalf("SafeGCTs with active = %d want 10", got)
	}
	// Renew extends from now.
	clk.Add(4 * time.Second)
	if err := r.Renew(h1, 5*time.Second); err != nil {
		t.Fatalf("renew failed: %v", err)
	}
	clk.Add(4 * time.Second)
	if err := r.Check(h1); err != nil {
		t.Fatalf("renewed snapshot should still be valid: %v", err)
	}
	// Register a newer snapshot; GC stays at oldest active.
	h2, release2 := r.Register(20, 500*time.Millisecond)
	if got := r.SafeGCTs(); got != 10 {
		t.Fatalf("SafeGCTs oldest = %d want 10", got)
	}
	// Expire h2 (timeout) and sweep.
	clk.Add(500 * time.Millisecond)
	if n := r.Sweep(); n != 1 {
		t.Fatalf("Sweep marked %d expired, want 1", n)
	}
	if err := r.Check(h2); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("expired snapshot Check err=%v want KindTimeout", err)
	}
	if err := r.Renew(h2, time.Minute); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("expired Renew err=%v want KindTimeout", err)
	}
	// Expired snapshot no longer pins GC.
	if got := r.SafeGCTs(); got != 10 {
		t.Fatalf("SafeGCTs after expired = %d want 10", got)
	}
	release2()
	release1()
	release1() // idempotent
	if got := r.SafeGCTs(); got != 50 {
		t.Fatalf("SafeGCTs with no active = %d want latest commit 50", got)
	}
	if r.ActiveCount() != 0 {
		t.Fatalf("ActiveCount=%d want 0", r.ActiveCount())
	}
	if err := r.Check(h1); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("released Check err=%v want not found", err)
	}
}

func TestSnapshotRegistryExpiredCheckWithoutSweep(t *testing.T) {
	clk := &fakeClock{now: atomic.Int64{}}
	clk.Set(100)
	r := NewSnapshotRegistryWithClock(clk)
	snap, release, err := r.RegisterCurrentWithTTL(7, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	clk.Add(time.Second)
	if err := r.Check(snap.Handle); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("expired Check err=%v want timeout", err)
	}
	snap2, err := r.CheckSnapshot(snap)
	if !core.IsKind(err, core.KindTimeout) || !snap2.Aborted {
		t.Fatalf("CheckSnapshot err=%v aborted=%v", err, snap2.Aborted)
	}
	if got := r.SafeGCTs(); got != 0 {
		t.Fatalf("expired snapshot pinned GC at %d", got)
	}
}

func TestSnapshotRegistryRegisterCurrent(t *testing.T) {
	r := NewSnapshotRegistry()
	snap, release := r.RegisterCurrent(42)
	defer release()
	if snap.ReadTS != 42 || snap.Handle == 0 {
		t.Fatalf("RegisterCurrent snapshot = %+v", snap)
	}
	if !Visible(42, snap) || Visible(43, snap) {
		t.Fatal("Visible boundary wrong")
	}
	bpsnap := snap
	bpsnap.Aborted = true
	if Visible(1, bpsnap) {
		t.Fatal("aborted snapshot must see nothing")
	}
	if VisibleVersion(1, snap, false, true) || !VisibleVersion(2, snap, false, false) {
		t.Fatal("VisibleVersion flags wrong")
	}
}

func TestSnapshotRegistryConcurrentRaceAndSweeper(t *testing.T) {
	r := NewSnapshotRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		r.RunSweeper(ctx, time.Millisecond)
		close(stopped)
	}()
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				h, release := r.Register(CommitTS(i*1000+j), time.Duration(1+j%5)*time.Millisecond)
				_ = r.Check(h)
				_ = r.Renew(h, time.Millisecond)
				_ = r.SafeGCTs()
				_ = r.AdvanceCommit(CommitTS(j))
				release()
			}
		}(i)
	}
	wg.Wait()
	cancel()
	<-stopped
	if r.ActiveCount() != 0 {
		t.Fatalf("leaked active snapshots: %d", r.ActiveCount())
	}
}
