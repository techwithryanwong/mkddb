package txn

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestLockManagerSharedExclusiveExclusivity(t *testing.T) {
	lm := NewLockManager()
	key := LockKey{Collection: 1, DocID: 42}
	if err := lm.Acquire(context.Background(), 1, key, LockShared); err != nil {
		t.Fatal(err)
	}
	if err := lm.Acquire(context.Background(), 2, key, LockShared); err != nil {
		t.Fatalf("second shared reader rejected: %v", err)
	}
	// Reacquire same mode is a no-op.
	if err := lm.Acquire(context.Background(), 1, key, LockShared); err != nil {
		t.Fatal(err)
	}
	// Writer blocks while readers hold the lock.
	done := make(chan error, 1)
	go func() {
		done <- lm.Acquire(context.Background(), 3, key, LockExclusive, 2*time.Second)
	}()
	select {
	case err := <-done:
		t.Fatalf("exclusive lock acquired while readers active: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	lm.ReleaseAll(1)
	select {
	case err := <-done:
		t.Fatalf("exclusive lock acquired with reader 2 still active: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	lm.ReleaseAll(2)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("writer acquire after release: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("writer not woken after readers released")
	}
	// Another reader now blocks behind writer.
	done2 := make(chan error, 1)
	go func() { done2 <- lm.Acquire(context.Background(), 4, key, LockShared, 2*time.Second) }()
	select {
	case err := <-done2:
		t.Fatalf("reader acquired while writer holds exclusive: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	lm.ReleaseAll(3)
	select {
	case err := <-done2:
		if err != nil {
			t.Fatalf("reader after writer release: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("reader not woken")
	}
	lm.ReleaseAll(4)
	if lm.Stats().Released < 4 {
		t.Fatalf("release metrics = %+v", lm.Stats())
	}
}

func TestLockManagerUpgradeAndDeadlockDetection(t *testing.T) {
	lm := NewLockManager()
	key := LockKey{Collection: 2, DocID: 7}
	// Single holder can upgrade shared -> exclusive immediately.
	if err := lm.Acquire(context.Background(), 1, key, LockShared); err != nil {
		t.Fatal(err)
	}
	if err := lm.Acquire(context.Background(), 1, key, LockExclusive); err != nil {
		t.Fatalf("single-holder upgrade failed: %v", err)
	}
	lm.ReleaseAll(1)

	// Two shared holders attempt to upgrade: second upgrade forms a cycle and
	// returns KindDeadlock deterministically.
	if err := lm.Acquire(context.Background(), 10, key, LockShared); err != nil {
		t.Fatal(err)
	}
	if err := lm.Acquire(context.Background(), 20, key, LockShared); err != nil {
		t.Fatal(err)
	}
	t1Done := make(chan error, 1)
	go func() { t1Done <- lm.Acquire(context.Background(), 10, key, LockExclusive, 2*time.Second) }()
	// Wait until txn 10 is blocked waiting for txn 20.
	deadline := time.Now().Add(time.Second)
	for lm.Stats().Waits == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	err := lm.Acquire(context.Background(), 20, key, LockExclusive, time.Second)
	if !core.IsKind(err, core.KindDeadlock) {
		t.Fatalf("cycle upgrade err=%v want KindDeadlock", err)
	}
	if lm.Stats().Deadlocks == 0 {
		t.Fatal("deadlock metric not incremented")
	}
	// Release txn 20's shared lock; txn 10's upgrade proceeds.
	lm.ReleaseAll(20)
	select {
	case err := <-t1Done:
		if err != nil {
			t.Fatalf("survivor upgrade failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("survivor upgrade not granted")
	}
	lm.ReleaseAll(10)
}

func TestLockManagerTimeoutCancelAndBoundedWait(t *testing.T) {
	lm := NewLockManager()
	key := LockKey{Collection: 3, DocID: 9}
	if err := lm.Acquire(context.Background(), 1, key, LockExclusive); err != nil {
		t.Fatal(err)
	}
	// Explicit timeout -> KindLockTimeout.
	start := time.Now()
	err := lm.Acquire(context.Background(), 2, key, LockShared, 40*time.Millisecond)
	if !core.IsKind(err, core.KindLockTimeout) {
		t.Fatalf("timeout err=%v want KindLockTimeout", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("lock timeout took too long")
	}
	// Context cancel -> KindTimeout.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- lm.Acquire(ctx, 3, key, LockShared) }()
	time.Sleep(15 * time.Millisecond)
	cancel()
	err = <-done
	if !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("cancel err=%v want KindTimeout", err)
	}
	// Context deadline -> KindLockTimeout.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	if err := lm.Acquire(ctx2, 4, key, LockShared); !core.IsKind(err, core.KindLockTimeout) {
		t.Fatalf("ctx deadline err=%v want KindLockTimeout", err)
	}
	// TryAcquire busy path.
	if err := lm.TryAcquire(5, key, LockShared); !core.IsKind(err, core.KindLockTimeout) {
		t.Fatalf("TryAcquire busy err=%v", err)
	}
	if got := lm.Stats().Timeouts; got == 0 {
		t.Fatal("timeout metric not incremented")
	}
	lm.ReleaseAll(1)
	// Lock is free now; TryAcquire succeeds.
	if err := lm.TryAcquire(5, key, LockShared); err != nil {
		t.Fatalf("TryAcquire free: %v", err)
	}
	lm.ReleaseAll(5)
}

func TestLockManagerFIFOAndReleaseWakesWaiters(t *testing.T) {
	lm := NewLockManager()
	key := LockKey{Collection: 4, DocID: 11}
	if err := lm.Acquire(context.Background(), 1, key, LockShared); err != nil {
		t.Fatal(err)
	}
	writerDone := make(chan error, 1)
	readerDone := make(chan error, 1)
	go func() { writerDone <- lm.Acquire(context.Background(), 2, key, LockExclusive, 2*time.Second) }()
	time.Sleep(10 * time.Millisecond) // ensure writer queued first
	go func() { readerDone <- lm.Acquire(context.Background(), 3, key, LockShared, 2*time.Second) }()
	time.Sleep(20 * time.Millisecond)
	select {
	case err := <-readerDone:
		t.Fatalf("reader barged ahead of queued writer: %v", err)
	default:
	}
	lm.ReleaseAll(1)
	select {
	case err := <-writerDone:
		if err != nil {
			t.Fatalf("writer wake: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("writer not woken")
	}
	// Reader still blocked while writer holds exclusive.
	select {
	case err := <-readerDone:
		t.Fatalf("reader acquired while queued writer active: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	lm.ReleaseAll(2)
	select {
	case err := <-readerDone:
		if err != nil {
			t.Fatalf("reader wake: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("reader not woken")
	}
	lm.ReleaseAll(3)
	if lm.HeldCount(1) != 0 || lm.HeldCount(3) != 0 {
		t.Fatal("locks leaked after ReleaseAll")
	}
}

func TestLockManagerHighContentionRace(t *testing.T) {
	lm := NewLockManager()
	const workers = 12
	const iters = 60
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			txn := core.TxnID(w + 1)
			for i := 0; i < iters; i++ {
				key := LockKey{Collection: uint64(i % 4), DocID: uint64(i % 3)}
				mode := LockShared
				if w%2 == 0 {
					mode = LockExclusive
				}
				ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				err := lm.Acquire(ctx, txn, key, mode)
				cancel()
				if err != nil && !core.IsKind(err, core.KindLockTimeout) && !core.IsKind(err, core.KindTimeout) && !core.IsKind(err, core.KindDeadlock) {
					t.Errorf("unexpected acquire error: %v", err)
					return
				}
				lm.ReleaseAll(txn)
			}
		}(w)
	}
	wg.Wait()
	// All locks must be released after all transactions finish.
	for _, key := range []LockKey{{0, 0}, {0, 1}, {1, 0}, {2, 2}} {
		if err := lm.TryAcquire(999, key, LockExclusive); err != nil {
			t.Fatalf("lock %+v leaked after contention: %v", key, err)
		}
		lm.ReleaseAll(999)
	}
}

func TestLockManagerUpgradeWithQueuedWriter(t *testing.T) {
	lm := NewLockManager()
	key := LockKey{Collection: 9, DocID: 1}
	if err := lm.Acquire(context.Background(), 1, key, LockShared); err != nil {
		t.Fatal(err)
	}
	// Writer queues behind shared reader 1.
	wDone := make(chan error, 1)
	go func() { wDone <- lm.Acquire(context.Background(), 2, key, LockExclusive, time.Second) }()
	time.Sleep(15 * time.Millisecond)
	// Reader 1 upgrades while writer is queued: must succeed without deadlock.
	if err := lm.Acquire(context.Background(), 1, key, LockExclusive, time.Second); err != nil {
		t.Fatalf("upgrade with queued writer failed: %v", err)
	}
	select {
	case err := <-wDone:
		t.Fatalf("queued writer acquired during upgrade: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	lm.ReleaseAll(1)
	select {
	case err := <-wDone:
		if err != nil {
			t.Fatalf("writer not granted after upgrade release: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("writer not woken after upgrade release")
	}
	lm.ReleaseAll(2)
}

func TestLockManagerCancelHeadWakesNextWaiter(t *testing.T) {
	lm := NewLockManager()
	key := LockKey{Collection: 9, DocID: 2}
	if err := lm.Acquire(context.Background(), 1, key, LockShared); err != nil {
		t.Fatal(err)
	}
	// Exclusive waiter 2 queued; shared waiter 3 queued behind.
	ctx2, cancel2 := context.WithCancel(context.Background())
	w2 := make(chan error, 1)
	go func() { w2 <- lm.Acquire(ctx2, 2, key, LockExclusive) }()
	time.Sleep(15 * time.Millisecond)
	w3 := make(chan error, 1)
	go func() { w3 <- lm.Acquire(context.Background(), 3, key, LockShared, time.Second) }()
	time.Sleep(15 * time.Millisecond)
	// Cancel head exclusive waiter; shared waiter 3 is compatible with holder 1
	// and must be woken even though 2 never acquired.
	cancel2()
	if err := <-w2; !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("waiter2 err=%v want timeout", err)
	}
	select {
	case err := <-w3:
		if err != nil {
			t.Fatalf("waiter3 err=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("shared waiter not woken after head cancellation")
	}
	lm.ReleaseAll(1)
	lm.ReleaseAll(3)
}

func FuzzLockManagerOperations(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 1, 0, 2})
	f.Add([]byte{1, 1, 0, 2, 2, 0})
	f.Fuzz(func(t *testing.T, ops []byte) {
		lm := NewLockManager()
		for i, b := range ops {
			txn := core.TxnID(1 + i%4)
			key := LockKey{Collection: uint64(b % 3), DocID: uint64(i % 2)}
			switch b % 4 {
			case 0:
				_ = lm.Acquire(context.Background(), txn, key, LockShared, 5*time.Millisecond)
			case 1:
				_ = lm.Acquire(context.Background(), txn, key, LockExclusive, 5*time.Millisecond)
			case 2:
				lm.ReleaseAll(txn)
			case 3:
				lm.Release(txn, key)
			}
		}
		for txn := core.TxnID(1); txn <= 4; txn++ {
			lm.ReleaseAll(txn)
		}
	})
}
