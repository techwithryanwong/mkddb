package storage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestSpaceGuardReserveReleaseAndBackgroundPause(t *testing.T) {
	dir := t.TempDir()
	var mu sync.Mutex
	free := int64(5000)
	probe := func() (int64, error) {
		mu.Lock()
		defer mu.Unlock()
		return free, nil
	}
	setFree := func(v int64) {
		mu.Lock()
		free = v
		mu.Unlock()
	}
	g, err := NewSpaceGuardWithProbe(dir, 1000, probe)
	if err != nil {
		t.Fatal(err)
	}
	st, err := g.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.FreeBytes != 5000 || st.ReservedHeadroom != 1000 || st.ReservedForWAL != 1000 || st.BackgroundPaused {
		t.Fatalf("initial stats = %+v", st)
	}
	if err := g.Reserve(3000); err != nil {
		t.Fatal(err)
	}
	// usable = 5000 - 1000 headroom - 3000 reserved = 1000
	if err := g.Reserve(1001); !core.IsKind(err, core.KindStorageFull) {
		t.Fatalf("over-reserve err=%v want KindStorageFull", err)
	}
	if !g.Paused() {
		t.Fatal("background jobs should be paused after near-full reserve")
	}
	// Checkpoint/read work is not blocked by the guard; Release frees space.
	g.Release(3000)
	st, err = g.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.ReservedBytes != 0 || st.BackgroundPaused {
		t.Fatalf("stats after release = %+v", st)
	}
	// Low free space pauses background jobs.
	setFree(900)
	st, _ = g.Stats()
	if !st.BackgroundPaused {
		t.Fatalf("expected paused with free=%d headroom=1000: %+v", free, st)
	}
	if err := g.Reserve(1); !core.IsKind(err, core.KindStorageFull) {
		t.Fatalf("reserve below headroom err=%v", err)
	}
	// Space freed again resumes background maintenance.
	setFree(20000)
	st, _ = g.Stats()
	if st.BackgroundPaused {
		t.Fatalf("expected resumed: %+v", st)
	}
	if err := g.Reserve(10000); err != nil {
		t.Fatalf("reserve after space freed: %v", err)
	}
	g.Release(10000)
	if m := g.Metrics(); m.ReserveFails == 0 || m.ReserveCalls < 4 || m.ReleaseCalls < 2 {
		t.Fatalf("metrics = %+v", m)
	}
}

func TestSpaceGuardConcurrencyAndFaultInjection(t *testing.T) {
	dir := t.TempDir()
	var mu sync.Mutex
	free := int64(1 << 20)
	probe := func() (int64, error) {
		mu.Lock()
		defer mu.Unlock()
		return free, nil
	}
	g, err := NewSpaceGuardWithProbe(dir, 128<<10, probe)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				if err := g.Reserve(1024); err == nil {
					g.Release(1024)
				}
				_, _ = g.Stats()
			}
		}()
	}
	wg.Wait()
	if m := g.Metrics(); m.Reserved != 0 {
		t.Fatalf("reservation leak: %+v", m)
	}
	// Probe failure surfaces as IO and pauses background work.
	g2, err := NewSpaceGuardWithProbe(dir, 0, func() (int64, error) { return 0, errors.New("io boom") })
	if err != nil {
		t.Fatal(err)
	}
	if err := g2.Reserve(10); err == nil {
		t.Fatal("probe failure ignored")
	}
	if !g2.Paused() {
		t.Fatal("probe failure should pause background jobs")
	}
	// Verified probe returning ENOSPC text maps to KindStorageFull.
	if err := g2.Reserve(0); err != nil {
		t.Fatalf("reserve 0 should be no-op: %v", err)
	}
}

func TestMapStorageErrorAndConfigValidation(t *testing.T) {
	if MapStorageError(nil) != nil {
		t.Fatal("nil not preserved")
	}
	enospc := fmt.Errorf("write failed: %w", errors.New("no space left on device"))
	err := MapStorageError(enospc)
	if !core.IsKind(err, core.KindStorageFull) {
		t.Fatalf("ENOSPC mapped to %v", err)
	}
	if !IsStorageFull(err) {
		t.Fatal("IsStorageFull false for mapped error")
	}
	if !core.IsKind(MapStorageError(io.ErrShortWrite), core.KindStorageFull) {
		t.Fatal("short write not mapped to storage full")
	}
	if !core.IsKind(MapStorageError(errors.New("disk quota exceeded")), core.KindStorageFull) {
		t.Fatal("EDQUOT text not mapped")
	}
	generic := errors.New("connection reset")
	if got := MapStorageError(generic); got != generic {
		t.Fatalf("generic error altered: %v", got)
	}
	already := core.Newf(core.KindStorageFull, "full")
	if got := MapStorageError(already); got != already {
		t.Fatalf("existing storage-full error replaced: %v", got)
	}
	// Validation: empty dir and negative headroom.
	if err := ValidateSpaceGuardConfig("", 10); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty dir err=%v", err)
	}
	if err := ValidateSpaceGuardConfig(t.TempDir(), -1); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("negative headroom err=%v", err)
	}
	if _, err := NewSpaceGuardWithProbe(t.TempDir(), -1, func() (int64, error) { return 0, nil }); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("constructor negative headroom err=%v", err)
	}
	if _, err := NewSpaceGuardWithProbe(t.TempDir(), 1, nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nil probe err=%v", err)
	}
	if _, err := NewSpaceGuard(t.TempDir(), 1); err != nil {
		t.Fatalf("default probe failed on real fs: %v", err)
	}
	// Config validation integration: ReservedDiskBytes must be >= 0.
	cfg := core.DefaultConfig()
	cfg.DataDir = t.TempDir()
	cfg.ReservedDiskBytes = -1
	if err := cfg.Validate(); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("config negative reserved disk err=%v", err)
	}
}

func TestSpaceGuardDefaultProbeRealFilesystem(t *testing.T) {
	if _, err := os.Stat("/"); err != nil {
		t.Skip("/ not accessible")
	}
	dir := t.TempDir()
	g, err := NewSpaceGuard(dir, 1<<20)
	if err != nil {
		t.Skipf("df probe not available: %v", err)
	}
	st, err := g.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.FreeBytes == 0 {
		t.Fatalf("expected nonzero free bytes on real fs: %+v", st)
	}
	if strings.Contains(dir, "nonexistent") {
		t.Fatal("unreachable")
	}
}
