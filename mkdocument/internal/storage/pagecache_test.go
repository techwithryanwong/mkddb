package storage

import (
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestPageCacheGetOrLoadAndBudgetInvariant(t *testing.T) {
	const capBytes = 4096
	const pageSize = 512
	p := NewPageCache(capBytes)
	rng := rand.New(rand.NewSource(42))
	var wg sync.WaitGroup

	makePage := func(seed int) []byte {
		b := make([]byte, pageSize)
		for i := range b {
			b[i] = byte(seed + i)
		}
		return b
	}

	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(100 + g)))
			for i := 0; i < 500; i++ {
				key := PageKey{Collection: uint64(r.Intn(4)), FileID: uint64(r.Intn(3)), PageNo: uint64(r.Intn(32))}
				switch r.Intn(10) {
				case 0, 1, 2:
					seed := r.Intn(1000)
					_, err := p.GetOrLoad(key, func() ([]byte, error) {
						return makePage(seed), nil
					})
					if err != nil {
						t.Errorf("GetOrLoad: %v", err)
					}
				case 3:
					p.Insert(key, makePage(r.Intn(1000)))
				case 4:
					if _, err := p.Pin(key); err == nil {
						if _, ok := p.TryPin(key); ok {
							p.Unpin(key)
						}
						p.Unpin(key)
					}
				case 5:
					_ = p.MarkDirty(key)
				case 6:
					if _, ok := p.Get(key); ok {
						_ = p.Update(key, func(b []byte) error {
							b[0] ^= 0xff
							return nil
						})
					}
				case 7:
					_ = p.Flush(func(PageKey, []byte) error { return nil })
				case 8:
					_ = p.DirtyKeys()
				default:
					_ = p.Metrics()
				}
				_ = p.Metrics()
			}
		}(g)
	}
	wg.Wait()
	_ = rng
	if m := p.Metrics(); m.Bytes > capBytes || m.Bytes < 0 {
		t.Fatalf("final metrics bytes=%d capacity=%d", m.Bytes, capBytes)
	}
	if m := p.Metrics(); m.Hits+m.Misses == 0 {
		t.Fatalf("expected hit/miss metrics, got %+v", m)
	}
}

func TestPageCacheGetOrLoadSingleflightAndNoShardLockDuringLoad(t *testing.T) {
	p := NewPageCache(1024)
	key := PageKey{Collection: 1, FileID: 2, PageNo: 3}
	var loads atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	const goroutines = 8
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			data, err := p.GetOrLoad(key, func() ([]byte, error) {
				if loads.Add(1) == 1 {
					close(started)
				}
				<-release
				return []byte("hello"), nil
			})
			if err != nil {
				t.Errorf("GetOrLoad: %v", err)
				return
			}
			if string(data) != "hello" {
				t.Errorf("got %q", data)
			}
			// Mutating the returned copy must not corrupt the cache.
			data[0] = 'X'
		}()
	}
	<-started
	// The load callback is in flight; cache operations on other keys must not block.
	done := make(chan struct{})
	go func() {
		p.Insert(PageKey{Collection: 9, FileID: 9, PageNo: 9}, []byte("other"))
		_ = p.Metrics()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cache operation blocked while load was in flight")
	}
	close(release)
	wg.Wait()
	if n := loads.Load(); n != 1 {
		t.Fatalf("load called %d times, want 1 (singleflight)", n)
	}
	got, ok := p.Get(key)
	if !ok || string(got) != "hello" {
		t.Fatalf("cached page after singleflight = %q ok=%v", got, ok)
	}
}

func TestPageCachePinPreventsEvictionAndMetrics(t *testing.T) {
	p := NewPageCache(2 * 128)
	p.Insert(PageKey{PageNo: 1}, make([]byte, 128))
	p.Insert(PageKey{PageNo: 2}, make([]byte, 128))
	if _, err := p.Pin(PageKey{PageNo: 1}); err != nil {
		t.Fatal(err)
	}
	// Inserting a third page must evict page 2, not pinned page 1.
	p.Insert(PageKey{PageNo: 3}, make([]byte, 128))
	if _, ok := p.Get(PageKey{PageNo: 1}); !ok {
		t.Fatal("pinned page was evicted")
	}
	if _, ok := p.Get(PageKey{PageNo: 2}); ok {
		t.Fatal("unpinned LRU page should have been evicted")
	}
	if m := p.Metrics(); m.Evictions == 0 || m.Bytes > p.CapacityBytes {
		t.Fatalf("metrics wrong: %+v", m)
	}
	// A page bigger than capacity is rejected by InsertPage.
	if err := p.InsertPage(PageKey{PageNo: 4}, make([]byte, 512), false); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("oversize InsertPage err=%v want validation", err)
	}
	p.Unpin(PageKey{PageNo: 1})
	if _, err := p.Pin(PageKey{PageNo: 4}); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("pin missing err=%v", err)
	}
	if m := p.Metrics(); m.PinRejects == 0 || m.Pins == 0 || m.Unpins == 0 {
		t.Fatalf("pin metrics wrong: %+v", m)
	}
}

func TestPageCacheDirtyFlushAndUpdate(t *testing.T) {
	p := NewPageCache(1024)
	key := PageKey{Collection: 7, FileID: 1, PageNo: 0}
	if err := p.InsertPage(key, []byte("abc"), true); err != nil {
		t.Fatal(err)
	}
	if err := p.MarkDirty(key); err != nil {
		t.Fatal(err)
	}
	if m := p.Metrics(); m.DirtyPages != 1 {
		t.Fatalf("dirty pages = %d want 1", m.DirtyPages)
	}
	if err := p.Update(key, func(b []byte) error { b[0] = 'A'; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := p.Update(key, func(b []byte) error { return core.Newf(core.KindValidation, "bad") }); err == nil {
		t.Fatal("update error not propagated")
	}
	var flushed int
	err := p.Flush(func(k PageKey, data []byte) error {
		flushed++
		if k != key || string(data) != "Abc" {
			t.Errorf("flush got %v %q", k, data)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if flushed != 1 {
		t.Fatalf("flushed %d pages want 1", flushed)
	}
	if m := p.Metrics(); m.DirtyPages != 0 {
		t.Fatalf("dirty pages after flush = %d", m.DirtyPages)
	}
	// Flush error leaves page dirty.
	_ = p.MarkDirty(key)
	if err := p.Flush(func(PageKey, []byte) error { return core.Newf(core.KindIO, "boom") }); err == nil {
		t.Fatal("flush error not surfaced")
	}
	if m := p.Metrics(); m.DirtyPages != 1 {
		t.Fatalf("dirty page lost on flush error: %+v", m)
	}
	// Reset clears everything.
	p.Reset()
	if m := p.Metrics(); m.Entries != 0 || m.Bytes != 0 || m.DirtyPages != 0 {
		t.Fatalf("reset metrics: %+v", m)
	}
}

func TestPageCacheConcurrentStressRace(t *testing.T) {
	p := NewPageCache(8 * 1024)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			page := make([]byte, 256)
			for i := 0; i < 300; i++ {
				k := PageKey{Collection: uint64(g % 4), PageNo: uint64(i % 64)}
				switch i % 5 {
				case 0:
					_, _ = p.GetOrLoad(k, func() ([]byte, error) { return page, nil })
				case 1:
					p.Insert(k, page)
				case 2:
					if _, err := p.Pin(k); err == nil {
						p.Unpin(k)
					}
				case 3:
					_ = p.MarkDirty(k)
				case 4:
					_ = p.Flush(func(PageKey, []byte) error { return nil })
				}
				if p.Bytes() > p.CapacityBytes {
					t.Errorf("over budget")
					return
				}
			}
		}(g)
	}
	wg.Wait()
}
