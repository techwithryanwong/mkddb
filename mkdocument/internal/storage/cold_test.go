package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestLocalObjectStoreRoundTripListDeleteAndMemVFS(t *testing.T) {
	for _, tc := range []struct {
		name string
		new  func(t *testing.T) ObjectStore
	}{
		{
			name: "os",
			new: func(t *testing.T) ObjectStore {
				return NewLocalObjectStore(filepath.Join(t.TempDir(), "cold"))
			},
		},
		{
			name: "memvfs",
			new: func(t *testing.T) ObjectStore {
				return NewLocalObjectStoreWithVFS(NewMemVFS(), "/cold-root")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := tc.new(t)
			iter := 0
			put := func(key string, data []byte) {
				iter++
				if err := store.Put(key, data); err != nil {
					t.Fatalf("Put(%q): %v", key, err)
				}
				got, err := store.Get(key)
				if err != nil {
					t.Fatalf("Get(%q): %v", key, err)
				}
				if !bytes.Equal(got, data) {
					t.Fatalf("Get(%q) mismatch", key)
				}
				// Mutating returned data must not affect a subsequent Get.
				if len(got) > 0 {
					got[0] ^= 0xff
					again, err := store.Get(key)
					if err != nil || !bytes.Equal(again, data) {
						t.Fatalf("Get(%q) aliased local buffer", key)
					}
				}
			}
			put("db/coll/blocks/1.blk", []byte("one"))
			put("db/coll/blocks/2.blk", []byte("two"))
			put("db/other/blocks/1.blk", []byte("other"))
			put("db/coll/blocks/empty.blk", nil)
			put("db/coll/blocks/big.blk", bytes.Repeat([]byte("big"), 1000))

			all, err := store.List("")
			if err != nil {
				t.Fatal(err)
			}
			wantAll := []string{
				"db/coll/blocks/1.blk",
				"db/coll/blocks/2.blk",
				"db/coll/blocks/big.blk",
				"db/coll/blocks/empty.blk",
				"db/other/blocks/1.blk",
			}
			if strings.Join(all, ",") != strings.Join(wantAll, ",") {
				t.Fatalf("List(\"\") = %v want %v", all, wantAll)
			}
			prefix, err := store.List("db/coll/")
			if err != nil {
				t.Fatal(err)
			}
			if len(prefix) != 4 || prefix[0] != "db/coll/blocks/1.blk" {
				t.Fatalf("List db/coll/ = %v", prefix)
			}
			if got, err := store.List("nope/"); err != nil || len(got) != 0 {
				t.Fatalf("List nope/ = %v,%v", got, err)
			}

			// Overwrite replaces atomically and preserves the new payload.
			put("db/coll/blocks/1.blk", []byte("one-updated"))

			// Delete idempotent and removes from list.
			if err := store.Delete("db/coll/blocks/2.blk"); err != nil {
				t.Fatal(err)
			}
			if err := store.Delete("db/coll/blocks/2.blk"); err != nil {
				t.Fatalf("second Delete: %v", err)
			}
			if _, err := store.Get("db/coll/blocks/2.blk"); !core.IsKind(err, core.KindNotFound) {
				t.Fatalf("Get deleted = %v want KindNotFound", err)
			}
			if _, ok := store.(*LocalObjectStore); ok {
				los := store.(*LocalObjectStore)
				exists, err := los.Exists("db/coll/blocks/big.blk")
				if err != nil || !exists {
					t.Fatalf("Exists = %v,%v", exists, err)
				}
				sz, err := los.Size("db/coll/blocks/big.blk")
				if err != nil || sz != 3000 {
					t.Fatalf("Size = %d,%v want 3000", sz, err)
				}
			}
			_ = iter
		})
	}
}

func TestLocalObjectStoreKeyValidationAndPathSafety(t *testing.T) {
	root := filepath.Join(t.TempDir(), "root")
	store := NewLocalObjectStore(root)
	badKeys := []string{
		"",
		"/abs/path",
		"a/trailing/",
		"a//b",
		"./a",
		"../escape",
		"a/../b",
		"a/./b",
		".",
		"..",
		"a\\b",
		"a\x00b",
		"a\nb",
		strings.Repeat("x", MaxObjectKeyBytes+1),
		strings.Repeat("a/", 600) + "b",
		".mkdocument-tmp-1",
		"ok/.mkdocument-tmp-1",
	}
	for _, k := range badKeys {
		if err := ValidateObjectKey(k); !core.IsKind(err, core.KindValidation) {
			t.Errorf("ValidateObjectKey(%q) = %v want validation", k, err)
		}
		if err := store.Put(k, []byte("x")); !core.IsKind(err, core.KindValidation) {
			t.Errorf("Put(%q) = %v want validation", k, err)
		}
		if _, err := store.Get(k); !core.IsKind(err, core.KindValidation) {
			t.Errorf("Get(%q) = %v want validation", k, err)
		}
		if err := store.Delete(k); !core.IsKind(err, core.KindValidation) {
			t.Errorf("Delete(%q) = %v want validation", k, err)
		}
	}
	badPrefixes := []string{"/abs", "a//b", "a/../b", "a\\b", "a\x00b", "//"}
	for _, p := range badPrefixes {
		if _, err := store.List(p); !core.IsKind(err, core.KindValidation) {
			t.Errorf("List(%q) = %v want validation", p, err)
		}
	}
	// Valid prefixes include "" and trailing slash forms.
	for _, p := range []string{"", "db/", "db/coll/blocks/", "db/coll/blocks/1.blk"} {
		if err := ValidateObjectPrefix(p); err != nil {
			t.Errorf("ValidateObjectPrefix(%q) = %v", p, err)
		}
	}
	// Escape attempt via ObjectPath must be rejected.
	if _, err := store.ObjectPath("../outside"); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("ObjectPath traversal = %v", err)
	}
	// The root must not have been created by failed puts.
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("root unexpectedly exists after rejected puts: %v", err)
	}
	// Valid put creates parent dirs and leaves no temp files behind.
	if err := store.Put("db/coll/blocks/ok.blk", []byte("ok")); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Join(root, "db", "coll", "blocks"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), coldTempPrefix) {
			t.Fatalf("temp file left behind: %s", e.Name())
		}
	}
	// Empty root rejected.
	if err := (&LocalObjectStore{}).Put("a", []byte("x")); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty root err=%v", err)
	}
}

func TestLocalObjectStoreChecksumCorruptionDetection(t *testing.T) {
	root := filepath.Join(t.TempDir(), "cold")
	store := NewLocalObjectStore(root)
	key := "db/coll/blocks/1.blk"
	data := bytes.Repeat([]byte("payload-0123456789"), 50)
	if err := store.Put(key, data); err != nil {
		t.Fatal(err)
	}
	path, err := store.ObjectPath(key)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) != len(data)+coldObjectHeaderSize {
		t.Fatalf("stored file length %d want %d", len(raw), len(data)+coldObjectHeaderSize)
	}

	// Flip a payload byte -> checksum mismatch -> KindCorrupt.
	bad := append([]byte(nil), raw...)
	bad[len(bad)-1] ^= 0x01
	if err := os.WriteFile(path, bad, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(key); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("corrupted payload err=%v want KindCorrupt", err)
	}

	// Truncated file -> KindCorrupt.
	if err := os.WriteFile(path, bad[:len(bad)-5], 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(key); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("truncated err=%v want KindCorrupt", err)
	}

	// Bad magic -> KindCorrupt.
	badMagic := append([]byte(nil), raw...)
	badMagic[0] = 'X'
	if err := os.WriteFile(path, badMagic, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(key); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("bad magic err=%v want KindCorrupt", err)
	}

	// Empty file -> corrupt, not accepted as empty object.
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(key); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("empty stored file err=%v want KindCorrupt", err)
	}

	// Missing -> KindNotFound.
	if _, err := store.Get("missing/key"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("missing err=%v want KindNotFound", err)
	}

	// Oversize Put rejected without writing.
	big := make([]byte, MaxColdObjectBytes+1)
	if err := store.Put("too/big", big); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("oversize Put err=%v want validation", err)
	}
	if _, err := store.Get("too/big"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("oversize object should not exist: %v", err)
	}
}

func TestBlockCacheLRUBudgetPinningAndMetrics(t *testing.T) {
	c := NewBlockCache(3 * 64)
	put := func(key string, seed byte) {
		data := bytes.Repeat([]byte{seed}, 64)
		if err := c.Put(key, data); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
	}
	put("a", 1)
	put("b", 2)
	put("c", 3)
	if c.Bytes() != 3*64 || c.Len() != 3 {
		t.Fatalf("cache bytes=%d len=%d", c.Bytes(), c.Len())
	}
	// Touch a so b becomes LRU, then insert d -> b evicted.
	if got, ok := c.Get("a"); !ok || got[0] != 1 {
		t.Fatalf("Get(a)=%v,%v", got, ok)
	}
	put("d", 4)
	if _, ok := c.Get("b"); ok {
		t.Fatal("expected b evicted as LRU")
	}
	for _, k := range []string{"a", "c", "d"} {
		if _, ok := c.Get(k); !ok {
			t.Fatalf("expected %s resident", k)
		}
	}
	if m := c.Metrics(); m.Evictions == 0 || m.Bytes > c.Capacity() || m.Hits == 0 || m.Misses == 0 {
		t.Fatalf("metrics = %+v", m)
	}

	// Pin a and c: inserting e must evict d (unpinned) and keep pinned entries.
	if _, err := c.Pin("a"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Pin("c"); err != nil {
		t.Fatal(err)
	}
	put("e", 5)
	if _, ok := c.Get("a"); !ok {
		t.Fatal("pinned a evicted")
	}
	if _, ok := c.Get("c"); !ok {
		t.Fatal("pinned c evicted")
	}
	if _, ok := c.Get("d"); ok {
		t.Fatal("d should have been evicted before pinned entries")
	}
	// Budget now full of pinned a, c and unpinned e -> putting f first evicts e,
	// then room exists; putting g must evict f but not pinned.
	put("f", 6)
	if _, ok := c.Get("e"); ok {
		t.Fatal("e should be evicted")
	}
	// Pin f too -> all three pinned; inserting g must fail with KindOverloaded.
	if _, err := c.Pin("f"); err != nil {
		t.Fatal(err)
	}
	if err := c.Put("g", make([]byte, 64)); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("Put with all pinned err=%v want KindOverloaded", err)
	}
	if c.Bytes() > c.Capacity() {
		t.Fatalf("budget exceeded: %d > %d", c.Bytes(), c.Capacity())
	}
	// Oversize block rejected with validation.
	if err := c.Put("huge", make([]byte, 3*64+1)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("oversize put err=%v want validation", err)
	}
	// Unpin all and verify capacity can be used again.
	c.Unpin("a")
	c.Unpin("c")
	c.Unpin("f")
	// One of a/c/f is LRU depending on touch order; put g can now evict one.
	if err := c.Put("g", make([]byte, 64)); err != nil {
		t.Fatalf("Put after unpin: %v", err)
	}
	if c.Bytes() > c.Capacity() {
		t.Fatalf("budget exceeded after unpin: %d > %d", c.Bytes(), c.Capacity())
	}
	// Missing pin -> KindNotFound.
	if _, err := c.Pin("missing"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("missing pin err=%v", err)
	}
	// Remove and GetOrLoad.
	if !c.Remove("g") {
		t.Fatal("Remove(g) reported false")
	}
	loaded, err := c.GetOrLoad("loaded", func() ([]byte, error) { return []byte("payload"), nil })
	if err != nil || string(loaded) != "payload" {
		t.Fatalf("GetOrLoad = %q,%v", loaded, err)
	}
	if got, ok := c.Get("loaded"); !ok || string(got) != "payload" {
		t.Fatalf("loaded not cached: %q,%v", got, ok)
	}
	if _, err := c.GetOrLoad("bad", func() ([]byte, error) { return nil, core.Newf(core.KindIO, "boom") }); !core.IsKind(err, core.KindIO) {
		t.Fatalf("GetOrLoad error = %v", err)
	}
	// Returned buffers are copies.
	pinned, _ := c.Pin("loaded")
	pinned[0] = 'X'
	again, _ := c.Get("loaded")
	if string(again) != "payload" {
		t.Fatalf("Pin aliased cached data: %q", again)
	}
	c.Unpin("loaded")
	c.Reset()
	if c.Bytes() != 0 || c.Len() != 0 {
		t.Fatalf("Reset left bytes=%d len=%d", c.Bytes(), c.Len())
	}
}

func TestBlockCacheConcurrentBudgetInvariant(t *testing.T) {
	c := NewBlockCache(16 * 128)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(100 + g)))
			for i := 0; i < 400; i++ {
				key := fmt.Sprintf("k%d", r.Intn(64))
				switch r.Intn(6) {
				case 0, 1:
					_ = c.Put(key, make([]byte, 128))
				case 2:
					_, _ = c.Get(key)
				case 3:
					if _, err := c.Pin(key); err == nil {
						if r.Intn(2) == 0 {
							c.Unpin(key)
						}
					}
				case 4:
					c.Unpin(key)
				case 5:
					c.Remove(key)
				}
				if c.Bytes() > c.Capacity() {
					t.Errorf("budget invariant violated: bytes=%d cap=%d", c.Bytes(), c.Capacity())
					return
				}
			}
		}(g)
	}
	wg.Wait()
	if m := c.Metrics(); m.Bytes > m.CapacityBytes {
		t.Fatalf("final metrics over budget: %+v", m)
	}
}

func TestColdBlockRefChecksumAndManifestRef(t *testing.T) {
	data := []byte("cold block contents")
	ref := NewColdBlockRef("db/coll/blocks/1.blk", data)
	if err := ref.Verify(data); err != nil {
		t.Fatalf("verify valid: %v", err)
	}
	if err := ref.Verify(append([]byte(nil), data...)); err != nil {
		t.Fatalf("verify copy: %v", err)
	}
	if err := ref.Verify(append(data, 'x')); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("verify wrong size err=%v", err)
	}
	bad := append([]byte(nil), data...)
	bad[0] ^= 0x01
	if err := ref.Verify(bad); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("verify wrong checksum err=%v", err)
	}
	if len(ref.ChecksumHex()) != 64 {
		t.Fatalf("checksum hex length=%d", len(ref.ChecksumHex()))
	}
	m := ref.ManifestRef()
	if m.Key != ref.Key || m.Size != ref.Size || m.SHA256 != ref.ChecksumHex() {
		t.Fatalf("manifest ref = %+v", m)
	}
	back, err := m.BlockRef()
	if err != nil || back != ref {
		t.Fatalf("manifest round trip = %+v,%v want %+v", back, err, ref)
	}
	if _, err := (ColdManifestRef{Key: "a", Size: 1, SHA256: "zz"}).BlockRef(); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad manifest sha err=%v", err)
	}
	if err := (ColdBlockRef{Key: "../bad", Size: 1}).Validate(); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad ref key err=%v", err)
	}
	if err := (ColdBlockRef{Key: "a", Size: -1}).Validate(); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad ref size err=%v", err)
	}
}

// coldFlakyStore wraps an ObjectStore and injects transient/permanent failures.
type coldFlakyStore struct {
	inner ObjectStore
	mu    sync.Mutex
	// failGet/Put/Delete/List maps attempt index (1-based) -> error
	getFail  func(attempt int) error
	putFail  func(attempt int) error
	delFail  func(attempt int) error
	listFail func(attempt int) error
	gets     int
	puts     int
	deletes  int
	lists    int
}

func (s *coldFlakyStore) Get(key string) ([]byte, error) {
	s.mu.Lock()
	s.gets++
	n := s.gets
	s.mu.Unlock()
	if s.getFail != nil {
		if err := s.getFail(n); err != nil {
			return nil, err
		}
	}
	return s.inner.Get(key)
}

func (s *coldFlakyStore) Put(key string, b []byte) error {
	s.mu.Lock()
	s.puts++
	n := s.puts
	s.mu.Unlock()
	if s.putFail != nil {
		if err := s.putFail(n); err != nil {
			return err
		}
	}
	return s.inner.Put(key, b)
}

func (s *coldFlakyStore) Delete(key string) error {
	s.mu.Lock()
	s.deletes++
	n := s.deletes
	s.mu.Unlock()
	if s.delFail != nil {
		if err := s.delFail(n); err != nil {
			return err
		}
	}
	return s.inner.Delete(key)
}

func (s *coldFlakyStore) List(prefix string) ([]string, error) {
	s.mu.Lock()
	s.lists++
	n := s.lists
	s.mu.Unlock()
	if s.listFail != nil {
		if err := s.listFail(n); err != nil {
			return nil, err
		}
	}
	return s.inner.List(prefix)
}

func TestRetryingObjectStoreBackoffAndPermanentErrors(t *testing.T) {
	base := NewLocalObjectStore(filepath.Join(t.TempDir(), "retry"))
	if err := base.Put("exists", []byte("data")); err != nil {
		t.Fatal(err)
	}
	flaky := &coldFlakyStore{inner: base}
	flaky.putFail = func(n int) error {
		if n <= 3 {
			return core.Newf(core.KindIO, "transient put failure %d", n)
		}
		return nil
	}
	flaky.getFail = func(n int) error {
		if n <= 2 {
			return errors.New("plain network error")
		}
		return nil
	}
	var sleeps []time.Duration
	var sleepMu sync.Mutex
	r := NewRetryingObjectStore(flaky, RetryPolicy{
		MaxAttempts: 5,
		BaseDelay:   10 * time.Millisecond,
		MaxDelay:    100 * time.Millisecond,
		Multiplier:  2,
		Jitter:      0,
	})
	r.Sleep = func(ctx context.Context, d time.Duration) error {
		sleepMu.Lock()
		sleeps = append(sleeps, d)
		sleepMu.Unlock()
		return nil
	}
	if err := r.Put("new", []byte("payload")); err != nil {
		t.Fatalf("Put after transient failures: %v", err)
	}
	if got, err := base.Get("new"); err != nil || string(got) != "payload" {
		t.Fatalf("store missing successful put: %q,%v", got, err)
	}
	if flaky.puts != 4 {
		t.Fatalf("put attempts=%d want 4", flaky.puts)
	}
	if len(sleeps) != 3 || sleeps[0] != 10*time.Millisecond || sleeps[1] != 20*time.Millisecond || sleeps[2] != 40*time.Millisecond {
		t.Fatalf("backoff delays=%v want [10ms 20ms 40ms]", sleeps)
	}
	sleeps = nil
	got, err := r.Get("exists")
	if err != nil || string(got) != "data" {
		t.Fatalf("Get after transient plain errors: %q,%v", got, err)
	}
	if flaky.gets != 3 {
		t.Fatalf("get attempts=%d want 3", flaky.gets)
	}
	if len(sleeps) != 2 {
		t.Fatalf("get backoff sleeps=%v", sleeps)
	}
	// Backoff is capped at MaxDelay.
	r.Policy.MaxAttempts = 6
	if d := r.Policy.delayFor(10); d != 100*time.Millisecond {
		t.Fatalf("capped delay=%v want 100ms", d)
	}

	// Permanent errors are not retried.
	permanent := &coldFlakyStore{inner: base}
	permanent.getFail = func(n int) error { return core.Newf(core.KindNotFound, "gone") }
	rp := NewRetryingObjectStore(permanent, RetryPolicy{MaxAttempts: 5, BaseDelay: time.Millisecond, Multiplier: 2})
	if _, err := rp.Get("x"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("permanent get err=%v", err)
	}
	if permanent.gets != 1 {
		t.Fatalf("permanent error retried %d times", permanent.gets)
	}

	// Exhausted transient attempts return the last error.
	always := &coldFlakyStore{inner: base}
	always.listFail = func(n int) error { return core.Newf(core.KindOverloaded, "busy") }
	re := NewRetryingObjectStore(always, RetryPolicy{MaxAttempts: 3, BaseDelay: 0, Multiplier: 2})
	if _, err := re.List(""); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("exhausted retry err=%v", err)
	}
	if always.lists != 3 {
		t.Fatalf("list attempts=%d want 3", always.lists)
	}

	// Delete retries transient failures.
	flaky.delFail = func(n int) error {
		if n == 1 {
			return core.Newf(core.KindTimeout, "timeout")
		}
		return nil
	}
	if err := r.Delete("exists"); err != nil {
		t.Fatalf("Delete retry: %v", err)
	}
}

func TestColdClientUploadDownloadCacheRestoreAndChecksum(t *testing.T) {
	root := filepath.Join(t.TempDir(), "remote")
	base := NewLocalObjectStore(root)
	flaky := &coldFlakyStore{inner: base}
	flaky.putFail = func(n int) error {
		if n == 1 {
			return core.Newf(core.KindIO, "transient")
		}
		return nil
	}
	flaky.getFail = func(n int) error {
		if n == 1 {
			return core.Newf(core.KindIO, "transient")
		}
		return nil
	}
	cache := NewBlockCache(64 * 1024)
	client := NewColdClient(flaky, cache)
	client.Retry = RetryPolicy{MaxAttempts: 4, BaseDelay: time.Millisecond, Multiplier: 2, Jitter: 0}
	var sleeps int
	client.Sleep = func(ctx context.Context, d time.Duration) error {
		sleeps++
		return nil
	}

	data1 := bytes.Repeat([]byte("block-one-"), 100)
	data2 := []byte("block-two")
	ref1, err := client.Upload(context.Background(), "db/coll/blocks/1.blk", data1)
	if err != nil {
		t.Fatalf("Upload1: %v", err)
	}
	if flaky.puts != 2 || sleeps != 1 {
		t.Fatalf("upload retry attempts=%d sleeps=%d", flaky.puts, sleeps)
	}
	ref2, err := client.Upload(context.Background(), "db/coll/blocks/2.blk", data2)
	if err != nil {
		t.Fatal(err)
	}

	// Download fetches via store then serves from cache.
	got, err := client.Download(context.Background(), ref1)
	if err != nil || !bytes.Equal(got, data1) {
		t.Fatalf("Download1 = %d bytes err=%v", len(got), err)
	}
	if flaky.gets != 2 { // 1 transient + 1 success
		t.Fatalf("gets=%d want 2", flaky.gets)
	}
	gotCached, err := client.Download(context.Background(), ref1)
	if err != nil || !bytes.Equal(gotCached, data1) {
		t.Fatalf("cached Download1 err=%v", err)
	}
	if flaky.gets != 2 {
		t.Fatalf("cache hit went to store: gets=%d", flaky.gets)
	}
	if cache.Len() == 0 {
		t.Fatal("download did not populate cache")
	}

	// Wrong checksum in ref is rejected as corrupt and not retried.
	wrong := ref2
	wrong.SHA256[0] ^= 0xff
	if _, err := client.Download(context.Background(), wrong); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("checksum mismatch err=%v want KindCorrupt", err)
	}

	// Restore downloads into a fresh destination store.
	dstRoot := filepath.Join(t.TempDir(), "restore")
	dst := NewLocalObjectStore(dstRoot)
	if err := client.Restore(context.Background(), []ColdBlockRef{ref1, ref2}, dst); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	for _, ref := range []ColdBlockRef{ref1, ref2} {
		restored, err := dst.Get(ref.Key)
		if err != nil {
			t.Fatalf("restored Get(%q): %v", ref.Key, err)
		}
		if err := ref.Verify(restored); err != nil {
			t.Fatalf("restored block %q failed verify: %v", ref.Key, err)
		}
	}
	keys, err := dst.List("")
	if err != nil || len(keys) != 2 {
		t.Fatalf("restored list=%v err=%v", keys, err)
	}
	sort.Strings(keys)
	if keys[0] != "db/coll/blocks/1.blk" || keys[1] != "db/coll/blocks/2.blk" {
		t.Fatalf("restored keys=%v", keys)
	}

	// Corrupting cached data is detected and triggers a refetch from the store.
	cache.Reset()
	if _, err := cache.Pin("db/coll/blocks/1.blk"); err == nil {
		// not cached yet; ignore
	}
	if err := cache.Put("db/coll/blocks/1.blk", []byte("corrupted-cache-copy")); err != nil {
		t.Fatal(err)
	}
	getsBefore := flaky.gets
	got, err = client.Download(context.Background(), ref1)
	if err != nil || !bytes.Equal(got, data1) {
		t.Fatalf("refetch after cache corruption err=%v len=%d", err, len(got))
	}
	if flaky.gets == getsBefore {
		t.Fatal("corrupted cache entry was not refetched from store")
	}

	// Context cancellation during retry sleep returns KindTimeout.
	cancelStore := &coldFlakyStore{inner: base}
	cancelStore.getFail = func(n int) error { return core.Newf(core.KindIO, "fail") }
	cancelClient := NewColdClient(cancelStore, nil)
	cancelClient.Retry = RetryPolicy{MaxAttempts: 10, BaseDelay: time.Second, Multiplier: 2}
	cancelClient.Sleep = func(ctx context.Context, d time.Duration) error {
		return context.Canceled
	}
	if _, err := cancelClient.Download(context.Background(), ref1); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("canceled retry err=%v want KindTimeout", err)
	}
}

func TestColdClientAsyncUploadDownloadRestore(t *testing.T) {
	base := NewLocalObjectStore(filepath.Join(t.TempDir(), "async"))
	client := NewColdClient(base, NewBlockCache(1<<20))
	const n = 8
	var wg sync.WaitGroup
	refs := make([]ColdBlockRef, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			data := []byte(fmt.Sprintf("async-payload-%d", i))
			refs[i], errs[i] = client.Upload(context.Background(), fmt.Sprintf("db/c/blocks/%d.blk", i), data)
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("upload %d: %v", i, err)
		}
	}
	results := make([]ColdDownloadResult, n)
	for i := 0; i < n; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			ch := client.DownloadAsync(context.Background(), refs[i])
			results[i] = <-ch
		}()
	}
	wg.Wait()
	for i, res := range results {
		if res.Err != nil {
			t.Fatalf("async download %d: %v", i, res.Err)
		}
		want := []byte(fmt.Sprintf("async-payload-%d", i))
		if !bytes.Equal(res.Data, want) {
			t.Fatalf("async download %d data=%q", i, res.Data)
		}
	}
	// Async upload channel path.
	ch := client.UploadAsync(context.Background(), "db/c/blocks/async.blk", []byte("async-single"))
	res := <-ch
	if res.Err != nil || res.Ref.Key != "db/c/blocks/async.blk" {
		t.Fatalf("UploadAsync = %+v", res)
	}
	// Async restore.
	dst := NewLocalObjectStore(filepath.Join(t.TempDir(), "async-restore"))
	select {
	case err := <-client.RestoreAsync(context.Background(), refs, dst):
		if err != nil {
			t.Fatalf("RestoreAsync: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RestoreAsync did not complete")
	}
	if keys, err := dst.List(""); err != nil || len(keys) != n {
		t.Fatalf("restored %d keys err=%v", len(keys), err)
	}
}

func TestColdClientStoreGetErrorClassification(t *testing.T) {
	flaky := &coldFlakyStore{inner: NewLocalObjectStore(filepath.Join(t.TempDir(), "cls"))}
	flaky.getFail = func(n int) error {
		if n == 1 {
			return core.Newf(core.KindCorrupt, "not retryable")
		}
		return nil
	}
	c := NewColdClient(flaky, nil)
	c.Retry = RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, Multiplier: 2}
	c.Sleep = func(ctx context.Context, d time.Duration) error { return nil }
	ref := NewColdBlockRef("k", []byte("v"))
	if _, err := c.Download(context.Background(), ref); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("non-transient Get err=%v", err)
	}
	if flaky.gets != 1 {
		t.Fatalf("non-transient error retried %d times", flaky.gets)
	}
	if !IsTransientObjectError(errors.New("plain")) || !IsTransientObjectError(core.Newf(core.KindIO, "io")) {
		t.Fatal("expected transient classification")
	}
	if IsTransientObjectError(core.Newf(core.KindNotFound, "nf")) || IsTransientObjectError(core.Newf(core.KindValidation, "v")) {
		t.Fatal("unexpected transient classification")
	}
	var _ ObjectStore = (*LocalObjectStore)(nil)
	var _ ObjectStore = (*RetryingObjectStore)(nil)
}
