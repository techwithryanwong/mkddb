package kv

import (
	"fmt"
	"sync"
	"testing"
)

func TestShardedStoreOwnershipAndConcurrency(t *testing.T) {
	st, err := Open(Options{Dir: t.TempDir(), Shards: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if len(st.shards) != 8 {
		t.Fatalf("shards=%d want 8", len(st.shards))
	}
	// Locking one shard must not block operations on another shard: there is no
	// global store mutex on the command path.
	var lockedKey, otherKey string
	for i := 0; i < 1000; i++ {
		k1 := fmt.Sprintf("lock-key-%d", i)
		k2 := fmt.Sprintf("other-key-%d", i)
		if st.shardIndexForKey(k1) == 0 && st.shardIndexForKey(k2) != 0 {
			lockedKey, otherKey = k1, k2
			break
		}
	}
	if lockedKey == "" {
		t.Fatal("could not find keys on distinct shards")
	}
	sh0 := st.shardForKey(lockedKey)
	sh0.mu.Lock()
	done := make(chan error, 1)
	go func() {
		_, _, _, err := st.Set([]byte(otherKey), []byte("v"), SetOptions{})
		done <- err
	}()
	if err := <-done; err != nil {
		sh0.mu.Unlock()
		t.Fatalf("operation on other shard blocked/failed: %v", err)
	}
	sh0.mu.Unlock()

	// Concurrent writes/reads across shards.
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				k := fmt.Sprintf("g%d-k%d", g, i)
				if _, _, _, err := st.Set([]byte(k), []byte("val"), SetOptions{}); err != nil {
					t.Errorf("set %s: %v", k, err)
					return
				}
				if _, ok, err := st.Get([]byte(k)); err != nil || !ok {
					t.Errorf("get %s ok=%v err=%v", k, ok, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	if got := st.DbSize(); got != 16*200+1 {
		t.Fatalf("dbsize=%d want %d", got, 16*200+1)
	}
}

func TestIncrementalRehashing(t *testing.T) {
	var m incHashMap[int]
	sawActive := false
	for i := 0; i < 500; i++ {
		m.Set(fmt.Sprintf("k%d", i), i)
		if active, rem := m.rehashProgress(); active && rem > 0 {
			sawActive = true
		}
	}
	if !sawActive {
		t.Fatal("expected incremental rehash in progress at some point during growth")
	}
	for i := 0; i < 500; i++ {
		v, ok := m.Get(fmt.Sprintf("k%d", i))
		if !ok || v != i {
			t.Fatalf("get k%d=%d,%v", i, v, ok)
		}
	}
	// Drive migration to completion.
	for i := 0; i < 2000; i++ {
		m.Get(fmt.Sprintf("k%d", i%500))
	}
	if active, _ := m.rehashProgress(); active {
		t.Fatal("rehash did not complete")
	}
	if m.Len() != 500 {
		t.Fatalf("len=%d", m.Len())
	}
	for i := 0; i < 250; i++ {
		m.Delete(fmt.Sprintf("k%d", i))
	}
	if m.Len() != 250 {
		t.Fatalf("len after deletes=%d", m.Len())
	}
}

func TestSkiplistZSetStorageOrdering(t *testing.T) {
	srvStore, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer srvStore.Close()
	members := []string{}
	scores := []float64{}
	for i := 0; i < 400; i++ {
		members = append(members, fmt.Sprintf("m%03d", (i*37)%400))
		scores = append(scores, float64(i%7))
	}
	if _, _, err := srvStore.ZAdd([]byte("z"), members, scores, ZAddOptions{}); err != nil {
		t.Fatal(err)
	}
	all, err := srvStore.ZRange([]byte("z"), 0, -1, false)
	if err != nil || len(all) != 400 {
		t.Fatalf("zrange all len=%d err=%v", len(all), err)
	}
	for i := 1; i < len(all); i++ {
		if all[i-1].Score > all[i].Score || (all[i-1].Score == all[i].Score && all[i-1].Member > all[i].Member) {
			t.Fatalf("zset out of order at %d: %+v then %+v", i, all[i-1], all[i])
		}
	}
	rev, err := srvStore.ZRange([]byte("z"), 0, 9, true)
	if err != nil || len(rev) != 10 {
		t.Fatalf("zrange rev=%d err=%v", len(rev), err)
	}
	for i := 1; i < len(rev); i++ {
		if rev[i-1].Score < rev[i].Score || (rev[i-1].Score == rev[i].Score && rev[i-1].Member < rev[i].Member) {
			t.Fatalf("zset rev out of order: %+v %+v", rev[i-1], rev[i])
		}
	}
	rank, ok, err := srvStore.ZRank([]byte("z"), []byte(all[123].Member), false)
	if err != nil || !ok || int(rank) != 123 {
		t.Fatalf("zrank=%d ok=%v err=%v", rank, ok, err)
	}
	_ = srvStore.Persist
}

func TestInMemoryListpackEncodings(t *testing.T) {
	st, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := st.LPush([]byte("list"), [][]byte{[]byte("a"), []byte("b")}, false); err != nil {
		t.Fatal(err)
	}
	enc, ok, err := st.ObjectEncoding([]byte("list"))
	if err != nil || !ok || enc != "listpack" {
		t.Fatalf("list encoding=%q ok=%v err=%v", enc, ok, err)
	}
	if _, err := st.HSet([]byte("hash"), [][2][]byte{{[]byte("f"), []byte("v")}}); err != nil {
		t.Fatal(err)
	}
	enc, _, _ = st.ObjectEncoding([]byte("hash"))
	if enc != "listpack" {
		t.Fatalf("hash encoding=%q", enc)
	}
	if _, err := st.SAdd([]byte("set"), [][]byte{[]byte("m")}); err != nil {
		t.Fatal(err)
	}
	enc, _, _ = st.ObjectEncoding([]byte("set"))
	if enc != "listpack" {
		t.Fatalf("set encoding=%q", enc)
	}
	// Grow past listpack-max-entries (128).
	for i := 0; i < 140; i++ {
		if _, err := st.HSet([]byte("big"), [][2][]byte{{[]byte(fmt.Sprintf("f%d", i)), []byte("v")}}); err != nil {
			t.Fatal(err)
		}
	}
	enc, _, _ = st.ObjectEncoding([]byte("big"))
	if enc != "hashtable" {
		t.Fatalf("big hash encoding=%q", enc)
	}
	for i := 0; i < 140; i++ {
		if _, err := st.SAdd([]byte("bigset"), [][]byte{[]byte(fmt.Sprintf("m%d", i))}); err != nil {
			t.Fatal(err)
		}
	}
	enc, _, _ = st.ObjectEncoding([]byte("bigset"))
	if enc != "hashtable" {
		t.Fatalf("big set encoding=%q", enc)
	}
	// A large element converts the list to a quicklist.
	if _, err := st.LPush([]byte("list"), [][]byte{[]byte("0123456789012345678901234567890123456789012345678901234567890123456789")}, false); err != nil {
		t.Fatal(err)
	}
	enc, _, _ = st.ObjectEncoding([]byte("list"))
	if enc != "quicklist" {
		t.Fatalf("large list encoding=%q", enc)
	}
	// Save/reload round-trips packed collections.
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}
	dir := st.Dir()
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	if items, err := st2.SMembers([]byte("bigset")); err != nil || len(items) != 140 {
		t.Fatalf("reload set len=%d err=%v", len(items), err)
	}
	if n, err := st2.HLen([]byte("big")); err != nil || n != 140 {
		t.Fatalf("reload hash len=%d err=%v", n, err)
	}
	if enc, _, _ := st2.ObjectEncoding([]byte("hash")); enc != "listpack" {
		t.Fatalf("reload hash encoding=%q", enc)
	}
}
