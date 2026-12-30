package kv

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func openTestKV(t *testing.T, kw, vw int) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	st, err := Open(Options{Dir: dir, KeyWidth: kw, ValueWidth: vw})
	if err != nil {
		t.Fatalf("open kv: %v", err)
	}
	return st, dir
}

func TestKVStringsExpiryAndFixedWidth(t *testing.T) {
	st, _ := openTestKV(t, 8, 16)
	t.Cleanup(func() { _ = st.Close() })
	now := int64(1_000_000)
	st.setNow(func() int64 { return now })

	if _, _, ok, err := st.Set([]byte("k1"), []byte("hello"), SetOptions{}); err != nil || !ok {
		t.Fatalf("set: ok=%v err=%v", ok, err)
	}
	v, ok, err := st.Get([]byte("k1"))
	if err != nil || !ok || string(v) != "hello" {
		t.Fatalf("get: %q ok=%v err=%v", v, ok, err)
	}
	if _, _, ok, err := st.Set([]byte("k1"), []byte("v2"), SetOptions{NX: true}); err != nil || ok {
		t.Fatalf("nx should not overwrite: ok=%v err=%v", ok, err)
	}
	if _, _, ok, err := st.Set([]byte("missing"), []byte("x"), SetOptions{XX: true}); err != nil || ok {
		t.Fatalf("xx missing should not write: ok=%v err=%v", ok, err)
	}
	old, _, ok, err := st.Set([]byte("k1"), []byte("v3"), SetOptions{GET: true})
	if err != nil || !ok || string(old) != "hello" {
		t.Fatalf("set get: old=%q ok=%v err=%v", old, ok, err)
	}
	if _, _, _, err := st.Set([]byte("k1"), []byte("12345678901234567"), SetOptions{}); !errors.Is(err, ErrValueTooLarge) {
		t.Fatalf("expected value-too-large, got %v", err)
	}
	if _, _, _, err := st.Set([]byte("123456789"), []byte("x"), SetOptions{}); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("expected key-too-large, got %v", err)
	}
	if _, err := st.Expire([]byte("k1"), now+500); err != nil {
		t.Fatal(err)
	}
	if ms, status, err := st.TTLms([]byte("k1")); err != nil || status != 0 || ms != 500 {
		t.Fatalf("ttl: ms=%d status=%d err=%v", ms, status, err)
	}
	now += 501
	if _, ok, err := st.Get([]byte("k1")); err != nil || ok {
		t.Fatalf("expired key should be gone: ok=%v err=%v", ok, err)
	}
	if ms, status, _ := st.TTLms([]byte("k1")); status != -2 || ms != 0 {
		t.Fatalf("missing ttl status=%d ms=%d", status, ms)
	}
	// counters
	if n, err := st.IncrBy([]byte("counter"), 5); err != nil || n != 5 {
		t.Fatalf("incr: n=%d err=%v", n, err)
	}
	if n, err := st.IncrBy([]byte("counter"), -2); err != nil || n != 3 {
		t.Fatalf("decr: n=%d err=%v", n, err)
	}
	if _, _, _, err := st.Set([]byte("notnum"), []byte("abc"), SetOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.IncrBy([]byte("notnum"), 1); !errors.Is(err, ErrNotInteger) {
		t.Fatalf("expected not integer, got %v", err)
	}
	// SET overwrites other types, GET option rejects them.
	if _, err := st.HSet([]byte("h"), [][2][]byte{{[]byte("f"), []byte("v")}}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := st.Set([]byte("h"), []byte("x"), SetOptions{GET: true}); !errors.Is(err, ErrWrongType) {
		t.Fatalf("expected wrongtype, got %v", err)
	}
	if _, _, ok, err := st.Set([]byte("h"), []byte("x"), SetOptions{}); err != nil || !ok {
		t.Fatalf("set over hash: ok=%v err=%v", ok, err)
	}
	if typ, _ := st.Type([]byte("h")); typ != "string" {
		t.Fatalf("type = %q, want string", typ)
	}
}

func TestKVHashListSetAndRollback(t *testing.T) {
	st, _ := openTestKV(t, 16, 48)
	t.Cleanup(func() { _ = st.Close() })

	added, err := st.HSet([]byte("profile"), [][2][]byte{{[]byte("name"), []byte("alice")}, {[]byte("age"), []byte("30")}})
	if err != nil || added != 2 {
		t.Fatalf("hset: added=%d err=%v", added, err)
	}
	if added, err := st.HSet([]byte("profile"), [][2][]byte{{[]byte("age"), []byte("31")}}); err != nil || added != 0 {
		t.Fatalf("hset update: added=%d err=%v", added, err)
	}
	if v, ok, err := st.HGet([]byte("profile"), []byte("age")); err != nil || !ok || string(v) != "31" {
		t.Fatalf("hget: %q ok=%v err=%v", v, ok, err)
	}
	if n, err := st.HLen([]byte("profile")); err != nil || n != 2 {
		t.Fatalf("hlen: %d err=%v", n, err)
	}
	if n, err := st.HIncrBy([]byte("profile"), []byte("age"), 9); err != nil || n != 40 {
		t.Fatalf("hincrby: %d err=%v", n, err)
	}
	if pairs, err := st.HGetAll([]byte("profile")); err != nil || len(pairs) != 2 || string(pairs[0][0]) != "age" || string(pairs[0][1]) != "40" {
		t.Fatalf("hgetall: %v err=%v", pairs, err)
	}
	if n, err := st.HDel([]byte("profile"), [][]byte{[]byte("age")}); err != nil || n != 1 {
		t.Fatalf("hdel: %d err=%v", n, err)
	}
	// Large collection members spill across fixed-width snapshot slots.
	big := bytes.Repeat([]byte("x"), 30)
	if added, err := st.HSet([]byte("profile"), [][2][]byte{{[]byte("a"), big}, {[]byte("b"), big}}); err != nil || added != 2 {
		t.Fatalf("large hset: added=%d err=%v", added, err)
	}
	if ok, err := st.HExists([]byte("profile"), []byte("a")); err != nil || !ok {
		t.Fatalf("large field missing: exists=%v err=%v", ok, err)
	}

	if n, err := st.LPush([]byte("q"), [][]byte{[]byte("a"), []byte("b")}, true); err != nil || n != 2 {
		t.Fatalf("lpush: %d err=%v", n, err)
	}
	if n, err := st.LPush([]byte("q"), [][]byte{[]byte("c")}, false); err != nil || n != 3 {
		t.Fatalf("rpush: %d err=%v", n, err)
	}
	vals, err := st.LRange([]byte("q"), 0, -1)
	if err != nil || len(vals) != 3 || string(vals[0]) != "b" || string(vals[1]) != "a" || string(vals[2]) != "c" {
		t.Fatalf("lrange: %q err=%v", vals, err)
	}
	if v, ok, err := st.LPop([]byte("q"), true); err != nil || !ok || string(v) != "c" {
		t.Fatalf("rpop: %q ok=%v err=%v", v, ok, err)
	}
	if v, ok, err := st.LPop([]byte("q"), false); err != nil || !ok || string(v) != "b" {
		t.Fatalf("lpop: %q ok=%v err=%v", v, ok, err)
	}

	if n, err := st.SAdd([]byte("tags"), [][]byte{[]byte("a"), []byte("b"), []byte("a")}); err != nil || n != 2 {
		t.Fatalf("sadd: %d err=%v", n, err)
	}
	if ok, err := st.SIsMember([]byte("tags"), []byte("b")); err != nil || !ok {
		t.Fatalf("sismember: %v %v", ok, err)
	}
	if n, err := st.SRem([]byte("tags"), [][]byte{[]byte("a"), []byte("z")}); err != nil || n != 1 {
		t.Fatalf("srem: %d err=%v", n, err)
	}
	if members, err := st.SMembers([]byte("tags")); err != nil || len(members) != 1 || string(members[0]) != "b" {
		t.Fatalf("smembers: %q err=%v", members, err)
	}
}

func TestKVPersistenceSnapshotAndReload(t *testing.T) {
	st, dir := openTestKV(t, 16, 64)
	now := int64(5_000_000)
	st.setNow(func() int64 { return now })
	if _, _, _, err := st.Set([]byte("s"), []byte("value"), SetOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.HSet([]byte("h"), [][2][]byte{{[]byte("f1"), []byte("v1")}, {[]byte("f2"), []byte("v2")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.LPush([]byte("l"), [][]byte{[]byte("x"), []byte("y")}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := st.SAdd([]byte("set"), [][]byte{[]byte("m1"), []byte("m2")}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := st.Set([]byte("ttl"), []byte("temp"), SetOptions{HasExpire: true, ExpireAtMs: now + 1000}); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	// Snapshot file is fixed-width: header + slots * (header + keyWidth + valueWidth).
	info, err := os.Stat(dir + "/kv.snap")
	if err != nil {
		t.Fatalf("stat snapshot: %v", err)
	}
	wantSlot := slotHeaderSize + 16 + 64
	if info.Size() < headerSize || (info.Size()-headerSize)%int64(wantSlot) != 0 {
		t.Fatalf("snapshot size %d is not fixed-width slot aligned", info.Size())
	}
	// Lock is released after Close; reopen with matching widths.
	st2, err := Open(Options{Dir: dir, KeyWidth: 16, ValueWidth: 64})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer st2.Close()
	st2.setNow(func() int64 { return now })
	if v, ok, err := st2.Get([]byte("s")); err != nil || !ok || string(v) != "value" {
		t.Fatalf("reloaded s: %q ok=%v err=%v", v, ok, err)
	}
	if v, _, err := st2.HGet([]byte("h"), []byte("f2")); err != nil || string(v) != "v2" {
		t.Fatalf("reloaded h: %q err=%v", v, err)
	}
	if vals, err := st2.LRange([]byte("l"), 0, -1); err != nil || len(vals) != 2 || string(vals[0]) != "x" {
		t.Fatalf("reloaded list: %q err=%v", vals, err)
	}
	if members, err := st2.SMembers([]byte("set")); err != nil || len(members) != 2 {
		t.Fatalf("reloaded set: %q err=%v", members, err)
	}
	// TTL persisted and expires later.
	now += 1001
	if _, ok, err := st2.Get([]byte("ttl")); err != nil || ok {
		t.Fatalf("ttl key should be expired after reload: ok=%v err=%v", ok, err)
	}
	// Width mismatch rejected.
	if st3, err := Open(Options{Dir: dir, KeyWidth: 17, ValueWidth: 64}); err == nil {
		_ = st3.Close()
		t.Fatalf("expected width mismatch error on reopen")
	}
}

func TestKVPatternsLockAndConcurrentAccess(t *testing.T) {
	st, dir := openTestKV(t, 32, 32)
	for _, k := range []string{"user:1", "user:10", "user:2", "session:a", "abc", "a1c"} {
		if _, _, _, err := st.Set([]byte(k), []byte("v"), SetOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(st.Keys([]byte("user:*"))); got != 3 {
		t.Fatalf("user:* matched %d keys", got)
	}
	if got := len(st.Keys([]byte("a?c"))); got != 2 {
		t.Fatalf("a?c matched %d keys", got)
	}
	if _, err := Open(Options{Dir: dir, KeyWidth: 32, ValueWidth: 32}); err == nil {
		t.Fatalf("expected lock error for second open")
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			key := []byte{byte('k'), byte('0' + n)}
			for j := 0; j < 500; j++ {
				_, _, _, _ = st.Set(key, []byte("val"), SetOptions{})
				_, _, _ = st.Get(key)
			}
		}(i)
	}
	wg.Wait()
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestKVSaveInterval(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{Dir: dir, KeyWidth: 8, ValueWidth: 16, SaveInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := st.Set([]byte("k"), []byte("v"), SetOptions{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(80 * time.Millisecond)
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir + "/kv.snap"); err != nil {
		t.Fatalf("snapshot not written: %v", err)
	}
}

func TestKVMultiSlotCollectionPersistence(t *testing.T) {
	// Value width 8 forces every collection to span many fixed-width slots.
	st, dir := openTestKV(t, 8, 8)
	for i := 0; i < 40; i++ {
		if _, err := st.LPush([]byte("list"), [][]byte{[]byte(fmt.Sprintf("e%02d", i))}, false); err != nil {
			t.Fatalf("lpush %d: %v", i, err)
		}
	}
	for i := 0; i < 40; i++ {
		if _, err := st.SAdd([]byte("set"), [][]byte{[]byte(fmt.Sprintf("m%02d", i))}); err != nil {
			t.Fatalf("sadd %d: %v", i, err)
		}
	}
	for i := 0; i < 20; i++ {
		if _, err := st.HSet([]byte("hash"), [][2][]byte{{[]byte(fmt.Sprintf("f%02d", i)), []byte(fmt.Sprintf("v%02d", i))}}); err != nil {
			t.Fatalf("hset %d: %v", i, err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	st2, err := Open(Options{Dir: dir, KeyWidth: 8, ValueWidth: 8})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer st2.Close()
	if vals, err := st2.LRange([]byte("list"), 0, -1); err != nil || len(vals) != 40 || string(vals[0]) != "e00" || string(vals[39]) != "e39" {
		t.Fatalf("reloaded list len=%d err=%v", len(vals), err)
	}
	if n, err := st2.SCard([]byte("set")); err != nil || n != 40 {
		t.Fatalf("reloaded set card=%d err=%v", n, err)
	}
	if n, err := st2.HLen([]byte("hash")); err != nil || n != 20 {
		t.Fatalf("reloaded hash len=%d err=%v", n, err)
	}
}

func TestKVActiveExpireAndMaxMemory(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{Dir: dir, KeyWidth: 32, ValueWidth: 64, ActiveExpireInterval: 10 * time.Millisecond, MaxMemoryBytes: 700})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var now atomic.Int64
	now.Store(1_000_000)
	st.setNow(func() int64 { return now.Load() })
	if _, _, _, err := st.Set([]byte("temp"), []byte("v"), SetOptions{HasExpire: true, ExpireAtMs: now.Load() + 25}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	now.Add(100)
	time.Sleep(30 * time.Millisecond)
	sh := st.shardForKey("temp")
	sh.mu.Lock()
	_, stillThere := sh.entries.Get("temp")
	sh.mu.Unlock()
	if stillThere {
		t.Fatalf("active expire did not remove expired key")
	}
	// Maxmemory is approximate; inserting many keys must evict older ones.
	for i := 0; i < 100; i++ {
		if _, _, _, err := st.Set([]byte(fmt.Sprintf("k%03d", i)), []byte("012345678901234567890123456789"), SetOptions{}); err != nil {
			t.Fatalf("set %d: %v", i, err)
		}
		st.EnforceMemoryLimit(fmt.Sprintf("k%03d", i))
	}
	if n := st.DbSize(); n == 0 || n >= 100 {
		t.Fatalf("expected bounded live keys after eviction, got %d", n)
	}
}

func TestKVSortedSetAndPersistence(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{Dir: dir, KeyWidth: 16, ValueWidth: 64})
	if err != nil {
		t.Fatal(err)
	}
	added, changed, err := st.ZAdd([]byte("board"), []string{"a", "b", "c"}, []float64{1, 2, 2}, kvZAddOpts())
	if err != nil || added != 3 || changed != 3 {
		t.Fatalf("zadd: added=%d changed=%d err=%v", added, changed, err)
	}
	// NX skips existing; GT only increases; LT only decreases.
	added, _, _ = st.ZAdd([]byte("board"), []string{"a"}, []float64{5}, ZAddOptions{NX: true})
	if added != 0 {
		t.Fatalf("zadd nx should skip existing")
	}
	added, changed, _ = st.ZAdd([]byte("board"), []string{"a"}, []float64{5}, ZAddOptions{GT: true})
	if added != 0 || changed != 1 {
		t.Fatalf("zadd gt: added=%d changed=%d", added, changed)
	}
	if sc, ok, _ := st.ZScore([]byte("board"), []byte("a")); !ok || sc != 5 {
		t.Fatalf("zscore after gt: %v %v", sc, ok)
	}
	if _, changed, _ := st.ZAdd([]byte("board"), []string{"a"}, []float64{4}, ZAddOptions{GT: true}); changed != 0 {
		t.Fatalf("zadd gt lower should not change")
	}
	if sc, err := st.ZIncrBy([]byte("board"), []byte("b"), 0.5); err != nil || sc != 2.5 {
		t.Fatalf("zincrby: %v %v", sc, err)
	}
	if n, _ := st.ZCard([]byte("board")); n != 3 {
		t.Fatalf("zcard=%d", n)
	}
	items, err := st.ZRange([]byte("board"), 0, -1, false)
	if err != nil || len(items) != 3 || items[0].Member != "c" || items[1].Member != "b" || items[2].Member != "a" {
		t.Fatalf("zrange asc: %+v err=%v", items, err)
	}
	items, _ = st.ZRange([]byte("board"), 0, 1, true)
	if len(items) != 2 || items[0].Member != "a" || items[1].Member != "b" {
		t.Fatalf("zrange desc: %+v", items)
	}
	if rank, ok, _ := st.ZRank([]byte("board"), []byte("a"), true); !ok || rank != 0 {
		t.Fatalf("zrevrank a=%d ok=%v", rank, ok)
	}
	if n, _ := st.ZCount([]byte("board"), 2, 5); n != 3 {
		t.Fatalf("zcount=%d", n)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	st2, err := Open(Options{Dir: dir, KeyWidth: 16, ValueWidth: 64})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	if typ, _ := st2.Type([]byte("board")); typ != "zset" {
		t.Fatalf("reloaded type=%q", typ)
	}
	if sc, ok, _ := st2.ZScore([]byte("board"), []byte("a")); !ok || sc != 5 {
		t.Fatalf("reloaded zscore=%v %v", sc, ok)
	}
	if n, err := st2.ZRem([]byte("board"), [][]byte{[]byte("a"), []byte("missing")}); err != nil || n != 1 {
		t.Fatalf("zrem=%d err=%v", n, err)
	}
	if _, ok, _ := st2.ZScore([]byte("board"), []byte("a")); ok {
		t.Fatalf("removed zset member still present")
	}
	if _, _, _, err := st2.Set([]byte("str"), []byte("v"), SetOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st2.ZAdd([]byte("str"), []string{"m"}, []float64{1}, ZAddOptions{}); !errors.Is(err, ErrWrongType) {
		t.Fatalf("expected wrongtype, got %v", err)
	}
}

func kvZAddOpts() ZAddOptions { return ZAddOptions{} }

func TestKVFixedWidthAOFReplayAndTailRepair(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{Dir: dir, KeyWidth: 16, ValueWidth: 64, AppendOnly: true, AOFSync: "full", ActiveExpireInterval: 0})
	if err != nil {
		t.Fatalf("open aof store: %v", err)
	}
	if _, _, _, err := st.Set([]byte("str"), []byte("hello"), SetOptions{}); err != nil {
		t.Fatal(err)
	}
	aofKey := func(key string) {
		t.Helper()
		if err := st.AppendAOFKeys([]string{key}); err != nil {
			t.Fatal(err)
		}
	}
	aofKey("str")
	if _, err := st.HSet([]byte("hash"), [][2][]byte{{[]byte("f"), []byte("v")}}); err != nil {
		t.Fatal(err)
	}
	aofKey("hash")
	if _, err := st.LPush([]byte("list"), [][]byte{[]byte("a"), []byte("b")}, true); err != nil {
		t.Fatal(err)
	}
	aofKey("list")
	members := make([][]byte, 40)
	for i := range members {
		members[i] = []byte(fmt.Sprintf("member-%02d", i))
	}
	if _, err := st.SAdd([]byte("set"), members); err != nil {
		t.Fatal(err)
	}
	aofKey("set")
	if _, _, _, err := st.Set([]byte("gone"), []byte("bye"), SetOptions{}); err != nil {
		t.Fatal(err)
	}
	aofKey("gone")
	if _, err := st.Del([][]byte{[]byte("gone")}); err != nil {
		t.Fatal(err)
	}
	aofKey("gone")
	// Simulate an unclean crash: flush AOF, close its file + lock without snapshotting.
	if err := st.SyncAOF(); err != nil {
		t.Fatal(err)
	}
	st.aofMu.Lock()
	_ = st.aofFile.Close()
	st.aofFile = nil
	st.aofMu.Unlock()
	st.mu.Lock()
	st.closed = true
	close(st.stopCh)
	st.mu.Unlock()
	st.wg.Wait()
	_ = syscall.Flock(int(st.lockFile.Fd()), syscall.LOCK_UN)
	_ = st.lockFile.Close()
	st.lockFile = nil

	// Append a torn tail after the last complete record.
	path := filepath.Join(dir, "kv.aof")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	validSize, _ := f.Stat()
	validBytes := validSize.Size()
	if _, err := f.Write([]byte{1, byte(TypeString), 0, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	re, err := Open(Options{Dir: dir, KeyWidth: 16, ValueWidth: 64, AppendOnly: true, AOFSync: "full", ActiveExpireInterval: 0})
	if err != nil {
		t.Fatalf("reopen after crash: %v", err)
	}
	defer re.Close()
	v, ok, err := re.Get([]byte("str"))
	if err != nil || !ok || string(v) != "hello" {
		t.Fatalf("str after replay: %q ok=%v err=%v", v, ok, err)
	}
	hv, ok, err := re.HGet([]byte("hash"), []byte("f"))
	if err != nil || !ok || string(hv) != "v" {
		t.Fatalf("hash after replay: %q ok=%v err=%v", hv, ok, err)
	}
	ls, err := re.LRange([]byte("list"), 0, -1)
	if err != nil || len(ls) != 2 || string(ls[0]) != "b" || string(ls[1]) != "a" {
		t.Fatalf("list after replay: %q err=%v", ls, err)
	}
	gotMembers, err := re.SMembers([]byte("set"))
	if err != nil || len(gotMembers) != 40 {
		t.Fatalf("set after replay: count=%d err=%v", len(gotMembers), err)
	}
	if typ, _ := re.Type([]byte("gone")); typ != "none" {
		t.Fatalf("deleted key resurrected: %s", typ)
	}
	if stat, err := os.Stat(path); err != nil || stat.Size() != validBytes {
		t.Fatalf("torn AOF tail not truncated: size=%v want=%d err=%v", stat, validBytes, err)
	}
	if stat, err := os.Stat(path); err != nil || (stat.Size()-aofHeaderSize)%int64(re.SlotWidth()) != 0 {
		t.Fatalf("AOF not slot-aligned after repair: size=%v slot=%d err=%v", stat, re.SlotWidth(), err)
	}
	if err := re.Save(); err != nil {
		t.Fatal(err)
	}
	if stat, err := os.Stat(path); err != nil || stat.Size() != aofHeaderSize {
		t.Fatalf("checkpoint did not truncate AOF: size=%v err=%v", stat, err)
	}
}

func simulateKVCrashForAOF(t *testing.T, st *Store) {
	t.Helper()
	if err := st.SyncAOF(); err != nil {
		t.Fatal(err)
	}
	st.aofMu.Lock()
	if st.aofFile != nil {
		_ = st.aofFile.Close()
		st.aofFile = nil
	}
	st.aofMu.Unlock()
	st.mu.Lock()
	if !st.closed {
		st.closed = true
		close(st.stopCh)
	}
	st.mu.Unlock()
	st.wg.Wait()
	if st.lockFile != nil {
		_ = syscall.Flock(int(st.lockFile.Fd()), syscall.LOCK_UN)
		_ = st.lockFile.Close()
		st.lockFile = nil
	}
}

func TestKVAOFCompactionAndAutoRewrite(t *testing.T) {
	dir := t.TempDir()
	opts := Options{Dir: dir, KeyWidth: 16, ValueWidth: 64, AppendOnly: true, AOFSync: "full", ActiveExpireInterval: 0}
	st, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if _, _, _, err := st.Set([]byte("k"), []byte(fmt.Sprintf("v%d", i)), SetOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := st.AppendAOFKeys([]string{"k"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, _, err := st.Set([]byte("gone"), []byte("x"), SetOptions{}); err != nil {
		t.Fatal(err)
	}
	_ = st.AppendAOFKeys([]string{"gone"})
	_, _ = st.Del([][]byte{[]byte("gone")})
	_ = st.AppendAOFKeys([]string{"gone"})
	path := filepath.Join(dir, "kv.aof")
	before, _ := os.Stat(path)
	if err := st.RewriteAOF(); err != nil {
		t.Fatal(err)
	}
	after, _ := os.Stat(path)
	wantSlots := 1 + (len("v9")+opts.ValueWidth-1)/opts.ValueWidth
	want := int64(aofHeaderSize + wantSlots*st.SlotWidth())
	if after.Size() != want || after.Size() >= before.Size() {
		t.Fatalf("rewrite size=%d want=%d before=%d", after.Size(), want, before.Size())
	}
	simulateKVCrashForAOF(t, st)
	re, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer re.Close()
	if v, ok, err := re.Get([]byte("k")); err != nil || !ok || string(v) != "v9" {
		t.Fatalf("after rewrite replay k=%q ok=%v err=%v", v, ok, err)
	}
	if typ, _ := re.Type([]byte("gone")); typ != "none" {
		t.Fatalf("deleted key resurrected after rewrite: %s", typ)
	}

	dir2 := t.TempDir()
	autoOpts := Options{Dir: dir2, KeyWidth: 16, ValueWidth: 64, AppendOnly: true, AOFSync: "full", ActiveExpireInterval: 0, AOFRewriteBytes: aofHeaderSize + 2*int64(24+16+64) + 16}
	st2, err := Open(autoOpts)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		if _, _, _, err := st2.Set([]byte("k"), []byte(fmt.Sprintf("v%d", i)), SetOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := st2.AppendAOFKeys([]string{"k"}); err != nil {
			t.Fatal(err)
		}
	}
	stat, _ := os.Stat(filepath.Join(dir2, "kv.aof"))
	if stat.Size() > autoOpts.AOFRewriteBytes+int64(st2.SlotWidth()) {
		t.Fatalf("auto rewrite did not bound AOF size: %d threshold %d", stat.Size(), autoOpts.AOFRewriteBytes)
	}
	simulateKVCrashForAOF(t, st2)
	re2, err := Open(autoOpts)
	if err != nil {
		t.Fatal(err)
	}
	defer re2.Close()
	if v, ok, err := re2.Get([]byte("k")); err != nil || !ok || string(v) != "v19" {
		t.Fatalf("after auto rewrite replay k=%q ok=%v err=%v", v, ok, err)
	}
}

func TestKVMaxMemoryExactLFUAndLRU(t *testing.T) {
	one := entryMemoryBytes("a", &Entry{Type: TypeString, Str: []byte("v")})
	for _, policy := range []string{"lru", "lfu"} {
		dir := t.TempDir()
		st, err := Open(Options{Dir: dir, KeyWidth: 16, ValueWidth: 16, ActiveExpireInterval: 0, MaxMemoryBytes: 3 * one, MaxMemoryPolicy: policy})
		if err != nil {
			t.Fatalf("open %s: %v", policy, err)
		}
		for _, k := range []string{"a", "b", "c"} {
			if _, _, _, err := st.Set([]byte(k), []byte("v"), SetOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		if got := st.MemoryUsedBytes(); got != 3*one {
			t.Fatalf("%s initial memory=%d want %d", policy, got, 3*one)
		}
		if policy == "lru" {
			for _, k := range []string{"a", "b", "c"} {
				if _, _, err := st.Get([]byte(k)); err != nil {
					t.Fatal(err)
				}
			}
		} else {
			for i := 0; i < 5; i++ {
				if _, _, err := st.Get([]byte("a")); err != nil {
					t.Fatal(err)
				}
			}
			for i := 0; i < 3; i++ {
				if _, _, err := st.Get([]byte("b")); err != nil {
					t.Fatal(err)
				}
			}
			if _, _, err := st.Get([]byte("c")); err != nil {
				t.Fatal(err)
			}
		}
		if _, _, _, err := st.Set([]byte("d"), []byte("v"), SetOptions{}); err != nil {
			t.Fatal(err)
		}
		if ev := st.EnforceMemoryLimit("d"); ev != 1 {
			t.Fatalf("%s evicted=%d want 1", policy, ev)
		}
		if got := st.MemoryUsedBytes(); got != 3*one {
			t.Fatalf("%s memory after eviction=%d want %d", policy, got, 3*one)
		}
		gone := "a"
		if policy == "lfu" {
			gone = "c"
		}
		if typ, _ := st.Type([]byte(gone)); typ != "none" {
			t.Fatalf("%s expected %s evicted, type=%s", policy, gone, typ)
		}
		for _, k := range []string{"a", "b", "c", "d"} {
			if k == gone {
				continue
			}
			if typ, _ := st.Type([]byte(k)); typ != "string" {
				t.Fatalf("%s expected %s live, type=%s", policy, k, typ)
			}
		}
		_ = st.Close()
	}
}
