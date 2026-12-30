package kv

import (
	"testing"
)

func TestCompactCollectionEncodingRoundTrip(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.HSet([]byte("h"), [][2][]byte{{[]byte("1"), []byte("42")}, {[]byte("field"), []byte("longer-value")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.LPush([]byte("l"), [][]byte{[]byte("1"), []byte("2"), []byte("three")}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := st.SAdd([]byte("s"), [][]byte{[]byte("7"), []byte("member")}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.ZAdd([]byte("z"), []string{"10", "member"}, []float64{2.5, 1.25}, ZAddOptions{}); err != nil {
		t.Fatal(err)
	}
	// Verify the encoded forms use the compact marker and are smaller than the
	// legacy 4-byte-count + 4-byte-length-per-element layout.
	take := func(key string) *Entry {
		sh := st.shardForKey(key)
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e, _ := sh.entries.Get(key)
		if e == nil {
			t.Fatalf("key %s missing", key)
		}
		return e
	}
	he2 := take("h")
	enc := encodeHash(he2)
	if !isCompactCollection(enc) || enc[0] != compactCollMarker {
		t.Fatalf("hash not compact: %x", enc[:1])
	}
	legacyHash := 4 + 4 + len("1") + 4 + len("42") + 4 + len("field") + 4 + len("longer-value")
	if len(enc) >= legacyHash {
		t.Fatalf("compact hash size=%d not smaller than legacy=%d", len(enc), legacyHash)
	}
	le := take("l")
	lenc := encodeList(le)
	if !isCompactCollection(lenc) {
		t.Fatal("list not compact")
	}
	if _, _, err := decodeList(lenc); err != nil {
		t.Fatalf("decode compact list: %v", err)
	}
	se := take("s")
	senc := encodeSet(se)
	if !isCompactCollection(senc) {
		t.Fatal("set not compact")
	}
	if m, _, err := decodeSet(senc); err != nil || len(m) != 2 {
		t.Fatalf("decode compact set=%v err=%v", m, err)
	}
	ze := take("z")
	zenc := encodeZSet(ze)
	if !isCompactCollection(zenc) {
		t.Fatal("zset not compact")
	}
	if zm, _, err := decodeZSet(zenc); err != nil || len(zm) != 2 || zm["10"] != 2.5 {
		t.Fatalf("decode compact zset=%v err=%v", zm, err)
	}
	// Snapshot/AOF persistence round trip with compact payloads.
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	all, err := st2.HGetAll([]byte("h"))
	if err != nil || len(all) != 2 {
		t.Fatalf("reloaded hash=%v err=%v", all, err)
	}
	zr, ok, err := st2.ZScore([]byte("z"), []byte("10"))
	if err != nil || !ok || zr != 2.5 {
		t.Fatalf("reloaded zset score=%v ok=%v err=%v", zr, ok, err)
	}
}

func TestStreamStorePersistence(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{Dir: dir, AppendOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	id, err := st.XAdd([]byte("events"), "*", [][2][]byte{{[]byte("type"), []byte("created")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.XAdd([]byte("events"), "*", [][2][]byte{{[]byte("type"), []byte("updated")}}); err != nil {
		t.Fatal(err)
	}
	if n, err := st.XLen([]byte("events")); err != nil || n != 2 {
		t.Fatalf("xlen=%d err=%v", n, err)
	}
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(Options{Dir: dir, AppendOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	entries, err := st2.XRange([]byte("events"), "-", "+", -1, false)
	if err != nil || len(entries) != 2 || entries[0].ID.String() != id || string(entries[1].Fields[0][1]) != "updated" {
		t.Fatalf("reloaded stream entries=%v err=%v", entries, err)
	}
}
