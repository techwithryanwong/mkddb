package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestWarmTierReadPruneAndCache(t *testing.T) {
	dir := t.TempDir()
	cache := NewPageCache(80 << 10)
	w, err := OpenWarmTier(dir, WarmOptions{Cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	makeDoc := func(id SlotID, category string) SlotDoc {
		t.Helper()
		doc := core.Document{{Key: "category", Value: core.Value{Kind: core.KindString, Str: category}}, {Key: "payload", Value: core.Value{Kind: core.KindString, Str: strings.Repeat("a", 32<<10)}}}
		raw, err := codec.EncodeBSON(doc)
		if err != nil {
			t.Fatal(err)
		}
		return SlotDoc{Slot: id, Bytes: raw}
	}
	first := makeDoc(10, "old")
	older := makeDoc(11, "old")
	other := makeDoc(42, "current")
	replacement := makeDoc(10, "current")
	for _, docs := range [][]SlotDoc{{first, older}, {other, replacement}} {
		m, e := w.WriteBlock(docs)
		if e != nil {
			t.Fatal(e)
		}
		if m.CompressedLen*10 >= m.RawLen {
			t.Fatalf("unexpected compression %v", m)
		}
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	w, err = OpenWarmTier(dir, WarmOptions{Cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, e := w.ReadDoc(11); !ok || e != nil || !bytes.Equal(got, older.Bytes) {
		t.Fatalf("older block point read %v %v", ok, e)
	}
	if got, ok, e := w.ReadDoc(10); !ok || e != nil || !bytes.Equal(got, replacement.Bytes) {
		t.Fatalf("point read %v %v", ok, e)
	}
	if _, ok, e := w.ReadDoc(333); e != nil || ok {
		t.Fatalf("missing doc %v %v", ok, e)
	}
	target := core.Value{Kind: core.KindString, Str: "current"}
	count := 0
	stats, err := w.Scan(WarmPrune{Field: "category", Equal: &target}, 1, func(batch WarmBatch) error {
		if len(batch.Documents) != 1 || len(batch.DocIDs) != 1 {
			t.Fatal("incorrect batch size")
		}
		count++
		return nil
	})
	if err != nil || stats.BlocksRead != 1 || stats.BlocksPruned != 1 || count != 2 {
		t.Fatalf("scan stats %v count %d err %v", stats, count, err)
	}
	if metrics := cache.Metrics(); metrics.Bytes > cache.CapacityBytes || metrics.Entries != 1 || metrics.Evictions == 0 || metrics.Hits == 0 {
		t.Fatalf("warm cache budget or reuse: %+v", metrics)
	}
	if _, ok, e := w.ReadDoc(42); !ok || e != nil {
		t.Fatalf("point read failed %v", e)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "warm-00000000000000000002.blk")
	encoded, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	encoded[len(encoded)-1] ^= 0x80
	if err = os.WriteFile(path, encoded, 0600); err != nil {
		t.Fatal(err)
	}
	w, err = OpenWarmTier(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, _, err = w.ReadDoc(10); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("undetected warm payload corruption %v", err)
	}
}

func TestWarmZoneAdmissionCannotHideEarlierValues(t *testing.T) {
	w, err := OpenWarmTier(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	value := func(s string) core.Value { return core.Value{Kind: core.KindString, Str: s} }
	var doc core.Document
	for i := range 256 {
		doc = append(doc, core.Field{Key: string(rune(1000 + i)), Value: value("keep")})
	}
	freed := doc[0].Key
	doc = append(doc, core.Field{Key: "late", Value: value("earlier")})
	later := core.Document{{Key: freed, Value: core.Value{Kind: core.KindArray}}, {Key: "late", Value: value("later")}}
	a, e := codec.EncodeBSON(doc)
	if e != nil {
		t.Fatal(e)
	}
	b, e := codec.EncodeBSON(later)
	if e != nil {
		t.Fatal(e)
	}
	if _, err = w.WriteBlock([]SlotDoc{{Slot: 1, Bytes: a}, {Slot: 2, Bytes: b}}); err != nil {
		t.Fatal(err)
	}
	equal := value("earlier")
	stats, err := w.Scan(WarmPrune{Field: "late", Equal: &equal}, 10, func(WarmBatch) error { return nil })
	if err != nil || stats.BlocksRead != 1 {
		t.Fatalf("pruned earlier value %+v %v", stats, err)
	}
}
