package index

import (
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestMultiKeySelfExtract(t *testing.T) {
	spec := IndexSpec{Keys: []IndexField{{Path: "tags", Dir: Asc}}, Kind: KindMultikey}
	doc := core.Document{{Key: "tags", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
		{Kind: core.KindString, Str: "a"},
		{Kind: core.KindString, Str: "a"},
		{Kind: core.KindString, Str: "b"},
	}}}}
	keys := ExtractMultiKeys(spec, doc)
	t.Logf("keys=%v", keys)
	if len(keys) != 2 {
		t.Fatalf("expected 2 distinct, got %d", len(keys))
	}
	// nested
	spec2 := IndexSpec{Keys: []IndexField{{Path: "items.sku", Dir: Asc}}, Kind: KindMultikey}
	doc2 := core.Document{{Key: "items", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
		{Kind: core.KindDocument, Doc: core.Document{{Key: "sku", Value: core.Value{Kind: core.KindString, Str: "x"}}}},
		{Kind: core.KindDocument, Doc: core.Document{{Key: "sku", Value: core.Value{Kind: core.KindString, Str: "y"}}}},
	}}}}
	keys2 := ExtractMultiKeys(spec2, doc2)
	t.Logf("keys2=%v", keys2)
	if len(keys2) != 2 {
		t.Fatalf("expected 2, got %d", len(keys2))
	}
}

func TestWildcardSelf(t *testing.T) {
	w, _ := NewWildcardIndex(IndexSpec{}, 4, 100, nil)
	doc := core.Document{{Key: "a", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "b", Value: core.Value{Kind: core.KindInt32, Int32: 1}}}}}}
	paths := w.ExtractKeys(doc)
	t.Logf("paths=%v", paths)
	if len(paths) == 0 {
		t.Fatal("expected paths")
	}
}

func TestFunctionalSelf(t *testing.T) {
	eval := &fakeEval{}
	fi, err := NewFunctionalIndex(IndexSpec{Kind: KindFunctional}, "expr", eval)
	if err != nil {
		t.Fatal(err)
	}
	// no evaluator
	if _, err := NewFunctionalIndex(IndexSpec{Kind: KindFunctional}, "expr", nil); err == nil {
		t.Fatal("expected error without evaluator")
	}
	doc := core.Document{}
	vs, err := fi.ExtractKeys(doc)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) != 1 || vs[0].Str != "val" {
		t.Fatalf("vs=%v", vs)
	}
}

type fakeEval struct{}

func (f *fakeEval) Eval(doc core.Document, expr string) (core.Value, error) {
	return core.Value{Kind: core.KindString, Str: "val"}, nil
}

func TestVisibilitySelf(t *testing.T) {
	if !VisibleAt(5, 10) {
		t.Fatal("visible")
	}
	if VisibleAt(11, 10) {
		t.Fatal("not visible")
	}
	entries := []IndexEntry{{DocID: 1, Version: 1}, {DocID: 1, Version: 5}, {DocID: 2, Version: 3}}
	vis := VisibleEntries(entries, 4)
	t.Logf("vis=%v", vis)
	if len(vis) != 2 {
		t.Fatalf("len=%d", len(vis))
	}
	// unique reservation
	m := NewUniqueReservationManager()
	res := UniqueReservation{Collection: "c", Key: IndexKey{Bytes: []byte("k")}, DocID: 1, TxnID: 1}
	if err := m.Reserve(res); err != nil {
		t.Fatal(err)
	}
	res2 := UniqueReservation{Collection: "c", Key: IndexKey{Bytes: []byte("k")}, DocID: 2, TxnID: 2}
	if err := m.Reserve(res2); err == nil {
		t.Fatal("expected duplicate")
	}
	m.Release(res)
	if err := m.Reserve(res2); err != nil {
		t.Fatal(err)
	}
	m.Promote(res2)
}
