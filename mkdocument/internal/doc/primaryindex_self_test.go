package doc

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestPrimaryIndexSelfBasic(t *testing.T) {
	idx := NewBTreePrimaryIndex()
	id := core.Value{Kind: core.KindString, Str: "abc"}
	if err := idx.Insert(id, 42); err != nil {
		t.Fatal(err)
	}
	// duplicate
	if err := idx.Insert(id, 43); err == nil {
		t.Fatal("expected duplicate")
	}
	did, ok, err := idx.LookupID(id)
	if err != nil || !ok || did != 42 {
		t.Fatalf("lookup %v %v %v", did, ok, err)
	}
	// ordered scan
	_ = idx.Insert(core.Value{Kind: core.KindInt32, Int32: 1}, 7)
	var ids []core.DocID
	idx.Scan(func(v core.Value, d core.DocID) error {
		ids = append(ids, d)
		return nil
	})
	t.Logf("scan ids=%v", ids)
	if len(ids) != 2 {
		t.Fatalf("scan len=%d", len(ids))
	}
	// delete
	idx.Delete(id)
	if _, ok, _ := idx.LookupID(id); ok {
		t.Fatal("expected deleted")
	}
}

func TestPrimaryIndexSelfReopen(t *testing.T) {
	dir := t.TempDir()
	collDir := filepath.Join(dir, "coll")
	os.MkdirAll(filepath.Join(collDir, "index"), 0755)
	idx, _ := OpenPrimaryIndex(collDir)
	idx.Insert(core.Value{Kind: core.KindString, Str: "x"}, 99)
	idx.Save()
	idx2, _ := OpenPrimaryIndex(collDir)
	did, ok, _ := idx2.LookupID(core.Value{Kind: core.KindString, Str: "x"})
	if !ok || did != 99 {
		t.Fatalf("reopen %v %v", did, ok)
	}
}
