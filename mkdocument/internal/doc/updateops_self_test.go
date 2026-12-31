package doc

import (
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestUpdateOpsSelfBasic(t *testing.T) {
	raw := `{"$set":{"a":5},"$inc":{"b":2}}`
	spec, err := ParseUpdate(raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	if spec.IsEmpty() {
		t.Fatal("not empty")
	}
	doc := core.Document{{Key: "b", Value: core.Value{Kind: core.KindInt32, Int32: 3}}}
	modified, dirty, err := spec.Apply(&doc, UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !modified {
		t.Fatal("not modified")
	}
	t.Logf("doc=%v dirty=%d", doc, len(dirty))
	v, _ := codec.Get(doc, "a")
	if v.Kind != core.KindInt32 || v.Int32 != 5 {
		t.Fatalf("a=%v", v)
	}
	v, _ = codec.Get(doc, "b")
	if v.Int32 != 5 {
		t.Fatalf("b=%v", v)
	}
}

func TestUpdateOpsSelfPushPop(t *testing.T) {
	doc := core.Document{{Key: "arr", Value: core.Value{Kind: core.KindArray, Array: []core.Value{{Kind: core.KindInt32, Int32: 1}}}}}
	raw := `{"$push":{"arr":{"$each":[2,3],"$slice":2}}}`
	spec, _ := ParseUpdate(raw, nil)
	spec.Apply(&doc, UpdateOptions{})
	v, _ := codec.Get(doc, "arr")
	t.Logf("arr=%v", v)
	if len(v.Array) != 2 {
		t.Fatalf("len=%d", len(v.Array))
	}
}

func TestUpdateOpsSelfConflict(t *testing.T) {
	_, err := ParseUpdate(`{"$set":{"a":1},"$inc":{"a":2}}`, nil)
	if err == nil {
		t.Fatal("expected conflict")
	}
}
