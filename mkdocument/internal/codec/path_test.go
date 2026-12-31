package codec

import (
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestPathsAndEncodedDocumentSize(t *testing.T) {
	doc, err := FromJSON(`{"a.b":{"0":"literal"},"items":[{"sku":null},{"sku":"b"},{}],"scalar":1}`)
	if err != nil {
		t.Fatal(err)
	}
	parse := func(s string) Path {
		t.Helper()
		p, err := ParsePath(s)
		if err != nil {
			t.Fatal(err)
		}
		if p.Dotted() != s {
			t.Fatalf("round trip %q -> %q", s, p.Dotted())
		}
		return p
	}
	if v, ok := GetPath(doc, parse(`a\.b.0`)); !ok || v.Str != "literal" {
		t.Fatalf("numeric key %v %v", v, ok)
	}
	if v, ok := GetPath(doc, parse("items.0.sku")); !ok || v.Kind != core.KindNull {
		t.Fatal("explicit null lost")
	}
	if _, ok := GetPath(doc, parse("items.2.sku")); ok {
		t.Fatal("missing path found")
	}
	if all := GetPathAll(doc, parse("items.sku")); len(all) != 2 || all[0].Kind != core.KindNull || all[1].Str != "b" {
		t.Fatalf("fan out %v", all)
	}
	if all := GetPathAll(doc, parse("items.$**")); len(all) != 2 {
		t.Fatalf("wildcard %v", all)
	}
	clone := DeepClone(doc)
	if err = SetPath(&clone, parse("new.2.name"), core.Value{Kind: core.KindString, Str: "added"}); err != nil {
		t.Fatal(err)
	}
	if v, ok := GetPath(clone, parse("new.0")); !ok || v.Kind != core.KindNull {
		t.Fatal("array gap is not null")
	}
	if err = SetPath(&clone, parse("scalar.child"), core.Value{}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("traversal %v", err)
	}
	if !UnsetPath(&clone, parse("new.2.name")) {
		t.Fatal("unset failed")
	}
	if v, ok := GetPath(clone, parse("new.2")); !ok || v.Kind != core.KindDocument || len(v.Doc) != 0 {
		t.Fatal("unset removed parent")
	}
	if !UnsetPath(&clone, parse("new.2")) {
		t.Fatal("unset array failed")
	}
	if v, ok := GetPath(clone, parse("new.2")); !ok || v.Kind != core.KindNull {
		t.Fatal("array unset shifted indexes")
	}
	if Equal(doc, clone) || !Equal(doc, DeepClone(doc)) || CanonicalHash(doc) != CanonicalHash(DeepClone(doc)) {
		t.Fatal("document equality/hash inconsistent")
	}
	array := make([]core.Value, 1200)
	for i := range array {
		array[i] = core.Value{Kind: core.KindBinary, Subtype: 2, Bytes: []byte{1, 2, 5}}
	}
	Set(&clone, "array", core.Value{Kind: core.KindArray, Array: array})
	b, err := EncodeBSON(clone)
	if err != nil || len(b) != EncodedSize(clone) {
		t.Fatalf("BSON size %d / %d, %v", len(b), EncodedSize(clone), err)
	}
	for _, bad := range []string{"", "a..b", "a.", "$**.a", `a\q`, "a\x00b", "\xff"} {
		if _, err := ParsePath(bad); err == nil {
			t.Fatalf("accepted invalid path %q", bad)
		}
	}
}

func FuzzPathRoundTrip(f *testing.F) {
	for _, s := range []string{"a", `a\.b.items.0`, `a\\b`, "scope.$**", "a..b", "\xff"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		p, err := ParsePath(s)
		if err != nil {
			return
		}
		round, err := ParsePath(p.Dotted())
		if err != nil || round.Dotted() != p.Dotted() {
			t.Fatalf("%q -> %q %v", s, p.Dotted(), err)
		}
	})
}
