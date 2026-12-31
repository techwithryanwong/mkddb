package codec

import (
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestDocumentGet(t *testing.T) {
	doc := core.Document{
		{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "b", Value: core.Value{Kind: core.KindString, Str: "two"}},
		{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 99}}, // duplicate key
	}
	v, ok := Get(doc, "a")
	if !ok || v.Kind != core.KindInt32 || v.Int32 != 1 {
		t.Fatalf("Get a = %+v %v, want first duplicate (1)", v, ok)
	}
	v, ok = Get(doc, "b")
	if !ok || v.Str != "two" {
		t.Fatalf("Get b = %+v %v", v, ok)
	}
	if _, ok := Get(doc, "missing"); ok {
		t.Fatal("Get missing reported found")
	}
	if _, ok := Get(core.Document{}, "a"); ok {
		t.Fatal("Get on empty reported found")
	}
}

func TestDocumentSet(t *testing.T) {
	doc := core.Document{
		{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "b", Value: core.Value{Kind: core.KindString, Str: "two"}},
	}
	Set(&doc, "a", core.Value{Kind: core.KindInt32, Int32: 7})
	if len(doc) != 2 || doc[0].Key != "a" || doc[0].Value.Int32 != 7 {
		t.Fatalf("Set replace changed layout: %+v", doc)
	}
	Set(&doc, "c", core.Value{Kind: core.KindBool, Bool: true})
	if len(doc) != 3 || doc[2].Key != "c" || !doc[2].Value.Bool {
		t.Fatalf("Set append failed: %+v", doc)
	}
	// Replace does not move position.
	Set(&doc, "b", core.Value{Kind: core.KindString, Str: "B"})
	if doc[1].Key != "b" || doc[1].Value.Str != "B" {
		t.Fatalf("Set second replace failed: %+v", doc)
	}
	// Set on nil document allocates.
	var nilDoc core.Document
	Set(&nilDoc, "x", core.Value{Kind: core.KindNull})
	if len(nilDoc) != 1 || nilDoc[0].Key != "x" {
		t.Fatalf("Set on nil failed: %+v", nilDoc)
	}
}

func TestDocumentRemove(t *testing.T) {
	doc := core.Document{
		{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "b", Value: core.Value{Kind: core.KindString, Str: "two"}},
		{Key: "c", Value: core.Value{Kind: core.KindBool, Bool: true}},
	}
	if !Remove(&doc, "b") {
		t.Fatal("Remove existing returned false")
	}
	if len(doc) != 2 || doc[0].Key != "a" || doc[1].Key != "c" {
		t.Fatalf("Remove shifted incorrectly: %+v", doc)
	}
	if Remove(&doc, "nope") {
		t.Fatal("Remove missing returned true")
	}
	if len(doc) != 2 {
		t.Fatalf("Remove missing changed length: %+v", doc)
	}
	// Remove first and last.
	if !Remove(&doc, "a") || !Remove(&doc, "c") {
		t.Fatal("Remove endpoints failed")
	}
	if len(doc) != 0 {
		t.Fatalf("Remove endpoints left %d", len(doc))
	}
	// Remove on empty.
	var empty core.Document
	if Remove(&empty, "a") {
		t.Fatal("Remove on empty returned true")
	}
}

func TestDocumentEncodedSize(t *testing.T) {
	doc := core.Document{
		{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "nested", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "x", Value: core.Value{Kind: core.KindString, Str: "hi"}},
		}}},
	}
	b, err := EncodeBSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	if got := EncodedSize(doc); got != len(b) {
		t.Fatalf("EncodedSize=%d, want %d", got, len(b))
	}
	// Empty document.
	empty := core.Document{}
	eb, err := EncodeBSON(empty)
	if err != nil {
		t.Fatal(err)
	}
	if EncodedSize(empty) != len(eb) {
		t.Fatalf("empty EncodedSize=%d, want %d", EncodedSize(empty), len(eb))
	}
	// Invalid document yields zero.
	invalid := core.Document{{Key: "s", Value: core.Value{Kind: core.KindString, Str: "\xff"}}}
	if EncodedSize(invalid) != 0 {
		t.Fatalf("invalid EncodedSize=%d, want 0", EncodedSize(invalid))
	}
	invalid2 := core.Document{{Key: "a\x00b", Value: core.Value{Kind: core.KindNull}}}
	if EncodedSize(invalid2) != 0 {
		t.Fatalf("nul-key EncodedSize=%d, want 0", EncodedSize(invalid2))
	}
}

func TestDocumentDeepClone(t *testing.T) {
	arr := []core.Value{{Kind: core.KindInt32, Int32: 1}, {Kind: core.KindString, Str: "x"}}
	doc := core.Document{
		{Key: "arr", Value: core.Value{Kind: core.KindArray, Array: arr}},
		{Key: "nested", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "v", Value: core.Value{Kind: core.KindBinary, Subtype: 2, Bytes: []byte{1, 2, 3}}},
		}}},
	}
	clone := DeepClone(doc)
	if !Equal(doc, clone) {
		t.Fatal("DeepClone not equal to original")
	}
	// Mutate clone deeply; original must be untouched.
	clone[0].Value.Array[0].Int32 = 999
	clone[1].Value.Doc[0].Value.Bytes[0] = 9
	if doc[0].Value.Array[0].Int32 != 1 {
		t.Fatal("DeepClone aliased array element")
	}
	if doc[1].Value.Doc[0].Value.Bytes[0] != 1 {
		t.Fatal("DeepClone aliased binary bytes")
	}
	// Nil document clones to nil.
	if DeepClone(nil) != nil {
		t.Fatal("DeepClone(nil) != nil")
	}
}

func TestDocumentCanonicalHash(t *testing.T) {
	doc := core.Document{
		{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "b", Value: core.Value{Kind: core.KindDouble, Double: 2.5}},
	}
	if CanonicalHash(doc) != CanonicalHash(DeepClone(doc)) {
		t.Fatal("CanonicalHash not stable across clone")
	}
	// Numeric type equality: int 1 and double 1.0 hash identically.
	d1 := core.Document{{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: 1}}}
	d2 := core.Document{{Key: "n", Value: core.Value{Kind: core.KindDouble, Double: 1.0}}}
	if CanonicalHash(d1) != CanonicalHash(d2) {
		t.Fatal("CanonicalHash differs for numerically equal values")
	}
	// Different document yields different hash (with overwhelming probability).
	d3 := core.Document{{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: 2}}}
	if CanonicalHash(doc) == CanonicalHash(d3) {
		t.Fatal("CanonicalHash collision for distinct docs")
	}
}

func TestDocumentEqual(t *testing.T) {
	doc := core.Document{
		{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "b", Value: core.Value{Kind: core.KindString, Str: "two"}},
	}
	if !Equal(doc, DeepClone(doc)) {
		t.Fatal("Equal false for clone")
	}
	if Equal(doc, core.Document{}) {
		t.Fatal("Equal true for empty vs nonempty")
	}
	// Field order matters.
	reordered := core.Document{
		{Key: "b", Value: core.Value{Kind: core.KindString, Str: "two"}},
		{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
	}
	if Equal(doc, reordered) {
		t.Fatal("Equal ignored field order")
	}
	// Numeric equality across types.
	numA := core.Document{{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: 1}}}
	numB := core.Document{{Key: "n", Value: core.Value{Kind: core.KindInt64, Int64: 1}}}
	if !Equal(numA, numB) {
		t.Fatal("Equal false for numerically equal values")
	}
	// Missing vs null distinct.
	withNull := core.Document{{Key: "x", Value: core.Value{Kind: core.KindNull}}}
	empty := core.Document{}
	if Equal(withNull, empty) {
		t.Fatal("Equal true for null field vs missing field")
	}
	// Nil documents equal.
	if !Equal(nil, nil) {
		t.Fatal("Equal false for nil docs")
	}
}
