package doc

import (
	"fmt"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func ptrDoc() core.Document {
	return core.Document{
		ftF("_id", ftVInt(1)),
		ftF("a", ftVInt(10)),
		ftF("b", ftVStr("bee")),
		ftF("c", ftVInt(30)),
		ftF("arr", ftVArr(ftVInt(1), ftVInt(2), ftVInt(3), ftVInt(4), ftVInt(5))),
		ftF("nested", ftVDoc(
			ftF("x", ftVInt(1)),
			ftF("y", ftVInt(2)),
		)),
		ftF("items", ftVArr(
			ftVDoc(ftF("name", ftVStr("a")), ftF("score", ftVInt(1)), ftF("secret", ftVStr("s1"))),
			ftVDoc(ftF("name", ftVStr("b")), ftF("score", ftVInt(5)), ftF("secret", ftVStr("s2"))),
			ftVDoc(ftF("name", ftVStr("c")), ftF("score", ftVInt(6)), ftF("secret", ftVStr("s3"))),
		)),
		ftF("tags", ftVArr(ftVStr("a"), ftVStr("b"), ftVStr("c"))),
	}
}

func projKeys(doc core.Document) []string {
	out := make([]string, len(doc))
	for i, f := range doc {
		out[i] = f.Key
	}
	return out
}

func projGet(t *testing.T, doc core.Document, key string) core.Value {
	t.Helper()
	v, ok := ptGetField(doc, key)
	if !ok {
		t.Fatalf("projected doc missing field %q (keys=%v)", key, projKeys(doc))
	}
	return v
}

func ptGetField(doc core.Document, key string) (core.Value, bool) {
	for _, f := range doc {
		if f.Key == key {
			return f.Value, true
		}
	}
	return core.Value{}, false
}

func mustProject(t *testing.T, raw string, doc core.Document) core.Document {
	t.Helper()
	p, err := ParseProjection(raw)
	if err != nil {
		t.Fatalf("ParseProjection(%s): %v", raw, err)
	}
	out, err := p.Apply(doc)
	if err != nil {
		t.Fatalf("Apply(%s): %v", raw, err)
	}
	return out
}

func TestProjectionInclusionExclusionAndIDRules(t *testing.T) {
	doc := ptrDoc()

	// Empty projections return full deep copies.
	for _, raw := range []string{"", "   ", "{}"} {
		out, err := (Projection{Raw: raw}).Apply(doc)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Join(projKeys(out), ",") != strings.Join(projKeys(doc), ",") {
			t.Fatalf("empty projection %q changed field order: %v", raw, projKeys(out))
		}
		if !core.EqualBSON(core.Value{Kind: core.KindDocument, Doc: out}, core.Value{Kind: core.KindDocument, Doc: doc}) {
			t.Fatalf("empty projection %q changed doc contents", raw)
		}
	}
	// Output is a copy: mutating nested values does not touch input.
	out := mustProject(t, `{"nested.x":1}`, doc)
	nested := projGet(t, out, "nested")
	nested.Doc[0].Value = ftVInt(999)
	if orig, _ := ptGetField(doc, "nested"); orig.Doc[0].Value.Int32 != 1 {
		t.Fatal("projection output aliased input nested document")
	}

	// Inclusion.
	out = mustProject(t, `{"a":1}`, doc)
	if got := strings.Join(projKeys(out), ","); got != "_id,a" {
		t.Fatalf("include a keys=%s", got)
	}
	out = mustProject(t, `{"a":true}`, doc)
	if got := strings.Join(projKeys(out), ","); got != "_id,a" {
		t.Fatalf("include true a keys=%s", got)
	}
	out = mustProject(t, `{"_id":0,"a":1}`, doc)
	if got := strings.Join(projKeys(out), ","); got != "a" {
		t.Fatalf("include a without _id keys=%s", got)
	}
	out = mustProject(t, `{"_id":1,"a":1}`, doc)
	if got := strings.Join(projKeys(out), ","); got != "_id,a" {
		t.Fatalf("explicit _id include keys=%s", got)
	}
	// Field order follows the document, not the projection spec.
	out = mustProject(t, `{"c":1,"a":1}`, doc)
	if got := strings.Join(projKeys(out), ","); got != "_id,a,c" {
		t.Fatalf("projection order = %s want document order", got)
	}

	// Exclusion.
	out = mustProject(t, `{"a":0}`, doc)
	if got := strings.Join(projKeys(out), ","); got != "_id,b,c,arr,nested,items,tags" {
		t.Fatalf("exclude a keys=%s", got)
	}
	out = mustProject(t, `{"a":false,"_id":0}`, doc)
	if got := strings.Join(projKeys(out), ","); got != "b,c,arr,nested,items,tags" {
		t.Fatalf("exclude a and _id keys=%s", got)
	}
	out = mustProject(t, `{"_id":0}`, doc)
	if _, ok := ptGetField(out, "_id"); ok {
		t.Fatal("_id not excluded")
	}
	if len(out) != len(doc)-1 {
		t.Fatalf("exclude _id len=%d want %d", len(out), len(doc)-1)
	}
	// {_id:1} returns only _id.
	out = mustProject(t, `{"_id":1}`, doc)
	if got := strings.Join(projKeys(out), ","); got != "_id" {
		t.Fatalf("_id-only projection keys=%s", got)
	}
	// {_id:1, a:0} is allowed as an exclusion projection with explicit _id.
	out = mustProject(t, `{"_id":1,"a":0}`, doc)
	if _, ok := ptGetField(out, "_id"); !ok {
		t.Fatal("explicit _id include with exclusion dropped _id")
	}
	if _, ok := ptGetField(out, "a"); ok {
		t.Fatal("a should be excluded")
	}
	// {_id:0, a:1} allowed; {a:1,b:0} rejected.
	if _, err := ParseProjection(`{"a":1,"b":0}`); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("mixed inclusion/exclusion err=%v", err)
	}
	if _, err := ParseProjection(`{"a":true,"b":false}`); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("mixed bool projection err=%v", err)
	}
}

func TestProjectionNestedAndArrayPaths(t *testing.T) {
	doc := ptrDoc()
	// Nested inclusion only includes nested.x and keeps empty parent doc.
	out := mustProject(t, `{"nested.x":1}`, doc)
	if got := strings.Join(projKeys(out), ","); got != "_id,nested" {
		t.Fatalf("nested include keys=%s", got)
	}
	nv := projGet(t, out, "nested")
	if got := strings.Join(projKeys(nv.Doc), ","); got != "x" {
		t.Fatalf("nested include subkeys=%s", got)
	}
	// Nested field present but requested subfield missing => empty subdocument.
	out = mustProject(t, `{"nested.missing":1}`, doc)
	nv = projGet(t, out, "nested")
	if len(nv.Doc) != 0 {
		t.Fatalf("missing nested field should yield empty subdoc, got %+v", nv.Doc)
	}
	// Nested exclusion keeps sibling fields.
	out = mustProject(t, `{"nested.x":0}`, doc)
	nv = projGet(t, out, "nested")
	if got := strings.Join(projKeys(nv.Doc), ","); got != "y" {
		t.Fatalf("nested exclude subkeys=%s", got)
	}
	// Inclusion through an array of documents maps each element preserving order.
	out = mustProject(t, `{"items.name":1}`, doc)
	iv := projGet(t, out, "items")
	if iv.Kind != core.KindArray || len(iv.Array) != 3 {
		t.Fatalf("items projection = %+v", iv)
	}
	var names []string
	for i, e := range iv.Array {
		if e.Kind != core.KindDocument || len(e.Doc) != 1 || e.Doc[0].Key != "name" {
			t.Fatalf("items[%d] projected = %+v", i, e)
		}
		names = append(names, e.Doc[0].Value.Str)
	}
	if strings.Join(names, ",") != "a,b,c" {
		t.Fatalf("projected names=%v", names)
	}
	// Exclusion through an array of documents removes the field from each.
	out = mustProject(t, `{"items.secret":0}`, doc)
	iv = projGet(t, out, "items")
	for i, e := range iv.Array {
		if _, ok := ptGetField(e.Doc, "secret"); ok {
			t.Fatalf("items[%d] still has secret", i)
		}
		if _, ok := ptGetField(e.Doc, "name"); !ok {
			t.Fatalf("items[%d] lost name", i)
		}
	}
	// Missing top-level field in inclusion is omitted.
	out = mustProject(t, `{"nope.x":1}`, doc)
	if _, ok := ptGetField(out, "nope"); ok {
		t.Fatal("missing top-level field unexpectedly included")
	}
	// Scalar traversal cannot be projected; field omitted in inclusion.
	out = mustProject(t, `{"a.b":1}`, doc)
	if _, ok := ptGetField(out, "a"); ok {
		t.Fatal("scalar field with nested projection included")
	}
}

func TestProjectionSlice(t *testing.T) {
	doc := ptrDoc()
	type c struct {
		filter string
		want   []int32
	}
	cases := []c{
		{`{"arr":{"$slice":2}}`, []int32{1, 2}},
		{`{"arr":{"$slice":0}}`, []int32{}},
		{`{"arr":{"$slice":-2}}`, []int32{4, 5}},
		{`{"arr":{"$slice":10}}`, []int32{1, 2, 3, 4, 5}},
		{`{"arr":{"$slice":-10}}`, []int32{1, 2, 3, 4, 5}},
		{`{"arr":{"$slice":[1,2]}}`, []int32{2, 3}},
		{`{"arr":{"$slice":[-2,1]}}`, []int32{4}},
		{`{"arr":{"$slice":[10,2]}}`, []int32{}},
		{`{"arr":{"$slice":[-10,2]}}`, []int32{1, 2}},
		{`{"arr":{"$slice":[0,0]}}`, []int32{}},
	}
	for _, tc := range cases {
		out := mustProject(t, tc.filter, doc)
		// $slice alone is an exclusion projection: other fields are preserved.
		if _, ok := ptGetField(out, "_id"); !ok {
			t.Fatalf("%s dropped _id", tc.filter)
		}
		if _, ok := ptGetField(out, "a"); !ok {
			t.Fatalf("%s dropped other field a", tc.filter)
		}
		av := projGet(t, out, "arr")
		if av.Kind != core.KindArray || len(av.Array) != len(tc.want) {
			t.Fatalf("%s arr=%+v want %v", tc.filter, av, tc.want)
		}
		for i, w := range tc.want {
			if av.Array[i].Kind != core.KindInt32 || av.Array[i].Int32 != w {
				t.Fatalf("%s arr[%d]=%v want %d", tc.filter, i, av.Array[i], w)
			}
		}
	}
	// $slice on a non-array leaves the value unchanged.
	scalar := core.Document{ftF("a", ftVStr("not-array"))}
	out := mustProject(t, `{"a":{"$slice":2}}`, scalar)
	if v := projGet(t, out, "a"); v.Kind != core.KindString || v.Str != "not-array" {
		t.Fatalf("non-array slice changed value: %+v", v)
	}
	// Nested $slice in an inclusion projection: only included fields remain and
	// nested siblings are dropped (documented MongoDB behavior).
	invDoc := core.Document{
		ftF("_id", ftVInt(1)),
		ftF("item", ftVStr("socks")),
		ftF("qty", ftVInt(100)),
		ftF("details", ftVDoc(
			ftF("colors", ftVArr(ftVStr("blue"), ftVStr("red"))),
			ftF("sizes", ftVArr(ftVStr("S"), ftVStr("M"), ftVStr("L"))),
		)),
	}
	out = mustProject(t, `{"qty":1,"details.colors":{"$slice":1}}`, invDoc)
	if got := strings.Join(projKeys(out), ","); got != "_id,qty,details" {
		t.Fatalf("slice inclusion keys=%s", got)
	}
	dv := projGet(t, out, "details")
	if got := strings.Join(projKeys(dv.Doc), ","); got != "colors" {
		t.Fatalf("slice inclusion details keys=%s", got)
	}
	cv := projGet(t, dv.Doc, "colors")
	if cv.Kind != core.KindArray || len(cv.Array) != 1 || cv.Array[0].Str != "blue" {
		t.Fatalf("slice inclusion colors=%+v", cv)
	}
	// In an exclusion projection, nested siblings are preserved.
	out = mustProject(t, `{"_id":0,"details.colors":{"$slice":1}}`, invDoc)
	if got := strings.Join(projKeys(out), ","); got != "item,qty,details" {
		t.Fatalf("slice exclusion keys=%s", got)
	}
	dv = projGet(t, out, "details")
	if got := strings.Join(projKeys(dv.Doc), ","); got != "colors,sizes" {
		t.Fatalf("slice exclusion details keys=%s", got)
	}
	// Path collision: $slice of array plus field embedded in the array.
	if _, err := ParseProjection(`{"arr":{"$slice":1},"arr.x":0}`); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("slice path collision err=%v", err)
	}
}

func TestProjectionElemMatch(t *testing.T) {
	doc := ptrDoc()
	out := mustProject(t, `{"items":{"$elemMatch":{"score":{"$gt":4}}}}`, doc)
	if got := strings.Join(projKeys(out), ","); got != "_id,items" {
		t.Fatalf("$elemMatch keys=%s", got)
	}
	iv := projGet(t, out, "items")
	if iv.Kind != core.KindArray || len(iv.Array) != 1 {
		t.Fatalf("$elemMatch items=%+v", iv)
	}
	if v, _ := ptGetField(iv.Array[0].Doc, "name"); v.Str != "b" {
		t.Fatalf("$elemMatch picked wrong element: %+v", iv.Array[0].Doc)
	}
	// No match omits the whole field.
	out = mustProject(t, `{"a":1,"items":{"$elemMatch":{"score":{"$gt":100}}}}`, doc)
	if got := strings.Join(projKeys(out), ","); got != "_id,a" {
		t.Fatalf("$elemMatch no-match keys=%s", got)
	}
	// Scalar array elements can match with an operator document.
	out = mustProject(t, `{"tags":{"$elemMatch":{"$eq":"b"}}}`, doc)
	tv := projGet(t, out, "tags")
	if tv.Kind != core.KindArray || len(tv.Array) != 1 || tv.Array[0].Str != "b" {
		t.Fatalf("$elemMatch scalar tags=%+v", tv)
	}
	// Non-array field with $elemMatch is omitted.
	out = mustProject(t, `{"a":{"$elemMatch":{"$gt":1}}}`, doc)
	if _, ok := ptGetField(out, "a"); ok {
		t.Fatal("$elemMatch on scalar field included")
	}
	// Combined with inclusion fields.
	out = mustProject(t, `{"items":{"$elemMatch":{"name":"c"}},"b":1}`, doc)
	if got := strings.Join(projKeys(out), ","); got != "_id,b,items" {
		t.Fatalf("$elemMatch + inclusion keys=%s", got)
	}
	// Invalid $elemMatch operands.
	if _, err := ParseProjection(`{"items":{"$elemMatch":5}}`); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad elemMatch err=%v", err)
	}
	if _, err := ParseProjection(`{"items":{"$elemMatch":{}}}`); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty elemMatch err=%v", err)
	}
}

func TestProjectionValidationErrorsAndLimits(t *testing.T) {
	bad := []string{
		`not json`,
		`[]`,
		`"str"`,
		`{"a":1} trailing`,
		`{"a":"$b"}`,
		`{"a":"literal"}`,
		`{"a":2}`,
		`{"a":-1}`,
		`{"a":1.5}`,
		`{"a":{}}`,
		`{"a":[]}`,
		`{"a":{"$add":1}}`,
		`{"a":{"$slice":1,"x":0}}`,
		`{"a":{"$slice":"2"}}`,
		`{"a":{"$slice":true}}`,
		`{"a":{"$slice":[1]}}`,
		`{"a":{"$slice":[1,2,3]}}`,
		`{"a":{"$slice":["1",2]}}`,
		`{"a":{"$slice":[1,-2]}}`,
		`{"a":{"$elemMatch":5}}`,
		`{"a":{"$elemMatch":[]}}`,
		`{"a":{"$foo":1}}`,
		`{"a":1,"b":0}`,
		`{"a":1,"a":0}`,
		`{"a":1,"a.b":1}`,
		`{"a.b":1,"a":1}`,
		`{"a.b":1,"a.b.c":1}`,
		`{"$slice":1}`,
		`{"$set":1}`,
		`{"items.$":1}`,
		`{"items.$[]":1}`,
		`{"items.$[elem]":1}`,
		`{"items.$**":1}`,
		`{"a.$**":1}`,
		`{"":1}`,
		`{"a..b":1}`,
		`{"_id":2}`,
	}
	for _, raw := range bad {
		if _, err := ParseProjection(raw); err == nil {
			t.Errorf("ParseProjection(%s) succeeded, want error", raw)
		} else if !core.IsKind(err, core.KindValidation) {
			t.Errorf("ParseProjection(%s) kind=%v want validation: %v", raw, core.KindOf(err), err)
		}
	}
	// Oversize input rejected.
	huge := `{"a":"` + strings.Repeat("x", core.MaxDocumentBytes+1) + `"}`
	if _, err := ParseProjection(huge); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("oversize projection err=%v", err)
	}
	// Projection field count limit.
	var parts []string
	for i := 0; i <= core.MaxProjectionFields; i++ {
		parts = append(parts, fmt.Sprintf(`"f%d":1`, i))
	}
	if _, err := ParseProjection("{" + strings.Join(parts, ",") + "}"); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("projection field limit err=%v", err)
	}
	// Exactly at the limit works.
	parts = parts[:core.MaxProjectionFields]
	if _, err := ParseProjection("{" + strings.Join(parts, ",") + "}"); err != nil {
		t.Fatalf("projection at limit failed: %v", err)
	}
}

func FuzzParseProjection(f *testing.F) {
	for _, s := range []string{`{}`, `{"a":1}`, `{"a":0,"_id":0}`, `{"arr":{"$slice":2}}`, `{"arr":{"$slice":[-1,2]}}`, `{"items":{"$elemMatch":{"x":{"$gt":1}}}}`, `not json`} {
		f.Add(s)
	}
	doc := ptrDoc()
	f.Fuzz(func(t *testing.T, raw string) {
		p, err := ParseProjection(raw)
		if err != nil {
			return
		}
		out, err := p.Apply(doc)
		if err != nil {
			return
		}
		if out == nil {
			out = core.Document{}
		}
	})
}
