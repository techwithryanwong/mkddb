package doc

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func stNamedDoc(id int32, fields ...core.Field) core.Document {
	doc := core.Document{ftF("id", ftVInt(id))}
	return append(doc, fields...)
}

func stIDs(docs []core.Document) []int32 {
	out := make([]int32, len(docs))
	for i, d := range docs {
		v, _ := stGet(d, "id")
		out[i] = v.Int32
	}
	return out
}

func stGet(doc core.Document, key string) (core.Value, bool) {
	for _, f := range doc {
		if f.Key == key {
			return f.Value, true
		}
	}
	return core.Value{}, false
}

func stSort(t *testing.T, spec *SortSpec, docs []core.Document) []core.Document {
	t.Helper()
	out := append([]core.Document(nil), docs...)
	if err := spec.SortDocs(out); err != nil {
		t.Fatalf("SortDocs: %v", err)
	}
	return out
}

func stParseSort(t *testing.T, raw string) *SortSpec {
	t.Helper()
	s, err := ParseSort(raw)
	if err != nil {
		t.Fatalf("ParseSort(%s): %v", raw, err)
	}
	return s
}

func TestSortParseAndValidation(t *testing.T) {
	s := stParseSort(t, `{"a":1,"b":-1}`)
	if len(s.Keys) != 2 || s.Keys[0] != (SortKey{Path: "a", Dir: 1}) || s.Keys[1] != (SortKey{Path: "b", Dir: -1}) {
		t.Fatalf("parsed keys = %+v", s.Keys)
	}
	if !s.Keys[1].Descending() || s.Keys[0].Descending() {
		t.Fatal("Descending() wrong")
	}
	if s.IsEmpty() {
		t.Fatal("non-empty sort reported empty")
	}
	for _, raw := range []string{"", "   ", "{}"} {
		e := stParseSort(t, raw)
		if !e.IsEmpty() || len(e.Keys) != 0 {
			t.Fatalf("empty sort %q: keys=%v empty=%v", raw, e.Keys, e.IsEmpty())
		}
	}
	// Integral double directions are accepted.
	s = stParseSort(t, `{"a":1.0,"b":-1.0}`)
	if s.Keys[0].Dir != 1 || s.Keys[1].Dir != -1 {
		t.Fatalf("integral double directions: %+v", s.Keys)
	}
	// Lazy Raw spec and manual Keys spec.
	doc1 := stNamedDoc(1, ftF("a", ftVInt(2)))
	doc2 := stNamedDoc(2, ftF("a", ftVInt(1)))
	lazy := &SortSpec{Raw: `{"a":1}`}
	cmp, err := lazy.Compare(doc1, doc2)
	if err != nil || cmp <= 0 {
		t.Fatalf("lazy Raw Compare = %d,%v want >0", cmp, err)
	}
	manual := &SortSpec{Keys: []SortKey{{Path: "a", Dir: -1}}}
	cmp, err = manual.Compare(doc1, doc2)
	if err != nil || cmp >= 0 {
		t.Fatalf("manual Keys Compare = %d,%v want <0", cmp, err)
	}
	// Nil spec is a no-op.
	var nilSpec *SortSpec
	if nilSpec.IsEmpty() != true {
		t.Fatal("nil spec should be empty")
	}
	if err := nilSpec.SortDocs([]core.Document{doc1, doc2}); err != nil {
		t.Fatalf("nil SortDocs: %v", err)
	}
	if err := SortDocuments([]core.Document{doc1, doc2}, nil); err != nil {
		t.Fatalf("SortDocuments nil: %v", err)
	}

	bad := []string{
		`not json`,
		`[]`,
		`"x"`,
		`{"a":0}`,
		`{"a":2}`,
		`{"a":1.5}`,
		`{"a":"asc"}`,
		`{"a":"desc"}`,
		`{"a":true}`,
		`{"a":null}`,
		`{"a":{}}`,
		`{"a":1,"a":-1}`,
		`{"$natural":1}`,
		`{"$meta":"textScore"}`,
		`{"":1}`,
		`{"a..b":1}`,
		`{"a.":1}`,
		`{".a":1}`,
		`{"a.$**":1}`,
		`{"a.$":1}`,
		`{"a.$[]":1}`,
		`{"a":{"$numberLong":"2"}}`,
	}
	for _, raw := range bad {
		spec, err := ParseSort(raw)
		if err == nil {
			t.Errorf("ParseSort(%s) succeeded, want error", raw)
			continue
		}
		if !core.IsKind(err, core.KindValidation) {
			t.Errorf("ParseSort(%s) kind=%v want validation: %v", raw, core.KindOf(err), err)
		}
		if spec != nil {
			t.Errorf("ParseSort(%s) returned non-nil spec on error", raw)
		}
	}
	huge := `{"a":"` + strings.Repeat("x", core.MaxDocumentBytes+1) + `"}`
	if _, err := ParseSort(huge); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("oversize sort err=%v", err)
	}
	// Manually constructed spec validation happens lazily.
	badManual := &SortSpec{Keys: []SortKey{{Path: "a", Dir: 0}}}
	if _, err := badManual.Compare(doc1, doc2); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad manual direction err=%v", err)
	}
	badPathManual := &SortSpec{Keys: []SortKey{{Path: "a..b", Dir: 1}}}
	if _, err := badPathManual.Compare(doc1, doc2); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad manual path err=%v", err)
	}
}

func TestSortComparatorAndBSONOrder(t *testing.T) {
	// Order: missing/null < numbers < strings < objects < bools.
	mkDoc := func(id int32, val *core.Value) core.Document {
		if val == nil {
			return stNamedDoc(id)
		}
		return stNamedDoc(id, ftF("a", *val))
	}
	vNull := ftVNull()
	vNeg := ftVInt(-5)
	vDouble := ftVDouble(2.5)
	vLong := ftVLong(3)
	vTen := ftVInt(10)
	vA := ftVStr("a")
	vB := ftVStr("b")
	vDoc := ftVDoc(ftF("x", ftVInt(1)))
	vTrue := ftVBool(true)
	vFalse := ftVBool(false)
	docs := []core.Document{
		mkDoc(1, &vB),
		mkDoc(2, &vTen),
		mkDoc(3, &vNull),
		mkDoc(4, &vNeg),
		mkDoc(5, nil),
		mkDoc(6, &vA),
		mkDoc(7, &vDouble),
		mkDoc(8, &vDoc),
		mkDoc(9, &vLong),
		mkDoc(10, &vTrue),
		mkDoc(11, &vFalse),
	}
	// Missing (id 4) and explicit null (id 3) tie; stable order keeps 3 before 5.
	wantAsc := []int32{3, 5, 4, 7, 9, 2, 6, 1, 8, 11, 10}
	got := stIDs(stSort(t, stParseSort(t, `{"a":1}`), docs))
	if fmt.Sprint(got) != fmt.Sprint(wantAsc) {
		t.Fatalf("asc order = %v want %v", got, wantAsc)
	}
	// Reverse for descending; nulls sort last, and ties preserve input order
	// (both 3 then 5 because equal).
	wantDesc := []int32{10, 11, 8, 1, 6, 2, 9, 7, 4, 3, 5}
	got = stIDs(stSort(t, stParseSort(t, `{"a":-1}`), docs))
	if fmt.Sprint(got) != fmt.Sprint(wantDesc) {
		t.Fatalf("desc order = %v want %v", got, wantDesc)
	}

	// Numeric cross-type equality yields 0 and preserves input order.
	n1 := stNamedDoc(1, ftF("n", ftVInt(1)))
	n2 := stNamedDoc(2, ftF("n", ftVLong(1)))
	n3 := stNamedDoc(3, ftF("n", ftVDouble(1.0)))
	spec := stParseSort(t, `{"n":1}`)
	for _, pair := range [][2]core.Document{{n1, n2}, {n2, n3}, {n1, n3}} {
		c, err := spec.Compare(pair[0], pair[1])
		if err != nil || c != 0 {
			t.Fatalf("numeric equality compare = %d,%v", c, err)
		}
	}
	got = stIDs(stSort(t, spec, []core.Document{n3, n1, n2}))
	if fmt.Sprint(got) != "[3 1 2]" {
		t.Fatalf("stable numeric tie order = %v", got)
	}
	// Numeric ordering across kinds still orders by value.
	small := stNamedDoc(1, ftF("n", ftVInt(-2)))
	big := stNamedDoc(2, ftF("n", ftVLong(100)))
	half := stNamedDoc(3, ftF("n", ftVDouble(0.5)))
	if c, err := spec.Compare(small, half); err != nil || c >= 0 {
		t.Fatalf("cross numeric compare small vs half = %d,%v", c, err)
	}
	if c, err := spec.Compare(big, half); err != nil || c <= 0 {
		t.Fatalf("cross numeric compare big vs half = %d,%v", c, err)
	}

	// Compound sort: a ascending, b descending; missing b is null (last on
	// descending), b equal ties keep input order.
	compound := []core.Document{
		stNamedDoc(1, ftF("a", ftVInt(1)), ftF("b", ftVInt(2))),
		stNamedDoc(2, ftF("a", ftVInt(1)), ftF("b", ftVInt(5))),
		stNamedDoc(3, ftF("a", ftVInt(2)), ftF("b", ftVInt(1))),
		stNamedDoc(4, ftF("a", ftVInt(1))),
		stNamedDoc(5, ftF("a", ftVInt(1)), ftF("b", ftVInt(5))),
	}
	cs := stParseSort(t, `{"a":1,"b":-1}`)
	got = stIDs(stSort(t, cs, compound))
	want := []int32{2, 5, 1, 4, 3}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("compound order = %v want %v", got, want)
	}
	// Compare is antisymmetric and reflexive over these docs.
	for i := range compound {
		if c, err := cs.Compare(compound[i], compound[i]); err != nil || c != 0 {
			t.Fatalf("reflexive compare = %d,%v", c, err)
		}
		for j := range compound {
			c1, e1 := cs.Compare(compound[i], compound[j])
			c2, e2 := cs.Compare(compound[j], compound[i])
			if e1 != nil || e2 != nil {
				t.Fatal(e1, e2)
			}
			if c1 != -c2 {
				t.Fatalf("antisymmetry violated for %d,%d: %d vs %d", i, j, c1, c2)
			}
		}
	}
	// Less helper.
	l, err := cs.Less(compound[1], compound[0])
	if err != nil || !l {
		t.Fatalf("Less(2,1) = %v,%v want true", l, err)
	}
	l, err = cs.Less(compound[0], compound[1])
	if err != nil || l {
		t.Fatalf("Less(1,2) = %v,%v want false", l, err)
	}
}

func TestSortArraySemanticsAndParallelArrays(t *testing.T) {
	arrDocs := []core.Document{
		stNamedDoc(1, ftF("a", ftVArr(ftVInt(5), ftVInt(1), ftVInt(3)))),
		stNamedDoc(2, ftF("a", ftVArr(ftVInt(2), ftVInt(10)))),
		stNamedDoc(3, ftF("a", ftVArr())),
		stNamedDoc(4),
	}
	// Asc uses min element: [] and missing are null and sort first (stable
	// order 3 before 4), then min 1 (id1), then min 2 (id2).
	specAsc := stParseSort(t, `{"a":1}`)
	got := stIDs(stSort(t, specAsc, arrDocs))
	if fmt.Sprint(got) != "[3 4 1 2]" {
		t.Fatalf("array asc order = %v want [3 4 1 2]", got)
	}
	// Desc uses max element: 10 (id2), 5 (id1), then null ties (3,4).
	got = stIDs(stSort(t, stParseSort(t, `{"a":-1}`), arrDocs))
	if fmt.Sprint(got) != "[2 1 3 4]" {
		t.Fatalf("array desc order = %v want [2 1 3 4]", got)
	}
	// Nested arrays flatten for min/max selection.
	nested := []core.Document{
		stNamedDoc(1, ftF("a", ftVArr(ftVArr(ftVInt(4)), ftVInt(2)))),
		stNamedDoc(2, ftF("a", ftVArr(ftVArr(ftVInt(1)), ftVInt(9)))),
	}
	got = stIDs(stSort(t, specAsc, nested))
	if fmt.Sprint(got) != "[2 1]" {
		t.Fatalf("nested array asc = %v want [2 1]", got)
	}

	// Parallel arrays: two array sort keys in one document error.
	pDoc := stNamedDoc(1, ftF("a", ftVArr(ftVInt(1), ftVInt(2))), ftF("b", ftVArr(ftVInt(3), ftVInt(4))))
	pSpec := stParseSort(t, `{"a":1,"b":1}`)
	if _, err := pSpec.Compare(pDoc, pDoc); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("parallel array Compare err=%v want validation", err)
	}
	if err := pSpec.SortDocs([]core.Document{pDoc}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("parallel array SortDocs err=%v", err)
	}
	heap, err := NewTopK(pSpec, 5)
	if err != nil {
		t.Fatal(err)
	}
	if err := heap.Push(pDoc); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("parallel array TopK err=%v", err)
	}
	// One array key and one scalar key is allowed.
	oneArray := []core.Document{
		stNamedDoc(1, ftF("a", ftVArr(ftVInt(2), ftVInt(9))), ftF("b", ftVInt(5))),
		stNamedDoc(2, ftF("a", ftVArr(ftVInt(1), ftVInt(8))), ftF("b", ftVInt(4))),
	}
	got = stIDs(stSort(t, pSpec, oneArray))
	if fmt.Sprint(got) != "[2 1]" {
		t.Fatalf("one array sort = %v", got)
	}
	// Parallel error for the second document only is still surfaced.
	good := stNamedDoc(9, ftF("a", ftVInt(1)), ftF("b", ftVInt(2)))
	if _, err := pSpec.Compare(good, pDoc); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("Compare(good, parallel) err=%v", err)
	}
	// Array path fan-out also imposes min/max semantics.
	fanout := []core.Document{
		stNamedDoc(1, ftF("items", ftVArr(ftVDoc(ftF("p", ftVInt(5))), ftVDoc(ftF("p", ftVInt(2)))))),
		stNamedDoc(2, ftF("items", ftVArr(ftVDoc(ftF("p", ftVInt(1))), ftVDoc(ftF("p", ftVInt(9)))))),
	}
	got = stIDs(stSort(t, stParseSort(t, `{"items.p":1}`), fanout))
	if fmt.Sprint(got) != "[2 1]" {
		t.Fatalf("array fan-out sort = %v want [2 1]", got)
	}
}

func TestSortCollationHooks(t *testing.T) {
	docs := []core.Document{
		stNamedDoc(1, ftF("s", ftVStr("b"))),
		stNamedDoc(2, ftF("s", ftVStr("A"))),
		stNamedDoc(3, ftF("s", ftVStr("a"))),
		stNamedDoc(4, ftF("s", ftVStr("B"))),
	}
	// Default simple binary order (v1).
	got := stIDs(stSort(t, stParseSort(t, `{"s":1}`), docs))
	if fmt.Sprint(got) != "[2 4 3 1]" {
		t.Fatalf("binary collation order = %v want [2 4 3 1]", got)
	}
	// StringCompare hook (case-insensitive): stable for equal keys; input order
	// indices: b(0),A(1),a(2),B(3) -> lower groups: a(1,2), b(0,3).
	ci := &SortSpec{Keys: []SortKey{{Path: "s", Dir: 1}}, StringCompare: func(a, b string) int {
		return strings.Compare(strings.ToLower(a), strings.ToLower(b))
	}}
	got = stIDs(stSort(t, ci, docs))
	if fmt.Sprint(got) != "[2 3 1 4]" {
		t.Fatalf("case-insensitive order = %v want [2 3 1 4]", got)
	}
	// Collation.Compare hook: everything reverses (descending lexicographic).
	rev := &SortSpec{
		Keys: []SortKey{{Path: "s", Dir: 1}},
		Collation: &SortCollation{Locale: "test", Strength: 3, Compare: func(a, b string) int {
			return -strings.Compare(a, b)
		}},
	}
	got = stIDs(stSort(t, rev, docs))
	if fmt.Sprint(got) != "[1 3 4 2]" {
		t.Fatalf("collation hook order = %v want [1 3 4 2]", got)
	}
	// Collation hook also applies to array min/max selection.
	arrDocs := []core.Document{
		stNamedDoc(1, ftF("a", ftVArr(ftVStr("b"), ftVStr("a")))),
		stNamedDoc(2, ftF("a", ftVArr(ftVStr("B"), ftVStr("A")))),
	}
	ciArr := &SortSpec{Keys: []SortKey{{Path: "a", Dir: 1}}, StringCompare: ci.StringCompare}
	got = stIDs(stSort(t, ciArr, arrDocs))
	if len(got) != 2 {
		t.Fatalf("collation array sort len=%d", len(got))
	}
	// Both documents have min "a" ignoring case, so input order is preserved.
	if got[0] != 1 || got[1] != 2 {
		t.Fatalf("collation array tie order = %v", got)
	}
}

func TestSortTopKEqualsFullSortPrefix(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	docs := make([]core.Document, 123)
	for i := range docs {
		docs[i] = stNamedDoc(int32(i), ftF("k", ftVInt(int32(rng.Intn(8)))), ftF("s", ftVInt(int32(rng.Intn(5)))))
	}
	spec := stParseSort(t, `{"k":1,"s":-1}`)
	full := stSort(t, spec, docs)
	for _, k := range []int{0, 1, 2, 5, 11, 50, 122, 123, 500} {
		got, err := SortTopK(docs, spec, k)
		if err != nil {
			t.Fatalf("SortTopK(%d): %v", k, err)
		}
		wantN := k
		if wantN > len(docs) {
			wantN = len(docs)
		}
		if len(got) != wantN {
			t.Fatalf("SortTopK(%d) len=%d want %d", k, len(got), wantN)
		}
		if fmt.Sprint(stIDs(got)) != fmt.Sprint(stIDs(full[:wantN])) {
			t.Fatalf("SortTopK(%d) = %v want %v", k, stIDs(got), stIDs(full[:wantN]))
		}
		// Heap Push path matches too.
		heap, err := NewTopKHeap(spec, k)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range docs {
			if err := heap.Push(d); err != nil {
				t.Fatalf("Push: %v", err)
			}
		}
		if fmt.Sprint(stIDs(heap.Docs())) != fmt.Sprint(stIDs(full[:wantN])) {
			t.Fatalf("TopKHeap(%d) = %v want %v", k, stIDs(heap.Docs()), stIDs(full[:wantN]))
		}
		if fmt.Sprint(stIDs(heap.Result())) != fmt.Sprint(stIDs(full[:wantN])) {
			t.Fatalf("TopKHeap.Result(%d) mismatch", k)
		}
	}
	// Negative/zero limit behaves like empty result.
	if got, err := SortTopK(docs, spec, -3); err != nil || len(got) != 0 {
		t.Fatalf("SortTopK(-3) = %v,%v", got, err)
	}
	h, _ := NewTopK(spec, -1)
	if err := h.Push(docs[0]); err != nil || h.Len() != 0 || len(h.Docs()) != 0 {
		t.Fatalf("negative limit heap: err=%v len=%d", err, h.Len())
	}
	// TopK with empty spec retains the first k input documents.
	emptySpec := stParseSort(t, `{}`)
	got, err := SortTopK(docs, emptySpec, 5)
	if err != nil || fmt.Sprint(stIDs(got)) != "[0 1 2 3 4]" {
		t.Fatalf("empty spec TopK = %v,%v", stIDs(got), err)
	}
	// Pushing onto a nil heap errors rather than panicking.
	var nilHeap *TopKHeap
	if err := nilHeap.Push(docs[0]); err == nil {
		t.Fatal("nil heap Push did not error")
	}
}

func FuzzParseSort(f *testing.F) {
	for _, s := range []string{`{}`, `{"a":1}`, `{"a":-1,"b":1}`, `{"a":0}`, `not json`, `{"a..b":1}`} {
		f.Add(s)
	}
	docs := []core.Document{
		ftF_safeDoc("a", ftVInt(2)),
		ftF_safeDoc("a", ftVStr("x")),
	}
	f.Fuzz(func(t *testing.T, raw string) {
		s, err := ParseSort(raw)
		if err != nil {
			return
		}
		_ = s.IsEmpty()
		_, _ = s.Compare(docs[0], docs[1])
	})
}

func ftF_safeDoc(k string, v core.Value) core.Document {
	return core.Document{ftF(k, v)}
}
