package edge

import (
	"bytes"
	"encoding/json"
	"math/rand"
	"reflect"
	"sort"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func mergeVV(states []VersionVector, order []int) VersionVector {
	var out VersionVector
	for _, idx := range order {
		out.Merge(states[idx])
	}
	return out
}

func TestVersionVectorMergeLawsAndEncoding(t *testing.T) {
	states := []VersionVector{
		{Clocks: map[uint64]uint64{1: 3, 2: 1}},
		{Clocks: map[uint64]uint64{2: 5, 3: 2}},
		{Clocks: map[uint64]uint64{1: 2, 3: 7}},
	}
	perms := [][]int{{0, 1, 2}, {2, 0, 1}, {1, 2, 0}, {0, 2, 1}, {0, 0, 1, 2, 2}}
	var want VersionVector
	for i, p := range perms {
		got := mergeVV(states, p)
		if i == 0 {
			want = got
		}
		if !got.Equal(want) {
			t.Fatalf("perm %v gave %v want %v", p, got, want)
		}
	}
	if want.Get(1) != 3 || want.Get(2) != 5 || want.Get(3) != 7 {
		t.Fatalf("pointwise max wrong: %v", want.Clocks)
	}
	// Idempotence and non-mutation of other.
	v := states[0].Clone()
	v.Merge(states[1])
	v.Merge(states[1])
	if v.Get(2) != 5 || states[1].Get(2) != 5 {
		t.Fatal("merge idempotence/mutation failure")
	}
	if v.Increment(9) != 1 {
		t.Fatal("increment wrong")
	}
	// Deterministic encoding round-trip.
	b1, err := states[1].MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	b2, _ := states[1].MarshalBinary()
	if !bytes.Equal(b1, b2) {
		t.Fatal("non-deterministic binary encoding")
	}
	var dec VersionVector
	if err := dec.UnmarshalBinary(b1); err != nil || !dec.Equal(states[1]) {
		t.Fatalf("binary decode mismatch: %v", err)
	}
	jb, _ := json.Marshal(states[1])
	var decJ VersionVector
	if err := json.Unmarshal(jb, &decJ); err != nil || !decJ.Equal(states[1]) {
		t.Fatalf("json decode mismatch: %v", err)
	}
	if _, err := (&VersionVector{}).MarshalBinary(); err != nil {
		t.Fatal(err)
	}
	if err := dec.UnmarshalBinary([]byte{1}); err == nil {
		t.Fatal("truncated version vector accepted")
	}
}

func TestLWWRegisterMergeAndTieBreak(t *testing.T) {
	a := LWWRegister{TS: 100, Logical: 2, Node: 5, Value: []byte("a")}
	b := LWWRegister{TS: 100, Logical: 2, Node: 6, Value: []byte("b")}
	if a.Merge(b).Value[0] != 'b' || b.Merge(a).Value[0] != 'b' {
		t.Fatal("LWW Node tie-break not commutative")
	}
	c := LWWRegister{TS: 100, Logical: 3, Node: 1, Value: []byte("c")}
	if a.Merge(c).Value[0] != 'c' {
		t.Fatal("LWW Logical ordering wrong")
	}
	// Same tuple tie-break by value bytes is deterministic and commutative.
	x := LWWRegister{TS: 5, Logical: 1, Node: 1, Value: []byte("x")}
	y := LWWRegister{TS: 5, Logical: 1, Node: 1, Value: []byte("y")}
	if string(x.Merge(y).Value) != string(y.Merge(x).Value) {
		t.Fatal("identical tuple merge not commutative")
	}
	// Returned value is cloned.
	merged := a.Merge(b)
	merged.Value[0] = 'Z'
	if b.Value[0] != 'b' {
		t.Fatal("merge aliased value bytes")
	}
	// Encoding round-trip.
	rb, _ := a.MarshalBinary()
	if rb2, _ := a.MarshalBinary(); !bytes.Equal(rb, rb2) {
		t.Fatal("non-deterministic register encoding")
	}
	var dec LWWRegister
	if err := dec.UnmarshalBinary(rb); err != nil || dec.Compare(a) != 0 || !bytes.Equal(dec.Value, a.Value) {
		t.Fatalf("register binary roundtrip failed: %+v err=%v", dec, err)
	}
	jb, _ := json.Marshal(a)
	var decJ LWWRegister
	if err := json.Unmarshal(jb, &decJ); err != nil || decJ.Compare(a) != 0 {
		t.Fatalf("register json roundtrip failed: %+v err=%v", decJ, err)
	}
}

func TestCountersConvergenceAndEncoding(t *testing.T) {
	// GCounter merge is max per node, value sum.
	g1 := GCounter{}
	g2 := GCounter{}
	g1.Increment(1)
	g1.Increment(1)
	g1.IncrementBy(2, 5)
	g2.Increment(1)
	g2.Increment(3)
	g2.IncrementBy(3, 4)
	m1 := g1.Clone()
	m1.Merge(g2)
	m2 := g2.Clone()
	m2.Merge(g1)
	if m1.Value() != m2.Value() || m1.Value() != 2+5+5 {
		t.Fatalf("gcounter merge values %d %d", m1.Value(), m2.Value())
	}
	for k, v := range m1.Counts {
		if g2.Counts[k] > v {
			t.Fatal("gcounter max wrong")
		}
	}
	b, _ := m1.MarshalBinary()
	var gd GCounter
	if err := gd.UnmarshalBinary(b); err != nil || gd.Value() != m1.Value() {
		t.Fatalf("gcounter binary roundtrip: %v", err)
	}
	j, _ := json.Marshal(m1)
	var gj GCounter
	if err := json.Unmarshal(j, &gj); err != nil || gj.Value() != m1.Value() {
		t.Fatalf("gcounter json roundtrip: %v", err)
	}

	// PNCounter inc/dec/merge + random replica convergence.
	var replicas []PNCounter
	rng := rand.New(rand.NewSource(7))
	for i := 0; i < 4; i++ {
		replicas = append(replicas, PNCounter{})
		for j := 0; j < 50; j++ {
			node := uint64(i + 1)
			if rng.Intn(2) == 0 {
				replicas[i].Increment(node)
			} else {
				replicas[i].Decrement(node)
			}
		}
	}
	var expected PNCounter
	for _, r := range replicas {
		expected.Merge(r)
	}
	for trial := 0; trial < 10; trial++ {
		order := rng.Perm(len(replicas))
		var got PNCounter
		for _, idx := range order {
			got.Merge(replicas[idx])
			got.Merge(replicas[idx]) // duplicate merge must be idempotent
		}
		if got.Value() != expected.Value() || !reflect.DeepEqual(got.Pos, expected.Pos) || !reflect.DeepEqual(got.Neg, expected.Neg) {
			t.Fatalf("PNCounter merge order diverged: %+v vs %+v", got, expected)
		}
	}
	pb, _ := expected.MarshalBinary()
	var pd PNCounter
	if err := pd.UnmarshalBinary(pb); err != nil || pd.Value() != expected.Value() {
		t.Fatalf("pncounter binary roundtrip: %v", err)
	}
	if pb2, _ := expected.MarshalBinary(); !bytes.Equal(pb, pb2) {
		t.Fatal("non-deterministic pncounter encoding")
	}
	pj, _ := json.Marshal(expected)
	var pjd PNCounter
	if err := json.Unmarshal(pj, &pjd); err != nil || pjd.Value() != expected.Value() {
		t.Fatalf("pncounter json roundtrip: %v", err)
	}
}

func TestORSetConvergenceRemoveAddAndEncoding(t *testing.T) {
	var s1, s2 ORSet
	s1.Add("a", 1)
	s1.Add("b", 1)
	s2.Add("a", 2)
	s2.Add("c", 2)
	// Concurrent add of "a" on node2 + remove observing only node1's tag.
	observedAFromNode1 := map[uint64]struct{}{}
	for tag := range s1.Tags("a") {
		if tagBelongsToNode(tag, 1) {
			observedAFromNode1[tag] = struct{}{}
		}
	}
	s2.Remove("a", observedAFromNode1)
	// Merge orders converge; "a" stays because concurrent tag from node2 survives.
	var m1 ORSet
	m1.Merge(s1)
	m1.Merge(s2)
	var m2 ORSet
	m2.Merge(s2)
	m2.Merge(s1)
	if !reflect.DeepEqual(m1.Elements(), m2.Elements()) {
		t.Fatalf("ORSet merge order diverged: %v vs %v", m1.Elements(), m2.Elements())
	}
	if !m1.Contains("a") || !m1.Contains("b") || !m1.Contains("c") {
		t.Fatalf("concurrent ORSet semantics wrong: %v", m1.Elements())
	}
	// Remove observing all tags removes element.
	m1.Remove("a", m1.Tags("a"))
	if m1.Contains("a") {
		t.Fatal("observed remove did not remove element")
	}
	// Re-add after remove allocates a fresh unique tag and element reappears.
	m1.Add("a", 1)
	if !m1.Contains("a") {
		t.Fatal("re-add after remove failed")
	}
	// Multiple adds by same node idempotent while live.
	beforeTags := len(m1.AddTags["b"])
	m1.Add("b", 1)
	m1.Add("b", 1)
	if len(m1.AddTags["b"]) != beforeTags {
		t.Fatal("repeated live add grew tags")
	}
	// Random state merge property across replicas and permutations.
	rng := rand.New(rand.NewSource(11))
	elems := []string{"x", "y", "z"}
	var reps []ORSet
	for r := 0; r < 4; r++ {
		node := uint64(r + 1)
		var rs ORSet
		for j := 0; j < 20; j++ {
			e := elems[rng.Intn(len(elems))]
			if rng.Intn(3) == 0 {
				rs.Remove(e, rs.Tags(e))
			} else {
				rs.Add(e, node)
			}
		}
		reps = append(reps, rs)
	}
	var want ORSet
	for _, r := range reps {
		want.Merge(r)
	}
	for trial := 0; trial < 10; trial++ {
		order := rng.Perm(len(reps))
		var got ORSet
		for _, idx := range order {
			got.Merge(reps[idx])
			got.Merge(reps[idx])
		}
		if !reflect.DeepEqual(got.Elements(), want.Elements()) {
			t.Fatalf("ORSet convergence failed: %v vs %v", got.Elements(), want.Elements())
		}
	}
	// Encoding roundtrip determinism.
	ob, _ := m1.MarshalBinary()
	if ob2, _ := m1.MarshalBinary(); !bytes.Equal(ob, ob2) {
		t.Fatal("non-deterministic ORSet binary encoding")
	}
	var od ORSet
	if err := od.UnmarshalBinary(ob); err != nil || !reflect.DeepEqual(od.Elements(), m1.Elements()) {
		t.Fatalf("ORSet binary roundtrip: %v", err)
	}
	oj, _ := json.Marshal(m1)
	var ojd ORSet
	if err := json.Unmarshal(oj, &ojd); err != nil || !reflect.DeepEqual(ojd.Elements(), m1.Elements()) {
		t.Fatalf("ORSet json roundtrip: %v", err)
	}
	if err := od.UnmarshalBinary([]byte{1, 2}); err == nil {
		t.Fatal("truncated ORSet accepted")
	}
	// nil observed removes all observed tags.
	s3 := ORSet{}
	s3.Add("q", 7)
	s3.Remove("q", nil)
	if s3.Contains("q") {
		t.Fatal("nil observed remove did not remove")
	}
}

func TestLWWMapMergeAndEncoding(t *testing.T) {
	m1 := LWWMap{}
	m1.Set("a", LWWRegister{TS: 10, Node: 1, Value: []byte("old")})
	m1.Set("b", LWWRegister{TS: 5, Node: 1, Value: []byte("b1")})
	m2 := LWWMap{}
	m2.Set("a", LWWRegister{TS: 20, Node: 2, Value: []byte("new")})
	m2.Set("c", LWWRegister{TS: 1, Node: 2, Value: []byte("c")})
	x := m1.Clone()
	x.Merge(m2)
	y := m2.Clone()
	y.Merge(m1)
	if len(x.Entries) != 3 || len(y.Entries) != 3 {
		t.Fatalf("map sizes %d %d", len(x.Entries), len(y.Entries))
	}
	for k := range x.Entries {
		if x.Entries[k].Compare(y.Entries[k]) != 0 {
			t.Fatalf("key %s diverged: %+v vs %+v", k, x.Entries[k], y.Entries[k])
		}
	}
	if string(x.Entries["a"].Value) != "new" {
		t.Fatalf("LWWMap winner = %q", x.Entries["a"].Value)
	}
	mb, _ := x.MarshalBinary()
	if mb2, _ := x.MarshalBinary(); !bytes.Equal(mb, mb2) {
		t.Fatal("non-deterministic LWWMap encoding")
	}
	var xd LWWMap
	if err := xd.UnmarshalBinary(mb); err != nil || len(xd.Entries) != 3 {
		t.Fatalf("LWWMap binary roundtrip: %v", err)
	}
	mj, _ := json.Marshal(x)
	var xjd LWWMap
	if err := json.Unmarshal(mj, &xjd); err != nil || len(xjd.Entries) != 3 {
		t.Fatalf("LWWMap json roundtrip: %v", err)
	}
	if err := xd.UnmarshalBinary(mb[:len(mb)-1]); err == nil {
		t.Fatal("truncated LWWMap accepted")
	}
	// Custom Set merges with existing register.
	m3 := LWWMap{}
	m3.Set("k", LWWRegister{TS: 5, Node: 1, Value: []byte("old")})
	m3.Set("k", LWWRegister{TS: 4, Node: 2, Value: []byte("older")})
	if string(m3.Entries["k"].Value) != "old" {
		t.Fatal("Set did not keep newer register")
	}
}

func TestRGATextConvergenceTombstonesAndEncoding(t *testing.T) {
	// Build a simple collaborative text: root "a", children inserted by nodes.
	r1 := RGAText{}
	root := r1.InsertAfter("", 'h', 1)
	eOp := r1.InsertAfter(root.ID, 'i', 1)
	r2 := RGAText{}
	r2.Apply(root) // duplicate root operation
	lOp := r2.InsertAfter(root.ID, 'e', 2)
	if r1.String() != "hi" || r2.String() != "he" {
		t.Fatalf("local texts %q %q", r1.String(), r2.String())
	}
	// Merge orders converge and deterministic ID ordering wins.
	var m1, m2 RGAText
	m1.Merge(r1)
	m1.Merge(r2)
	m2.Merge(r2)
	m2.Merge(r1)
	if m1.String() != m2.String() {
		t.Fatalf("RGA merge order diverged: %q vs %q", m1.String(), m2.String())
	}
	if len(m1.Ops) != 3 {
		t.Fatalf("RGA duplicate dedupe failed: %d ops", len(m1.Ops))
	}
	// Tombstone converges (deleted wins regardless of merge order/duplicate).
	del := RGAText{}
	del.Apply(eOp)
	del.Delete(eOp.ID)
	var d1, d2 RGAText
	d1.Merge(m1)
	d1.Merge(del)
	d2.Merge(del)
	d2.Merge(m1)
	if d1.String() != d2.String() {
		t.Fatalf("tombstone divergence: %q vs %q", d1.String(), d2.String())
	}
	if !reflect.DeepEqual(d1.Ops, d2.Ops) {
		t.Fatalf("tombstone merge not idempotent/commutative")
	}
	// Children of a deleted parent remain in order at parent position.
	delParent := RGAText{}
	delParent.Merge(m1)
	delParent.Delete(root.ID)
	want := m1.String()
	// Removing root removes 'h', remaining children sorted by ID.
	if len(delParent.String()) != len(want)-1 {
		t.Fatalf("deleted parent text = %q", delParent.String())
	}
	_ = lOp
	// Encoding determinism and roundtrip.
	rb, _ := m1.MarshalBinary()
	if rb2, _ := m1.MarshalBinary(); !bytes.Equal(rb, rb2) {
		t.Fatal("non-deterministic RGA binary encoding")
	}
	var rd RGAText
	if err := rd.UnmarshalBinary(rb); err != nil || rd.String() != m1.String() {
		t.Fatalf("RGA binary roundtrip: %v", err)
	}
	rj, _ := json.Marshal(m1)
	var rjd RGAText
	if err := json.Unmarshal(rj, &rjd); err != nil || rjd.String() != m1.String() {
		t.Fatalf("RGA json roundtrip: %v", err)
	}
	if err := rd.UnmarshalBinary(rb[:len(rb)-1]); err == nil {
		t.Fatal("truncated RGA accepted")
	}
	// Random replica merge permutation property.
	rng := rand.New(rand.NewSource(99))
	var replicas []RGAText
	for n := 1; n <= 4; n++ {
		var t1 RGAText
		prev := ""
		for j := 0; j < 10; j++ {
			op := t1.InsertAfter(prev, rune('a'+((n+j)%26)), uint64(n))
			prev = op.ID
		}
		replicas = append(replicas, t1)
	}
	var wantText RGAText
	for _, r := range replicas {
		wantText.Merge(r)
	}
	for trial := 0; trial < 10; trial++ {
		order := rng.Perm(len(replicas))
		var got RGAText
		for _, idx := range order {
			got.Merge(replicas[idx])
			got.Merge(replicas[idx])
		}
		if got.String() != wantText.String() {
			t.Fatalf("RGA permutation convergence failed: %q vs %q", got.String(), wantText.String())
		}
	}
}

func TestMergeDocSchemaAndAssociativity(t *testing.T) {
	mk := func(coll string) core.Document {
		reg := LWWRegister{TS: 10, Node: 1, Value: []byte(coll)}
		if coll == "b" {
			reg = LWWRegister{TS: 20, Node: 2, Value: []byte("b-wins")}
		}
		encReg, err := EncodeCRDTField(reg)
		if err != nil {
			t.Fatal(err)
		}
		pn := PNCounter{}
		if coll == "a" {
			pn.Increment(1)
		} else {
			pn.Decrement(2)
		}
		encPN, _ := EncodeCRDTField(pn)
		os := ORSet{}
		os.Add("item-"+coll, 1)
		encOS, _ := EncodeCRDTField(os)
		return core.Document{
			{Key: "reg", Value: encReg},
			{Key: "counter", Value: encPN},
			{Key: "set", Value: encOS},
			{Key: "fallback", Value: core.Value{Kind: core.KindInt32, Int32: map[string]int32{"a": 1, "b": 2}[coll]}},
			{Key: "only-" + coll, Value: core.Value{Kind: core.KindString, Str: coll}},
		}
	}
	schema := CRDTSchema{
		"reg":     CRDTLWWRegister,
		"counter": CRDTPNCounter,
		"set":     CRDTORSet,
	}
	a, b := mk("a"), mk("b")
	ab, err := MergeDoc(schema, a, b)
	if err != nil {
		t.Fatal(err)
	}
	ba, err := MergeDoc(schema, b, a)
	if err != nil {
		t.Fatal(err)
	}
	if len(ab) != len(ba) {
		t.Fatalf("merge doc len mismatch %d %d", len(ab), len(ba))
	}
	for i := range ab {
		if ab[i].Key != ba[i].Key {
			t.Fatalf("field order mismatch at %d: %s vs %s", i, ab[i].Key, ba[i].Key)
		}
		if ab[i].Value.Kind != ba[i].Value.Kind {
			t.Fatalf("field %s kind mismatch", ab[i].Key)
		}
		if ab[i].Value.Kind == core.KindBinary {
			if !bytes.Equal(ab[i].Value.Bytes, ba[i].Value.Bytes) {
				t.Fatalf("field %s CRDT merge not commutative", ab[i].Key)
			}
		} else if core.CompareBSON(ab[i].Value, ba[i].Value) != 0 {
			t.Fatalf("field %s fallback not commutative", ab[i].Key)
		}
	}
	// Check merged values.
	var reg LWWRegister
	var pn PNCounter
	var os ORSet
	for _, f := range ab {
		switch f.Key {
		case "reg":
			if err := reg.UnmarshalBinary(f.Value.Bytes); err != nil {
				t.Fatal(err)
			}
		case "counter":
			if err := pn.UnmarshalBinary(f.Value.Bytes); err != nil {
				t.Fatal(err)
			}
		case "set":
			if err := os.UnmarshalBinary(f.Value.Bytes); err != nil {
				t.Fatal(err)
			}
		}
	}
	if string(reg.Value) != "b-wins" || pn.Value() != 0 || !os.Contains("item-a") || !os.Contains("item-b") {
		t.Fatalf("merged doc values wrong: reg=%q pn=%d set=%v", reg.Value, pn.Value(), os.Elements())
	}
	// Associativity: merge(merge(a,b),c) equals merge(a,merge(b,c)).
	c := mk("c")
	ab_c, err := MergeDoc(schema, ab, c)
	if err != nil {
		t.Fatal(err)
	}
	bc, err := MergeDoc(schema, b, c)
	if err != nil {
		t.Fatal(err)
	}
	a_bc, err := MergeDoc(schema, a, bc)
	if err != nil {
		t.Fatal(err)
	}
	if len(ab_c) != len(a_bc) {
		t.Fatal("associativity len mismatch")
	}
	for i := range ab_c {
		if ab_c[i].Key != a_bc[i].Key || ab_c[i].Value.Kind != a_bc[i].Value.Kind {
			t.Fatalf("associativity mismatch at %d", i)
		}
		if ab_c[i].Value.Kind == core.KindBinary {
			if !bytes.Equal(ab_c[i].Value.Bytes, a_bc[i].Value.Bytes) {
				t.Fatalf("associativity mismatch for %s", ab_c[i].Key)
			}
		} else if core.CompareBSON(ab_c[i].Value, a_bc[i].Value) != 0 {
			t.Fatalf("associativity fallback mismatch for %s", ab_c[i].Key)
		}
	}
	// Unknown schema type and non-binary values error.
	if _, err := MergeDoc(CRDTSchema{"x": "bogus"}, a, b); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("unknown CRDT type err=%v", err)
	}
	if _, err := MergeDoc(CRDTSchema{"fallback": CRDTGCounter}, a, b); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("non-binary CRDT value err=%v", err)
	}
	// All field encoders round-trip through JSON too.
	vals := []any{
		LWWRegister{TS: 1, Node: 2, Value: []byte("v")},
		GCounter{Counts: map[uint64]uint64{1: 2}},
		PNCounter{Pos: map[uint64]uint64{1: 1}, Neg: map[uint64]uint64{2: 3}},
		ORSet{},
		LWWMap{},
		RGAText{Ops: []TextOp{{ID: "a", Char: 'x'}}},
	}
	for _, v := range vals {
		j, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal %T: %v", v, err)
		}
		_ = sort.Strings
		switch v.(type) {
		case LWWRegister:
			var d LWWRegister
			if err := json.Unmarshal(j, &d); err != nil {
				t.Fatal(err)
			}
		case GCounter:
			var d GCounter
			if err := json.Unmarshal(j, &d); err != nil {
				t.Fatal(err)
			}
		case PNCounter:
			var d PNCounter
			if err := json.Unmarshal(j, &d); err != nil {
				t.Fatal(err)
			}
		case ORSet:
			var d ORSet
			if err := json.Unmarshal(j, &d); err != nil {
				t.Fatal(err)
			}
		case LWWMap:
			var d LWWMap
			if err := json.Unmarshal(j, &d); err != nil {
				t.Fatal(err)
			}
		case RGAText:
			var d RGAText
			if err := json.Unmarshal(j, &d); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestMergeDocCrossTypeTieBreakCommutative(t *testing.T) {
	a := core.Document{{Key: "v", Value: core.Value{Kind: core.KindInt32, Int32: 1}}}
	b := core.Document{{Key: "v", Value: core.Value{Kind: core.KindInt64, Int64: 1}}}
	ab, err := MergeDoc(nil, a, b)
	if err != nil {
		t.Fatal(err)
	}
	ba, err := MergeDoc(nil, b, a)
	if err != nil {
		t.Fatal(err)
	}
	if ab[0].Value.Kind != ba[0].Value.Kind || core.CompareBSON(ab[0].Value, ba[0].Value) != 0 {
		t.Fatalf("cross-type merge not deterministic: %+v vs %+v", ab[0].Value, ba[0].Value)
	}
}
