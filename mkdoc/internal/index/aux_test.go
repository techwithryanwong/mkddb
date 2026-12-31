package index

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"sort"
	"sync"
	"testing"
)

func TestXXHash64VectorsAndDeterminism(t *testing.T) {
	vectors := []struct {
		in   string
		want uint64
	}{
		{"", 0xEF46DB3751D8E999},
		{"a", 0xD24EC4F1A98C6E5B},
		{"abc", 0x44BC2CF5AD770999},
	}
	for _, v := range vectors {
		if got := XXHash64([]byte(v.in), 0); got != v.want {
			t.Errorf("XXHash64(%q, 0) = 0x%016x want 0x%016x", v.in, got, v.want)
		}
	}
	// Deterministic and sensitive to seed/content/length.
	for _, n := range []int{0, 1, 3, 7, 8, 31, 32, 33, 63, 64, 100, 1000} {
		buf := make([]byte, n)
		for i := range buf {
			buf[i] = byte(i * 37)
		}
		h1 := XXHash64(buf, 0)
		h2 := XXHash64(buf, 0)
		if h1 != h2 {
			t.Fatalf("XXHash64 non-deterministic for len %d", n)
		}
		if hs := XXHash64(buf, 12345); hs == h1 {
			t.Fatalf("XXHash64 seed had no effect for len %d", n)
		}
	}
	if XXHash64([]byte("abc"), 0) == XXHash64([]byte("abd"), 0) {
		t.Fatal("XXHash64 collision on abc/abd")
	}
	if XXHash64([]byte("abc"), 7) != XXHash64([]byte("abc"), 7) {
		t.Fatal("XXHash64 seed non-deterministic")
	}
}

func TestBloomFilterSizingAccuracyAndClamping(t *testing.T) {
	bf := NewBloomFilter(1000, 0.01)
	if bf == nil || len(bf.Bits) == 0 {
		t.Fatal("NewBloomFilter returned empty filter")
	}
	// m = -n ln(p)/(ln2^2) ~= 9585 bits; rounded up to words.
	if bf.NumBits() < 9500 || bf.NumBits() > 9800 {
		t.Fatalf("NumBits() = %d want ~9585", bf.NumBits())
	}
	if bf.K < 6 || bf.K > 8 {
		t.Fatalf("K = %d want ~7", bf.K)
	}
	if bf.MightContain([]byte("missing")) {
		t.Fatal("empty bloom filter reported a key present")
	}
	var keys [][]byte
	for i := 0; i < 1000; i++ {
		keys = append(keys, []byte(fmt.Sprintf("present-key-%d", i)))
	}
	for _, k := range keys {
		bf.Insert(k)
	}
	for _, k := range keys {
		if !bf.MightContain(k) {
			t.Fatalf("false negative for inserted key %q", k)
		}
	}
	// False-positive rate on 10k absent keys near the requested 1% bound.
	fp := 0
	const trials = 10000
	for i := 0; i < trials; i++ {
		if bf.MightContain([]byte(fmt.Sprintf("absent-key-%d", i))) {
			fp++
		}
	}
	if rate := float64(fp) / trials; rate > 0.03 {
		t.Fatalf("false positive rate %.4f too high for fpRate=0.01 (fp=%d/%d)", rate, fp, trials)
	}
	// Invalid sizing inputs are clamped rather than panicking.
	for _, tc := range []struct {
		n int
		p float64
	}{
		{0, 0.01}, {-5, 0.01}, {10, 0}, {10, -1}, {10, 1}, {10, 2}, {10, math.NaN()},
		{1, 0.5}, {1_000_000, 0.01}, // capped at maxBloomWords
	} {
		f := NewBloomFilter(tc.n, tc.p)
		if f == nil || len(f.Bits) == 0 || len(f.Bits) > maxBloomWords {
			t.Fatalf("NewBloomFilter(%d,%v) invalid: %+v", tc.n, tc.p, f)
		}
		if f.K < 1 || f.K > 32 {
			t.Fatalf("NewBloomFilter(%d,%v) K=%d out of range", tc.n, tc.p, f.K)
		}
	}
	// Zero-value filter is safely inert.
	var zero BloomFilter
	zero.Insert([]byte("x"))
	if zero.MightContain([]byte("x")) {
		t.Fatal("zero-value bloom filter reported a hit")
	}
	if zero.NumBits() != 0 || zero.NumHashes() != 0 {
		t.Fatalf("zero-value filter metrics: %d %d", zero.NumBits(), zero.NumHashes())
	}
}

func TestBloomFilterSerializationAndFuzz(t *testing.T) {
	bf := NewBloomFilter(200, 0.02)
	for i := 0; i < 200; i++ {
		bf.Insert([]byte(fmt.Sprintf("item-%d", i)))
	}
	raw, err := bf.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) < bloomHeaderSize || string(raw[:4]) != "MKBL" {
		t.Fatalf("serialization header malformed: %q", raw[:min(len(raw), 8)])
	}
	raw2, err := EncodeBloomFilter(bf)
	if err != nil || !bytes.Equal(raw, raw2) {
		t.Fatalf("EncodeBloomFilter alias mismatch: %v", err)
	}
	dec, err := DecodeBloomFilter(raw)
	if err != nil {
		t.Fatal(err)
	}
	if dec.K != bf.K || !reflect.DeepEqual(dec.Bits, bf.Bits) {
		t.Fatalf("decoded bloom filter differs from original")
	}
	for i := 0; i < 200; i++ {
		k := []byte(fmt.Sprintf("item-%d", i))
		if !dec.MightContain(k) {
			t.Fatalf("decoded filter lost key %q", k)
		}
	}
	// Clone independence.
	cl := bf.Clone()
	cl.Insert([]byte("clone-only"))
	if bf.MightContain([]byte("clone-only")) {
		t.Fatal("Clone shared bit array")
	}
	if !cl.MightContain([]byte("clone-only")) {
		t.Fatal("Clone did not accept inserted key")
	}
	// Malformed serializations.
	bad := [][]byte{
		nil,
		raw[:bloomHeaderSize-1],
		append([]byte("XXXX"), raw[4:]...),
		func() []byte { b := append([]byte(nil), raw...); b[9] = 1; return b }(),
		func() []byte { b := append([]byte(nil), raw...); b[5] = 1; return b }(),
		func() []byte { b := append([]byte(nil), raw...); b[8] = 200; return b }(),
		func() []byte {
			b := append([]byte(nil), raw...)
			b[12], b[13], b[14], b[15] = 0xff, 0xff, 0xff, 0x7f
			return b
		}(),
		raw[:len(raw)-1],
		append(append([]byte(nil), raw...), 0),
	}
	for i, data := range bad {
		if _, err := DecodeBloomFilter(data); err == nil {
			t.Errorf("malformed bloom serialization %d accepted", i)
		}
	}
	var nilB *BloomFilter
	if _, err := nilB.MarshalBinary(); err == nil {
		t.Fatal("nil bloom filter marshal did not error")
	}
	if err := nilB.UnmarshalBinary(raw); err == nil {
		t.Fatal("nil receiver unmarshal did not error")
	}
}

func FuzzDecodeBloomFilter(f *testing.F) {
	bf := NewBloomFilter(8, 0.05)
	bf.Insert([]byte("seed"))
	b, _ := bf.MarshalBinary()
	f.Add(b)
	f.Add([]byte{})
	f.Add([]byte("MKBL"))
	f.Fuzz(func(t *testing.T, data []byte) {
		dec, err := DecodeBloomFilter(data)
		if err != nil {
			return
		}
		_ = dec.MightContain([]byte("x"))
		_, _ = dec.MarshalBinary()
	})
}

func TestZoneMapBoundsPruningMergeAndSerialization(t *testing.T) {
	var nilZone *ZoneMap
	if !nilZone.IsEmpty() || !nilZone.CanPrune(nil, nil) {
		t.Fatal("nil zone map should be empty and prunable")
	}
	z := NewZoneMap()
	if !z.IsEmpty() || z.Contains(nil) || z.OverlapsRange(nil, nil) || !z.CanPrune([]byte("a"), []byte("z")) {
		t.Fatal("empty zone map semantics wrong")
	}
	if _, _, ok := z.Bounds(); ok {
		t.Fatal("empty zone map reported bounds")
	}
	values := [][]byte{[]byte("m"), []byte("a"), []byte("z"), []byte("g"), []byte("a")}
	for _, v := range values {
		z.Update(v)
	}
	if string(z.Min) != "a" || string(z.Max) != "z" {
		t.Fatalf("zone bounds = [%q,%q] want [a,z]", z.Min, z.Max)
	}
	// Updating does not alias the caller's slice.
	src := []byte("x")
	z.Update(src)
	src[0] = 'y'
	if string(z.Min) != "a" || string(z.Max) != "z" {
		t.Fatalf("zone map aliased input slice: [%q,%q]", z.Min, z.Max)
	}
	// Bounds returns copies.
	mn, mx, ok := z.Bounds()
	if !ok || string(mn) != "a" || string(mx) != "z" {
		t.Fatalf("Bounds = %q,%q,%v", mn, mx, ok)
	}
	mn[0] = 'q'
	mx[0] = 'q'
	if string(z.Min) != "a" || string(z.Max) != "z" {
		t.Fatal("Bounds returned aliased slices")
	}
	if !z.Contains([]byte("a")) || !z.Contains([]byte("z")) || !z.Contains([]byte("m")) || !z.InRange([]byte("g")) {
		t.Fatal("Contains false for in-bound values")
	}
	if z.Contains([]byte("A")) || z.Contains([]byte("zz")) {
		t.Fatal("Contains true for out-of-bound values")
	}
	// Range overlap/pruning (inclusive bounds, nil = unbounded).
	overlapCases := []struct {
		lo, hi []byte
		want   bool // overlaps?
	}{
		{nil, nil, true},
		{[]byte("a"), []byte("a"), true},
		{[]byte("z"), []byte("z"), true},
		{[]byte("b"), []byte("y"), true},
		{[]byte("aa"), []byte("ab"), true},
		{[]byte("zz"), nil, false},
		{nil, []byte("`"), false},
		{[]byte("A"), []byte("`"), false},
		{[]byte("y"), []byte("zz"), true},
	}
	for i, c := range overlapCases {
		if got := z.OverlapsRange(c.lo, c.hi); got != c.want {
			t.Errorf("overlap case %d [%q,%q] = %v want %v", i, c.lo, c.hi, got, c.want)
		}
		if got := z.CanPrune(c.lo, c.hi); got == c.want {
			t.Errorf("CanPrune case %d = %v (want %v)", i, got, !c.want)
		}
		if got := z.Prunes(c.lo, c.hi); got == c.want {
			t.Errorf("Prunes case %d = %v (want %v)", i, got, !c.want)
		}
	}
	// Merge expands bounds; merging empty is a no-op.
	z.Merge(nil)
	z.Merge(NewZoneMap())
	if string(z.Min) != "a" || string(z.Max) != "z" {
		t.Fatal("Merge with empty changed bounds")
	}
	z.Merge(&ZoneMap{Min: []byte("0"), Max: []byte("~")})
	if string(z.Min) != "0" || string(z.Max) != "~" {
		t.Fatalf("Merge bounds = [%q,%q] want [0,~]", z.Min, z.Max)
	}
	empty := NewZoneMap()
	empty.Merge(&ZoneMap{Min: []byte("a"), Max: []byte("b")})
	if empty.IsEmpty() || string(empty.Min) != "a" || string(empty.Max) != "b" {
		t.Fatal("Merge into empty failed")
	}
	// Clone independence.
	cl := z.Clone()
	z.Update([]byte("A"))
	if string(cl.Min) != "0" {
		t.Fatal("Clone aliased zone map")
	}
	// NewZoneMapFrom / SortedValues helpers.
	from := NewZoneMapFrom(values)
	if string(from.Min) != "a" || string(from.Max) != "z" {
		t.Fatalf("NewZoneMapFrom = [%q,%q]", from.Min, from.Max)
	}
	sorted := SortedValues(values)
	if !sort.SliceIsSorted(sorted, func(i, j int) bool { return string(sorted[i]) < string(sorted[j]) }) {
		t.Fatal("SortedValues not sorted")
	}

	// Serialization round-trip including empty and empty-byte bounds.
	for _, orig := range []*ZoneMap{NewZoneMap(), z, {Min: []byte{}, Max: []byte("x")}, {Min: []byte{0}, Max: []byte{0xff, 0xff}}} {
		raw, err := orig.MarshalBinary()
		if err != nil {
			t.Fatalf("MarshalBinary: %v", err)
		}
		if raw2, err := EncodeZoneMap(orig); err != nil || !bytes.Equal(raw, raw2) {
			t.Fatalf("EncodeZoneMap mismatch: %v", err)
		}
		dec, err := DecodeZoneMap(raw)
		if err != nil {
			t.Fatalf("DecodeZoneMap: %v", err)
		}
		if !reflect.DeepEqual(dec, orig) {
			t.Fatalf("zone map round trip = %#v want %#v", dec, orig)
		}
	}
	// Malformed serializations.
	valid, _ := z.MarshalBinary()
	bad := [][]byte{
		nil,
		valid[:zoneHeaderSize-1],
		append([]byte("XXXXXXXX"), valid[8:]...),
		func() []byte { b := append([]byte(nil), valid...); b[8] = 2; return b }(),
		func() []byte { b := append([]byte(nil), valid...); b[9] = 1; return b }(),
		valid[:len(valid)-1],
		append(append([]byte(nil), valid...), 1),
		// min > max
		func() []byte {
			b := make([]byte, zoneHeaderSize)
			copy(b, zoneMagic)
			b[8] = 1
			b[12] = 1
			b[16] = 1
			return append(b, 'z', 'a')
		}(),
	}
	for i, data := range bad {
		if _, err := DecodeZoneMap(data); err == nil {
			t.Errorf("malformed zone serialization %d accepted", i)
		}
	}
	if _, err := z.MarshalBinary(); err != nil {
		t.Fatal(err)
	}
	invalid := &ZoneMap{Min: []byte("z"), Max: []byte("a")}
	if _, err := invalid.MarshalBinary(); err == nil {
		t.Fatal("zone map min>max marshaled without error")
	}
}

func TestBitmapSetAlgebraAgainstMapOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	a := NewBitmapSet()
	b := NewBitmapSet()
	oracleA := map[uint64]bool{}
	oracleB := map[uint64]bool{}
	ids := []uint64{0, 1, 63, 64, 65, 127, 128, 1000, 999999}
	for i := 0; i < 500; i++ {
		id := ids[rng.Intn(len(ids))] + uint64(rng.Intn(3))
		switch rng.Intn(4) {
		case 0, 1:
			added := a.Add(id)
			_, existed := oracleA[id]
			if added == existed {
				t.Fatalf("Add return mismatch id=%d", id)
			}
			oracleA[id] = true
		case 2:
			removed := a.Remove(id)
			if removed != oracleA[id] {
				t.Fatalf("Remove return mismatch id=%d", id)
			}
			delete(oracleA, id)
		default:
			if got := a.Contains(id); got != oracleA[id] {
				t.Fatalf("Contains mismatch id=%d", id)
			}
			if b.Add(id) {
				oracleB[id] = true
			}
		}
	}
	if a.Cardinality() != len(oracleA) || a.Len() != len(oracleA) {
		t.Fatalf("cardinality=%d want %d", a.Cardinality(), len(oracleA))
	}
	// DocIDs sorted and equal oracle.
	idsA := a.DocIDs()
	if len(idsA) != len(oracleA) {
		t.Fatalf("DocIDs len=%d want %d", len(idsA), len(oracleA))
	}
	for i, id := range idsA {
		if !oracleA[id] {
			t.Fatalf("DocIDs contains unexpected %d", id)
		}
		if i > 0 && idsA[i] <= idsA[i-1] {
			t.Fatalf("DocIDs not strictly sorted: %v", idsA)
		}
	}
	// And/Or/AndNot vs maps.
	and := a.And(b)
	or := a.Or(b)
	an := a.AndNot(b)
	wantAnd := map[uint64]bool{}
	wantOr := map[uint64]bool{}
	wantAn := map[uint64]bool{}
	for id := range oracleA {
		if oracleB[id] {
			wantAnd[id] = true
		}
		wantOr[id] = true
		if !oracleB[id] {
			wantAn[id] = true
		}
	}
	for id := range oracleB {
		wantOr[id] = true
	}
	checkSet := func(name string, set *BitmapSet, want map[uint64]bool) {
		if set.Cardinality() != len(want) {
			t.Fatalf("%s cardinality=%d want %d", name, set.Cardinality(), len(want))
		}
		for id := range want {
			if !set.Contains(id) {
				t.Fatalf("%s missing %d", name, id)
			}
		}
		for _, id := range set.DocIDs() {
			if !want[id] {
				t.Fatalf("%s has extra %d", name, id)
			}
		}
	}
	checkSet("And", and, wantAnd)
	checkSet("Or", or, wantOr)
	checkSet("AndNot", an, wantAn)
	// Nil operands behave as empty sets.
	checkSet("nil.And", (*BitmapSet)(nil).And(a), map[uint64]bool{})
	checkSet("a.And(nil)", a.And(nil), map[uint64]bool{})
	checkSet("a.Or(nil)", a.Or(nil), oracleA)
	checkSet("a.AndNot(nil)", a.AndNot(nil), oracleA)
	if !(&BitmapSet{}).IsEmpty() {
		t.Fatal("empty BitmapSet not empty")
	}
	zs := &BitmapSet{}
	if !zs.Add(1) || !zs.Contains(1) || !zs.Remove(1) || zs.Contains(1) {
		t.Fatal("zero-value BitmapSet add/remove failed")
	}
	// Clone independence.
	cl := a.Clone()
	cl.Add(424242)
	if a.Contains(424242) {
		t.Fatal("Clone aliased set")
	}
	// Compact removes zeroed words.
	stale := &BitmapSet{words: map[uint64]uint64{1: 0, 2: 3}, count: 2}
	if removed := stale.Compact(); removed != 1 {
		t.Fatalf("Compact removed=%d want 1", removed)
	}
	if _, ok := stale.words[1]; ok {
		t.Fatal("Compact kept zero word")
	}
}

func TestBitmapIndexModelOracleAndRanges(t *testing.T) {
	spec := IndexSpec{Name: "status_bitmap", Keys: []IndexField{{Path: "status", Dir: Asc}}, Kind: KindBitmap}
	idx := NewBitmapIndex(spec)
	if idx.Spec() == nil || idx.Spec().Name != "status_bitmap" || idx.Spec().Kind != KindBitmap {
		t.Fatalf("Spec() = %+v", idx.Spec())
	}
	model := make(map[string]map[DocRef]bool)
	rng := rand.New(rand.NewSource(42))
	keys := []string{"active", "pending", "closed", "deleted", "z"}
	for i := 0; i < 3000; i++ {
		ks := keys[rng.Intn(len(keys))]
		id := uint64(rng.Intn(60) + 1)
		ver := uint64(rng.Intn(5))
		ref := DocRef{DocID: id, Version: ver}
		k := IndexKey{Bytes: []byte(ks)}
		switch rng.Intn(10) {
		case 0, 1, 2, 3, 4:
			if err := idx.Insert(k, ref); err != nil {
				t.Fatalf("Insert: %v", err)
			}
			if model[ks] == nil {
				model[ks] = make(map[DocRef]bool)
			}
			model[ks][ref] = true
		case 5, 6:
			rem := ref
			if err := idx.Remove(k, rem); err != nil {
				t.Fatalf("Remove: %v", err)
			}
			if m := model[ks]; m != nil {
				if m[rem] {
					delete(m, rem)
				}
				if len(m) == 0 {
					delete(model, ks)
				}
			}
		default:
			got, err := idx.LookupEq(k)
			if err != nil {
				t.Fatalf("LookupEq: %v", err)
			}
			want := hashRefSetSorted(model[ks])
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("LookupEq(%s) = %v want %v", ks, got, want)
			}
		}
		if idx.DistinctValues() != len(model) {
			t.Fatalf("DistinctValues=%d want %d", idx.DistinctValues(), len(model))
		}
	}
	// Bounds inclusive, nil unbounded; dedup identical docrefs across keys.
	all, err := idx.LookupRange(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantAllSet := map[DocRef]struct{}{}
	for _, m := range model {
		for ref := range m {
			wantAllSet[ref] = struct{}{}
		}
	}
	if len(all) != len(wantAllSet) {
		t.Fatalf("LookupRange(nil,nil) len=%d want %d", len(all), len(wantAllSet))
	}
	for _, ref := range all {
		if _, ok := wantAllSet[ref]; !ok {
			t.Fatalf("LookupRange returned unexpected ref %+v", ref)
		}
	}
	// Range [closed, deleted] inclusive, computed dynamically against the model.
	loKey, hiKey := "closed", "deleted"
	rangeGot, err := idx.LookupRange(&IndexKey{Bytes: []byte(loKey)}, &IndexKey{Bytes: []byte(hiKey)})
	if err != nil {
		t.Fatal(err)
	}
	wantRangeSet := map[DocRef]struct{}{}
	for ks, m := range model {
		if ks >= loKey && ks <= hiKey {
			for ref := range m {
				wantRangeSet[ref] = struct{}{}
			}
		}
	}
	if len(rangeGot) != len(wantRangeSet) {
		t.Fatalf("LookupRange closed..pending len=%d want %d", len(rangeGot), len(wantRangeSet))
	}
	for _, ref := range rangeGot {
		if _, ok := wantRangeSet[ref]; !ok {
			t.Fatalf("range returned unexpected %+v", ref)
		}
	}
	// LookupAnd / LookupOr.
	activeRefs, _ := idx.LookupEq(IndexKey{Bytes: []byte("active")})
	pendingRefs, _ := idx.LookupEq(IndexKey{Bytes: []byte("pending")})
	andRefs, err := idx.LookupAnd(IndexKey{Bytes: []byte("active")}, IndexKey{Bytes: []byte("pending")})
	if err != nil {
		t.Fatal(err)
	}
	// A DocID appears under both keys only by model; build expected by DocID.
	pendingIDs := map[uint64]bool{}
	for _, r := range pendingRefs {
		pendingIDs[r.DocID] = true
	}
	var wantAnd []DocRef
	for _, r := range activeRefs {
		if pendingIDs[r.DocID] {
			wantAnd = append(wantAnd, r)
		}
	}
	if !reflect.DeepEqual(andRefs, wantAnd) {
		t.Fatalf("LookupAnd=%v want %v", andRefs, wantAnd)
	}
	orRefs, err := idx.LookupOr(IndexKey{Bytes: []byte("active")}, IndexKey{Bytes: []byte("pending")})
	if err != nil {
		t.Fatal(err)
	}
	orSet := map[DocRef]struct{}{}
	for _, r := range activeRefs {
		orSet[r] = struct{}{}
	}
	for _, r := range pendingRefs {
		orSet[r] = struct{}{}
	}
	if len(orRefs) != len(orSet) {
		t.Fatalf("LookupOr len=%d want %d", len(orRefs), len(orSet))
	}
	if empty, err := idx.LookupAnd(); err != nil || empty != nil {
		t.Fatalf("LookupAnd() = %v,%v", empty, err)
	}
	if empty, err := idx.LookupOr(); err != nil || empty != nil {
		t.Fatalf("LookupOr() = %v,%v", empty, err)
	}
	if missing, err := idx.LookupAnd(IndexKey{Bytes: []byte("active")}, IndexKey{Bytes: []byte("nope")}); err != nil || len(missing) != 0 {
		t.Fatalf("LookupAnd missing = %v,%v", missing, err)
	}
	// Cardinality counts distinct DocIDs per key; Stats counts DocRefs.
	for ks, m := range model {
		ids := map[uint64]bool{}
		for ref := range m {
			ids[ref.DocID] = true
		}
		if got := idx.Cardinality(IndexKey{Bytes: []byte(ks)}); got != len(ids) {
			t.Fatalf("Cardinality(%s)=%d want %d", ks, got, len(ids))
		}
	}
	var wantTotalPairs uint64
	for _, m := range model {
		wantTotalPairs += uint64(len(m))
	}
	st := idx.Stats()
	if st.Entries != wantTotalPairs || st.Entries == 0 || st.Bytes == 0 || st.Lookups == 0 || st.RangeScans == 0 {
		t.Fatalf("Stats = %+v entries want %d", st, wantTotalPairs)
	}

	// Compact after removing everything.
	for ks, m := range model {
		for ref := range m {
			_ = idx.Remove(IndexKey{Bytes: []byte(ks)}, ref)
		}
	}
	if idx.DistinctValues() != 0 {
		t.Fatalf("empty index still has %d values", idx.DistinctValues())
	}
	_ = idx.Compact()
	if idx.Stats().Entries != 0 {
		t.Fatalf("Stats entries after clearing = %d", idx.Stats().Entries)
	}
	// And / Or methods produce per-key combinations.
	left := NewBitmapIndex(spec)
	right := NewBitmapIndex(spec)
	_ = left.Insert(IndexKey{Bytes: []byte("a")}, DocRef{DocID: 1, Version: 1})
	_ = left.Insert(IndexKey{Bytes: []byte("a")}, DocRef{DocID: 2, Version: 1})
	_ = left.Insert(IndexKey{Bytes: []byte("b")}, DocRef{DocID: 3, Version: 1})
	_ = right.Insert(IndexKey{Bytes: []byte("a")}, DocRef{DocID: 2, Version: 2})
	_ = right.Insert(IndexKey{Bytes: []byte("a")}, DocRef{DocID: 4, Version: 1})
	_ = right.Insert(IndexKey{Bytes: []byte("c")}, DocRef{DocID: 5, Version: 1})
	andIdx := left.And(right)
	if refs, _ := andIdx.LookupEq(IndexKey{Bytes: []byte("a")}); len(refs) != 1 || refs[0].DocID != 2 || refs[0].Version != 2 {
		t.Fatalf("And(a) = %v", refs)
	}
	if andIdx.DistinctValues() != 1 {
		t.Fatalf("And distinct values=%d want 1", andIdx.DistinctValues())
	}
	orIdx := left.Or(right)
	if orIdx.DistinctValues() != 3 {
		t.Fatalf("Or distinct values=%d want 3", orIdx.DistinctValues())
	}
	if refs, _ := orIdx.LookupEq(IndexKey{Bytes: []byte("a")}); len(refs) != 4 {
		t.Fatalf("Or(a) len=%d want 4", len(refs))
	}
	// Nil receiver guards.
	var nilIdx *BitmapIndex
	if _, err := nilIdx.LookupEq(IndexKey{}); err == nil {
		t.Fatal("nil index LookupEq did not error")
	}
	if err := nilIdx.Insert(IndexKey{}, DocRef{}); err == nil {
		t.Fatal("nil index Insert did not error")
	}
	if err := nilIdx.Remove(IndexKey{}, DocRef{}); err == nil {
		t.Fatal("nil index Remove did not error")
	}
	if _, err := nilIdx.LookupRange(nil, nil); err == nil {
		t.Fatal("nil index LookupRange did not error")
	}
}

func bitmapOracleRefs(m map[uint64]DocRef) []DocRef {
	if len(m) == 0 {
		return nil
	}
	out := make([]DocRef, 0, len(m))
	for id, ref := range m {
		_ = id
		out = append(out, ref)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].DocID != out[j].DocID {
			return out[i].DocID < out[j].DocID
		}
		return out[i].Version < out[j].Version
	})
	return out
}

func TestBitmapIndexConcurrentRace(t *testing.T) {
	idx := NewBitmapIndex(SimpleIndexSpec("b", "f"))
	var wg sync.WaitGroup
	errCh := make(chan error, 1)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(100 + g)))
			keys := []string{"a", "b", "c", "d"}
			for i := 0; i < 400; i++ {
				k := IndexKey{Bytes: []byte(keys[r.Intn(len(keys))])}
				id := uint64(r.Intn(20) + 1)
				switch r.Intn(5) {
				case 0, 1:
					if err := idx.Insert(k, DocRef{DocID: id, Version: uint64(i)}); err != nil {
						select {
						case errCh <- err:
						default:
						}
						return
					}
				case 2:
					if err := idx.Remove(k, DocRef{DocID: id}); err != nil {
						select {
						case errCh <- err:
						default:
						}
						return
					}
				case 3:
					_, _ = idx.LookupEq(k)
				default:
					_, _ = idx.LookupRange(&IndexKey{Bytes: []byte("a")}, &IndexKey{Bytes: []byte("c")})
					_ = idx.Stats()
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent error: %v", err)
	}
}
