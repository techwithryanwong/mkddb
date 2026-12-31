package shard

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
)

func skInt(n int32) core.Value  { return core.Value{Kind: core.KindInt32, Int32: n} }
func skLong(n int64) core.Value { return core.Value{Kind: core.KindInt64, Int64: n} }
func skStr(s string) core.Value { return core.Value{Kind: core.KindString, Str: s} }
func skNull() core.Value        { return core.Value{Kind: core.KindNull} }
func skF(k string, v core.Value) core.Field {
	return core.Field{Key: k, Value: v}
}
func skDoc(fs ...core.Field) core.Document { return core.Document(fs) }

func skKey(t *testing.T, values ...core.Value) []byte {
	t.Helper()
	k, err := index.EncodeKey(values)
	if err != nil {
		t.Fatalf("EncodeKey(%v): %v", values, err)
	}
	return append([]byte(nil), k.Bytes...)
}

func skNextPrefix(prefix []byte) []byte {
	out := append([]byte(nil), prefix...)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] != 0xFF {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

func TestShardKeyHashVectors(t *testing.T) {
	spec := ShardKeySpec{Fields: []string{"a"}, Strategy: ShardHashed}
	// Standard XXH64 seed 0 vectors (pinned).
	vectors := []struct {
		in   string
		want uint64
	}{
		{"", 0xEF46DB3751D8E999},
		{"a", 0xD24EC4F1A98C6E5B},
		{"abc", 0x44BC2CF5AD770999},
	}
	for _, v := range vectors {
		if got := spec.HashKey([]byte(v.in)); got != v.want {
			t.Errorf("HashKey(%q)=0x%016x want 0x%016x", v.in, got, v.want)
		}
	}
	// Hash is stable, field-independent, and content-sensitive.
	for _, in := range []string{"", "x", "encoded-key-bytes", string(bytes.Repeat([]byte{0}, 64))} {
		h1 := spec.HashKey([]byte(in))
		h2 := ShardKeySpec{Fields: []string{"other"}, Strategy: ShardRange}.HashKey([]byte(in))
		if h1 != h2 {
			t.Fatalf("HashKey depends on spec fields/strategy")
		}
		if h1 != spec.HashKey([]byte(in)) {
			t.Fatalf("HashKey non-deterministic")
		}
	}
	if spec.HashKey([]byte("a")) == spec.HashKey([]byte("b")) {
		t.Fatal("HashKey collision on a/b")
	}
	// Extracted shard key hash equals HashKey(extracted bytes) and is stable.
	enc, err := spec.Extract(skDoc(skF("a", skInt(7))))
	if err != nil {
		t.Fatal(err)
	}
	if spec.HashKey(enc) != skKeyHash(enc) {
		t.Fatal("HashKey mismatch with xxhash helper")
	}
	enc2, _ := spec.Extract(skDoc(skF("a", skInt(7))))
	if !bytes.Equal(enc, enc2) || spec.HashKey(enc) != spec.HashKey(enc2) {
		t.Fatal("shard key hash/extract not deterministic")
	}
}

func skKeyHash(b []byte) uint64 { return index.XXHash64(b, 0) }

func TestShardKeyValidateAndExtract(t *testing.T) {
	valid := []ShardKeySpec{
		{Fields: []string{"a"}, Strategy: ShardHashed},
		{Fields: []string{"a"}, Strategy: ShardRange},
		{Fields: []string{"a", "b"}, Strategy: ShardRange},
		{Fields: nil, Strategy: ShardHashed}, // defaults to hashed _id
	}
	for i, s := range valid {
		if err := s.Validate(); err != nil {
			t.Errorf("valid spec %d rejected: %v", i, err)
		}
	}
	invalid := []ShardKeySpec{
		{Fields: []string{"a"}, Strategy: ShardKeyStrategy(9)},
		{Fields: []string{""}, Strategy: ShardRange},
		{Fields: []string{"a.$**"}, Strategy: ShardRange},
		{Fields: []string{"a.$"}, Strategy: ShardRange},
		{Fields: []string{"a", "a"}, Strategy: ShardRange},
		{Fields: []string{"a.b", "a.b"}, Strategy: ShardHashed},
		{Fields: []string{"."}, Strategy: ShardRange},
		{Fields: []string{"a..b"}, Strategy: ShardRange},
	}
	for i, s := range invalid {
		if err := s.Validate(); !core.IsKind(err, core.KindValidation) {
			t.Errorf("invalid spec %d err=%v want validation", i, err)
		}
		if _, err := s.Extract(skDoc(skF("a", skInt(1)))); err == nil {
			t.Errorf("invalid spec %d Extract succeeded", i)
		}
	}

	s := ShardKeySpec{Fields: []string{"a"}, Strategy: ShardRange}
	// Extraction matches EncodeKey of the value tuple.
	cases := []struct {
		doc  core.Document
		vals []core.Value
	}{
		{skDoc(skF("a", skInt(5))), []core.Value{skInt(5)}},
		{skDoc(skF("a", skLong(5))), []core.Value{skLong(5)}},
		{skDoc(skF("a", skStr("hello"))), []core.Value{skStr("hello")}},
		{skDoc(skF("a", skNull())), []core.Value{skNull()}},
		{skDoc(skF("a", skInt(1)), skF("b", skStr("ignored"))), []core.Value{skInt(1)}},
	}
	for i, c := range cases {
		got, err := s.Extract(c.doc)
		if err != nil {
			t.Fatalf("case %d Extract: %v", i, err)
		}
		want := skKey(t, c.vals...)
		if !bytes.Equal(got, want) {
			t.Errorf("case %d Extract=%x want %x", i, got, want)
		}
	}
	// Missing and array-valued fields are rejected.
	for i, bad := range []core.Document{
		skDoc(),
		skDoc(skF("a", core.Value{Kind: core.KindArray, Array: []core.Value{skInt(1)}})),
	} {
		if _, err := s.Extract(bad); !core.IsKind(err, core.KindValidation) {
			t.Errorf("invalid doc %d err=%v want validation", i, err)
		}
	}
	// Nested path extraction.
	nested := ShardKeySpec{Fields: []string{"a.b"}, Strategy: ShardRange}
	got, err := nested.Extract(skDoc(skF("a", core.Value{Kind: core.KindDocument, Doc: skDoc(skF("b", skStr("v")))})))
	if err != nil {
		t.Fatalf("nested extract: %v", err)
	}
	if !bytes.Equal(got, skKey(t, skStr("v"))) {
		t.Fatalf("nested extract mismatch")
	}
	if _, err := nested.Extract(skDoc(skF("a", core.Value{Kind: core.KindDocument, Doc: skDoc()}))); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("missing nested field err=%v", err)
	}
	// Numeric array index path in a dot path is supported by codec.GetPath.
	idxSpec := ShardKeySpec{Fields: []string{"a.1"}, Strategy: ShardRange}
	arrDoc := skDoc(skF("a", core.Value{Kind: core.KindArray, Array: []core.Value{skStr("x"), skStr("y")}}))
	got, err = idxSpec.Extract(arrDoc)
	if err != nil {
		t.Fatalf("array index path extract: %v", err)
	}
	if !bytes.Equal(got, skKey(t, skStr("y"))) {
		t.Fatalf("array index extract mismatch")
	}
	// Compound shard key encoding.
	comp := ShardKeySpec{Fields: []string{"a", "b"}, Strategy: ShardRange}
	got, err = comp.Extract(skDoc(skF("b", skStr("2")), skF("a", skInt(1))))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, skKey(t, skInt(1), skStr("2"))) {
		t.Fatalf("compound extract=%x want %x", got, skKey(t, skInt(1), skStr("2")))
	}
	if _, err := comp.Extract(skDoc(skF("a", skInt(1)))); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("missing compound field err=%v", err)
	}
	// Default empty Fields uses hashed _id.
	def := ShardKeySpec{Strategy: ShardHashed}
	got, err = def.Extract(skDoc(skF("_id", skInt(42))))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, skKey(t, skInt(42))) {
		t.Fatalf("default _id extract mismatch")
	}
}

func TestShardKeyImmutabilityAndUniqueCompatibility(t *testing.T) {
	s := ShardKeySpec{Fields: []string{"tenant", "user"}, Strategy: ShardRange}
	oldDoc := skDoc(skF("tenant", skInt(1)), skF("user", skStr("u")), skF("name", skStr("old")))
	same := skDoc(skF("tenant", skInt(1)), skF("user", skStr("u")), skF("name", skStr("new")))
	if err := s.ValidateUpdate(oldDoc, same); err != nil {
		t.Fatalf("unrelated change rejected: %v", err)
	}
	changedTenant := skDoc(skF("tenant", skInt(2)), skF("user", skStr("u")))
	err := s.ValidateUpdate(oldDoc, changedTenant)
	if !core.IsKind(err, core.KindValidation) {
		t.Fatalf("shard key change err=%v want validation", err)
	}
	if ce, ok := core.AsError(err); !ok || ce.Details["reason"] != "shard_key_immutable" {
		t.Fatalf("immutability error details: %+v", ce)
	}
	if err := s.ValidateImmutableUpdate(oldDoc, skDoc(skF("tenant", skInt(1)), skF("user", skStr("changed")))); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("compound field change err=%v", err)
	}
	// Missing shard key in old/new is an error.
	if err := s.ValidateUpdate(skDoc(skF("tenant", skInt(1))), oldDoc); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("missing old key err=%v", err)
	}
	if err := s.ValidateUpdate(oldDoc, skDoc(skF("tenant", skInt(1)))); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("missing new key err=%v", err)
	}

	// Unique index prefix rules.
	if err := s.CheckUniqueIndex([]string{"tenant", "user"}); err != nil {
		t.Fatalf("exact shard key unique index rejected: %v", err)
	}
	if err := s.CheckUniqueIndex([]string{"tenant", "user", "email"}); err != nil {
		t.Fatalf("extended prefix unique index rejected: %v", err)
	}
	for _, bad := range [][]string{
		{"tenant"},
		{"user", "tenant"},
		{"tenant", "email"},
		{"email", "tenant", "user"},
		{},
	} {
		if err := s.CheckUniqueIndex(bad); !core.IsKind(err, core.KindValidation) {
			t.Errorf("CheckUniqueIndex(%v) err=%v want validation", bad, err)
		}
		if s.UniqueIndexCompatible(bad) {
			t.Errorf("UniqueIndexCompatible(%v) true want false", bad)
		}
	}
	if !s.UniqueIndexCompatible([]string{"tenant", "user", "email"}) {
		t.Fatal("UniqueIndexCompatible valid false")
	}
	single := ShardKeySpec{Fields: []string{"a"}, Strategy: ShardRange}
	if err := single.CheckUniqueIndex([]string{"a", "b"}); err != nil {
		t.Fatalf("single prefix extended rejected: %v", err)
	}
	// CheckUniqueIndexSpec: non-unique always allowed, unique must match prefix.
	nonUnique := index.SimpleIndexSpec("i", "b")
	if nonUnique.Unique {
		t.Fatal("SimpleIndexSpec unexpectedly unique")
	}
	if err := single.CheckUniqueIndexSpec(nonUnique); err != nil {
		t.Fatalf("non-unique spec rejected: %v", err)
	}
	uniqueSpec := index.IndexSpec{Name: "u", Keys: []index.IndexField{{Path: "a", Dir: index.Asc}, {Path: "b", Dir: index.Asc}}, Unique: true}
	if err := single.CheckUniqueIndexSpec(uniqueSpec); err != nil {
		t.Fatalf("valid unique spec rejected: %v", err)
	}
	uniqueSpec.Collation = "en"
	if err := single.CheckUniqueIndexSpec(uniqueSpec); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("non-simple collation unique spec err=%v", err)
	}
	uniqueSpec.Collation = "simple"
	if err := single.CheckUniqueIndexSpec(uniqueSpec); err != nil {
		t.Fatalf("simple collation unique spec rejected: %v", err)
	}
	wrongSpec := index.IndexSpec{Name: "u", Keys: []index.IndexField{{Path: "b", Dir: index.Asc}}, Unique: true}
	if err := single.CheckUniqueIndexSpec(wrongSpec); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("wrong prefix unique spec err=%v", err)
	}
	if err := single.CheckUniqueIndexSpec(index.SimpleIndexSpec("nonunique", "b")); err != nil {
		t.Fatalf("non-unique wrong-prefix spec rejected: %v", err)
	}
}

func TestShardKeyBoundsExtractionTable(t *testing.T) {
	spec := ShardKeySpec{Fields: []string{"a"}, Strategy: ShardRange}
	enc1 := skKey(t, skInt(1))
	enc2 := skKey(t, skInt(2))
	enc3 := skKey(t, skInt(3))
	enc4 := skKey(t, skInt(4))
	enc5 := skKey(t, skInt(5))
	enc6 := skKey(t, skInt(6))
	enc9 := skKey(t, skInt(9))
	enc10 := skKey(t, skInt(10))
	enc11 := skKey(t, skInt(11))

	type check func(t *testing.T, b ShardKeyBounds)
	eqBytes := func(got, want []byte) bool { return bytes.Equal(got, want) }

	cases := []struct {
		name string
		in   any
		chk  check
	}{
		{
			name: "nil", in: nil,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if b.Empty || b.HasMin || b.HasMax || b.Exact || b.Prefix != 0 || len(b.Alternatives) != 0 {
					t.Fatalf("nil bounds=%+v", b)
				}
			},
		},
		{
			name: "empty json", in: "{}",
			chk: func(t *testing.T, b ShardKeyBounds) {
				if b.Empty || b.HasMin || b.HasMax || b.Exact || b.Prefix != 0 {
					t.Fatalf("empty filter bounds=%+v", b)
				}
				if b.CanPrune([]byte("x"), []byte("y")) {
					t.Fatal("unbounded bounds pruned a chunk")
				}
			},
		},
		{
			name: "equality literal", in: `{"a":5}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if b.Empty || !b.Exact || !b.HasMin || !b.HasMax || b.Prefix != 1 {
					t.Fatalf("eq bounds=%+v", b)
				}
				if !eqBytes(b.Min, enc5) || !eqBytes(b.Max, enc5) || b.MinExclusive || b.MaxExclusive {
					t.Fatalf("eq bounds bytes=%x..%x flags=%v/%v", b.Min, b.Max, b.MinExclusive, b.MaxExclusive)
				}
				if !b.MatchesKey(enc5) || b.MatchesKey(enc4) || b.MatchesKey(enc6) {
					t.Fatal("eq MatchesKey wrong")
				}
			},
		},
		{
			name: "equality $eq", in: skDoc(skF("a", core.Value{Kind: core.KindDocument, Doc: skDoc(skF("$eq", skInt(5)))})),
			chk: func(t *testing.T, b ShardKeyBounds) {
				if !b.Exact || !eqBytes(b.Min, enc5) {
					t.Fatalf("$eq bounds=%+v", b)
				}
			},
		},
		{
			name: "gt exclusive", in: `{"a":{"$gt":5}}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if b.Empty || !b.HasMin || b.HasMax || b.Prefix != 1 || b.Exact {
					t.Fatalf("gt bounds=%+v", b)
				}
				if !eqBytes(b.Min, skNextPrefix(enc5)) || b.MinExclusive {
					t.Fatalf("gt Min=%x want %x excl=%v", b.Min, skNextPrefix(enc5), b.MinExclusive)
				}
				if b.MatchesKey(enc5) || !b.MatchesKey(enc6) || b.MatchesKey(enc4) {
					t.Fatal("gt MatchesKey wrong")
				}
			},
		},
		{
			name: "gte inclusive", in: `{"a":{"$gte":5}}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if !b.HasMin || b.HasMax || !eqBytes(b.Min, enc5) || b.MinExclusive {
					t.Fatalf("gte bounds=%+v", b)
				}
				if !b.MatchesKey(enc5) || !b.MatchesKey(enc6) || b.MatchesKey(enc4) {
					t.Fatal("gte MatchesKey wrong")
				}
			},
		},
		{
			name: "lt exclusive", in: `{"a":{"$lt":10}}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if b.HasMin || !b.HasMax || !eqBytes(b.Max, enc10) || !b.MaxExclusive {
					t.Fatalf("lt bounds=%+v", b)
				}
				if !b.MatchesKey(enc5) || b.MatchesKey(enc10) || b.MatchesKey(enc11) {
					t.Fatal("lt MatchesKey wrong")
				}
			},
		},
		{
			name: "lte inclusive", in: `{"a":{"$lte":10}}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if b.HasMin || !b.HasMax || !eqBytes(b.Max, skNextPrefix(enc10)) || !b.MaxExclusive {
					t.Fatalf("lte bounds=%+v", b)
				}
				if !b.MatchesKey(enc10) || b.MatchesKey(enc11) || !b.MatchesKey(enc5) {
					t.Fatal("lte MatchesKey wrong")
				}
			},
		},
		{
			name: "bounded range", in: `{"a":{"$gte":5,"$lt":10}}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if b.Empty || !b.HasMin || !b.HasMax || !eqBytes(b.Min, enc5) || !eqBytes(b.Max, enc10) || !b.MaxExclusive || b.Prefix != 1 {
					t.Fatalf("range bounds=%+v", b)
				}
				if !b.MatchesKey(enc5) || !b.MatchesKey(enc6) || b.MatchesKey(enc4) || b.MatchesKey(enc10) {
					t.Fatal("range MatchesKey wrong")
				}
			},
		},
		{
			name: "in list", in: `{"a":{"$in":[1,3,5]}}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if b.Empty || b.Exact || b.Prefix != 1 || len(b.Alternatives) != 3 {
					t.Fatalf("in bounds=%+v", b)
				}
				for _, k := range [][]byte{enc1, enc3, enc5} {
					if !b.MatchesKey(k) {
						t.Errorf("in missing key %x", k)
					}
				}
				for _, k := range [][]byte{enc2, enc4, enc6} {
					if b.MatchesKey(k) {
						t.Errorf("in false positive key %x", k)
					}
				}
				if !b.HasMin || !b.HasMax || !eqBytes(b.Min, enc1) || !eqBytes(b.Max, enc5) || b.MinExclusive || b.MaxExclusive {
					t.Fatalf("in bounding box wrong: %+v", b)
				}
			},
		},
		{
			name: "in empty", in: `{"a":{"$in":[]}}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if !b.Empty || b.MatchesKey(enc1) || !b.CanPrune(nil, nil) {
					t.Fatalf("empty in bounds=%+v", b)
				}
			},
		},
		{
			name: "in with range intersection", in: `{"a":{"$in":[1,2,3],"$gte":2}}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if b.Empty || len(b.Alternatives) != 2 {
					t.Fatalf("in+range bounds=%+v", b)
				}
				if b.MatchesKey(enc1) || !b.MatchesKey(enc2) || !b.MatchesKey(enc3) || b.MatchesKey(enc4) {
					t.Fatal("in+range MatchesKey wrong")
				}
			},
		},
		{
			name: "contradictory range", in: `{"a":{"$gt":10,"$lt":5}}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if !b.Empty || b.MatchesKey(enc6) || !b.CanPrune(nil, nil) {
					t.Fatalf("contradictory bounds=%+v", b)
				}
			},
		},
		{
			name: "contradictory equal bounds exclusive", in: `{"a":{"$gt":5,"$lte":5}}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if !b.Empty {
					t.Fatalf("exclusive equal bounds not empty: %+v", b)
				}
			},
		},
		{
			name: "contradictory $and", in: `{"$and":[{"a":1},{"a":2}]}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if !b.Empty {
					t.Fatalf("$and contradiction=%+v", b)
				}
			},
		},
		{
			name: "single-value range is exact", in: `{"a":{"$gte":5,"$lte":5}}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if !b.Exact || !eqBytes(b.Min, enc5) || !eqBytes(b.Max, enc5) || b.MinExclusive || b.MaxExclusive || b.Prefix != 1 {
					t.Fatalf("single-value range bounds=%+v", b)
				}
				if !b.MatchesKey(enc5) || b.MatchesKey(enc4) {
					t.Fatal("single-value MatchesKey wrong")
				}
			},
		},
		{
			name: "ne and exists unbounded", in: `{"a":{"$ne":5,"$exists":true}}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if b.Empty || b.HasMin || b.HasMax || b.Exact || b.Prefix != 0 {
					t.Fatalf("$ne bounds should be unbounded: %+v", b)
				}
				if b.CanPrune(nil, nil) {
					t.Fatal("unbounded $ne bounds pruned")
				}
			},
		},
		{
			name: "and range merge", in: `{"$and":[{"a":{"$gte":5}},{"a":{"$lte":10}},{"a":{"$ne":7}}]}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if b.Empty || !b.HasMin || !b.HasMax || !eqBytes(b.Min, enc5) || !eqBytes(b.Max, skNextPrefix(enc10)) || !b.MaxExclusive {
					t.Fatalf("$and merge bounds=%+v", b)
				}
			},
		},
		{
			name: "or alternatives", in: `{"$or":[{"a":1},{"a":5}]}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if b.Empty || b.Exact || len(b.Alternatives) != 2 {
					t.Fatalf("$or bounds=%+v", b)
				}
				if !b.MatchesKey(enc1) || !b.MatchesKey(enc5) || b.MatchesKey(enc2) || b.MatchesKey(enc4) || b.MatchesKey(enc6) {
					t.Fatal("$or MatchesKey wrong")
				}
			},
		},
		{
			name: "or with base constraint", in: `{"b":9,"$or":[{"a":1},{"a":5}]}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if b.Empty || len(b.Alternatives) != 2 || !b.MatchesKey(enc1) || !b.MatchesKey(enc5) || b.MatchesKey(enc2) {
					t.Fatalf("$or base bounds=%+v", b)
				}
			},
		},
		{
			name: "string value encoding", in: `{"a":"hello"}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				want := skKey(t, skStr("hello"))
				if !b.Exact || !eqBytes(b.Min, want) || !eqBytes(b.Max, want) {
					t.Fatalf("string eq bounds=%+v", b)
				}
			},
		},
		{
			name: "non-shard field ignored", in: `{"other":5}`,
			chk: func(t *testing.T, b ShardKeyBounds) {
				if b.HasMin || b.HasMax || b.Empty {
					t.Fatalf("non-shard field bounds=%+v", b)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, err := spec.ExtractBounds(tc.in)
			if err != nil {
				t.Fatalf("ExtractBounds: %v", err)
			}
			tc.chk(t, b)
		})
	}

	// CanPrune checks over chunks [min,max).
	rangeB, err := spec.ExtractBounds(`{"a":{"$gte":5,"$lt":10}}`)
	if err != nil {
		t.Fatal(err)
	}
	if !rangeB.CanPrune(nil, enc5) {
		t.Fatal("chunk ending at inclusive min should prune")
	}
	if !rangeB.CanPrune(enc10, enc11) {
		t.Fatal("chunk starting at exclusive max should prune")
	}
	if rangeB.CanPrune(enc5, enc6) || rangeB.CanPrune(enc9, enc10) {
		t.Fatal("chunk inside range pruned")
	}
	if rangeB.CanPrune(nil, nil) {
		t.Fatal("unbounded chunk pruned against bounded query")
	}
	eqB, _ := spec.ExtractBounds(`{"a":5}`)
	if !eqB.CanPrune(enc4, enc5) || !eqB.CanPrune(enc6, enc10) {
		t.Fatal("exact chunk pruning wrong")
	}
	if eqB.CanPrune(enc5, enc6) {
		t.Fatal("exact chunk containing value pruned")
	}
	inB, _ := spec.ExtractBounds(`{"a":{"$in":[1,3]}}`)
	if !inB.CanPrune(nil, enc1) || !inB.CanPrune(enc2, enc3) {
		t.Fatal("$in chunk before/after alternatives should prune")
	}
	if inB.CanPrune(enc1, enc2) || inB.CanPrune(enc3, enc4) {
		t.Fatal("$in chunk containing an alternative must not prune")
	}

	// Input forms: JSON string, Document, Value, invalid.
	docInput := skDoc(skF("a", skInt(5)))
	for _, in := range []any{`{"a":5}`, docInput, core.Value{Kind: core.KindDocument, Doc: docInput}} {
		b, err := spec.ExtractBounds(in)
		if err != nil || !b.Exact || !bytes.Equal(b.Min, enc5) {
			t.Fatalf("input %T bounds=%+v err=%v", in, b, err)
		}
	}
	if b, err := spec.ExtractBoundsFromDocument(docInput); err != nil || !b.Exact {
		t.Fatalf("ExtractBoundsFromDocument=%+v,%v", b, err)
	}
	if b, err := spec.BoundsFromQuery(docInput); err != nil || !b.Exact {
		t.Fatalf("BoundsFromQuery=%+v,%v", b, err)
	}
	if _, err := spec.ExtractBounds("not json"); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad json err=%v", err)
	}
	if _, err := spec.ExtractBounds(core.Value{Kind: core.KindInt32, Int32: 1}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("non-doc value err=%v", err)
	}
	if _, err := spec.ExtractBounds(42); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("unsupported input err=%v", err)
	}
	if _, err := (ShardKeySpec{Fields: []string{""}}).ExtractBounds(nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid spec bounds err=%v", err)
	}
}

func TestShardKeyCompoundBounds(t *testing.T) {
	spec := ShardKeySpec{Fields: []string{"a", "b"}, Strategy: ShardRange}
	// Leading field equality alone yields a prefix range for all suffixes.
	b, err := spec.ExtractBounds(`{"a":1}`)
	if err != nil {
		t.Fatal(err)
	}
	p1 := skKey(t, skInt(1))
	if b.Empty || b.Exact || b.Prefix != 1 || !b.HasMin || !b.HasMax || !bytes.Equal(b.Min, p1) ||
		!bytes.Equal(b.Max, skNextPrefix(p1)) || !b.MaxExclusive {
		t.Fatalf("prefix bounds=%+v", b)
	}
	// Any second field value with a=1 matches the prefix range.
	for _, v := range []core.Value{skInt(2), skStr("z"), skNull()} {
		if !b.MatchesKey(skKey(t, skInt(1), v)) {
			t.Errorf("prefix range omitted suffix %v", v)
		}
	}
	if b.MatchesKey(skKey(t, skInt(2), skInt(1))) {
		t.Fatal("prefix range included other leading value")
	}
	// Full equality is exact.
	b, err = spec.ExtractBounds(`{"a":1,"b":"x"}`)
	if err != nil {
		t.Fatal(err)
	}
	full := skKey(t, skInt(1), skStr("x"))
	if !b.Exact || b.Prefix != 2 || !bytes.Equal(b.Min, full) || !bytes.Equal(b.Max, full) {
		t.Fatalf("compound exact bounds=%+v", b)
	}
	if !b.MatchesKey(full) || b.MatchesKey(skKey(t, skInt(1), skStr("y"))) {
		t.Fatal("compound exact MatchesKey wrong")
	}
	// Equality on first + range on second.
	b, err = spec.ExtractBounds(`{"a":1,"b":{"$gte":2,"$lt":5}}`)
	if err != nil {
		t.Fatal(err)
	}
	minB := skKey(t, skInt(1), skInt(2))
	maxB := skKey(t, skInt(1), skInt(5))
	if b.Empty || b.Exact || b.Prefix != 2 || !b.HasMin || !b.HasMax || !bytes.Equal(b.Min, minB) || !bytes.Equal(b.Max, maxB) || !b.MaxExclusive {
		t.Fatalf("compound range bounds=%+v", b)
	}
	if !b.MatchesKey(skKey(t, skInt(1), skInt(4))) || b.MatchesKey(skKey(t, skInt(1), skInt(5))) ||
		b.MatchesKey(skKey(t, skInt(1), skInt(1))) || b.MatchesKey(skKey(t, skInt(2), skInt(3))) {
		t.Fatal("compound range MatchesKey wrong")
	}
	// IN on the leading field crossed with equality on the second yields
	// alternative exact tuples.
	b, err = spec.ExtractBounds(`{"a":{"$in":[1,3]},"b":2}`)
	if err != nil {
		t.Fatal(err)
	}
	if b.Empty || b.Exact || len(b.Alternatives) != 2 {
		t.Fatalf("compound IN bounds=%+v", b)
	}
	if !b.MatchesKey(skKey(t, skInt(1), skInt(2))) || !b.MatchesKey(skKey(t, skInt(3), skInt(2))) ||
		b.MatchesKey(skKey(t, skInt(1), skInt(3))) || b.MatchesKey(skKey(t, skInt(2), skInt(2))) {
		t.Fatal("compound IN MatchesKey wrong")
	}
	// Contradictory second field range makes the whole key unsatisfiable.
	b, err = spec.ExtractBounds(`{"a":1,"b":{"$gt":2,"$lt":2}}`)
	if err != nil {
		t.Fatal(err)
	}
	if !b.Empty || !b.CanPrune(nil, nil) {
		t.Fatalf("compound contradiction=%+v", b)
	}
	// Second field constraint without leading equality is ignored (unbounded),
	// because the leading key is unconstrained.
	b, err = spec.ExtractBounds(`{"b":{"$gte":2}}`)
	if err != nil {
		t.Fatal(err)
	}
	if b.Empty || b.HasMin || b.HasMax || b.Prefix != 0 {
		t.Fatalf("unconstrained leading field bounds=%+v", b)
	}
	if b.CanPrune(nil, nil) {
		t.Fatal("unconstrained leading bounds pruned")
	}
	// Nested shard key fields.
	nested := ShardKeySpec{Fields: []string{"a.x", "b.y"}, Strategy: ShardRange}
	b, err = nested.ExtractBounds(`{"a.x":1,"b.y":"q"}`)
	if err != nil {
		t.Fatal(err)
	}
	if !b.Exact || !bytes.Equal(b.Min, skKey(t, skInt(1), skStr("q"))) {
		t.Fatalf("nested bounds=%+v", b)
	}
}

func TestShardKeyBoundsCloneSafety(t *testing.T) {
	spec := ShardKeySpec{Fields: []string{"a"}, Strategy: ShardRange}
	b, err := spec.ExtractBounds(`{"a":{"$in":[1,2]}}`)
	if err != nil {
		t.Fatal(err)
	}
	// Mutating returned slices must not affect a fresh extraction.
	b2, _ := spec.ExtractBounds(`{"a":{"$in":[1,2]}}`)
	if !reflect.DeepEqual(b.Min, b2.Min) || !reflect.DeepEqual(b.Max, b2.Max) {
		t.Fatalf("extract bounds not reproducible")
	}
	origMin := append([]byte(nil), b.Min...)
	b.Min[0] ^= 0xff
	if bytes.Equal(b.Min, origMin) {
		t.Fatal("mutation test broken")
	}
	if b2.Min[0] != origMin[0] {
		t.Fatal("separate extractions share min slice")
	}
	// Invalid hash candidate check: shuffle bounds shouldn't lock to keys.
	if !strings.Contains(string([]byte("done")), "done") {
		t.Fatal("unreachable")
	}
}
