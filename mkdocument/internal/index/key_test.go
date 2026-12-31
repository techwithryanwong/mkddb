package index

import (
	"bytes"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/collation"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestIndexTupleOrderAndCoverage(t *testing.T) {
	rng := rand.New(rand.NewPCG(107, 43))
	values := []core.Value{
		{Kind: core.KindMinKey}, {Kind: core.KindNull}, {Kind: core.KindMaxKey},
		{Kind: core.KindDouble, Double: math.NaN()}, {Kind: core.KindDouble, Double: math.Inf(-1)},
		{Kind: core.KindDouble, Double: math.Inf(1)}, {Kind: core.KindDouble, Double: math.SmallestNonzeroFloat64},
		{Kind: core.KindDouble, Double: -math.SmallestNonzeroFloat64}, {Kind: core.KindDouble, Double: math.MaxFloat64},
		{Kind: core.KindInt32, Int32: 1}, {Kind: core.KindInt64, Int64: math.MaxInt64},
		{Kind: core.KindString, Str: "a\x00b"}, {Kind: core.KindString, Str: "a\x00"},
		{Kind: core.KindString, Str: "a"}, {Kind: core.KindString, Str: ""},
		{Kind: core.KindBool, Bool: true}, {Kind: core.KindBool},
		{Kind: core.KindDateTime, TimeMs: -1024}, {Kind: core.KindTimestamp, Timestamp: 1 << 63},
		{Kind: core.KindBinary, Bytes: []byte{0, 255}, Subtype: 2}, {Kind: core.KindBinary, Bytes: []byte{255}},
		{Kind: core.KindRegex, Regex: "é", RegexOptions: "m"},
		{Kind: core.KindObjectIDValue, OID: core.ObjectID{1, 2, 3}},
		{Kind: core.KindArray}, {Kind: core.KindDocument},
	}
	for _, str := range []string{"1.0000", "1E-6176", "-9.999E+6144", "0.125", "9007199254740993", "0.1", "-0", "NaN", "-Infinity"} {
		dec, err := core.ParseDecimal128(str)
		if err != nil {
			t.Fatal(err)
		}
		values = append(values, core.Value{Kind: core.KindDecimal128, Decimal: dec})
	}
	for range 350 {
		values = append(values, core.Value{Kind: core.KindDouble, Double: math.Float64frombits(rng.Uint64())})
		values = append(values, core.Value{Kind: core.KindInt64, Int64: int64(rng.Uint64())})
	}
	sample := func() core.Value { return values[rng.IntN(len(values))] }
	for range 30 {
		values = append(values, core.Value{Kind: core.KindArray, Array: []core.Value{sample(), sample()}})
		values = append(values, core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "x", Value: sample()}, {Key: "y", Value: sample()}}})
	}
	type keyValue struct {
		v core.Value
		k IndexKey
	}
	var encoded []keyValue
	for _, v := range values {
		k, err := EncodeKey([]core.Value{v})
		if core.IsKind(err, core.KindValidation) && (v.Kind == core.KindArray || v.Kind == core.KindDocument) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := k.Decode(nil)
		if err != nil || len(decoded) != 1 || core.CompareBSON(v, decoded[0]) != 0 {
			t.Fatalf("invalid covering decode %s: %v", v.TypeName(), err)
		}
		encoded = append(encoded, keyValue{v, k})
	}
	for range 5000 {
		a, b := encoded[rng.IntN(len(encoded))], encoded[rng.IntN(len(encoded))]
		if got, want := Compare(a.k, b.k), core.CompareBSON(a.v, b.v); sign(got) != sign(want) {
			t.Fatalf("%s %s got %d want %d", a.v.TypeName(), b.v.TypeName(), got, want)
		}
	}
	candidates := []core.Value{{Kind: core.KindString, Str: "a"}, {Kind: core.KindString, Str: "a\x00"}, {Kind: core.KindInt32, Int32: -50}, {Kind: core.KindInt32, Int32: 50}}
	dirs := []SortDir{Desc, Asc}
	for _, first := range candidates {
		for _, second := range candidates {
			a, err := EncodeTuple([]core.Value{first, second}, dirs)
			if err != nil {
				t.Fatal(err)
			}
			for _, other := range candidates {
				b, err := EncodeTuple([]core.Value{other, first}, dirs)
				if err != nil {
					t.Fatal(err)
				}
				cmp := -core.CompareBSON(first, other)
				if cmp == 0 {
					cmp = core.CompareBSON(second, first)
				}
				if sign(Compare(a, b)) != sign(cmp) {
					t.Fatalf("tuple order %x %x", a.Bytes, b.Bytes)
				}
			}
			prefix, err := a.Prefix(1, dirs)
			if err != nil {
				t.Fatal(err)
			}
			upper, ok := PrefixUpperBound(prefix)
			if !bytes.HasPrefix(a.Bytes, prefix.Bytes) || (ok && Compare(a, upper) >= 0) {
				t.Fatal("wrong prefix bound")
			}
			if _, err = (IndexKey{prefix.Bytes[:len(prefix.Bytes)-1]}).Prefix(1, dirs); err == nil {
				t.Fatal("truncated prefix was accepted")
			}
		}
	}
	c, err := collation.Parse(`{"locale":"en","strength":1}`)
	if err != nil {
		t.Fatal(err)
	}
	first, _ := EncodeTupleCollation([]core.Value{{Kind: core.KindString, Str: "a"}}, nil, c)
	second, _ := EncodeTupleCollation([]core.Value{{Kind: core.KindString, Str: "A"}}, nil, c)
	if Compare(first, second) != 0 {
		t.Fatal("collation key not applied")
	}
}

func sign(i int) int {
	if i < 0 {
		return -1
	}
	if i > 0 {
		return 1
	}
	return 0
}

func FuzzDecodeIndexKey(f *testing.F) {
	f.Add([]byte{1, 0}, false)
	f.Add([]byte{6, 5, 4, 0}, true)
	f.Fuzz(func(t *testing.T, b []byte, descending bool) {
		k := IndexKey{b}
		var dirs []SortDir
		if descending {
			dirs = []SortDir{Desc}
		}
		_, _ = k.Decode(dirs)
		_, _ = k.Prefix(1, dirs)
	})
}
