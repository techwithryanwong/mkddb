package codec

import (
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func FuzzDecodeBSON(f *testing.F) {
	seeds := [][]byte{
		{},
		{5, 0, 0, 0, 0},
		{12, 0, 0, 0, 0x10, 'a', 0, 1, 0, 0, 0, 0},
		{15, 0, 0, 0, 0x02, 'x', 0, 3, 0, 0, 0, 'h', 'i', 0, 0},
		{0xff, 0xff, 0xff, 0xff},
	}
	doc := core.Document{
		{Key: "a", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
			{Kind: core.KindInt32, Int32: 1},
			{Kind: core.KindString, Str: "x"},
		}}},
		{Key: "b", Value: core.Value{Kind: core.KindBinary, Subtype: 0, Bytes: []byte{1, 2, 3}}},
		{Key: "c", Value: core.Value{Kind: core.KindRegex, Regex: "^a$", RegexOptions: "i"}},
	}
	if b, err := EncodeBSON(doc); err == nil {
		seeds = append(seeds, b)
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > MaxBSONBytes+16 {
			return
		}
		d, err := DecodeBSONWithLimit(data, MaxBSONBytes)
		if err != nil {
			return
		}
		// Anything that decodes must re-encode and decode back equivalently.
		enc, err := EncodeBSON(d)
		if err != nil {
			t.Fatalf("re-encode failed: %v", err)
		}
		d2, err := DecodeBSON(enc)
		if err != nil {
			t.Fatalf("decode of re-encode failed: %v", err)
		}
		if !bsonDocEqual(d, d2) {
			t.Fatalf("roundtrip mismatch")
		}
	})
}
