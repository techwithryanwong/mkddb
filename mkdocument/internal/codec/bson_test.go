package codec

import (
	"bytes"
	"encoding/hex"
	"math"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func bsonDocEqual(a, b core.Document) bool {
	return core.CompareBSON(core.Value{Kind: core.KindDocument, Doc: a}, core.Value{Kind: core.KindDocument, Doc: b}) == 0
}

func TestBSONGoldenVectors(t *testing.T) {
	// {"a": int32(1)}
	doc := core.Document{{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 1}}}
	got, err := EncodeBSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	wantHex := "0c0000001061000100000000"
	if hex.EncodeToString(got) != wantHex {
		t.Fatalf("golden encode = %s want %s", hex.EncodeToString(got), wantHex)
	}
	dec, err := DecodeBSON(got)
	if err != nil {
		t.Fatal(err)
	}
	if !bsonDocEqual(dec, doc) {
		t.Fatalf("golden decode = %+v want %+v", dec, doc)
	}
	// Empty document is 5 bytes: 0500000000.
	empty, err := EncodeBSON(core.Document{})
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(empty) != "0500000000" {
		t.Fatalf("empty doc = %x", empty)
	}
	// {"x": "hi"} -> length 4+1+2+4+3+1 = 15 (0x0f).
	strDoc := core.Document{{Key: "x", Value: core.Value{Kind: core.KindString, Str: "hi"}}}
	got, err = EncodeBSON(strDoc)
	if err != nil {
		t.Fatal(err)
	}
	want := "0f0000000278000300000068690000"
	if hex.EncodeToString(got) != want {
		t.Fatalf("string golden = %s want %s", hex.EncodeToString(got), want)
	}
}

func TestBSONRoundTripAllTypesAndFieldOrder(t *testing.T) {
	var oid core.ObjectID
	for i := range oid {
		oid[i] = byte(i + 1)
	}
	dec, err := core.ParseDecimal128("12345.6789")
	if err != nil {
		t.Fatal(err)
	}
	negInf := core.Decimal128Infinity(true)
	doc := core.Document{
		{Key: "double", Value: core.Value{Kind: core.KindDouble, Double: -123.5}},
		{Key: "nan", Value: core.Value{Kind: core.KindDouble, Double: math.NaN()}},
		{Key: "str", Value: core.Value{Kind: core.KindString, Str: "héllo \x00 world"}},
		{Key: "doc", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "nested", Value: core.Value{Kind: core.KindInt64, Int64: -9}},
			{Key: "empty", Value: core.Value{Kind: core.KindDocument}},
		}}},
		{Key: "arr", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
			{Kind: core.KindInt32, Int32: 7},
			{Kind: core.KindString, Str: "x"},
			{Kind: core.KindArray, Array: []core.Value{{Kind: core.KindBool, Bool: true}}},
			{Kind: core.KindDocument, Doc: core.Document{{Key: "k", Value: core.Value{Kind: core.KindNull}}}},
		}}},
		{Key: "bin0", Value: core.Value{Kind: core.KindBinary, Subtype: 0, Bytes: []byte{1, 2, 3}}},
		{Key: "bin2", Value: core.Value{Kind: core.KindBinary, Subtype: 2, Bytes: []byte{4, 5, 6, 7}}},
		{Key: "oid", Value: core.Value{Kind: core.KindObjectIDValue, OID: oid}},
		{Key: "boolT", Value: core.Value{Kind: core.KindBool, Bool: true}},
		{Key: "boolF", Value: core.Value{Kind: core.KindBool, Bool: false}},
		{Key: "date", Value: core.Value{Kind: core.KindDateTime, TimeMs: 1700000000123}},
		{Key: "null", Value: core.Value{Kind: core.KindNull}},
		{Key: "regex", Value: core.Value{Kind: core.KindRegex, Regex: "^a.*b$", RegexOptions: "ims"}},
		{Key: "i32", Value: core.Value{Kind: core.KindInt32, Int32: -2147483648}},
		{Key: "ts", Value: core.Value{Kind: core.KindTimestamp, Timestamp: (1234 << 32) | 5678}},
		{Key: "i64", Value: core.Value{Kind: core.KindInt64, Int64: math.MinInt64}},
		{Key: "dec", Value: core.Value{Kind: core.KindDecimal128, Decimal: dec}},
		{Key: "decneg", Value: core.Value{Kind: core.KindDecimal128, Decimal: negInf}},
		{Key: "min", Value: core.Value{Kind: core.KindMinKey}},
		{Key: "max", Value: core.Value{Kind: core.KindMaxKey}},
	}
	raw, err := EncodeBSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	// Re-encode is canonical/stable.
	raw2, err := EncodeBSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, raw2) {
		t.Fatal("encode is not deterministic")
	}
	out, err := DecodeBSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != len(doc) {
		t.Fatalf("field count %d != %d", len(out), len(doc))
	}
	for i := range doc {
		if out[i].Key != doc[i].Key {
			t.Fatalf("field order/key mismatch at %d: %q != %q", i, out[i].Key, doc[i].Key)
		}
	}
	// NaN compares equal to NaN under CompareBSON, so document comparison works.
	if !bsonDocEqual(out, doc) {
		t.Fatalf("roundtrip mismatch:\n got=%+v\nwant=%+v", out, doc)
	}
	// Decoded binary and strings must not alias the input buffer.
	rawCopy := append([]byte(nil), raw...)
	out2, err := DecodeBSON(rawCopy)
	if err != nil {
		t.Fatal(err)
	}
	for i := range rawCopy {
		rawCopy[i] ^= 0xff
	}
	if !bsonDocEqual(out, out2) {
		t.Fatal("decoded document aliased input buffer")
	}
	if got, err := CanonicalizeBSON(raw); err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("canonicalize mismatch err=%v", err)
	}
}

func TestBSONMalformedCorpus(t *testing.T) {
	valid := func() []byte {
		b, err := EncodeBSON(core.Document{{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 1}}})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	// Build deep nesting.
	deep := core.Document{}
	cur := &deep
	for i := 0; i < core.MaxBSONNestingDepth+2; i++ {
		next := core.Document{}
		*cur = append(*cur, core.Field{Key: "d", Value: core.Value{Kind: core.KindDocument, Doc: next}})
		// Can't easily take address of next copy; construct recursively below.
		break
	}
	var nested core.Value
	for i := 0; i < core.MaxBSONNestingDepth+1; i++ {
		nested = core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "a", Value: nested}}}
	}
	cases := []struct {
		name string
		raw  []byte
	}{
		{"empty", nil},
		{"short", []byte{1, 2, 3, 4}},
		{"negative length", []byte{0xff, 0xff, 0xff, 0xff, 0}},
		{"too small length", []byte{4, 0, 0, 0, 0}},
		{"length exceeds buf", []byte{20, 0, 0, 0, 0}},
		{"trailing garbage", append(valid(), 0x00)},
		{"no terminator", []byte{12, 0, 0, 0, 0x10, 'a', 0, 1, 0, 0, 0, 1}},
		{"premature terminator", []byte{6, 0, 0, 0, 0, 0}},
		{"bad bool", []byte{9, 0, 0, 0, 0x08, 'b', 0, 2, 0}},
		{"unknown type", []byte{12, 0, 0, 0, 0x55, 'a', 0, 1, 0, 0, 0, 0}},
		{"deprecated undefined", []byte{8, 0, 0, 0, 0x06, 'a', 0, 0}},
		{"deprecated dbpointer", []byte{12, 0, 0, 0, 0x0C, 'a', 0, 1, 0, 0, 0, 0}},
		{"unterminated key", []byte{9, 0, 0, 0, 0x10, 'a', 1, 0, 0}},
		{"invalid utf8 key", []byte{13, 0, 0, 0, 0x10, 0xff, 0, 1, 0, 0, 0, 0, 0}},
		{"bad string length 0", []byte{12, 0, 0, 0, 0x02, 's', 0, 0, 0, 0, 0, 0}},
		{"bad string len neg", []byte{12, 0, 0, 0, 0x02, 's', 0, 0xff, 0xff, 0xff, 0xff, 0}},
		{"string missing nul", []byte{13, 0, 0, 0, 0x02, 's', 0, 2, 0, 0, 0, 'a', 'b', 0}},
		{"invalid utf8 string", []byte{10, 0, 0, 0, 0x02, 's', 0, 2, 0, 0, 0, 0xff, 0, 0}},
		{"truncated int32", []byte{10, 0, 0, 0, 0x10, 'a', 0, 1, 0, 0}},
		{"truncated double", []byte{10, 0, 0, 0, 0x01, 'a', 0, 0, 0, 0}},
		{"truncated oid", []byte{10, 0, 0, 0, 0x07, 'a', 0, 0, 0, 0}},
		{"truncated binary", []byte{10, 0, 0, 0, 0x05, 'a', 0, 5, 0, 0, 0}},
		{"bad old binary inner", []byte{15, 0, 0, 0, 0x05, 'a', 0, 8, 0, 0, 0, 2, 9, 0, 0, 0, 0}},
		{"regex unterminated", []byte{8, 0, 0, 0, 0x0B, 'r', 0, 'a', 0}},
		{"nested doc bad len", []byte{12, 0, 0, 0, 0x03, 'd', 0, 0, 0, 0, 0, 0}},
		{"nested doc trailing", []byte{14, 0, 0, 0, 0x03, 'd', 0, 5, 0, 0, 0, 0, 0, 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeBSON(tc.raw); err == nil {
				t.Fatalf("malformed input accepted: %x", tc.raw)
			}
		})
	}
	// Array with non-canonical keys rejected.
	// Construct a minimal array element with key "1".
	sub := []byte{4, 0, 0, 0, 0x10, '1', 0, 1, 0, 0, 0, 0}
	outer := make([]byte, 4)
	outer = append(outer, 0x04, 'a', 0)
	outer = append(outer, sub...)
	outer = append(outer, 0)
	outer[0] = byte(len(outer))
	if _, err := DecodeBSON(outer); err == nil {
		t.Fatal("array with non-canonical index key accepted")
	}
	// Depth limit on encode/decode.
	if _, err := EncodeBSON(core.Document{{Key: "x", Value: nested}}); err == nil {
		t.Fatal("deeply nested document encoded")
	}
	// Encode rejects deprecated/unknown kind and embedded NUL field names.
	if _, err := EncodeBSON(core.Document{{Key: "a\x00b", Value: core.Value{Kind: core.KindNull}}}); err == nil {
		t.Fatal("field name with NUL encoded")
	}
	if _, err := EncodeBSON(core.Document{{Key: "s", Value: core.Value{Kind: core.KindString, Str: "\xff"}}}); err == nil {
		t.Fatal("invalid UTF-8 string encoded")
	}
	if _, err := EncodeBSON(core.Document{{Key: "r", Value: core.Value{Kind: core.KindRegex, Regex: "a\x00b"}}}); err == nil {
		t.Fatal("regex with NUL encoded")
	}
	_ = deep
}

func TestBSONSizeLimitBeforeAllocation(t *testing.T) {
	// Forged declared length > MaxBSONBytes on a tiny buffer must fail with a
	// validation error before allocating the declared size.
	forged := make([]byte, 8)
	forged[0] = 0x01
	forged[1] = 0x00
	forged[2] = 0x00
	forged[3] = 0x10 // 1<<28 + 1
	_, err := DecodeBSON(forged)
	if err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("forged oversize err=%v want KindValidation", err)
	}
	// Encode limit enforced.
	big := core.Value{Kind: core.KindString, Str: strings.Repeat("x", 200)}
	if _, err := EncodeBSONWithLimit(core.Document{{Key: "s", Value: big}}, 100); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("encode limit err=%v", err)
	}
	if _, err := EncodeBSON(core.Document{{Key: "s", Value: core.Value{Kind: core.KindString, Str: strings.Repeat("x", MaxBSONBytes+1)}}}); err == nil {
		t.Fatal("oversize encode accepted")
	}
	// Decode custom lower limit.
	doc := core.Document{{Key: "a", Value: core.Value{Kind: core.KindString, Str: strings.Repeat("z", 50)}}}
	raw, err := EncodeBSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeBSONWithLimit(raw, 20); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("decode limit err=%v", err)
	}
	var dst core.Document
	if err := DecodeBSONInto(raw, &dst); err != nil || len(dst) != 1 {
		t.Fatalf("DecodeBSONInto: dst=%+v err=%v", dst, err)
	}
	if err := DecodeBSONInto(raw, nil); err == nil {
		t.Fatal("nil destination accepted")
	}
}
