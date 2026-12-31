package timeseries

import (
	"math"
	"math/rand"
	"reflect"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestTimestampsRoundTripAndRandomAccess(t *testing.T) {
	// Regular 10s cadence with occasional jitter, across several blocks.
	var ts []int64
	base := int64(1700000000000)
	for i := 0; i < 300; i++ {
		base += 10000
		if i%37 == 0 {
			base += 37
		}
		ts = append(ts, base)
	}
	// Add extreme values in a separate sequence to exercise 64-bit fallback.
	extreme := []int64{math.MinInt64, math.MaxInt64, 0, -1, 1, math.MinInt64, math.MaxInt64}
	var out []byte
	EncodeTimestamps(ts, &out)
	got, err := DecodeTimestamps(out, len(ts))
	if err != nil || !reflect.DeepEqual(got, ts) {
		t.Fatalf("roundtrip failed: err=%v equal=%v", err, reflect.DeepEqual(got, ts))
	}
	for _, idx := range []int{0, 1, 2, 127, 128, 129, 255, 256, 257, 299} {
		v, err := DecodeTimestampsAt(out, len(ts), idx)
		if err != nil || v != ts[idx] {
			t.Fatalf("DecodeTimestampsAt(%d)=%d err=%v want %d", idx, v, err, ts[idx])
		}
	}
	var outExt []byte
	EncodeTimestamps(extreme, &outExt)
	gotExt, err := DecodeTimestamps(outExt, len(extreme))
	if err != nil || !reflect.DeepEqual(gotExt, extreme) {
		t.Fatalf("extreme timestamp roundtrip failed: %v %v", gotExt, err)
	}
	// Empty and boundary lengths.
	for _, n := range []int{0, 1, 2, 3, 127, 128, 129} {
		src := make([]int64, n)
		for i := range src {
			src[i] = int64(i)*3 + 7
		}
		var b []byte
		EncodeTimestamps(src, &b)
		got, err := DecodeTimestamps(b, n)
		if err != nil || (n > 0 && !reflect.DeepEqual(got, src)) || (n == 0 && len(got) != 0) {
			t.Fatalf("count %d roundtrip failed: err=%v got=%v", n, err, got)
		}
	}
}

func TestFloatsExactBitPatternsAndRandomAccess(t *testing.T) {
	special := []float64{
		0, math.Copysign(0, -1), 1, -1, math.Inf(1), math.Inf(-1),
		math.SmallestNonzeroFloat64, math.MaxFloat64, -math.MaxFloat64,
		math.Float64frombits(0x7ff8000000000001), // quiet NaN payload
		math.Float64frombits(0x7ff0000000000001), // signaling NaN payload
		math.Float64frombits(0xfff8deadbeefcafe), // negative NaN payload
		1.5, 1.5, 1.5, 1.5000000000000002,
	}
	// Fill across multiple blocks with random bit patterns.
	r := rand.New(rand.NewSource(42))
	var vals []float64
	vals = append(vals, special...)
	for len(vals) < 300 {
		vals = append(vals, math.Float64frombits(r.Uint64()))
	}
	var out []byte
	EncodeFloats(vals, &out)
	got, err := DecodeFloats(out, len(vals))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(vals) {
		t.Fatalf("count %d != %d", len(got), len(vals))
	}
	for i := range vals {
		if math.Float64bits(got[i]) != math.Float64bits(vals[i]) {
			t.Fatalf("bit mismatch at %d: got %016x want %016x", i, math.Float64bits(got[i]), math.Float64bits(vals[i]))
		}
	}
	for _, idx := range []int{0, 1, 5, 10, 11, 12, 13, 14, 15, 127, 128, 200, 299} {
		v, err := DecodeFloatsAt(out, len(vals), idx)
		if err != nil || math.Float64bits(v) != math.Float64bits(vals[idx]) {
			t.Fatalf("DecodeFloatsAt(%d) err=%v bits=%016x want %016x", idx, err, math.Float64bits(v), math.Float64bits(vals[idx]))
		}
	}
	// Alias check.
	if _, err := DecodeFloat64s(out, len(vals)); err != nil {
		t.Fatal(err)
	}
	// Empty.
	var eb []byte
	EncodeFloats(nil, &eb)
	if got, err := DecodeFloats(eb, 0); err != nil || len(got) != 0 {
		t.Fatalf("empty floats: %v %v", got, err)
	}
}

func TestInt64DeltaZigzagAndRLE(t *testing.T) {
	var vals []int64
	for i := 0; i < 300; i++ {
		vals = append(vals, int64(i*i)-1000)
	}
	vals = append(vals, math.MinInt64, math.MaxInt64, math.MinInt64, 0, -1, 1)
	var out []byte
	EncodeInt64s(vals, &out)
	got, err := DecodeInt64s(out, len(vals))
	if err != nil || !reflect.DeepEqual(got, vals) {
		t.Fatalf("int64 roundtrip failed: err=%v", err)
	}
	for _, idx := range []int{0, 1, 127, 128, len(vals) - 1} {
		v, err := DecodeInt64sAt(out, len(vals), idx)
		if err != nil || v != vals[idx] {
			t.Fatalf("int64 at %d = %d err=%v want %d", idx, v, err, vals[idx])
		}
	}
	// RLE uint64 and int64.
	u := make([]uint64, 0, 500)
	for i := 0; i < 5; i++ {
		for j := 0; j < 100; j++ {
			u = append(u, uint64(i)*1000+7)
		}
	}
	var ru []byte
	EncodeRLEUint64(u, &ru)
	if len(ru) > 64 {
		t.Fatalf("RLE uint64 did not compress runs: %d bytes", len(ru))
	}
	gotU, err := DecodeRLEUint64(ru, len(u))
	if err != nil || !reflect.DeepEqual(gotU, u) {
		t.Fatalf("RLE uint64 roundtrip failed: %v", err)
	}
	for _, idx := range []int{0, 99, 100, 250, 499} {
		v, err := DecodeRLEUint64At(ru, len(u), idx)
		if err != nil || v != u[idx] {
			t.Fatalf("RLE at %d = %d err=%v want %d", idx, v, err, u[idx])
		}
	}
	iv := []int64{-5, -5, -5, 0, 0, 999, 999, 999, 999}
	var ri []byte
	EncodeRLEInt64(iv, &ri)
	gotI, err := DecodeRLEInt64(ri, len(iv))
	if err != nil || !reflect.DeepEqual(gotI, iv) {
		t.Fatalf("RLE int64 roundtrip failed: %v", err)
	}
}

func TestCompressionRatioTypicalMetricsFixture(t *testing.T) {
	const n = 1024
	ts := make([]int64, n)
	vals := make([]float64, n)
	base := int64(1700000000000)
	for i := 0; i < n; i++ {
		ts[i] = base + int64(i)*10000
		// Typical gauge: quantized, mostly constant with step changes.
		vals[i] = 20.0 + float64((i/16)%10)*0.5
	}
	var encTS, encVals []byte
	EncodeTimestamps(ts, &encTS)
	EncodeFloats(vals, &encVals)
	raw := len(ts)*8 + len(vals)*8
	compressed := len(encTS) + len(encVals)
	if compressed*5 > raw {
		t.Fatalf("compression ratio %.2fx < 5x (raw=%d compressed=%d ts=%d vals=%d)",
			float64(raw)/float64(compressed), raw, compressed, len(encTS), len(encVals))
	}
	// Also check roundtrip under ratio fixture.
	gotTS, _ := DecodeTimestamps(encTS, n)
	gotVals, _ := DecodeFloats(encVals, n)
	if !reflect.DeepEqual(gotTS, ts) || !reflect.DeepEqual(gotVals, vals) {
		t.Fatal("fixture roundtrip mismatch")
	}
	// Constant float column compresses dramatically.
	constVals := make([]float64, n)
	for i := range constVals {
		constVals[i] = 42.25
	}
	var encConst []byte
	EncodeFloats(constVals, &encConst)
	if len(encConst)*20 > len(constVals)*8 {
		t.Fatalf("constant float column ratio too low: %d bytes for %d values", len(encConst), len(constVals))
	}
}

func TestCompressionMalformedInputErrors(t *testing.T) {
	var tsOut []byte
	EncodeTimestamps([]int64{1, 2, 3, 4, 5}, &tsOut)
	for cut := 0; cut < len(tsOut); cut++ {
		if _, err := DecodeTimestamps(tsOut[:cut], 5); err == nil {
			t.Fatalf("truncated timestamps cut %d accepted", cut)
		}
	}
	if _, err := DecodeTimestamps(nil, 1); err == nil {
		t.Fatal("empty timestamps for count 1 accepted")
	}
	if _, err := DecodeTimestamps(nil, -1); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("negative count err=%v", err)
	}
	if _, err := DecodeTimestampsAt(tsOut, 5, 5); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("out-of-range index err=%v", err)
	}
	badPrefix := []byte{0xff, 0xff, 0xff, 0x7f}
	for _, fn := range []func() error{
		func() error { _, err := DecodeTimestamps(badPrefix, 1); return err },
		func() error { _, err := DecodeFloats(badPrefix, 1); return err },
		func() error { _, err := DecodeInt64s(badPrefix, 1); return err },
	} {
		if err := fn(); !core.IsKind(err, core.KindCorrupt) {
			t.Fatalf("oversized block prefix err=%v want corrupt", err)
		}
	}
	// Invalid Gorilla window (leading 31 + sigLen 64 > 64).
	var fb []byte
	EncodeFloats([]float64{1}, &fb)
	// Build a manual block payload: 8 bytes value + bits 1,1,11111,111111.
	payload := []byte{0, 0, 0, 0, 0, 0, 0xf0, 0x3f, 0b11111111, 0b11111100}
	badFloat := append([]byte{byte(len(payload))}, payload...)
	if _, err := DecodeFloats(badFloat, 2); err == nil {
		t.Fatal("invalid float XOR window accepted")
	}
	// RLE errors.
	if _, err := DecodeRLEUint64([]byte{0, 1}, 1); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("zero RLE run err=%v", err)
	}
	if _, err := DecodeRLEUint64([]byte{5, 1}, 1); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("overlong RLE run err=%v", err)
	}
	if _, err := DecodeRLEUint64(nil, 1); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("truncated RLE err=%v", err)
	}
	if _, err := DecodeRLEUint64At([]byte{2, 7}, 2, 5); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("RLE out-of-range index err=%v", err)
	}
	// Float trailing bytes in single-value block.
	badSingle := append([]byte{9}, make([]byte, 9)...)
	if _, err := DecodeFloats(badSingle, 1); err == nil {
		t.Fatal("trailing bytes single float accepted")
	}
}

func FuzzDecodeColumns(f *testing.F) {
	var tsOut, flOut, intOut, rleOut []byte
	EncodeTimestamps([]int64{1, 2, 3, 4, 5}, &tsOut)
	EncodeFloats([]float64{1, 2, 3}, &flOut)
	EncodeInt64s([]int64{1, 2, 3}, &intOut)
	EncodeRLEUint64([]uint64{1, 1, 2}, &rleOut)
	f.Add(tsOut, flOut, intOut, rleOut)
	f.Fuzz(func(t *testing.T, a, b, c, d []byte) {
		_, _ = DecodeTimestamps(a, 10)
		_, _ = DecodeFloats(b, 10)
		_, _ = DecodeInt64s(c, 10)
		_, _ = DecodeRLEUint64(d, 10)
	})
}
