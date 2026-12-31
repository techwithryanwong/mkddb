package storage

import (
	"bytes"
	"math"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestChecksumCRC32CKnownVectors(t *testing.T) {
	if got := Checksum([]byte("123456789")); got != 0xe3069283 {
		t.Fatalf("CRC32C(\"123456789\") = %#x, want 0xe3069283", got)
	}
	if got := Checksum(nil); got != 0 {
		t.Fatalf("CRC32C(empty) = %#x, want 0", got)
	}
	if got := ChecksumBytes([]byte("1234"), []byte("56789")); got != Checksum([]byte("123456789")) {
		t.Fatalf("ChecksumBytes mismatch: %#x", got)
	}
}

func TestVarintRoundTripAndTruncation(t *testing.T) {
	values := []uint64{0, 1, 2, 127, 128, 16383, 16384, 1<<32 - 1, math.MaxUint64}
	for _, v := range values {
		var b []byte
		WriteVarint(&b, v)
		got, n, err := ReadVarint(b)
		if err != nil || n != len(b) || got != v {
			t.Fatalf("varint %d: got=%d n=%d len=%d err=%v", v, got, n, len(b), err)
		}
	}
	if _, _, err := ReadVarint(nil); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("empty varint err=%v want corrupt", err)
	}
	// Truncated multi-byte varint.
	var b []byte
	WriteVarint(&b, math.MaxUint64)
	for i := 1; i < len(b); i++ {
		if _, _, err := ReadVarint(b[:i]); !core.IsKind(err, core.KindCorrupt) {
			t.Fatalf("truncated varint prefix %d err=%v", i, err)
		}
	}
	// Overflow encoding (11 continuation bytes).
	overflow := bytes.Repeat([]byte{0x80}, 10)
	overflow = append(overflow, 0x01)
	if _, _, err := ReadVarint(overflow); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("overflow varint err=%v want corrupt", err)
	}
}

func FuzzReadVarint(f *testing.F) {
	f.Add([]byte{0})
	f.Add([]byte{1, 2, 3})
	f.Add(bytes.Repeat([]byte{0xff}, 10))
	f.Fuzz(func(t *testing.T, b []byte) {
		v, n, err := ReadVarint(b)
		if err == nil {
			if n <= 0 || n > len(b) {
				t.Fatalf("bad consumed n=%d for len %d", n, len(b))
			}
			var re []byte
			WriteVarint(&re, v)
			got, n2, err2 := ReadVarint(re)
			if err2 != nil || n2 != len(re) || got != v {
				t.Fatalf("roundtrip failed for %d", v)
			}
		}
	})
}

func TestCompressDecompressBounded(t *testing.T) {
	data := bytes.Repeat([]byte("mkdocument-hello-world-"), 1000)
	comp, err := Compress(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(comp) >= len(data) {
		t.Fatalf("compression did not shrink: %d >= %d", len(comp), len(data))
	}
	out, err := Decompress(comp, len(data))
	if err != nil || !bytes.Equal(out, data) {
		t.Fatalf("decompress roundtrip failed: err=%v equal=%v", err, bytes.Equal(out, data))
	}
	// Declared length too small -> error, not silently truncated.
	if _, err := Decompress(comp, len(data)-1); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("short rawLen err=%v want corrupt", err)
	}
	// Declared length larger than actual -> error.
	if _, err := Decompress(comp, len(data)+10); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("long rawLen err=%v want corrupt", err)
	}
	// Negative/invalid lengths.
	if _, err := Decompress(comp, -1); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("negative rawLen err=%v want validation", err)
	}
	if _, err := Decompress([]byte("not zstd"), 10); err == nil {
		t.Fatal("corrupt compressed input should fail")
	}
	empty, err := Compress(nil)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := Decompress(empty, 0); err != nil || len(out) != 0 {
		t.Fatalf("empty roundtrip failed: %v %v", out, err)
	}
}
