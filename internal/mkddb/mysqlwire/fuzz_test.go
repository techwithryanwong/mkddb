package mysqlwire

import (
	"bytes"
	"testing"
)

func FuzzZstdDecode(f *testing.F) {
	samples := [][]byte{
		nil,
		[]byte("a"),
		bytes.Repeat([]byte("abcd"), 500),
		[]byte("row-0001|payload|row-0002|payload|row-0003|payload|"),
	}
	for _, s := range samples {
		f.Add(zstdCompress(s))
	}
	// Hand-crafted malicious/edge frames.
	f.Add([]byte{0x28, 0xB5, 0x2F, 0xFD, 0x00, 0x38, 0x01, 0x00, 0x00})
	f.Add([]byte{0x28, 0xB5, 0x2F, 0xFD, 0x00, 0x38, 0x02, 0x00, 0x00, 0x00})
	f.Add([]byte{0x28, 0xB5, 0x2F, 0xFD, 0x00, 0x38, 0xFF, 0xFF, 0xFF})
	f.Fuzz(func(t *testing.T, data []byte) {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("zstd decoder panicked on %q: %v", data, r)
			}
		}()
		if len(data) > 1<<20 {
			return
		}
		_, _ = zstdFullDecompress(data)
	})
}

func FuzzZstdRoundTrip(f *testing.F) {
	f.Add([]byte("hello world"))
	f.Add(bytes.Repeat([]byte("row"), 100))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 200*1024 {
			return
		}
		comp := zstdCompress(data)
		got, err := zstdFullDecompress(comp)
		if err != nil {
			t.Fatalf("roundtrip decode failed: %v", err)
		}
		if !bytes.Equal(got, data) {
			t.Fatalf("roundtrip mismatch: got %d bytes want %d", len(got), len(data))
		}
	})
}
