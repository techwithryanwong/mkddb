package mysqlwire

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestZstdFullCompressedFrames(t *testing.T) {
	cases := []struct {
		raw, zst string
		want     []string
	}{
		{"zstd_rows.bin", "zstd_rows_l3.zst", []string{"zstd_rows.bin"}},
		{"zstd_text.bin", "zstd_text_l3_nocheck.zst", []string{"zstd_text.bin"}},
		{"zstd_mixed.bin", "zstd_mixed_l19.zst", []string{"zstd_mixed.bin"}},
		{"zstd_multiblock.bin", "zstd_multiblock_l11.zst", []string{"zstd_multiblock.bin"}},
		{"zstd_text.bin", "zstd_text_l22.zst", []string{"zstd_text.bin"}},
		{"zstd_small.bin", "zstd_small.zst", []string{"zstd_small.bin"}},
		{"", "zstd_concat.zst", []string{"zstd_small.bin", "zstd_rows.bin"}},
	}
	dir := filepath.Join("testdata")
	for _, tc := range cases {
		t.Run(tc.zst, func(t *testing.T) {
			var want []byte
			for _, n := range tc.want {
				b, err := os.ReadFile(filepath.Join(dir, n))
				if err != nil {
					t.Fatal(err)
				}
				want = append(want, b...)
			}
			comp, err := os.ReadFile(filepath.Join(dir, tc.zst))
			if err != nil {
				t.Fatal(err)
			}
			got, err := zstdDecompress(comp)
			if err != nil {
				t.Fatalf("decompress: %v", err)
			}
			if !bytes.Equal(got, want) {
				i := 0
				for i < len(got) && i < len(want) && got[i] == want[i] {
					i++
				}
				t.Fatalf("mismatch at byte %d: got len=%d want len=%d", i, len(got), len(want))
			}
		})
	}
}
