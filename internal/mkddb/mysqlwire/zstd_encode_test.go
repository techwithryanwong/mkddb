package mysqlwire

import (
	"bytes"
	"fmt"
	"os/exec"
	"strings"
	"testing"
)

func TestZstdCompressedBlocks(t *testing.T) {
	var sb strings.Builder
	for i := 0; i < 600; i++ {
		fmt.Fprintf(&sb, "row-%04d|packet payload with repeated columns and checksum-%08x\n", i, i*2654435761)
	}
	data := []byte(sb.String())
	comp := zstdCompress(data)
	if len(comp) >= len(data)*3/4 {
		t.Fatalf("zstd compressed output too large: got %d want significantly below %d", len(comp), len(data))
	}
	// Check at least one compressed block was emitted.
	foundComp := false
	off := 6
	for off+3 <= len(comp) {
		hdr := uint32(comp[off]) | uint32(comp[off+1])<<8 | uint32(comp[off+2])<<16
		off += 3
		btype := (hdr >> 1) & 3
		size := int(hdr >> 3)
		if btype == zstdBlockComp {
			foundComp = true
		}
		if btype == zstdBlockRLE {
			off++
		} else {
			off += size
		}
		if hdr&1 != 0 {
			break
		}
	}
	if !foundComp {
		t.Fatal("no compressed zstd block emitted")
	}
	dec, err := zstdDecompress(comp)
	if err != nil {
		t.Fatalf("zstd roundtrip decode: %v", err)
	}
	if !bytes.Equal(dec, data) {
		t.Fatalf("zstd roundtrip mismatch len got=%d want=%d", len(dec), len(data))
	}

	// Multi-block (>128KiB) payload with mixed compressed/raw regions.
	big := make([]byte, 0, 300*1024)
	for i := 0; i < 4000; i++ {
		big = append(big, []byte(fmt.Sprintf("{\"id\":%d,\"name\":\"item-%d\",\"blob\":\"abcabcabcabc\"}\n", i, i%17))...)
	}
	compBig := zstdCompress(big)
	if len(compBig) >= len(big)*3/4 {
		t.Fatalf("multi-block compression too large: got %d want below %d", len(compBig), len(big))
	}
	decBig, err := zstdDecompress(compBig)
	if err != nil {
		t.Fatalf("multi-block decode: %v", err)
	}
	if !bytes.Equal(decBig, big) {
		t.Fatalf("multi-block mismatch got=%d want=%d", len(decBig), len(big))
	}

	// Edge inputs.
	for _, in := range [][]byte{{}, {1}, {}, []byte("abcabcabcabcabcabc"), bytes.Repeat([]byte{7}, 200)} {
		c := zstdCompress(in)
		got, err := zstdDecompress(c)
		if err != nil {
			t.Fatalf("edge decode %q: %v", in, err)
		}
		if !bytes.Equal(got, in) {
			t.Fatalf("edge mismatch: got %q want %q", got, in)
		}
	}

	// Validate the compressed frame with the external reference zstd CLI when present.
	if path, err := exec.LookPath("zstd"); err == nil {
		cmd := exec.Command(path, "-d", "-c")
		cmd.Stdin = bytes.NewReader(comp)
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("external zstd failed to decode compressed frame: %v", err)
		}
		if !bytes.Equal(out, data) {
			t.Fatalf("external zstd output mismatch len got=%d want=%d", len(out), len(data))
		}
	}
}
