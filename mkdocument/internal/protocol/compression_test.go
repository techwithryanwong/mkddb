package protocol

import (
	"bytes"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func compressionInputs() [][]byte {
	long := make([]byte, 64*1024)
	for i := range long {
		long[i] = byte(i*31 + i/7)
	}
	return [][]byte{
		nil,
		{},
		[]byte("a"),
		[]byte("hello world"),
		bytes.Repeat([]byte("compressible data "), 200),
		long,
		{0, 0xff, 0x7f, 0x80, 1, 2, 3, 4, 5},
	}
}

func TestCompressionRoundTripAllAlgorithms(t *testing.T) {
	for _, algo := range []Compressor{CompNoop, CompSnappy, CompZlib, CompZstd} {
		algo := algo
		t.Run(algo.String(), func(t *testing.T) {
			for i, in := range compressionInputs() {
				comp, err := Compress(algo, in)
				if err != nil {
					t.Fatalf("input %d: Compress: %v", i, err)
				}
				// Compress must not alias its input.
				if len(in) > 0 && len(comp) == len(in) && &comp[0] == &in[0] {
					t.Fatal("compressed output aliases input")
				}
				if algo == CompNoop {
					if !bytes.Equal(comp, in) {
						t.Fatalf("noop compress changed data")
					}
				}
				// A generous maxOut allows the exact round-trip.
				out, err := Decompress(algo, comp, len(in))
				if err != nil {
					t.Fatalf("input %d: Decompress: %v", i, err)
				}
				if !bytes.Equal(out, in) {
					t.Fatalf("input %d: round trip mismatch: got %d bytes want %d", i, len(out), len(in))
				}
				// Decompress must not alias the compressed buffer.
				if len(out) > 0 && len(comp) == len(out) && &out[0] == &comp[0] {
					t.Fatal("decompressed output aliases compressed input")
				}
				// Exact maximum succeeds.
				if _, err := Decompress(algo, comp, len(in)); err != nil {
					t.Fatalf("input %d: Decompress at exact maxOut: %v", i, err)
				}
				// One byte under the output length is rejected for non-empty output.
				if len(in) > 0 {
					if _, err := Decompress(algo, comp, len(in)-1); !core.IsKind(err, core.KindValidation) {
						t.Fatalf("input %d: Decompress over limit err=%v, want KindValidation", i, err)
					}
				}
			}
		})
	}
}

func TestCompressionDecompressionBombRejected(t *testing.T) {
	// 8 MiB of zeros compresses tiny; every algorithm must refuse to expand it
	// past maxOut instead of allocating the full bomb output.
	bomb := make([]byte, 8<<20)
	for _, algo := range []Compressor{CompNoop, CompSnappy, CompZlib, CompZstd} {
		comp, err := Compress(algo, bomb)
		if err != nil {
			t.Fatalf("%s compress bomb: %v", algo, err)
		}
		const maxOut = 4096
		out, err := Decompress(algo, comp, maxOut)
		if err == nil {
			t.Fatalf("%s expanded bomb into %d bytes with maxOut=%d", algo, len(out), maxOut)
		}
		if !core.IsKind(err, core.KindValidation) {
			t.Fatalf("%s bomb err=%v kind=%v want validation", algo, err, core.KindOf(err))
		}
		// Small limit below a single input byte also rejects.
		if _, err := Decompress(algo, comp, 0); err == nil {
			t.Fatalf("%s expanded bomb with maxOut=0", algo)
		}
	}
	// A legitimate payload at the boundary (not over) still decodes.
	payload := bytes.Repeat([]byte("ok"), 128)
	for _, algo := range []Compressor{CompSnappy, CompZlib, CompZstd} {
		comp, err := Compress(algo, payload)
		if err != nil {
			t.Fatal(err)
		}
		out, err := Decompress(algo, comp, len(payload))
		if err != nil || !bytes.Equal(out, payload) {
			t.Fatalf("%s boundary decode: %v", algo, err)
		}
		if _, err := Decompress(algo, comp, len(payload)-1); err == nil {
			t.Fatalf("%s boundary accepted 1 byte short", algo)
		}
	}
}

func TestCompressionMalformedInputs(t *testing.T) {
	valid := make(map[Compressor][]byte)
	for _, algo := range []Compressor{CompSnappy, CompZlib, CompZstd} {
		b, err := Compress(algo, bytes.Repeat([]byte("malformed test payload "), 16))
		if err != nil {
			t.Fatal(err)
		}
		valid[algo] = b
	}
	for _, algo := range []Compressor{CompSnappy, CompZlib, CompZstd} {
		cases := [][]byte{
			nil,
			{},
			[]byte("not compressed"),
			{0xff, 0xff, 0xff, 0xff},
			valid[algo][:len(valid[algo])/2],
		}
		for i, bad := range cases {
			out, err := Decompress(algo, bad, 1<<20)
			if err == nil {
				t.Fatalf("%s malformed case %d accepted (%d bytes)", algo, i, len(out))
			}
			if !core.IsKind(err, core.KindCorrupt) && !core.IsKind(err, core.KindValidation) {
				t.Fatalf("%s malformed case %d wrong kind: %v", algo, i, err)
			}
		}
	}
	// Corrupt the compressed body of a valid frame (truncated + trailing garbage).
	z := valid[CompZlib]
	z = append(append([]byte(nil), z[:len(z)-1]...), 0x00)
	if _, err := Decompress(CompZlib, z, 1<<20); err == nil {
		t.Fatal("zlib corrupted trailer accepted")
	}
	// Appending garbage to a complete frame must not be silently ignored.
	for _, algo := range []Compressor{CompSnappy, CompZlib, CompZstd} {
		withGarbage := append(append([]byte(nil), valid[algo]...), 0x00)
		if out, err := Decompress(algo, withGarbage, 1<<20); err == nil {
			t.Errorf("%s accepted trailing zero (%d bytes out)", algo, len(out))
		}
	}
	// Unknown compressor and negative limits.
	if _, err := Compress(Compressor(99), []byte("x")); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("unknown Compress err=%v", err)
	}
	if _, err := Decompress(Compressor(99), []byte("x"), 10); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("unknown Decompress err=%v", err)
	}
	if _, err := Decompress(CompNoop, []byte("x"), -1); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("negative maxOut err=%v", err)
	}
}

func TestCompressorNamesIDsAndNegotiation(t *testing.T) {
	if CompNoop.ID() != 0 || CompSnappy.ID() != 1 || CompZlib.ID() != 2 || CompZstd.ID() != 3 {
		t.Fatalf("compressor IDs do not match wire mapping")
	}
	for _, c := range []Compressor{CompNoop, CompSnappy, CompZlib, CompZstd} {
		parsed, err := ParseCompressor(c.String())
		if err != nil || parsed != c {
			t.Fatalf("ParseCompressor(%q)=%v,%v want %v", c.String(), parsed, err, c)
		}
		wid, err := CompressorFromID(c.ID())
		if err != nil || wid != c {
			t.Fatalf("CompressorFromID(%d)=%v,%v", c.ID(), wid, err)
		}
	}
	if _, err := ParseCompressor("bogus"); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("ParseCompressor(bogus) err=%v", err)
	}
	if _, err := CompressorFromID(4); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("CompressorFromID(4) err=%v", err)
	}
	if got := SupportedCompressors(); len(got) == 0 || got[0] != "zstd" {
		t.Fatalf("SupportedCompressors() = %v", got)
	}
	// Intersect preserves client preference order, dedups, ignores unknown/noop.
	algos, err := NegotiateCompression([]string{"zlib", "bogus", "zstd", "noop", "zlib", "snappy"})
	if err != nil {
		t.Fatal(err)
	}
	want := []Compressor{CompZlib, CompZstd, CompSnappy}
	if len(algos) != len(want) {
		t.Fatalf("negotiaged %v want %v", algos, want)
	}
	for i := range want {
		if algos[i] != want[i] {
			t.Fatalf("negotiaged[%d]=%v want %v", i, algos[i], want[i])
		}
	}
	if _, err := NegotiateCompression([]string{""}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty algorithm name err=%v", err)
	}
	if sel, ok := SelectCompressor([]string{"snappy", "zstd"}); !ok || sel != CompSnappy {
		t.Fatalf("SelectCompressor = %v,%v", sel, ok)
	}
	if _, ok := SelectCompressor([]string{"bogus"}); ok {
		t.Fatal("SelectCompressor accepted only unsupported algorithms")
	}
	names, err := NegotiateCompressionNames([]string{"zstd", "snappy", "zlib"})
	if err != nil || strings.Join(names, ",") != "zstd,snappy,zlib" {
		t.Fatalf("NegotiateCompressionNames = %v,%v", names, err)
	}
}

func FuzzDecompress(f *testing.F) {
	for _, algo := range []Compressor{CompNoop, CompSnappy, CompZlib, CompZstd} {
		for _, in := range [][]byte{{}, []byte("seed"), bytes.Repeat([]byte("abc"), 64)} {
			b, err := Compress(algo, in)
			if err == nil {
				f.Add(byte(algo), b, len(in)+8)
			}
		}
	}
	f.Add(byte(0), []byte("raw"), 100)
	f.Add(byte(3), []byte{1, 2, 3}, 0)
	f.Fuzz(func(t *testing.T, algoByte byte, data []byte, maxOut int) {
		// Bound inputs so the fuzz target stays fast.
		if len(data) > 1<<16 {
			data = data[:1<<16]
		}
		if maxOut < 0 {
			maxOut = 0
		}
		if maxOut > 1<<16 {
			maxOut = 1 << 16
		}
		algo := Compressor(algoByte)
		out, err := Decompress(algo, data, maxOut)
		if err == nil && len(out) > maxOut {
			t.Fatalf("output %d exceeds maxOut %d", len(out), maxOut)
		}
	})
}
