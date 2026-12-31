package protocol

import (
	"bytes"
	"compress/zlib"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Wire compression: zstd / snappy / zlib frames (Mongo OP_COMPRESSED).
// Negotiated in hello via `compression: [...]`.
//
// Compressor IDs match the MongoDB wire protocol:
//
//	0 = noop (raw/uncompressed, test seam)
//	1 = snappy
//	2 = zlib
//	3 = zstd (default)
//
// Decompress is bounded: callers pass maxOut (for OP_COMPRESSED this is the
// message uncompressedSize capped by the wire message limit). Output beyond
// maxOut is rejected before it is returned, using streaming decompressors so a
// decompression bomb cannot force a large allocation. Wire frames are untrusted
// input: malformed streams, truncated frames, length mismatches and checksum
// failures return a *core.Error (KindCorrupt for bad data, KindValidation for
// invalid arguments/unsupported compressor IDs).

// Compressor is a wire compression algorithm.
type Compressor uint8

const (
	CompNoop Compressor = iota
	CompSnappy
	CompZlib
	CompZstd
)

// String returns the MongoDB wire name for the compressor.
func (c Compressor) String() string {
	switch c {
	case CompNoop:
		return "noop"
	case CompSnappy:
		return "snappy"
	case CompZlib:
		return "zlib"
	case CompZstd:
		return "zstd"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(c))
	}
}

// Name is an alias for String.
func (c Compressor) Name() string { return c.String() }

// ID returns the wire protocol compressor ID.
func (c Compressor) ID() uint8 { return uint8(c) }

// CompressorFromID validates and converts a wire compressor ID.
func CompressorFromID(id uint8) (Compressor, error) {
	c := Compressor(id)
	if !c.Valid() {
		return 0, core.Newf(core.KindValidation, "unsupported wire compressor id %d", id)
	}
	return c, nil
}

// Valid reports whether c is a defined compressor.
func (c Compressor) Valid() bool {
	return c >= CompNoop && c <= CompZstd
}

// ParseCompressor parses a Mongo wire compression algorithm name.
func ParseCompressor(name string) (Compressor, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "noop", "none", "uncompressed":
		return CompNoop, nil
	case "snappy":
		return CompSnappy, nil
	case "zlib":
		return CompZlib, nil
	case "zstd":
		return CompZstd, nil
	default:
		return 0, core.Newf(core.KindValidation, "unsupported wire compression algorithm %q", name)
	}
}

// ParseCompression is an alias for ParseCompressor.
func ParseCompression(name string) (Compressor, error) { return ParseCompressor(name) }

// supportedCompressors lists the algorithms advertised by the server, in
// server preference order (zstd first, then snappy, then zlib). Noop is never
// advertised; it exists as an explicit uncompressed test seam.
var supportedCompressors = []Compressor{CompZstd, CompSnappy, CompZlib}

// SupportedCompressors returns the advertised compression algorithm names.
func SupportedCompressors() []string {
	out := make([]string, len(supportedCompressors))
	for i, c := range supportedCompressors {
		out[i] = c.String()
	}
	return out
}

// SupportedCompressorIDs returns the advertised compressor IDs.
func SupportedCompressorIDs() []Compressor {
	return append([]Compressor(nil), supportedCompressors...)
}

func isSupportedCompressor(c Compressor) bool {
	for _, s := range supportedCompressors {
		if c == s {
			return true
		}
	}
	return false
}

// NegotiateCompression intersects the client's `compression` hello array with
// the server-supported algorithms. The result preserves the client's
// preference order and de-duplicates entries. Unknown or unsupported algorithm
// names are ignored so newer clients remain compatible; noop is never
// returned (the server only selects a lossless compression algorithm).
func NegotiateCompression(client []string) ([]Compressor, error) {
	out := make([]Compressor, 0, len(client))
	seen := make(map[Compressor]bool)
	for _, name := range client {
		if name == "" {
			return nil, core.Newf(core.KindValidation, "compression algorithm name must not be empty")
		}
		c, err := ParseCompressor(name)
		if err != nil {
			continue
		}
		if !isSupportedCompressor(c) || seen[c] {
			continue
		}
		seen[c] = true
		out = append(out, c)
	}
	return out, nil
}

// NegotiateCompressionNames returns the negotiated algorithm names.
func NegotiateCompressionNames(client []string) ([]string, error) {
	algos, err := NegotiateCompression(client)
	if err != nil {
		return nil, err
	}
	out := make([]string, len(algos))
	for i, c := range algos {
		out[i] = c.String()
	}
	return out, nil
}

// SelectCompressor picks the first supported algorithm from the client's
// advertisement. ok is false when no common algorithm exists.
func SelectCompressor(client []string) (Compressor, bool) {
	algos, err := NegotiateCompression(client)
	if err != nil || len(algos) == 0 {
		return 0, false
	}
	return algos[0], true
}

var (
	zstdSharedMu sync.RWMutex
	zstdEnc      *zstd.Encoder
)

func init() {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err == nil {
		zstdEnc = enc
	}
}

// Compress compresses b with algo. The returned slice is owned by the caller
// and does not alias b.
func Compress(algo Compressor, b []byte) ([]byte, error) {
	if !algo.Valid() {
		return nil, core.Newf(core.KindValidation, "unsupported wire compressor id %d", uint8(algo))
	}
	switch algo {
	case CompNoop:
		return append([]byte(nil), b...), nil
	case CompSnappy:
		return snappy.Encode(nil, b), nil
	case CompZlib:
		var buf bytes.Buffer
		// Default compression level matches standard zlib; wire frames are
		// typically small and latency sensitive.
		zw := zlib.NewWriter(&buf)
		if _, err := zw.Write(b); err != nil {
			_ = zw.Close()
			return nil, core.Wrap(core.KindInternal, err, "zlib compress")
		}
		if err := zw.Close(); err != nil {
			return nil, core.Wrap(core.KindInternal, err, "zlib compress finish")
		}
		return buf.Bytes(), nil
	case CompZstd:
		zstdSharedMu.RLock()
		enc := zstdEnc
		zstdSharedMu.RUnlock()
		if enc == nil {
			return nil, core.Newf(core.KindInternal, "zstd codec unavailable")
		}
		out := enc.EncodeAll(b, make([]byte, 0, len(b)/2+16))
		return out, nil
	default:
		return nil, core.Newf(core.KindValidation, "unsupported wire compressor id %d", uint8(algo))
	}
}

// Decompress decompresses b with algo. It fails with a validation error if the
// decompressed output would exceed maxOut bytes; decompression streams through
// a fixed-size scratch buffer so a malicious frame cannot force allocation of
// its declared output size. maxOut must be non-negative.
func Decompress(algo Compressor, b []byte, maxOut int) ([]byte, error) {
	if !algo.Valid() {
		return nil, core.Newf(core.KindValidation, "unsupported wire compressor id %d", uint8(algo))
	}
	if maxOut < 0 {
		return nil, core.Newf(core.KindValidation, "max uncompressed size must be >= 0, got %d", maxOut)
	}
	if algo != CompNoop && len(b) == 0 {
		return nil, core.Newf(core.KindCorrupt, "empty %s compressed frame", algo)
	}
	switch algo {
	case CompNoop:
		if len(b) > maxOut {
			return nil, tooLargeErr(len(b), maxOut)
		}
		return append([]byte(nil), b...), nil
	case CompSnappy:
		n, err := snappy.DecodedLen(b)
		if err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "snappy decoded length")
		}
		if n > maxOut {
			return nil, tooLargeErr(n, maxOut)
		}
		// Check the frame can actually decode and output exactly n bytes. Allocate
		// only after the bounded length check.
		dst := make([]byte, n)
		out, derr := snappy.Decode(dst, b)
		if derr != nil {
			return nil, core.Wrap(core.KindCorrupt, derr, "snappy decompress")
		}
		if len(out) != n {
			return nil, core.Newf(core.KindCorrupt, "snappy decoded %d bytes, header declared %d", len(out), n)
		}
		return out, nil
	case CompZlib:
		br := bytes.NewReader(b)
		zr, err := zlib.NewReader(br)
		if err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "zlib decompress: invalid stream")
		}
		out, rerr := readBounded(zr, maxOut)
		cerr := zr.Close()
		if rerr != nil {
			return nil, rerr
		}
		if cerr != nil {
			return nil, core.Wrap(core.KindCorrupt, cerr, "zlib decompress: checksum failure")
		}
		if br.Len() != 0 {
			return nil, core.Newf(core.KindCorrupt, "zlib decompress: %d trailing bytes after stream", br.Len())
		}
		return out, nil
	case CompZstd:
		zstdSharedMu.RLock()
		encAvailable := zstdEnc != nil
		zstdSharedMu.RUnlock()
		if !encAvailable {
			return nil, core.Newf(core.KindInternal, "zstd codec unavailable")
		}
		// Stream-decode from a fresh reader combined with readBounded: the read
		// limit rejects output beyond maxOut as soon as it crosses the threshold,
		// without trusting any frame-declared content size.
		rc, err := zstd.NewReader(bytes.NewReader(b), zstd.WithDecoderConcurrency(1))
		if err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "zstd decompress: invalid stream")
		}
		defer rc.Close()
		return readBounded(rc, maxOut)
	default:
		return nil, core.Newf(core.KindValidation, "unsupported wire compressor id %d", uint8(algo))
	}
}

func tooLargeErr(n, maxOut int) error {
	return &core.Error{
		Kind: core.KindValidation,
		Msg:  fmt.Sprintf("decompressed size %d exceeds maximum %d", n, maxOut),
		Details: map[string]string{
			"size":    fmt.Sprintf("%d", n),
			"max_out": fmt.Sprintf("%d", maxOut),
		},
	}
}

// readBounded streams r into memory, refusing to grow past maxOut. It reads
// through a scratch buffer and checks the length before appending so a
// decompression bomb is cut off as soon as it crosses the limit.
func readBounded(r io.Reader, maxOut int) ([]byte, error) {
	capHint := maxOut
	if capHint > 1<<20 {
		capHint = 1 << 20
	}
	if capHint < 0 {
		capHint = 0
	}
	out := make([]byte, 0, capHint)
	var scratch [32 * 1024]byte
	for {
		n, err := r.Read(scratch[:])
		if n > 0 {
			if len(out) > maxOut-n {
				return nil, tooLargeErr(len(out)+n, maxOut)
			}
			out = append(out, scratch[:n]...)
		}
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			if err == io.ErrUnexpectedEOF {
				return nil, core.Wrap(core.KindCorrupt, err, "decompress stream truncated")
			}
			return nil, core.Wrap(core.KindCorrupt, err, "decompress failed")
		}
		if n == 0 {
			// Guard against a non-progressing reader.
			return nil, core.Newf(core.KindCorrupt, "decompress stream made no progress")
		}
	}
}
