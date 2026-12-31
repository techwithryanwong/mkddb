package storage

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"io"

	"github.com/klauspost/compress/zstd"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Low-level encodings: varint, bitpacking, dictionary, RLE, delta, ZSTD wrapper,
// checksums.

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// Checksum returns the CRC32C (Castagnoli) checksum of b. The hash/crc32
// implementation uses the hardware CRC32C instruction where available.
func Checksum(b []byte) uint32 { return crc32.Checksum(b, castagnoliTable) }

// ChecksumBytes is the streaming form used by file/page helpers.
func ChecksumBytes(parts ...[]byte) uint32 {
	var c uint32
	for _, p := range parts {
		c = crc32.Update(c, castagnoliTable, p)
	}
	return c
}

var (
	zstdEncoder *zstd.Encoder
	zstdDecoder *zstd.Decoder
)

func init() {
	// Encoders/decoders are safe for concurrent use.
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err == nil {
		zstdEncoder = enc
	}
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err == nil {
		zstdDecoder = dec
	}
}

// Compress compresses b with zstd.
func Compress(b []byte) ([]byte, error) {
	if zstdEncoder == nil || zstdDecoder == nil {
		return nil, core.Newf(core.KindInternal, "zstd codec unavailable")
	}
	out := zstdEncoder.EncodeAll(b, make([]byte, 0, len(b)/2+16))
	return out, nil
}

// Decompress decompresses b into exactly rawLen bytes. Output is bounded before
// allocation so a malicious frame cannot expand past rawLen; rawLen must not be
// negative.
func Decompress(b []byte, rawLen int) ([]byte, error) {
	if rawLen < 0 {
		return nil, core.Newf(core.KindValidation, "negative decompressed length %d", rawLen)
	}
	if rawLen > MaxDecompressedBytes {
		return nil, core.Newf(core.KindValidation, "decompressed length %d exceeds limit %d", rawLen, MaxDecompressedBytes)
	}
	if zstdEncoder == nil || zstdDecoder == nil {
		return nil, core.Newf(core.KindInternal, "zstd codec unavailable")
	}
	// Stream-decode with a strict limit so a decompression bomb cannot allocate
	// more than rawLen+1 bytes.
	maxMem := uint64(rawLen) + 1
	if maxMem < 1<<20 {
		maxMem = 1 << 20
	}
	rc, err := zstd.NewReader(bytes.NewReader(b), zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxMem))
	if err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "zstd decompress: invalid stream")
	}
	defer rc.Close()
	out := make([]byte, 0, min(rawLen, 1<<20))
	buf := make([]byte, 32*1024)
	for {
		n, rerr := rc.Read(buf)
		if n > 0 {
			if len(out)+n > rawLen {
				return nil, core.Newf(core.KindCorrupt, "zstd decompressed data exceeds declared length %d", rawLen)
			}
			out = append(out, buf[:n]...)
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return nil, core.Wrap(core.KindCorrupt, rerr, "zstd decompress failed")
		}
	}
	if len(out) != rawLen {
		return nil, core.Newf(core.KindCorrupt, "zstd decompressed length %d != declared %d", len(out), rawLen)
	}
	return out, nil
}

// MaxDecompressedBytes bounds Decompress output to protect memory.
const MaxDecompressedBytes = 64 * 1024 * 1024

// WriteVarint appends uvarint v to out.
func WriteVarint(out *[]byte, v uint64) {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], v)
	*out = append(*out, buf[:n]...)
}

// ReadVarint reads a uvarint from b, returning (value, bytes consumed). It
// returns a KindCorrupt error for truncated, overlong or overflowing input.
func ReadVarint(b []byte) (uint64, int, error) {
	if len(b) == 0 {
		return 0, 0, core.Newf(core.KindCorrupt, "varint truncated: empty buffer")
	}
	v, n := binary.Uvarint(b)
	if n == 0 {
		return 0, 0, core.Newf(core.KindCorrupt, "varint truncated")
	}
	if n < 0 {
		return 0, 0, core.Newf(core.KindCorrupt, "varint overflows 64 bits")
	}
	return v, n, nil
}
