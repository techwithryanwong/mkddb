package mysqlwire

import (
	"encoding/binary"
)

const (
	zstdMagic      = 0xFD2FB528
	zstdMaxBlock   = 128 * 1024
	zstdWindowDesc = 0x38 // windowLog=17 (128 KiB), mantissa=0
	zstdBlockRaw   = 0
	zstdBlockRLE   = 1
	zstdBlockComp  = 2
	zstdBlockResv  = 3
)

// zstdCompress encodes data as a standards-compliant zstd frame using raw and
// RLE blocks. Raw/RLE blocks are valid zstd that any decoder accepts; no
// entropy coding is needed for fixed-width rows.
func zstdCompress(data []byte) []byte {
	out := make([]byte, 0, len(data)+16)
	var magic [4]byte
	binary.LittleEndian.PutUint32(magic[:], zstdMagic)
	out = append(out, magic[:]...)
	out = append(out, 0x00, zstdWindowDesc)
	if len(data) == 0 {
		out = append(out, 1, 0, 0) // last raw block size 0
		return out
	}
	off := 0
	for off < len(data) {
		end := off + zstdMaxBlock
		if end > len(data) {
			end = len(data)
		}
		chunk := data[off:end]
		last := end >= len(data)
		// RLE when every byte is identical and the block is >1 byte.
		same := len(chunk) > 1
		if same {
			for i := 1; i < len(chunk); i++ {
				if chunk[i] != chunk[0] {
					same = false
					break
				}
			}
		}
		if same {
			hdr := uint32(len(chunk))<<3 | uint32(zstdBlockRLE)<<1
			if last {
				hdr |= 1
			}
			out = append(out, byte(hdr), byte(hdr>>8), byte(hdr>>16), chunk[0])
		} else if cbody, ok := zstdEncodeCompressedBlock(chunk); ok {
			hdr := uint32(len(cbody))<<3 | uint32(zstdBlockComp)<<1
			if last {
				hdr |= 1
			}
			out = append(out, byte(hdr), byte(hdr>>8), byte(hdr>>16))
			out = append(out, cbody...)
		} else {
			hdr := uint32(len(chunk))<<3 | uint32(zstdBlockRaw)<<1
			if last {
				hdr |= 1
			}
			out = append(out, byte(hdr), byte(hdr>>8), byte(hdr>>16))
			out = append(out, chunk...)
		}
		off = end
	}
	return out
}

func zstdDecompress(data []byte) ([]byte, error) {
	return zstdFullDecompress(data)
}
