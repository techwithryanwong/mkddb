package storage

import (
	"encoding/binary"
	"hash/crc32"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// On-disk slot and page format definitions (task M1-04, pinned in
// IMPLEMENTATION_PLAN.md §0 decisions 1-2).
//
// Slot header (24 bytes, little-endian):
//
//	offset 0  status        u8   (SlotStatus)
//	offset 1  flags         u8
//	offset 2  payloadLen    u16
//	offset 4  version       u64
//	offset 12 historyOffset u64
//	offset 20 reserved      u32  (must be zero)
const (
	SlotHeaderSize = SlotHeaderBytes

	SlotHeaderStatusOffset        = 0
	SlotHeaderFlagsOffset         = 1
	SlotHeaderPayloadLenOffset    = 2
	SlotHeaderVersionOffset       = 4
	SlotHeaderHistoryOffsetOffset = 12
	SlotHeaderReservedOffset      = 20
)

// Page geometry: files are checksummed per 4 KiB page in a sidecar
// `<file>.crc` containing one little-endian CRC32C per page.
const (
	PageSize          = 4096
	PageCRCSize       = 4
	FileHeaderSize    = 4096
	HotMagic          = "MKDHOT01"
	HotHeaderMagicOff = 0
	HotHeaderWidthOff = 8
	HotHeaderSlotCnt  = 16
	HotHeaderFreeCur  = 24
	HotHeaderEpochOff = 32
	HotHeaderCRCOff   = 40
	HotHeaderCRCSpan  = 40
)

// SlotHeader is the decoded 24-byte hot-slot header.
type SlotHeader struct {
	Status        SlotStatus
	Flags         uint8
	PayloadLen    uint16
	Version       uint64
	HistoryOffset uint64
	Reserved      uint32
}

// EncodeSlotHeader validates and encodes h into a 24-byte little-endian array.
// The reserved field must be zero. PayloadLen must fit in uint16.
func EncodeSlotHeader(h SlotHeader) ([]byte, error) {
	if h.Reserved != 0 {
		return nil, core.Newf(core.KindValidation, "slot header reserved field must be zero")
	}
	if h.Status > SlotMovedToWarm {
		return nil, core.Newf(core.KindValidation, "invalid slot status %d", h.Status)
	}
	b := make([]byte, SlotHeaderBytes)
	EncodeSlotHeaderTo(b, h)
	return b, nil
}

// EncodeSlotHeaderTo writes h into dst (len(dst) must be at least 24). The
// reserved bytes are written as zero.
func EncodeSlotHeaderTo(dst []byte, h SlotHeader) {
	_ = dst[SlotHeaderBytes-1]
	dst[0] = byte(h.Status)
	dst[1] = h.Flags
	binary.LittleEndian.PutUint16(dst[2:4], h.PayloadLen)
	binary.LittleEndian.PutUint64(dst[4:12], h.Version)
	binary.LittleEndian.PutUint64(dst[12:20], h.HistoryOffset)
	binary.LittleEndian.PutUint32(dst[20:24], 0)
}

// DecodeSlotHeader decodes and validates a 24-byte slot header for a slot of
// width bytes. It returns KindCorrupt for malformed headers (short buffer,
// unknown status, nonzero reserved bytes, payload longer than width-24).
func DecodeSlotHeader(b []byte, width int) (SlotHeader, error) {
	if len(b) < SlotHeaderBytes {
		return SlotHeader{}, core.Newf(core.KindCorrupt, "slot header truncated: %d < %d bytes", len(b), SlotHeaderBytes)
	}
	var h SlotHeader
	h.Status = SlotStatus(b[0])
	h.Flags = b[1]
	h.PayloadLen = binary.LittleEndian.Uint16(b[2:4])
	h.Version = binary.LittleEndian.Uint64(b[4:12])
	h.HistoryOffset = binary.LittleEndian.Uint64(b[12:20])
	h.Reserved = binary.LittleEndian.Uint32(b[20:24])
	if h.Status > SlotMovedToWarm {
		return SlotHeader{}, core.Newf(core.KindCorrupt, "invalid slot status %d", h.Status)
	}
	if h.Reserved != 0 {
		return SlotHeader{}, core.Newf(core.KindCorrupt, "slot header reserved field is nonzero")
	}
	if width < SlotHeaderBytes {
		return SlotHeader{}, core.Newf(core.KindCorrupt, "invalid slot width %d", width)
	}
	if int(h.PayloadLen) > width-SlotHeaderBytes {
		return SlotHeader{}, core.Newf(core.KindCorrupt, "slot payload length %d exceeds capacity %d", h.PayloadLen, width-SlotHeaderBytes)
	}
	return h, nil
}

// DecodeSlotHeaderForWidth is an alias kept for callers that prefer explicit
// naming; it behaves exactly like DecodeSlotHeader.
func DecodeSlotHeaderForWidth(b []byte, width int) (SlotHeader, error) {
	return DecodeSlotHeader(b, width)
}

// PageIndex returns the 4 KiB page index containing byte offset.
func PageIndex(offset int64) int64 {
	if offset < 0 {
		return -1
	}
	return offset / PageSize
}

// PageCRCIndex returns the inclusive range [firstPage, lastPage] of 4 KiB pages
// covering the byte range [offset, offset+length). For length <= 0 it returns
// firstPage = offset/PageSize and lastPage = firstPage-1 (empty range).
func PageCRCIndex(offset, length int64) (firstPage, lastPage int64) {
	if offset < 0 {
		offset = 0
	}
	firstPage = offset / PageSize
	if length <= 0 {
		return firstPage, firstPage - 1
	}
	end := offset + length - 1
	lastPage = end / PageSize
	return firstPage, lastPage
}

// PageCount returns the number of 4 KiB pages needed for dataLen bytes.
func PageCount(dataLen int64) int64 {
	if dataLen <= 0 {
		return 0
	}
	return (dataLen + PageSize - 1) / PageSize
}

// SidecarSize returns the byte length of the `.crc` sidecar for dataLen bytes.
func SidecarSize(dataLen int64) int64 {
	return PageCount(dataLen) * PageCRCSize
}

// pageBytes returns the slice of data covering pageNo, which may be a partial
// final page. ok is false when pageNo is outside data.
func pageBytes(data []byte, pageNo int64) ([]byte, bool) {
	if pageNo < 0 {
		return nil, false
	}
	start := pageNo * PageSize
	if start >= int64(len(data)) {
		return data[len(data):], len(data) > 0 && start == int64(len(data))
	}
	end := start + PageSize
	if end > int64(len(data)) {
		end = int64(len(data))
	}
	return data[start:end], true
}

// SealPages computes the sidecar contents for data: one little-endian CRC32C
// per 4 KiB page. The final partial page is checksummed over its actual bytes.
func SealPages(data []byte) []byte {
	n := PageCount(int64(len(data)))
	out := make([]byte, n*PageCRCSize)
	for p := int64(0); p < n; p++ {
		pb, _ := pageBytes(data, p)
		binary.LittleEndian.PutUint32(out[p*PageCRCSize:(p+1)*PageCRCSize], Checksum(pb))
	}
	return out
}

// SealPage computes the CRC32C for one page of data and stores it at pageNo in
// sidecar. It grows/replaces sidecar via return value if needed.
func SealPage(sidecar []byte, data []byte, pageNo int64) ([]byte, error) {
	if pageNo < 0 {
		return nil, core.Newf(core.KindValidation, "negative page number %d", pageNo)
	}
	need := int((pageNo + 1) * PageCRCSize)
	if len(sidecar) < need {
		grown := make([]byte, need)
		copy(grown, sidecar)
		sidecar = grown
	}
	pb, ok := pageBytes(data, pageNo)
	if !ok {
		return nil, core.Newf(core.KindCorrupt, "page %d out of range for %d bytes", pageNo, len(data))
	}
	binary.LittleEndian.PutUint32(sidecar[pageNo*PageCRCSize:], Checksum(pb))
	return sidecar, nil
}

// VerifyPage verifies one page of data against its sidecar CRC entry.
func VerifyPage(data []byte, sidecar []byte, pageNo int64) error {
	if pageNo < 0 {
		return core.Newf(core.KindCorrupt, "negative page number %d", pageNo)
	}
	off := pageNo * PageCRCSize
	if off+PageCRCSize > int64(len(sidecar)) {
		return core.Newf(core.KindCorrupt, "page CRC sidecar missing entry for page %d", pageNo)
	}
	want := binary.LittleEndian.Uint32(sidecar[off : off+PageCRCSize])
	pb, ok := pageBytes(data, pageNo)
	if !ok {
		return core.Newf(core.KindCorrupt, "page %d out of range", pageNo)
	}
	got := Checksum(pb)
	if got != want {
		return &core.Error{Kind: core.KindCorrupt, Msg: "page checksum mismatch", Details: map[string]string{
			"page":     itoa64(pageNo),
			"expected": utoa32(want),
			"actual":   utoa32(got),
		}}
	}
	return nil
}

// VerifyPages verifies every page of data against sidecar. It requires the
// sidecar to have exactly one entry per page (or at least enough entries).
func VerifyPages(data []byte, sidecar []byte) error {
	n := PageCount(int64(len(data)))
	if int64(len(sidecar)) < n*PageCRCSize {
		return core.Newf(core.KindCorrupt, "page CRC sidecar too short: %d < %d", len(sidecar), n*PageCRCSize)
	}
	for p := int64(0); p < n; p++ {
		if err := VerifyPage(data, sidecar, p); err != nil {
			return err
		}
	}
	return nil
}

// RebuildPageCRCs recomputes all sidecar entries for data.
func RebuildPageCRCs(data []byte) []byte { return SealPages(data) }

// VerifyPageRange verifies only the pages covering [offset, offset+length).
func VerifyPageRange(data []byte, sidecar []byte, offset, length int64) error {
	first, last := PageCRCIndex(offset, length)
	for p := first; p <= last; p++ {
		if err := VerifyPage(data, sidecar, p); err != nil {
			return err
		}
	}
	return nil
}

// crcTable is retained for callers that need direct access.
func crcTable() *crc32.Table { return castagnoliTable }

func itoa64(v int64) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func utoa32(v uint32) string {
	if v == 0 {
		return "0"
	}
	var buf [10]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
