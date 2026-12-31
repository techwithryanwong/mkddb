package storage

import (
	"bytes"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestSlotHeaderRoundTripAndValidation(t *testing.T) {
	h := SlotHeader{
		Status:        SlotLive,
		Flags:         0xA5,
		PayloadLen:    100,
		Version:       123456789,
		HistoryOffset: 0x1122334455667788,
	}
	b, err := EncodeSlotHeader(h)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != SlotHeaderBytes {
		t.Fatalf("encoded slot header length %d, want %d", len(b), SlotHeaderBytes)
	}
	if len(b) != 24 {
		t.Fatalf("encoded slot header length %d, want 24", len(b))
	}
	// Reserved bytes must be zero.
	if !bytes.Equal(b[20:24], []byte{0, 0, 0, 0}) {
		t.Fatalf("reserved bytes not zero: %x", b[20:24])
	}
	got, err := DecodeSlotHeader(b, 256)
	if err != nil {
		t.Fatal(err)
	}
	if got != h {
		t.Fatalf("decoded %+v != %+v", got, h)
	}
	// PayloadLen must not exceed width-24.
	h2 := h
	h2.PayloadLen = 233 // > 256-24=232
	b2, _ := EncodeSlotHeader(h2)
	if _, err := DecodeSlotHeader(b2, 256); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("oversize payload err=%v want corrupt", err)
	}
	// Maximum payload of 64-byte slot is 40.
	h3 := SlotHeader{Status: SlotLive, PayloadLen: 40}
	b3, _ := EncodeSlotHeader(h3)
	if _, err := DecodeSlotHeader(b3, 64); err != nil {
		t.Fatalf("exact capacity payload rejected: %v", err)
	}
	// Bad reserved field on encode.
	if _, err := EncodeSlotHeader(SlotHeader{Reserved: 1}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nonzero reserved encode err=%v", err)
	}
	// Bad status on decode.
	bad := append([]byte(nil), b...)
	bad[0] = 99
	if _, err := DecodeSlotHeader(bad, 256); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("bad status err=%v", err)
	}
	// Nonzero reserved on decode.
	bad = append([]byte(nil), b...)
	bad[23] = 1
	if _, err := DecodeSlotHeader(bad, 256); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("nonzero reserved decode err=%v", err)
	}
	// Truncated header.
	if _, err := DecodeSlotHeader(b[:23], 256); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("truncated header err=%v", err)
	}
}

func TestFileHeaderOffsetsPerDecision(t *testing.T) {
	if FileHeaderSize != 4096 {
		t.Fatalf("FileHeaderSize = %d", FileHeaderSize)
	}
	if HotMagic != "MKDHOT01" || len(HotMagic) != 8 {
		t.Fatalf("HotMagic = %q", HotMagic)
	}
	if HotHeaderMagicOff != 0 || HotHeaderWidthOff != 8 || HotHeaderSlotCnt != 16 ||
		HotHeaderFreeCur != 24 || HotHeaderEpochOff != 32 || HotHeaderCRCOff != 40 {
		t.Fatal("hot header offsets do not match pinned decision")
	}
	if SlotHeaderStatusOffset != 0 || SlotHeaderFlagsOffset != 1 || SlotHeaderPayloadLenOffset != 2 ||
		SlotHeaderVersionOffset != 4 || SlotHeaderHistoryOffsetOffset != 12 || SlotHeaderReservedOffset != 20 {
		t.Fatal("slot header offsets do not match pinned decision")
	}
}

func TestPageCRCIndexTable(t *testing.T) {
	cases := []struct {
		off, length int64
		first, last int64
	}{
		{0, 0, 0, -1},
		{0, 1, 0, 0},
		{0, 4096, 0, 0},
		{0, 4097, 0, 1},
		{4095, 1, 0, 0},
		{4095, 2, 0, 1},
		{4096, 1, 1, 1},
		{4096, 4096, 1, 1},
		{8192, 1, 2, 2},
		{4096 + 24, 64 - 24, 1, 1},
	}
	for _, tc := range cases {
		f, l := PageCRCIndex(tc.off, tc.length)
		if f != tc.first || l != tc.last {
			t.Errorf("PageCRCIndex(%d,%d)=(%d,%d), want (%d,%d)", tc.off, tc.length, f, l, tc.first, tc.last)
		}
	}
	if PageCount(0) != 0 || PageCount(1) != 1 || PageCount(4096) != 1 || PageCount(4097) != 2 {
		t.Fatal("PageCount boundary mismatch")
	}
	if SidecarSize(0) != 0 || SidecarSize(4097) != 8 {
		t.Fatal("SidecarSize mismatch")
	}
}

func TestSealPagesAndVerifyPage(t *testing.T) {
	// Two full pages plus one partial page.
	data := make([]byte, 2*PageSize+100)
	for i := range data {
		data[i] = byte(i * 31)
	}
	sidecar := SealPages(data)
	if len(sidecar) != 3*PageCRCSize {
		t.Fatalf("sidecar len %d want %d", len(sidecar), 3*PageCRCSize)
	}
	if err := VerifyPages(data, sidecar); err != nil {
		t.Fatalf("VerifyPages clean data failed: %v", err)
	}
	for p := int64(0); p < 3; p++ {
		if err := VerifyPage(data, sidecar, p); err != nil {
			t.Fatalf("VerifyPage %d failed: %v", p, err)
		}
	}
	// Corrupt one byte inside each page and ensure its page detects it.
	for p := int64(0); p < 3; p++ {
		cp := append([]byte(nil), data...)
		cp[p*PageSize] ^= 0xff
		if err := VerifyPage(cp, sidecar, p); !core.IsKind(err, core.KindCorrupt) {
			t.Fatalf("page %d corruption not detected: %v", p, err)
		}
	}
	// Slot spanning a page boundary: corrupting bytes in page 1 must be caught
	// when verifying the byte range's pages.
	off, length := int64(PageSize-24), int64(64)
	first, last := PageCRCIndex(off, length)
	if first != 0 || last != 1 {
		t.Fatalf("spanning range pages=(%d,%d), want (0,1)", first, last)
	}
	cp := append([]byte(nil), data...)
	cp[PageSize+10] ^= 0x55
	if err := VerifyPageRange(cp, sidecar, off, length); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("spanning slot corruption not detected: %v", err)
	}
	// Missing sidecar entry and corrupt sidecar entry.
	if err := VerifyPage(data, sidecar[:4], 1); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("missing sidecar entry err=%v", err)
	}
	grown, err := SealPage(nil, data, 1)
	if err != nil || len(grown) != 2*PageCRCSize {
		t.Fatalf("SealPage grow len=%d err=%v", len(grown), err)
	}
	if err := VerifyPage(data, grown, 1); err != nil {
		t.Fatalf("SealPage CRC invalid: %v", err)
	}
	reb := RebuildPageCRCs(data)
	if !bytes.Equal(reb, sidecar) {
		t.Fatal("RebuildPageCRCs differs from SealPages")
	}
}

func TestSizeClassForLenBoundaries(t *testing.T) {
	if Class0, ok := SizeClassForLen(40); !ok || Class0.Width != 64 {
		t.Fatalf("40-byte payload class=%+v ok=%v", Class0, ok)
	}
	if _, ok := SizeClassForLen(64 - 24 + 1); !ok {
		t.Fatal("41-byte payload should fit")
	}
	if cl, _ := SizeClassForLen(64 - 24 + 1); cl.Width != 256 {
		t.Fatalf("41-byte payload got width %d", cl.Width)
	}
	if cl, ok := SizeClassForLen(32768 - 24); !ok || cl.Width != 32768 {
		t.Fatalf("max payload class=%+v ok=%v", cl, ok)
	}
	if _, ok := SizeClassForLen(32768 - 23); ok {
		t.Fatal("over-max payload should not fit")
	}
	if _, ok := SizeClassForLen(-1); ok {
		t.Fatal("negative length should not fit")
	}
}
