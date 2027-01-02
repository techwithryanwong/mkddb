package storage

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestHotTierModelGrowthReopenAndCRC(t *testing.T) {
	dir := t.TempDir()
	class := SizeClass{Width: 256}
	path := filepath.Join(dir, "hot-256.dat")
	h, err := OpenHotTier(path, class)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(17, 30))
	live := make(map[uint64][]byte)
	var allocated []uint64
	for i := 0; i < 400; i++ {
		payload := []byte(fmt.Sprintf("data %d", i))
		if i < 80 || rng.IntN(3) == 0 {
			slot, err := h.WriteSlot(nil, payload)
			if err != nil {
				t.Fatal(err)
			}
			live[slot] = payload
			allocated = append(allocated, slot)
		} else {
			slot := allocated[rng.IntN(len(allocated))]
			if _, ok := live[slot]; ok {
				if rng.IntN(2) == 0 {
					ok, err := h.DeleteSlot(slot)
					if err != nil || !ok {
						t.Fatalf("delete %d: %v %v", slot, ok, err)
					}
					delete(live, slot)
					header, err := h.ReadSlotHeader(slot)
					if err != nil || header.Status != SlotTombstone {
						t.Fatalf("tombstone: %+v %v", header, err)
					}
				} else {
					_, err := h.WriteSlotWithHeader(&slot, SlotHeader{Status: SlotLive, Version: uint64(i), HistoryOffset: 99}, payload)
					if err != nil {
						t.Fatal(err)
					}
					header, err := h.ReadSlotHeader(slot)
					if err != nil || header.Version != uint64(i) || header.HistoryOffset != 99 {
						t.Fatalf("header %+v %v", header, err)
					}
					live[slot] = payload
				}
			}
		}
		if i%35 == 0 {
			if err = h.Sync(); err != nil {
				t.Fatal(err)
			}
			if err = h.Close(); err != nil {
				t.Fatal(err)
			}
			h, err = OpenHotTier(path, class)
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range allocated {
				b, ok, err := h.ReadSlot(id)
				want, exists := live[id]
				if err != nil || ok != exists || !bytes.Equal(b, want) {
					t.Fatalf("read %d: %q %v %v", id, b, ok, err)
				}
			}
		}
	}
	defer h.Close()
	if h.capacity < 128 || h.capacity < h.cursor || h.capacity > h.cursor*2+128 {
		t.Fatalf("invalid grown capacity %d (cursor %d)", h.capacity, h.cursor)
	}
	if err = h.bitmap.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if err = h.RebuildBitmap(); err != nil {
		t.Fatal(err)
	}
	bits := make([]byte, (h.cursor+7)/8)
	if err = h.bitmap.ReadFull(bits, 0); err != nil {
		t.Fatal(err)
	}
	for _, slot := range allocated {
		if _, exists := live[slot]; exists != (bits[slot/8]&(1<<(slot%8)) != 0) {
			t.Fatalf("bitmap differs at slot %d", slot)
		}
	}
	for slot := range live {
		if err = h.data.WriteFull([]byte{255}, int64(SlotOffset(slot, class))+SlotHeaderBytes); err != nil {
			t.Fatal(err)
		}
		if _, _, err = h.ReadSlot(slot); !core.IsKind(err, core.KindCorrupt) {
			t.Fatalf("unexpected CRC error %v", err)
		}
		return
	}
	t.Fatal("model ended without a live slot")
}

func TestHotTierReclaimedSlotSurvivesReopen(t *testing.T) {
	vfs := NewMemVFS()
	if err := vfs.MkdirAll("/data", 0700); err != nil {
		t.Fatal(err)
	}
	cache := NewPageCache(8 * PageSize)
	opts := HotTierOptions{VFS: vfs, Cache: cache}
	h, err := OpenHotTier("/data/hot-32768.dat", SizeClass{32768}, opts)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte{5}, 20000)
	slot, err := h.WriteSlot(nil, payload)
	if err != nil {
		t.Fatal(err)
	}
	if s, ok, e := h.ReadSlot(slot); !ok || e != nil || !bytes.Equal(s, payload) {
		t.Fatalf("read %v %v", ok, e)
	}
	if _, err = vfs.Stat("/data/hot-32768.crc"); err != nil {
		t.Fatalf("missing normative CRC sidecar: %v", err)
	}
	revised := append([]byte(nil), payload...)
	revised[0] = 8
	if _, err = h.WriteSlot(&slot, revised); err != nil {
		t.Fatal(err)
	}
	if s, ok, e := h.ReadSlot(slot); !ok || e != nil || !bytes.Equal(s, revised) {
		t.Fatalf("cached slot update %v %v", ok, e)
	}
	if _, err = h.DeleteSlot(slot); err != nil {
		t.Fatal(err)
	}
	if err = h.ReclaimSlot(slot); err != nil {
		t.Fatal(err)
	}
	if err = h.Close(); err != nil {
		t.Fatal(err)
	}
	h, err = OpenHotTier("/data/hot-32768.dat", SizeClass{32768}, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if got, e := h.WriteSlot(nil, payload); e != nil || got != slot {
		t.Fatalf("reuse %d %v", got, e)
	}
}
