package storage

import (
	"bytes"
	"testing"
)

func TestHotReadReusesBuffers(t *testing.T) {
	cache := NewPageCache(1 << 20)
	tier, err := OpenHotTier("/hot.data", SizeClass{Width: 16384}, HotTierOptions{VFS: NewMemVFS(), Cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	defer tier.Close()
	expected := bytes.Repeat([]byte("x"), 5000)
	slot, err := tier.WriteSlot(nil, expected)
	if err != nil {
		t.Fatal(err)
	}
	dest, scratch := make([]byte, len(expected)), make([]byte, PageSize)
	if n, ok, err := tier.ReadSlotInto(slot, dest, scratch); err != nil || !ok || n != len(expected) || !bytes.Equal(dest, expected) {
		t.Fatalf("read %d %t %v", n, ok, err)
	}
	if n := testing.AllocsPerRun(100, func() {
		if _, ok, err := tier.ReadSlotInto(slot, dest, scratch); err != nil || !ok {
			t.Fatalf("cached read %t %v", ok, err)
		}
	}); n != 0 {
		t.Fatalf("cached read allocated %g times", n)
	}
}
