package storage

import "testing"

func TestSizeClassSelectionPicksSmallestFit(t *testing.T) {
	if got, ok := SizeClassForLen(1); !ok || got.Width != 64 {
		t.Fatalf("len 1 -> %+v ok=%v, want width 64", got, ok)
	}
	// 45 + 19 = 64 fits 64; 46 + 19 = 65 -> 256.
	if got, ok := SizeClassForLen(45); !ok || got.Width != 64 {
		t.Fatalf("len 45 -> %+v ok=%v, want width 64", got, ok)
	}
	if got, ok := SizeClassForLen(46); !ok || got.Width != 256 {
		t.Fatalf("len 46 -> %+v ok=%v, want width 256", got, ok)
	}
	if _, ok := SizeClassForLen(16 * 1024); ok {
		t.Fatal("len 16384 should not fit the hot tier")
	}
}

func TestSlotAddressIsCheapMath(t *testing.T) {
	c := SizeClass{Width: 256}
	if SlotOffset(0, c) != 4096 {
		t.Fatalf("slot 0 offset = %d", SlotOffset(0, c))
	}
	if SlotOffset(3, c) != 4096+3*256 {
		t.Fatalf("slot 3 offset = %d", SlotOffset(3, c))
	}
}

func TestMemEngineCRUD(t *testing.T) {
	m := NewMemEngine()
	_ = m.CreateCollection(DefaultCollectionOptions("users"))
	slot, err := m.Put("users", nil, []byte(`{"_id":1}`))
	if err != nil || slot != 0 {
		t.Fatalf("put: slot=%d err=%v", slot, err)
	}
	got, ok, err := m.Get("users", slot, 0)
	if err != nil || !ok || string(got) != `{"_id":1}` {
		t.Fatalf("get: %q ok=%v err=%v", got, ok, err)
	}
	deleted, err := m.Delete("users", slot)
	if err != nil || !deleted {
		t.Fatalf("delete: %v %v", deleted, err)
	}
	if _, ok, _ := m.Get("users", slot, 0); ok {
		t.Fatal("deleted doc still visible")
	}
}
