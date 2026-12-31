//go:build darwin || linux

package storage

import (
	"runtime"
	"syscall"
	"testing"
)

func TestHotReadRSSPlateau(t *testing.T) {
	if testing.Short() {
		t.Skip("long hot read loop")
	}
	cache := NewPageCache(1 << 20)
	tier, err := OpenHotTier("/rss.data", SizeClass{Width: 16384}, HotTierOptions{VFS: NewMemVFS(), Cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	defer tier.Close()
	slot, err := tier.WriteSlot(nil, make([]byte, 5000))
	if err != nil {
		t.Fatal(err)
	}
	dest, scratch := make([]byte, 5000), make([]byte, PageSize)
	read := func(iterations int) {
		for range iterations {
			if _, ok, err := tier.ReadSlotInto(slot, dest, scratch); err != nil || !ok {
				t.Fatalf("read %t %v", ok, err)
			}
		}
	}
	read(1000)
	runtime.GC()
	var before, after syscall.Rusage
	if err = syscall.Getrusage(syscall.RUSAGE_SELF, &before); err != nil {
		t.Fatal(err)
	}
	read(500000)
	if err = syscall.Getrusage(syscall.RUSAGE_SELF, &after); err != nil {
		t.Fatal(err)
	}
	increase := after.Maxrss - before.Maxrss
	if runtime.GOOS == "linux" {
		increase *= 1024
	}
	if increase > 16<<20 {
		t.Fatalf("RSS grew by %d bytes after cache warmup", increase)
	}
}
