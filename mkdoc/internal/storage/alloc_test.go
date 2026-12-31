package storage

import (
	"math"
	"sync"
	"testing"
	"unsafe"
)

func TestArenaAlignmentGrowthAndReuse(t *testing.T) {
	a := NewArena(1)
	block := a.Alloc(7, 16)
	block[0] = 42
	for _, alignment := range []int{1, 2, 8, 64, 4096} {
		data := a.Alloc(258, alignment)
		if uintptr(unsafe.Pointer(&data[0]))%uintptr(alignment) != 0 {
			t.Fatalf("alignment %d", alignment)
		}
	}
	if block[0] != 42 {
		t.Fatal("growth invalidated prior allocation")
	}
	a.Reset()
	if n := testing.AllocsPerRun(500, func() { a.Reset(); a.Alloc(7, 16); a.Alloc(258, 8) }); n != 0 {
		t.Fatalf("%g allocations", n)
	}
	if a.Alloc(7, 16)[0] != 0 {
		t.Fatal("Reset exposed old bytes")
	}
	for _, input := range [][2]int{{-1, 1}, {1, 0}, {1, 3}, {math.MaxInt, 2}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("accepted %v", input)
				}
			}()
			a.Alloc(input[0], input[1])
		}()
	}
}

func TestBytePoolConcurrentReuse(t *testing.T) {
	var p BytePool
	var previous *byte
	var reused bool
	for range 64 {
		b := p.Acquire(101)
		address := unsafe.SliceData(b)
		reused = reused || address == previous
		previous = address
		p.Release(b)
	}
	if !reused {
		t.Fatal("pool never reused a buffer")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 1000 {
				b := p.Acquire(101)
				if len(b) != 0 || cap(b) != 128 {
					t.Errorf("unexpected buffer geometry %d/%d", len(b), cap(b))
					return
				}
				b = b[:cap(b)]
				for i, v := range b {
					if v != 0 {
						t.Error("pool exposed old contents")
						return
					}
					b[i] = 255
				}
				p.Release(b[:0])
			}
		})
	}
	wg.Wait()
	if cap(p.Acquire(1<<20+1)) != 1<<20+1 {
		t.Fatal("large buffer rounded")
	}
}
