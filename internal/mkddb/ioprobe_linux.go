//go:build linux

package mkddb

import (
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

func ioUringProbe() bool {
	var params iouParams
	r1, _, errno := syscall.Syscall(iouSysSetup, 2, uintptr(unsafe.Pointer(&params)), 0)
	if errno != 0 {
		return false
	}
	_ = syscall.Close(int(r1))
	return params.SqEntries > 0 && params.CqEntries > 0
}

func directIOProbe(dir string) bool {
	if dir == "" {
		return false
	}
	probe := filepath.Join(dir, ".directio_probe")
	f, err := os.OpenFile(probe, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return false
	}
	_ = f.Truncate(4096)
	_ = f.Close()
	defer os.Remove(probe)
	fd, err := syscall.Open(probe, syscall.O_RDONLY|syscall.O_DIRECT, 0)
	if err != nil {
		return false
	}
	_ = syscall.Close(fd)
	return true
}

const indexPrefetchEnabled = true

// Coalesce nearby mapped pages into bounded read-ahead windows. On a cold
// multi-point probe, preadv pulls runs of adjacent pages into the page cache
// together. Independent windows first receive WILLNEED, so their reads can
// proceed concurrently in the kernel.
func prefetchIndexPages(data []byte, file *os.File, offsets []int64, batch bool) {
	pageSize := int64(os.Getpagesize())
	slices.Sort(offsets)
	type run struct{ start, end int64 }
	var stack [16]run
	runs := stack[:0]
	for i := 0; i < len(offsets); {
		start := offsets[i]
		end := start + pageSize
		i++
		for i < len(offsets) && offsets[i] <= end && end-start < 16*pageSize {
			end = offsets[i] + pageSize
			i++
		}
		end = min(end, int64(len(data)))
		window := data[start:end]
		_ = unix.Madvise(window, unix.MADV_WILLNEED)
		if batch && file != nil && end-start > 2*pageSize {
			runs = append(runs, run{start, end})
		}
	}
	if len(runs) == 0 {
		return
	}
	var buf []byte
	var vectors [16][]byte
	for _, run := range runs {
		// Skip the copy when the pages are already resident.
		var residency [16]byte
		window := data[run.start:run.end]
		n := int((run.end - run.start + pageSize - 1) / pageSize)
		_, _, errno := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&window[0])),
			uintptr(len(window)), uintptr(unsafe.Pointer(&residency[0])))
		runtime.KeepAlive(window)
		if errno == 0 && slices.IndexFunc(residency[:n], func(v byte) bool { return v&1 == 0 }) < 0 {
			continue
		}
		if buf == nil {
			buf = make([]byte, 16*pageSize)
		}
		for i := 0; i < n; i++ {
			lo := int64(i) * pageSize
			hi := min(lo+pageSize, run.end-run.start)
			vectors[i] = buf[lo:hi]
		}
		_, _ = unix.Preadv(int(file.Fd()), vectors[:n], run.start)
		runtime.KeepAlive(file)
	}
}

// msyncSpan flushes a page-aligned mapped span to the backing file.
func msyncSpan(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	return unix.Msync(b, unix.MS_SYNC)
}

// msyncSpanAsync schedules write-back of a mapped span without blocking.
func msyncSpanAsync(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	return unix.Msync(b, unix.MS_ASYNC)
}

func madviseRandom(b []byte) {
	if len(b) > 0 {
		_ = unix.Madvise(b, unix.MADV_RANDOM)
	}
}

func madviseSequential(b []byte) {
	if len(b) > 0 {
		_ = unix.Madvise(b, unix.MADV_SEQUENTIAL)
	}
}

func madviseWillNeed(b []byte) {
	if len(b) > 0 {
		_ = unix.Madvise(b, unix.MADV_WILLNEED)
	}
}
