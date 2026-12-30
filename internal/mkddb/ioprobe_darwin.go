//go:build darwin

package mkddb

import "golang.org/x/sys/unix"

func ioUringProbe() bool { return false }

func directIOProbe(dir string) bool { return false }

// msyncSpan flushes a page-aligned mapped span to the backing file.
func msyncSpan(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	return unix.Msync(b, unix.MS_SYNC)
}

// msyncSpanAsync schedules write-back of a mapped span without waiting for the
// device cache drain that MS_SYNC / F_FULLFSYNC performs on APFS.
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
