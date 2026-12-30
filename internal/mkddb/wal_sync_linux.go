//go:build linux

package mkddb

import (
	"os"

	"golang.org/x/sys/unix"
)

const (
	walPreallocationSupported = true
	walPreallocChunk          = int64(1 << 20)
)

func walPreallocateFile(f *os.File, from, to int64) error {
	if f == nil || to <= from {
		return nil
	}
	return unix.Fallocate(int(f.Fd()), 0, from, to-from)
}

func syncWALFileDurable(f *os.File) error {
	if f == nil {
		return nil
	}
	return unix.Fdatasync(int(f.Fd()))
}
