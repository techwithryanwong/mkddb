//go:build !linux

package mkddb

import "os"

const (
	walPreallocationSupported = false
	walPreallocChunk          = int64(0)
)

func walPreallocateFile(f *os.File, from, to int64) error {
	return nil
}

func syncWALFileDurable(f *os.File) error {
	if f == nil {
		return nil
	}
	return f.Sync()
}
