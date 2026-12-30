//go:build !linux

package mkddb

import "os"

const indexPrefetchEnabled = false

func prefetchIndexPages([]byte, *os.File, []int64, bool) {}

// ioUringFsync is unavailable on non-Linux platforms; callers fall back to
// os.File.Sync.
func ioUringFsync(fd int) (bool, error) { return false, nil }
