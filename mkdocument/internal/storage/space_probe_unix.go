//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package storage

import (
	"syscall"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// platformFreeSpace uses statfs(2) so the write path never spawns a subprocess.
func platformFreeSpace(path string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, core.Wrap(core.KindIO, err, "statfs %q", path)
	}
	avail := int64(st.Bavail) * int64(st.Bsize)
	if avail < 0 {
		return 0, nil
	}
	return avail, nil
}
