//go:build darwin

package mkddb

import (
	"os"
	"syscall"
)

// fBarrierFSYNC is macOS's ordered data barrier. Unlike os.File.Sync (which
// calls F_FULLFSYNC and drains the whole device write cache, ~20 ms on APFS),
// F_BARRIERFSYNC flushes the file's writes with fsync(2) and issues a device
// barrier so WAL ordering is preserved without a full-cache drain (~0.4 ms).
// A periodic F_FULLFSYNC bounds the power-loss exposure window.
const (
	fBarrierFSYNC               = 0x55
	defaultOrderedWALSyncOnHost = true
)

func syncOrdered(f *os.File) error {
	if f == nil {
		return nil
	}
	_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), fBarrierFSYNC, 0)
	if errno == 0 {
		return nil
	}
	// Filesystems without barrier support (e.g. network mounts) fall back to
	// the standard full sync so durability is never silently weakened.
	if errno == syscall.EINVAL || errno == syscall.ENOSYS || errno == syscall.EOPNOTSUPP || errno == syscall.ENOTSUP {
		return f.Sync()
	}
	return errno
}
