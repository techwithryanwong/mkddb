package storage

import (
	"os"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// VFS abstracts filesystem operations used by hot tiers, manifests, history,
// the node-level WAL, and locks (task M1-28, audit G9). The OS implementation is
// default; an in-memory implementation backs tests and the WASM/embedded target.
//
// Consumers must take a VFS rather than calling package os directly so the same
// storage code runs on OS, memory, and (via the browser hook below) WASM.
// Compile check for the browser target:
//
//	GOOS=js GOARCH=wasm go build ./internal/storage
type VFS interface {
	Open(name string, flag int, perm os.FileMode) (File, error)
	Create(name string) (File, error)
	Rename(oldPath, newPath string) error
	Remove(name string) error
	MkdirAll(path string, perm os.FileMode) error
	ReadDir(name string) ([]os.DirEntry, error)
	Stat(name string) (os.FileInfo, error)
	// Lock acquires an exclusive advisory lock on a lock file (blocking until
	// available) and returns an idempotent unlock func.
	Lock(name string) (func() error, error)
	// SyncDir fsyncs a directory entry (rename/create durability).
	SyncDir(name string) error
}

// File is a seekable file handle supporting pread/pwrite semantics.
type File interface {
	ReadAt(p []byte, off int64) (int, error)
	WriteAt(p []byte, off int64) (int, error)
	Sync() error
	Truncate(size int64) error
	Close() error
	Stat() (os.FileInfo, error)
}

// BrowserVFSFactory is the hook for the WASM browser storage adapter
// (OPFS/IndexedDB, implemented by M11-01). It is nil on native builds.
var BrowserVFSFactory func() (VFS, error)

// NewBrowserVFS returns the registered browser VFS, or a KindUnsupported error
// when no adapter is linked (native builds).
func NewBrowserVFS() (VFS, error) {
	if BrowserVFSFactory == nil {
		return nil, core.Newf(core.KindUnsupported, "browser VFS (OPFS/IndexedDB) is not available in this build")
	}
	return BrowserVFSFactory()
}

// DefaultVFS is the OS-backed VFS used when callers do not inject one.
var DefaultVFS VFS = OSVFS{}
