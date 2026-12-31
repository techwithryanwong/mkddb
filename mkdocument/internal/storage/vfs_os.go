package storage

import "os"

// OSVFS is the operating-system backed VFS using pread/pwrite (ReadAt/WriteAt)
// semantics. Lock uses flock on Unix (platformLock in vfs_os_unix.go) and
// returns a deterministic KindUnsupported error elsewhere.
type OSVFS struct{}

// NewOSVFS returns the OS-backed VFS.
func NewOSVFS() *OSVFS { return &OSVFS{} }

var _ VFS = OSVFS{}

func (OSVFS) Open(name string, flag int, perm os.FileMode) (File, error) {
	f, err := os.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return f, nil
}

func (OSVFS) Create(name string) (File, error) {
	f, err := os.Create(name)
	if err != nil {
		return nil, err
	}
	return f, nil
}

func (OSVFS) Rename(oldPath, newPath string) error { return os.Rename(oldPath, newPath) }

func (OSVFS) Remove(name string) error { return os.Remove(name) }

func (OSVFS) MkdirAll(path string, perm os.FileMode) error { return os.MkdirAll(path, perm) }

func (OSVFS) ReadDir(name string) ([]os.DirEntry, error) { return os.ReadDir(name) }

func (OSVFS) Stat(name string) (os.FileInfo, error) { return os.Stat(name) }

func (OSVFS) SyncDir(name string) error {
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func (OSVFS) Lock(name string) (func() error, error) {
	return platformLock(name)
}
