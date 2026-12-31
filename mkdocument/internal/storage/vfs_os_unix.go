//go:build unix

package storage

import (
	"os"
	"sync"
	"syscall"
)

// platformLock acquires an exclusive flock on name. The returned unlock func is
// idempotent and releases both the flock and the file descriptor.
func platformLock(name string) (func() error, error) {
	f, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		break
	}
	var once sync.Once
	var unlockErr error
	return func() error {
		once.Do(func() {
			for {
				err := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
				if err == syscall.EINTR {
					continue
				}
				if err != nil {
					unlockErr = err
				}
				break
			}
			if cerr := f.Close(); cerr != nil && unlockErr == nil {
				unlockErr = cerr
			}
		})
		return unlockErr
	}, nil
}
