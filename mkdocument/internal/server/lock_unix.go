//go:build unix

package server

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// dataDirLock holds the exclusive non-blocking flock on <data_dir>/.mkdocumentd.lock.
type dataDirLock struct {
	file     *os.File
	path     string
	once     sync.Once
	closeErr error
}

func acquireDataDirLock(dataDir string) (*dataDirLock, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, core.Wrap(core.KindIO, err, "create data directory %q: %v", dataDir, err)
	}
	path := filepath.Join(dataDir, ".mkdocumentd.lock")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "open data directory lock %q: %v", path, err)
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		break
	}
	if err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, &core.Error{
				Kind: core.KindConflict,
				Msg:  "data directory " + dataDir + " is already locked by another mkdocumentd process",
				Details: map[string]string{
					"reason":   "data_dir_locked",
					"data_dir": dataDir,
				},
			}
		}
		return nil, core.Wrap(core.KindIO, err, "lock data directory %q: %v", dataDir, err)
	}
	return &dataDirLock{file: f, path: path}, nil
}

func (l *dataDirLock) Release() error {
	if l == nil {
		return nil
	}
	l.once.Do(func() {
		var err error
		for {
			err = syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			break
		}
		if cerr := l.file.Close(); cerr != nil && err == nil {
			err = cerr
		}
		if err != nil {
			l.closeErr = core.Wrap(core.KindIO, err, "release data directory lock %q: %v", l.path, err)
		}
	})
	return l.closeErr
}
