//go:build !unix

package server

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

type dataDirLock struct{}

func acquireDataDirLock(dataDir string) (*dataDirLock, error) {
	return nil, core.Newf(core.KindUnsupported, "exclusive data directory locking (flock) is not supported on this platform")
}

func (l *dataDirLock) Release() error { return nil }
