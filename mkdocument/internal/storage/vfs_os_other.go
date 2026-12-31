//go:build !unix

package storage

import "github.com/techwithryanwong/mkddb/mkdocument/internal/core"

func platformLock(name string) (func() error, error) {
	return nil, core.Newf(core.KindUnsupported, "file locking is not supported on this platform")
}
