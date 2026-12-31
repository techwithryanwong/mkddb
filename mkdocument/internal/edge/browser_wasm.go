//go:build js && wasm

package edge

import "github.com/techwithryanwong/mkddb/mkdocument/internal/storage"

// BrowserVFSAdapter is the OPFS/IndexedDB VFS adapter hook for js/wasm builds.
// The default build links an in-memory VFS; hosts can replace the factory with
// OPFS or IndexedDB before opening embedded databases.
type BrowserVFSAdapter struct {
	MemoryOnly bool
}

func init() {
	if storage.BrowserVFSFactory == nil {
		storage.BrowserVFSFactory = func() (storage.VFS, error) {
			return storage.NewMemVFS(), nil
		}
	}
}
