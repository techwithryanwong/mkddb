//go:build !darwin

package mkddb

import "os"

const defaultOrderedWALSyncOnHost = false

// syncOrdered uses the platform's normal file sync. On Linux fsync is cheap
// (~2-3 ms) and delivers full durability, so no weaker barrier is needed.
func syncOrdered(f *os.File) error {
	if f == nil {
		return nil
	}
	return f.Sync()
}
