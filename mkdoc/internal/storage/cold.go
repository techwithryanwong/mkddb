package storage

// Cold tier: object storage backend with local block cache.
//
// TODO(M10):
//   - ObjectStore interface: get/put/delete/list/head; impls LocalFS, S3, GCS
//   - block keys `<db>/<collection>/blocks/<block_id>.blk` (immutable objects)
//   - local cache dir with LRU eviction + pinning for active queries
//   - async upload/download with retry/backoff and checksum verification
//   - manifest records which blocks are remote; restore = download manifest + blocks
//   - prefetch based on query planner access patterns
type ObjectStore interface {
	Get(key string) ([]byte, error)
	Put(key string, bytes []byte) error
	Delete(key string) error
	List(prefix string) ([]string, error)
}

// LocalObjectStore stores objects under a local directory (also used for tests).
type LocalObjectStore struct {
	Root string
}

func (l *LocalObjectStore) Get(key string) ([]byte, error) {
	panic("TODO(M10): local object store get")
}
func (l *LocalObjectStore) Put(key string, b []byte) error {
	panic("TODO(M10): local object store put")
}
func (l *LocalObjectStore) Delete(key string) error { panic("TODO(M10): local object store delete") }
func (l *LocalObjectStore) List(prefix string) ([]string, error) {
	panic("TODO(M10): local object store list")
}
