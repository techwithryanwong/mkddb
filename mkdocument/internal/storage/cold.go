package storage

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Cold tier: object storage backend with a local block cache (task M10-03).
//
// Design:
//   - ObjectStore is the immutable-object interface implemented by the local
//     filesystem store here and by S3/GCS adapters later (build-tagged).
//   - Block keys are slash-separated `<db>/<collection>/blocks/<block_id>.blk`
//     (any slash-separated key is accepted by the local store). Keys are
//     strictly path-validated: no absolute paths, no `.`/`..` segments, no
//     empty segments (except a trailing slash in a List prefix), no backslash,
//     control characters or NUL, bounded length.
//   - LocalObjectStore writes each object atomically: encode a checksummed
//     envelope (magic + payload length + SHA-256 + payload), write a unique
//     temp file in the destination directory, fsync, close, rename over the
//     object and fsync the directory. Get verifies the envelope checksum and
//     length, returning KindCorrupt on any mismatch.
//   - BlockCache is a byte-budget-bounded LRU cache with pinning: pinned blocks
//     are never evicted, resident bytes never exceed CapacityBytes, and Get/Pin
//     return copies so callers cannot mutate cached buffers.
//   - RetryingObjectStore / ColdClient add exponential backoff with jitter for
//     transient failures (IO/timeout/overloaded), SHA-256 verification for
//     downloads, async upload/download helpers and restore.
//
// The ObjectStore interface is intentionally tiny (get/put/delete/list) so
// remote adapters stay simple. Block checksums travel in ColdBlockRef metadata
// (persisted alongside manifest remote refs), not in the object byte stream.

// ObjectStore is an immutable object store used by the cold tier. Keys are
// slash-separated; implementations must reject traversal. Put replaces an
// existing object atomically; Delete is idempotent for missing keys; List
// returns keys in sorted order whose names start with prefix (empty prefix
// lists everything).
type ObjectStore interface {
	Get(key string) ([]byte, error)
	Put(key string, bytes []byte) error
	Delete(key string) error
	List(prefix string) ([]string, error)
}

const (
	coldObjectMagic      = "MKDCOLD1"
	coldObjectHeaderSize = 8 + 8 + sha256.Size // magic + payload length + sha256
	coldTempPrefix       = ".mkdocument-tmp-"
	// MaxColdObjectBytes bounds a single object payload (64 MiB).
	MaxColdObjectBytes = 64 << 20
	// MaxObjectKeyBytes bounds an object key / list prefix.
	MaxObjectKeyBytes = 1024
)

// ObjectChecksum returns the SHA-256 checksum of object data.
func ObjectChecksum(data []byte) [32]byte { return sha256.Sum256(data) }

// ValidateObjectKey validates an object key. Keys use forward slashes as
// separators and intentionally reject anything that could escape the store
// root or produce ambiguous listings.
func ValidateObjectKey(key string) error {
	if key == "" {
		return core.Newf(core.KindValidation, "object key must not be empty")
	}
	if len(key) > MaxObjectKeyBytes {
		return core.Newf(core.KindValidation, "object key length %d exceeds limit %d", len(key), MaxObjectKeyBytes)
	}
	if !utf8.ValidString(key) {
		return core.Newf(core.KindValidation, "object key is not valid UTF-8")
	}
	if strings.HasPrefix(key, "/") || strings.HasSuffix(key, "/") {
		return core.Newf(core.KindValidation, "object key %q must not start or end with '/'", key)
	}
	for _, seg := range strings.Split(key, "/") {
		if err := validateObjectKeySegment(seg); err != nil {
			return err
		}
	}
	return nil
}

func validateObjectKeySegment(seg string) error {
	if seg == "" {
		return core.Newf(core.KindValidation, "object key contains an empty path segment")
	}
	if seg == "." || seg == ".." {
		return core.Newf(core.KindValidation, "object key segment %q is not allowed", seg)
	}
	if len(seg) > 255 {
		return core.Newf(core.KindValidation, "object key segment length %d exceeds 255", len(seg))
	}
	if strings.ContainsAny(seg, "\\") {
		return core.Newf(core.KindValidation, "object key segment must not contain backslash")
	}
	for i := 0; i < len(seg); i++ {
		if seg[i] == 0 || seg[i] < 0x20 || seg[i] == 0x7f {
			return core.Newf(core.KindValidation, "object key contains control character")
		}
	}
	if strings.HasPrefix(seg, coldTempPrefix) {
		return core.Newf(core.KindValidation, "object key segment %q uses reserved temp prefix", seg)
	}
	return nil
}

// ValidateObjectPrefix validates a List prefix. The empty prefix is valid and
// lists every object. A trailing slash is allowed (it denotes a directory-like
// prefix such as "db/coll/").
func ValidateObjectPrefix(prefix string) error {
	if prefix == "" {
		return nil
	}
	if len(prefix) > MaxObjectKeyBytes {
		return core.Newf(core.KindValidation, "object prefix length %d exceeds limit %d", len(prefix), MaxObjectKeyBytes)
	}
	if !utf8.ValidString(prefix) {
		return core.Newf(core.KindValidation, "object prefix is not valid UTF-8")
	}
	if strings.HasPrefix(prefix, "/") {
		return core.Newf(core.KindValidation, "object prefix %q must not start with '/'", prefix)
	}
	if strings.Contains(prefix, "//") {
		return core.Newf(core.KindValidation, "object prefix %q contains an empty path segment", prefix)
	}
	trimmed := strings.TrimSuffix(prefix, "/")
	if trimmed == "" {
		return core.Newf(core.KindValidation, "object prefix %q is invalid", prefix)
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if err := validateObjectKeySegment(seg); err != nil {
			return err
		}
	}
	return nil
}

func encodeColdObject(data []byte) []byte {
	buf := make([]byte, coldObjectHeaderSize+len(data))
	copy(buf[0:8], coldObjectMagic)
	binary.LittleEndian.PutUint64(buf[8:16], uint64(len(data)))
	sum := sha256.Sum256(data)
	copy(buf[16:48], sum[:])
	copy(buf[48:], data)
	return buf
}

func decodeColdObject(raw []byte) ([]byte, error) {
	if len(raw) < coldObjectHeaderSize {
		return nil, core.Newf(core.KindCorrupt, "cold object truncated: %d < %d bytes", len(raw), coldObjectHeaderSize)
	}
	if string(raw[0:8]) != coldObjectMagic {
		return nil, core.Newf(core.KindCorrupt, "cold object magic is invalid")
	}
	declared := binary.LittleEndian.Uint64(raw[8:16])
	if declared > MaxColdObjectBytes {
		return nil, core.Newf(core.KindCorrupt, "cold object length %d exceeds limit %d", declared, MaxColdObjectBytes)
	}
	if int64(declared) != int64(len(raw)-coldObjectHeaderSize) {
		return nil, core.Newf(core.KindCorrupt, "cold object length %d does not match payload bytes %d", declared, len(raw)-coldObjectHeaderSize)
	}
	payload := raw[coldObjectHeaderSize:]
	sum := sha256.Sum256(payload)
	if !bytes.Equal(sum[:], raw[16:48]) {
		return nil, core.Newf(core.KindCorrupt, "cold object checksum mismatch")
	}
	out := make([]byte, len(payload))
	copy(out, payload)
	return out, nil
}

// LocalObjectStore stores objects under a local directory (also used for tests
// and as the cached/offline tier). Root is the directory; VFS defaults to
// DefaultVFS when nil.
type LocalObjectStore struct {
	Root string
	VFS  VFS
}

// NewLocalObjectStore creates a local store rooted at root using DefaultVFS.
func NewLocalObjectStore(root string) *LocalObjectStore {
	return &LocalObjectStore{Root: root}
}

// NewLocalObjectStoreWithVFS creates a local object store on vfs.
func NewLocalObjectStoreWithVFS(vfs VFS, root string) *LocalObjectStore {
	if vfs == nil {
		vfs = DefaultVFS
	}
	return &LocalObjectStore{Root: root, VFS: vfs}
}

func (l *LocalObjectStore) vfsOrDefault() VFS {
	if l != nil && l.VFS != nil {
		return l.VFS
	}
	return DefaultVFS
}

func (l *LocalObjectStore) cleanRoot() (string, error) {
	if l == nil || strings.TrimSpace(l.Root) == "" {
		return "", core.Newf(core.KindValidation, "local object store root must not be empty")
	}
	return filepath.Clean(l.Root), nil
}

// ObjectPath returns the filesystem path for key, validating the key and
// ensuring the joined path stays within Root.
func (l *LocalObjectStore) ObjectPath(key string) (string, error) {
	if err := ValidateObjectKey(key); err != nil {
		return "", err
	}
	root, err := l.cleanRoot()
	if err != nil {
		return "", err
	}
	full := filepath.Join(root, filepath.FromSlash(key))
	rel, rerr := filepath.Rel(root, full)
	if rerr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", core.Newf(core.KindValidation, "object key %q escapes store root", key)
	}
	return full, nil
}

var coldTempSeq atomic.Uint64

func coldWriteAt(f File, buf []byte, off int64) error {
	total := 0
	for total < len(buf) {
		n, err := f.WriteAt(buf[total:], off+int64(total))
		if n > 0 {
			total += n
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func coldReadAt(f File, buf []byte, off int64) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := f.ReadAt(buf[total:], off+int64(total))
		if n > 0 {
			total += n
		}
		if err != nil {
			if err == io.EOF && total == len(buf) {
				return total, nil
			}
			return total, err
		}
		if n == 0 {
			return total, io.ErrUnexpectedEOF
		}
	}
	return total, nil
}

func (l *LocalObjectStore) Get(key string) ([]byte, error) {
	path, err := l.ObjectPath(key)
	if err != nil {
		return nil, err
	}
	vfs := l.vfsOrDefault()
	f, err := vfs.Open(path, os.O_RDONLY, 0)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, core.Newf(core.KindNotFound, "cold object %q not found", key)
		}
		return nil, core.Wrap(core.KindIO, err, "open cold object %q", key)
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "stat cold object %q", key)
	}
	size := fi.Size()
	if size < 0 || size > MaxColdObjectBytes+coldObjectHeaderSize {
		return nil, core.Newf(core.KindCorrupt, "cold object %q has invalid size %d", key, size)
	}
	raw := make([]byte, size)
	if size > 0 {
		if _, err := coldReadAt(f, raw, 0); err != nil {
			if err == io.EOF {
				return nil, core.Newf(core.KindCorrupt, "cold object %q is truncated", key)
			}
			return nil, core.Wrap(core.KindIO, err, "read cold object %q", key)
		}
	}
	data, err := decodeColdObject(raw)
	if err != nil {
		if ce, ok := core.AsError(err); ok {
			ce.Key = key
		}
		return nil, err
	}
	return data, nil
}

func (l *LocalObjectStore) Put(key string, b []byte) error {
	path, err := l.ObjectPath(key)
	if err != nil {
		return err
	}
	if len(b) > MaxColdObjectBytes {
		return core.Newf(core.KindValidation, "cold object %q size %d exceeds limit %d", key, len(b), MaxColdObjectBytes)
	}
	vfs := l.vfsOrDefault()
	root, err := l.cleanRoot()
	if err != nil {
		return err
	}
	if err := vfs.MkdirAll(root, 0o755); err != nil {
		return core.Wrap(core.KindIO, err, "create object store root %q", root)
	}
	dir := filepath.Dir(path)
	if err := vfs.MkdirAll(dir, 0o755); err != nil {
		return core.Wrap(core.KindIO, err, "create object directory %q", dir)
	}
	raw := encodeColdObject(b)
	var tempPath string
	var tf File
	for attempt := 0; attempt < 8; attempt++ {
		seq := coldTempSeq.Add(1)
		tempPath = filepath.Join(dir, fmt.Sprintf("%s%d-%d", coldTempPrefix, os.Getpid(), seq))
		tf, err = vfs.Open(tempPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		if err == nil {
			break
		}
		if !os.IsExist(err) {
			return core.Wrap(core.KindIO, err, "create object temp file %q", tempPath)
		}
		tf = nil
	}
	if tf == nil {
		return core.Newf(core.KindIO, "could not allocate unique temp file in %q", dir)
	}
	cleanup := func() {
		_ = tf.Close()
		_ = vfs.Remove(tempPath)
	}
	if err := coldWriteAt(tf, raw, 0); err != nil {
		cleanup()
		return MapStorageError(core.Wrap(core.KindIO, err, "write cold object temp %q", tempPath))
	}
	if err := tf.Sync(); err != nil {
		cleanup()
		return MapStorageError(core.Wrap(core.KindIO, err, "sync cold object temp %q", tempPath))
	}
	if err := tf.Close(); err != nil {
		_ = vfs.Remove(tempPath)
		return core.Wrap(core.KindIO, err, "close cold object temp %q", tempPath)
	}
	if err := vfs.Rename(tempPath, path); err != nil {
		_ = vfs.Remove(tempPath)
		return core.Wrap(core.KindIO, err, "rename cold object %q", key)
	}
	if err := vfs.SyncDir(dir); err != nil {
		return core.Wrap(core.KindIO, err, "sync cold object dir %q", dir)
	}
	return nil
}

func (l *LocalObjectStore) Delete(key string) error {
	path, err := l.ObjectPath(key)
	if err != nil {
		return err
	}
	vfs := l.vfsOrDefault()
	if err := vfs.Remove(path); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return core.Wrap(core.KindIO, err, "remove cold object %q", key)
	}
	root, rerr := l.cleanRoot()
	if rerr == nil {
		_ = vfs.SyncDir(root)
	}
	return nil
}

func (l *LocalObjectStore) List(prefix string) ([]string, error) {
	if err := ValidateObjectPrefix(prefix); err != nil {
		return nil, err
	}
	root, err := l.cleanRoot()
	if err != nil {
		return nil, err
	}
	vfs := l.vfsOrDefault()
	if _, err := vfs.Stat(root); err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, core.Wrap(core.KindIO, err, "stat object store root %q", root)
	}
	var out []string
	var walk func(dir string, rel string) error
	walk = func(dir string, rel string) error {
		entries, err := vfs.ReadDir(dir)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return core.Wrap(core.KindIO, err, "read object directory %q", dir)
		}
		for _, e := range entries {
			name := e.Name()
			if e.IsDir() {
				nextRel := name
				if rel != "" {
					nextRel = rel + "/" + name
				}
				if err := walk(filepath.Join(dir, name), nextRel); err != nil {
					return err
				}
				continue
			}
			if strings.HasPrefix(name, coldTempPrefix) {
				continue
			}
			key := name
			if rel != "" {
				key = rel + "/" + name
			}
			if strings.HasPrefix(key, prefix) {
				out = append(out, key)
			}
		}
		return nil
	}
	if err := walk(root, ""); err != nil {
		return nil, err
	}
	sort.Strings(out)
	return out, nil
}

// Exists reports whether key exists in the store.
func (l *LocalObjectStore) Exists(key string) (bool, error) {
	path, err := l.ObjectPath(key)
	if err != nil {
		return false, err
	}
	if _, err := l.vfsOrDefault().Stat(path); err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, core.Wrap(core.KindIO, err, "stat cold object %q", key)
	}
	return true, nil
}

// Size returns the stored payload size of key (excluding the local envelope).
func (l *LocalObjectStore) Size(key string) (int64, error) {
	path, err := l.ObjectPath(key)
	if err != nil {
		return 0, err
	}
	fi, err := l.vfsOrDefault().Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, core.Newf(core.KindNotFound, "cold object %q not found", key)
		}
		return 0, core.Wrap(core.KindIO, err, "stat cold object %q", key)
	}
	if fi.Size() < coldObjectHeaderSize {
		return 0, core.Newf(core.KindCorrupt, "cold object %q is shorter than header", key)
	}
	return fi.Size() - coldObjectHeaderSize, nil
}

// ColdBlockRef is the manifest-side reference to an immutable cold block.
// SHA256 binds the key to the exact bytes and is verified on download/restore.
type ColdBlockRef struct {
	Key    string   `json:"key"`
	Size   int64    `json:"size"`
	SHA256 [32]byte `json:"-"`
}

// NewColdBlockRef builds a reference and checksum for key/data.
func NewColdBlockRef(key string, data []byte) ColdBlockRef {
	return ColdBlockRef{Key: key, Size: int64(len(data)), SHA256: sha256.Sum256(data)}
}

// ChecksumHex returns the lowercase hex SHA-256 checksum.
func (r ColdBlockRef) ChecksumHex() string { return hex.EncodeToString(r.SHA256[:]) }

// Verify checks that data has the size and SHA-256 recorded in r.
func (r ColdBlockRef) Verify(data []byte) error {
	if int64(len(data)) != r.Size {
		return core.Newf(core.KindCorrupt, "cold block %q size %d does not match manifest size %d", r.Key, len(data), r.Size)
	}
	sum := sha256.Sum256(data)
	if !bytes.Equal(sum[:], r.SHA256[:]) {
		return core.Newf(core.KindCorrupt, "cold block %q checksum mismatch", r.Key)
	}
	return nil
}

// Validate checks the ref key and size.
func (r ColdBlockRef) Validate() error {
	if err := ValidateObjectKey(r.Key); err != nil {
		return err
	}
	if r.Size < 0 || r.Size > MaxColdObjectBytes {
		return core.Newf(core.KindValidation, "cold block %q size %d is out of range", r.Key, r.Size)
	}
	return nil
}

// ColdManifestRef is the JSON-serializable form of ColdBlockRef stored in
// manifests / backup metadata ("remote refs").
type ColdManifestRef struct {
	Key    string `json:"key"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// ManifestRef converts r to its JSON-serializable manifest form.
func (r ColdBlockRef) ManifestRef() ColdManifestRef {
	return ColdManifestRef{Key: r.Key, Size: r.Size, SHA256: r.ChecksumHex()}
}

// BlockRef reconstructs a ColdBlockRef from a manifest entry.
func (m ColdManifestRef) BlockRef() (ColdBlockRef, error) {
	raw, err := hex.DecodeString(m.SHA256)
	if err != nil || len(raw) != sha256.Size {
		return ColdBlockRef{}, core.Newf(core.KindValidation, "cold manifest ref %q has invalid sha256", m.Key)
	}
	var r ColdBlockRef
	r.Key = m.Key
	r.Size = m.Size
	copy(r.SHA256[:], raw)
	if err := r.Validate(); err != nil {
		return ColdBlockRef{}, err
	}
	return r, nil
}

// --- bounded local block cache ---

// BlockCacheMetrics is a snapshot of block cache counters.
type BlockCacheMetrics struct {
	CapacityBytes int64
	Bytes         int64
	Entries       int
	Hits          uint64
	Misses        uint64
	Evictions     uint64
	Pins          uint64
	Unpins        uint64
	Rejected      uint64
}

type blockCacheEntry struct {
	key  string
	data []byte
	pins int
	elem *list.Element
}

// BlockCache is a byte-budget-bounded LRU cache with pinning for immutable
// cold blocks. It is safe for concurrent use; all returned slices are copies.
type BlockCache struct {
	capacityBytes int64

	mu        sync.Mutex
	entries   map[string]*blockCacheEntry
	lru       *list.List // front = most recently used
	bytes     int64
	hits      uint64
	misses    uint64
	evictions uint64
	pins      uint64
	unpins    uint64
	rejected  uint64
}

// NewBlockCache creates a block cache with the given byte budget.
func NewBlockCache(capacityBytes int64) *BlockCache {
	if capacityBytes < 0 {
		capacityBytes = 0
	}
	return &BlockCache{
		capacityBytes: capacityBytes,
		entries:       make(map[string]*blockCacheEntry),
		lru:           list.New(),
	}
}

// NewColdBlockCache is an alias for NewBlockCache.
func NewColdBlockCache(capacityBytes int64) *BlockCache { return NewBlockCache(capacityBytes) }

// CapacityBytes returns the byte budget.
func (c *BlockCache) Capacity() int64 {
	if c == nil {
		return 0
	}
	return c.capacityBytes
}

// Bytes returns the current resident byte count.
func (c *BlockCache) Bytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bytes
}

// Len returns the number of resident blocks.
func (c *BlockCache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// Get returns a copy of a cached block without loading it.
func (c *BlockCache) Get(key string) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		c.misses++
		return nil, false
	}
	c.lru.MoveToFront(e.elem)
	c.hits++
	out := make([]byte, len(e.data))
	copy(out, e.data)
	return out, true
}

// GetOrLoad returns a cached block or loads it with load and caches it
// best-effort. The loader runs without cache locks held.
func (c *BlockCache) GetOrLoad(key string, load func() ([]byte, error)) ([]byte, error) {
	if data, ok := c.Get(key); ok {
		return data, nil
	}
	if load == nil {
		return nil, core.Newf(core.KindValidation, "nil block loader")
	}
	data, err := load()
	if err != nil {
		return nil, err
	}
	_ = c.Put(key, data)
	return data, nil
}

// Put inserts or replaces a cached block, evicting unpinned LRU entries to stay
// within the byte budget. A single block larger than the capacity fails with
// KindValidation; a budget exhausted entirely by pinned blocks fails with
// KindOverloaded.
func (c *BlockCache) Put(key string, data []byte) error {
	if c == nil {
		return core.Newf(core.KindInternal, "nil block cache")
	}
	size := int64(len(data))
	if size > c.capacityBytes {
		c.mu.Lock()
		c.rejected++
		c.mu.Unlock()
		return core.Newf(core.KindValidation, "block %q size %d exceeds cache capacity %d", key, size, c.capacityBytes)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[key]; ok {
		delta := size - int64(len(e.data))
		if delta > 0 && !c.makeRoomLocked(delta, key) {
			c.rejected++
			return core.Newf(core.KindOverloaded, "block cache budget exhausted by pinned entries")
		}
		cp := make([]byte, len(data))
		copy(cp, data)
		e.data = cp
		c.bytes += delta
		c.lru.MoveToFront(e.elem)
		return nil
	}
	if !c.makeRoomLocked(size, key) {
		c.rejected++
		return core.Newf(core.KindOverloaded, "block cache budget exhausted by pinned entries")
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	e := &blockCacheEntry{key: key, data: cp}
	e.elem = c.lru.PushFront(e)
	c.entries[key] = e
	c.bytes += size
	return nil
}

// makeRoomLocked evicts unpinned LRU entries until need bytes fit. Caller holds
// c.mu.
func (c *BlockCache) makeRoomLocked(need int64, keep string) bool {
	if need > c.capacityBytes {
		return false
	}
	for c.bytes+need > c.capacityBytes {
		evicted := false
		for it := c.lru.Back(); it != nil; it = it.Prev() {
			e := it.Value.(*blockCacheEntry)
			if e.key == keep || e.pins > 0 {
				continue
			}
			c.removeLocked(e)
			c.evictions++
			evicted = true
			break
		}
		if !evicted {
			return false
		}
	}
	return true
}

func (c *BlockCache) removeLocked(e *blockCacheEntry) {
	delete(c.entries, e.key)
	c.lru.Remove(e.elem)
	c.bytes -= int64(len(e.data))
}

// Pin returns a copy of a cached block and marks it pinned so it cannot be
// evicted until a matching Unpin. Missing blocks return KindNotFound.
func (c *BlockCache) Pin(key string) ([]byte, error) {
	if c == nil {
		return nil, core.Newf(core.KindInternal, "nil block cache")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return nil, core.Newf(core.KindNotFound, "block %q is not cached", key)
	}
	e.pins++
	c.pins++
	c.lru.MoveToFront(e.elem)
	out := make([]byte, len(e.data))
	copy(out, e.data)
	return out, nil
}

// Unpin releases one pin on key (no-op if absent or unpinned).
func (c *BlockCache) Unpin(key string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[key]; ok && e.pins > 0 {
		e.pins--
		c.unpins++
	}
}

// Remove deletes key from the cache, returning whether it was resident.
func (c *BlockCache) Remove(key string) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return false
	}
	c.removeLocked(e)
	return true
}

// Delete is an alias for Remove.
func (c *BlockCache) Delete(key string) bool { return c.Remove(key) }

// Reset drops all resident entries (pins discarded).
func (c *BlockCache) Reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = make(map[string]*blockCacheEntry)
	c.lru.Init()
	c.bytes = 0
}

// Metrics returns a snapshot of cache counters.
func (c *BlockCache) Metrics() BlockCacheMetrics {
	if c == nil {
		return BlockCacheMetrics{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return BlockCacheMetrics{
		CapacityBytes: c.capacityBytes,
		Bytes:         c.bytes,
		Entries:       len(c.entries),
		Hits:          c.hits,
		Misses:        c.misses,
		Evictions:     c.evictions,
		Pins:          c.pins,
		Unpins:        c.unpins,
		Rejected:      c.rejected,
	}
}

// --- retry / async / checksum client ---

// RetryPolicy controls exponential backoff for transient cold-store failures.
type RetryPolicy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	Multiplier  float64
	Jitter      float64 // fraction in [0,1] applied symmetrically around delay
}

// DefaultRetryPolicy returns 5 attempts with 10ms base, 1s cap and 2x growth.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts: 5,
		BaseDelay:   10 * time.Millisecond,
		MaxDelay:    time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}
}

func (p RetryPolicy) normalized() RetryPolicy {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = 1
	}
	if p.BaseDelay < 0 {
		p.BaseDelay = 0
	}
	if p.MaxDelay < 0 {
		p.MaxDelay = 0
	}
	if p.Multiplier < 1 {
		p.Multiplier = 1
	}
	if p.Jitter < 0 {
		p.Jitter = 0
	}
	if p.Jitter > 1 {
		p.Jitter = 1
	}
	return p
}

func (p RetryPolicy) delayFor(attempt int) time.Duration {
	// attempt is the number of the failed attempt (0-based).
	if p.BaseDelay <= 0 {
		return 0
	}
	d := float64(p.BaseDelay) * math.Pow(p.Multiplier, float64(attempt))
	if max := float64(p.MaxDelay); max > 0 && d > max {
		d = max
	}
	if p.Jitter > 0 {
		factor := 1 + p.Jitter*(2*rand.Float64()-1)
		if factor < 0 {
			factor = 0
		}
		d *= factor
	}
	if max := float64(p.MaxDelay); max > 0 && d > max {
		d = max
	}
	if d < 0 {
		return 0
	}
	return time.Duration(d)
}

// IsTransientObjectError reports whether err is worth retrying. Typed core
// errors are transient for IO, timeout, overloaded and lock timeout; corrupt,
// not-found, validation and unsupported errors are permanent. Non-core errors
// (e.g. network errors from future S3/GCS adapters) are treated as transient.
func IsTransientObjectError(err error) bool {
	if err == nil {
		return false
	}
	if _, ok := core.AsError(err); !ok {
		return true
	}
	switch core.KindOf(err) {
	case core.KindIO, core.KindTimeout, core.KindOverloaded, core.KindLockTimeout:
		return true
	default:
		return false
	}
}

func contextTimeoutErr(err error) error {
	if err == nil {
		err = context.DeadlineExceeded
	}
	return core.Wrap(core.KindTimeout, err, "cold store operation canceled")
}

func defaultRetrySleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func retryOp(ctx context.Context, policy RetryPolicy, sleep func(context.Context, time.Duration) error, op func() error) error {
	if op == nil {
		return core.Newf(core.KindValidation, "nil cold store operation")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	policy = policy.normalized()
	if sleep == nil {
		sleep = defaultRetrySleep
	}
	var err error
	for attempt := 0; attempt < policy.MaxAttempts; attempt++ {
		if cerr := ctx.Err(); cerr != nil {
			return contextTimeoutErr(cerr)
		}
		err = op()
		if err == nil {
			return nil
		}
		if !IsTransientObjectError(err) || attempt == policy.MaxAttempts-1 {
			return err
		}
		if serr := sleep(ctx, policy.delayFor(attempt)); serr != nil {
			return contextTimeoutErr(serr)
		}
	}
	return err
}

// ManifestFile converts a verified block ref into a manifest file record.
func (r ColdBlockRef) ManifestFile(data []byte) (ManifestFile, error) {
	if err := r.Verify(data); err != nil {
		return ManifestFile{}, err
	}
	return ManifestFile{
		Kind:      "cold",
		Name:      r.Key,
		Path:      r.Key,
		SizeBytes: r.Size,
		Checksum:  Checksum(data),
	}, nil
}

// ColdRefFromManifest reconstructs and verifies a cold block ref from a
// manifest file record and its downloaded payload.
func ColdRefFromManifest(file ManifestFile, data []byte) (ColdBlockRef, error) {
	if file.Kind != "" && file.Kind != "cold" {
		return ColdBlockRef{}, core.Newf(core.KindValidation, "manifest file kind %q is not cold", file.Kind)
	}
	key := file.Path
	if key == "" {
		key = file.Name
	}
	if err := ValidateObjectKey(key); err != nil {
		return ColdBlockRef{}, err
	}
	if file.Checksum != 0 {
		if got := Checksum(data); got != file.Checksum {
			return ColdBlockRef{}, core.Newf(core.KindCorrupt, "cold object %q checksum mismatch: got %08x want %08x", key, got, file.Checksum)
		}
	}
	ref := NewColdBlockRef(key, data)
	if file.SizeBytes != 0 && int64(len(data)) != file.SizeBytes {
		return ColdBlockRef{}, core.Newf(core.KindCorrupt, "cold object %q size mismatch: got %d want %d", key, len(data), file.SizeBytes)
	}
	return ref, nil
}

// RetryingObjectStore wraps an ObjectStore with bounded retry/backoff for
// transient failures. It implements ObjectStore directly; callers that need
// context-aware cancellation use ColdClient.
type RetryingObjectStore struct {
	Store  ObjectStore
	Policy RetryPolicy
	// Sleep is injectable for tests; nil uses a context-aware timer.
	Sleep func(context.Context, time.Duration) error
}

// RetryingStore is an alias for RetryingObjectStore.
type RetryingStore = RetryingObjectStore

// NewRetryingObjectStore wraps store with policy (defaults when zero).
func NewRetryingObjectStore(store ObjectStore, policy RetryPolicy) *RetryingObjectStore {
	if policy == (RetryPolicy{}) {
		policy = DefaultRetryPolicy()
	}
	return &RetryingObjectStore{Store: store, Policy: policy}
}

// NewRetryingStore is an alias for NewRetryingObjectStore.
func NewRetryingStore(store ObjectStore, policy RetryPolicy) *RetryingObjectStore {
	return NewRetryingObjectStore(store, policy)
}

func (r *RetryingObjectStore) checkStore() error {
	if r == nil || r.Store == nil {
		return core.Newf(core.KindInternal, "nil underlying object store")
	}
	return nil
}

func (r *RetryingObjectStore) Get(key string) ([]byte, error) {
	if err := r.checkStore(); err != nil {
		return nil, err
	}
	var out []byte
	err := retryOp(context.Background(), r.Policy, r.Sleep, func() error {
		b, gerr := r.Store.Get(key)
		if gerr != nil {
			return gerr
		}
		out = b
		return nil
	})
	return out, err
}

func (r *RetryingObjectStore) Put(key string, b []byte) error {
	if err := r.checkStore(); err != nil {
		return err
	}
	return retryOp(context.Background(), r.Policy, r.Sleep, func() error {
		return r.Store.Put(key, b)
	})
}

func (r *RetryingObjectStore) Delete(key string) error {
	if err := r.checkStore(); err != nil {
		return err
	}
	return retryOp(context.Background(), r.Policy, r.Sleep, func() error {
		return r.Store.Delete(key)
	})
}

func (r *RetryingObjectStore) List(prefix string) ([]string, error) {
	if err := r.checkStore(); err != nil {
		return nil, err
	}
	var out []string
	err := retryOp(context.Background(), r.Policy, r.Sleep, func() error {
		keys, lerr := r.Store.List(prefix)
		if lerr != nil {
			return lerr
		}
		out = keys
		return nil
	})
	return out, err
}

// ColdClient combines an ObjectStore, a bounded BlockCache, retry policy and
// optional context-aware sleep injection.
type ColdClient struct {
	Store ObjectStore
	Cache *BlockCache
	Retry RetryPolicy
	Sleep func(context.Context, time.Duration) error
}

// NewColdClient creates a client; a nil cache disables caching, and a zero
// Retry policy selects DefaultRetryPolicy.
func NewColdClient(store ObjectStore, cache *BlockCache) *ColdClient {
	return &ColdClient{Store: store, Cache: cache, Retry: DefaultRetryPolicy()}
}

func (c *ColdClient) policy() RetryPolicy {
	if c == nil || c.Retry == (RetryPolicy{}) {
		return DefaultRetryPolicy()
	}
	return c.Retry
}

func (c *ColdClient) sleepFn() func(context.Context, time.Duration) error {
	if c != nil && c.Sleep != nil {
		return c.Sleep
	}
	return defaultRetrySleep
}

// Upload stores data at key with retry and returns its ColdBlockRef.
func (c *ColdClient) Upload(ctx context.Context, key string, data []byte) (ColdBlockRef, error) {
	if c == nil || c.Store == nil {
		return ColdBlockRef{}, core.Newf(core.KindInternal, "nil cold client store")
	}
	if err := ValidateObjectKey(key); err != nil {
		return ColdBlockRef{}, err
	}
	if len(data) > MaxColdObjectBytes {
		return ColdBlockRef{}, core.Newf(core.KindValidation, "cold object %q size %d exceeds limit %d", key, len(data), MaxColdObjectBytes)
	}
	ref := NewColdBlockRef(key, data)
	err := retryOp(ctx, c.policy(), c.sleepFn(), func() error {
		return c.Store.Put(key, data)
	})
	if err != nil {
		return ColdBlockRef{}, err
	}
	return ref, nil
}

// UploadRef is an alias for Upload.
func (c *ColdClient) UploadRef(ctx context.Context, key string, data []byte) (ColdBlockRef, error) {
	return c.Upload(ctx, key, data)
}

// Download fetches ref, verifying its checksum and using the block cache.
func (c *ColdClient) Download(ctx context.Context, ref ColdBlockRef) ([]byte, error) {
	if c == nil || c.Store == nil {
		return nil, core.Newf(core.KindInternal, "nil cold client store")
	}
	if err := ref.Validate(); err != nil {
		return nil, err
	}
	if c.Cache != nil {
		if cached, ok := c.Cache.Get(ref.Key); ok {
			if err := ref.Verify(cached); err == nil {
				return cached, nil
			}
			c.Cache.Remove(ref.Key)
		}
	}
	var data []byte
	err := retryOp(ctx, c.policy(), c.sleepFn(), func() error {
		b, gerr := c.Store.Get(ref.Key)
		if gerr != nil {
			return gerr
		}
		if verr := ref.Verify(b); verr != nil {
			return verr
		}
		data = b
		return nil
	})
	if err != nil {
		return nil, err
	}
	if c.Cache != nil {
		_ = c.Cache.Put(ref.Key, data)
	}
	out := make([]byte, len(data))
	copy(out, data)
	return out, nil
}

// DownloadRef is an alias for Download.
func (c *ColdClient) DownloadRef(ctx context.Context, ref ColdBlockRef) ([]byte, error) {
	return c.Download(ctx, ref)
}

// Restore downloads each ref (checksum-verified) and writes it into dst. It is
// used to restore cold blocks to a fresh local store or another object store.
func (c *ColdClient) Restore(ctx context.Context, refs []ColdBlockRef, dst ObjectStore) error {
	if dst == nil {
		return core.Newf(core.KindValidation, "restore destination store must not be nil")
	}
	for _, ref := range refs {
		data, err := c.Download(ctx, ref)
		if err != nil {
			return err
		}
		if err := retryOp(ctx, c.policy(), c.sleepFn(), func() error {
			return dst.Put(ref.Key, data)
		}); err != nil {
			return err
		}
	}
	return nil
}

// ColdUploadResult is the result of an async upload.
type ColdUploadResult struct {
	Ref ColdBlockRef
	Err error
}

// ColdDownloadResult is the result of an async download.
type ColdDownloadResult struct {
	Data []byte
	Err  error
}

// UploadAsync runs Upload in a goroutine and sends one buffered result.
func (c *ColdClient) UploadAsync(ctx context.Context, key string, data []byte) <-chan ColdUploadResult {
	ch := make(chan ColdUploadResult, 1)
	go func() {
		ref, err := c.Upload(ctx, key, data)
		ch <- ColdUploadResult{Ref: ref, Err: err}
	}()
	return ch
}

// DownloadAsync runs Download in a goroutine and sends one buffered result.
func (c *ColdClient) DownloadAsync(ctx context.Context, ref ColdBlockRef) <-chan ColdDownloadResult {
	ch := make(chan ColdDownloadResult, 1)
	go func() {
		data, err := c.Download(ctx, ref)
		ch <- ColdDownloadResult{Data: data, Err: err}
	}()
	return ch
}

// RestoreAsync runs Restore in a goroutine and sends one buffered error.
func (c *ColdClient) RestoreAsync(ctx context.Context, refs []ColdBlockRef, dst ObjectStore) <-chan error {
	ch := make(chan error, 1)
	go func() {
		ch <- c.Restore(ctx, refs, dst)
	}()
	return ch
}
