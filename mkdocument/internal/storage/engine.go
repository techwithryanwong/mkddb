package storage

import (
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// SnapshotTS is a snapshot read timestamp (from internal/txn; opaque here to
// avoid an import cycle).
type SnapshotTS uint64

// DocRecord is one versioned document record used by the transactional store
// seam (frozen by M1-21). Bytes is the encoded document; Deleted marks a
// tombstone.
type DocRecord struct {
	DocID   core.DocID
	Version uint64
	Bytes   []byte
	Deleted bool
}

// SlotID is a physical slot within a collection.
type SlotID uint64

// SlotDoc is a slot plus its encoded document bytes.
type SlotDoc struct {
	Slot  SlotID
	Bytes []byte
}

// CollectionOptions configures a collection's storage behavior.
// HotMaxBytes is the maximum document payload kept in the hot tier; larger
// payloads go to the warm block store when AllowWarmTier is true.
type CollectionOptions struct {
	Name          string
	HotMaxBytes   int
	DocMaxBytes   int
	Durability    core.DurabilityLevel
	AllowWarmTier bool
}

// DefaultCollectionOptions returns defaults for a new collection.
func DefaultCollectionOptions(name string) CollectionOptions {
	return CollectionOptions{
		Name:          name,
		HotMaxBytes:   16 * 1024,
		DocMaxBytes:   16 * 1024 * 1024,
		Durability:    core.DurabilityBalanced,
		AllowWarmTier: true,
	}
}

// EngineStats reports per-engine usage counters.
type EngineStats struct {
	Collections uint64
	Docs        uint64
	HotBytes    uint64
	WarmBytes   uint64
	ColdBytes   uint64
	WALBytes    uint64
}

// StorageEngine is the low-level slot/tier I/O interface used by compaction,
// tiering, recovery, and the DocStore layer. Higher layers (doc, txn, index,
// query, sync) use DocStore (stable DocID), which resolves DocID -> Locator
// through LocatorTable and reads/writes MVCC history.dat.
//
// The low-level slot methods operate on the current slot state; MVCC snapshot
// resolution is implemented by DocStore (DiskEngine), which owns the
// LocatorTable + HistoryLog.
type StorageEngine interface {
	CreateCollection(opts CollectionOptions) error
	DropCollection(name string) error
	ListCollections() ([]string, error)
	CollectionExists(name string) (bool, error)

	// Get performs a point read by slot under snapshot.
	Get(coll string, slot SlotID, snapshot SnapshotTS) ([]byte, bool, error)

	// Put inserts (slot == nil -> allocate) or replaces a document and returns
	// the slot used.
	Put(coll string, slot *SlotID, bytes []byte) (SlotID, error)

	// Delete deletes a document, returning whether a live doc existed.
	Delete(coll string, slot SlotID) (bool, error)

	// Scan iterates all live docs in slot order (used-bitmap skipping).
	Scan(coll string, snapshot SnapshotTS) ([]SlotDoc, error)

	// Flush flushes dirty state (used by checkpoints).
	Flush() error

	Stats() EngineStats
}

// DocStore is the stable-identity document interface (D14; frozen by M1-20
// per IMPLEMENTATION_PLAN §0). DocID never changes for the life of a document;
// relocation (size-class growth, warm promotion, compaction) updates only the
// LocatorTable and is invisible here.
type DocStore interface {
	// GetDoc returns the version of id visible at snapshot. ok is false when
	// no version of the document exists at snapshot; a tombstone visible at
	// snapshot is returned with ok=true and Deleted=true.
	GetDoc(coll string, id core.DocID, snapshot SnapshotTS) (DocRecord, bool, error)
	// PutDoc inserts (id == nil -> allocate) or replaces a document at the
	// explicit commit version; it returns the stable DocID.
	PutDoc(coll string, id *core.DocID, data []byte, version uint64) (core.DocID, error)
	// DeleteDoc writes a tombstone at version, returning whether a live
	// document existed at the latest version.
	DeleteDoc(coll string, id core.DocID, version uint64) (bool, error)
	// DocLocator returns the current physical locator for id.
	DocLocator(coll string, id core.DocID) (Locator, bool, error)
	// MoveDoc updates the locator after a relocation/tier change.
	MoveDoc(coll string, id core.DocID, loc Locator) error
	// ScanDocs visits every live document visible at snapshot in DocID order.
	ScanDocs(coll string, snapshot SnapshotTS, fn func(DocRecord) error) error
}

// Committer is the storage-facing WAL commit seam frozen by M1-20.
// TxnManager drives the node-level WAL through it; DocStore itself never
// writes WAL records.
type Committer interface {
	Commit(payload []byte, level core.DurabilityLevel) (core.LSN, error)
}

// MemEngine is an in-memory StorageEngine used for embedded ephemeral mode and
// unit tests.
// TODO(M1): add MVCC/versioning hooks if needed beyond tests.
type MemEngine struct {
	mu          sync.RWMutex
	collections map[string][][]byte // slot -> bytes; nil = deleted
}

// NewMemEngine creates an empty in-memory engine.
func NewMemEngine() *MemEngine {
	return &MemEngine{collections: make(map[string][][]byte)}
}

func (m *MemEngine) CreateCollection(opts CollectionOptions) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.collections[opts.Name]; !ok {
		m.collections[opts.Name] = nil
	}
	return nil
}

func (m *MemEngine) DropCollection(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.collections, name)
	return nil
}

func (m *MemEngine) ListCollections() ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.collections))
	for name := range m.collections {
		out = append(out, name)
	}
	return out, nil
}

func (m *MemEngine) CollectionExists(name string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.collections[name]
	return ok, nil
}

func (m *MemEngine) Get(coll string, slot SlotID, _ SnapshotTS) ([]byte, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	rows := m.collections[coll]
	i := int(slot)
	if i < 0 || i >= len(rows) || rows[i] == nil {
		return nil, false, nil
	}
	out := make([]byte, len(rows[i]))
	copy(out, rows[i])
	return out, true, nil
}

func (m *MemEngine) Put(coll string, slot *SlotID, bytes []byte) (SlotID, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rows := m.collections[coll]
	cp := make([]byte, len(bytes))
	copy(cp, bytes)
	if slot == nil {
		rows = append(rows, cp)
		m.collections[coll] = rows
		return SlotID(len(rows) - 1), nil
	}
	i := int(*slot)
	for len(rows) <= i {
		rows = append(rows, nil)
	}
	rows[i] = cp
	m.collections[coll] = rows
	return *slot, nil
}

func (m *MemEngine) Delete(coll string, slot SlotID) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rows := m.collections[coll]
	i := int(slot)
	if i < 0 || i >= len(rows) || rows[i] == nil {
		return false, nil
	}
	rows[i] = nil
	return true, nil
}

func (m *MemEngine) Scan(coll string, _ SnapshotTS) ([]SlotDoc, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	rows := m.collections[coll]
	out := make([]SlotDoc, 0, len(rows))
	for i, b := range rows {
		if b == nil {
			continue
		}
		cp := make([]byte, len(b))
		copy(cp, b)
		out = append(out, SlotDoc{Slot: SlotID(i), Bytes: cp})
	}
	return out, nil
}

func (m *MemEngine) Flush() error { return nil }

func (m *MemEngine) Stats() EngineStats {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var docs, bytes uint64
	for _, rows := range m.collections {
		for _, b := range rows {
			if b != nil {
				docs++
				bytes += uint64(len(b))
			}
		}
	}
	return EngineStats{Collections: uint64(len(m.collections)), Docs: docs, HotBytes: bytes}
}

// Compile-time assertion that MemEngine satisfies StorageEngine.
var _ StorageEngine = (*MemEngine)(nil)
