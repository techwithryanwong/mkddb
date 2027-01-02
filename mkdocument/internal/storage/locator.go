package storage

import (
	"container/list"
	"encoding/binary"
	"io"
	"os"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Stable identity vs physical location (design decision D14):
//
//	_id (user key) --primary index--> DocID --LocatorTable--> Locator{tier,class,slot}
//
// Secondary indexes, MVCC version records, change streams, and the `_doc` header
// all reference DocID. Only LocatorTable changes when a document moves between
// hot size classes, the warm block store, or the cold tier (growth, overflow,
// tiering, compaction). This keeps relocations O(1) instead of rewriting every
// index, and makes primary-index lookups independent of physical placement.

// Tier identifies a storage tier.
type Tier uint8

const (
	TierHot Tier = iota
	TierWarm
	TierCold
)

// Locator is the current physical location of a document. It deliberately has
// no DocID field: the DocID is the key of the table and never changes.
type Locator struct {
	Tier       Tier
	ClassBytes int    // hot slot width (e.g. 1024) when Tier == TierHot
	Slot       uint64 // hot slot number, warm block id, or cold block id
}

// LocatorTable maps DocID -> Locator. It is persisted in a compact fixed-width
// array per collection (`locators.dat`, decision 2 in IMPLEMENTATION_PLAN §0):
//
//	32-byte header:
//	  magic "MKDLOCT1" (8) | version u32 (4) | slot_count u64 (8) |
//	  next_doc_id u64 (8) | header CRC32C u32 (4, over bytes 0..28)
//	24-byte record per 1-based DocID:
//	  docID u64 | tier u8 | classBytes u16 | pad u8 | slot u64 | crc32c u32
//
// A record with docID == 0 (with a valid CRC) is an empty slot (deleted/never
// used). Put appends new DocIDs or updates in place + CRC. A partial/torn
// trailing record is truncated on open; a full record with a bad CRC is
// KindCorrupt. In-memory lookups are served from a sharded LRU cache bounded by
// a byte budget; cache misses read the record with pread.
const (
	LocatorHeaderSize        = 32
	LocatorRecordSize        = 24
	locatorMagic             = "MKDLOCT1"
	locatorVersion           = uint32(1)
	defaultLocatorCacheBytes = 4 * 1024 * 1024
	locatorCacheShards       = 16
)

type LocatorTable struct {
	vfs  VFS
	path string
	file File

	mu     sync.Mutex
	closed bool
	slots  uint64 // number of record slots in the file
	nextID uint64 // next DocID to hand out (1-based high-water mark)
	live   uint64

	cache *locatorCache

	batchActive  bool
	pending      []byte
	pendingStart int64
}

type locatorCacheEntry struct {
	id   core.DocID
	loc  Locator
	elem *list.Element
}

type locatorCacheShard struct {
	mu      sync.Mutex
	entries map[core.DocID]*locatorCacheEntry
	lru     *list.List
	max     int
}

type locatorCache struct {
	shards    []*locatorCacheShard
	shardMask uint64
}

func newLocatorCache(budgetBytes int64) *locatorCache {
	if budgetBytes <= 0 {
		budgetBytes = defaultLocatorCacheBytes
	}
	// Size the cache by approximate resident bytes per entry (map bucket +
	// list element + entry struct), not just the 24-byte on-disk record size.
	// The old calculation ran ~3-4x over its nominal budget in real RSS.
	const approxEntryBytes = 96
	maxEntries := int(budgetBytes / approxEntryBytes)
	if maxEntries < locatorCacheShards {
		maxEntries = locatorCacheShards
	}
	c := &locatorCache{shards: make([]*locatorCacheShard, locatorCacheShards), shardMask: locatorCacheShards - 1}
	per := maxEntries / locatorCacheShards
	if per < 1 {
		per = 1
	}
	for i := range c.shards {
		c.shards[i] = &locatorCacheShard{
			entries: make(map[core.DocID]*locatorCacheEntry),
			lru:     list.New(),
			max:     per,
		}
	}
	return c
}

func (c *locatorCache) shard(id core.DocID) *locatorCacheShard {
	h := uint64(id) * 0x9e3779b97f4a7c15
	h ^= h >> 30
	return c.shards[h&c.shardMask]
}

func (c *locatorCache) get(id core.DocID) (Locator, bool) {
	sh := c.shard(id)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.entries[id]
	if !ok {
		return Locator{}, false
	}
	sh.lru.MoveToFront(e.elem)
	return e.loc, true
}

func (c *locatorCache) put(id core.DocID, loc Locator) {
	if id == 0 || c == nil {
		return
	}
	sh := c.shard(id)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if e, ok := sh.entries[id]; ok {
		e.loc = loc
		sh.lru.MoveToFront(e.elem)
		return
	}
	e := &locatorCacheEntry{id: id, loc: loc}
	e.elem = sh.lru.PushFront(e)
	sh.entries[id] = e
	for len(sh.entries) > sh.max {
		back := sh.lru.Back()
		if back == nil {
			break
		}
		old := back.Value.(*locatorCacheEntry)
		sh.lru.Remove(back)
		delete(sh.entries, old.id)
	}
}

func (c *locatorCache) remove(id core.DocID) {
	if c == nil || id == 0 {
		return
	}
	sh := c.shard(id)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if e, ok := sh.entries[id]; ok {
		sh.lru.Remove(e.elem)
		delete(sh.entries, id)
	}
}

func (c *locatorCache) clear() {
	if c == nil {
		return
	}
	for _, sh := range c.shards {
		sh.mu.Lock()
		sh.entries = make(map[core.DocID]*locatorCacheEntry)
		sh.lru.Init()
		sh.mu.Unlock()
	}
}

// OpenLocatorTable opens an existing locator table or creates a fresh one when
// the file is absent/empty.
func OpenLocatorTable(path string) (*LocatorTable, error) {
	return OpenLocatorTableWithVFS(DefaultVFS, path)
}

// OpenLocatorTableWithVFS opens or creates a locator table on vfs.
func OpenLocatorTableWithVFS(vfs VFS, path string) (*LocatorTable, error) {
	return openLocatorTable(vfs, path, defaultLocatorCacheBytes, false)
}

// NewLocatorTable creates a fresh locator table, replacing any existing file.
func NewLocatorTable(path string) (*LocatorTable, error) {
	return openLocatorTable(DefaultVFS, path, defaultLocatorCacheBytes, true)
}

// NewLocatorTableWithVFS creates a fresh locator table on vfs.
func NewLocatorTableWithVFS(vfs VFS, path string) (*LocatorTable, error) {
	return openLocatorTable(vfs, path, defaultLocatorCacheBytes, true)
}

// OpenLocatorTableWithCache opens or creates a locator table with an explicit
// cache byte budget.
func OpenLocatorTableWithCache(vfs VFS, path string, cacheBudgetBytes int64) (*LocatorTable, error) {
	return openLocatorTable(vfs, path, cacheBudgetBytes, false)
}

func openLocatorTable(vfs VFS, path string, cacheBudget int64, fresh bool) (*LocatorTable, error) {
	if vfs == nil {
		vfs = DefaultVFS
	}
	if path == "" {
		return nil, core.Newf(core.KindValidation, "locator table path must not be empty")
	}
	if fresh {
		_ = vfs.Remove(path)
	}
	f, err := vfs.Open(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "open locator table %q", path)
	}
	t := &LocatorTable{
		vfs:    vfs,
		path:   path,
		file:   f,
		nextID: 1,
		cache:  newLocatorCache(cacheBudget),
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, core.Wrap(core.KindIO, err, "stat locator table %q", path)
	}
	if fi.Size() == 0 {
		if err := t.writeHeaderLocked(); err != nil {
			_ = f.Close()
			return nil, err
		}
		return t, nil
	}
	if err := t.loadLocked(fi.Size()); err != nil {
		_ = f.Close()
		return nil, err
	}
	return t, nil
}

func encodeLocatorHeader(slots, nextID uint64) []byte {
	h := make([]byte, LocatorHeaderSize)
	copy(h[0:8], locatorMagic)
	binary.LittleEndian.PutUint32(h[8:12], locatorVersion)
	binary.LittleEndian.PutUint64(h[12:20], slots)
	binary.LittleEndian.PutUint64(h[20:28], nextID)
	binary.LittleEndian.PutUint32(h[28:32], Checksum(h[0:28]))
	return h
}

func decodeLocatorHeader(h []byte) (slots, nextID uint64, err error) {
	if len(h) < LocatorHeaderSize {
		return 0, 0, core.Newf(core.KindCorrupt, "locator header truncated")
	}
	if string(h[0:8]) != locatorMagic {
		return 0, 0, core.Newf(core.KindCorrupt, "locator header magic invalid")
	}
	if v := binary.LittleEndian.Uint32(h[8:12]); v != locatorVersion {
		return 0, 0, core.Newf(core.KindValidation, "unsupported locator table version %d", v)
	}
	if got, want := Checksum(h[0:28]), binary.LittleEndian.Uint32(h[28:32]); got != want {
		return 0, 0, core.Newf(core.KindCorrupt, "locator header checksum mismatch")
	}
	return binary.LittleEndian.Uint64(h[12:20]), binary.LittleEndian.Uint64(h[20:28]), nil
}

func encodeLocatorRecord(id core.DocID, loc Locator) ([]byte, error) {
	if loc.ClassBytes < 0 || loc.ClassBytes > 0xFFFF {
		return nil, core.Newf(core.KindValidation, "locator ClassBytes %d out of range", loc.ClassBytes)
	}
	b := make([]byte, LocatorRecordSize)
	if id != 0 {
		if loc.Tier > TierCold {
			return nil, core.Newf(core.KindValidation, "invalid locator tier %d", loc.Tier)
		}
		binary.LittleEndian.PutUint64(b[0:8], uint64(id))
		b[8] = byte(loc.Tier)
		binary.LittleEndian.PutUint16(b[9:11], uint16(loc.ClassBytes))
		b[11] = 0
		binary.LittleEndian.PutUint64(b[12:20], loc.Slot)
	}
	binary.LittleEndian.PutUint32(b[20:24], Checksum(b[0:20]))
	return b, nil
}

func decodeLocatorRecord(b []byte) (core.DocID, Locator, bool, error) {
	if len(b) < LocatorRecordSize {
		return 0, Locator{}, false, core.Newf(core.KindCorrupt, "locator record truncated")
	}
	if got, want := Checksum(b[0:20]), binary.LittleEndian.Uint32(b[20:24]); got != want {
		return 0, Locator{}, false, core.Newf(core.KindCorrupt, "locator record checksum mismatch")
	}
	id := core.DocID(binary.LittleEndian.Uint64(b[0:8]))
	if id == 0 {
		return 0, Locator{}, false, nil
	}
	tier := Tier(b[8])
	if tier > TierCold {
		return 0, Locator{}, false, core.Newf(core.KindCorrupt, "locator record %d has invalid tier %d", id, tier)
	}
	loc := Locator{
		Tier:       tier,
		ClassBytes: int(binary.LittleEndian.Uint16(b[9:11])),
		Slot:       binary.LittleEndian.Uint64(b[12:20]),
	}
	return id, loc, true, nil
}

func (t *LocatorTable) readAtLocked(buf []byte, off int64) error {
	total := 0
	for total < len(buf) {
		n, err := t.file.ReadAt(buf[total:], off+int64(total))
		if n > 0 {
			total += n
		}
		if err != nil {
			if err == io.EOF && total == len(buf) {
				return nil
			}
			return core.Wrap(core.KindIO, err, "read locator table %q at offset %d", t.path, off)
		}
		if n == 0 {
			return core.Newf(core.KindIO, "short read from locator table %q at offset %d", t.path, off)
		}
	}
	return nil
}

func (t *LocatorTable) writeAtLocked(buf []byte, off int64) error {
	total := 0
	for total < len(buf) {
		n, err := t.file.WriteAt(buf[total:], off+int64(total))
		if n > 0 {
			total += n
		}
		if err != nil {
			return MapStorageError(core.Wrap(core.KindIO, err, "write locator table %q at offset %d", t.path, off))
		}
		if n == 0 {
			return MapStorageError(core.Newf(core.KindIO, "short write to locator table %q at offset %d", t.path, off))
		}
	}
	return nil
}

func (t *LocatorTable) writeHeaderLocked() error {
	h := encodeLocatorHeader(t.slots, t.nextID)
	return t.writeAtLocked(h, 0)
}

func (t *LocatorTable) recordOffset(id core.DocID) int64 {
	return LocatorHeaderSize + int64(id-1)*LocatorRecordSize
}

func (t *LocatorTable) loadLocked(fileSize int64) error {
	hdr := make([]byte, LocatorHeaderSize)
	if err := t.readAtLocked(hdr, 0); err != nil {
		return err
	}
	slots, nextID, err := decodeLocatorHeader(hdr)
	if err != nil {
		return err
	}
	if fileSize < LocatorHeaderSize {
		return core.Newf(core.KindCorrupt, "locator table %q shorter than header (%d bytes)", t.path, fileSize)
	}
	body := fileSize - LocatorHeaderSize
	full := uint64(body / LocatorRecordSize)
	rem := body % LocatorRecordSize
	needHeaderRepair := false
	if rem != 0 {
		// Torn trailing record: truncate to the last complete record.
		if err := t.file.Truncate(LocatorHeaderSize + int64(full)*LocatorRecordSize); err != nil {
			return core.Wrap(core.KindIO, err, "truncate torn locator tail %q", t.path)
		}
		needHeaderRepair = true
	}
	if full < slots {
		// A record header was persisted ahead of the record bytes (or file was
		// truncated): accept the records that are actually present.
		needHeaderRepair = true
	}
	slots = full
	maxID := uint64(0)
	buf := make([]byte, LocatorRecordSize)
	var live uint64
	for i := uint64(0); i < slots; i++ {
		slotID := core.DocID(i + 1)
		if err := t.readAtLocked(buf, LocatorHeaderSize+int64(i)*LocatorRecordSize); err != nil {
			return err
		}
		id, loc, present, derr := decodeLocatorRecord(buf)
		if derr != nil {
			return derr
		}
		if !present {
			continue
		}
		if id != slotID {
			return core.Newf(core.KindCorrupt, "locator record at slot %d has docID %d", slotID, id)
		}
		if uint64(id) > maxID {
			maxID = uint64(id)
		}
		live++
		t.cache.put(id, loc)
	}
	t.slots = slots
	t.live = live
	t.nextID = nextID
	if t.nextID == 0 {
		t.nextID = 1
	}
	if t.nextID <= maxID {
		t.nextID = maxID + 1
	}
	if t.slots+1 > t.nextID {
		t.nextID = t.slots + 1
	}
	if needHeaderRepair || nextID != t.nextID {
		if err := t.writeHeaderLocked(); err != nil {
			return err
		}
	}
	return nil
}

func (t *LocatorTable) BeginBatch() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.batchActive = true
	t.mu.Unlock()
}

func (t *LocatorTable) flushBatchLocked() error {
	if len(t.pending) == 0 {
		return nil
	}
	if err := t.writeAtLocked(t.pending, t.pendingStart); err != nil {
		return err
	}
	t.pending = t.pending[:0]
	return nil
}

func (t *LocatorTable) FlushBatch() error {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.flushBatchLocked()
}

func (t *LocatorTable) EndBatch() error {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	err := t.flushBatchLocked()
	t.batchActive = false
	return err
}

func (t *LocatorTable) pendingLookupLocked(docID core.DocID) (Locator, bool, bool, error) {
	if len(t.pending) == 0 {
		return Locator{}, false, false, nil
	}
	off := t.recordOffset(docID)
	rel := off - t.pendingStart
	if rel < 0 || rel+LocatorRecordSize > int64(len(t.pending)) {
		return Locator{}, false, false, nil
	}
	rec := t.pending[rel : rel+LocatorRecordSize]
	id, loc, present, err := decodeLocatorRecord(rec)
	if err != nil {
		return Locator{}, false, true, err
	}
	if !present || uint64(id) != uint64(docID) {
		return Locator{}, false, true, nil
	}
	return loc, true, true, nil
}

// Lookup returns the current locator for docID.
func (t *LocatorTable) Lookup(docID core.DocID) (Locator, bool, error) {
	if t == nil {
		return Locator{}, false, core.Newf(core.KindInternal, "nil locator table")
	}
	if docID == 0 {
		return Locator{}, false, nil
	}
	if loc, ok := t.cache.get(docID); ok {
		return loc, true, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return Locator{}, false, core.Newf(core.KindIO, "locator table %q is closed", t.path)
	}
	if uint64(docID) > t.slots {
		return Locator{}, false, nil
	}
	if loc, found, covered, perr := t.pendingLookupLocked(docID); covered {
		return loc, found, perr
	}
	buf := make([]byte, LocatorRecordSize)
	if err := t.readAtLocked(buf, t.recordOffset(docID)); err != nil {
		return Locator{}, false, err
	}
	id, loc, present, err := decodeLocatorRecord(buf)
	if err != nil {
		return Locator{}, false, err
	}
	if !present {
		return Locator{}, false, nil
	}
	if id != docID {
		return Locator{}, false, core.Newf(core.KindCorrupt, "locator record at docID %d contains docID %d", docID, id)
	}
	t.cache.put(docID, loc)
	return loc, true, nil
}

// Put inserts or updates the locator for docID. New DocIDs append a record; an
// existing DocID is updated in place with a fresh CRC.
func (t *LocatorTable) Put(docID core.DocID, loc Locator) error {
	if t == nil {
		return core.Newf(core.KindInternal, "nil locator table")
	}
	if docID == 0 {
		return core.Newf(core.KindValidation, "locator DocID must be >= 1")
	}
	rec, err := encodeLocatorRecord(docID, loc)
	if err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return core.Newf(core.KindIO, "locator table %q is closed", t.path)
	}
	// Fill any gap with valid empty records so the fixed-width array stays
	// self-consistent if callers use sparse DocIDs.
	empty, err := encodeLocatorRecord(0, Locator{})
	if err != nil {
		return err
	}
	for s := t.slots + 1; s < uint64(docID); s++ {
		if len(t.pending) > 0 {
			if err := t.flushBatchLocked(); err != nil {
				return err
			}
		}
		if err := t.writeAtLocked(empty, t.recordOffset(core.DocID(s))); err != nil {
			return err
		}
		t.slots = s
	}
	existed := false
	if uint64(docID) <= t.slots {
		buf := make([]byte, LocatorRecordSize)
		if err := t.readAtLocked(buf, t.recordOffset(docID)); err != nil {
			return err
		}
		id, _, present, derr := decodeLocatorRecord(buf)
		if derr != nil {
			return derr
		}
		if present {
			if id != docID {
				return core.Newf(core.KindCorrupt, "locator record at docID %d contains docID %d", docID, id)
			}
			existed = true
		}
	}
	freshAppend := !existed && uint64(docID) == t.slots+1
	if freshAppend && t.batchActive {
		if len(t.pending) == 0 {
			t.pendingStart = t.recordOffset(docID)
		}
		t.pending = append(t.pending, rec...)
	} else {
		if len(t.pending) > 0 {
			if err := t.flushBatchLocked(); err != nil {
				return err
			}
		}
		if err := t.writeAtLocked(rec, t.recordOffset(docID)); err != nil {
			return err
		}
	}
	if uint64(docID) > t.slots {
		t.slots = uint64(docID)
	}
	if uint64(docID)+1 > t.nextID {
		t.nextID = uint64(docID) + 1
	}
	t.live++
	if existed {
		t.live--
	}
	t.cache.put(docID, loc)
	// The header is derived from the record file on load (slots/nextID are
	// recomputed from existing records); defer this write to Sync/Close/next
	// NextDocID so a bulk insert does not issue a second pwrite per document.
	return nil
}

// Remove deletes the locator for docID (writing an empty record with a valid CRC).
func (t *LocatorTable) Remove(docID core.DocID) error {
	if t == nil {
		return core.Newf(core.KindInternal, "nil locator table")
	}
	if docID == 0 {
		return core.Newf(core.KindValidation, "locator DocID must be >= 1")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return core.Newf(core.KindIO, "locator table %q is closed", t.path)
	}
	if uint64(docID) > t.slots {
		return nil
	}
	buf := make([]byte, LocatorRecordSize)
	if err := t.readAtLocked(buf, t.recordOffset(docID)); err != nil {
		return err
	}
	_, _, present, err := decodeLocatorRecord(buf)
	if err != nil {
		return err
	}
	if !present {
		t.cache.remove(docID)
		return nil
	}
	empty, err := encodeLocatorRecord(0, Locator{})
	if err != nil {
		return err
	}
	if err := t.writeAtLocked(empty, t.recordOffset(docID)); err != nil {
		return err
	}
	if t.live > 0 {
		t.live--
	}
	t.cache.remove(docID)
	return nil
}

// NextDocID allocates and returns the next 1-based DocID. The high-water mark
// is persisted immediately so IDs are never reused after reopen.
func (t *LocatorTable) NextDocID() (core.DocID, error) {
	if t == nil {
		return 0, core.Newf(core.KindInternal, "nil locator table")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return 0, core.Newf(core.KindIO, "locator table %q is closed", t.path)
	}
	id := t.nextID
	if id == 0 {
		id = 1
	}
	t.nextID = id + 1
	if err := t.writeHeaderLocked(); err != nil {
		t.nextID = id
		return 0, err
	}
	return core.DocID(id), nil
}

// Count returns the number of live locators.
func (t *LocatorTable) Count() uint64 {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.live
}

// Slots returns the number of physical record slots (highest DocID ever placed).
func (t *LocatorTable) Slots() uint64 {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.slots
}

// Sync flushes data and metadata to stable storage.
func (t *LocatorTable) Sync() error {
	if t == nil {
		return core.Newf(core.KindInternal, "nil locator table")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return core.Newf(core.KindIO, "locator table %q is closed", t.path)
	}
	if err := t.flushBatchLocked(); err != nil {
		return err
	}
	if err := t.writeHeaderLocked(); err != nil {
		return err
	}
	if err := t.file.Sync(); err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "sync locator table %q", t.path))
	}
	return nil
}

// Close syncs and closes the locator table.
func (t *LocatorTable) Close() error {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	t.closed = true
	var firstErr error
	if err := t.flushBatchLocked(); err != nil {
		firstErr = err
	}
	if err := t.writeHeaderLocked(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := t.file.Sync(); err != nil && firstErr == nil {
		firstErr = MapStorageError(core.Wrap(core.KindIO, err, "sync locator table %q", t.path))
	}
	if err := t.file.Close(); err != nil && firstErr == nil {
		firstErr = core.Wrap(core.KindIO, err, "close locator table %q", t.path)
	}
	t.cache.clear()
	return firstErr
}
