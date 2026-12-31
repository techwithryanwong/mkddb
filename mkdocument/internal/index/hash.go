package index

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// HashIndex is a persisted chained hash index for O(1) equality lookups and
// unique enforcement (task M3-03).
//
// On-disk layout: a single file of fixed 4 KiB pages. Bucket selection uses
// the locally implemented XXHash64 over the encoded IndexKey (pinned by
// vectors in aux_test.go). Full key bytes are stored in every entry so hash
// collisions are resolved by exact byte comparison.
//
//	page 0            meta page: magic/type/pageID, format version, bucketCount
//	                  (power of two), unique flag, entryCount, spec hash,
//	                  pageAlloc, free-page list head; CRC32C over the page
//	page 1..D         directory pages: bucket index -> head bucket page ID
//	                  (508 u64 slots per page)
//	remaining pages   bucket pages: a variable-size entry array chained across
//	                  pages via the header next pointer:
//	                    keyLen:u16 | docID:u64 | version:u64 | key[keyLen]
//	                  plus free pages on a free list
//
// All pages are protected by a CRC32C; opening validates headers, directory
// pages, chain integrity, every entry's bucket hash, and entryCount. Insert
// grows (doubles) the bucket count and rehashes atomically via a temp file +
// fsync + rename. LookupRange returns KindUnsupported. All public methods are
// protected by an internal RWMutex.
const (
	hashPageSize   = 4096
	hashHeaderSize = 32
	hashBodyCap    = hashPageSize - hashHeaderSize
	hashMagic      = "MHPG"

	hashPageMeta   = uint32(1)
	hashPageDir    = uint32(2)
	hashPageBucket = uint32(3)
	hashPageFree   = uint32(4)

	hashFormatVersion     = uint32(1)
	hashInitialBuckets    = uint32(16)
	hashMaxBuckets        = uint32(1 << 24)
	hashDirEntriesPerPage = (hashPageSize - hashHeaderSize) / 8 // 508
	hashEntryHeaderSize   = 2 + 8 + 8                           // keyLen + docID + version
	hashLoadFactor        = 2
	hashMaxKeyLen         = core.MaxIndexKeyBytes
)

// meta page body offsets (relative to page start after the 32-byte header)
const (
	hashMetaVersionOff    = 32
	hashMetaBucketsOff    = 36
	hashMetaUniqueOff     = 40
	hashMetaReservedOff   = 44
	hashMetaEntryCountOff = 48
	hashMetaSpecHashOff   = 56
	hashMetaPageAllocOff  = 64
	hashMetaFreeHeadOff   = 68
)

var hashCRCTable = crc32.MakeTable(crc32.Castagnoli)

type hashRecord struct {
	key []byte
	ref DocRef
}

type HashIndex struct {
	spec IndexSpec

	path     string
	specHash uint64
	unique   bool

	mu          sync.RWMutex
	file        *os.File
	closed      bool
	bucketCount uint32
	dirPages    uint32
	pageAlloc   uint32
	freeHead    uint32
	entryCount  uint64
	heads       []uint32

	lookups atomic.Uint64
}

func hashSpecHash(spec IndexSpec) uint64 {
	h := fnv.New64a()
	write := func(s string) {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(len(s)))
		_, _ = h.Write(b[:])
		_, _ = h.Write([]byte(s))
	}
	write(string(rune(spec.Kind)))
	if spec.Unique {
		_, _ = h.Write([]byte{1})
	} else {
		_, _ = h.Write([]byte{0})
	}
	write(spec.Collation)
	for _, k := range spec.Keys {
		write(k.Path)
		if k.Dir == Desc {
			_, _ = h.Write([]byte{1})
		} else {
			_, _ = h.Write([]byte{0})
		}
	}
	return h.Sum64()
}

func hashPageCRC(raw []byte) uint32 {
	var zero4 [4]byte
	c := crc32.Update(0, hashCRCTable, raw[:28])
	c = crc32.Update(c, hashCRCTable, zero4[:])
	c = crc32.Update(c, hashCRCTable, raw[32:])
	return c
}

func finishHashPage(raw []byte, pageType uint32, pageID, next, count, used uint32) []byte {
	copy(raw[0:4], hashMagic)
	raw[4] = byte(pageType)
	raw[5], raw[6], raw[7] = 0, 0, 0
	binary.LittleEndian.PutUint32(raw[8:12], pageID)
	binary.LittleEndian.PutUint32(raw[12:16], next)
	binary.LittleEndian.PutUint32(raw[16:20], count)
	binary.LittleEndian.PutUint32(raw[20:24], used)
	binary.LittleEndian.PutUint32(raw[24:28], 0)
	binary.LittleEndian.PutUint32(raw[28:32], hashPageCRC(raw))
	return raw
}

func newHashPage(pageType, pageID uint32) []byte {
	raw := make([]byte, hashPageSize)
	return finishHashPage(raw, pageType, pageID, 0, 0, 0)
}

func parseHashHeader(raw []byte) (pageType uint32, pageID, next, count, used uint32, err error) {
	if len(raw) != hashPageSize {
		return 0, 0, 0, 0, 0, core.Newf(core.KindCorrupt, "hash index page has size %d, want %d", len(raw), hashPageSize)
	}
	if string(raw[0:4]) != hashMagic {
		return 0, 0, 0, 0, 0, core.Newf(core.KindCorrupt, "hash index page magic is invalid")
	}
	if raw[5] != 0 || raw[6] != 0 || raw[7] != 0 {
		return 0, 0, 0, 0, 0, core.Newf(core.KindCorrupt, "hash index page reserved header bytes are nonzero")
	}
	pageType = uint32(raw[4])
	pageID = binary.LittleEndian.Uint32(raw[8:12])
	next = binary.LittleEndian.Uint32(raw[12:16])
	count = binary.LittleEndian.Uint32(raw[16:20])
	used = binary.LittleEndian.Uint32(raw[20:24])
	if binary.LittleEndian.Uint32(raw[24:28]) != 0 {
		return 0, 0, 0, 0, 0, core.Newf(core.KindCorrupt, "hash index page reserved field is nonzero")
	}
	if pageType < hashPageMeta || pageType > hashPageFree {
		return 0, 0, 0, 0, 0, core.Newf(core.KindCorrupt, "hash index page has invalid type %d", pageType)
	}
	want := hashPageCRC(raw)
	got := binary.LittleEndian.Uint32(raw[28:32])
	if got != want {
		return 0, 0, 0, 0, 0, core.Newf(core.KindCorrupt, "hash index page %d checksum mismatch", pageID)
	}
	return pageType, pageID, next, count, used, nil
}

func parseBucketEntries(raw []byte, count, used uint32) ([]hashRecord, error) {
	if used > hashBodyCap {
		return nil, core.Newf(core.KindCorrupt, "hash bucket page used bytes %d exceeds capacity %d", used, hashBodyCap)
	}
	records := make([]hashRecord, 0, count)
	off := uint32(hashHeaderSize)
	for i := uint32(0); i < count; i++ {
		if off+hashEntryHeaderSize > hashPageSize || off > hashHeaderSize+used {
			return nil, core.Newf(core.KindCorrupt, "hash bucket entry %d header overruns page", i)
		}
		keyLen := uint32(binary.LittleEndian.Uint16(raw[off : off+2]))
		if keyLen > hashMaxKeyLen {
			return nil, core.Newf(core.KindCorrupt, "hash bucket entry %d key length %d exceeds limit %d", i, keyLen, hashMaxKeyLen)
		}
		end := off + hashEntryHeaderSize + keyLen
		if end > hashPageSize || end > hashHeaderSize+used {
			return nil, core.Newf(core.KindCorrupt, "hash bucket entry %d key overruns page", i)
		}
		key := make([]byte, keyLen)
		copy(key, raw[off+hashEntryHeaderSize:end])
		docID := binary.LittleEndian.Uint64(raw[off+2 : off+10])
		version := binary.LittleEndian.Uint64(raw[off+10 : off+18])
		records = append(records, hashRecord{key: key, ref: DocRef{DocID: docID, Version: version}})
		off = end
	}
	if off-uint32(hashHeaderSize) != used {
		return nil, core.Newf(core.KindCorrupt, "hash bucket page used bytes %d do not match parsed entries %d", used, off-hashHeaderSize)
	}
	return records, nil
}

func encodeBucketPage(pageID, next uint32, records []hashRecord) ([]byte, error) {
	used := uint32(0)
	for _, r := range records {
		if len(r.key) > hashMaxKeyLen {
			return nil, core.Newf(core.KindValidation, "hash index key length %d exceeds limit %d", len(r.key), hashMaxKeyLen)
		}
		used += uint32(hashEntryHeaderSize + len(r.key))
	}
	if used > hashBodyCap {
		return nil, core.Newf(core.KindValidation, "hash bucket page overflow: %d > %d bytes", used, hashBodyCap)
	}
	raw := make([]byte, hashPageSize)
	off := hashHeaderSize
	for _, r := range records {
		binary.LittleEndian.PutUint16(raw[off:off+2], uint16(len(r.key)))
		binary.LittleEndian.PutUint64(raw[off+2:off+10], r.ref.DocID)
		binary.LittleEndian.PutUint64(raw[off+10:off+18], r.ref.Version)
		copy(raw[off+18:], r.key)
		off += hashEntryHeaderSize + len(r.key)
	}
	finishHashPage(raw, hashPageBucket, pageID, next, uint32(len(records)), used)
	return raw, nil
}

func encodeDirPage(pageID uint32, heads []uint32, start, n int) []byte {
	raw := make([]byte, hashPageSize)
	for i := 0; i < n; i++ {
		binary.LittleEndian.PutUint64(raw[hashHeaderSize+i*8:], uint64(heads[start+i]))
	}
	finishHashPage(raw, hashPageDir, pageID, 0, uint32(n), uint32(n*8))
	return raw
}

func encodeMetaPage(specHash uint64, unique bool, bucketCount uint32, entryCount uint64, pageAlloc, freeHead uint32) []byte {
	raw := make([]byte, hashPageSize)
	binary.LittleEndian.PutUint32(raw[hashMetaVersionOff:], hashFormatVersion)
	binary.LittleEndian.PutUint32(raw[hashMetaBucketsOff:], bucketCount)
	if unique {
		binary.LittleEndian.PutUint32(raw[hashMetaUniqueOff:], 1)
	}
	binary.LittleEndian.PutUint64(raw[hashMetaEntryCountOff:], entryCount)
	binary.LittleEndian.PutUint64(raw[hashMetaSpecHashOff:], specHash)
	binary.LittleEndian.PutUint32(raw[hashMetaPageAllocOff:], pageAlloc)
	binary.LittleEndian.PutUint32(raw[hashMetaFreeHeadOff:], freeHead)
	finishHashPage(raw, hashPageMeta, 0, 0, 0, 0)
	return raw
}

// OpenHashIndex opens or creates a persisted hash index at path. When the file
// does not exist a fresh empty index is created (16 buckets). Existing files
// are fully validated (headers, CRC32C, directory, chains, bucket hashes and
// entry count); corruption returns core.KindCorrupt and a mismatched index
// spec returns core.KindValidation.
func OpenHashIndex(spec IndexSpec, path string) (*HashIndex, error) {
	if path == "" {
		return nil, core.Newf(core.KindValidation, "hash index path must not be empty")
	}
	if err := validateHashSpec(spec); err != nil {
		return nil, err
	}
	sh := hashSpecHash(spec)
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, core.Wrap(core.KindIO, err, "create hash index directory %q", dir)
		}
	}
	fi, statErr := os.Stat(path)
	fresh := os.IsNotExist(statErr)
	if statErr != nil && !fresh {
		return nil, core.Wrap(core.KindIO, statErr, "stat hash index %q", path)
	}
	if !fresh && fi.Size() == 0 {
		fresh = true
	}
	if fresh {
		_ = os.Remove(path)
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
		if err != nil {
			return nil, core.Wrap(core.KindIO, err, "create hash index %q", path)
		}
		h := &HashIndex{
			spec: spec, path: path, specHash: sh, unique: spec.Unique,
			file: f, bucketCount: hashInitialBuckets, dirPages: 1, pageAlloc: 1 + 1,
			heads: make([]uint32, hashInitialBuckets),
		}
		if err := h.writeMetaLocked(); err != nil {
			_ = f.Close()
			return nil, err
		}
		if err := h.writeDirectoryLocked(); err != nil {
			_ = f.Close()
			return nil, err
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, core.Wrap(core.KindIO, err, "sync new hash index %q", path)
		}
		if dir != "" && dir != "." {
			_ = syncDir(dir)
		}
		return h, nil
	}

	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "open hash index %q", path)
	}
	h := &HashIndex{spec: spec, path: path, specHash: sh, unique: spec.Unique, file: f}
	if err := h.loadAndValidateLocked(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return h, nil
}

// NewHashIndex creates a fresh hash index, replacing any existing file at path.
func NewHashIndex(spec IndexSpec, path string) (*HashIndex, error) {
	if path != "" {
		_ = os.Remove(path)
	}
	return OpenHashIndex(spec, path)
}

func validateHashSpec(spec IndexSpec) error {
	if len(spec.Keys) == 0 {
		return core.Newf(core.KindValidation, "hash index spec requires at least one key field")
	}
	if err := core.ValidateCompoundIndexFields(len(spec.Keys)); err != nil {
		return err
	}
	for _, k := range spec.Keys {
		if k.Dir != Asc && k.Dir != Desc {
			return core.Newf(core.KindValidation, "hash index key %q has invalid direction", k.Path)
		}
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	serr := d.Sync()
	cerr := d.Close()
	if serr != nil {
		return serr
	}
	return cerr
}

func (h *HashIndex) readPageLocked(pageID uint32) ([]byte, error) {
	if h.file == nil {
		return nil, core.Newf(core.KindIO, "hash index %q is closed", h.path)
	}
	if pageID >= h.pageAlloc {
		return nil, core.Newf(core.KindCorrupt, "hash index page %d out of range (pageAlloc=%d)", pageID, h.pageAlloc)
	}
	raw := make([]byte, hashPageSize)
	off := int64(pageID) * hashPageSize
	total := 0
	for total < len(raw) {
		n, err := h.file.ReadAt(raw[total:], off+int64(total))
		if n > 0 {
			total += n
		}
		if err != nil {
			if err == io.EOF && total == len(raw) {
				break
			}
			return nil, core.Wrap(core.KindIO, err, "read hash index page %d of %q", pageID, h.path)
		}
		if n == 0 {
			return nil, core.Newf(core.KindCorrupt, "short read at hash index page %d", pageID)
		}
	}
	typ, pid, _, _, _, err := parseHashHeader(raw)
	if err != nil {
		return nil, err
	}
	if pid != pageID {
		return nil, core.Newf(core.KindCorrupt, "hash index page %d header claims page %d", pageID, pid)
	}
	_ = typ
	return raw, nil
}

func (h *HashIndex) writePageLocked(pageID uint32, raw []byte) error {
	if h.file == nil {
		return core.Newf(core.KindIO, "hash index %q is closed", h.path)
	}
	binary.LittleEndian.PutUint32(raw[8:12], pageID)
	binary.LittleEndian.PutUint32(raw[28:32], hashPageCRC(raw))
	off := int64(pageID) * hashPageSize
	total := 0
	for total < len(raw) {
		n, err := h.file.WriteAt(raw[total:], off+int64(total))
		if n > 0 {
			total += n
		}
		if err != nil {
			return core.Wrap(core.KindIO, err, "write hash index page %d of %q", pageID, h.path)
		}
		if n == 0 {
			return core.Newf(core.KindIO, "short write at hash index page %d", pageID)
		}
	}
	return nil
}

func (h *HashIndex) writeMetaLocked() error {
	raw := encodeMetaPage(h.specHash, h.unique, h.bucketCount, h.entryCount, h.pageAlloc, h.freeHead)
	return h.writePageLocked(0, raw)
}

func (h *HashIndex) writeDirectoryLocked() error {
	for d := uint32(0); d < h.dirPages; d++ {
		start := int(d) * hashDirEntriesPerPage
		n := hashDirEntriesPerPage
		if start+n > len(h.heads) {
			n = len(h.heads) - start
		}
		raw := encodeDirPage(d+1, h.heads, start, n)
		if err := h.writePageLocked(d+1, raw); err != nil {
			return err
		}
	}
	return nil
}

func (h *HashIndex) writeBucketHeadLocked(bucket, head uint32) error {
	dirIdx := bucket / hashDirEntriesPerPage
	start := int(dirIdx) * hashDirEntriesPerPage
	n := hashDirEntriesPerPage
	if start+n > len(h.heads) {
		n = len(h.heads) - start
	}
	raw := encodeDirPage(dirIdx+1, h.heads, start, n)
	return h.writePageLocked(dirIdx+1, raw)
}

func (h *HashIndex) allocPageLocked() (uint32, error) {
	if h.freeHead != 0 {
		id := h.freeHead
		raw, err := h.readPageLocked(id)
		if err != nil {
			return 0, err
		}
		typ, _, next, count, used, herr := parseHashHeader(raw)
		if herr != nil {
			return 0, herr
		}
		if typ != hashPageFree || count != 0 || used != 0 {
			return 0, core.Newf(core.KindCorrupt, "free page %d has invalid content", id)
		}
		nextFree := next
		if nextFree != 0 && nextFree >= h.pageAlloc {
			return 0, core.Newf(core.KindCorrupt, "free page %d next pointer %d out of range", id, nextFree)
		}
		h.freeHead = nextFree
		return id, nil
	}
	if h.pageAlloc >= 0xFFFFFFF0 {
		return 0, core.Newf(core.KindStorageFull, "hash index page space exhausted")
	}
	id := h.pageAlloc
	h.pageAlloc++
	return id, nil
}

func (h *HashIndex) freePageLocked(id uint32) error {
	raw := newHashPage(hashPageFree, id)
	binary.LittleEndian.PutUint32(raw[12:16], h.freeHead)
	binary.LittleEndian.PutUint32(raw[28:32], hashPageCRC(raw))
	if err := h.writePageLocked(id, raw); err != nil {
		return err
	}
	h.freeHead = id
	return nil
}

func (h *HashIndex) bucketForLocked(key []byte) uint32 {
	return uint32(XXHash64(key, 0)) & (h.bucketCount - 1)
}

// loadAndValidateLocked parses meta, directory and all bucket chains,
// validating structural integrity and checksums.
func (h *HashIndex) loadAndValidateLocked() error {
	fi, err := h.file.Stat()
	if err != nil {
		return core.Wrap(core.KindIO, err, "stat hash index %q", h.path)
	}
	if fi.Size() < int64(2*hashPageSize) || fi.Size()%hashPageSize != 0 {
		return core.Newf(core.KindCorrupt, "hash index %q has invalid size %d", h.path, fi.Size())
	}
	// Header meta is read with pageAlloc unknown; read raw page 0 directly.
	metaRaw := make([]byte, hashPageSize)
	if _, err := h.file.ReadAt(metaRaw, 0); err != nil {
		return core.Wrap(core.KindIO, err, "read hash index meta page")
	}
	typ, pid, next, count, used, err := parseHashHeader(metaRaw)
	if err != nil {
		return err
	}
	if typ != hashPageMeta || pid != 0 || next != 0 || count != 0 || used != 0 {
		return core.Newf(core.KindCorrupt, "hash index meta page header is invalid")
	}
	version := binary.LittleEndian.Uint32(metaRaw[hashMetaVersionOff:])
	if version != hashFormatVersion {
		return core.Newf(core.KindValidation, "unsupported hash index format version %d", version)
	}
	bucketCount := binary.LittleEndian.Uint32(metaRaw[hashMetaBucketsOff:])
	if bucketCount < hashInitialBuckets || bucketCount > hashMaxBuckets || bucketCount&(bucketCount-1) != 0 {
		return core.Newf(core.KindCorrupt, "hash index bucket count %d is invalid (must be a power of two >= %d)", bucketCount, hashInitialBuckets)
	}
	uniqueFlag := binary.LittleEndian.Uint32(metaRaw[hashMetaUniqueOff:])
	if uniqueFlag > 1 || binary.LittleEndian.Uint32(metaRaw[hashMetaReservedOff:]) != 0 {
		return core.Newf(core.KindCorrupt, "hash index meta flags are invalid")
	}
	entryCountMeta := binary.LittleEndian.Uint64(metaRaw[hashMetaEntryCountOff:])
	specHash := binary.LittleEndian.Uint64(metaRaw[hashMetaSpecHashOff:])
	if specHash != h.specHash {
		return core.Newf(core.KindValidation, "hash index %q spec does not match the file on disk", h.path)
	}
	if (uniqueFlag == 1) != h.unique {
		return core.Newf(core.KindValidation, "hash index %q unique flag does not match spec", h.path)
	}
	pageAlloc := binary.LittleEndian.Uint32(metaRaw[hashMetaPageAllocOff:])
	freeHead := binary.LittleEndian.Uint32(metaRaw[hashMetaFreeHeadOff:])
	if pageAlloc < 2 || int64(pageAlloc)*hashPageSize != fi.Size() {
		return core.Newf(core.KindCorrupt, "hash index pageAlloc %d does not match file size %d", pageAlloc, fi.Size())
	}
	if freeHead != 0 && freeHead >= pageAlloc {
		return core.Newf(core.KindCorrupt, "hash index freeHead %d out of range", freeHead)
	}
	h.bucketCount = bucketCount
	h.dirPages = (bucketCount + hashDirEntriesPerPage - 1) / hashDirEntriesPerPage
	h.pageAlloc = pageAlloc
	h.freeHead = freeHead
	if h.pageAlloc < 1+h.dirPages {
		return core.Newf(core.KindCorrupt, "hash index pageAlloc %d too small for %d directory pages", h.pageAlloc, h.dirPages)
	}
	// Verify all pages' headers/CRC first (including free pages).
	pageTypes := make([]uint32, h.pageAlloc)
	pageNext := make([]uint32, h.pageAlloc)
	pageTypes[0] = hashPageMeta
	for id := uint32(1); id < h.pageAlloc; id++ {
		raw, rerr := h.readPageLocked(id)
		if rerr != nil {
			return rerr
		}
		t, _, nxt, cnt, used, herr := parseHashHeader(raw)
		if herr != nil {
			return herr
		}
		switch t {
		case hashPageDir:
			if cnt > hashDirEntriesPerPage || used != cnt*8 {
				return core.Newf(core.KindCorrupt, "hash directory page %d has invalid count/used bytes", id)
			}
		case hashPageBucket:
			if _, perr := parseBucketEntries(raw, cnt, used); perr != nil {
				return perr
			}
		case hashPageFree:
			if cnt != 0 || used != 0 {
				return core.Newf(core.KindCorrupt, "free page %d has invalid count/used bytes", id)
			}
		default:
			return core.Newf(core.KindCorrupt, "unexpected page type %d at page %d", t, id)
		}
		pageTypes[id] = t
		pageNext[id] = nxt
	}
	// Directory pages must be ids 1..dirPages.
	heads := make([]uint32, bucketCount)
	for d := uint32(0); d < h.dirPages; d++ {
		pageID := d + 1
		if pageTypes[pageID] != hashPageDir {
			return core.Newf(core.KindCorrupt, "hash directory page %d has type %d", pageID, pageTypes[pageID])
		}
		raw, err := h.readPageLocked(pageID)
		if err != nil {
			return err
		}
		_, _, _, cnt, _, _ := parseHashHeader(raw)
		start := int(d) * hashDirEntriesPerPage
		for i := 0; i < int(cnt); i++ {
			head := uint32(binary.LittleEndian.Uint64(raw[hashHeaderSize+i*8:]))
			if start+i >= len(heads) {
				return core.Newf(core.KindCorrupt, "hash directory has entries beyond bucket count")
			}
			heads[start+i] = head
		}
		// Remaining slots must be zero.
		for i := int(cnt); i < hashDirEntriesPerPage; i++ {
			if binary.LittleEndian.Uint64(raw[hashHeaderSize+i*8:]) != 0 {
				return core.Newf(core.KindCorrupt, "hash directory page %d has nonzero unused slots", pageID)
			}
		}
	}
	// Validate bucket chains: no cycles, every entry hashes to its bucket,
	// unique indexes contain no duplicate keys, and count matches meta.
	visited := make(map[uint32]bool)
	var total uint64
	var uniqueKeys map[string]DocRef
	if h.unique {
		uniqueKeys = make(map[string]DocRef)
	}
	for bucket := uint32(0); bucket < bucketCount; bucket++ {
		pageID := heads[bucket]
		for pageID != 0 {
			if pageID >= h.pageAlloc {
				return core.Newf(core.KindCorrupt, "bucket %d head %d out of range", bucket, pageID)
			}
			if visited[pageID] {
				return core.Newf(core.KindCorrupt, "hash bucket chain cycle at page %d", pageID)
			}
			visited[pageID] = true
			if pageTypes[pageID] != hashPageBucket {
				return core.Newf(core.KindCorrupt, "bucket %d references page %d of type %d", bucket, pageID, pageTypes[pageID])
			}
			raw, err := h.readPageLocked(pageID)
			if err != nil {
				return err
			}
			_, _, _, cnt, used, _ := parseHashHeader(raw)
			recs, err := parseBucketEntries(raw, cnt, used)
			if err != nil {
				return err
			}
			for _, rec := range recs {
				if uint32(XXHash64(rec.key, 0))&(bucketCount-1) != bucket {
					return core.Newf(core.KindCorrupt, "hash entry in bucket %d does not hash to that bucket", bucket)
				}
				if h.unique {
					ks := string(rec.key)
					if prev, ok := uniqueKeys[ks]; ok && prev != rec.ref {
						return core.Newf(core.KindCorrupt, "unique hash index contains duplicate key %q", ks)
					}
					uniqueKeys[ks] = rec.ref
				}
				total++
			}
			pageID = pageNext[pageID]
		}
	}
	// Free list chain validation.
	seenFree := make(map[uint32]bool)
	for id := freeHead; id != 0; {
		if id >= h.pageAlloc || seenFree[id] {
			return core.Newf(core.KindCorrupt, "hash free list is invalid at page %d", id)
		}
		seenFree[id] = true
		if pageTypes[id] != hashPageFree {
			return core.Newf(core.KindCorrupt, "free list page %d has type %d", id, pageTypes[id])
		}
		id = pageNext[id]
	}
	// All pages should be either free or referenced? Orphan bucket pages may
	// exist transiently from an interrupted rehash; they keep valid CRCs and
	// are tolerated. Directory + bucket pages reachable; unknown Dir pages
	// beyond dirPages are treated as corrupt.
	for id := uint32(1); id < h.pageAlloc; id++ {
		if pageTypes[id] == hashPageDir && id > h.dirPages {
			return core.Newf(core.KindCorrupt, "unexpected directory page %d", id)
		}
	}
	if total != entryCountMeta {
		return core.Newf(core.KindCorrupt, "hash index entry count %d does not match meta %d", total, entryCountMeta)
	}
	h.entryCount = total
	h.heads = heads
	return nil
}

func (h *HashIndex) Spec() *IndexSpec {
	if h == nil {
		return nil
	}
	return &h.spec
}

// Insert adds key -> doc. Non-unique indexes store each distinct DocRef
// (multiple versions of one document may coexist for MVCC snapshots); an exact
// duplicate DocRef is idempotent. In unique mode a conflicting DocRef (same
// key, different DocID) returns core.KindDuplicateKey and the same DocID with a
// new version updates the stored entry in place.
func (h *HashIndex) Insert(k IndexKey, d DocRef) error {
	if h == nil {
		return core.Newf(core.KindInternal, "nil hash index")
	}
	if len(k.Bytes) > hashMaxKeyLen {
		return core.Newf(core.KindValidation, "hash index key length %d exceeds limit %d", len(k.Bytes), hashMaxKeyLen)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.file == nil {
		return core.Newf(core.KindIO, "hash index %q is closed", h.path)
	}
	key := append([]byte(nil), k.Bytes...)
	bucket := h.bucketForLocked(key)
	head := h.heads[bucket]
	// Walk chain looking for an existing entry for this key/docID.
	var (
		pageID   = head
		changed  bool
		inserted bool
	)
	for pageID != 0 {
		raw, err := h.readPageLocked(pageID)
		if err != nil {
			return err
		}
		typ, _, next, cnt, used, herr := parseHashHeader(raw)
		if herr != nil {
			return herr
		}
		if typ != hashPageBucket {
			return core.Newf(core.KindCorrupt, "hash bucket %d references page %d of type %d", bucket, pageID, typ)
		}
		recs, perr := parseBucketEntries(raw, cnt, used)
		if perr != nil {
			return perr
		}
		for i := range recs {
			if string(recs[i].key) != string(key) {
				continue
			}
			if recs[i].ref == d {
				return nil // idempotent exact DocRef
			}
			if h.unique {
				if recs[i].ref.DocID == d.DocID {
					// Same document, newer version: keep a single entry per
					// unique key and update the stored version in place.
					recs[i].ref = d
					rawOut, eerr := encodeBucketPage(pageID, next, recs)
					if eerr != nil {
						return eerr
					}
					if werr := h.writePageLocked(pageID, rawOut); werr != nil {
						return werr
					}
					changed = true
					return h.finishWriteLocked(changed, false)
				}
				return &core.Error{
					Kind: core.KindDuplicateKey,
					Msg:  fmt.Sprintf("duplicate key in unique hash index %q", h.spec.Name),
					Key:  fmt.Sprintf("%x", key),
					Details: map[string]string{
						"index":        h.spec.Name,
						"existing_doc": fmt.Sprintf("%d", recs[i].ref.DocID),
						"new_doc":      fmt.Sprintf("%d", d.DocID),
					},
				}
			}
		}
		pageID = next
	}
	// New entry: append to an existing chain page with enough room, or allocate.
	entrySize := uint32(hashEntryHeaderSize + len(key))
	// Re-walk to find any page with room (last page may not be the only one).
	pageID = head
	var (
		attachPageID uint32
		attachRecs   []hashRecord
		attachNext   uint32
		lastPageID   uint32
	)
	for pageID != 0 {
		raw, err := h.readPageLocked(pageID)
		if err != nil {
			return err
		}
		typ, _, next, cnt, used, herr := parseHashHeader(raw)
		if herr != nil {
			return herr
		}
		if typ != hashPageBucket {
			return core.Newf(core.KindCorrupt, "hash bucket %d references page %d of type %d", bucket, pageID, typ)
		}
		recs, perr := parseBucketEntries(raw, cnt, used)
		if perr != nil {
			return perr
		}
		if used+entrySize <= hashBodyCap {
			attachPageID = pageID
			attachRecs = recs
			attachNext = next
			break
		}
		lastPageID = pageID
		pageID = next
	}
	newRec := hashRecord{key: key, ref: d}
	if attachPageID != 0 {
		attachRecs = append(attachRecs, newRec)
		rawOut, eerr := encodeBucketPage(attachPageID, attachNext, attachRecs)
		if eerr != nil {
			return eerr
		}
		if werr := h.writePageLocked(attachPageID, rawOut); werr != nil {
			return werr
		}
		inserted = true
	} else {
		newID, aerr := h.allocPageLocked()
		if aerr != nil {
			return aerr
		}
		rawOut, eerr := encodeBucketPage(newID, 0, []hashRecord{newRec})
		if eerr != nil {
			return eerr
		}
		if werr := h.writePageLocked(newID, rawOut); werr != nil {
			return werr
		}
		if head == 0 {
			h.heads[bucket] = newID
			if derr := h.writeBucketHeadLocked(bucket, newID); derr != nil {
				return derr
			}
		} else {
			// Link the last page of the chain to the new page.
			rawLast, rerr := h.readPageLocked(lastPageID)
			if rerr != nil {
				return rerr
			}
			_, _, lnNext, lcnt, lused, lherr := parseHashHeader(rawLast)
			if lherr != nil {
				return lherr
			}
			lrecs, lperr := parseBucketEntries(rawLast, lcnt, lused)
			if lperr != nil {
				return lperr
			}
			// The last page should have had next == 0 because we exhausted the chain.
			if lnNext != 0 {
				return core.Newf(core.KindCorrupt, "hash bucket chain changed during insert")
			}
			rawLastOut, eerr := encodeBucketPage(lastPageID, newID, lrecs)
			if eerr != nil {
				return eerr
			}
			if werr := h.writePageLocked(lastPageID, rawLastOut); werr != nil {
				return werr
			}
		}
		inserted = true
	}
	if inserted {
		h.entryCount++
	}
	changed = inserted
	// Grow (double + rehash) when load factor exceeds the threshold.
	if inserted && h.entryCount > uint64(h.bucketCount)*hashLoadFactor && h.bucketCount < hashMaxBuckets {
		if err := h.rehashLocked(h.bucketCount * 2); err != nil {
			return err
		}
		changed = false // rehash writes complete meta
	}
	return h.finishWriteLocked(changed, false)
}

func (h *HashIndex) finishWriteLocked(changed bool, skipMeta bool) error {
	if !changed || skipMeta {
		return nil
	}
	if err := h.writeMetaLocked(); err != nil {
		return err
	}
	return nil
}

// Remove deletes key -> doc (exact DocRef match). Removing a missing entry is
// a no-op.
func (h *HashIndex) Remove(k IndexKey, d DocRef) error {
	if h == nil {
		return core.Newf(core.KindInternal, "nil hash index")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.file == nil {
		return core.Newf(core.KindIO, "hash index %q is closed", h.path)
	}
	bucket := h.bucketForLocked(k.Bytes)
	head := h.heads[bucket]
	var prevID uint32
	pageID := head
	removed := false
	for pageID != 0 {
		raw, err := h.readPageLocked(pageID)
		if err != nil {
			return err
		}
		typ, _, next, cnt, used, herr := parseHashHeader(raw)
		if herr != nil {
			return herr
		}
		if typ != hashPageBucket {
			return core.Newf(core.KindCorrupt, "hash bucket %d references page %d of type %d", bucket, pageID, typ)
		}
		recs, perr := parseBucketEntries(raw, cnt, used)
		if perr != nil {
			return perr
		}
		kept := recs[:0]
		pageRemoved := false
		for _, rec := range recs {
			if string(rec.key) == string(k.Bytes) && rec.ref.DocID == d.DocID && rec.ref.Version == d.Version {
				pageRemoved = true
				continue
			}
			kept = append(kept, rec)
		}
		if !pageRemoved {
			prevID = pageID
			pageID = next
			continue
		}
		removed = true
		if len(kept) == 0 {
			// Unlink and free this page.
			if prevID == 0 {
				h.heads[bucket] = next
				if derr := h.writeBucketHeadLocked(bucket, next); derr != nil {
					return derr
				}
			} else {
				prevRaw, rerr := h.readPageLocked(prevID)
				if rerr != nil {
					return rerr
				}
				_, _, _, pcnt, pused, pherr := parseHashHeader(prevRaw)
				if pherr != nil {
					return pherr
				}
				precs, perr := parseBucketEntries(prevRaw, pcnt, pused)
				if perr != nil {
					return perr
				}
				prevOut, eerr := encodeBucketPage(prevID, next, precs)
				if eerr != nil {
					return eerr
				}
				if werr := h.writePageLocked(prevID, prevOut); werr != nil {
					return werr
				}
			}
			if ferr := h.freePageLocked(pageID); ferr != nil {
				return ferr
			}
		} else {
			out, eerr := encodeBucketPage(pageID, next, kept)
			if eerr != nil {
				return eerr
			}
			if werr := h.writePageLocked(pageID, out); werr != nil {
				return werr
			}
		}
		break
	}
	if !removed {
		return nil
	}
	if h.entryCount > 0 {
		h.entryCount--
	}
	return h.writeMetaLocked()
}

// LookupEq returns all DocRefs stored under key, sorted by DocID then Version.
func (h *HashIndex) LookupEq(k IndexKey) ([]DocRef, error) {
	if h == nil {
		return nil, core.Newf(core.KindInternal, "nil hash index")
	}
	if len(k.Bytes) > hashMaxKeyLen {
		return nil, core.Newf(core.KindValidation, "hash index key length %d exceeds limit %d", len(k.Bytes), hashMaxKeyLen)
	}
	h.lookups.Add(1)
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed || h.file == nil {
		return nil, core.Newf(core.KindIO, "hash index %q is closed", h.path)
	}
	bucket := h.bucketForLocked(k.Bytes)
	pageID := h.heads[bucket]
	var out []DocRef
	for pageID != 0 {
		raw, err := h.readPageLocked(pageID)
		if err != nil {
			return nil, err
		}
		typ, _, next, cnt, used, herr := parseHashHeader(raw)
		if herr != nil {
			return nil, herr
		}
		if typ != hashPageBucket {
			return nil, core.Newf(core.KindCorrupt, "hash bucket %d references page %d of type %d", bucket, pageID, typ)
		}
		recs, perr := parseBucketEntries(raw, cnt, used)
		if perr != nil {
			return nil, perr
		}
		for _, rec := range recs {
			if string(rec.key) == string(k.Bytes) {
				out = append(out, rec.ref)
			}
		}
		pageID = next
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].DocID != out[j].DocID {
			return out[i].DocID < out[j].DocID
		}
		return out[i].Version < out[j].Version
	})
	return out, nil
}

// LookupRange is not supported by hash indexes (total order is not preserved).
func (h *HashIndex) LookupRange(lo, hi *IndexKey) ([]DocRef, error) {
	return nil, core.Newf(core.KindUnsupported, "range scan on hash index")
}

// Stats returns index counters.
func (h *HashIndex) Stats() IndexStats {
	if h == nil {
		return IndexStats{}
	}
	h.mu.RLock()
	entries := h.entryCount
	pages := h.pageAlloc
	h.mu.RUnlock()
	return IndexStats{
		Entries: entries,
		Bytes:   uint64(pages) * hashPageSize,
		Lookups: h.lookups.Load(),
	}
}

// ---------------------------------------------------------------- rehash ---

// rehashLocked rewrites the index into a new file with newBucketCount buckets
// (atomically via temp + fsync + rename) and swaps the open handle. Caller
// holds h.mu for writing.
func (h *HashIndex) rehashLocked(newBucketCount uint32) error {
	if newBucketCount < h.bucketCount || newBucketCount > hashMaxBuckets || newBucketCount&(newBucketCount-1) != 0 {
		return core.Newf(core.KindValidation, "invalid rehash bucket count %d", newBucketCount)
	}
	// Collect all live entries from the current file.
	var all []hashRecord
	var count uint64
	for bucket := uint32(0); bucket < h.bucketCount; bucket++ {
		pageID := h.heads[bucket]
		seen := 0
		for pageID != 0 {
			raw, err := h.readPageLocked(pageID)
			if err != nil {
				return err
			}
			typ, _, next, cnt, used, herr := parseHashHeader(raw)
			if herr != nil {
				return herr
			}
			if typ != hashPageBucket {
				return core.Newf(core.KindCorrupt, "hash bucket %d references non-bucket page %d", bucket, pageID)
			}
			recs, perr := parseBucketEntries(raw, cnt, used)
			if perr != nil {
				return perr
			}
			for _, rec := range recs {
				key := append([]byte(nil), rec.key...)
				all = append(all, hashRecord{key: key, ref: rec.ref})
				count++
			}
			pageID = next
			seen++
			if seen > int(h.pageAlloc) {
				return core.Newf(core.KindCorrupt, "hash bucket chain too long during rehash")
			}
		}
	}
	if count != h.entryCount {
		return core.Newf(core.KindCorrupt, "hash index entry count drift during rehash: %d vs %d", count, h.entryCount)
	}
	// Partition entries into new buckets.
	grouped := make(map[uint32][]hashRecord)
	for _, rec := range all {
		b := uint32(XXHash64(rec.key, 0)) & (newBucketCount - 1)
		grouped[b] = append(grouped[b], rec)
	}
	// Build directory pages and bucket pages in memory.
	newDirPages := (newBucketCount + hashDirEntriesPerPage - 1) / hashDirEntriesPerPage
	heads := make([]uint32, newBucketCount)
	nextPageID := uint32(1) + newDirPages
	// Allocate pages per bucket contiguously; compute chains.
	type pageSpec struct {
		id   uint32
		recs []hashRecord
		next uint32
	}
	var specs []pageSpec
	for b := uint32(0); b < newBucketCount; b++ {
		recs := grouped[b]
		if len(recs) == 0 {
			continue
		}
		// Split recs into pages bounded by body capacity.
		var chunks [][]hashRecord
		cur := make([]hashRecord, 0, 8)
		curBytes := uint32(0)
		for _, rec := range recs {
			sz := uint32(hashEntryHeaderSize + len(rec.key))
			if curBytes+sz > hashBodyCap && len(cur) > 0 {
				chunks = append(chunks, cur)
				cur = make([]hashRecord, 0, 8)
				curBytes = 0
			}
			cur = append(cur, rec)
			curBytes += sz
		}
		if len(cur) > 0 {
			chunks = append(chunks, cur)
		}
		ids := make([]uint32, len(chunks))
		for i := range chunks {
			ids[i] = nextPageID
			nextPageID++
		}
		for i, chunk := range chunks {
			next := uint32(0)
			if i+1 < len(ids) {
				next = ids[i+1]
			}
			specs = append(specs, pageSpec{id: ids[i], recs: chunk, next: next})
		}
		heads[b] = ids[0]
	}
	// Assign IDs for chunks in the same order we added ids; rebuild specs with
	// matching IDs (nextPageID above advanced in the same nested loop order, so
	// specs ids equal ids).
	newPageAlloc := nextPageID
	// Encode directory pages.
	var dirRaw []byte
	for d := uint32(0); d < newDirPages; d++ {
		start := int(d) * hashDirEntriesPerPage
		n := hashDirEntriesPerPage
		if start+n > len(heads) {
			n = len(heads) - start
		}
		dirRaw = append(dirRaw, encodeDirPage(d+1, heads, start, n)...)
	}
	// Encode bucket pages (specs order is increasing ID order).
	var bucketRaw []byte
	expectedID := uint32(1) + newDirPages
	for _, sp := range specs {
		if sp.id != expectedID {
			return core.Newf(core.KindInternal, "rehash page id mismatch: %d vs %d", sp.id, expectedID)
		}
		raw, err := encodeBucketPage(sp.id, sp.next, sp.recs)
		if err != nil {
			return err
		}
		bucketRaw = append(bucketRaw, raw...)
		expectedID++
	}
	if expectedID != newPageAlloc {
		return core.Newf(core.KindInternal, "rehash page allocation mismatch")
	}
	metaRaw := encodeMetaPage(h.specHash, h.unique, newBucketCount, count, newPageAlloc, 0)
	// Write the complete new file atomically.
	tmpPath := h.path + ".rehash.tmp"
	tf, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return core.Wrap(core.KindIO, err, "create hash rehash temp %q", tmpPath)
	}
	cleanup := func() {
		_ = tf.Close()
		_ = os.Remove(tmpPath)
	}
	writeAll := func(b []byte) error {
		for len(b) > 0 {
			n, werr := tf.Write(b)
			if n > 0 {
				b = b[n:]
			}
			if werr != nil {
				return werr
			}
			if n == 0 {
				return io.ErrShortWrite
			}
		}
		return nil
	}
	if err := writeAll(metaRaw); err != nil {
		cleanup()
		return core.Wrap(core.KindIO, err, "write hash rehash meta")
	}
	if err := writeAll(dirRaw); err != nil {
		cleanup()
		return core.Wrap(core.KindIO, err, "write hash rehash directory")
	}
	if err := writeAll(bucketRaw); err != nil {
		cleanup()
		return core.Wrap(core.KindIO, err, "write hash rehash buckets")
	}
	if err := tf.Sync(); err != nil {
		cleanup()
		return core.Wrap(core.KindIO, err, "sync hash rehash temp")
	}
	if err := tf.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return core.Wrap(core.KindIO, err, "close hash rehash temp")
	}
	if err := os.Rename(tmpPath, h.path); err != nil {
		_ = os.Remove(tmpPath)
		return core.Wrap(core.KindIO, err, "rename hash rehash temp")
	}
	dir := filepath.Dir(h.path)
	if dir != "" && dir != "." {
		_ = syncDir(dir)
	}
	// Swap the open file handle.
	if h.file != nil {
		_ = h.file.Close()
	}
	nf, err := os.OpenFile(h.path, os.O_RDWR, 0o644)
	if err != nil {
		h.file = nil
		return core.Wrap(core.KindIO, err, "reopen hash index after rehash")
	}
	h.file = nf
	h.bucketCount = newBucketCount
	h.dirPages = newDirPages
	h.pageAlloc = newPageAlloc
	h.freeHead = 0
	h.heads = heads
	return nil
}

// Sync flushes the meta page and file data to stable storage.
func (h *HashIndex) Sync() error {
	if h == nil {
		return core.Newf(core.KindInternal, "nil hash index")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.syncLocked()
}

func (h *HashIndex) syncLocked() error {
	if h.closed || h.file == nil {
		return core.Newf(core.KindIO, "hash index %q is closed", h.path)
	}
	if err := h.writeMetaLocked(); err != nil {
		return err
	}
	if err := h.file.Sync(); err != nil {
		return core.Wrap(core.KindIO, err, "sync hash index %q", h.path)
	}
	return nil
}

// Close syncs and closes the index. It is idempotent.
func (h *HashIndex) Close() error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	var firstErr error
	if h.file != nil {
		if err := h.writeMetaLocked(); err != nil {
			firstErr = err
		}
		if err := h.file.Sync(); err != nil && firstErr == nil {
			firstErr = core.Wrap(core.KindIO, err, "sync hash index %q", h.path)
		}
		if err := h.file.Close(); err != nil && firstErr == nil {
			firstErr = core.Wrap(core.KindIO, err, "close hash index %q", h.path)
		}
	}
	h.file = nil
	h.closed = true
	return firstErr
}

// Path returns the index file path.
func (h *HashIndex) Path() string {
	if h == nil {
		return ""
	}
	return h.path
}

// BucketCount returns the current bucket count (for tests/metrics).
func (h *HashIndex) BucketCount() uint32 {
	if h == nil {
		return 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.bucketCount
}

// EntryCount returns the number of indexed (key, DocRef) entries.
func (h *HashIndex) EntryCount() uint64 {
	if h == nil {
		return 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.entryCount
}

// Unique reports whether unique enforcement is enabled.
func (h *HashIndex) Unique() bool {
	if h == nil {
		return false
	}
	return h.unique
}

var _ Index = (*HashIndex)(nil)
