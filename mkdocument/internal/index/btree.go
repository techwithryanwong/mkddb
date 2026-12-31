package index

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// BTreeIndex is the persistent ordered B+tree index (task M3-02).
//
// Entries are full (IndexKey, DocRef) tuples sorted by key bytes, then DocID,
// then Version; equal keys may span leaf pages and are always sorted by
// DocRef. Internal separators are the minimum tuple of the child to their
// right, so routing is a single binary search on the full tuple. Leaf pages
// are doubly linked for forward and reverse range scans.
//
// Durability: every page has a CRC32C; pages are written atomically with
// pwrite, and structural updates (splits, root changes, page allocation/free,
// entry counts) persist the meta page. Reopening validates every page header,
// checksum, tree invariants (sorted order, balanced leaf depth, separator
// minima, leaf links) and the free list; any torn/corrupted page returns
// core.KindCorrupt. LookupRange/ScanRange bounds are inclusive; nil means
// unbounded. BulkLoad rebuilds the tree bottom-up and replaces the file
// atomically (temp + fsync + rename).
//
// All methods are guarded by an internal RWMutex.
type BTreeIndex struct {
	spec IndexSpec

	path     string
	specHash uint64

	mu         sync.RWMutex
	file       *os.File
	closed     bool
	root       uint32
	height     uint32
	entryCount uint64
	pageAlloc  uint32
	freeHead   uint32
	keySchemaV uint32

	lookups    atomic.Uint64
	rangeScans atomic.Uint64
}

// KeyEntry is one (key, DocRef) pair for BulkLoad.
type KeyEntry struct {
	Key IndexKey
	Doc DocRef
}

// BTreeEntry and KeyValue are aliases for KeyEntry.
type BTreeEntry = KeyEntry
type KeyValue = KeyEntry

// OpenBTreeIndex opens or creates a persistent B+tree index at path. A fresh
// file (missing or zero-length) gets an empty meta page. Existing files are
// validated fully; corruption yields kind Corrupt, a mismatched index spec
// yields kind Validation.
func OpenBTreeIndex(spec IndexSpec, path string) (*BTreeIndex, error) {
	if path == "" {
		return nil, core.Newf(core.KindValidation, "btree index path must not be empty")
	}
	sh := hashSpecHash(spec)
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, core.Wrap(core.KindIO, err, "create btree index directory %q", dir)
		}
	}
	fi, statErr := os.Stat(path)
	fresh := os.IsNotExist(statErr)
	if statErr != nil && !fresh {
		return nil, core.Wrap(core.KindIO, statErr, "stat btree index %q", path)
	}
	if !fresh && fi.Size() == 0 {
		fresh = true
	}
	if fresh {
		_ = os.Remove(path)
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
		if err != nil {
			return nil, core.Wrap(core.KindIO, err, "create btree index %q", path)
		}
		b := &BTreeIndex{
			spec: spec, path: path, specHash: sh,
			file: f, root: 0, height: 0, entryCount: 0,
			pageAlloc: 1, freeHead: 0, keySchemaV: btreeKeySchemaVersion,
		}
		meta := encodeBTreeMetaPage(sh, b.keySchemaV, 0, 0, 1, 0, 0)
		if _, werr := f.WriteAt(meta, 0); werr != nil {
			_ = f.Close()
			return nil, core.Wrap(core.KindIO, werr, "write fresh btree meta %q", path)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, core.Wrap(core.KindIO, err, "sync fresh btree index %q", path)
		}
		if dir != "" && dir != "." {
			_ = syncDir(dir)
		}
		return b, nil
	}

	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "open btree index %q", path)
	}
	b := &BTreeIndex{spec: spec, path: path, specHash: sh, file: f}
	if err := b.loadMetaLocked(); err != nil {
		_ = f.Close()
		return nil, err
	}
	if err := b.checkInvariantsLocked(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return b, nil
}

// NewBTreeIndex creates a fresh B+tree index, replacing any existing file.
func NewBTreeIndex(spec IndexSpec, path string) (*BTreeIndex, error) {
	if path != "" {
		_ = os.Remove(path)
	}
	return OpenBTreeIndex(spec, path)
}

// BulkLoadBTreeIndex creates a fresh index and bulk-loads entries.
func BulkLoadBTreeIndex(spec IndexSpec, path string, entries []KeyEntry) (*BTreeIndex, error) {
	b, err := NewBTreeIndex(spec, path)
	if err != nil {
		return nil, err
	}
	if err := b.BulkLoad(entries); err != nil {
		_ = b.Close()
		return nil, err
	}
	return b, nil
}

func (b *BTreeIndex) loadMetaLocked() error {
	fi, err := b.file.Stat()
	if err != nil {
		return core.Wrap(core.KindIO, err, "stat btree index %q", b.path)
	}
	size := fi.Size()
	if size < btreePageSize || size%btreePageSize != 0 {
		return core.Newf(core.KindCorrupt, "btree index %q has invalid size %d", b.path, size)
	}
	raw := make([]byte, btreePageSize)
	if _, err := b.file.ReadAt(raw, 0); err != nil {
		return core.Wrap(core.KindIO, err, "read btree meta page")
	}
	typ, pageID, next, prev, count, used, err := parseBTreeHeader(raw)
	if err != nil {
		return err
	}
	if typ != btreePageMeta || pageID != 0 || next != 0 || prev != 0 || count != 0 || used != 0 {
		return core.Newf(core.KindCorrupt, "btree meta page header is invalid")
	}
	version := binary.LittleEndian.Uint32(raw[btreeMetaVersionOff:])
	if version != btreeFormatVersion {
		return core.Newf(core.KindValidation, "unsupported btree format version %d", version)
	}
	keySchema := binary.LittleEndian.Uint32(raw[btreeMetaKeySchemaOff:])
	if keySchema == 0 {
		return core.Newf(core.KindCorrupt, "btree key schema version is zero")
	}
	if keySchema != btreeKeySchemaVersion {
		return core.Newf(core.KindValidation, "unsupported btree key schema version %d", keySchema)
	}
	root := binary.LittleEndian.Uint32(raw[btreeMetaRootOff:])
	height := binary.LittleEndian.Uint32(raw[btreeMetaHeightOff:])
	entryCount := binary.LittleEndian.Uint64(raw[btreeMetaEntryCountOff:])
	specHash := binary.LittleEndian.Uint64(raw[btreeMetaSpecHashOff:])
	if specHash != b.specHash {
		return core.Newf(core.KindValidation, "btree index %q spec does not match the file on disk", b.path)
	}
	pageAlloc := binary.LittleEndian.Uint32(raw[btreeMetaPageAllocOff:])
	freeHead := binary.LittleEndian.Uint32(raw[btreeMetaFreeHeadOff:])
	if pageAlloc < 1 || int64(pageAlloc)*btreePageSize != size {
		return core.Newf(core.KindCorrupt, "btree pageAlloc %d does not match file size %d", pageAlloc, size)
	}
	if freeHead >= pageAlloc && freeHead != 0 {
		return core.Newf(core.KindCorrupt, "btree freeHead %d out of range", freeHead)
	}
	if root == 0 {
		if height != 0 || entryCount != 0 {
			return core.Newf(core.KindCorrupt, "btree empty root has height %d or entries %d", height, entryCount)
		}
	} else {
		if root >= pageAlloc || height == 0 {
			return core.Newf(core.KindCorrupt, "btree root %d / height %d is invalid", root, height)
		}
	}
	b.root = root
	b.height = height
	b.entryCount = entryCount
	b.pageAlloc = pageAlloc
	b.freeHead = freeHead
	b.keySchemaV = keySchema
	return nil
}

func (b *BTreeIndex) writeMetaLocked() error {
	raw := encodeBTreeMetaPage(b.specHash, b.keySchemaV, b.root, b.height, b.pageAlloc, b.freeHead, b.entryCount)
	return b.writePageLocked(0, raw)
}

func (b *BTreeIndex) readRawPageLocked(pageID uint32) ([]byte, error) {
	if b.closed || b.file == nil {
		return nil, core.Newf(core.KindIO, "btree index %q is closed", b.path)
	}
	if pageID >= b.pageAlloc {
		return nil, core.Newf(core.KindCorrupt, "btree page %d out of range (pageAlloc=%d)", pageID, b.pageAlloc)
	}
	raw := make([]byte, btreePageSize)
	off := int64(pageID) * btreePageSize
	total := 0
	for total < len(raw) {
		n, err := b.file.ReadAt(raw[total:], off+int64(total))
		if n > 0 {
			total += n
		}
		if err != nil {
			if err == io.EOF && total == len(raw) {
				break
			}
			return nil, core.Wrap(core.KindIO, err, "read btree page %d of %q", pageID, b.path)
		}
		if n == 0 {
			return nil, core.Newf(core.KindCorrupt, "short read at btree page %d", pageID)
		}
	}
	return raw, nil
}

func (b *BTreeIndex) readPageLocked(pageID uint32) (*btreePage, error) {
	raw, err := b.readRawPageLocked(pageID)
	if err != nil {
		return nil, err
	}
	pg, err := decodeBTreePage(raw)
	if err != nil {
		return nil, err
	}
	if pg.pageID != pageID {
		return nil, core.Newf(core.KindCorrupt, "btree page %d header claims page %d", pageID, pg.pageID)
	}
	return pg, nil
}

func (b *BTreeIndex) writePageLocked(pageID uint32, raw []byte) error {
	if b.closed || b.file == nil {
		return core.Newf(core.KindIO, "btree index %q is closed", b.path)
	}
	if len(raw) != btreePageSize {
		return core.Newf(core.KindValidation, "btree page size %d != %d", len(raw), btreePageSize)
	}
	off := int64(pageID) * btreePageSize
	total := 0
	for total < len(raw) {
		n, err := b.file.WriteAt(raw[total:], off+int64(total))
		if n > 0 {
			total += n
		}
		if err != nil {
			return core.Wrap(core.KindIO, err, "write btree page %d of %q", pageID, b.path)
		}
		if n == 0 {
			return core.Newf(core.KindIO, "short write at btree page %d", pageID)
		}
	}
	return nil
}

func (b *BTreeIndex) allocPageLocked() (uint32, error) {
	if b.freeHead != 0 {
		id := b.freeHead
		pg, err := b.readPageLocked(id)
		if err != nil {
			return 0, err
		}
		if pg.typ != btreePageFree || pg.count != 0 || pg.used != 0 || pg.prev != 0 {
			return 0, core.Newf(core.KindCorrupt, "btree free page %d has invalid content", id)
		}
		next := pg.next
		if next != 0 && next >= b.pageAlloc {
			return 0, core.Newf(core.KindCorrupt, "btree free page %d next %d out of range", id, next)
		}
		b.freeHead = next
		return id, nil
	}
	if b.pageAlloc >= 0xFFFFFFF0 {
		return 0, core.Newf(core.KindStorageFull, "btree page space exhausted")
	}
	id := b.pageAlloc
	b.pageAlloc++
	return id, nil
}

func (b *BTreeIndex) freePageLocked(id uint32) error {
	raw := encodeBTreeFreePage(id, b.freeHead)
	if err := b.writePageLocked(id, raw); err != nil {
		return err
	}
	b.freeHead = id
	return nil
}

func (b *BTreeIndex) Spec() *IndexSpec {
	if b == nil {
		return nil
	}
	return &b.spec
}

// Insert adds key -> doc. In unique mode a different DocID already owning the
// key returns core.KindDuplicateKey; inserting the same DocID with a newer
// version replaces the stored entry; an identical DocRef is idempotent.
func (b *BTreeIndex) Insert(k IndexKey, d DocRef) error {
	if b == nil {
		return core.Newf(core.KindInternal, "nil btree index")
	}
	if len(k.Bytes) > btreeMaxKeyLen {
		return core.Newf(core.KindValidation, "btree index key length %d exceeds limit %d", len(k.Bytes), btreeMaxKeyLen)
	}
	item := btreeItem{key: append([]byte(nil), k.Bytes...), ref: d}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.file == nil {
		return core.Newf(core.KindIO, "btree index %q is closed", b.path)
	}
	if b.spec.Unique {
		refs, err := b.lookupKeyRefsLocked(k.Bytes)
		if err != nil {
			return err
		}
		var oldRefs []DocRef
		for _, r := range refs {
			if r == d {
				return nil // idempotent
			}
			if r.DocID == d.DocID {
				oldRefs = append(oldRefs, r)
				continue
			}
			return &core.Error{
				Kind: core.KindDuplicateKey,
				Msg:  fmt.Sprintf("duplicate key in unique btree index %q", b.spec.Name),
				Key:  fmt.Sprintf("%x", k.Bytes),
				Details: map[string]string{
					"index":        b.spec.Name,
					"existing_doc": fmt.Sprintf("%d", r.DocID),
					"new_doc":      fmt.Sprintf("%d", d.DocID),
				},
			}
		}
		for _, old := range oldRefs {
			removed, derr := b.removeItemLocked(btreeItem{key: append([]byte(nil), k.Bytes...), ref: old})
			if derr != nil {
				return derr
			}
			_ = removed
		}
	}
	inserted, err := b.insertItemLocked(item)
	if err != nil {
		return err
	}
	if !inserted {
		return nil // duplicate non-unique DocRef
	}
	return b.writeMetaLocked()
}

func (b *BTreeIndex) insertItemLocked(item btreeItem) (bool, error) {
	if b.root == 0 {
		id, err := b.allocPageLocked()
		if err != nil {
			return false, err
		}
		raw, err := encodeBTreeLeafPage(id, 0, 0, []btreeItem{item})
		if err != nil {
			return false, err
		}
		if err := b.writePageLocked(id, raw); err != nil {
			return false, err
		}
		b.root = id
		b.height = 1
		b.entryCount = 1
		return true, nil
	}
	split, dup, err := b.insertRecLocked(b.root, item)
	if err != nil {
		return false, err
	}
	if dup {
		return false, nil
	}
	if split.didSplit {
		newRootID, aerr := b.allocPageLocked()
		if aerr != nil {
			return false, aerr
		}
		raw, eerr := encodeBTreeInternalPage(newRootID, []uint32{b.root, split.rightID}, []btreeItem{split.sep})
		if eerr != nil {
			return false, eerr
		}
		if werr := b.writePageLocked(newRootID, raw); werr != nil {
			return false, werr
		}
		b.root = newRootID
		b.height++
	}
	b.entryCount++
	return true, nil
}

type btreeSplit struct {
	didSplit bool
	sep      btreeItem
	rightID  uint32
}

func (b *BTreeIndex) insertRecLocked(pageID uint32, item btreeItem) (btreeSplit, bool, error) {
	pg, err := b.readPageLocked(pageID)
	if err != nil {
		return btreeSplit{}, false, err
	}
	switch pg.typ {
	case btreePageLeaf:
		pos := btreeLowerBound(pg.items, item)
		if pos < len(pg.items) && compareBTreeItem(pg.items[pos], item) == 0 {
			return btreeSplit{}, true, nil
		}
		newItems := make([]btreeItem, 0, len(pg.items)+1)
		newItems = append(newItems, pg.items[:pos]...)
		newItems = append(newItems, cloneBTreeItem(item))
		newItems = append(newItems, pg.items[pos:]...)
		if used, uerr := btreeLeafSize(newItems); uerr == nil && used <= btreeBodyCap {
			raw, eerr := encodeBTreeLeafPage(pageID, pg.next, pg.prev, newItems)
			if eerr != nil {
				return btreeSplit{}, false, eerr
			}
			if werr := b.writePageLocked(pageID, raw); werr != nil {
				return btreeSplit{}, false, werr
			}
			return btreeSplit{}, false, nil
		}
		// Split leaf: choose split point minimizing the larger side, both fit.
		sizes := make([]uint32, len(newItems))
		total := uint32(0)
		for i, it := range newItems {
			sz := uint32(btreeLeafEntryOverhead + len(it.key))
			sizes[i] = sz
			total += sz
		}
		bestS := -1
		var bestMax uint32 = ^uint32(0)
		leftSum := uint32(0)
		for s := 1; s < len(newItems); s++ {
			leftSum += sizes[s-1]
			rightSum := total - leftSum
			if leftSum > btreeBodyCap || rightSum > btreeBodyCap {
				continue
			}
			mx := leftSum
			if rightSum > mx {
				mx = rightSum
			}
			if mx < bestMax {
				bestMax = mx
				bestS = s
			}
		}
		if bestS < 0 {
			return btreeSplit{}, false, core.Newf(core.KindInternal, "btree leaf split point not found")
		}
		leftItems := newItems[:bestS]
		rightItems := newItems[bestS:]
		rightID, aerr := b.allocPageLocked()
		if aerr != nil {
			return btreeSplit{}, false, aerr
		}
		oldNext := pg.next
		leftRaw, eerr := encodeBTreeLeafPage(pageID, rightID, pg.prev, leftItems)
		if eerr != nil {
			return btreeSplit{}, false, eerr
		}
		rightRaw, eerr := encodeBTreeLeafPage(rightID, oldNext, pageID, rightItems)
		if eerr != nil {
			return btreeSplit{}, false, eerr
		}
		if werr := b.writePageLocked(pageID, leftRaw); werr != nil {
			return btreeSplit{}, false, werr
		}
		if werr := b.writePageLocked(rightID, rightRaw); werr != nil {
			return btreeSplit{}, false, werr
		}
		if oldNext != 0 {
			np, nerr := b.readPageLocked(oldNext)
			if nerr != nil {
				return btreeSplit{}, false, nerr
			}
			if np.typ != btreePageLeaf || np.prev != pageID {
				return btreeSplit{}, false, core.Newf(core.KindCorrupt, "btree leaf link inconsistency between %d and %d", pageID, oldNext)
			}
			npRaw, nerr2 := encodeBTreeLeafPage(oldNext, np.next, rightID, np.items)
			if nerr2 != nil {
				return btreeSplit{}, false, nerr2
			}
			if werr := b.writePageLocked(oldNext, npRaw); werr != nil {
				return btreeSplit{}, false, werr
			}
		}
		return btreeSplit{didSplit: true, sep: cloneBTreeItem(rightItems[0]), rightID: rightID}, false, nil
	case btreePageInternal:
		c := btreeUpperBound(pg.items, item)
		if c >= len(pg.children) {
			c = len(pg.children) - 1
		}
		split, dup, err := b.insertRecLocked(pg.children[c], item)
		if err != nil {
			return btreeSplit{}, false, err
		}
		if dup {
			return btreeSplit{}, true, nil
		}
		if !split.didSplit {
			return btreeSplit{}, false, nil
		}
		// Insert the split separator at position c and right child at c+1.
		newSeps := make([]btreeItem, 0, len(pg.items)+1)
		newSeps = append(newSeps, pg.items[:c]...)
		newSeps = append(newSeps, cloneBTreeItem(split.sep))
		newSeps = append(newSeps, pg.items[c:]...)
		newChildren := make([]uint32, 0, len(pg.children)+1)
		newChildren = append(newChildren, pg.children[:c+1]...)
		newChildren = append(newChildren, split.rightID)
		newChildren = append(newChildren, pg.children[c+1:]...)
		if used, uerr := btreeInternalSize(newSeps); uerr == nil && used <= btreeBodyCap {
			raw, eerr := encodeBTreeInternalPage(pageID, newChildren, newSeps)
			if eerr != nil {
				return btreeSplit{}, false, eerr
			}
			if werr := b.writePageLocked(pageID, raw); werr != nil {
				return btreeSplit{}, false, werr
			}
			return btreeSplit{}, false, nil
		}
		nSeps := len(newSeps)
		// Choose promoted separator m: left children 0..m (seps 0..m-1),
		// right children m+1..nSeps (seps m+1..nSeps-1).
		bestM := -1
		var bestMax uint32 = ^uint32(0)
		sizes := make([]uint32, nSeps)
		for i, sep := range newSeps {
			sizes[i] = uint32(btreeInternalSepOverhead + len(sep.key))
		}
		prefix := make([]uint32, nSeps+1)
		for i := 0; i < nSeps; i++ {
			prefix[i+1] = prefix[i] + sizes[i]
		}
		total := prefix[nSeps]
		for m := 1; m <= nSeps-2; m++ {
			// left seps 0..m-1 -> prefix[m]; right seps m+1..nSeps-1 -> total-prefix[m+1]
			leftUsed := 4 + prefix[m]
			rightUsed := 4 + (total - prefix[m+1])
			if leftUsed > btreeBodyCap || rightUsed > btreeBodyCap {
				continue
			}
			mx := leftUsed
			if rightUsed > mx {
				mx = rightUsed
			}
			if mx < bestMax {
				bestMax = mx
				bestM = m
			}
		}
		if bestM < 0 {
			// Fallback: allow a side with zero separators only if unavoidable,
			// though overflow at nSeps<3 is not reachable with max keys.
			for m := 1; m < nSeps; m++ {
				leftUsed := 4 + prefix[m]
				rightUsed := 4 + (total - prefix[m+1])
				if leftUsed <= btreeBodyCap && rightUsed <= btreeBodyCap {
					bestM = m
					break
				}
			}
		}
		if bestM < 0 {
			return btreeSplit{}, false, core.Newf(core.KindInternal, "btree internal split point not found")
		}
		m := bestM
		leftChildren := newChildren[:m+1]
		leftSeps := newSeps[:m]
		rightChildren := newChildren[m+1:]
		rightSeps := newSeps[m+1:]
		rightID, aerr := b.allocPageLocked()
		if aerr != nil {
			return btreeSplit{}, false, aerr
		}
		leftRaw, eerr := encodeBTreeInternalPage(pageID, leftChildren, leftSeps)
		if eerr != nil {
			return btreeSplit{}, false, eerr
		}
		rightRaw, eerr := encodeBTreeInternalPage(rightID, rightChildren, rightSeps)
		if eerr != nil {
			return btreeSplit{}, false, eerr
		}
		if werr := b.writePageLocked(pageID, leftRaw); werr != nil {
			return btreeSplit{}, false, werr
		}
		if werr := b.writePageLocked(rightID, rightRaw); werr != nil {
			return btreeSplit{}, false, werr
		}
		return btreeSplit{didSplit: true, sep: cloneBTreeItem(newSeps[m]), rightID: rightID}, false, nil
	default:
		return btreeSplit{}, false, core.Newf(core.KindCorrupt, "btree insert reached page %d of type %d", pageID, pg.typ)
	}
}

func (b *BTreeIndex) setLeafLinksLocked(pageID uint32, next, prev uint32) error {
	pg, err := b.readPageLocked(pageID)
	if err != nil {
		return err
	}
	if pg.typ != btreePageLeaf {
		return core.Newf(core.KindCorrupt, "btree leaf link target page %d has type %d", pageID, pg.typ)
	}
	raw, err := encodeBTreeLeafPage(pageID, next, prev, pg.items)
	if err != nil {
		return err
	}
	return b.writePageLocked(pageID, raw)
}

// Remove deletes key -> doc (exact DocRef match). Missing entries are a no-op.
func (b *BTreeIndex) Remove(k IndexKey, d DocRef) error {
	if b == nil {
		return core.Newf(core.KindInternal, "nil btree index")
	}
	if len(k.Bytes) > btreeMaxKeyLen {
		return core.Newf(core.KindValidation, "btree index key length %d exceeds limit %d", len(k.Bytes), btreeMaxKeyLen)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.file == nil {
		return core.Newf(core.KindIO, "btree index %q is closed", b.path)
	}
	removed, err := b.removeItemLocked(btreeItem{key: append([]byte(nil), k.Bytes...), ref: d})
	if err != nil {
		return err
	}
	if !removed {
		return nil
	}
	return b.writeMetaLocked()
}

type btreePathEntry struct {
	pageID   uint32
	childIdx int
	page     *btreePage
}

func (b *BTreeIndex) removeItemLocked(target btreeItem) (bool, error) {
	if b.root == 0 {
		return false, nil
	}
	var path []btreePathEntry
	cur := b.root
	var leaf *btreePage
	for {
		pg, err := b.readPageLocked(cur)
		if err != nil {
			return false, err
		}
		if pg.typ == btreePageLeaf {
			leaf = pg
			break
		}
		if pg.typ != btreePageInternal {
			return false, core.Newf(core.KindCorrupt, "btree descent reached page %d of type %d", cur, pg.typ)
		}
		idx := btreeUpperBound(pg.items, target)
		if idx >= len(pg.children) {
			idx = len(pg.children) - 1
		}
		path = append(path, btreePathEntry{pageID: cur, childIdx: idx, page: pg})
		cur = pg.children[idx]
	}
	pos := btreeLowerBound(leaf.items, target)
	if pos >= len(leaf.items) || compareBTreeItem(leaf.items[pos], target) != 0 {
		return false, nil
	}
	kept := make([]btreeItem, 0, len(leaf.items)-1)
	kept = append(kept, leaf.items[:pos]...)
	kept = append(kept, leaf.items[pos+1:]...)
	leafID := leaf.pageID
	childDeleted := false
	var childMin btreeItem
	if len(kept) == 0 {
		if len(path) == 0 {
			// Root leaf became empty.
			if err := b.freePageLocked(leafID); err != nil {
				return false, err
			}
			b.root = 0
			b.height = 0
			b.entryCount--
			return true, nil
		}
		// Unlink the empty leaf from the doubly linked leaf list.
		if leaf.prev != 0 {
			prevPg, err := b.readPageLocked(leaf.prev)
			if err != nil {
				return false, err
			}
			if prevPg.typ != btreePageLeaf || prevPg.next != leafID {
				return false, core.Newf(core.KindCorrupt, "btree leaf link inconsistency between %d and %d", leaf.prev, leafID)
			}
			raw, err := encodeBTreeLeafPage(leaf.prev, leaf.next, prevPg.prev, prevPg.items)
			if err != nil {
				return false, err
			}
			if err := b.writePageLocked(leaf.prev, raw); err != nil {
				return false, err
			}
		}
		if leaf.next != 0 {
			nextPg, err := b.readPageLocked(leaf.next)
			if err != nil {
				return false, err
			}
			if nextPg.typ != btreePageLeaf || nextPg.prev != leafID {
				return false, core.Newf(core.KindCorrupt, "btree leaf link inconsistency between %d and %d", leafID, leaf.next)
			}
			raw, err := encodeBTreeLeafPage(leaf.next, nextPg.next, leaf.prev, nextPg.items)
			if err != nil {
				return false, err
			}
			if err := b.writePageLocked(leaf.next, raw); err != nil {
				return false, err
			}
		}
		if err := b.freePageLocked(leafID); err != nil {
			return false, err
		}
		childDeleted = true
	} else {
		raw, err := encodeBTreeLeafPage(leafID, leaf.next, leaf.prev, kept)
		if err != nil {
			return false, err
		}
		if err := b.writePageLocked(leafID, raw); err != nil {
			return false, err
		}
		childMin = cloneBTreeItem(kept[0])
		childDeleted = false
	}

	// Climb to the root updating separators and removing empty internal nodes.
	rootDeleted := false
	for level := len(path) - 1; level >= 0; level-- {
		entry := path[level]
		parent := entry.page
		idx := entry.childIdx
		isRoot := level == 0
		if !childDeleted {
			changed := false
			if idx > 0 {
				if compareBTreeItem(parent.items[idx-1], childMin) != 0 {
					parent.items[idx-1] = cloneBTreeItem(childMin)
					changed = true
				}
			}
			var newParentMin btreeItem
			if idx == 0 {
				newParentMin = cloneBTreeItem(childMin)
			} else {
				mn, err := b.firstTupleOfSubtreeLocked(parent.children[0])
				if err != nil {
					return false, err
				}
				newParentMin = mn
			}
			if changed {
				raw, err := encodeBTreeInternalPage(parent.pageID, parent.children, parent.items)
				if err != nil {
					return false, err
				}
				if err := b.writePageLocked(parent.pageID, raw); err != nil {
					return false, err
				}
			}
			childMin = newParentMin
			childDeleted = false
			continue
		}
		// Remove child idx from parent.
		newChildren := make([]uint32, 0, len(parent.children)-1)
		newChildren = append(newChildren, parent.children[:idx]...)
		newChildren = append(newChildren, parent.children[idx+1:]...)
		newSeps := make([]btreeItem, 0, len(parent.items))
		if len(parent.items) > 0 {
			if idx == 0 {
				newSeps = append(newSeps, parent.items[1:]...)
			} else {
				newSeps = append(newSeps, parent.items[:idx-1]...)
				if idx < len(parent.items) {
					newSeps = append(newSeps, parent.items[idx:]...)
				}
			}
		}
		parent.children = newChildren
		parent.items = newSeps
		if len(parent.children) == 0 {
			if err := b.freePageLocked(parent.pageID); err != nil {
				return false, err
			}
			if isRoot {
				b.root = 0
				b.height = 0
				rootDeleted = true
				break
			}
			childDeleted = true
			childMin = btreeItem{}
			continue
		}
		raw, err := encodeBTreeInternalPage(parent.pageID, parent.children, parent.items)
		if err != nil {
			return false, err
		}
		if err := b.writePageLocked(parent.pageID, raw); err != nil {
			return false, err
		}
		mn, err := b.firstTupleOfSubtreeLocked(parent.children[0])
		if err != nil {
			return false, err
		}
		childMin = mn
		childDeleted = false
	}
	if !rootDeleted && b.root != 0 {
		// Collapse unary roots and prune an empty root leaf.
		for b.root != 0 {
			pg, err := b.readPageLocked(b.root)
			if err != nil {
				return false, err
			}
			if pg.typ == btreePageInternal {
				if len(pg.children) == 0 {
					if err := b.freePageLocked(b.root); err != nil {
						return false, err
					}
					b.root = 0
					b.height = 0
					break
				}
				if len(pg.children) == 1 && b.height > 1 {
					newRoot := pg.children[0]
					if err := b.freePageLocked(b.root); err != nil {
						return false, err
					}
					b.root = newRoot
					b.height--
					continue
				}
			} else if pg.typ == btreePageLeaf && len(pg.items) == 0 {
				if err := b.freePageLocked(b.root); err != nil {
					return false, err
				}
				b.root = 0
				b.height = 0
			}
			break
		}
	}
	if b.entryCount > 0 {
		b.entryCount--
	}
	return true, nil
}

func (b *BTreeIndex) firstTupleOfSubtreeLocked(pageID uint32) (btreeItem, error) {
	cur := pageID
	for {
		pg, err := b.readPageLocked(cur)
		if err != nil {
			return btreeItem{}, err
		}
		switch pg.typ {
		case btreePageLeaf:
			if len(pg.items) == 0 {
				return btreeItem{}, core.Newf(core.KindCorrupt, "empty leaf page %d while finding subtree minimum", cur)
			}
			return cloneBTreeItem(pg.items[0]), nil
		case btreePageInternal:
			if len(pg.children) == 0 {
				return btreeItem{}, core.Newf(core.KindCorrupt, "internal page %d has no children", cur)
			}
			cur = pg.children[0]
		default:
			return btreeItem{}, core.Newf(core.KindCorrupt, "subtree min crossed page %d of type %d", cur, pg.typ)
		}
	}
}

// lookupKeyRefsLocked scans leaves for all DocRefs whose key equals keyBytes.
func (b *BTreeIndex) lookupKeyRefsLocked(keyBytes []byte) ([]DocRef, error) {
	if b.root == 0 {
		return nil, nil
	}
	leaf, err := b.descendLowerLocked(keyBytes)
	if err != nil || leaf == nil {
		return nil, err
	}
	var out []DocRef
	for leaf != nil {
		stop := false
		for _, it := range leaf.items {
			c := compareBytes(it.key, keyBytes)
			if c < 0 {
				continue
			}
			if c > 0 {
				stop = true
				break
			}
			out = append(out, it.ref)
		}
		if stop || leaf.next == 0 {
			break
		}
		next, nerr := b.readPageLocked(leaf.next)
		if nerr != nil {
			return nil, nerr
		}
		if next.typ != btreePageLeaf || next.prev != leaf.pageID {
			return nil, core.Newf(core.KindCorrupt, "btree leaf links broken between %d and %d", leaf.pageID, leaf.next)
		}
		leaf = next
	}
	return out, nil
}

func (b *BTreeIndex) descendLowerLocked(keyBytes []byte) (*btreePage, error) {
	if b.root == 0 {
		return nil, nil
	}
	target := btreeItem{key: keyBytes, ref: DocRef{}}
	cur := b.root
	for {
		pg, err := b.readPageLocked(cur)
		if err != nil {
			return nil, err
		}
		switch pg.typ {
		case btreePageLeaf:
			return pg, nil
		case btreePageInternal:
			idx := btreeUpperBound(pg.items, target)
			if idx >= len(pg.children) {
				idx = len(pg.children) - 1
			}
			cur = pg.children[idx]
		default:
			return nil, core.Newf(core.KindCorrupt, "btree descent reached page %d of type %d", cur, pg.typ)
		}
	}
}

func (b *BTreeIndex) descendUpperLocked(hiBytes []byte) (*btreePage, error) {
	if b.root == 0 {
		return nil, nil
	}
	target := btreeItem{key: hiBytes, ref: DocRef{DocID: ^uint64(0), Version: ^uint64(0)}}
	cur := b.root
	for {
		pg, err := b.readPageLocked(cur)
		if err != nil {
			return nil, err
		}
		switch pg.typ {
		case btreePageLeaf:
			return pg, nil
		case btreePageInternal:
			idx := btreeUpperBound(pg.items, target)
			if idx >= len(pg.children) {
				idx = len(pg.children) - 1
			}
			cur = pg.children[idx]
		default:
			return nil, core.Newf(core.KindCorrupt, "btree descent reached page %d of type %d", cur, pg.typ)
		}
	}
}

func (b *BTreeIndex) leftmostLeafLocked() (*btreePage, error) {
	if b.root == 0 {
		return nil, nil
	}
	cur := b.root
	for {
		pg, err := b.readPageLocked(cur)
		if err != nil {
			return nil, err
		}
		if pg.typ == btreePageLeaf {
			return pg, nil
		}
		if pg.typ != btreePageInternal || len(pg.children) == 0 {
			return nil, core.Newf(core.KindCorrupt, "btree leftmost descent hit invalid page %d", cur)
		}
		cur = pg.children[0]
	}
}

func (b *BTreeIndex) rightmostLeafLocked() (*btreePage, error) {
	if b.root == 0 {
		return nil, nil
	}
	cur := b.root
	for {
		pg, err := b.readPageLocked(cur)
		if err != nil {
			return nil, err
		}
		if pg.typ == btreePageLeaf {
			return pg, nil
		}
		if pg.typ != btreePageInternal || len(pg.children) == 0 {
			return nil, core.Newf(core.KindCorrupt, "btree rightmost descent hit invalid page %d", cur)
		}
		cur = pg.children[len(pg.children)-1]
	}
}

// LookupEq returns all DocRefs for key in DocRef order.
func (b *BTreeIndex) LookupEq(k IndexKey) ([]DocRef, error) {
	if b == nil {
		return nil, core.Newf(core.KindInternal, "nil btree index")
	}
	if len(k.Bytes) > btreeMaxKeyLen {
		return nil, core.Newf(core.KindValidation, "btree index key length %d exceeds limit %d", len(k.Bytes), btreeMaxKeyLen)
	}
	b.lookups.Add(1)
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed || b.file == nil {
		return nil, core.Newf(core.KindIO, "btree index %q is closed", b.path)
	}
	refs, err := b.lookupKeyRefsLocked(k.Bytes)
	if err != nil {
		return nil, err
	}
	if len(refs) == 0 {
		return nil, nil
	}
	return refs, nil
}

// LookupRange returns DocRefs for keys in the inclusive [lo, hi] range in
// ascending key/DocRef order. nil bounds are unbounded.
func (b *BTreeIndex) LookupRange(lo, hi *IndexKey) ([]DocRef, error) {
	if b == nil {
		return nil, core.Newf(core.KindInternal, "nil btree index")
	}
	b.rangeScans.Add(1)
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed || b.file == nil {
		return nil, core.Newf(core.KindIO, "btree index %q is closed", b.path)
	}
	var out []DocRef
	err := b.scanRangeLocked(lo, hi, false, func(_ IndexKey, ref DocRef) error {
		out = append(out, ref)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ScanRange calls fn for every entry with key in inclusive [lo, hi] bounds, in
// ascending order or descending when reverse is true. The IndexKey passed to fn
// is a copy. Returning an error from fn stops the scan and propagates it.
func (b *BTreeIndex) ScanRange(lo, hi *IndexKey, reverse bool, fn func(IndexKey, DocRef) error) error {
	if b == nil {
		return core.Newf(core.KindInternal, "nil btree index")
	}
	if fn == nil {
		return core.Newf(core.KindValidation, "nil btree scan callback")
	}
	b.rangeScans.Add(1)
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed || b.file == nil {
		return core.Newf(core.KindIO, "btree index %q is closed", b.path)
	}
	return b.scanRangeLocked(lo, hi, reverse, fn)
}

func (b *BTreeIndex) scanRangeLocked(lo, hi *IndexKey, reverse bool, fn func(IndexKey, DocRef) error) error {
	if b.root == 0 {
		return nil
	}
	if lo != nil && hi != nil && compareBytes(lo.Bytes, hi.Bytes) > 0 {
		return nil
	}
	callback := func(it btreeItem) error {
		key := make([]byte, len(it.key))
		copy(key, it.key)
		return fn(IndexKey{Bytes: key}, it.ref)
	}
	if !reverse {
		var leaf *btreePage
		var err error
		if lo == nil {
			leaf, err = b.leftmostLeafLocked()
		} else {
			leaf, err = b.descendLowerLocked(lo.Bytes)
		}
		if err != nil {
			return err
		}
		for leaf != nil {
			stop := false
			for _, it := range leaf.items {
				if lo != nil && compareBytes(it.key, lo.Bytes) < 0 {
					continue
				}
				if hi != nil && compareBytes(it.key, hi.Bytes) > 0 {
					stop = true
					break
				}
				if err := callback(it); err != nil {
					return err
				}
			}
			if stop || leaf.next == 0 {
				break
			}
			next, nerr := b.readPageLocked(leaf.next)
			if nerr != nil {
				return nerr
			}
			if next.typ != btreePageLeaf || next.prev != leaf.pageID {
				return core.Newf(core.KindCorrupt, "btree leaf links broken between %d and %d", leaf.pageID, leaf.next)
			}
			leaf = next
		}
		return nil
	}
	var leaf *btreePage
	var err error
	if hi == nil {
		leaf, err = b.rightmostLeafLocked()
	} else {
		leaf, err = b.descendUpperLocked(hi.Bytes)
	}
	if err != nil {
		return err
	}
	for leaf != nil {
		stop := false
		for i := len(leaf.items) - 1; i >= 0; i-- {
			it := leaf.items[i]
			if hi != nil && compareBytes(it.key, hi.Bytes) > 0 {
				continue
			}
			if lo != nil && compareBytes(it.key, lo.Bytes) < 0 {
				stop = true
				break
			}
			if err := callback(it); err != nil {
				return err
			}
		}
		if stop || leaf.prev == 0 {
			break
		}
		prev, perr := b.readPageLocked(leaf.prev)
		if perr != nil {
			return perr
		}
		if prev.typ != btreePageLeaf || prev.next != leaf.pageID {
			return core.Newf(core.KindCorrupt, "btree leaf links broken between %d and %d", leaf.prev, leaf.pageID)
		}
		leaf = prev
	}
	return nil
}

func nextBytePrefix(prefix []byte) []byte {
	if len(prefix) == 0 {
		return nil
	}
	out := make([]byte, len(prefix))
	copy(out, prefix)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] != 0xFF {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

// ScanPrefix calls fn for every entry whose key starts with prefix, in
// ascending or descending order.
func (b *BTreeIndex) ScanPrefix(prefix IndexKey, reverse bool, fn func(IndexKey, DocRef) error) error {
	if b == nil {
		return core.Newf(core.KindInternal, "nil btree index")
	}
	if fn == nil {
		return core.Newf(core.KindValidation, "nil btree scan callback")
	}
	b.rangeScans.Add(1)
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed || b.file == nil {
		return core.Newf(core.KindIO, "btree index %q is closed", b.path)
	}
	return b.scanPrefixLocked(prefix.Bytes, reverse, fn)
}

func (b *BTreeIndex) scanPrefixLocked(prefix []byte, reverse bool, fn func(IndexKey, DocRef) error) error {
	if b.root == 0 {
		return nil
	}
	callback := func(it btreeItem) error {
		key := make([]byte, len(it.key))
		copy(key, it.key)
		return fn(IndexKey{Bytes: key}, it.ref)
	}
	if !reverse {
		leaf, err := b.descendLowerLocked(prefix)
		if err != nil {
			return err
		}
		for leaf != nil {
			stop := false
			for _, it := range leaf.items {
				c := compareBytes(it.key, prefix)
				if c < 0 {
					continue
				}
				if !bytes.HasPrefix(it.key, prefix) {
					stop = true
					break
				}
				if err := callback(it); err != nil {
					return err
				}
			}
			if stop || leaf.next == 0 {
				break
			}
			next, nerr := b.readPageLocked(leaf.next)
			if nerr != nil {
				return nerr
			}
			if next.typ != btreePageLeaf || next.prev != leaf.pageID {
				return core.Newf(core.KindCorrupt, "btree leaf links broken between %d and %d", leaf.pageID, leaf.next)
			}
			leaf = next
		}
		return nil
	}
	nextPref := nextBytePrefix(prefix)
	var leaf *btreePage
	var err error
	if nextPref == nil {
		leaf, err = b.rightmostLeafLocked()
	} else {
		leaf, err = b.descendUpperLocked(nextPref)
	}
	if err != nil {
		return err
	}
	for leaf != nil {
		stop := false
		for i := len(leaf.items) - 1; i >= 0; i-- {
			it := leaf.items[i]
			if nextPref != nil && compareBytes(it.key, nextPref) >= 0 {
				continue
			}
			c := compareBytes(it.key, prefix)
			if c < 0 {
				stop = true
				break
			}
			if !bytes.HasPrefix(it.key, prefix) {
				continue
			}
			if err := callback(it); err != nil {
				return err
			}
		}
		if stop || leaf.prev == 0 {
			break
		}
		prev, perr := b.readPageLocked(leaf.prev)
		if perr != nil {
			return perr
		}
		if prev.typ != btreePageLeaf || prev.next != leaf.pageID {
			return core.Newf(core.KindCorrupt, "btree leaf links broken between %d and %d", leaf.prev, leaf.pageID)
		}
		leaf = prev
	}
	return nil
}

// LookupPrefix returns DocRefs for keys starting with prefix in key order.
func (b *BTreeIndex) LookupPrefix(prefix IndexKey) ([]DocRef, error) {
	if b == nil {
		return nil, core.Newf(core.KindInternal, "nil btree index")
	}
	b.rangeScans.Add(1)
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed || b.file == nil {
		return nil, core.Newf(core.KindIO, "btree index %q is closed", b.path)
	}
	var out []DocRef
	err := b.scanPrefixLocked(prefix.Bytes, false, func(_ IndexKey, ref DocRef) error {
		out = append(out, ref)
		return nil
	})
	return out, err
}

// BulkLoad rebuilds the index from entries using a bottom-up bulk load and
// replaces the backing file atomically (temp + fsync + rename). Duplicate
// exact (key, DocRef) entries are deduplicated. For unique indexes, two
// different DocIDs sharing a key fail with KindDuplicateKey (the same DocID
// with multiple versions keeps the highest version).
func (b *BTreeIndex) BulkLoad(entries []KeyEntry) error {
	if b == nil {
		return core.Newf(core.KindInternal, "nil btree index")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.file == nil {
		return core.Newf(core.KindIO, "btree index %q is closed", b.path)
	}
	items := make([]btreeItem, 0, len(entries))
	for i, e := range entries {
		if len(e.Key.Bytes) > btreeMaxKeyLen {
			return core.Newf(core.KindValidation, "bulk load entry %d key length %d exceeds limit %d", i, len(e.Key.Bytes), btreeMaxKeyLen)
		}
		items = append(items, btreeItem{key: append([]byte(nil), e.Key.Bytes...), ref: e.Doc})
	}
	// Sort and dedup exact tuples, and enforce unique keys.
	sortItems(items) // custom stable insertion/merge? use sort.SliceStable
	var final []btreeItem
	for _, it := range items {
		if len(final) > 0 && compareBytes(final[len(final)-1].key, it.key) == 0 {
			// Same key group (keys are grouped after sorting by full tuple).
			if b.spec.Unique {
				last := &final[len(final)-1]
				if last.ref.DocID == it.ref.DocID {
					// Keep the highest version (sorted ascending by version).
					if it.ref.Version >= last.ref.Version {
						*last = cloneBTreeItem(it)
					}
					continue
				}
				return &core.Error{
					Kind: core.KindDuplicateKey,
					Msg:  fmt.Sprintf("duplicate key in unique btree index %q", b.spec.Name),
					Key:  fmt.Sprintf("%x", it.key),
					Details: map[string]string{
						"index":        b.spec.Name,
						"existing_doc": fmt.Sprintf("%d", last.ref.DocID),
						"new_doc":      fmt.Sprintf("%d", it.ref.DocID),
					},
				}
			}
			if compareBTreeItem(final[len(final)-1], it) == 0 {
				continue // exact duplicate
			}
		}
		final = append(final, cloneBTreeItem(it))
	}
	return b.bulkLoadItemsLocked(final)
}

func sortItems(items []btreeItem) {
	// Merge sort keeps deterministic ordering of equal tuples.
	buf := make([]btreeItem, len(items))
	var ms func(lo, hi int)
	ms = func(lo, hi int) {
		if hi-lo <= 1 {
			return
		}
		mid := lo + (hi-lo)/2
		ms(lo, mid)
		ms(mid, hi)
		i, j, k := lo, mid, lo
		for i < mid && j < hi {
			if compareBTreeItem(items[j], items[i]) < 0 {
				buf[k] = items[j]
				j++
			} else {
				buf[k] = items[i]
				i++
			}
			k++
		}
		for i < mid {
			buf[k] = items[i]
			i++
			k++
		}
		for j < hi {
			buf[k] = items[j]
			j++
			k++
		}
		copy(items[lo:hi], buf[lo:hi])
	}
	ms(0, len(items))
}

type btreeBuildNode struct {
	pageID uint32
	first  btreeItem
}

func (b *BTreeIndex) bulkLoadItemsLocked(items []btreeItem) error {
	// Build leaf chunks.
	var chunks [][]btreeItem
	if len(items) > 0 {
		cur := make([]btreeItem, 0, 32)
		curUsed := uint32(0)
		for _, it := range items {
			sz := uint32(btreeLeafEntryOverhead + len(it.key))
			if curUsed+sz > btreeBodyCap && len(cur) > 0 {
				chunks = append(chunks, cur)
				cur = make([]btreeItem, 0, 32)
				curUsed = 0
			}
			cur = append(cur, it)
			curUsed += sz
		}
		if len(cur) > 0 {
			chunks = append(chunks, cur)
		}
	}
	var pageRaws [][]byte
	nextID := uint32(1)
	var leafIDs []uint32
	for i, chunk := range chunks {
		id := nextID
		nextID++
		leafIDs = append(leafIDs, id)
		next := uint32(0)
		if i+1 < len(chunks) {
			next = id + 1
		}
		prev := uint32(0)
		if i > 0 {
			prev = id - 1
		}
		raw, err := encodeBTreeLeafPage(id, next, prev, chunk)
		if err != nil {
			return err
		}
		pageRaws = append(pageRaws, raw)
	}
	level := make([]btreeBuildNode, len(leafIDs))
	for i, id := range leafIDs {
		level[i] = btreeBuildNode{pageID: id, first: cloneBTreeItem(chunks[i][0])}
	}
	height := uint32(0)
	root := uint32(0)
	if len(level) > 0 {
		height = 1
		for len(level) > 1 {
			groups := btreePackInternalGroups(level)
			nextLevel := make([]btreeBuildNode, 0, len(groups))
			for _, group := range groups {
				id := nextID
				nextID++
				children := make([]uint32, len(group))
				seps := make([]btreeItem, len(group)-1)
				for i, node := range group {
					children[i] = node.pageID
					if i > 0 {
						seps[i-1] = cloneBTreeItem(node.first)
					}
				}
				raw, err := encodeBTreeInternalPage(id, children, seps)
				if err != nil {
					return err
				}
				pageRaws = append(pageRaws, raw)
				nextLevel = append(nextLevel, btreeBuildNode{pageID: id, first: cloneBTreeItem(group[0].first)})
			}
			level = nextLevel
			height++
		}
		root = level[0].pageID
	}
	pageAlloc := nextID
	meta := encodeBTreeMetaPage(b.specHash, b.keySchemaV, root, height, pageAlloc, 0, uint64(len(items)))
	// Write the complete new file and atomically replace the old one.
	tmpPath := b.path + ".bulk.tmp"
	tf, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return core.Wrap(core.KindIO, err, "create btree bulk temp %q", tmpPath)
	}
	cleanup := func() {
		_ = tf.Close()
		_ = os.Remove(tmpPath)
	}
	writeAll := func(p []byte) error {
		for len(p) > 0 {
			n, werr := tf.Write(p)
			if n > 0 {
				p = p[n:]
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
	if err := writeAll(meta); err != nil {
		cleanup()
		return core.Wrap(core.KindIO, err, "write btree bulk meta")
	}
	for _, raw := range pageRaws {
		if err := writeAll(raw); err != nil {
			cleanup()
			return core.Wrap(core.KindIO, err, "write btree bulk page")
		}
	}
	if err := tf.Sync(); err != nil {
		cleanup()
		return core.Wrap(core.KindIO, err, "sync btree bulk temp")
	}
	if err := tf.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return core.Wrap(core.KindIO, err, "close btree bulk temp")
	}
	if err := os.Rename(tmpPath, b.path); err != nil {
		_ = os.Remove(tmpPath)
		return core.Wrap(core.KindIO, err, "rename btree bulk temp")
	}
	dir := filepath.Dir(b.path)
	if dir != "" && dir != "." {
		_ = syncDir(dir)
	}
	if b.file != nil {
		_ = b.file.Close()
	}
	nf, err := os.OpenFile(b.path, os.O_RDWR, 0o644)
	if err != nil {
		b.file = nil
		return core.Wrap(core.KindIO, err, "reopen btree index after bulk load")
	}
	b.file = nf
	b.root = root
	b.height = height
	b.entryCount = uint64(len(items))
	b.pageAlloc = pageAlloc
	b.freeHead = 0
	return nil
}

func btreeInternalGroupSize(nodes []btreeBuildNode) (uint32, error) {
	used := uint32(4)
	for i := 1; i < len(nodes); i++ {
		if len(nodes[i].first.key) > btreeMaxKeyLen {
			return 0, core.Newf(core.KindValidation, "bulk load separator key too long")
		}
		used += uint32(btreeInternalSepOverhead + len(nodes[i].first.key))
		if used > btreeBodyCap {
			return 0, core.Newf(core.KindValidation, "btree internal group overflow")
		}
	}
	return used, nil
}

func btreePackInternalGroups(nodes []btreeBuildNode) [][]btreeBuildNode {
	var groups [][]btreeBuildNode
	var cur []btreeBuildNode
	used := uint32(4)
	for _, node := range nodes {
		size := uint32(btreeInternalSepOverhead + len(node.first.key))
		if len(cur) > 0 {
			// Adding a child adds a separator; first child has no separator.
			add := size
			if used+add > btreeBodyCap {
				groups = append(groups, cur)
				cur = nil
				used = 4
				cur = append(cur, node)
				continue
			}
			used += add
			cur = append(cur, node)
			continue
		}
		cur = append(cur, node)
	}
	if len(cur) > 0 {
		groups = append(groups, cur)
	}
	// Ensure every group has at least two children.
	if len(groups) > 1 && len(groups[len(groups)-1]) == 1 {
		prev := groups[len(groups)-2]
		if len(prev) >= 3 {
			moved := prev[len(prev)-1]
			groups[len(groups)-2] = prev[:len(prev)-1]
			last := groups[len(groups)-1]
			groups[len(groups)-1] = append([]btreeBuildNode{moved}, last...)
		} else {
			groups[len(groups)-2] = append(prev, groups[len(groups)-1][0])
			groups = groups[:len(groups)-1]
		}
	}
	return groups
}

// Stats returns index counters.
func (b *BTreeIndex) Stats() IndexStats {
	if b == nil {
		return IndexStats{}
	}
	b.mu.RLock()
	entries := b.entryCount
	pages := b.pageAlloc
	b.mu.RUnlock()
	return IndexStats{
		Entries:    entries,
		Bytes:      uint64(pages) * btreePageSize,
		Lookups:    b.lookups.Load(),
		RangeScans: b.rangeScans.Load(),
	}
}

// CheckInvariants validates the full tree structure: every page header/CRC,
// sorted tuple order within and across leaves, balanced leaf depth matching
// height, parent separators equal to right-child minima, doubly linked leaf
// order, entry count, and free-list/page accounting.
// ValidateInvariants is an alias for CheckInvariants.
func (b *BTreeIndex) ValidateInvariants() error { return b.CheckInvariants() }

// VerifyInvariants is an alias for CheckInvariants.
func (b *BTreeIndex) VerifyInvariants() error { return b.CheckInvariants() }

func (b *BTreeIndex) CheckInvariants() error {
	if b == nil {
		return core.Newf(core.KindInternal, "nil btree index")
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed || b.file == nil {
		return core.Newf(core.KindIO, "btree index %q is closed", b.path)
	}
	return b.checkInvariantsLocked()
}

func (b *BTreeIndex) checkInvariantsLocked() error {
	// Validate the meta page CRC/fields against the in-memory state.
	metaRaw, err := b.readRawPageLocked(0)
	if err != nil {
		return err
	}
	mTyp, mID, mNext, mPrev, mCount, mUsed, mErr := parseBTreeHeader(metaRaw)
	if mErr != nil {
		return mErr
	}
	if mTyp != btreePageMeta || mID != 0 || mNext != 0 || mPrev != 0 || mCount != 0 || mUsed != 0 {
		return core.Newf(core.KindCorrupt, "btree meta page header is invalid")
	}
	if binary.LittleEndian.Uint32(metaRaw[btreeMetaVersionOff:]) != btreeFormatVersion ||
		binary.LittleEndian.Uint32(metaRaw[btreeMetaKeySchemaOff:]) != b.keySchemaV ||
		binary.LittleEndian.Uint32(metaRaw[btreeMetaRootOff:]) != b.root ||
		binary.LittleEndian.Uint32(metaRaw[btreeMetaHeightOff:]) != b.height ||
		binary.LittleEndian.Uint64(metaRaw[btreeMetaEntryCountOff:]) != b.entryCount ||
		binary.LittleEndian.Uint64(metaRaw[btreeMetaSpecHashOff:]) != b.specHash ||
		binary.LittleEndian.Uint32(metaRaw[btreeMetaPageAllocOff:]) != b.pageAlloc ||
		binary.LittleEndian.Uint32(metaRaw[btreeMetaFreeHeadOff:]) != b.freeHead {
		return core.Newf(core.KindCorrupt, "btree meta page fields do not match in-memory state")
	}
	pages := make(map[uint32]*btreePage)
	var load func(id uint32) (*btreePage, error)
	load = func(id uint32) (*btreePage, error) {
		if pg, ok := pages[id]; ok {
			return pg, nil
		}
		pg, err := b.readPageLocked(id)
		if err != nil {
			return nil, err
		}
		pages[id] = pg
		return pg, nil
	}
	// Verify every allocated page header/checksum/type, including free pages.
	freeSet := make(map[uint32]uint32)
	for id := uint32(1); id < b.pageAlloc; id++ {
		pg, err := load(id)
		if err != nil {
			return err
		}
		switch pg.typ {
		case btreePageLeaf:
			if pg.next >= b.pageAlloc && pg.next != 0 {
				return core.Newf(core.KindCorrupt, "leaf page %d next %d out of range", id, pg.next)
			}
			if pg.prev >= b.pageAlloc && pg.prev != 0 {
				return core.Newf(core.KindCorrupt, "leaf page %d prev %d out of range", id, pg.prev)
			}
		case btreePageInternal:
			if pg.next != 0 || pg.prev != 0 {
				return core.Newf(core.KindCorrupt, "internal page %d has nonzero leaf links", id)
			}
			if len(pg.children) == 0 || len(pg.children) != len(pg.items)+1 {
				return core.Newf(core.KindCorrupt, "internal page %d has %d children and %d separators", id, len(pg.children), len(pg.items))
			}
			for _, ch := range pg.children {
				if ch == 0 || ch >= b.pageAlloc {
					return core.Newf(core.KindCorrupt, "internal page %d child %d out of range", id, ch)
				}
			}
		case btreePageFree:
			freeSet[id] = pg.next
		default:
			return core.Newf(core.KindCorrupt, "unexpected page type %d at page %d", pg.typ, id)
		}
	}
	// Free list chain.
	seenFree := make(map[uint32]bool)
	curFree := b.freeHead
	for curFree != 0 {
		if curFree >= b.pageAlloc || seenFree[curFree] {
			return core.Newf(core.KindCorrupt, "btree free list invalid at page %d", curFree)
		}
		seenFree[curFree] = true
		nextFree, ok := freeSet[curFree]
		if !ok {
			return core.Newf(core.KindCorrupt, "btree free list page %d is not a free page", curFree)
		}
		curFree = nextFree
	}
	for id := range freeSet {
		if !seenFree[id] {
			return core.Newf(core.KindCorrupt, "btree free page %d is not on the free list", id)
		}
	}
	if b.root == 0 {
		if b.height != 0 || b.entryCount != 0 {
			return core.Newf(core.KindCorrupt, "btree empty tree has height %d entries %d", b.height, b.entryCount)
		}
		for id := range pages {
			if pages[id].typ != btreePageFree {
				return core.Newf(core.KindCorrupt, "btree empty tree retains non-free page %d", id)
			}
		}
		return nil
	}
	if b.root >= b.pageAlloc || b.height == 0 {
		return core.Newf(core.KindCorrupt, "btree root %d / height %d invalid", b.root, b.height)
	}
	visited := make(map[uint32]bool)
	var total uint64
	var leaves []uint32
	var verify func(id uint32, depth int, lower, upper *btreeItem, parentSepCheck *btreeItem) (btreeItem, btreeItem, error)
	verify = func(id uint32, depth int, lower, upper *btreeItem, parentSepCheck *btreeItem) (btreeItem, btreeItem, error) {
		if visited[id] {
			return btreeItem{}, btreeItem{}, core.Newf(core.KindCorrupt, "btree page %d referenced twice or cycle", id)
		}
		visited[id] = true
		pg, err := load(id)
		if err != nil {
			return btreeItem{}, btreeItem{}, err
		}
		if pg.typ == btreePageLeaf {
			if depth != int(b.height)-1 {
				return btreeItem{}, btreeItem{}, core.Newf(core.KindCorrupt, "btree leaf page %d at depth %d want %d (unbalanced)", id, depth, int(b.height)-1)
			}
			if len(pg.items) == 0 {
				return btreeItem{}, btreeItem{}, core.Newf(core.KindCorrupt, "btree leaf page %d is empty", id)
			}
			for i := 1; i < len(pg.items); i++ {
				if compareBTreeItem(pg.items[i-1], pg.items[i]) >= 0 {
					return btreeItem{}, btreeItem{}, core.Newf(core.KindCorrupt, "btree leaf page %d entries not strictly sorted at %d", id, i)
				}
			}
			first := pg.items[0]
			last := pg.items[len(pg.items)-1]
			if parentSepCheck != nil && compareBTreeItem(first, *parentSepCheck) != 0 {
				return btreeItem{}, btreeItem{}, core.Newf(core.KindCorrupt, "btree leaf page %d min tuple does not equal parent separator", id)
			}
			if lower != nil && compareBTreeItem(first, *lower) < 0 {
				return btreeItem{}, btreeItem{}, core.Newf(core.KindCorrupt, "btree leaf page %d violates lower bound", id)
			}
			if upper != nil && compareBTreeItem(last, *upper) >= 0 {
				return btreeItem{}, btreeItem{}, core.Newf(core.KindCorrupt, "btree leaf page %d violates upper bound", id)
			}
			leaves = append(leaves, id)
			total += uint64(len(pg.items))
			return first, last, nil
		}
		if pg.typ != btreePageInternal {
			return btreeItem{}, btreeItem{}, core.Newf(core.KindCorrupt, "btree tree page %d has type %d", id, pg.typ)
		}
		if depth >= int(b.height)-1 {
			return btreeItem{}, btreeItem{}, core.Newf(core.KindCorrupt, "btree internal page %d too deep for height %d", id, b.height)
		}
		for i := 1; i < len(pg.items); i++ {
			if compareBTreeItem(pg.items[i-1], pg.items[i]) >= 0 {
				return btreeItem{}, btreeItem{}, core.Newf(core.KindCorrupt, "btree internal page %d separators not strictly sorted at %d", id, i)
			}
		}
		if len(pg.children) == 0 {
			return btreeItem{}, btreeItem{}, core.Newf(core.KindCorrupt, "btree internal page %d has no children", id)
		}
		var minFirst, maxLast btreeItem
		for j, childID := range pg.children {
			var lo, hi *btreeItem
			if j > 0 {
				lo = &pg.items[j-1]
			}
			if j < len(pg.items) {
				hi = &pg.items[j]
			}
			var sepCheck *btreeItem
			if j > 0 {
				sepCheck = &pg.items[j-1]
			}
			cf, cl, err := verify(childID, depth+1, lo, hi, sepCheck)
			if err != nil {
				return btreeItem{}, btreeItem{}, err
			}
			if j > 0 && compareBTreeItem(cf, pg.items[j-1]) != 0 {
				return btreeItem{}, btreeItem{}, core.Newf(core.KindCorrupt, "btree internal page %d separator %d does not equal right child min", id, j-1)
			}
			if j < len(pg.items) && compareBTreeItem(cl, pg.items[j]) >= 0 {
				return btreeItem{}, btreeItem{}, core.Newf(core.KindCorrupt, "btree internal page %d child %d max not below separator", id, j)
			}
			if j == 0 {
				minFirst = cf
			}
			maxLast = cl
		}
		return minFirst, maxLast, nil
	}
	if _, _, err := verify(b.root, 0, nil, nil, nil); err != nil {
		return err
	}
	// Leaf linked list must match in-order traversal.
	for i, id := range leaves {
		pg, err := load(id)
		if err != nil {
			return err
		}
		wantPrev := uint32(0)
		if i > 0 {
			wantPrev = leaves[i-1]
		}
		wantNext := uint32(0)
		if i+1 < len(leaves) {
			wantNext = leaves[i+1]
		}
		if pg.prev != wantPrev || pg.next != wantNext {
			return core.Newf(core.KindCorrupt, "btree leaf link mismatch on page %d: prev=%d next=%d want prev=%d next=%d", id, pg.prev, pg.next, wantPrev, wantNext)
		}
	}
	if total != b.entryCount {
		return core.Newf(core.KindCorrupt, "btree entry count %d does not match meta %d", total, b.entryCount)
	}
	// Every non-free page must be reachable from the root.
	for id, pg := range pages {
		if pg.typ == btreePageFree {
			continue
		}
		if !visited[id] {
			return core.Newf(core.KindCorrupt, "btree page %d is unreachable", id)
		}
	}
	return nil
}

// Sync writes the meta page and fsyncs the file.
func (b *BTreeIndex) Sync() error {
	if b == nil {
		return core.Newf(core.KindInternal, "nil btree index")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.file == nil {
		return core.Newf(core.KindIO, "btree index %q is closed", b.path)
	}
	if err := b.writeMetaLocked(); err != nil {
		return err
	}
	if err := b.file.Sync(); err != nil {
		return core.Wrap(core.KindIO, err, "sync btree index %q", b.path)
	}
	return nil
}

// Close syncs and closes the index (idempotent).
func (b *BTreeIndex) Close() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	var firstErr error
	if b.file != nil {
		if err := b.writeMetaLocked(); err != nil {
			firstErr = err
		}
		if err := b.file.Sync(); err != nil && firstErr == nil {
			firstErr = core.Wrap(core.KindIO, err, "sync btree index %q", b.path)
		}
		if err := b.file.Close(); err != nil && firstErr == nil {
			firstErr = core.Wrap(core.KindIO, err, "close btree index %q", b.path)
		}
	}
	b.file = nil
	b.closed = true
	return firstErr
}

// Path returns the index file path.
func (b *BTreeIndex) Path() string {
	if b == nil {
		return ""
	}
	return b.path
}

// Height returns the tree height (0 empty, 1 leaf-only).
func (b *BTreeIndex) Height() uint32 {
	if b == nil {
		return 0
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.height
}

// RootPage returns the root page ID (0 for empty tree).
func (b *BTreeIndex) RootPage() uint32 {
	if b == nil {
		return 0
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.root
}

// PageCount returns the number of allocated pages (including meta and free).
func (b *BTreeIndex) PageCount() uint32 {
	if b == nil {
		return 0
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.pageAlloc
}

// EntryCount returns the number of indexed entries.
func (b *BTreeIndex) EntryCount() uint64 {
	if b == nil {
		return 0
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.entryCount
}

var _ Index = (*BTreeIndex)(nil)
