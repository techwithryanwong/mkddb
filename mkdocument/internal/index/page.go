package index

import (
	"encoding/binary"
	"hash/crc32"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// On-disk B+tree page format (task M3-02).
//
// Every page is exactly 4096 bytes. Keys are full (IndexKey, DocRef) tuples
// ordered by key bytes, then DocID, then Version. Leaf pages store sorted tuple
// entries; internal pages store separator tuples equal to the minimum tuple of
// the child to their right plus child page IDs; leaves are doubly linked for
// forward/reverse range scans.
//
// Page header (40 bytes, little-endian):
//
//	0:4   magic "MKBT"
//	4     page type (1 meta, 2 internal, 3 leaf, 4 free)
//	5:8   reserved (must be zero)
//	8:12  pageID
//	12:16 next  (leaf: next leaf page; free: next free page; else 0)
//	16:20 prev  (leaf: previous leaf page; else 0)
//	20:24 count (leaf entries or internal separator count)
//	24:28 bytesUsed (body bytes used)
//	28:32 reserved2 (zero)
//	32:36 reserved3 (zero)
//	36:40 crc32c over the full page with these four CRC bytes zeroed
//
// Meta page body (at offset 40):
//
//	40:44 version u32 (1)
//	44:48 keySchemaVersion u32 (1)
//	48:52 rootPage u32 (0 = empty tree)
//	52:56 height u32 (0 empty, leaf-only tree = 1)
//	56:64 entryCount u64
//	64:72 specHash u64
//	72:76 pageAlloc u32 (next page id; allocated pages are 0..pageAlloc-1)
//	76:80 freeHead u32
//
// Leaf entry body:
//
//	keyLen:u16 | key[keyLen] | docID:u64 | version:u64
//
// Internal body:
//
//	child0:u32, then for each separator:
//	  keyLen:u16 | key[keyLen] | docID:u64 | version:u64 | rightChild:u32
const (
	btreePageSize   = 4096
	btreeHeaderSize = 40
	btreeBodyCap    = btreePageSize - btreeHeaderSize

	btreePageMeta     uint8 = 1
	btreePageInternal uint8 = 2
	btreePageLeaf     uint8 = 3
	btreePageFree     uint8 = 4

	btreeMagic               = "MKBT"
	btreeFormatVersion       = uint32(1)
	btreeKeySchemaVersion    = uint32(1)
	btreeLeafEntryOverhead   = 2 + 8 + 8     // keyLen + docID + version
	btreeInternalSepOverhead = 2 + 8 + 8 + 4 // keyLen + docID + version + rightChild
	btreeMaxKeyLen           = core.MaxIndexKeyBytes
)

// meta body offsets
const (
	btreeMetaVersionOff    = 40
	btreeMetaKeySchemaOff  = 44
	btreeMetaRootOff       = 48
	btreeMetaHeightOff     = 52
	btreeMetaEntryCountOff = 56
	btreeMetaSpecHashOff   = 64
	btreeMetaPageAllocOff  = 72
	btreeMetaFreeHeadOff   = 76
)

var btreeCRCTable = crc32.MakeTable(crc32.Castagnoli)

type btreeItem struct {
	key []byte
	ref DocRef
}

func compareBTreeItem(a, b btreeItem) int {
	if c := compareBytes(a.key, b.key); c != 0 {
		return c
	}
	if a.ref.DocID != b.ref.DocID {
		if a.ref.DocID < b.ref.DocID {
			return -1
		}
		return 1
	}
	if a.ref.Version != b.ref.Version {
		if a.ref.Version < b.ref.Version {
			return -1
		}
		return 1
	}
	return 0
}

func compareBytes(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	default:
		return 0
	}
}

func cloneBTreeItem(it btreeItem) btreeItem {
	k := make([]byte, len(it.key))
	copy(k, it.key)
	return btreeItem{key: k, ref: it.ref}
}

func btreePageCRC(raw []byte) uint32 {
	var zero4 [4]byte
	c := crc32.Update(0, btreeCRCTable, raw[:36])
	c = crc32.Update(c, btreeCRCTable, zero4[:])
	c = crc32.Update(c, btreeCRCTable, raw[40:])
	return c
}

func finishBTreePage(raw []byte, typ uint8, pageID, next, prev, count, used uint32) {
	for i := range raw {
		if i >= btreeHeaderSize {
			break
		}
		raw[i] = 0
	}
	copy(raw[0:4], btreeMagic)
	raw[4] = typ
	binary.LittleEndian.PutUint32(raw[8:12], pageID)
	binary.LittleEndian.PutUint32(raw[12:16], next)
	binary.LittleEndian.PutUint32(raw[16:20], prev)
	binary.LittleEndian.PutUint32(raw[20:24], count)
	binary.LittleEndian.PutUint32(raw[24:28], used)
	binary.LittleEndian.PutUint32(raw[36:40], btreePageCRC(raw))
}

type btreePage struct {
	pageID   uint32
	typ      uint8
	next     uint32
	prev     uint32
	count    uint32
	used     uint32
	items    []btreeItem // leaf entries or internal separators
	children []uint32    // internal only: len = len(items)+1
}

func parseBTreeHeader(raw []byte) (typ uint8, pageID, next, prev, count, used uint32, err error) {
	if len(raw) != btreePageSize {
		return 0, 0, 0, 0, 0, 0, core.Newf(core.KindCorrupt, "btree page size %d, want %d", len(raw), btreePageSize)
	}
	if string(raw[0:4]) != btreeMagic {
		return 0, 0, 0, 0, 0, 0, core.Newf(core.KindCorrupt, "btree page magic is invalid")
	}
	if raw[5] != 0 || raw[6] != 0 || raw[7] != 0 {
		return 0, 0, 0, 0, 0, 0, core.Newf(core.KindCorrupt, "btree page reserved header bytes are nonzero")
	}
	typ = raw[4]
	if typ < btreePageMeta || typ > btreePageFree {
		return 0, 0, 0, 0, 0, 0, core.Newf(core.KindCorrupt, "btree page has invalid type %d", typ)
	}
	pageID = binary.LittleEndian.Uint32(raw[8:12])
	next = binary.LittleEndian.Uint32(raw[12:16])
	prev = binary.LittleEndian.Uint32(raw[16:20])
	count = binary.LittleEndian.Uint32(raw[20:24])
	used = binary.LittleEndian.Uint32(raw[24:28])
	if binary.LittleEndian.Uint32(raw[28:32]) != 0 || binary.LittleEndian.Uint32(raw[32:36]) != 0 {
		return 0, 0, 0, 0, 0, 0, core.Newf(core.KindCorrupt, "btree page reserved fields are nonzero")
	}
	want := btreePageCRC(raw)
	got := binary.LittleEndian.Uint32(raw[36:40])
	if got != want {
		return 0, 0, 0, 0, 0, 0, core.Newf(core.KindCorrupt, "btree page %d checksum mismatch", pageID)
	}
	return typ, pageID, next, prev, count, used, nil
}

func decodeBTreePage(raw []byte) (*btreePage, error) {
	typ, pageID, next, prev, count, used, err := parseBTreeHeader(raw)
	if err != nil {
		return nil, err
	}
	pg := &btreePage{pageID: pageID, typ: typ, next: next, prev: prev, count: count, used: used}
	if used > btreeBodyCap {
		return nil, core.Newf(core.KindCorrupt, "btree page %d used bytes %d exceed capacity %d", pageID, used, btreeBodyCap)
	}
	switch typ {
	case btreePageLeaf:
		items, perr := parseBTreeLeafEntries(raw, count, used)
		if perr != nil {
			return nil, perr
		}
		pg.items = items
	case btreePageInternal:
		if used < 4 {
			return nil, core.Newf(core.KindCorrupt, "btree internal page %d body too short for child0", pageID)
		}
		children := make([]uint32, count+1)
		items := make([]btreeItem, 0, count)
		children[0] = binary.LittleEndian.Uint32(raw[btreeHeaderSize : btreeHeaderSize+4])
		off := uint32(btreeHeaderSize + 4)
		for i := uint32(0); i < count; i++ {
			if off+btreeInternalSepOverhead > btreeHeaderSize+used {
				return nil, core.Newf(core.KindCorrupt, "btree internal page %d separator %d truncated", pageID, i)
			}
			keyLen := uint32(binary.LittleEndian.Uint16(raw[off : off+2]))
			if keyLen > btreeMaxKeyLen {
				return nil, core.Newf(core.KindCorrupt, "btree internal page %d separator %d key length %d exceeds limit %d", pageID, i, keyLen, btreeMaxKeyLen)
			}
			entrySize := btreeInternalSepOverhead + keyLen
			if off+entrySize > btreeHeaderSize+used {
				return nil, core.Newf(core.KindCorrupt, "btree internal page %d separator %d overruns body", pageID, i)
			}
			key := make([]byte, keyLen)
			copy(key, raw[off+2:off+2+keyLen])
			docID := binary.LittleEndian.Uint64(raw[off+2+keyLen : off+10+keyLen])
			version := binary.LittleEndian.Uint64(raw[off+10+keyLen : off+18+keyLen])
			right := binary.LittleEndian.Uint32(raw[off+18+keyLen : off+22+keyLen])
			items = append(items, btreeItem{key: key, ref: DocRef{DocID: docID, Version: version}})
			children[i+1] = right
			off += entrySize
		}
		if off-btreeHeaderSize != used {
			return nil, core.Newf(core.KindCorrupt, "btree internal page %d used bytes %d do not match parsed %d", pageID, used, off-btreeHeaderSize)
		}
		pg.items = items
		pg.children = children
	case btreePageFree:
		if count != 0 || used != 0 {
			return nil, core.Newf(core.KindCorrupt, "btree free page %d has nonzero count/used", pageID)
		}
		if next != 0 {
			// next is free-list link for free pages (allowed)
		}
	case btreePageMeta:
		// meta body parsed separately by the index
	default:
		return nil, core.Newf(core.KindCorrupt, "btree page %d has invalid type %d", pageID, typ)
	}
	return pg, nil
}

func parseBTreeLeafEntries(raw []byte, count, used uint32) ([]btreeItem, error) {
	items := make([]btreeItem, 0, count)
	off := uint32(btreeHeaderSize)
	for i := uint32(0); i < count; i++ {
		if off+btreeLeafEntryOverhead > btreeHeaderSize+used {
			return nil, core.Newf(core.KindCorrupt, "btree leaf entry %d truncated", i)
		}
		keyLen := uint32(binary.LittleEndian.Uint16(raw[off : off+2]))
		if keyLen > btreeMaxKeyLen {
			return nil, core.Newf(core.KindCorrupt, "btree leaf entry %d key length %d exceeds limit %d", i, keyLen, btreeMaxKeyLen)
		}
		entrySize := btreeLeafEntryOverhead + keyLen
		if off+entrySize > btreeHeaderSize+used {
			return nil, core.Newf(core.KindCorrupt, "btree leaf entry %d overruns body", i)
		}
		key := make([]byte, keyLen)
		copy(key, raw[off+2:off+2+keyLen])
		docID := binary.LittleEndian.Uint64(raw[off+2+keyLen : off+10+keyLen])
		version := binary.LittleEndian.Uint64(raw[off+10+keyLen : off+18+keyLen])
		items = append(items, btreeItem{key: key, ref: DocRef{DocID: docID, Version: version}})
		off += entrySize
	}
	if off-btreeHeaderSize != used {
		return nil, core.Newf(core.KindCorrupt, "btree leaf page used bytes %d do not match parsed %d", used, off-btreeHeaderSize)
	}
	return items, nil
}

func btreeLeafSize(items []btreeItem) (uint32, error) {
	used := uint32(0)
	for _, it := range items {
		if len(it.key) > btreeMaxKeyLen {
			return 0, core.Newf(core.KindValidation, "btree key length %d exceeds limit %d", len(it.key), btreeMaxKeyLen)
		}
		used += uint32(btreeLeafEntryOverhead + len(it.key))
		if used > btreeBodyCap {
			return 0, core.Newf(core.KindValidation, "btree leaf page overflow: %d > %d", used, btreeBodyCap)
		}
	}
	return used, nil
}

func encodeBTreeLeafPage(pageID, next, prev uint32, items []btreeItem) ([]byte, error) {
	used, err := btreeLeafSize(items)
	if err != nil {
		return nil, err
	}
	raw := make([]byte, btreePageSize)
	off := btreeHeaderSize
	for _, it := range items {
		binary.LittleEndian.PutUint16(raw[off:off+2], uint16(len(it.key)))
		copy(raw[off+2:off+2+len(it.key)], it.key)
		binary.LittleEndian.PutUint64(raw[off+2+len(it.key):off+10+len(it.key)], it.ref.DocID)
		binary.LittleEndian.PutUint64(raw[off+10+len(it.key):off+18+len(it.key)], it.ref.Version)
		off += btreeLeafEntryOverhead + len(it.key)
	}
	finishBTreePage(raw, btreePageLeaf, pageID, next, prev, uint32(len(items)), used)
	return raw, nil
}

func btreeInternalSize(seps []btreeItem) (uint32, error) {
	used := uint32(4)
	for _, sep := range seps {
		if len(sep.key) > btreeMaxKeyLen {
			return 0, core.Newf(core.KindValidation, "btree separator key length %d exceeds limit %d", len(sep.key), btreeMaxKeyLen)
		}
		used += uint32(btreeInternalSepOverhead + len(sep.key))
		if used > btreeBodyCap {
			return 0, core.Newf(core.KindValidation, "btree internal page overflow: %d > %d", used, btreeBodyCap)
		}
	}
	return used, nil
}

func encodeBTreeInternalPage(pageID uint32, children []uint32, seps []btreeItem) ([]byte, error) {
	if len(children) == 0 {
		return nil, core.Newf(core.KindValidation, "btree internal page requires at least one child")
	}
	if len(children) != len(seps)+1 {
		return nil, core.Newf(core.KindValidation, "btree internal page child/separator count mismatch: %d children, %d separators", len(children), len(seps))
	}
	used, err := btreeInternalSize(seps)
	if err != nil {
		return nil, err
	}
	raw := make([]byte, btreePageSize)
	binary.LittleEndian.PutUint32(raw[btreeHeaderSize:btreeHeaderSize+4], children[0])
	off := btreeHeaderSize + 4
	for i, sep := range seps {
		binary.LittleEndian.PutUint16(raw[off:off+2], uint16(len(sep.key)))
		copy(raw[off+2:off+2+len(sep.key)], sep.key)
		binary.LittleEndian.PutUint64(raw[off+2+len(sep.key):off+10+len(sep.key)], sep.ref.DocID)
		binary.LittleEndian.PutUint64(raw[off+10+len(sep.key):off+18+len(sep.key)], sep.ref.Version)
		binary.LittleEndian.PutUint32(raw[off+18+len(sep.key):off+22+len(sep.key)], children[i+1])
		off += btreeInternalSepOverhead + len(sep.key)
	}
	finishBTreePage(raw, btreePageInternal, pageID, 0, 0, uint32(len(seps)), used)
	return raw, nil
}

func encodeBTreeFreePage(pageID, next uint32) []byte {
	raw := make([]byte, btreePageSize)
	finishBTreePage(raw, btreePageFree, pageID, next, 0, 0, 0)
	return raw
}

func encodeBTreeMetaPage(specHash uint64, keySchemaVersion, root, height, pageAlloc, freeHead uint32, entryCount uint64) []byte {
	raw := make([]byte, btreePageSize)
	binary.LittleEndian.PutUint32(raw[btreeMetaVersionOff:], btreeFormatVersion)
	binary.LittleEndian.PutUint32(raw[btreeMetaKeySchemaOff:], keySchemaVersion)
	binary.LittleEndian.PutUint32(raw[btreeMetaRootOff:], root)
	binary.LittleEndian.PutUint32(raw[btreeMetaHeightOff:], height)
	binary.LittleEndian.PutUint64(raw[btreeMetaEntryCountOff:], entryCount)
	binary.LittleEndian.PutUint64(raw[btreeMetaSpecHashOff:], specHash)
	binary.LittleEndian.PutUint32(raw[btreeMetaPageAllocOff:], pageAlloc)
	binary.LittleEndian.PutUint32(raw[btreeMetaFreeHeadOff:], freeHead)
	finishBTreePage(raw, btreePageMeta, 0, 0, 0, 0, 0)
	return raw
}

// binary search helpers on sorted tuple slices

func btreeUpperBound(items []btreeItem, target btreeItem) int {
	lo, hi := 0, len(items)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if compareBTreeItem(items[mid], target) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func btreeLowerBound(items []btreeItem, target btreeItem) int {
	lo, hi := 0, len(items)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if compareBTreeItem(items[mid], target) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}
