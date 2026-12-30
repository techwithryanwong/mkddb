package mkddb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"
)

// Prefix/suffix compressed .btree v3 pages.
//
// Logical records stay fixed-width (tuple || big-endian slot) so range scans
// reconstruct the key and compare with bytes.Compare exactly as v1/v2.
// On-page records store:
//   - uint32 prefix length shared with the previous logical record
//   - uint32 payload length
//   - suffix-trimmed tuple remainder + slot bytes
//   - uint32 child page id on internal pages
//
// Restart records (every btreeRestartInterval entries) store prefix 0 so a
// binary search can reconstruct from a nearby restart. An offset table at the
// end of the page locates each record.

const btreeRestartInterval = 8

func errBTreeKeyTooWide(recSize int) error {
	return fmt.Errorf("index key too wide for B-tree page (%d bytes)", recSize)
}

func btreeCommonPrefix(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func btreeTrimTupleSuffix(tuple []byte) []byte {
	end := len(tuple)
	for end > 0 && tuple[end-1] == 0 {
		end--
	}
	return tuple[:end]
}

func btreeEncodeCompressedPayload(logical []byte, prefix, keyLen int) []byte {
	if prefix >= keyLen {
		return append([]byte(nil), logical[prefix:]...)
	}
	trimmed := btreeTrimTupleSuffix(logical[prefix:keyLen])
	out := make([]byte, 0, len(trimmed)+len(logical)-keyLen)
	out = append(out, trimmed...)
	out = append(out, logical[keyLen:]...)
	return out
}

func btreeDecodeCompressedRecord(page []byte, off, prefix, keyLen, recSize int, prev, dst []byte) (uint32, bool) {
	if off < 8 || off+8 > len(page) || len(dst) < recSize {
		return 0, false
	}
	payloadLen := int(binary.LittleEndian.Uint32(page[off+4 : off+8]))
	payloadOff := off + 8
	if payloadLen < 0 || payloadOff+payloadLen > len(page) {
		return 0, false
	}
	payload := page[payloadOff : payloadOff+payloadLen]
	clear(dst[:recSize])
	if prefix > 0 {
		if prev == nil || prefix > recSize {
			return 0, false
		}
		copy(dst[:prefix], prev[:prefix])
	}
	if prefix >= keyLen {
		if prefix+len(payload) > recSize {
			return 0, false
		}
		copy(dst[prefix:], payload)
	} else {
		if len(payload) < recSize-keyLen {
			return 0, false
		}
		slotLen := recSize - keyLen
		tupleRest := payload[:len(payload)-slotLen]
		if prefix+len(tupleRest) > keyLen {
			return 0, false
		}
		copy(dst[prefix:], tupleRest)
		copy(dst[keyLen:], payload[len(payload)-slotLen:])
	}
	next := payloadOff + payloadLen
	var child uint32
	if page[0] == 2 {
		if next+4 > len(page) {
			return 0, false
		}
		child = binary.LittleEndian.Uint32(page[next : next+4])
	}
	return child, true
}

func btreeCompressedOffset(page []byte, i, count int) (int, bool) {
	if i < 0 || i >= count {
		return 0, false
	}
	table := btreePageSize - 2*count
	if table < 8 || table+2*count > len(page) {
		return 0, false
	}
	off := int(binary.LittleEndian.Uint16(page[table+2*i : table+2*i+2]))
	if off < 8 || off >= table {
		return 0, false
	}
	return off, true
}

func btreeCompressedRecordExact(page []byte, i, keyLen, recSize int, dst []byte) (uint32, bool) {
	count := int(binary.LittleEndian.Uint16(page[2:4]))
	if i < 0 || i >= count || len(dst) < recSize {
		return 0, false
	}
	start := i - (i % btreeRestartInterval)
	prev := make([]byte, recSize)
	cur := make([]byte, recSize)
	var child uint32
	for j := start; j <= i; j++ {
		off, ok := btreeCompressedOffset(page, j, count)
		if !ok {
			return 0, false
		}
		prefix := int(binary.LittleEndian.Uint32(page[off : off+4]))
		if j%btreeRestartInterval == 0 {
			prefix = 0
		}
		var prevKey []byte
		if prefix > 0 {
			prevKey = prev
		}
		child, ok = btreeDecodeCompressedRecord(page, off, prefix, keyLen, recSize, prevKey, cur)
		if !ok {
			return 0, false
		}
		copy(prev, cur)
	}
	copy(dst[:recSize], cur)
	return child, true
}

func btreeCompressedCompare(page []byte, i, keyLen, recSize int, target, scratch []byte) int {
	if _, ok := btreeCompressedRecordExact(page, i, keyLen, recSize, scratch); !ok {
		return 1
	}
	n := recSize
	if len(target) < n {
		n = len(target)
	}
	return bytes.Compare(scratch[:n], target[:n])
}

func encodeCompressedBTreePage(kind byte, next uint32, records [][]byte, children []uint32, keyLen, recSize int) ([]byte, bool) {
	if kind == 2 && len(children) != len(records) {
		return nil, false
	}
	p := make([]byte, btreePageSize)
	p[0] = kind
	binary.LittleEndian.PutUint16(p[2:4], uint16(len(records)))
	if kind == 1 {
		binary.LittleEndian.PutUint32(p[4:8], next)
	}
	off := 8
	var prev []byte
	offsets := make([]uint16, len(records))
	table := 2 * len(records)
	for i, rec := range records {
		if len(rec) != recSize {
			return nil, false
		}
		prefix := 0
		if i%btreeRestartInterval != 0 && prev != nil {
			prefix = btreeCommonPrefix(prev, rec)
		}
		payload := btreeEncodeCompressedPayload(rec, prefix, keyLen)
		need := 8 + len(payload)
		if kind == 2 {
			need += 4
		}
		if off+need+table > btreePageSize {
			return nil, false
		}
		offsets[i] = uint16(off)
		binary.LittleEndian.PutUint32(p[off:off+4], uint32(prefix))
		binary.LittleEndian.PutUint32(p[off+4:off+8], uint32(len(payload)))
		copy(p[off+8:], payload)
		off += 8 + len(payload)
		if kind == 2 {
			binary.LittleEndian.PutUint32(p[off:off+4], children[i])
			off += 4
		}
		prev = rec
	}
	tableOff := btreePageSize - table
	if off > tableOff {
		return nil, false
	}
	for i, recOff := range offsets {
		binary.LittleEndian.PutUint16(p[tableOff+2*i:], recOff)
	}
	return p, true
}

func decodeCompressedBTreePage(page []byte, keyLen, recSize int) (records [][]byte, children []uint32, next uint32, ok bool) {
	count := int(binary.LittleEndian.Uint16(page[2:4]))
	if page[0] == 1 {
		next = binary.LittleEndian.Uint32(page[4:8])
	}
	records = make([][]byte, 0, count)
	if page[0] == 2 {
		children = make([]uint32, 0, count)
	}
	cur := make([]byte, recSize)
	for i := 0; i < count; i++ {
		child, decoded := btreeCompressedRecordExact(page, i, keyLen, recSize, cur)
		if !decoded {
			return nil, nil, 0, false
		}
		records = append(records, append([]byte(nil), cur...))
		if page[0] == 2 {
			children = append(children, child)
		}
	}
	return records, children, next, true
}

func btreeCompressedFits(kind byte, recSize int) bool {
	logical := make([]byte, recSize)
	for i := range logical {
		logical[i] = 0xff
	}
	keyLen := recSize - 8
	if kind == 2 {
		_, ok := encodeCompressedBTreePage(kind, 0, [][]byte{logical, logical}, []uint32{1, 2}, keyLen, recSize)
		return ok
	}
	_, ok := encodeCompressedBTreePage(kind, btreeNoPage, [][]byte{logical}, nil, keyLen, recSize)
	return ok
}

func (e *btreeEdit) changeCompressed(key []byte, insert bool) {
	type parent struct {
		page uint32
		pos  int
	}
	var parents [32]parent
	path := parents[:0]
	id := e.root
	scratch := make([]byte, e.tree.recSize)
	p := e.page(id)
	for p[0] == 2 {
		count := e.tree.leafEntryCount(p)
		pos := sort.Search(count, func(i int) bool {
			return btreeCompressedCompare(p, i, e.tree.keyLen, e.tree.recSize, key, scratch) > 0
		}) - 1
		pos = max(pos, 0)
		path = append(path, parent{id, pos})
		child, ok := btreeCompressedRecordExact(p, pos, e.tree.keyLen, e.tree.recSize, scratch)
		if !ok {
			return
		}
		id = child
		p = e.page(id)
	}
	records, _, next, ok := decodeCompressedBTreePage(p, e.tree.keyLen, e.tree.recSize)
	if !ok {
		return
	}
	pos := sort.Search(len(records), func(i int) bool {
		return bytes.Compare(records[i], key) >= 0
	})
	exists := pos < len(records) && bytes.Equal(records[pos], key)
	if exists == insert {
		return
	}
	if !insert {
		records = append(records[:pos], records[pos+1:]...)
		encoded, ok := encodeCompressedBTreePage(1, next, records, nil, e.tree.keyLen, e.tree.recSize)
		if !ok {
			return
		}
		copy(e.editPage(id), encoded)
		e.entryCount--
		return
	}
	e.entryCount++
	records = append(records, nil)
	copy(records[pos+1:], records[pos:])
	records[pos] = append([]byte(nil), key...)
	right, fence := e.insertCompressedLeaf(id, records, next, pos == len(records)-1)
	for i := len(path) - 1; fence != nil && i >= 0; i-- {
		parent := path[i]
		right, fence = e.insertCompressedInternal(parent.page, parent.pos+1, fence, right)
	}
	if fence != nil {
		root, rp := e.newPage(2)
		left := e.root
		encoded, ok := encodeCompressedBTreePage(2, 0, [][]byte{
			e.compressedLeftmostKey(left),
			append([]byte(nil), fence...),
		}, []uint32{left, right}, e.tree.keyLen, e.tree.recSize)
		if !ok {
			return
		}
		copy(rp, encoded)
		e.root = root
		e.height++
	}
}

func (e *btreeEdit) compressedLeftmostKey(page uint32) []byte {
	p := e.page(page)
	scratch := make([]byte, e.tree.recSize)
	for p[0] == 2 {
		if e.tree.leafEntryCount(p) == 0 {
			return make([]byte, e.tree.recSize)
		}
		child, ok := btreeCompressedRecordExact(p, 0, e.tree.keyLen, e.tree.recSize, scratch)
		if !ok {
			return make([]byte, e.tree.recSize)
		}
		p = e.page(child)
	}
	if e.tree.leafEntryCount(p) == 0 {
		return make([]byte, e.tree.recSize)
	}
	_, _ = btreeCompressedRecordExact(p, 0, e.tree.keyLen, e.tree.recSize, scratch)
	return append([]byte(nil), scratch...)
}

func (e *btreeEdit) insertCompressedLeaf(id uint32, records [][]byte, next uint32, appendLast bool) (uint32, []byte) {
	encoded, ok := encodeCompressedBTreePage(1, next, records, nil, e.tree.keyLen, e.tree.recSize)
	if ok {
		copy(e.editPage(id), encoded)
		return btreeNoPage, nil
	}
	leftCount := (len(records) + 1) / 2
	if appendLast && next == btreeNoPage {
		leftCount = len(records) - 1
		if leftCount < 1 {
			leftCount = 1
		}
	}
	if leftCount >= len(records) {
		leftCount = len(records) / 2
		if leftCount < 1 {
			leftCount = 1
		}
	}
	return e.splitCompressedLeaf(id, records, next, leftCount)
}

func (e *btreeEdit) splitCompressedLeaf(id uint32, records [][]byte, next uint32, leftCount int) (uint32, []byte) {
	if leftCount < 1 || leftCount >= len(records) {
		return btreeNoPage, nil
	}
	right, r := e.newPage(1)
	leftPage, lok := encodeCompressedBTreePage(1, right, records[:leftCount], nil, e.tree.keyLen, e.tree.recSize)
	rightPage, rok := encodeCompressedBTreePage(1, next, records[leftCount:], nil, e.tree.keyLen, e.tree.recSize)
	if !lok || !rok {
		if leftCount != 1 && len(records) > 1 {
			return e.splitCompressedLeaf(id, records, next, 1)
		}
		return btreeNoPage, nil
	}
	copy(e.editPage(id), leftPage)
	copy(r, rightPage)
	return right, append([]byte(nil), records[leftCount]...)
}

func (e *btreeEdit) insertCompressedInternal(id uint32, pos int, fence []byte, child uint32) (uint32, []byte) {
	p := e.page(id)
	records, children, _, ok := decodeCompressedBTreePage(p, e.tree.keyLen, e.tree.recSize)
	if !ok {
		return btreeNoPage, nil
	}
	if pos < 0 {
		pos = 0
	}
	if pos > len(records) {
		pos = len(records)
	}
	records = append(records, nil)
	children = append(children, 0)
	copy(records[pos+1:], records[pos:])
	copy(children[pos+1:], children[pos:])
	records[pos] = append([]byte(nil), fence...)
	children[pos] = child
	encoded, fit := encodeCompressedBTreePage(2, 0, records, children, e.tree.keyLen, e.tree.recSize)
	if fit {
		copy(e.editPage(id), encoded)
		return btreeNoPage, nil
	}
	leftCount := (len(records) + 1) / 2
	if leftCount < 1 {
		leftCount = 1
	}
	if leftCount >= len(records) {
		leftCount = len(records) - 1
	}
	right, r := e.newPage(2)
	leftPage, lok := encodeCompressedBTreePage(2, 0, records[:leftCount], children[:leftCount], e.tree.keyLen, e.tree.recSize)
	rightPage, rok := encodeCompressedBTreePage(2, 0, records[leftCount:], children[leftCount:], e.tree.keyLen, e.tree.recSize)
	if !lok || !rok {
		return btreeNoPage, nil
	}
	copy(e.editPage(id), leftPage)
	copy(r, rightPage)
	return right, append([]byte(nil), records[leftCount]...)
}

func buildCompressedBTree(cols []*Column, entries []btreeEntry, dataVersion, slotCount uint64) (*btreeFile, []byte, error) {
	keyLen := indexTupleKeyLen(cols)
	recSize := keyLen + 8
	if recSize <= 8 || !btreeCompressedFits(1, recSize) || !btreeCompressedFits(2, recSize) {
		return nil, nil, errBTreeKeyTooWide(recSize)
	}
	sorted := append([]btreeEntry(nil), entries...)
	sort.SliceStable(sorted, func(i, j int) bool {
		c := bytes.Compare(sorted[i].tuple, sorted[j].tuple)
		if c != 0 {
			return c < 0
		}
		return sorted[i].slot < sorted[j].slot
	})
	logical := func(e btreeEntry) []byte {
		rec := make([]byte, recSize)
		copy(rec, e.tuple)
		binary.BigEndian.PutUint64(rec[keyLen:], e.slot)
		return rec
	}
	type childRef struct {
		firstKey []byte
		page     uint32
	}
	var pages [][]byte
	var leaves []childRef
	if len(sorted) == 0 {
		p, ok := encodeCompressedBTreePage(1, btreeNoPage, nil, nil, keyLen, recSize)
		if !ok {
			return nil, nil, errBTreeKeyTooWide(recSize)
		}
		pages = append(pages, p)
		leaves = append(leaves, childRef{firstKey: make([]byte, recSize), page: 0})
	} else {
		i := 0
		for i < len(sorted) {
			chunk := make([][]byte, 0, 32)
			for i < len(sorted) {
				next := append(append([][]byte(nil), chunk...), logical(sorted[i]))
				if _, ok := encodeCompressedBTreePage(1, btreeNoPage, next, nil, keyLen, recSize); !ok {
					break
				}
				chunk = next
				i++
			}
			if len(chunk) == 0 {
				return nil, nil, errBTreeKeyTooWide(recSize)
			}
			pageID := uint32(len(pages))
			nextID := pageID + 1
			if i >= len(sorted) {
				nextID = btreeNoPage
			}
			p, ok := encodeCompressedBTreePage(1, nextID, chunk, nil, keyLen, recSize)
			if !ok {
				return nil, nil, errBTreeKeyTooWide(recSize)
			}
			pages = append(pages, p)
			leaves = append(leaves, childRef{firstKey: append([]byte(nil), chunk[0]...), page: pageID})
		}
	}
	root := leaves[0].page
	level := leaves
	height := 0
	for len(level) > 1 {
		height++
		var nextLevel []childRef
		i := 0
		for i < len(level) {
			recs := make([][]byte, 0, 32)
			childs := make([]uint32, 0, 32)
			for i < len(level) {
				nextRecs := append(append([][]byte(nil), recs...), level[i].firstKey)
				nextChilds := append(append([]uint32(nil), childs...), level[i].page)
				if _, ok := encodeCompressedBTreePage(2, 0, nextRecs, nextChilds, keyLen, recSize); !ok {
					break
				}
				recs, childs = nextRecs, nextChilds
				i++
			}
			if len(recs) == 0 {
				return nil, nil, errBTreeKeyTooWide(recSize)
			}
			p, ok := encodeCompressedBTreePage(2, 0, recs, childs, keyLen, recSize)
			if !ok {
				return nil, nil, errBTreeKeyTooWide(recSize)
			}
			pageID := uint32(len(pages))
			pages = append(pages, p)
			nextLevel = append(nextLevel, childRef{firstKey: recs[0], page: pageID})
		}
		level = nextLevel
		root = level[0].page
	}
	data := make([]byte, btreeHeaderSize+len(pages)*btreePageSize)
	copy(data, btreeEncodeHeaderVersion(btreeVersionCompressed, keyLen, uint32(len(pages)), root, uint64(len(sorted)), dataVersion, slotCount, btreeColsKey(cols)))
	for i, p := range pages {
		copy(data[btreeHeaderSize+i*btreePageSize:], p)
	}
	bf := &btreeFile{
		data:        data,
		height:      height,
		keyLen:      keyLen,
		recSize:     recSize,
		pageCount:   uint32(len(pages)),
		root:        root,
		entryCount:  uint64(len(sorted)),
		dataVersion: dataVersion,
		slotCount:   slotCount,
		colsKey:     btreeColsKey(cols),
		version:     btreeVersionCompressed,
		compressed:  true,
	}
	return bf, data, nil
}
