package mkddb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
)

// Persisted B+tree secondary index files.
//
// File layout:
//   - 128-byte header (magic, page geometry, root page, entry count,
//     data version, slot count, indexed-column key hash)
//   - fixed 4096-byte pages starting at offset 128.
//
// Page 0..N are either leaf pages (sorted composite keys = fixed-width
// order-preserving tuple bytes || big-endian slot) or internal pages (first
// key of each child + child page id). Range search descends from the root to a
// leaf and follows the leaf next pointers until the upper tuple bound.
//
// Format versions:
//   - v1/v2: uncompressed fixed-width records (legacy readers stay exact)
//   - v3: prefix/suffix compressed records; scans reconstruct the logical
//     key and compare with bytes.Compare so range bounds stay exact.

const (
	btreeMagic             = "MKBTREE1"
	btreeVersionLegacy     = uint32(1)
	btreeVersion           = uint32(2)
	btreeVersionCompressed = uint32(3)
	btreePageSize          = 4096
	btreeHeaderSize        = 128
	btreeNoPage            = uint32(0xffffffff)
)

// v3 prefix/suffix compression is opt-in (MKDDB_BTREE_COMPRESS=1) until it
// passes the three-suite parity and tail-latency gates; the default remains the
// exact fixed-width v2 layout.
var btreeCompressionEnabled = os.Getenv("MKDDB_BTREE_COMPRESS") == "1"

func secondaryBTreePath(dir, table string, cols []*Column) string {
	return filepath.Join(dir, fmt.Sprintf("%s.%s.btree", fileBase(table), fileBase(secondaryIndexCacheKey(cols))))
}

func btreeColsKey(cols []*Column) string {
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = strings.ToLower(c.Name)
	}
	return strings.Join(names, ",")
}

// columnNumericEncoding reports whether the column's decoded values compare
// numerically (compareSQL numeric semantics).
func columnNumericEncoding(t ColumnType) bool {
	switch t.Kind {
	case TypeChar, TypeVarchar, TypeBinary, TypeVarBinary,
		TypeText, TypeBlob, TypeJSON, TypeEnum, TypeSet, TypeGeometry:
		return false
	default:
		return true
	}
}

// columnKeyLen is the fixed encoded width of one index tuple component:
// 1 byte null marker + numeric float64 (8), ENUM ordinal (4), SET bitmask (8),
// or raw fixed string bytes.
func columnKeyLen(c *Column) int {
	if c.Type.Kind == TypeEnum {
		return 1 + 4
	}
	if c.Type.Kind == TypeSet {
		return 1 + 8
	}
	if columnNumericEncoding(c.Type) {
		return 1 + 8
	}
	return 1 + c.Width
}

func indexTupleKeyLen(cols []*Column) int {
	n := 0
	for _, c := range cols {
		n += columnKeyLen(c)
	}
	return n
}

func encodeOrderedFloat(f float64) uint64 {
	bits := math.Float64bits(f)
	if bits&(1<<63) != 0 {
		return ^bits
	}
	return bits ^ (1 << 63)
}

func decodeOrderedFloat(u uint64) float64 {
	var bits uint64
	if u&(1<<63) != 0 {
		bits = u ^ (1 << 63)
	} else {
		bits = ^u
	}
	return math.Float64frombits(bits)
}

func writeIndexValue(dst []byte, c *Column, v any) {
	for i := range dst {
		dst[i] = 0
	}
	if v == nil {
		return // null marker 0x00 sorts before any non-null (0x01)
	}
	v = coerceIndexKeyForColumn(c, v)
	dst[0] = 0x01
	if c.Type.Kind == TypeEnum {
		idx, _ := enumOrdinal(c.Type, v)
		if idx < 0 {
			idx = 0
		}
		binary.BigEndian.PutUint32(dst[1:5], uint32(idx))
		return
	}
	if c.Type.Kind == TypeSet {
		mask, _ := setBitmask(c.Type, v)
		binary.BigEndian.PutUint64(dst[1:9], mask)
		return
	}
	if columnNumericEncoding(c.Type) {
		f, _ := floatSQL(v)
		binary.BigEndian.PutUint64(dst[1:], encodeOrderedFloat(f))
		return
	}
	if c.Type.isTextFamily() {
		raw, err := varValueBytes(c.Type, v)
		if err != nil {
			raw = []byte(fmt.Sprint(v))
		}
		switch c.Type.Kind {
		case TypeText, TypeEnum, TypeSet:
			raw = []byte(strings.ToLower(string(raw)))
		}
		if len(raw) > len(dst)-1 {
			raw = raw[:len(dst)-1]
		}
		copy(dst[1:], raw)
		return
	}
	switch x := v.(type) {
	case string:
		s := strings.ToLower(x)
		if len(s) > len(dst)-1 {
			s = s[:len(dst)-1]
		}
		copy(dst[1:], []byte(s))
	case []byte:
		raw := x
		if !c.Type.IsBinary() {
			raw = []byte(strings.ToLower(string(raw)))
		}
		if len(raw) > len(dst)-1 {
			raw = raw[:len(dst)-1]
		}
		copy(dst[1:], raw)
	default:
		s := fmt.Sprint(x)
		if len(s) > len(dst)-1 {
			s = s[:len(dst)-1]
		}
		copy(dst[1:], []byte(s))
	}
}

func encodeIndexValue(c *Column, v any) []byte {
	out := make([]byte, columnKeyLen(c))
	writeIndexValue(out, c, v)
	return out
}

func decodeIndexValue(c *Column, b []byte) any {
	if len(b) == 0 || b[0] == 0 {
		return nil
	}
	if c.Type.Kind == TypeEnum {
		if len(b) < 5 {
			return ""
		}
		idx := int(binary.BigEndian.Uint32(b[1:5]))
		if idx >= 1 && idx <= len(c.Type.Values) {
			return c.Type.Values[idx-1]
		}
		return ""
	}
	if c.Type.Kind == TypeSet {
		if len(b) < 9 {
			return ""
		}
		return setLabelsFromBitmask(c.Type, binary.BigEndian.Uint64(b[1:9]))
	}
	if columnNumericEncoding(c.Type) {
		f := decodeOrderedFloat(binary.BigEndian.Uint64(b[1:9]))
		switch c.Type.Kind {
		case TypeFloat, TypeDouble, TypeDecimal:
			return f
		default:
			if f == math.Trunc(f) && f >= math.MinInt64 && f <= math.MaxInt64 {
				return int64(f)
			}
			return f
		}
	}
	raw := b[1:]
	if c.Type.IsBinary() {
		out := make([]byte, len(raw))
		copy(out, raw)
		return out
	}
	end := len(raw)
	for end > 0 && raw[end-1] == 0 {
		end--
	}
	return string(raw[:end])
}

func encodeIndexTuple(cols []*Column, vals []any) []byte {
	total := indexTupleKeyLen(cols)
	out := make([]byte, 0, total)
	for i, c := range cols {
		var v any
		if i < len(vals) {
			v = vals[i]
		}
		out = append(out, encodeIndexValue(c, v)...)
	}
	return out
}

func decodeIndexTuple(cols []*Column, tuple []byte) []any {
	vals := make([]any, len(cols))
	off := 0
	for i, c := range cols {
		n := columnKeyLen(c)
		if off+n > len(tuple) {
			break
		}
		vals[i] = decodeIndexValue(c, tuple[off:off+n])
		off += n
	}
	return vals
}

type btreeFile struct {
	data        []byte
	file        *os.File
	dirty       bool
	overrides   map[uint32][]byte
	hinted      []atomic.Uint64
	height      int
	keyLen      int
	recSize     int
	pageCount   uint32
	root        uint32
	entryCount  uint64
	dataVersion uint64
	slotCount   uint64
	colsKey     string
	version     uint32
	compressed  bool
}

type btreeEntry struct {
	tuple []byte
	slot  uint64
}

func btreeEncodeHeaderVersion(version uint32, keyLen int, pageCount, root uint32, entryCount, dataVersion, slotCount uint64, colsKey string) []byte {
	hdr := make([]byte, btreeHeaderSize)
	copy(hdr[0:8], btreeMagic)
	binary.LittleEndian.PutUint32(hdr[8:12], version)
	binary.LittleEndian.PutUint32(hdr[12:16], btreePageSize)
	binary.LittleEndian.PutUint32(hdr[16:20], pageCount)
	binary.LittleEndian.PutUint32(hdr[20:24], root)
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(keyLen))
	binary.LittleEndian.PutUint64(hdr[32:40], entryCount)
	binary.LittleEndian.PutUint64(hdr[40:48], dataVersion)
	binary.LittleEndian.PutUint64(hdr[48:56], slotCount)
	copy(hdr[56:120], []byte(colsKey))
	crc := crc32.Checksum(hdr[0:120], crcTable)
	binary.LittleEndian.PutUint32(hdr[120:124], crc)
	return hdr
}

func leafCapFor(recSize int) int {
	if recSize <= 0 || btreePageSize-8 < recSize {
		return 0
	}
	return (btreePageSize - 8) / recSize
}

func internalCapFor(recSize int) int {
	internalRec := recSize + 4
	if internalRec <= 0 || btreePageSize-8 < internalRec {
		return 0
	}
	return (btreePageSize - 8) / internalRec
}

// buildBTree builds a B+tree image from (tuple,slot) entries: fixed-width v2
// by default, or prefix/suffix compressed v3 when btreeCompressionEnabled.
// All versions remain readable.
func buildBTree(cols []*Column, entries []btreeEntry, dataVersion, slotCount uint64) (*btreeFile, []byte, error) {
	if btreeCompressionEnabled {
		return buildCompressedBTree(cols, entries, dataVersion, slotCount)
	}
	return buildBTreeUncompressed(cols, entries, dataVersion, slotCount)
}

// buildBTreeUncompressed writes the legacy v2 fixed-width layout. Tests use it
// to certify that current readers still open older sidecars.
func buildBTreeUncompressed(cols []*Column, entries []btreeEntry, dataVersion, slotCount uint64) (*btreeFile, []byte, error) {
	keyLen := indexTupleKeyLen(cols)
	recSize := keyLen + 8
	leafCap := leafCapFor(recSize)
	intCap := internalCapFor(recSize)
	if leafCap < 1 || intCap < 2 {
		return nil, nil, fmt.Errorf("index key too wide for B-tree page (%d bytes)", recSize)
	}
	// Sort defensively by tuple bytes then slot.
	sorted := append([]btreeEntry(nil), entries...)
	sort.SliceStable(sorted, func(i, j int) bool {
		c := bytes.Compare(sorted[i].tuple, sorted[j].tuple)
		if c != 0 {
			return c < 0
		}
		return sorted[i].slot < sorted[j].slot
	})
	type childRef struct {
		firstKey []byte
		page     uint32
	}
	var pages [][]byte
	newPage := func(typ byte) []byte {
		p := make([]byte, btreePageSize)
		p[0] = typ
		return p
	}
	var leaves []childRef
	if len(sorted) == 0 {
		p := newPage(1)
		binary.LittleEndian.PutUint32(p[4:8], btreeNoPage)
		pages = append(pages, p)
		leaves = append(leaves, childRef{firstKey: make([]byte, recSize), page: 0})
	} else {
		for start := 0; start < len(sorted); start += leafCap {
			end := start + leafCap
			if end > len(sorted) {
				end = len(sorted)
			}
			chunk := sorted[start:end]
			p := newPage(1)
			binary.LittleEndian.PutUint16(p[2:4], uint16(len(chunk)))
			pageID := uint32(len(pages))
			nextID := pageID + 1
			if end >= len(sorted) {
				nextID = btreeNoPage
			}
			binary.LittleEndian.PutUint32(p[4:8], nextID)
			off := 8
			for _, e := range chunk {
				copy(p[off:off+keyLen], e.tuple)
				binary.BigEndian.PutUint64(p[off+keyLen:off+recSize], e.slot)
				off += recSize
			}
			pages = append(pages, p)
			first := make([]byte, recSize)
			copy(first[:keyLen], chunk[0].tuple)
			binary.BigEndian.PutUint64(first[keyLen:], chunk[0].slot)
			leaves = append(leaves, childRef{firstKey: first, page: pageID})
		}
	}
	root := leaves[0].page
	level := leaves
	height := 0
	for len(level) > 1 {
		height++
		var nextLevel []childRef
		for start := 0; start < len(level); start += intCap {
			end := start + intCap
			if end > len(level) {
				end = len(level)
			}
			chunk := level[start:end]
			p := newPage(2)
			binary.LittleEndian.PutUint16(p[2:4], uint16(len(chunk)))
			off := 8
			for _, ch := range chunk {
				copy(p[off:off+recSize], ch.firstKey)
				binary.LittleEndian.PutUint32(p[off+recSize:off+recSize+4], ch.page)
				off += recSize + 4
			}
			pageID := uint32(len(pages))
			pages = append(pages, p)
			nextLevel = append(nextLevel, childRef{firstKey: chunk[0].firstKey, page: pageID})
		}
		level = nextLevel
		root = level[0].page
	}
	data := make([]byte, btreeHeaderSize+len(pages)*btreePageSize)
	copy(data, btreeEncodeHeaderVersion(btreeVersion, keyLen, uint32(len(pages)), root, uint64(len(sorted)), dataVersion, slotCount, btreeColsKey(cols)))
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
		version:     btreeVersion,
	}
	return bf, data, nil
}

func parseBTree(data []byte, colsKey string) (*btreeFile, error) {
	if len(data) < btreeHeaderSize {
		return nil, fmt.Errorf("short B-tree header")
	}
	if string(data[0:8]) != btreeMagic {
		return nil, fmt.Errorf("bad B-tree magic")
	}
	version := binary.LittleEndian.Uint32(data[8:12])
	if version != btreeVersionLegacy && version != btreeVersion && version != btreeVersionCompressed {
		return nil, fmt.Errorf("unsupported B-tree version")
	}
	compressed := version == btreeVersionCompressed
	if binary.LittleEndian.Uint32(data[12:16]) != btreePageSize {
		return nil, fmt.Errorf("unexpected B-tree page size")
	}
	hdrCRC := binary.LittleEndian.Uint32(data[120:124])
	if crc32.Checksum(data[0:120], crcTable) != hdrCRC {
		return nil, fmt.Errorf("B-tree header checksum mismatch")
	}
	keyLen := int(binary.LittleEndian.Uint32(data[24:28]))
	pageCount := binary.LittleEndian.Uint32(data[16:20])
	if len(data) < btreeHeaderSize+int(pageCount)*btreePageSize {
		return nil, fmt.Errorf("truncated B-tree file")
	}
	colsKeyStored := strings.TrimRight(string(data[56:120]), "\x00")
	if colsKey != "" && colsKeyStored != colsKey {
		return nil, fmt.Errorf("B-tree column key mismatch")
	}
	bf := &btreeFile{
		data:        data,
		keyLen:      keyLen,
		recSize:     keyLen + 8,
		pageCount:   pageCount,
		root:        binary.LittleEndian.Uint32(data[20:24]),
		entryCount:  binary.LittleEndian.Uint64(data[32:40]),
		dataVersion: binary.LittleEndian.Uint64(data[40:48]),
		slotCount:   binary.LittleEndian.Uint64(data[48:56]),
		colsKey:     colsKeyStored,
		version:     version,
		compressed:  compressed,
	}
	if bf.root >= pageCount {
		return nil, fmt.Errorf("invalid B-tree page geometry")
	}
	if compressed {
		if !btreeCompressedFits(1, bf.recSize) || !btreeCompressedFits(2, bf.recSize) {
			return nil, fmt.Errorf("invalid B-tree page geometry")
		}
	} else if internalCapFor(bf.recSize) < 2 {
		return nil, fmt.Errorf("invalid B-tree page geometry")
	}
	scratch := make([]byte, bf.recSize)
	for id := bf.root; ; bf.height++ {
		p := bf.page(id)
		if p[0] == 1 {
			break
		}
		if p[0] != 2 || bf.height >= 32 || bf.leafEntryCount(p) == 0 {
			return nil, fmt.Errorf("invalid B-tree internal page")
		}
		if compressed {
			child, ok := btreeCompressedRecordExact(p, 0, bf.keyLen, bf.recSize, scratch)
			if !ok {
				return nil, fmt.Errorf("invalid B-tree internal page")
			}
			id = child
		} else {
			off := 8 + bf.recSize
			id = binary.LittleEndian.Uint32(p[off : off+4])
		}
		if id >= pageCount {
			return nil, fmt.Errorf("invalid B-tree child page")
		}
	}
	return bf, nil
}

func (bt *btreeFile) page(id uint32) []byte {
	if p := bt.overrides[id]; p != nil {
		return p
	}
	off := btreeHeaderSize + int(id)*btreePageSize
	return bt.data[off : off+btreePageSize]
}

func (bt *btreeFile) leafEntryCount(p []byte) int {
	return int(binary.LittleEndian.Uint16(p[2:4]))
}

// seekLeafPage descends only the internal levels. Multi-point reads can
// locate and prefetch all their leaves without faulting each leaf in turn.
func (bt *btreeFile) recordAt(p []byte, i int, dst []byte) (uint32, bool) {
	if bt.compressed {
		return btreeCompressedRecordExact(p, i, bt.keyLen, bt.recSize, dst)
	}
	off := 8 + i*bt.recSize
	if p[0] == 2 {
		off = 8 + i*(bt.recSize+4)
	}
	if off+bt.recSize > len(p) {
		return btreeNoPage, false
	}
	copy(dst[:bt.recSize], p[off:off+bt.recSize])
	if p[0] == 2 {
		return binary.LittleEndian.Uint32(p[off+bt.recSize : off+bt.recSize+4]), true
	}
	return btreeNoPage, true
}

func (bt *btreeFile) seekLeafPage(target []byte) uint32 {
	page := bt.root
	scratch := make([]byte, bt.recSize)
	for level := bt.height; level > 0; level-- {
		p := bt.page(page)
		count := bt.leafEntryCount(p)
		idx := sort.Search(count, func(i int) bool {
			if bt.compressed {
				return btreeCompressedCompare(p, i, bt.keyLen, bt.recSize, target, scratch) > 0
			}
			off := 8 + i*(bt.recSize+4)
			return bytes.Compare(p[off:off+bt.recSize], target) > 0
		}) - 1
		child, ok := bt.recordAt(p, max(idx, 0), scratch)
		if !ok {
			return page
		}
		page = child
	}
	return page
}

func (bt *btreeFile) leafLowerBound(page uint32, target []byte) int {
	p := bt.page(page)
	count := bt.leafEntryCount(p)
	scratch := make([]byte, bt.recSize)
	return sort.Search(count, func(i int) bool {
		if bt.compressed {
			return btreeCompressedCompare(p, i, bt.keyLen, bt.recSize, target, scratch) >= 0
		}
		off := 8 + i*bt.recSize
		return bytes.Compare(p[off:off+bt.recSize], target) >= 0
	})
}

// rangeSlots returns slots whose tuple is within [lowTuple, highTuple]
// inclusive, in index order. lowTuple/highTuple are full fixed-width tuples.
func (bt *btreeFile) rangeSlots(lowTuple, highTuple []byte) []uint64 {
	var slots []uint64
	_ = bt.rangeIter(lowTuple, highTuple, func(_ []byte, slot uint64) error {
		slots = append(slots, slot)
		return nil
	})
	return slots
}

// rangeIter streams (tuple, slot) records within [lowTuple, highTuple]
// inclusive in index order without materializing an entry slice.
func (bt *btreeFile) rangeIter(lowTuple, highTuple []byte, fn func(tuple []byte, slot uint64) error) error {
	var lowTarget [512]byte
	if bt.recSize <= len(lowTarget) {
		return bt.rangeIterBuf(lowTuple, highTuple, lowTarget[:bt.recSize], fn)
	}
	return bt.rangeIterBuf(lowTuple, highTuple, make([]byte, bt.recSize), fn)
}

// rangeIterBuf is rangeIter with a caller-provided scratch buffer for the
// seek target so repeated prefix probes avoid per-call allocations.
func (bt *btreeFile) rangeIterBuf(lowTuple, highTuple, lowTarget []byte, fn func(tuple []byte, slot uint64) error) error {
	if len(lowTuple) != bt.keyLen || len(highTuple) != bt.keyLen || len(lowTarget) < bt.recSize {
		return nil
	}
	copy(lowTarget, lowTuple)
	clear(lowTarget[bt.keyLen:bt.recSize]) // smallest slot value
	page := bt.seekLeafPage(lowTarget[:bt.recSize])
	bt.prefetchLeaves([]uint32{page}, false)
	return bt.rangeIterFrom(page, lowTuple, highTuple, lowTarget, fn)
}

func (bt *btreeFile) rangeIterFrom(page uint32, lowTuple, highTuple, target []byte, fn func(tuple []byte, slot uint64) error) error {
	idx := bt.leafLowerBound(page, target)
	scratch := make([]byte, bt.recSize)
	tupleCopy := make([]byte, bt.keyLen)
	for page != btreeNoPage {
		p := bt.page(page)
		count := bt.leafEntryCount(p)
		for ; idx < count; idx++ {
			var tuple []byte
			var slot uint64
			if bt.compressed {
				if _, ok := btreeCompressedRecordExact(p, idx, bt.keyLen, bt.recSize, scratch); !ok {
					return fmt.Errorf("corrupt compressed B-tree leaf")
				}
				tuple = scratch[:bt.keyLen]
				slot = binary.BigEndian.Uint64(scratch[bt.keyLen:bt.recSize])
			} else {
				off := 8 + idx*bt.recSize
				tuple = p[off : off+bt.keyLen]
				slot = binary.BigEndian.Uint64(p[off+bt.keyLen : off+bt.recSize])
			}
			if bytes.Compare(tuple, highTuple) > 0 {
				return nil
			}
			if bytes.Compare(tuple, lowTuple) >= 0 {
				copy(tupleCopy, tuple)
				if err := fn(tupleCopy, slot); err != nil {
					return err
				}
			}
		}
		page = binary.LittleEndian.Uint32(p[4:8])
		idx = 0
	}
	return nil
}

func (bt *btreeFile) prefetchLeaves(leaves []uint32, batch bool) {
	if !indexPrefetchEnabled || len(bt.hinted) == 0 {
		return
	}
	pageSize := os.Getpagesize()
	var stack [16]int64
	offsets := stack[:0]
	for _, leaf := range leaves {
		start := btreeHeaderSize + int(leaf)*btreePageSize
		end := min(start+btreePageSize, len(bt.data))
		for page := start / pageSize; page*pageSize < end; page++ {
			mask := uint64(1) << (page % 64)
			hint := &bt.hinted[page/64]
			if hint.Load()&mask == 0 && hint.Or(mask)&mask == 0 {
				offsets = append(offsets, int64(page*pageSize))
			}
		}
	}
	if len(offsets) != 0 {
		prefetchIndexPages(bt.data, bt.file, offsets, batch)
	}
}

func (bt *btreeFile) resizeProbeHints() {
	if indexPrefetchEnabled {
		pageSize := os.Getpagesize()
		n := (len(bt.data) + 64*pageSize - 1) / (64 * pageSize)
		if n > len(bt.hinted) {
			hints := make([]atomic.Uint64, n)
			for i := range bt.hinted {
				hints[i].Store(bt.hinted[i].Load())
			}
			bt.hinted = hints
		}
	}
}

// btreeEdit stages only the pages touched by one delta batch. Separators
// are lower fences, so deleting a leaf's first record need not edit ancestors.
type btreeEdit struct {
	tree       *btreeFile
	pages      map[uint32][]byte
	root       uint32
	height     int
	pageCount  uint32
	entryCount uint64
}

func (e *btreeEdit) page(id uint32) []byte {
	if p := e.pages[id]; p != nil {
		return p
	}
	return e.tree.page(id)
}

func (e *btreeEdit) editPage(id uint32) []byte {
	if p := e.pages[id]; p != nil {
		return p
	}
	p := bytes.Clone(e.tree.page(id))
	e.pages[id] = p
	return p
}

func (e *btreeEdit) newPage(kind byte) (uint32, []byte) {
	id := e.pageCount
	e.pageCount++
	p := make([]byte, btreePageSize)
	p[0] = kind
	e.pages[id] = p
	return id, p
}

func (e *btreeEdit) change(key []byte, insert bool) {
	if e.tree.compressed {
		e.changeCompressed(key, insert)
		return
	}
	type parent struct {
		page uint32
		pos  int
	}
	var parents [32]parent
	path := parents[:0]
	id := e.root
	size := e.tree.recSize
	p := e.page(id)
	for p[0] == 2 {
		count := e.tree.leafEntryCount(p)
		stride := size + 4
		pos := sort.Search(count, func(i int) bool {
			off := 8 + i*stride
			return bytes.Compare(p[off:off+size], key) > 0
		}) - 1
		pos = max(pos, 0)
		path = append(path, parent{id, pos})
		off := 8 + pos*stride + size
		id = binary.LittleEndian.Uint32(p[off : off+4])
		p = e.page(id)
	}
	count := e.tree.leafEntryCount(p)
	pos := sort.Search(count, func(i int) bool {
		off := 8 + i*size
		return bytes.Compare(p[off:off+size], key) >= 0
	})
	off := 8 + pos*size
	exists := pos < count && bytes.Equal(p[off:off+size], key)
	if exists == insert {
		return
	}
	p = e.editPage(id)
	if !insert {
		end := 8 + count*size
		copy(p[off:end-size], p[off+size:end])
		clear(p[end-size : end])
		binary.LittleEndian.PutUint16(p[2:4], uint16(count-1))
		e.entryCount--
		return
	}
	e.entryCount++
	right, fence := e.insertRecord(p, pos, size, key)
	for i := len(path) - 1; fence != nil && i >= 0; i-- {
		parent := path[i]
		var record [btreePageSize]byte
		copy(record[:size], fence)
		binary.LittleEndian.PutUint32(record[size:size+4], right)
		id = parent.page
		p = e.editPage(id)
		right, fence = e.insertRecord(p, parent.pos+1, size+4, record[:size+4])
	}
	if fence != nil {
		// The leftmost child is also the fallback for keys below its fence.
		root, p := e.newPage(2)
		binary.LittleEndian.PutUint16(p[2:4], 2)
		binary.LittleEndian.PutUint32(p[8+size:12+size], id)
		copy(p[12+size:12+2*size], fence)
		binary.LittleEndian.PutUint32(p[12+2*size:16+2*size], right)
		e.root = root
		e.height++
	}
}

// insertRecord returns the new right page and its lower fence on split.
func (e *btreeEdit) insertRecord(p []byte, pos, stride int, rec []byte) (uint32, []byte) {
	count := e.tree.leafEntryCount(p)
	off := 8 + pos*stride
	end := 8 + count*stride
	if end+stride <= len(p) {
		copy(p[off+stride:end+stride], p[off:end])
		copy(p[off:off+stride], rec)
		binary.LittleEndian.PutUint16(p[2:4], uint16(count+1))
		return btreeNoPage, nil
	}
	right, r := e.newPage(p[0])
	var buf [2 * btreePageSize]byte
	copy(buf[:off], p[:off])
	copy(buf[off:off+stride], rec)
	copy(buf[off+stride:end+stride], p[off:end])
	leftCount := (count + 1) / 2
	if p[0] == 1 {
		if pos == count && binary.LittleEndian.Uint32(p[4:8]) == btreeNoPage {
			leftCount = count
		}
		copy(r[4:8], p[4:8])
		binary.LittleEndian.PutUint32(p[4:8], right)
	}
	split := 8 + leftCount*stride
	copy(p[8:split], buf[8:split])
	clear(p[split:])
	copy(r[8:], buf[split:end+stride])
	binary.LittleEndian.PutUint16(p[2:4], uint16(leftCount))
	binary.LittleEndian.PutUint16(r[2:4], uint16(count+1-leftCount))
	return right, r[8 : 8+e.tree.recSize]
}

// applyDelta removes tombstoned records and inserts new keys without scanning
// the table or rewriting untouched pages. Cache readers hold the cache lock.
func (bt *btreeFile) applyDelta(cols []*Column, delta []secondaryIndexDeltaEntry) error {
	edit := btreeEdit{tree: bt, pages: make(map[uint32][]byte), root: bt.root, height: bt.height,
		pageCount: bt.pageCount, entryCount: bt.entryCount}
	key := make([]byte, bt.recSize)
	for _, d := range delta {
		copy(key, d.encodedTuple(cols))
		binary.BigEndian.PutUint64(key[bt.keyLen:], d.slot)
		edit.change(key, d.insert)
	}
	if len(edit.pages) != 0 {
		if err := bt.writePages(edit.pages, edit.pageCount); err != nil {
			return err
		}
		bt.root = edit.root
		bt.height = edit.height
		bt.pageCount = edit.pageCount
		bt.entryCount = edit.entryCount
	}
	return nil
}

func (bt *btreeFile) writePages(pages map[uint32][]byte, pageCount uint32) error {
	if bt.file == nil {
		if bt.overrides == nil {
			bt.overrides = make(map[uint32][]byte)
		}
		for id, p := range pages {
			bt.overrides[id] = p
		}
		return nil
	}
	// Make the sidecar ineligible for reopen before modifying any page.
	// A publisher writes a valid header after all updated pages have synced.
	if !bt.dirty {
		if err := invalidateBTreeFile(bt.file); err != nil {
			return err
		}
		bt.dirty = true
	}
	size := btreeHeaderSize + int(pageCount)*btreePageSize
	if size > len(bt.data) {
		if err := bt.file.Truncate(int64(size)); err != nil {
			return err
		}
		m, err := syscall.Mmap(int(bt.file.Fd()), 0, size, syscall.PROT_READ, syscall.MAP_SHARED)
		if err != nil {
			return err
		}
		_ = syscall.Munmap(bt.data)
		bt.data = m
		bt.resizeProbeHints()
	}
	for id, p := range pages {
		if _, err := bt.file.WriteAt(p, int64(btreeHeaderSize)+int64(id)*btreePageSize); err != nil {
			// The staged pages remain authoritative even after a short write.
			// Keep serving them in memory and repack on clean close.
			bt.file = nil
			bt.overrides = pages
			break
		}
	}
	return nil
}

func invalidateBTreeFile(file *os.File) error {
	var invalidHeader [btreeHeaderSize]byte
	if _, err := file.WriteAt(invalidHeader[:], 0); err != nil {
		return err
	}
	// B-tree sidecars are rebuildable derived data. An ordered barrier is
	// enough to make the invalidation visible before WAL truncation without
	// paying a full device cache drain (F_FULLFSYNC, ~20ms) on macOS.
	return syncOrdered(file)
}

// writeHeader follows a sync of the edited pages. A crash before the new
// header reaches disk leaves either the invalid magic or a CRC mismatch.
func (bt *btreeFile) writeHeader(version, slots uint64) error {
	header := btreeEncodeHeaderVersion(bt.version, bt.keyLen, bt.pageCount, bt.root, bt.entryCount, version, slots, bt.colsKey)
	if _, err := bt.file.WriteAt(header, 0); err != nil {
		return err
	}
	bt.dataVersion, bt.slotCount = version, slots
	bt.dirty = false
	return nil
}

func (bt *btreeFile) publish(version, slots uint64) error {
	if err := syncOrdered(bt.file); err != nil {
		return err
	}
	if err := bt.writeHeader(version, slots); err != nil {
		return err
	}
	return syncOrdered(bt.file)
}

func (bt *btreeFile) needsPacking() bool {
	recSize := bt.recSize
	if bt.compressed {
		// Compressed records are variable-width; estimate capacity from a
		// conservative packed record so sparse trees still repack.
		recSize = 24
		if recSize > bt.recSize {
			recSize = bt.recSize
		}
	}
	leafCap := uint64(leafCapFor(recSize))
	if leafCap == 0 {
		leafCap = 1
	}
	leaves := max(uint64(1), (bt.entryCount+leafCap-1)/leafCap)
	pages := leaves
	capacity := uint64(internalCapFor(recSize))
	if capacity < 2 {
		capacity = 2
	}
	for leaves > 1 {
		leaves = (leaves + capacity - 1) / capacity
		pages += leaves
	}
	return uint64(bt.pageCount) > 2*pages
}

// packedImage reclaims empty and underfilled pages using only live tree keys.
func (bt *btreeFile) packedImage(cols []*Column, version, slots uint64) ([]byte, error) {
	entries := make([]btreeEntry, 0, bt.entryCount)
	low, high := make([]byte, bt.keyLen), bytes.Repeat([]byte{0xff}, bt.keyLen)
	err := bt.rangeIter(low, high, func(tuple []byte, slot uint64) error {
		entries = append(entries, btreeEntry{tuple: append([]byte(nil), tuple...), slot: slot})
		return nil
	})
	if err != nil {
		return nil, err
	}
	_, data, err := buildBTree(cols, entries, version, slots)
	return data, err
}

// btreeRawWrite persists an uncompressed B-tree image suitable for mmap.
func btreeRawWrite(path string, data []byte) error {
	return atomicWriteRebuildableFile(path, data)
}

// atomicWriteRebuildableFile is atomicWriteFile with an ordered barrier
// instead of a full device cache drain. It is used only for rebuildable
// sidecars (.btree/.used/cold-storage indexes) where the WAL remains the
// durability authority.
func atomicWriteRebuildableFile(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := syncOrdered(f); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

// loadPersistedBTreeMmap maps an uncompressed B-tree sidecar read-only so
// range scans read pages directly without copying entries into the heap.
// Compressed MKZ1 sidecars return an error and are loaded via readColdSidecar.
func loadPersistedBTreeMmap(path string, cols []*Column) (*btreeFile, func(), error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	writable := err == nil
	if !writable {
		f, err = os.Open(path)
	}
	if err != nil {
		return nil, nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	if st.Size() < usedHeaderSize {
		f.Close()
		return nil, nil, fmt.Errorf("short B-tree file")
	}
	var magic [4]byte
	if _, err := f.ReadAt(magic[:], 0); err != nil {
		f.Close()
		return nil, nil, err
	}
	if string(magic[:]) == coldSidecarMagic {
		f.Close()
		return nil, nil, fmt.Errorf("compressed B-tree sidecar")
	}
	m, err := syscall.Mmap(int(f.Fd()), 0, int(st.Size()), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	bf, err := parseBTree(m, btreeColsKey(cols))
	if err == nil {
		if want := indexTupleKeyLen(cols); bf.keyLen != want {
			err = fmt.Errorf("B-tree key length %d != expected %d", bf.keyLen, want)
		}
	}
	if err != nil {
		_ = syscall.Munmap(m)
		f.Close()
		return nil, nil, err
	}
	bf.resizeProbeHints()
	if writable {
		bf.file = f
	}
	cleanup := func() {
		_ = syscall.Munmap(bf.data)
		_ = f.Close()
	}
	return bf, cleanup, nil
}

// allEntries walks leaves left-to-right decoding tuples into []any values.
func (bt *btreeFile) allEntries(cols []*Column) ([]secondaryIndexEntry, error) {
	var out []secondaryIndexEntry
	scratch := make([]byte, bt.recSize)
	var walk func(page uint32) error
	walk = func(page uint32) error {
		p := bt.page(page)
		if p[0] == 1 {
			count := bt.leafEntryCount(p)
			for i := 0; i < count; i++ {
				if _, ok := bt.recordAt(p, i, scratch); !ok {
					return fmt.Errorf("corrupt B-tree leaf")
				}
				tuple := append([]byte(nil), scratch[:bt.keyLen]...)
				slot := binary.BigEndian.Uint64(scratch[bt.keyLen:bt.recSize])
				out = append(out, secondaryIndexEntry{vals: decodeIndexTuple(cols, tuple), slot: slot})
			}
			return nil
		}
		count := int(binary.LittleEndian.Uint16(p[2:4]))
		for i := 0; i < count; i++ {
			child, ok := bt.recordAt(p, i, scratch)
			if !ok {
				return fmt.Errorf("corrupt B-tree internal page")
			}
			if err := walk(child); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(bt.root); err != nil {
		return nil, err
	}
	return out, nil
}

func (bt *btreeFile) save(path string) error {
	return writeColdSidecar(path, bt.data)
}

func loadPersistedBTree(path string, cols []*Column) (*btreeFile, error) {
	data, err := readColdSidecar(path)
	if err != nil {
		return nil, err
	}
	bf, err := parseBTree(data, btreeColsKey(cols))
	if err != nil {
		return nil, err
	}
	if want := indexTupleKeyLen(cols); bf.keyLen != want {
		return nil, fmt.Errorf("B-tree key length %d != expected %d", bf.keyLen, want)
	}
	return bf, nil
}

func atomicWriteFile(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}
