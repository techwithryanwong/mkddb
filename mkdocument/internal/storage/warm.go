package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/klauspost/compress/zstd"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type ColumnEncoding uint8

const (
	EncPlain ColumnEncoding = iota
	EncDictionary
	EncRLE
	EncDelta
	EncZstd
)

const warmMagic = "MKDWARM1"
const warmHeaderSize = 48
const warmBloomBytes = 256
const maxWarmMetadata = 4 << 20
const defaultWarmBlockBytes = 4 << 20

type WarmBlockMeta struct {
	BlockID                         uint64
	DocCount, CompressedLen, RawLen uint32
	MinDocID, MaxDocID              uint64
}

type WarmOptions struct {
	VFS        VFS
	Cache      *PageCache
	BlockBytes int
	Encryption *EncryptionOptions
}

type warmLocation struct {
	block *warmBlock
	entry int
}
type warmEntry struct {
	id     uint64
	offset int
}
type warmZone struct{ min, max core.Value }
type warmBlock struct {
	meta       WarmBlockMeta
	entries    []warmEntry
	zones      map[string]warmZone
	bloom      [warmBloomBytes]byte
	dataOffset int64
	dataCRC    uint32
}

// WarmTier stores immutable ZSTD blocks with on-disk point indexes and zone
// maps. WriteBlock calls are serialized and may run alongside reads.
type WarmTier struct {
	mu        sync.RWMutex
	dir       string
	options   WarmOptions
	namespace uint64
	blocks    []*warmBlock
	docs      map[uint64]warmLocation
	closed    bool
	encoder   *zstd.Encoder
	decoder   *zstd.Decoder
}

var warmCacheNamespace atomic.Uint64

func OpenWarmTier(path string, options ...WarmOptions) (*WarmTier, error) {
	if path == "" || len(options) > 1 {
		return nil, core.Newf(core.KindValidation, "invalid warm tier options")
	}
	opts := WarmOptions{}
	if len(options) == 1 {
		opts = options[0]
	}
	if opts.VFS == nil {
		opts.VFS = DefaultVFS
	}
	if opts.BlockBytes == 0 {
		opts.BlockBytes = defaultWarmBlockBytes
	}
	if opts.BlockBytes <= 0 || opts.BlockBytes > defaultWarmBlockBytes {
		return nil, core.Newf(core.KindValidation, "invalid warm block target")
	}
	if err := opts.VFS.MkdirAll(path, 0700); err != nil {
		return nil, MapStorageError(err)
	}
	if err := opts.VFS.SyncDir(filepath.Dir(path)); err != nil {
		return nil, MapStorageError(err)
	}
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(defaultWarmBlockBytes))
	if err != nil {
		return nil, err
	}
	decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(core.MaxDocumentBytes), zstd.WithDecodeAllCapLimit(true))
	if err != nil {
		_ = encoder.Close()
		return nil, err
	}
	w := &WarmTier{dir: path, options: opts, namespace: warmCacheNamespace.Add(1), docs: make(map[uint64]warmLocation), encoder: encoder, decoder: decoder}
	files, err := opts.VFS.ReadDir(path)
	if err != nil {
		_ = w.Close()
		return nil, MapStorageError(err)
	}
	var ids []uint64
	for _, file := range files {
		suffix, ok := strings.CutPrefix(file.Name(), "warm-")
		if !ok || file.IsDir() {
			continue
		}
		num, ok := strings.CutSuffix(suffix, ".blk")
		if !ok {
			continue
		}
		id, err := strconv.ParseUint(num, 10, 64)
		if err == nil && id > 0 && filepath.Base(w.blockPath(id)) == file.Name() {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		block, e := w.readBlockIndex(id)
		if e != nil {
			_ = w.Close()
			return nil, e
		}
		w.addBlock(block)
	}
	return w, nil
}

func (w *WarmTier) blockPath(id uint64) string {
	return filepath.Join(w.dir, fmt.Sprintf("warm-%020d.blk", id))
}
func (w *WarmTier) addBlock(b *warmBlock) {
	w.blocks = append(w.blocks, b)
	for i, e := range b.entries {
		w.docs[e.id] = warmLocation{b, i}
	}
}

func warmRead(file File, b []byte, off int64) error {
	n, err := file.ReadAt(b, off)
	if errors.Is(err, io.EOF) || (err == nil && n != len(b)) {
		return core.Newf(core.KindCorrupt, "truncated warm block")
	}
	if err != nil {
		return core.Wrap(core.KindIO, err, "read warm block")
	}
	return nil
}
func warmWrite(file File, b []byte, off int64) error {
	n, err := file.WriteAt(b, off)
	if err == nil && n != len(b) {
		err = io.ErrShortWrite
	}
	return MapStorageError(err)
}

func (w *WarmTier) readBlockIndex(id uint64) (*warmBlock, error) {
	file, err := w.options.VFS.Open(w.blockPath(id), os.O_RDONLY, 0)
	if err != nil {
		return nil, MapStorageError(err)
	}
	defer file.Close()
	var header [warmHeaderSize]byte
	if err = warmRead(file, header[:], 0); err != nil {
		return nil, err
	}
	le := binary.LittleEndian
	if string(header[:8]) != warmMagic || le.Uint64(header[8:]) != id || header[20] != byte(EncZstd) || header[21] != 1 || le.Uint32(header[44:]) != Checksum(header[:44]) {
		return nil, core.Newf(core.KindCorrupt, "invalid warm block header")
	}
	count := le.Uint32(header[16:])
	rawLen, compressedLen, indexLen := le.Uint32(header[24:]), le.Uint32(header[28:]), le.Uint32(header[32:])
	if rawLen > core.MaxDocumentBytes || count == 0 || count > rawLen/5 || compressedLen == 0 || compressedLen > core.MaxDocumentBytes+(1<<20)+256 || indexLen < warmBloomBytes+5 || indexLen > maxWarmMetadata+256 || count > indexLen/2 {
		return nil, core.Newf(core.KindCorrupt, "invalid warm block sizes")
	}
	payloadOffset := int64(warmHeaderSize) + int64(indexLen)
	fi, err := file.Stat()
	if err != nil {
		return nil, MapStorageError(err)
	}
	if fi.Size() != payloadOffset+int64(compressedLen) {
		return nil, core.Newf(core.KindCorrupt, "invalid warm block file size")
	}
	indexRaw := make([]byte, indexLen)
	if err = warmRead(file, indexRaw, warmHeaderSize); err != nil {
		return nil, err
	}
	index, err := decryptBytes(w.options.Encryption, indexRaw)
	if err != nil {
		return nil, err
	}
	if len(index) > maxWarmMetadata {
		return nil, core.Newf(core.KindCorrupt, "warm block metadata too large")
	}
	if le.Uint32(header[36:]) != Checksum(index) {
		return nil, core.Newf(core.KindCorrupt, "warm block index checksum mismatch")
	}
	block := &warmBlock{meta: WarmBlockMeta{BlockID: id, DocCount: count, CompressedLen: compressedLen, RawLen: rawLen}, dataOffset: payloadOffset, dataCRC: le.Uint32(header[40:])}
	copy(block.bloom[:], index[:warmBloomBytes])
	index = index[warmBloomBytes:]
	var docID, offset uint64
	for i := range count {
		delta, n := binary.Uvarint(index)
		if n <= 0 {
			return nil, core.Newf(core.KindCorrupt, "invalid warm doc ID")
		}
		index = index[n:]
		advance, n := binary.Uvarint(index)
		if n <= 0 {
			return nil, core.Newf(core.KindCorrupt, "invalid warm offset")
		}
		index = index[n:]
		if delta > math.MaxUint64-docID || advance > uint64(rawLen)-offset || (i == 0 && advance != 0) || (i > 0 && (delta == 0 || advance < 5)) {
			return nil, core.Newf(core.KindCorrupt, "nonmonotonic warm index")
		}
		docID += delta
		offset += advance
		if offset > uint64(rawLen)-5 {
			return nil, core.Newf(core.KindCorrupt, "warm offset past payload")
		}
		block.entries = append(block.entries, warmEntry{docID, int(offset)})
	}
	block.meta.MinDocID, block.meta.MaxDocID = block.entries[0].id, docID
	zones, err := codec.DecodeBSON(index)
	if err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "invalid warm zone maps")
	}
	block.zones = make(map[string]warmZone, len(zones))
	for _, f := range zones {
		if f.Value.Kind != core.KindArray || len(f.Value.Array) != 2 || core.CompareBSON(f.Value.Array[0], f.Value.Array[1]) > 0 {
			return nil, core.Newf(core.KindCorrupt, "invalid warm zone bounds")
		}
		block.zones[f.Key] = warmZone{f.Value.Array[0], f.Value.Array[1]}
	}
	return block, nil
}

func (w *WarmTier) WriteBlock(docs []SlotDoc) (WarmBlockMeta, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return WarmBlockMeta{}, os.ErrClosed
	}
	if len(docs) == 0 || len(docs) > w.options.BlockBytes/5+1 {
		return WarmBlockMeta{}, core.Newf(core.KindValidation, "invalid warm block document count")
	}
	docs = append([]SlotDoc(nil), docs...)
	sort.Slice(docs, func(i, j int) bool { return docs[i].Slot < docs[j].Slot })
	var raw []byte
	var zoneDoc core.Document
	block := &warmBlock{zones: make(map[string]warmZone)}
	unsafeZones := make(map[string]bool)
	zonesClosed := false
	var docID, off uint64
	var offsets []byte
	limit := w.options.BlockBytes
	if len(docs) == 1 {
		limit = core.MaxDocumentBytes
	}
	for i, doc := range docs {
		if len(doc.Bytes) > limit-len(raw) || (i > 0 && uint64(doc.Slot) == docID) {
			return WarmBlockMeta{}, core.Newf(core.KindValidation, "oversized block or duplicate warm doc ID")
		}
		decoded, err := codec.DecodeBSON(doc.Bytes)
		if err != nil {
			return WarmBlockMeta{}, err
		}
		current := uint64(len(raw))
		offsets = binary.AppendUvarint(offsets, uint64(doc.Slot)-docID)
		offsets = binary.AppendUvarint(offsets, current-off)
		docID, off = uint64(doc.Slot), current
		block.entries = append(block.entries, warmEntry{docID, int(off)})
		raw = append(raw, doc.Bytes...)
		for _, f := range decoded {
			value := f.Value
			if unsafeZones[f.Key] {
				continue
			}
			if value.Kind == core.KindDocument || value.Kind == core.KindArray || len(value.Str)+len(value.Bytes)+len(value.Regex)+len(value.RegexOptions) > 512 {
				// A field with unsupported shapes has no bounds. Never re-add it.
				if _, ok := block.zones[f.Key]; ok || len(unsafeZones) < 4096 {
					unsafeZones[f.Key] = true
					delete(block.zones, f.Key)
				} else {
					zonesClosed = true
				}
				continue
			}
			z, exists := block.zones[f.Key]
			if !exists && (zonesClosed || len(block.zones) >= 256 || len(unsafeZones) >= 4096) {
				zonesClosed = true
				continue
			}
			if !exists || core.CompareBSON(value, z.min) < 0 {
				z.min = value
			}
			if !exists || core.CompareBSON(value, z.max) > 0 {
				z.max = value
			}
			block.zones[f.Key] = z
			warmBloomAdd(&block.bloom, warmFieldHash(f.Key, value))
		}
	}
	for name, z := range block.zones {
		zoneDoc = append(zoneDoc, core.Field{Key: name, Value: core.Value{Kind: core.KindArray, Array: []core.Value{z.min, z.max}}})
	}
	sort.Slice(zoneDoc, func(i, j int) bool { return zoneDoc[i].Key < zoneDoc[j].Key })
	zoneBytes, err := codec.EncodeBSON(zoneDoc)
	if err != nil {
		return WarmBlockMeta{}, err
	}
	index := append(block.bloom[:], offsets...)
	index = append(index, zoneBytes...)
	if len(index) > maxWarmMetadata {
		return WarmBlockMeta{}, core.Newf(core.KindValidation, "warm block metadata too large")
	}
	indexPayload, err := encryptBytes(w.options.Encryption, index)
	if err != nil {
		return WarmBlockMeta{}, err
	}
	compressed := w.encoder.EncodeAll(raw, nil)
	payload, err := encryptBytes(w.options.Encryption, compressed)
	if err != nil {
		return WarmBlockMeta{}, err
	}
	id := uint64(1)
	if len(w.blocks) > 0 {
		last := w.blocks[len(w.blocks)-1].meta.BlockID
		if last == math.MaxUint64 {
			return WarmBlockMeta{}, core.Newf(core.KindStorageFull, "warm block IDs exhausted")
		}
		id = last + 1
	}
	block.meta = WarmBlockMeta{id, uint32(len(docs)), uint32(len(payload)), uint32(len(raw)), uint64(docs[0].Slot), docID}
	block.dataOffset = int64(warmHeaderSize + len(indexPayload))
	block.dataCRC = Checksum(compressed)
	var header [warmHeaderSize]byte
	copy(header[:], warmMagic)
	le := binary.LittleEndian
	le.PutUint64(header[8:], id)
	le.PutUint32(header[16:], block.meta.DocCount)
	header[20], header[21] = byte(EncZstd), 1
	le.PutUint32(header[24:], block.meta.RawLen)
	le.PutUint32(header[28:], block.meta.CompressedLen)
	le.PutUint32(header[32:], uint32(len(indexPayload)))
	le.PutUint32(header[36:], Checksum(index))
	le.PutUint32(header[40:], block.dataCRC)
	le.PutUint32(header[44:], Checksum(header[:44]))
	path := w.blockPath(id)
	temp := path + ".tmp"
	file, err := w.options.VFS.Open(temp, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0600)
	if err != nil {
		return WarmBlockMeta{}, MapStorageError(err)
	}
	defer w.options.VFS.Remove(temp)
	err = warmWrite(file, header[:], 0)
	if err == nil {
		err = warmWrite(file, indexPayload, warmHeaderSize)
	}
	if err == nil {
		err = warmWrite(file, payload, block.dataOffset)
	}
	if err == nil {
		err = MapStorageError(file.Sync())
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return WarmBlockMeta{}, err
	}
	if err = w.options.VFS.Rename(temp, path); err != nil {
		return WarmBlockMeta{}, MapStorageError(err)
	}
	w.addBlock(block)
	return block.meta, MapStorageError(w.options.VFS.SyncDir(w.dir))
}

func warmFieldHash(key string, v core.Value) uint64 {
	return core.HashValue(core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: key, Value: v}}})
}

func warmBloomAdd(b *[warmBloomBytes]byte, h uint64) {
	for range 3 {
		bit := h % (warmBloomBytes * 8)
		b[bit/8] |= 1 << (bit % 8)
		h = h>>17 | h<<47
	}
}
func warmBloomMaybe(b *[warmBloomBytes]byte, h uint64) bool {
	for range 3 {
		bit := h % (warmBloomBytes * 8)
		if b[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
		h = h>>17 | h<<47
	}
	return true
}

func (w *WarmTier) rawBlock(block *warmBlock) ([]byte, error) {
	load := func() ([]byte, error) {
		file, err := w.options.VFS.Open(w.blockPath(block.meta.BlockID), os.O_RDONLY, 0)
		if err != nil {
			return nil, MapStorageError(err)
		}
		defer file.Close()
		b := make([]byte, block.meta.CompressedLen)
		if err = warmRead(file, b, block.dataOffset); err != nil {
			return nil, err
		}
		plain, err := decryptBytes(w.options.Encryption, b)
		if err != nil {
			return nil, err
		}
		if len(plain) > core.MaxDocumentBytes+(1<<20) {
			return nil, core.Newf(core.KindCorrupt, "warm block payload too large")
		}
		if Checksum(plain) != block.dataCRC {
			return nil, core.Newf(core.KindCorrupt, "warm block payload checksum mismatch")
		}
		raw, err := w.decoder.DecodeAll(plain, make([]byte, 0, block.meta.RawLen))
		if err != nil || len(raw) != int(block.meta.RawLen) {
			return nil, core.Wrap(core.KindCorrupt, err, "invalid warm block ZSTD payload")
		}
		return raw, nil
	}
	if cache := w.options.Cache; cache != nil {
		return cache.GetOrLoad(PageKey{Collection: math.MaxUint64, FileID: w.namespace, PageNo: block.meta.BlockID}, load)
	}
	return load()
}

func (b *warmBlock) doc(raw []byte, i int) ([]byte, error) {
	start, end := b.entries[i].offset, len(raw)
	if i+1 < len(b.entries) {
		end = b.entries[i+1].offset
	}
	data := raw[start:end:end]
	if len(data) < 5 || int(binary.LittleEndian.Uint32(data)) != len(data) || data[len(data)-1] != 0 {
		return nil, core.Newf(core.KindCorrupt, "invalid document at warm offset")
	}
	return data, nil
}

func (w *WarmTier) ReadDoc(docID uint64) ([]byte, bool, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return nil, false, os.ErrClosed
	}
	location, ok := w.docs[docID]
	if !ok {
		return nil, false, nil
	}
	raw, err := w.rawBlock(location.block)
	if err != nil {
		return nil, false, err
	}
	b, err := location.block.doc(raw, location.entry)
	return bytes.Clone(b), err == nil, err
}

// WarmPrune is an inclusive top-level BSON range or equality condition used
// for block exclusion. The caller evaluates its full predicate on survivors.
type WarmPrune struct {
	Field           string
	Min, Max, Equal *core.Value
}

func (p WarmPrune) skip(b *warmBlock) bool {
	z, ok := b.zones[p.Field]
	if !ok {
		return false
	}
	if p.Equal != nil {
		if p.Equal.Kind == core.KindNull {
			return false
		}
		return core.CompareBSON(*p.Equal, z.min) < 0 || core.CompareBSON(*p.Equal, z.max) > 0 || !warmBloomMaybe(&b.bloom, warmFieldHash(p.Field, *p.Equal))
	}
	return (p.Min != nil && core.CompareBSON(*p.Min, z.max) > 0) || (p.Max != nil && core.CompareBSON(*p.Max, z.min) < 0)
}

type WarmScanStats struct{ BlocksRead, BlocksPruned int }
type WarmBatch struct {
	DocIDs    []uint64
	Documents []core.Document
}

// WarmCursor decodes a snapshot of surviving blocks in bounded batches.
type WarmCursor struct {
	tier      *WarmTier
	prune     WarmPrune
	batchSize int
	blocks    []*warmBlock
	live      map[uint64]*warmBlock
	block     *warmBlock
	raw       []byte
	entry     int
	stats     WarmScanStats
}

func (w *WarmTier) Cursor(prune WarmPrune, batchSize int) (*WarmCursor, error) {
	if batchSize <= 0 || batchSize > core.MaxWriteBatchSize {
		return nil, core.Newf(core.KindValidation, "invalid warm cursor batch size")
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return nil, os.ErrClosed
	}
	live := make(map[uint64]*warmBlock, len(w.docs))
	for id, location := range w.docs {
		live[id] = location.block
	}
	return &WarmCursor{tier: w, prune: prune, batchSize: batchSize, blocks: append([]*warmBlock(nil), w.blocks...), live: live}, nil
}

func (c *WarmCursor) Stats() WarmScanStats { return c.stats }

// Next returns io.EOF when all surviving documents have been visited.
func (c *WarmCursor) Next() (WarmBatch, error) {
	batch := WarmBatch{}
	for len(batch.DocIDs) < c.batchSize {
		if c.block == nil || c.entry == len(c.block.entries) {
			if len(batch.DocIDs) > 0 {
				return batch, nil
			}
			if len(c.blocks) == 0 {
				c.Close()
				return WarmBatch{}, io.EOF
			}
			block := c.blocks[0]
			c.blocks = c.blocks[1:]
			if c.prune.skip(block) {
				c.stats.BlocksPruned++
				continue
			}
			c.tier.mu.RLock()
			if c.tier.closed {
				c.tier.mu.RUnlock()
				c.Close()
				return WarmBatch{}, os.ErrClosed
			}
			raw, err := c.tier.rawBlock(block)
			c.tier.mu.RUnlock()
			if err != nil {
				c.Close()
				return WarmBatch{}, err
			}
			c.block, c.raw, c.entry = block, raw, 0
			c.stats.BlocksRead++
		}
		i := c.entry
		c.entry++
		id := c.block.entries[i].id
		if c.live[id] != c.block {
			continue
		}
		data, err := c.block.doc(c.raw, i)
		if err != nil {
			c.Close()
			return WarmBatch{}, err
		}
		doc, err := codec.DecodeBSON(data)
		if err != nil {
			c.Close()
			return WarmBatch{}, core.Wrap(core.KindCorrupt, err, "invalid warm document")
		}
		batch.DocIDs = append(batch.DocIDs, id)
		batch.Documents = append(batch.Documents, doc)
	}
	return batch, nil
}

func (c *WarmCursor) Close() {
	c.blocks = nil
	c.live = nil
	c.block = nil
	c.raw = nil
}

// Scan applies a visitor to each batch produced by the warm cursor.
func (w *WarmTier) Scan(prune WarmPrune, batchSize int, visit func(WarmBatch) error) (WarmScanStats, error) {
	if visit == nil {
		return WarmScanStats{}, core.Newf(core.KindValidation, "invalid warm batch visitor")
	}
	cursor, err := w.Cursor(prune, batchSize)
	if err != nil {
		return WarmScanStats{}, err
	}
	defer cursor.Close()
	for {
		batch, err := cursor.Next()
		if err == io.EOF {
			return cursor.Stats(), nil
		}
		if err != nil {
			return cursor.Stats(), err
		}
		if err = visit(batch); err != nil {
			return cursor.Stats(), err
		}
	}
}

func (w *WarmTier) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	w.decoder.Close()
	return w.encoder.Close()
}
