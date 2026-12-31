package index

import (
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

// Index crash consistency and startup verification (task M3-10, audit G3).
//
// Commit protocol (pinned here):
//   - Index delta records (wal.RecIndexOp / IndexOpPayload) are written in the
//     same node-level WAL batch as the data mutation they describe.
//   - Recovery replays committed RecIndexOp records in commit (LSN) order,
//     idempotently keyed by (indexID, key, docID, version).
//   - Each index file carries a checksummed header with format version, epoch,
//     collection/index name, entry count and a body CRC32C. VerifyOrRebuild
//     checks the header/CRC; on corruption or a missing file it rebuilds the
//     index deterministically and atomically.
//   - The collection manifest inventory (Kind == "index" ManifestFile) records
//     the index file generation/epoch; a mismatch triggers rebuild.

// IndexFileFormatVersion is the current on-disk index file format version.
const IndexFileFormatVersion uint32 = 1

const indexFileMagic = "MKIDX001"

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// IndexHeader is the checksummed header of an index file.
type IndexHeader struct {
	FormatVersion uint32
	Collection    string
	IndexName     string
	Epoch         uint64
	EntryCount    uint64
	BodyCRC       uint32 // CRC32C over the encoded entry body
}

// IndexParsedFile is an index file decoded from disk.
type IndexFile struct {
	Header  IndexHeader
	Entries []IndexEntry
	FileCRC uint32 // CRC32C over the whole file except the trailing CRC
}

// IndexFilePath returns the canonical on-disk path of an index file inside a
// collection directory.
func IndexFilePath(collectionDir, indexName string) string {
	return filepath.Join(collectionDir, "index", sanitizeIndexFileName(indexName)+".idx")
}

func sanitizeIndexFileName(name string) string {
	if name == "" {
		return "_index"
	}
	out := make([]byte, 0, len(name))
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_', c == '-', c == '.':
			out = append(out, c)
		default:
			out = append(out, '_')
		}
	}
	return string(out)
}

func appendU32(b []byte, v uint32) []byte {
	var t [4]byte
	binary.LittleEndian.PutUint32(t[:], v)
	return append(b, t[:]...)
}

func appendU64(b []byte, v uint64) []byte {
	var t [8]byte
	binary.LittleEndian.PutUint64(t[:], v)
	return append(b, t[:]...)
}

func appendStr32(b []byte, s string) []byte {
	b = appendU32(b, uint32(len(s)))
	return append(b, s...)
}

// EncodeIndexFile encodes an index file image (atomic-ready bytes) with a
// checksummed header and trailing file CRC. Entries are normalized/sorted.
func EncodeIndexFile(collection, indexName string, epoch uint64, entries []IndexEntry) ([]byte, error) {
	norm := NormalizeIndexEntries(entries)
	body := make([]byte, 0, len(norm)*24)
	for _, e := range norm {
		if len(e.Key.Bytes) > 1<<20 {
			return nil, core.Newf(core.KindValidation, "index key too large")
		}
		body = appendU32(body, uint32(len(e.Key.Bytes)))
		body = append(body, e.Key.Bytes...)
		body = appendU64(body, e.DocID)
		body = appendU64(body, e.Version)
	}
	bodyCRC := crc32.Checksum(body, castagnoliTable)
	buf := make([]byte, 0, len(body)+128)
	buf = append(buf, indexFileMagic...)
	buf = appendU32(buf, IndexFileFormatVersion)
	buf = appendU64(buf, epoch)
	buf = appendU64(buf, uint64(len(norm)))
	buf = appendU32(buf, bodyCRC)
	buf = appendStr32(buf, collection)
	buf = appendStr32(buf, indexName)
	buf = append(buf, body...)
	fileCRC := crc32.Checksum(buf, castagnoliTable)
	buf = appendU32(buf, fileCRC)
	return buf, nil
}

// ParseIndexFile validates the magic, format version, CRCs, entry count and
// structure of an index file image.
func ParseIndexFile(data []byte) (*IndexFile, error) {
	if len(data) < len(indexFileMagic)+4+8+8+4+4+4+4 {
		return nil, core.Newf(core.KindCorrupt, "index file too short")
	}
	wantCRC := binary.LittleEndian.Uint32(data[len(data)-4:])
	body := data[:len(data)-4]
	if got := crc32.Checksum(body, castagnoliTable); got != wantCRC {
		return nil, core.Newf(core.KindCorrupt, "index file checksum mismatch")
	}
	if string(body[:8]) != indexFileMagic {
		return nil, core.Newf(core.KindCorrupt, "index file magic mismatch")
	}
	off := 8
	need := func(n int) bool { return off+n <= len(body) }
	if !need(32) {
		return nil, core.Newf(core.KindCorrupt, "truncated index header")
	}
	format := binary.LittleEndian.Uint32(body[off:])
	off += 4
	if format != IndexFileFormatVersion {
		return nil, core.Newf(core.KindCorrupt, "unsupported index file format version %d", format)
	}
	epoch := binary.LittleEndian.Uint64(body[off:])
	off += 8
	entryCount := binary.LittleEndian.Uint64(body[off:])
	off += 8
	bodyCRC := binary.LittleEndian.Uint32(body[off:])
	off += 4
	if entryCount > 1<<30 {
		return nil, core.Newf(core.KindCorrupt, "index entry count out of range")
	}
	readStr := func() (string, error) {
		if !need(4) {
			return "", core.Newf(core.KindCorrupt, "truncated index header string")
		}
		n := int(binary.LittleEndian.Uint32(body[off:]))
		off += 4
		if n < 0 || n > 1<<20 || !need(n) {
			return "", core.Newf(core.KindCorrupt, "invalid index header string length")
		}
		s := string(body[off : off+n])
		off += n
		return s, nil
	}
	collection, err := readStr()
	if err != nil {
		return nil, err
	}
	indexName, err := readStr()
	if err != nil {
		return nil, err
	}
	entriesBody := body[off:]
	if got := crc32.Checksum(entriesBody, castagnoliTable); got != bodyCRC {
		return nil, core.Newf(core.KindCorrupt, "index body checksum mismatch")
	}
	entries := make([]IndexEntry, 0, entryCount)
	pos := 0
	for i := uint64(0); i < entryCount; i++ {
		if pos+4 > len(entriesBody) {
			return nil, core.Newf(core.KindCorrupt, "truncated index entry")
		}
		klen := int(binary.LittleEndian.Uint32(entriesBody[pos:]))
		pos += 4
		if klen < 0 || klen > 1<<20 || pos+klen+16 > len(entriesBody) {
			return nil, core.Newf(core.KindCorrupt, "invalid index entry key length")
		}
		key := append([]byte(nil), entriesBody[pos:pos+klen]...)
		pos += klen
		docID := binary.LittleEndian.Uint64(entriesBody[pos:])
		pos += 8
		version := binary.LittleEndian.Uint64(entriesBody[pos:])
		pos += 8
		entries = append(entries, IndexEntry{Key: IndexKey{Bytes: key}, DocID: docID, Version: version})
	}
	if pos != len(entriesBody) {
		return nil, core.Newf(core.KindCorrupt, "index file has trailing bytes")
	}
	return &IndexFile{
		Header: IndexHeader{
			FormatVersion: format,
			Collection:    collection,
			IndexName:     indexName,
			Epoch:         epoch,
			EntryCount:    entryCount,
			BodyCRC:       bodyCRC,
		},
		Entries: entries,
		FileCRC: wantCRC,
	}, nil
}

// WriteIndexFileAtomic writes an index file atomically (temp file, fsync,
// rename) and returns the parsed image metadata.
func WriteIndexFileAtomic(path, collection, indexName string, epoch uint64, entries []IndexEntry) (*IndexFile, error) {
	data, err := EncodeIndexFile(collection, indexName, epoch, entries)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, core.Wrap(core.KindIO, err, "mkdir index dir")
	}
	if err := writeFileAtomic(path, data, 0o600); err != nil {
		return nil, core.Wrap(core.KindIO, err, "write index file")
	}
	return ParseIndexFile(data)
}

// ReadIndexFile reads and verifies an index file from disk.
func ReadIndexFile(path string) (*IndexFile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, core.Newf(core.KindNotFound, "index file %q not found", path)
		}
		return nil, core.Wrap(core.KindIO, err, "read index file")
	}
	return ParseIndexFile(data)
}

// IndexVerifyResult reports the outcome of opening an index file.
type IndexVerifyResult struct {
	Replayed bool
	Rebuilt  bool
	Entries  uint64
}

func verifyIndexHeader(f *IndexFile, spec IndexSpec) error {
	if f.Header.FormatVersion != IndexFileFormatVersion {
		return core.Newf(core.KindCorrupt, "unsupported index format %d", f.Header.FormatVersion)
	}
	if spec.Name != "" && f.Header.IndexName != spec.Name {
		return core.Newf(core.KindCorrupt, "index file name %q does not match spec %q", f.Header.IndexName, spec.Name)
	}
	if uint64(len(f.Entries)) != f.Header.EntryCount {
		return core.Newf(core.KindCorrupt, "index entry count mismatch")
	}
	return nil
}

// VerifyOrRebuild verifies the index at path; when the file is missing, corrupt
// or header-invalid it calls rebuild (if non-nil) and re-verifies the rebuilt
// file.
func VerifyOrRebuild(spec IndexSpec, path string, rebuild func() error) (IndexVerifyResult, error) {
	f, err := ReadIndexFile(path)
	if err == nil {
		if verr := verifyIndexHeader(f, spec); verr == nil {
			return IndexVerifyResult{Entries: f.Header.EntryCount}, nil
		} else {
			err = verr
		}
	}
	if !core.IsKind(err, core.KindNotFound) && !core.IsKind(err, core.KindCorrupt) {
		return IndexVerifyResult{}, err
	}
	if rebuild == nil {
		return IndexVerifyResult{}, err
	}
	if rbErr := rebuild(); rbErr != nil {
		return IndexVerifyResult{}, rbErr
	}
	f, err = ReadIndexFile(path)
	if err != nil {
		return IndexVerifyResult{}, err
	}
	if verr := verifyIndexHeader(f, spec); verr != nil {
		return IndexVerifyResult{}, verr
	}
	return IndexVerifyResult{Rebuilt: true, Entries: f.Header.EntryCount}, nil
}

// Index delta operation codes stored in wal.IndexOpPayload.Op.
const (
	IndexDeltaInsert uint8 = 1
	IndexDeltaDelete uint8 = 2
)

// IndexDelta is one indexed WAL record with its LSN.
type IndexDelta struct {
	LSN     core.LSN
	Payload wal.IndexOpPayload
}

// WALIndexOpReader yields committed RecIndexOp entries for a collection in
// commit order with LSN > after.
type WALIndexOpReader interface {
	IndexOpsAfter(collection string, after core.LSN) ([]IndexDelta, error)
}

// NewIndexOpInsert builds a RecIndexOp insert delta payload.
func NewIndexOpInsert(indexID uint32, docID core.DocID, version uint64, key IndexKey) wal.IndexOpPayload {
	return wal.IndexOpPayload{IndexID: indexID, Op: IndexDeltaInsert, DocID: docID, Version: version, Key: append([]byte(nil), key.Bytes...)}
}

// NewIndexOpDelete builds a RecIndexOp delete delta payload.
func NewIndexOpDelete(indexID uint32, docID core.DocID, version uint64, key IndexKey) wal.IndexOpPayload {
	return wal.IndexOpPayload{IndexID: indexID, Op: IndexDeltaDelete, DocID: docID, Version: version, Key: append([]byte(nil), key.Bytes...)}
}

func entryKeyString(docID core.DocID, key []byte) string {
	buf := make([]byte, 8+len(key))
	binary.LittleEndian.PutUint64(buf[:8], uint64(docID))
	copy(buf[8:], key)
	return string(buf)
}

// ApplyIndexDeltas applies committed index delta records in LSN order
// idempotently. indexID 0 matches every index id.
func ApplyIndexDeltas(entries []IndexEntry, deltas []IndexDelta, indexID uint32) []IndexEntry {
	state := make(map[string]IndexEntry, len(entries))
	for _, e := range entries {
		state[entryKeyString(core.DocID(e.DocID), e.Key.Bytes)] = e
	}
	tombstones := make(map[string]uint64) // max delete version per key+doc
	sorted := append([]IndexDelta(nil), deltas...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].LSN < sorted[j].LSN })
	for _, d := range sorted {
		p := d.Payload
		if indexID != 0 && p.IndexID != indexID {
			continue
		}
		k := entryKeyString(p.DocID, p.Key)
		switch p.Op {
		case IndexDeltaInsert:
			if tv := tombstones[k]; tv >= p.Version {
				continue
			}
			if cur, ok := state[k]; !ok || cur.Version <= p.Version {
				state[k] = IndexEntry{Key: IndexKey{Bytes: append([]byte(nil), p.Key...)}, DocID: uint64(p.DocID), Version: p.Version}
			}
		case IndexDeltaDelete:
			if tv := tombstones[k]; tv < p.Version {
				tombstones[k] = p.Version
			}
			if cur, ok := state[k]; ok && cur.Version <= p.Version {
				delete(state, k)
			}
		}
	}
	out := make([]IndexEntry, 0, len(state))
	for _, e := range state {
		out = append(out, e)
	}
	sortIndexEntries(out)
	return out
}

// ReplayIndexWAL replays WAL index deltas with LSN > afterLSN into the index
// file at path, preserving its header epoch and rewriting the file atomically.
// Replay is idempotent: replaying the same records yields the same entries.
func ReplayIndexWAL(path string, indexID uint32, reader WALIndexOpReader, collection string, afterLSN core.LSN, spec IndexSpec) (IndexVerifyResult, error) {
	f, err := ReadIndexFile(path)
	if err != nil {
		return IndexVerifyResult{}, err
	}
	if err := verifyIndexHeader(f, spec); err != nil {
		return IndexVerifyResult{}, err
	}
	if reader == nil {
		return IndexVerifyResult{Entries: f.Header.EntryCount}, nil
	}
	deltas, err := reader.IndexOpsAfter(collection, afterLSN)
	if err != nil {
		return IndexVerifyResult{}, err
	}
	applicable := make([]IndexDelta, 0, len(deltas))
	for _, d := range deltas {
		if d.Payload.IndexID != indexID && indexID != 0 {
			continue
		}
		applicable = append(applicable, d)
	}
	if len(applicable) == 0 {
		return IndexVerifyResult{Entries: f.Header.EntryCount}, nil
	}
	entries := ApplyIndexDeltas(f.Entries, applicable, indexID)
	if _, err := WriteIndexFileAtomic(path, f.Header.Collection, f.Header.IndexName, f.Header.Epoch, entries); err != nil {
		return IndexVerifyResult{}, err
	}
	return IndexVerifyResult{Replayed: true, Entries: uint64(len(entries))}, nil
}

// --- rebuild support (deterministic + resumable) ---

// RebuildScanSource scans live collection documents for index rebuild.
type RebuildScanSource interface {
	ScanAfter(afterDocID uint64, limit int, fn func(DocRef, core.Document) error) (next uint64, done bool, err error)
}

// RebuildOptions configures RebuildIndexFile.
type RebuildOptions struct {
	Collection string
	Epoch      uint64
	ChunkSize  int
	StatePath  string // optional progress state file for resume
	Resume     bool
}

type rebuildState struct {
	Collection string          `json:"collection"`
	IndexName  string          `json:"index_name"`
	AfterDocID uint64          `json:"after_doc_id"`
	DoneDocs   uint64          `json:"done_docs"`
	Docs       []CheckpointDoc `json:"docs"`
}

// RebuildIndexFile deterministically rebuilds an index from collection data and
// writes it atomically. When StatePath is set, progress is checkpointed per
// chunk; a crash/interruption leaves the partial state file and Resume continues
// from the saved cursor producing the same result as an uninterrupted rebuild.
func RebuildIndexFile(spec IndexSpec, path string, source RebuildScanSource, opts RebuildOptions) (IndexVerifyResult, error) {
	if source == nil {
		return IndexVerifyResult{}, core.Newf(core.KindValidation, "rebuild requires a scan source")
	}
	chunk := opts.ChunkSize
	if chunk <= 0 {
		chunk = 256
	}
	docs := make(map[uint64]*CheckpointDoc)
	var afterDocID uint64
	var doneDocs uint64
	if opts.Resume && opts.StatePath != "" {
		if data, err := os.ReadFile(opts.StatePath); err == nil {
			var st rebuildState
			if err := json.Unmarshal(data, &st); err == nil && st.Collection == opts.Collection && st.IndexName == spec.Name {
				afterDocID = st.AfterDocID
				doneDocs = st.DoneDocs
				for i := range st.Docs {
					d := st.Docs[i]
					docs[d.DocID] = &d
				}
			}
		}
	}
	saveState := func() error {
		if opts.StatePath == "" {
			return nil
		}
		st := rebuildState{Collection: opts.Collection, IndexName: spec.Name, AfterDocID: afterDocID, DoneDocs: doneDocs}
		for _, d := range docs {
			st.Docs = append(st.Docs, *d)
		}
		sort.Slice(st.Docs, func(i, j int) bool { return st.Docs[i].DocID < st.Docs[j].DocID })
		data, err := json.Marshal(st)
		if err != nil {
			return core.Wrap(core.KindInternal, err, "encode rebuild state")
		}
		if err := writeFileAtomic(opts.StatePath, data, 0o600); err != nil {
			return core.Wrap(core.KindIO, err, "write rebuild state")
		}
		return nil
	}
	for {
		var applyErr error
		next, done, err := source.ScanAfter(afterDocID, chunk, func(ref DocRef, doc core.Document) error {
			keys, err := ComputeDocKeys(spec, doc)
			if err != nil {
				applyErr = err
				return err
			}
			cd := CheckpointDoc{DocID: uint64(ref.DocID), Version: ref.Version, Keys: make([][]byte, len(keys))}
			for i, k := range keys {
				cd.Keys[i] = append([]byte(nil), k.Bytes...)
			}
			docs[uint64(ref.DocID)] = &cd
			doneDocs++
			return nil
		})
		if err != nil {
			if applyErr != nil {
				return IndexVerifyResult{}, applyErr
			}
			return IndexVerifyResult{}, err
		}
		afterDocID = next
		if err := saveState(); err != nil {
			return IndexVerifyResult{}, err
		}
		if done {
			break
		}
	}
	entries := make([]IndexEntry, 0, len(docs))
	for docID, d := range docs {
		for _, k := range d.Keys {
			entries = append(entries, IndexEntry{Key: IndexKey{Bytes: k}, DocID: docID, Version: d.Version})
		}
	}
	if _, err := WriteIndexFileAtomic(path, opts.Collection, spec.Name, opts.Epoch, entries); err != nil {
		return IndexVerifyResult{}, err
	}
	if opts.StatePath != "" {
		_ = os.Remove(opts.StatePath)
	}
	return IndexVerifyResult{Rebuilt: true, Entries: uint64(len(NormalizeIndexEntries(entries)))}, nil
}

// --- storage.IndexRecoveryHook implementation ---

// RecoveryHookConfig configures the index recovery hook registered through
// storage.DiskEngineOptions.IndexRecovery.
type RecoveryHookConfig struct {
	// Specs returns the index specs to verify for a collection.
	Specs func(collection string) []IndexSpec
	// Reader supplies committed WAL index deltas after the manifest checkpoint.
	Reader WALIndexOpReader
	// Rebuild writes a fresh deterministic index file from collection data.
	Rebuild func(collection string, spec IndexSpec, indexPath string, epoch uint64) error
	// IndexID maps (collection, indexName) to the WAL IndexID; 0 accepts all.
	IndexID func(collection, indexName string) uint32
}

// IndexRecoveryHook implements storage.IndexRecoveryHook: on startup it
// verifies each index file (format/epoch/entry count/CRC), replays WAL index
// deltas after the manifest checkpoint, rebuilds corrupt/missing/stale-epoch
// indexes, and refreshes the manifest index inventory.
type IndexRecoveryHook struct {
	cfg RecoveryHookConfig
}

// NewIndexRecoveryHook creates a recovery hook.
func NewIndexRecoveryHook(cfg RecoveryHookConfig) *IndexRecoveryHook {
	return &IndexRecoveryHook{cfg: cfg}
}

var _ storage.IndexRecoveryHook = (*IndexRecoveryHook)(nil)

func manifestIndexEntry(manifest *storage.Manifest, indexName string) *storage.ManifestFile {
	if manifest == nil {
		return nil
	}
	for i := range manifest.Files {
		f := &manifest.Files[i]
		if f.Kind == "index" && f.Name == indexName {
			return f
		}
	}
	return nil
}

// RecoverIndexes verifies/replays/rebuilds every index of collection.
func (h *IndexRecoveryHook) RecoverIndexes(collection string, collectionDir string, manifest *storage.Manifest) error {
	if h.cfg.Specs == nil {
		return nil
	}
	for _, spec := range h.cfg.Specs(collection) {
		indexPath := IndexFilePath(collectionDir, spec.Name)
		manifestEntry := manifestIndexEntry(manifest, spec.Name)
		expectedEpoch := uint64(1)
		if manifestEntry != nil && manifestEntry.Generation != 0 {
			expectedEpoch = manifestEntry.Generation
		} else if manifest != nil && manifest.CatalogEpoch != 0 {
			expectedEpoch = manifest.CatalogEpoch
		}
		rebuildFn := func() error {
			if h.cfg.Rebuild == nil {
				return core.Newf(core.KindUnsupported, "no rebuild callback configured for %s.%s", collection, spec.Name)
			}
			return h.cfg.Rebuild(collection, spec, indexPath, expectedEpoch)
		}
		res, err := VerifyOrRebuild(spec, indexPath, rebuildFn)
		if err != nil {
			return err
		}
		// Epoch consistency with the collection manifest inventory: a stale
		// generation must be rebuilt, not trusted.
		if f, rerr := ReadIndexFile(indexPath); rerr == nil {
			if expectedEpoch != 0 && f.Header.Epoch != expectedEpoch {
				if err := rebuildFn(); err != nil {
					return err
				}
				res.Rebuilt = true
				// Re-verify the freshly rebuilt file.
				vr, verr := VerifyOrRebuild(spec, indexPath, nil)
				if verr != nil {
					return verr
				}
				res.Entries = vr.Entries
			}
		}
		// Replay WAL tail after the manifest checkpoint.
		if h.cfg.Reader != nil {
			indexID := uint32(0)
			if h.cfg.IndexID != nil {
				indexID = h.cfg.IndexID(collection, spec.Name)
			}
			var afterLS core.LSN
			if manifest != nil {
				afterLS = manifest.CheckpointLSN
			}
			replayRes, rerr := ReplayIndexWAL(indexPath, indexID, h.cfg.Reader, collection, afterLS, spec)
			if rerr != nil {
				// Corrupt after replay -> rebuild and replay only deltas that
				// remain valid (idempotent application makes full replay safe).
				if core.IsKind(rerr, core.KindCorrupt) {
					if err := rebuildFn(); err != nil {
						return err
					}
					res.Rebuilt = true
					replayRes, rerr = ReplayIndexWAL(indexPath, indexID, h.cfg.Reader, collection, afterLS, spec)
				}
				if rerr != nil {
					return rerr
				}
			}
			if replayRes.Replayed {
				res.Replayed = true
			}
			if replayRes.Entries > 0 || replayRes.Replayed {
				res.Entries = replayRes.Entries
			}
		}
		// Refresh manifest inventory.
		if f, rerr := ReadIndexFile(indexPath); rerr == nil && manifest != nil {
			epoch := f.Header.Epoch
			if expectedEpoch != 0 {
				epoch = expectedEpoch
			}
			if manifestEntry == nil {
				manifestEntry = &storage.ManifestFile{Kind: "index", Name: spec.Name}
				manifest.Files = append(manifest.Files, *manifestEntry)
				manifestEntry = &manifest.Files[len(manifest.Files)-1]
			}
			manifestEntry.Path = filepath.ToSlash(filepath.Join("index", filepath.Base(indexPath)))
			manifestEntry.SizeBytes = int64(len(mustEncodeIndexFile(collection, spec.Name, f.Header.Epoch, f.Entries)))
			manifestEntry.Checksum = f.FileCRC
			manifestEntry.Generation = epoch
			manifestEntry.Pages = 1
		}
	}
	return nil
}

func mustEncodeIndexFile(collection, indexName string, epoch uint64, entries []IndexEntry) []byte {
	data, _ := EncodeIndexFile(collection, indexName, epoch, entries)
	return data
}
