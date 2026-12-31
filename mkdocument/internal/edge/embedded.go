package edge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/txn"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

// EmbeddedDB owns the collection handles, data directory and local WAL.
type EmbeddedDB struct {
	Path    string
	mu      sync.RWMutex
	closed  bool
	disk    *storage.DiskEngine
	store   doc.CollectionStore
	catalog *doc.Catalog
	wal     *wal.WAL
	walMu   sync.Mutex
	walErr  error
	lastLSN core.LSN
	unlock  func() error
	handles map[string]*doc.CollectionHandle

	snapshotPath   string
	browserAdapter BrowserStorageAdapter
	browserName    string
}

func OpenEmbedded(path string) (*EmbeddedDB, error) {
	return openEmbeddedAt(path)
}

func openEmbeddedAt(path string) (*EmbeddedDB, error) {
	if path == "" {
		return nil, core.Newf(core.KindValidation, "embedded database path is required")
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(path, 0755); err != nil {
		return nil, err
	}
	unlock, err := storage.DefaultVFS.Lock(filepath.Join(path, ".embedded.lock"))
	if err != nil {
		return nil, err
	}
	db := &EmbeddedDB{Path: path, unlock: unlock, handles: make(map[string]*doc.CollectionHandle)}
	if err = db.openDisk(); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

func (db *EmbeddedDB) openDisk() error {
	catalog, err := doc.OpenCatalog(db.Path)
	if err != nil {
		return err
	}
	db.catalog = catalog
	cfg := core.DefaultConfig()
	cfg.DataDir = db.Path
	disk, err := storage.OpenDiskEngine(cfg)
	if err != nil {
		return err
	}
	db.disk, db.store = disk, disk
	// Catalog DDL has its own short-lived writer. This WAL is exclusively owned
	// by the embedded document store for the life of the open handle.
	logDir := filepath.Join(db.Path, ".embedded")
	names := make(map[uint64]string)
	for _, entry := range catalog.Collections() {
		names[entry.ID] = entry.Database + "." + entry.Name
	}
	report, err := wal.Recover(filepath.Join(logDir, storage.WALDirName), disk.LastCheckpoint(), func(record *wal.Record) error {
		name, ok := names[uint64(record.CollectionID)]
		if !ok {
			return nil
		}
		return db.replay(name, record)
	})
	if err != nil {
		return err
	}
	db.lastLSN = max(disk.LastCheckpoint(), report.LastLSN)
	db.wal, err = wal.Open(logDir, wal.Options{})
	return err
}

func (db *EmbeddedDB) replay(name string, r *wal.Record) error {
	var id core.DocID
	var version uint64
	var data []byte
	switch r.Type {
	case wal.RecInsert:
		p, err := wal.DecodeInsertPayload(r.Payload)
		if err != nil {
			return err
		}
		id, version, data = p.DocID, p.Version, p.Data
	case wal.RecUpdate:
		p, err := wal.DecodeUpdatePayload(r.Payload)
		if err != nil {
			return err
		}
		id, version, data = p.DocID, p.Version, p.PostImage
	case wal.RecDelete:
		p, err := wal.DecodeDeletePayload(r.Payload)
		if err != nil {
			return err
		}
		id, version = p.DocID, p.Version
	default:
		return nil
	}
	old, ok, err := db.disk.GetDoc(name, id, storage.SnapshotTS(math.MaxUint64))
	if err != nil || (ok && old.Version >= version) {
		return err
	}
	if r.Type == wal.RecDelete {
		_, err = db.disk.DeleteDoc(name, id, version)
	} else {
		_, err = db.disk.PutDoc(name, &id, data, version)
	}
	return err
}

type embeddedMemStore struct{ *txn.MemStore }

func (m embeddedMemStore) GetDoc(name string, id core.DocID, snapshot storage.SnapshotTS) (storage.DocRecord, bool, error) {
	return m.MemStore.GetDoc(name, id, uint64(snapshot))
}
func (m embeddedMemStore) ScanDocs(name string, snapshot storage.SnapshotTS, fn func(storage.DocRecord) error) error {
	return m.MemStore.ScanDocs(name, uint64(snapshot), fn)
}
func (m embeddedMemStore) DocIteratorAfter(name string, snapshot storage.SnapshotTS, after core.DocID) (func() (storage.DocRecord, error), error) {
	return m.MemStore.DocIteratorAfter(name, uint64(snapshot), after), nil
}

func OpenInMemory() (*EmbeddedDB, error) {
	return &EmbeddedDB{store: embeddedMemStore{txn.NewMemStore()}, handles: make(map[string]*doc.CollectionHandle)}, nil
}

func (db *EmbeddedDB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	var errs []error
	if db.wal != nil {
		syncErr := db.wal.Sync()
		errs = append(errs, syncErr)
		if syncErr == nil && db.walErr == nil && db.disk != nil {
			errs = append(errs, db.disk.FlushUpTo(db.lastLSN))
		}
		errs = append(errs, db.wal.Close())
	}
	if db.disk != nil {
		checkpointed := make(map[*doc.CollectionHandle]bool)
		for _, h := range db.handles {
			if !checkpointed[h] {
				checkpointed[h] = true
				errs = append(errs, h.Hooks.Index.(*index.Manager).Checkpoint())
			}
		}
		errs = append(errs, db.disk.Close())
	}
	// Persist snapshot-backed databases and browser adapters after the disk
	// state has been flushed/closed (graceful Close = checkpoint + lock release).
	if db.snapshotPath != "" || db.browserAdapter != nil {
		if data, berr := db.buildSnapshotBytes(); berr != nil {
			errs = append(errs, berr)
		} else if db.snapshotPath != "" {
			if werr := writeSnapshotFile(db.snapshotPath, data); werr != nil {
				errs = append(errs, werr)
			} else if fpErr := writeSnapshotFingerprint(db.Path, data); fpErr != nil {
				errs = append(errs, fpErr)
			}
		} else if db.browserAdapter != nil {
			if serr := db.browserAdapter.SaveSnapshot(db.browserName, data); serr != nil {
				errs = append(errs, serr)
			}
		}
	}
	if db.unlock != nil {
		errs = append(errs, db.unlock())
	}
	db.handles = nil
	db.store = nil
	return errors.Join(errs...)
}

type EmbeddedCollection struct {
	db   *EmbeddedDB
	name string
}

func (db *EmbeddedDB) Collection(name string) *EmbeddedCollection {
	return &EmbeddedCollection{db: db, name: name}
}

func embeddedContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.KindTimeout, err, "embedded operation canceled")
	}
	return nil
}

func (c *EmbeddedCollection) handle(ctx context.Context) (*doc.CollectionHandle, func(), error) {
	if err := embeddedContext(ctx); err != nil {
		return nil, nil, err
	}
	db := c.db
	db.mu.RLock()
	h := db.handles[c.name]
	if !db.closed && h != nil {
		return h, db.mu.RUnlock, nil
	}
	db.mu.RUnlock()
	db.mu.Lock()
	transfer := false
	defer func() {
		if !transfer {
			db.mu.Unlock()
		}
	}()
	if db.closed {
		return nil, nil, os.ErrClosed
	}
	h = db.handles[c.name]
	if h == nil {
		database, name := "default", c.name
		if left, right, ok := strings.Cut(c.name, "."); ok {
			database, name = left, right
		}
		if err := core.ValidateNamespace(database, name); err != nil {
			return nil, nil, err
		}
		qualified := database + "." + name
		h = db.handles[qualified]
		if h == nil {
			opts := doc.DefaultCollectionOptions(name)
			var entry *doc.Collection
			if db.catalog != nil {
				var err error
				entry, err = db.catalog.GetCollection(database, name)
				if core.IsKind(err, core.KindNotFound) {
					entry, err = db.catalog.CreateCollection(database, name, opts)
				}
				if err != nil {
					return nil, nil, err
				}
				if err = db.disk.AttachCollection(qualified); err != nil {
					return nil, nil, err
				}
				opts = entry.Options
			}
			var validator *doc.Validator
			var err error
			if opts.Validator != "" {
				validator, err = doc.CompileValidator(opts.Validator)
				if err != nil {
					return nil, nil, err
				}
			}
			var dir string
			if db.disk != nil {
				dir, err = db.disk.CollectionDir(qualified)
				if err != nil {
					return nil, nil, err
				}
			}
			manager, err := index.OpenManager(qualified, dir, db.store)
			if err != nil {
				return nil, nil, err
			}
			h = doc.NewCollectionHandle(qualified, db.store, doc.Hooks{Index: manager, Validator: validator, Schema: doc.NewSchemaRegistry(opts.SchemaVersion)})
			if entry != nil {
				manager.WALCommit = func(change doc.DocumentChange, deltas []wal.IndexOpPayload, commit func() error) error {
					var data []byte
					if change.After != nil {
						var err error
						data, err = codec.EncodeBSON(change.After)
						if err != nil {
							return err
						}
						if len(data) > opts.DocMaxBytes || !opts.AllowWarmTier && len(data) > opts.HotMaxBytes {
							return core.Newf(core.KindValidation, "document exceeds configured size limit")
						}
					}
					if err := db.append(core.CollectionID(entry.ID), change, data, deltas); err != nil {
						return err
					}
					if err := commit(); err != nil {
						db.walMu.Lock()
						db.walErr = err
						db.walMu.Unlock()
						return err
					}
					return nil
				}
			}
			db.handles[qualified] = h
		}
		db.handles[c.name] = h
	}
	transfer = true
	return h, db.mu.Unlock, nil
}

func (db *EmbeddedDB) append(id core.CollectionID, change doc.DocumentChange, data []byte, deltas []wal.IndexOpPayload) error {
	db.walMu.Lock()
	defer db.walMu.Unlock()
	if db.walErr != nil {
		return db.walErr
	}
	var p wal.Payload
	switch {
	case change.Before == nil:
		p = wal.InsertPayload{DocID: change.DocID, Version: change.Version, Data: data}
	case change.After == nil:
		p = wal.DeletePayload{DocID: change.DocID, Version: change.Version}
	default:
		p = wal.UpdatePayload{DocID: change.DocID, Version: change.Version, PostImage: data}
	}
	var lsn core.LSN
	var err error
	if len(deltas) == 0 {
		lsn, err = db.wal.Append(&wal.Record{CollectionID: id, Type: p.RecordType(), Payload: p.EncodePayload()})
	} else {
		tx := core.TxnID(db.lastLSN + 1)
		appendRecord := func(kind wal.RecordType, payload []byte) error {
			var err error
			lsn, err = db.wal.Append(&wal.Record{CollectionID: id, HasTxn: true, TxnID: tx, Type: kind, Payload: payload})
			return err
		}
		err = appendRecord(wal.RecTxBegin, nil)
		if err == nil {
			err = appendRecord(p.RecordType(), p.EncodePayload())
		}
		for _, delta := range deltas {
			if err != nil {
				break
			}
			err = appendRecord(wal.RecIndexOp, delta.EncodePayload())
		}
		if err == nil {
			err = appendRecord(wal.RecTxCommit, nil)
		}
	}

	if err == nil {
		err = db.wal.Sync()
	}
	if err == nil {
		db.lastLSN = lsn
	}
	db.walErr = err
	return err
}

func (c *EmbeddedCollection) InsertOne(ctx context.Context, d core.Document) (core.Value, error) {
	h, release, err := c.handle(ctx)
	if err != nil {
		return core.Value{}, err
	}
	defer release()
	return h.InsertOne(ctx, d)
}

type EmbeddedCursor struct {
	db     *EmbeddedDB
	cursor doc.Cursor
}

func (c *EmbeddedCursor) Next(ctx context.Context) (core.Document, bool, error) {
	c.db.mu.RLock()
	defer c.db.mu.RUnlock()
	if c.db.closed {
		return nil, false, os.ErrClosed
	}
	return c.cursor.Next(ctx)
}

func (c *EmbeddedCursor) Close() error { return c.cursor.Close() }

func (c *EmbeddedCollection) Find(ctx context.Context, filter string, options ...doc.FindOptions) (*EmbeddedCursor, error) {
	f, err := doc.ParseFilter(filter)
	if err != nil {
		return nil, err
	}
	var opts doc.FindOptions
	if len(options) > 0 {
		opts = options[0]
	}
	h, release, err := c.handle(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	cursor, err := h.Find(ctx, f, opts)
	if err != nil {
		return nil, err
	}
	return &EmbeddedCursor{db: c.db, cursor: cursor}, nil
}

func (c *EmbeddedCollection) UpdateOne(ctx context.Context, filter, update string) (doc.WriteResult, error) {
	f, err := doc.ParseFilter(filter)
	if err != nil {
		return doc.WriteResult{}, err
	}
	u, err := doc.ParseUpdate(update, nil)
	if err != nil {
		return doc.WriteResult{}, err
	}
	h, release, err := c.handle(ctx)
	if err != nil {
		return doc.WriteResult{}, err
	}
	defer release()
	return h.UpdateOne(ctx, f, u)
}

func (c *EmbeddedCollection) DeleteOne(ctx context.Context, filter string) (doc.WriteResult, error) {
	f, err := doc.ParseFilter(filter)
	if err != nil {
		return doc.WriteResult{}, err
	}
	h, release, err := c.handle(ctx)
	if err != nil {
		return doc.WriteResult{}, err
	}
	defer release()
	return h.DeleteOne(ctx, f)
}

func (c *EmbeddedCollection) CreateIndex(ctx context.Context, spec index.IndexSpec) error {
	h, release, err := c.handle(ctx)
	if err != nil {
		return err
	}
	defer release()
	return h.Hooks.Index.(*index.Manager).CreateIndex(spec)
}
func (c *EmbeddedCollection) DropIndex(ctx context.Context, name string) error {
	h, release, err := c.handle(ctx)
	if err != nil {
		return err
	}
	defer release()
	return h.Hooks.Index.(*index.Manager).DropIndex(name)
}
func (c *EmbeddedCollection) ListIndexes(ctx context.Context) ([]index.IndexSpec, error) {
	h, release, err := c.handle(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return h.Hooks.Index.(*index.Manager).ListIndexes(), nil
}

// --- single-file .mkdocument snapshots (M11-01) ---

const (
	embeddedSnapshotMagic   = "MKDOCUMENT001"
	embeddedSnapshotVersion = 1
)

type snapshotFileMeta struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type embeddedSnapshotManifest struct {
	FormatVersion int                `json:"format_version"`
	CreatedAtMS   int64              `json:"created_at_ms"`
	CheckpointLSN uint64             `json:"checkpoint_lsn"`
	Files         []snapshotFileMeta `json:"files"`
}

// SidecarWALDir returns the sidecar WAL directory used by this embedded handle.
func (db *EmbeddedDB) SidecarWALDir() string {
	if db == nil {
		return ""
	}
	return filepath.Join(db.Path, ".embedded", storage.WALDirName)
}

func skipSnapshotPath(rel string) bool {
	if rel == "" || rel == "." {
		return false
	}
	clean := filepath.ToSlash(rel)
	if clean == ".embedded" || strings.HasPrefix(clean, ".embedded/") {
		return true
	}
	if clean == "wal" || strings.HasPrefix(clean, "wal/") {
		return true
	}
	base := filepath.Base(rel)
	if strings.HasSuffix(base, ".tmp") || strings.HasSuffix(base, ".lock") || strings.HasSuffix(base, ".sha256") {
		return true
	}
	if strings.HasSuffix(base, ".mkdocument") {
		return true
	}
	return false
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (db *EmbeddedDB) buildSnapshotBytes() ([]byte, error) {
	if db == nil || db.Path == "" {
		return nil, core.Newf(core.KindValidation, "embedded database has no data directory")
	}
	root := db.Path
	type snapPair struct {
		meta snapshotFileMeta
		data []byte
	}
	var pairs []snapPair
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == root {
			return nil
		}
		rel, rerr := filepath.Rel(root, path)
		if rerr != nil {
			return rerr
		}
		if d.IsDir() {
			if skipSnapshotPath(rel) {
				return filepath.SkipDir
			}
			return nil
		}
		if skipSnapshotPath(rel) {
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		data, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		pairs = append(pairs, snapPair{
			meta: snapshotFileMeta{Path: filepath.ToSlash(rel), Size: int64(len(data)), SHA256: sha256Hex(data)},
			data: data,
		})
		return nil
	})
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "collect embedded snapshot files")
	}
	sort.Slice(pairs, func(i, j int) bool { return pairs[i].meta.Path < pairs[j].meta.Path })
	manifest := embeddedSnapshotManifest{
		FormatVersion: embeddedSnapshotVersion,
		CreatedAtMS:   time.Now().UnixMilli(),
		CheckpointLSN: uint64(db.lastLSN),
		Files:         make([]snapshotFileMeta, len(pairs)),
	}
	filesData := make([][]byte, len(pairs))
	for i, p := range pairs {
		manifest.Files[i] = p.meta
		filesData[i] = p.data
	}
	return encodeEmbeddedSnapshot(manifest, filesData)
}

func encodeEmbeddedSnapshot(manifest embeddedSnapshotManifest, filesData [][]byte) ([]byte, error) {
	// Align payload order with manifest.Files order: filesData must already match
	// manifest.Files indexes. (buildSnapshotBytes pairs them in one pass.)
	if len(filesData) != len(manifest.Files) {
		return nil, core.Newf(core.KindInternal, "snapshot manifest/payload mismatch")
	}
	manifestJSON, err := json.Marshal(manifest)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "encode snapshot manifest")
	}
	total := len(embeddedSnapshotMagic) + 4 + len(manifestJSON) + 32
	for _, b := range filesData {
		total += len(b)
	}
	buf := make([]byte, 0, total)
	buf = append(buf, embeddedSnapshotMagic...)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(manifestJSON)))
	buf = append(buf, manifestJSON...)
	for _, b := range filesData {
		buf = append(buf, b...)
	}
	sum := sha256.Sum256(buf)
	buf = append(buf, sum[:]...)
	return buf, nil
}

func parseEmbeddedSnapshot(data []byte) (*embeddedSnapshotManifest, map[string][]byte, error) {
	if len(data) < len(embeddedSnapshotMagic)+4+32 {
		return nil, nil, core.Newf(core.KindCorrupt, "embedded snapshot too short")
	}
	if string(data[:len(embeddedSnapshotMagic)]) != embeddedSnapshotMagic {
		return nil, nil, core.Newf(core.KindCorrupt, "embedded snapshot magic mismatch")
	}
	body := data[:len(data)-32]
	want := data[len(data)-32:]
	got := sha256.Sum256(body)
	if !bytes.Equal(want, got[:]) {
		return nil, nil, core.Newf(core.KindCorrupt, "embedded snapshot checksum mismatch")
	}
	off := len(embeddedSnapshotMagic)
	mLen := int(binary.LittleEndian.Uint32(body[off : off+4]))
	off += 4
	if mLen <= 0 || off+mLen > len(body) {
		return nil, nil, core.Newf(core.KindCorrupt, "embedded snapshot manifest length invalid")
	}
	var manifest embeddedSnapshotManifest
	if err := json.Unmarshal(body[off:off+mLen], &manifest); err != nil {
		return nil, nil, core.Wrap(core.KindCorrupt, err, "decode embedded snapshot manifest")
	}
	off += mLen
	if manifest.FormatVersion != embeddedSnapshotVersion {
		return nil, nil, core.Newf(core.KindCorrupt, "unsupported embedded snapshot format %d", manifest.FormatVersion)
	}
	files := make(map[string][]byte, len(manifest.Files))
	for _, m := range manifest.Files {
		if m.Size < 0 || int64(len(body))-int64(off) < m.Size {
			return nil, nil, core.Newf(core.KindCorrupt, "embedded snapshot truncated file %q", m.Path)
		}
		rel := filepath.FromSlash(m.Path)
		clean := filepath.Clean(rel)
		if m.Path == "" || filepath.IsAbs(rel) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
			return nil, nil, core.Newf(core.KindCorrupt, "embedded snapshot unsafe path %q", m.Path)
		}
		raw := append([]byte(nil), body[off:off+int(m.Size)]...)
		off += int(m.Size)
		if sha256Hex(raw) != m.SHA256 {
			return nil, nil, core.Newf(core.KindCorrupt, "embedded snapshot file %q checksum mismatch", m.Path)
		}
		files[filepath.ToSlash(clean)] = raw
	}
	if off != len(body) {
		return nil, nil, core.Newf(core.KindCorrupt, "embedded snapshot trailing bytes")
	}
	return &manifest, files, nil
}

func writeSnapshotFile(dest string, data []byte) error {
	if dest == "" {
		return core.Newf(core.KindValidation, "snapshot destination is required")
	}
	abs, err := filepath.Abs(dest)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return core.Wrap(core.KindIO, err, "create snapshot dir")
	}
	tmp := abs + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return core.Wrap(core.KindIO, err, "create snapshot temp")
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return core.Wrap(core.KindIO, err, "write snapshot temp")
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return core.Wrap(core.KindIO, err, "sync snapshot temp")
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, abs); err != nil {
		_ = os.Remove(tmp)
		return core.Wrap(core.KindIO, err, "rename snapshot")
	}
	return nil
}

func snapshotFingerprintPath(runtimeDir string) string {
	return filepath.Join(runtimeDir, ".snapshot.sha256")
}

func writeSnapshotFingerprint(runtimeDir string, data []byte) error {
	if err := os.MkdirAll(runtimeDir, 0o755); err != nil {
		return err
	}
	return os.WriteFile(snapshotFingerprintPath(runtimeDir), []byte(sha256Hex(data)), 0o600)
}

func readSnapshotFingerprint(runtimeDir string) (string, error) {
	b, err := os.ReadFile(snapshotFingerprintPath(runtimeDir))
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

// ExportBytes returns a single-file .mkdocument snapshot of the database state after
// checkpointing the WAL and data files.
func (db *EmbeddedDB) ExportBytes() ([]byte, error) {
	if db == nil {
		return nil, core.Newf(core.KindValidation, "nil embedded database")
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil, os.ErrClosed
	}
	if db.disk == nil {
		return nil, core.Newf(core.KindUnsupported, "in-memory embedded database cannot be exported; use OpenEmbedded/OpenFile")
	}
	if err := db.checkpointForExportLocked(); err != nil {
		return nil, err
	}
	return db.buildSnapshotBytes()
}

func (db *EmbeddedDB) checkpointForExportLocked() error {
	if db.wal != nil {
		if err := db.wal.Sync(); err != nil {
			return err
		}
		if db.walErr != nil {
			return db.walErr
		}
	}
	if db.disk != nil {
		checkpointed := make(map[*doc.CollectionHandle]bool)
		for _, h := range db.handles {
			if !checkpointed[h] {
				checkpointed[h] = true
				if mgr, ok := h.Hooks.Index.(*index.Manager); ok && mgr != nil {
					if err := mgr.Checkpoint(); err != nil {
						return err
					}
				}
			}
		}
		if err := db.disk.FlushUpTo(db.lastLSN); err != nil {
			return err
		}
	}
	return nil
}

// ExportFile writes a single-file .mkdocument snapshot of the database to dest
// atomically (safe to copy/backup or open with OpenFile).
func (db *EmbeddedDB) ExportFile(dest string) error {
	data, err := db.ExportBytes()
	if err != nil {
		return err
	}
	if err := writeSnapshotFile(dest, data); err != nil {
		return err
	}
	if db.snapshotPath != "" {
		absDest, _ := filepath.Abs(dest)
		absSnap, _ := filepath.Abs(db.snapshotPath)
		if absDest == absSnap {
			_ = writeSnapshotFingerprint(db.Path, data)
		}
	}
	return nil
}

func extractSnapshotToRuntime(data []byte, runtimeDir string) (*embeddedSnapshotManifest, error) {
	manifest, files, err := parseEmbeddedSnapshot(data)
	if err != nil {
		return nil, err
	}
	fingerprint := sha256Hex(data)
	if fp, ferr := readSnapshotFingerprint(runtimeDir); ferr == nil && fp == fingerprint {
		if _, serr := os.Stat(runtimeDir); serr == nil {
			// Reuse the runtime dir so a sidecar WAL from a crashed session can
			// be replayed on top of the same snapshot.
			return manifest, nil
		}
	}
	if err := os.RemoveAll(runtimeDir); err != nil {
		return nil, core.Wrap(core.KindIO, err, "reset snapshot runtime dir")
	}
	if err := os.MkdirAll(runtimeDir, 0o755); err != nil {
		return nil, core.Wrap(core.KindIO, err, "create snapshot runtime dir")
	}
	for rel, raw := range files {
		dest := filepath.Join(runtimeDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
			return nil, core.Wrap(core.KindIO, err, "create snapshot file dir")
		}
		tmp := dest + ".tmp"
		if err := os.WriteFile(tmp, raw, 0o600); err != nil {
			return nil, core.Wrap(core.KindIO, err, "write snapshot file")
		}
		if err := os.Rename(tmp, dest); err != nil {
			return nil, core.Wrap(core.KindIO, err, "rename snapshot file")
		}
	}
	if err := writeSnapshotFingerprint(runtimeDir, data); err != nil {
		return nil, core.Wrap(core.KindIO, err, "write snapshot fingerprint")
	}
	return manifest, nil
}

// OpenFile opens (or creates the runtime for) a single-file .mkdocument snapshot.
// The snapshot is extracted into a sidecar runtime directory `<path>.d`; the
// runtime keeps its sidecar WAL under `<path>.d/.embedded/wal` for crash
// recovery, and graceful Close checkpoints and writes the updated snapshot back.
func OpenFile(path string) (*EmbeddedDB, error) {
	if strings.TrimSpace(path) == "" {
		return nil, core.Newf(core.KindValidation, "snapshot path is required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(abs)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, core.Newf(core.KindNotFound, "snapshot %q not found", path)
		}
		return nil, core.Wrap(core.KindIO, err, "read snapshot")
	}
	runtimeDir := abs + ".d"
	if _, err := extractSnapshotToRuntime(data, runtimeDir); err != nil {
		return nil, err
	}
	db, err := openEmbeddedAt(runtimeDir)
	if err != nil {
		return nil, err
	}
	db.snapshotPath = abs
	return db, nil
}

// --- browser persistence adapter (OPFS/IndexedDB stub + test fake) ---

// BrowserStorageAdapter is the persistence seam for WASM/browser builds where
// the runtime keeps an in-memory/OPFS VFS and snapshots are persisted by the
// host (OPFS sync handle or IndexedDB blob).
type BrowserStorageAdapter interface {
	LoadSnapshot(name string) ([]byte, bool, error)
	SaveSnapshot(name string, data []byte) error
	DeleteSnapshot(name string) error
}

// MemoryBrowserAdapter is an in-memory BrowserStorageAdapter test fake.
type MemoryBrowserAdapter struct {
	mu      sync.Mutex
	data    map[string][]byte
	saves   int
	loads   int
	deletes int
}

func NewMemoryBrowserAdapter() *MemoryBrowserAdapter {
	return &MemoryBrowserAdapter{data: make(map[string][]byte)}
}

func (m *MemoryBrowserAdapter) LoadSnapshot(name string) ([]byte, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.loads++
	raw, ok := m.data[name]
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), raw...), true, nil
}

func (m *MemoryBrowserAdapter) SaveSnapshot(name string, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.saves++
	m.data[name] = append([]byte(nil), data...)
	return nil
}

func (m *MemoryBrowserAdapter) DeleteSnapshot(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deletes++
	delete(m.data, name)
	return nil
}

// Usage counts for tests/observability.
func (m *MemoryBrowserAdapter) Stats() (loads, saves, deletes int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.loads, m.saves, m.deletes
}

func browserRuntimeDir(name string) string {
	sum := sha256.Sum256([]byte(name))
	return filepath.Join(os.TempDir(), "mkdocument-browser-"+hex.EncodeToString(sum[:8]))
}

// OpenBrowserEmbedded opens or creates a browser-persisted database through a
// BrowserStorageAdapter. Closing saves a fresh snapshot via adapter.SaveSnapshot.
func OpenBrowserEmbedded(name string, adapter BrowserStorageAdapter) (*EmbeddedDB, error) {
	if strings.TrimSpace(name) == "" {
		return nil, core.Newf(core.KindValidation, "browser database name is required")
	}
	if adapter == nil {
		return nil, core.Newf(core.KindValidation, "browser storage adapter is required")
	}
	runtimeDir := browserRuntimeDir(name)
	data, ok, err := adapter.LoadSnapshot(name)
	if err != nil {
		return nil, err
	}
	if ok {
		if _, err := extractSnapshotToRuntime(data, runtimeDir); err != nil {
			return nil, err
		}
	} else {
		if err := os.RemoveAll(runtimeDir); err != nil {
			return nil, err
		}
	}
	db, err := openEmbeddedAt(runtimeDir)
	if err != nil {
		return nil, err
	}
	db.browserAdapter = adapter
	db.browserName = name
	return db, nil
}

// PersistBrowserSnapshot writes the current database snapshot through the
// attached browser adapter without closing the handle.
func (db *EmbeddedDB) PersistBrowserSnapshot() error {
	if db == nil || db.browserAdapter == nil {
		return core.Newf(core.KindValidation, "no browser storage adapter attached")
	}
	data, err := db.ExportBytes()
	if err != nil {
		return err
	}
	return db.browserAdapter.SaveSnapshot(db.browserName, data)
}
