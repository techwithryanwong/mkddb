package edge

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/index"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/txn"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/wal"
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
}

func OpenEmbedded(path string) (*EmbeddedDB, error) {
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
