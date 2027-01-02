package doc

import (
	"context"
	"errors"
	"io"
	"math"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

type Migration struct {
	FromVersion uint32
	ToVersion   uint32
	Transform   string
}

type SchemaTransform func(core.Document) (core.Document, error)

// SchemaRegistry associates migration steps with a collection ID. Transform
// functions must be deterministic and are supplied again on process restart.
type SchemaRegistry struct {
	mu         sync.RWMutex
	functions  map[string]SchemaTransform
	migrations map[uint32]Migration
	current    uint32
}

func NewSchemaRegistry(version uint32) *SchemaRegistry {
	return &SchemaRegistry{current: max(1, version), functions: make(map[string]SchemaTransform), migrations: make(map[uint32]Migration)}
}

func (s *SchemaRegistry) Register(name string, transform SchemaTransform) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if name == "" || transform == nil || s.functions[name] != nil {
		return core.Newf(core.KindValidation, "invalid or duplicate schema transform %q", name)
	}
	s.functions[name] = transform
	return nil
}

func (s *SchemaRegistry) AddMigration(m Migration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m.FromVersion == 0 || m.ToVersion <= m.FromVersion || s.functions[m.Transform] == nil {
		return core.Newf(core.KindValidation, "invalid schema migration from %d to %d", m.FromVersion, m.ToVersion)
	}
	if old, ok := s.migrations[m.FromVersion]; ok && old != m {
		return core.Newf(core.KindConflict, "schema migration from %d already exists", m.FromVersion)
	}
	s.migrations[m.FromVersion] = m
	return nil
}

func (s *SchemaRegistry) Current() uint32 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.current
}

func (s *SchemaRegistry) SetVersion(version uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkAdvance(version); err != nil {
		return err
	}
	s.current = version
	return nil
}

// Advance persists the collection schema version before exposing it to readers.
func (s *SchemaRegistry) Advance(catalog *Catalog, db, name string, version uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkAdvance(version); err != nil {
		return err
	}
	coll, err := catalog.GetCollection(db, name)
	if err != nil {
		return err
	}
	opts := coll.Options
	opts.SchemaVersion = version
	if err = catalog.CollMod(db, name, &opts); err != nil {
		return err
	}
	s.current = version
	return nil
}

func (s *SchemaRegistry) checkAdvance(version uint32) error {
	if version < s.current {
		return core.Newf(core.KindValidation, "schema version cannot decrease")
	}
	for v := s.current; v < version; {
		step, ok := s.migrations[v]
		if !ok || step.ToVersion > version {
			return core.Newf(core.KindValidation, "missing migration from schema version %d", v)
		}
		v = step.ToVersion
	}
	return nil
}

func documentSchemaVersion(document core.Document) (uint32, error) {
	v, ok := codec.Get(document, "_sv")
	if !ok {
		return 1, nil
	}
	n, ok := mqExactInt64(v)
	if !ok || n < 1 || n > math.MaxUint32 {
		return 0, core.Newf(core.KindValidation, "invalid _sv")
	}
	return uint32(n), nil
}

func setSchemaVersion(document core.Document, version uint32) core.Document {
	v := core.Value{Kind: core.KindInt64, Int64: int64(version)}
	for i := range document {
		if document[i].Key == "_sv" {
			document[i].Value = v
			return document
		}
	}
	return append(document, core.Field{Key: "_sv", Value: v})
}

func (s *SchemaRegistry) Upcast(document core.Document) (core.Document, error) {
	ver, err := documentSchemaVersion(document)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	current := s.current
	if ver > current {
		s.mu.RUnlock()
		return nil, core.Newf(core.KindValidation, "document schema version %d exceeds %d", ver, current)
	}
	type upcastStep struct {
		transform SchemaTransform
		target    uint32
	}
	var steps []upcastStep
	for v := ver; v < current; {
		step, ok := s.migrations[v]
		if !ok || step.ToVersion > current {
			s.mu.RUnlock()
			return nil, core.Newf(core.KindValidation, "missing migration from schema version %d", v)
		}
		steps = append(steps, upcastStep{s.functions[step.Transform], step.ToVersion})
		v = step.ToVersion
	}
	s.mu.RUnlock()
	if len(steps) == 0 {
		return document, nil
	}
	originalID, _ := codec.Get(document, "_id")
	document = document.Clone()
	for _, step := range steps {
		document, err = step.transform(document)
		if err != nil {
			return nil, err
		}
		document = setSchemaVersion(document, step.target)
	}
	if id, _ := codec.Get(document, "_id"); !core.EqualBSON(id, originalID) {
		return nil, core.Newf(core.KindValidation, "schema migration altered _id")
	}
	return document, nil
}

// BackfillState's exported fields are a checkpoint. Persist may save them
// atomically after each bounded step. Replaying work after a lost checkpoint
// skips documents already at TargetVersion.
type BackfillState struct {
	Scanned       uint64
	Migrated      uint64
	Cursor        core.DocID
	TargetVersion uint32
	Done          bool
	Paused        bool
	Canceled      bool

	Collection *CollectionHandle         `json:"-"`
	BatchRows  int                       `json:"-"`
	Persist    func(BackfillState) error `json:"-"`
}

func (b *BackfillState) Step() error { return b.StepContext(context.Background()) }

func (b *BackfillState) StepContext(ctx context.Context) error {
	if b.Done || b.Paused || b.Canceled {
		return nil
	}
	h := b.Collection
	if h == nil || h.Hooks.Schema == nil {
		return core.Newf(core.KindValidation, "backfill requires collection schema")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.initialize(ctx); err != nil {
		return err
	}
	version := h.Hooks.Schema.Current()
	if b.TargetVersion != 0 && b.TargetVersion != version {
		return core.Newf(core.KindConflict, "backfill schema changed")
	}
	next := *b
	next.TargetVersion = version
	rows := b.BatchRows
	if rows <= 0 {
		rows = 128
	}
	read, err := h.recordsAfter(storage.SnapshotTS(math.MaxUint64), b.Cursor)
	if err != nil {
		return err
	}
	for range rows {
		if err = contextError(ctx); err != nil {
			return err
		}
		rec, err := read()
		if errors.Is(err, io.EOF) {
			next.Done = true
			break
		}
		if err != nil {
			return err
		}
		document, err := codec.DecodeBSON(rec.Bytes)
		if err != nil {
			return err
		}
		old, err := documentSchemaVersion(document)
		if err != nil {
			return err
		}
		if old < version {
			upgraded, err := h.Hooks.Schema.Upcast(document)
			if err != nil {
				return err
			}
			change, err := h.write(ctx, rec.DocID, document, upgraded, nil)
			if err != nil {
				return err
			}
			if err = h.notify(change); err != nil {
				return err
			}
			next.Migrated++
		}
		next.Scanned++
		next.Cursor = rec.DocID
	}
	if b.Persist != nil {
		if err := b.Persist(next); err != nil {
			return err
		}
	}
	*b = next
	return nil
}
