package index

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/collation"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

const (
	maxIndexKeysPerDocument = 4096
	maxManagedIndexes       = 64
	maxIndexDeltaKeys       = 65536
)

type IndexSource interface {
	ScanDocs(string, storage.SnapshotTS, func(storage.DocRecord) error) error
}

// Manager owns the secondary index catalog and handles for one collection.
// Persisted specifications and the collection's durable documents allow
// rebuilding indexes at open without trusting stale index entries.
type Manager struct {
	mu               sync.RWMutex
	collection, path string
	source           IndexSource
	indexes          map[string]*managedIndex
	texts            map[string]*InvertedIndex
	// WALCommit can commit index deltas and the document mutation in one WAL
	// transaction. It owns invoking the document's commit closure exactly once.
	WALCommit      func(doc.DocumentChange, []wal.IndexOpPayload, func() error) error
	mergeScheduled bool
}

type managedIndex struct {
	owner     *Manager
	spec      IndexSpec
	id        uint32
	paths     []codec.Path
	dirs      []SortDir
	partial   *doc.Filter
	collation collation.Collation
	keys      []string
	pending   []string
	entries   map[string][]indexVersion
	stats     IndexStats
	lookups   atomic.Uint64
	rangeScans atomic.Uint64
	floor     uint64
}

type indexVersion struct {
	ref     DocRef
	removed uint64
}

func OpenManager(collection, dir string, source IndexSource) (*Manager, error) {
	m := &Manager{collection: collection, source: source, indexes: make(map[string]*managedIndex), texts: make(map[string]*InvertedIndex)}
	if dir == "" {
		return m, nil
	}
	m.path = filepath.Join(dir, "indexes.json")
	var data []byte
	var err error
	if _, manifestOwned := source.(interface{ StoreIndexSpecs(string, []byte) error }); manifestOwned {
		manifest, err := storage.LoadManifest(dir)
		if err != nil {
			return nil, err
		}
		if manifest == nil || len(manifest.IndexSpecs) == 0 {
			return m, nil
		}
		data = manifest.IndexSpecs
	} else {
		data, err = os.ReadFile(m.path)
		if os.IsNotExist(err) {
			manifest, err := storage.LoadManifest(dir)
			if err != nil {
				return nil, err
			}
			if manifest == nil || len(manifest.IndexSpecs) == 0 {
				return m, nil
			}
			data = manifest.IndexSpecs
		} else if err != nil {
			return nil, err
		}
	}
	var specs []IndexSpec
	if err = json.Unmarshal(data, &specs); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "decode index catalog")
	}
	for _, spec := range specs {
		if err = m.create(spec, false); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func cloneSpec(s IndexSpec) IndexSpec {
	s.Keys = append([]IndexField(nil), s.Keys...)
	s.Weights = append([]FieldWeight(nil), s.Weights...)
	s.WildcardProjection = append([]string(nil), s.WildcardProjection...)
	if s.ExpireAfterSecs != nil {
		v := *s.ExpireAfterSecs
		s.ExpireAfterSecs = &v
	}
	if s.Vector != nil {
		v := *s.Vector
		s.Vector = &v
	}
	if s.Geo != nil {
		v := *s.Geo
		s.Geo = &v
	}
	return s
}

func (m *Manager) CreateIndex(spec IndexSpec) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.create(spec, true)
}

func (m *Manager) create(spec IndexSpec, persist bool) error {
	if err := spec.Validate(m.list()...); err != nil {
		return err
	}
	if spec.Kind == KindText {
		ti, err := NewInvertedIndex(spec)
		if err != nil {
			return err
		}
		if !persist && m.path != "" {
			// Snapshot loading relies on ApplyChange replay; text indexes rebuild
			// from the document source below.
		}
		if m.source != nil {
			err = m.source.ScanDocs(m.collection, storage.SnapshotTS(math.MaxUint64), func(r storage.DocRecord) error {
				document, derr := codec.DecodeBSON(r.Bytes)
				if derr != nil {
					return derr
				}
				return ti.AddDocument(DocRef{DocID: uint64(r.DocID), Version: r.Version}, document)
			})
			if err != nil {
				return err
			}
		}
		m.texts[spec.Name] = ti
		if persist {
			if err := m.persist(); err != nil {
				delete(m.texts, spec.Name)
				return err
			}
		}
		return nil
	}
	if spec.Kind != KindBTree && spec.Kind != KindMultikey && spec.Kind != KindHash && spec.Kind != KindBitmap {
		return core.Newf(core.KindUnsupported, "managed index type %d is unavailable", spec.Kind)
	}
	spec = cloneSpec(spec)
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(spec.Name))
	i := &managedIndex{owner: m, spec: spec, id: hash.Sum32(), entries: make(map[string][]indexVersion)}
	for _, other := range m.indexes {
		if i.id == other.id {
			return core.Newf(core.KindConflict, "index identifier collision for %q", spec.Name)
		}
	}
	for _, field := range spec.Keys {
		path, _ := codec.ParsePath(field.Path)
		i.paths = append(i.paths, path)
		i.dirs = append(i.dirs, field.Dir)
	}
	var err error
	i.collation, err = spec.keyCollation()
	if err != nil {
		return err
	}
	i.partial, err = doc.ParseFilter(spec.PartialFilter)
	if err != nil {
		return err
	}
	if len(m.indexes) >= maxManagedIndexes {
		return core.Newf(core.KindOverloaded, "collection index limit exceeded")
	}
	version, versioned, err := m.sourceVersion()
	if err != nil {
		return err
	}
	loaded := !persist && m.path != "" && versioned && i.loadSnapshot(version)
	if !loaded && m.source != nil {
		err = m.source.ScanDocs(m.collection, storage.SnapshotTS(math.MaxUint64), func(r storage.DocRecord) error {
			document, err := codec.DecodeBSON(r.Bytes)
			if err != nil {
				return err
			}
			keys, err := i.documentKeys(document)
			if err != nil {
				return err
			}
			ref := DocRef{DocID: uint64(r.DocID), Version: r.Version}
			for _, key := range keys {
				if err = i.checkUnique(key, ref.DocID); err != nil {
					return err
				}
				i.add(key, ref, false)
			}
			return nil
		})
		if err != nil {
			return err
		}
		if versioned {
			i.floor = version
		}

		sort.Strings(i.keys)
	}
	if persist && m.path != "" {
		if err := i.saveSnapshot(version); err != nil {
			return err
		}
	}
	m.indexes[spec.Name] = i
	if persist {
		if err = m.persist(); err != nil {
			delete(m.indexes, spec.Name)
			_ = os.Remove(i.snapshotPath())
			return err
		}
	}
	return nil
}

func (m *Manager) DropIndex(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.texts[name]; ok {
		delete(m.texts, name)
		return m.persist()
	}
	i := m.indexes[name]
	if i == nil {
		return core.Newf(core.KindNotFound, "index %q does not exist", name)
	}
	delete(m.indexes, name)
	if err := m.persist(); err != nil {
		m.indexes[name] = i
		return err
	}
	if m.path != "" {
		_ = os.Remove(i.snapshotPath())
	}
	return nil
}

func (m *Manager) ListIndexes() []IndexSpec {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.list()
}

func (m *Manager) list() []IndexSpec {
	out := make([]IndexSpec, 0, len(m.indexes)+len(m.texts))
	for _, i := range m.indexes {
		out = append(out, cloneSpec(i.spec))
	}
	for _, t := range m.texts {
		out = append(out, cloneSpec(*t.Spec()))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (m *Manager) GetIndex(name string) (Index, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if i, ok := m.indexes[name]; ok {
		return i, true
	}
	if t, ok := m.texts[name]; ok {
		return t, true
	}
	return nil, false
}

// TextIndex returns the named inverted full-text index, if present.
func (m *Manager) TextIndex(name string) (*InvertedIndex, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.texts[name]
	return t, ok
}

// TextIndexes returns all full-text indexes owned by this manager.
func (m *Manager) TextIndexes() []*InvertedIndex {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*InvertedIndex, 0, len(m.texts))
	for _, t := range m.texts {
		out = append(out, t)
	}
	return out
}

func (m *Manager) TTLIndexes() []IndexSpec {
	all := m.ListIndexes()
	out := all[:0]
	for _, s := range all {
		if s.ExpireAfterSecs != nil {
			out = append(out, s)
		}
	}
	return out
}

func (m *Manager) persist() error {
	if m.path == "" {
		return nil
	}
	data, err := json.Marshal(m.list())
	if err != nil {
		return err
	}
	if store, ok := m.source.(interface{ StoreIndexSpecs(string, []byte) error }); ok {
		return store.StoreIndexSpecs(m.collection, data)
	}
	return writeIndexFile(m.path, data)
}

func writeIndexFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".indexes-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	return storage.DefaultVFS.SyncDir(dir)
}

func (i *managedIndex) documentKeys(document core.Document) ([]string, error) {
	if document == nil {
		return nil, nil
	}
	ok, err := i.partial.Match(document)
	if err != nil || !ok {
		return nil, err
	}
	values := make([]core.Value, len(i.paths))
	fanout := -1
	var many []core.Value
	present := false
	for field, path := range i.paths {
		matches := codec.GetPathAll(document, path)
		if len(matches) == 0 {
			values[field] = core.Value{Kind: core.KindNull}
			continue
		}
		present = true
		values[field] = matches[0]
		if i.spec.ExpireAfterSecs != nil && values[field].Kind != core.KindDateTime {
			return nil, nil
		}
		if i.spec.Kind != KindMultikey {
			continue
		}
		if len(matches) == 1 && matches[0].Kind == core.KindArray {
			matches = matches[0].Array
		} else if len(matches) == 1 {
			continue
		}
		if fanout >= 0 {
			return nil, core.Newf(core.KindValidation, "compound index %q has parallel array paths", i.spec.Name)
		}
		fanout, many = field, matches
	}
	if i.spec.Sparse && !present {
		return nil, nil
	}
	if fanout < 0 {
		key, err := EncodeTupleCollation(values, i.dirs, i.collation)
		if err != nil {
			return nil, err
		}
		return []string{string(key.Bytes)}, nil
	}
	if len(many) > maxIndexKeysPerDocument {
		return nil, core.Newf(core.KindOverloaded, "too many keys for index %q", i.spec.Name)
	}
	out := make([]string, 0, len(many))
	seen := make(map[string]bool, len(many))
	for _, value := range many {
		values[fanout] = value
		key, err := EncodeTupleCollation(values, i.dirs, i.collation)
		if err != nil {
			return nil, err
		}
		k := string(key.Bytes)
		if !seen[k] {
			out = append(out, k)
			seen[k] = true
		}
	}
	return out, nil
}

func (i *managedIndex) checkUnique(key string, id uint64) error {
	if i.spec.Unique {
		for _, v := range i.entries[key] {
			if v.removed == 0 && v.ref.DocID != id {
				return core.Newf(core.KindDuplicateKey, "duplicate key in index %q", i.spec.Name)
			}
		}
	}
	return nil
}

func (i *managedIndex) add(key string, ref DocRef, ordered bool) {
	refs, ok := i.entries[key]
	for _, r := range refs {
		if r.ref == ref {
			return
		}
	}
	if !ok && i.spec.Kind != KindHash {
		if ordered {
			i.pending = append(i.pending, key)
			if len(i.pending) >= maxIndexKeysPerDocument {
				i.mergePending()
			} else if len(i.pending) >= 64 {
				i.owner.scheduleMerge()
			}
		} else {
			i.keys = append(i.keys, key)
		}
	}
	i.entries[key] = append(refs, indexVersion{ref: ref})
	i.stats.Entries++
	i.stats.Bytes += uint64(len(key)) + 24
}

func (i *managedIndex) remove(key string, ref DocRef) {
	refs := i.entries[key]
	for j, v := range refs {
		if v.ref.DocID != ref.DocID || v.removed != 0 || v.ref.Version > ref.Version {
			continue
		}
		if ref.Version != 0 {
			refs[j].removed = ref.Version
		} else {
			refs = append(refs[:j], refs[j+1:]...)
			i.stats.Bytes -= uint64(len(key)) + 24
			i.entries[key] = refs
		}
		i.stats.Entries--
		return
	}
}

type indexDelta struct {
	index       *managedIndex
	add, remove []string
}

func (m *Manager) ApplyChange(change doc.DocumentChange, commit func() error) error {
	if change.Collection != m.collection || change.DocID == 0 || commit == nil {
		return core.Newf(core.KindValidation, "invalid index change for %q", change.Collection)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ref := DocRef{DocID: uint64(change.DocID), Version: change.Version}
	var deltas []indexDelta
	var records []wal.IndexOpPayload
	keys := 0
	for _, i := range m.indexes {
		before, err := i.documentKeys(change.Before)
		if err != nil {
			return err
		}
		after, err := i.documentKeys(change.After)
		if err != nil {
			return err
		}
		sort.Strings(before)
		sort.Strings(after)
		delta := indexDelta{index: i}
		for _, key := range before {
			pos := sort.SearchStrings(after, key)
			if pos == len(after) || after[pos] != key {
				delta.remove = append(delta.remove, key)
			}
		}
		for _, key := range after {
			if err = i.checkUnique(key, ref.DocID); err != nil {
				return err
			}
			pos := sort.SearchStrings(before, key)
			if pos == len(before) || before[pos] != key {
				delta.add = append(delta.add, key)
			}
		}
		keys += len(delta.remove) + len(delta.add)
		if keys > maxIndexDeltaKeys {
			return core.Newf(core.KindOverloaded, "index mutation exceeds delta limit")
		}
		if m.WALCommit != nil {
			for _, key := range delta.remove {
				records = append(records, wal.IndexOpPayload{IndexID: i.id, Op: 2, DocID: change.DocID, Version: change.Version, Key: []byte(key)})
			}
			for _, key := range delta.add {
				records = append(records, wal.IndexOpPayload{IndexID: i.id, Op: 1, DocID: change.DocID, Version: change.Version, Key: []byte(key)})
			}
		}
		deltas = append(deltas, delta)
	}
	var err error
	if m.WALCommit != nil {
		err = m.WALCommit(change, records, commit)
	} else {
		err = commit()
	}
	if err != nil {
		return err
	}
	for _, delta := range deltas {
		for _, key := range delta.remove {
			delta.index.remove(key, ref)
		}
		for _, key := range delta.add {
			delta.index.add(key, ref, true)
		}
	}
	for _, ti := range m.texts {
		if change.Before != nil {
			ti.Delete(ref)
		}
		if change.After != nil {
			if terr := ti.AddDocument(ref, change.After); terr != nil {
				return terr
			}
		}
	}
	return nil
}

func (m *Manager) OnInsert(coll string, id core.DocID, document core.Document) error {
	return m.ApplyChange(doc.DocumentChange{Collection: coll, DocID: id, After: document}, func() error { return nil })
}
func (m *Manager) OnUpdate(coll string, id core.DocID, before, after core.Document) error {
	return m.ApplyChange(doc.DocumentChange{Collection: coll, DocID: id, Before: before, After: after}, func() error { return nil })
}
func (m *Manager) OnDelete(coll string, id core.DocID, before core.Document) error {
	return m.ApplyChange(doc.DocumentChange{Collection: coll, DocID: id, Before: before}, func() error { return nil })
}

func (m *Manager) ReplayIndexOp(op wal.IndexOpPayload) error {
	if op.Op != 1 && op.Op != 2 {
		return core.Newf(core.KindCorrupt, "invalid index WAL operation %d", op.Op)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, i := range m.indexes {
		if i.id != op.IndexID {
			continue
		}
		ref := DocRef{DocID: uint64(op.DocID), Version: op.Version}
		if op.Op == 1 {
			i.add(string(op.Key), ref, true)
		} else {
			i.remove(string(op.Key), ref)
		}
		break
	}
	return nil
}

// Rebuild reconstructs all indexes from the source before atomically swapping
// the collection's handles. The caller pins the source while rebuilding.
func (m *Manager) Rebuild() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	replacement := &Manager{collection: m.collection, source: m.source, indexes: make(map[string]*managedIndex)}
	for _, spec := range m.list() {
		if err := replacement.create(spec, false); err != nil {
			return err
		}
	}
	for _, i := range replacement.indexes {
		i.owner = m
	}
	m.indexes = replacement.indexes
	return nil
}

func (i *managedIndex) Spec() *IndexSpec { s := cloneSpec(i.spec); return &s }
func (i *managedIndex) Stats() IndexStats {
	i.owner.mu.RLock()
	defer i.owner.mu.RUnlock()
	st := i.stats
	st.Lookups = i.lookups.Load()
	st.RangeScans = i.rangeScans.Load()
	return st
}
func (i *managedIndex) Insert(k IndexKey, ref DocRef) error {
	i.owner.mu.Lock()
	defer i.owner.mu.Unlock()
	if err := i.checkUnique(string(k.Bytes), ref.DocID); err != nil {
		return err
	}
	i.add(string(k.Bytes), ref, true)
	return nil
}
func (i *managedIndex) Remove(k IndexKey, ref DocRef) error {
	i.owner.mu.Lock()
	defer i.owner.mu.Unlock()
	i.remove(string(k.Bytes), ref)
	return nil
}
func (i *managedIndex) LookupEq(k IndexKey) ([]DocRef, error) {
	var out []DocRef
	err := i.scan(&k, &k, false, math.MaxUint64, func(_ IndexKey, r DocRef) error { out = append(out, r); return nil })
	return out, err
}
func (i *managedIndex) LookupRange(lo, hi *IndexKey) ([]DocRef, error) {
	var out []DocRef
	err := i.scan(lo, hi, false, math.MaxUint64, func(_ IndexKey, r DocRef) error { out = append(out, r); return nil })
	return out, err
}

func (i *managedIndex) ScanRangeAt(lo, hi *IndexKey, reverse bool, snapshot uint64, visit func(IndexKey, DocRef) error) error {
	return i.scan(lo, hi, reverse, snapshot, visit)
}

func (i *managedIndex) scan(lo, hi *IndexKey, reverse bool, snapshot uint64, visit func(IndexKey, DocRef) error) error {
	i.owner.mu.RLock()
	if i.spec.Kind == KindHash || len(i.pending) == 0 {
		// Fast path: no pending merge needed. Take stats counters under the
		// read lock so concurrent readers do not serialize on a write lock.
		if lo != nil && hi != nil && Compare(*lo, *hi) == 0 {
			i.lookups.Add(1)
		} else {
			i.rangeScans.Add(1)
		}
		defer i.owner.mu.RUnlock()
	} else {
		i.owner.mu.RUnlock()
		for {
			i.owner.mu.RLock()
			if i.spec.Kind == KindHash || len(i.pending) == 0 {
				break
			}
			i.owner.mu.RUnlock()
			i.owner.mu.Lock()
			i.mergePending()
			i.owner.mu.Unlock()
		}
		defer i.owner.mu.RUnlock()
	}
	if snapshot < i.floor {
		return core.Newf(core.KindUnsupported, "index %q was built after requested snapshot", i.spec.Name)
	}
	emit := func(key string) error {
		for _, v := range i.entries[key] {
			if v.ref.Version <= snapshot && (v.removed == 0 || v.removed > snapshot) {
				if err := visit(IndexKey{Bytes: []byte(key)}, v.ref); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if i.spec.Kind == KindHash {
		if lo == nil || hi == nil || Compare(*lo, *hi) != 0 {
			return core.Newf(core.KindUnsupported, "hash index requires equality bounds")
		}
		return emit(string(lo.Bytes))
	}
	start, end := 0, len(i.keys)
	if lo != nil {
		start = sort.SearchStrings(i.keys, string(lo.Bytes))
	}
	if hi != nil {
		end = sort.Search(len(i.keys), func(n int) bool { return i.keys[n] > string(hi.Bytes) })
	}
	for n := start; n < end; n++ {
		pos := n
		if reverse {
			pos = end - 1 - (n - start)
		}
		if err := emit(i.keys[pos]); err != nil {
			return err
		}
	}
	return nil
}

type indexDiskEntry struct {
	Key []byte
	Ref DocRef
}
type indexDiskSnapshot struct {
	Spec      IndexSpec
	Watermark uint64
	Entries   []indexDiskEntry
}
type indexDiskEnvelope struct {
	Checksum uint32
	Data     json.RawMessage
}

func (m *Manager) sourceVersion() (uint64, bool, error) {
	if m.source == nil {
		return 0, true, nil
	}
	source, ok := m.source.(interface{ DocVersionHighWater(string) (uint64, error) })
	if !ok {
		return 0, false, nil
	}
	version, err := source.DocVersionHighWater(m.collection)
	return version, true, err
}

func (i *managedIndex) snapshotPath() string {
	return filepath.Join(filepath.Dir(i.owner.path), "index", fmt.Sprintf("%08x.snapshot", i.id))
}

func (i *managedIndex) saveSnapshot(watermark uint64) error {
	state := indexDiskSnapshot{Spec: i.spec, Watermark: watermark}
	for key, versions := range i.entries {
		for _, v := range versions {
			if v.removed == 0 {
				state.Entries = append(state.Entries, indexDiskEntry{Key: []byte(key), Ref: v.ref})
			}
		}
	}
	sort.Slice(state.Entries, func(a, b int) bool {
		left, right := state.Entries[a], state.Entries[b]
		if order := bytes.Compare(left.Key, right.Key); order != 0 {
			return order < 0
		}
		if left.Ref.DocID != right.Ref.DocID {
			return left.Ref.DocID < right.Ref.DocID
		}
		return left.Ref.Version < right.Ref.Version
	})
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	blob, err := json.Marshal(indexDiskEnvelope{Checksum: storage.Checksum(data), Data: data})
	if err != nil {
		return err
	}
	return writeIndexFile(i.snapshotPath(), blob)
}

func (i *managedIndex) loadSnapshot(watermark uint64) bool {
	blob, err := os.ReadFile(i.snapshotPath())
	if err != nil {
		return false
	}
	var envelope indexDiskEnvelope
	if json.Unmarshal(blob, &envelope) != nil || storage.Checksum(envelope.Data) != envelope.Checksum {
		return false
	}
	var state indexDiskSnapshot
	if json.Unmarshal(envelope.Data, &state) != nil || state.Watermark != watermark || !reflect.DeepEqual(state.Spec, i.spec) {
		return false
	}
	for _, entry := range state.Entries {
		if entry.Ref.DocID == 0 || len(entry.Key) == 0 || len(entry.Key) > core.MaxIndexKeyBytes {
			return false
		}
	}
	for _, entry := range state.Entries {
		i.add(string(entry.Key), entry.Ref, false)
	}
	i.floor = watermark
	return true
}

// Checkpoint writes checksummed derived index files. OpenManager rejects stale
// or damaged checkpoints and rebuilds from the authoritative documents.
func (m *Manager) Checkpoint() error {
	if m.path == "" {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	version, versioned, err := m.sourceVersion()
	if err != nil || !versioned {
		return err
	}
	for _, i := range m.indexes {
		if err = i.saveSnapshot(version); err != nil {
			return err
		}
	}
	return nil
}

// Compact drops index versions that cannot be seen by the oldest live
// snapshot. The caller supplies the storage snapshot registry's GC floor.
func (m *Manager) Compact(safe uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, i := range m.indexes {
		i.mergePending()
		i.floor = max(i.floor, safe)
		for key, versions := range i.entries {
			live := versions[:0]
			for _, v := range versions {
				if v.removed != 0 && v.removed <= safe {
					i.stats.Bytes -= uint64(len(key)) + 24
					continue
				}
				live = append(live, v)
			}
			if len(live) == 0 {
				delete(i.entries, key)
			} else {
				i.entries[key] = live
			}
		}
		keys := i.keys[:0]
		for _, k := range i.keys {
			if len(i.entries[k]) != 0 {
				keys = append(keys, k)
			}
		}
		clear(i.keys[len(keys):])
		i.keys = keys
	}
}

// scheduleMerge runs with the manager write lock held. A single bounded task
// flushes all pending ordered keys. Range readers merge on demand if needed.
func (m *Manager) scheduleMerge() {
	if m.mergeScheduled {
		return
	}
	m.mergeScheduled = true
	go func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		for _, i := range m.indexes {
			i.mergePending()
		}
		m.mergeScheduled = false
	}()
}

func (i *managedIndex) mergePending() {
	if len(i.pending) == 0 {
		return
	}
	sort.Strings(i.pending)
	pending, ordered := i.pending, i.keys
	merged := make([]string, 0, len(pending)+len(ordered))
	for len(pending) > 0 && len(ordered) > 0 {
		if pending[0] < ordered[0] {
			merged = append(merged, pending[0])
			pending = pending[1:]
		} else {
			merged = append(merged, ordered[0])
			ordered = ordered[1:]
		}
	}
	merged = append(merged, pending...)
	i.keys = append(merged, ordered...)
	i.pending = nil
}

var _ doc.AtomicIndexHook = (*Manager)(nil)
