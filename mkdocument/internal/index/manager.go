package index

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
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
	mergeScheduled atomic.Bool
}

type managedIndex struct {
	owner     *Manager
	spec      IndexSpec
	id        uint32
	paths     []codec.Path
	dirs      []SortDir
	partial   *doc.Filter
	collation collation.Collation
	// mu protects the mutable index state below. Manager.mu only guards the
	// catalog maps so writes to different collections/indexes proceed in
	// parallel and readers do not serialize behind catalog operations.
	mu         sync.RWMutex
	keys       []string
	pending    []string
	entries    map[string]indexEntry
	reserved   map[string]DocRef
	stats      IndexStats
	lookups    atomic.Uint64
	rangeScans atomic.Uint64
	floor      uint64
	// Low-cardinality distinct field cache for gap-aware range planning and
	// exact distinct() queries. Built lazily on first use, then maintained
	// incrementally by addLocked/removeLocked for as long as cardinality stays
	// below distinctCacheMax and no MVCC removal invalidates the counts.
	distinctInit    []bool
	distinctVals    []map[string]uint32
	distinctOver    []bool
	distinctBuiltAt []uint64
	distinctVersion uint64
}

type indexVersion struct {
	ref     DocRef
	removed uint64
}

// indexEntry keeps the common single-version case inline. Duplicate-key
// versions and the per-key max DocID live in an optional side object so each
// map entry stays compact (24 bytes + pointer) for unique keys.
type indexEntry struct {
	first indexVersion
	extra *indexExtra
}

type indexExtra struct {
	versions []indexVersion
	maxDoc   uint64
}

func (e indexEntry) each(fn func(indexVersion)) {
	if e.first.ref.DocID != 0 {
		fn(e.first)
	}
	if e.extra != nil {
		for _, v := range e.extra.versions {
			fn(v)
		}
	}
}

func (e indexEntry) hasVersions() bool {
	return e.first.ref.DocID != 0 || (e.extra != nil && len(e.extra.versions) > 0)
}

func (e indexEntry) maxDocID() uint64 {
	if e.extra != nil && e.extra.maxDoc > e.first.ref.DocID {
		return e.extra.maxDoc
	}
	return e.first.ref.DocID
}

func (e *indexEntry) noteMaxDoc(id uint64) {
	if id <= e.maxDocID() {
		return
	}
	if e.extra == nil {
		e.extra = &indexExtra{}
	}
	e.extra.maxDoc = id
}

func (i *managedIndex) initDistinctCaches() {
	i.distinctInit = make([]bool, len(i.paths))
	i.distinctVals = make([]map[string]uint32, len(i.paths))
	i.distinctOver = make([]bool, len(i.paths))
	i.distinctBuiltAt = make([]uint64, len(i.paths))
}

const distinctCacheMax = 64

func (i *managedIndex) invalidateDistinctLocked() {
	for field := range i.distinctInit {
		i.distinctOver[field] = true
		i.distinctVals[field] = nil
	}
}

func (i *managedIndex) recordDistinctLocked(key string) {
	for field := 0; field < len(i.distinctInit); field++ {
		if !i.distinctInit[field] || i.distinctOver[field] {
			continue
		}
		m := i.distinctVals[field]
		if m == nil {
			m = make(map[string]uint32, 8)
			i.distinctVals[field] = m
		}
		seg, ok := FieldSegmentString(key, field, i.dirs)
		if !ok {
			continue
		}
		s := string(seg)
		if count := m[s]; count > 0 {
			m[s] = count + 1
			continue
		}
		if len(m) >= distinctCacheMax {
			i.distinctOver[field] = true
			i.distinctVals[field] = nil
			continue
		}
		m[s] = 1
	}
}

func (i *managedIndex) removeDistinctLocked(key string) {
	for field := 0; field < len(i.distinctInit); field++ {
		m := i.distinctVals[field]
		if !i.distinctInit[field] || m == nil {
			continue
		}
		seg, ok := FieldSegmentString(key, field, i.dirs)
		if !ok {
			continue
		}
		s := string(seg)
		if count := m[s]; count > 1 {
			m[s] = count - 1
		} else {
			delete(m, s)
		}
	}
}

// buildDistinctLocked rebuilds the exact distinct-value counts for field from
// entries visible at snapshot. Caller holds i.mu.Lock().
func (i *managedIndex) buildDistinctLocked(field int, snapshot uint64) {
	if field >= len(i.distinctInit) {
		i.initDistinctCaches()
	}
	i.distinctInit[field] = true
	i.distinctOver[field] = false
	i.distinctVals[field] = make(map[string]uint32, 8)
	i.distinctBuiltAt[field] = snapshot
	if snapshot > i.distinctVersion {
		i.distinctVersion = snapshot
	}
	consider := func(key string) {
		if i.distinctOver[field] {
			return
		}
		seg, ok := FieldSegmentString(key, field, i.dirs)
		if !ok {
			return
		}
		s := string(seg)
		if count := i.distinctVals[field][s]; count > 0 {
			i.distinctVals[field][s] = count + 1
			return
		}
		if len(i.distinctVals[field]) >= distinctCacheMax {
			i.distinctOver[field] = true
			i.distinctVals[field] = nil
			return
		}
		i.distinctVals[field][s] = 1
	}
	for key, entry := range i.entries {
		visible := false
		entry.each(func(v indexVersion) {
			if v.ref.Version <= snapshot && (v.removed == 0 || v.removed > snapshot) {
				visible = true
			}
		})
		if visible {
			consider(key)
		}
		if i.distinctOver[field] {
			return
		}
	}
}

func (i *managedIndex) distinctCacheValid(field int, snapshot uint64) bool {
	return field < len(i.distinctInit) && i.distinctInit[field] &&
		!i.distinctOver[field] && i.distinctVals[field] != nil &&
		snapshot >= i.distinctBuiltAt[field] && snapshot <= i.distinctVersion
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
	if err = m.openExisting(specs); err != nil {
		return nil, err
	}
	return m, nil
}

// openExisting loads persisted index snapshots and rebuilds all missing or
// stale indexes (text indexes always rebuild) in a single document scan.
func (m *Manager) openExisting(specs []IndexSpec) error {
	version, versioned, err := m.sourceVersion()
	if err != nil {
		return err
	}
	var pendingIdx []*managedIndex
	var pendingTexts []*InvertedIndex
	for _, spec := range specs {
		if err := spec.Validate(m.list()...); err != nil {
			return err
		}
		if spec.Kind == KindText {
			ti, err := NewInvertedIndex(spec)
			if err != nil {
				return err
			}
			m.texts[spec.Name] = ti
			pendingTexts = append(pendingTexts, ti)
			continue
		}
		if spec.Kind != KindBTree && spec.Kind != KindMultikey && spec.Kind != KindHash && spec.Kind != KindBitmap {
			return core.Newf(core.KindUnsupported, "managed index type %d is unavailable", spec.Kind)
		}
		cloned := cloneSpec(spec)
		hash := fnv.New32a()
		_, _ = hash.Write([]byte(cloned.Name))
		i := &managedIndex{owner: m, spec: cloned, id: hash.Sum32(), entries: make(map[string]indexEntry), reserved: make(map[string]DocRef)}
		for _, other := range m.indexes {
			if i.id == other.id {
				return core.Newf(core.KindConflict, "index identifier collision for %q", cloned.Name)
			}
		}
		for _, field := range cloned.Keys {
			path, _ := codec.ParsePath(field.Path)
			i.paths = append(i.paths, path)
			i.dirs = append(i.dirs, field.Dir)
		}
		i.initDistinctCaches()
		if i.collation, err = cloned.keyCollation(); err != nil {
			return err
		}
		if i.partial, err = doc.ParseFilter(cloned.PartialFilter); err != nil {
			return err
		}
		if len(m.indexes) >= maxManagedIndexes {
			return core.Newf(core.KindOverloaded, "collection index limit exceeded")
		}
		m.indexes[cloned.Name] = i
		if m.path != "" && versioned && i.loadSnapshot(version) {
			continue
		}
		pendingIdx = append(pendingIdx, i)
	}
	if m.source == nil || (len(pendingIdx) == 0 && len(pendingTexts) == 0) {
		return nil
	}
	err = m.source.ScanDocs(m.collection, storage.SnapshotTS(math.MaxUint64), func(r storage.DocRecord) error {
		document, derr := codec.DecodeBSON(r.Bytes)
		if derr != nil {
			return derr
		}
		ref := DocRef{DocID: uint64(r.DocID), Version: r.Version}
		for _, i := range pendingIdx {
			keys, kerr := i.documentKeys(document)
			if kerr != nil {
				return kerr
			}
			for _, key := range keys {
				if uerr := i.checkUniqueLocked(key, ref.DocID); uerr != nil {
					return uerr
				}
				i.addLocked(key, ref, false)
			}
		}
		for _, ti := range pendingTexts {
			if terr := ti.AddDocument(ref, document); terr != nil {
				return terr
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, i := range pendingIdx {
		if versioned {
			i.floor = version
		}
		sort.Strings(i.keys)
	}
	return nil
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
	i := &managedIndex{owner: m, spec: spec, id: hash.Sum32(), entries: make(map[string]indexEntry), reserved: make(map[string]DocRef)}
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
	i.initDistinctCaches()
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
				if err = i.checkUniqueLocked(key, ref.DocID); err != nil {
					return err
				}
				i.addLocked(key, ref, false)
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
	var inline [8]core.Value
	var values []core.Value
	if len(i.paths) <= len(inline) {
		values = inline[:len(i.paths)]
	} else {
		values = make([]core.Value, len(i.paths))
	}
	fanout := -1
	var many []core.Value
	present := false
	for field, path := range i.paths {
		if len(path.Segments) == 1 && !path.Wildcard {
			v, found := codec.Get(document, path.Segments[0].Raw)
			if !found {
				values[field] = core.Value{Kind: core.KindNull}
				continue
			}
			present = true
			values[field] = v
			if i.spec.ExpireAfterSecs != nil && v.Kind != core.KindDateTime {
				return nil, nil
			}
			if i.spec.Kind == KindHash {
				continue
			}
			if v.Kind == core.KindArray {
				if fanout >= 0 {
					return nil, core.Newf(core.KindValidation, "compound index %q has parallel array paths", i.spec.Name)
				}
				fanout, many = field, v.Array
			}
			continue
		}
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
		// Arrays are indexed multikey-style for ordered indexes, matching
		// MongoDB's automatic multikey behavior even when the spec did not set
		// an explicit multikey kind.
		if i.spec.Kind == KindHash {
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

func (i *managedIndex) checkUniqueLocked(key string, id uint64) error {
	if i.spec.Unique {
		e := i.entries[key]
		dup := false
		e.each(func(v indexVersion) {
			if v.removed == 0 && v.ref.DocID != id {
				dup = true
			}
		})
		if dup {
			return core.Newf(core.KindDuplicateKey, "duplicate key in index %q", i.spec.Name)
		}
	}
	return nil
}

// addLocked inserts an index entry. It returns true when the pending key list
// reached the background merge threshold.
func (i *managedIndex) addLocked(key string, ref DocRef, ordered bool) bool {
	entry, exists := i.entries[key]
	if exists {
		// Fast path: new DocIDs are larger than every version already stored
		// for this key, so no duplicate version can exist. Only out-of-order
		// or replay/update additions need a full version scan.
		if ref.DocID <= entry.maxDocID() {
			dup := false
			entry.each(func(r indexVersion) {
				if r.ref == ref {
					dup = true
				}
			})
			if dup {
				return false
			}
		}
		entry.noteMaxDoc(ref.DocID)
	}
	emptyMarker := exists && !entry.hasVersions()
	needMerge := false
	if !exists || emptyMarker {
		i.recordDistinctLocked(key)
		if i.spec.Kind != KindHash {
			if ordered {
				i.pending = append(i.pending, key)
				threshold := max(4096, len(i.keys)/16)
				if len(i.pending) >= threshold {
					needMerge = true
				}
			} else {
				i.keys = append(i.keys, key)
			}
		}
	}
	if !exists || emptyMarker {
		entry.first = indexVersion{ref: ref}
		entry.noteMaxDoc(ref.DocID)
	} else if entry.first.ref.DocID == 0 {
		entry.first = indexVersion{ref: ref}
		entry.noteMaxDoc(ref.DocID)
	} else {
		if entry.extra == nil {
			entry.extra = &indexExtra{}
		}
		entry.extra.versions = append(entry.extra.versions, indexVersion{ref: ref})
		if ref.DocID > entry.extra.maxDoc {
			entry.extra.maxDoc = ref.DocID
		}
	}
	i.entries[key] = entry
	i.stats.Entries++
	i.stats.Bytes += uint64(len(key)) + 24
	return needMerge
}

// removeLocked removes ref from key. It returns true when an MVCC removal
// marker was written (the old version remains visible to older snapshots),
// which invalidates exact distinct-value counts.
func (i *managedIndex) removeLocked(key string, ref DocRef) bool {
	entry, ok := i.entries[key]
	if !ok {
		return false
	}
	mvcc := false
	removeFrom := func(v *indexVersion) bool {
		if v.ref.DocID != ref.DocID || v.removed != 0 || v.ref.Version > ref.Version {
			return false
		}
		if ref.Version != 0 {
			v.removed = ref.Version
			mvcc = true
			return true
		}
		*v = indexVersion{}
		i.stats.Bytes -= uint64(len(key)) + 24
		return true
	}
	if removeFrom(&entry.first) {
		i.stats.Entries--
		i.entries[key] = entry
		if !mvcc {
			i.removeDistinctLocked(key)
		}
		return mvcc
	}
	if entry.extra != nil {
		for j := range entry.extra.versions {
			if removeFrom(&entry.extra.versions[j]) {
				// Compact empty slots in extra by swapping tail if zero marker.
				if entry.extra.versions[j].ref.DocID == 0 {
					entry.extra.versions[j] = entry.extra.versions[len(entry.extra.versions)-1]
					entry.extra.versions = entry.extra.versions[:len(entry.extra.versions)-1]
				}
				i.stats.Entries--
				i.entries[key] = entry
				if !mvcc {
					i.removeDistinctLocked(key)
				}
				return mvcc
			}
		}
	}
	return false
}

type indexDelta struct {
	index       *managedIndex
	add, remove []string
}

func (m *Manager) ApplyChange(change doc.DocumentChange, commit func() error) error {
	if change.Collection != m.collection || change.DocID == 0 || commit == nil {
		return core.Newf(core.KindValidation, "invalid index change for %q", change.Collection)
	}
	m.mu.RLock()
	indexes := make([]*managedIndex, 0, len(m.indexes))
	for _, i := range m.indexes {
		indexes = append(indexes, i)
	}
	texts := make([]*InvertedIndex, 0, len(m.texts))
	for _, ti := range m.texts {
		texts = append(texts, ti)
	}
	m.mu.RUnlock()

	ref := DocRef{DocID: uint64(change.DocID), Version: change.Version}
	var deltas []indexDelta
	var records []wal.IndexOpPayload
	keys := 0
	dirty := change.DirtyPaths
	// Compute keys outside all index locks; documentKeys only depends on the
	// immutable spec and the input documents. Updates carry the modified field
	// paths so indexes whose key paths were untouched skip key extraction.
	for _, i := range indexes {
		if dirty != nil && i.spec.PartialFilter == "" && !anyPathOverlaps(dirty, i.paths) {
			deltas = append(deltas, indexDelta{index: i})
			continue
		}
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

	// Preflight and reserve unique keys before commit. Reservations are held
	// across the commit closure so two concurrent writers cannot both pass
	// the preflight for the same unique key.
	var reserved []*managedIndex
	var reservedKeys []string
	release := func() {
		for n := len(reserved) - 1; n >= 0; n-- {
			idx := reserved[n]
			idx.mu.Lock()
			for _, k := range reservedKeysFor(deltas, idx) {
				if r, ok := idx.reserved[k]; ok && r.DocID == ref.DocID {
					delete(idx.reserved, k)
				}
			}
			idx.mu.Unlock()
		}
	}
	for _, delta := range deltas {
		idx := delta.index
		if !idx.spec.Unique || len(delta.add) == 0 {
			continue
		}
		idx.mu.Lock()
		for _, key := range delta.add {
			if err := idx.checkUniqueLocked(key, ref.DocID); err != nil {
				idx.mu.Unlock()
				release()
				return err
			}
			if other, ok := idx.reserved[key]; ok && other.DocID != ref.DocID {
				idx.mu.Unlock()
				release()
				return core.Newf(core.KindDuplicateKey, "duplicate key in index %q", idx.spec.Name)
			}
		}
		for _, key := range delta.add {
			idx.reserved[key] = ref
		}
		idx.mu.Unlock()
		reserved = append(reserved, idx)
		reservedKeys = append(reservedKeys, delta.add...)
	}
	_ = reservedKeys
	defer release()

	var err error
	if m.WALCommit != nil {
		err = m.WALCommit(change, records, commit)
	} else {
		err = commit()
	}
	if err != nil {
		return err
	}
	mergeNeeded := false
	for _, delta := range deltas {
		idx := delta.index
		idx.mu.Lock()
		invalidate := false
		for _, key := range delta.remove {
			if idx.removeLocked(key, ref) {
				invalidate = true
			}
		}
		for _, key := range delta.add {
			if idx.addLocked(key, ref, true) {
				mergeNeeded = true
			}
		}
		if invalidate {
			idx.invalidateDistinctLocked()
		}
		if change.Version > idx.distinctVersion {
			idx.distinctVersion = change.Version
		}
		idx.mu.Unlock()
	}
	for _, ti := range texts {
		if change.Before != nil && change.After != nil {
			if dirty != nil && !textIndexTouched(ti, dirty) {
				continue
			}
			if ti.TextUnchanged(change.Before, change.After) {
				continue
			}
		}
		if change.Before != nil {
			ti.Delete(ref)
		}
		if change.After != nil {
			if terr := ti.AddDocument(ref, change.After); terr != nil {
				return terr
			}
		}
	}
	if mergeNeeded {
		m.scheduleMerge()
	}
	return nil
}

func anyPathOverlaps(dirty []codec.Path, idxPaths []codec.Path) bool {
	if len(idxPaths) == 0 {
		return true
	}
	for _, d := range dirty {
		for _, p := range idxPaths {
			if pathsOverlap(d, p) {
				return true
			}
		}
	}
	return false
}

func pathsOverlap(a, b codec.Path) bool {
	if a.Wildcard || b.Wildcard {
		return true
	}
	n := min(len(a.Segments), len(b.Segments))
	if n == 0 {
		return true
	}
	for i := 0; i < n; i++ {
		if a.Segments[i].Raw != b.Segments[i].Raw {
			return false
		}
	}
	return true
}

var textLanguagePath = codec.Path{Segments: []codec.Segment{{Raw: "language"}}}

func textIndexTouched(ti *InvertedIndex, dirty []codec.Path) bool {
	return anyPathOverlaps(dirty, append(append([]codec.Path(nil), ti.paths...), textLanguagePath))
}

// reservedKeysFor collects the added keys of delta for idx (used to release
// reservations). The delta list is small; a linear scan avoids extra maps.
func reservedKeysFor(deltas []indexDelta, idx *managedIndex) []string {
	for _, d := range deltas {
		if d.index == idx {
			return d.add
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

// DistinctIndexValues returns the unique values stored for one key field of a
// named index at the given snapshot.
func (m *Manager) DistinctIndexValues(name string, field int, snapshot uint64) ([]core.Value, error) {
	m.mu.RLock()
	idx := m.indexes[name]
	m.mu.RUnlock()
	if idx == nil {
		return nil, core.Newf(core.KindNotFound, "index %q does not exist", name)
	}
	if field < 0 || field >= len(idx.paths) {
		return nil, core.Newf(core.KindValidation, "index field %d out of range", field)
	}
	idx.mu.RLock()
	if snapshot < idx.floor {
		idx.mu.RUnlock()
		return nil, core.Newf(core.KindUnsupported, "index %q was built after requested snapshot", idx.spec.Name)
	}
	var raws []string
	if idx.distinctCacheValid(field, snapshot) {
		raws = make([]string, 0, len(idx.distinctVals[field]))
		for raw := range idx.distinctVals[field] {
			raws = append(raws, raw)
		}
		idx.mu.RUnlock()
	} else {
		unique := make(map[string]struct{})
		for key, entry := range idx.entries {
			visible := false
			entry.each(func(v indexVersion) {
				if v.ref.Version <= snapshot && (v.removed == 0 || v.removed > snapshot) {
					visible = true
				}
			})
			if !visible {
				continue
			}
			seg, ok := FieldSegmentString(key, field, idx.dirs)
			if !ok {
				continue
			}
			if _, seen := unique[string(seg)]; !seen {
				unique[string(seg)] = struct{}{}
			}
		}
		raws = make([]string, 0, len(unique))
		for raw := range unique {
			raws = append(raws, raw)
		}
		idx.mu.RUnlock()
		if len(raws) <= distinctCacheMax {
			idx.mu.Lock()
			if !idx.distinctCacheValid(field, snapshot) {
				idx.buildDistinctLocked(field, snapshot)
			}
			idx.mu.Unlock()
		}
	}
	out := make([]core.Value, 0, len(raws))
	dirs := []SortDir{idx.dirs[field]}
	for _, raw := range raws {
		vals, err := (IndexKey{Bytes: []byte(raw)}).Decode(dirs)
		if err != nil || len(vals) != 1 {
			continue
		}
		out = append(out, vals[0])
	}
	sort.Slice(out, func(i, j int) bool { return core.CompareBSON(out[i], out[j]) < 0 })
	return out, nil
}

// DistinctFieldValuesInRange returns up to maxValues distinct values of one
// index field among entries whose full key lies in [lo, hi]. It scans the
// ordered key list (not the whole entry map) and reports ok=false when the
// cardinality exceeds maxValues so callers can fall back to a wide scan.
func (m *Manager) DistinctFieldValuesInRange(name string, field int, lo, hi []byte, snapshot uint64, maxValues int) ([]core.Value, bool, error) {
	m.mu.RLock()
	idx := m.indexes[name]
	m.mu.RUnlock()
	if idx == nil {
		return nil, false, core.Newf(core.KindNotFound, "index %q does not exist", name)
	}
	if field < 0 || field >= len(idx.paths) {
		return nil, false, core.Newf(core.KindValidation, "index field %d out of range", field)
	}
	if maxValues <= 0 {
		maxValues = distinctCacheMax
	}
	idx.mu.Lock()
	if snapshot < idx.floor {
		idx.mu.Unlock()
		return nil, false, core.Newf(core.KindUnsupported, "index %q was built after requested snapshot", idx.spec.Name)
	}
	if !idx.distinctCacheValid(field, snapshot) {
		idx.buildDistinctLocked(field, snapshot)
	}
	over := idx.distinctOver[field]
	valsMap := idx.distinctVals[field]
	if !over && len(valsMap) > maxValues {
		over = true
	}
	if over {
		idx.mu.Unlock()
		return nil, false, nil
	}
	raws := make([]string, 0, len(valsMap))
	for raw := range valsMap {
		raws = append(raws, raw)
	}
	dirs := []SortDir{idx.dirs[field]}
	idx.mu.Unlock()
	out := make([]core.Value, 0, len(raws))
	for _, raw := range raws {
		vals, err := (IndexKey{Bytes: []byte(raw)}).Decode(dirs)
		if err != nil || len(vals) != 1 {
			continue
		}
		out = append(out, vals[0])
	}
	sort.Slice(out, func(a, b int) bool { return core.CompareBSON(out[a], out[b]) < 0 })
	return out, true, nil
}

// DistinctFieldValuesForDocIDs returns distinct values of field among visible
// index entries whose DocID is in allowed. It walks the entry map directly
// without decoding full key tuples or materializing SecondaryDocEntry slices,
// and reports ok=false when cardinality exceeds maxValues.
func (m *Manager) DistinctFieldValuesForDocIDs(name string, field int, allowed map[uint64]struct{}, snapshot uint64, maxValues int) ([]core.Value, bool, error) {
	m.mu.RLock()
	idx := m.indexes[name]
	m.mu.RUnlock()
	if idx == nil {
		return nil, false, core.Newf(core.KindNotFound, "index %q does not exist", name)
	}
	if field < 0 || field >= len(idx.paths) {
		return nil, false, core.Newf(core.KindValidation, "index field %d out of range", field)
	}
	if maxValues <= 0 {
		maxValues = distinctCacheMax * 4
	}
	idx.mu.RLock()
	if snapshot < idx.floor {
		idx.mu.RUnlock()
		return nil, false, core.Newf(core.KindUnsupported, "index %q was built after requested snapshot", idx.spec.Name)
	}
	raws := make(map[string]struct{}, 16)
	for key, entry := range idx.entries {
		visible := false
		entry.each(func(v indexVersion) {
			if v.ref.DocID == 0 {
				return
			}
			if _, ok := allowed[v.ref.DocID]; ok && v.ref.Version <= snapshot && (v.removed == 0 || v.removed > snapshot) {
				visible = true
			}
		})
		if !visible {
			continue
		}
		seg, ok := FieldSegmentString(key, field, idx.dirs)
		if !ok {
			continue
		}
		s := string(seg)
		if _, seen := raws[s]; !seen {
			if len(raws) >= maxValues {
				idx.mu.RUnlock()
				return nil, false, nil
			}
			raws[s] = struct{}{}
		}
	}
	dirs := []SortDir{idx.dirs[field]}
	idx.mu.RUnlock()
	out := make([]core.Value, 0, len(raws))
	for raw := range raws {
		vals, err := (IndexKey{Bytes: []byte(raw)}).Decode(dirs)
		if err != nil || len(vals) != 1 {
			continue
		}
		out = append(out, vals[0])
	}
	sort.Slice(out, func(a, b int) bool { return core.CompareBSON(out[a], out[b]) < 0 })
	return out, true, nil
}

var errStreamStop = errors.New("index range stream stopped")

// ForEachIndexRangeEntry streams visible entries in [lo, hi] to visit without
// materializing a []SecondaryDocEntry or decoding full key tuples. Returning
// false from visit stops iteration cleanly.
func (m *Manager) ForEachIndexRangeEntry(name string, lo, hi *IndexKey, snapshot uint64, visit func(IndexKey, DocRef) (bool, error)) error {
	m.mu.RLock()
	idx := m.indexes[name]
	m.mu.RUnlock()
	if idx == nil {
		return core.Newf(core.KindNotFound, "index %q does not exist", name)
	}
	err := idx.ScanRangeAt(lo, hi, false, snapshot, func(k IndexKey, r DocRef) error {
		ok, verr := visit(k, r)
		if verr != nil {
			return verr
		}
		if !ok {
			return errStreamStop
		}
		return nil
	})
	if errors.Is(err, errStreamStop) {
		return nil
	}
	return err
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
		i.mu.Lock()
		if op.Op == 1 {
			i.addLocked(string(op.Key), ref, true)
		} else {
			i.removeLocked(string(op.Key), ref)
		}
		i.mu.Unlock()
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
	i.mu.RLock()
	st := i.stats
	i.mu.RUnlock()
	st.Lookups = i.lookups.Load()
	st.RangeScans = i.rangeScans.Load()
	return st
}
func (i *managedIndex) Insert(k IndexKey, ref DocRef) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if err := i.checkUniqueLocked(string(k.Bytes), ref.DocID); err != nil {
		return err
	}
	mergeNeeded := i.addLocked(string(k.Bytes), ref, true)
	if mergeNeeded {
		i.owner.scheduleMerge()
	}
	return nil
}
func (i *managedIndex) Remove(k IndexKey, ref DocRef) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.removeLocked(string(k.Bytes), ref)
	return nil
}

// ScanRangeLimitAt streams visible entries in range order and stops as soon as
// visit returns false. Unlike ScanRangeAt it does not materialize every hit in
// memory, which makes index-ordered LIMIT queries proportional to the limit
// rather than the full candidate range.
func (i *managedIndex) ScanRangeLimitAt(lo, hi *IndexKey, reverse bool, snapshot uint64, visit func(IndexKey, DocRef) (bool, error)) error {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if lo != nil && hi != nil && Compare(*lo, *hi) == 0 {
		i.lookups.Add(1)
	} else {
		i.rangeScans.Add(1)
	}
	if snapshot < i.floor {
		return core.Newf(core.KindUnsupported, "index %q was built after requested snapshot", i.spec.Name)
	}
	if i.spec.Kind == KindHash {
		if lo == nil || hi == nil || Compare(*lo, *hi) != 0 {
			return core.Newf(core.KindUnsupported, "hash index requires equality bounds")
		}
		key := string(lo.Bytes)
		entry, ok := i.entries[key]
		if !ok {
			return nil
		}
		var stop bool
		var verr error
		entry.each(func(v indexVersion) {
			if stop || verr != nil {
				return
			}
			if v.ref.Version <= snapshot && (v.removed == 0 || v.removed > snapshot) {
				var keep bool
				keep, verr = visit(IndexKey{Bytes: []byte(key)}, v.ref)
				if !keep {
					stop = true
				}
			}
		})
		return verr
	}
	proc := func(key string) (bool, error) {
		entry, ok := i.entries[key]
		if !ok {
			return true, nil
		}
		var stop bool
		var verr error
		entry.each(func(v indexVersion) {
			if stop || verr != nil {
				return
			}
			if v.ref.Version <= snapshot && (v.removed == 0 || v.removed > snapshot) {
				keep, err := visit(IndexKey{Bytes: []byte(key)}, v.ref)
				if err != nil {
					verr = err
					return
				}
				if !keep {
					stop = true
				}
			}
		})
		return !stop, verr
	}
	var pending []string
	if len(i.pending) > 0 {
		pending = append([]string(nil), i.pending...)
		sort.Strings(pending)
	}
	keys := i.keys
	ks, ke := 0, len(keys)
	if lo != nil {
		ks = sort.SearchStrings(keys, string(lo.Bytes))
	}
	if hi != nil {
		ke = sort.Search(len(keys), func(n int) bool { return keys[n] > string(hi.Bytes) })
	}
	ps, pe := 0, len(pending)
	if lo != nil {
		ps = sort.SearchStrings(pending, string(lo.Bytes))
	}
	if hi != nil {
		pe = sort.Search(len(pending), func(n int) bool { return pending[n] > string(hi.Bytes) })
	}
	if !reverse {
		ki, pi := ks, ps
		for ki < ke || pi < pe {
			var key string
			if pi >= pe || (ki < ke && keys[ki] < pending[pi]) {
				key = keys[ki]
				ki++
			} else if ki >= ke || pending[pi] < keys[ki] {
				key = pending[pi]
				pi++
			} else {
				key = keys[ki]
				ki++
				pi++
			}
			keep, err := proc(key)
			if err != nil || !keep {
				return err
			}
		}
	} else {
		ki, pi := ke-1, pe-1
		for ki >= ks || pi >= ps {
			var key string
			if pi < ps || (ki >= ks && keys[ki] > pending[pi]) {
				key = keys[ki]
				ki--
			} else if ki < ks || pending[pi] > keys[ki] {
				key = pending[pi]
				pi--
			} else {
				key = keys[ki]
				ki--
				pi--
			}
			keep, err := proc(key)
			if err != nil || !keep {
				return err
			}
		}
	}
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

type scanHit struct {
	key string
	ref DocRef
}

func (i *managedIndex) scan(lo, hi *IndexKey, reverse bool, snapshot uint64, visit func(IndexKey, DocRef) error) error {
	// Collect visible entries under the read lock, then invoke the visitor
	// outside the lock so expensive decoding/callbacks never stall writers.
	i.mu.RLock()
	if lo != nil && hi != nil && Compare(*lo, *hi) == 0 {
		i.lookups.Add(1)
	} else {
		i.rangeScans.Add(1)
	}
	if snapshot < i.floor {
		i.mu.RUnlock()
		return core.Newf(core.KindUnsupported, "index %q was built after requested snapshot", i.spec.Name)
	}
	var hits []scanHit
	appendKey := func(key string) {
		i.entries[key].each(func(v indexVersion) {
			if v.ref.Version <= snapshot && (v.removed == 0 || v.removed > snapshot) {
				hits = append(hits, scanHit{key: key, ref: v.ref})
			}
		})
	}
	if i.spec.Kind == KindHash {
		if lo == nil || hi == nil || Compare(*lo, *hi) != 0 {
			i.mu.RUnlock()
			return core.Newf(core.KindUnsupported, "hash index requires equality bounds")
		}
		appendKey(string(lo.Bytes))
		i.mu.RUnlock()
	} else {
		var pending []string
		if len(i.pending) > 0 {
			pending = append([]string(nil), i.pending...)
			sort.Strings(pending)
		}
		keys := i.keys
		// Range indices in keys and pending.
		ks, ke := 0, len(keys)
		if lo != nil {
			ks = sort.SearchStrings(keys, string(lo.Bytes))
		}
		if hi != nil {
			ke = sort.Search(len(keys), func(n int) bool { return keys[n] > string(hi.Bytes) })
		}
		ps, pe := 0, len(pending)
		if lo != nil {
			ps = sort.SearchStrings(pending, string(lo.Bytes))
		}
		if hi != nil {
			pe = sort.Search(len(pending), func(n int) bool { return pending[n] > string(hi.Bytes) })
		}
		if !reverse {
			ki, pi := ks, ps
			for ki < ke || pi < pe {
				if pi >= pe || (ki < ke && keys[ki] < pending[pi]) {
					appendKey(keys[ki])
					ki++
				} else if ki >= ke || pending[pi] < keys[ki] {
					appendKey(pending[pi])
					pi++
				} else {
					appendKey(keys[ki])
					ki++
					pi++
				}
			}
		} else {
			ki, pi := ke-1, pe-1
			for ki >= ks || pi >= ps {
				if pi < ps || (ki >= ks && keys[ki] > pending[pi]) {
					appendKey(keys[ki])
					ki--
				} else if ki < ks || pending[pi] > keys[ki] {
					appendKey(pending[pi])
					pi--
				} else {
					appendKey(keys[ki])
					ki--
					pi--
				}
			}
		}
		i.mu.RUnlock()
	}
	for _, h := range hits {
		if err := visit(IndexKey{Bytes: []byte(h.key)}, h.ref); err != nil {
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

var indexSnapshotGzipMagic = [8]byte{'M', 'K', 'D', 'I', 'X', 'G', 'Z', '1'}

func encodeIndexSnapshotBlob(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	buf.Grow(len(data) / 4)
	zw, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return nil, err
	}
	if _, err := zw.Write(data); err != nil {
		_ = zw.Close()
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	blob := make([]byte, 0, len(indexSnapshotGzipMagic)+4+buf.Len())
	blob = append(blob, indexSnapshotGzipMagic[:]...)
	var sum [4]byte
	binary.LittleEndian.PutUint32(sum[:], storage.Checksum(data))
	blob = append(blob, sum[:]...)
	blob = append(blob, buf.Bytes()...)
	return blob, nil
}

func decodeIndexSnapshotBlob(blob []byte) ([]byte, bool) {
	if len(blob) < len(indexSnapshotGzipMagic)+4 || !bytes.Equal(blob[:len(indexSnapshotGzipMagic)], indexSnapshotGzipMagic[:]) {
		return nil, false
	}
	want := binary.LittleEndian.Uint32(blob[len(indexSnapshotGzipMagic) : len(indexSnapshotGzipMagic)+4])
	zr, err := gzip.NewReader(bytes.NewReader(blob[len(indexSnapshotGzipMagic)+4:]))
	if err != nil {
		return nil, false
	}
	data, err := io.ReadAll(io.LimitReader(zr, int64(core.MaxIndexKeyBytes)*1_000_000))
	cerr := zr.Close()
	if err != nil || cerr != nil || storage.Checksum(data) != want {
		return nil, false
	}
	return data, true
}

func (i *managedIndex) saveSnapshot(watermark uint64) error {
	state := indexDiskSnapshot{Spec: i.spec, Watermark: watermark}
	i.mu.RLock()
	for key, entry := range i.entries {
		entry.each(func(v indexVersion) {
			if v.removed == 0 {
				state.Entries = append(state.Entries, indexDiskEntry{Key: []byte(key), Ref: v.ref})
			}
		})
	}
	i.mu.RUnlock()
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
	blob, err := encodeIndexSnapshotBlob(data)
	if err != nil {
		return err
	}
	return writeIndexFile(i.snapshotPath(), blob)
}

// VerifySnapshotBlob validates a checksummed compressed (or legacy JSON)
// index snapshot file used by offline doctor/restore checks.
func VerifySnapshotBlob(blob []byte) error {
	if data, ok := decodeIndexSnapshotBlob(blob); ok {
		if !json.Valid(data) {
			return core.Newf(core.KindCorrupt, "snapshot payload is not valid JSON")
		}
		return nil
	}
	var env indexDiskEnvelope
	if err := json.Unmarshal(blob, &env); err != nil {
		return err
	}
	if len(env.Data) == 0 {
		return core.Newf(core.KindCorrupt, "snapshot payload is empty")
	}
	if storage.Checksum(env.Data) != env.Checksum {
		return core.Newf(core.KindCorrupt, "snapshot checksum mismatch")
	}
	return nil
}

func (i *managedIndex) loadSnapshot(watermark uint64) bool {
	blob, err := os.ReadFile(i.snapshotPath())
	if err != nil {
		return false
	}
	var data []byte
	if decoded, ok := decodeIndexSnapshotBlob(blob); ok {
		data = decoded
	} else {
		// Backward compatibility with uncompressed JSON-envelope snapshots.
		var envelope indexDiskEnvelope
		if json.Unmarshal(blob, &envelope) != nil || storage.Checksum(envelope.Data) != envelope.Checksum {
			return false
		}
		data = envelope.Data
	}
	var state indexDiskSnapshot
	if json.Unmarshal(data, &state) != nil || state.Watermark != watermark || !reflect.DeepEqual(state.Spec, i.spec) {
		return false
	}
	for _, entry := range state.Entries {
		if entry.Ref.DocID == 0 || len(entry.Key) == 0 || len(entry.Key) > core.MaxIndexKeyBytes {
			return false
		}
	}
	for _, entry := range state.Entries {
		i.addLocked(string(entry.Key), entry.Ref, false)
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
	version, versioned, err := m.sourceVersion()
	if err != nil || !versioned {
		return err
	}
	m.mu.RLock()
	indexes := make([]*managedIndex, 0, len(m.indexes))
	for _, i := range m.indexes {
		indexes = append(indexes, i)
	}
	m.mu.RUnlock()
	for _, i := range indexes {
		if err = i.saveSnapshot(version); err != nil {
			return err
		}
	}
	return nil
}

// Compact drops index versions that cannot be seen by the oldest live
// snapshot. The caller supplies the storage snapshot registry's GC floor.
func (m *Manager) Compact(safe uint64) {
	m.mu.RLock()
	indexes := make([]*managedIndex, 0, len(m.indexes))
	for _, i := range m.indexes {
		indexes = append(indexes, i)
	}
	m.mu.RUnlock()
	for _, i := range indexes {
		i.mu.Lock()
		i.mergePending()
		i.floor = max(i.floor, safe)
		for key, entry := range i.entries {
			var live []indexVersion
			entry.each(func(v indexVersion) {
				if v.removed != 0 && v.removed <= safe {
					i.stats.Bytes -= uint64(len(key)) + 24
					return
				}
				live = append(live, v)
			})
			if len(live) == 0 {
				delete(i.entries, key)
			} else {
				ne := indexEntry{first: live[0]}
				var maxDoc uint64
				for _, v := range live {
					if v.ref.DocID > maxDoc {
						maxDoc = v.ref.DocID
					}
				}
				if len(live) > 1 {
					ne.extra = &indexExtra{versions: append([]indexVersion(nil), live[1:]...), maxDoc: maxDoc}
				} else if maxDoc > ne.first.ref.DocID {
					ne.extra = &indexExtra{maxDoc: maxDoc}
				}
				i.entries[key] = ne
			}
		}
		keys := i.keys[:0]
		for _, k := range i.keys {
			if e, ok := i.entries[k]; ok && e.hasVersions() {
				keys = append(keys, k)
			}
		}
		clear(i.keys[len(keys):])
		i.keys = keys
		i.mu.Unlock()
	}
}

// scheduleMerge launches a bounded background task to flush pending ordered
// keys. Range readers also merge on demand when they observe pending keys.
func (m *Manager) scheduleMerge() {
	if !m.mergeScheduled.CompareAndSwap(false, true) {
		return
	}
	go func() {
		m.mu.RLock()
		indexes := make([]*managedIndex, 0, len(m.indexes))
		for _, i := range m.indexes {
			indexes = append(indexes, i)
		}
		m.mu.RUnlock()
		for _, i := range indexes {
			i.mu.Lock()
			i.mergePending()
			i.mu.Unlock()
		}
		m.mergeScheduled.Store(false)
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
