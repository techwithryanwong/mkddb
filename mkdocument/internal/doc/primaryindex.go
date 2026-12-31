package doc

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// PrimaryIndex maps the user-facing `_id` value to the stable logical DocID.
type PrimaryIndex interface {
	LookupID(id core.Value) (docID core.DocID, ok bool, err error)
	Insert(id core.Value, docID core.DocID) error
	Delete(id core.Value) error
}

// primaryEntry for persistence.
type primaryEntry struct {
	ID    core.Value `json:"-"`
	DocID core.DocID `json:"docid"`
	// We persist _id via extended JSON? Simpler: store as map keyed by a canonical string.
}

// BTreePrimaryIndex is the default primary index (in-memory + JSON file).
type BTreePrimaryIndex struct {
	mu    sync.RWMutex
	path  string
	data  map[string]core.DocID
	order []string // canonical keys for sorted scan
	// store original values
	vals map[string]core.Value
}

func NewBTreePrimaryIndex() *BTreePrimaryIndex {
	return &BTreePrimaryIndex{data: map[string]core.DocID{}, vals: map[string]core.Value{}}
}

// canonicalKey produces a stable string key for a core.Value.
func canonicalKey(v core.Value) string {
	b, _ := json.Marshal(v) // best-effort; core.Value may not marshal directly
	// fallback: use fmt
	if b == nil {
		return fmt.Sprintf("%d:%v", v.Kind, v)
	}
	return string(b)
}

// Actually core.Value isn't JSON-friendly for all kinds; use a custom canonical.
func valueKey(v core.Value) string {
	switch v.Kind {
	case core.KindString:
		return "S:" + v.Str
	case core.KindInt32:
		return fmt.Sprintf("I32:%d", v.Int32)
	case core.KindInt64:
		return fmt.Sprintf("I64:%d", v.Int64)
	case core.KindDouble:
		return fmt.Sprintf("F64:%g", v.Double)
	case core.KindObjectIDValue:
		return fmt.Sprintf("OID:%x", v.OID)
	default:
		return fmt.Sprintf("K%d:%v", v.Kind, v)
	}
}

func (b *BTreePrimaryIndex) keyOf(id core.Value) string { return valueKey(id) }

func (b *BTreePrimaryIndex) LookupID(id core.Value) (core.DocID, bool, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	did, ok := b.data[b.keyOf(id)]
	return did, ok, nil
}

func (b *BTreePrimaryIndex) Insert(id core.Value, docID core.DocID) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	k := b.keyOf(id)
	if _, ok := b.data[k]; ok {
		return core.Newf(core.KindDuplicateKey, "duplicate _id")
	}
	b.data[k] = docID
	b.vals[k] = id
	b.order = append(b.order, k)
	return nil
}

func (b *BTreePrimaryIndex) Delete(id core.Value) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	k := b.keyOf(id)
	delete(b.data, k)
	delete(b.vals, k)
	// remove from order
	for i, kk := range b.order {
		if kk == k {
			b.order = append(b.order[:i], b.order[i+1:]...)
			break
		}
	}
	return nil
}

// OpenPrimaryIndex loads or creates index at collDir/index/primary.btree (JSON).
func OpenPrimaryIndex(collDir string) (*BTreePrimaryIndex, error) {
	b := NewBTreePrimaryIndex()
	b.path = filepath.Join(collDir, "index", "primary.btree")
	// try load
	data, err := os.ReadFile(b.path)
	if err != nil {
		if os.IsNotExist(err) {
			return b, nil
		}
		return nil, err
	}
	var persisted struct {
		Entries []struct {
			Key   string     `json:"key"`
			Value core.Value `json:"id"`
			DocID core.DocID `json:"docid"`
		} `json:"entries"`
	}
	if err := json.Unmarshal(data, &persisted); err != nil {
		return nil, err
	}
	for _, e := range persisted.Entries {
		b.data[e.Key] = e.DocID
		b.vals[e.Key] = e.Value
		b.order = append(b.order, e.Key)
	}
	return b, nil
}

// Save persists the index.
func (b *BTreePrimaryIndex) Save() error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.path == "" {
		return nil
	}
	type entry struct {
		Key   string     `json:"key"`
		Value core.Value `json:"id"`
		DocID core.DocID `json:"docid"`
	}
	persisted := struct {
		Entries []entry `json:"entries"`
	}{}
	for _, k := range b.order {
		persisted.Entries = append(persisted.Entries, entry{Key: k, Value: b.vals[k], DocID: b.data[k]})
	}
	if err := os.MkdirAll(filepath.Dir(b.path), 0o755); err != nil {
		return err
	}
	buf, err := json.MarshalIndent(persisted, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(b.path, buf, 0o644)
}

// ScanOrdered is an alias for Scan.
func (b *BTreePrimaryIndex) ScanOrdered(fn func(core.Value, core.DocID) error) error {
	return b.Scan(fn)
}

// OrderedScan is an alias for Scan.
func (b *BTreePrimaryIndex) OrderedScan(fn func(core.Value, core.DocID) error) error {
	return b.Scan(fn)
}

// Rebuild is an alias for RebuildFromScan.
func (b *BTreePrimaryIndex) Rebuild(pairs []PrimaryEntry) { b.RebuildFromScan(pairs) }

// Scan calls fn for each entry in _id (BSON) order.
func (b *BTreePrimaryIndex) Scan(fn func(core.Value, core.DocID) error) error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	// collect values
	type kv struct {
		v   core.Value
		did core.DocID
	}
	var items []kv
	for _, k := range b.order {
		items = append(items, kv{v: b.vals[k], did: b.data[k]})
	}
	sort.Slice(items, func(i, j int) bool {
		return core.CompareBSON(items[i].v, items[j].v) < 0
	})
	for _, it := range items {
		if err := fn(it.v, it.did); err != nil {
			return err
		}
	}
	return nil
}

// PrimaryEntry pairs an _id value with its DocID.
type PrimaryEntry struct {
	ID    core.Value
	DocID core.DocID
}

// RebuildFromScan rebuilds index from a list of id/docID pairs.
func (b *BTreePrimaryIndex) RebuildFromScan(pairs []PrimaryEntry) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.data = map[string]core.DocID{}
	b.vals = map[string]core.Value{}
	b.order = nil
	for _, pe := range pairs {
		k := b.keyOf(pe.ID)
		b.data[k] = pe.DocID
		b.vals[k] = pe.ID
		b.order = append(b.order, k)
	}
}

// Entries returns all entries.
func (b *BTreePrimaryIndex) Entries() []PrimaryEntry {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := []PrimaryEntry{}
	for _, k := range b.order {
		out = append(out, PrimaryEntry{ID: b.vals[k], DocID: b.data[k]})
	}
	return out
}

var _ PrimaryIndex = (*BTreePrimaryIndex)(nil)

// Suppress unused
var _ = sort.Strings
var _ = json.Marshal
var _ = fmt.Sprintf
var _ = filepath.Join
var _ = os.ReadFile
var _ = sync.Mutex{}
