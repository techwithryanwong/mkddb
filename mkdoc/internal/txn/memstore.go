package txn

import (
	"io"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/storage"
)

// MemStore is an in-memory Store implementation for tests and embedded ephemeral use.
type MemStore struct {
	mu     sync.RWMutex
	docs   map[string]map[core.DocID][]storage.DocRecord // coll -> id -> versions (newest last)
	nextID map[string]core.DocID
	wal    []byte
	lsn    core.LSN
}

// NewMemStore creates an empty store.
func NewMemStore() *MemStore {
	return &MemStore{docs: make(map[string]map[core.DocID][]storage.DocRecord), nextID: make(map[string]core.DocID)}
}

// NextDocID allocates the next DocID for a collection.
func (s *MemStore) NextDocID(coll string) core.DocID {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nextID == nil {
		s.nextID = make(map[string]core.DocID)
	}
	s.nextID[coll]++
	if s.nextID[coll] == 0 {
		s.nextID[coll] = 1
	}
	return s.nextID[coll]
}

func (s *MemStore) collMap(coll string) map[core.DocID][]storage.DocRecord {
	if s.docs[coll] == nil {
		s.docs[coll] = make(map[core.DocID][]storage.DocRecord)
	}
	return s.docs[coll]
}

func visibleVersion(versions []storage.DocRecord, snapshot uint64) (storage.DocRecord, bool) {
	// newest version with Version <= snapshot (or any if snapshot==0)
	var chosen *storage.DocRecord
	for i := range versions {
		v := &versions[i]
		if snapshot > 0 && v.Version > snapshot {
			continue
		}
		if chosen == nil || v.Version >= chosen.Version {
			cp := *v
			chosen = &cp
		}
	}
	if chosen == nil {
		return storage.DocRecord{}, false
	}
	cp := *chosen
	cp.Bytes = append([]byte(nil), chosen.Bytes...)
	return cp, true
}

func (s *MemStore) GetDoc(coll string, id core.DocID, snapshot uint64) (storage.DocRecord, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := s.docs[coll]
	if m == nil {
		return storage.DocRecord{}, false, nil
	}
	versions, ok := m[id]
	if !ok || len(versions) == 0 {
		return storage.DocRecord{}, false, nil
	}
	rec, ok := visibleVersion(versions, snapshot)
	if !ok {
		return storage.DocRecord{}, false, nil
	}
	rec.Bytes = append([]byte(nil), rec.Bytes...)
	return rec, true, nil
}

func (s *MemStore) PutDoc(coll string, id *core.DocID, data []byte, version uint64) (core.DocID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.collMap(coll)
	var target core.DocID
	if id == nil || *id == 0 {
		if s.nextID == nil {
			s.nextID = make(map[string]core.DocID)
		}
		s.nextID[coll]++
		target = s.nextID[coll]
		if target == 0 {
			s.nextID[coll] = 1
			target = 1
		}
	} else {
		target = *id
		s.nextID[coll] = max(s.nextID[coll], target)
	}
	cp := append([]byte(nil), data...)
	rec := storage.DocRecord{DocID: target, Version: version, Bytes: cp, Deleted: false}
	m[target] = append(m[target], rec)
	if id != nil {
		*id = target
	}
	return target, nil
}

func (s *MemStore) DeleteDoc(coll string, id core.DocID, version uint64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.docs[coll]
	if m == nil {
		return false, nil
	}
	versions := m[id]
	if len(versions) == 0 {
		return false, nil
	}
	last := versions[len(versions)-1]
	rec := storage.DocRecord{DocID: id, Version: version, Bytes: nil, Deleted: true}
	// preserve bytes? no
	_ = last
	m[id] = append(m[id], rec)
	return true, nil
}

func (s *MemStore) ScanDocs(coll string, snapshot uint64, fn func(storage.DocRecord) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := s.docs[coll]
	ids := make([]core.DocID, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	for _, id := range ids {
		versions := m[id]
		rec, ok := visibleVersion(versions, snapshot)
		if !ok {
			continue
		}
		if rec.Deleted {
			continue
		}
		cp := rec
		cp.Bytes = append([]byte(nil), rec.Bytes...)
		if err := fn(cp); err != nil {
			return err
		}
	}
	return nil
}

func (s *MemStore) CommitWAL(payload []byte, level core.DurabilityLevel) (core.LSN, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lsn++
	s.wal = append(s.wal, payload...)
	return s.lsn, nil
}

// Ensure interface.
var _ Store = (*MemStore)(nil)

func (s *MemStore) DocIteratorAfter(coll string, snapshot uint64, after core.DocID) func() (storage.DocRecord, error) {
	s.mu.RLock()
	end := s.nextID[coll]
	s.mu.RUnlock()
	return func() (storage.DocRecord, error) {
		for after < end {
			after++
			rec, ok, err := s.GetDoc(coll, after, snapshot)
			if err != nil {
				return storage.DocRecord{}, err
			}
			if ok && !rec.Deleted {
				return rec, nil
			}
		}
		return storage.DocRecord{}, io.EOF
	}
}
