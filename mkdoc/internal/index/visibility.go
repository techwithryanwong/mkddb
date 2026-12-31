package index

import (
	"sync"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
)

// IndexEntry carries (Key, DocID, Version) per M3-09 normative model.
type IndexEntry struct {
	Key     IndexKey
	DocID   uint64
	Version uint64
}

// VisibleAt reports whether an index entry at version is visible to snapshot.
func VisibleAt(version, snapshot uint64) bool {
	return version <= snapshot
}

// VisibleEntries filters entries to those visible at snapshot, deduped to the
// newest visible entry per DocID.
func VisibleEntries(entries []IndexEntry, snapshot uint64) []IndexEntry {
	// group by DocID, keep newest visible
	best := map[uint64]IndexEntry{}
	has := map[uint64]bool{}
	for _, e := range entries {
		if !VisibleAt(e.Version, snapshot) {
			continue
		}
		if !has[e.DocID] || e.Version > best[e.DocID].Version {
			best[e.DocID] = e
			has[e.DocID] = true
		}
	}
	out := []IndexEntry{}
	for _, e := range best {
		out = append(out, e)
	}
	return out
}

// GCEntries removes entries whose version is below the safe watermark,
// preserving at least the newest entry per DocID when all are below watermark.
func GCEntries(entries []IndexEntry, safeTS uint64) []IndexEntry {
	out := []IndexEntry{}
	// group
	byDoc := map[uint64][]IndexEntry{}
	for _, e := range entries {
		byDoc[e.DocID] = append(byDoc[e.DocID], e)
	}
	for _, list := range byDoc {
		// keep entries >= safeTS; if none, keep the newest
		var kept []IndexEntry
		for _, e := range list {
			if e.Version >= safeTS {
				kept = append(kept, e)
			}
		}
		if len(kept) == 0 && len(list) > 0 {
			// keep newest
			newest := list[0]
			for _, e := range list[1:] {
				if e.Version > newest.Version {
					newest = e
				}
			}
			kept = append(kept, newest)
		}
		out = append(out, kept...)
	}
	return out
}

// UniqueReservation identifies an in-flight uniqueness claim.
type UniqueReservation struct {
	Collection string
	Key        IndexKey
	DocID      uint64
	TxnID      uint64
}

// UniqueReserver coordinates in-flight unique key claims across transactions.
type UniqueReserver interface {
	Reserve(res UniqueReservation) error
	Release(res UniqueReservation) error
	Promote(res UniqueReservation) error
}

// UniqueReservationManager coordinates in-flight unique key claims.
type UniqueReservationManager struct {
	mu        sync.Mutex
	reserved  map[string]uint64 // key -> txnID
	committed map[string]bool
}

func NewUniqueReservationManager() *UniqueReservationManager {
	return &UniqueReservationManager{reserved: map[string]uint64{}, committed: map[string]bool{}}
}

var _ UniqueReserver = (*UniqueReservationManager)(nil)

func reservationKey(r UniqueReservation) string {
	return r.Collection + "|" + string(r.Key.Bytes)
}

// Reserve claims a unique key for an in-flight transaction.
func (m *UniqueReservationManager) Reserve(res UniqueReservation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := reservationKey(res)
	if m.committed[k] {
		return core.Newf(core.KindDuplicateKey, "duplicate key")
	}
	if txn, ok := m.reserved[k]; ok && txn != res.TxnID {
		return core.Newf(core.KindDuplicateKey, "duplicate key reserved")
	}
	m.reserved[k] = res.TxnID
	return nil
}

// Release drops a reservation when its transaction aborts.
func (m *UniqueReservationManager) Release(res UniqueReservation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := reservationKey(res)
	if txn, ok := m.reserved[k]; ok && txn == res.TxnID {
		delete(m.reserved, k)
	}
	return nil
}

// Promote makes a reservation durable/visible when its transaction commits.
func (m *UniqueReservationManager) Promote(res UniqueReservation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := reservationKey(res)
	delete(m.reserved, k)
	m.committed[k] = true
	return nil
}

// IsReserved reports if key is reserved by txn.
func (m *UniqueReservationManager) IsReserved(k string, txn uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t, ok := m.reserved[k]; ok {
		return t == txn
	}
	return false
}
