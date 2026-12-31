package index

import (
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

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
	committed map[string]uint64 // key -> txnID
}

func NewUniqueReservationManager() *UniqueReservationManager {
	return &UniqueReservationManager{reserved: map[string]uint64{}, committed: map[string]uint64{}}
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
	if _, ok := m.committed[k]; ok {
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
// A transaction may only promote a key it reserved (or re-promote a key it
// already committed); trying to promote another transaction's claim returns
// KindDuplicateKey without changing state.
func (m *UniqueReservationManager) Promote(res UniqueReservation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := reservationKey(res)
	if txn, ok := m.reserved[k]; ok {
		if txn != res.TxnID {
			return core.Newf(core.KindDuplicateKey, "duplicate key reserved")
		}
		delete(m.reserved, k)
		m.committed[k] = res.TxnID
		return nil
	}
	if txn, ok := m.committed[k]; ok {
		if txn != res.TxnID {
			return core.Newf(core.KindDuplicateKey, "duplicate key")
		}
		return nil
	}
	m.committed[k] = res.TxnID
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
