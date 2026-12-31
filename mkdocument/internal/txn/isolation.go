package txn

import "github.com/techwithryanwong/mkddb/mkdocument/internal/core"

// IsolationLevel is the transaction isolation level.
type IsolationLevel uint8

const (
	// IsolationSnapshot is snapshot isolation (default): consistent snapshot,
	// write-write conflicts abort.
	IsolationSnapshot IsolationLevel = iota
	// IsolationSerializable is SSI: read-set/predicate validation preventing
	// write skew. TODO(M7): design (predicate locks or read-set validation).
	IsolationSerializable
	// IsolationReadCommitted refreshes the snapshot per statement (compat only,
	// low priority).
	IsolationReadCommitted
)

// validateCommitConflicts enforces snapshot isolation write-write conflict
// detection (first committer wins) and, for IsolationSerializable, read-set
// validation preventing write skew (rw-antidependency cycles).
// Caller holds the commit sequencer lock.
func (m *TxnManager) validateCommitConflicts(tx *Transaction) error {
	if tx == nil || m.store == nil {
		return nil
	}
	if tx.Isolation == IsolationReadCommitted {
		return nil
	}
	latest := uint64(m.latestCommit())
	for _, w := range tx.WriteSet.Writes {
		rec, ok, err := m.store.GetDoc(w.Collection, w.DocID, latest)
		if err != nil {
			return err
		}
		exists := ok && !rec.Deleted
		if w.Version == 0 {
			if exists && w.DocID != 0 {
				return core.Newf(core.KindConflict, "write-write conflict: %s/%d already exists", w.Collection, w.DocID)
			}
			continue
		}
		if !exists {
			return core.Newf(core.KindConflict, "write-write conflict: %s/%d deleted", w.Collection, w.DocID)
		}
		if rec.Version != w.Version {
			return core.Newf(core.KindConflict, "write-write conflict: %s/%d version changed (%d != %d)", w.Collection, w.DocID, rec.Version, w.Version)
		}
	}
	if tx.Isolation != IsolationSerializable {
		return nil
	}
	for _, r := range tx.ReadSet.Observed {
		rec, ok, err := m.store.GetDoc(r.Collection, r.DocID, latest)
		if err != nil {
			return err
		}
		exists := ok && !rec.Deleted
		obsExists := r.Version != 0
		if exists != obsExists || (exists && rec.Version != r.Version) {
			return core.Newf(core.KindConflict, "serialization conflict: read of %s/%d changed", r.Collection, r.DocID)
		}
	}
	return nil
}

// refreshReadCommitted moves a ReadCommitted transaction to the latest
// committed snapshot at each statement boundary. Other isolation levels keep
// their transaction snapshot fixed for the whole transaction.
func (m *TxnManager) refreshReadCommitted(tx *Transaction) error {
	if tx == nil || tx.Isolation != IsolationReadCommitted || tx.State != StateActive {
		return nil
	}
	if tx.Snapshot.Handle != 0 {
		m.snapshots.Release(tx.Snapshot.Handle)
	}
	readTS := m.latestCommit()
	snap, release := m.snapshots.RegisterCurrent(readTS)
	_ = release
	snap.TxnID = tx.ID
	snap.HasTxn = true
	tx.Snapshot = snap
	return nil
}
