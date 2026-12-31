package index

// MVCC-aware index access and unique reservations (task M3-09, audit G2).
//
// Index entries carry (Key, DocID, Version). Snapshot scans must ignore entries
// whose version is newer than the snapshot and resolve the visible version at
// the snapshot (via entry versions or the doc's MVCC history). GC removes index
// entries below SnapshotRegistry.SafeGCTs()/retention watermarks.
//
// Unique indexes need an explicit reservation protocol so two transactions
// inserting the same unique key cannot both pass validation before commit:
// Reserve at write time (in txn lock scope), Release on abort, Promote on commit.
// TODO(M3-09): implement visibility filter and reservation manager; wire into
// primary and secondary unique index maintenance and IndexScan operators.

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

// VisibleAt reports whether an index entry at version is visible to snapshot.
func VisibleAt(version, snapshot uint64) bool {
	panic("TODO(M3-09): index version visibility")
}
