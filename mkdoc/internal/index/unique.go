package index

// UniqueReservationManager coordinates in-flight unique key claims for
// primary/secondary indexes (task M3-09, audit G2).
// TODO(M3-09): implement Reserve/Release/Promote with transaction lock scope
// and deterministic conflict errors; consumed by the index manager (M3-05).
type UniqueReservationManager struct{}

var _ UniqueReserver = (*UniqueReservationManager)(nil)

// Reserve claims a unique key for an in-flight transaction; returns
// core.KindDuplicateKey if already committed or reserved by another txn.
func (m *UniqueReservationManager) Reserve(res UniqueReservation) error {
	panic("TODO(M3-09): reserve unique key")
}

// Release drops a reservation when its transaction aborts.
func (m *UniqueReservationManager) Release(res UniqueReservation) error {
	panic("TODO(M3-09): release unique reservation")
}

// Promote makes a reservation durable/visible when its transaction commits.
func (m *UniqueReservationManager) Promote(res UniqueReservation) error {
	panic("TODO(M3-09): promote unique reservation")
}
