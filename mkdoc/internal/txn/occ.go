package txn

// ReadSet records observed slot versions for optimistic validation.
type ReadSet struct {
	// (collection, slot) -> version observed.
	Observed []ReadObservation
}

// ReadObservation is one observed version.
type ReadObservation struct {
	Collection uint64
	Slot       uint64
	Version    uint64
}

// WriteSet records new slot versions for optimistic validation.
type WriteSet struct {
	Writes []WriteObservation
}

// WriteObservation is one written version.
type WriteObservation struct {
	Collection uint64
	Slot       uint64
	Version    uint64
}

// OCCValidator validates optimistic transactions.
// TODO(M1): Validate checks that every observed version is unchanged and every
// write target is version-free. Returns core.KindConflict on mismatch. Update
// callers (findAndModify/update with filter) re-evaluate the filter and retry.
type OCCValidator struct{}

// Validate validates reads and writes.
func (v *OCCValidator) Validate(reads ReadSet, writes WriteSet) error {
	panic("TODO(M1): OCC validation")
}
