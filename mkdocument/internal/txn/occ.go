package txn

import (
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// ReadObservation is one observed document version in the optimistic read set.
// Version 0 with absent=false means the document was observed as non-existent.
type ReadObservation struct {
	Collection string
	DocID      core.DocID
	Version    uint64
}

// ReadSet records observed document versions for optimistic validation.
type ReadSet struct {
	Observed []ReadObservation
}

// AddRead appends one observation.
func (s *ReadSet) AddRead(collection string, docID core.DocID, version uint64) {
	s.Observed = append(s.Observed, ReadObservation{Collection: collection, DocID: docID, Version: version})
}

// AddRead appends one observation to a ReadSet (helper form).
func AddRead(s *ReadSet, collection string, docID core.DocID, version uint64) {
	s.AddRead(collection, docID, version)
}

// WriteObservation is one written document version in the optimistic write set.
// Version is the base version the transaction observed/expected (0 means the
// write target must be free/absent).
type WriteObservation struct {
	Collection string
	DocID      core.DocID
	Version    uint64
}

// WriteSet records target document versions for optimistic validation.
type WriteSet struct {
	Writes []WriteObservation
}

// AddWrite appends one write target.
func (s *WriteSet) AddWrite(collection string, docID core.DocID, version uint64) {
	s.Writes = append(s.Writes, WriteObservation{Collection: collection, DocID: docID, Version: version})
}

// AddWrite appends one write target to a WriteSet (helper form).
func AddWrite(s *WriteSet, collection string, docID core.DocID, version uint64) {
	s.AddWrite(collection, docID, version)
}

// CurrentVersionFunc returns the current committed version for (collection,
// docID). ok=false (or version=0) means the document does not currently exist.
type CurrentVersionFunc func(collection string, docID core.DocID) (version uint64, exists bool, err error)

// OCCValidator validates optimistic transactions against current versions.
type OCCValidator struct {
	Lookup CurrentVersionFunc
}

// NewOCCValidator creates a validator using lookup as the current-version
// callback.
func NewOCCValidator(lookup CurrentVersionFunc) *OCCValidator {
	return &OCCValidator{Lookup: lookup}
}

func (v *OCCValidator) current(collection string, docID core.DocID) (uint64, bool, error) {
	if v == nil || v.Lookup == nil {
		return 0, false, core.Newf(core.KindInternal, "OCC validator has no current-version lookup")
	}
	ver, ok, err := v.Lookup(collection, docID)
	if err != nil {
		return 0, false, err
	}
	if !ok || ver == 0 {
		return 0, false, nil
	}
	return ver, true, nil
}

func conflictError(kind string, coll string, docID core.DocID, expected uint64, actual uint64, exists bool) *core.Error {
	e := &core.Error{
		Kind:       core.KindConflict,
		Msg:        "OCC validation failed: " + kind,
		Collection: coll,
		Key:        utoa(uint64(docID)),
		Details: map[string]string{
			"reason":           kind,
			"collection":       coll,
			"doc_id":           utoa(uint64(docID)),
			"expected_version": utoa(expected),
			"actual_version":   utoa(actual),
		},
	}
	if exists {
		e.Details["exists"] = "true"
	} else {
		e.Details["exists"] = "false"
	}
	return e
}

// Validate checks that every read observation still matches the current
// version and every write target is still free/at its expected base version.
// It returns core.KindConflict with deterministic collection/doc details on
// mismatch.
func (v *OCCValidator) Validate(reads ReadSet, writes WriteSet) error {
	if len(reads.Observed) == 0 && len(writes.Writes) == 0 {
		return nil
	}
	if v == nil || v.Lookup == nil {
		return core.Newf(core.KindInternal, "OCC validator has no current-version lookup")
	}
	for _, r := range reads.Observed {
		cur, exists, err := v.current(r.Collection, r.DocID)
		if err != nil {
			return err
		}
		obsExists := r.Version != 0
		if exists != obsExists || (exists && cur != r.Version) {
			return conflictError("read_version_changed", r.Collection, r.DocID, r.Version, cur, exists)
		}
	}
	for _, w := range writes.Writes {
		cur, exists, err := v.current(w.Collection, w.DocID)
		if err != nil {
			return err
		}
		if w.Version == 0 {
			if exists {
				return conflictError("write_target_not_free", w.Collection, w.DocID, 0, cur, exists)
			}
			continue
		}
		if !exists || cur != w.Version {
			return conflictError("write_target_changed", w.Collection, w.DocID, w.Version, cur, exists)
		}
	}
	return nil
}
