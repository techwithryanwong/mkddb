package server

import (
	"bytes"
	"sort"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
)

// indexQueryAdapter exposes an index.Manager through doc.SecondaryIndexReader.
type indexQueryAdapter struct {
	manager *index.Manager
}

var _ doc.SecondaryIndexReader = (*indexQueryAdapter)(nil)

func (a *indexQueryAdapter) SecondaryIndexes() []doc.SecondaryIndexInfo {
	specs := a.manager.ListIndexes()
	out := make([]doc.SecondaryIndexInfo, 0, len(specs))
	for _, s := range specs {
		if len(s.Keys) == 0 {
			continue
		}
		keys := make([]doc.SecondaryKeyField, len(s.Keys))
		for i, k := range s.Keys {
			keys[i] = doc.SecondaryKeyField{Path: k.Path, Desc: k.Dir == index.Desc}
		}
		kind := "btree"
		switch s.Kind {
		case index.KindHash:
			kind = "hash"
		case index.KindText:
			kind = "text"
		case index.KindMultikey:
			kind = "multikey"
		case index.KindBitmap:
			kind = "bitmap"
		}
		out = append(out, doc.SecondaryIndexInfo{
			Name:          s.Name,
			Keys:          keys,
			Unique:        s.Unique,
			Sparse:        s.Sparse,
			Kind:          kind,
			PartialFilter: s.PartialFilter,
		})
	}
	return out
}

func (a *indexQueryAdapter) encodeTuple(name string, values []core.Value) (index.IndexKey, []index.SortDir, error) {
	idx, ok := a.manager.GetIndex(name)
	if !ok {
		return index.IndexKey{}, nil, core.Newf(core.KindNotFound, "index %q not found", name)
	}
	spec := idx.Spec()
	if len(values) > len(spec.Keys) {
		values = values[:len(spec.Keys)]
	}
	dirs := make([]index.SortDir, len(values))
	for i := range values {
		dirs[i] = spec.Keys[i].Dir
	}
	key, err := index.EncodeTuple(values, dirs)
	return key, dirs, err
}

func (a *indexQueryAdapter) SecondaryLookupEq(name string, values []core.Value) ([]doc.SecondaryDocRef, error) {
	idx, ok := a.manager.GetIndex(name)
	if !ok {
		return nil, core.Newf(core.KindNotFound, "index %q not found", name)
	}
	spec := idx.Spec()
	if len(values) < len(spec.Keys) {
		return nil, nil // incomplete tuple cannot be looked up exactly
	}
	key, _, err := a.encodeTuple(name, values)
	if err != nil {
		return nil, err
	}
	refs, err := idx.LookupEq(key)
	if err != nil {
		return nil, err
	}
	return convertRefs(refs), nil
}

func (a *indexQueryAdapter) rangeKeys(name string, lo, hi []core.Value) (index.IndexKey, index.IndexKey, []index.SortDir, error) {
	idx, ok := a.manager.GetIndex(name)
	if !ok {
		return index.IndexKey{}, index.IndexKey{}, nil, core.Newf(core.KindNotFound, "index %q not found", name)
	}
	spec := idx.Spec()
	if len(lo) < len(spec.Keys) || len(hi) < len(spec.Keys) {
		return index.IndexKey{}, index.IndexKey{}, nil, nil
	}
	dirs := make([]index.SortDir, len(spec.Keys))
	loVals := make([]core.Value, len(spec.Keys))
	hiVals := make([]core.Value, len(spec.Keys))
	for i, k := range spec.Keys {
		dirs[i] = k.Dir
		loVals[i], hiVals[i] = lo[i], hi[i]
		if k.Dir == index.Desc {
			loVals[i], hiVals[i] = hi[i], lo[i]
		}
	}
	loKey, err := index.EncodeTuple(loVals, dirs)
	if err != nil {
		return index.IndexKey{}, index.IndexKey{}, nil, err
	}
	hiKey, err := index.EncodeTuple(hiVals, dirs)
	if err != nil {
		return index.IndexKey{}, index.IndexKey{}, nil, err
	}
	if index.Compare(loKey, hiKey) > 0 {
		loKey, hiKey = hiKey, loKey
	}
	return loKey, hiKey, dirs, nil
}

func (a *indexQueryAdapter) SecondaryLookupRange(name string, lo, hi []core.Value) ([]doc.SecondaryDocRef, error) {
	entries, err := a.SecondaryLookupRangeEntries(name, lo, hi, ^uint64(0))
	if err != nil {
		return nil, err
	}
	refs := make([]doc.SecondaryDocRef, len(entries))
	for i, e := range entries {
		refs[i] = doc.SecondaryDocRef{DocID: e.DocID, Version: e.Version}
	}
	return dedupRefs(refs), nil
}

func dedupRefs(refs []doc.SecondaryDocRef) []doc.SecondaryDocRef {
	if len(refs) == 0 {
		return nil
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].DocID < refs[j].DocID })
	out := refs[:0]
	var last core.DocID
	for i, r := range refs {
		if i > 0 && r.DocID == last {
			continue
		}
		last = r.DocID
		out = append(out, r)
	}
	return out
}

func (a *indexQueryAdapter) SecondaryLookupEqEntries(name string, values []core.Value, snapshot uint64) ([]doc.SecondaryDocEntry, error) {
	idx, ok := a.manager.GetIndex(name)
	if !ok {
		return nil, core.Newf(core.KindNotFound, "index %q not found", name)
	}
	spec := idx.Spec()
	if len(values) < len(spec.Keys) {
		return nil, nil
	}
	dirs := make([]index.SortDir, len(spec.Keys))
	for i, k := range spec.Keys {
		dirs[i] = k.Dir
	}
	key, _, err := a.encodeTuple(name, values)
	if err != nil {
		return nil, err
	}
	return a.scanEntries(name, idx, &key, &key, dirs, snapshot)
}

func (a *indexQueryAdapter) DistinctIndexValues(name string, field int, snapshot uint64) ([]core.Value, error) {
	return a.manager.DistinctIndexValues(name, field, snapshot)
}

func (a *indexQueryAdapter) SecondaryScanAllEntries(name string, snapshot uint64) ([]doc.SecondaryDocEntry, error) {
	idx, ok := a.manager.GetIndex(name)
	if !ok {
		return nil, core.Newf(core.KindNotFound, "index %q not found", name)
	}
	spec := idx.Spec()
	if len(spec.Keys) == 0 {
		return nil, nil
	}
	dirs := make([]index.SortDir, len(spec.Keys))
	loVals := make([]core.Value, len(spec.Keys))
	hiVals := make([]core.Value, len(spec.Keys))
	for i, k := range spec.Keys {
		dirs[i] = k.Dir
		loVals[i] = core.Value{Kind: core.KindMinKey}
		hiVals[i] = core.Value{Kind: core.KindMaxKey}
	}
	loKey, err := index.EncodeTuple(loVals, dirs)
	if err != nil {
		return nil, err
	}
	hiKey, err := index.EncodeTuple(hiVals, dirs)
	if err != nil {
		return nil, err
	}
	if index.Compare(loKey, hiKey) > 0 {
		loKey, hiKey = hiKey, loKey
	}
	return a.scanEntries(name, idx, &loKey, &hiKey, dirs, snapshot)
}

func (a *indexQueryAdapter) SecondaryLookupRangeEntries(name string, lo, hi []core.Value, snapshot uint64) ([]doc.SecondaryDocEntry, error) {
	idx, ok := a.manager.GetIndex(name)
	if !ok {
		return nil, core.Newf(core.KindNotFound, "index %q not found", name)
	}
	loKey, hiKey, dirs, err := a.rangeKeys(name, lo, hi)
	if err != nil || dirs == nil {
		return nil, err
	}
	return a.scanEntries(name, idx, &loKey, &hiKey, dirs, snapshot)
}

func (a *indexQueryAdapter) scanEntries(name string, idx index.Index, lo, hi *index.IndexKey, dirs []index.SortDir, snapshot uint64) ([]doc.SecondaryDocEntry, error) {
	return a.scanEntriesFiltered(idx, lo, hi, dirs, snapshot, nil, true)
}

type encodedConstraint struct {
	field  int
	hasEq  bool
	eq     map[string]struct{}
	hasLo  bool
	hasHi  bool
	lo, hi []byte
	ranged bool
}

func encodeFieldBytes(v core.Value, dir index.SortDir) []byte {
	k, err := index.EncodeTuple([]core.Value{v}, []index.SortDir{dir})
	if err != nil {
		return nil
	}
	return k.Bytes
}

func buildKeyMatcher(dirs []index.SortDir, constraints []doc.SecondaryKeyConstraint) func(index.IndexKey) bool {
	if len(constraints) == 0 {
		return nil
	}
	ecs := make([]encodedConstraint, 0, len(constraints))
	for _, c := range constraints {
		if c.Field < 0 || c.Field >= len(dirs) {
			continue
		}
		dir := dirs[c.Field]
		ec := encodedConstraint{field: c.Field, ranged: c.Range}
		if len(c.Eq) > 0 {
			ec.hasEq = true
			ec.eq = make(map[string]struct{}, len(c.Eq))
			for _, v := range c.Eq {
				b := encodeFieldBytes(v, dir)
				if b == nil {
					return nil // cannot encode constraint: do not filter
				}
				ec.eq[string(b)] = struct{}{}
			}
		}
		if c.Range {
			desc := dir == index.Desc
			if c.HasLow {
				b := encodeFieldBytes(c.Low, dir)
				if b == nil {
					return nil
				}
				// logical value >= Low: Asc keeps bytes >= b, Desc reverses it.
				if desc {
					ec.hasHi = true
					ec.hi = b
				} else {
					ec.hasLo = true
					ec.lo = b
				}
			}
			if c.HasHigh {
				b := encodeFieldBytes(c.High, dir)
				if b == nil {
					return nil
				}
				// logical value <= High.
				if desc {
					ec.hasLo = true
					ec.lo = b
				} else {
					ec.hasHi = true
					ec.hi = b
				}
			}
			if ec.hasLo && ec.hasHi && bytes.Compare(ec.lo, ec.hi) > 0 {
				ec.lo, ec.hi = ec.hi, ec.lo
			}
		}
		if ec.hasEq || ec.hasLo || ec.hasHi {
			ecs = append(ecs, ec)
		}
	}
	if len(ecs) == 0 {
		return nil
	}
	return func(k index.IndexKey) bool {
		for i := range ecs {
			ec := &ecs[i]
			seg, ok := index.FieldSegment(k, ec.field, dirs)
			if !ok {
				return false
			}
			if ec.hasEq {
				if _, ok := ec.eq[string(seg)]; !ok {
					return false
				}
			}
			if ec.hasLo && bytes.Compare(seg, ec.lo) < 0 {
				return false
			}
			if ec.hasHi && bytes.Compare(seg, ec.hi) > 0 {
				return false
			}
		}
		return true
	}
}

func (a *indexQueryAdapter) scanEntriesFiltered(idx index.Index, lo, hi *index.IndexKey, dirs []index.SortDir, snapshot uint64, constraints []doc.SecondaryKeyConstraint, decodeKeys bool) ([]doc.SecondaryDocEntry, error) {
	return a.scanEntriesFilteredOrdered(idx, lo, hi, dirs, snapshot, constraints, decodeKeys, false)
}

func (a *indexQueryAdapter) scanEntriesFilteredOrdered(idx index.Index, lo, hi *index.IndexKey, dirs []index.SortDir, snapshot uint64, constraints []doc.SecondaryKeyConstraint, decodeKeys bool, reverse bool) ([]doc.SecondaryDocEntry, error) {
	matcher := buildKeyMatcher(dirs, constraints)
	if scanner, ok := idx.(interface {
		ScanRangeAt(lo, hi *index.IndexKey, reverse bool, snapshot uint64, visit func(index.IndexKey, index.DocRef) error) error
	}); ok {
		var out []doc.SecondaryDocEntry
		err := scanner.ScanRangeAt(lo, hi, reverse, snapshot, func(k index.IndexKey, r index.DocRef) error {
			if matcher != nil && !matcher(k) {
				return nil
			}
			var vals []core.Value
			if decodeKeys {
				vals, _ = k.Decode(dirs)
			}
			out = append(out, doc.SecondaryDocEntry{DocID: core.DocID(r.DocID), Version: r.Version, Key: vals})
			return nil
		})
		return out, err
	}
	// Fall back to ref-only lookup for non-managed index implementations.
	refs, err := idx.LookupRange(lo, hi)
	if err != nil {
		return nil, err
	}
	out := make([]doc.SecondaryDocEntry, len(refs))
	for i, r := range refs {
		out[i] = doc.SecondaryDocEntry{DocID: core.DocID(r.DocID), Version: r.Version}
	}
	return out, nil
}

func (a *indexQueryAdapter) SecondaryLookupEqEntriesConstrained(name string, values []core.Value, snapshot uint64, constraints []doc.SecondaryKeyConstraint, decodeKeys bool) ([]doc.SecondaryDocEntry, error) {
	idx, ok := a.manager.GetIndex(name)
	if !ok {
		return nil, core.Newf(core.KindNotFound, "index %q not found", name)
	}
	spec := idx.Spec()
	if len(values) < len(spec.Keys) {
		return nil, nil
	}
	dirs := make([]index.SortDir, len(spec.Keys))
	for i, k := range spec.Keys {
		dirs[i] = k.Dir
	}
	key, _, err := a.encodeTuple(name, values)
	if err != nil {
		return nil, err
	}
	return a.scanEntriesFiltered(idx, &key, &key, dirs, snapshot, constraints, decodeKeys)
}

func (a *indexQueryAdapter) SecondaryLookupRangeEntriesConstrained(name string, lo, hi []core.Value, snapshot uint64, constraints []doc.SecondaryKeyConstraint, decodeKeys bool) ([]doc.SecondaryDocEntry, error) {
	return a.SecondaryLookupRangeEntriesConstrainedOrdered(name, lo, hi, snapshot, constraints, decodeKeys, false)
}

func (a *indexQueryAdapter) SecondaryLookupRangeEntriesConstrainedOrdered(name string, lo, hi []core.Value, snapshot uint64, constraints []doc.SecondaryKeyConstraint, decodeKeys bool, reverse bool) ([]doc.SecondaryDocEntry, error) {
	idx, ok := a.manager.GetIndex(name)
	if !ok {
		return nil, core.Newf(core.KindNotFound, "index %q not found", name)
	}
	loKey, hiKey, dirs, err := a.rangeKeys(name, lo, hi)
	if err != nil || dirs == nil {
		return nil, err
	}
	return a.scanEntriesFilteredOrdered(idx, &loKey, &hiKey, dirs, snapshot, constraints, decodeKeys, reverse)
}

func (a *indexQueryAdapter) SecondaryTextSearch(query string, limit int) ([]doc.SecondaryDocRef, error) {
	for _, ti := range a.manager.TextIndexes() {
		hits, err := ti.Search(query, limit)
		if err != nil {
			return nil, err
		}
		out := make([]doc.SecondaryDocRef, len(hits))
		for i, h := range hits {
			out[i] = doc.SecondaryDocRef{DocID: core.DocID(h.Doc.DocID), Version: h.Doc.Version}
		}
		return out, nil
	}
	return nil, nil
}

func convertRefs(refs []index.DocRef) []doc.SecondaryDocRef {
	out := make([]doc.SecondaryDocRef, len(refs))
	for i, r := range refs {
		out[i] = doc.SecondaryDocRef{DocID: core.DocID(r.DocID), Version: r.Version}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DocID < out[j].DocID })
	return out
}
