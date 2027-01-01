package server

import (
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
		if s.Sparse || len(s.Keys) == 0 {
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

func (a *indexQueryAdapter) SecondaryLookupRange(name string, lo, hi []core.Value) ([]doc.SecondaryDocRef, error) {
	idx, ok := a.manager.GetIndex(name)
	if !ok {
		return nil, core.Newf(core.KindNotFound, "index %q not found", name)
	}
	spec := idx.Spec()
	if len(lo) < len(spec.Keys) || len(hi) < len(spec.Keys) {
		return nil, nil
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
		return nil, err
	}
	hiKey, err := index.EncodeTuple(hiVals, dirs)
	if err != nil {
		return nil, err
	}
	if index.Compare(loKey, hiKey) > 0 {
		loKey, hiKey = hiKey, loKey
	}
	var refs []index.DocRef
	if scanner, ok := idx.(interface {
		ScanRange(*index.IndexKey, *index.IndexKey, bool, func(index.IndexKey, index.DocRef) error) error
	}); ok {
		err = scanner.ScanRange(&loKey, &hiKey, false, func(_ index.IndexKey, r index.DocRef) error {
			refs = append(refs, r)
			return nil
		})
	} else if rng, ok := idx.(interface {
		LookupRange(*index.IndexKey, *index.IndexKey) ([]index.DocRef, error)
	}); ok {
		refs, err = rng.LookupRange(&loKey, &hiKey)
	} else {
		// Hash index: exact equality only.
		if index.Compare(loKey, hiKey) == 0 {
			refs, err = idx.LookupEq(loKey)
		} else {
			return nil, nil
		}
	}
	if err != nil {
		return nil, err
	}
	return convertRefs(refs), nil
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
