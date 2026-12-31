package index

import (
	"fmt"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// MultiKeyIndex indexes each element of an array field (Mongo-style).
type MultiKeyIndex struct {
	spec  IndexSpec
	inner map[string][]DocRef // canonical key -> docs
	mu    syncMutex
}

// syncMutex placeholder alias
type syncMutex struct{}

// NewMultiKeyIndex opens a multikey index.
func NewMultiKeyIndex(spec IndexSpec, path string) (*MultiKeyIndex, error) {
	return &MultiKeyIndex{spec: spec, inner: map[string][]DocRef{}}, nil
}

func (m *MultiKeyIndex) Spec() *IndexSpec { return &m.spec }

// ExtractKeys returns all distinct key-tuples extracted from doc.
// For a single-field index, each result is a one-element []core.Value.
func (m *MultiKeyIndex) ExtractKeys(doc core.Document) [][]core.Value {
	return ExtractMultiKeys(m.spec, doc)
}

// ExtractKeys is a package-level helper alias.
func ExtractKeys(spec IndexSpec, doc core.Document) [][]core.Value {
	return ExtractMultiKeys(spec, doc)
}

// Package-level helper.
func ExtractMultiKeys(spec IndexSpec, doc core.Document) [][]core.Value {
	out := [][]core.Value{}
	if len(spec.Keys) == 0 {
		return out
	}
	// For each index key field, get all values (fan-out over arrays).
	fieldVals := make([][]core.Value, len(spec.Keys))
	for i, kf := range spec.Keys {
		p, err := codec.ParsePath(kf.Path)
		if err != nil {
			fieldVals[i] = []core.Value{}
			continue
		}
		vals := codec.GetPathAll(doc, p)
		// If the resolved value is itself an array, fan out over its elements.
		if len(vals) == 1 && vals[0].Kind == core.KindArray {
			vals = vals[0].Array
		}
		if len(vals) == 0 {
			// scalar missing -> no entry (sparse-like). If not sparse, index null? Mongo indexes missing as null for non-sparse. We'll index null.
			fieldVals[i] = []core.Value{core.Value{Kind: core.KindNull}}
		} else {
			// dedup
			seen := map[string]bool{}
			var dedup []core.Value
			for _, v := range vals {
				k := valueKeyIndex(v)
				if seen[k] {
					continue
				}
				seen[k] = true
				dedup = append(dedup, v)
			}
			fieldVals[i] = dedup
		}
	}
	// cartesian product
	var product func(int, []core.Value)
	var results [][]core.Value
	var cur []core.Value
	product = func(i int, acc []core.Value) {
		if i == len(spec.Keys) {
			cp := append([]core.Value(nil), acc...)
			results = append(results, cp)
			return
		}
		for _, v := range fieldVals[i] {
			na := append([]core.Value(nil), acc...)
			na = append(na, v)
			product(i+1, na)
		}
	}
	product(0, cur)
	// If any field had no values, results may be empty; handle
	if len(results) == 0 {
		// produce one null tuple
		tuple := make([]core.Value, len(spec.Keys))
		for i := range tuple {
			tuple[i] = core.Value{Kind: core.KindNull}
		}
		results = append(results, tuple)
	}
	return results
}

func valueKeyIndex(v core.Value) string {
	switch v.Kind {
	case core.KindString:
		return "S:" + v.Str
	case core.KindInt32:
		return fmt.Sprintf("I32:%d", v.Int32)
	case core.KindInt64:
		return fmt.Sprintf("I64:%d", v.Int64)
	case core.KindDouble:
		return fmt.Sprintf("F64:%g", v.Double)
	default:
		return fmt.Sprintf("K%d:%v", v.Kind, v)
	}
}

func (m *MultiKeyIndex) Insert(k IndexKey, d DocRef) error {
	m.inner[string(k.Bytes)] = append(m.inner[string(k.Bytes)], d)
	return nil
}
func (m *MultiKeyIndex) Remove(k IndexKey, d DocRef) error {
	key := string(k.Bytes)
	list := m.inner[key]
	out := list[:0]
	for _, r := range list {
		if r.DocID != d.DocID || r.Version != d.Version {
			out = append(out, r)
		}
	}
	m.inner[key] = out
	return nil
}
func (m *MultiKeyIndex) LookupEq(k IndexKey) ([]DocRef, error) {
	return append([]DocRef(nil), m.inner[string(k.Bytes)]...), nil
}
func (m *MultiKeyIndex) LookupRange(lo, hi *IndexKey) ([]DocRef, error) {
	// in-memory: collect all
	var out []DocRef
	for _, list := range m.inner {
		out = append(out, list...)
	}
	return out, nil
}
func (m *MultiKeyIndex) Stats() IndexStats {
	n := uint64(0)
	for _, l := range m.inner {
		n += uint64(len(l))
	}
	return IndexStats{Entries: n}
}

var _ Index = (*MultiKeyIndex)(nil)

// ClassifyInBounds returns true if value is in the given list (for $in).
func ClassifyInBounds(v core.Value, in []core.Value) bool {
	for _, x := range in {
		if core.CompareBSON(v, x) == 0 {
			return true
		}
	}
	return false
}

// ElemMatchBounds is a helper placeholder for $elemMatch bounds classification.
func ElemMatchBounds(doc core.Document, path string) bool { return true }
