package index

import (
	"fmt"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// WildcardIndex indexes all fields under a wildcard path ($**).
type WildcardIndex struct {
	spec       IndexSpec
	inner      map[string][]DocRef
	MaxDepth   int
	MaxEntries int
	Projection []string // allowed field paths; empty = all
}

// NewWildcardIndex creates a wildcard index.
func NewWildcardIndex(spec IndexSpec, maxDepth, maxEntries int, projection []string) (*WildcardIndex, error) {
	if maxDepth <= 0 {
		maxDepth = core.MaxBSONNestingDepth
	}
	if maxEntries <= 0 {
		maxEntries = 10000
	}
	return &WildcardIndex{spec: spec, inner: map[string][]DocRef{}, MaxDepth: maxDepth, MaxEntries: maxEntries, Projection: projection}, nil
}

func (w *WildcardIndex) Spec() *IndexSpec { return &w.spec }

// ExtractKeys returns leaf paths/values indexed.
func (w *WildcardIndex) ExtractKeys(doc core.Document) []string {
	out := []string{}
	var walk func(prefix string, v core.Value, depth int)
	walk = func(prefix string, v core.Value, depth int) {
		if depth > w.MaxDepth {
			return
		}
		if len(out) >= w.MaxEntries {
			return
		}
		switch v.Kind {
		case core.KindDocument:
			for _, f := range v.Doc {
				path := f.Key
				if prefix != "" {
					path = prefix + "." + f.Key
				}
				if !w.allowed(path) {
					continue
				}
				walk(path, f.Value, depth+1)
			}
		case core.KindArray:
			for i, e := range v.Array {
				path := fmt.Sprintf("%s.%d", prefix, i)
				if prefix == "" {
					path = fmt.Sprintf("%d", i)
				}
				walk(path, e, depth+1)
			}
		default:
			if prefix != "" && w.allowed(prefix) {
				out = append(out, prefix)
			}
		}
	}
	walk("", core.Value{Kind: core.KindDocument, Doc: doc}, 0)
	return out
}

func (w *WildcardIndex) allowed(path string) bool {
	if len(w.Projection) == 0 {
		return true
	}
	for _, p := range w.Projection {
		if p == path || path == p {
			return true
		}
	}
	return false
}

func (w *WildcardIndex) Insert(k IndexKey, d DocRef) error {
	w.inner[string(k.Bytes)] = append(w.inner[string(k.Bytes)], d)
	return nil
}
func (w *WildcardIndex) Remove(k IndexKey, d DocRef) error {
	key := string(k.Bytes)
	list := w.inner[key]
	out := list[:0]
	for _, r := range list {
		if r.DocID != d.DocID || r.Version != d.Version {
			out = append(out, r)
		}
	}
	w.inner[key] = out
	return nil
}
func (w *WildcardIndex) LookupEq(k IndexKey) ([]DocRef, error) {
	return append([]DocRef(nil), w.inner[string(k.Bytes)]...), nil
}
func (w *WildcardIndex) LookupRange(lo, hi *IndexKey) ([]DocRef, error) {
	var out []DocRef
	for _, l := range w.inner {
		out = append(out, l...)
	}
	return out, nil
}
func (w *WildcardIndex) Stats() IndexStats {
	n := uint64(0)
	for _, l := range w.inner {
		n += uint64(len(l))
	}
	return IndexStats{Entries: n}
}

var _ Index = (*WildcardIndex)(nil)

// keep codec import used
var _ = codec.ParsePath
