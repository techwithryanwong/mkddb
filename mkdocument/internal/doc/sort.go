package doc

import (
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// SortSpec is a parsed sort specification: direction per path, collation hook,
// Mongo array sort semantics, and top-K heap support (task M2-06).
//
// Sorting semantics:
//   - documents are ordered by each SortKey in sequence using BSON comparison
//     order via core.CompareBSON (with a collation hook for strings)
//   - a missing field sorts as null
//   - sorting on an array field uses its smallest element for ascending sort
//     and its largest element for descending sort
//   - if a document has array values for two or more sort keys, comparison
//     fails with KindValidation ("parallel arrays") like MongoDB
//   - sorting is stable: equal keys preserve input order
type SortSpec struct {
	Raw  string
	Keys []SortKey
	// Collation is a forward-compatible Mongo collation specification. When
	// Collation.Compare is set (or StringCompare is set) it is used for string
	// comparisons; otherwise simple binary UTF-8 ordering is used (v1).
	Collation     *SortCollation
	StringCompare func(a, b string) int

	parsedPaths []codec.Path
}

// SortKey is one component of a sort specification. Dir is +1 (ascending) or
// -1 (descending).
type SortKey struct {
	Path string
	Dir  int
}

// Descending reports whether the key sorts in descending order.
func (k SortKey) Descending() bool { return k.Dir < 0 }

// SortCollation mirrors the Mongo collation specification fields for forward
// compatibility. The Compare hook supplies the collation implementation (the
// collation package fills it in M2-15); when nil, binary string order is used.
type SortCollation struct {
	Locale          string
	Strength        int
	CaseLevel       bool
	CaseFirst       string
	CaseSensitive   bool
	NumericOrdering bool
	Alternate       string
	MaxVariable     string
	Normalization   bool
	Backwards       bool
	Compare         func(a, b string) int
}

// ParseSort parses a sort specification such as `{"a": 1, "b": -1}`. An empty
// string is the empty sort (no ordering).
func ParseSort(raw string) (*SortSpec, error) {
	spec := &SortSpec{Raw: raw}
	if strings.TrimSpace(raw) == "" {
		return spec, nil
	}
	if len(raw) > core.MaxDocumentBytes {
		return nil, mqValidation("sort specification size %d exceeds limit %d", len(raw), core.MaxDocumentBytes)
	}
	doc, err := codec.FromJSON(raw)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(doc))
	for _, f := range doc {
		if strings.HasPrefix(f.Key, "$") {
			return nil, mqValidation("sort key %q must not start with '$'", f.Key)
		}
		if seen[f.Key] {
			return nil, mqValidation("duplicate sort key %q", f.Key)
		}
		seen[f.Key] = true
		p, perr := codec.ParsePath(f.Key)
		if perr != nil {
			return nil, core.Wrap(core.KindValidation, perr, "invalid sort path %q", f.Key)
		}
		if p.Wildcard {
			return nil, mqValidation("wildcard sort path %q is not supported", f.Key)
		}
		if len(p.Segments) == 0 {
			return nil, mqValidation("empty sort path")
		}
		for _, seg := range p.Segments {
			if strings.HasPrefix(seg.Raw, "$") {
				return nil, mqValidation("positional sort path %q is not supported", f.Key)
			}
		}
		dir, ok := mqExactInt64(f.Value)
		if !ok || (dir != 1 && dir != -1) {
			return nil, mqValidation("sort direction for %q must be 1 or -1, got %s", f.Key, mqValueString(f.Value))
		}
		spec.Keys = append(spec.Keys, SortKey{Path: f.Key, Dir: int(dir)})
		spec.parsedPaths = append(spec.parsedPaths, p)
	}
	return spec, nil
}

// IsEmpty reports whether the sort has no keys.
func (s *SortSpec) IsEmpty() bool {
	if s == nil {
		return true
	}
	if len(s.Keys) > 0 {
		return false
	}
	if strings.TrimSpace(s.Raw) == "" {
		return true
	}
	parsed, err := ParseSort(s.Raw)
	if err != nil {
		return false
	}
	return len(parsed.Keys) == 0
}

type preparedSortKey struct {
	path codec.Path
	dir  int
}

// prepared returns the validated keys for s, lazily parsing Raw when the spec
// was constructed directly as &SortSpec{Raw: ...}.
func (s *SortSpec) prepared() ([]preparedSortKey, error) {
	if s == nil {
		return nil, nil
	}
	if len(s.Keys) == 0 {
		if strings.TrimSpace(s.Raw) == "" {
			return nil, nil
		}
		parsed, err := ParseSort(s.Raw)
		if err != nil {
			return nil, err
		}
		if len(parsed.Keys) == 0 {
			return nil, nil
		}
		return parsed.prepared()
	}
	out := make([]preparedSortKey, len(s.Keys))
	for i, k := range s.Keys {
		if k.Dir != 1 && k.Dir != -1 {
			return nil, mqValidation("sort direction for %q must be 1 or -1", k.Path)
		}
		var p codec.Path
		if len(s.parsedPaths) == len(s.Keys) && len(s.parsedPaths[i].Segments) > 0 {
			p = s.parsedPaths[i]
		} else {
			var err error
			p, err = codec.ParsePath(k.Path)
			if err != nil {
				return nil, core.Wrap(core.KindValidation, err, "invalid sort path %q", k.Path)
			}
		}
		if p.Wildcard || len(p.Segments) == 0 {
			return nil, mqValidation("invalid sort path %q", k.Path)
		}
		for _, seg := range p.Segments {
			if strings.HasPrefix(seg.Raw, "$") {
				return nil, mqValidation("positional sort path %q is not supported", k.Path)
			}
		}
		out[i] = preparedSortKey{path: p, dir: k.Dir}
	}
	return out, nil
}

func (s *SortSpec) compareStrings(a, b string) int {
	if s.StringCompare != nil {
		return s.StringCompare(a, b)
	}
	if s.Collation != nil && s.Collation.Compare != nil {
		return s.Collation.Compare(a, b)
	}
	return strings.Compare(a, b)
}

func (s *SortSpec) compareValues(a, b core.Value) int {
	if a.Kind == core.KindString && b.Kind == core.KindString {
		c := s.compareStrings(a.Str, b.Str)
		if c != 0 {
			return c
		}
		// Equal under the collation hook; fall back to exact bytes for
		// deterministic tie-breaking? Equal keys should remain tie (0) for
		// stability, so return 0.
		return 0
	}
	return core.CompareBSON(a, b)
}

// resolveSortKey extracts the sort value for one key from doc. It returns the
// selected element (min for ascending, max for descending) when the path
// resolves to an array (or fans out through an array), plus whether the key
// involved an array (used to detect parallel-array sorts).
func (s *SortSpec) resolveSortKey(doc core.Document, pk preparedSortKey) (core.Value, bool) {
	rawVals := mqPathValues(doc, pk.path)
	if len(rawVals) == 0 {
		return core.Value{Kind: core.KindNull}, false
	}
	hasArray := len(rawVals) > 1
	var flat []core.Value
	var flatten func(v core.Value)
	flatten = func(v core.Value) {
		if v.Kind == core.KindArray {
			hasArray = true
			for _, e := range v.Array {
				flatten(e)
			}
			return
		}
		flat = append(flat, v)
	}
	for _, v := range rawVals {
		flatten(v)
	}
	if len(flat) == 0 {
		// Empty array (or arrays of empty arrays): treat as null for ordering.
		return core.Value{Kind: core.KindNull}, hasArray
	}
	best := flat[0]
	for _, v := range flat[1:] {
		c := s.compareValues(v, best)
		if pk.dir < 0 {
			if c > 0 {
				best = v
			}
		} else if c < 0 {
			best = v
		}
	}
	return best, hasArray
}

// resolveDocSortKeys resolves all sort values for doc and enforces Mongo's
// parallel-array restriction.
func (s *SortSpec) resolveDocSortKeys(doc core.Document, keys []preparedSortKey) ([]core.Value, error) {
	vals := make([]core.Value, len(keys))
	arrayKeys := 0
	for i, pk := range keys {
		v, isArr := s.resolveSortKey(doc, pk)
		if isArr {
			arrayKeys++
		}
		vals[i] = v
	}
	if arrayKeys > 1 {
		return nil, mqValidation("cannot sort with keys that are parallel arrays")
	}
	return vals, nil
}

func (s *SortSpec) compareResolved(aVals, bVals []core.Value, keys []preparedSortKey) int {
	for i := range keys {
		c := s.compareValues(aVals[i], bVals[i])
		if c != 0 {
			if keys[i].dir < 0 {
				return -c
			}
			return c
		}
	}
	return 0
}

// Compare compares two documents under the sort order. It returns -1, 0, +1
// and an error when a document contains arrays for two or more sort keys.
func (s *SortSpec) Compare(a, b core.Document) (int, error) {
	keys, err := s.prepared()
	if err != nil {
		return 0, err
	}
	if len(keys) == 0 {
		return 0, nil
	}
	aVals, err := s.resolveDocSortKeys(a, keys)
	if err != nil {
		return 0, err
	}
	bVals, err := s.resolveDocSortKeys(b, keys)
	if err != nil {
		return 0, err
	}
	return s.compareResolved(aVals, bVals, keys), nil
}

// CompareDocs is an alias for Compare.
func (s *SortSpec) CompareDocs(a, b core.Document) (int, error) { return s.Compare(a, b) }

// Less reports whether a sorts before b.
func (s *SortSpec) Less(a, b core.Document) (bool, error) {
	c, err := s.Compare(a, b)
	if err != nil {
		return false, err
	}
	return c < 0, nil
}

// SortDocs stably sorts docs in place according to the spec. It returns an
// error if any document has parallel array sort keys.
func (s *SortSpec) SortDocs(docs []core.Document) error {
	keys, err := s.prepared()
	if err != nil {
		return err
	}
	if len(keys) == 0 || len(docs) <= 1 {
		if len(keys) > 0 {
			for _, d := range docs {
				if _, err := s.resolveDocSortKeys(d, keys); err != nil {
					return err
				}
			}
		}
		return nil
	}
	type item struct {
		doc  core.Document
		vals []core.Value
	}
	items := make([]item, len(docs))
	for i, d := range docs {
		vals, rerr := s.resolveDocSortKeys(d, keys)
		if rerr != nil {
			return rerr
		}
		items[i] = item{doc: d, vals: vals}
	}
	// Stable insertion/merge via standard library; compare only resolved values
	// so no error can occur inside the comparator.
	stableSortSlice(items, func(a, b item) bool {
		return s.compareResolved(a.vals, b.vals, keys) < 0
	})
	for i := range items {
		docs[i] = items[i].doc
	}
	return nil
}

// Sort is an alias for SortDocs.
func (s *SortSpec) Sort(docs []core.Document) error { return s.SortDocs(docs) }

// SortDocuments is a convenience wrapper around (*SortSpec).SortDocs.
func SortDocuments(docs []core.Document, spec *SortSpec) error {
	if spec == nil {
		return nil
	}
	return spec.SortDocs(docs)
}

// stableSortSlice is sort.SliceStable specialized to avoid importing sort in
// every helper; it preserves input order for equal elements.
func stableSortSlice[T any](items []T, less func(a, b T) bool) {
	// Merge sort gives guaranteed stability and avoids reflect-based overhead.
	buf := make([]T, len(items))
	var ms func(lo, hi int)
	ms = func(lo, hi int) {
		if hi-lo <= 1 {
			return
		}
		mid := lo + (hi-lo)/2
		ms(lo, mid)
		ms(mid, hi)
		i, j, k := lo, mid, lo
		for i < mid && j < hi {
			if less(items[j], items[i]) {
				buf[k] = items[j]
				j++
			} else {
				buf[k] = items[i]
				i++
			}
			k++
		}
		for i < mid {
			buf[k] = items[i]
			i++
			k++
		}
		for j < hi {
			buf[k] = items[j]
			j++
			k++
		}
		copy(items[lo:hi], buf[lo:hi])
	}
	ms(0, len(items))
}

// TopKHeap maintains the best k documents under a sort spec using a bounded
// max-heap (root is the worst retained document). Push is O(log k) and memory
// is O(k).
type TopKHeap struct {
	spec  *SortSpec
	keys  []preparedSortKey
	limit int
	seq   int
	items []topKItem
}

type topKItem struct {
	doc  core.Document
	vals []core.Value
	seq  int
}

// TopK is an alias for TopKHeap.
type TopK = TopKHeap

// NewTopK creates a TopK heap retaining the first limit documents in sort
// order. limit <= 0 discards every pushed document.
func NewTopK(spec *SortSpec, limit int) (*TopKHeap, error) {
	if spec == nil {
		spec = &SortSpec{}
	}
	keys, err := spec.prepared()
	if err != nil {
		return nil, err
	}
	return &TopKHeap{spec: spec, keys: keys, limit: limit}, nil
}

// NewTopKHeap is an alias for NewTopK.
func NewTopKHeap(spec *SortSpec, limit int) (*TopKHeap, error) { return NewTopK(spec, limit) }

// worse reports whether a should be considered worse than b in the retained
// set (i.e. sorts after b, or ties with a later input sequence).
func (h *TopKHeap) worse(a, b topKItem) bool {
	c := h.spec.compareResolved(a.vals, b.vals, h.keys)
	if c != 0 {
		return c > 0
	}
	return a.seq > b.seq
}

// Push considers doc for the top-k set.
func (h *TopKHeap) Push(doc core.Document) error {
	if h == nil {
		return core.Newf(core.KindInternal, "nil TopKHeap")
	}
	if h.limit <= 0 {
		return nil
	}
	vals, err := h.spec.resolveDocSortKeys(doc, h.keys)
	if err != nil {
		return err
	}
	item := topKItem{doc: doc.Clone(), vals: vals, seq: h.seq}
	h.seq++
	if len(h.items) < h.limit {
		h.items = append(h.items, item)
		h.siftUp(len(h.items) - 1)
		return nil
	}
	// Root holds the worst retained item. Replace only if the new item is
	// strictly better than the root.
	if h.worse(h.items[0], item) {
		h.items[0] = item
		h.siftDown(0)
	}
	return nil
}

func (h *TopKHeap) siftUp(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !h.worse(h.items[i], h.items[parent]) {
			break
		}
		h.items[i], h.items[parent] = h.items[parent], h.items[i]
		i = parent
	}
}

func (h *TopKHeap) siftDown(i int) {
	n := len(h.items)
	for {
		left := 2*i + 1
		if left >= n {
			return
		}
		worst := left
		if right := left + 1; right < n && h.worse(h.items[right], h.items[left]) {
			worst = right
		}
		if !h.worse(h.items[worst], h.items[i]) {
			return
		}
		h.items[i], h.items[worst] = h.items[worst], h.items[i]
		i = worst
	}
}

// Len returns the number of retained documents.
func (h *TopKHeap) Len() int {
	if h == nil {
		return 0
	}
	return len(h.items)
}

// Docs returns the retained documents in final sort order.
func (h *TopKHeap) Docs() []core.Document {
	if h == nil || len(h.items) == 0 {
		return nil
	}
	items := append([]topKItem(nil), h.items...)
	stableSortSlice(items, func(a, b topKItem) bool {
		c := h.spec.compareResolved(a.vals, b.vals, h.keys)
		if c != 0 {
			return c < 0
		}
		return a.seq < b.seq
	})
	out := make([]core.Document, len(items))
	for i := range items {
		out[i] = items[i].doc
	}
	return out
}

// Result is an alias for Docs.
func (h *TopKHeap) Result() []core.Document { return h.Docs() }

// SortTopK returns the first limit documents of docs in sort order, computed
// with the bounded TopKHeap.
func SortTopK(docs []core.Document, spec *SortSpec, limit int) ([]core.Document, error) {
	if limit <= 0 {
		return []core.Document{}, nil
	}
	heap, err := NewTopK(spec, limit)
	if err != nil {
		return nil, err
	}
	for _, d := range docs {
		if err := heap.Push(d); err != nil {
			return nil, err
		}
	}
	return heap.Docs(), nil
}
