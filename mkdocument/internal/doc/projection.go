package doc

import (
	"math"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Projection implements include/exclude, `_id` special-casing, `$slice`,
// `$elemMatch`, and rejects (for now) positional `$` and computed aggregation
// expressions. See task M2-06 and COMPATIBILITY.md.
//
// Rules (Mongo-compatible):
//   - inclusion and exclusion cannot be mixed, except `_id: 0` may accompany
//     inclusions and `_id: 1` may accompany exclusions
//   - an empty projection returns the full document
//   - `$slice` by itself is treated as an exclusion projection (it modifies
//     the specified field and keeps all other fields)
//   - `$elemMatch` is an inclusion projection field (returns only `_id` and the
//     field with the first matching array element)
//   - output fields preserve the original document's field order
//   - `$slice` of an array and a nested field under that array are a path
//     collision and rejected
//   - positional `$` paths and computed projection fields are rejected with a
//     validation error until the M4 aggregation hook lands
type Projection struct {
	Raw string // serialized projection spec; empty = full document

	spec *projectionSpec
}

type projectionSpec struct {
	root       *projNode
	inclusion  bool
	idExcluded bool
	idIncluded bool
	hasNonID   bool
	fieldCount int
}

type projNode struct {
	children map[string]*projNode
	exclude  bool
	slice    *projSliceSpec
	elem     mqElemMatchFunc
	elemExpr string
}

type projSliceSpec struct {
	// single: take n elements (n >= 0 from start, n < 0 from end).
	single bool
	n      int64
	// pair: skip then return limit elements.
	skip  int64
	limit int64
}

func (s *projSliceSpec) apply(arr []core.Value) []core.Value {
	if s == nil {
		return cloneValues(arr)
	}
	l := int64(len(arr))
	if s.single {
		if s.n >= 0 {
			end := s.n
			if end > l {
				end = l
			}
			return cloneValues(arr[:end])
		}
		start := l + s.n
		if start < 0 {
			start = 0
		}
		return cloneValues(arr[start:])
	}
	var start int64
	if s.skip >= 0 {
		start = s.skip
		if start > l {
			start = l
		}
	} else {
		start = l + s.skip
		if start < 0 {
			start = 0
		}
	}
	end := start + s.limit
	if end > l {
		end = l
	}
	if end < start {
		end = start
	}
	return cloneValues(arr[start:end])
}

func cloneValues(vals []core.Value) []core.Value {
	out := make([]core.Value, len(vals))
	for i := range vals {
		out[i] = vals[i].Clone()
	}
	return out
}

// ParseProjection parses and compiles a projection specification. An empty
// string is the empty projection (full document).
func ParseProjection(raw string) (*Projection, error) {
	spec, err := compileProjection(raw)
	if err != nil {
		return nil, err
	}
	return &Projection{Raw: raw, spec: spec}, nil
}

// NewProjection is an alias for ParseProjection.
func NewProjection(raw string) (*Projection, error) { return ParseProjection(raw) }

// TopLevelIncludeFields returns the set of top-level document fields required
// by an inclusion projection (always including _id), or nil when the
// projection is an exclusion/full projection that needs every field.
func (p *Projection) TopLevelIncludeFields() map[string]bool {
	if p == nil || p.spec == nil || !p.spec.inclusion {
		return nil
	}
	out := map[string]bool{"_id": true}
	for name := range p.spec.root.children {
		out[name] = true
	}
	return out
}

func compileProjection(raw string) (*projectionSpec, error) {
	spec := &projectionSpec{root: &projNode{children: make(map[string]*projNode)}}
	if strings.TrimSpace(raw) == "" {
		return spec, nil
	}
	if len(raw) > core.MaxDocumentBytes {
		return nil, mqValidation("projection size %d exceeds limit %d", len(raw), core.MaxDocumentBytes)
	}
	doc, err := codec.FromJSON(raw)
	if err != nil {
		return nil, err
	}
	if err := core.ValidateProjectionFields(len(doc)); err != nil {
		return nil, err
	}
	type pathRef struct {
		p   codec.Path
		raw string
	}
	var paths []pathRef
	hasNonIDInclude := false
	hasNonIDExclude := false
	seenKeys := map[string]bool{}
	for _, f := range doc {
		if seenKeys[f.Key] {
			return nil, mqValidation("duplicate projection field %q", f.Key)
		}
		seenKeys[f.Key] = true
		if strings.HasPrefix(f.Key, "$") {
			return nil, mqValidation("projection field %q must not start with '$'", f.Key)
		}
		p, perr := codec.ParsePath(f.Key)
		if perr != nil {
			return nil, core.Wrap(core.KindValidation, perr, "invalid projection path %q", f.Key)
		}
		if p.Wildcard {
			return nil, mqValidation("wildcard projection path %q is not supported", f.Key)
		}
		if len(p.Segments) == 0 {
			return nil, mqValidation("empty projection path")
		}
		for _, seg := range p.Segments {
			if strings.HasPrefix(seg.Raw, "$") {
				return nil, mqValidation("positional projection path %q is not supported yet", f.Key)
			}
		}
		// Parse the value into a leaf node operation.
		leaf, kind, err := parseProjectionValue(f.Key, f.Value)
		if err != nil {
			return nil, err
		}
		isID := p.Dotted() == "_id"
		if !isID {
			spec.hasNonID = true
		}
		switch kind {
		case projKindInclude:
			if !isID {
				hasNonIDInclude = true
			} else {
				spec.idIncluded = true
			}
		case projKindExclude:
			if !isID {
				hasNonIDExclude = true
			} else {
				spec.idExcluded = true
			}
		case projKindElemMatch:
			if !isID {
				hasNonIDInclude = true
			}
		case projKindSlice:
			// Slice is neutral for mode selection (treated as exclusion when
			// alone) and applies to an included or excluded projection field.
		}
		if isID && (kind == projKindInclude || kind == projKindExclude) {
			// _id boolean is tracked on the spec; no tree leaf is needed.
		} else {
			insertProjPath(spec.root, p, leaf)
		}
		paths = append(paths, pathRef{p: p, raw: f.Key})
		spec.fieldCount++
	}
	// Path collision detection (prefix relation either direction).
	for i := 0; i < len(paths); i++ {
		for j := i + 1; j < len(paths); j++ {
			if projPathsCollide(paths[i].p, paths[j].p) {
				return nil, mqValidation("projection path collision between %q and %q", paths[i].raw, paths[j].raw)
			}
		}
	}
	if hasNonIDInclude && hasNonIDExclude {
		return nil, mqValidation("projection cannot mix inclusion and exclusion (except _id)")
	}
	if hasNonIDInclude {
		spec.inclusion = true
	} else if hasNonIDExclude {
		spec.inclusion = false
	} else if spec.idIncluded && !spec.idExcluded && spec.fieldCount == 1 {
		// Only {_id: 1}: inclusion of _id alone.
		spec.inclusion = true
	} else {
		// Only $slice and/or _id:0 (default exclusion) or empty.
		spec.inclusion = false
	}
	return spec, nil
}

type projValueKind int

const (
	projKindInclude projValueKind = iota
	projKindExclude
	projKindSlice
	projKindElemMatch
)

func parseProjectionValue(field string, v core.Value) (*projNode, projValueKind, error) {
	switch v.Kind {
	case core.KindBool:
		if v.Bool {
			return &projNode{}, projKindInclude, nil
		}
		return &projNode{exclude: true}, projKindExclude, nil
	case core.KindInt32:
		return parseProjectionNumber(field, int64(v.Int32), v)
	case core.KindInt64:
		return parseProjectionNumber(field, v.Int64, v)
	case core.KindDouble:
		if math.IsNaN(v.Double) || math.IsInf(v.Double, 0) || v.Double != math.Trunc(v.Double) {
			return nil, 0, mqValidation("projection value for %q must be 0 or 1", field)
		}
		return parseProjectionNumber(field, int64(v.Double), v)
	case core.KindDocument:
		if len(v.Doc) == 0 {
			return nil, 0, mqValidation("projection value for %q is an empty object; use 0/1, $slice or $elemMatch", field)
		}
		if len(v.Doc) > 1 {
			// Could be a mix of $slice/$elemMatch and other keys, or an object
			// expression for a computed field.
			for _, f := range v.Doc {
				if !strings.HasPrefix(f.Key, "$") || (f.Key != "$slice" && f.Key != "$elemMatch") {
					return nil, 0, mqValidation("computed projection fields are not supported in find projection (field %q)", field)
				}
			}
			return nil, 0, mqValidation("projection value for %q may contain only one of $slice or $elemMatch", field)
		}
		op := v.Doc[0]
		switch op.Key {
		case "$slice":
			sl, err := parseProjSlice(op.Value, field)
			if err != nil {
				return nil, 0, err
			}
			return &projNode{slice: sl}, projKindSlice, nil
		case "$elemMatch":
			if op.Value.Kind != core.KindDocument {
				return nil, 0, mqValidation("$elemMatch projection for %q requires a query document", field)
			}
			sub, explain, err := mqCompileElemMatch(op.Value.Doc, 1)
			if err != nil {
				return nil, 0, err
			}
			return &projNode{elem: sub, elemExpr: explain}, projKindElemMatch, nil
		case "$meta":
			if op.Value.Kind == core.KindString && op.Value.Str == "textScore" {
				return &projNode{}, projKindInclude, nil
			}
			return nil, 0, mqValidation("unsupported $meta projection value for %q", field)
		default:
			if strings.HasPrefix(op.Key, "$") {
				return nil, 0, mqValidation("computed projection fields are not supported in find projection (operator %q on field %q)", op.Key, field)
			}
			return nil, 0, mqValidation("projection value for %q must be 0/1, $slice, or $elemMatch", field)
		}
	default:
		// Strings/arrays/etc are aggregation expressions (computed fields).
		return nil, 0, mqValidation("computed projection fields are not supported in find projection (field %q); use aggregation $project", field)
	}
}

func parseProjectionNumber(field string, n int64, v core.Value) (*projNode, projValueKind, error) {
	if n == 0 {
		return &projNode{exclude: true}, projKindExclude, nil
	}
	if n == 1 {
		return &projNode{}, projKindInclude, nil
	}
	return nil, 0, mqValidation("projection value for %q must be 0 or 1, got %s", field, mqValueString(v))
}

func parseProjSlice(v core.Value, field string) (*projSliceSpec, error) {
	switch v.Kind {
	case core.KindArray:
		if len(v.Array) != 2 {
			return nil, mqValidation("$slice on %q requires a number or a [skip, limit] array of 2 integers", field)
		}
		skip, ok1 := mqExactInt64(v.Array[0])
		limit, ok2 := mqExactInt64(v.Array[1])
		if !ok1 || !ok2 {
			return nil, mqValidation("$slice skip and limit on %q must be integers", field)
		}
		if limit < 0 {
			return nil, mqValidation("$slice return count on %q must be non-negative, got %d", field, limit)
		}
		return &projSliceSpec{skip: skip, limit: limit}, nil
	default:
		n, ok := mqExactInt64(v)
		if !ok {
			return nil, mqValidation("$slice on %q must be an integer or [skip, limit]", field)
		}
		return &projSliceSpec{single: true, n: n}, nil
	}
}

func insertProjPath(root *projNode, p codec.Path, leaf *projNode) {
	cur := root
	for _, seg := range p.Segments[:len(p.Segments)-1] {
		if cur.children == nil {
			cur.children = make(map[string]*projNode)
		}
		next := cur.children[seg.Raw]
		if next == nil {
			next = &projNode{children: make(map[string]*projNode)}
			cur.children[seg.Raw] = next
		}
		cur = next
	}
	if cur.children == nil {
		cur.children = make(map[string]*projNode)
	}
	last := p.Segments[len(p.Segments)-1].Raw
	cur.children[last] = leaf
}

func projPathsCollide(a, b codec.Path) bool {
	n := len(a.Segments)
	if len(b.Segments) < n {
		n = len(b.Segments)
	}
	for i := 0; i < n; i++ {
		if a.Segments[i].Raw != b.Segments[i].Raw {
			return false
		}
	}
	// Equal up to the shorter path => one is a prefix/duplicate of the other.
	return true
}

// Apply projects doc according to the spec. Empty Raw returns a deep copy of
// the document. The input document is never mutated, and returned values do
// not alias its nested slices/documents.
func (p Projection) Apply(doc core.Document) (core.Document, error) {
	spec := p.spec
	if spec == nil {
		compiled, err := compileProjection(p.Raw)
		if err != nil {
			return nil, err
		}
		spec = compiled
	}
	if spec.fieldCount == 0 && !spec.idExcluded {
		return doc.Clone(), nil
	}
	if spec.inclusion {
		return projIncludeDocument(doc, spec.root, true, spec.idExcluded), nil
	}
	return projExcludeDocument(doc, spec.root, true, spec.idExcluded), nil
}

func projIncludeDocument(doc core.Document, node *projNode, isRoot bool, idExcluded bool) core.Document {
	out := make(core.Document, 0, len(doc))
	for _, f := range doc {
		if isRoot && f.Key == "_id" {
			if idExcluded {
				continue
			}
			if child := node.children["_id"]; child != nil {
				if v, ok := projIncludeValue(f.Value, child); ok {
					out = append(out, core.Field{Key: f.Key, Value: v})
				}
				continue
			}
			out = append(out, core.Field{Key: f.Key, Value: f.Value.Clone()})
			continue
		}
		child := node.children[f.Key]
		if child == nil {
			continue
		}
		if v, ok := projIncludeValue(f.Value, child); ok {
			out = append(out, core.Field{Key: f.Key, Value: v})
		}
	}
	return out
}

func projIncludeValue(v core.Value, node *projNode) (core.Value, bool) {
	if node.slice != nil {
		if v.Kind == core.KindArray {
			return core.Value{Kind: core.KindArray, Array: node.slice.apply(v.Array)}, true
		}
		return v.Clone(), true
	}
	if node.elem != nil {
		if v.Kind != core.KindArray {
			return core.Value{}, false
		}
		elem, ok, err := mqElemMatchArray(v, node.elem)
		if err != nil || !ok {
			return core.Value{}, false
		}
		return core.Value{Kind: core.KindArray, Array: []core.Value{elem.Clone()}}, true
	}
	if len(node.children) > 0 {
		switch v.Kind {
		case core.KindDocument:
			return core.Value{Kind: core.KindDocument, Doc: projIncludeDocument(v.Doc, node, false, false)}, true
		case core.KindArray:
			out := make([]core.Value, 0, len(v.Array))
			for _, e := range v.Array {
				switch e.Kind {
				case core.KindDocument:
					out = append(out, core.Value{Kind: core.KindDocument, Doc: projIncludeDocument(e.Doc, node, false, false)})
				case core.KindArray:
					if pv, ok := projIncludeValue(e, node); ok {
						out = append(out, pv)
					}
				default:
					// Scalar array elements have no subfields to project.
				}
			}
			return core.Value{Kind: core.KindArray, Array: out}, true
		default:
			return core.Value{}, false
		}
	}
	// Leaf include: keep the whole value.
	return v.Clone(), true
}

func projExcludeDocument(doc core.Document, node *projNode, isRoot bool, idExcluded bool) core.Document {
	out := make(core.Document, 0, len(doc))
	for _, f := range doc {
		if isRoot && f.Key == "_id" && idExcluded {
			continue
		}
		child := node.children[f.Key]
		if child == nil {
			out = append(out, core.Field{Key: f.Key, Value: f.Value.Clone()})
			continue
		}
		if v, ok := projExcludeValue(f.Value, child); ok {
			out = append(out, core.Field{Key: f.Key, Value: v})
		}
	}
	return out
}

func projExcludeValue(v core.Value, node *projNode) (core.Value, bool) {
	if node.exclude {
		return core.Value{}, false
	}
	if node.slice != nil {
		if v.Kind == core.KindArray {
			return core.Value{Kind: core.KindArray, Array: node.slice.apply(v.Array)}, true
		}
		return v.Clone(), true
	}
	if node.elem != nil {
		// $elemMatch in exclusion mode is rejected during parsing; treat as
		// no-op defensively.
		return v.Clone(), true
	}
	if len(node.children) > 0 {
		switch v.Kind {
		case core.KindDocument:
			return core.Value{Kind: core.KindDocument, Doc: projExcludeDocument(v.Doc, node, false, false)}, true
		case core.KindArray:
			out := make([]core.Value, 0, len(v.Array))
			for _, e := range v.Array {
				switch e.Kind {
				case core.KindDocument:
					out = append(out, core.Value{Kind: core.KindDocument, Doc: projExcludeDocument(e.Doc, node, false, false)})
				case core.KindArray:
					if pv, ok := projExcludeValue(e, node); ok {
						out = append(out, pv)
					}
				default:
					out = append(out, e.Clone())
				}
			}
			return core.Value{Kind: core.KindArray, Array: out}, true
		default:
			return v.Clone(), true
		}
	}
	// Leaf with no operation should not occur in exclusion mode; keep value.
	return v.Clone(), true
}
