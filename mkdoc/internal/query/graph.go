package query

import (
	"context"
	"math"
	"sort"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/doc"
)

// TraversalSpec configures a graph traversal ($graphLookup / TRAVERSE).
//
// Graph traversal over documents: edges are documents in a collection
// (or self-referencing parent/children fields), traversed with index-backed
// expansion when the source supports it, with cycle detection, depth limits,
// and breadth/depth-first modes.
//
// Field meanings follow $graphLookup:
//   - From (or legacy Collection): collection searched.
//   - StartWith / StartValues / StartWithField / StartWithExpr: seed values,
//     matched against ConnectToField.
//   - ConnectFromField (or legacy ConnectField): values extracted from each
//     matched document and matched against ConnectToField on the next step.
//   - ConnectToField: field matched against seed/connect-from values.
//   - MaxDepth: maximum expansion depth; 0 means unlimited (bounded by
//     MaxVisited).
//   - DepthField: optional field written with the document's depth (start
//     docs = 0). AsField: output field for ApplyGraphLookup.
//   - RestrictSearchWithMatch: MQL filter applied to candidate documents at
//     every step; non-matching documents are not collected or expanded.
//   - DFS: depth-first pre-order instead of breadth-first.
//   - MaxVisited: hard cap on distinct visited documents (default 100000);
//     exceeding it returns core.KindOverloaded.
type TraversalSpec struct {
	Collection   string
	StartField   string
	ConnectField string
	MaxDepth     uint32

	From                    string
	StartWith               core.Value
	StartValues             []core.Value
	StartWithField          string
	StartWithExpr           Expr
	ConnectFromField        string
	ConnectToField          string
	AsField                 string
	DepthField              string
	RestrictSearchWithMatch string
	DFS                     bool
	MaxVisited              int
	Source                  GraphSource
}

// GraphSource resolves documents for graph traversal. Implementing
// IndexedGraphSource enables index-backed expansion; otherwise Traverse scans
// FindAllGraph and filters in memory.
type GraphSource interface {
	FindAllGraph(ctx context.Context, collection string) ([]core.Document, error)
}

// IndexedGraphSource is the optional index-backed expansion seam: it returns
// documents in collection whose field equals one of values (or whose array
// field contains one of values).
type IndexedGraphSource interface {
	FindGraph(ctx context.Context, collection, field string, values []core.Value) ([]core.Document, error)
}

// CollectionGraphSource adapts a doc.CollectionHandle to GraphSource.
type CollectionGraphSource struct {
	Handle *doc.CollectionHandle
}

func (s CollectionGraphSource) FindAllGraph(ctx context.Context, collection string) ([]core.Document, error) {
	if s.Handle == nil {
		return nil, core.Newf(core.KindValidation, "graph source has no collection handle")
	}
	return s.Handle.FindAll(ctx, nil, doc.FindOptions{})
}

const graphDefaultMaxVisited = 100000

type graphResolved struct {
	from           string
	connectFrom    codec.Path
	connectTo      codec.Path
	connectFromRaw string
	connectToRaw   string
	maxDepth       uint32
	restrict       *doc.Filter
	depthField     string
	dfs            bool
	maxVisited     int
	source         GraphSource
}

func resolveTraversal(spec TraversalSpec) (graphResolved, error) {
	var g graphResolved
	g.from = spec.From
	if g.from == "" {
		g.from = spec.Collection
	}
	if g.from == "" {
		return g, core.Newf(core.KindValidation, "graph traversal requires a source collection")
	}
	if spec.Source == nil {
		return g, core.Newf(core.KindValidation, "graph traversal requires a GraphSource")
	}
	fromField := spec.ConnectFromField
	if fromField == "" {
		fromField = spec.ConnectField
	}
	toField := spec.ConnectToField
	if fromField == "" && toField != "" {
		// Symmetric traversal when only the target field is supplied.
		fromField = toField
	}
	if toField == "" {
		// With only a single legacy ConnectField, edges are references to the
		// target document's _id.
		toField = "_id"
	}
	if fromField == "" {
		return g, core.Newf(core.KindValidation, "graph traversal requires connectFromField and connectToField")
	}
	var err error
	if g.connectFrom, err = codec.ParsePath(fromField); err != nil {
		return g, err
	}
	if g.connectTo, err = codec.ParsePath(toField); err != nil {
		return g, err
	}
	g.connectFromRaw, g.connectToRaw = fromField, toField
	if spec.RestrictSearchWithMatch != "" {
		if g.restrict, err = doc.ParseFilter(spec.RestrictSearchWithMatch); err != nil {
			return g, err
		}
	}
	if spec.DepthField != "" {
		if _, err := codec.ParsePath(spec.DepthField); err != nil {
			return g, err
		}
	}
	g.maxDepth = spec.MaxDepth
	g.depthField = spec.DepthField
	g.dfs = spec.DFS
	g.maxVisited = spec.MaxVisited
	if g.maxVisited < 0 {
		return g, core.Newf(core.KindValidation, "MaxVisited must be nonnegative")
	}
	if g.maxVisited == 0 {
		g.maxVisited = graphDefaultMaxVisited
	}
	g.source = spec.Source
	return g, nil
}

// Traverse runs a graph traversal from start values.
func Traverse(spec TraversalSpec) ([]core.Document, error) {
	return TraverseContext(context.Background(), spec)
}

// TraverseContext is Traverse with cancellation support.
func TraverseContext(ctx context.Context, spec TraversalSpec) ([]core.Document, error) {
	g, err := resolveTraversal(spec)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	starts, hasAny, err := graphStartValues(spec, nil)
	if err != nil {
		return nil, err
	}
	if !hasAny || len(starts) == 0 {
		return nil, nil
	}
	return g.traverse(ctx, starts)
}

// ApplyGraphLookup evaluates $graphLookup for each input document: it computes
// startWith values per input, runs the traversal, and attaches the matched
// documents (with depthField when configured) to AsField.
func ApplyGraphLookup(ctx context.Context, spec TraversalSpec, inputs []core.Document) ([]core.Document, error) {
	if spec.AsField == "" {
		return nil, core.Newf(core.KindValidation, "$graphLookup requires 'as'")
	}
	g, err := resolveTraversal(spec)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	out := make([]core.Document, 0, len(inputs))
	cache := make(map[string][]core.Document)
	for _, in := range inputs {
		if err := ctx.Err(); err != nil {
			return nil, core.Wrap(core.KindTimeout, err, "graph lookup canceled")
		}
		starts, hasAny, err := graphStartValues(spec, in)
		if err != nil {
			return nil, err
		}
		var matched []core.Document
		if hasAny && len(starts) > 0 {
			key := graphValuesKey(starts)
			if cached, ok := cache[key]; ok {
				matched = cached
			} else {
				matched, err = g.traverse(ctx, starts)
				if err != nil {
					return nil, err
				}
				if len(cache) < 1024 {
					cache[key] = matched
				}
			}
		}
		clone := in.Clone()
		arr := make([]core.Value, len(matched))
		for i := range matched {
			arr[i] = core.Value{Kind: core.KindDocument, Doc: matched[i].Clone()}
		}
		setGraphField(&clone, spec.AsField, core.Value{Kind: core.KindArray, Array: arr})
		out = append(out, clone)
	}
	return out, nil
}

func graphStartValues(spec TraversalSpec, input core.Document) ([]core.Value, bool, error) {
	if spec.StartWithExpr != nil {
		vals, err := evalGraphStartExpr(spec.StartWithExpr, input)
		return vals, true, err
	}
	field := spec.StartWithField
	if field == "" {
		field = spec.StartField
	}
	if field != "" && input != nil {
		path, err := codec.ParsePath(field)
		if err != nil {
			return nil, false, err
		}
		var vals []core.Value
		for _, v := range codec.GetPathAll(input, path) {
			appendFlattened(&vals, v, true)
		}
		return vals, true, nil
	}
	hasAny := false
	var vals []core.Value
	for _, v := range spec.StartValues {
		appendFlattened(&vals, v, false)
		hasAny = true
	}
	if spec.StartWith.Kind != core.KindNull {
		appendFlattened(&vals, spec.StartWith, false)
		hasAny = true
	}
	if !hasAny && input != nil {
		return nil, false, core.Newf(core.KindValidation, "$graphLookup requires startWith")
	}
	if input == nil && !hasAny && field != "" {
		return nil, false, nil
	}
	return vals, hasAny, nil
}

func evalGraphStartExpr(e Expr, input core.Document) ([]core.Value, error) {
	var vals []core.Value
	switch t := e.(type) {
	case nil:
		return nil, nil
	case Literal:
		appendFlattened(&vals, t.Value, false)
	case FieldPath:
		if input == nil {
			return nil, core.Newf(core.KindValidation, "startWith field expression requires an input document")
		}
		path, err := codec.ParsePath(t.Path)
		if err != nil {
			return nil, err
		}
		for _, v := range codec.GetPathAll(input, path) {
			appendFlattened(&vals, v, true)
		}
	case ArrayExpr:
		for _, elem := range t.Elements {
			sub, err := evalGraphStartExpr(elem, input)
			if err != nil {
				return nil, err
			}
			vals = append(vals, sub...)
		}
	case ObjectExpr:
		if input == nil {
			return nil, core.Newf(core.KindValidation, "startWith object expression requires an input document")
		}
		d := make(core.Document, 0, len(t.Fields))
		for _, f := range t.Fields {
			sub, err := evalGraphStartExpr(f.Value, input)
			if err != nil {
				return nil, err
			}
			var v core.Value
			if len(sub) == 0 {
				v = core.Value{Kind: core.KindNull}
			} else if len(sub) == 1 {
				v = sub[0]
			} else {
				v = core.Value{Kind: core.KindArray, Array: sub}
			}
			d = append(d, core.Field{Key: f.Key, Value: v})
		}
		vals = append(vals, core.Value{Kind: core.KindDocument, Doc: d})
	default:
		return nil, core.Newf(core.KindUnsupported, "unsupported startWith expression %s", e.Kind())
	}
	return vals, nil
}

func appendFlattened(dst *[]core.Value, v core.Value, cloneValue bool) {
	if v.Kind == core.KindArray {
		for _, e := range v.Array {
			appendFlattened(dst, e, cloneValue)
		}
		return
	}
	if cloneValue {
		v = v.Clone()
	}
	*dst = append(*dst, v)
}

type graphValueSet struct {
	buckets map[uint64][]core.Value
	count   int
}

func newGraphValueSet() *graphValueSet {
	return &graphValueSet{buckets: make(map[uint64][]core.Value)}
}

func (s *graphValueSet) add(v core.Value) bool {
	h := core.HashValue(v)
	for _, existing := range s.buckets[h] {
		if core.EqualBSON(existing, v) {
			return false
		}
	}
	s.buckets[h] = append(s.buckets[h], v)
	s.count++
	return true
}

func (s *graphValueSet) contains(v core.Value) bool {
	for _, existing := range s.buckets[core.HashValue(v)] {
		if core.EqualBSON(existing, v) {
			return true
		}
	}
	return false
}

func (s *graphValueSet) list() []core.Value {
	out := make([]core.Value, 0, s.count)
	for _, vals := range s.buckets {
		out = append(out, vals...)
	}
	sort.Slice(out, func(i, j int) bool { return core.CompareBSON(out[i], out[j]) < 0 })
	return out
}

func graphValuesKey(values []core.Value) string {
	var b []byte
	for _, v := range values {
		raw, err := codec.EncodeBSON(core.Document{{Key: "v", Value: v}})
		if err != nil {
			continue
		}
		b = append(b, raw...)
	}
	return string(b)
}

func (g graphResolved) pathValues(doc core.Document, p codec.Path) []core.Value {
	var out []core.Value
	for _, v := range codec.GetPathAll(doc, p) {
		appendFlattened(&out, v, false)
	}
	return out
}

func (g graphResolved) findDocs(ctx context.Context, values []core.Value) ([]core.Document, error) {
	if len(values) == 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.KindTimeout, err, "graph lookup canceled")
	}
	var docs []core.Document
	var err error
	if indexed, ok := g.source.(IndexedGraphSource); ok {
		docs, err = indexed.FindGraph(ctx, g.from, g.connectToRaw, values)
	} else {
		var all []core.Document
		all, err = g.source.FindAllGraph(ctx, g.from)
		if err == nil {
			targets := newGraphValueSet()
			for _, v := range values {
				targets.add(v)
			}
			for _, d := range all {
				for _, v := range g.pathValues(d, g.connectTo) {
					if targets.contains(v) {
						docs = append(docs, d)
						break
					}
				}
			}
		}
	}
	if err != nil {
		return nil, err
	}
	return docs, nil
}

func (g graphResolved) traverse(ctx context.Context, starts []core.Value) ([]core.Document, error) {
	// Deduplicate and order the initial seed values deterministically.
	seedSet := newGraphValueSet()
	for _, v := range starts {
		seedSet.add(v)
	}
	seed := seedSet.list()
	if len(seed) == 0 {
		return nil, nil
	}
	if len(seed) > g.maxVisited {
		return nil, core.Newf(core.KindOverloaded, "graph lookup seed set exceeds memory bound %d", g.maxVisited)
	}
	visited := make(map[string]struct{})
	var results []core.Document
	addResult := func(doc core.Document, depth uint32) {
		out := doc.Clone()
		if g.depthField != "" {
			var dv core.Value
			if depth <= math.MaxInt32 {
				dv = core.Value{Kind: core.KindInt32, Int32: int32(depth)}
			} else {
				dv = core.Value{Kind: core.KindInt64, Int64: int64(depth)}
			}
			setGraphField(&out, g.depthField, dv)
		}
		results = append(results, out)
	}
	allow := func(doc core.Document) (bool, error) {
		if g.restrict == nil {
			return true, nil
		}
		return g.restrict.Match(doc)
	}
	if g.dfs {
		type frame struct {
			doc   core.Document
			depth uint32
		}
		var stack []frame
		pushDocs := func(docs []core.Document, depth uint32) error {
			sort.SliceStable(docs, func(i, j int) bool { return graphDocKey(docs[i]) < graphDocKey(docs[j]) })
			for i := len(docs) - 1; i >= 0; i-- {
				ok, err := allow(docs[i])
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
				stack = append(stack, frame{doc: docs[i], depth: depth})
			}
			if len(stack) > g.maxVisited*4+16 {
				return core.Newf(core.KindOverloaded, "graph lookup stack exceeds memory bound %d", g.maxVisited)
			}
			return nil
		}
		docs, err := g.findDocs(ctx, seed)
		if err != nil {
			return nil, err
		}
		if err := pushDocs(docs, 0); err != nil {
			return nil, err
		}
		for len(stack) > 0 {
			if err := ctx.Err(); err != nil {
				return nil, core.Wrap(core.KindTimeout, err, "graph lookup canceled")
			}
			f := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			key := graphDocKey(f.doc)
			if _, seen := visited[key]; seen {
				continue
			}
			if len(visited) >= g.maxVisited {
				return nil, core.Newf(core.KindOverloaded, "graph lookup exceeded memory bound of %d visited documents", g.maxVisited)
			}
			visited[key] = struct{}{}
			addResult(f.doc, f.depth)
			if g.maxDepth > 0 && f.depth >= g.maxDepth {
				continue
			}
			nextSet := newGraphValueSet()
			for _, v := range g.pathValues(f.doc, g.connectFrom) {
				nextSet.add(v)
			}
			if nextSet.count > g.maxVisited {
				return nil, core.Newf(core.KindOverloaded, "graph lookup frontier exceeds memory bound %d", g.maxVisited)
			}
			if nextSet.count == 0 {
				continue
			}
			children, err := g.findDocs(ctx, nextSet.list())
			if err != nil {
				return nil, err
			}
			if err := pushDocs(children, f.depth+1); err != nil {
				return nil, err
			}
		}
		return results, nil
	}
	// Breadth-first traversal: process one depth level at a time.
	frontier := seed
	for depth := uint32(0); len(frontier) > 0; depth++ {
		if err := ctx.Err(); err != nil {
			return nil, core.Wrap(core.KindTimeout, err, "graph lookup canceled")
		}
		docs, err := g.findDocs(ctx, frontier)
		if err != nil {
			return nil, err
		}
		sort.SliceStable(docs, func(i, j int) bool { return graphDocKey(docs[i]) < graphDocKey(docs[j]) })
		nextSet := newGraphValueSet()
		added := false
		for _, d := range docs {
			key := graphDocKey(d)
			if _, seen := visited[key]; seen {
				continue
			}
			ok, err := allow(d)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
			if len(visited) >= g.maxVisited {
				return nil, core.Newf(core.KindOverloaded, "graph lookup exceeded memory bound of %d visited documents", g.maxVisited)
			}
			visited[key] = struct{}{}
			addResult(d, depth)
			added = true
			if g.maxDepth > 0 && depth >= g.maxDepth {
				continue
			}
			for _, v := range g.pathValues(d, g.connectFrom) {
				nextSet.add(v)
			}
		}
		if !added {
			break
		}
		if g.maxDepth > 0 && depth >= g.maxDepth {
			break
		}
		if nextSet.count > g.maxVisited {
			return nil, core.Newf(core.KindOverloaded, "graph lookup frontier exceeds memory bound %d", g.maxVisited)
		}
		frontier = nextSet.list()
	}
	return results, nil
}

func graphDocKey(doc core.Document) string {
	if id, ok := codec.Get(doc, "_id"); ok {
		if raw, err := codec.EncodeBSON(core.Document{{Key: "_id", Value: id}}); err == nil {
			return string(raw)
		}
	}
	if raw, err := codec.EncodeBSON(doc); err == nil {
		return string(raw)
	}
	return ""
}

func setGraphField(doc *core.Document, key string, v core.Value) {
	for i := range *doc {
		if (*doc)[i].Key == key {
			(*doc)[i].Value = v
			return
		}
	}
	*doc = append(*doc, core.Field{Key: key, Value: v})
}

// TraversalSpecFromPlan builds a TraversalSpec from a PlanTraverse/PlanLookup
// logical plan node.
func TraversalSpecFromPlan(plan *LogicalPlan, source GraphSource) (TraversalSpec, error) {
	if plan == nil {
		return TraversalSpec{}, core.Newf(core.KindValidation, "nil plan for graph traversal")
	}
	spec := TraversalSpec{
		Source:   source,
		AsField:  plan.AsField,
		MaxDepth: plan.Depth,
	}
	spec.From = plan.RightCollection
	if spec.From == "" {
		spec.From = plan.Collection
	}
	if plan.Join != nil {
		if spec.AsField == "" {
			spec.AsField = plan.Join.AsField
		}
		spec.ConnectFromField = plan.Join.LocalField
		spec.ConnectToField = plan.Join.ForeignField
	}
	if spec.ConnectFromField == "" {
		spec.ConnectFromField = plan.LocalField
	}
	if spec.ConnectToField == "" {
		spec.ConnectToField = plan.ForeignField
	}
	if plan.Start != "" {
		spec.StartWithField = plan.Start
	}
	if plan.Predicate != "" {
		spec.RestrictSearchWithMatch = plan.Predicate
	}
	return spec, nil
}
