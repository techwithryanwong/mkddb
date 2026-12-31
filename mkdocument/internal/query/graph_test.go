package query

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func intVal(n int32) core.Value { return core.Value{Kind: core.KindInt32, Int32: n} }

func nodeDoc(id, parent int32, group string) core.Document {
	return core.Document{
		{Key: "_id", Value: intVal(id)},
		{Key: "parent", Value: intVal(parent)},
		{Key: "group", Value: strVal(group)},
	}
}

func employeeDoc(id, name, manager, dept string) core.Document {
	d := core.Document{
		{Key: "_id", Value: strVal(id)},
		{Key: "name", Value: strVal(name)},
		{Key: "dept", Value: strVal(dept)},
	}
	if manager != "" {
		d = append(d, core.Field{Key: "manager", Value: strVal(manager)})
	}
	return d
}

type memGraphSource struct {
	mu           sync.Mutex
	collections  map[string][]core.Document
	allCalls     int
	indexedCalls int
}

func (s *memGraphSource) FindAllGraph(ctx context.Context, collection string) ([]core.Document, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.allCalls++
	docs := s.collections[collection]
	out := make([]core.Document, len(docs))
	for i, d := range docs {
		out[i] = d.Clone()
	}
	return out, nil
}

func (s *memGraphSource) FindGraph(ctx context.Context, collection, field string, values []core.Value) ([]core.Document, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.indexedCalls++
	path, err := codec.ParsePath(field)
	if err != nil {
		return nil, err
	}
	targets := newGraphValueSet()
	for _, v := range values {
		targets.add(v)
	}
	var out []core.Document
	for _, d := range s.collections[collection] {
		match := false
		for _, v := range codec.GetPathAll(d, path) {
			var flat []core.Value
			appendFlattened(&flat, v, false)
			for _, fv := range flat {
				if targets.contains(fv) {
					match = true
					break
				}
			}
			if match {
				break
			}
		}
		if match {
			out = append(out, d.Clone())
		}
	}
	return out, nil
}

type scanOnlySource struct {
	docs  []core.Document
	calls int
}

func (s *scanOnlySource) FindAllGraph(ctx context.Context, _ string) ([]core.Document, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.calls++
	out := make([]core.Document, len(s.docs))
	for i, d := range s.docs {
		out[i] = d.Clone()
	}
	return out, nil
}

func graphNodeDocs() []core.Document {
	return []core.Document{
		nodeDoc(1, 0, "a"),
		nodeDoc(2, 1, "a"),
		nodeDoc(3, 2, "a"),
		nodeDoc(4, 3, "b"),
		nodeDoc(5, 2, "a"),
		nodeDoc(6, 6, "a"),
		nodeDoc(7, 8, "a"),
		nodeDoc(8, 7, "a"),
	}
}

func docIDs(docs []core.Document) []core.Value {
	out := make([]core.Value, len(docs))
	for i, d := range docs {
		id, _ := codec.Get(d, "_id")
		out[i] = id
	}
	return out
}

func docIntField(t *testing.T, d core.Document, key string) int32 {
	t.Helper()
	v, ok := codec.Get(d, key)
	if !ok || (v.Kind != core.KindInt32 && v.Kind != core.KindInt64) {
		t.Fatalf("field %q missing/not int in %+v", key, d)
	}
	if v.Kind == core.KindInt64 {
		return int32(v.Int64)
	}
	return v.Int32
}

func TestGraphTraverseMultiHopCyclesDepthRestrict(t *testing.T) {
	src := &memGraphSource{collections: map[string][]core.Document{"nodes": graphNodeDocs()}}
	base := TraversalSpec{
		From:             "nodes",
		ConnectFromField: "_id",
		ConnectToField:   "parent",
		DepthField:       "depth",
		StartValues:      []core.Value{intVal(1)},
		Source:           src,
	}

	docs, err := Traverse(base)
	if err != nil {
		t.Fatal(err)
	}
	wantIDs := []int32{2, 3, 5, 4}
	if len(docs) != len(wantIDs) {
		t.Fatalf("traverse docs = %d, want %d: %v", len(docs), len(wantIDs), docIDs(docs))
	}
	wantDepths := []int32{0, 1, 1, 2}
	for i, d := range docs {
		id, _ := codec.Get(d, "_id")
		if id.Int32 != wantIDs[i] {
			t.Fatalf("doc %d id = %v, want %d", i, id, wantIDs[i])
		}
		if got := docIntField(t, d, "depth"); got != wantDepths[i] {
			t.Fatalf("doc %d depth = %d, want %d", i, got, wantDepths[i])
		}
	}
	if src.indexedCalls == 0 || src.allCalls != 0 {
		t.Fatalf("expected index-backed expansion, indexed=%d all=%d", src.indexedCalls, src.allCalls)
	}

	// maxDepth limits recursion depth.
	maxed := base
	maxed.MaxDepth = 1
	docs, err = Traverse(maxed)
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 3 {
		t.Fatalf("maxDepth=1 docs = %v, want 3 docs (2,3,5)", docIDs(docs))
	}
	md1Depths := []int32{0, 1, 1}
	for i, d := range docs {
		if got := docIntField(t, d, "depth"); got != md1Depths[i] {
			t.Fatalf("maxDepth=1 depth mismatch at %d: got %d want %d", i, got, md1Depths[i])
		}
	}
	maxed.MaxDepth = 2
	docs, err = Traverse(maxed)
	if err != nil || len(docs) != 4 {
		t.Fatalf("maxDepth=2 docs=%v err=%v, want 4", docIDs(docs), err)
	}

	// restrictSearchWithMatch filters both results and expansion.
	restricted := base
	restricted.RestrictSearchWithMatch = `{"group":"a"}`
	docs, err = Traverse(restricted)
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 3 {
		t.Fatalf("restricted docs = %v, want [2,3,5]", docIDs(docs))
	}
	for _, d := range docs {
		id, _ := codec.Get(d, "_id")
		if id.Int32 == 4 {
			t.Fatal("restricted doc 4 (group b) included")
		}
	}

	// Multiple start values dedupe documents; all seeds are depth 0.
	multi := base
	multi.StartValues = []core.Value{intVal(1), intVal(2)}
	docs, err = Traverse(multi)
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 4 {
		t.Fatalf("multi-seed docs = %v, want 4", docIDs(docs))
	}
	for _, d := range docs {
		id, _ := codec.Get(d, "_id")
		depth := docIntField(t, d, "depth")
		switch id.Int32 {
		case 2, 3, 5:
			if depth != 0 {
				t.Fatalf("seed doc %d depth = %d, want 0", id.Int32, depth)
			}
		case 4:
			if depth != 1 {
				t.Fatalf("doc 4 depth = %d, want 1", depth)
			}
		}
	}

	// Cycle (7 <-> 8) terminates via the visited set and keeps both docs.
	cycle := base
	cycle.StartValues = []core.Value{intVal(7)}
	docs, err = Traverse(cycle)
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 2 {
		t.Fatalf("cycle docs = %v, want [8,7]", docIDs(docs))
	}
	id0, _ := codec.Get(docs[0], "_id")
	id1, _ := codec.Get(docs[1], "_id")
	if id0.Int32 != 8 || id1.Int32 != 7 || docIntField(t, docs[1], "depth") != 1 {
		t.Fatalf("cycle results = %v", docIDs(docs))
	}

	// Self-cycle terminates.
	self := base
	self.StartValues = []core.Value{intVal(6)}
	docs, err = Traverse(self)
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 1 {
		t.Fatalf("self-cycle docs = %v, want [6]", docIDs(docs))
	}

	// DFS pre-order visits children before siblings.
	dfs := base
	dfs.DFS = true
	docs, err = Traverse(dfs)
	if err != nil {
		t.Fatal(err)
	}
	order := []int32{2, 3, 4, 5}
	if len(docs) != len(order) {
		t.Fatalf("dfs docs = %v", docIDs(docs))
	}
	for i, d := range docs {
		id, _ := codec.Get(d, "_id")
		if id.Int32 != order[i] {
			t.Fatalf("dfs doc %d = %d, want %d", i, id.Int32, order[i])
		}
	}

	// Legacy fields still work: Collection + ConnectField (self-referencing).
	link := func(id, next string) core.Document {
		return core.Document{
			{Key: "_id", Value: strVal(id)},
			{Key: "link", Value: strVal(next)},
		}
	}
	linkSrc := &memGraphSource{collections: map[string][]core.Document{"links": {
		link("a", "b"), link("b", "c"), link("c", "d"),
	}}}
	legacy := TraversalSpec{
		Collection:   "links",
		ConnectField: "link",
		StartValues:  []core.Value{strVal("a")},
		Source:       linkSrc,
	}
	docs, err = Traverse(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 3 {
		t.Fatalf("legacy traversal docs = %v, want 3", docIDs(docs))
	}
	for i, want := range []string{"a", "b", "c"} {
		id, _ := codec.Get(docs[i], "_id")
		if id.Str != want {
			t.Fatalf("legacy doc %d = %q, want %q", i, id.Str, want)
		}
	}

	// No matches returns empty.
	none := base
	none.StartValues = []core.Value{intVal(999)}
	if docs, err := Traverse(none); err != nil || len(docs) != 0 {
		t.Fatalf("no-match traverse = %v err=%v", docIDs(docs), err)
	}
}

func TestGraphLookupApplyIndexedRestrictAndErrors(t *testing.T) {
	docs := []core.Document{
		employeeDoc("dev", "Dev", "Eliot", "eng"),
		employeeDoc("eliot", "Eliot", "Ron", "eng"),
		employeeDoc("ron", "Ron", "Sally", "exec"),
		employeeDoc("sally", "Sally", "Ron", "exec"),
		employeeDoc("emma", "Emma", "Dev", "eng"),
	}
	src := &memGraphSource{collections: map[string][]core.Document{"employees": docs}}
	spec := TraversalSpec{
		From:             "employees",
		StartWithField:   "start",
		ConnectFromField: "manager",
		ConnectToField:   "name",
		AsField:          "chain",
		DepthField:       "hops",
		Source:           src,
	}
	inputs := []core.Document{
		{{Key: "_id", Value: strVal("q1")}, {Key: "start", Value: strVal("Dev")}},
	}
	out, err := ApplyGraphLookup(context.Background(), spec, inputs)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("lookup outputs = %d", len(out))
	}
	chainV, ok := codec.Get(out[0], "chain")
	if !ok || chainV.Kind != core.KindArray || len(chainV.Array) != 4 {
		t.Fatalf("chain = %+v", chainV)
	}
	wantIDs := []string{"dev", "eliot", "ron", "sally"}
	for i, cv := range chainV.Array {
		if cv.Kind != core.KindDocument {
			t.Fatalf("chain[%d] is not a document", i)
		}
		id, _ := codec.Get(cv.Doc, "_id")
		if id.Str != wantIDs[i] {
			t.Fatalf("chain[%d] id = %q, want %q", i, id.Str, wantIDs[i])
		}
		if got := docIntField(t, cv.Doc, "hops"); got != int32(i) {
			t.Fatalf("chain[%d] depth = %d, want %d", i, got, i)
		}
	}
	// Input doc is unchanged apart from the added field.
	if _, has := codec.Get(out[0], "start"); !has {
		t.Fatal("input fields were not preserved")
	}
	if src.indexedCalls == 0 || src.allCalls != 0 {
		t.Fatalf("expected graphLookup to use index-backed expansion: indexed=%d all=%d", src.indexedCalls, src.allCalls)
	}

	// restrictSearchWithMatch stops expansion at non-matching branch docs.
	restricted := spec
	restricted.RestrictSearchWithMatch = `{"dept":"eng"}`
	out, err = ApplyGraphLookup(context.Background(), restricted, inputs)
	if err != nil {
		t.Fatal(err)
	}
	chainV, _ = codec.Get(out[0], "chain")
	if len(chainV.Array) != 2 {
		t.Fatalf("restricted chain len = %d, want 2", len(chainV.Array))
	}

	// startWith expression (field path + array expression).
	exprSpec := spec
	exprSpec.StartWithField = ""
	exprSpec.StartWithExpr = FieldPath{Path: "start"}
	out, err = ApplyGraphLookup(context.Background(), exprSpec, inputs)
	if err != nil {
		t.Fatal(err)
	}
	chainV, _ = codec.Get(out[0], "chain")
	if len(chainV.Array) != 4 {
		t.Fatalf("expr startWith chain len = %d", len(chainV.Array))
	}
	arrSpec := exprSpec
	arrSpec.StartWithExpr = ArrayExpr{Elements: []Expr{Literal{Value: strVal("Ron")}}}
	ronInput := []core.Document{{{Key: "_id", Value: strVal("q2")}}}
	out, err = ApplyGraphLookup(context.Background(), arrSpec, ronInput)
	if err != nil {
		t.Fatal(err)
	}
	chainV, _ = codec.Get(out[0], "chain")
	if len(chainV.Array) != 2 { // ron -> sally (cycle back to ron)
		t.Fatalf("Ron chain len = %d, want 2", len(chainV.Array))
	}

	// StartWithField missing on input yields an empty attached array.
	emptyInput := []core.Document{{{Key: "_id", Value: strVal("q3")}}}
	out, err = ApplyGraphLookup(context.Background(), spec, emptyInput)
	if err != nil {
		t.Fatal(err)
	}
	chainV, ok = codec.Get(out[0], "chain")
	if !ok || chainV.Kind != core.KindArray || len(chainV.Array) != 0 {
		t.Fatalf("empty start chain = %+v", chainV)
	}

	// Fallback scan source (no IndexedGraphSource).
	scan := &scanOnlySource{docs: docs}
	specScan := spec
	specScan.Source = scan
	specScan.StartWithField = ""
	specScan.StartValues = []core.Value{strVal("Dev")}
	if out, err = ApplyGraphLookup(context.Background(), specScan, inputs); err != nil {
		t.Fatal(err)
	}
	chainV, _ = codec.Get(out[0], "chain")
	if len(chainV.Array) != 4 || scan.calls == 0 {
		t.Fatalf("fallback chain len=%d scans=%d", len(chainV.Array), scan.calls)
	}

	// Error cases.
	if _, err := ApplyGraphLookup(context.Background(), TraversalSpec{From: "employees", Source: src, StartWith: strVal("Dev"), ConnectFromField: "manager", ConnectToField: "name"}, inputs); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("missing AsField err = %v", err)
	}
	badSource := spec
	badSource.Source = nil
	if _, err := Traverse(badSource); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nil source err = %v", err)
	}
	badFrom := spec
	badFrom.From = ""
	badFrom.Collection = ""
	if _, err := Traverse(badFrom); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("missing from err = %v", err)
	}
	badConnect := spec
	badConnect.ConnectFromField = ""
	badConnect.ConnectToField = ""
	badConnect.ConnectField = ""
	if _, err := Traverse(badConnect); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("missing connect fields err = %v", err)
	}
	badFilter := spec
	badFilter.RestrictSearchWithMatch = `{"dept":` // malformed
	if _, err := Traverse(badFilter); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad restriction err = %v", err)
	}
	badExpr := spec
	badExpr.StartWithField = ""
	badExpr.StartWithExpr = Map{Input: Literal{Value: strVal("x")}, As: "v", In: Literal{Value: strVal("x")}}
	if _, err := ApplyGraphLookup(context.Background(), badExpr, inputs); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("unsupported startWith expr err = %v", err)
	}
	negative := spec
	negative.MaxVisited = -1
	if _, err := Traverse(negative); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("negative MaxVisited err = %v", err)
	}

	// Cancellation propagates as KindTimeout.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	scanCancel := specScan
	if _, err := ApplyGraphLookup(ctx, scanCancel, inputs); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("canceled lookup err = %v", err)
	}
}

func TestGraphTraverseMemoryBoundLargeGraph(t *testing.T) {
	const chainLen = 300
	docs := make([]core.Document, 0, chainLen)
	for i := int32(1); i <= chainLen; i++ {
		docs = append(docs, nodeDoc(i, i-1, "a"))
	}
	src := &memGraphSource{collections: map[string][]core.Document{"chain": docs}}
	spec := TraversalSpec{
		From:             "chain",
		ConnectFromField: "_id",
		ConnectToField:   "parent",
		DepthField:       "depth",
		StartValues:      []core.Value{intVal(1)},
		MaxVisited:       50,
		Source:           src,
	}
	if _, err := Traverse(spec); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("memory bound err = %v, want overloaded", err)
	}
	// DFS path also enforces the bound.
	spec.DFS = true
	if _, err := Traverse(spec); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("dfs memory bound err = %v, want overloaded", err)
	}
	// Bounded maxDepth stays within the same memory cap.
	bounded := spec
	bounded.DFS = false
	bounded.MaxVisited = 100
	bounded.MaxDepth = 50
	docsOut, err := Traverse(bounded)
	if err != nil {
		t.Fatal(err)
	}
	if len(docsOut) != 51 {
		t.Fatalf("maxDepth=50 docs = %d, want 51", len(docsOut))
	}
	last := docsOut[len(docsOut)-1]
	if got := docIntField(t, last, "depth"); got != 50 {
		t.Fatalf("last depth = %d, want 50", got)
	}
}

func TestTraversalSpecFromPlan(t *testing.T) {
	src := &memGraphSource{collections: map[string][]core.Document{"nodes": graphNodeDocs()}}
	plan := &LogicalPlan{
		Kind:            PlanTraverse,
		Collection:      "nodes",
		RightCollection: "nodes",
		Depth:           1,
		AsField:         "matches",
		Join:            &JoinSpec{RightCollection: "nodes", LocalField: "_id", ForeignField: "parent", AsField: "matches"},
		Start:           "start",
		Predicate:       `{"group":"a"}`,
	}
	spec, err := TraversalSpecFromPlan(plan, src)
	if err != nil {
		t.Fatal(err)
	}
	if spec.From != "nodes" || spec.ConnectFromField != "_id" || spec.ConnectToField != "parent" || spec.MaxDepth != 1 {
		t.Fatalf("spec = %+v", spec)
	}
	if _, err := TraversalSpecFromPlan(nil, src); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nil plan err = %v", err)
	}
}

func graphLookupEmployees() []core.Document {
	return []core.Document{
		employeeDoc("dev", "Dev", "Eliot", "eng"),
		employeeDoc("eliot", "Eliot", "Ron", "eng"),
		employeeDoc("ron", "Ron", "Sally", "exec"),
		employeeDoc("sally", "Sally", "Ron", "exec"),
		employeeDoc("emma", "Emma", "Dev", "eng"),
	}
}

func TestGraphLookupParseLowerAndPipelineExecute(t *testing.T) {
	ctx := context.Background()
	employees := graphLookupEmployees()
	lookupJSON := `{"$graphLookup":{
		"from":"employees",
		"startWith":"$start",
		"connectFromField":"manager",
		"connectToField":"name",
		"as":"chain",
		"maxDepth":2,
		"depthField":"hops",
		"restrictSearchWithMatch":{"dept":"eng"}
	}}`

	// Pipeline stage parsing exposes hints and the traverse stage kind.
	stages, err := ParsePipelineStagesJSON(`[` + lookupJSON + `]`)
	if err != nil {
		t.Fatal(err)
	}
	if len(stages) != 1 || stages[0].Kind != StageTraverse || stages[0].Name != "$graphLookup" ||
		stages[0].From != "employees" || stages[0].AsField != "chain" {
		t.Fatalf("parsed stage = %+v", stages)
	}

	// Lowering produces a PlanTraverse carrying the full option document.
	lowered, err := Lower(stages)
	if err != nil {
		t.Fatal(err)
	}
	if lowered.Kind != PlanTraverse || lowered.RightCollection != "employees" || lowered.AsField != "chain" ||
		lowered.LocalField != "manager" || lowered.ForeignField != "name" || lowered.Depth != 2 {
		t.Fatalf("lowered plan = %+v", lowered)
	}
	src := &memGraphSource{collections: map[string][]core.Document{"employees": employees}}
	spec, err := TraversalSpecFromPlan(&lowered, src)
	if err != nil {
		t.Fatal(err)
	}
	if spec.From != "employees" || spec.ConnectFromField != "manager" || spec.ConnectToField != "name" ||
		spec.AsField != "chain" || spec.MaxDepth != 2 || spec.DepthField != "hops" || spec.RestrictSearchWithMatch == "" {
		t.Fatalf("plan spec = %+v", spec)
	}
	if spec.StartWithExpr == nil {
		t.Fatal("lowered graphLookup lost startWith expression")
	}

	// MQL aggregate parsing lowers $graphLookup to PlanTraverse.
	cmd := `{"aggregate":"people","pipeline":[` + lookupJSON + `]}`
	plan, err := ParseAggregate(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Kind != PlanTraverse || plan.Collection != "people" || plan.RightCollection != "employees" ||
		plan.AsField != "chain" || plan.Depth != 2 || plan.Input == nil || plan.Input.Kind != PlanScan {
		t.Fatalf("parse aggregate plan = %+v", plan)
	}
	if err := ValidatePlan(&plan); err != nil {
		t.Fatalf("validate plan: %v", err)
	}
	rendered := RenderLogicalPlan(&plan)
	for _, want := range []string{"Traverse collection=people", "rightCollection=employees", "localField=manager", "foreignField=name", "as=chain", "spec="} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("rendered plan missing %q:\n%s", want, rendered)
		}
	}
	planSpec, err := TraversalSpecFromPlan(&plan, src)
	if err != nil {
		t.Fatal(err)
	}
	if planSpec.DepthField != "hops" || planSpec.MaxDepth != 2 || planSpec.StartWithExpr == nil {
		t.Fatalf("aggregate plan spec = %+v", planSpec)
	}

	// End-to-end pipeline execution with maxDepth, depthField and restriction.
	opts := PipelineOptions{
		NowMS: 1700000000000,
		Collections: func(ctx context.Context, coll string) ([]core.Document, error) {
			if coll != "employees" {
				return nil, core.Newf(core.KindNotFound, "collection %q", coll)
			}
			return employees, nil
		},
	}
	inputs := []core.Document{{{Key: "_id", Value: strVal("q1")}, {Key: "start", Value: strVal("Dev")}}}
	out, err := ExecutePipeline(ctx, stages, inputs, opts)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("pipeline outputs = %d", len(out))
	}
	chain, ok := codec.Get(out[0], "chain")
	if !ok || chain.Kind != core.KindArray || len(chain.Array) != 2 {
		t.Fatalf("restricted maxDepth chain = %+v, want 2 docs (dev, eliot)", chain)
	}
	for i, wantID := range []string{"dev", "eliot"} {
		id, _ := codec.Get(chain.Array[i].Doc, "_id")
		if id.Str != wantID {
			t.Fatalf("chain[%d] id = %q, want %q", i, id.Str, wantID)
		}
		if got := docIntField(t, chain.Array[i].Doc, "hops"); got != int32(i) {
			t.Fatalf("chain[%d] hops = %d, want %d", i, got, i)
		}
	}

	// Without the restriction, maxDepth=2 reaches ron at depth 2 (and not sally).
	unrestrictedStages, err := ParsePipelineStagesJSON(`[{"$graphLookup":{
		"from":"employees","startWith":"$start","connectFromField":"manager",
		"connectToField":"name","as":"chain","maxDepth":2,"depthField":"hops"
	}}]`)
	if err != nil {
		t.Fatal(err)
	}
	out, err = ExecutePipeline(ctx, unrestrictedStages, inputs, opts)
	if err != nil {
		t.Fatal(err)
	}
	chain, _ = codec.Get(out[0], "chain")
	if len(chain.Array) != 3 {
		t.Fatalf("unrestricted chain len = %d, want 3", len(chain.Array))
	}
	for i, wantID := range []string{"dev", "eliot", "ron"} {
		id, _ := codec.Get(chain.Array[i].Doc, "_id")
		if id.Str != wantID || docIntField(t, chain.Array[i].Doc, "hops") != int32(i) {
			t.Fatalf("unrestricted chain[%d] = %+v id=%q want %q", i, chain.Array[i].Doc, id.Str, wantID)
		}
	}

	// startWith expression (array literal) works through the pipeline engine.
	literalStages, err := ParsePipelineStagesJSON(`[{"$graphLookup":{
		"from":"employees","startWith":["Ron"],"connectFromField":"manager",
		"connectToField":"name","as":"chain","depthField":"hops"
	}}]`)
	if err != nil {
		t.Fatal(err)
	}
	out, err = ExecutePipeline(ctx, literalStages, []core.Document{{{Key: "_id", Value: strVal("q2")}}}, opts)
	if err != nil {
		t.Fatal(err)
	}
	chain, _ = codec.Get(out[0], "chain")
	if len(chain.Array) != 2 {
		t.Fatalf("Ron chain len = %d, want 2 (ron -> sally)", len(chain.Array))
	}

	// Missing startWith input field attaches an empty array.
	emptyInput := []core.Document{{{Key: "_id", Value: strVal("q3")}}}
	out, err = ExecutePipeline(ctx, stages, emptyInput, opts)
	if err != nil {
		t.Fatal(err)
	}
	chain, ok = codec.Get(out[0], "chain")
	if !ok || chain.Kind != core.KindArray || len(chain.Array) != 0 {
		t.Fatalf("missing startWith chain = %+v", chain)
	}

	// startWith with pipeline expression operators works via pipeline eval.
	exprStages, err := ParsePipelineStagesJSON(`[{"$graphLookup":{
		"from":"employees","startWith":{"$concat":["$start",""]},
		"connectFromField":"manager","connectToField":"name","as":"chain"
	}}]`)
	if err != nil {
		t.Fatal(err)
	}
	out, err = ExecutePipeline(ctx, exprStages, inputs, opts)
	if err != nil {
		t.Fatal(err)
	}
	chain, _ = codec.Get(out[0], "chain")
	if len(chain.Array) != 4 {
		t.Fatalf("concat startWith chain len = %d, want 4", len(chain.Array))
	}

	// Validation errors from ParseAggregate.
	badCases := []struct {
		name string
		body string
	}{
		{"not document", `"bad"`},
		{"empty options", `{}`},
		{"missing from", `{"startWith":"$start","connectFromField":"manager","connectToField":"name","as":"chain"}`},
		{"empty from", `{"from":"","startWith":"$start","connectFromField":"manager","connectToField":"name","as":"chain"}`},
		{"bad from type", `{"from":5,"startWith":"$start","connectFromField":"manager","connectToField":"name","as":"chain"}`},
		{"missing startWith", `{"from":"employees","connectFromField":"manager","connectToField":"name","as":"chain"}`},
		{"bad startWith", `{"from":"employees","startWith":"$bad..path","connectFromField":"manager","connectToField":"name","as":"chain"}`},
		{"missing connectFromField", `{"from":"employees","startWith":"$start","connectToField":"name","as":"chain"}`},
		{"missing connectToField", `{"from":"employees","startWith":"$start","connectFromField":"manager","as":"chain"}`},
		{"missing as", `{"from":"employees","startWith":"$start","connectFromField":"manager","connectToField":"name"}`},
		{"bad as path", `{"from":"employees","startWith":"$start","connectFromField":"manager","connectToField":"name","as":"bad..x"}`},
		{"negative maxDepth", `{"from":"employees","startWith":"$start","connectFromField":"manager","connectToField":"name","as":"chain","maxDepth":-1}`},
		{"string maxDepth", `{"from":"employees","startWith":"$start","connectFromField":"manager","connectToField":"name","as":"chain","maxDepth":"2"}`},
		{"float maxDepth", `{"from":"employees","startWith":"$start","connectFromField":"manager","connectToField":"name","as":"chain","maxDepth":1.5}`},
		{"empty depthField", `{"from":"employees","startWith":"$start","connectFromField":"manager","connectToField":"name","as":"chain","depthField":""}`},
		{"bad depthField", `{"from":"employees","startWith":"$start","connectFromField":"manager","connectToField":"name","as":"chain","depthField":"bad..x"}`},
		{"restrict not doc", `{"from":"employees","startWith":"$start","connectFromField":"manager","connectToField":"name","as":"chain","restrictSearchWithMatch":5}`},
		{"restrict malformed", `{"from":"employees","startWith":"$start","connectFromField":"manager","connectToField":"name","as":"chain","restrictSearchWithMatch":{"dept":`},
		{"unknown option", `{"from":"employees","startWith":"$start","connectFromField":"manager","connectToField":"name","as":"chain","bogus":1}`},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseAggregate(`{"aggregate":"people","pipeline":[{"$graphLookup":` + tc.body + `}]}`)
			if err == nil {
				t.Fatal("expected validation error")
			}
			if !core.IsKind(err, core.KindValidation) {
				t.Fatalf("err = %v (%v), want validation", err, core.KindOf(err))
			}
		})
	}
	// Pipeline execution rejects invalid stage options as well.
	badStages, err := ParsePipelineStagesJSON(`[{"$graphLookup":{"from":"employees"}}]`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ExecutePipeline(ctx, badStages, inputs, opts); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("pipeline validation err = %v", err)
	}
}

func TestGraphLookupExecutorEndToEnd(t *testing.T) {
	store := testQueryStore(t)
	for _, name := range []string{"app.people", "app.employees"} {
		if err := store.CreateCollection(storage.DefaultCollectionOptions(name)); err != nil {
			t.Fatal(err)
		}
	}
	put := func(coll string, d core.Document) {
		t.Helper()
		raw, err := codec.EncodeBSON(d)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.PutDoc(coll, nil, raw, 1); err != nil {
			t.Fatal(err)
		}
	}
	put("app.people", core.Document{
		{Key: "_id", Value: strVal("q1")},
		{Key: "start", Value: strVal("Dev")},
	})
	for _, d := range graphLookupEmployees() {
		put("app.employees", d)
	}

	plan, err := ParseAggregate(`{"aggregate":"app.people","pipeline":[{"$graphLookup":{
		"from":"app.employees",
		"startWith":"$start",
		"connectFromField":"manager",
		"connectToField":"name",
		"as":"chain",
		"maxDepth":2,
		"depthField":"hops",
		"restrictSearchWithMatch":{"dept":"eng"}
	}}]}`)
	if err != nil {
		t.Fatal(err)
	}
	exec := Executor{Store: store}
	cursor, err := exec.ExecuteContext(context.Background(), &plan, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer cursor.Close()
	var docs []core.Document
	for {
		batch, err := cursor.NextBatch(10)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		for i := range batch.NumRows {
			d, err := batch.Document(i)
			if err != nil {
				t.Fatal(err)
			}
			docs = append(docs, d)
		}
	}
	if len(docs) != 1 {
		t.Fatalf("executor outputs = %d, want 1", len(docs))
	}
	chain, ok := codec.Get(docs[0], "chain")
	if !ok || chain.Kind != core.KindArray || len(chain.Array) != 2 {
		t.Fatalf("executor chain = %+v, want 2 docs (dev, eliot)", chain)
	}
	for i, wantID := range []string{"dev", "eliot"} {
		id, _ := codec.Get(chain.Array[i].Doc, "_id")
		if id.Str != wantID {
			t.Fatalf("executor chain[%d] id = %q, want %q", i, id.Str, wantID)
		}
		if got := docIntField(t, chain.Array[i].Doc, "hops"); got != int32(i) {
			t.Fatalf("executor chain[%d] hops = %d, want %d", i, got, i)
		}
	}
}
