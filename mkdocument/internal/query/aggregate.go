package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"math/rand"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	docpkg "github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
)

// StageKind enumerates aggregation pipeline stages.
type StageKind uint8

const (
	StageMatch StageKind = iota
	StageProject
	StageAddFields
	StageGroup
	StageSort
	StageLimit
	StageSkip
	StageUnwind
	StageLookup
	StageCount
	StageUnionWith
	StageOut
	StageMerge
	StageOther
	StageTraverse
)

// PipelineStage is one parsed aggregation stage. Args is the canonical JSON
// serialization of the stage argument (the value in {$stage: argument}).
type PipelineStage struct {
	Kind    StageKind
	Name    string
	Args    string
	Path    string
	From    string
	AsField string
}

var stageKindByName = map[string]StageKind{
	"$match": StageMatch, "$project": StageProject, "$addFields": StageAddFields, "$set": StageAddFields,
	"$group": StageGroup, "$sort": StageSort, "$limit": StageLimit, "$skip": StageSkip,
	"$unwind": StageUnwind, "$lookup": StageLookup, "$count": StageCount, "$unionWith": StageUnionWith,
	"$out": StageOut, "$merge": StageMerge, "$graphLookup": StageTraverse,
}

// StageKindForName maps a $stage name to its StageKind.
func StageKindForName(name string) (StageKind, error) {
	if k, ok := stageKindByName[name]; ok {
		return k, nil
	}
	switch name {
	case "$unset", "$facet", "$replaceRoot", "$replaceWith", "$sortByCount", "$sample", "$bucket",
		"$bucketAuto", "$redact", "$setWindowFields":
		return StageOther, nil
	default:
		return StageOther, core.Newf(core.KindValidation, "unsupported aggregation stage %q", name)
	}
}

// ParsePipelineStagesJSON parses a JSON array of pipeline stages into
// PipelineStages.
func ParsePipelineStagesJSON(raw string) ([]PipelineStage, error) {
	doc, err := codec.FromJSON(`{"p":` + raw + `}`)
	if err != nil {
		return nil, err
	}
	p, ok := codec.Get(doc, "p")
	if !ok {
		return nil, core.Newf(core.KindValidation, "invalid pipeline JSON")
	}
	return StagesFromValue(p)
}

// StagesFromValue parses a decoded array of stage documents.
func StagesFromValue(v core.Value) ([]PipelineStage, error) {
	if v.Kind != core.KindArray {
		return nil, core.Newf(core.KindValidation, "pipeline must be an array of stages")
	}
	if len(v.Array) > 200 {
		return nil, core.Newf(core.KindValidation, "pipeline exceeds stage limit")
	}
	out := make([]PipelineStage, 0, len(v.Array))
	for i, sv := range v.Array {
		if sv.Kind != core.KindDocument || len(sv.Doc) != 1 {
			return nil, core.Newf(core.KindValidation, "pipeline stage %d must be a single-key document", i)
		}
		name, arg := sv.Doc[0].Key, sv.Doc[0].Value
		kind, err := StageKindForName(name)
		if err != nil {
			return nil, err
		}
		stage := PipelineStage{Kind: kind, Name: name, Args: canonicalValueJSON(arg)}
		fillStageHints(&stage, arg)
		out = append(out, stage)
	}
	return out, nil
}

func fillStageHints(st *PipelineStage, arg core.Value) {
	switch st.Name {
	case "$unwind":
		if arg.Kind == core.KindString {
			st.Path = strings.TrimPrefix(arg.Str, "$")
		} else if arg.Kind == core.KindDocument {
			if pv, ok := docFieldValue(arg.Doc, "path"); ok && pv.Kind == core.KindString {
				st.Path = strings.TrimPrefix(pv.Str, "$")
			}
		}
	case "$lookup":
		if arg.Kind == core.KindDocument {
			if fv, ok := docFieldValue(arg.Doc, "from"); ok && fv.Kind == core.KindString {
				st.From = fv.Str
			}
			if av, ok := docFieldValue(arg.Doc, "as"); ok && av.Kind == core.KindString {
				st.AsField = av.Str
			}
		}
	case "$graphLookup":
		if arg.Kind == core.KindDocument {
			if fv, ok := docFieldValue(arg.Doc, "from"); ok && fv.Kind == core.KindString {
				st.From = fv.Str
			}
			if av, ok := docFieldValue(arg.Doc, "as"); ok && av.Kind == core.KindString {
				st.AsField = av.Str
			}
		}
	case "$unionWith":
		if arg.Kind == core.KindString {
			st.From = arg.Str
		} else if arg.Kind == core.KindDocument {
			if cv, ok := docFieldValue(arg.Doc, "coll"); ok && cv.Kind == core.KindString {
				st.From = cv.Str
			}
		}
	case "$out":
		if arg.Kind == core.KindString {
			st.From = arg.Str
		} else if arg.Kind == core.KindDocument {
			if cv, ok := docFieldValue(arg.Doc, "coll"); ok && cv.Kind == core.KindString {
				st.From = cv.Str
			}
		}
	case "$merge":
		if arg.Kind == core.KindString {
			st.From = arg.Str
		} else if arg.Kind == core.KindDocument {
			if iv, ok := docFieldValue(arg.Doc, "into"); ok {
				if iv.Kind == core.KindString {
					st.From = iv.Str
				} else if iv.Kind == core.KindDocument {
					if cv, ok := docFieldValue(iv.Doc, "coll"); ok && cv.Kind == core.KindString {
						st.From = cv.Str
					}
				}
			}
		}
	}
}

func parseStageArg(st PipelineStage) (core.Value, error) {
	if st.Args == "" {
		return core.Value{Kind: core.KindNull}, nil
	}
	return parseJSONValue(st.Args)
}

// Lower folds pipeline stages into one LogicalPlan.
func Lower(stages []PipelineStage) (LogicalPlan, error) {
	base := LogicalPlan{Kind: PlanScan}
	plan := base
	wrap := func(next LogicalPlan) {
		in := plan
		next.Input = &in
		plan = next
	}
	for i := range stages {
		st := stages[i]
		arg, err := parseStageArg(st)
		if err != nil {
			return LogicalPlan{}, err
		}
		switch st.Name {
		case "$match":
			wrap(LogicalPlan{Kind: PlanFilter, Predicate: st.Args})
		case "$project":
			node := LogicalPlan{Kind: PlanProject, Spec: st.Args}
			if arg.Kind == core.KindDocument {
				for _, f := range arg.Doc {
					pf := ProjectField{Path: f.Key}
					if f.Value.Kind == core.KindBool && f.Value.Bool || f.Value.IsNumber() && !isZeroNumericValue(f.Value) {
						pf.Include = true
					} else if f.Value.Kind == core.KindBool && !f.Value.Bool || f.Value.IsNumber() && isZeroNumericValue(f.Value) {
						pf.Include = false
					} else if expr, err := ParseExpressionValue(f.Value); err == nil {
						pf.Expr = expr
					}
					node.Projection = append(node.Projection, pf)
				}
			}
			wrap(node)
		case "$addFields", "$set":
			wrap(LogicalPlan{Kind: PlanAddFields, Spec: st.Args})
		case "$unset":
			wrap(LogicalPlan{Kind: PlanUnset, Spec: st.Args})
		case "$group":
			node := LogicalPlan{Kind: PlanAggregate, Spec: st.Args}
			if arg.Kind != core.KindDocument {
				return LogicalPlan{}, core.Newf(core.KindValidation, "$group argument must be a document")
			}
			for _, f := range arg.Doc {
				if f.Key == "_id" {
					node.Group = canonicalValueJSON(f.Value)
					if expr, err := ParseExpressionValue(f.Value); err == nil {
						node.GroupExpr = expr
					}
					continue
				}
				if f.Value.Kind != core.KindDocument || len(f.Value.Doc) != 1 {
					return LogicalPlan{}, core.Newf(core.KindValidation, "$group field %q must be an accumulator document", f.Key)
				}
				spec, err := parseAccumulatorSpec(f.Key, f.Value)
				if err != nil {
					return LogicalPlan{}, err
				}
				node.AggregateSpecs = append(node.AggregateSpecs, spec)
				node.Aggs = append(node.Aggs, f.Key+":"+spec.Name)
			}
			if node.GroupExpr == nil {
				node.GroupExpr = Literal{Value: nullValue()}
			}
			wrap(node)
		case "$sort":
			node := LogicalPlan{Kind: PlanSort, Keys: st.Args}
			if arg.Kind == core.KindDocument {
				for _, f := range arg.Doc {
					dir := int64(1)
					if n, ok := numericFloat(f.Value); ok {
						dir = int64(n)
					}
					node.SortKeys = append(node.SortKeys, SortField{Path: f.Key, Descending: dir < 0})
				}
			}
			wrap(node)
		case "$limit":
			n, ok := numericFloat(arg)
			if !ok || n < 0 {
				return LogicalPlan{}, core.Newf(core.KindValidation, "$limit requires a non-negative number")
			}
			wrap(LogicalPlan{Kind: PlanLimit, Limit: uint64(n)})
		case "$skip":
			n, ok := numericFloat(arg)
			if !ok || n < 0 {
				return LogicalPlan{}, core.Newf(core.KindValidation, "$skip requires a non-negative number")
			}
			wrap(LogicalPlan{Kind: PlanSkip, Offset: uint64(n)})
		case "$unwind":
			path := st.Path
			preserve := false
			include := ""
			if arg.Kind == core.KindDocument {
				if pv, ok := docFieldValue(arg.Doc, "preserveNullAndEmptyArrays"); ok && pv.Kind == core.KindBool {
					preserve = pv.Bool
				}
				if iv, ok := docFieldValue(arg.Doc, "includeArrayIndex"); ok && iv.Kind == core.KindString {
					include = iv.Str
				}
			}
			wrap(LogicalPlan{Kind: PlanUnwind, Path: path, PreserveNull: preserve, Spec: include})
		case "$lookup":
			node := LogicalPlan{Kind: PlanLookup, Spec: st.Args, RightCollection: st.From, AsField: st.AsField}
			if arg.Kind == core.KindDocument {
				if lv, ok := docFieldValue(arg.Doc, "localField"); ok && lv.Kind == core.KindString {
					node.LocalField = lv.Str
				}
				if fv, ok := docFieldValue(arg.Doc, "foreignField"); ok && fv.Kind == core.KindString {
					node.ForeignField = fv.Str
				}
				node.Join = &JoinSpec{RightCollection: st.From, LocalField: node.LocalField, ForeignField: node.ForeignField, AsField: st.AsField}
			}
			wrap(node)
		case "$graphLookup":
			spec, err := parseGraphLookupValue(arg)
			if err != nil {
				return LogicalPlan{}, err
			}
			node := LogicalPlan{
				Kind:            PlanTraverse,
				Spec:            st.Args,
				RightCollection: spec.From,
				LocalField:      spec.ConnectFromField,
				ForeignField:    spec.ConnectToField,
				AsField:         spec.AsField,
				Depth:           spec.MaxDepth,
				Predicate:       spec.RestrictSearchWithMatch,
				Join: &JoinSpec{
					RightCollection: spec.From,
					LocalField:      spec.ConnectFromField,
					ForeignField:    spec.ConnectToField,
					AsField:         spec.AsField,
				},
			}
			if arg.Kind == core.KindDocument {
				if sv, ok := docFieldValue(arg.Doc, "startWith"); ok {
					node.Start = canonicalValueJSON(sv)
				}
			}
			wrap(node)
		case "$count":
			if arg.Kind != core.KindString || arg.Str == "" {
				return LogicalPlan{}, core.Newf(core.KindValidation, "$count requires a field name")
			}
			wrap(LogicalPlan{Kind: PlanCount, Field: arg.Str})
		case "$unionWith":
			wrap(LogicalPlan{Kind: PlanUnion, RightCollection: st.From, Spec: st.Args})
		case "$out":
			wrap(LogicalPlan{Kind: PlanOut, RightCollection: st.From, Spec: st.Args})
		case "$merge":
			wrap(LogicalPlan{Kind: PlanMerge, RightCollection: st.From, Spec: st.Args})
		case "$replaceRoot":
			wrap(LogicalPlan{Kind: PlanReplaceRoot, Spec: st.Args})
		case "$replaceWith":
			wrap(LogicalPlan{Kind: PlanReplaceWith, Spec: st.Args})
		case "$sortByCount":
			wrap(LogicalPlan{Kind: PlanSortByCount, Spec: st.Args})
		case "$sample":
			limit := uint64(0)
			if arg.Kind == core.KindDocument {
				if sv, ok := docFieldValue(arg.Doc, "size"); ok {
					if n, ok := numericFloat(sv); ok && n > 0 {
						limit = uint64(n)
					}
				}
			}
			wrap(LogicalPlan{Kind: PlanSample, Limit: limit, Spec: st.Args})
		case "$bucket":
			wrap(LogicalPlan{Kind: PlanBucket, Spec: st.Args})
		case "$bucketAuto":
			wrap(LogicalPlan{Kind: PlanBucketAuto, Spec: st.Args})
		case "$facet":
			wrap(LogicalPlan{Kind: PlanFacet, Spec: st.Args})
		default:
			return LogicalPlan{}, core.Newf(core.KindUnsupported, "stage %q cannot be lowered", st.Name)
		}
	}
	return plan, nil
}

func isZeroNumericValue(v core.Value) bool {
	f, ok := numericFloat(v)
	return ok && f == 0
}

// --- pipeline evaluation ---

// DocWriter is the injected $out/$merge sink (transactional hook: the engine
// hands the complete result set to Write once, so the implementation can wrap
// it in a single transaction).
type DocWriter interface {
	Write(ctx context.Context, collection string, docs []core.Document, mode string, on []string) error
}

// PipelineOptions configures pipeline execution.
type PipelineOptions struct {
	Collection        string
	Collections       func(ctx context.Context, collection string) ([]core.Document, error)
	Writer            DocWriter
	Spill             *SpillManager
	QueryID           string
	AllowDiskUse      bool
	MemoryBudgetBytes int64
	NowMS             int64
	FunctionHook      FunctionHook
	RandSeed          int64
	// NoCloneInput avoids cloning the input slice when the caller owns it and
	// will not reuse it after Execute returns.
	NoCloneInput bool
}

// PipelineEngine evaluates aggregation pipelines.
type PipelineEngine struct {
	opts PipelineOptions
	ev   *ExprEvaluator
	rng  *rand.Rand
}

// NewPipelineEngine constructs an engine for opts.
func NewPipelineEngine(opts PipelineOptions) *PipelineEngine {
	if opts.QueryID == "" {
		opts.QueryID = "agg"
	}
	if opts.NowMS == 0 {
		opts.NowMS = 1700000000000
	}
	seed := opts.RandSeed
	if seed == 0 {
		seed = 1
	}
	return &PipelineEngine{
		opts: opts,
		ev:   &ExprEvaluator{NowMS: opts.NowMS, FunctionHook: opts.FunctionHook},
		rng:  rand.New(rand.NewSource(seed)),
	}
}

// ExecutePipeline is the package-level convenience entry point.
func ExecutePipeline(ctx context.Context, stages []PipelineStage, input []core.Document, opts PipelineOptions) ([]core.Document, error) {
	e := NewPipelineEngine(opts)
	return e.Execute(ctx, stages, input)
}

// ExecutePipelineStream is the streaming counterpart of ExecutePipeline. It
// pulls input documents lazily through next instead of materializing the input
// slice. Streaming stages ($match, $project, $unwind, $limit, $skip) process
// one document at a time; blocking stages ($group, $sort) accumulate only the
// state they need. A downstream $limit stops the upstream pull early.
func ExecutePipelineStream(ctx context.Context, stages []PipelineStage, next func() (core.Document, bool, error), opts PipelineOptions) ([]core.Document, error) {
	e := NewPipelineEngine(opts)
	return e.ExecuteStream(ctx, stages, next)
}

func eofStream() (core.Document, bool, error) { return nil, false, nil }

func sliceStream(docs []core.Document) func() (core.Document, bool, error) {
	i := 0
	return func() (core.Document, bool, error) {
		if i >= len(docs) {
			return nil, false, nil
		}
		d := docs[i]
		docs[i] = nil
		i++
		return d, true, nil
	}
}

// ExecuteStream runs stages over a lazy pull source.
func (e *PipelineEngine) ExecuteStream(ctx context.Context, stages []PipelineStage, next func() (core.Document, bool, error)) ([]core.Document, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	depth := pipelineDepth.Add(1)
	defer pipelineDepth.Add(-1)
	if depth > 32 {
		return nil, core.Newf(core.KindValidation, "pipeline nesting too deep")
	}
	if next == nil {
		next = eofStream
	}
	cur := next
	for i := range stages {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var err error
		cur, err = e.wrapStreamStage(ctx, stages[i], cur)
		if err != nil {
			return nil, err
		}
	}
	var out []core.Document
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		d, ok, err := cur()
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		out = append(out, d)
	}
	return out, nil
}

func (e *PipelineEngine) pullAll(ctx context.Context, next func() (core.Document, bool, error)) ([]core.Document, error) {
	var docs []core.Document
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		d, ok, err := next()
		if err != nil {
			return nil, err
		}
		if !ok {
			return docs, nil
		}
		docs = append(docs, d)
	}
}

func (e *PipelineEngine) wrapStreamStage(ctx context.Context, st PipelineStage, next func() (core.Document, bool, error)) (func() (core.Document, bool, error), error) {
	arg, err := parseStageArg(st)
	if err != nil {
		return nil, err
	}
	switch st.Name {
	case "$match":
		filter, err := docpkg.ParseFilter(st.Args)
		if err != nil {
			return nil, err
		}
		return func() (core.Document, bool, error) {
			for {
				if err := ctx.Err(); err != nil {
					return nil, false, err
				}
				d, ok, err := next()
				if err != nil || !ok {
					return nil, false, err
				}
				matched, err := filter.Match(d)
				if err != nil {
					return nil, false, err
				}
				if matched {
					return d, true, nil
				}
			}
		}, nil

	case "$project", "$addFields", "$set", "$unset", "$replaceRoot", "$replaceWith":
		// Validate/parse once, then process one document at a time.
		if st.Name == "$project" && arg.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "projection stage requires a document")
		}
		var queue []core.Document
		return func() (core.Document, bool, error) {
			for {
				if len(queue) > 0 {
					d := queue[0]
					queue = queue[1:]
					return d, true, nil
				}
				if err := ctx.Err(); err != nil {
					return nil, false, err
				}
				d, ok, err := next()
				if err != nil || !ok {
					return nil, false, err
				}
				res, err := e.execStage(ctx, st, []core.Document{d}, nil)
				if err != nil {
					return nil, false, err
				}
				queue = res
			}
		}, nil

	case "$unwind":
		var queue []core.Document
		return func() (core.Document, bool, error) {
			for {
				if len(queue) > 0 {
					d := queue[0]
					queue = queue[1:]
					return d, true, nil
				}
				if err := ctx.Err(); err != nil {
					return nil, false, err
				}
				d, ok, err := next()
				if err != nil || !ok {
					return nil, false, err
				}
				res, err := e.execStage(ctx, st, []core.Document{d}, nil)
				if err != nil {
					return nil, false, err
				}
				if len(res) == 0 {
					continue
				}
				queue = res
			}
		}, nil

	case "$limit":
		n, ok := numericFloat(arg)
		if !ok || n < 0 {
			return nil, core.Newf(core.KindValidation, "$limit requires a non-negative number")
		}
		limit := uint64(n)
		var emitted uint64
		return func() (core.Document, bool, error) {
			if emitted >= limit {
				return eofStream()
			}
			d, ok, err := next()
			if err != nil || !ok {
				return nil, false, err
			}
			emitted++
			return d, true, nil
		}, nil

	case "$skip":
		n, ok := numericFloat(arg)
		if !ok || n < 0 {
			return nil, core.Newf(core.KindValidation, "$skip requires a non-negative number")
		}
		skip := uint64(n)
		return func() (core.Document, bool, error) {
			for skip > 0 {
				if _, ok, err := next(); err != nil || !ok {
					return nil, false, err
				}
				skip--
			}
			return next()
		}, nil

	case "$sort":
		if arg.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "$sort requires a document")
		}
		spec, err := docpkg.ParseSort(st.Args)
		if err != nil {
			return nil, err
		}
		var out func() (core.Document, bool, error)
		done := false
		return func() (core.Document, bool, error) {
			if !done {
				done = true
				docs, err := e.pullAll(ctx, next)
				if err != nil {
					return nil, false, err
				}
				if err := docpkg.SortDocuments(docs, spec); err != nil {
					return nil, false, err
				}
				out = sliceStream(docs)
			}
			return out()
		}, nil

	case "$group":
		if arg.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "$group requires a document")
		}
		idV, ok := docFieldValue(arg.Doc, "_id")
		if !ok {
			return nil, core.Newf(core.KindValidation, "$group requires _id")
		}
		keyExpr, err := ParseExpressionValue(idV)
		if err != nil {
			return nil, err
		}
		var specs []AggSpec
		for _, f := range arg.Doc {
			if f.Key == "_id" {
				continue
			}
			sp, err := parseAccumulatorSpec(f.Key, f.Value)
			if err != nil {
				return nil, err
			}
			specs = append(specs, sp)
		}
		g, err := e.newGroupAgg(keyExpr, specs)
		if err != nil {
			return nil, err
		}
		var out func() (core.Document, bool, error)
		done := false
		return func() (core.Document, bool, error) {
			if !done {
				done = true
				for {
					if err := ctx.Err(); err != nil {
						return nil, false, err
					}
					d, ok, err := next()
					if err != nil {
						return nil, false, err
					}
					if !ok {
						break
					}
					if err := g.addDoc(ctx, d, nil); err != nil {
						return nil, false, err
					}
				}
				docs, err := g.finish(ctx)
				if err != nil {
					return nil, false, err
				}
				out = sliceStream(docs)
			}
			return out()
		}, nil

	case "$count":
		if arg.Kind != core.KindString || arg.Str == "" {
			return nil, core.Newf(core.KindValidation, "$count requires a field name")
		}
		field := arg.Str
		var out func() (core.Document, bool, error)
		done := false
		return func() (core.Document, bool, error) {
			if !done {
				done = true
				var n int64
				for {
					if err := ctx.Err(); err != nil {
						return nil, false, err
					}
					_, ok, err := next()
					if err != nil {
						return nil, false, err
					}
					if !ok {
						break
					}
					n++
				}
				if n == 0 {
					out = sliceStream(nil)
				} else {
					out = sliceStream([]core.Document{{{Key: field, Value: intValue(n)}}})
				}
			}
			return out()
		}, nil

	default:
		// Blocking/rare stages fall back to materializing their input.
		var out func() (core.Document, bool, error)
		done := false
		return func() (core.Document, bool, error) {
			if !done {
				done = true
				docs, err := e.pullAll(ctx, next)
				if err != nil {
					return nil, false, err
				}
				res, err := e.execStage(ctx, st, docs, nil)
				if err != nil {
					return nil, false, err
				}
				out = sliceStream(res)
			}
			return out()
		}, nil
	}
}

var pipelineDepth atomic.Int32

// Execute runs stages over input and returns the resulting documents.
func (e *PipelineEngine) Execute(ctx context.Context, stages []PipelineStage, input []core.Document) ([]core.Document, error) {
	return e.executeWithVars(ctx, stages, input, nil)
}

func (e *PipelineEngine) executeWithVars(ctx context.Context, stages []PipelineStage, input []core.Document, vars map[string]core.Value) ([]core.Document, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	depth := pipelineDepth.Add(1)
	defer pipelineDepth.Add(-1)
	if depth > 32 {
		return nil, core.Newf(core.KindValidation, "pipeline nesting too deep")
	}
	var docs []core.Document
	if e.opts.NoCloneInput {
		docs = input
	} else {
		docs = make([]core.Document, len(input))
		for i := range input {
			docs[i] = input[i].Clone()
		}
	}
	for i := range stages {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var err error
		docs, err = e.execStage(ctx, stages[i], docs, vars)
		if err != nil {
			return nil, err
		}
	}
	return docs, nil
}

func (e *PipelineEngine) envFor(doc core.Document, vars map[string]core.Value) *EvalEnv {
	env := &EvalEnv{Doc: doc, Root: doc, Vars: vars, NowMs: e.opts.NowMS}
	return env
}

func (e *PipelineEngine) evalExpr(ctx context.Context, expr Expr, doc core.Document, vars map[string]core.Value) (EvalValue, error) {
	return e.ev.EvalValue(ctx, expr, e.envFor(doc, vars))
}

func (e *PipelineEngine) execStage(ctx context.Context, st PipelineStage, docs []core.Document, vars map[string]core.Value) ([]core.Document, error) {
	arg, err := parseStageArg(st)
	if err != nil {
		return nil, err
	}
	switch st.Name {
	case "$match":
		filter, err := docpkg.ParseFilter(st.Args)
		if err != nil {
			return nil, err
		}
		out := make([]core.Document, 0, len(docs))
		for _, d := range docs {
			ok, err := filter.Match(d)
			if err != nil {
				return nil, err
			}
			if ok {
				out = append(out, d)
			}
		}
		return out, nil

	case "$project":
		return e.stageProject(ctx, docs, arg, vars, false)
	case "$addFields", "$set":
		return e.stageProject(ctx, docs, arg, vars, true)

	case "$unset":
		return e.stageUnset(docs, arg)

	case "$limit":
		n, ok := numericFloat(arg)
		if !ok || n < 0 {
			return nil, core.Newf(core.KindValidation, "$limit requires a non-negative number")
		}
		if uint64(n) < uint64(len(docs)) {
			return docs[:uint64(n)], nil
		}
		return docs, nil

	case "$skip":
		n, ok := numericFloat(arg)
		if !ok || n < 0 {
			return nil, core.Newf(core.KindValidation, "$skip requires a non-negative number")
		}
		if uint64(n) >= uint64(len(docs)) {
			return []core.Document{}, nil
		}
		return docs[uint64(n):], nil

	case "$sort":
		if arg.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "$sort requires a document")
		}
		spec, err := docpkg.ParseSort(st.Args)
		if err != nil {
			return nil, err
		}
		if err := docpkg.SortDocuments(docs, spec); err != nil {
			return nil, err
		}
		return docs, nil

	case "$unwind":
		return e.stageUnwind(docs, arg)

	case "$group":
		return e.stageGroup(ctx, docs, arg, vars)

	case "$count":
		if arg.Kind != core.KindString || arg.Str == "" {
			return nil, core.Newf(core.KindValidation, "$count requires a field name")
		}
		if len(docs) == 0 {
			return []core.Document{}, nil
		}
		return []core.Document{{{Key: arg.Str, Value: intValue(int64(len(docs)))}}}, nil

	case "$sortByCount":
		return e.stageSortByCount(ctx, docs, arg, vars)

	case "$sample":
		return e.stageSample(docs, arg)

	case "$facet":
		return e.stageFacet(ctx, docs, arg, vars)

	case "$bucket":
		return e.stageBucket(ctx, docs, arg, vars)

	case "$bucketAuto":
		return e.stageBucketAuto(ctx, docs, arg, vars)

	case "$replaceRoot":
		if arg.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "$replaceRoot requires a document")
		}
		nr, ok := docFieldValue(arg.Doc, "newRoot")
		if !ok {
			return nil, core.Newf(core.KindValidation, "$replaceRoot requires newRoot")
		}
		expr, err := ParseExpressionValue(nr)
		if err != nil {
			return nil, err
		}
		return e.stageReplace(ctx, docs, expr, vars)

	case "$replaceWith":
		expr, err := ParseExpressionValue(arg)
		if err != nil {
			return nil, err
		}
		return e.stageReplace(ctx, docs, expr, vars)

	case "$lookup":
		return e.stageLookup(ctx, docs, arg, vars)

	case "$graphLookup":
		return e.stageGraphLookup(ctx, docs, arg, vars)

	case "$unionWith":
		return e.stageUnionWith(ctx, docs, arg, vars)

	case "$out":
		return e.stageOut(ctx, docs, arg)

	case "$merge":
		return e.stageMerge(ctx, docs, arg)

	case "$redact":
		return nil, core.Newf(core.KindUnsupported, "$redact is not supported")
	case "$setWindowFields":
		return nil, core.Newf(core.KindUnsupported, "$setWindowFields is not implemented")
	default:
		return nil, core.Newf(core.KindUnsupported, "unsupported stage %q", st.Name)
	}
}

// --- $project / $addFields / $set / $unset ---

func (e *PipelineEngine) stageProject(ctx context.Context, docs []core.Document, spec core.Value, vars map[string]core.Value, addFields bool) ([]core.Document, error) {
	if spec.Kind != core.KindDocument {
		return nil, core.Newf(core.KindValidation, "projection stage requires a document")
	}
	if addFields {
		out := make([]core.Document, 0, len(docs))
		for _, d := range docs {
			nd := d.Clone()
			for _, f := range spec.Doc {
				expr, err := ParseExpressionValue(f.Value)
				if err != nil {
					return nil, err
				}
				v, err := e.evalExpr(ctx, expr, d, vars)
				if err != nil {
					return nil, err
				}
				p, err := codec.ParsePath(f.Key)
				if err != nil {
					return nil, err
				}
				if v.Remove || v.Missing {
					codec.UnsetPath(&nd, p)
					continue
				}
				if err := codec.SetPath(&nd, p, v.Value.Clone()); err != nil {
					return nil, err
				}
			}
			out = append(out, nd)
		}
		return out, nil
	}
	// Determine inclusion vs exclusion mode.
	inclusion := false
	for _, f := range spec.Doc {
		if f.Key == "_id" {
			continue
		}
		if !isProjectionFlag(f.Value) {
			inclusion = true
			break
		}
		if isTruthyFlag(f.Value) {
			inclusion = true
			break
		}
	}
	out := make([]core.Document, 0, len(docs))
	for _, d := range docs {
		var nd core.Document
		if inclusion {
			nd = core.Document{}
			// _id is included by default unless excluded.
			if !projectExcludesID(spec.Doc) {
				if id, ok := fieldFromDoc(d, "_id"); ok {
					nd = append(nd, core.Field{Key: "_id", Value: id.Clone()})
				} else if _, hasID := fieldFromDoc(spec.Doc, "_id"); hasID {
					// computed _id handled below
				}
			}
			for _, f := range spec.Doc {
				if f.Key == "_id" {
					if isProjectionFlag(f.Value) && !isTruthyFlag(f.Value) {
						continue
					}
				}
				if err := e.projectIncludeField(ctx, &nd, d, f.Key, f.Value, vars); err != nil {
					return nil, err
				}
			}
		} else {
			nd = d.Clone()
			for _, f := range spec.Doc {
				if err := projectExcludeField(&nd, f.Key, f.Value); err != nil {
					return nil, err
				}
			}
		}
		out = append(out, nd)
	}
	return out, nil
}

func isProjectionFlag(v core.Value) bool {
	switch v.Kind {
	case core.KindBool:
		return true
	case core.KindInt32, core.KindInt64, core.KindDouble:
		f, _ := numericFloat(v)
		return f == 0 || f == 1
	}
	return false
}

func isTruthyFlag(v core.Value) bool {
	if v.Kind == core.KindBool {
		return v.Bool
	}
	if f, ok := numericFloat(v); ok {
		return f != 0
	}
	return false
}

func projectExcludesID(fields []core.Field) bool {
	for _, f := range fields {
		if f.Key == "_id" && isProjectionFlag(f.Value) && !isTruthyFlag(f.Value) {
			return true
		}
	}
	return false
}

func fieldFromDoc(doc core.Document, key string) (core.Value, bool) {
	for _, f := range doc {
		if f.Key == key {
			return f.Value, true
		}
	}
	return core.Value{}, false
}

func projectExcludeField(nd *core.Document, key string, val core.Value) error {
	if isProjectionFlag(val) {
		if !isTruthyFlag(val) {
			p, err := codec.ParsePath(key)
			if err != nil {
				return err
			}
			codec.UnsetPath(nd, p)
		}
		return nil
	}
	if val.Kind == core.KindDocument {
		// Nested exclusions.
		if isNestedProjectionSpec(val.Doc) {
			sub, ok := fieldFromDoc(*nd, key)
			if !ok || sub.Kind != core.KindDocument {
				return nil
			}
			sd := sub.Doc.Clone()
			for _, f := range val.Doc {
				if err := projectExcludeField(&sd, f.Key, f.Value); err != nil {
					return err
				}
			}
			codec.Set(nd, key, docValue(sd))
		}
	}
	return nil
}

func isNestedProjectionSpec(doc core.Document) bool {
	if len(doc) == 0 {
		return false
	}
	for _, f := range doc {
		if strings.HasPrefix(f.Key, "$") {
			return false
		}
	}
	return true
}

func (e *PipelineEngine) projectIncludeField(ctx context.Context, nd *core.Document, doc core.Document, key string, val core.Value, vars map[string]core.Value) error {
	if isProjectionFlag(val) {
		if !isTruthyFlag(val) {
			return nil
		}
		p, err := codec.ParsePath(key)
		if err != nil {
			return err
		}
		if v, ok := codec.GetPath(doc, p); ok {
			_ = codec.SetPath(nd, p, v.Clone())
		}
		return nil
	}
	if val.Kind == core.KindDocument && isNestedProjectionSpec(val.Doc) {
		// Evaluate nested inclusion spec into a temporary doc, then extract the
		// nested value at key.
		tmp := core.Document{}
		for _, f := range val.Doc {
			if err := e.projectIncludeField(ctx, &tmp, doc, key+"."+f.Key, f.Value, vars); err != nil {
				return err
			}
		}
		p, err := codec.ParsePath(key)
		if err != nil {
			return err
		}
		if v, ok := codec.GetPath(tmp, p); ok {
			return codec.SetPath(nd, p, v.Clone())
		}
		return nil
	}
	expr, err := ParseExpressionValue(val)
	if err != nil {
		return err
	}
	res, err := e.evalExpr(ctx, expr, doc, vars)
	if err != nil {
		return err
	}
	if res.Remove || res.Missing {
		return nil
	}
	p, err := codec.ParsePath(key)
	if err != nil {
		return err
	}
	return codec.SetPath(nd, p, res.Value.Clone())
}

func (e *PipelineEngine) stageUnset(docs []core.Document, arg core.Value) ([]core.Document, error) {
	var paths []string
	switch arg.Kind {
	case core.KindString:
		paths = []string{arg.Str}
	case core.KindArray:
		for _, v := range arg.Array {
			if v.Kind != core.KindString {
				return nil, core.Newf(core.KindValidation, "$unset paths must be strings")
			}
			paths = append(paths, v.Str)
		}
	default:
		return nil, core.Newf(core.KindValidation, "$unset requires a string or array of strings")
	}
	parsed := make([]codec.Path, 0, len(paths))
	for _, s := range paths {
		p, err := codec.ParsePath(s)
		if err != nil {
			return nil, err
		}
		parsed = append(parsed, p)
	}
	out := make([]core.Document, len(docs))
	for i, d := range docs {
		nd := d.Clone()
		for _, p := range parsed {
			codec.UnsetPath(&nd, p)
		}
		out[i] = nd
	}
	return out, nil
}

func (e *PipelineEngine) stageReplace(ctx context.Context, docs []core.Document, expr Expr, vars map[string]core.Value) ([]core.Document, error) {
	out := make([]core.Document, 0, len(docs))
	for _, d := range docs {
		v, err := e.evalExpr(ctx, expr, d, vars)
		if err != nil {
			return nil, err
		}
		if v.Missing || v.Remove || v.Value.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "$replaceRoot/$replaceWith expression must result in a document")
		}
		out = append(out, v.Value.Doc.Clone())
	}
	return out, nil
}

// --- $unwind ---

func (e *PipelineEngine) stageUnwind(docs []core.Document, arg core.Value) ([]core.Document, error) {
	path := ""
	includeIndex := ""
	preserve := false
	switch arg.Kind {
	case core.KindString:
		path = arg.Str
	case core.KindDocument:
		pv, ok := docFieldValue(arg.Doc, "path")
		if !ok || pv.Kind != core.KindString {
			return nil, core.Newf(core.KindValidation, "$unwind requires a path")
		}
		path = pv.Str
		if iv, ok := docFieldValue(arg.Doc, "includeArrayIndex"); ok {
			if iv.Kind != core.KindString {
				return nil, core.Newf(core.KindValidation, "$unwind includeArrayIndex must be a string")
			}
			includeIndex = iv.Str
		}
		if pv, ok := docFieldValue(arg.Doc, "preserveNullAndEmptyArrays"); ok {
			if pv.Kind != core.KindBool {
				return nil, core.Newf(core.KindValidation, "$unwind preserveNullAndEmptyArrays must be boolean")
			}
			preserve = pv.Bool
		}
	default:
		return nil, core.Newf(core.KindValidation, "$unwind requires path string or document")
	}
	path = strings.TrimPrefix(path, "$")
	p, err := codec.ParsePath(path)
	if err != nil {
		return nil, err
	}
	var idxPath codec.Path
	if includeIndex != "" {
		idxPath, err = codec.ParsePath(includeIndex)
		if err != nil {
			return nil, err
		}
	}
	out := make([]core.Document, 0, len(docs))
	for _, d := range docs {
		val, ok := codec.GetPath(d, p)
		if !ok || val.Kind == core.KindNull {
			if preserve {
				nd := d.Clone()
				if includeIndex != "" {
					_ = codec.SetPath(&nd, idxPath, nullValue())
				}
				out = append(out, nd)
			}
			continue
		}
		if val.Kind != core.KindArray {
			nd := d.Clone()
			if includeIndex != "" {
				_ = codec.SetPath(&nd, idxPath, intValue(0))
			}
			out = append(out, nd)
			continue
		}
		if len(val.Array) == 0 {
			if preserve {
				nd := d.Clone()
				codec.UnsetPath(&nd, p)
				if includeIndex != "" {
					_ = codec.SetPath(&nd, idxPath, nullValue())
				}
				out = append(out, nd)
			}
			continue
		}
		for i, el := range val.Array {
			nd := d.Clone()
			if err := codec.SetPath(&nd, p, el.Clone()); err != nil {
				return nil, err
			}
			if includeIndex != "" {
				_ = codec.SetPath(&nd, idxPath, intValue(int64(i)))
			}
			out = append(out, nd)
		}
	}
	return out, nil
}

// --- accumulators / $group ---

func parseAccumulatorSpec(name string, v core.Value) (AggSpec, error) {
	if v.Kind != core.KindDocument || len(v.Doc) != 1 {
		return AggSpec{}, core.Newf(core.KindValidation, "accumulator %q must be a single-key document", name)
	}
	op := strings.ToLower(v.Doc[0].Key)
	arg := v.Doc[0].Value
	spec := AggSpec{Name: op, As: name}
	switch op {
	case "$sum", "$avg", "$min", "$max", "$first", "$last", "$push", "$addtoset", "$stddevpop", "$stddevsamp", "$count", "$mergeobjects":
		if op == "$count" && arg.Kind == core.KindDocument && len(arg.Doc) == 0 {
			spec.Expr = Literal{Value: intValue(1)}
			return spec, nil
		}
		expr, err := ParseExpressionValue(arg)
		if err != nil {
			return AggSpec{}, err
		}
		spec.Expr = expr
		spec.Args = []Expr{expr}
		return spec, nil
	case "$median":
		input, err := accumulatorInputDoc(arg, "median")
		if err != nil {
			return AggSpec{}, err
		}
		expr, err := ParseExpressionValue(input)
		if err != nil {
			return AggSpec{}, err
		}
		spec.Expr = expr
		spec.Args = []Expr{expr}
		return spec, nil
	case "$percentile":
		if arg.Kind != core.KindDocument {
			return AggSpec{}, core.Newf(core.KindValidation, "$percentile requires a document argument")
		}
		inputV, ok := docFieldValue(arg.Doc, "input")
		if !ok {
			return AggSpec{}, core.Newf(core.KindValidation, "$percentile requires input")
		}
		pV, ok := docFieldValue(arg.Doc, "p")
		if !ok || pV.Kind != core.KindArray || len(pV.Array) == 0 {
			return AggSpec{}, core.Newf(core.KindValidation, "$percentile requires non-empty p array")
		}
		for _, p := range pV.Array {
			f, ok := numericFloat(p)
			if !ok || f < 0 || f > 1 {
				return AggSpec{}, core.Newf(core.KindValidation, "$percentile p values must be in [0,1]")
			}
		}
		expr, err := ParseExpressionValue(inputV)
		if err != nil {
			return AggSpec{}, err
		}
		spec.Expr = expr
		spec.Args = []Expr{expr, Literal{Value: pV.Clone()}}
		return spec, nil
	default:
		return AggSpec{}, core.Newf(core.KindValidation, "unsupported accumulator %q", v.Doc[0].Key)
	}
}

func accumulatorInputDoc(arg core.Value, op string) (core.Value, error) {
	if arg.Kind == core.KindDocument {
		if iv, ok := docFieldValue(arg.Doc, "input"); ok {
			return iv, nil
		}
	}
	return arg, nil
}

type accState struct {
	op           string
	distinct     bool
	docCount     uint64
	numCount     uint64
	sumInt       int64
	sumFloat     float64
	hasFloat     bool
	hasMin       bool
	min          core.Value
	hasMax       bool
	max          core.Value
	hasFirst     bool
	first        core.Value
	hasLast      bool
	last         core.Value
	values       []core.Value
	hasSet       bool
	mean         float64
	m2           float64
	stdCount     uint64
	distinctVals []core.Value
	pcts         []float64
	isPercentile bool
	isMedian     bool
}

type groupState struct {
	key   core.Value
	accs  []accState
	order int
}

func newAccState(spec AggSpec) accState {
	st := accState{op: strings.ToLower(spec.Name), distinct: spec.Distinct}
	if st.op == "$percentile" {
		st.isPercentile = true
	}
	if st.op == "$median" {
		st.isMedian = true
	}
	return st
}

func (a *accState) addNumericValue(v core.Value) {
	switch v.Kind {
	case core.KindInt32:
		a.numCount++
		a.sumInt += int64(v.Int32)
		a.sumFloat += float64(v.Int32)
	case core.KindInt64:
		a.numCount++
		a.sumInt += v.Int64
		a.sumFloat += float64(v.Int64)
	case core.KindDouble:
		a.numCount++
		a.hasFloat = true
		a.sumFloat += v.Double
	case core.KindDecimal128:
		f, _ := numericFloat(v)
		a.numCount++
		a.hasFloat = true
		a.sumFloat += f
	}
}

func (a *accState) welfordAdd(f float64) {
	a.stdCount++
	delta := f - a.mean
	a.mean += delta / float64(a.stdCount)
	a.m2 += delta * (f - a.mean)
}

func (a *accState) addNumericForStats(v core.Value) {
	f, ok := numericFloat(v)
	if !ok {
		return
	}
	a.welfordAdd(f)
}

func (a *accState) containsDistinct(v core.Value) bool {
	for _, e := range a.distinctVals {
		if core.EqualBSON(e, v) {
			return true
		}
	}
	return false
}

func (a *accState) add(ctx context.Context, ev *ExprEvaluator, expr Expr, doc core.Document, vars map[string]core.Value) error {
	env := &EvalEnv{Doc: doc, Root: doc, Vars: vars, NowMs: ev.NowMS}
	res, err := ev.EvalValue(ctx, expr, env)
	if err != nil {
		return err
	}
	val := res.Value
	missing := res.Missing || res.Remove

	switch a.op {
	case "$sum", "$avg":
		if missing {
			return nil
		}
		if !val.IsNumber() {
			return nil
		}
		if a.distinct {
			if a.containsDistinct(val) {
				return nil
			}
			a.distinctVals = append(a.distinctVals, val.Clone())
		}
		a.addNumericValue(val)
	case "$min":
		if missing || val.Kind == core.KindNull {
			return nil
		}
		if !a.hasMin || core.CompareBSON(val, a.min) < 0 {
			a.min, a.hasMin = val.Clone(), true
		}
	case "$max":
		if missing || val.Kind == core.KindNull {
			return nil
		}
		if !a.hasMax || core.CompareBSON(val, a.max) > 0 {
			a.max, a.hasMax = val.Clone(), true
		}
	case "$first":
		if !a.hasFirst {
			a.hasFirst = true
			if missing {
				a.first = nullValue()
			} else {
				a.first = val.Clone()
			}
		}
	case "$last":
		a.hasLast = true
		if missing {
			a.last = nullValue()
		} else {
			a.last = val.Clone()
		}
	case "$push":
		if missing {
			return nil
		}
		a.values = append(a.values, val.Clone())
	case "$addtoset":
		if missing {
			return nil
		}
		for _, e := range a.values {
			if core.EqualBSON(e, val) {
				return nil
			}
		}
		a.values = append(a.values, val.Clone())
	case "$stddevpop", "$stddevsamp":
		if missing || val.Kind == core.KindNull {
			return nil
		}
		if !val.IsNumber() {
			return nil
		}
		f, _ := numericFloat(val)
		a.addNumericForStats(doubleValue(f))
	case "$count":
		a.docCount++
	case "$percentile", "$median":
		if missing || val.Kind == core.KindNull || !val.IsNumber() {
			return nil
		}
		f, _ := numericFloat(val)
		a.values = append(a.values, doubleValue(f))
	case "$mergeobjects":
		if missing || val.Kind != core.KindDocument {
			return nil
		}
		a.values = append(a.values, val.Clone())
	default:
		return core.Newf(core.KindValidation, "unsupported accumulator %s", a.op)
	}
	return nil
}

func (a *accState) merge(other *accState) {
	a.docCount += other.docCount
	a.numCount += other.numCount
	a.sumInt += other.sumInt
	a.sumFloat += other.sumFloat
	a.hasFloat = a.hasFloat || other.hasFloat
	if other.hasMin && (!a.hasMin || core.CompareBSON(other.min, a.min) < 0) {
		a.min, a.hasMin = other.min.Clone(), true
	}
	if other.hasMax && (!a.hasMax || core.CompareBSON(other.max, a.max) > 0) {
		a.max, a.hasMax = other.max.Clone(), true
	}
	if !a.hasFirst && other.hasFirst {
		a.first, a.hasFirst = other.first.Clone(), true
	}
	if other.hasLast {
		a.last, a.hasLast = other.last.Clone(), true
	}
	switch a.op {
	case "$addtoset":
		for _, v := range other.values {
			found := false
			for _, e := range a.values {
				if core.EqualBSON(e, v) {
					found = true
					break
				}
			}
			if !found {
				a.values = append(a.values, v.Clone())
			}
		}
	default:
		for _, v := range other.values {
			a.values = append(a.values, v.Clone())
		}
	}
	if other.distinct {
		for _, v := range other.distinctVals {
			if !a.containsDistinct(v) {
				a.distinctVals = append(a.distinctVals, v.Clone())
				// Recompute numeric sum/numCount from merged distinct values.
				var tmp accState
				for _, dv := range a.distinctVals {
					tmp.addNumericValue(dv)
				}
				a.sumInt, a.sumFloat, a.hasFloat, a.numCount = tmp.sumInt, tmp.sumFloat, tmp.hasFloat, tmp.numCount
			}
		}
	}
	if a.op == "$stddevpop" || a.op == "$stddevsamp" {
		if other.stdCount > 0 {
			if a.stdCount == 0 {
				a.mean, a.m2, a.stdCount = other.mean, other.m2, other.stdCount
			} else {
				n := float64(a.stdCount + other.stdCount)
				delta := other.mean - a.mean
				mean := a.mean + delta*float64(other.stdCount)/n
				m2 := a.m2 + other.m2 + delta*delta*float64(a.stdCount)*float64(other.stdCount)/n
				a.mean, a.m2, a.stdCount = mean, m2, a.stdCount+other.stdCount
			}
		}
	} else if other.stdCount > 0 {
		if a.stdCount == 0 {
			a.mean, a.m2, a.stdCount = other.mean, other.m2, other.stdCount
		} else {
			n := float64(a.stdCount + other.stdCount)
			delta := other.mean - a.mean
			mean := a.mean + delta*float64(other.stdCount)/n
			m2 := a.m2 + other.m2 + delta*delta*float64(a.stdCount)*float64(other.stdCount)/n
			a.mean, a.m2, a.stdCount = mean, m2, a.stdCount+other.stdCount
		}
	}
}

func percentileValues(vals []float64, ps []float64) []core.Value {
	sorted := append([]float64(nil), vals...)
	sort.Float64s(sorted)
	out := make([]core.Value, len(ps))
	for i, p := range ps {
		out[i] = percentileOne(sorted, p)
	}
	return out
}

func percentileOne(sorted []float64, p float64) core.Value {
	if len(sorted) == 0 {
		return nullValue()
	}
	if p <= 0 {
		return doubleValue(sorted[0])
	}
	if p >= 1 {
		return doubleValue(sorted[len(sorted)-1])
	}
	pos := p * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return doubleValue(sorted[lo])
	}
	frac := pos - float64(lo)
	return doubleValue(sorted[lo]*(1-frac) + sorted[hi]*frac)
}

func (a *accState) result() core.Value {
	switch a.op {
	case "$sum":
		if a.hasFloat {
			return doubleValue(a.sumFloat)
		}
		return intValue(a.sumInt)
	case "$avg":
		if a.numCount == 0 {
			return nullValue()
		}
		if a.hasFloat {
			return doubleValue(a.sumFloat / float64(a.numCount))
		}
		return doubleValue(float64(a.sumInt) / float64(a.numCount))
	case "$min":
		if !a.hasMin {
			return nullValue()
		}
		return a.min.Clone()
	case "$max":
		if !a.hasMax {
			return nullValue()
		}
		return a.max.Clone()
	case "$first":
		if !a.hasFirst {
			return nullValue()
		}
		return a.first.Clone()
	case "$last":
		if !a.hasLast {
			return nullValue()
		}
		return a.last.Clone()
	case "$push", "$addtoset":
		return arrayValue(append([]core.Value(nil), a.values...))
	case "$stddevpop":
		if a.stdCount == 0 {
			return nullValue()
		}
		return doubleValue(math.Sqrt(a.m2 / float64(a.stdCount)))
	case "$stddevsamp":
		if a.stdCount < 2 {
			return nullValue()
		}
		return doubleValue(math.Sqrt(a.m2 / float64(a.stdCount-1)))
	case "$count":
		return intValue(int64(a.docCount))
	case "$median":
		var vals []float64
		for _, v := range a.values {
			if f, ok := numericFloat(v); ok {
				vals = append(vals, f)
			}
		}
		if len(vals) == 0 {
			return nullValue()
		}
		sort.Float64s(vals)
		return percentileOne(vals, 0.5)
	case "$percentile":
		var vals []float64
		for _, v := range a.values {
			if f, ok := numericFloat(v); ok {
				vals = append(vals, f)
			}
		}
		return arrayValue(percentileValues(vals, a.pcts))
	case "$mergeobjects":
		out := core.Document{}
		for _, v := range a.values {
			if v.Kind != core.KindDocument {
				continue
			}
			for _, f := range v.Doc {
				codec.Set(&out, f.Key, f.Value.Clone())
			}
		}
		return docValue(out)
	default:
		return nullValue()
	}
}

type groupAgg struct {
	e         *PipelineEngine
	specs     []AggSpec
	exprs     []Expr // input expressions per spec
	key       Expr
	files     []*spillFileHandle
	buckets   map[uint64][]*groupState
	groups    []*groupState
	mem       int64
	nextOrder int
}

type spillFileHandle struct {
	f *SpillFile
}

func (e *PipelineEngine) alignedGroupSpecs(specs []AggSpec) ([]Expr, error) {
	out := make([]Expr, len(specs))
	for i := range specs {
		spec := specs[i]
		if spec.Expr != nil {
			out[i] = spec.Expr
			continue
		}
		if len(spec.Args) > 0 {
			out[i] = spec.Args[0]
			continue
		}
		if strings.ToLower(spec.Name) == "$count" {
			out[i] = Literal{Value: intValue(1)}
			continue
		}
		out[i] = nil
	}
	return out, nil
}

func (e *PipelineEngine) stageGroup(ctx context.Context, docs []core.Document, arg core.Value, vars map[string]core.Value) ([]core.Document, error) {
	if arg.Kind != core.KindDocument {
		return nil, core.Newf(core.KindValidation, "$group requires a document")
	}
	idV, ok := docFieldValue(arg.Doc, "_id")
	if !ok {
		return nil, core.Newf(core.KindValidation, "$group requires _id")
	}
	keyExpr, err := ParseExpressionValue(idV)
	if err != nil {
		return nil, err
	}
	var specs []AggSpec
	for _, f := range arg.Doc {
		if f.Key == "_id" {
			continue
		}
		sp, err := parseAccumulatorSpec(f.Key, f.Value)
		if err != nil {
			return nil, err
		}
		specs = append(specs, sp)
	}
	return e.runGroup(ctx, docs, keyExpr, specs, vars)
}

func (e *PipelineEngine) newGroupAgg(keyExpr Expr, specs []AggSpec) (*groupAgg, error) {
	exprs, err := e.alignedGroupSpecs(specs)
	if err != nil {
		return nil, err
	}
	g := &groupAgg{
		e:       e,
		specs:   specs,
		exprs:   exprs,
		key:     keyExpr,
		buckets: make(map[uint64][]*groupState),
	}
	return g, nil
}

func (g *groupAgg) addDoc(ctx context.Context, d core.Document, vars map[string]core.Value) error {
	e := g.e
	if err := ctx.Err(); err != nil {
		return err
	}
	keyRes, err := e.evalExpr(ctx, g.key, d, vars)
	if err != nil {
		return err
	}
	keyVal := keyRes.Value
	if keyRes.Missing || keyRes.Remove {
		keyVal = nullValue()
	}
	st := g.findOrCreate(keyVal)
	for i, spec := range g.specs {
		expr := g.exprs[i]
		if expr == nil {
			return core.Newf(core.KindValidation, "accumulator %s requires an argument", spec.Name)
		}
		if spec.Name == "$percentile" {
			st.accs[i].pcts = percentileList(spec)
		}
		if err := st.accs[i].add(ctx, e.ev, expr, d, vars); err != nil {
			return err
		}
	}
	g.mem += 64 + valueMemSize(keyVal) + int64(len(g.specs))*24
	if e.opts.MemoryBudgetBytes > 0 && g.mem > e.opts.MemoryBudgetBytes {
		if err := g.spill(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (e *PipelineEngine) runGroup(ctx context.Context, docs []core.Document, keyExpr Expr, specs []AggSpec, vars map[string]core.Value) ([]core.Document, error) {
	g, err := e.newGroupAgg(keyExpr, specs)
	if err != nil {
		return nil, err
	}
	for _, d := range docs {
		if err := g.addDoc(ctx, d, vars); err != nil {
			return nil, err
		}
	}
	return g.finish(ctx)
}

func aggOutputName(spec AggSpec) string {
	if spec.As != "" {
		return spec.As
	}
	return spec.Name
}

func (g *groupAgg) accsForSpecs(st *groupState) []accState { return st.accs }

func percentileList(spec AggSpec) []float64 {
	if len(spec.Args) < 2 {
		return []float64{0.5}
	}
	lit, ok := unwrapLiteral(spec.Args[1])
	if !ok || lit.Kind != core.KindArray {
		return []float64{0.5}
	}
	out := make([]float64, 0, len(lit.Array))
	for _, v := range lit.Array {
		if f, ok := numericFloat(v); ok {
			out = append(out, f)
		}
	}
	if len(out) == 0 {
		out = []float64{0.5}
	}
	return out
}

func (g *groupAgg) findOrCreate(key core.Value) *groupState {
	h := core.HashValue(key)
	for _, st := range g.buckets[h] {
		if core.EqualBSON(st.key, key) {
			return st
		}
	}
	st := &groupState{key: key.Clone(), order: g.nextOrder}
	g.nextOrder++
	st.accs = make([]accState, len(g.specs))
	for i, spec := range g.specs {
		st.accs[i] = newAccState(spec)
		if spec.Name == "$percentile" {
			st.accs[i].pcts = percentileList(spec)
		}
	}
	g.buckets[h] = append(g.buckets[h], st)
	g.groups = append(g.groups, st)
	return st
}

func (g *groupAgg) spill(ctx context.Context) error {
	e := g.e
	if e.opts.Spill == nil || !e.opts.AllowDiskUse {
		return core.Newf(core.KindOverloaded, "aggregation memory budget exceeded and disk spill is disabled")
	}
	f, err := e.opts.Spill.Create(ctx, e.opts.QueryID, true)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	for _, st := range g.groups {
		rec := encodeGroupState(st, g.specs)
		bsonDoc, err := codec.EncodeBSON(rec)
		if err != nil {
			_ = f.Close()
			return err
		}
		var lenBuf [4]byte
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(bsonDoc)))
		buf.Write(lenBuf[:])
		buf.Write(bsonDoc)
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		_ = f.Close()
		return err
	}
	g.files = append(g.files, &spillFileHandle{f: f})
	g.buckets = make(map[uint64][]*groupState)
	g.groups = nil
	g.mem = 0
	return nil
}

func encodeGroupState(st *groupState, specs []AggSpec) core.Document {
	doc := core.Document{
		{Key: "_id", Value: st.key.Clone()},
		{Key: "order", Value: longValue(int64(st.order))},
	}
	accs := make([]core.Value, len(st.accs))
	for i := range st.accs {
		a := &st.accs[i]
		ad := core.Document{
			{Key: "op", Value: strValue(a.op)},
			{Key: "distinct", Value: boolValue(a.distinct)},
			{Key: "doc_count", Value: longValue(int64(a.docCount))},
			{Key: "num_count", Value: longValue(int64(a.numCount))},
			{Key: "sum_int", Value: longValue(a.sumInt)},
			{Key: "sum_float", Value: doubleValue(a.sumFloat)},
			{Key: "has_float", Value: boolValue(a.hasFloat)},
			{Key: "has_min", Value: boolValue(a.hasMin)},
			{Key: "min", Value: a.min.Clone()},
			{Key: "has_max", Value: boolValue(a.hasMax)},
			{Key: "max", Value: a.max.Clone()},
			{Key: "has_first", Value: boolValue(a.hasFirst)},
			{Key: "first", Value: a.first.Clone()},
			{Key: "has_last", Value: boolValue(a.hasLast)},
			{Key: "last", Value: a.last.Clone()},
			{Key: "values", Value: arrayValue(a.values)},
			{Key: "has_set", Value: boolValue(a.hasSet)},
			{Key: "mean", Value: doubleValue(a.mean)},
			{Key: "m2", Value: doubleValue(a.m2)},
			{Key: "std_count", Value: longValue(int64(a.stdCount))},
			{Key: "distinct_vals", Value: arrayValue(a.distinctVals)},
		}
		accs[i] = docValue(ad)
	}
	doc = append(doc, core.Field{Key: "accs", Value: arrayValue(accs)})
	return doc
}

func decodeGroupState(doc core.Document, specs []AggSpec) (*groupState, error) {
	kv, ok := docFieldValue(doc, "_id")
	if !ok {
		return nil, core.Newf(core.KindCorrupt, "spilled group missing _id")
	}
	orderV, _ := docFieldValue(doc, "order")
	orderF, _ := numericFloat(orderV)
	st := &groupState{key: kv.Clone(), order: int(orderF), accs: make([]accState, len(specs))}
	for i, spec := range specs {
		st.accs[i] = newAccState(spec)
		if spec.Name == "$percentile" {
			st.accs[i].pcts = percentileList(spec)
		}
	}
	accsV, ok := docFieldValue(doc, "accs")
	if !ok || accsV.Kind != core.KindArray {
		return nil, core.Newf(core.KindCorrupt, "spilled group missing accs")
	}
	for i := 0; i < len(accsV.Array) && i < len(st.accs); i++ {
		av := accsV.Array[i]
		if av.Kind != core.KindDocument {
			continue
		}
		a := &st.accs[i]
		d := av.Doc
		if v, ok := docFieldValue(d, "op"); ok && v.Kind == core.KindString {
			a.op = v.Str
		}
		getBool := func(k string) bool {
			v, ok := docFieldValue(d, k)
			return ok && v.Kind == core.KindBool && v.Bool
		}
		getF := func(k string) float64 {
			v, ok := docFieldValue(d, k)
			if !ok {
				return 0
			}
			f, _ := numericFloat(v)
			return f
		}
		getI := func(k string) int64 {
			v, ok := docFieldValue(d, k)
			if !ok {
				return 0
			}
			f, _ := numericFloat(v)
			return int64(f)
		}
		a.distinct = getBool("distinct")
		a.docCount = uint64(getI("doc_count"))
		a.numCount = uint64(getI("num_count"))
		a.sumInt = getI("sum_int")
		a.sumFloat = getF("sum_float")
		a.hasFloat = getBool("has_float")
		a.hasMin = getBool("has_min")
		if v, ok := docFieldValue(d, "min"); ok {
			a.min = v.Clone()
		}
		a.hasMax = getBool("has_max")
		if v, ok := docFieldValue(d, "max"); ok {
			a.max = v.Clone()
		}
		a.hasFirst = getBool("has_first")
		if v, ok := docFieldValue(d, "first"); ok {
			a.first = v.Clone()
		}
		a.hasLast = getBool("has_last")
		if v, ok := docFieldValue(d, "last"); ok {
			a.last = v.Clone()
		}
		if v, ok := docFieldValue(d, "values"); ok && v.Kind == core.KindArray {
			a.values = v.Array
		}
		a.hasSet = getBool("has_set")
		a.mean = getF("mean")
		a.m2 = getF("m2")
		a.stdCount = uint64(getI("std_count"))
		if v, ok := docFieldValue(d, "distinct_vals"); ok && v.Kind == core.KindArray {
			a.distinctVals = v.Array
		}
	}
	return st, nil
}

func (g *groupAgg) finish(ctx context.Context) ([]core.Document, error) {
	if len(g.files) > 0 {
		// Merge spilled states back in spill order, then current groups.
		merged := map[uint64][]*groupState{}
		mergedGroups := []*groupState{}
		nextOrder := 0
		mergeState := func(st *groupState) {
			h := core.HashValue(st.key)
			for _, ex := range merged[h] {
				if core.EqualBSON(ex.key, st.key) {
					for i := range ex.accs {
						ex.accs[i].merge(&st.accs[i])
					}
					return
				}
			}
			cp := &groupState{key: st.key.Clone(), order: nextOrder, accs: make([]accState, len(st.accs))}
			nextOrder++
			cp.accs = append([]accState(nil), st.accs...)
			merged[h] = append(merged[h], cp)
			mergedGroups = append(mergedGroups, cp)
		}
		for _, fh := range g.files {
			var buf bytes.Buffer
			if _, err := fh.f.WriteTo(&buf); err != nil {
				_ = fh.f.Close()
				return nil, err
			}
			_ = fh.f.Close()
			data := buf.Bytes()
			pos := 0
			for pos+4 <= len(data) {
				ln := int(binary.LittleEndian.Uint32(data[pos : pos+4]))
				pos += 4
				if ln <= 0 || pos+ln > len(data) {
					return nil, core.Newf(core.KindCorrupt, "invalid spilled group record")
				}
				doc, err := codec.DecodeBSON(data[pos : pos+ln])
				if err != nil {
					return nil, err
				}
				pos += ln
				st, err := decodeGroupState(doc, g.specs)
				if err != nil {
					return nil, err
				}
				mergeState(st)
			}
		}
		for _, st := range g.groups {
			mergeState(st)
		}
		g.groups = mergedGroups
	}
	out := make([]core.Document, 0, len(g.groups))
	for _, st := range g.groups {
		doc := core.Document{{Key: "_id", Value: st.key.Clone()}}
		for i, spec := range g.specs {
			doc = append(doc, core.Field{Key: aggOutputName(spec), Value: st.accs[i].result()})
		}
		out = append(out, doc)
	}
	return out, nil
}

func valueMemSize(v core.Value) int64 {
	switch v.Kind {
	case core.KindString:
		return int64(len(v.Str)) + 16
	case core.KindBinary:
		return int64(len(v.Bytes)) + 16
	case core.KindArray:
		n := int64(16)
		for _, el := range v.Array {
			n += valueMemSize(el)
		}
		return n
	case core.KindDocument:
		n := int64(16)
		for _, f := range v.Doc {
			n += int64(len(f.Key)) + valueMemSize(f.Value)
		}
		return n
	default:
		return 16
	}
}

// --- $sortByCount / $sample / $facet / $bucket / $bucketAuto ---

func (e *PipelineEngine) stageSortByCount(ctx context.Context, docs []core.Document, arg core.Value, vars map[string]core.Value) ([]core.Document, error) {
	expr, err := ParseExpressionValue(arg)
	if err != nil {
		return nil, err
	}
	spec := AggSpec{Name: "$sum", Expr: Literal{Value: intValue(1)}}
	grouped, err := e.runGroup(ctx, docs, expr, []AggSpec{spec}, vars)
	if err != nil {
		return nil, err
	}
	out := make([]core.Document, 0, len(grouped))
	for _, g := range grouped {
		cnt, _ := docFieldValue(g, "$sum")
		if cnt.Kind == core.KindNull {
			if v, ok := docFieldValue(g, aggOutputName(spec)); ok {
				cnt = v
			}
		}
		out = append(out, core.Document{{Key: "_id", Value: g[0].Value}, {Key: "count", Value: cnt}})
	}
	sort.SliceStable(out, func(i, j int) bool {
		ci, _ := docFieldValue(out[i], "count")
		cj, _ := docFieldValue(out[j], "count")
		if c := core.CompareBSON(ci, cj); c != 0 {
			return c > 0
		}
		ii, _ := docFieldValue(out[i], "_id")
		ij, _ := docFieldValue(out[j], "_id")
		return core.CompareBSON(ii, ij) < 0
	})
	return out, nil
}

func (e *PipelineEngine) stageSample(docs []core.Document, arg core.Value) ([]core.Document, error) {
	if arg.Kind != core.KindDocument {
		return nil, core.Newf(core.KindValidation, "$sample requires a document argument")
	}
	sv, ok := docFieldValue(arg.Doc, "size")
	if !ok {
		return nil, core.Newf(core.KindValidation, "$sample requires size")
	}
	sf, ok := numericFloat(sv)
	if !ok || sf < 0 {
		return nil, core.Newf(core.KindValidation, "$sample size must be a non-negative number")
	}
	n := int(sf)
	if n > len(docs) {
		n = len(docs)
	}
	idx := e.rng.Perm(len(docs))
	out := make([]core.Document, n)
	for i := 0; i < n; i++ {
		out[i] = docs[idx[i]].Clone()
	}
	return out, nil
}

func (e *PipelineEngine) stageFacet(ctx context.Context, docs []core.Document, arg core.Value, vars map[string]core.Value) ([]core.Document, error) {
	if arg.Kind != core.KindDocument {
		return nil, core.Newf(core.KindValidation, "$facet requires a document")
	}
	result := core.Document{}
	for _, f := range arg.Doc {
		sub, err := StagesFromValue(f.Value)
		if err != nil {
			return nil, err
		}
		res, err := e.executeWithVars(ctx, sub, docs, vars)
		if err != nil {
			return nil, err
		}
		arr := make([]core.Value, len(res))
		for i, d := range res {
			arr[i] = docValue(d.Clone())
		}
		result = append(result, core.Field{Key: f.Key, Value: arrayValue(arr)})
	}
	return []core.Document{result}, nil
}

func bucketOutputSpec(arg core.Value) ([]AggSpec, error) {
	outV, ok := docFieldValue(arg.Doc, "output")
	if !ok {
		spec, err := parseAccumulatorSpec("count", core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "$sum", Value: intValue(1)}}})
		if err != nil {
			return nil, err
		}
		return []AggSpec{spec}, nil
	}
	if outV.Kind != core.KindDocument {
		return nil, core.Newf(core.KindValidation, "$bucket output must be a document")
	}
	var specs []AggSpec
	for _, f := range outV.Doc {
		sp, err := parseAccumulatorSpec(f.Key, f.Value)
		if err != nil {
			return nil, err
		}
		specs = append(specs, sp)
	}
	return specs, nil
}

func (e *PipelineEngine) stageBucket(ctx context.Context, docs []core.Document, arg core.Value, vars map[string]core.Value) ([]core.Document, error) {
	if arg.Kind != core.KindDocument {
		return nil, core.Newf(core.KindValidation, "$bucket requires a document")
	}
	gbV, ok := docFieldValue(arg.Doc, "groupBy")
	if !ok {
		return nil, core.Newf(core.KindValidation, "$bucket requires groupBy")
	}
	gbExpr, err := ParseExpressionValue(gbV)
	if err != nil {
		return nil, err
	}
	bv, ok := docFieldValue(arg.Doc, "boundaries")
	if !ok || bv.Kind != core.KindArray || len(bv.Array) < 2 {
		return nil, core.Newf(core.KindValidation, "$bucket requires at least two boundaries")
	}
	boundaries := make([]core.Value, len(bv.Array))
	for i, b := range bv.Array {
		if !b.IsNumber() && b.Kind != core.KindDateTime {
			return nil, core.Newf(core.KindValidation, "$bucket boundaries must be numeric or dates")
		}
		boundaries[i] = b
		if i > 0 && core.CompareBSON(boundaries[i-1], b) >= 0 {
			return nil, core.Newf(core.KindValidation, "$bucket boundaries must be strictly increasing")
		}
	}
	defaultV, hasDefault := docFieldValue(arg.Doc, "default")
	specs, err := bucketOutputSpec(arg)
	if err != nil {
		return nil, err
	}
	exprs, err := e.alignedGroupSpecs(specs)
	if err != nil {
		return nil, err
	}
	type bucket struct {
		key  core.Value
		accs []accState
		used bool
	}
	buckets := make([]*bucket, 0, len(boundaries)+1)
	for i := 0; i < len(boundaries)-1; i++ {
		buckets = append(buckets, &bucket{key: boundaries[i]})
	}
	hasDefaultBucket := false
	for _, d := range docs {
		kv, err := e.evalExpr(ctx, gbExpr, d, vars)
		if err != nil {
			return nil, err
		}
		keyVal := kv.Value
		if kv.Missing || kv.Remove {
			keyVal = nullValue()
		}
		idx := -1
		for i := 0; i < len(boundaries)-1; i++ {
			if core.CompareBSON(keyVal, boundaries[i]) >= 0 && core.CompareBSON(keyVal, boundaries[i+1]) < 0 {
				idx = i
				break
			}
		}
		if idx < 0 {
			if !hasDefault {
				return nil, core.Newf(core.KindValidation, "$bucket value outside boundaries with no default")
			}
			if !hasDefaultBucket {
				b := &bucket{key: defaultV.Clone()}
				buckets = append(buckets, b)
				hasDefaultBucket = true
			}
			idx = len(buckets) - 1
		}
		b := buckets[idx]
		if !b.used {
			b.used = true
			b.accs = make([]accState, len(specs))
			for i, sp := range specs {
				b.accs[i] = newAccState(sp)
				if sp.Name == "$percentile" {
					b.accs[i].pcts = percentileList(sp)
				}
			}
		}
		for i := range specs {
			if err := b.accs[i].add(ctx, e.ev, exprs[i], d, vars); err != nil {
				return nil, err
			}
		}
	}
	out := make([]core.Document, 0, len(buckets))
	for _, b := range buckets {
		if !b.used {
			continue
		}
		doc := core.Document{{Key: "_id", Value: b.key.Clone()}}
		for i, sp := range specs {
			doc = append(doc, core.Field{Key: aggOutputName(sp), Value: b.accs[i].result()})
		}
		out = append(out, doc)
	}
	return out, nil
}

func (e *PipelineEngine) stageBucketAuto(ctx context.Context, docs []core.Document, arg core.Value, vars map[string]core.Value) ([]core.Document, error) {
	if arg.Kind != core.KindDocument {
		return nil, core.Newf(core.KindValidation, "$bucketAuto requires a document")
	}
	gbV, ok := docFieldValue(arg.Doc, "groupBy")
	if !ok {
		return nil, core.Newf(core.KindValidation, "$bucketAuto requires groupBy")
	}
	gbExpr, err := ParseExpressionValue(gbV)
	if err != nil {
		return nil, err
	}
	nv, ok := docFieldValue(arg.Doc, "buckets")
	if !ok {
		return nil, core.Newf(core.KindValidation, "$bucketAuto requires buckets")
	}
	nf, ok := numericFloat(nv)
	if !ok || nf <= 0 {
		return nil, core.Newf(core.KindValidation, "$bucketAuto buckets must be positive")
	}
	nBuckets := int(nf)
	specs, err := bucketOutputSpec(arg)
	if err != nil {
		return nil, err
	}
	exprs, err := e.alignedGroupSpecs(specs)
	if err != nil {
		return nil, err
	}
	y := 1
	if yv, ok := docFieldValue(arg.Doc, "granularity"); ok {
		_ = yv // granularity handled best-effort by raw quantiles below
	}
	_ = y
	type item struct {
		doc core.Document
		key core.Value
	}
	sorted := make([]item, 0, len(docs))
	for _, d := range docs {
		kv, err := e.evalExpr(ctx, gbExpr, d, vars)
		if err != nil {
			return nil, err
		}
		keyVal := kv.Value
		if kv.Missing || kv.Remove {
			keyVal = nullValue()
		}
		sorted = append(sorted, item{doc: d, key: keyVal})
	}
	sort.SliceStable(sorted, func(i, j int) bool { return core.CompareBSON(sorted[i].key, sorted[j].key) < 0 })
	if len(sorted) == 0 {
		return []core.Document{}, nil
	}
	if nBuckets > len(sorted) {
		nBuckets = len(sorted)
	}
	out := make([]core.Document, 0, nBuckets)
	for b := 0; b < nBuckets; b++ {
		start := b * len(sorted) / nBuckets
		end := (b + 1) * len(sorted) / nBuckets
		if start == end {
			continue
		}
		minV := sorted[start].key
		maxV := sorted[end-1].key
		accs := make([]accState, len(specs))
		for i, sp := range specs {
			accs[i] = newAccState(sp)
			if sp.Name == "$percentile" {
				accs[i].pcts = percentileList(sp)
			}
		}
		for _, it := range sorted[start:end] {
			for i := range specs {
				if err := accs[i].add(ctx, e.ev, exprs[i], it.doc, vars); err != nil {
					return nil, err
				}
			}
		}
		doc := core.Document{{Key: "_id", Value: docValue(core.Document{
			{Key: "min", Value: minV.Clone()},
			{Key: "max", Value: maxV.Clone()},
		})}}
		for i, sp := range specs {
			doc = append(doc, core.Field{Key: aggOutputName(sp), Value: accs[i].result()})
		}
		out = append(out, doc)
	}
	return out, nil
}

// --- $lookup / $unionWith / $out / $merge ---

func (e *PipelineEngine) fetchCollection(ctx context.Context, name string) ([]core.Document, error) {
	if e.opts.Collections == nil {
		return nil, core.Newf(core.KindUnsupported, "collection access hook is not configured for %q", name)
	}
	return e.opts.Collections(ctx, name)
}

func valuesEqualAny(a []core.Value, b []core.Value) bool {
	for _, x := range a {
		for _, y := range b {
			if core.EqualBSON(x, y) {
				return true
			}
		}
	}
	return false
}

func extractJoinValues(doc core.Document, field string) []core.Value {
	p, err := codec.ParsePath(field)
	if err != nil {
		return nil
	}
	vs := codec.GetPathAll(doc, p)
	var out []core.Value
	for _, v := range vs {
		if v.Kind == core.KindArray {
			out = append(out, v.Array...)
		} else {
			out = append(out, v)
		}
	}
	return out
}

func (e *PipelineEngine) stageLookup(ctx context.Context, docs []core.Document, arg core.Value, vars map[string]core.Value) ([]core.Document, error) {
	if arg.Kind != core.KindDocument {
		return nil, core.Newf(core.KindValidation, "$lookup requires a document")
	}
	fromV, ok := docFieldValue(arg.Doc, "from")
	if !ok || fromV.Kind != core.KindString {
		return nil, core.Newf(core.KindValidation, "$lookup requires from")
	}
	asV, ok := docFieldValue(arg.Doc, "as")
	if !ok || asV.Kind != core.KindString {
		return nil, core.Newf(core.KindValidation, "$lookup requires as")
	}
	from := fromV.Str
	asField := asV.Str
	localField, hasLocal := docFieldValue(arg.Doc, "localField")
	foreignField, hasForeign := docFieldValue(arg.Doc, "foreignField")
	var localPath, foreignPath string
	if hasLocal || hasForeign {
		if !hasLocal || !hasForeign || localField.Kind != core.KindString || foreignField.Kind != core.KindString {
			return nil, core.Newf(core.KindValidation, "$lookup localField and foreignField must both be strings")
		}
		localPath = localField.Str
		foreignPath = foreignField.Str
	}
	var pipeline []PipelineStage
	if pv, ok := docFieldValue(arg.Doc, "pipeline"); ok {
		var err error
		pipeline, err = StagesFromValue(pv)
		if err != nil {
			return nil, err
		}
	}
	foreignDocs, err := e.fetchCollection(ctx, from)
	if err != nil {
		return nil, err
	}
	// Precompute foreign join values once.
	var foreignVals [][]core.Value
	if hasLocal {
		foreignVals = make([][]core.Value, len(foreignDocs))
		for i, fd := range foreignDocs {
			foreignVals[i] = extractJoinValues(fd, foreignPath)
		}
	}
	out := make([]core.Document, 0, len(docs))
	for _, d := range docs {
		matched := foreignDocs
		if hasLocal {
			localVals := extractJoinValues(d, localPath)
			matched = nil
			for i, fd := range foreignDocs {
				if valuesEqualAny(localVals, foreignVals[i]) {
					matched = append(matched, fd)
				}
			}
		}
		subVars := vars
		if lv, ok := docFieldValue(arg.Doc, "let"); ok && lv.Kind == core.KindDocument {
			subVars = map[string]core.Value{}
			for k, v := range vars {
				subVars[k] = v
			}
			for _, f := range lv.Doc {
				expr, err := ParseExpressionValue(f.Value)
				if err != nil {
					return nil, err
				}
				res, err := e.evalExpr(ctx, expr, d, vars)
				if err != nil {
					return nil, err
				}
				if res.Missing || res.Remove {
					subVars[f.Key] = nullValue()
				} else {
					subVars[f.Key] = res.Value
				}
			}
		}
		joined := matched
		if len(pipeline) > 0 {
			var err error
			joined, err = e.executeWithVars(ctx, pipeline, matched, subVars)
			if err != nil {
				return nil, err
			}
		}
		arr := make([]core.Value, len(joined))
		for i, jd := range joined {
			arr[i] = docValue(jd.Clone())
		}
		nd := d.Clone()
		ap, err := codec.ParsePath(asField)
		if err != nil {
			return nil, err
		}
		if err := codec.SetPath(&nd, ap, arrayValue(arr)); err != nil {
			return nil, err
		}
		out = append(out, nd)
	}
	return out, nil
}

type pipelineGraphSource struct {
	e     *PipelineEngine
	cache map[string][]core.Document
}

func (s *pipelineGraphSource) FindAllGraph(ctx context.Context, collection string) ([]core.Document, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if docs, ok := s.cache[collection]; ok {
		return docs, nil
	}
	docs, err := s.e.fetchCollection(ctx, collection)
	if err != nil {
		return nil, err
	}
	if s.cache == nil {
		s.cache = make(map[string][]core.Document)
	}
	s.cache[collection] = docs
	return docs, nil
}

func (e *PipelineEngine) stageGraphLookup(ctx context.Context, docs []core.Document, arg core.Value, vars map[string]core.Value) ([]core.Document, error) {
	exprVars := make(map[string]bool, len(vars))
	for k := range vars {
		exprVars[k] = true
	}
	spec, err := parseGraphLookupValueWithVars(arg, exprVars)
	if err != nil {
		return nil, err
	}
	spec.Source = &pipelineGraphSource{e: e, cache: make(map[string][]core.Document)}
	if _, err := resolveTraversal(spec); err != nil {
		return nil, err
	}
	startExpr := spec.StartWithExpr
	if startExpr == nil {
		return nil, core.Newf(core.KindValidation, "$graphLookup requires startWith")
	}
	startsFor := func(in core.Document) ([]core.Value, bool, error) {
		res, err := e.evalExpr(ctx, startExpr, in, vars)
		if err != nil {
			return nil, false, err
		}
		if res.Missing || res.Remove {
			return nil, true, nil
		}
		var vals []core.Value
		appendFlattened(&vals, res.Value, true)
		return vals, true, nil
	}
	return applyGraphLookupWithStarts(ctx, spec, docs, startsFor)
}

func (e *PipelineEngine) stageUnionWith(ctx context.Context, docs []core.Document, arg core.Value, vars map[string]core.Value) ([]core.Document, error) {
	coll := ""
	var pipeline []PipelineStage
	switch arg.Kind {
	case core.KindString:
		coll = arg.Str
	case core.KindDocument:
		cv, ok := docFieldValue(arg.Doc, "coll")
		if !ok || cv.Kind != core.KindString {
			return nil, core.Newf(core.KindValidation, "$unionWith requires coll")
		}
		coll = cv.Str
		if pv, ok := docFieldValue(arg.Doc, "pipeline"); ok {
			var err error
			pipeline, err = StagesFromValue(pv)
			if err != nil {
				return nil, err
			}
		}
	default:
		return nil, core.Newf(core.KindValidation, "$unionWith requires collection string or document")
	}
	other, err := e.fetchCollection(ctx, coll)
	if err != nil {
		return nil, err
	}
	if len(pipeline) > 0 {
		other, err = e.executeWithVars(ctx, pipeline, other, vars)
		if err != nil {
			return nil, err
		}
	}
	out := make([]core.Document, 0, len(docs)+len(other))
	out = append(out, docs...)
	for _, d := range other {
		out = append(out, d.Clone())
	}
	return out, nil
}

func (e *PipelineEngine) stageOut(ctx context.Context, docs []core.Document, arg core.Value) ([]core.Document, error) {
	if e.opts.Writer == nil {
		return nil, core.Newf(core.KindUnsupported, "$out requires a document writer hook")
	}
	coll := ""
	switch arg.Kind {
	case core.KindString:
		coll = arg.Str
	case core.KindDocument:
		if cv, ok := docFieldValue(arg.Doc, "coll"); ok && cv.Kind == core.KindString {
			coll = cv.Str
		}
	}
	if coll == "" {
		return nil, core.Newf(core.KindValidation, "$out requires a target collection")
	}
	if err := e.opts.Writer.Write(ctx, coll, docs, "out", nil); err != nil {
		return nil, err
	}
	return []core.Document{}, nil
}

func (e *PipelineEngine) stageMerge(ctx context.Context, docs []core.Document, arg core.Value) ([]core.Document, error) {
	if e.opts.Writer == nil {
		return nil, core.Newf(core.KindUnsupported, "$merge requires a document writer hook")
	}
	coll := ""
	var on []string
	switch arg.Kind {
	case core.KindString:
		coll = arg.Str
	case core.KindDocument:
		iv, ok := docFieldValue(arg.Doc, "into")
		if !ok {
			return nil, core.Newf(core.KindValidation, "$merge requires into")
		}
		if iv.Kind == core.KindString {
			coll = iv.Str
		} else if iv.Kind == core.KindDocument {
			if cv, ok := docFieldValue(iv.Doc, "coll"); ok && cv.Kind == core.KindString {
				coll = cv.Str
			}
		}
		if onV, ok := docFieldValue(arg.Doc, "on"); ok {
			switch onV.Kind {
			case core.KindString:
				on = []string{onV.Str}
			case core.KindArray:
				for _, v := range onV.Array {
					if v.Kind == core.KindString {
						on = append(on, v.Str)
					}
				}
			default:
				return nil, core.Newf(core.KindValidation, "$merge on must be a string or array of strings")
			}
		}
	}
	if coll == "" {
		return nil, core.Newf(core.KindValidation, "$merge requires target collection")
	}
	if err := e.opts.Writer.Write(ctx, coll, docs, "merge", on); err != nil {
		return nil, err
	}
	return []core.Document{}, nil
}

// --- pipeline update hook for the document layer ---

// ApplyUpdate executes pipeline update stages ($set/$unset/$replaceWith/
// $addFields/$project) against a single document, returning the updated doc.
func (e *PipelineEngine) ApplyUpdate(ctx context.Context, doc core.Document, stages []PipelineStage) (core.Document, error) {
	for _, st := range stages {
		switch st.Name {
		case "$set", "$addFields", "$unset", "$replaceWith", "$replaceRoot", "$project":
		default:
			return core.Document{}, core.Newf(core.KindValidation, "stage %s is not allowed in a pipeline update", st.Name)
		}
	}
	out, err := e.Execute(ctx, stages, []core.Document{doc})
	if err != nil {
		return core.Document{}, err
	}
	if len(out) == 0 {
		return core.Document{}, core.Newf(core.KindValidation, "pipeline update produced no document")
	}
	return out[0], nil
}

// ApplyPipelineUpdate is the package-level pipeline update helper.
func ApplyPipelineUpdate(ctx context.Context, doc core.Document, stages []PipelineStage, opts PipelineOptions) (core.Document, error) {
	e := NewPipelineEngine(opts)
	return e.ApplyUpdate(ctx, doc, stages)
}

// unmarshalMergeSpec is kept for future $merge options parsing tests.
func unmarshalMergeSpec(raw string) (map[string]any, error) {
	var m map[string]any
	err := json.Unmarshal([]byte(raw), &m)
	return m, err
}
