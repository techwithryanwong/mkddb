package query

import (
	"fmt"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// PlanExpr is the legacy skeleton expression placeholder. New code should use
// the typed Expr AST (expr.go); AST can hold a typed node for interoperability
// with older call sites. ToExpr converts the legacy forms.
type PlanExpr struct {
	Kind    ExprKind
	Literal core.Value
	Field   string
	Expr    string
	AST     Expr
}

// ToExpr converts a PlanExpr to the typed expression AST.
func (p PlanExpr) ToExpr() Expr {
	if p.AST != nil {
		return p.AST
	}
	switch p.Kind {
	case ExprLiteral:
		return Literal{Value: p.Literal.Clone()}
	case ExprField:
		return FieldPath{Path: p.Field}
	default:
		return Literal{Value: core.Value{Kind: core.KindString, Str: p.Expr}}
	}
}

// PlanKind enumerates logical plan node kinds. The base kinds are defined here;
// additional aggregation/pipeline kinds (PlanLimit..PlanCount) are declared in
// frontendmql.go as part of the same PlanKind namespace.
type PlanKind uint8

const (
	PlanScan PlanKind = iota
	PlanIndexScan
	PlanIndexIntersect
	PlanIndexUnion
	PlanFilter
	PlanProject
	PlanSort
	PlanTopK
	PlanAggregate
	PlanDistinct
	PlanDistinctScan
	PlanUnwind
	PlanLookup
	PlanWindow
	PlanUnion
	PlanVectorSearch
	PlanTextSearch
	PlanGeoSearch
	PlanTraverse
	PlanChangeStream
	PlanMaterialize
	PlanCommand
)

// String returns a stable human-readable plan kind name.
func (k PlanKind) String() string {
	switch k {
	case PlanScan:
		return "Scan"
	case PlanIndexScan:
		return "IndexScan"
	case PlanIndexIntersect:
		return "IndexIntersect"
	case PlanIndexUnion:
		return "IndexUnion"
	case PlanFilter:
		return "Filter"
	case PlanProject:
		return "Project"
	case PlanSort:
		return "Sort"
	case PlanTopK:
		return "TopK"
	case PlanAggregate:
		return "Aggregate"
	case PlanDistinct:
		return "Distinct"
	case PlanDistinctScan:
		return "DistinctScan"
	case PlanUnwind:
		return "Unwind"
	case PlanLookup:
		return "Lookup"
	case PlanWindow:
		return "Window"
	case PlanUnion:
		return "Union"
	case PlanVectorSearch:
		return "VectorSearch"
	case PlanTextSearch:
		return "TextSearch"
	case PlanGeoSearch:
		return "GeoSearch"
	case PlanTraverse:
		return "Traverse"
	case PlanChangeStream:
		return "ChangeStream"
	case PlanMaterialize:
		return "Materialize"
	case PlanCommand:
		return "Command"
	case PlanLimit:
		return "Limit"
	case PlanSkip:
		return "Skip"
	case PlanAddFields:
		return "AddFields"
	case PlanUnset:
		return "Unset"
	case PlanFacet:
		return "Facet"
	case PlanOut:
		return "Out"
	case PlanMerge:
		return "Merge"
	case PlanReplaceRoot:
		return "ReplaceRoot"
	case PlanReplaceWith:
		return "ReplaceWith"
	case PlanSortByCount:
		return "SortByCount"
	case PlanSample:
		return "Sample"
	case PlanBucket:
		return "Bucket"
	case PlanBucketAuto:
		return "BucketAuto"
	case PlanCount:
		return "Count"
	default:
		return fmt.Sprintf("PlanKind(%d)", uint8(k))
	}
}

// Valid reports whether k is a known logical plan kind. PlanCount is the last
// declared aggregation-stage kind in the current namespace.
func (k PlanKind) Valid() bool {
	return k <= PlanCount
}

// --- typed plan specification structs (M4-01) ---

// ProjectField is one typed projection output (field path or computed
// expression). Include marks simple inclusion/exclusion-only fields.
type ProjectField struct {
	Path    string
	Expr    Expr
	Include bool
}

// SortField is one typed sort key.
type SortField struct {
	Path       string
	Descending bool
}

// AggSpec is one typed aggregation accumulator specification. Name is the
// accumulator operator (e.g. "$sum"); As is the output field name for $group
// stages (empty for SQL projection-typed accumulators).
type AggSpec struct {
	Name     string
	As       string
	Args     []Expr
	Expr     Expr
	Distinct bool
}

// IndexBound is one field's typed range/equality bounds for an index scan.
// HasLow/HasHigh distinguish unbounded sides from a literal null bound.
type IndexBound struct {
	Field         string
	Low           core.Value
	High          core.Value
	HasLow        bool
	HasHigh       bool
	LowInclusive  bool
	HighInclusive bool
	Prefix        bool
}

// IndexBounds is the typed selection bounds for an index scan/intersection.
type IndexBounds struct {
	Fields  []IndexBound
	Reverse bool
}

// JoinSpec is the typed lookup/join description.
type JoinSpec struct {
	RightCollection string
	LocalField      string
	ForeignField    string
	AsField         string
	Pipeline        []PipelineStage
	Predicate       Expr
	// Strategy is chosen by the optimizer: "index_nested_loop" or "hash".
	Strategy string
	// RuntimeFilter describes a runtime bloom/min-max filter built from the
	// smaller (build) side and pushed to the probe side.
	RuntimeFilter *RuntimeFilterSpec
}

// RuntimeFilterSpec is a bloom/min-max filter built from a join build side.
type RuntimeFilterSpec struct {
	Field      string
	Min        []byte
	Max        []byte
	Bloom      []byte
	BuildSide  string
	BuildField string
}

// SearchSpec is the typed search/vector/geo search description.
type SearchSpec struct {
	Stage         string
	Query         string
	Path          string
	Limit         int
	NumCandidates int
	Filter        Expr
	Vector        []float64
}

// ChangeStreamSpec is the typed change-stream plan description.
type ChangeStreamSpec struct {
	FullDocument             string
	FullDocumentBeforeChange string
	ResumeAfter              []byte
	StartAfter               []byte
	StartAtOperationTime     *uint64
	Pipeline                 []PipelineStage
}

// CommandSpec is the typed command plan payload.
type CommandSpec struct {
	CmdName string
	Args    core.Document
}

// LogicalPlan is the protocol-agnostic logical plan IR. The legacy string
// fields from the skeleton remain usable by frontends/executor, while the
// typed fields (PredicateExpr, Projection, SortKeys, GroupExpr, AggregateSpecs,
// IndexBounds, Join, Search, ChangeStream, Command) hold the M4-01 typed IR.
// DeepCopy copies all fields; ValidatePlan checks structural invariants.
type LogicalPlan struct {
	Kind         PlanKind
	Collection   string
	Index        string
	Indexes      []string
	Bounds       string
	Input        *LogicalPlan
	Inputs       []LogicalPlan
	Predicate    string
	Spec         string
	Keys         string
	Group        string
	Aggs         []string
	Field        string
	Limit        uint64
	Offset       uint64
	Path         string
	PreserveNull bool
	// Lookup / join fields.
	RightCollection string
	LocalField      string
	ForeignField    string
	AsField         string
	// Search/graph fields.
	K           int
	Query       string
	Depth       uint32
	Start       string
	ResumeToken []byte
	CmdName     string
	Args        string

	// Typed IR additions (task M4-01).
	PredicateExpr  Expr
	Projection     []ProjectField
	SortKeys       []SortField
	GroupExpr      Expr
	AggregateSpecs []AggSpec
	FieldExpr      Expr
	IndexBounds    *IndexBounds
	Join           *JoinSpec
	Search         *SearchSpec
	ChangeStream   *ChangeStreamSpec
	Command        *CommandSpec
}

// --- constructors for each plan kind ---

func NewScanPlan(collection string) LogicalPlan {
	return LogicalPlan{Kind: PlanScan, Collection: collection}
}

func NewIndexScanPlan(collection, index string, bounds *IndexBounds) LogicalPlan {
	return LogicalPlan{Kind: PlanIndexScan, Collection: collection, Index: index, IndexBounds: bounds}
}

func NewIndexIntersectPlan(collection string, indexes []string) LogicalPlan {
	return LogicalPlan{Kind: PlanIndexIntersect, Collection: collection, Indexes: append([]string(nil), indexes...)}
}

func NewIndexUnionPlan(collection string, indexes []string) LogicalPlan {
	return LogicalPlan{Kind: PlanIndexUnion, Collection: collection, Indexes: append([]string(nil), indexes...)}
}

func NewFilterPlan(input LogicalPlan, pred Expr) LogicalPlan {
	in := input
	return LogicalPlan{Kind: PlanFilter, Input: &in, PredicateExpr: pred}
}

func NewProjectPlan(input LogicalPlan, fields []ProjectField) LogicalPlan {
	in := input
	return LogicalPlan{Kind: PlanProject, Input: &in, Projection: append([]ProjectField(nil), fields...)}
}

func NewSortPlan(input LogicalPlan, keys []SortField) LogicalPlan {
	in := input
	return LogicalPlan{Kind: PlanSort, Input: &in, SortKeys: append([]SortField(nil), keys...)}
}

func NewTopKPlan(input LogicalPlan, keys []SortField, limit uint64) LogicalPlan {
	in := input
	return LogicalPlan{Kind: PlanTopK, Input: &in, SortKeys: append([]SortField(nil), keys...), Limit: limit}
}

func NewAggregatePlan(input LogicalPlan, group Expr, aggs []AggSpec) LogicalPlan {
	in := input
	return LogicalPlan{Kind: PlanAggregate, Input: &in, GroupExpr: group, AggregateSpecs: append([]AggSpec(nil), aggs...)}
}

func NewDistinctPlan(input LogicalPlan, field Expr) LogicalPlan {
	in := input
	return LogicalPlan{Kind: PlanDistinct, Input: &in, FieldExpr: field}
}

func NewUnwindPlan(input LogicalPlan, path string) LogicalPlan {
	in := input
	return LogicalPlan{Kind: PlanUnwind, Input: &in, Path: path}
}

func NewLookupPlan(input LogicalPlan, rightCollection, localField, foreignField, asField string) LogicalPlan {
	in := input
	return LogicalPlan{
		Kind: PlanLookup, Input: &in, RightCollection: rightCollection,
		LocalField: localField, ForeignField: foreignField, AsField: asField,
		Join: &JoinSpec{RightCollection: rightCollection, LocalField: localField, ForeignField: foreignField, AsField: asField},
	}
}

func NewUnionPlan(inputs ...LogicalPlan) LogicalPlan {
	return LogicalPlan{Kind: PlanUnion, Inputs: append([]LogicalPlan(nil), inputs...)}
}

func NewMaterializePlan(input LogicalPlan) LogicalPlan {
	in := input
	return LogicalPlan{Kind: PlanMaterialize, Input: &in}
}

func NewCommandPlan(cmdName string, args core.Document) LogicalPlan {
	return LogicalPlan{Kind: PlanCommand, CmdName: cmdName, Command: &CommandSpec{CmdName: cmdName, Args: args.Clone()}}
}

func NewLimitPlan(input LogicalPlan, limit uint64) LogicalPlan {
	in := input
	return LogicalPlan{Kind: PlanLimit, Input: &in, Limit: limit}
}

func NewSkipPlan(input LogicalPlan, skip uint64) LogicalPlan {
	in := input
	return LogicalPlan{Kind: PlanSkip, Input: &in, Offset: skip}
}

// --- deep copy / walk / explain / validate ---

func copyProjectFields(in []ProjectField) []ProjectField {
	if in == nil {
		return nil
	}
	out := make([]ProjectField, len(in))
	for i, f := range in {
		out[i] = ProjectField{Path: f.Path, Expr: DeepCopy(f.Expr), Include: f.Include}
	}
	return out
}

func copyAggSpecs(in []AggSpec) []AggSpec {
	if in == nil {
		return nil
	}
	out := make([]AggSpec, len(in))
	for i, a := range in {
		out[i] = AggSpec{Name: a.Name, As: a.As, Args: copyExprSlice(a.Args), Expr: DeepCopy(a.Expr), Distinct: a.Distinct}
	}
	return out
}

func copyBytes(in []byte) []byte {
	if in == nil {
		return nil
	}
	out := make([]byte, len(in))
	copy(out, in)
	return out
}

// DeepCopy returns a fully independent copy of the logical plan. Nil plans
// stay nil; typed values and expression trees are cloned recursively.
func (p *LogicalPlan) DeepCopy() *LogicalPlan {
	if p == nil {
		return nil
	}
	cp := *p
	if p.Indexes != nil {
		cp.Indexes = append([]string(nil), p.Indexes...)
	}
	if p.Aggs != nil {
		cp.Aggs = append([]string(nil), p.Aggs...)
	}
	cp.ResumeToken = copyBytes(p.ResumeToken)
	cp.Input = p.Input.DeepCopy()
	if p.Inputs != nil {
		cp.Inputs = make([]LogicalPlan, len(p.Inputs))
		for i := range p.Inputs {
			dc := p.Inputs[i].DeepCopy()
			if dc != nil {
				cp.Inputs[i] = *dc
			}
		}
	}
	cp.PredicateExpr = DeepCopy(p.PredicateExpr)
	cp.Projection = copyProjectFields(p.Projection)
	cp.GroupExpr = DeepCopy(p.GroupExpr)
	cp.AggregateSpecs = copyAggSpecs(p.AggregateSpecs)
	cp.FieldExpr = DeepCopy(p.FieldExpr)
	if p.SortKeys != nil {
		cp.SortKeys = append([]SortField(nil), p.SortKeys...)
	}
	if p.IndexBounds != nil {
		ib := &IndexBounds{Reverse: p.IndexBounds.Reverse}
		if p.IndexBounds.Fields != nil {
			ib.Fields = make([]IndexBound, len(p.IndexBounds.Fields))
			for i, f := range p.IndexBounds.Fields {
				f.Low = f.Low.Clone()
				f.High = f.High.Clone()
				ib.Fields[i] = f
			}
		}
		cp.IndexBounds = ib
	}
	if p.Join != nil {
		j := *p.Join
		j.Predicate = DeepCopy(p.Join.Predicate)
		if p.Join.Pipeline != nil {
			j.Pipeline = append([]PipelineStage(nil), p.Join.Pipeline...)
		}
		if p.Join.RuntimeFilter != nil {
			rf := *p.Join.RuntimeFilter
			rf.Min = copyBytes(rf.Min)
			rf.Max = copyBytes(rf.Max)
			rf.Bloom = copyBytes(rf.Bloom)
			j.RuntimeFilter = &rf
		}
		cp.Join = &j
	}
	if p.Search != nil {
		s := *p.Search
		s.Filter = DeepCopy(p.Search.Filter)
		if p.Search.Vector != nil {
			s.Vector = append([]float64(nil), p.Search.Vector...)
		}
		cp.Search = &s
	}
	if p.ChangeStream != nil {
		cs := *p.ChangeStream
		cs.ResumeAfter = copyBytes(p.ChangeStream.ResumeAfter)
		cs.StartAfter = copyBytes(p.ChangeStream.StartAfter)
		if p.ChangeStream.StartAtOperationTime != nil {
			v := *p.ChangeStream.StartAtOperationTime
			cs.StartAtOperationTime = &v
		}
		if p.ChangeStream.Pipeline != nil {
			cs.Pipeline = append([]PipelineStage(nil), p.ChangeStream.Pipeline...)
		}
		cp.ChangeStream = &cs
	}
	if p.Command != nil {
		cp.Command = &CommandSpec{CmdName: p.Command.CmdName, Args: p.Command.Args.Clone()}
	}
	return &cp
}

// DeepCopyPlan is a package-level alias for (*LogicalPlan).DeepCopy.
func DeepCopyPlan(p *LogicalPlan) *LogicalPlan { return p.DeepCopy() }

// Clone is an alias for DeepCopy.
func (p *LogicalPlan) Clone() *LogicalPlan { return p.DeepCopy() }

// WalkPlan visits p and its child plans in pre-order. Return false from visit
// to skip that node's children.
func WalkPlan(p *LogicalPlan, visit func(*LogicalPlan) bool) {
	if p == nil || visit == nil {
		return
	}
	if !visit(p) {
		return
	}
	if p.Input != nil {
		WalkPlan(p.Input, visit)
	}
	for i := range p.Inputs {
		WalkPlan(&p.Inputs[i], visit)
	}
}

// ExplainString renders a plan tree as deterministic indented text for
// EXPLAIN and test snapshots.
func (p *LogicalPlan) ExplainString() string {
	if p == nil {
		return "<nil>"
	}
	var b strings.Builder
	p.explainInto(&b, 0, make(map[*LogicalPlan]bool))
	return strings.TrimRight(b.String(), "\n")
}

// ExplainPlan is a package-level alias for (*LogicalPlan).ExplainString.
func ExplainPlan(p *LogicalPlan) string { return p.ExplainString() }

func (p *LogicalPlan) explainInto(b *strings.Builder, depth int, seen map[*LogicalPlan]bool) {
	if seen[p] {
		b.WriteString(strings.Repeat("  ", depth))
		b.WriteString("<cycle>\n")
		return
	}
	seen[p] = true
	defer delete(seen, p)
	b.WriteString(strings.Repeat("  ", depth))
	b.WriteString(p.Kind.String())
	writeKV := func(k, v string) {
		if v != "" {
			b.WriteString(" ")
			b.WriteString(k)
			b.WriteString("=")
			b.WriteString(v)
		}
	}
	writeKV("collection", p.Collection)
	writeKV("index", p.Index)
	if len(p.Indexes) > 0 {
		writeKV("indexes", strings.Join(p.Indexes, ","))
	}
	writeKV("field", p.Field)
	writeKV("path", p.Path)
	writeKV("cmd", p.CmdName)
	if p.Limit != 0 {
		fmt.Fprintf(b, " limit=%d", p.Limit)
	}
	if p.Offset != 0 {
		fmt.Fprintf(b, " offset=%d", p.Offset)
	}
	if p.K != 0 {
		fmt.Fprintf(b, " k=%d", p.K)
	}
	writeKV("query", p.Query)
	if p.PredicateExpr != nil {
		writeKV("predicate", ExplainString(p.PredicateExpr))
	} else {
		writeKV("predicate", p.Predicate)
	}
	writeKV("spec", p.Spec)
	if p.GroupExpr != nil {
		writeKV("group", ExplainString(p.GroupExpr))
	} else {
		writeKV("group", p.Group)
	}
	if p.FieldExpr != nil {
		writeKV("fieldExpr", ExplainString(p.FieldExpr))
	}
	if len(p.SortKeys) > 0 {
		parts := make([]string, len(p.SortKeys))
		for i, k := range p.SortKeys {
			dir := "1"
			if k.Descending {
				dir = "-1"
			}
			parts[i] = k.Path + ":" + dir
		}
		writeKV("sort", strings.Join(parts, ","))
	} else {
		writeKV("keys", p.Keys)
	}
	if len(p.Projection) > 0 {
		parts := make([]string, len(p.Projection))
		for i, f := range p.Projection {
			if f.Expr != nil {
				parts[i] = f.Path + "=" + ExplainString(f.Expr)
			} else if f.Path != "" {
				parts[i] = f.Path
			} else {
				parts[i] = "<expr>"
			}
		}
		writeKV("projection", strings.Join(parts, ","))
	}
	if len(p.AggregateSpecs) > 0 {
		parts := make([]string, len(p.AggregateSpecs))
		for i, a := range p.AggregateSpecs {
			if a.Expr != nil {
				parts[i] = a.Name + "(" + ExplainString(a.Expr) + ")"
			} else {
				parts[i] = a.Name + "(" + explainArgs(a.Args) + ")"
			}
		}
		writeKV("aggs", strings.Join(parts, ","))
	}
	writeKV("rightCollection", p.RightCollection)
	writeKV("localField", p.LocalField)
	writeKV("foreignField", p.ForeignField)
	writeKV("asField", p.AsField)
	if p.Join != nil && p.Join.Predicate != nil {
		writeKV("joinPredicate", ExplainString(p.Join.Predicate))
	}
	if p.Search != nil {
		writeKV("searchStage", p.Search.Stage)
		writeKV("searchQuery", p.Search.Query)
		writeKV("searchPath", p.Search.Path)
		if p.Search.Limit != 0 {
			fmt.Fprintf(b, " searchLimit=%d", p.Search.Limit)
		}
		if p.Search.NumCandidates != 0 {
			fmt.Fprintf(b, " numCandidates=%d", p.Search.NumCandidates)
		}
		if p.Search.Filter != nil {
			writeKV("searchFilter", ExplainString(p.Search.Filter))
		}
	}
	if p.ChangeStream != nil {
		writeKV("fullDocument", p.ChangeStream.FullDocument)
		writeKV("fullDocumentBeforeChange", p.ChangeStream.FullDocumentBeforeChange)
	}
	b.WriteByte('\n')
	if p.Input != nil {
		p.Input.explainInto(b, depth+1, seen)
	}
	for i := range p.Inputs {
		p.Inputs[i].explainInto(b, depth+1, seen)
	}
}

func validatePlanPath(path string) error {
	if strings.TrimSpace(path) == "" {
		return core.Newf(core.KindValidation, "invalid plan: path must not be empty")
	}
	p, err := codec.ParsePath(path)
	if err != nil {
		return core.Wrap(core.KindValidation, err, "invalid plan: path %q", path)
	}
	if p.Wildcard || len(p.Segments) == 0 {
		return core.Newf(core.KindValidation, "invalid plan: path %q is invalid", path)
	}
	return nil
}

// ValidatePlan checks structural invariants of a logical plan: valid kinds,
// non-nil composite inputs, required kind-specific fields, valid expression
// children and no pointer cycles. Semantic checks (type compatibility etc.)
// belong to the frontend/planner.
func ValidatePlan(p *LogicalPlan) error {
	if p == nil {
		return core.Newf(core.KindValidation, "invalid plan: nil plan")
	}
	return validatePlanRec(p, make(map[*LogicalPlan]bool))
}

func validatePlanRec(p *LogicalPlan, stack map[*LogicalPlan]bool) error {
	if p == nil {
		return core.Newf(core.KindValidation, "invalid plan: nil input plan")
	}
	if stack[p] {
		return core.Newf(core.KindValidation, "invalid plan: cycle detected at %s", p.Kind)
	}
	stack[p] = true
	defer delete(stack, p)

	if !p.Kind.Valid() {
		return core.Newf(core.KindValidation, "invalid plan: unknown plan kind %d", uint8(p.Kind))
	}
	if p.PredicateExpr != nil {
		if err := ValidateExpr(p.PredicateExpr); err != nil {
			return err
		}
	}
	for _, pf := range p.Projection {
		if pf.Path != "" {
			if err := validatePlanPath(pf.Path); err != nil {
				return err
			}
		}
		if pf.Expr != nil {
			if err := ValidateExpr(pf.Expr); err != nil {
				return err
			}
		}
	}
	for _, sk := range p.SortKeys {
		if err := validatePlanPath(sk.Path); err != nil {
			return err
		}
	}
	if p.GroupExpr != nil {
		if err := ValidateExpr(p.GroupExpr); err != nil {
			return err
		}
	}
	if p.FieldExpr != nil {
		if err := ValidateExpr(p.FieldExpr); err != nil {
			return err
		}
	}
	for _, a := range p.AggregateSpecs {
		for _, arg := range a.Args {
			if err := ValidateExpr(arg); err != nil {
				return err
			}
		}
		if a.Expr != nil {
			if err := ValidateExpr(a.Expr); err != nil {
				return err
			}
		}
	}
	if p.IndexBounds != nil {
		for _, b := range p.IndexBounds.Fields {
			if b.Field != "" {
				if err := validatePlanPath(b.Field); err != nil {
					return err
				}
			}
		}
	}
	if p.Join != nil && p.Join.Predicate != nil {
		if err := ValidateExpr(p.Join.Predicate); err != nil {
			return err
		}
	}
	if p.Search != nil && p.Search.Filter != nil {
		if err := ValidateExpr(p.Search.Filter); err != nil {
			return err
		}
	}

	switch p.Kind {
	case PlanScan:
		if strings.TrimSpace(p.Collection) == "" {
			return core.Newf(core.KindValidation, "invalid plan: Scan requires a collection")
		}
	case PlanIndexScan:
		if strings.TrimSpace(p.Index) == "" {
			return core.Newf(core.KindValidation, "invalid plan: IndexScan requires an index name")
		}
	case PlanIndexIntersect, PlanIndexUnion:
		if len(p.Indexes) == 0 {
			return core.Newf(core.KindValidation, "invalid plan: %s requires at least one index", p.Kind)
		}
	case PlanUnion:
		if len(p.Inputs) == 0 && (p.Input == nil || p.RightCollection == "") {
			return core.Newf(core.KindValidation, "invalid plan: Union requires at least one input")
		}
	case PlanFilter:
		if p.Input == nil {
			return core.Newf(core.KindValidation, "invalid plan: Filter requires an input")
		}
		if p.PredicateExpr == nil && strings.TrimSpace(p.Predicate) == "" {
			return core.Newf(core.KindValidation, "invalid plan: Filter requires a predicate")
		}
	case PlanProject:
		if p.Input == nil {
			return core.Newf(core.KindValidation, "invalid plan: Project requires an input")
		}
		if len(p.Projection) == 0 && strings.TrimSpace(p.Spec) == "" {
			return core.Newf(core.KindValidation, "invalid plan: Project requires projection fields")
		}
	case PlanSort, PlanTopK:
		if p.Input == nil {
			return core.Newf(core.KindValidation, "invalid plan: %s requires an input", p.Kind)
		}
		if len(p.SortKeys) == 0 && strings.TrimSpace(p.Keys) == "" {
			return core.Newf(core.KindValidation, "invalid plan: %s requires sort keys", p.Kind)
		}
	case PlanAggregate, PlanDistinct, PlanDistinctScan, PlanUnwind, PlanWindow, PlanMaterialize:
		if p.Input == nil {
			return core.Newf(core.KindValidation, "invalid plan: %s requires an input", p.Kind)
		}
	case PlanLookup:
		if p.Input == nil {
			return core.Newf(core.KindValidation, "invalid plan: Lookup requires an input")
		}
		if p.RightCollection == "" && (p.Join == nil || p.Join.RightCollection == "") {
			return core.Newf(core.KindValidation, "invalid plan: Lookup requires a right collection")
		}
	case PlanCommand:
		if strings.TrimSpace(p.CmdName) == "" && (p.Command == nil || strings.TrimSpace(p.Command.CmdName) == "") {
			return core.Newf(core.KindValidation, "invalid plan: Command requires a command name")
		}
	case PlanChangeStream:
		// Source-like plan; collection optional for cluster/database stream.
	default:
		// Extra pipeline stage kinds (PlanLimit..PlanCount) are validated by
		// structure only.
	}
	if p.Input != nil {
		if err := validatePlanRec(p.Input, stack); err != nil {
			return err
		}
	}
	for i := range p.Inputs {
		if err := validatePlanRec(&p.Inputs[i], stack); err != nil {
			return err
		}
	}
	return nil
}
