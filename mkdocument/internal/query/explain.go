package query

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// ExplainStats are per-execution counters attached to an explain node.
type ExplainStats struct {
	RowsExamined    uint64  `json:"rowsExamined"`
	KeysExamined    uint64  `json:"keysExamined"`
	RowsReturned    uint64  `json:"rowsReturned"`
	ExecutionTimeMS float64 `json:"executionTimeMs"`
}

// ExplainActual is the actual runtime measurement attached to an explain tree.
type ExplainActual struct {
	RowsExamined    uint64
	KeysExamined    uint64
	RowsReturned    uint64
	ExecutionTimeMS float64
}

// ExplainActualFromStats converts executor counters into ExplainActual.
func ExplainActualFromStats(st *ExecutionStats, elapsed time.Duration) *ExplainActual {
	if st == nil {
		return nil
	}
	return &ExplainActual{
		RowsExamined:    st.RowsScanned.Load(),
		RowsReturned:    st.RowsReturned.Load(),
		ExecutionTimeMS: float64(elapsed) / float64(time.Millisecond),
	}
}

// PlanChoice is one candidate considered by an optimizer pass.
type PlanChoice struct {
	Name   string  `json:"name"`
	Kind   string  `json:"kind,omitempty"`
	Index  string  `json:"index,omitempty"`
	Cost   float64 `json:"cost"`
	Rows   float64 `json:"rows"`
	Chosen bool    `json:"chosen,omitempty"`
	Reason string  `json:"reason,omitempty"`
}

// OptimizerTraceEntry records one optimizer decision (rule pass or cost-based
// access path choice) with the alternatives that were considered.
type OptimizerTraceEntry struct {
	Pass       string            `json:"pass"`
	Rule       string            `json:"rule,omitempty"`
	Chosen     string            `json:"chosen,omitempty"`
	CostBefore float64           `json:"costBefore,omitempty"`
	CostAfter  float64           `json:"costAfter,omitempty"`
	Considered []PlanChoice      `json:"considered,omitempty"`
	Notes      string            `json:"notes,omitempty"`
	Details    map[string]string `json:"details,omitempty"`
}

// ExplainNode is one node of an explain tree.
//
// Explain output: text, JSON (Mongo-compatible-ish), tree view; optimizer trace
// with considered alternatives and cost numbers; index bounds; rejected plans.
// Plan stability: users can pin a plan hash or provide hints.
type ExplainNode struct {
	Operator      string            `json:"operator"`
	EstimatedRows float64           `json:"estimatedRows"`
	ActualRows    uint64            `json:"actualRows,omitempty"`
	Cost          float64           `json:"cost"`
	Details       map[string]string `json:"details,omitempty"`
	Children      []ExplainNode     `json:"children,omitempty"`
	// Index and Bounds carry the selected access path (index scans).
	Index  string `json:"index,omitempty"`
	Bounds string `json:"bounds,omitempty"`
	// Stats holds actual execution counters (root node when provided).
	Stats *ExplainStats `json:"stats,omitempty"`
}

// Explain is a complete explain result: plan tree, optimizer trace and plan hash.
type Explain struct {
	PlanHash string                `json:"planHash,omitempty"`
	Root     *ExplainNode          `json:"root"`
	Trace    []OptimizerTraceEntry `json:"optimizerTrace,omitempty"`
}

// PlanHash returns a stable short hash of the logical plan shape (used for plan
// pinning and cache diagnostics).
func PlanHash(p *LogicalPlan) string {
	if p == nil {
		return ""
	}
	sum := sha256.Sum256([]byte(p.ExplainString()))
	return hex.EncodeToString(sum[:8])
}

// BuildExplain builds an explain tree with estimated rows/cost from stats and
// optional actual execution counters and optimizer trace.
func BuildExplain(plan *LogicalPlan, stats StatsCatalog, actual *ExplainActual, trace []OptimizerTraceEntry) (*Explain, error) {
	if err := ValidatePlan(plan); err != nil {
		return nil, err
	}
	seen := make(map[*LogicalPlan]bool)
	root := buildExplainNode(plan, stats, seen)
	if actual != nil {
		root.ActualRows = actual.RowsReturned
		root.Stats = &ExplainStats{
			RowsExamined:    actual.RowsExamined,
			KeysExamined:    actual.KeysExamined,
			RowsReturned:    actual.RowsReturned,
			ExecutionTimeMS: actual.ExecutionTimeMS,
		}
	}
	return &Explain{Root: &root, Trace: append([]OptimizerTraceEntry(nil), trace...), PlanHash: PlanHash(plan)}, nil
}

func buildExplainNode(p *LogicalPlan, stats StatsCatalog, seen map[*LogicalPlan]bool) ExplainNode {
	n := ExplainNode{Operator: p.Kind.String(), Details: make(map[string]string)}
	if seen[p] {
		n.Details["cycle"] = "true"
		return n
	}
	seen[p] = true
	defer delete(seen, p)

	childRows, childCost := 0.0, 0.0
	for i := range p.Inputs {
		child := buildExplainNode(&p.Inputs[i], stats, seen)
		n.Children = append(n.Children, child)
		childRows += child.EstimatedRows
		childCost += child.Cost
	}
	if p.Input != nil {
		child := buildExplainNode(p.Input, stats, seen)
		n.Children = append(n.Children, child)
		childRows = child.EstimatedRows
		childCost = child.Cost
	}
	rows, cost := estimateExplainNode(p, stats, childRows, childCost)
	if len(p.Inputs) > 0 {
		rows = childRows
		cost = childCost
	}
	n.EstimatedRows = rows
	n.Cost = cost
	n.Index = p.Index
	n.Bounds = formatExplainBounds(p.IndexBounds)
	get := func(key, val string) {
		if val != "" {
			n.Details[key] = val
		}
	}
	get("collection", p.Collection)
	if len(p.Indexes) > 0 {
		get("indexes", strings.Join(p.Indexes, ","))
	}
	if p.PredicateExpr != nil {
		get("predicate", ExplainString(p.PredicateExpr))
	} else {
		get("predicate", p.Predicate)
	}
	get("spec", p.Spec)
	if p.GroupExpr != nil {
		get("group", ExplainString(p.GroupExpr))
	} else {
		get("group", p.Group)
	}
	if p.FieldExpr != nil {
		get("fieldExpr", ExplainString(p.FieldExpr))
	}
	get("field", p.Field)
	get("path", p.Path)
	get("keys", p.Keys)
	get("cmd", p.CmdName)
	if len(p.SortKeys) > 0 {
		parts := make([]string, len(p.SortKeys))
		for i, k := range p.SortKeys {
			dir := "1"
			if k.Descending {
				dir = "-1"
			}
			parts[i] = k.Path + ":" + dir
		}
		get("sort", strings.Join(parts, ","))
	}
	if len(p.Projection) > 0 {
		parts := make([]string, len(p.Projection))
		for i, f := range p.Projection {
			if f.Expr != nil {
				parts[i] = f.Path + "=" + ExplainString(f.Expr)
			} else {
				parts[i] = f.Path
			}
		}
		get("projection", strings.Join(parts, ","))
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
		get("aggs", strings.Join(parts, ","))
	}
	if p.Limit != 0 {
		get("limit", fmt.Sprintf("%d", p.Limit))
	}
	if p.Offset != 0 {
		get("offset", fmt.Sprintf("%d", p.Offset))
	}
	if p.K != 0 {
		get("k", fmt.Sprintf("%d", p.K))
	}
	get("query", p.Query)
	if p.Depth != 0 {
		get("depth", fmt.Sprintf("%d", p.Depth))
	}
	get("start", p.Start)
	get("rightCollection", p.RightCollection)
	get("localField", p.LocalField)
	get("foreignField", p.ForeignField)
	get("asField", p.AsField)
	if p.Join != nil && p.Join.Predicate != nil {
		get("joinPredicate", ExplainString(p.Join.Predicate))
	}
	if p.Search != nil {
		get("searchStage", p.Search.Stage)
		get("searchQuery", p.Search.Query)
		get("searchPath", p.Search.Path)
		if p.Search.Limit != 0 {
			get("searchLimit", fmt.Sprintf("%d", p.Search.Limit))
		}
		if p.Search.NumCandidates != 0 {
			get("numCandidates", fmt.Sprintf("%d", p.Search.NumCandidates))
		}
		if p.Search.Filter != nil {
			get("searchFilter", ExplainString(p.Search.Filter))
		}
	}
	if len(n.Details) == 0 {
		n.Details = nil
	}
	return n
}

func formatExplainBounds(b *IndexBounds) string {
	if b == nil || len(b.Fields) == 0 {
		return ""
	}
	parts := make([]string, 0, len(b.Fields))
	for _, f := range b.Fields {
		lo, hi := "-inf", "+inf"
		if f.HasLow {
			lo = formatExplainValue(f.Low)
		}
		if f.HasHigh {
			hi = formatExplainValue(f.High)
		}
		lbr, rbr := "[", "]"
		if f.HasLow && !f.LowInclusive {
			lbr = "("
		}
		if f.HasHigh && !f.HighInclusive {
			rbr = ")"
		}
		prefix := ""
		if f.Prefix {
			prefix = "prefix "
		}
		parts = append(parts, fmt.Sprintf("%s%s%s%s..%s%s", prefix, f.Field, lbr, lo, hi, rbr))
	}
	if b.Reverse {
		parts = append(parts, "reverse")
	}
	return strings.Join(parts, " ")
}

func formatExplainValue(v core.Value) string {
	return canonicalValueJSON(v)
}

func estimateExplainNode(p *LogicalPlan, stats StatsCatalog, childRows, childCost float64) (rows, cost float64) {
	docCount := func() float64 {
		if stats != nil {
			if cs, ok := stats.CollectionStats(p.Collection); ok && cs.DocCount > 0 {
				return float64(cs.DocCount)
			}
		}
		return 1000
	}
	switch p.Kind {
	case PlanScan:
		rows = docCount()
		cost = rows
	case PlanIndexScan:
		base := docCount()
		sel := 0.1
		if p.IndexBounds != nil {
			for _, f := range p.IndexBounds.Fields {
				if f.HasLow && f.HasHigh && core.EqualBSON(f.Low, f.High) {
					sel *= 0.05
				} else {
					sel *= 0.25
				}
			}
		}
		rows = math.Max(1, base*sel)
		if base == 0 {
			rows = 0
		}
		cost = rows*0.2 + 2
	case PlanIndexIntersect, PlanIndexUnion:
		rows = math.Max(1, docCount()*0.05)
		cost = rows*0.3 + float64(len(p.Indexes))*2
	case PlanFilter:
		rows = childRows * 0.3
		cost = childCost + childRows*0.1 + 1
	case PlanProject, PlanAddFields, PlanUnset, PlanReplaceRoot, PlanReplaceWith:
		rows = childRows
		cost = childCost + childRows*0.05
	case PlanLimit:
		rows = childRows
		if p.Limit > 0 {
			rows = math.Min(childRows, float64(p.Limit))
		}
		cost = childCost + 1
	case PlanTopK:
		rows = childRows
		if p.Limit > 0 {
			rows = math.Min(childRows, float64(p.Limit))
		}
		cost = childCost + childRows*0.05
	case PlanSkip:
		rows = math.Max(0, childRows-float64(p.Offset))
		cost = childCost + 1
	case PlanSort:
		rows = childRows
		cost = childCost + childRows*0.5
	case PlanAggregate:
		rows = math.Max(1, childRows*0.1)
		cost = childCost + childRows*0.5
	case PlanDistinct, PlanDistinctScan:
		rows = childRows * 0.5
		cost = childCost + childRows*0.1
	case PlanLookup, PlanWindow:
		rows = childRows * 0.5
		cost = childCost + childRows*2 + 10
	case PlanUnion:
		rows = childRows
		cost = childCost
	case PlanVectorSearch, PlanTextSearch, PlanGeoSearch:
		k := p.K
		if k <= 0 {
			k = 10
		}
		rows = float64(k)
		cost = float64(k) * 2
	case PlanTraverse:
		rows = math.Max(1, childRows*2)
		cost = childCost + rows*5
	case PlanMaterialize:
		rows = childRows
		cost = childCost + childRows
	case PlanCommand:
		rows = 1
		cost = 1
	case PlanChangeStream:
		rows = 0
		cost = 1
	case PlanCount:
		rows = 1
		cost = childCost + 1
	default:
		rows = childRows
		if rows == 0 {
			rows = 1
		}
		cost = childCost + rows
	}
	if math.IsNaN(rows) || rows < 0 {
		rows = 0
	}
	if math.IsNaN(cost) || cost < 0 {
		cost = 0
	}
	rows = math.Round(rows*1000) / 1000
	cost = math.Round(cost*1000) / 1000
	return rows, cost
}

// RenderText renders an explain tree as indented text. Each node prints its
// operator, estimated rows, cost and measured actual rows when present, plus
// its detail fields (sorted), index/bounds and actual stats inline, then its
// children.
func RenderText(root *ExplainNode) string {
	if root == nil {
		return ""
	}
	var b strings.Builder
	var walk func(n *ExplainNode, depth int)
	walk = func(n *ExplainNode, depth int) {
		fmt.Fprintf(&b, "%s%s (est rows %.0f, cost %.1f", strings.Repeat("  ", depth), n.Operator, n.EstimatedRows, n.Cost)
		if n.ActualRows != 0 || n.Stats != nil {
			fmt.Fprintf(&b, ", actual rows %d", n.ActualRows)
		}
		b.WriteByte(')')
		details := make(map[string]string, len(n.Details)+3)
		for k, v := range n.Details {
			details[k] = v
		}
		if n.Index != "" {
			if _, ok := details["index"]; !ok {
				details["index"] = n.Index
			}
		}
		if n.Bounds != "" {
			if _, ok := details["bounds"]; !ok {
				details["bounds"] = n.Bounds
			}
		}
		if n.Stats != nil {
			details["stats"] = fmt.Sprintf("rowsExamined=%d keysExamined=%d rowsReturned=%d timeMs=%.2f",
				n.Stats.RowsExamined, n.Stats.KeysExamined, n.Stats.RowsReturned, n.Stats.ExecutionTimeMS)
		}
		if len(details) > 0 {
			keys := make([]string, 0, len(details))
			for k := range details {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				fmt.Fprintf(&b, " %s=%s", k, details[k])
			}
		}
		b.WriteByte('\n')
		for i := range n.Children {
			walk(&n.Children[i], depth+1)
		}
	}
	walk(root, 0)
	return b.String()
}

// Text renders the full explain output (tree + optimizer trace).
func (e *Explain) Text() string {
	if e == nil {
		return ""
	}
	var b strings.Builder
	if e.PlanHash != "" {
		fmt.Fprintf(&b, "Plan hash: %s\n", e.PlanHash)
	}
	b.WriteString(RenderText(e.Root))
	if len(e.Trace) > 0 {
		b.WriteString("Optimizer trace:\n")
		b.WriteString(renderTraceText(e.Trace))
	}
	return b.String()
}

// RenderExplainText is a package-level alias for (*Explain).Text.
func RenderExplainText(e *Explain) string { return e.Text() }

func renderTraceText(trace []OptimizerTraceEntry) string {
	var b strings.Builder
	for _, t := range trace {
		head := t.Pass
		if t.Rule != "" {
			head += "/" + t.Rule
		}
		fmt.Fprintf(&b, "  [%s]", head)
		if t.Chosen != "" {
			fmt.Fprintf(&b, " chosen=%s", t.Chosen)
		}
		if t.CostBefore != 0 || t.CostAfter != 0 {
			fmt.Fprintf(&b, " cost=%.1f->%.1f", t.CostBefore, t.CostAfter)
		}
		if t.Notes != "" {
			fmt.Fprintf(&b, " notes=%s", t.Notes)
		}
		b.WriteByte('\n')
		for _, c := range t.Considered {
			fmt.Fprintf(&b, "    considered: %s (%s", c.Name, c.Kind)
			if c.Index != "" {
				fmt.Fprintf(&b, ", index %s", c.Index)
			}
			fmt.Fprintf(&b, ", cost %.1f, rows %.0f)", c.Cost, c.Rows)
			if c.Chosen {
				b.WriteString(" chosen")
			}
			if c.Reason != "" {
				fmt.Fprintf(&b, " reason=%s", c.Reason)
			}
			b.WriteByte('\n')
		}
		if len(t.Details) > 0 {
			keys := make([]string, 0, len(t.Details))
			for k := range t.Details {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				fmt.Fprintf(&b, "    %s=%s\n", k, t.Details[k])
			}
		}
	}
	return b.String()
}

// JSON renders the full explain result as deterministic JSON.
func (e *Explain) JSON() ([]byte, error) {
	if e == nil {
		return nil, core.Newf(core.KindValidation, "cannot render nil explain")
	}
	return json.Marshal(e)
}

// JSONIndented renders the explain result as indented JSON.
func (e *Explain) JSONIndented() ([]byte, error) {
	if e == nil {
		return nil, core.Newf(core.KindValidation, "cannot render nil explain")
	}
	return json.MarshalIndent(e, "", "  ")
}

// RenderExplainJSON is a package-level alias for (*Explain).JSON.
func RenderExplainJSON(e *Explain) ([]byte, error) { return e.JSON() }

// RenderNodeJSON renders just one explain node as JSON.
func RenderNodeJSON(n *ExplainNode) ([]byte, error) {
	if n == nil {
		return nil, core.Newf(core.KindValidation, "cannot render nil explain node")
	}
	return json.Marshal(n)
}
