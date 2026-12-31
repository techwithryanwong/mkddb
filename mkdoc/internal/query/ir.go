package query

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// ExprKind enumerates expression IR node kinds.
type ExprKind uint8

const (
	ExprLiteral ExprKind = iota
	ExprField
	ExprOther
)

// PlanExpr is scalar/expression IR. ExprOther keeps the skeleton flexible;
// replace it with a real expression tree (BinaryOp, Call, AggRef, ...) in M4.
type PlanExpr struct {
	Kind    ExprKind
	Literal core.Value
	Field   string
	Expr    string
}

// PlanKind enumerates logical plan node kinds.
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

// LogicalPlan is the protocol-agnostic logical plan IR. A planner turns it into
// an executable physical plan (executor.go).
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
}
