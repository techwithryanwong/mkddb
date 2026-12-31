package query

import (
	"reflect"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func irInt(n int32) core.Value  { return core.Value{Kind: core.KindInt32, Int32: n} }
func irStr(s string) core.Value { return core.Value{Kind: core.KindString, Str: s} }

func irSampleExpr() Expr {
	// cond($gt($a, {"$add": ["$b", 1]}), [1, "x"], let(x = $c in map($d as y => $y)))
	return Cond{
		If: BinaryOp{
			Op:   ">",
			Left: FieldPath{Path: "a"},
			Right: Call{
				Name: "$add",
				Args: []Expr{FieldPath{Path: "b"}, Literal{Value: irInt(1)}},
			},
		},
		Then: ArrayExpr{Elements: []Expr{
			Literal{Value: irInt(1)},
			Literal{Value: irStr("x")},
		}},
		Else: Let{
			Vars: []LetVar{{Name: "x", Value: FieldPath{Path: "c"}}},
			In:   Map{Input: FieldPath{Path: "d"}, As: "y", In: Variable{Name: "y"}},
		},
	}
}

func TestExprKindsAndConstructors(t *testing.T) {
	cases := []struct {
		e    Expr
		kind ExprKind
		name string
	}{
		{Literal{Value: irInt(1)}, ExprLiteral, "literal"},
		{&Literal{Value: irInt(1)}, ExprLiteral, "literal"},
		{FieldPath{Path: "a.b"}, ExprField, "field"},
		{Variable{Name: "ROOT"}, ExprVariable, "variable"},
		{BinaryOp{Op: "+", Left: Literal{Value: irInt(1)}, Right: Literal{Value: irInt(2)}}, ExprBinaryOp, "binary"},
		{UnaryOp{Op: "-", Operand: Literal{Value: irInt(1)}}, ExprUnaryOp, "unary"},
		{Call{Name: "$add"}, ExprCall, "call"},
		{AggRef{Name: "$sum"}, ExprAggRef, "aggRef"},
		{Cond{If: Literal{Value: irInt(1)}, Then: Literal{Value: irInt(1)}, Else: Literal{Value: irInt(1)}}, ExprCond, "cond"},
		{Switch{Branches: []SwitchBranch{{Case: Literal{Value: irInt(1)}, Then: Literal{Value: irInt(1)}}}}, ExprSwitch, "switch"},
		{IfNull{Args: []Expr{Literal{Value: irInt(1)}}}, ExprIfNull, "ifNull"},
		{Let{Vars: []LetVar{{Name: "a", Value: Literal{Value: irInt(1)}}}, In: Literal{Value: irInt(1)}}, ExprLet, "let"},
		{ArrayExpr{}, ExprArray, "array"},
		{ObjectExpr{}, ExprObject, "object"},
		{Map{Input: Literal{Value: irInt(1)}, In: Literal{Value: irInt(1)}}, ExprMap, "map"},
		{Filter{Input: Literal{Value: irInt(1)}, Cond: Literal{Value: irInt(1)}}, ExprFilter, "filter"},
		{Reduce{Input: Literal{Value: irInt(1)}, Initial: Literal{Value: irInt(1)}, In: Literal{Value: irInt(1)}}, ExprReduce, "reduce"},
	}
	seen := map[string]bool{}
	for i, tc := range cases {
		if got := tc.e.Kind(); got != tc.kind {
			t.Errorf("case %d Kind()=%v want %v", i, got, tc.kind)
		}
		if got := tc.kind.String(); got != tc.name {
			t.Errorf("case %d kind.String()=%q want %q", i, got, tc.name)
		}
		seen[tc.name] = true
	}
	if len(seen) != len(cases)-1 { // Literal appears twice
		t.Fatalf("kind names not distinct: %v", seen)
	}
	// Constructors produce equivalent value-form nodes.
	if got := NewLiteral(irStr("x")); got.Kind() != ExprLiteral || got.Value.Str != "x" {
		t.Fatalf("NewLiteral = %+v", got)
	}
	// NewLiteral clones its input value.
	arr := []core.Value{irInt(1)}
	v := core.Value{Kind: core.KindArray, Array: arr}
	lit := NewLiteral(v)
	arr[0] = irInt(99)
	if lit.Value.Array[0].Int32 != 1 {
		t.Fatal("NewLiteral did not clone value")
	}
	if got := NewBinary("+", NewLiteral(irInt(1)), NewLiteral(irInt(2))); got.Op != "+" || got.Kind() != ExprBinaryOp {
		t.Fatalf("NewBinary = %+v", got)
	}
	if got := NewCall("$add", NewLiteral(irInt(1))); got.Name != "$add" || len(got.Args) != 1 {
		t.Fatalf("NewCall = %+v", got)
	}
	if got := NewAggRef("$sum", NewFieldPath("a")); got.Name != "$sum" || len(got.Args) != 1 {
		t.Fatalf("NewAggRef = %+v", got)
	}
	if got := NewCond(NewLiteral(irInt(1)), NewLiteral(irInt(2)), NewLiteral(irInt(3))); got.Kind() != ExprCond {
		t.Fatalf("NewCond = %+v", got)
	}
	if got := NewIfNull(NewLiteral(irInt(1)), NewLiteral(irInt(2))); len(got.Args) != 2 {
		t.Fatalf("NewIfNull = %+v", got)
	}
	if got := NewArray(NewLiteral(irInt(1))); len(got.Elements) != 1 {
		t.Fatalf("NewArray = %+v", got)
	}
	if got := NewObject(ObjectField{Key: "a", Value: NewLiteral(irInt(1))}); len(got.Fields) != 1 {
		t.Fatalf("NewObject = %+v", got)
	}
	if got := NewFieldPath("a.b"); got.Path != "a.b" {
		t.Fatalf("NewFieldPath = %+v", got)
	}
	if got := NewVariable("CURRENT"); got.Name != "CURRENT" {
		t.Fatalf("NewVariable = %+v", got)
	}
	if got := NewUnary("-", NewLiteral(irInt(1))); got.Op != "-" {
		t.Fatalf("NewUnary = %+v", got)
	}
}

func TestWalkOrderAndSkip(t *testing.T) {
	e := BinaryOp{
		Op:   "+",
		Left: Call{Name: "$add", Args: []Expr{FieldPath{Path: "a"}, Literal{Value: irInt(1)}}},
		Right: Cond{
			If:   FieldPath{Path: "b"},
			Then: Literal{Value: irInt(2)},
			Else: ArrayExpr{Elements: []Expr{Literal{Value: irInt(3)}}},
		},
	}
	var visits []ExprKind
	Walk(e, func(n Expr) bool {
		visits = append(visits, n.Kind())
		return true
	})
	want := []ExprKind{
		ExprBinaryOp, ExprCall, ExprField, ExprLiteral,
		ExprCond, ExprField, ExprLiteral, ExprArray, ExprLiteral,
	}
	if len(visits) != len(want) {
		t.Fatalf("walk visits=%v want %v", visits, want)
	}
	for i := range want {
		if visits[i] != want[i] {
			t.Fatalf("visit %d = %v want %v (all=%v)", i, visits[i], want[i], visits)
		}
	}
	// Skip the Call subtree when returning false.
	var skipped []ExprKind
	Walk(e, func(n Expr) bool {
		skipped = append(skipped, n.Kind())
		if n.Kind() == ExprCall {
			return false
		}
		return true
	})
	wantSkipped := []ExprKind{
		ExprBinaryOp, ExprCall, ExprCond, ExprField, ExprLiteral, ExprArray, ExprLiteral,
	}
	if len(skipped) != len(wantSkipped) {
		t.Fatalf("skip visits=%v want %v", skipped, wantSkipped)
	}
	for i := range wantSkipped {
		if skipped[i] != wantSkipped[i] {
			t.Fatalf("skip visit %d = %v want %v", i, skipped[i], wantSkipped[i])
		}
	}
	// Nil and typed-nil nodes are safely ignored.
	var nilExpr Expr
	Walk(nilExpr, func(Expr) bool { t.Fatal("nil visited"); return true })
	var typedNil *Literal
	Walk(typedNil, func(Expr) bool { t.Fatal("typed nil visited"); return true })
	// Walk on every node type covers children (smoke test all).
	all := []Expr{
		UnaryOp{Op: "-", Operand: Literal{Value: irInt(1)}},
		AggRef{Name: "$sum", Args: []Expr{FieldPath{Path: "a"}}},
		Switch{Branches: []SwitchBranch{{Case: FieldPath{Path: "a"}, Then: Literal{Value: irInt(1)}}}, Default: Literal{Value: irInt(2)}},
		IfNull{Args: []Expr{FieldPath{Path: "a"}, Literal{Value: irInt(2)}}},
		Let{Vars: []LetVar{{Name: "x", Value: FieldPath{Path: "a"}}}, In: Variable{Name: "x"}},
		ObjectExpr{Fields: []ObjectField{{Key: "k", Value: FieldPath{Path: "a"}}}},
		Filter{Input: FieldPath{Path: "a"}, Cond: FieldPath{Path: "b"}},
		Reduce{Input: FieldPath{Path: "a"}, Initial: Literal{Value: irInt(0)}, In: Variable{Name: "acc"}},
	}
	minVisits := []int{2, 2, 4, 3, 3, 2, 3, 4}
	for i, ex := range all {
		count := 0
		Walk(ex, func(Expr) bool { count++; return true })
		if count != minVisits[i] {
			t.Errorf("node %T walk count=%d want %d", ex, count, minVisits[i])
		}
	}
}

func TestDeepCopyExpr(t *testing.T) {
	docLit := &Literal{Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
		{Key: "a", Value: core.Value{Kind: core.KindArray, Array: []core.Value{irInt(1)}}},
	}}}
	orig := Call{
		Name: "$f",
		Args: []Expr{
			docLit,
			docLit, // shared pointer through the tree
			UnaryOp{Op: "-", Operand: FieldPath{Path: "x"}},
			Switch{
				Branches: []SwitchBranch{{Case: FieldPath{Path: "y"}, Then: Literal{Value: irInt(2)}}},
				Default:  Literal{Value: irStr("d")},
			},
			ObjectExpr{Fields: []ObjectField{{Key: "k", Value: FieldPath{Path: "z"}}}},
			Filter{Input: FieldPath{Path: "i"}, As: "e", Cond: BinaryOp{Op: "==", Left: Variable{Name: "e"}, Right: Literal{Value: irInt(1)}}},
			Reduce{Input: FieldPath{Path: "arr"}, Initial: Literal{Value: irInt(0)}, As: "v", In: Variable{Name: "v"}},
			Let{Vars: []LetVar{{Name: "v", Value: FieldPath{Path: "p"}}}, In: Variable{Name: "v"}},
			AggRef{Name: "$sum", Args: []Expr{FieldPath{Path: "q"}}, Distinct: true},
			ArrayExpr{Elements: []Expr{Literal{Value: irInt(3)}}},
		},
	}
	cp := DeepCopy(orig).(Call)
	if !reflect.DeepEqual(orig, cp) {
		t.Fatalf("DeepCopy not deep-equal:\norig=%#v\ncopy=%#v", orig, cp)
	}
	if ExplainString(orig) != ExplainString(cp) {
		t.Fatalf("DeepCopy explain mismatch: %q vs %q", ExplainString(orig), ExplainString(cp))
	}
	// Mutating the original nested Value must not affect the copy.
	docLit.Value.Doc[0].Value.Array[0] = irInt(99)
	cpLit := cp.Args[0].(*Literal) // pointer-ness is preserved
	if cpLit.Value.Doc[0].Value.Array[0].Int32 != 1 {
		t.Fatal("DeepCopy aliased nested literal value")
	}
	// Slices/structures are independent: mutate original Switch branch case via
	// its pointer form? The value slice is embedded in interface; reconstruct.
	cpSwitch := cp.Args[3].(Switch)
	if cpSwitch.Branches[0].Case.(FieldPath).Path != "y" {
		t.Fatal("copy switch branch corrupted")
	}
	// Nil and typed-nil behavior.
	if DeepCopy(nil) != nil {
		t.Fatal("DeepCopy(nil) != nil")
	}
	var typedNil *Literal
	if DeepCopy(typedNil) != nil {
		t.Fatal("DeepCopy(typed nil pointer) != nil")
	}
	// Value-form stays value-form; pointer-form stays pointer-form.
	vc := DeepCopy(Literal{Value: irInt(1)})
	if _, ok := vc.(Literal); !ok {
		t.Fatalf("value literal copy type = %T", vc)
	}
	pc := DeepCopy(&Literal{Value: irInt(1)})
	if _, ok := pc.(*Literal); !ok {
		t.Fatalf("pointer literal copy type = %T", pc)
	}
	// Deep copy of Switch slice independence.
	sw := Switch{Branches: []SwitchBranch{{Case: Literal{Value: irInt(1)}, Then: Literal{Value: irInt(2)}}}, Default: Literal{Value: irInt(3)}}
	swc := DeepCopy(sw).(Switch)
	sw.Branches[0].Then = Literal{Value: irInt(77)}
	if swc.Branches[0].Then.(Literal).Value.Int32 != 2 {
		t.Fatal("DeepCopy Switch aliased branch slice")
	}
	// stay silent about unused imports
	_ = strings.Builder{}
}

func TestExplainStringSnapshots(t *testing.T) {
	cases := []struct {
		e    Expr
		want string
	}{
		{nil, "nil"},
		{Literal{Value: irInt(5)}, "5"},
		{Literal{Value: irStr("hi")}, `"hi"`},
		{Literal{Value: core.Value{Kind: core.KindNull}}, "null"},
		{Literal{Value: core.Value{Kind: core.KindBool, Bool: true}}, "true"},
		{Literal{Value: core.Value{Kind: core.KindArray, Array: []core.Value{irInt(1), irStr("x")}}}, `[1, "x"]`},
		{Literal{Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "a", Value: irInt(1)}}}}, `{"a": 1}`},
		{FieldPath{Path: "a.b"}, "$a.b"},
		{Variable{Name: "ROOT"}, "$$ROOT"},
		{BinaryOp{Op: "+", Left: FieldPath{Path: "a"}, Right: Literal{Value: irInt(1)}}, "($a + 1)"},
		{UnaryOp{Op: "$not", Operand: FieldPath{Path: "a"}}, "($not $a)"},
		{Call{Name: "$add", Args: []Expr{FieldPath{Path: "a"}, Literal{Value: irInt(1)}}}, "$add($a, 1)"},
		{AggRef{Name: "$sum", Args: []Expr{FieldPath{Path: "a"}}}, "$sum($a)"},
		{AggRef{Name: "$sum", Args: []Expr{FieldPath{Path: "a"}}, Distinct: true}, "$sum(distinct $a)"},
		{Cond{If: FieldPath{Path: "c"}, Then: Literal{Value: irInt(1)}, Else: Literal{Value: irInt(2)}}, "cond($c, 1, 2)"},
		{Switch{Branches: []SwitchBranch{{Case: FieldPath{Path: "a"}, Then: Literal{Value: irInt(1)}}}, Default: Literal{Value: irInt(2)}}, "switch(case $a => 1; default => 2)"},
		{IfNull{Args: []Expr{FieldPath{Path: "a"}, Literal{Value: core.Value{Kind: core.KindNull}}}}, "ifNull($a, null)"},
		{Let{Vars: []LetVar{{Name: "x", Value: FieldPath{Path: "a"}}}, In: BinaryOp{Op: "+", Left: Variable{Name: "x"}, Right: Literal{Value: irInt(1)}}}, "let(x = $a in ($$x + 1))"},
		{ArrayExpr{Elements: []Expr{Literal{Value: irInt(1)}, Literal{Value: irInt(2)}}}, "[1, 2]"},
		{ObjectExpr{Fields: []ObjectField{{Key: "a", Value: Literal{Value: irInt(1)}}}}, `{"a": 1}`},
		{Map{Input: FieldPath{Path: "arr"}, As: "x", In: Variable{Name: "x"}}, "map($arr as x => $$x)"},
		{Filter{Input: FieldPath{Path: "arr"}, As: "x", Cond: Variable{Name: "x"}}, "filter($arr as x where $$x)"},
		{Reduce{Input: FieldPath{Path: "arr"}, Initial: Literal{Value: irInt(0)}, As: "v", In: Variable{Name: "v"}}, "reduce($arr, 0 as v => $$v)"},
	}
	for i, c := range cases {
		if got := ExplainString(c.e); got != c.want {
			t.Errorf("ExplainString case %d = %q want %q", i, got, c.want)
		}
	}
	// Deterministic on complex trees.
	e := irSampleExpr()
	if a, b := ExplainString(e), ExplainString(DeepCopy(e)); a != b {
		t.Fatalf("ExplainString not deterministic: %q vs %q", a, b)
	}
	if !strings.Contains(ExplainString(e), "cond(") {
		t.Fatalf("complex explain missing cond: %s", ExplainString(e))
	}
}

func TestValidateExpr(t *testing.T) {
	if err := ValidateExpr(irSampleExpr()); err != nil {
		t.Fatalf("sample expr invalid: %v", err)
	}
	// Every node type valid minimal construction.
	valid := []Expr{
		Literal{Value: irInt(1)},
		&Literal{Value: irInt(1)},
		FieldPath{Path: "a.b"},
		Variable{Name: "ROOT"},
		BinaryOp{Op: "+", Left: Literal{Value: irInt(1)}, Right: Literal{Value: irInt(2)}},
		UnaryOp{Op: "-", Operand: Literal{Value: irInt(1)}},
		Call{Name: "$add", Args: []Expr{Literal{Value: irInt(1)}}},
		AggRef{Name: "$sum", Args: []Expr{FieldPath{Path: "a"}}},
		Cond{If: Literal{Value: irInt(1)}, Then: Literal{Value: irInt(2)}, Else: Literal{Value: irInt(3)}},
		Switch{Branches: []SwitchBranch{{Case: Literal{Value: irInt(1)}, Then: Literal{Value: irInt(2)}}}},
		IfNull{Args: []Expr{Literal{Value: irInt(1)}}},
		Let{Vars: []LetVar{{Name: "x", Value: Literal{Value: irInt(1)}}}, In: Variable{Name: "x"}},
		ArrayExpr{Elements: []Expr{Literal{Value: irInt(1)}}},
		ObjectExpr{Fields: []ObjectField{{Key: "k", Value: Literal{Value: irInt(1)}}}},
		Map{Input: FieldPath{Path: "a"}, In: Variable{Name: "x"}},
		Filter{Input: FieldPath{Path: "a"}, Cond: Literal{Value: core.Value{Kind: core.KindBool, Bool: true}}},
		Reduce{Input: FieldPath{Path: "a"}, Initial: Literal{Value: irInt(0)}, In: Variable{Name: "v"}},
	}
	for i, e := range valid {
		if err := ValidateExpr(e); err != nil {
			t.Errorf("valid expr %d (%T) rejected: %v", i, e, err)
		}
	}
	invalid := []Expr{
		nil,
		(*Literal)(nil),
		FieldPath{Path: ""},
		FieldPath{Path: "a..b"},
		FieldPath{Path: "a.$**"},
		FieldPath{Path: "a.$"},
		Variable{Name: ""},
		BinaryOp{Op: "", Left: Literal{Value: irInt(1)}, Right: Literal{Value: irInt(1)}},
		BinaryOp{Op: "+", Left: nil, Right: Literal{Value: irInt(1)}},
		UnaryOp{Op: " ", Operand: Literal{Value: irInt(1)}},
		UnaryOp{Op: "-", Operand: nil},
		Call{Name: ""},
		Call{Name: "$f", Args: []Expr{nil}},
		AggRef{Name: ""},
		AggRef{Name: "$sum", Args: []Expr{nil}},
		Cond{If: nil, Then: Literal{Value: irInt(1)}, Else: Literal{Value: irInt(1)}},
		Cond{If: Literal{Value: irInt(1)}, Then: nil, Else: Literal{Value: irInt(1)}},
		Cond{If: Literal{Value: irInt(1)}, Then: Literal{Value: irInt(1)}, Else: nil},
		Switch{Branches: nil},
		Switch{Branches: []SwitchBranch{{Case: nil, Then: Literal{Value: irInt(1)}}}},
		Switch{Branches: []SwitchBranch{{Case: Literal{Value: irInt(1)}, Then: nil}}},
		IfNull{Args: nil},
		IfNull{Args: []Expr{nil}},
		Let{Vars: nil, In: Literal{Value: irInt(1)}},
		Let{Vars: []LetVar{{Name: "", Value: Literal{Value: irInt(1)}}}, In: Literal{Value: irInt(1)}},
		Let{Vars: []LetVar{{Name: "x", Value: Literal{Value: irInt(1)}}, {Name: "x", Value: Literal{Value: irInt(1)}}}, In: Literal{Value: irInt(1)}},
		Let{Vars: []LetVar{{Name: "x", Value: nil}}, In: Literal{Value: irInt(1)}},
		Let{Vars: []LetVar{{Name: "x", Value: Literal{Value: irInt(1)}}}, In: nil},
		ArrayExpr{Elements: []Expr{nil}},
		ObjectExpr{Fields: []ObjectField{{Key: "a\x00b", Value: Literal{Value: irInt(1)}}}},
		ObjectExpr{Fields: []ObjectField{{Key: "k", Value: Literal{Value: irInt(1)}}, {Key: "k", Value: Literal{Value: irInt(1)}}}},
		ObjectExpr{Fields: []ObjectField{{Key: "k", Value: nil}}},
		Map{Input: nil, In: Literal{Value: irInt(1)}},
		Map{Input: Literal{Value: irInt(1)}, In: nil},
		Filter{Input: nil, Cond: Literal{Value: irInt(1)}},
		Filter{Input: Literal{Value: irInt(1)}, Cond: nil},
		Reduce{Input: nil, Initial: Literal{Value: irInt(0)}, In: Literal{Value: irInt(1)}},
		Reduce{Input: Literal{Value: irInt(1)}, Initial: nil, In: Literal{Value: irInt(1)}},
		Reduce{Input: Literal{Value: irInt(1)}, Initial: Literal{Value: irInt(0)}, In: nil},
	}
	for i, e := range invalid {
		err := ValidateExpr(e)
		if err == nil {
			t.Errorf("invalid expr %d (%T) accepted: %#v", i, e, e)
			continue
		}
		if !core.IsKind(err, core.KindValidation) {
			t.Errorf("invalid expr %d kind=%v want validation: %v", i, core.KindOf(err), err)
		}
	}
}

func TestPlanConstructorsWalkExplainAndValidate(t *testing.T) {
	scan := NewScanPlan("users")
	bounds := &IndexBounds{Fields: []IndexBound{{Field: "age", Low: irInt(18), HasLow: true, LowInclusive: true, High: irInt(30), HasHigh: true, HighInclusive: true}}}
	idx := NewIndexScanPlan("users", "age_1", bounds)
	filter := NewFilterPlan(scan, BinaryOp{Op: ">=", Left: FieldPath{Path: "age"}, Right: Literal{Value: irInt(18)}})
	proj := NewProjectPlan(filter, []ProjectField{{Path: "name", Include: true}, {Expr: BinaryOp{Op: "+", Left: FieldPath{Path: "a"}, Right: Literal{Value: irInt(1)}}}})
	sortPlan := NewSortPlan(proj, []SortField{{Path: "name", Descending: true}})
	topK := NewTopKPlan(sortPlan, []SortField{{Path: "name"}}, 5)
	agg := NewAggregatePlan(scan, FieldPath{Path: "status"}, []AggSpec{{Name: "$sum", Expr: FieldPath{Path: "amount"}}, {Name: "$push", Args: []Expr{FieldPath{Path: "id"}}}})
	distinct := NewDistinctPlan(scan, FieldPath{Path: "email"})
	unwind := NewUnwindPlan(scan, "items")
	lookup := NewLookupPlan(scan, "orders", "user_id", "_id", "orders")
	union := NewUnionPlan(scan, idx)
	materialize := NewMaterializePlan(union)
	cmd := NewCommandPlan("ping", core.Document{{Key: "x", Value: irInt(1)}})
	limit := NewLimitPlan(sortPlan, 10)
	skip := NewSkipPlan(sortPlan, 2)
	ice := NewIndexIntersectPlan("users", []string{"a_1", "b_1"})
	icu := NewIndexUnionPlan("users", []string{"a_1", "b_1"})

	plans := []LogicalPlan{
		scan, idx, filter, proj, sortPlan, topK, agg, distinct, unwind, lookup,
		union, materialize, cmd, limit, skip, ice, icu,
	}
	if scan.Kind != PlanScan || scan.Collection != "users" {
		t.Fatalf("scan = %+v", scan)
	}
	if idx.Kind != PlanIndexScan || idx.Index != "age_1" || idx.IndexBounds != bounds {
		t.Fatalf("idx = %+v", idx)
	}
	if filter.Kind != PlanFilter || filter.Input == nil || filter.PredicateExpr == nil {
		t.Fatalf("filter = %+v", filter)
	}
	if proj.Kind != PlanProject || len(proj.Projection) != 2 {
		t.Fatalf("proj = %+v", proj)
	}
	if sortPlan.Keys != "" || sortPlan.Kind != PlanSort {
		t.Fatalf("sortKind = %+v", sortPlan)
	}
	if topK.Limit != 5 {
		t.Fatalf("topk limit=%d", topK.Limit)
	}
	if agg.GroupExpr == nil || len(agg.AggregateSpecs) != 2 {
		t.Fatalf("agg = %+v", agg)
	}
	if distinct.FieldExpr == nil {
		t.Fatal("distinct missing FieldExpr")
	}
	if unwind.Path != "items" {
		t.Fatalf("unwind path=%q", unwind.Path)
	}
	if lookup.RightCollection != "orders" || lookup.Join == nil || lookup.Join.RightCollection != "orders" {
		t.Fatalf("lookup = %+v", lookup)
	}
	if len(union.Inputs) != 2 || materialize.Input == nil {
		t.Fatalf("union/materialize wrong")
	}
	if cmd.CmdName != "ping" || cmd.Command == nil || len(cmd.Command.Args) != 1 {
		t.Fatalf("cmd = %+v", cmd)
	}
	if limit.Limit != 10 || skip.Offset != 2 {
		t.Fatalf("limit/skip = %+v / %+v", limit, skip)
	}
	for i := range plans {
		if err := ValidatePlan(&plans[i]); err != nil {
			t.Errorf("constructor plan %d (%s) invalid: %v", i, plans[i].Kind, err)
		}
	}
	// Expression explain in plan output.
	ex := filter.ExplainString()
	if !strings.Contains(ex, "Filter") || !strings.Contains(ex, "Scan collection=users") || !strings.Contains(ex, "($age >= 18)") {
		t.Fatalf("plan ExplainString:\n%s", ex)
	}
	if strings.TrimSpace(ExplainPlan(nil)) != "<nil>" {
		t.Fatalf("nil plan explain = %q", ExplainPlan(nil))
	}
	if ExplainString(proj.PredicateExpr) != "nil" {
		t.Fatal("nil predicate explain")
	}

	// WalkPlan order: parent, Input subtree, then Inputs.
	var kinds []PlanKind
	u := union
	root := LogicalPlan{Kind: PlanMaterialize, Input: &u}
	WalkPlan(&root, func(p *LogicalPlan) bool {
		kinds = append(kinds, p.Kind)
		return true
	})
	wantKinds := []PlanKind{PlanMaterialize, PlanUnion, PlanScan, PlanIndexScan}
	if len(kinds) != len(wantKinds) {
		t.Fatalf("plan walk kinds=%v want %v", kinds, wantKinds)
	}
	for i := range wantKinds {
		if kinds[i] != wantKinds[i] {
			t.Fatalf("plan walk %d=%v want %v", i, kinds[i], wantKinds[i])
		}
	}
	// Skip children when callback returns false.
	count := 0
	WalkPlan(&root, func(p *LogicalPlan) bool { count++; return p.Kind != PlanUnion })
	if count != 2 {
		t.Fatalf("WalkPlan skip count=%d want 2", count)
	}

	// Explain of union inputs includes both indented children.
	ex = materialize.ExplainString()
	if !strings.Contains(ex, "Materialize") || !strings.Contains(ex, "Union") || !strings.Contains(ex, "Scan collection=users") || !strings.Contains(ex, "IndexScan collection=users index=age_1") {
		t.Fatalf("materialize explain:\n%s", ex)
	}
	// Cycle guard in ExplainString.
	cyc := &LogicalPlan{Kind: PlanMaterialize}
	cyc.Input = cyc
	if !strings.Contains(cyc.ExplainString(), "<cycle>") {
		t.Fatalf("cycle explain did not guard: %s", cyc.ExplainString())
	}
	// Explain of lookup/command/search fields.
	lookup.Search = &SearchSpec{Stage: "$vectorSearch", Query: "q", Path: "vec", Limit: 3, NumCandidates: 20, Filter: FieldPath{Path: "x"}, Vector: []float64{1, 2}}
	lookup.ChangeStream = &ChangeStreamSpec{FullDocument: "updateLookup", FullDocumentBeforeChange: "whenAvailable"}
	ex = lookup.ExplainString()
	for _, want := range []string{"searchStage=$vectorSearch", "numCandidates=20", "fullDocument=updateLookup"} {
		if !strings.Contains(ex, want) {
			t.Errorf("lookup explain missing %q:\n%s", want, ex)
		}
	}
	if err := ValidatePlan(&lookup); err != nil {
		t.Fatalf("lookup with typed specs invalid: %v", err)
	}

	// PlanKind names and validity.
	seenNames := map[string]PlanKind{}
	for k := PlanKind(0); k <= PlanCount; k++ {
		name := k.String()
		if name == "" || strings.HasPrefix(name, "PlanKind(") {
			t.Errorf("known plan kind %d has bad String %q", k, name)
		}
		if prev, dup := seenNames[name]; dup {
			t.Errorf("duplicate plan kind name %q for %d and %d", name, prev, k)
		}
		seenNames[name] = k
		if !k.Valid() {
			t.Errorf("known plan kind %d marked invalid", k)
		}
	}
	if PlanKind(250).Valid() {
		t.Fatal("PlanKind(250) marked valid")
	}
	if got := PlanKind(250).String(); got != "PlanKind(250)" {
		t.Fatalf("unknown kind String = %q", got)
	}

	// Invalid plans.
	invalid := []*LogicalPlan{
		nil,
		{Kind: PlanKind(250)},
		{Kind: PlanScan},
		{Kind: PlanIndexScan, Collection: "c"},
		{Kind: PlanIndexIntersect, Collection: "c"},
		{Kind: PlanIndexUnion, Collection: "c"},
		{Kind: PlanUnion},
		{Kind: PlanFilter, Input: &scan},
		{Kind: PlanFilter, Predicate: "{}"},
		{Kind: PlanFilter, Input: &scan, PredicateExpr: BinaryOp{Op: ""}},
		{Kind: PlanProject, Input: &scan},
		{Kind: PlanProject, Spec: "{}"},
		{Kind: PlanSort, Input: &scan},
		{Kind: PlanTopK, Input: &scan},
		{Kind: PlanTopK, Keys: `{"a":1}`},
		{Kind: PlanAggregate},
		{Kind: PlanDistinct},
		{Kind: PlanLookup, Input: &scan},
		{Kind: PlanLookup, RightCollection: "r"},
		{Kind: PlanCommand},
		{Kind: PlanFilter, Input: &scan, PredicateExpr: FieldPath{Path: ""}},
		{Kind: PlanSort, Input: &scan, SortKeys: []SortField{{Path: "a..b"}}},
		{Kind: PlanProject, Input: &scan, Projection: []ProjectField{{Path: "a..b"}}},
		{Kind: PlanProject, Input: &scan, Projection: []ProjectField{{Expr: FieldPath{Path: ""}}}},
		{Kind: PlanMaterialize},
	}
	for i, p := range invalid {
		err := ValidatePlan(p)
		if err == nil {
			t.Errorf("invalid plan %d (%+v) accepted", i, p)
			continue
		}
		if !core.IsKind(err, core.KindValidation) {
			t.Errorf("invalid plan %d kind=%v want validation: %v", i, core.KindOf(err), err)
		}
	}
	// Cycle detection in ValidatePlan.
	cyc2 := &LogicalPlan{Kind: PlanMaterialize, Input: &scan}
	cyc2.Input = cyc2
	if err := ValidatePlan(cyc2); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("cyclic plan err=%v want validation", err)
	}
	// Cycle through Inputs values + Input pointer.
	cyc3 := LogicalPlan{Kind: PlanUnion}
	cyc3.Inputs = []LogicalPlan{{Kind: PlanMaterialize, Input: &cyc3}}
	if err := ValidatePlan(&cyc3); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("cyclic Inputs plan err=%v want validation", err)
	}
}

func logicalPtr(p LogicalPlan) LogicalPlan { return p }

func TestDeepCopyLogicalPlan(t *testing.T) {
	scan := NewScanPlan("users")
	scan.Indexes = []string{"a", "b"}
	scan.Aggs = []string{"$sum"}
	scan.ResumeToken = []byte{1, 2, 3}
	lit := &Literal{Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "x", Value: irInt(1)}}}}
	scan.PredicateExpr = BinaryOp{Op: "=", Left: FieldPath{Path: "a"}, Right: lit}
	scan.Projection = []ProjectField{{Path: "a", Expr: FieldPath{Path: "a"}, Include: true}, {Expr: callForTest()}}
	scan.SortKeys = []SortField{{Path: "a", Descending: true}}
	scan.GroupExpr = FieldPath{Path: "g"}
	scan.AggregateSpecs = []AggSpec{{Name: "$sum", Args: []Expr{FieldPath{Path: "a"}}, Expr: BinaryOp{Op: "+", Left: FieldPath{Path: "a"}, Right: Literal{Value: irInt(1)}}, Distinct: true}}
	scan.FieldExpr = FieldPath{Path: "f"}
	scan.IndexBounds = &IndexBounds{
		Reverse: true,
		Fields:  []IndexBound{{Field: "a", Low: core.Value{Kind: core.KindArray, Array: []core.Value{irInt(1)}}, HasLow: true, High: irInt(9), HasHigh: true, HighInclusive: true}},
	}
	scan.Join = &JoinSpec{
		RightCollection: "orders", LocalField: "id", ForeignField: "user_id", AsField: "orders",
		Pipeline:  []PipelineStage{{Kind: StageMatch, Name: "$match"}},
		Predicate: FieldPath{Path: "ok"},
	}
	scan.Search = &SearchSpec{Stage: "$search", Query: "q", Path: "text", Limit: 3, NumCandidates: 5, Filter: FieldPath{Path: "f"}, Vector: []float64{1, 2}}
	tm := uint64(12345)
	scan.ChangeStream = &ChangeStreamSpec{
		FullDocument: "updateLookup", FullDocumentBeforeChange: "whenAvailable",
		ResumeAfter: []byte{9}, StartAfter: []byte{8}, StartAtOperationTime: &tm,
		Pipeline: []PipelineStage{{Kind: StageProject, Name: "$project"}},
	}
	scan.Command = &CommandSpec{CmdName: "ping", Args: core.Document{{Key: "x", Value: irInt(1)}}}
	scan.Input = &LogicalPlan{Kind: PlanFilter, Input: &LogicalPlan{Kind: PlanScan, Collection: "inner"}, Predicate: "{}"}
	scan.Inputs = []LogicalPlan{NewUnionChild("u1"), NewUnionChild("u2")}

	cp := scan.DeepCopy()
	if cp == nil || cp == &scan {
		t.Fatal("DeepCopy returned nil or aliased pointer")
	}
	if cp.ExplainString() != scan.ExplainString() {
		t.Fatalf("DeepCopy explain mismatch:\n%s\n---\n%s", scan.ExplainString(), cp.ExplainString())
	}
	if err := ValidatePlan(cp); err != nil {
		t.Fatalf("DeepCopy validate: %v", err)
	}
	// Mutate top-level slices/pointers in original; copy must be unaffected.
	scan.Indexes[0] = "mutated"
	scan.ResumeToken[0] = 99
	scan.SortKeys[0].Path = "mutated"
	scan.Projection[0].Path = "mutated"
	scan.IndexBounds.Fields[0].Low.Array[0] = irInt(77)
	scan.Join.RightCollection = "mutated"
	scan.Join.Pipeline[0].Name = "$mutated"
	scan.Search.Vector[0] = 99
	scan.ChangeStream.ResumeAfter[0] = 77
	tm = 0
	_ = tm
	// The ChangeStream copied pointer value at copy time (12345).
	scan.ChangeStream.StartAtOperationTime = new(uint64)
	scan.Command.Args[0].Value = irInt(99)
	lit.Value.Doc[0].Value = irInt(99)
	scan.Input.Collection = "mutated"
	scan.Inputs[0].Collection = "mutated"
	if cp.Indexes[0] != "a" || cp.ResumeToken[0] != 1 || cp.SortKeys[0].Path != "a" ||
		cp.Projection[0].Path != "a" || cp.IndexBounds.Fields[0].Low.Array[0].Int32 != 1 ||
		cp.Join.RightCollection != "orders" || cp.Join.Pipeline[0].Name != "$match" ||
		cp.Search.Vector[0] != 1 || cp.ChangeStream.ResumeAfter[0] != 9 ||
		*cp.ChangeStream.StartAtOperationTime != 12345 || cp.Command.Args[0].Value.Int32 != 1 ||
		cp.Input.Collection != "" || cp.Inputs[0].Collection != "u1" {
		t.Fatalf("DeepCopy aliased mutable plan fields")
	}
	// Nested literal clone check.
	cpLit := cp.PredicateExpr.(BinaryOp).Right.(*Literal)
	if cpLit.Value.Doc[0].Value.Int32 != 1 {
		t.Fatal("DeepCopy aliased nested expression literal")
	}
	// Nil copies and aliases.
	var nilPlan *LogicalPlan
	if nilPlan.DeepCopy() != nil || DeepCopyPlan(nilPlan) != nil || nilPlan.Clone() != nil {
		t.Fatal("nil plan copy not nil")
	}
	if DeepCopyPlan(&scan).ExplainString() != scan.ExplainString() {
		t.Fatal("DeepCopyPlan alias mismatch")
	}
	if scan.Clone().ExplainString() != scan.ExplainString() {
		t.Fatal("Clone mismatch")
	}
	// Pointer Input and Inputs have independent backing storage.
	if cp.Input == scan.Input {
		t.Fatal("DeepCopy reused Input pointer")
	}
}

func callForTest() Expr {
	return Call{Name: "$add", Args: []Expr{FieldPath{Path: "a"}, Literal{Value: irInt(1)}}}
}

func NewUnionChild(c string) LogicalPlan { return LogicalPlan{Kind: PlanScan, Collection: c} }

func TestPlanExprCompat(t *testing.T) {
	// Legacy PlanExpr converts into the typed AST.
	pe := PlanExpr{Kind: ExprLiteral, Literal: irInt(5)}
	if got := pe.ToExpr(); got.Kind() != ExprLiteral || got.(Literal).Value.Int32 != 5 {
		t.Fatalf("PlanExpr literal ToExpr = %#v", got)
	}
	pe = PlanExpr{Kind: ExprField, Field: "a.b"}
	if got := pe.ToExpr(); got.Kind() != ExprField || got.(FieldPath).Path != "a.b" {
		t.Fatalf("PlanExpr field ToExpr = %#v", got)
	}
	ast := BinaryOp{Op: "+", Left: FieldPath{Path: "a"}, Right: Literal{Value: irInt(1)}}
	pe = PlanExpr{Kind: ExprOther, Expr: "legacy", AST: ast}
	if got := pe.ToExpr(); ExplainString(got) != "($a + 1)" {
		t.Fatalf("PlanExpr AST ToExpr = %s", ExplainString(got))
	}
	pe = PlanExpr{Kind: ExprOther, Expr: "text"}
	if got := pe.ToExpr(); got.Kind() != ExprLiteral {
		t.Fatalf("PlanExpr other ToExpr = %#v", got)
	}
	if (PlanExpr{Kind: ExprField}).ToExpr().Kind() != ExprField {
		t.Fatal("zero field path still returns field node")
	}
	// ValidatePlan accepts plans using legacy string placeholders as produced
	// by the MQL frontend.
	legacy := LogicalPlan{Kind: PlanFilter, Input: &LogicalPlan{Kind: PlanScan, Collection: "c"}, Predicate: `{"a":1}`}
	if err := ValidatePlan(&legacy); err != nil {
		t.Fatalf("legacy string predicate plan invalid: %v", err)
	}
	legacyProj := LogicalPlan{Kind: PlanProject, Input: &LogicalPlan{Kind: PlanScan, Collection: "c"}, Spec: `{"a":1}`}
	if err := ValidatePlan(&legacyProj); err != nil {
		t.Fatalf("legacy string project plan invalid: %v", err)
	}
	legacySort := LogicalPlan{Kind: PlanSort, Input: &LogicalPlan{Kind: PlanScan, Collection: "c"}, Keys: `{"a":1}`}
	if err := ValidatePlan(&legacySort); err != nil {
		t.Fatalf("legacy string sort plan invalid: %v", err)
	}
}
