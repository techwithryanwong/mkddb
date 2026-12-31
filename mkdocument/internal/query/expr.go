package query

import (
	"fmt"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// ExprKind enumerates typed expression IR node kinds (task M4-01).
// ExprLiteral/ExprField/ExprOther retain their skeleton values; ExprOther is
// reserved for legacy PlanExpr placeholders and should not be constructed in
// new typed trees.
type ExprKind uint8

const (
	ExprLiteral ExprKind = iota
	ExprField
	ExprOther
	ExprBinaryOp
	ExprUnaryOp
	ExprCall
	ExprAggRef
	ExprCond
	ExprSwitch
	ExprIfNull
	ExprLet
	ExprArray
	ExprObject
	ExprMap
	ExprFilter
	ExprReduce
	ExprVariable
)

// String returns a stable name for an expression kind.
func (k ExprKind) String() string {
	switch k {
	case ExprLiteral:
		return "literal"
	case ExprField:
		return "field"
	case ExprOther:
		return "other"
	case ExprBinaryOp:
		return "binary"
	case ExprUnaryOp:
		return "unary"
	case ExprCall:
		return "call"
	case ExprAggRef:
		return "aggRef"
	case ExprCond:
		return "cond"
	case ExprSwitch:
		return "switch"
	case ExprIfNull:
		return "ifNull"
	case ExprLet:
		return "let"
	case ExprArray:
		return "array"
	case ExprObject:
		return "object"
	case ExprMap:
		return "map"
	case ExprFilter:
		return "filter"
	case ExprReduce:
		return "reduce"
	case ExprVariable:
		return "variable"
	default:
		return fmt.Sprintf("exprKind(%d)", uint8(k))
	}
}

// Expr is the typed expression AST used by filters, projections, updates and
// the query planner/executor. Nodes are immutable value semantics: mutation is
// never expected after construction; use DeepCopy to clone.
type Expr interface {
	Kind() ExprKind
}

// Literal is a constant BSON value.
type Literal struct {
	Value core.Value
}

// FieldPath references a document field path (dotted string, no leading '$').
type FieldPath struct {
	Path string
}

// Variable references an aggregation variable ($$ROOT, $$CURRENT, let vars).
type Variable struct {
	Name string
}

// BinaryOp is a binary operator node (comparison, arithmetic, boolean, string).
type BinaryOp struct {
	Op    string
	Left  Expr
	Right Expr
}

// UnaryOp is a unary operator node ($not, $abs, negation, ...).
type UnaryOp struct {
	Op      string
	Operand Expr
}

// Call is a general expression operator/function invocation ($add, $concat, ...).
type Call struct {
	Name string
	Args []Expr
}

// AggRef references an aggregation accumulator or aggregation expression
// operator with args (e.g. $sum, $avg, $push, $first).
type AggRef struct {
	Name     string
	Args     []Expr
	Distinct bool
}

// Cond is $cond: If ? Then : Else.
type Cond struct {
	If   Expr
	Then Expr
	Else Expr
}

// SwitchBranch is one case/then arm of a Switch expression.
type SwitchBranch struct {
	Case Expr
	Then Expr
}

// Switch is $switch: evaluate branches in order, otherwise Default.
type Switch struct {
	Branches []SwitchBranch
	Default  Expr
}

// IfNull is $ifNull: returns the first non-null/non-missing argument.
type IfNull struct {
	Args []Expr
}

// LetVar binds Name to Value inside a Let expression.
type LetVar struct {
	Name  string
	Value Expr
}

// Let is $let: Vars in In.
type Let struct {
	Vars []LetVar
	In   Expr
}

// ArrayExpr constructs an array from evaluated elements.
type ArrayExpr struct {
	Elements []Expr
}

// ObjectField is one evaluated key/value pair of an ObjectExpr.
type ObjectField struct {
	Key   string
	Value Expr
}

// ObjectExpr constructs a document from evaluated fields.
type ObjectExpr struct {
	Fields []ObjectField
}

// Map is a $map placeholder: Input as As -> In.
type Map struct {
	Input Expr
	As    string
	In    Expr
}

// Filter is a $filter placeholder: Input elements where Cond, bound to As.
type Filter struct {
	Input Expr
	As    string
	Cond  Expr
}

// Reduce is a $reduce placeholder: reduce Input starting Initial, binding
// (As, $$value), with body In.
type Reduce struct {
	Input   Expr
	Initial Expr
	As      string
	In      Expr
}

func (Literal) Kind() ExprKind    { return ExprLiteral }
func (FieldPath) Kind() ExprKind  { return ExprField }
func (Variable) Kind() ExprKind   { return ExprVariable }
func (BinaryOp) Kind() ExprKind   { return ExprBinaryOp }
func (UnaryOp) Kind() ExprKind    { return ExprUnaryOp }
func (Call) Kind() ExprKind       { return ExprCall }
func (AggRef) Kind() ExprKind     { return ExprAggRef }
func (Cond) Kind() ExprKind       { return ExprCond }
func (Switch) Kind() ExprKind     { return ExprSwitch }
func (IfNull) Kind() ExprKind     { return ExprIfNull }
func (Let) Kind() ExprKind        { return ExprLet }
func (ArrayExpr) Kind() ExprKind  { return ExprArray }
func (ObjectExpr) Kind() ExprKind { return ExprObject }
func (Map) Kind() ExprKind        { return ExprMap }
func (Filter) Kind() ExprKind     { return ExprFilter }
func (Reduce) Kind() ExprKind     { return ExprReduce }

// Compile-time interface assertions for both value and pointer forms.
var (
	_ Expr = Literal{}
	_ Expr = &Literal{}
	_ Expr = FieldPath{}
	_ Expr = BinaryOp{}
	_ Expr = *new(BinaryOp)
)

// Convenience aliases for alternate naming styles.
type (
	MapExpr    = Map
	FilterExpr = Filter
	ReduceExpr = Reduce
	SwitchCase = SwitchBranch
	LetBinding = LetVar
)

// WalkExpr is an alias for Walk.
func WalkExpr(e Expr, visit func(Expr) bool) { Walk(e, visit) }

// DeepCopyExpr is an alias for DeepCopy.
func DeepCopyExpr(e Expr) Expr { return DeepCopy(e) }

// Constructors return value-form AST nodes (which implement Expr directly).
func NewLiteral(v core.Value) Literal    { return Literal{Value: v.Clone()} }
func NewFieldPath(path string) FieldPath { return FieldPath{Path: path} }
func NewVariable(name string) Variable   { return Variable{Name: name} }
func NewBinary(op string, l, r Expr) BinaryOp {
	return BinaryOp{Op: op, Left: l, Right: r}
}
func NewUnary(op string, e Expr) UnaryOp { return UnaryOp{Op: op, Operand: e} }
func NewCall(name string, args ...Expr) Call {
	return Call{Name: name, Args: append([]Expr(nil), args...)}
}
func NewAggRef(name string, args ...Expr) AggRef {
	return AggRef{Name: name, Args: append([]Expr(nil), args...)}
}
func NewCond(ifExpr, thenExpr, elseExpr Expr) Cond {
	return Cond{If: ifExpr, Then: thenExpr, Else: elseExpr}
}
func NewIfNull(args ...Expr) IfNull { return IfNull{Args: append([]Expr(nil), args...)} }
func NewArray(elems ...Expr) ArrayExpr {
	return ArrayExpr{Elements: append([]Expr(nil), elems...)}
}
func NewObject(fields ...ObjectField) ObjectExpr {
	return ObjectExpr{Fields: append([]ObjectField(nil), fields...)}
}

// exprValue normalizes value/pointer AST nodes to their value form so Walk,
// DeepCopy and ValidateExpr need only implement each node once. ok is false for
// nil interfaces and typed nil pointers.
func exprValue(e Expr) (value Expr, isPtr bool, ok bool) {
	switch n := e.(type) {
	case nil:
		return nil, false, false
	case Literal:
		return n, false, true
	case *Literal:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case FieldPath:
		return n, false, true
	case *FieldPath:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case Variable:
		return n, false, true
	case *Variable:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case BinaryOp:
		return n, false, true
	case *BinaryOp:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case UnaryOp:
		return n, false, true
	case *UnaryOp:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case Call:
		return n, false, true
	case *Call:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case AggRef:
		return n, false, true
	case *AggRef:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case Cond:
		return n, false, true
	case *Cond:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case Switch:
		return n, false, true
	case *Switch:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case IfNull:
		return n, false, true
	case *IfNull:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case Let:
		return n, false, true
	case *Let:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case ArrayExpr:
		return n, false, true
	case *ArrayExpr:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case ObjectExpr:
		return n, false, true
	case *ObjectExpr:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case Map:
		return n, false, true
	case *Map:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case Filter:
		return n, false, true
	case *Filter:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	case Reduce:
		return n, false, true
	case *Reduce:
		if n == nil {
			return nil, false, false
		}
		return *n, true, true
	default:
		return nil, false, false
	}
}

// Walk visits e and its descendants in pre-order. The callback returns false
// to skip descending into that node's children. Nil expressions are ignored.
func Walk(e Expr, visit func(Expr) bool) {
	if visit == nil {
		return
	}
	walkExpr(e, visit)
}

func walkExpr(e Expr, visit func(Expr) bool) {
	v, _, ok := exprValue(e)
	if !ok {
		return
	}
	if !visit(e) {
		return
	}
	switch n := v.(type) {
	case BinaryOp:
		walkExpr(n.Left, visit)
		walkExpr(n.Right, visit)
	case UnaryOp:
		walkExpr(n.Operand, visit)
	case Call:
		for _, a := range n.Args {
			walkExpr(a, visit)
		}
	case AggRef:
		for _, a := range n.Args {
			walkExpr(a, visit)
		}
	case Cond:
		walkExpr(n.If, visit)
		walkExpr(n.Then, visit)
		walkExpr(n.Else, visit)
	case Switch:
		for _, b := range n.Branches {
			walkExpr(b.Case, visit)
			walkExpr(b.Then, visit)
		}
		walkExpr(n.Default, visit)
	case IfNull:
		for _, a := range n.Args {
			walkExpr(a, visit)
		}
	case Let:
		for _, b := range n.Vars {
			walkExpr(b.Value, visit)
		}
		walkExpr(n.In, visit)
	case ArrayExpr:
		for _, el := range n.Elements {
			walkExpr(el, visit)
		}
	case ObjectExpr:
		for _, f := range n.Fields {
			walkExpr(f.Value, visit)
		}
	case Map:
		walkExpr(n.Input, visit)
		walkExpr(n.In, visit)
	case Filter:
		walkExpr(n.Input, visit)
		walkExpr(n.Cond, visit)
	case Reduce:
		walkExpr(n.Input, visit)
		walkExpr(n.Initial, visit)
		walkExpr(n.In, visit)
	}
}

func copyExprSlice(in []Expr) []Expr {
	if in == nil {
		return nil
	}
	out := make([]Expr, len(in))
	for i := range in {
		out[i] = DeepCopy(in[i])
	}
	return out
}

// DeepCopy returns a deep copy of e. Values inside Literal nodes are cloned;
// nested slices/maps are copied; intact nil expressions remain nil. Pointer
// nodes stay pointers in the copy and value nodes stay values.
func DeepCopy(e Expr) Expr {
	v, isPtr, ok := exprValue(e)
	if !ok {
		return nil
	}
	var out Expr
	switch n := v.(type) {
	case Literal:
		out = Literal{Value: n.Value.Clone()}
	case FieldPath:
		out = FieldPath{Path: n.Path}
	case Variable:
		out = Variable{Name: n.Name}
	case BinaryOp:
		out = BinaryOp{Op: n.Op, Left: DeepCopy(n.Left), Right: DeepCopy(n.Right)}
	case UnaryOp:
		out = UnaryOp{Op: n.Op, Operand: DeepCopy(n.Operand)}
	case Call:
		out = Call{Name: n.Name, Args: copyExprSlice(n.Args)}
	case AggRef:
		out = AggRef{Name: n.Name, Args: copyExprSlice(n.Args), Distinct: n.Distinct}
	case Cond:
		out = Cond{If: DeepCopy(n.If), Then: DeepCopy(n.Then), Else: DeepCopy(n.Else)}
	case Switch:
		var branches []SwitchBranch
		if n.Branches != nil {
			branches = make([]SwitchBranch, len(n.Branches))
			for i, b := range n.Branches {
				branches[i] = SwitchBranch{Case: DeepCopy(b.Case), Then: DeepCopy(b.Then)}
			}
		}
		out = Switch{Branches: branches, Default: DeepCopy(n.Default)}
	case IfNull:
		out = IfNull{Args: copyExprSlice(n.Args)}
	case Let:
		var vars []LetVar
		if n.Vars != nil {
			vars = make([]LetVar, len(n.Vars))
			for i, v := range n.Vars {
				vars[i] = LetVar{Name: v.Name, Value: DeepCopy(v.Value)}
			}
		}
		out = Let{Vars: vars, In: DeepCopy(n.In)}
	case ArrayExpr:
		out = ArrayExpr{Elements: copyExprSlice(n.Elements)}
	case ObjectExpr:
		var fields []ObjectField
		if n.Fields != nil {
			fields = make([]ObjectField, len(n.Fields))
			for i, f := range n.Fields {
				fields[i] = ObjectField{Key: f.Key, Value: DeepCopy(f.Value)}
			}
		}
		out = ObjectExpr{Fields: fields}
	case Map:
		out = Map{Input: DeepCopy(n.Input), As: n.As, In: DeepCopy(n.In)}
	case Filter:
		out = Filter{Input: DeepCopy(n.Input), As: n.As, Cond: DeepCopy(n.Cond)}
	case Reduce:
		out = Reduce{Input: DeepCopy(n.Input), Initial: DeepCopy(n.Initial), As: n.As, In: DeepCopy(n.In)}
	default:
		return nil
	}
	if isPtr {
		switch o := out.(type) {
		case Literal:
			return &o
		case FieldPath:
			return &o
		case Variable:
			return &o
		case BinaryOp:
			return &o
		case UnaryOp:
			return &o
		case Call:
			return &o
		case AggRef:
			return &o
		case Cond:
			return &o
		case Switch:
			return &o
		case IfNull:
			return &o
		case Let:
			return &o
		case ArrayExpr:
			return &o
		case ObjectExpr:
			return &o
		case Map:
			return &o
		case Filter:
			return &o
		case Reduce:
			return &o
		}
	}
	return out
}

func formatExprLiteral(v core.Value) string {
	switch v.Kind {
	case core.KindNull:
		return "null"
	case core.KindBool:
		if v.Bool {
			return "true"
		}
		return "false"
	case core.KindInt32:
		return fmt.Sprintf("%d", v.Int32)
	case core.KindInt64:
		return fmt.Sprintf("%d", v.Int64)
	case core.KindDouble:
		return fmt.Sprintf("%g", v.Double)
	case core.KindDecimal128:
		return v.Decimal.String()
	case core.KindString:
		return fmt.Sprintf("%q", v.Str)
	case core.KindObjectIDValue:
		return "ObjectId(" + v.OID.Hex() + ")"
	case core.KindDateTime:
		return fmt.Sprintf("ISODate(%d)", v.TimeMs)
	case core.KindArray:
		parts := make([]string, len(v.Array))
		for i, e := range v.Array {
			parts[i] = formatExprLiteral(e)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case core.KindDocument:
		parts := make([]string, len(v.Doc))
		for i, f := range v.Doc {
			parts[i] = fmt.Sprintf("%q: %s", f.Key, formatExprLiteral(f.Value))
		}
		return "{" + strings.Join(parts, ", ") + "}"
	case core.KindBinary:
		return fmt.Sprintf("BinData(%d, %d bytes)", v.Subtype, len(v.Bytes))
	case core.KindRegex:
		return fmt.Sprintf("/%s/%s", v.Regex, v.RegexOptions)
	default:
		return v.TypeName()
	}
}

// ExplainString renders an expression AST as a deterministic, parenthesized
// textual representation for explain output and test snapshots.
func ExplainString(e Expr) string {
	v, _, ok := exprValue(e)
	if !ok {
		return "nil"
	}
	switch n := v.(type) {
	case Literal:
		return formatExprLiteral(n.Value)
	case FieldPath:
		return "$" + n.Path
	case Variable:
		return "$$" + n.Name
	case BinaryOp:
		return "(" + ExplainString(n.Left) + " " + n.Op + " " + ExplainString(n.Right) + ")"
	case UnaryOp:
		return "(" + n.Op + " " + ExplainString(n.Operand) + ")"
	case Call:
		return n.Name + "(" + explainArgs(n.Args) + ")"
	case AggRef:
		prefix := n.Name
		if n.Distinct {
			prefix += "(distinct "
		} else {
			prefix += "("
		}
		return prefix + explainArgs(n.Args) + ")"
	case Cond:
		return "cond(" + ExplainString(n.If) + ", " + ExplainString(n.Then) + ", " + ExplainString(n.Else) + ")"
	case Switch:
		var parts []string
		for _, b := range n.Branches {
			parts = append(parts, "case "+ExplainString(b.Case)+" => "+ExplainString(b.Then))
		}
		if n.Default != nil {
			parts = append(parts, "default => "+ExplainString(n.Default))
		}
		return "switch(" + strings.Join(parts, "; ") + ")"
	case IfNull:
		return "ifNull(" + explainArgs(n.Args) + ")"
	case Let:
		var parts []string
		for _, b := range n.Vars {
			parts = append(parts, b.Name+" = "+ExplainString(b.Value))
		}
		return "let(" + strings.Join(parts, ", ") + " in " + ExplainString(n.In) + ")"
	case ArrayExpr:
		return "[" + explainArgs(n.Elements) + "]"
	case ObjectExpr:
		parts := make([]string, len(n.Fields))
		for i, f := range n.Fields {
			parts[i] = fmt.Sprintf("%q: %s", f.Key, ExplainString(f.Value))
		}
		return "{" + strings.Join(parts, ", ") + "}"
	case Map:
		return "map(" + ExplainString(n.Input) + " as " + n.As + " => " + ExplainString(n.In) + ")"
	case Filter:
		return "filter(" + ExplainString(n.Input) + " as " + n.As + " where " + ExplainString(n.Cond) + ")"
	case Reduce:
		return "reduce(" + ExplainString(n.Input) + ", " + ExplainString(n.Initial) + " as " + n.As + " => " + ExplainString(n.In) + ")"
	default:
		return "unknown"
	}
}

func explainArgs(args []Expr) string {
	parts := make([]string, len(args))
	for i, a := range args {
		parts[i] = ExplainString(a)
	}
	return strings.Join(parts, ", ")
}

// ValidateExpr checks structural invariants of an expression tree: every node
// and child is non-nil, operator/function names are present, field paths are
// syntactically valid (codec.ParsePath), let/object names are valid, and
// required children exist. Semantic type-checking (argument types/arity for
// builtins) is performed by the frontends/evaluator.
func ValidateExpr(e Expr) error {
	if e == nil {
		return core.Newf(core.KindValidation, "invalid expression: nil expression")
	}
	v, _, ok := exprValue(e)
	if !ok {
		return core.Newf(core.KindValidation, "invalid expression: nil or unknown expression node")
	}
	switch n := v.(type) {
	case Literal:
		if int(n.Value.Kind) < 0 || n.Value.Kind > core.KindTimestamp {
			return core.Newf(core.KindValidation, "invalid expression: literal has unknown value kind %d", n.Value.Kind)
		}
		return nil
	case FieldPath:
		if strings.TrimSpace(n.Path) == "" {
			return core.Newf(core.KindValidation, "invalid expression: field path must not be empty")
		}
		p, err := codec.ParsePath(n.Path)
		if err != nil {
			return core.Wrap(core.KindValidation, err, "invalid expression: invalid field path %q", n.Path)
		}
		if p.Wildcard || len(p.Segments) == 0 {
			return core.Newf(core.KindValidation, "invalid expression: invalid field path %q", n.Path)
		}
		for _, seg := range p.Segments {
			if strings.HasPrefix(seg.Raw, "$") {
				return core.Newf(core.KindValidation, "invalid expression: dollar-prefixed field path segment %q", seg.Raw)
			}
		}
		return nil
	case Variable:
		if strings.TrimSpace(n.Name) == "" {
			return core.Newf(core.KindValidation, "invalid expression: variable name must not be empty")
		}
		return nil
	case BinaryOp:
		if strings.TrimSpace(n.Op) == "" {
			return core.Newf(core.KindValidation, "invalid expression: binary operator must not be empty")
		}
		if err := ValidateExpr(n.Left); err != nil {
			return err
		}
		return ValidateExpr(n.Right)
	case UnaryOp:
		if strings.TrimSpace(n.Op) == "" {
			return core.Newf(core.KindValidation, "invalid expression: unary operator must not be empty")
		}
		return ValidateExpr(n.Operand)
	case Call:
		if strings.TrimSpace(n.Name) == "" {
			return core.Newf(core.KindValidation, "invalid expression: call name must not be empty")
		}
		for _, a := range n.Args {
			if err := ValidateExpr(a); err != nil {
				return err
			}
		}
		return nil
	case AggRef:
		if strings.TrimSpace(n.Name) == "" {
			return core.Newf(core.KindValidation, "invalid expression: aggregation reference name must not be empty")
		}
		for _, a := range n.Args {
			if err := ValidateExpr(a); err != nil {
				return err
			}
		}
		return nil
	case Cond:
		if err := ValidateExpr(n.If); err != nil {
			return err
		}
		if err := ValidateExpr(n.Then); err != nil {
			return err
		}
		return ValidateExpr(n.Else)
	case Switch:
		if len(n.Branches) == 0 {
			return core.Newf(core.KindValidation, "invalid expression: switch requires at least one branch")
		}
		for i, b := range n.Branches {
			if err := ValidateExpr(b.Case); err != nil {
				return core.Wrap(core.KindValidation, err, "invalid expression: switch branch %d case", i)
			}
			if err := ValidateExpr(b.Then); err != nil {
				return core.Wrap(core.KindValidation, err, "invalid expression: switch branch %d then", i)
			}
		}
		if n.Default != nil {
			if err := ValidateExpr(n.Default); err != nil {
				return err
			}
		}
		return nil
	case IfNull:
		if len(n.Args) == 0 {
			return core.Newf(core.KindValidation, "invalid expression: ifNull requires at least one argument")
		}
		for _, a := range n.Args {
			if err := ValidateExpr(a); err != nil {
				return err
			}
		}
		return nil
	case Let:
		if len(n.Vars) == 0 {
			return core.Newf(core.KindValidation, "invalid expression: let requires at least one binding")
		}
		seen := make(map[string]bool, len(n.Vars))
		for _, b := range n.Vars {
			if strings.TrimSpace(b.Name) == "" {
				return core.Newf(core.KindValidation, "invalid expression: let variable name must not be empty")
			}
			if seen[b.Name] {
				return core.Newf(core.KindValidation, "invalid expression: duplicate let variable %q", b.Name)
			}
			seen[b.Name] = true
			if err := ValidateExpr(b.Value); err != nil {
				return core.Wrap(core.KindValidation, err, "invalid expression: let variable %q value", b.Name)
			}
		}
		return ValidateExpr(n.In)
	case ArrayExpr:
		for _, el := range n.Elements {
			if err := ValidateExpr(el); err != nil {
				return err
			}
		}
		return nil
	case ObjectExpr:
		seen := make(map[string]bool, len(n.Fields))
		for _, f := range n.Fields {
			if err := core.ValidateFieldName(f.Key); err != nil {
				return core.Wrap(core.KindValidation, err, "invalid expression: object field name")
			}
			if seen[f.Key] {
				return core.Newf(core.KindValidation, "invalid expression: duplicate object field %q", f.Key)
			}
			seen[f.Key] = true
			if err := ValidateExpr(f.Value); err != nil {
				return core.Wrap(core.KindValidation, err, "invalid expression: object field %q", f.Key)
			}
		}
		return nil
	case Map:
		if err := ValidateExpr(n.Input); err != nil {
			return err
		}
		if err := ValidateExpr(n.In); err != nil {
			return err
		}
		return nil
	case Filter:
		if err := ValidateExpr(n.Input); err != nil {
			return err
		}
		return ValidateExpr(n.Cond)
	case Reduce:
		if err := ValidateExpr(n.Input); err != nil {
			return err
		}
		if err := ValidateExpr(n.Initial); err != nil {
			return err
		}
		return ValidateExpr(n.In)
	default:
		return core.Newf(core.KindValidation, "invalid expression: unsupported node type %T", e)
	}
}
