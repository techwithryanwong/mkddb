package query

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// EvalValue is an expression result that preserves MongoDB's distinction
// between an explicit null and a missing field ($ifNull/$type/projections).
type EvalValue struct {
	Value   core.Value
	Missing bool
	Remove  bool // $$REMOVE in projections
}

func nullValue() core.Value        { return core.Value{Kind: core.KindNull} }
func boolValue(b bool) core.Value  { return core.Value{Kind: core.KindBool, Bool: b} }
func strValue(s string) core.Value { return core.Value{Kind: core.KindString, Str: s} }
func intValue(n int64) core.Value {
	if n >= math.MinInt32 && n <= math.MaxInt32 {
		return core.Value{Kind: core.KindInt32, Int32: int32(n)}
	}
	return core.Value{Kind: core.KindInt64, Int64: n}
}
func longValue(n int64) core.Value     { return core.Value{Kind: core.KindInt64, Int64: n} }
func doubleValue(f float64) core.Value { return core.Value{Kind: core.KindDouble, Double: f} }
func arrayValue(vals []core.Value) core.Value {
	if vals == nil {
		vals = []core.Value{}
	}
	return core.Value{Kind: core.KindArray, Array: vals}
}
func docValue(doc core.Document) core.Value {
	if doc == nil {
		doc = core.Document{}
	}
	return core.Value{Kind: core.KindDocument, Doc: doc}
}
func dateValue(ms int64) core.Value { return core.Value{Kind: core.KindDateTime, TimeMs: ms} }

// EvalEnv provides the document, variables and clock for expression evaluation.
type EvalEnv struct {
	Doc   core.Document
	Root  core.Document
	Vars  map[string]core.Value
	NowMs int64
}

// NewEvalEnv creates an evaluation environment for doc.
func NewEvalEnv(doc core.Document, nowMS int64) *EvalEnv {
	return &EvalEnv{Doc: doc, Root: doc, NowMs: nowMS}
}

func (e *EvalEnv) withVar(name string, v core.Value) *EvalEnv {
	vars := make(map[string]core.Value, len(e.Vars)+1)
	for k, val := range e.Vars {
		vars[k] = val
	}
	vars[name] = v
	cp := *e
	cp.Vars = vars
	return &cp
}

// FunctionHook is the $function execution hook (M11 WASM UDF integration).
type FunctionHook func(ctx context.Context, body string, args []core.Value) (core.Value, error)

// ExprEvaluator evaluates typed MQL expressions. Zero value is usable; NowMS
// falls back to the environment clock.
type ExprEvaluator struct {
	NowMS        int64
	FunctionHook FunctionHook
}

// Eval evaluates expr against doc with the convenience environment.
func (e *ExprEvaluator) Eval(ctx context.Context, expr Expr, doc core.Document) (core.Value, error) {
	env := &EvalEnv{Doc: doc, Root: doc, NowMs: e.NowMS}
	res, err := e.EvalValue(ctx, expr, env)
	if err != nil {
		return core.Value{}, err
	}
	if res.Remove || res.Missing {
		return nullValue(), nil
	}
	return res.Value, nil
}

// EvalValue evaluates expr preserving missing/remove semantics.
func (e *ExprEvaluator) EvalValue(ctx context.Context, expr Expr, env *EvalEnv) (EvalValue, error) {
	if expr == nil {
		return EvalValue{Value: nullValue(), Missing: true}, nil
	}
	if env == nil {
		env = &EvalEnv{}
	}
	if err := ctx.Err(); err != nil {
		return EvalValue{}, err
	}
	switch n := expr.(type) {
	case Literal:
		return EvalValue{Value: n.Value.Clone()}, nil
	case *Literal:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return EvalValue{Value: n.Value.Clone()}, nil
	case FieldPath:
		return evalFieldPath(n.Path, env), nil
	case *FieldPath:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return evalFieldPath(n.Path, env), nil
	case Variable:
		return evalVariable(n.Name, env), nil
	case *Variable:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return evalVariable(n.Name, env), nil
	case BinaryOp:
		l, err := e.EvalValue(ctx, n.Left, env)
		if err != nil {
			return EvalValue{}, err
		}
		r, err := e.EvalValue(ctx, n.Right, env)
		if err != nil {
			return EvalValue{}, err
		}
		return e.evalOperator(ctx, normalizeOpName(n.Op), []EvalValue{l, r}, env)
	case *BinaryOp:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return e.EvalValue(ctx, *n, env)
	case UnaryOp:
		operand, err := e.EvalValue(ctx, n.Operand, env)
		if err != nil {
			return EvalValue{}, err
		}
		return e.evalOperator(ctx, normalizeOpName(n.Op), []EvalValue{operand}, env)
	case *UnaryOp:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return e.EvalValue(ctx, *n, env)
	case Call:
		return e.evalCall(ctx, n.Name, n.Args, env)
	case *Call:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return e.evalCall(ctx, n.Name, n.Args, env)
	case Cond:
		return e.evalCond(ctx, n, env)
	case *Cond:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return e.evalCond(ctx, *n, env)
	case Switch:
		return e.evalSwitch(ctx, n, env)
	case *Switch:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return e.evalSwitch(ctx, *n, env)
	case IfNull:
		return e.evalIfNull(ctx, n.Args, env)
	case *IfNull:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return e.evalIfNull(ctx, n.Args, env)
	case Let:
		return e.evalLet(ctx, n, env)
	case *Let:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return e.evalLet(ctx, *n, env)
	case ArrayExpr:
		vals := make([]core.Value, 0, len(n.Elements))
		for _, el := range n.Elements {
			v, err := e.EvalValue(ctx, el, env)
			if err != nil {
				return EvalValue{}, err
			}
			if v.Remove || v.Missing {
				vals = append(vals, nullValue())
			} else {
				vals = append(vals, v.Value)
			}
		}
		return EvalValue{Value: arrayValue(vals)}, nil
	case *ArrayExpr:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return e.EvalValue(ctx, *n, env)
	case ObjectExpr:
		return e.evalObjectExpr(ctx, n, env)
	case *ObjectExpr:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return e.evalObjectExpr(ctx, *n, env)
	case Map:
		return e.evalMapExpr(ctx, n, env)
	case *Map:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return e.evalMapExpr(ctx, *n, env)
	case Filter:
		return e.evalFilterExpr(ctx, n, env)
	case *Filter:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return e.evalFilterExpr(ctx, *n, env)
	case Reduce:
		return e.evalReduceExpr(ctx, n, env)
	case *Reduce:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return e.evalReduceExpr(ctx, *n, env)
	case AggRef:
		return EvalValue{}, core.Newf(core.KindValidation, "accumulator %s only valid in aggregation group/project context", n.Name)
	case *AggRef:
		if n == nil {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return e.EvalValue(ctx, *n, env)
	default:
		return EvalValue{}, core.Newf(core.KindValidation, "unsupported expression node %T", expr)
	}
}

func evalFieldPath(path string, env *EvalEnv) EvalValue {
	if path == "" {
		return EvalValue{Value: nullValue(), Missing: true}
	}
	if strings.HasPrefix(path, "$$") || strings.HasPrefix(path, "$") {
		path = strings.TrimPrefix(path, "$")
	}
	p, err := codec.ParsePath(path)
	if err != nil {
		return EvalValue{Value: nullValue(), Missing: true}
	}
	v, ok := codec.GetPath(env.Doc, p)
	if !ok {
		return EvalValue{Value: nullValue(), Missing: true}
	}
	return EvalValue{Value: v}
}

func evalVariable(name string, env *EvalEnv) EvalValue {
	name = strings.TrimPrefix(name, "$$")
	name = strings.TrimPrefix(name, "$")
	if name == "REMOVE" {
		return EvalValue{Remove: true, Value: nullValue()}
	}
	if env.Vars != nil {
		if v, ok := env.Vars[name]; ok {
			return EvalValue{Value: v}
		}
	}
	switch name {
	case "ROOT", "CURRENT":
		if env.Root != nil {
			return EvalValue{Value: docValue(env.Root)}
		}
		return EvalValue{Value: docValue(env.Doc)}
	case "NOW":
		return EvalValue{Value: dateValue(env.NowMs)}
	}
	return EvalValue{Value: nullValue(), Missing: true}
}

func (e *ExprEvaluator) evalObjectExpr(ctx context.Context, n ObjectExpr, env *EvalEnv) (EvalValue, error) {
	doc := make(core.Document, 0, len(n.Fields))
	for _, f := range n.Fields {
		v, err := e.EvalValue(ctx, f.Value, env)
		if err != nil {
			return EvalValue{}, err
		}
		if v.Remove {
			continue
		}
		if v.Missing {
			doc = append(doc, core.Field{Key: f.Key, Value: nullValue()})
			continue
		}
		doc = append(doc, core.Field{Key: f.Key, Value: v.Value})
	}
	return EvalValue{Value: docValue(doc)}, nil
}

func (e *ExprEvaluator) evalCond(ctx context.Context, n Cond, env *EvalEnv) (EvalValue, error) {
	cond, err := e.EvalValue(ctx, n.If, env)
	if err != nil {
		return EvalValue{}, err
	}
	if truthy(cond.Value) {
		return e.EvalValue(ctx, n.Then, env)
	}
	return e.EvalValue(ctx, n.Else, env)
}

func (e *ExprEvaluator) evalSwitch(ctx context.Context, n Switch, env *EvalEnv) (EvalValue, error) {
	for _, br := range n.Branches {
		v, err := e.EvalValue(ctx, br.Case, env)
		if err != nil {
			return EvalValue{}, err
		}
		if truthy(v.Value) {
			return e.EvalValue(ctx, br.Then, env)
		}
	}
	if n.Default == nil {
		return EvalValue{}, core.Newf(core.KindValidation, "$switch: no branch matched and no default provided")
	}
	return e.EvalValue(ctx, n.Default, env)
}

func (e *ExprEvaluator) evalIfNull(ctx context.Context, args []Expr, env *EvalEnv) (EvalValue, error) {
	for _, arg := range args {
		v, err := e.EvalValue(ctx, arg, env)
		if err != nil {
			return EvalValue{}, err
		}
		if v.Remove || v.Missing || v.Value.Kind == core.KindNull {
			continue
		}
		return v, nil
	}
	return EvalValue{Value: nullValue()}, nil
}

func (e *ExprEvaluator) evalLet(ctx context.Context, n Let, env *EvalEnv) (EvalValue, error) {
	inner := env
	for _, item := range n.Vars {
		v, err := e.EvalValue(ctx, item.Value, env)
		if err != nil {
			return EvalValue{}, err
		}
		val := v.Value
		if v.Missing {
			val = nullValue()
		}
		inner = inner.withVar(item.Name, val)
	}
	return e.EvalValue(ctx, n.In, inner)
}

func (e *ExprEvaluator) evalMapExpr(ctx context.Context, n Map, env *EvalEnv) (EvalValue, error) {
	in, err := e.EvalValue(ctx, n.Input, env)
	if err != nil {
		return EvalValue{}, err
	}
	if in.Missing || in.Value.Kind == core.KindNull {
		return EvalValue{Value: nullValue()}, nil
	}
	if in.Value.Kind != core.KindArray {
		return EvalValue{}, core.Newf(core.KindValidation, "$map requires an array input")
	}
	as := n.As
	if as == "" {
		as = "this"
	}
	out := make([]core.Value, 0, len(in.Value.Array))
	for _, el := range in.Value.Array {
		child := env.withVar(as, el)
		v, err := e.EvalValue(ctx, n.In, child)
		if err != nil {
			return EvalValue{}, err
		}
		if v.Missing || v.Remove {
			out = append(out, nullValue())
		} else {
			out = append(out, v.Value)
		}
	}
	return EvalValue{Value: arrayValue(out)}, nil
}

func (e *ExprEvaluator) evalFilterExpr(ctx context.Context, n Filter, env *EvalEnv) (EvalValue, error) {
	in, err := e.EvalValue(ctx, n.Input, env)
	if err != nil {
		return EvalValue{}, err
	}
	if in.Missing || in.Value.Kind == core.KindNull {
		return EvalValue{Value: nullValue()}, nil
	}
	if in.Value.Kind != core.KindArray {
		return EvalValue{}, core.Newf(core.KindValidation, "$filter requires an array input")
	}
	as := n.As
	if as == "" {
		as = "this"
	}
	out := make([]core.Value, 0, len(in.Value.Array))
	for _, el := range in.Value.Array {
		child := env.withVar(as, el)
		cond, err := e.EvalValue(ctx, n.Cond, child)
		if err != nil {
			return EvalValue{}, err
		}
		if truthy(cond.Value) {
			out = append(out, el)
		}
	}
	return EvalValue{Value: arrayValue(out)}, nil
}

func (e *ExprEvaluator) evalReduceExpr(ctx context.Context, n Reduce, env *EvalEnv) (EvalValue, error) {
	in, err := e.EvalValue(ctx, n.Input, env)
	if err != nil {
		return EvalValue{}, err
	}
	if in.Missing || in.Value.Kind == core.KindNull {
		return EvalValue{Value: nullValue()}, nil
	}
	if in.Value.Kind != core.KindArray {
		return EvalValue{}, core.Newf(core.KindValidation, "$reduce requires an array input")
	}
	acc, err := e.EvalValue(ctx, n.Initial, env)
	if err != nil {
		return EvalValue{}, err
	}
	accVal := acc.Value
	if acc.Missing {
		accVal = nullValue()
	}
	as := n.As
	if as == "" {
		as = "this"
	}
	for _, el := range in.Value.Array {
		child := env.withVar(as, el).withVar("value", accVal)
		v, err := e.EvalValue(ctx, n.In, child)
		if err != nil {
			return EvalValue{}, err
		}
		if v.Missing {
			accVal = nullValue()
		} else {
			accVal = v.Value
		}
	}
	return EvalValue{Value: accVal}, nil
}

func (e *ExprEvaluator) evalCall(ctx context.Context, name string, argExprs []Expr, env *EvalEnv) (EvalValue, error) {
	op := normalizeOpName(name)
	if op == "$function" {
		return e.evalFunction(ctx, argExprs, env)
	}
	if op == "$literal" {
		if len(argExprs) != 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "$literal expects one argument")
		}
		lit, ok := unwrapLiteral(argExprs[0])
		if !ok {
			v, err := e.EvalValue(ctx, argExprs[0], env)
			if err != nil {
				return EvalValue{}, err
			}
			return v, nil
		}
		return EvalValue{Value: lit}, nil
	}
	args := make([]EvalValue, 0, len(argExprs))
	for _, a := range argExprs {
		v, err := e.EvalValue(ctx, a, env)
		if err != nil {
			return EvalValue{}, err
		}
		args = append(args, v)
	}
	return e.evalOperator(ctx, op, args, env)
}

func unwrapLiteral(expr Expr) (core.Value, bool) {
	switch n := expr.(type) {
	case Literal:
		return n.Value, true
	case *Literal:
		if n != nil {
			return n.Value, true
		}
	}
	return core.Value{}, false
}

func (e *ExprEvaluator) evalFunction(ctx context.Context, argExprs []Expr, env *EvalEnv) (EvalValue, error) {
	if e.FunctionHook == nil {
		return EvalValue{}, core.Newf(core.KindUnsupported, "$function requires a WASM function hook")
	}
	if len(argExprs) == 0 {
		return EvalValue{}, core.Newf(core.KindValidation, "$function requires a body")
	}
	bodyVal, err := e.EvalValue(ctx, argExprs[0], env)
	if err != nil {
		return EvalValue{}, err
	}
	body := bodyVal.Value.Str
	var vals []core.Value
	if len(argExprs) > 1 {
		av, err := e.EvalValue(ctx, argExprs[1], env)
		if err != nil {
			return EvalValue{}, err
		}
		if av.Value.Kind == core.KindArray {
			vals = av.Value.Array
		} else if !av.Missing {
			vals = []core.Value{av.Value}
		}
	}
	res, err := e.FunctionHook(ctx, body, vals)
	if err != nil {
		return EvalValue{}, err
	}
	return EvalValue{Value: res}, nil
}

func normalizeOpName(op string) string {
	if op == "" || strings.HasPrefix(op, "$") {
		return op
	}
	return "$" + op
}

// --- numeric / truthiness helpers ---

func numericFloat(v core.Value) (float64, bool) {
	switch v.Kind {
	case core.KindInt32:
		return float64(v.Int32), true
	case core.KindInt64:
		return float64(v.Int64), true
	case core.KindDouble:
		return v.Double, true
	case core.KindDecimal128:
		if r, ok := core.NumericRat(v); ok {
			f, _ := r.Float64()
			return f, true
		}
	}
	return 0, false
}

func isIntegralKind(k core.ValueKind) bool {
	return k == core.KindInt32 || k == core.KindInt64
}

func truthy(v core.Value) bool {
	switch v.Kind {
	case core.KindNull, core.KindMinKey:
		return false
	case core.KindBool:
		return v.Bool
	case core.KindInt32:
		return v.Int32 != 0
	case core.KindInt64:
		return v.Int64 != 0
	case core.KindDouble:
		return v.Double != 0 && !math.IsNaN(v.Double)
	case core.KindDecimal128:
		if r, ok := core.NumericRat(v); ok {
			return r.Sign() != 0
		}
		return false
	default:
		return true
	}
}

func valueOrNull(v EvalValue) core.Value {
	if v.Missing || v.Remove {
		return nullValue()
	}
	return v.Value
}

func compareVal(a, b core.Value) int {
	if a.Kind == core.KindNull && b.Kind == core.KindNull {
		return 0
	}
	return core.CompareBSON(a, b)
}

func (e *ExprEvaluator) evalOperator(ctx context.Context, op string, args []EvalValue, env *EvalEnv) (EvalValue, error) {
	switch op {
	case "$add":
		return evalAdd(args)
	case "$subtract":
		return evalSubtract(args)
	case "$multiply":
		return evalMultiply(args)
	case "$divide":
		if len(args) != 2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$divide expects two arguments")
		}
		a, ok1 := numericFloat(valueOrNull(args[0]))
		b, ok2 := numericFloat(valueOrNull(args[1]))
		if !ok1 || !ok2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$divide requires numeric operands")
		}
		if b == 0 {
			return EvalValue{}, core.Newf(core.KindValidation, "can't $divide by zero")
		}
		return EvalValue{Value: doubleValue(a / b)}, nil
	case "$mod":
		if len(args) != 2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$mod expects two arguments")
		}
		if isIntegralKind(valueOrNull(args[0]).Kind) && isIntegralKind(valueOrNull(args[1]).Kind) {
			b, _ := numericFloat(valueOrNull(args[1]))
			if b == 0 {
				return EvalValue{}, core.Newf(core.KindValidation, "can't $mod by zero")
			}
			a, _ := numericFloat(valueOrNull(args[0]))
			return EvalValue{Value: intValue(int64(math.Mod(a, b)))}, nil
		}
		a, ok1 := numericFloat(valueOrNull(args[0]))
		b, ok2 := numericFloat(valueOrNull(args[1]))
		if !ok1 || !ok2 || b == 0 {
			return EvalValue{}, core.Newf(core.KindValidation, "invalid $mod operands")
		}
		return EvalValue{Value: doubleValue(math.Mod(a, b))}, nil
	case "$pow":
		if len(args) != 2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$pow expects two arguments")
		}
		a, ok1 := numericFloat(valueOrNull(args[0]))
		b, ok2 := numericFloat(valueOrNull(args[1]))
		if !ok1 || !ok2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$pow requires numeric operands")
		}
		return EvalValue{Value: doubleValue(math.Pow(a, b))}, nil
	case "$abs":
		return evalUnaryNumeric(args, math.Abs)
	case "$ceil":
		return evalUnaryNumeric(args, math.Ceil)
	case "$floor":
		return evalUnaryNumeric(args, math.Floor)
	case "$trunc":
		return evalUnaryNumeric(args, math.Trunc)
	case "$sqrt":
		if len(args) != 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "$sqrt expects one argument")
		}
		f, ok := numericFloat(valueOrNull(args[0]))
		if !ok || f < 0 {
			return EvalValue{}, core.Newf(core.KindValidation, "$sqrt requires a non-negative number")
		}
		return EvalValue{Value: doubleValue(math.Sqrt(f))}, nil
	case "$exp":
		return evalUnaryNumeric(args, math.Exp)
	case "$ln":
		if len(args) != 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "$ln expects one argument")
		}
		f, ok := numericFloat(valueOrNull(args[0]))
		if !ok || f <= 0 {
			return EvalValue{}, core.Newf(core.KindValidation, "$ln requires a positive number")
		}
		return EvalValue{Value: doubleValue(math.Log(f))}, nil
	case "$log10":
		if len(args) != 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "$log10 expects one argument")
		}
		f, ok := numericFloat(valueOrNull(args[0]))
		if !ok || f <= 0 {
			return EvalValue{}, core.Newf(core.KindValidation, "$log10 requires a positive number")
		}
		return EvalValue{Value: doubleValue(math.Log10(f))}, nil
	case "$log":
		if len(args) != 2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$log expects two arguments")
		}
		x, ok1 := numericFloat(valueOrNull(args[0]))
		base, ok2 := numericFloat(valueOrNull(args[1]))
		if !ok1 || !ok2 || x <= 0 || base <= 0 || base == 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "invalid $log arguments")
		}
		return EvalValue{Value: doubleValue(math.Log(x) / math.Log(base))}, nil
	case "$round":
		if len(args) < 1 || len(args) > 2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$round expects one or two arguments")
		}
		f, ok := numericFloat(valueOrNull(args[0]))
		if !ok {
			return EvalValue{}, core.Newf(core.KindValidation, "$round requires a number")
		}
		places := 0
		if len(args) == 2 {
			p, ok := numericFloat(valueOrNull(args[1]))
			if !ok {
				return EvalValue{}, core.Newf(core.KindValidation, "$round place must be numeric")
			}
			places = int(p)
		}
		pow := math.Pow(10, float64(places))
		return EvalValue{Value: doubleValue(math.Round(f*pow) / pow)}, nil
	case "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$cmp":
		if len(args) != 2 {
			return EvalValue{}, core.Newf(core.KindValidation, "%s expects two arguments", op)
		}
		c := compareVal(valueOrNull(args[0]), valueOrNull(args[1]))
		switch op {
		case "$eq":
			return EvalValue{Value: boolValue(c == 0)}, nil
		case "$ne":
			return EvalValue{Value: boolValue(c != 0)}, nil
		case "$gt":
			return EvalValue{Value: boolValue(c > 0)}, nil
		case "$gte":
			return EvalValue{Value: boolValue(c >= 0)}, nil
		case "$lt":
			return EvalValue{Value: boolValue(c < 0)}, nil
		case "$lte":
			return EvalValue{Value: boolValue(c <= 0)}, nil
		default:
			return EvalValue{Value: intValue(int64(c))}, nil
		}
	case "$and":
		for _, a := range args {
			if !truthy(valueOrNull(a)) {
				return EvalValue{Value: boolValue(false)}, nil
			}
		}
		return EvalValue{Value: boolValue(true)}, nil
	case "$or":
		for _, a := range args {
			if truthy(valueOrNull(a)) {
				return EvalValue{Value: boolValue(true)}, nil
			}
		}
		return EvalValue{Value: boolValue(false)}, nil
	case "$not":
		if len(args) != 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "$not expects one argument")
		}
		return EvalValue{Value: boolValue(!truthy(valueOrNull(args[0])))}, nil
	case "$concat":
		var b strings.Builder
		for _, a := range args {
			v := valueOrNull(a)
			if v.Kind == core.KindNull || a.Missing {
				return EvalValue{Value: nullValue()}, nil
			}
			if v.Kind != core.KindString {
				return EvalValue{}, core.Newf(core.KindValidation, "$concat requires string arguments")
			}
			b.WriteString(v.Str)
		}
		return EvalValue{Value: strValue(b.String())}, nil
	case "$toLower", "$toUpper":
		if len(args) != 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "%s expects one argument", op)
		}
		v := valueOrNull(args[0])
		if v.Kind == core.KindNull {
			return EvalValue{Value: strValue("")}, nil
		}
		if v.Kind != core.KindString {
			return EvalValue{}, core.Newf(core.KindValidation, "%s requires a string", op)
		}
		if op == "$toLower" {
			return EvalValue{Value: strValue(strings.ToLower(v.Str))}, nil
		}
		return EvalValue{Value: strValue(strings.ToUpper(v.Str))}, nil
	case "$strLenCP", "$strLenBytes":
		if len(args) != 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "%s expects one argument", op)
		}
		v := valueOrNull(args[0])
		if v.Kind != core.KindString {
			return EvalValue{}, core.Newf(core.KindValidation, "%s requires a string", op)
		}
		if op == "$strLenCP" {
			return EvalValue{Value: intValue(int64(utf8.RuneCountInString(v.Str)))}, nil
		}
		return EvalValue{Value: intValue(int64(len(v.Str)))}, nil
	case "$substr", "$substrBytes", "$substrCP":
		return evalSubstr(op, args)
	case "$strcasecmp":
		if len(args) != 2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$strcasecmp expects two arguments")
		}
		a, ok1 := stringOperand(args[0])
		b, ok2 := stringOperand(args[1])
		if !ok1 || !ok2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$strcasecmp requires strings")
		}
		return EvalValue{Value: intValue(int64(strings.Compare(strings.ToLower(a), strings.ToLower(b))))}, nil
	case "$split":
		if len(args) != 2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$split expects two arguments")
		}
		s, ok1 := stringOperand(args[0])
		delim, ok2 := stringOperand(args[1])
		if !ok1 || !ok2 || delim == "" {
			return EvalValue{}, core.Newf(core.KindValidation, "$split requires a non-empty delimiter")
		}
		parts := strings.Split(s, delim)
		out := make([]core.Value, len(parts))
		for i, p := range parts {
			out[i] = strValue(p)
		}
		return EvalValue{Value: arrayValue(out)}, nil
	case "$trim", "$ltrim", "$rtrim":
		if len(args) != 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "%s expects one argument", op)
		}
		v := valueOrNull(args[0])
		if v.Kind != core.KindDocument {
			if v.Kind == core.KindNull {
				return EvalValue{Value: nullValue()}, nil
			}
			return EvalValue{}, core.Newf(core.KindValidation, "%s requires a document argument", op)
		}
		inputV, ok := docFieldValue(v.Doc, "input")
		if !ok || inputV.Kind != core.KindString {
			return EvalValue{Value: nullValue()}, nil
		}
		cutset := " \t\n\r\v\f"
		if charsV, ok := docFieldValue(v.Doc, "chars"); ok && charsV.Kind == core.KindString {
			cutset = charsV.Str
		}
		s := inputV.Str
		switch op {
		case "$ltrim":
			s = strings.TrimLeft(s, cutset)
		case "$rtrim":
			s = strings.TrimRight(s, cutset)
		default:
			s = strings.Trim(s, cutset)
		}
		return EvalValue{Value: strValue(s)}, nil
	case "$replaceOne", "$replaceAll":
		if len(args) != 3 {
			return EvalValue{}, core.Newf(core.KindValidation, "%s expects three arguments", op)
		}
		a, ok1 := stringOperand(args[0])
		find, ok2 := stringOperand(args[1])
		repl, ok3 := stringOperand(args[2])
		if !ok1 || !ok2 || !ok3 || find == "" {
			return EvalValue{}, core.Newf(core.KindValidation, "%s requires string arguments with non-empty find", op)
		}
		if op == "$replaceOne" {
			return EvalValue{Value: strValue(strings.Replace(a, find, repl, 1))}, nil
		}
		return EvalValue{Value: strValue(strings.ReplaceAll(a, find, repl))}, nil
	case "$regexMatch", "$regexFind", "$regexFindAll":
		return evalRegexOp(op, args)
	case "$arrayElemAt":
		if len(args) != 2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$arrayElemAt expects two arguments")
		}
		arr, ok := args[0].Value, true
		if arr.Kind != core.KindArray {
			return EvalValue{}, core.Newf(core.KindValidation, "$arrayElemAt requires an array")
		}
		idxF, ok := numericFloat(valueOrNull(args[1]))
		if !ok {
			return EvalValue{}, core.Newf(core.KindValidation, "$arrayElemAt index must be numeric")
		}
		idx := int(idxF)
		if idx < 0 {
			idx = len(arr.Array) + idx
		}
		if idx < 0 || idx >= len(arr.Array) {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return EvalValue{Value: arr.Array[idx]}, nil
	case "$size":
		if len(args) != 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "$size expects one argument")
		}
		v := valueOrNull(args[0])
		if v.Kind != core.KindArray {
			return EvalValue{}, core.Newf(core.KindValidation, "$size requires an array")
		}
		return EvalValue{Value: intValue(int64(len(v.Array)))}, nil
	case "$isArray":
		if len(args) != 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "$isArray expects one argument")
		}
		return EvalValue{Value: boolValue(args[0].Value.Kind == core.KindArray)}, nil
	case "$isNumber":
		if len(args) != 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "$isNumber expects one argument")
		}
		return EvalValue{Value: boolValue(args[0].Value.IsNumber())}, nil
	case "$slice":
		return evalSlice(args)
	case "$concatArrays":
		return evalConcatArrays(args)
	case "$reverseArray":
		if len(args) != 1 || args[0].Value.Kind != core.KindArray {
			return EvalValue{}, core.Newf(core.KindValidation, "$reverseArray requires an array")
		}
		src := args[0].Value.Array
		out := make([]core.Value, len(src))
		for i := range src {
			out[len(src)-1-i] = src[i].Clone()
		}
		return EvalValue{Value: arrayValue(out)}, nil
	case "$first":
		if len(args) != 1 || args[0].Value.Kind != core.KindArray {
			return EvalValue{}, core.Newf(core.KindValidation, "$first requires an array")
		}
		if len(args[0].Value.Array) == 0 {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return EvalValue{Value: args[0].Value.Array[0]}, nil
	case "$last":
		if len(args) != 1 || args[0].Value.Kind != core.KindArray {
			return EvalValue{}, core.Newf(core.KindValidation, "$last requires an array")
		}
		arr := args[0].Value.Array
		if len(arr) == 0 {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return EvalValue{Value: arr[len(arr)-1]}, nil
	case "$in":
		if len(args) != 2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$in expects two arguments")
		}
		if args[1].Value.Kind != core.KindArray {
			return EvalValue{}, core.Newf(core.KindValidation, "$in second argument must be an array")
		}
		target := valueOrNull(args[0])
		for _, v := range args[1].Value.Array {
			if core.EqualBSON(target, v) {
				return EvalValue{Value: boolValue(true)}, nil
			}
		}
		return EvalValue{Value: boolValue(false)}, nil
	case "$indexOfArray":
		return evalIndexOfArray(args)
	case "$range":
		if len(args) < 2 || len(args) > 3 {
			return EvalValue{}, core.Newf(core.KindValidation, "$range expects 2 or 3 arguments")
		}
		startF, ok1 := numericFloat(valueOrNull(args[0]))
		endF, ok2 := numericFloat(valueOrNull(args[1]))
		stepF := 1.0
		if len(args) == 3 {
			s, ok3 := numericFloat(valueOrNull(args[2]))
			if !ok3 {
				return EvalValue{}, core.Newf(core.KindValidation, "$range step must be numeric")
			}
			stepF = s
		}
		if !ok1 || !ok2 || stepF == 0 {
			return EvalValue{}, core.Newf(core.KindValidation, "$range requires integer bounds and non-zero step")
		}
		start, end, step := int64(startF), int64(endF), int64(stepF)
		if step == 0 || (end-start)*step > 0 && (end-start)/step > 1_000_000 {
			return EvalValue{}, core.Newf(core.KindValidation, "$range too large")
		}
		var out []core.Value
		for i := start; (step > 0 && i < end) || (step < 0 && i > end); i += step {
			out = append(out, intValue(i))
		}
		return EvalValue{Value: arrayValue(out)}, nil
	case "$objectToArray":
		if len(args) != 1 || args[0].Value.Kind != core.KindDocument {
			return EvalValue{}, core.Newf(core.KindValidation, "$objectToArray requires a document")
		}
		out := make([]core.Value, 0, len(args[0].Value.Doc))
		for _, f := range args[0].Value.Doc {
			out = append(out, docValue(core.Document{{Key: "k", Value: strValue(f.Key)}, {Key: "v", Value: f.Value.Clone()}}))
		}
		return EvalValue{Value: arrayValue(out)}, nil
	case "$arrayToObject":
		if len(args) != 1 || args[0].Value.Kind != core.KindArray {
			return EvalValue{}, core.Newf(core.KindValidation, "$arrayToObject requires an array")
		}
		out := core.Document{}
		for _, el := range args[0].Value.Array {
			switch el.Kind {
			case core.KindArray:
				if len(el.Array) != 2 || el.Array[0].Kind != core.KindString {
					return EvalValue{}, core.Newf(core.KindValidation, "$arrayToObject array entries must be [key, value]")
				}
				codec.Set(&out, el.Array[0].Str, el.Array[1].Clone())
			case core.KindDocument:
				kv, ok1 := docFieldValue(el.Doc, "k")
				vv, ok2 := docFieldValue(el.Doc, "v")
				if !ok1 || kv.Kind != core.KindString {
					return EvalValue{}, core.Newf(core.KindValidation, "$arrayToObject entries must have string k")
				}
				val := vv
				if !ok2 {
					val = nullValue()
				}
				codec.Set(&out, kv.Str, val.Clone())
			default:
				return EvalValue{}, core.Newf(core.KindValidation, "$arrayToObject invalid entry")
			}
		}
		return EvalValue{Value: docValue(out)}, nil
	case "$mergeObjects":
		out := core.Document{}
		for _, a := range args {
			v := valueOrNull(a)
			if v.Kind == core.KindNull || a.Missing {
				continue
			}
			if v.Kind != core.KindDocument {
				return EvalValue{}, core.Newf(core.KindValidation, "$mergeObjects requires document arguments")
			}
			for _, f := range v.Doc {
				codec.Set(&out, f.Key, f.Value.Clone())
			}
		}
		return EvalValue{Value: docValue(out)}, nil
	case "$setUnion", "$setIntersection", "$setDifference", "$setEquals", "$setIsSubset", "$anyElementTrue", "$allElementsTrue":
		return evalSetOp(op, args)
	case "$type":
		if len(args) != 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "$type expects one argument")
		}
		if args[0].Missing || args[0].Remove {
			return EvalValue{Value: strValue("missing")}, nil
		}
		return EvalValue{Value: strValue(args[0].Value.TypeName())}, nil
	case "$toInt", "$toLong", "$toDouble", "$toDecimal", "$toString", "$toBool", "$toDate", "$toObjectId":
		return evalConvertOp(op, args)
	case "$convert":
		return evalConvert(args)
	case "$dateToString":
		return evalDateToString(args)
	case "$year", "$month", "$dayOfMonth", "$hour", "$minute", "$second", "$millisecond", "$dayOfWeek", "$dayOfYear", "$week", "$isoWeek", "$monthDay":
		return evalDatePart(op, args)
	case "$dateFromString":
		return evalDateFromString(args)
	case "$dateAdd":
		return evalDateAdd(args)
	case "$dateDiff":
		return evalDateDiff(args)
	case "$dateTrunc":
		return evalDateTrunc(args)
	case "$getField":
		return evalGetField(args)
	case "$setField":
		return evalSetField(args, false)
	case "$unsetField":
		return evalSetField(args, true)
	default:
		return EvalValue{}, core.Newf(core.KindValidation, "unsupported expression operator %s", op)
	}
}

func stringOperand(v EvalValue) (string, bool) {
	if v.Missing || v.Remove || v.Value.Kind == core.KindNull {
		return "", false
	}
	return v.Value.Str, v.Value.Kind == core.KindString
}

func docFieldValue(doc core.Document, key string) (core.Value, bool) {
	for _, f := range doc {
		if f.Key == key {
			return f.Value, true
		}
	}
	return core.Value{}, false
}

func evalUnaryNumeric(args []EvalValue, fn func(float64) float64) (EvalValue, error) {
	if len(args) != 1 {
		return EvalValue{}, core.Newf(core.KindValidation, "operator expects one argument")
	}
	v := valueOrNull(args[0])
	if v.Kind == core.KindNull || args[0].Missing {
		return EvalValue{Value: nullValue()}, nil
	}
	f, ok := numericFloat(v)
	if !ok {
		return EvalValue{}, core.Newf(core.KindValidation, "operator requires a numeric argument")
	}
	return EvalValue{Value: doubleValue(fn(f))}, nil
}

func evalAdd(args []EvalValue) (EvalValue, error) {
	if len(args) == 0 {
		return EvalValue{Value: intValue(0)}, nil
	}
	var dateMS int64
	hasDate := false
	allInts := true
	intSum := int64(0)
	floatSum := 0.0
	for _, a := range args {
		v := valueOrNull(a)
		if v.Kind == core.KindNull || a.Missing {
			return EvalValue{Value: nullValue()}, nil
		}
		if v.Kind == core.KindDateTime {
			if hasDate {
				return EvalValue{}, core.Newf(core.KindValidation, "$add: only one date operand allowed")
			}
			hasDate = true
			dateMS = v.TimeMs
			continue
		}
		if !v.IsNumber() {
			return EvalValue{}, core.Newf(core.KindValidation, "$add requires numeric/date operands, got %s", v.TypeName())
		}
		switch v.Kind {
		case core.KindInt32:
			intSum += int64(v.Int32)
			floatSum += float64(v.Int32)
		case core.KindInt64:
			intSum += v.Int64
			floatSum += float64(v.Int64)
		default:
			allInts = false
			f, _ := numericFloat(v)
			floatSum += f
		}
	}
	if hasDate {
		if allInts {
			return EvalValue{Value: dateValue(dateMS + intSum)}, nil
		}
		return EvalValue{Value: dateValue(dateMS + int64(floatSum))}, nil
	}
	if allInts {
		return EvalValue{Value: intValue(intSum)}, nil
	}
	return EvalValue{Value: doubleValue(floatSum)}, nil
}

func evalSubtract(args []EvalValue) (EvalValue, error) {
	if len(args) != 2 {
		return EvalValue{}, core.Newf(core.KindValidation, "$subtract expects two arguments")
	}
	a, b := valueOrNull(args[0]), valueOrNull(args[1])
	if a.Kind == core.KindNull || b.Kind == core.KindNull || args[0].Missing || args[1].Missing {
		return EvalValue{Value: nullValue()}, nil
	}
	if a.Kind == core.KindDateTime && b.Kind == core.KindDateTime {
		return EvalValue{Value: longValue(a.TimeMs - b.TimeMs)}, nil
	}
	if a.Kind == core.KindDateTime {
		if !b.IsNumber() {
			return EvalValue{}, core.Newf(core.KindValidation, "$subtract date expects numeric operand")
		}
		f, _ := numericFloat(b)
		return EvalValue{Value: dateValue(a.TimeMs - int64(f))}, nil
	}
	if !a.IsNumber() || !b.IsNumber() {
		return EvalValue{}, core.Newf(core.KindValidation, "$subtract requires numeric operands")
	}
	if isIntegralKind(a.Kind) && isIntegralKind(b.Kind) {
		af, _ := numericFloat(a)
		bf, _ := numericFloat(b)
		return EvalValue{Value: intValue(int64(af - bf))}, nil
	}
	af, _ := numericFloat(a)
	bf, _ := numericFloat(b)
	return EvalValue{Value: doubleValue(af - bf)}, nil
}

func evalMultiply(args []EvalValue) (EvalValue, error) {
	if len(args) < 2 {
		return EvalValue{}, core.Newf(core.KindValidation, "$multiply expects at least two arguments")
	}
	allInts := true
	intProd := int64(1)
	floatProd := 1.0
	for _, a := range args {
		v := valueOrNull(a)
		if v.Kind == core.KindNull || a.Missing {
			return EvalValue{Value: nullValue()}, nil
		}
		if !v.IsNumber() {
			return EvalValue{}, core.Newf(core.KindValidation, "$multiply requires numeric operands")
		}
		switch v.Kind {
		case core.KindInt32:
			intProd *= int64(v.Int32)
			floatProd *= float64(v.Int32)
		case core.KindInt64:
			intProd *= v.Int64
			floatProd *= float64(v.Int64)
		default:
			allInts = false
			f, _ := numericFloat(v)
			floatProd *= f
		}
	}
	if allInts {
		return EvalValue{Value: intValue(intProd)}, nil
	}
	return EvalValue{Value: doubleValue(floatProd)}, nil
}

func evalSubstr(op string, args []EvalValue) (EvalValue, error) {
	if len(args) != 3 {
		return EvalValue{}, core.Newf(core.KindValidation, "%s expects three arguments", op)
	}
	v := valueOrNull(args[0])
	if v.Kind == core.KindNull {
		return EvalValue{Value: strValue("")}, nil
	}
	if v.Kind != core.KindString {
		return EvalValue{}, core.Newf(core.KindValidation, "%s requires a string", op)
	}
	startF, ok1 := numericFloat(valueOrNull(args[1]))
	lenF, ok2 := numericFloat(valueOrNull(args[2]))
	if !ok1 || !ok2 {
		return EvalValue{}, core.Newf(core.KindValidation, "%s bounds must be numeric", op)
	}
	start, length := int(startF), int(lenF)
	if length < 0 {
		return EvalValue{}, core.Newf(core.KindValidation, "%s length must be non-negative", op)
	}
	if op == "$substrCP" {
		runes := []rune(v.Str)
		if start < 0 {
			start = len(runes) + start
		}
		if start < 0 {
			start = 0
		}
		if start >= len(runes) {
			return EvalValue{Value: strValue("")}, nil
		}
		end := start + length
		if end > len(runes) {
			end = len(runes)
		}
		return EvalValue{Value: strValue(string(runes[start:end]))}, nil
	}
	s := v.Str
	if start < 0 || start >= len(s) {
		return EvalValue{Value: strValue("")}, nil
	}
	end := start + length
	if end > len(s) {
		end = len(s)
	}
	return EvalValue{Value: strValue(s[start:end])}, nil
}

func evalSlice(args []EvalValue) (EvalValue, error) {
	if len(args) < 2 || len(args) > 3 {
		return EvalValue{}, core.Newf(core.KindValidation, "$slice expects 2 or 3 arguments")
	}
	arr := valueOrNull(args[0])
	if arr.Kind == core.KindNull {
		return EvalValue{Value: nullValue()}, nil
	}
	if arr.Kind != core.KindArray {
		return EvalValue{}, core.Newf(core.KindValidation, "$slice requires an array")
	}
	n := len(arr.Array)
	var start, count int
	if len(args) == 2 {
		if args[1].Value.Kind == core.KindArray && len(args[1].Value.Array) == 2 {
			sf, ok1 := numericFloat(args[1].Value.Array[0])
			cf, ok2 := numericFloat(args[1].Value.Array[1])
			if !ok1 || !ok2 {
				return EvalValue{}, core.Newf(core.KindValidation, "$slice bounds must be numeric")
			}
			start, count = int(sf), int(cf)
			if start < 0 {
				start = n + start
			}
			if count < 0 {
				return EvalValue{}, core.Newf(core.KindValidation, "$slice count must be non-negative")
			}
		} else {
			nf, ok := numericFloat(valueOrNull(args[1]))
			if !ok {
				return EvalValue{}, core.Newf(core.KindValidation, "$slice count must be numeric")
			}
			count = int(nf)
			if count < 0 {
				start = n + count
				count = -count
			} else {
				start = 0
			}
		}
	} else if args[1].Value.Kind == core.KindArray && len(args[1].Value.Array) == 2 {
		sf, ok1 := numericFloat(args[1].Value.Array[0])
		cf, ok2 := numericFloat(args[1].Value.Array[1])
		if !ok1 || !ok2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$slice bounds must be numeric")
		}
		start, count = int(sf), int(cf)
		if start < 0 {
			start = n + start
		}
		if count < 0 {
			return EvalValue{}, core.Newf(core.KindValidation, "$slice count must be non-negative")
		}
	} else {
		return EvalValue{}, core.Newf(core.KindValidation, "invalid $slice arguments")
	}
	if start < 0 {
		start = 0
	}
	if start > n {
		start = n
	}
	end := start + count
	if end > n {
		end = n
	}
	return EvalValue{Value: arrayValue(append([]core.Value(nil), arr.Array[start:end]...))}, nil
}

func evalConcatArrays(args []EvalValue) (EvalValue, error) {
	if len(args) < 2 {
		return EvalValue{}, core.Newf(core.KindValidation, "$concatArrays expects at least two arguments")
	}
	var out []core.Value
	for _, a := range args {
		v := valueOrNull(a)
		if v.Kind == core.KindNull || a.Missing {
			return EvalValue{Value: nullValue()}, nil
		}
		if v.Kind != core.KindArray {
			return EvalValue{}, core.Newf(core.KindValidation, "$concatArrays requires array arguments")
		}
		out = append(out, v.Array...)
	}
	return EvalValue{Value: arrayValue(out)}, nil
}

func evalIndexOfArray(args []EvalValue) (EvalValue, error) {
	if len(args) < 2 || len(args) > 4 {
		return EvalValue{}, core.Newf(core.KindValidation, "$indexOfArray expects 2-4 arguments")
	}
	arr := valueOrNull(args[0])
	if arr.Kind == core.KindNull {
		return EvalValue{Value: nullValue()}, nil
	}
	if arr.Kind != core.KindArray {
		return EvalValue{}, core.Newf(core.KindValidation, "$indexOfArray requires an array")
	}
	start, end := 0, len(arr.Array)
	if len(args) >= 3 {
		sf, ok := numericFloat(valueOrNull(args[2]))
		if !ok {
			return EvalValue{}, core.Newf(core.KindValidation, "$indexOfArray start must be numeric")
		}
		start = int(sf)
	}
	if len(args) == 4 {
		ef, ok := numericFloat(valueOrNull(args[3]))
		if !ok {
			return EvalValue{}, core.Newf(core.KindValidation, "$indexOfArray end must be numeric")
		}
		end = int(ef)
	}
	if start < 0 {
		start = 0
	}
	if end > len(arr.Array) {
		end = len(arr.Array)
	}
	target := valueOrNull(args[1])
	for i := start; i < end; i++ {
		if core.EqualBSON(arr.Array[i], target) {
			return EvalValue{Value: intValue(int64(i))}, nil
		}
	}
	return EvalValue{Value: intValue(-1)}, nil
}

func dedupeValues(vals []core.Value) []core.Value {
	buckets := map[uint64][]core.Value{}
	var out []core.Value
	add := func(v core.Value) bool {
		h := core.HashValue(v)
		for _, e := range buckets[h] {
			if core.EqualBSON(e, v) {
				return false
			}
		}
		buckets[h] = append(buckets[h], v)
		out = append(out, v)
		return true
	}
	for _, v := range vals {
		add(v)
	}
	return out
}

func evalSetOp(op string, args []EvalValue) (EvalValue, error) {
	arrays := make([][]core.Value, len(args))
	for i, a := range args {
		v := valueOrNull(a)
		if v.Kind == core.KindNull || a.Missing {
			return EvalValue{Value: nullValue()}, nil
		}
		if v.Kind != core.KindArray {
			return EvalValue{}, core.Newf(core.KindValidation, "%s requires array arguments", op)
		}
		arrays[i] = v.Array
	}
	switch op {
	case "$setUnion":
		if len(arrays) == 0 {
			return EvalValue{}, core.Newf(core.KindValidation, "$setUnion expects at least one array")
		}
		var all []core.Value
		for _, a := range arrays {
			all = append(all, a...)
		}
		return EvalValue{Value: arrayValue(dedupeValues(all))}, nil
	case "$setIntersection":
		if len(arrays) == 0 {
			return EvalValue{}, core.Newf(core.KindValidation, "$setIntersection expects at least one array")
		}
		first := dedupeValues(arrays[0])
		var out []core.Value
		for _, v := range first {
			found := true
			for _, other := range arrays[1:] {
				in := false
				for _, o := range other {
					if core.EqualBSON(v, o) {
						in = true
						break
					}
				}
				if !in {
					found = false
					break
				}
			}
			if found {
				out = append(out, v)
			}
		}
		return EvalValue{Value: arrayValue(out)}, nil
	case "$setDifference":
		if len(arrays) != 2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$setDifference expects two arrays")
		}
		var out []core.Value
		for _, v := range dedupeValues(arrays[0]) {
			in := false
			for _, o := range arrays[1] {
				if core.EqualBSON(v, o) {
					in = true
					break
				}
			}
			if !in {
				out = append(out, v)
			}
		}
		return EvalValue{Value: arrayValue(out)}, nil
	case "$setEquals":
		if len(arrays) < 2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$setEquals expects at least two arrays")
		}
		base := dedupeValues(arrays[0])
		for _, other := range arrays[1:] {
			d := dedupeValues(other)
			if len(d) != len(base) {
				return EvalValue{Value: boolValue(false)}, nil
			}
			for _, v := range base {
				in := false
				for _, o := range d {
					if core.EqualBSON(v, o) {
						in = true
						break
					}
				}
				if !in {
					return EvalValue{Value: boolValue(false)}, nil
				}
			}
		}
		return EvalValue{Value: boolValue(true)}, nil
	case "$setIsSubset":
		if len(arrays) != 2 {
			return EvalValue{}, core.Newf(core.KindValidation, "$setIsSubset expects two arrays")
		}
		for _, v := range arrays[0] {
			in := false
			for _, o := range arrays[1] {
				if core.EqualBSON(v, o) {
					in = true
					break
				}
			}
			if !in {
				return EvalValue{Value: boolValue(false)}, nil
			}
		}
		return EvalValue{Value: boolValue(true)}, nil
	case "$anyElementTrue":
		if len(args) != 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "$anyElementTrue expects one array argument")
		}
		for _, v := range arrays[0] {
			if truthy(v) {
				return EvalValue{Value: boolValue(true)}, nil
			}
		}
		return EvalValue{Value: boolValue(false)}, nil
	default: // $allElementsTrue
		if len(args) != 1 {
			return EvalValue{}, core.Newf(core.KindValidation, "$allElementsTrue expects one array argument")
		}
		for _, v := range arrays[0] {
			if !truthy(v) {
				return EvalValue{Value: boolValue(false)}, nil
			}
		}
		return EvalValue{Value: boolValue(true)}, nil
	}
}

func evalConvertOp(op string, args []EvalValue) (EvalValue, error) {
	if len(args) != 1 {
		return EvalValue{}, core.Newf(core.KindValidation, "%s expects one argument", op)
	}
	target := map[string]string{
		"$toInt": "int", "$toLong": "long", "$toDouble": "double", "$toDecimal": "decimal",
		"$toString": "string", "$toBool": "bool", "$toDate": "date", "$toObjectId": "objectId",
	}[op]
	return convertValue(args[0], target, EvalValue{}, false, EvalValue{}, false)
}

func evalConvert(args []EvalValue) (EvalValue, error) {
	if len(args) != 1 {
		return EvalValue{}, core.Newf(core.KindValidation, "$convert expects one document argument")
	}
	v := valueOrNull(args[0])
	if v.Kind != core.KindDocument {
		return EvalValue{}, core.Newf(core.KindValidation, "$convert requires a document argument")
	}
	inputV, ok := docFieldValue(v.Doc, "input")
	if !ok {
		return EvalValue{}, core.Newf(core.KindValidation, "$convert requires input")
	}
	toV, ok := docFieldValue(v.Doc, "to")
	if !ok {
		return EvalValue{}, core.Newf(core.KindValidation, "$convert requires to")
	}
	var target string
	switch toV.Kind {
	case core.KindString:
		target = toV.Str
	default:
		if n, ok := numericFloat(toV); ok {
			target = bsonTypeCodeName(int(n))
		} else {
			return EvalValue{}, core.Newf(core.KindValidation, "$convert invalid to value")
		}
	}
	onError, onErrorSet := EvalValue{}, false
	onNull, onNullSet := EvalValue{}, false
	if ev, ok := docFieldValue(v.Doc, "onError"); ok {
		onError, onErrorSet = EvalValue{Value: ev}, true
	}
	if nv, ok := docFieldValue(v.Doc, "onNull"); ok {
		onNull, onNullSet = EvalValue{Value: nv}, true
	}
	return convertValue(EvalValue{Value: inputV}, target, onError, onErrorSet, onNull, onNullSet)
}

func bsonTypeCodeName(code int) string {
	switch code {
	case 1:
		return "double"
	case 2:
		return "string"
	case 7:
		return "objectId"
	case 8:
		return "bool"
	case 9:
		return "date"
	case 16:
		return "int"
	case 18:
		return "long"
	case 19:
		return "decimal"
	default:
		return ""
	}
}

func convertValue(in EvalValue, target string, onError EvalValue, onErrorSet bool, onNull EvalValue, onNullSet bool) (EvalValue, error) {
	if in.Missing || in.Remove || in.Value.Kind == core.KindNull {
		if onNullSet {
			return onNull, nil
		}
		return EvalValue{Value: nullValue()}, nil
	}
	v := in.Value
	result, err := doConvert(v, target)
	if err != nil {
		if onErrorSet {
			return onError, nil
		}
		return EvalValue{}, err
	}
	return EvalValue{Value: result}, nil
}

func doConvert(v core.Value, target string) (core.Value, error) {
	switch target {
	case "int":
		switch v.Kind {
		case core.KindInt32:
			return v, nil
		case core.KindInt64:
			return intValue(v.Int64), nil
		case core.KindDouble:
			if math.IsNaN(v.Double) || math.IsInf(v.Double, 0) {
				return core.Value{}, core.Newf(core.KindValidation, "cannot convert non-finite to int")
			}
			return intValue(int64(v.Double)), nil
		case core.KindBool:
			if v.Bool {
				return intValue(1), nil
			}
			return intValue(0), nil
		case core.KindString:
			n, err := strconv.ParseInt(strings.TrimSpace(v.Str), 10, 64)
			if err != nil {
				f, ferr := strconv.ParseFloat(strings.TrimSpace(v.Str), 64)
				if ferr != nil {
					return core.Value{}, core.Newf(core.KindValidation, "cannot convert %q to int", v.Str)
				}
				return intValue(int64(f)), nil
			}
			return intValue(n), nil
		case core.KindDateTime:
			return intValue(v.TimeMs), nil
		default:
			return core.Value{}, core.Newf(core.KindValidation, "cannot convert %s to int", v.TypeName())
		}
	case "long":
		switch v.Kind {
		case core.KindInt32:
			return longValue(int64(v.Int32)), nil
		case core.KindInt64:
			return longValue(v.Int64), nil
		case core.KindDouble:
			return longValue(int64(v.Double)), nil
		case core.KindBool:
			if v.Bool {
				return longValue(1), nil
			}
			return longValue(0), nil
		case core.KindString:
			n, err := strconv.ParseInt(strings.TrimSpace(v.Str), 10, 64)
			if err != nil {
				return core.Value{}, core.Newf(core.KindValidation, "cannot convert %q to long", v.Str)
			}
			return longValue(n), nil
		case core.KindDateTime:
			return longValue(v.TimeMs), nil
		default:
			return core.Value{}, core.Newf(core.KindValidation, "cannot convert %s to long", v.TypeName())
		}
	case "double", "decimal":
		switch v.Kind {
		case core.KindInt32:
			return doubleValue(float64(v.Int32)), nil
		case core.KindInt64:
			return doubleValue(float64(v.Int64)), nil
		case core.KindDouble:
			return v, nil
		case core.KindDecimal128:
			f, _ := numericFloat(v)
			return doubleValue(f), nil
		case core.KindBool:
			if v.Bool {
				return doubleValue(1), nil
			}
			return doubleValue(0), nil
		case core.KindString:
			f, err := strconv.ParseFloat(strings.TrimSpace(v.Str), 64)
			if err != nil {
				return core.Value{}, core.Newf(core.KindValidation, "cannot convert %q to double", v.Str)
			}
			return doubleValue(f), nil
		case core.KindDateTime:
			return doubleValue(float64(v.TimeMs)), nil
		default:
			return core.Value{}, core.Newf(core.KindValidation, "cannot convert %s to double", v.TypeName())
		}
	case "bool":
		if v.Kind == core.KindNull {
			return boolValue(false), nil
		}
		return boolValue(truthy(v)), nil
	case "string":
		switch v.Kind {
		case core.KindString:
			return v, nil
		case core.KindInt32:
			return strValue(strconv.FormatInt(int64(v.Int32), 10)), nil
		case core.KindInt64:
			return strValue(strconv.FormatInt(v.Int64, 10)), nil
		case core.KindDouble:
			return strValue(formatDouble(v.Double)), nil
		case core.KindBool:
			if v.Bool {
				return strValue("true"), nil
			}
			return strValue("false"), nil
		case core.KindDateTime:
			return strValue(time.UnixMilli(v.TimeMs).UTC().Format("2006-01-02T15:04:05.000Z")), nil
		case core.KindObjectIDValue:
			return strValue(hex.EncodeToString(v.OID[:])), nil
		case core.KindNull:
			return strValue("null"), nil
		default:
			return core.Value{}, core.Newf(core.KindValidation, "cannot convert %s to string", v.TypeName())
		}
	case "date":
		switch v.Kind {
		case core.KindDateTime:
			return v, nil
		case core.KindInt32:
			return dateValue(int64(v.Int32)), nil
		case core.KindInt64:
			return dateValue(v.Int64), nil
		case core.KindDouble:
			return dateValue(int64(v.Double)), nil
		case core.KindString:
			t, err := parseDateString(v.Str)
			if err != nil {
				return core.Value{}, err
			}
			return dateValue(t.UnixMilli()), nil
		default:
			return core.Value{}, core.Newf(core.KindValidation, "cannot convert %s to date", v.TypeName())
		}
	case "objectId":
		if v.Kind == core.KindObjectIDValue {
			return v, nil
		}
		if v.Kind == core.KindString && len(v.Str) == 24 {
			b, err := hex.DecodeString(v.Str)
			if err == nil {
				var oid core.ObjectID
				copy(oid[:], b)
				return core.Value{Kind: core.KindObjectIDValue, OID: oid}, nil
			}
		}
		return core.Value{}, core.Newf(core.KindValidation, "cannot convert to objectId")
	default:
		return core.Value{}, core.Newf(core.KindValidation, "unsupported $convert target %q", target)
	}
}

func formatDouble(f float64) string {
	if f == math.Trunc(f) && math.Abs(f) < 1e15 {
		return strconv.FormatFloat(f, 'f', 0, 64)
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

var dateLayouts = []string{
	time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05.999Z07:00", "2006-01-02T15:04:05.999",
	"2006-01-02 15:04:05.999", "2006-01-02 15:04:05", "2006-01-02",
}

func parseDateString(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	for _, layout := range dateLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, core.Newf(core.KindValidation, "cannot parse date %q", s)
}

func dateArg(args []EvalValue) (time.Time, bool, error) {
	if len(args) != 1 {
		return time.Time{}, false, core.Newf(core.KindValidation, "date operator expects one argument")
	}
	v := valueOrNull(args[0])
	if v.Kind == core.KindDocument {
		dv, ok := docFieldValue(v.Doc, "date")
		if !ok {
			return time.Time{}, false, core.Newf(core.KindValidation, "date operator document requires date")
		}
		v = dv
	}
	if v.Kind == core.KindNull {
		return time.Time{}, false, nil
	}
	if v.Kind != core.KindDateTime {
		return time.Time{}, false, core.Newf(core.KindValidation, "date operator requires a date")
	}
	return time.UnixMilli(v.TimeMs).UTC(), true, nil
}

func evalDatePart(op string, args []EvalValue) (EvalValue, error) {
	t, ok, err := dateArg(args)
	if err != nil {
		return EvalValue{}, err
	}
	if !ok {
		return EvalValue{Value: nullValue()}, nil
	}
	var n int
	switch op {
	case "$year":
		n = t.Year()
	case "$month":
		n = int(t.Month())
	case "$dayOfMonth":
		n = t.Day()
	case "$hour":
		n = t.Hour()
	case "$minute":
		n = t.Minute()
	case "$second":
		n = t.Second()
	case "$millisecond":
		n = t.Nanosecond() / int(time.Millisecond)
	case "$dayOfWeek":
		n = int(t.Weekday()) + 1
	case "$dayOfYear":
		n = t.YearDay()
	case "$week":
		_, w := t.ISOWeek()
		n = w
	case "$isoWeek":
		_, w := t.ISOWeek()
		n = w
	case "$monthDay":
		n = int(t.Month())*100 + t.Day()
	default:
		return EvalValue{}, core.Newf(core.KindValidation, "unknown date part %s", op)
	}
	return EvalValue{Value: intValue(int64(n))}, nil
}

func evalDateToString(args []EvalValue) (EvalValue, error) {
	if len(args) != 1 {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateToString expects one document argument")
	}
	v := valueOrNull(args[0])
	if v.Kind == core.KindNull {
		return EvalValue{Value: nullValue()}, nil
	}
	if v.Kind != core.KindDocument {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateToString requires a document argument")
	}
	dv, ok := docFieldValue(v.Doc, "date")
	if !ok || dv.Kind == core.KindNull {
		return EvalValue{Value: nullValue()}, nil
	}
	if dv.Kind != core.KindDateTime {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateToString date must be a date")
	}
	t := time.UnixMilli(dv.TimeMs).UTC()
	format := "%Y-%m-%dT%H:%M:%S.%LZ"
	if fv, ok := docFieldValue(v.Doc, "format"); ok && fv.Kind == core.KindString {
		format = fv.Str
	}
	var b strings.Builder
	for i := 0; i < len(format); i++ {
		if format[i] != '%' || i+1 >= len(format) {
			b.WriteByte(format[i])
			continue
		}
		i++
		switch format[i] {
		case 'Y':
			fmt.Fprintf(&b, "%04d", t.Year())
		case 'm':
			fmt.Fprintf(&b, "%02d", int(t.Month()))
		case 'd':
			fmt.Fprintf(&b, "%02d", t.Day())
		case 'H':
			fmt.Fprintf(&b, "%02d", t.Hour())
		case 'M':
			fmt.Fprintf(&b, "%02d", t.Minute())
		case 'S':
			fmt.Fprintf(&b, "%02d", t.Second())
		case 'L':
			fmt.Fprintf(&b, "%03d", t.Nanosecond()/int(time.Millisecond))
		case 'j':
			fmt.Fprintf(&b, "%03d", t.YearDay())
		case 'w':
			fmt.Fprintf(&b, "%d", int(t.Weekday())+1)
		case 'u':
			iso := int(t.Weekday())
			if iso == 0 {
				iso = 7
			}
			fmt.Fprintf(&b, "%d", iso)
		case 'z':
			b.WriteString("+0000")
		case 'Z':
			b.WriteString("+00:00")
		case '%':
			b.WriteByte('%')
		default:
			b.WriteByte('%')
			b.WriteByte(format[i])
		}
	}
	return EvalValue{Value: strValue(b.String())}, nil
}

func evalDateFromString(args []EvalValue) (EvalValue, error) {
	if len(args) != 1 {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateFromString expects one document argument")
	}
	v := valueOrNull(args[0])
	if v.Kind != core.KindDocument {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateFromString requires a document")
	}
	ds, ok := docFieldValue(v.Doc, "dateString")
	if !ok || ds.Kind == core.KindNull {
		return EvalValue{Value: nullValue()}, nil
	}
	if ds.Kind != core.KindString {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateFromString dateString must be string")
	}
	var t time.Time
	var err error
	if fv, ok := docFieldValue(v.Doc, "format"); ok && fv.Kind == core.KindString {
		t, err = parseMongoDateFormat(fv.Str, ds.Str)
	} else {
		t, err = parseDateString(ds.Str)
	}
	if err != nil {
		if oe, ok := docFieldValue(v.Doc, "onError"); ok {
			return EvalValue{Value: oe}, nil
		}
		return EvalValue{}, err
	}
	return EvalValue{Value: dateValue(t.UnixMilli())}, nil
}

func parseMongoDateFormat(format, value string) (time.Time, error) {
	var layout strings.Builder
	for i := 0; i < len(format); i++ {
		if format[i] != '%' || i+1 >= len(format) {
			layout.WriteByte(format[i])
			continue
		}
		i++
		switch format[i] {
		case 'Y':
			layout.WriteString("2006")
		case 'm':
			layout.WriteString("01")
		case 'd':
			layout.WriteString("02")
		case 'H':
			layout.WriteString("15")
		case 'M':
			layout.WriteString("04")
		case 'S':
			layout.WriteString("05")
		case 'L':
			layout.WriteString("000")
		case 'Z':
			layout.WriteString("Z07:00")
		case 'z':
			layout.WriteString("-0700")
		default:
			layout.WriteByte('%')
			layout.WriteByte(format[i])
		}
	}
	t, err := time.Parse(layout.String(), value)
	if err != nil {
		return time.Time{}, core.Newf(core.KindValidation, "cannot parse date %q with format %q", value, format)
	}
	return t.UTC(), nil
}

func evalDateAdd(args []EvalValue) (EvalValue, error) {
	if len(args) != 1 {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateAdd expects one document argument")
	}
	v := valueOrNull(args[0])
	if v.Kind != core.KindDocument {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateAdd requires a document")
	}
	sd, ok := docFieldValue(v.Doc, "startDate")
	if !ok || sd.Kind == core.KindNull {
		return EvalValue{Value: nullValue()}, nil
	}
	if sd.Kind != core.KindDateTime {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateAdd startDate must be a date")
	}
	unitV, ok := docFieldValue(v.Doc, "unit")
	if !ok || unitV.Kind != core.KindString {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateAdd requires a unit string")
	}
	amtV, ok := docFieldValue(v.Doc, "amount")
	if !ok {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateAdd requires amount")
	}
	amt, ok := numericFloat(amtV)
	if !ok {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateAdd amount must be numeric")
	}
	t := time.UnixMilli(sd.TimeMs).UTC()
	n := int64(amt)
	switch strings.ToLower(unitV.Str) {
	case "year":
		t = t.AddDate(int(n), 0, 0)
	case "quarter":
		t = t.AddDate(0, int(n)*3, 0)
	case "month":
		t = t.AddDate(0, int(n), 0)
	case "week":
		t = t.AddDate(0, 0, int(n)*7)
	case "day":
		t = t.AddDate(0, 0, int(n))
	case "hour":
		t = t.Add(time.Duration(n) * time.Hour)
	case "minute":
		t = t.Add(time.Duration(n) * time.Minute)
	case "second":
		t = t.Add(time.Duration(n) * time.Second)
	case "millisecond":
		t = t.Add(time.Duration(n) * time.Millisecond)
	default:
		return EvalValue{}, core.Newf(core.KindValidation, "unsupported $dateAdd unit %q", unitV.Str)
	}
	return EvalValue{Value: dateValue(t.UnixMilli())}, nil
}

func evalDateDiff(args []EvalValue) (EvalValue, error) {
	if len(args) != 1 {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateDiff expects one document argument")
	}
	v := valueOrNull(args[0])
	if v.Kind != core.KindDocument {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateDiff requires a document")
	}
	sd, ok1 := docFieldValue(v.Doc, "startDate")
	ed, ok2 := docFieldValue(v.Doc, "endDate")
	if !ok1 || !ok2 {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateDiff requires startDate and endDate")
	}
	if sd.Kind == core.KindNull || ed.Kind == core.KindNull {
		return EvalValue{Value: nullValue()}, nil
	}
	if sd.Kind != core.KindDateTime || ed.Kind != core.KindDateTime {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateDiff dates must be dates")
	}
	unitV, ok := docFieldValue(v.Doc, "unit")
	if !ok || unitV.Kind != core.KindString {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateDiff requires a unit string")
	}
	start := time.UnixMilli(sd.TimeMs).UTC()
	end := time.UnixMilli(ed.TimeMs).UTC()
	var diff int64
	switch strings.ToLower(unitV.Str) {
	case "year":
		diff = int64(end.Year() - start.Year())
		if end.YearDay() < start.YearDay() || (end.YearDay() == start.YearDay() && (end.Hour() < start.Hour() || (end.Hour() == start.Hour() && end.Minute() < start.Minute()))) {
			// use full time comparison
			if end.Before(start.AddDate(int(diff), 0, 0)) {
				diff--
			}
		}
	case "quarter":
		diff = monthsBetween(start, end) / 3
	case "month":
		diff = monthsBetween(start, end)
	case "week":
		diff = int64(end.Sub(start) / (7 * 24 * time.Hour))
	case "day":
		diff = int64(end.Sub(start) / (24 * time.Hour))
	case "hour":
		diff = int64(end.Sub(start) / time.Hour)
	case "minute":
		diff = int64(end.Sub(start) / time.Minute)
	case "second":
		diff = int64(end.Sub(start) / time.Second)
	case "millisecond":
		diff = end.UnixMilli() - start.UnixMilli()
	default:
		return EvalValue{}, core.Newf(core.KindValidation, "unsupported $dateDiff unit %q", unitV.Str)
	}
	return EvalValue{Value: longValue(diff)}, nil
}

func monthsBetween(start, end time.Time) int64 {
	m := (end.Year()-start.Year())*12 + int(end.Month()-start.Month())
	if end.Before(start.AddDate(0, m, 0)) {
		m--
	}
	return int64(m)
}

func evalDateTrunc(args []EvalValue) (EvalValue, error) {
	if len(args) != 1 {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateTrunc expects one document argument")
	}
	v := valueOrNull(args[0])
	if v.Kind != core.KindDocument {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateTrunc requires a document")
	}
	dv, ok := docFieldValue(v.Doc, "date")
	if !ok || dv.Kind == core.KindNull {
		return EvalValue{Value: nullValue()}, nil
	}
	if dv.Kind != core.KindDateTime {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateTrunc date must be a date")
	}
	unitV, ok := docFieldValue(v.Doc, "unit")
	if !ok || unitV.Kind != core.KindString {
		return EvalValue{}, core.Newf(core.KindValidation, "$dateTrunc requires a unit string")
	}
	binSize := int64(1)
	if bv, ok := docFieldValue(v.Doc, "binSize"); ok {
		bf, _ := numericFloat(bv)
		if int64(bf) > 0 {
			binSize = int64(bf)
		}
	}
	t := time.UnixMilli(dv.TimeMs).UTC()
	var truncated time.Time
	switch strings.ToLower(unitV.Str) {
	case "year":
		year := t.Year() - (t.Year() % int(binSize))
		truncated = time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC)
	case "quarter":
		q := (int(t.Month()) - 1) / 3
		month := time.Month(q*3 + 1)
		truncated = time.Date(t.Year(), month, 1, 0, 0, 0, 0, time.UTC)
	case "month":
		months := int64(t.Year())*12 + int64(t.Month()-1)
		months -= months % binSize
		truncated = time.Date(int(months/12), time.Month(months%12+1), 1, 0, 0, 0, 0, time.UTC)
	case "week":
		day := (int(t.Weekday()) + 0) % 7
		base := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -day)
		truncated = base
	case "day":
		base := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
		days := int64(base.Unix() / 86400)
		days -= days % binSize
		truncated = time.Unix(days*86400, 0).UTC()
	case "hour":
		base := t.Truncate(time.Hour)
		hours := base.Unix() / 3600
		hours -= hours % binSize
		truncated = time.Unix(hours*3600, 0).UTC()
	case "minute":
		base := t.Truncate(time.Minute)
		mins := base.Unix() / 60
		mins -= mins % binSize
		truncated = time.Unix(mins*60, 0).UTC()
	case "second":
		base := t.Truncate(time.Second)
		secs := base.Unix()
		secs -= secs % binSize
		truncated = time.Unix(secs, 0).UTC()
	case "millisecond":
		ms := t.UnixMilli()
		ms -= ms % binSize
		truncated = time.UnixMilli(ms).UTC()
	default:
		return EvalValue{}, core.Newf(core.KindValidation, "unsupported $dateTrunc unit %q", unitV.Str)
	}
	return EvalValue{Value: dateValue(truncated.UnixMilli())}, nil
}

func evalGetField(args []EvalValue) (EvalValue, error) {
	if len(args) == 1 && args[0].Value.Kind == core.KindDocument {
		doc := args[0].Value.Doc
		fv, ok := docFieldValue(doc, "field")
		if !ok || fv.Kind != core.KindString {
			return EvalValue{}, core.Newf(core.KindValidation, "$getField requires string field")
		}
		iv, ok := docFieldValue(doc, "input")
		if !ok || iv.Kind != core.KindDocument {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		v, ok := docFieldValue(iv.Doc, fv.Str)
		if !ok {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		return EvalValue{Value: v}, nil
	}
	if len(args) < 1 || len(args) > 2 {
		return EvalValue{}, core.Newf(core.KindValidation, "$getField expects a field name")
	}
	if args[0].Value.Kind != core.KindString {
		return EvalValue{}, core.Newf(core.KindValidation, "$getField field must be a string")
	}
	name := args[0].Value.Str
	var doc core.Document
	if len(args) == 2 {
		v := valueOrNull(args[1])
		if v.Kind != core.KindDocument {
			return EvalValue{Value: nullValue(), Missing: true}, nil
		}
		doc = v.Doc
	}
	v, ok := docFieldValue(doc, name)
	if !ok {
		return EvalValue{Value: nullValue(), Missing: true}, nil
	}
	return EvalValue{Value: v}, nil
}

func evalSetField(args []EvalValue, unset bool) (EvalValue, error) {
	if len(args) != 1 || args[0].Value.Kind != core.KindDocument {
		return EvalValue{}, core.Newf(core.KindValidation, "$setField expects one document argument")
	}
	doc := args[0].Value.Doc
	fieldV, ok := docFieldValue(doc, "field")
	if !ok || fieldV.Kind != core.KindString {
		return EvalValue{}, core.Newf(core.KindValidation, "$setField requires a string field")
	}
	inputV, ok := docFieldValue(doc, "input")
	if !ok || inputV.Kind != core.KindDocument {
		return EvalValue{}, core.Newf(core.KindValidation, "$setField requires document input")
	}
	out := inputV.Doc.Clone()
	if unset {
		codec.Remove(&out, fieldV.Str)
	} else {
		valV, ok := docFieldValue(doc, "value")
		if !ok {
			valV = nullValue()
		}
		codec.Set(&out, fieldV.Str, valV.Clone())
	}
	return EvalValue{Value: docValue(out)}, nil
}

func evalRegexOp(op string, args []EvalValue) (EvalValue, error) {
	var input, patternV EvalValue
	var options string
	if len(args) == 1 && args[0].Value.Kind == core.KindDocument {
		doc := args[0].Value.Doc
		iv, ok := docFieldValue(doc, "input")
		if !ok {
			return EvalValue{}, core.Newf(core.KindValidation, "%s requires input", op)
		}
		input = EvalValue{Value: iv}
		pv, ok := docFieldValue(doc, "regex")
		if !ok {
			return EvalValue{}, core.Newf(core.KindValidation, "%s requires regex", op)
		}
		patternV = EvalValue{Value: pv}
		if ov, ok := docFieldValue(doc, "options"); ok && ov.Kind == core.KindString {
			options = ov.Str
		}
	} else {
		if len(args) < 2 || len(args) > 3 {
			return EvalValue{}, core.Newf(core.KindValidation, "%s expects input, regex and optional options", op)
		}
		input = args[0]
		patternV = args[1]
		if len(args) == 3 && args[2].Value.Kind == core.KindString {
			options = args[2].Value.Str
		}
	}
	inputV := valueOrNull(input)
	pattern := ""
	regexV := valueOrNull(patternV)
	switch regexV.Kind {
	case core.KindString:
		pattern = regexV.Str
	case core.KindRegex:
		pattern = regexV.Regex
		options = regexV.RegexOptions
	default:
		return EvalValue{}, core.Newf(core.KindValidation, "%s requires a regex", op)
	}
	input = EvalValue{Value: inputV}
	if inputV.Kind == core.KindNull {
		if op == "$regexMatch" {
			return EvalValue{Value: boolValue(false)}, nil
		}
		return EvalValue{Value: nullValue()}, nil
	}
	if inputV.Kind != core.KindString {
		return EvalValue{}, core.Newf(core.KindValidation, "%s input must be a string", op)
	}
	flags := ""
	for _, c := range options {
		switch c {
		case 'i', 's', 'm':
			flags += string(c)
		}
	}
	if flags != "" {
		pattern = "(?" + flags + ")" + pattern
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return EvalValue{}, core.Newf(core.KindValidation, "invalid regex: %v", err)
	}
	str := inputV.Str
	switch op {
	case "$regexMatch":
		return EvalValue{Value: boolValue(re.MatchString(str))}, nil
	case "$regexFind":
		loc := re.FindStringSubmatchIndex(str)
		if loc == nil {
			return EvalValue{Value: nullValue()}, nil
		}
		match := str[loc[0]:loc[1]]
		captures := []core.Value{}
		for i := 2; i+1 < len(loc); i += 2 {
			if loc[i] < 0 {
				captures = append(captures, nullValue())
			} else {
				captures = append(captures, strValue(str[loc[i]:loc[i+1]]))
			}
		}
		return EvalValue{Value: docValue(core.Document{
			{Key: "match", Value: strValue(match)},
			{Key: "idx", Value: intValue(int64(loc[0]))},
			{Key: "captures", Value: arrayValue(captures)},
		})}, nil
	default:
		all := re.FindAllStringSubmatchIndex(str, -1)
		out := make([]core.Value, 0, len(all))
		for _, loc := range all {
			match := str[loc[0]:loc[1]]
			var captures []core.Value
			for i := 2; i+1 < len(loc); i += 2 {
				if loc[i] < 0 {
					captures = append(captures, nullValue())
				} else {
					captures = append(captures, strValue(str[loc[i]:loc[i+1]]))
				}
			}
			out = append(out, docValue(core.Document{
				{Key: "match", Value: strValue(match)},
				{Key: "idx", Value: intValue(int64(loc[0]))},
				{Key: "captures", Value: arrayValue(captures)},
			}))
		}
		return EvalValue{Value: arrayValue(out)}, nil
	}
}

// --- JSON value -> Expr parser ---

// ParseExpressionValue parses an MQL aggregation expression from its decoded
// BSON value into the typed Expr AST.
func ParseExpressionValue(v core.Value) (Expr, error) {
	return parseExpressionValueDepth(v, 0)
}

func parseExpressionValueDepth(v core.Value, depth int) (Expr, error) {
	if depth > 64 {
		return nil, core.Newf(core.KindValidation, "expression nesting too deep")
	}
	switch v.Kind {
	case core.KindString:
		if strings.HasPrefix(v.Str, "$$") {
			return Variable{Name: strings.TrimPrefix(v.Str, "$$")}, nil
		}
		if strings.HasPrefix(v.Str, "$") {
			return FieldPath{Path: strings.TrimPrefix(v.Str, "$")}, nil
		}
		return Literal{Value: v}, nil
	case core.KindDocument:
		if len(v.Doc) == 1 && strings.HasPrefix(v.Doc[0].Key, "$") {
			return parseOperatorExpr(v.Doc[0].Key, v.Doc[0].Value, depth+1)
		}
		fields := make([]ObjectField, 0, len(v.Doc))
		for _, f := range v.Doc {
			e, err := parseExpressionValueDepth(f.Value, depth+1)
			if err != nil {
				return nil, err
			}
			fields = append(fields, ObjectField{Key: f.Key, Value: e})
		}
		return ObjectExpr{Fields: fields}, nil
	case core.KindArray:
		elems := make([]Expr, 0, len(v.Array))
		for _, el := range v.Array {
			e, err := parseExpressionValueDepth(el, depth+1)
			if err != nil {
				return nil, err
			}
			elems = append(elems, e)
		}
		return ArrayExpr{Elements: elems}, nil
	default:
		return Literal{Value: v.Clone()}, nil
	}
}

func parseExpressionArgs(arg core.Value, depth int) ([]Expr, error) {
	if arg.Kind == core.KindArray {
		out := make([]Expr, len(arg.Array))
		for i, el := range arg.Array {
			e, err := parseExpressionValueDepth(el, depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = e
		}
		return out, nil
	}
	e, err := parseExpressionValueDepth(arg, depth+1)
	if err != nil {
		return nil, err
	}
	return []Expr{e}, nil
}

func parseOperatorExpr(op string, arg core.Value, depth int) (Expr, error) {
	switch op {
	case "$literal":
		return Literal{Value: arg.Clone()}, nil
	case "$cond":
		if arg.Kind == core.KindArray {
			if len(arg.Array) != 3 {
				return nil, core.Newf(core.KindValidation, "$cond array form requires 3 elements")
			}
			var parts [3]Expr
			for i := 0; i < 3; i++ {
				e, err := parseExpressionValueDepth(arg.Array[i], depth+1)
				if err != nil {
					return nil, err
				}
				parts[i] = e
			}
			return Cond{If: parts[0], Then: parts[1], Else: parts[2]}, nil
		}
		if arg.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "$cond requires array or document")
		}
		ifv, ok1 := docFieldValue(arg.Doc, "if")
		thv, ok2 := docFieldValue(arg.Doc, "then")
		elv, ok3 := docFieldValue(arg.Doc, "else")
		if !ok1 || !ok2 || !ok3 {
			return nil, core.Newf(core.KindValidation, "$cond requires if/then/else")
		}
		ifE, err := parseExpressionValueDepth(ifv, depth+1)
		if err != nil {
			return nil, err
		}
		thenE, err := parseExpressionValueDepth(thv, depth+1)
		if err != nil {
			return nil, err
		}
		elseE, err := parseExpressionValueDepth(elv, depth+1)
		if err != nil {
			return nil, err
		}
		return Cond{If: ifE, Then: thenE, Else: elseE}, nil
	case "$switch":
		if arg.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "$switch requires a document")
		}
		brV, ok := docFieldValue(arg.Doc, "branches")
		if !ok || brV.Kind != core.KindArray {
			return nil, core.Newf(core.KindValidation, "$switch requires branches")
		}
		sw := Switch{}
		for _, bv := range brV.Array {
			if bv.Kind != core.KindDocument {
				return nil, core.Newf(core.KindValidation, "$switch branch must be document")
			}
			cv, ok1 := docFieldValue(bv.Doc, "case")
			tv, ok2 := docFieldValue(bv.Doc, "then")
			if !ok1 || !ok2 {
				return nil, core.Newf(core.KindValidation, "$switch branch requires case/then")
			}
			ce, err := parseExpressionValueDepth(cv, depth+1)
			if err != nil {
				return nil, err
			}
			te, err := parseExpressionValueDepth(tv, depth+1)
			if err != nil {
				return nil, err
			}
			sw.Branches = append(sw.Branches, SwitchBranch{Case: ce, Then: te})
		}
		if dv, ok := docFieldValue(arg.Doc, "default"); ok {
			de, err := parseExpressionValueDepth(dv, depth+1)
			if err != nil {
				return nil, err
			}
			sw.Default = de
		}
		return sw, nil
	case "$ifNull":
		args, err := parseExpressionArgs(arg, depth)
		if err != nil {
			return nil, err
		}
		return IfNull{Args: args}, nil
	case "$let":
		if arg.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "$let requires a document")
		}
		varsV, ok := docFieldValue(arg.Doc, "vars")
		inV, ok2 := docFieldValue(arg.Doc, "in")
		if !ok || varsV.Kind != core.KindDocument || !ok2 {
			return nil, core.Newf(core.KindValidation, "$let requires vars and in")
		}
		let := Let{}
		for _, f := range varsV.Doc {
			e, err := parseExpressionValueDepth(f.Value, depth+1)
			if err != nil {
				return nil, err
			}
			let.Vars = append(let.Vars, LetVar{Name: f.Key, Value: e})
		}
		inE, err := parseExpressionValueDepth(inV, depth+1)
		if err != nil {
			return nil, err
		}
		let.In = inE
		return let, nil
	case "$map":
		if arg.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "$map requires a document")
		}
		iv, ok := docFieldValue(arg.Doc, "input")
		inV, ok2 := docFieldValue(arg.Doc, "in")
		if !ok || !ok2 {
			return nil, core.Newf(core.KindValidation, "$map requires input and in")
		}
		ie, err := parseExpressionValueDepth(iv, depth+1)
		if err != nil {
			return nil, err
		}
		ine, err := parseExpressionValueDepth(inV, depth+1)
		if err != nil {
			return nil, err
		}
		as := "this"
		if av, ok := docFieldValue(arg.Doc, "as"); ok && av.Kind == core.KindString {
			as = av.Str
		}
		return Map{Input: ie, As: as, In: ine}, nil
	case "$filter":
		if arg.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "$filter requires a document")
		}
		iv, ok := docFieldValue(arg.Doc, "input")
		cv, ok2 := docFieldValue(arg.Doc, "cond")
		as := "this"
		if av, ok := docFieldValue(arg.Doc, "as"); ok && av.Kind == core.KindString {
			as = av.Str
		}
		iv2, ok3 := docFieldValue(arg.Doc, "as")
		_ = iv2
		_ = ok3
		if !ok || !ok2 {
			return nil, core.Newf(core.KindValidation, "$filter requires input and cond")
		}
		ie, err := parseExpressionValueDepth(iv, depth+1)
		if err != nil {
			return nil, err
		}
		ce, err := parseExpressionValueDepth(cv, depth+1)
		if err != nil {
			return nil, err
		}
		return Filter{Input: ie, As: as, Cond: ce}, nil
	case "$reduce":
		if arg.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "$reduce requires a document")
		}
		iv, ok1 := docFieldValue(arg.Doc, "input")
		initV, ok2 := docFieldValue(arg.Doc, "initialValue")
		ineV, ok3 := docFieldValue(arg.Doc, "in")
		if !ok1 || !ok2 || !ok3 {
			return nil, core.Newf(core.KindValidation, "$reduce requires input, initialValue and in")
		}
		ie, err := parseExpressionValueDepth(iv, depth+1)
		if err != nil {
			return nil, err
		}
		initE, err := parseExpressionValueDepth(initV, depth+1)
		if err != nil {
			return nil, err
		}
		ine, err := parseExpressionValueDepth(ineV, depth+1)
		if err != nil {
			return nil, err
		}
		as := "this"
		if av, ok := docFieldValue(arg.Doc, "as"); ok && av.Kind == core.KindString {
			as = av.Str
		}
		return Reduce{Input: ie, Initial: initE, As: as, In: ine}, nil
	case "$function":
		bodyExpr, bodyOK := exprFromLiteralArg(arg, "body")
		argsExpr, argsErr := exprFromArrayArg(arg, "args")
		if bodyOK && argsErr == nil {
			return Call{Name: "$function", Args: []Expr{bodyExpr, argsExpr}}, nil
		}
		args, err := parseExpressionArgs(arg, depth)
		if err != nil {
			return nil, err
		}
		return Call{Name: "$function", Args: args}, nil
	}
	name := op
	// Single-argument operators take their operand directly: an array literal
	// is the operand expression itself (e.g. {$size: [1,2]} or {$type: []}),
	// not an argument list.
	var args []Expr
	if singleArgOperator(name) {
		e, err := parseExpressionValueDepth(arg, depth+1)
		if err != nil {
			return nil, err
		}
		args = []Expr{e}
	} else {
		var err error
		args, err = parseExpressionArgs(arg, depth)
		if err != nil {
			return nil, err
		}
	}
	return Call{Name: name, Args: args}, nil
}

func singleArgOperator(op string) bool {
	switch op {
	case "$size", "$isArray", "$isNumber", "$type", "$arrayToObject", "$objectToArray",
		"$reverseArray", "$first", "$last", "$toLower", "$toUpper", "$strLenCP", "$strLenBytes",
		"$trim", "$ltrim", "$rtrim", "$abs", "$ceil", "$floor", "$sqrt", "$exp", "$ln", "$log10",
		"$toInt", "$toLong", "$toDouble", "$toDecimal", "$toString", "$toBool", "$toDate", "$toObjectId",
		"$year", "$month", "$dayOfMonth", "$hour", "$minute", "$second", "$millisecond",
		"$dayOfWeek", "$dayOfYear", "$week", "$isoWeek", "$monthDay",
		"$getField", "$setField", "$unsetField", "$dateToString", "$dateFromString",
		"$dateAdd", "$dateDiff", "$dateTrunc", "$convert", "$regexMatch", "$regexFind", "$regexFindAll":
		return true
	}
	return false
}

func exprFromLiteralArg(arg core.Value, key string) (Expr, bool) {
	if arg.Kind != core.KindDocument {
		return nil, false
	}
	v, ok := docFieldValue(arg.Doc, key)
	if !ok {
		return nil, false
	}
	return Literal{Value: v.Clone()}, true
}

func exprFromArrayArg(arg core.Value, key string) (Expr, error) {
	if arg.Kind != core.KindDocument {
		return nil, core.Newf(core.KindValidation, "expected document argument")
	}
	v, ok := docFieldValue(arg.Doc, key)
	if !ok {
		return ArrayExpr{}, nil
	}
	return parseExpressionValueDepth(v, 2)
}

// ParseExpressionJSON parses an expression from a JSON literal (scalar/operator
// document/array).
func ParseExpressionJSON(raw string) (Expr, error) {
	v, err := parseJSONValue(raw)
	if err != nil {
		return nil, err
	}
	return ParseExpressionValue(v)
}

func parseJSONValue(raw string) (core.Value, error) {
	doc, err := codec.FromJSON(`{"v":` + raw + `}`)
	if err != nil {
		return core.Value{}, err
	}
	v, ok := codec.Get(doc, "v")
	if !ok {
		return core.Value{}, core.Newf(core.KindValidation, "failed to parse JSON value")
	}
	return v, nil
}
