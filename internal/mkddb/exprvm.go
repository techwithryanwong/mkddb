package mkddb

import (
	"fmt"
	"strings"
	"sync/atomic"

	"world.local/playground/internal/mkddb/query"
)

// exprVM is a small stack bytecode virtual machine that specializes simple row
// expressions (arithmetic, comparisons, AND/OR/NOT, IS NULL, constants and
// column refs) into a compact instruction stream over fixed-width row values.
// It is the JIT-style compiled path for predicates that the even faster
// compiled-closure fastpred kernel does not cover.
const (
	vmPushConst byte = iota
	vmPushCol
	vmAdd
	vmSub
	vmMul
	vmDiv
	vmMod
	vmNeg
	vmNot
	vmEq
	vmNe
	vmLt
	vmLe
	vmGt
	vmGe
	vmAnd
	vmOr
	vmXor
	vmIsNull
	vmIsNotNull
	vmIsTrue
	vmIsFalse
	vmIsUnknown
	vmTrueLit
	vmFalseLit
	vmBitNot
	vmBitAnd
	vmBitOr
	vmBitXor
	vmShl
	vmShr
	vmIntDiv
	vmLike
	vmLikeConst
	vmJump
	vmJumpIfFalse
	vmCoerceEnumNum
)

var exprVMEvalCount atomic.Int64

// ExprVMEvalCount returns cumulative expression-VM row evaluations (diagnostics).
func ExprVMEvalCount() int64 { return exprVMEvalCount.Load() }

type vmInstr struct {
	op  byte
	arg int
}

type exprVM struct {
	schema     *Schema
	collation  string
	code       []vmInstr
	consts     []any
	likeConsts []likePattern
	enumTypes  []ColumnType
	stack      []any
	colSet     []bool
	colVal     []any
	touched    []int
	strScratch []byte
}

func compileExprVM(e query.Expr, s *Schema, params []any) (*exprVM, bool) {
	vm := &exprVM{schema: s, collation: "utf8mb4_general_ci"}
	vm.stack = make([]any, 0, 16)
	if !vm.compile(e, params) {
		return nil, false
	}
	vm.colSet = make([]bool, len(s.Columns))
	vm.colVal = make([]any, len(s.Columns))
	vm.touched = make([]int, 0, 8)
	return vm, true
}

func (vm *exprVM) emit(op byte, arg int) { vm.code = append(vm.code, vmInstr{op: op, arg: arg}) }

// likeConstPattern extracts a constant non-NULL LIKE pattern from a literal or
// bound placeholder so the VM can precompile it once per statement.
func likeConstPattern(e query.Expr, params []any) (pattern string, isConst bool, nonNull bool) {
	var v any
	switch x := e.(type) {
	case *query.Literal:
		v = x.Value
		isConst = true
	case *query.Placeholder:
		if x.Index < 0 || x.Index >= len(params) {
			return "", false, false
		}
		v = params[x.Index]
		isConst = true
	default:
		return "", false, false
	}
	if v == nil {
		return "", true, false
	}
	return stringSQL(v), true, true
}

func (vm *exprVM) addConst(v any) int {
	vm.consts = append(vm.consts, normalizeLiteralScalar(v))
	return len(vm.consts) - 1
}

func coercedComparisonConst(e query.Expr, t ColumnType, params []any) (any, bool) {
	var v any
	switch x := e.(type) {
	case *query.Literal:
		v = x.Value
	case *query.Placeholder:
		if x.Index < 0 || x.Index >= len(params) {
			return nil, false
		}
		v = params[x.Index]
	default:
		return nil, false
	}
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case []byte:
		s = string(x)
	default:
		return nil, false
	}
	return coerceToColumnType(t, s)
}

func (vm *exprVM) emitEnumNumeric(t ColumnType) {
	vm.enumTypes = append(vm.enumTypes, t)
	vm.emit(vmCoerceEnumNum, len(vm.enumTypes)-1)
}

func (vm *exprVM) compileEnumNumericOperand(e query.Expr, params []any) bool {
	if t, ok := schemaExprColumnType(vm.schema, e); ok && isEnumOrSetType(t) {
		if !vm.compile(e, params) {
			return false
		}
		vm.emitEnumNumeric(t)
		return true
	}
	return vm.compile(e, params)
}

// compileComparisonPair compiles operands for =/</>/BETWEEN/IN comparisons,
// converting a string literal on the constant side to the DATE/DATETIME column's
// native representation (days or microseconds) so the VM compares like MySQL.
func (vm *exprVM) compileComparisonPair(left, right query.Expr, params []any) bool {
	if t, ok := schemaExprColumnType(vm.schema, left); ok && (t.Kind == TypeDate || t.Kind == TypeDateTime) {
		if conv, ok := coercedComparisonConst(right, t, params); ok {
			return vm.compile(left, params) && vm.pushConstValue(conv)
		}
	}
	if t, ok := schemaExprColumnType(vm.schema, right); ok && (t.Kind == TypeDate || t.Kind == TypeDateTime) {
		if conv, ok := coercedComparisonConst(left, t, params); ok {
			return vm.pushConstValue(conv) && vm.compile(right, params)
		}
	}
	if t, ok := schemaExprColumnType(vm.schema, left); ok && isEnumOrSetType(t) && exprIsNumericOperand(vm.schema, right, params) {
		if !vm.compile(left, params) {
			return false
		}
		vm.emitEnumNumeric(t)
		return vm.compile(right, params)
	}
	if t, ok := schemaExprColumnType(vm.schema, right); ok && isEnumOrSetType(t) && exprIsNumericOperand(vm.schema, left, params) {
		if !vm.compile(left, params) || !vm.compile(right, params) {
			return false
		}
		vm.emitEnumNumeric(t)
		return true
	}
	return vm.compile(left, params) && vm.compile(right, params)
}

func (vm *exprVM) pushConstValue(v any) bool {
	vm.emit(vmPushConst, vm.addConst(v))
	return true
}

func (vm *exprVM) compileComparisonConst(colExpr, constExpr query.Expr, params []any) bool {
	if t, ok := schemaExprColumnType(vm.schema, colExpr); ok && (t.Kind == TypeDate || t.Kind == TypeDateTime) {
		if conv, ok := coercedComparisonConst(constExpr, t, params); ok {
			return vm.pushConstValue(conv)
		}
	}
	return vm.compile(constExpr, params)
}

func (vm *exprVM) compile(e query.Expr, params []any) bool {
	switch x := e.(type) {
	case *query.Literal:
		vm.emit(vmPushConst, vm.addConst(x.Value))
		return true
	case *query.Placeholder:
		if x.Index < 0 || x.Index >= len(params) {
			return false
		}
		vm.emit(vmPushConst, vm.addConst(params[x.Index]))
		return true
	case *query.ColumnRef:
		idx := vm.schema.ColumnIndex(x.Name)
		if idx < 0 {
			return false
		}
		vm.emit(vmPushCol, idx)
		return true
	case *query.CollateExpr:
		return vm.compile(x.X, params)
	case *query.UnaryExpr:
		if x.Op == "BINARY" {
			return vm.compile(x.X, params)
		}
		if x.Op == "-" {
			if !vm.compileEnumNumericOperand(x.X, params) {
				return false
			}
			vm.emit(vmNeg, 0)
			return true
		}
		if !vm.compile(x.X, params) {
			return false
		}
		switch x.Op {
		case "+":
			return true
		case "NOT", "!":
			vm.emit(vmNot, 0)
			return true
		case "~":
			vm.emit(vmBitNot, 0)
			return true
		}
		return false
	case *query.IsNullExpr:
		if !vm.compile(x.X, params) {
			return false
		}
		switch x.What {
		case "", "NULL":
			if x.Not {
				vm.emit(vmIsNotNull, 0)
			} else {
				vm.emit(vmIsNull, 0)
			}
			return true
		case "TRUE":
			if x.Not {
				vm.emit(vmIsFalse, 0)
			} else {
				vm.emit(vmIsTrue, 0)
			}
			return true
		case "FALSE":
			if x.Not {
				vm.emit(vmIsTrue, 0)
			} else {
				vm.emit(vmIsFalse, 0)
			}
			return true
		case "UNKNOWN":
			if x.Not {
				vm.emit(vmNot, 0)
				vm.emit(vmIsUnknown, 0)
			} else {
				vm.emit(vmIsUnknown, 0)
			}
			return true
		}
		return false
	case *query.BetweenExpr:
		compileBound := func(bound query.Expr) bool {
			if t, ok := schemaExprColumnType(vm.schema, x.X); ok && isEnumOrSetType(t) && exprIsNumericOperand(vm.schema, bound, params) {
				if !vm.compile(x.X, params) {
					return false
				}
				vm.emitEnumNumeric(t)
				return vm.compileComparisonConst(x.X, bound, params)
			}
			if !vm.compile(x.X, params) {
				return false
			}
			return vm.compileComparisonConst(x.X, bound, params)
		}
		if !compileBound(x.Low) {
			return false
		}
		vm.emit(vmGe, 0)
		if !compileBound(x.High) {
			return false
		}
		vm.emit(vmLe, 0)
		vm.emit(vmAnd, 0)
		if x.Not {
			vm.emit(vmNot, 0)
		}
		return true
	case *query.InExpr:
		if x.Query != nil || len(x.List) == 0 {
			return false
		}
		for i, item := range x.List {
			if !vm.compileComparisonPair(x.X, item, params) {
				return false
			}
			vm.emit(vmEq, 0)
			if i > 0 {
				vm.emit(vmOr, 0)
			}
		}
		if x.Not {
			vm.emit(vmNot, 0)
		}
		return true
	case *query.LikeExpr:
		if x.Op != "" && !strings.EqualFold(x.Op, "LIKE") {
			return false
		}
		if x.Escape != nil {
			ev, ok := x.Escape.(*query.Literal)
			if !ok || ev.Value == nil || stringSQL(ev.Value) != "\\" {
				return false
			}
		}
		if !vm.compile(x.X, params) {
			return false
		}
		// Constant patterns are folded and classified once at compile time;
		// the per-row path then only folds/evaluates the row value.
		if pat, isConst, nonNull := likeConstPattern(x.Pattern, params); isConst && nonNull {
			vm.likeConsts = append(vm.likeConsts, compileLikePattern(pat, '\\', true))
			vm.emit(vmLikeConst, len(vm.likeConsts)-1)
		} else {
			if !vm.compile(x.Pattern, params) {
				return false
			}
			vm.emit(vmLike, 0)
		}
		if x.Not {
			vm.emit(vmNot, 0)
		}
		return true
	case *query.CaseExpr:
		var endJumps []int
		for _, w := range x.Whens {
			var condStart int
			if x.Operand != nil {
				condStart = len(vm.code)
				if !vm.compileComparisonPair(x.Operand, w.Cond, params) {
					return false
				}
				vm.emit(vmEq, 0)
			} else {
				_ = condStart
				if !vm.compile(w.Cond, params) {
					return false
				}
			}
			jf := len(vm.code)
			vm.emit(vmJumpIfFalse, 0)
			if !vm.compile(w.Value, params) {
				return false
			}
			endJumps = append(endJumps, len(vm.code))
			vm.emit(vmJump, 0)
			vm.code[jf].arg = len(vm.code)
		}
		if x.Else != nil {
			if !vm.compile(x.Else, params) {
				return false
			}
		} else {
			vm.emit(vmPushConst, vm.addConst(nil))
		}
		end := len(vm.code)
		for _, j := range endJumps {
			vm.code[j].arg = end
		}
		return true
	case *query.BinaryExpr:
		comparison := false
		switch x.Op {
		case "=", "!=", "<>", "<", "<=", ">", ">=":
			comparison = true
		}
		if comparison {
			if !vm.compileComparisonPair(x.Left, x.Right, params) {
				return false
			}
		} else {
			switch x.Op {
			case "+", "-", "*", "/", "%", "MOD", "DIV", "|", "&", "^", "<<", ">>":
				if !vm.compileEnumNumericOperand(x.Left, params) || !vm.compileEnumNumericOperand(x.Right, params) {
					return false
				}
			default:
				if !vm.compile(x.Left, params) || !vm.compile(x.Right, params) {
					return false
				}
			}
		}
		switch x.Op {
		case "+":
			vm.emit(vmAdd, 0)
		case "-":
			vm.emit(vmSub, 0)
		case "*":
			vm.emit(vmMul, 0)
		case "/":
			vm.emit(vmDiv, 0)
		case "%", "MOD":
			vm.emit(vmMod, 0)
		case "DIV":
			vm.emit(vmIntDiv, 0)
		case "=":
			vm.emit(vmEq, 0)
		case "!=", "<>":
			vm.emit(vmNe, 0)
		case "<":
			vm.emit(vmLt, 0)
		case "<=":
			vm.emit(vmLe, 0)
		case ">":
			vm.emit(vmGt, 0)
		case ">=":
			vm.emit(vmGe, 0)
		case "AND":
			vm.emit(vmAnd, 0)
		case "OR":
			vm.emit(vmOr, 0)
		case "XOR":
			vm.emit(vmXor, 0)
		case "&":
			vm.emit(vmBitAnd, 0)
		case "|":
			vm.emit(vmBitOr, 0)
		case "^":
			vm.emit(vmBitXor, 0)
		case "<<":
			vm.emit(vmShl, 0)
		case ">>":
			vm.emit(vmShr, 0)
		default:
			return false
		}
		return true
	}
	return false
}

func (vm *exprVM) resetRow() {
	for _, i := range vm.touched {
		vm.colSet[i] = false
	}
	vm.touched = vm.touched[:0]
}

// decodeColumnRaw mirrors DecodeColumn for the VM while using the typed
// zero-boxing column decoders where no precision/range conversion is needed.
func (vm *exprVM) decodeColumnRaw(colIdx int, raw []byte) (any, error) {
	if vm.schema == nil || colIdx < 0 || colIdx >= len(vm.schema.Columns) {
		return DecodeColumn(vm.schema, colIdx, raw)
	}
	col := &vm.schema.Columns[colIdx]
	switch columnDecodeKind(col) {
	case columnDecodeInt:
		v, isNull, err := DecodeInt64Column(vm.schema, colIdx, raw)
		if err != nil {
			return nil, err
		}
		if isNull {
			return nil, nil
		}
		return v, nil
	case columnDecodeFloat:
		v, isNull, err := DecodeFloat64Column(vm.schema, colIdx, raw)
		if err != nil {
			return nil, err
		}
		if isNull {
			return nil, nil
		}
		return v, nil
	case columnDecodeString:
		b, isNull, err := DecodeStringColumn(vm.schema, colIdx, raw, vm.strScratch)
		if err != nil {
			return nil, err
		}
		if isNull {
			return nil, nil
		}
		vm.strScratch = b[:0]
		return string(b), nil
	}
	return DecodeColumn(vm.schema, colIdx, raw)
}

func (vm *exprVM) push(v any) { vm.stack = append(vm.stack, v) }
func (vm *exprVM) pop() any {
	n := len(vm.stack)
	if n == 0 {
		return nil
	}
	v := vm.stack[n-1]
	vm.stack = vm.stack[:n-1]
	return v
}

func vmTruthy(v any) (known bool, truth bool, err error) {
	t, known, err := truthiness(v)
	return known, t, err
}

func evalVMAnd(a, b any) (any, error) {
	ak, at, err := vmTruthy(a)
	if err != nil {
		return nil, err
	}
	bk, bt, err := vmTruthy(b)
	if err != nil {
		return nil, err
	}
	if (ak && !at) || (bk && !bt) {
		return false, nil
	}
	if ak && bk {
		return true, nil
	}
	return nil, nil
}

func evalVMOr(a, b any) (any, error) {
	ak, at, err := vmTruthy(a)
	if err != nil {
		return nil, err
	}
	bk, bt, err := vmTruthy(b)
	if err != nil {
		return nil, err
	}
	if (ak && at) || (bk && bt) {
		return true, nil
	}
	if ak && bk {
		return false, nil
	}
	return nil, nil
}

func (vm *exprVM) cmpOp(op byte, l, r any) (any, error) {
	var cmp int
	var hasNull bool
	var err error
	if vm.collation != "" {
		cmp, hasNull, err = compareSQLWithCollation(l, r, vm.collation)
	} else {
		cmp, hasNull, err = compareValues(l, r)
	}
	if err != nil {
		return nil, err
	}
	if hasNull {
		return nil, nil
	}
	switch op {
	case vmEq:
		return cmp == 0, nil
	case vmNe:
		return cmp != 0, nil
	case vmLt:
		return cmp < 0, nil
	case vmLe:
		return cmp <= 0, nil
	case vmGt:
		return cmp > 0, nil
	case vmGe:
		return cmp >= 0, nil
	}
	return nil, fmt.Errorf("unknown comparison op")
}

func (vm *exprVM) Eval(raw []byte) (any, error) {
	exprVMEvalCount.Add(1)
	vm.stack = vm.stack[:0]
	vm.resetRow()
	for pc := 0; pc < len(vm.code); pc++ {
		in := vm.code[pc]
		switch in.op {
		case vmPushConst:
			vm.push(vm.consts[in.arg])
		case vmPushCol:
			if !vm.colSet[in.arg] {
				v, err := vm.decodeColumnRaw(in.arg, raw)
				if err != nil {
					return nil, err
				}
				vm.colVal[in.arg] = v
				vm.colSet[in.arg] = true
				vm.touched = append(vm.touched, in.arg)
			}
			vm.push(vm.colVal[in.arg])
		case vmNeg:
			v := vm.pop()
			if v == nil {
				vm.push(nil)
				continue
			}
			if i, ok := intSQL(v); ok && isIntValue(v) {
				vm.push(-i)
			} else if f, ok := floatSQL(v); ok {
				vm.push(-f)
			} else {
				return nil, fmt.Errorf("unary minus on non-numeric %T", v)
			}
		case vmNot:
			v := vm.pop()
			known, t, err := vmTruthy(v)
			if err != nil {
				return nil, err
			}
			if !known {
				vm.push(nil)
			} else {
				vm.push(!t)
			}
		case vmIsNull:
			v := vm.pop()
			vm.push(v == nil)
		case vmIsNotNull:
			v := vm.pop()
			vm.push(v != nil)
		case vmIsTrue:
			v := vm.pop()
			known, t, err := vmTruthy(v)
			if err != nil {
				return nil, err
			}
			if known {
				vm.push(t)
			} else {
				vm.push(false)
			}
		case vmIsFalse:
			v := vm.pop()
			known, t, err := vmTruthy(v)
			if err != nil {
				return nil, err
			}
			if known {
				vm.push(!t)
			} else {
				vm.push(false)
			}
		case vmIsUnknown:
			v := vm.pop()
			vm.push(v == nil)
		case vmAdd, vmSub, vmMul, vmDiv, vmMod:
			r := vm.pop()
			l := vm.pop()
			var op string
			switch in.op {
			case vmAdd:
				op = "+"
			case vmSub:
				op = "-"
			case vmMul:
				op = "*"
			case vmDiv:
				op = "/"
			default:
				op = "%"
			}
			out, err := evalArithmetic(op, l, r)
			if err != nil {
				return nil, err
			}
			vm.push(out)
		case vmIntDiv:
			r := vm.pop()
			l := vm.pop()
			ri, ok := intSQL(r)
			li, ok2 := intSQL(l)
			if l == nil || r == nil {
				vm.push(nil)
			} else if !ok || !ok2 || ri == 0 {
				vm.push(nil)
			} else {
				vm.push(li / ri)
			}
		case vmBitNot:
			v := vm.pop()
			if v == nil {
				vm.push(nil)
			} else if li, ok := intSQL(v); ok {
				vm.push(^li)
			} else {
				return nil, fmt.Errorf("bitwise NOT on non-integer %T", v)
			}
		case vmBitAnd, vmBitOr, vmBitXor, vmShl, vmShr:
			r := vm.pop()
			l := vm.pop()
			if l == nil || r == nil {
				vm.push(nil)
				continue
			}
			li, ok1 := intSQL(l)
			ri, ok2 := intSQL(r)
			if !ok1 || !ok2 {
				return nil, fmt.Errorf("bitwise op on non-integer")
			}
			var out int64
			switch in.op {
			case vmBitAnd:
				out = li & ri
			case vmBitOr:
				out = li | ri
			case vmBitXor:
				out = li ^ ri
			case vmShl:
				if ri < 0 {
					vm.push(nil)
					continue
				}
				out = li << uint(ri)
			case vmShr:
				if ri < 0 {
					vm.push(nil)
					continue
				}
				out = li >> uint(ri)
			}
			vm.push(out)
		case vmLike:
			pat := vm.pop()
			val := vm.pop()
			if val == nil || pat == nil {
				vm.push(nil)
			} else {
				vm.push(likeMatchSQL(stringSQL(pat), stringSQL(val), '\\', true))
			}
		case vmLikeConst:
			val := vm.pop()
			if val == nil {
				vm.push(nil)
			} else {
				matched := vm.likeConsts[in.arg].match(stringSQL(val))
				noteLikeMatch()
				vm.push(matched)
			}
		case vmJump:
			pc = in.arg - 1
		case vmJumpIfFalse:
			v := vm.pop()
			known, t, err := vmTruthy(v)
			if err != nil {
				return nil, err
			}
			if !known || !t {
				pc = in.arg - 1
			}
		case vmEq, vmNe, vmLt, vmLe, vmGt, vmGe:
			r := vm.pop()
			l := vm.pop()
			out, err := vm.cmpOp(in.op, l, r)
			if err != nil {
				return nil, err
			}
			vm.push(out)
		case vmAnd:
			r := vm.pop()
			l := vm.pop()
			out, err := evalVMAnd(l, r)
			if err != nil {
				return nil, err
			}
			vm.push(out)
		case vmOr:
			r := vm.pop()
			l := vm.pop()
			out, err := evalVMOr(l, r)
			if err != nil {
				return nil, err
			}
			vm.push(out)
		case vmXor:
			r := vm.pop()
			l := vm.pop()
			lk, lt, err := vmTruthy(l)
			if err != nil {
				return nil, err
			}
			rk, rt, err := vmTruthy(r)
			if err != nil {
				return nil, err
			}
			if !lk || !rk {
				vm.push(nil)
			} else {
				vm.push(lt != rt)
			}
		case vmCoerceEnumNum:
			v := vm.pop()
			if v == nil {
				vm.push(nil)
				continue
			}
			if nv, ok := enumNumericValue(vm.enumTypes[in.arg], v); ok {
				vm.push(nv)
			} else {
				vm.push(v)
			}
		default:
			return nil, fmt.Errorf("unknown VM opcode %d", in.op)
		}
	}
	if len(vm.stack) == 0 {
		return nil, nil
	}
	return vm.stack[len(vm.stack)-1], nil
}

// CompileRowExprVM exposes the expression VM for tests.
func CompileRowExprVM(e query.Expr, s *Schema, params []any) (func(raw []byte) (any, error), bool) {
	vm, ok := compileExprVM(e, s, params)
	if !ok {
		return nil, false
	}
	return func(raw []byte) (any, error) {
		if len(raw) == 0 {
			return nil, fmt.Errorf("empty row")
		}
		if vm.schema == nil || strings.TrimSpace("") == "never" {
			return nil, fmt.Errorf("invalid vm")
		}
		return vm.Eval(raw)
	}, true
}
