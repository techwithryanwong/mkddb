package rediswire

import (
	"fmt"
	"math"
	mrand "math/rand"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// extendBuiltins augments the base Lua environment with the remaining Lua 5.1
// standard functionality (metatables, coroutines, varargs/multi-return,
// pattern-matching string functions, and standard libraries).
func (vm *luaVM) extendBuiltins(root *luaEnv) {
	vm.rootEnv = root
	strTbl, _ := root.vars["string"].(*luaTable)
	tblTbl, _ := root.vars["table"].(*luaTable)
	mathTbl, _ := root.vars["math"].(*luaTable)
	vm.strTbl = strTbl
	vm.strMeta = newLuaTable()
	if strTbl != nil {
		vm.strMeta.fields["__index"] = strTbl
	}

	// ---- base library ----
	root.vars["tostring"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		v := luaArgAny(args, 0)
		if mm := vm.metaField(v, "__tostring"); mm != nil {
			res, err := vm.callValue(mm, []any{v})
			if err != nil {
				return nil, err
			}
			if s, ok := luaStr(res); ok {
				return s, nil
			}
		}
		if v == nil {
			return "nil", nil
		}
		if b, ok := v.(bool); ok {
			if b {
				return "true", nil
			}
			return "false", nil
		}
		if s, ok := luaStr(v); ok {
			return s, nil
		}
		if t, ok := v.(*luaTable); ok {
			return fmt.Sprintf("table: %p", t), nil
		}
		if co, ok := v.(*luaCoroutine); ok {
			return fmt.Sprintf("thread: %p", co), nil
		}
		return fmt.Sprintf("function: %p", v), nil
	})
	root.vars["type"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		switch luaArgAny(args, 0).(type) {
		case nil:
			return "nil", nil
		case bool:
			return "boolean", nil
		case float64, int64, int:
			return "number", nil
		case string:
			return "string", nil
		case *luaTable:
			return "table", nil
		case *luaFunc, luaBuiltin:
			return "function", nil
		case *luaCoroutine:
			return "thread", nil
		}
		return "userdata", nil
	})
	root.vars["error"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		v := luaArgAny(args, 0)
		msg := "nil"
		if s, ok := luaStr(v); ok {
			msg = s
		} else if v != nil {
			msg = fmt.Sprint(v)
		}
		return nil, &luaValueError{msg: msg, val: v}
	})
	root.vars["assert"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if !luaTruthy(luaArgAny(args, 0)) {
			if len(args) > 1 {
				v := args[1]
				msg := "assertion failed!"
				if s, ok := luaStr(v); ok {
					msg = s
				} else if v != nil {
					msg = fmt.Sprint(v)
				}
				return nil, &luaValueError{msg: msg, val: v}
			}
			return nil, &luaValueError{msg: "assertion failed!", val: "assertion failed!"}
		}
		return luaResults(args), nil
	})
	root.vars["unpack"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		t, ok := luaArgAny(args, 0).(*luaTable)
		if !ok {
			return nil, &luaRuntimeError{"bad argument #1 to 'unpack' (table expected)"}
		}
		i := 1
		if len(args) > 1 {
			if f, ok := luaNum(args[1]); ok {
				i = int(f)
			}
		}
		j := t.length()
		if len(args) > 2 {
			if f, ok := luaNum(args[2]); ok {
				j = int(f)
			}
		}
		if j-i > 1000000 {
			return nil, &luaRuntimeError{"too many results to unpack"}
		}
		out := make(luaResults, 0, maxInt(j-i+1, 0))
		for k := i; k <= j; k++ {
			v, _ := t.rawGet(float64(k))
			out = append(out, v)
		}
		return out, nil
	})
	root.vars["select"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if len(args) == 0 {
			return nil, &luaRuntimeError{"bad argument #1 to 'select' (index expected)"}
		}
		if s, ok := args[0].(string); ok && s == "#" {
			return float64(len(args) - 1), nil
		}
		n, ok := luaNum(args[0])
		if !ok {
			return nil, &luaRuntimeError{"bad argument #1 to 'select' (number expected)"}
		}
		idx := int(n)
		total := len(args) - 1
		if idx < 0 {
			idx = total + idx + 1
		}
		if idx < 1 {
			return nil, &luaRuntimeError{"bad argument #1 to 'select' (index out of range)"}
		}
		if idx > total {
			return luaResults{}, nil
		}
		return luaResults(args[idx:]), nil
	})
	root.vars["pcall"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if len(args) == 0 {
			return nil, &luaRuntimeError{"bad argument #1 to 'pcall' (function expected)"}
		}
		vals, err := vm.callMulti(args[0], args[1:])
		if err != nil {
			return luaResults{false, luaErrorValue(err)}, nil
		}
		res := luaResults{true}
		return append(res, vals...), nil
	})
	root.vars["xpcall"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if len(args) < 2 {
			return nil, &luaRuntimeError{"bad argument #2 to 'xpcall' (function expected)"}
		}
		vals, err := vm.callMulti(args[0], args[2:])
		if err != nil {
			hvals, herr := vm.callMulti(args[1], []any{luaErrorValue(err)})
			if herr != nil {
				return luaResults{false, luaErrorValue(herr)}, nil
			}
			res := luaResults{false}
			if len(hvals) == 0 {
				return append(res, nil), nil
			}
			return append(res, hvals[0]), nil
		}
		res := luaResults{true}
		return append(res, vals...), nil
	})
	root.vars["rawget"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		t, ok := luaArgAny(args, 0).(*luaTable)
		if !ok {
			return nil, &luaRuntimeError{"bad argument #1 to 'rawget' (table expected)"}
		}
		v, _ := t.rawGet(luaArgAny(args, 1))
		return v, nil
	})
	root.vars["rawset"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		t, ok := luaArgAny(args, 0).(*luaTable)
		if !ok {
			return nil, &luaRuntimeError{"bad argument #1 to 'rawset' (table expected)"}
		}
		t.setKey(luaArgAny(args, 1), luaArgAny(args, 2))
		return t, nil
	})
	root.vars["rawequal"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		return luaEqual(luaArgAny(args, 0), luaArgAny(args, 1)), nil
	})
	root.vars["setmetatable"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		t, ok := luaArgAny(args, 0).(*luaTable)
		if !ok {
			return nil, &luaRuntimeError{"bad argument #1 to 'setmetatable' (table expected)"}
		}
		var mt *luaTable
		if len(args) > 1 && args[1] != nil {
			var mtOK bool
			mt, mtOK = args[1].(*luaTable)
			if !mtOK {
				return nil, &luaRuntimeError{"bad argument #2 to 'setmetatable' (nil or table expected)"}
			}
		}
		if err := vm.setMetatable(t, mt); err != nil {
			return nil, err
		}
		return t, nil
	})
	root.vars["getmetatable"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		return vm.getMetatableValue(luaArgAny(args, 0)), nil
	})
	nextFn := luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		t, ok := luaArgAny(args, 0).(*luaTable)
		if !ok {
			return nil, &luaRuntimeError{"bad argument #1 to 'next' (table expected)"}
		}
		return luaTableNext(t, luaArgAny(args, 1))
	})
	root.vars["next"] = nextFn
	root.vars["pairs"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		t, ok := luaArgAny(args, 0).(*luaTable)
		if !ok {
			return nil, &luaRuntimeError{"bad argument #1 to 'pairs' (table expected)"}
		}
		if mm := vm.metaField(t, "__pairs"); mm != nil {
			return vm.callMulti(mm, []any{t})
		}
		return luaResults{nextFn, t, nil}, nil
	})
	ipairsAux := luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		t, ok := luaArgAny(args, 0).(*luaTable)
		if !ok {
			return nil, &luaRuntimeError{"bad argument #1 to 'ipairs' (table expected)"}
		}
		i, _ := luaNum(luaArgAny(args, 1))
		ni := int(i) + 1
		v, exists := t.rawGet(float64(ni))
		if !exists || v == nil {
			return nil, nil
		}
		return luaResults{float64(ni), v}, nil
	})
	root.vars["ipairs"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		t, ok := luaArgAny(args, 0).(*luaTable)
		if !ok {
			return nil, &luaRuntimeError{"bad argument #1 to 'ipairs' (table expected)"}
		}
		return luaResults{ipairsAux, t, float64(0)}, nil
	})
	root.vars["collectgarbage"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if s, ok := luaArgAny(args, 0).(string); ok && s == "count" {
			return float64(0), nil
		}
		return float64(0), nil
	})
	root.vars["print"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) { return nil, nil })
	root.vars["loadstring"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		src, _ := luaStr(luaArgAny(args, 0))
		stmts, err := parseLua(src)
		if err != nil {
			return luaResults{nil, err.Error()}, nil
		}
		return luaResults{&luaFunc{params: nil, vararg: true, body: stmts, env: vm.rootEnv}}, nil
	})

	// ---- coroutine library ----
	coro := newLuaTable()
	createCoroutine := func(fn any) (*luaCoroutine, error) {
		switch fn.(type) {
		case *luaFunc, luaBuiltin:
		default:
			if t, ok := fn.(*luaTable); !ok || vm.metaField(t, "__call") == nil {
				return nil, &luaRuntimeError{"bad argument #1 to 'create' (function expected)"}
			}
		}
		co := &luaCoroutine{
			vm: vm, fn: fn, status: "suspended",
			resumeCh: make(chan []any),
			eventCh:  make(chan luaCoEvent),
			abortCh:  make(chan struct{}),
		}
		vm.coroutines = append(vm.coroutines, co)
		return co, nil
	}
	coro.fields["create"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if len(args) == 0 {
			return nil, &luaRuntimeError{"bad argument #1 to 'create' (function expected)"}
		}
		return createCoroutine(args[0])
	})
	coro.fields["resume"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if len(args) == 0 {
			return nil, &luaRuntimeError{"bad argument #1 to 'resume' (coroutine expected)"}
		}
		co, ok := args[0].(*luaCoroutine)
		if !ok {
			return nil, &luaRuntimeError{"bad argument #1 to 'resume' (coroutine expected)"}
		}
		return vm.resumeCoroutine(co, args[1:]), nil
	})
	coro.fields["yield"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		co := vm.currentCo
		if co == nil {
			return nil, &luaRuntimeError{"attempt to yield from outside a coroutine"}
		}
		select {
		case co.eventCh <- luaCoEvent{vals: append([]any(nil), args...), done: false}:
		case <-co.abortCh:
			return nil, &luaRuntimeError{"coroutine aborted"}
		}
		select {
		case resumeArgs := <-co.resumeCh:
			vm.currentCo = co
			return luaResults(resumeArgs), nil
		case <-co.abortCh:
			return nil, &luaRuntimeError{"coroutine aborted"}
		}
	})
	coro.fields["status"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		co, ok := luaArgAny(args, 0).(*luaCoroutine)
		if !ok {
			return nil, &luaRuntimeError{"bad argument #1 to 'status' (coroutine expected)"}
		}
		if co == vm.currentCo {
			return "running", nil
		}
		return co.status, nil
	})
	coro.fields["wrap"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if len(args) == 0 {
			return nil, &luaRuntimeError{"bad argument #1 to 'wrap' (function expected)"}
		}
		co, err := createCoroutine(args[0])
		if err != nil {
			return nil, err
		}
		return luaBuiltin(func(vm *luaVM, callArgs []any) (any, error) {
			res := vm.resumeCoroutine(co, callArgs)
			if len(res) == 0 || !luaTruthy(res[0]) {
				var msg any = "coroutine error"
				if len(res) > 1 {
					msg = res[1]
				}
				return nil, &luaValueError{msg: fmt.Sprint(msg), val: msg}
			}
			return luaResults(res[1:]), nil
		}), nil
	})
	coro.fields["running"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if vm.currentCo != nil {
			return vm.currentCo, nil
		}
		return nil, nil
	})
	root.vars["coroutine"] = coro

	// ---- table library ----
	if tblTbl != nil {
		tblTbl.fields["insert"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			t, ok := luaArgAny(args, 0).(*luaTable)
			if !ok {
				return nil, &luaRuntimeError{"bad argument #1 to 'insert' (table expected)"}
			}
			if len(args) == 2 {
				t.setIndex(t.length()+1, args[1])
				return nil, nil
			}
			if len(args) < 3 {
				return nil, &luaRuntimeError{"wrong number of arguments to 'insert'"}
			}
			posF, _ := luaNum(args[1])
			pos := int(posF)
			n := t.length()
			if pos < 1 || pos > n+1 {
				return nil, &luaRuntimeError{"bad argument #2 to 'insert' (position out of bounds)"}
			}
			for i := n; i >= pos; i-- {
				v, _ := t.rawGet(float64(i))
				t.setIndex(i+1, v)
			}
			t.setIndex(pos, args[2])
			return nil, nil
		})
		tblTbl.fields["remove"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			t, ok := luaArgAny(args, 0).(*luaTable)
			if !ok {
				return nil, &luaRuntimeError{"bad argument #1 to 'remove' (table expected)"}
			}
			n := t.length()
			pos := n
			if len(args) >= 2 {
				if f, ok := luaNum(args[1]); ok {
					pos = int(f)
				}
			}
			if n == 0 {
				return nil, nil
			}
			if pos < 1 || pos > n {
				return nil, &luaRuntimeError{"bad argument #2 to 'remove' (position out of bounds)"}
			}
			v, _ := t.rawGet(float64(pos))
			for i := pos; i < n; i++ {
				nv, _ := t.rawGet(float64(i + 1))
				t.setIndex(i, nv)
			}
			t.setIndex(n, nil)
			return v, nil
		})
		tblTbl.fields["concat"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			t, ok := luaArgAny(args, 0).(*luaTable)
			if !ok {
				return nil, &luaRuntimeError{"bad argument #1 to 'concat' (table expected)"}
			}
			sep := ""
			if len(args) > 1 {
				sep, _ = luaStr(args[1])
			}
			i := 1
			if len(args) > 2 {
				if f, ok := luaNum(args[2]); ok {
					i = int(f)
				}
			}
			j := t.length()
			if len(args) > 3 {
				if f, ok := luaNum(args[3]); ok {
					j = int(f)
				}
			}
			parts := make([]string, 0, maxInt(j-i+1, 0))
			for k := i; k <= j; k++ {
				v, _ := t.rawGet(float64(k))
				s, ok := luaStr(v)
				if !ok {
					return nil, &luaRuntimeError{"invalid value (at index " + strconv.Itoa(k) + ") in table for 'concat'"}
				}
				parts = append(parts, s)
			}
			return strings.Join(parts, sep), nil
		})
		tblTbl.fields["sort"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			t, ok := luaArgAny(args, 0).(*luaTable)
			if !ok {
				return nil, &luaRuntimeError{"bad argument #1 to 'sort' (table expected)"}
			}
			var comp any
			if len(args) > 1 {
				comp = args[1]
			}
			n := t.length()
			items := make([]any, n)
			for i := 0; i < n; i++ {
				v, _ := t.rawGet(float64(i + 1))
				items[i] = v
			}
			var sortErr error
			sort.SliceStable(items, func(i, j int) bool {
				if sortErr != nil {
					return false
				}
				if comp != nil {
					res, err := vm.callValue(comp, []any{items[i], items[j]})
					if err != nil {
						sortErr = err
						return false
					}
					return luaTruthy(res)
				}
				res, err := vm.luaBinary("<", items[i], items[j])
				if err != nil {
					sortErr = err
					return false
				}
				return luaTruthy(res)
			})
			if sortErr != nil {
				return nil, sortErr
			}
			// Lua passes j before i to comparator; stable ascending is close enough.
			for i := 0; i < n; i++ {
				t.setIndex(i+1, items[i])
			}
			return nil, nil
		})
		tblTbl.fields["maxn"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			t, ok := luaArgAny(args, 0).(*luaTable)
			if !ok {
				return nil, &luaRuntimeError{"bad argument #1 to 'maxn' (table expected)"}
			}
			best := 0.0
			for i := 1; i <= len(t.arr); i++ {
				if t.arr[i-1] != nil && float64(i) > best {
					best = float64(i)
				}
			}
			for k, v := range t.fields {
				if v == nil {
					continue
				}
				if f, err := strconv.ParseFloat(k, 64); err == nil && f > best {
					best = f
				}
			}
			return best, nil
		})
		tblTbl.fields["foreachi"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			t, ok := luaArgAny(args, 0).(*luaTable)
			if !ok || len(args) < 2 {
				return nil, &luaRuntimeError{"bad argument to 'foreachi'"}
			}
			fn := args[1]
			for i := 1; i <= t.length(); i++ {
				v, _ := t.rawGet(float64(i))
				if v == nil {
					break
				}
				if _, err := vm.callValue(fn, []any{float64(i), v}); err != nil {
					return nil, err
				}
			}
			return nil, nil
		})
		tblTbl.fields["foreach"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			t, ok := luaArgAny(args, 0).(*luaTable)
			if !ok || len(args) < 2 {
				return nil, &luaRuntimeError{"bad argument to 'foreach'"}
			}
			fn := args[1]
			keys := luaTableKeys(t)
			for _, k := range keys {
				v, _ := t.rawGet(k)
				if _, err := vm.callValue(fn, []any{k, v}); err != nil {
					return nil, err
				}
			}
			return nil, nil
		})
		tblTbl.fields["unpack"] = root.vars["unpack"]
	}

	// ---- math library additions ----
	if mathTbl != nil {
		randSrc := mrand.New(mrand.NewSource(1))
		mathTbl.fields["pi"] = math.Pi
		mathTbl.fields["huge"] = math.Inf(1)
		mathTbl.fields["sqrt"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			f, _ := luaNum(luaArgAny(args, 0))
			return math.Sqrt(f), nil
		})
		unary := func(fn func(float64) float64) luaBuiltin {
			return luaBuiltin(func(vm *luaVM, args []any) (any, error) {
				f, _ := luaNum(luaArgAny(args, 0))
				return fn(f), nil
			})
		}
		mathTbl.fields["sin"] = unary(math.Sin)
		mathTbl.fields["cos"] = unary(math.Cos)
		mathTbl.fields["tan"] = unary(math.Tan)
		mathTbl.fields["asin"] = unary(math.Asin)
		mathTbl.fields["acos"] = unary(math.Acos)
		mathTbl.fields["atan"] = unary(math.Atan)
		mathTbl.fields["exp"] = unary(math.Exp)
		mathTbl.fields["log10"] = unary(math.Log10)
		mathTbl.fields["sinh"] = unary(math.Sinh)
		mathTbl.fields["cosh"] = unary(math.Cosh)
		mathTbl.fields["tanh"] = unary(math.Tanh)
		mathTbl.fields["log"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			x, _ := luaNum(luaArgAny(args, 0))
			if len(args) > 1 {
				base, _ := luaNum(args[1])
				return math.Log(x) / math.Log(base), nil
			}
			return math.Log(x), nil
		})
		mathTbl.fields["atan2"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			y, _ := luaNum(luaArgAny(args, 0))
			x, _ := luaNum(luaArgAny(args, 1))
			return math.Atan2(y, x), nil
		})
		mathTbl.fields["pow"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			x, _ := luaNum(luaArgAny(args, 0))
			y, _ := luaNum(luaArgAny(args, 1))
			return math.Pow(x, y), nil
		})
		mathTbl.fields["fmod"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			x, _ := luaNum(luaArgAny(args, 0))
			y, _ := luaNum(luaArgAny(args, 1))
			return math.Mod(x, y), nil
		})
		mathTbl.fields["mod"] = mathTbl.fields["fmod"]
		mathTbl.fields["modf"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			x, _ := luaNum(luaArgAny(args, 0))
			ip, fp := math.Modf(x)
			return luaResults{ip, fp}, nil
		})
		mathTbl.fields["random"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			switch len(args) {
			case 0:
				return randSrc.Float64(), nil
			case 1:
				m, _ := luaNum(args[0])
				mi := int64(m)
				if mi < 1 {
					return nil, &luaRuntimeError{"bad argument #1 to 'random' (interval is empty)"}
				}
				return float64(1 + randSrc.Int63n(mi)), nil
			default:
				m, _ := luaNum(args[0])
				n, _ := luaNum(args[1])
				mi, ni := int64(m), int64(n)
				if mi > ni {
					return nil, &luaRuntimeError{"bad argument #2 to 'random' (interval is empty)"}
				}
				return float64(mi + randSrc.Int63n(ni-mi+1)), nil
			}
		})
		mathTbl.fields["randomseed"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			if len(args) > 0 {
				if f, ok := luaNum(args[0]); ok {
					randSrc.Seed(int64(f))
				}
			}
			return nil, nil
		})
	}

	// ---- string library additions ----
	if strTbl != nil {
		strTbl.fields["byte"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			s := luaArgStringArg(args, 0)
			n := len(s)
			i := 1
			if len(args) > 1 {
				if f, ok := luaNum(args[1]); ok {
					i = int(f)
				}
			}
			j := i
			if len(args) > 2 {
				if f, ok := luaNum(args[2]); ok {
					j = int(f)
				}
			}
			if i < 0 {
				i = n + i + 1
			}
			if j < 0 {
				j = n + j + 1
			}
			if i < 1 {
				i = 1
			}
			if j > n {
				j = n
			}
			if i > j {
				return luaResults{}, nil
			}
			out := make(luaResults, 0, j-i+1)
			for k := i; k <= j; k++ {
				out = append(out, float64(s[k-1]))
			}
			return out, nil
		})
		strTbl.fields["char"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			b := make([]byte, len(args))
			for i, a := range args {
				f, _ := luaNum(a)
				b[i] = byte(int(f))
			}
			return string(b), nil
		})
		strTbl.fields["format"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			if len(args) == 0 {
				return "", nil
			}
			s, err := luaStringFormat(luaArgStringArg(args, 0), args[1:])
			if err != nil {
				return nil, err
			}
			return s, nil
		})
		strTbl.fields["find"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			s := luaArgStringArg(args, 0)
			pat := luaArgStringArg(args, 1)
			return luaStringFind(s, pat, args[2:])
		})
		strTbl.fields["match"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			s := luaArgStringArg(args, 0)
			pat := luaArgStringArg(args, 1)
			return luaStringMatch(s, pat, args[2:])
		})
		strTbl.fields["gmatch"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			s := luaArgStringArg(args, 0)
			pat := luaArgStringArg(args, 1)
			return luaStringGmatch(s, pat)
		})
		strTbl.fields["gsub"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			if len(args) < 3 {
				return nil, &luaRuntimeError{"bad argument #3 to 'gsub'"}
			}
			s := luaArgStringArg(args, 0)
			pat := luaArgStringArg(args, 1)
			repl := args[2]
			max := -1
			if len(args) > 3 {
				if f, ok := luaNum(args[3]); ok {
					max = int(f)
				}
			}
			return vm.luaStringGsub(s, pat, repl, max)
		})
	}

	// ---- os library ----
	osTbl := newLuaTable()
	osTbl.fields["time"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if len(args) > 0 {
			if t, ok := args[0].(*luaTable); ok {
				get := func(name string, def int) int {
					if v, ok := t.rawGet(name); ok {
						if f, ok := luaNum(v); ok {
							return int(f)
						}
					}
					return def
				}
				tm := time.Date(get("year", 1970), time.Month(get("month", 1)), get("day", 1),
					get("hour", 12), get("min", 0), get("sec", 0), 0, time.Local)
				return float64(tm.Unix()), nil
			}
		}
		return float64(time.Now().Unix()), nil
	})
	osTbl.fields["clock"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		return float64(time.Now().UnixNano()) / 1e9, nil
	})
	osTbl.fields["difftime"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		a, _ := luaNum(luaArgAny(args, 0))
		b, _ := luaNum(luaArgAny(args, 1))
		return a - b, nil
	})
	osTbl.fields["date"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		format := "%c"
		if len(args) > 0 && args[0] != nil {
			format = luaArgStringArg(args, 0)
		}
		ts := float64(time.Now().Unix())
		if len(args) > 1 {
			if f, ok := luaNum(args[1]); ok {
				ts = f
			}
		}
		loc := time.Local
		if strings.HasPrefix(format, "!") {
			loc = time.UTC
			format = format[1:]
		}
		tm := time.Unix(int64(ts), 0).In(loc)
		if format == "*t" {
			t := newLuaTable()
			t.fields["year"] = float64(tm.Year())
			t.fields["month"] = float64(tm.Month())
			t.fields["day"] = float64(tm.Day())
			t.fields["hour"] = float64(tm.Hour())
			t.fields["min"] = float64(tm.Minute())
			t.fields["sec"] = float64(tm.Second())
			t.fields["wday"] = float64(int(tm.Weekday()) + 1)
			t.fields["yday"] = float64(tm.YearDay())
			t.fields["isdst"] = tm.IsDST()
			return t, nil
		}
		goLayout := luaStrftimeToGo(format)
		return tm.Format(goLayout), nil
	})
	root.vars["os"] = osTbl

	// ---- bit library (LuaBitOp) ----
	bitTbl := newLuaTable()
	toBit := func(f float64) int32 {
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0
		}
		return int32(int64(f))
	}
	bitTbl.fields["tobit"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		f, _ := luaNum(luaArgAny(args, 0))
		return float64(toBit(f)), nil
	})
	bitTbl.fields["bnot"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		f, _ := luaNum(luaArgAny(args, 0))
		return float64(^toBit(f)), nil
	})
	bitFold := func(init int32, f func(int32, int32) int32) luaBuiltin {
		return luaBuiltin(func(vm *luaVM, args []any) (any, error) {
			acc := init
			for i, a := range args {
				x, _ := luaNum(a)
				if i == 0 {
					acc = toBit(x)
				} else {
					acc = f(acc, toBit(x))
				}
			}
			return float64(acc), nil
		})
	}
	bitTbl.fields["band"] = bitFold(0, func(a, b int32) int32 { return a & b })
	bitTbl.fields["bor"] = bitFold(0, func(a, b int32) int32 { return a | b })
	bitTbl.fields["bxor"] = bitFold(0, func(a, b int32) int32 { return a ^ b })
	shift := func(v int32, count int, left bool) int32 {
		if count < 0 {
			left = !left
			count = -count
		}
		if count >= 32 {
			return 0
		}
		if left {
			return int32(uint32(v) << uint(count))
		}
		return int32(uint32(v) >> uint(count))
	}
	bitTbl.fields["lshift"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		f, _ := luaNum(luaArgAny(args, 0))
		c, _ := luaNum(luaArgAny(args, 1))
		return float64(shift(toBit(f), int(c), true)), nil
	})
	bitTbl.fields["rshift"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		f, _ := luaNum(luaArgAny(args, 0))
		c, _ := luaNum(luaArgAny(args, 1))
		return float64(shift(toBit(f), int(c), false)), nil
	})
	bitTbl.fields["arshift"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		f, _ := luaNum(luaArgAny(args, 0))
		c, _ := luaNum(luaArgAny(args, 1))
		v := toBit(f)
		ci := int(c)
		if ci < 0 {
			return float64(v << uint(-ci)), nil
		}
		if ci >= 32 {
			if v < 0 {
				return float64(-1), nil
			}
			return float64(0), nil
		}
		return float64(v >> uint(ci)), nil
	})
	rot := func(v int32, count int, left bool) int32 {
		count %= 32
		if count < 0 {
			count += 32
		}
		if !left {
			count = (32 - count) % 32
		}
		u := uint32(v)
		return int32((u << uint(count)) | (u >> uint((32-count)%32)))
	}
	bitTbl.fields["rol"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		f, _ := luaNum(luaArgAny(args, 0))
		c, _ := luaNum(luaArgAny(args, 1))
		return float64(rot(toBit(f), int(c), true)), nil
	})
	bitTbl.fields["ror"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		f, _ := luaNum(luaArgAny(args, 0))
		c, _ := luaNum(luaArgAny(args, 1))
		return float64(rot(toBit(f), int(c), false)), nil
	})
	bitTbl.fields["bswap"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		f, _ := luaNum(luaArgAny(args, 0))
		u := uint32(toBit(f))
		u = (u>>24)&0xff | (u>>8)&0xff00 | (u<<8)&0xff0000 | (u << 24)
		return float64(int32(u)), nil
	})
	bitTbl.fields["tohex"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		f, _ := luaNum(luaArgAny(args, 0))
		n := 8
		if len(args) > 1 {
			if nf, ok := luaNum(args[1]); ok {
				n = int(nf)
			}
		}
		if n < 0 {
			n = 8
		}
		u := uint32(toBit(f))
		s := strconv.FormatUint(uint64(u), 16)
		for len(s) < n {
			s = "0" + s
		}
		if len(s) > n {
			s = s[len(s)-n:]
		}
		return strings.ToUpper(s), nil
	})
	root.vars["bit"] = bitTbl

	// ---- utility global helpers ----
	root.vars["_VERSION"] = "Lua 5.1"
	root.vars["gcinfo"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) { return float64(0), nil })
	root.vars["newproxy"] = luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		t := newLuaTable()
		if len(args) > 0 && luaTruthy(args[0]) {
			mt := newLuaTable()
			mt.fields["__index"] = t
			t.meta = mt
		}
		return t, nil
	})
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func luaErrorValue(err error) any {
	if err == nil {
		return "nil"
	}
	if lv, ok := err.(*luaValueError); ok {
		if lv.val != nil {
			return lv.val
		}
		return lv.msg
	}
	if lr, ok := err.(*luaRuntimeError); ok {
		return lr.msg
	}
	return err.Error()
}

func (vm *luaVM) resumeCoroutine(co *luaCoroutine, args []any) luaResults {
	switch co.status {
	case "dead":
		return luaResults{false, "cannot resume dead coroutine"}
	case "running", "normal":
		return luaResults{false, "cannot resume non-suspended coroutine"}
	}
	prev := vm.currentCo
	if prev != nil {
		prev.status = "normal"
	}
	co.status = "running"
	if !co.started {
		co.started = true
		go func() {
			co.vm.currentCo = co
			vals, err := co.vm.callMulti(co.fn, append([]any(nil), args...))
			ev := luaCoEvent{vals: vals, err: err, done: true}
			select {
			case co.eventCh <- ev:
			case <-co.abortCh:
			}
		}()
	} else {
		select {
		case co.resumeCh <- args:
		case <-co.abortCh:
			if prev != nil && prev.status == "normal" {
				prev.status = "running"
			}
			vm.currentCo = prev
			return luaResults{false, "cannot resume dead coroutine"}
		}
	}
	var ev luaCoEvent
	select {
	case ev = <-co.eventCh:
	case <-co.abortCh:
		if prev != nil && prev.status == "normal" {
			prev.status = "running"
		}
		vm.currentCo = prev
		return luaResults{false, "cannot resume dead coroutine"}
	}
	vm.currentCo = prev
	if prev != nil && prev.status == "normal" {
		prev.status = "running"
	}
	if ev.done {
		co.status = "dead"
	} else {
		co.status = "suspended"
	}
	if ev.err != nil {
		return luaResults{false, luaErrorValue(ev.err)}
	}
	res := luaResults{true}
	return append(res, ev.vals...)
}

func luaTableKeys(t *luaTable) []any {
	keys := make([]any, 0, len(t.arr)+len(t.fields))
	for i, v := range t.arr {
		if v != nil {
			keys = append(keys, float64(i+1))
		}
	}
	fieldKeys := make([]string, 0, len(t.fields))
	for k, v := range t.fields {
		if v != nil {
			fieldKeys = append(fieldKeys, k)
		}
	}
	sort.Strings(fieldKeys)
	for _, k := range fieldKeys {
		keys = append(keys, k)
	}
	return keys
}

func luaKeyEqual(a, b any) bool {
	if fa, ok := luaNum(a); ok {
		if fb, ok := luaNum(b); ok {
			return fa == fb
		}
	}
	return luaEqual(a, b)
}

func luaTableNext(t *luaTable, key any) (any, error) {
	keys := luaTableKeys(t)
	if key == nil {
		if len(keys) == 0 {
			return nil, nil
		}
		v, _ := t.rawGet(keys[0])
		return luaResults{keys[0], v}, nil
	}
	for i, k := range keys {
		if luaKeyEqual(k, key) {
			if i+1 >= len(keys) {
				return nil, nil
			}
			nv, _ := t.rawGet(keys[i+1])
			return luaResults{keys[i+1], nv}, nil
		}
	}
	return nil, &luaRuntimeError{"invalid key to 'next'"}
}

func luaStringFormat(format string, args []any) (string, error) {
	var b strings.Builder
	ai := 0
	for i := 0; i < len(format); i++ {
		if format[i] != '%' {
			b.WriteByte(format[i])
			continue
		}
		if i+1 < len(format) && format[i+1] == '%' {
			b.WriteByte('%')
			i++
			continue
		}
		start := i
		i++
		for i < len(format) && strings.ContainsRune("-+ #0", rune(format[i])) {
			i++
		}
		for i < len(format) && format[i] >= '0' && format[i] <= '9' {
			i++
		}
		if i < len(format) && format[i] == '.' {
			i++
			for i < len(format) && format[i] >= '0' && format[i] <= '9' {
				i++
			}
		}
		if i >= len(format) {
			return "", &luaRuntimeError{"invalid format string"}
		}
		spec := format[i]
		flags := format[start:i]
		if ai >= len(args) {
			return "", &luaRuntimeError{"bad argument to 'format' (no value)"}
		}
		a := args[ai]
		ai++
		switch spec {
		case 'd', 'i', 'u', 'o', 'x', 'X', 'c':
			f, _ := luaNum(a)
			goSpec := flags + "d"
			if spec == 'o' || spec == 'x' || spec == 'X' {
				goSpec = flags + string(spec)
			}
			if spec == 'c' {
				b.WriteByte(byte(int(f)))
				continue
			}
			b.WriteString(fmt.Sprintf(goSpec, int64(f)))
		case 'e', 'E', 'f', 'g', 'G':
			f, _ := luaNum(a)
			b.WriteString(fmt.Sprintf(flags+string(spec), f))
		case 'q':
			s, _ := luaStr(a)
			b.WriteString(strconv.Quote(s))
		case 's':
			s, _ := luaStr(a)
			b.WriteString(fmt.Sprintf(flags+"s", s))
		default:
			b.WriteByte('%')
			b.WriteByte(spec)
		}
	}
	return b.String(), nil
}

func luaClassForByte(c byte) (string, bool) {
	switch c {
	case 'a':
		return "[A-Za-z]", true
	case 'A':
		return "[^A-Za-z]", true
	case 'd':
		return "[0-9]", true
	case 'D':
		return "[^0-9]", true
	case 's':
		return "[ \t\n\r\f\v]", true
	case 'S':
		return "[^ \t\n\r\f\v]", true
	case 'w':
		return "[A-Za-z0-9_]", true
	case 'W':
		return "[^A-Za-z0-9_]", true
	case 'l':
		return "[a-z]", true
	case 'L':
		return "[^a-z]", true
	case 'u':
		return "[A-Z]", true
	case 'U':
		return "[^A-Z]", true
	case 'p':
		return "[!-/:-@\\[-`{-~]", true
	case 'P':
		return "[^!-/:-@\\[-`{-~]", true
	case 'x':
		return "[0-9A-Fa-f]", true
	case 'X':
		return "[^0-9A-Fa-f]", true
	case 'c':
		return "[\\x00-\\x1f\\x7f]", true
	case 'C':
		return "[^\\x00-\\x1f\\x7f]", true
	case 'z':
		return "\\x00", true
	}
	return "", false
}

func luaPatternToRegexp(pat string) (string, error) {
	var b strings.Builder
	b.WriteString("(?s)")
	inClass := false
	for i := 0; i < len(pat); i++ {
		c := pat[i]
		if c == '%' {
			if i+1 >= len(pat) {
				return "", fmt.Errorf("malformed pattern (ends with '%%')")
			}
			i++
			n := pat[i]
			if n == 'b' {
				// balanced match not supported by RE2; fallback literal marker
				b.WriteString(regexp.QuoteMeta("%b"))
				continue
			}
			cls, ok := luaClassForByte(n)
			if ok {
				if inClass {
					if strings.HasPrefix(cls, "[^") {
						cls = cls[2 : len(cls)-1]
					} else {
						cls = cls[1 : len(cls)-1]
					}
				}
				b.WriteString(cls)
				continue
			}
			b.WriteString(regexp.QuoteMeta(string(n)))
			continue
		}
		switch c {
		case '[':
			inClass = true
			b.WriteByte('[')
			if i+1 < len(pat) && pat[i+1] == '^' {
				i++
				b.WriteByte('^')
			}
			if i+1 < len(pat) && pat[i+1] == ']' {
				i++
				b.WriteString("\\]")
			}
		case ']':
			inClass = false
			b.WriteByte(']')
		case '-':
			if inClass {
				b.WriteByte('-')
			} else {
				b.WriteString("*?")
			}
		case '.', '*', '+', '?', '(', ')':
			b.WriteByte(c)
		case '^':
			if i == 0 {
				b.WriteByte('^')
			} else {
				b.WriteString("\\^")
			}
		case '$':
			if i == len(pat)-1 {
				b.WriteByte('$')
			} else {
				b.WriteString("\\$")
			}
		case '|', '{', '}', '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		default:
			b.WriteByte(c)
		}
	}
	return b.String(), nil
}

func luaPatternRegexp(pat string) (*regexp.Regexp, error) {
	re, err := luaPatternToRegexp(pat)
	if err != nil {
		return nil, err
	}
	return regexp.Compile(re)
}

func luaFindStart(s string, args []any) int {
	init := 1
	if len(args) > 0 {
		if f, ok := luaNum(args[0]); ok {
			init = int(f)
		}
	}
	if init < 0 {
		init = len(s) + init + 1
	}
	if init < 1 {
		init = 1
	}
	if init > len(s)+1 {
		return -1
	}
	return init - 1
}

func luaCaptureValues(s string, m []int) []any {
	if len(m) <= 2 {
		return nil
	}
	out := make([]any, 0, len(m)/2-1)
	for i := 2; i < len(m); i += 2 {
		if m[i] < 0 || m[i+1] < 0 {
			out = append(out, nil)
		} else {
			out = append(out, s[m[i]:m[i+1]])
		}
	}
	return out
}

func luaStringFind(s, pat string, extra []any) (any, error) {
	plain := false
	if len(extra) > 1 {
		plain = luaTruthy(extra[1])
	}
	startOff := luaFindStart(s, extra)
	if startOff < 0 {
		return nil, nil
	}
	if plain {
		idx := strings.Index(s[startOff:], pat)
		if idx < 0 {
			return nil, nil
		}
		st := startOff + idx
		return luaResults{float64(st + 1), float64(st + len(pat))}, nil
	}
	re, err := luaPatternRegexp(pat)
	if err != nil {
		return nil, &luaRuntimeError{err.Error()}
	}
	m := re.FindStringSubmatchIndex(s[startOff:])
	if m == nil {
		return nil, nil
	}
	out := luaResults{float64(startOff + m[0] + 1), float64(startOff + m[1])}
	for _, cv := range luaCaptureValues(s[startOff:], m) {
		out = append(out, cv)
	}
	return out, nil
}

func luaStringMatch(s, pat string, extra []any) (any, error) {
	startOff := luaFindStart(s, extra)
	if startOff < 0 {
		return nil, nil
	}
	re, err := luaPatternRegexp(pat)
	if err != nil {
		return nil, &luaRuntimeError{err.Error()}
	}
	m := re.FindStringSubmatchIndex(s[startOff:])
	if m == nil {
		return nil, nil
	}
	caps := luaCaptureValues(s[startOff:], m)
	if len(caps) == 0 {
		return s[startOff+m[0] : startOff+m[1]], nil
	}
	if len(caps) == 1 {
		return caps[0], nil
	}
	return luaResults(caps), nil
}

func luaStringGmatch(s, pat string) (any, error) {
	re, err := luaPatternRegexp(pat)
	if err != nil {
		return nil, &luaRuntimeError{err.Error()}
	}
	pos := 0
	var matches [][]int
	for pos <= len(s) {
		m := re.FindStringSubmatchIndex(s[pos:])
		if m == nil {
			break
		}
		for i := range m {
			if m[i] >= 0 {
				m[i] += pos
			}
		}
		matches = append(matches, m)
		if m[0] == m[1] {
			pos = m[1] + 1
		} else {
			pos = m[1]
		}
	}
	idx := 0
	return luaBuiltin(func(vm *luaVM, args []any) (any, error) {
		if idx >= len(matches) {
			return nil, nil
		}
		m := matches[idx]
		idx++
		caps := luaCaptureValues(s, m)
		if len(caps) == 0 {
			return s[m[0]:m[1]], nil
		}
		if len(caps) == 1 {
			return caps[0], nil
		}
		return luaResults(caps), nil
	}), nil
}

func luaExpandReplacement(repl, s string, m []int) string {
	var b strings.Builder
	for i := 0; i < len(repl); i++ {
		if repl[i] != '%' || i+1 >= len(repl) {
			b.WriteByte(repl[i])
			continue
		}
		i++
		c := repl[i]
		if c == '%' {
			b.WriteByte('%')
			continue
		}
		if c >= '0' && c <= '9' {
			idx := int(c - '0')
			if idx == 0 {
				b.WriteString(s[m[0]:m[1]])
				continue
			}
			ci := 2 + (idx-1)*2
			if ci+1 < len(m) && m[ci] >= 0 && m[ci+1] >= 0 {
				b.WriteString(s[m[ci]:m[ci+1]])
			}
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

func (vm *luaVM) luaStringGsub(s, pat string, repl any, max int) (any, error) {
	re, err := luaPatternRegexp(pat)
	if err != nil {
		return nil, &luaRuntimeError{err.Error()}
	}
	var ms [][]int
	pos := 0
	for pos <= len(s) {
		m := re.FindStringSubmatchIndex(s[pos:])
		if m == nil {
			break
		}
		for i := range m {
			if m[i] >= 0 {
				m[i] += pos
			}
		}
		ms = append(ms, m)
		if m[0] == m[1] {
			pos = m[1] + 1
		} else {
			pos = m[1]
		}
		if max >= 0 && len(ms) >= max {
			break
		}
	}
	var b strings.Builder
	last := 0
	count := 0
	for _, m := range ms {
		b.WriteString(s[last:m[0]])
		whole := s[m[0]:m[1]]
		capVals := luaCaptureValues(s, m)
		var replacement string
		keep := false
		switch r := repl.(type) {
		case string:
			replacement = luaExpandReplacement(r, s, m)
		case float64, int64, int:
			rs, _ := luaStr(r)
			replacement = rs
		case *luaTable:
			var key any = whole
			if len(capVals) > 0 {
				key = capVals[0]
			}
			lv, lerr := vm.luaGet(r, key)
			if lerr != nil {
				return nil, lerr
			}
			if lv == nil || lv == false {
				keep = true
			} else {
				replacement, _ = luaStr(lv)
			}
		default:
			callArgs := capVals
			if len(callArgs) == 0 {
				callArgs = []any{whole}
			}
			rv, cerr := vm.callValue(repl, callArgs)
			if cerr != nil {
				return nil, cerr
			}
			if rv == nil || rv == false {
				keep = true
			} else {
				replacement, _ = luaStr(rv)
			}
		}
		if keep {
			b.WriteString(whole)
		} else {
			b.WriteString(replacement)
			count++
		}
		last = m[1]
	}
	b.WriteString(s[last:])
	return luaResults{b.String(), float64(count)}, nil
}

func luaStrftimeToGo(format string) string {
	repl := []struct{ from, to string }{
		{"%Y", "2006"}, {"%m", "01"}, {"%d", "02"}, {"%H", "15"}, {"%M", "04"}, {"%S", "05"},
		{"%y", "06"}, {"%j", "002"}, {"%a", "Mon"}, {"%A", "Monday"}, {"%b", "Jan"}, {"%B", "January"},
		{"%I", "03"}, {"%p", "PM"}, {"%Z", "MST"}, {"%%", "%"},
	}
	out := format
	for _, r := range repl {
		out = strings.ReplaceAll(out, r.from, r.to)
	}
	return out
}
