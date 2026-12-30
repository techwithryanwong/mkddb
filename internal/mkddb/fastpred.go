package mkddb

import (
	"encoding/binary"
	"fmt"
	"math"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// fastPred is a compiled WHERE predicate with three-valued SQL logic:
// 1 = true, 0 = false, -1 = NULL/unknown.
type fastPred func(raw []byte) (int8, error)

func compileFastPredicate(e query.Expr, s *Schema, params []any) (fastPred, bool, error) {
	if e == nil {
		return nil, true, nil
	}
	switch x := e.(type) {
	case *query.BinaryExpr:
		switch x.Op {
		case "AND", "OR":
			l, lok, err := compileFastPredicate(x.Left, s, params)
			if err != nil || !lok {
				return nil, false, err
			}
			r, rok, err := compileFastPredicate(x.Right, s, params)
			if err != nil || !rok {
				return nil, false, err
			}
			if x.Op == "AND" {
				return func(raw []byte) (int8, error) {
					lv, err := l(raw)
					if err != nil {
						return 0, err
					}
					if lv == 0 {
						return 0, nil
					}
					rv, err := r(raw)
					if err != nil {
						return 0, err
					}
					if rv == 0 {
						return 0, nil
					}
					if lv == 1 && rv == 1 {
						return 1, nil
					}
					return -1, nil
				}, true, nil
			}
			return func(raw []byte) (int8, error) {
				lv, err := l(raw)
				if err != nil {
					return 0, err
				}
				if lv == 1 {
					return 1, nil
				}
				rv, err := r(raw)
				if err != nil {
					return 0, err
				}
				if rv == 1 {
					return 1, nil
				}
				if lv == 0 && rv == 0 {
					return 0, nil
				}
				return -1, nil
			}, true, nil
		}
		op := x.Op
		switch op {
		case "=", "!=", "<", "<=", ">", ">=":
		default:
			return nil, false, nil
		}
		if lr, lok := x.Left.(*query.ColumnRef); lok {
			if rr, rok := x.Right.(*query.ColumnRef); rok {
				if li, ri := s.ColumnIndex(lr.Name), s.ColumnIndex(rr.Name); li >= 0 && ri >= 0 &&
					isRawFastIntKind(s.Columns[li].Type.Kind) && isRawFastIntKind(s.Columns[ri].Type.Kind) &&
					!s.Columns[li].Unsigned && !s.Columns[ri].Unsigned {
					lcol, rcol := &s.Columns[li], &s.Columns[ri]
					li, ri := li, ri
					return func(raw []byte) (int8, error) {
						if columnIsNull(raw, li) || columnIsNull(raw, ri) {
							return -1, nil
						}
						lv := rawFastIntValue(raw[lcol.Offset:], lcol.Type.Kind)
						rv := rawFastIntValue(raw[rcol.Offset:], rcol.Type.Kind)
						cmp := 0
						if lv < rv {
							cmp = -1
						} else if lv > rv {
							cmp = 1
						}
						return cmpBool(cmp, op), nil
					}, true, nil
				}
			}
		}
		var ref *query.ColumnRef
		var keyExpr query.Expr
		if r, ok := x.Left.(*query.ColumnRef); ok && isConstExpr(x.Right) {
			ref = r
			keyExpr = x.Right
		} else if r, ok := x.Right.(*query.ColumnRef); ok && isConstExpr(x.Left) {
			ref = r
			keyExpr = x.Left
			op = flipOp(op)
		} else {
			return nil, false, nil
		}
		colIdx := s.ColumnIndex(ref.Name)
		if colIdx < 0 {
			return nil, false, nil
		}
		key, err := evalConst(keyExpr, params)
		if err != nil {
			return nil, false, err
		}
		fn, ok := compileLeafComparison(s, colIdx, op, key)
		return fn, ok, nil
	case *query.BetweenExpr:
		ref, ok := x.X.(*query.ColumnRef)
		if !ok {
			return nil, false, nil
		}
		colIdx := s.ColumnIndex(ref.Name)
		if colIdx < 0 {
			return nil, false, nil
		}
		loVal, err := evalConst(x.Low, params)
		if err != nil {
			return nil, false, err
		}
		hiVal, err := evalConst(x.High, params)
		if err != nil {
			return nil, false, err
		}
		loFn, ok := compileLeafComparison(s, colIdx, ">=", loVal)
		if !ok {
			return nil, false, nil
		}
		hiFn, ok := compileLeafComparison(s, colIdx, "<=", hiVal)
		if !ok {
			return nil, false, nil
		}
		not := x.Not
		return func(raw []byte) (int8, error) {
			lv, err := loFn(raw)
			if err != nil {
				return 0, err
			}
			if lv == 0 {
				if not {
					return 1, nil
				}
				return 0, nil
			}
			hv, err := hiFn(raw)
			if err != nil {
				return 0, err
			}
			if hv == 0 {
				if not {
					return 1, nil
				}
				return 0, nil
			}
			if lv == 1 && hv == 1 {
				if not {
					return 0, nil
				}
				return 1, nil
			}
			return -1, nil
		}, true, nil
	case *query.UnaryExpr:
		if x.Op != "NOT" {
			return nil, false, nil
		}
		inner, ok, err := compileFastPredicate(x.X, s, params)
		if err != nil || !ok {
			return nil, false, err
		}
		return func(raw []byte) (int8, error) {
			v, err := inner(raw)
			if err != nil {
				return 0, err
			}
			if v < 0 {
				return -1, nil
			}
			if v == 1 {
				return 0, nil
			}
			return 1, nil
		}, true, nil
	case *query.IsNullExpr:
		ref, ok := x.X.(*query.ColumnRef)
		if !ok {
			return nil, false, nil
		}
		idx := s.ColumnIndex(ref.Name)
		if idx < 0 {
			return nil, false, nil
		}
		not := x.Not
		return func(raw []byte) (int8, error) {
			isNull := raw[1+idx/8]&(1<<uint(idx%8)) != 0
			if not {
				isNull = !isNull
			}
			if isNull {
				return 1, nil
			}
			return 0, nil
		}, true, nil
	}
	return nil, false, nil
}

func columnIsNull(raw []byte, colIdx int) bool {
	return raw[1+colIdx/8]&(1<<uint(colIdx%8)) != 0
}

func cmpBool(cmp int, op string) int8 {
	var b bool
	switch op {
	case "=":
		b = cmp == 0
	case "!=":
		b = cmp != 0
	case "<":
		b = cmp < 0
	case "<=":
		b = cmp <= 0
	case ">":
		b = cmp > 0
	case ">=":
		b = cmp >= 0
	}
	if b {
		return 1
	}
	return 0
}

func isRawFastIntKind(k TypeKind) bool {
	switch k {
	case TypeBool, TypeTinyInt, TypeSmallInt, TypeInt, TypeBigInt:
		return true
	}
	return false
}

func rawFastIntValue(b []byte, k TypeKind) int64 {
	switch k {
	case TypeBool:
		return int64(b[0])
	case TypeTinyInt:
		return int64(int8(b[0]))
	case TypeSmallInt:
		return int64(int16(binary.LittleEndian.Uint16(b[:2])))
	case TypeInt:
		return int64(int32(binary.LittleEndian.Uint32(b[:4])))
	case TypeBigInt:
		return int64(binary.LittleEndian.Uint64(b[:8]))
	}
	return 0
}

func compileLeafComparison(s *Schema, colIdx int, op string, key any) (fastPred, bool) {
	if key == nil {
		return func([]byte) (int8, error) { return -1, nil }, true
	}
	col := s.Columns[colIdx]
	off := col.Offset
	switch col.Type.Kind {
	case TypeBool, TypeTinyInt, TypeSmallInt, TypeInt, TypeBigInt:
		if ki, ok := asInt(key); ok && !isFloatValue(key) {
			return func(raw []byte) (int8, error) {
				if columnIsNull(raw, colIdx) {
					return -1, nil
				}
				var v int64
				switch col.Type.Kind {
				case TypeBool:
					v = int64(raw[off])
				case TypeTinyInt:
					v = int64(int8(raw[off]))
				case TypeSmallInt:
					v = int64(int16(binary.LittleEndian.Uint16(raw[off : off+2])))
				case TypeInt:
					v = int64(int32(binary.LittleEndian.Uint32(raw[off : off+4])))
				case TypeBigInt:
					v = int64(binary.LittleEndian.Uint64(raw[off : off+8]))
				}
				cmp := 0
				if v < ki {
					cmp = -1
				} else if v > ki {
					cmp = 1
				}
				return cmpBool(cmp, op), nil
			}, true
		}
		if kf, ok := asFloat(key); ok {
			return func(raw []byte) (int8, error) {
				if columnIsNull(raw, colIdx) {
					return -1, nil
				}
				var v int64
				switch col.Type.Kind {
				case TypeBool:
					v = int64(raw[off])
				case TypeTinyInt:
					v = int64(int8(raw[off]))
				case TypeSmallInt:
					v = int64(int16(binary.LittleEndian.Uint16(raw[off : off+2])))
				case TypeInt:
					v = int64(int32(binary.LittleEndian.Uint32(raw[off : off+4])))
				case TypeBigInt:
					v = int64(binary.LittleEndian.Uint64(raw[off : off+8]))
				}
				return cmpBool(compareFloats(float64(v), kf), op), nil
			}, true
		}
		return nil, false
	case TypeFloat, TypeDouble, TypeDecimal:
		kf, ok := asFloat(key)
		if !ok {
			return nil, false
		}
		return func(raw []byte) (int8, error) {
			if columnIsNull(raw, colIdx) {
				return -1, nil
			}
			var v float64
			switch col.Type.Kind {
			case TypeFloat:
				v = float64(math.Float32frombits(binary.LittleEndian.Uint32(raw[off : off+4])))
			case TypeDouble:
				v = math.Float64frombits(binary.LittleEndian.Uint64(raw[off : off+8]))
			case TypeDecimal:
				scaled := int64(binary.LittleEndian.Uint64(raw[off : off+8]))
				v = float64(scaled) / math.Pow10(col.Type.Scale)
			}
			return cmpBool(compareFloats(v, kf), op), nil
		}, true
	case TypeMediumInt, TypeYear:
		ki, ok := asInt(key)
		if !ok {
			kf, fok := asFloat(key)
			if !fok {
				return nil, false
			}
			return func(raw []byte) (int8, error) {
				v, isNull, err := DecodeInt64Column(s, colIdx, raw)
				if err != nil {
					return 0, err
				}
				if isNull {
					return -1, nil
				}
				return cmpBool(compareFloats(float64(v), kf), op), nil
			}, true
		}
		return func(raw []byte) (int8, error) {
			v, isNull, err := DecodeInt64Column(s, colIdx, raw)
			if err != nil {
				return 0, err
			}
			if isNull {
				return -1, nil
			}
			cmp := 0
			if v < ki {
				cmp = -1
			} else if v > ki {
				cmp = 1
			}
			return cmpBool(cmp, op), nil
		}, true
	case TypeDate, TypeDateTime:
		ki, ok := asInt(key)
		if !ok {
			s, sok := key.(string)
			if !sok {
				return nil, false
			}
			conv, cok := coerceToColumnType(col.Type, s)
			if !cok {
				return nil, false
			}
			ki, ok = conv.(int64)
			if !ok {
				return nil, false
			}
		}
		return func(raw []byte) (int8, error) {
			if columnIsNull(raw, colIdx) {
				return -1, nil
			}
			var v int64
			if col.Type.Kind == TypeDate {
				v = int64(int32(binary.LittleEndian.Uint32(raw[off : off+4])))
			} else {
				v = int64(binary.LittleEndian.Uint64(raw[off : off+8]))
			}
			cmp := 0
			if v < ki {
				cmp = -1
			} else if v > ki {
				cmp = 1
			}
			return cmpBool(cmp, op), nil
		}, true
	case TypeChar, TypeVarchar:
		ks, ok := key.(string)
		if !ok {
			return nil, false
		}
		coll := col.Collation
		if coll == "" {
			coll = "utf8mb4_general_ci"
		}
		if ci, pad, fastOK := fastASCIICollation(coll); fastOK && isASCIIString(ks) {
			key := ks
			if pad {
				key = strings.TrimRight(key, " ")
			}
			return func(raw []byte) (int8, error) {
				if columnIsNull(raw, colIdx) {
					return -1, nil
				}
				end := off + col.Width
				for end > off && raw[end-1] == 0 {
					end--
				}
				b := raw[off:end]
				if pad {
					for len(b) > 0 && b[len(b)-1] == ' ' {
						b = b[:len(b)-1]
					}
				}
				for _, c := range b {
					if c >= 0x80 {
						return cmpBool(compareStringsCollated(string(b), ks, coll), op), nil
					}
				}
				n := len(b)
				if len(key) < n {
					n = len(key)
				}
				cmp := 0
				for i := 0; i < n; i++ {
					cb, ck := b[i], key[i]
					if ci {
						cb, ck = asciiFoldByte(cb), asciiFoldByte(ck)
					}
					if cb < ck {
						cmp = -1
						break
					}
					if cb > ck {
						cmp = 1
						break
					}
				}
				if cmp == 0 {
					switch {
					case len(b) < len(key):
						cmp = -1
					case len(b) > len(key):
						cmp = 1
					}
				}
				return cmpBool(cmp, op), nil
			}, true
		}
		return func(raw []byte) (int8, error) {
			if columnIsNull(raw, colIdx) {
				return -1, nil
			}
			end := off + col.Width
			for end > off && raw[end-1] == 0 {
				end--
			}
			v := string(raw[off:end])
			return cmpBool(compareStringsCollated(v, ks, coll), op), nil
		}, true
	}
	return nil, false
}

func isFloatValue(v any) bool {
	switch v.(type) {
	case float64, float32:
		return true
	}
	return false
}

func compareFloats(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	case a == b:
		return 0
	default:
		return 0
	}
}

var _ = fmt.Sprintf
