package mkddb

import (
	"math"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

type joinKeyPair struct {
	l, r     int
	lExpr    query.Expr // optional expression key on the left row
	rExpr    query.Expr // optional expression key on the right row
	temporal ColumnType
}

func (p joinKeyPair) normalize(v any) any {
	if text, ok := v.(string); ok {
		if coerced, ok := coerceToColumnType(p.temporal, text); ok {
			return coerced
		}
	}
	return v
}

func (p joinKeyPair) evalLeft(env *evalCtx, left *relation, row []any, rc *rowCtx) (any, error) {
	if p.lExpr == nil {
		if p.l < 0 || p.l >= len(row) {
			return nil, nil
		}
		return row[p.l], nil
	}
	rc.rel, rc.vals, rc.idx = left, row, -1
	env.row = rc
	return evalE(env, p.lExpr)
}

func (p joinKeyPair) evalRight(env *evalCtx, right *relation, row []any, rc *rowCtx) (any, error) {
	if p.rExpr == nil {
		if p.r < 0 || p.r >= len(row) {
			return nil, nil
		}
		return row[p.r], nil
	}
	rc.rel, rc.vals, rc.idx = right, row, -1
	env.row = rc
	return evalE(env, p.rExpr)
}

func joinPlanHasExprKeys(keys []joinKeyPair) bool {
	for _, kp := range keys {
		if kp.lExpr != nil || kp.rExpr != nil {
			return true
		}
	}
	return false
}

// exprOnlyInRelation reports whether e contains no subqueries and every column
// reference resolves uniquely against rel. This lets a hash join evaluate
// expression keys (e.g. DATE(o.placed_at) = d.day) once per row.
func exprOnlyInRelation(e query.Expr, rel *relation) bool {
	if e == nil || rel == nil || exprContainsSubquery(e) {
		return false
	}
	return !exprHasColumnMatching(e, func(cr *query.ColumnRef) bool {
		_, amb, found := findColumnInRel(rel, cr)
		return amb || !found
	})
}

// buildExprJoinKey turns an equality between two side-local expressions into a
// hashable key pair. At least one side must be a non-ColumnRef expression.
func buildExprJoinKey(leftExpr, rightExpr query.Expr, left, right *relation) (joinKeyPair, bool) {
	if !exprOnlyInRelation(leftExpr, left) || !exprOnlyInRelation(rightExpr, right) {
		return joinKeyPair{}, false
	}
	_, leftPlain := leftExpr.(*query.ColumnRef)
	_, rightPlain := rightExpr.(*query.ColumnRef)
	if leftPlain && rightPlain {
		return joinKeyPair{}, false
	}
	var kp joinKeyPair
	kp.l, kp.r = -1, -1
	if leftPlain {
		idx, amb, found := findColumnInRel(left, leftExpr.(*query.ColumnRef))
		if amb || !found {
			return joinKeyPair{}, false
		}
		kp.l = idx
	} else {
		kp.lExpr = leftExpr
	}
	if rightPlain {
		idx, amb, found := findColumnInRel(right, rightExpr.(*query.ColumnRef))
		if amb || !found {
			return joinKeyPair{}, false
		}
		kp.r = idx
	} else {
		kp.rExpr = rightExpr
	}
	if kp.lExpr == nil && kp.l >= 0 && kp.l < len(left.cols) {
		col := left.cols[kp.l]
		if col.HasType && (col.Type.Kind == TypeDate || col.Type.Kind == TypeDateTime) {
			kp.temporal = col.Type
		}
	}
	if kp.temporal.Kind == 0 && kp.rExpr == nil && kp.r >= 0 && kp.r < len(right.cols) {
		col := right.cols[kp.r]
		if col.HasType && (col.Type.Kind == TypeDate || col.Type.Kind == TypeDateTime) {
			kp.temporal = col.Type
		}
	}
	return kp, true
}

const joinKeyMaxInline = 4

type joinKeyVal struct {
	kind uint8 // 1=int, 2=float, 3=string, 4=uint
	i    int64
	f    float64
	s    string
}

type joinKey struct {
	n        uint8
	vals     [joinKeyMaxInline]joinKeyVal
	overflow string // canonical string fallback for >4 key components
}

type joinHashPlan struct {
	keys     []joinKeyPair
	rightMap map[joinKey][]int
	residual []query.Expr

	// Runtime filter built from the hash side: a Bloom filter over join keys
	// plus numeric min/max bounds for single integer/float keys.
	bloom     []uint64
	bloomOK   bool
	minMaxOK  bool
	filterMin float64
	filterMax float64
}

const joinBloomWords = 1024 // 64 Kbit

func mixKeyWord(h, x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	h ^= x
	h *= 0x100000001b3
	return h
}

func joinKeyHash(k joinKey) uint64 {
	h := uint64(1469598103934665603)
	if k.overflow != "" {
		for i := 0; i < len(k.overflow); i++ {
			h ^= uint64(k.overflow[i])
			h *= 1099511628211
		}
		return h
	}
	h = mixKeyWord(h, uint64(k.n))
	for i := 0; i < int(k.n) && i < joinKeyMaxInline; i++ {
		v := k.vals[i]
		h = mixKeyWord(h, uint64(v.kind))
		switch v.kind {
		case 1:
			h = mixKeyWord(h, uint64(v.i))
		case 2:
			h = mixKeyWord(h, math.Float64bits(v.f))
		case 3:
			sh := uint64(1469598103934665603)
			for j := 0; j < len(v.s); j++ {
				sh ^= uint64(v.s[j])
				sh *= 1099511628211
			}
			h = mixKeyWord(h, sh)
		case 4:
			h = mixKeyWord(h, uint64(v.i))
		}
	}
	return h
}

func (hp *joinHashPlan) addFilterKey(key joinKey, keyVals []any) {
	if !hp.bloomOK {
		hp.bloom = make([]uint64, joinBloomWords)
		hp.bloomOK = true
	}
	hv := joinKeyHash(key)
	hp.bloom[(hv>>6)%joinBloomWords] |= uint64(1) << (hv & 63)
	if len(keyVals) == 1 {
		if f, ok := floatSQL(keyVals[0]); ok && !math.IsNaN(f) && !math.IsInf(f, 0) {
			if !hp.minMaxOK {
				hp.filterMin, hp.filterMax = f, f
				hp.minMaxOK = true
			} else {
				if f < hp.filterMin {
					hp.filterMin = f
				}
				if f > hp.filterMax {
					hp.filterMax = f
				}
			}
		}
	}
}

// mayMatch returns false only when the runtime filter proves no hash-side row
// can match the given probe key.
func (hp *joinHashPlan) mayMatch(key joinKey, keyVals []any) bool {
	if hp.bloomOK {
		hv := joinKeyHash(key)
		if hp.bloom[(hv>>6)%joinBloomWords]&(uint64(1)<<(hv&63)) == 0 {
			return false
		}
	}
	if hp.minMaxOK && len(keyVals) == 1 {
		if f, ok := floatSQL(keyVals[0]); ok && !math.IsNaN(f) && !math.IsInf(f, 0) {
			if f < hp.filterMin || f > hp.filterMax {
				return false
			}
		}
	}
	return true
}

func joinKeyValFromAny(v any) (joinKeyVal, bool) {
	switch x := v.(type) {
	case bool:
		if x {
			return joinKeyVal{kind: 1, i: 1}, true
		}
		return joinKeyVal{kind: 1, i: 0}, true
	case int64:
		return joinKeyVal{kind: 1, i: x}, true
	case int:
		return joinKeyVal{kind: 1, i: int64(x)}, true
	case int32:
		return joinKeyVal{kind: 1, i: int64(x)}, true
	case int16:
		return joinKeyVal{kind: 1, i: int64(x)}, true
	case int8:
		return joinKeyVal{kind: 1, i: int64(x)}, true
	case uint64:
		if x <= math.MaxInt64 {
			return joinKeyVal{kind: 1, i: int64(x)}, true
		}
		return joinKeyVal{kind: 4, i: int64(x)}, true
	case uint32:
		return joinKeyVal{kind: 1, i: int64(x)}, true
	case uint16:
		return joinKeyVal{kind: 1, i: int64(x)}, true
	case uint8:
		return joinKeyVal{kind: 1, i: int64(x)}, true
	case float64:
		if !math.IsNaN(x) && !math.IsInf(x, 0) && x == math.Trunc(x) && x >= math.MinInt64 && x <= math.MaxInt64 {
			return joinKeyVal{kind: 1, i: int64(x)}, true
		}
		return joinKeyVal{kind: 2, f: x}, true
	case float32:
		f := float64(x)
		if !math.IsNaN(f) && !math.IsInf(f, 0) && f == math.Trunc(f) && f >= math.MinInt64 && f <= math.MaxInt64 {
			return joinKeyVal{kind: 1, i: int64(f)}, true
		}
		return joinKeyVal{kind: 2, f: f}, true
	case string:
		return joinKeyVal{kind: 3, s: x}, true
	case []byte:
		return joinKeyVal{kind: 3, s: string(x)}, true
	default:
		return joinKeyVal{}, false
	}
}

func joinHashKey(vals []any) (joinKey, bool) {
	if len(vals) == 0 {
		return joinKey{}, false
	}
	if len(vals) > joinKeyMaxInline {
		var b strings.Builder
		for _, v := range vals {
			if v == nil {
				return joinKey{}, false
			}
			switch x := v.(type) {
			case bool:
				if x {
					b.WriteString("I:1|")
				} else {
					b.WriteString("I:0|")
				}
			case int64:
				b.WriteString("I:" + strconv.FormatInt(x, 10) + "|")
			case int:
				b.WriteString("I:" + strconv.FormatInt(int64(x), 10) + "|")
			case int32:
				b.WriteString("I:" + strconv.FormatInt(int64(x), 10) + "|")
			case int16:
				b.WriteString("I:" + strconv.FormatInt(int64(x), 10) + "|")
			case int8:
				b.WriteString("I:" + strconv.FormatInt(int64(x), 10) + "|")
			case uint64:
				b.WriteString("I:" + strconv.FormatUint(x, 10) + "|")
			case uint32:
				b.WriteString("I:" + strconv.FormatUint(uint64(x), 10) + "|")
			case uint16:
				b.WriteString("I:" + strconv.FormatUint(uint64(x), 10) + "|")
			case uint8:
				b.WriteString("I:" + strconv.FormatUint(uint64(x), 10) + "|")
			case float64:
				if !math.IsNaN(x) && !math.IsInf(x, 0) && x == math.Trunc(x) && x >= math.MinInt64 && x <= math.MaxInt64 {
					b.WriteString("I:" + strconv.FormatInt(int64(x), 10) + "|")
				} else {
					b.WriteString("F:" + strconv.FormatFloat(x, 'g', -1, 64) + "|")
				}
			case float32:
				f := float64(x)
				if !math.IsNaN(f) && !math.IsInf(f, 0) && f == math.Trunc(f) && f >= math.MinInt64 && f <= math.MaxInt64 {
					b.WriteString("I:" + strconv.FormatInt(int64(f), 10) + "|")
				} else {
					b.WriteString("F:" + strconv.FormatFloat(f, 'g', -1, 64) + "|")
				}
			case string:
				b.WriteString("S" + strconv.Itoa(len(x)) + ":" + x + "|")
			case []byte:
				s := string(x)
				b.WriteString("S" + strconv.Itoa(len(s)) + ":" + s + "|")
			default:
				return joinKey{}, false
			}
		}
		return joinKey{n: uint8(len(vals)), overflow: b.String()}, true
	}
	var k joinKey
	k.n = uint8(len(vals))
	for i, v := range vals {
		if v == nil {
			return joinKey{}, false
		}
		kv, ok := joinKeyValFromAny(v)
		if !ok {
			return joinKey{}, false
		}
		k.vals[i] = kv
	}
	return k, true
}

func resolveJoinColumnRef(left, right *relation, ref *query.ColumnRef) (side int, idx int, ok bool) {
	lidx, lamb, lfound := findColumnInRel(left, ref)
	ridx, ramb, rfound := findColumnInRel(right, ref)
	if lamb || ramb {
		return -1, -1, false
	}
	if lfound && rfound {
		return -1, -1, false
	}
	if lfound {
		return 0, lidx, true
	}
	if rfound {
		return 1, ridx, true
	}
	return -1, -1, false
}

// buildJoinHashPlan extracts equality keys from USING/NATURAL pairs, simple
// column=column conjuncts, or functional equi-joins (side-local expressions on
// either side of the ON equality). Other ON conjuncts stay residual.
func buildJoinHashPlan(ctx *evalCtx, j *query.JoinedTable, pairs []joinKeyPair, left, right *relation) *joinHashPlan {
	if right == nil || left == nil {
		return nil
	}
	var plan joinHashPlan
	if len(pairs) > 0 {
		for _, p := range pairs {
			if p.l < 0 || p.r < 0 || p.l >= len(left.cols) || p.r >= len(right.cols) {
				return nil
			}
			plan.keys = append(plan.keys, joinKeyPair{l: p.l, r: p.r})
		}
	} else if j.On != nil {
		for _, conj := range flattenAnd(j.On) {
			be, ok := conj.(*query.BinaryExpr)
			if ok && be.Op == "=" {
				lref, lok := be.Left.(*query.ColumnRef)
				rref, rok := be.Right.(*query.ColumnRef)
				if lok && rok {
					s1, i1, ok1 := resolveJoinColumnRef(left, right, lref)
					s2, i2, ok2 := resolveJoinColumnRef(left, right, rref)
					if ok1 && ok2 && s1 != s2 {
						if s1 == 0 && s2 == 1 {
							plan.keys = append(plan.keys, joinKeyPair{l: i1, r: i2})
						} else {
							plan.keys = append(plan.keys, joinKeyPair{l: i2, r: i1})
						}
						continue
					}
				}
				if ctx != nil {
					if kp, eok := buildExprJoinKey(be.Left, be.Right, left, right); eok {
						plan.keys = append(plan.keys, kp)
						continue
					}
					if kp, eok := buildExprJoinKey(be.Right, be.Left, left, right); eok {
						plan.keys = append(plan.keys, kp)
						continue
					}
				}
			}
			plan.residual = append(plan.residual, conj)
		}
	}
	if len(plan.keys) == 0 {
		return nil
	}
	if !joinPlanHasExprKeys(plan.keys) {
		for i := range plan.keys {
			pair := &plan.keys[i]
			for _, col := range []relColumn{left.cols[pair.l], right.cols[pair.r]} {
				if col.HasType && (col.Type.Kind == TypeDate || col.Type.Kind == TypeDateTime) {
					pair.temporal = col.Type
					break
				}
			}
		}
	}
	plan.rightMap = make(map[joinKey][]int, len(right.rows))
	vals := make([]any, len(plan.keys))
	var keyEnv *evalCtx
	var keyRC *rowCtx
	if joinPlanHasExprKeys(plan.keys) {
		keyRC = &rowCtx{rel: right, vals: nil, idx: -1}
		keyEnv = ctx.withRow(keyRC)
	}
	for ri, rrow := range right.rows {
		null := false
		for k, kp := range plan.keys {
			var v any
			if keyEnv != nil {
				var err error
				v, err = kp.evalRight(keyEnv, right, rrow, keyRC)
				if err != nil {
					// Any expression error falls back to the general evaluator.
					return nil
				}
			} else if kp.r < len(rrow) {
				v = rrow[kp.r]
			}
			if v == nil {
				null = true
				break
			}
			vals[k] = kp.normalize(v)
		}
		if null {
			continue
		}
		key, ok := joinHashKey(vals)
		if !ok {
			continue
		}
		plan.rightMap[key] = append(plan.rightMap[key], ri)
		plan.addFilterKey(key, vals)
	}
	return &plan
}

func joinKeysEqual(ctx *evalCtx, leftRow, rightRow []any, left, right *relation, keys []joinKeyPair) (bool, error) {
	if !joinPlanHasExprKeys(keys) {
		for _, kp := range keys {
			if kp.l >= len(leftRow) || kp.r >= len(rightRow) {
				return false, nil
			}
			lv, rv := leftRow[kp.l], rightRow[kp.r]
			if lv == nil || rv == nil {
				return false, nil
			}
			cmp, hasNull, err := compareSQL(kp.normalize(lv), kp.normalize(rv))
			if err != nil || hasNull || cmp != 0 {
				return false, nil
			}
		}
		return true, nil
	}
	rc := &rowCtx{}
	env := ctx.withRow(rc)
	for _, kp := range keys {
		lv, err := kp.evalLeft(env, left, leftRow, rc)
		if err != nil {
			return false, err
		}
		rv, err := kp.evalRight(env, right, rightRow, rc)
		if err != nil {
			return false, err
		}
		if lv == nil || rv == nil {
			return false, nil
		}
		cmp, hasNull, err := compareSQL(kp.normalize(lv), kp.normalize(rv))
		if err != nil || hasNull || cmp != 0 {
			return false, nil
		}
	}
	return true, nil
}

func buildJoinHashPlanFor(ctx *evalCtx, j *query.JoinedTable, pairs []joinKeyPair, left, right *relation) *joinHashPlan {
	return buildJoinHashPlan(ctx, j, pairs, left, right)
}
