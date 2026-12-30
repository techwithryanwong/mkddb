package mkddb

import (
	"strings"

	"world.local/playground/internal/mkddb/query"
)

const planCacheLimit = 2048

type planCacheKey struct {
	sel       *query.Select
	schemaGen uint64
	statsGen  uint64
	collation string
	sqlMode   string
}

type cachedPlanEntry struct {
	plan *Plan
}

func exprContainsPlaceholder(e query.Expr) bool {
	if e == nil {
		return false
	}
	found := false
	var walk func(query.Expr)
	walk = func(x query.Expr) {
		if x == nil || found {
			return
		}
		switch v := x.(type) {
		case *query.Placeholder:
			found = true
		case *query.UnaryExpr:
			walk(v.X)
		case *query.BinaryExpr:
			walk(v.Left)
			walk(v.Right)
		case *query.BetweenExpr:
			walk(v.X)
			walk(v.Low)
			walk(v.High)
		case *query.IsNullExpr:
			walk(v.X)
		case *query.LikeExpr:
			walk(v.X)
			walk(v.Pattern)
			walk(v.Escape)
		case *query.CaseExpr:
			walk(v.Operand)
			for _, w := range v.Whens {
				walk(w.Cond)
				walk(w.Value)
			}
			walk(v.Else)
		case *query.FuncCall:
			for _, a := range v.Args {
				walk(a)
			}
		case *query.CastExpr:
			walk(v.X)
		case *query.CollateExpr:
			walk(v.X)
		case *query.IntervalExpr:
			walk(v.Value)
		case *query.ExtractExpr:
			walk(v.X)
		case *query.TrimExpr:
			walk(v.Rem)
			walk(v.X)
		case *query.PositionExpr:
			walk(v.Substr)
			walk(v.Str)
		case *query.InExpr:
			walk(v.X)
			for _, it := range v.List {
				walk(it)
			}
		case *query.TupleExpr:
			for _, it := range v.Values {
				walk(it)
			}
		case *query.RowExpr:
			for _, it := range v.Values {
				walk(it)
			}
		case *query.MemberOfExpr:
			walk(v.X)
			walk(v.Set)
		}
	}
	walk(e)
	return found
}

func (db *DB) markPlanCacheableStatement(st *query.Statement) {
	if db == nil || db.planCacheMu == nil || st == nil {
		return
	}
	db.planCacheMu.Lock()
	defer db.planCacheMu.Unlock()
	if db.astSelects == nil {
		db.astSelects = map[*query.Select]bool{}
	}
	if len(db.astSelects) > 4096 {
		db.astSelects = map[*query.Select]bool{}
		if db.planCache != nil {
			db.planCache = map[planCacheKey]*cachedPlanEntry{}
		}
	}
	if st.Select != nil {
		db.astSelects[st.Select] = true
	}
	if st.Explain != nil && st.Explain.Select != nil {
		db.astSelects[st.Explain.Select] = true
	}
}

func (db *DB) isPlanCacheableSelect(sel *query.Select) bool {
	if db == nil || sel == nil || db.planCacheMu == nil || db.astSelects == nil {
		return false
	}
	db.planCacheMu.Lock()
	ok := db.astSelects[sel]
	db.planCacheMu.Unlock()
	return ok
}

func (db *DB) planSelectHasParameterizedStats(sel *query.Select) bool {
	if db == nil || sel == nil || sel.Where == nil || !exprContainsPlaceholder(sel.Where) {
		return false
	}
	name := strings.ToLower(cleanTableToken(strings.TrimSpace(sel.Table)))
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		name = name[i+1:]
	}
	if name == "" {
		return false
	}
	if st := db.stats[name]; st != nil && st.RowCount > 0 {
		return true
	}
	return false
}

func clonePlanForDB(p *Plan, db *DB) *Plan {
	if p == nil {
		return nil
	}
	cp := *p
	if db != nil && p.Schema != nil {
		if t := db.tableOrNil(p.Schema.Name); t != nil {
			cp.Table = t
			cp.Schema = t.Schema
		}
	}
	return &cp
}

// planSelectParams wraps planSelectParamsRaw with a compiled select-plan cache
// keyed by the parsed AST, schema/stats generations, and relevant session
// settings. Parameter-dependent selectivity is re-evaluated instead of reusing
// a stale estimate when ANALYZE statistics exist.
func (db *DB) planSelectParams(sel *query.Select, params []any) (*Plan, error) {
	if db == nil || sel == nil || !db.isPlanCacheableSelect(sel) {
		return db.planSelectParamsRaw(sel, params)
	}
	if sel.Where != nil && exprContainsPlaceholder(sel.Where) {
		// Parameterized predicates are planned per execution; never reuse a
		// cached plan whose selectivity/access path may have been baked for a
		// different bind value, with or without ANALYZE statistics.
		if db.core != nil {
			db.core.planCacheMisses.Add(1)
		}
		return db.planSelectParamsRaw(sel, params)
	}
	if db.planSelectHasParameterizedStats(sel) {
		if db.core != nil {
			db.core.planCacheMisses.Add(1)
		}
		return db.planSelectParamsRaw(sel, params)
	}
	var schemaGen, statsGen uint64
	if db.core != nil {
		schemaGen = db.core.schemaGen
		statsGen = db.core.statsGen.Load()
	}
	key := planCacheKey{
		sel:       sel,
		schemaGen: schemaGen,
		statsGen:  statsGen,
		collation: db.collationConn,
		sqlMode:   db.sqlMode,
	}
	db.planCacheMu.Lock()
	var entry *cachedPlanEntry
	if db.planCache != nil {
		entry = db.planCache[key]
	}
	db.planCacheMu.Unlock()
	if entry != nil && entry.plan != nil {
		if db.core != nil {
			db.core.planCacheHits.Add(1)
		}
		return clonePlanForDB(entry.plan, db), nil
	}
	if db.core != nil {
		db.core.planCacheMisses.Add(1)
	}
	p, err := db.planSelectParamsRaw(sel, params)
	if err != nil || p == nil {
		return p, err
	}
	db.planCacheMu.Lock()
	if db.planCache == nil {
		db.planCache = map[planCacheKey]*cachedPlanEntry{}
	}
	if len(db.planCache) >= planCacheLimit {
		db.planCache = map[planCacheKey]*cachedPlanEntry{}
	}
	db.planCache[key] = &cachedPlanEntry{plan: clonePlanForDB(p, nil)}
	db.planCacheMu.Unlock()
	return p, nil
}
