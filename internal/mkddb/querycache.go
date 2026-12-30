package mkddb

import (
	"bytes"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

const (
	defaultQueryCacheLimit = 256
	maxCachedRows          = 2048
	maxCachedCells         = 32768
)

type queryCacheEntry struct {
	schemaGen uint64
	deps      map[string]uint64
	cols      []string
	rows      [][]any
	meta      []ColumnMeta
	bytes     int64
}

// SetQueryResultCacheBytes configures the approximate byte budget for cached
// query results (0 = unlimited).
func (db *DB) SetQueryResultCacheBytes(limit int64) {
	db.queryCacheMu.Lock()
	defer db.queryCacheMu.Unlock()
	if limit < 0 {
		limit = 0
	}
	db.queryCacheBytesLimit = limit
	for len(db.queryCacheOrder) > 0 && limit > 0 && db.queryCacheBytes > limit {
		old := db.queryCacheOrder[0]
		if e := db.queryCache[old]; e != nil {
			db.queryCacheBytes -= e.bytes
		}
		delete(db.queryCache, old)
		db.queryCacheOrder = db.queryCacheOrder[1:]
	}
}

// QueryCacheUsage reports cached entry count and approximate byte usage.
func (db *DB) QueryCacheUsage() (entries int, bytes int64) {
	db.queryCacheMu.Lock()
	defer db.queryCacheMu.Unlock()
	return len(db.queryCache), db.queryCacheBytes
}

func estimateResultBytes(rs *ResultSet) int64 {
	var total int64 = int64(len(rs.Columns))*16 + 64
	for _, row := range rs.Rows {
		total += int64(len(row)) * 16
		for _, v := range row {
			switch x := v.(type) {
			case string:
				total += int64(len(x))
			case []byte:
				total += int64(len(x))
			case nil:
				total += 8
			default:
				total += 16
			}
		}
	}
	return total
}

// SetQueryResultCacheLimit configures the bounded query-result cache (0 disables).
func (db *DB) SetQueryResultCacheLimit(n int) {
	db.queryCacheMu.Lock()
	defer db.queryCacheMu.Unlock()
	if n < 0 {
		n = 0
	}
	db.queryCacheLimit = n
	if n == 0 {
		db.queryCache = map[string]*queryCacheEntry{}
		db.queryCacheOrder = nil
		db.queryCacheBytes = 0
	}
}

// QueryCacheStats returns result-cache hit/miss counters.
func (db *DB) QueryCacheStats() (hits, misses int64) {
	return db.queryCacheHits.Load(), db.queryCacheMiss.Load()
}

var queryCacheVolatileTokens = [][]byte{
	[]byte("@"), []byte("now("), []byte("current_timestamp"), []byte("curdate("), []byte("curtime("),
	[]byte("rand("), []byte("random("), []byte("uuid("), []byte("last_insert_id"), []byte("connection_id"),
	[]byte("sleep("), []byte("benchmark("), []byte("found_rows"), []byte("database("), []byte("schema("),
	[]byte("current_user"), []byte("user("), []byte("performance_schema"), []byte("information_schema"),
	[]byte("mysql."), []byte("sys."),
}

func selectIsCacheCandidate(sel *query.Select) bool {
	if sel == nil {
		return false
	}
	if len(sel.OrderBy) > 0 || len(sel.GroupBy) > 0 || sel.Having != nil || sel.CountStar || len(sel.Window) > 0 {
		return true
	}
	// Simple legacy projections/point/range scans are cheap and hot; skip
	// cache classification entirely for them.
	if canUseLegacySelect(sel) {
		return false
	}
	if selHasAggregate(sel) {
		return true
	}
	var wins []*query.FuncCall
	for _, it := range sel.Items {
		if it.Expr != nil {
			collectWindowFuncs(it.Expr, &wins)
			if len(wins) > 0 {
				return true
			}
		}
	}
	if _, ok := sel.From.(*query.TableName); !ok && sel.From != nil {
		return true // joins / derived tables / table functions
	}
	if sel.Table != "" {
		// Legacy simple projections/points/range scans are cheap; no cache needed.
		return false
	}
	return false
}

func (db *DB) queryCacheEligible(st *query.Statement, sql string, params []any) bool {
	if len(params) != 0 || db.queryCacheLimit <= 0 {
		return false
	}
	if st == nil || (st.Kind != "select" && st.Kind != "with_select") {
		return false
	}
	sel := st.Select
	if sel == nil || sel.Into != nil || sel.Lock != "" {
		return false
	}
	if sel.NoFrom || (sel.From == nil && sel.Table == "") {
		return false
	}
	if !selectIsCacheCandidate(sel) {
		return false
	}
	var stack [256]byte
	var low []byte
	if len(sql) <= len(stack) {
		low = stack[:len(sql)]
		for i := 0; i < len(sql); i++ {
			c := sql[i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			low[i] = c
		}
	} else {
		low = []byte(strings.ToLower(sql))
	}
	for _, tok := range queryCacheVolatileTokens {
		if bytes.Contains(low, tok) {
			return false
		}
	}
	return true
}

func copyResultSet(rs *ResultSet) *ResultSet {
	if rs == nil {
		return nil
	}
	out := &ResultSet{Columns: append([]string(nil), rs.Columns...), Rows: make([][]any, len(rs.Rows)), ColMeta: append([]ColumnMeta(nil), rs.ColMeta...)}
	for i, row := range rs.Rows {
		cp := make([]any, len(row))
		copy(cp, row)
		out.Rows[i] = cp
	}
	return out
}

func (db *DB) queryCacheGet(sql string, schemaGen uint64, deps, tableGen map[string]uint64) (*ResultSet, bool) {
	db.queryCacheMu.Lock()
	defer db.queryCacheMu.Unlock()
	e, ok := db.queryCache[sql]
	if !ok {
		return nil, false
	}
	valid := e.schemaGen == schemaGen && len(e.deps) == len(deps)
	if valid {
		for t, g := range e.deps {
			if deps[t] != g || tableGen[t] != g {
				valid = false
				break
			}
		}
	}
	if !valid {
		delete(db.queryCache, sql)
		db.queryCacheBytes -= e.bytes
		if db.queryCacheBytes < 0 {
			db.queryCacheBytes = 0
		}
		for i, k := range db.queryCacheOrder {
			if k == sql {
				db.queryCacheOrder = append(db.queryCacheOrder[:i], db.queryCacheOrder[i+1:]...)
				break
			}
		}
		return nil, false
	}
	db.queryCacheHits.Add(1)
	return copyResultSet(&ResultSet{Columns: e.cols, Rows: e.rows, ColMeta: e.meta}), true
}

func (db *DB) queryCacheMaybeStore(sql string, rs *ResultSet, schemaGen uint64, deps map[string]uint64) {
	if rs == nil || len(rs.Columns) == 0 {
		return
	}
	if db.queryCacheLimit <= 0 {
		return
	}
	rows := len(rs.Rows)
	if rows > maxCachedRows || rows*len(rs.Columns) > maxCachedCells {
		return
	}
	size := estimateResultBytes(rs)
	if db.queryCacheBytesLimit > 0 && size > db.queryCacheBytesLimit {
		return
	}
	db.queryCacheMu.Lock()
	defer db.queryCacheMu.Unlock()
	if db.queryCacheLimit <= 0 {
		return
	}
	db.queryCacheMiss.Add(1)
	if old, exists := db.queryCache[sql]; exists {
		db.queryCacheBytes -= old.bytes
		if db.queryCacheBytes < 0 {
			db.queryCacheBytes = 0
		}
	} else {
		for len(db.queryCacheOrder) > 0 &&
			(len(db.queryCacheOrder) >= db.queryCacheLimit ||
				(db.queryCacheBytesLimit > 0 && db.queryCacheBytes+size > db.queryCacheBytesLimit)) {
			oldKey := db.queryCacheOrder[0]
			if e := db.queryCache[oldKey]; e != nil {
				db.queryCacheBytes -= e.bytes
				if db.queryCacheBytes < 0 {
					db.queryCacheBytes = 0
				}
			}
			delete(db.queryCache, oldKey)
			db.queryCacheOrder = db.queryCacheOrder[1:]
		}
		db.queryCacheOrder = append(db.queryCacheOrder, sql)
	}
	depCopy := make(map[string]uint64, len(deps))
	for k, v := range deps {
		depCopy[k] = v
	}
	stored := copyResultSet(rs)
	db.queryCache[sql] = &queryCacheEntry{schemaGen: schemaGen, deps: depCopy, cols: stored.Columns, rows: stored.Rows, meta: stored.ColMeta, bytes: size}
	db.queryCacheBytes += size
}

// bumpQueryCacheForExecLocked updates per-table generations for DML, bumps the
// schema generation for DDL/catalog changes, and returns no-op for session-only
// statements. Called under db.mu.Lock after a successful Exec.
func (db *DB) bumpQueryCacheForExecLocked(st *query.Statement, sql string) {
	if st == nil {
		return
	}
	db.core.genMu.Lock()
	defer db.core.genMu.Unlock()
	switch st.Kind {
	case "insert", "replace":
		if st.Insert == nil || strings.TrimSpace(st.Insert.Table) == "" {
			db.core.schemaGen++
			return
		}
		tab := strings.ToLower(strings.TrimSpace(st.Insert.Table))
		if i := strings.LastIndexByte(tab, '.'); i >= 0 {
			tab = tab[i+1:]
		}
		db.tableGen[tab]++
	case "update":
		if st.Update == nil {
			db.core.schemaGen++
			return
		}
		tabs, ok := db.dmlTables(st.Update.Table, st.Update.From, st.Update.Assignments, st.Update.Where)
		if !ok {
			db.core.schemaGen++
			return
		}
		for _, t := range tabs {
			db.tableGen[t]++
		}
	case "delete":
		if st.Delete == nil {
			db.core.schemaGen++
			return
		}
		tabs, ok := db.dmlTables(st.Delete.Table, st.Delete.FromTables, nil, st.Delete.Where)
		if !ok {
			db.core.schemaGen++
			return
		}
		for _, t := range tabs {
			db.tableGen[t]++
		}
	case "truncate":
		if m := reTruncate.FindStringSubmatch(sql); m != nil {
			db.tableGen[cleanTableToken(m[1])]++
		} else {
			db.core.schemaGen++
		}
	case "truncaterow":
		if tbl := cleanTableToken(st.TruncateRowTable); tbl != "" {
			db.tableGen[tbl]++
		} else if m := reTruncateRow.FindStringSubmatch(sql); m != nil {
			db.tableGen[cleanTableToken(m[1])]++
		} else {
			db.core.schemaGen++
		}
	case "transaction", "savepoint", "release":
		up := strings.ToUpper(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(sql), ";")))
		if strings.HasPrefix(up, "ROLLBACK") {
			// Rollback restores prior row images; invalidate all cached query
			// results that might have been computed inside the transaction.
			db.core.schemaGen++
		}
	case "create_table", "drop_table", "alter_table", "create_index", "drop_index", "create_view", "drop_view", "alter_view", "rename_table",
		"create_procedure", "create_function", "drop_routine", "create_other", "drop_other", "alter_other", "rename_other", "create_database", "drop_database", "alter_database":
		db.core.schemaGen++
	}
}

func (db *DB) dmlTables(target string, from query.TableExpr, assignments []query.Assignment, where query.Expr) ([]string, bool) {
	set := map[string]bool{}
	if t := strings.ToLower(strings.TrimSpace(target)); t != "" {
		if i := strings.LastIndexByte(t, '.'); i >= 0 {
			t = t[i+1:]
		}
		set[t] = true
	}
	var addExpr func(query.Expr) bool
	var addFrom func(te query.TableExpr) bool
	addFrom = func(te query.TableExpr) bool {
		switch x := te.(type) {
		case nil:
			return true
		case *query.TableName:
			n := strings.ToLower(strings.TrimSpace(x.Name))
			if i := strings.LastIndexByte(n, '.'); i >= 0 {
				n = n[i+1:]
			}
			set[n] = true
			return true
		case *query.JoinedTable:
			return addFrom(x.Left) && addFrom(x.Right) && addExpr(x.On)
		case *query.DerivedTable:
			return x.Query == nil || db.collectTablesInSelect(x.Query, map[string]bool{}, set)
		case *query.TableFunction:
			for _, a := range x.Args {
				if !addExpr(a) {
					return false
				}
			}
			return true
		default:
			return false
		}
	}
	addExpr = func(e query.Expr) bool {
		if e == nil {
			return true
		}
		switch x := e.(type) {
		case *query.SubqueryExpr:
			return x.Query == nil || db.collectTablesInSelect(x.Query, map[string]bool{}, set)
		case *query.ExistsExpr:
			return x.Query == nil || db.collectTablesInSelect(x.Query, map[string]bool{}, set)
		case *query.InExpr:
			if x.Query != nil && !db.collectTablesInSelect(x.Query, map[string]bool{}, set) {
				return false
			}
			if !addExpr(x.X) {
				return false
			}
			for _, it := range x.List {
				if !addExpr(it) {
					return false
				}
			}
		case *query.BinaryExpr:
			return addExpr(x.Left) && addExpr(x.Right)
		case *query.UnaryExpr:
			return addExpr(x.X)
		case *query.FuncCall:
			for _, a := range x.Args {
				if !addExpr(a) {
					return false
				}
			}
		case *query.CaseExpr:
			if !addExpr(x.Operand) || !addExpr(x.Else) {
				return false
			}
			for _, w := range x.Whens {
				if !addExpr(w.Cond) || !addExpr(w.Value) {
					return false
				}
			}
		case *query.CastExpr:
			return addExpr(x.X)
		}
		return true
	}
	if !addFrom(from) || !addExpr(where) {
		return nil, false
	}
	for _, a := range assignments {
		if !addExpr(a.Expr) {
			return nil, false
		}
	}
	tabs := make([]string, 0, len(set))
	for t := range set {
		tabs = append(tabs, t)
	}
	return tabs, true
}

func (db *DB) collectTablesInExpr(e query.Expr, ctes map[string]bool, out map[string]bool) bool {
	if e == nil {
		return true
	}
	switch x := e.(type) {
	case *query.SubqueryExpr:
		return x.Query == nil || db.collectTablesInSelect(x.Query, ctes, out)
	case *query.ExistsExpr:
		return x.Query == nil || db.collectTablesInSelect(x.Query, ctes, out)
	case *query.InExpr:
		if x.Query != nil && !db.collectTablesInSelect(x.Query, ctes, out) {
			return false
		}
		if !db.collectTablesInExpr(x.X, ctes, out) {
			return false
		}
		for _, it := range x.List {
			if !db.collectTablesInExpr(it, ctes, out) {
				return false
			}
		}
		return true
	case *query.BinaryExpr:
		return db.collectTablesInExpr(x.Left, ctes, out) && db.collectTablesInExpr(x.Right, ctes, out)
	case *query.UnaryExpr:
		return db.collectTablesInExpr(x.X, ctes, out)
	case *query.BetweenExpr:
		return db.collectTablesInExpr(x.X, ctes, out) && db.collectTablesInExpr(x.Low, ctes, out) && db.collectTablesInExpr(x.High, ctes, out)
	case *query.IsNullExpr:
		return db.collectTablesInExpr(x.X, ctes, out)
	case *query.LikeExpr:
		return db.collectTablesInExpr(x.X, ctes, out) && db.collectTablesInExpr(x.Pattern, ctes, out)
	case *query.FuncCall:
		for _, a := range x.Args {
			if !db.collectTablesInExpr(a, ctes, out) {
				return false
			}
		}
		return true
	case *query.CaseExpr:
		if !db.collectTablesInExpr(x.Operand, ctes, out) || !db.collectTablesInExpr(x.Else, ctes, out) {
			return false
		}
		for _, w := range x.Whens {
			if !db.collectTablesInExpr(w.Cond, ctes, out) || !db.collectTablesInExpr(w.Value, ctes, out) {
				return false
			}
		}
		return true
	case *query.CastExpr:
		return db.collectTablesInExpr(x.X, ctes, out)
	case *query.CollateExpr:
		return db.collectTablesInExpr(x.X, ctes, out)
	}
	return true
}

func (db *DB) collectFromTables(te query.TableExpr, ctes map[string]bool, out map[string]bool) bool {
	switch x := te.(type) {
	case nil:
		return true
	case *query.TableName:
		n := strings.ToLower(strings.TrimSpace(x.Name))
		if i := strings.LastIndexByte(n, '.'); i >= 0 {
			n = n[i+1:]
		}
		if ctes[n] {
			return true
		}
		if _, isView := db.views[n]; isView {
			// Views are not cached unless dependency extraction is extended.
			return false
		}
		if n == "dual" {
			return true
		}
		out[n] = true
		return true
	case *query.JoinedTable:
		return db.collectFromTables(x.Left, ctes, out) && db.collectFromTables(x.Right, ctes, out) && db.collectTablesInExpr(x.On, ctes, out)
	case *query.DerivedTable:
		return x.Query == nil || db.collectTablesInSelect(x.Query, ctes, out)
	case *query.TableFunction:
		for _, a := range x.Args {
			if !db.collectTablesInExpr(a, ctes, out) {
				return false
			}
		}
		return true
	}
	return true
}

func (db *DB) collectTablesInSelect(sel *query.Select, cteNames map[string]bool, out map[string]bool) bool {
	if sel == nil {
		return true
	}
	ctes := make(map[string]bool, len(cteNames))
	for k, v := range cteNames {
		ctes[k] = v
	}
	if sel.With != nil {
		for _, cte := range sel.With.CTEs {
			ctes[strings.ToLower(cte.Name)] = true
		}
		for _, cte := range sel.With.CTEs {
			if cte.Query != nil && !db.collectTablesInSelect(cte.Query, ctes, out) {
				return false
			}
		}
	}
	if !db.collectFromTables(sel.From, ctes, out) {
		return false
	}
	if sel.Table != "" && sel.From == nil {
		n := strings.ToLower(strings.TrimSpace(sel.Table))
		if _, isView := db.views[n]; isView {
			return false
		}
		if n != "dual" {
			out[n] = true
		}
	}
	for _, it := range sel.Items {
		if !db.collectTablesInExpr(it.Expr, ctes, out) {
			return false
		}
	}
	if !db.collectTablesInExpr(sel.Where, ctes, out) || !db.collectTablesInExpr(sel.Having, ctes, out) {
		return false
	}
	for _, o := range sel.OrderBy {
		if !db.collectTablesInExpr(o.Expr, ctes, out) {
			return false
		}
	}
	for _, g := range sel.GroupBy {
		if !db.collectTablesInExpr(g.Expr, ctes, out) {
			return false
		}
	}
	for _, u := range sel.Unions {
		if !db.collectTablesInSelect(u.Select, ctes, out) {
			return false
		}
	}
	return true
}

func (db *DB) queryCacheDepsLocked(sel *query.Select) (map[string]uint64, bool) {
	set := map[string]bool{}
	if !db.collectTablesInSelect(sel, map[string]bool{}, set) {
		return nil, false
	}
	if len(set) == 0 {
		return nil, false
	}
	deps := make(map[string]uint64, len(set))
	for t := range set {
		deps[t] = db.tableGen[t]
	}
	return deps, true
}

// ClearQueryCache drops all cached results immediately.
func (db *DB) ClearQueryCache() {
	db.queryCacheMu.Lock()
	defer db.queryCacheMu.Unlock()
	db.queryCache = map[string]*queryCacheEntry{}
	db.queryCacheOrder = nil
}
