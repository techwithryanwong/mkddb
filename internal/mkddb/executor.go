package mkddb

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"world.local/playground/internal/mkddb/query"
)

var errStopScan = errors.New("stop scan")

// Stmt is a prepared SQL statement.
type Stmt struct {
	db   *DB
	stmt *query.Statement
	sql  string
}

// SetLocalInfileAllowed controls server-side LOAD DATA LOCAL INFILE.
func (db *DB) SetLocalInfileAllowed(v bool) {
	if db == nil || db.core == nil {
		return
	}
	db.core.varsMu.Lock()
	db.core.localInfileAllowed = v
	db.core.varsMu.Unlock()
}

// LocalInfileAllowed reports the effective local_infile server setting.
func (db *DB) LocalInfileAllowed() bool {
	if db == nil || db.core == nil {
		return false
	}
	db.core.varsMu.Lock()
	defer db.core.varsMu.Unlock()
	return db.core.localInfileAllowed
}

// ExecLoadDataWithBytes executes LOAD DATA LOCAL INFILE using client-supplied
// bytes (used by the MySQL wire LOCAL INFILE request flow).
func (db *DB) ExecLoadDataWithBytes(sql string, params []any, data []byte) (Result, error) {
	db.sessionMu.Lock()
	defer db.sessionMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	db.clearWarnings()
	defer db.releaseAutocommitRowLocks()
	res, _, err := db.execLoadDataSQLSelf(sql, params, data)
	return res, err
}

// Exec executes a non-query SQL statement.
func (db *DB) Exec(sql string, args ...any) (Result, error) {
	return db.ExecParams(sql, args...)
}

// ExecParams executes a statement with bind parameters.
func (db *DB) ExecParams(sql string, params ...any) (Result, error) {
	start := time.Now()
	st, err := db.ParseCached(sql)
	if err != nil {
		db.recordPerfStatement(nil, sql, 0, 0, err, time.Since(start), start)
		return Result{}, err
	}
	res, err := db.execStmt(st, sql, params)
	db.recordPerfStatement(st, sql, 0, res.RowsAffected, err, time.Since(start), start)
	return res, err
}

// Query executes a SELECT or EXPLAIN.
func (db *DB) Query(sql string, args ...any) (*ResultSet, error) {
	return db.QueryParams(sql, args...)
}

// QueryParams executes a query with bind parameters.
func (db *DB) QueryParams(sql string, params ...any) (*ResultSet, error) {
	start := time.Now()
	st, err := db.ParseCached(sql)
	if err != nil {
		db.recordPerfStatement(nil, sql, 0, 0, err, time.Since(start), start)
		return nil, err
	}
	rs, err := db.queryStmt(st, sql, params)
	rows := int64(0)
	if rs != nil {
		rows = int64(len(rs.Rows))
	}
	db.recordPerfStatement(st, sql, rows, 0, err, time.Since(start), start)
	return rs, err
}

// Prepare parses and caches a statement for repeated execution.
func (db *DB) Prepare(sql string) (*Stmt, error) {
	st, err := query.Parse(sql)
	if err != nil {
		return nil, err
	}
	return &Stmt{db: db, stmt: st, sql: sql}, nil
}

// Exec runs a prepared statement with params.
func (s *Stmt) Exec(params ...any) (Result, error) { return s.db.execStmt(s.stmt, s.sql, params) }

// Query runs a prepared query with params.
func (s *Stmt) Query(params ...any) (*ResultSet, error) { return s.db.queryStmt(s.stmt, s.sql, params) }

// Close releases the prepared statement.
func (s *Stmt) Close() error { return nil }

func checkParams(st *query.Statement, params []any) error {
	if st.PlaceholderCount != len(params) {
		return fmt.Errorf("expected %d bind parameters, got %d", st.PlaceholderCount, len(params))
	}
	return nil
}

// Lock hierarchy (when multiple locks are held): catMu -> db.mu (DDL/close) ->
// applyMu (sorted table name) -> row locks (lock manager) -> t.mu -> walMu ->
// syncMu. applyMu is held across row apply and index maintenance so commitSeq
// order matches apply/publish order. waitForRowLock releases all applyMu/catMu
// and autocommit statement row locks before waiting.
func (db *DB) execStmt(st *query.Statement, sql string, params []any) (Result, error) {
	return db.execStmtAt(st, sql, params, time.Now(), nil)
}

func (db *DB) execStmtAt(st *query.Statement, sql string, params []any, start time.Time, durOut *time.Duration) (Result, error) {
	defer func() {
		dur := time.Since(start)
		if durOut != nil {
			*durOut = dur
		}
		db.logSlowQuery(sql, dur)
		if db.core != nil && db.snapshotID == 0 && st != nil && st.Kind != "select" {
			db.recordPerfStage("stage/sql/executing", dur, start)
		}
	}()
	if err := checkParams(st, params); err != nil {
		return Result{}, err
	}
	if db.readOnly {
		return Result{}, errors.New("snapshot view is read-only")
	}
	var groupPermit *groupWritePermit
	if st != nil {
		var perr error
		groupPermit, perr = db.dbGroupAcquireWritePermit(st.Kind)
		if perr != nil {
			return Result{}, perr
		}
		if groupPermit != nil {
			defer groupPermit.Release()
		}
	}
	// Online index builds run their scan/build phase outside DB.mu so concurrent
	// writers can continue, then merge captured row changes under the lock.
	if res, handled, err := db.tryOnlineIndexBuild(st, sql, params); handled {
		if err == nil {
			db.sessionMu.Lock()
			db.lastAffected = res.RowsAffected
			db.lastSQL = sql
			db.lastCommand = "Query"
			db.sessionMu.Unlock()
			db.recordBinlogTop(st.Kind, sql)
			db.autoRefreshStats(st)
			db.maybeTriggerWALCheckpoint(st)
		}
		return res, err
	}
	// Serialize statements issued through the same DB view/session object (wire
	// sessions are naturally sequential; this also protects concurrent callers
	// sharing an embedded root handle from racing on per-view statement state).
	db.sessionMu.Lock()
	defer db.sessionMu.Unlock()
	exclusiveDDL := db.stmtIsExclusiveDDL(st, sql)
	for {
		var applyTables []*Table
		if exclusiveDDL {
			// DDL publishes a new catalog epoch and serializes with Close.
			db.catMu.Lock()
			db.mu.Lock()
			db.catWriteHeld = true
		} else {
			db.catMu.RLock()
			applyTables = db.stmtApplyTables(st)
			if len(applyTables) > 0 && db.applyHeld == nil {
				db.applyHeld = map[*Table]bool{}
			}
			for _, t := range applyTables {
				t.walWriters.Add(1)
			}
			for _, t := range applyTables {
				t.applyMu.Lock()
				db.applyHeld[t] = true
			}
		}
		if db.core != nil {
			db.core.noteLockWait(0)
		}
		db.deferGroupSync = true
		db.stmtSync = db.stmtSync[:0]
		res, err := db.execStmtLocked(st, sql, params)
		if err == nil && len(db.pendingTriggers) > 0 {
			err = db.firePendingTriggersLocked()
		}
		if err == nil {
			db.notePerfDML(st, sql, res.RowsAffected, 0)
		}
		pending := append([]walSyncReq(nil), db.stmtSync...)
		db.stmtSync = db.stmtSync[:0]
		db.deferGroupSync = false
		if err == nil {
			db.bumpQueryCacheForExecLocked(st, sql)
		}
		var conflict *rowLockConflict
		isConflict := errors.As(err, &conflict)
		// Autocommit statements release their per-slot row locks at statement
		// end; explicit transactions keep them until COMMIT or ROLLBACK.
		// applyMu is still held here, preserving lock order and keeping
		// apply/publish atomic.
		db.releaseAutocommitRowLocks()
		if !isConflict && len(pending) > 0 && db.root != nil {
			db.root.walSyncWG.Add(1)
		}
		if err == nil {
			for _, req := range pending {
				req.table.publishWALSyncEnd(req.bytes)
			}
		}
		for i := len(applyTables) - 1; i >= 0; i-- {
			t := applyTables[i]
			delete(db.applyHeld, t)
			t.applyMu.Unlock()
		}
		if exclusiveDDL {
			db.catWriteHeld = false
			db.mu.Unlock()
			db.catMu.Unlock()
		} else {
			db.catMu.RUnlock()
		}
		if !isConflict && len(pending) > 0 {
			if err == nil {
				err = db.syncWALRequests(pending)
			}
			if db.root != nil {
				db.root.walSyncWG.Done()
			}
		}
		for _, t := range applyTables {
			t.walWriters.Add(-1)
		}
		if isConflict {
			if werr := db.waitForRowLock(conflict); werr != nil {
				return Result{}, werr
			}
			continue
		}
		if err == nil {
			db.lastAffected = res.RowsAffected
			if res.LastInsertID > 0 {
				db.lastInsertID = res.LastInsertID
			}
			db.lastSQL = sql
			db.lastCommand = "Query"
			db.recordBinlogTop(st.Kind, sql)
			db.autoRefreshStats(st)
			db.maybeTriggerWALCheckpoint(st)
		}
		return res, err
	}
}

// stmtIsExclusiveDDL reports whether a statement reaches catalog-mutating DDL
// and therefore must run under db.catMu.Lock + db.mu.Lock (the catalog epoch
// write latch) instead of the shared statement path.
func (db *DB) stmtIsExclusiveDDL(st *query.Statement, sql string) bool {
	if st == nil {
		return true
	}
	switch st.Kind {
	case "create_table", "drop_table", "alter_table", "create_index", "drop_index", "create_view", "drop_view", "alter_view",
		"create_database", "drop_database", "alter_database", "truncate", "truncaterow", "rename_table", "create_procedure",
		"create_function", "drop_routine", "create_other", "drop_other", "alter_other", "rename_other",
		"alter_vschema", "alter_vitess_migration", "table_admin", "xa":
		return true
	}
	up := strings.ToUpper(strings.TrimSpace(sql))
	if st.Kind == "transaction" && db.txActive {
		// COMMIT/rollback can rebuild indexes (rollback replay) or abort a stale
		// writer (first-committer-wins); those paths need the catalog write latch.
		if db.firstCommitterWinsEnabled() || strings.HasPrefix(up, "ROLLBACK") {
			return true
		}
	}
	for _, prefix := range []string{
		"CREATE TRIGGER", "DROP TRIGGER", "CREATE EVENT", "DROP EVENT", "ALTER EVENT",
		"CREATE USER", "DROP USER", "ALTER USER", "CREATE ROLE", "DROP ROLE", "GRANT ", "REVOKE ",
		"CREATE TABLESPACE", "DROP TABLESPACE", "ALTER TABLESPACE",
		"CREATE RESOURCE GROUP", "ALTER RESOURCE GROUP", "DROP RESOURCE GROUP",
		"INSTALL PLUGIN", "UNINSTALL PLUGIN", "RESET PERSIST", "ANALYZE TABLE",
	} {
		if strings.HasPrefix(up, prefix) {
			return true
		}
	}
	return false
}

// stmtApplyTables returns the tables whose applyMu must be acquired (in sorted
// table-name order) for a DML statement's apply critical section.
func (db *DB) stmtApplyTables(st *query.Statement) []*Table {
	if st == nil {
		return nil
	}
	var names []string
	switch st.Kind {
	case "insert", "replace":
		if st.Insert != nil {
			names = append(names, cleanTableToken(st.Insert.Table))
		}
	case "update":
		if st.Update != nil {
			if tabs, ok := db.dmlTables(st.Update.Table, st.Update.From, st.Update.Assignments, st.Update.Where); ok {
				names = append(names, tabs...)
			} else {
				names = append(names, cleanTableToken(st.Update.Table))
			}
		}
	case "delete":
		if st.Delete != nil {
			if tabs, ok := db.dmlTables(st.Delete.Table, st.Delete.FromTables, nil, st.Delete.Where); ok {
				names = append(names, tabs...)
			} else {
				names = append(names, cleanTableToken(st.Delete.Table))
			}
		}
	default:
		return nil
	}
	seen := map[*Table]bool{}
	tables := make([]*Table, 0, len(names))
	for _, name := range names {
		if name == "" {
			continue
		}
		t := db.tableOrNil(name)
		if t == nil || seen[t] {
			continue
		}
		seen[t] = true
		tables = append(tables, t)
	}
	sort.Slice(tables, func(i, j int) bool {
		return tables[i].Schema.Name < tables[j].Schema.Name
	})
	return tables
}

// syncWALRequests waits for group-commit WAL fsync barriers for every touched
// table. This runs outside DB.mu so concurrent commits coalesce behind one fsync.
func (db *DB) syncWALRequests(reqs []walSyncReq) error {
	start := time.Now()
	byTable := map[*Table]int64{}
	order := make([]*Table, 0, len(reqs))
	for _, r := range reqs {
		if r.table == nil {
			continue
		}
		if _, seen := byTable[r.table]; !seen {
			order = append(order, r.table)
		}
		if r.bytes > byTable[r.table] {
			byTable[r.table] = r.bytes
		}
	}
	if db.core != nil && db.core.walGroup != nil && len(order) > 0 {
		targets := make([]int64, len(order))
		mirrored := true
		for i, t := range order {
			target, ok := t.mirrorTargetFor(byTable[t])
			if !ok {
				mirrored = false
				break
			}
			targets[i] = target
		}
		if mirrored {
			grace := false
			for _, req := range reqs {
				if req.grace {
					grace = true
					break
				}
			}
			err := db.core.walGroup.waitTargetsMode(order, targets, grace)
			if db.core != nil {
				db.core.noteCommit(time.Since(start), len(order))
			}
			return err
		}
	}
	var firstErr error
	for _, t := range order {
		if err := t.WaitSyncedBytes(byTable[t]); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if db.core != nil {
		db.core.noteCommit(time.Since(start), len(order))
	}
	return firstErr
}

func (db *DB) execStmtLocked(st *query.Statement, sql string, params []any) (Result, error) {
	db.clearWarnings()
	if err := db.authorizeFrameStatement(st, sql); err != nil {
		return Result{}, err
	}
	if err := db.checkGroupWriteAllowed(st); err != nil {
		return Result{}, err
	}
	if res, handled, err := db.execPerfSetupSQL(st, sql); handled {
		return res, err
	}
	if db.core != nil {
		db.core.statQuestions.Add(1)
	}
	if db.txActive && isImplicitCommitKind(st.Kind) {
		if err := db.CommitTransaction(); err != nil {
			return Result{}, err
		}
	}
	switch st.Kind {
	case "insert", "replace", "update", "delete":
		db.stmtRowChanges = nil
		prevWriteEval := db.writeEval
		db.writeEval = true
		defer func() { db.writeEval = prevWriteEval }()
		if db.txActive {
			switch st.Kind {
			case "insert", "replace":
				tbl := ""
				if st.Insert != nil {
					tbl = cleanTableToken(st.Insert.Table)
				}
				if tbl != "" {
					gr := db.insertGapRange(tbl, st.Insert, params)
					if gerr := db.acquireGapLockRangeOnIndex(tbl, "PRIMARY", gr.lo, gr.hi, gapModeI); gerr != nil {
						return Result{}, gerr
					}
				}
			case "update":
				if st.Update != nil && !isPointPredicate(st.Update.Where) {
					if tabs, ok := db.dmlTables(st.Update.Table, st.Update.From, st.Update.Assignments, st.Update.Where); ok {
						for _, tb := range tabs {
							gr, valid := db.predicateGapRange(tb, st.Update.Where, params)
							if !valid {
								continue
							}
							if gerr := db.acquireGapLockRangeOnIndex(tb, "PRIMARY", gr.lo, gr.hi, gapModeX); gerr != nil {
								return Result{}, gerr
							}
						}
					}
				}
			case "delete":
				if st.Delete != nil && !isPointPredicate(st.Delete.Where) {
					if tabs, ok := db.dmlTables(st.Delete.Table, st.Delete.FromTables, nil, st.Delete.Where); ok {
						for _, tb := range tabs {
							gr, valid := db.predicateGapRange(tb, st.Delete.Where, params)
							if !valid {
								continue
							}
							if gerr := db.acquireGapLockRangeOnIndex(tb, "PRIMARY", gr.lo, gr.hi, gapModeX); gerr != nil {
								return Result{}, gerr
							}
						}
					}
				}
			}
		}
	}
	switch st.Kind {
	case "create_table":
		return db.execCreate(st.Create)
	case "replace":
		res, err := db.execInsert(st.Insert, params)
		if err != nil {
			return Result{}, err
		}
		return res, nil
	case "drop_table":
		return db.execDrop(st.Drop)
	case "insert":
		if db.core != nil {
			db.core.statInserts.Add(1)
		}
		return db.execInsert(st.Insert, params)
	case "update":
		if db.core != nil {
			db.core.statUpdates.Add(1)
		}
		return db.execUpdate(st.Update, params)
	case "delete":
		if db.core != nil {
			db.core.statDeletes.Add(1)
		}
		return db.execDelete(st.Delete, params)
	case "select", "with_select", "values", "explain", "show", "describe", "desc", "vexplain":
		return Result{}, fmt.Errorf("%s is a query; use Query()", strings.ToUpper(st.Kind))
	case "set":
		if handled, err := db.execSetTransactionSQL(sql); handled {
			return Result{Message: "set accepted"}, err
		}
	}
	if res, handled, err := db.execAdminSQL(st, sql, params); handled {
		return res, err
	}
	return Result{}, fmt.Errorf("unsupported statement %q", st.Kind)
}

func isImplicitCommitKind(kind string) bool {
	switch kind {
	case "create_table", "drop_table", "alter_table", "create_index", "drop_index", "create_view", "drop_view", "alter_view",
		"create_database", "drop_database", "alter_database", "truncate", "truncaterow", "rename_table", "create_procedure",
		"create_function", "drop_routine", "create_other", "drop_other", "alter_other", "rename_other":
		return true
	}
	return false
}

func (db *DB) queryStmt(st *query.Statement, sql string, params []any) (*ResultSet, error) {
	return db.queryStmtCtx(context.Background(), st, sql, params)
}

func (db *DB) queryStmtCtx(qctx context.Context, st *query.Statement, sql string, params []any) (*ResultSet, error) {
	start := time.Now()
	defer func() {
		if db.core != nil && db.snapshotID == 0 {
			db.recordPerfStage("stage/sql/executing", time.Since(start), start)
		}
	}()
	if err := checkParams(st, params); err != nil {
		return nil, err
	}
	traceActive := st != nil && (st.Kind == "select" || st.Kind == "with_select" || st.Kind == "values") &&
		db.optimizerTraceActive() && !isOptimizerTraceQuery(strings.ToLower(sql))
	eligible := !db.txActive && db.queryCacheEligible(st, sql, params) && !traceActive
	for {
		// catMu.RLock is the catalog epoch read latch: DDL takes catMu.Lock to
		// publish a new catalog epoch, while DML and queries share RLock.
		if !db.catReadHeld {
			db.catMu.RLock()
		}
		db.core.genMu.RLock()
		schemaGen := db.core.schemaGen
		var deps map[string]uint64
		if eligible {
			var ok bool
			deps, ok = db.queryCacheDepsLocked(st.Select)
			if !ok {
				eligible = false
			} else if rs, hit := db.queryCacheGet(sql, schemaGen, deps, db.tableGen); hit {
				db.core.genMu.RUnlock()
				if !db.catReadHeld {
					db.catMu.RUnlock()
				}
				return rs, nil
			}
		}
		db.core.genMu.RUnlock()
		rs, err := db.queryStmtLockedCtx(qctx, st, sql, params)
		db.releaseAutocommitRowLocks()
		var conflict *rowLockConflict
		isConflict := errors.As(err, &conflict)
		db.core.genMu.RLock()
		canStore := eligible && err == nil && db.core.schemaGen == schemaGen
		if canStore {
			for t, g := range deps {
				if db.tableGen[t] != g {
					canStore = false
					break
				}
			}
		}
		db.core.genMu.RUnlock()
		if !db.catReadHeld {
			db.catMu.RUnlock()
		}
		if isConflict {
			if werr := db.waitForRowLock(conflict); werr != nil {
				return nil, werr
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		if canStore {
			db.queryCacheMaybeStore(sql, rs, schemaGen, deps)
		}
		return rs, nil
	}
}

func (db *DB) queryStmtLockedCtx(qctx context.Context, st *query.Statement, sql string, params []any) (*ResultSet, error) {
	if err := db.serializableQueryGapLock(st, params); err != nil {
		return nil, err
	}
	lowSQL := strings.ToLower(sql)
	showWarn := isShowWarningsSQL(sql)
	readWarn := strings.Contains(lowSQL, "warning_count") || strings.Contains(lowSQL, "error_count")
	if !showWarn && !readWarn {
		db.clearWarnings()
	}
	if !showWarn && readWarn {
		defer db.clearWarnings()
	}
	switch st.Kind {
	case "select", "with_select", "values":
		if db.core != nil {
			db.core.statQuestions.Add(1)
			db.core.statSelects.Add(1)
		}
		traceIt := db.optimizerTraceActive() && !isOptimizerTraceQuery(lowSQL)
		if traceIt {
			db.beginOptimizerTrace(sql)
		}
		rs, err := db.execQuerySelectCtx(qctx, st.Select, params)
		if traceIt {
			db.finishOptimizerTrace(st, sql, params, rs, err)
		}
		if err == nil {
			db.lastAffected = -1
		}
		return rs, err
	case "execute", "prepare", "deallocate", "drop_prepare":
		res, _, err := db.execAdminSQL(st, sql, params)
		if err != nil {
			return nil, err
		}
		if rs := db.TakePreparedQueryResult(); rs != nil {
			return rs, nil
		}
		return &ResultSet{Columns: []string{"Result"}, Rows: [][]any{{res.Message}}}, nil
	case "show":
		if db.core != nil {
			db.core.statQuestions.Add(1)
		}
		return db.adminShowResult(sql)
	case "xa":
		if strings.Contains(strings.ToUpper(sql), "RECOVER") {
			return db.xaRecoverResult(), nil
		}
		return &ResultSet{Columns: []string{"Result"}, Rows: [][]any{}}, nil
	case "describe", "desc":
		return db.adminDescribeResult(sql)
	case "vexplain":
		return db.adminVExplainResult(sql)
	case "explain":
		if st.Explain == nil || st.Explain.Select == nil {
			return &ResultSet{Columns: []string{"plan"}, Rows: nil}, nil
		}
		explainStart := time.Now()
		defer func() { db.noteExplainTotal(time.Since(explainStart)) }()
		if db.core != nil {
			db.core.readDepth.Add(1)
			defer db.core.readDepth.Add(-1)
		}
		if res, handled, err := db.explainSelectResult(st.Explain, params); handled || err != nil {
			db.noteExplainExec(time.Since(explainStart))
			return res, err
		}
		format := strings.ToLower(st.Explain.Format)
		if format == "" {
			format = "traditional"
		}
		res := db.renderStaticSelectExplain(st.Explain.Select, format, params)
		db.noteExplainExec(time.Since(explainStart))
		return res, nil
	case "explain_other":
		return &ResultSet{Columns: []string{"plan"}, Rows: [][]any{{"EXPLAIN non-SELECT form accepted"}}}, nil
	case "create_table", "drop_table", "insert", "update", "delete":
		return nil, fmt.Errorf("%s is not a query; use Exec()", strings.ToUpper(st.Kind))
	}
	return nil, fmt.Errorf("unsupported statement %q", st.Kind)
}

func (db *DB) execCreate(c *query.CreateTable) (Result, error) {
	name := strings.ToLower(c.Name)
	if c.Temporary {
		if db.tempTables != nil {
			if _, exists := db.tempTables[name]; exists {
				if c.IfNotExists {
					db.addWarning("Note", 1050, fmt.Sprintf("Table '%s' already exists", name))
					return Result{Message: "table already exists"}, nil
				}
				if c.OrReplace {
					if _, err := db.dropTempTableLocked(name); err != nil {
						return Result{}, err
					}
				} else {
					return Result{}, fmt.Errorf("table %q already exists", name)
				}
			}
		}
		if c.LikeTable != "" {
			src, err := db.tableSchemaLocked(cleanTableToken(c.LikeTable))
			if err != nil {
				return Result{}, err
			}
			cp := cloneSchema(src)
			cp.Name = name
			cp.SchemaHash = ""
			if h, err := cp.computeHash(); err != nil {
				return Result{}, err
			} else {
				cp.SchemaHash = h
			}
			if err := db.createTempTableLocked(cp); err != nil {
				return Result{}, err
			}
			return Result{Message: fmt.Sprintf("temporary table %s created", name)}, nil
		}
		if c.HasSelect && c.AsQuery != nil {
			rel, err := newEvalCtx(db, nil, nil).evalQuerySelect(c.AsQuery)
			if err != nil {
				return Result{}, err
			}
			var schema *Schema
			if len(c.Columns) > 0 {
				schema, err = db.schemaFromCreate(c)
			} else {
				schema, err = inferFixedWidthSchema(name, rel)
			}
			if err != nil {
				return Result{}, err
			}
			if err := db.createTempTableLocked(schema); err != nil {
				return Result{}, err
			}
			if err := db.insertRelationLocked(schema, rel, c.Columns); err != nil {
				_, _ = db.dropTempTableLocked(name)
				return Result{}, err
			}
			return Result{Message: fmt.Sprintf("temporary table %s created and populated", name)}, nil
		}
		schema, err := db.schemaFromCreate(c)
		if err != nil {
			return Result{}, err
		}
		if err := db.createTempTableLocked(schema); err != nil {
			return Result{}, err
		}
		return Result{Message: fmt.Sprintf("temporary table %s created (row_width=%d bytes)", schema.Name, schema.RowWidth)}, nil
	}
	if c.LikeTable != "" {
		srcName := strings.ToLower(c.LikeTable)
		if i := strings.LastIndexByte(srcName, '.'); i >= 0 {
			srcName = srcName[i+1:]
		}
		src, err := db.tableSchemaLocked(srcName)
		if err != nil {
			return Result{}, err
		}
		if _, exists := db.cat.Tables[name]; exists {
			if c.IfNotExists {
				db.addWarning("Note", 1050, fmt.Sprintf("Table '%s' already exists", name))
				return Result{Message: "table already exists"}, nil
			}
			if c.OrReplace {
				if err := db.dropTableLocked(name, true); err != nil {
					return Result{}, err
				}
			} else {
				return Result{}, fmt.Errorf("table %q already exists", name)
			}
		}
		cp := cloneSchema(src)
		cp.Name = name
		cp.SchemaHash = ""
		cp.DataDirectory = ""
		cp.IndexDirectory = ""
		h, err := cp.computeHash()
		if err != nil {
			return Result{}, err
		}
		cp.SchemaHash = h
		if err := db.createTableLocked(cp); err != nil {
			return Result{}, err
		}
		return Result{Message: fmt.Sprintf("table %s created (row_width=%d bytes)", cp.Name, cp.RowWidth)}, nil
	}
	if _, exists := db.cat.Tables[name]; exists {
		if c.IfNotExists {
			db.addWarning("Note", 1050, fmt.Sprintf("Table '%s' already exists", name))
			return Result{Message: "table already exists"}, nil
		}
		if c.OrReplace {
			if err := db.dropTableLocked(name, true); err != nil {
				return Result{}, err
			}
		} else {
			return Result{}, fmt.Errorf("table %q already exists", name)
		}
	}
	if c.HasSelect && c.AsQuery != nil {
		rel, err := newEvalCtx(db, nil, nil).evalQuerySelect(c.AsQuery)
		if err != nil {
			return Result{}, err
		}
		var schema *Schema
		if len(c.Columns) > 0 {
			schema, err = db.schemaFromCreate(c)
		} else {
			schema, err = inferFixedWidthSchema(name, rel)
		}
		if err != nil {
			return Result{}, err
		}
		if err := db.createTableLocked(schema); err != nil {
			return Result{}, err
		}
		if err := db.insertRelationLocked(schema, rel, c.Columns); err != nil {
			_ = db.dropTableLocked(name, true)
			return Result{}, err
		}
		return Result{Message: fmt.Sprintf("table %s created and populated (row_width=%d bytes)", schema.Name, schema.RowWidth)}, nil
	}
	if len(c.Columns) == 0 {
		return Result{}, fmt.Errorf("CREATE TABLE %s requires column definitions or AS SELECT", name)
	}
	schema, err := db.schemaFromCreate(c)
	if err != nil {
		return Result{}, err
	}
	if err := db.createTableLocked(schema); err != nil {
		return Result{}, err
	}
	return Result{Message: fmt.Sprintf("table %s created (row_width=%d bytes)", schema.Name, schema.RowWidth)}, nil
}

func (db *DB) insertRelationLocked(schema *Schema, rel *relation, explicit []query.ColumnDef) error {
	if rel == nil {
		return nil
	}
	colNames := make([]string, len(schema.Columns))
	for i, c := range schema.Columns {
		colNames[i] = c.Name
	}
	use := colNames
	if len(explicit) > 0 {
		if len(explicit) != len(schema.Columns) {
			return fmt.Errorf("CREATE TABLE AS SELECT explicit column count mismatch")
		}
		use = make([]string, len(explicit))
		for i, cd := range explicit {
			use[i] = strings.ToLower(cd.Name)
		}
	}
	if len(rel.cols) != len(use) {
		return fmt.Errorf("CREATE TABLE AS SELECT produced %d columns, expected %d", len(rel.cols), len(use))
	}
	rowsMap := make([]map[string]any, len(rel.rows))
	for i, row := range rel.rows {
		m := map[string]any{}
		for j, name := range use {
			if j < len(row) {
				m[name] = row[j]
			}
		}
		rowsMap[i] = m
	}
	_, err := db.insertRowMapsLocked(schema, rowsMap, nil, false, nil)
	return err
}

func (db *DB) execDrop(d *query.DropTable) (Result, error) {
	names := d.Names
	if len(names) == 0 && d.Name != "" {
		names = []string{d.Name}
	}
	if len(names) == 0 {
		return Result{}, fmt.Errorf("DROP TABLE requires a table name")
	}
	if !d.Temporary {
		dropSet := map[string]bool{}
		for _, raw := range names {
			n := strings.ToLower(raw)
			if i := strings.LastIndexByte(n, '.'); i >= 0 {
				n = n[i+1:]
			}
			dropSet[n] = true
		}
		for _, otherSchema := range db.fkCatalogSchemasLocked() {
			if dropSet[otherSchema.Name] {
				continue
			}
			for _, fk := range otherSchema.ForeignKeys {
				ref := strings.ToLower(fk.RefTable)
				if dropSet[ref] {
					fkName := fk.Name
					if fkName == "" {
						fkName = otherSchema.Name + "_ibfk_1"
					}
					return Result{}, &mysqlDiagnosticError{code: 3730, state: "HY000", message: fmt.Sprintf("Cannot drop table '%s' referenced by a foreign key constraint '%s' on table '%s'.", ref, fkName, otherSchema.Name)}
				}
			}
		}
	}
	var dropped []string
	for _, raw := range names {
		name := strings.ToLower(raw)
		if i := strings.LastIndexByte(name, '.'); i >= 0 {
			name = name[i+1:]
		}
		if d.Temporary {
			droppedTemp, derr := db.dropTempTableLocked(name)
			if derr != nil {
				return Result{}, derr
			}
			if !droppedTemp {
				if d.IfExists {
					db.addWarning("Note", 1051, fmt.Sprintf("Unknown table '%s.%s'", baseDirName(db.dir), name))
					continue
				}
				return Result{}, fmt.Errorf("table %q does not exist", name)
			}
			dropped = append(dropped, name)
			continue
		}
		if db.isTempTable(name) {
			if _, derr := db.dropTempTableLocked(name); derr != nil {
				return Result{}, derr
			}
			dropped = append(dropped, name)
			continue
		}
		if _, exists := db.tables[name]; !exists {
			if d.IfExists {
				db.addWarning("Note", 1051, fmt.Sprintf("Unknown table '%s.%s'", baseDirName(db.dir), name))
				continue
			}
			return Result{}, &mysqlDiagnosticError{code: 1051, state: "42S02", message: fmt.Sprintf("Unknown table '%s.%s'", baseDirName(db.dir), name)}
		}
		if err := db.dropTableLocked(name, d.IfExists); err != nil {
			return Result{}, err
		}
		dropped = append(dropped, name)
	}
	return Result{Message: fmt.Sprintf("table(s) %s dropped", strings.Join(dropped, ", "))}, nil
}

func truthyValue(v any) (bool, error) {
	t, known, err := truthiness(v)
	if err != nil {
		return false, err
	}
	return known && t, nil
}

func (db *DB) execInsert(in *query.Insert, params []any) (Result, error) {
	if v, isView, verr := db.resolveUpdatableViewLocked(in.Table); isView {
		if verr != nil {
			return Result{}, fmt.Errorf("The target table of the INSERT is not insertable-into: %w", verr)
		}
		cp := *in
		cp.Table = v.base
		if len(in.Columns) == 0 {
			cp.Columns = append([]string(nil), v.baseCols...)
			if len(v.viewCols) > 0 {
				// INSERT INTO view VALUES maps to view column order.
				cp.Columns = append([]string(nil), v.baseCols...)
			}
		} else {
			cp.Columns = make([]string, len(in.Columns))
			for i, c := range in.Columns {
				bc, merr := v.mapColumn(c)
				if merr != nil {
					return Result{}, merr
				}
				cp.Columns[i] = bc
			}
		}
		if len(in.SetAssignments) > 0 {
			as, merr := v.mapAssignments(in.SetAssignments)
			if merr != nil {
				return Result{}, merr
			}
			cp.SetAssignments = as
		}
		if len(in.OnDuplicate) > 0 {
			as, merr := v.mapAssignments(in.OnDuplicate)
			if merr != nil {
				return Result{}, merr
			}
			cp.OnDuplicate = as
		}
		return db.execInsert(&cp, params)
	}
	table := strings.ToLower(in.Table)
	if i := strings.LastIndexByte(table, '.'); i >= 0 {
		table = table[i+1:]
	}
	t, err := db.table(table)
	if err != nil {
		return Result{}, err
	}
	if res, handled, rawErr := db.tryExecInsertGeneralRaw(t, t.Schema, in, params); handled {
		return res, rawErr
	}
	if canUseLegacyInsert(in, t.Schema) {
		return db.execInsertLegacy(in, params)
	}
	return db.execInsertGeneral(in, params)
}

func (db *DB) execInsertLegacy(in *query.Insert, params []any) (Result, error) {
	if in.Unsupported != "" {
		return Result{}, fmt.Errorf("unsupported INSERT in v0 executor: %s", in.Unsupported)
	}
	t, err := db.table(in.Table)
	if err != nil {
		return Result{}, err
	}
	s := t.Schema
	colNames := make([]string, len(in.Columns))
	copy(colNames, in.Columns)
	if len(colNames) == 0 {
		colNames = make([]string, len(s.Columns))
		for i, c := range s.Columns {
			colNames[i] = c.Name
		}
	} else {
		seen := map[string]bool{}
		for i := range colNames {
			n := strings.ToLower(colNames[i])
			if s.ColumnIndex(n) < 0 {
				return Result{}, fmt.Errorf("unknown column %q in table %s", colNames[i], s.Name)
			}
			if seen[n] {
				return Result{}, fmt.Errorf("duplicate column %q in INSERT column list", colNames[i])
			}
			seen[n] = true
			colNames[i] = n
		}
	}
	if len(in.Rows) == 1 {
		if res, handled, rawErr := db.tryExecInsertLegacyRaw(t, s, colNames, in, params); handled {
			return res, rawErr
		}
	}

	backfill := db.effectiveBackfillRow(s)
	alloc := newSlotAllocator(t, backfill)
	usedSlots := map[uint64]bool{}
	pendingIdx := map[string]map[string]bool{}
	type encodedRow struct {
		slot uint64
		row  []byte
		id   int64
	}
	var rows []encodedRow
	var lastID int64
	var pendingMaps []map[string]any

	for rIdx, rowExprs := range in.Rows {
		if len(rowExprs) != len(colNames) {
			return Result{}, fmt.Errorf("row %d has %d values but %d columns", rIdx+1, len(rowExprs), len(colNames))
		}
		values := map[string]any{}
		for i, e := range rowExprs {
			v, err := evalConst(e, params)
			if err != nil {
				return Result{}, fmt.Errorf("row %d column %s: %w", rIdx+1, colNames[i], err)
			}
			values[colNames[i]] = v
		}
		if err := db.checkInsertRequiredDefaults(s, values, rIdx+1); err != nil {
			return Result{}, fmt.Errorf("row %d: %w", rIdx+1, err)
		}
		if err := db.prepareRowWrite(s, values, rIdx+1); err != nil {
			return Result{}, fmt.Errorf("row %d: %w", rIdx+1, err)
		}
		if err := db.runBeforeTriggersLocked(s, "insert", nil, values); err != nil {
			return Result{}, fmt.Errorf("row %d: %w", rIdx+1, err)
		}
		if err := db.checkSpecialUniqueIndexesLocked(s, values, ^uint64(0), pendingMaps); err != nil {
			return Result{}, fmt.Errorf("row %d: %w", rIdx+1, err)
		}
		var slot uint64
		var assignedID int64
		if s.PKMode == "rowid" {
			pkName := s.PrimaryKey
			pkCol := s.ColumnByName(pkName)
			if v, ok := values[pkName]; ok && v != nil {
				id, ok := asInt(v)
				if !ok || id < 1 {
					return Result{}, fmt.Errorf("primary key %s must be a positive integer", pkName)
				}
				slot = uint64(id - 1)
				alloc.reserve(slot)
				assignedID = id
			} else if pkCol.AutoIncrement {
				var aerr error
				slot, aerr = alloc.take()
				if aerr != nil {
					return Result{}, aerr
				}
				assignedID = int64(slot) + 1
				values[pkName] = assignedID
			} else {
				return Result{}, fmt.Errorf("primary key %s value is required", pkName)
			}
			if usedSlots[slot] {
				return Result{}, duplicateEntryError(s.Name, "PRIMARY", int64(slot+1))
			}
			usedSlots[slot] = true
		} else {
			var aerr error
			slot, aerr = alloc.take()
			if aerr != nil {
				return Result{}, aerr
			}
			usedSlots[slot] = true
			if s.PKMode == "index" {
				pkCol := s.ColumnByName(s.PrimaryKey)
				v, ok := values[pkCol.Name]
				if !ok || v == nil {
					return Result{}, fmt.Errorf("primary key %s value is required", pkCol.Name)
				}
			}
		}

		// Unique constraint checks against existing indexes and pending batch keys.
		for _, col := range indexedColumns(s) {
			if col.Primary && s.PKMode == "index" && col.Name == s.PrimaryKey {
				// checked below through same path
			}
			v := values[col.Name]
			if v == nil {
				if col.Primary {
					return Result{}, fmt.Errorf("primary key %s cannot be NULL", col.Name)
				}
				continue
			}
			key, err := keyBytesForColumn(col, v)
			if err != nil {
				return Result{}, fmt.Errorf("column %s: %w", col.Name, err)
			}
			ks := string(key)
			if pendingIdx[col.Name] == nil {
				pendingIdx[col.Name] = map[string]bool{}
			}
			keyName := col.Name
			if col.Primary {
				keyName = "PRIMARY"
			} else {
				keyName = uniqueIndexNameForColumn(s, col.Name)
			}
			if pendingIdx[col.Name][ks] {
				return Result{}, duplicateEntryError(s.Name, keyName, values[col.Name])
			}
			if idx, ok := db.indexesForTable(s.Name)[col.Name]; ok {
				if _, found := idx.Find(key); found {
					return Result{}, duplicateEntryError(s.Name, keyName, values[col.Name])
				}
			}
			pendingIdx[col.Name][ks] = true
		}

		rowBytes, err := EncodeRow(s, values, StatusLive)
		if err != nil {
			return Result{}, fmt.Errorf("row %d: %w", rIdx+1, err)
		}
		rows = append(rows, encodedRow{slot: slot, row: rowBytes, id: assignedID})
		pendingMaps = append(pendingMaps, values)
		if assignedID != 0 {
			lastID = assignedID
		}
	}

	insertSlots := make([]uint64, len(rows))
	for i, r := range rows {
		insertSlots[i] = r.slot
	}
	if err := db.acquireRowLocks(s.Name, insertSlots); err != nil {
		return Result{}, err
	}
	// Target slot locks are held before old row images are inspected.
	if s.PKMode == "rowid" {
		for _, r := range rows {
			if r.slot >= t.SlotCount() {
				continue
			}
			raw, err := db.readVisibleRow(t, r.slot)
			if err != nil {
				return Result{}, err
			}
			if raw[0] == StatusLive {
				return Result{}, duplicateEntryError(s.Name, "PRIMARY", int64(r.slot+1))
			}
		}
	}
	tx, err := db.beginTableTxn(t)
	if err != nil {
		return Result{}, err
	}
	for _, r := range rows {
		if err := db.putRowUndoLocked(t, tx, r.slot, r.row); err != nil {
			_ = tx.Rollback()
			return Result{}, err
		}
	}
	if err := db.commitDataTxn(tx); err != nil {
		return Result{}, err
	}
	alloc.commit()
	// Update in-memory unique indexes after commit. Reuse the already-decoded
	// insert values instead of decoding every committed row a second time.
	if len(rows) == 1 {
		values := pendingMaps[0]
		for _, col := range indexedColumns(s) {
			v := values[col.Name]
			if v == nil {
				continue
			}
			key, err := keyBytesForColumn(col, v)
			if err != nil {
				return Result{}, err
			}
			if idx, ok := db.indexesForTable(s.Name)[col.Name]; ok {
				if err := idx.Insert(key, rows[0].slot); err != nil {
					return Result{}, fmt.Errorf("row 1 index %s: %w", col.Name, err)
				}
			}
		}
		db.maintainSecondaryIndexesForChangeLocked(s, rows[0].slot, nil, values)
	} else {
		changes := make([]secondaryIndexChange, 0, len(rows))
		for i, row := range rows {
			values := pendingMaps[i]
			for _, col := range indexedColumns(s) {
				v := values[col.Name]
				if v == nil {
					continue
				}
				key, err := keyBytesForColumn(col, v)
				if err != nil {
					return Result{}, err
				}
				if idx, ok := db.indexesForTable(s.Name)[col.Name]; ok {
					if err := idx.Insert(key, row.slot); err != nil {
						return Result{}, fmt.Errorf("row %d index %s: %w", i+1, col.Name, err)
					}
				}
			}
			changes = append(changes, secondaryIndexChange{slot: row.slot, newVals: values})
		}
		db.maintainSecondaryIndexesForChangesLocked(s, changes)
	}
	return Result{RowsAffected: int64(len(rows)), LastInsertID: lastID, Message: fmt.Sprintf("%d row(s) inserted", len(rows))}, nil
}

// scanPlanRows invokes fn for each live row visible to the plan. Raw slice is
// only valid during fn (may reference mmap or a reused buffer).
func (db *DB) scanPlanRows(plan *Plan, params []any, fn func(slot uint64, raw []byte) error) error {
	if db.core != nil && db.core.readDepth.Load() > 0 {
		inner := fn
		fn = func(slot uint64, raw []byte) error {
			db.core.noteRowsScanned(1)
			return inner(slot, raw)
		}
	}
	t := plan.Table
	if err := db.serializableScanGapLock(plan, params); err != nil {
		return err
	}
	switch plan.Kind {
	case planPointRowid:
		v, err := evalConst(plan.PKExpr, params)
		if err != nil {
			return err
		}
		id, ok := asInt(v)
		if !ok || id < 1 {
			return nil
		}
		slot := uint64(id - 1)
		if slot >= t.SlotCount() {
			return nil
		}
		raw, err := db.readVisibleRow(t, slot)
		if err != nil {
			return err
		}
		if raw[0] != StatusLive {
			return nil
		}
		return fn(slot, raw)
	case planRowidList:
		slots := make([]uint64, 0, len(plan.PKListExprs))
		seen := make(map[uint64]struct{}, len(plan.PKListExprs))
		for _, expr := range plan.PKListExprs {
			v, err := evalConst(expr, params)
			if err != nil {
				return err
			}
			if v == nil {
				continue
			}
			id, ok := asInt(v)
			if !ok || id < 1 {
				continue
			}
			slot := uint64(id - 1)
			if slot >= t.SlotCount() {
				continue
			}
			if _, dup := seen[slot]; dup {
				continue
			}
			seen[slot] = struct{}{}
			slots = append(slots, slot)
		}
		sort.Slice(slots, func(i, j int) bool { return slots[i] < slots[j] })
		for _, slot := range slots {
			raw, err := db.readVisibleRow(t, slot)
			if err != nil {
				return err
			}
			if raw[0] != StatusLive {
				continue
			}
			if err := fn(slot, raw); err != nil {
				if errors.Is(err, errStopScan) {
					return nil
				}
				return err
			}
		}
		return nil
	case planPointIndex:
		v, err := evalConst(plan.PKExpr, params)
		if err != nil {
			return err
		}
		key, err := keyBytesForColumn(plan.IndexCol, v)
		if err != nil {
			return err
		}
		idx := db.indexesForTable(plan.Schema.Name)[plan.IndexCol.Name]
		if idx == nil {
			return fmt.Errorf("missing index for %s.%s", plan.Schema.Name, plan.IndexCol.Name)
		}
		slot, found := idx.Find(key)
		if !found || slot >= t.SlotCount() {
			return nil
		}
		raw, err := db.readVisibleRow(t, slot)
		if err != nil {
			return err
		}
		if raw[0] != StatusLive {
			return nil
		}
		return fn(slot, raw)
	case planRangeRowid:
		slotCount := t.SlotCount()
		var start uint64
		var end int64 = int64(slotCount) - 1
		for _, cond := range plan.RangeConds {
			v, err := evalConst(cond.Key, params)
			if err != nil {
				return err
			}
			id, ok := asInt(v)
			if !ok {
				return fmt.Errorf("range bound on rowid primary key must be integer")
			}
			// id -> slot = id - 1
			switch cond.Op {
			case "=":
				if id < 1 {
					return nil
				}
				start = uint64(id - 1)
				end = int64(id - 1)
			case ">=":
				if id > 1 {
					s := uint64(id - 1)
					if s > start {
						start = s
					}
				}
			case ">":
				if id >= 1 {
					s := uint64(id) // id+1 -> slot = (id+1)-1 = id
					if s > start {
						start = s
					}
				}
			case "<=":
				if id <= 0 {
					return nil
				}
				if int64(id-1) < end {
					end = int64(id - 1)
				}
			case "<":
				if id <= 1 {
					return nil
				}
				if int64(id-2) < end {
					end = int64(id - 2)
				}
			}
		}
		if end < 0 || start > uint64(end) || start >= slotCount {
			return nil
		}
		if uint64(end) >= slotCount {
			end = int64(slotCount) - 1
		}
		// Reuse a buffer across the range so a streaming visitor can outlive
		// the table read lock without allocating a full slot for each row.
		raw := make([]byte, 0, t.Schema.RowWidth)
		for slot := start; slot <= uint64(end); slot++ {
			err := t.WithRawRow(slot, func(current []byte) error {
				if db.activeTxCount() != 0 {
					current = db.visibleRawLocked(t, slot, current)
				}
				raw = append(raw[:0], current...)
				return nil
			})
			if err != nil {
				return err
			}
			if raw[0] != StatusLive {
				continue
			}
			if err := fn(slot, raw); err != nil {
				if errors.Is(err, errStopScan) {
					return nil
				}
				return err
			}
		}
		return nil
	case planFulltext:
		vv, err := evalConst(plan.FTExpr, params)
		if err != nil {
			return err
		}
		slots, err := db.fulltextCandidateSlots(plan.Schema.Name, plan.FTCol, plan.FTModifier, stringSQL(vv))
		if err != nil {
			return err
		}
		for _, slot := range slots {
			raw, err := db.readVisibleRow(t, slot)
			if err != nil {
				return err
			}
			if raw[0] != StatusLive {
				continue
			}
			if err := fn(slot, raw); err != nil {
				if errors.Is(err, errStopScan) {
					return nil
				}
				return err
			}
		}
		return nil
	case planSpatial:
		vv, err := evalConst(plan.SpatialGeom, params)
		if err != nil {
			return err
		}
		minX, minY, maxX, maxY, ok := stBoundsWKT(stringSQL(vv))
		if !ok {
			return nil
		}
		if plan.SpatialKind == "distance" {
			dv, derr := evalConst(plan.SpatialDistExpr, params)
			if derr != nil {
				return derr
			}
			d, dok := floatSQL(dv)
			switch plan.SpatialDistOp {
			case "<", "<=", "=":
				if dok && d > 0 {
					minX -= d
					minY -= d
					maxX += d
					maxY += d
				}
			default:
				// ">" / ">=" matches distant rows; bounding-box expansion is
				// not a candidate filter, so use a full slot scan and let the
				// exact predicate decide.
				return db.scanVisibleTable(t, func(slot uint64, raw []byte) error {
					if raw[0] != StatusLive {
						return nil
					}
					if err := fn(slot, raw); err != nil {
						if errors.Is(err, errStopScan) {
							return errStopScan
						}
						return err
					}
					return nil
				})
			}
		}
		slots, err := db.spatialCandidateSlots(plan.Schema.Name, plan.SpatialCol, minX, minY, maxX, maxY)
		if err != nil {
			return err
		}
		for _, slot := range slots {
			raw, err := db.readVisibleRow(t, slot)
			if err != nil {
				return err
			}
			if raw[0] != StatusLive {
				continue
			}
			if err := fn(slot, raw); err != nil {
				if errors.Is(err, errStopScan) {
					return nil
				}
				return err
			}
		}
		return nil
	case planSecondaryIndex:
		slots, err := db.secondaryIndexSlots(plan, params)
		if err != nil {
			return err
		}
		db.noteIndexCandidateSlots(int64(len(slots)))
		for _, slot := range slots {
			raw, err := db.readVisibleRow(t, slot)
			if err != nil {
				return err
			}
			if raw[0] != StatusLive {
				continue
			}
			if err := fn(slot, raw); err != nil {
				if errors.Is(err, errStopScan) {
					return nil
				}
				return err
			}
		}
		return nil
	case planCompositeIndex:
		oi, err := db.compositeOrderedIndexForLocked(plan.Schema, plan.CompositeGroup)
		if err != nil {
			return err
		}
		if oi == nil {
			return nil
		}
		if len(plan.CompositeInExprs) > 0 {
			slots, err := oi.inSlots(plan, params)
			if err != nil {
				return err
			}
			db.noteIndexCandidateSlots(int64(len(slots)))
			for _, slot := range slots {
				raw, err := db.readVisibleRow(t, slot)
				if err != nil {
					return err
				}
				if raw[0] != StatusLive {
					continue
				}
				if err := fn(slot, raw); err != nil {
					if errors.Is(err, errStopScan) {
						return nil
					}
					return err
				}
			}
			return nil
		}
		entries, err := oi.rangeEntries(plan.IndexConds, params, plan.ReverseIndexScan)
		if err != nil {
			return err
		}
		db.noteIndexCandidateSlots(int64(len(entries)))
		for _, ent := range entries {
			raw, err := db.readVisibleRow(t, ent.slot)
			if err != nil {
				return err
			}
			if raw[0] != StatusLive {
				continue
			}
			if err := fn(ent.slot, raw); err != nil {
				if errors.Is(err, errStopScan) {
					return nil
				}
				return err
			}
		}
		return nil
	default:
		err := db.scanVisibleTable(t, func(slot uint64, raw []byte) error {
			if raw[0] != StatusLive {
				return nil
			}
			err := fn(slot, raw)
			if errors.Is(err, errStopScan) {
				return errStopScan
			}
			return err
		})
		if errors.Is(err, errStopScan) {
			return nil
		}
		return err
	}
}

func (db *DB) execSelect(plan *Plan, params []any) (*ResultSet, error) {
	return db.execSelectCtx(context.Background(), plan, params)
}

func (db *DB) execSelectCtx(qctx context.Context, plan *Plan, params []any) (*ResultSet, error) {
	if err := db.serializableScanGapLock(plan, params); err != nil {
		return nil, err
	}
	s := plan.Schema
	// Validate WHERE expression columns again (plan already did).
	colIdx := make([]int, len(plan.Columns))
	for i, name := range plan.Columns {
		if plan.Select.CountStar {
			break
		}
		idx := s.ColumnIndex(name)
		if idx < 0 {
			return nil, fmt.Errorf("unknown column %q in table %s", name, s.Name)
		}
		colIdx[i] = idx
	}
	if plan.Select.CountStar {
		if plan.Kind == planSecondaryIndex && plan.Covering {
			return db.execCoveringCountCtx(qctx, plan, params)
		}
		fastWhere, fastOK, err := compileFastPredicate(plan.Where, s, params)
		if err != nil {
			return nil, err
		}
		var count int64
		slots := plan.Table.SlotCount()
		workers := runtime.GOMAXPROCS(0)
		if workers > 8 {
			workers = 8
		}
		if plan.Kind == planFullScan && workers > 1 && slots >= 8192 && db.activeTxCount() == 0 {
			// Parallel morsel-style COUNT over contiguous fixed-width slot chunks.
			chunk := (slots + uint64(workers) - 1) / uint64(workers)
			partial := make([]int64, workers)
			errs := make([]error, workers)
			var wg sync.WaitGroup
			for w := 0; w < workers; w++ {
				start := uint64(w) * chunk
				end := start + chunk
				if start >= slots {
					continue
				}
				wg.Add(1)
				go func(w int, start, end uint64) {
					defer wg.Done()
					var local int64
					var n uint64
					errs[w] = plan.Table.ScanRange(start, end, func(slot uint64, raw []byte) error {
						n++
						if n&511 == 0 {
							if err := qctx.Err(); err != nil {
								return err
							}
						}
						if raw[0] != StatusLive {
							return nil
						}
						if plan.Where != nil {
							if fastOK {
								v, err := fastWhere(raw)
								if err != nil {
									return err
								}
								if v != 1 {
									db.noteRowsRawFiltered()
									return nil
								}
							} else {
								v, err := evalRowExpr(plan.Where, s, raw, params)
								if err != nil {
									return err
								}
								ok, err := truthyValue(v)
								if err != nil {
									return err
								}
								if !ok {
									db.noteRowsRawFiltered()
									return nil
								}
							}
						}
						local++
						return nil
					})
					partial[w] = local
				}(w, start, end)
			}
			wg.Wait()
			for _, e := range errs {
				if e != nil {
					return nil, e
				}
			}
			for _, p := range partial {
				count += p
			}
			return &ResultSet{Columns: []string{"COUNT(*)"}, Rows: [][]any{{count}}, ColMeta: []ColumnMeta{{Name: "COUNT(*)", Type: ColumnType{Kind: TypeBigInt}, HasType: true}}}, nil
		}
		var scanN uint64
		err = db.scanPlanRows(plan, params, func(slot uint64, raw []byte) error {
			scanN++
			if scanN&255 == 0 {
				if err := qctx.Err(); err != nil {
					return err
				}
			}
			if raw[0] != StatusLive {
				return nil
			}
			if plan.Where != nil {
				if fastOK {
					v, err := fastWhere(raw)
					if err != nil {
						return err
					}
					if v != 1 {
						db.noteRowsRawFiltered()
						return nil
					}
				} else {
					v, err := evalRowExpr(plan.Where, s, raw, params)
					if err != nil {
						return err
					}
					ok, err := truthyValue(v)
					if err != nil {
						return err
					}
					if !ok {
						db.noteRowsRawFiltered()
						return nil
					}
				}
			}
			count++
			return nil
		})
		if err != nil {
			return nil, err
		}
		return &ResultSet{Columns: []string{"COUNT(*)"}, Rows: [][]any{{count}}}, nil
	}
	if plan.Kind == planSecondaryIndex && plan.Covering {
		return db.execCoveringIndexSelect(qctx, plan, params)
	}
	orderIdx := make([]int, len(plan.OrderBy))
	orderJSON := make([]bool, len(plan.OrderBy))
	for i, o := range plan.OrderBy {
		orderIdx[i] = s.ColumnIndex(o.Column)
		if orderIdx[i] < 0 {
			if ref, ok := o.Expr.(*query.ColumnRef); ok {
				orderIdx[i] = s.ColumnIndex(ref.Name)
			}
		}
		orderJSON[i] = schemaOrderItemIsJSON(s, o)
		if orderIdx[i] >= 0 && orderIdx[i] < len(s.Columns) && s.Columns[orderIdx[i]].Type.Kind == TypeJSON {
			orderJSON[i] = true
		}
	}
	type resultRow struct {
		vals []any
		keys []any
	}
	var rows []resultRow
	offset := int64(0)
	if plan.Offset != nil {
		offset = *plan.Offset
	}
	need := int64(-1)
	if plan.Limit != nil {
		need = *plan.Limit
	}
	streamCutoff := (len(plan.OrderBy) == 0 || plan.IndexOrder) && plan.Limit != nil
	useTopK := !plan.IndexOrder && len(plan.OrderBy) > 0 && plan.Limit != nil && *plan.Limit >= 0 && offset >= 0 && offset <= int64(^uint(0)>>1) && *plan.Limit <= int64(^uint(0)>>1)-offset
	var topH *topKHeap
	var seq int64
	var scanN uint64
	if useTopK {
		topH = &topKHeap{orderBy: plan.OrderBy, limit: int(offset + *plan.Limit)}
	}
	fastWhere, fastOK, err := compileFastPredicate(plan.Where, s, params)
	if err != nil {
		return nil, err
	}
	var whereVM *exprVM
	if !fastOK && plan.Where != nil {
		if vm, ok := compileExprVM(plan.Where, s, params); ok {
			whereVM = vm
		}
	}
	err = db.scanPlanRows(plan, params, func(slot uint64, raw []byte) error {
		scanN++
		if scanN&255 == 0 {
			if err := qctx.Err(); err != nil {
				return err
			}
		}
		if plan.Where != nil {
			if fastOK {
				v, err := fastWhere(raw)
				if err != nil {
					return err
				}
				if v != 1 {
					db.noteRowsRawFiltered()
					return nil
				}
			} else {
				var v any
				var verr error
				if whereVM != nil {
					v, verr = whereVM.Eval(raw)
				} else {
					v, verr = evalRowExpr(plan.Where, s, raw, params)
				}
				if verr != nil {
					return verr
				}
				ok, err := truthyValue(v)
				if err != nil {
					return err
				}
				if !ok {
					db.noteRowsRawFiltered()
					return nil
				}
			}
		}
		if db.core != nil {
			db.core.rowsDecoded.Add(1)
		}
		vals := make([]any, len(plan.Columns))
		for i, ci := range colIdx {
			v, err := db.decodeColumn(s, ci, raw)
			if err != nil {
				return err
			}
			vals[i] = v
		}
		var keys []any
		for _, ci := range orderIdx {
			v, err := db.decodeColumn(s, ci, raw)
			if err != nil {
				return err
			}
			if ci >= 0 && ci < len(s.Columns) {
				v = coerceEnumSortKey(s.Columns[ci].Type, v)
			}
			keys = append(keys, v)
		}
		if useTopK {
			topH.add(topKEntry{vals: vals, keys: keys, seq: seq, jsons: orderJSON})
			seq++
			return nil
		}
		rows = append(rows, resultRow{vals: vals, keys: keys})
		if streamCutoff && int64(len(rows)) >= offset+need {
			return errStopScan
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if useTopK {
		sorted := topH.sorted()
		rows = rows[:0]
		for _, e := range sorted {
			rows = append(rows, resultRow{vals: e.vals, keys: e.keys})
		}
		// Already sorted by topKCompare; skip the generic sort below.
	} else if len(plan.OrderBy) > 0 && !plan.IndexOrder {
		db.noteSortRows(int64(len(rows)))
		sort.SliceStable(rows, func(i, j int) bool {
			for k, o := range plan.OrderBy {
				var cmp int
				var hasNull bool
				var err error
				if k < len(orderJSON) && orderJSON[k] {
					if rows[i].keys[k] == nil || rows[j].keys[k] == nil {
						hasNull = true
					} else {
						cmp = jsonCompareSQLValues(rows[i].keys[k], rows[j].keys[k], true, true)
					}
				} else {
					cmp, hasNull, err = compareValues(rows[i].keys[k], rows[j].keys[k])
				}
				if err != nil {
					return false
				}
				if hasNull {
					if rows[i].keys[k] == nil && rows[j].keys[k] == nil {
						continue
					}
					if rows[i].keys[k] == nil {
						return !o.Desc
					}
					return o.Desc
				}
				if cmp == 0 {
					continue
				}
				if o.Desc {
					return cmp > 0
				}
				return cmp < 0
			}
			return false
		})
	}
	// Apply OFFSET / LIMIT.
	if offset > 0 {
		if offset >= int64(len(rows)) {
			rows = nil
		} else {
			rows = rows[offset:]
		}
	}
	if plan.Limit != nil && *plan.Limit < int64(len(rows)) {
		rows = rows[:*plan.Limit]
	}
	out := make([][]any, len(rows))
	for i, r := range rows {
		out[i] = r.vals
	}
	return &ResultSet{Columns: plan.Columns, Rows: out, ColMeta: schemaResultMeta(plan.Schema, plan.Columns)}, nil
}

// execCoveringIndexSelect answers a secondary-index query entirely from index
// tuples (projection, WHERE and ORDER BY columns are all indexed), avoiding
// fixed-row reads. Entries are stored in index order, so matching ORDER BY scans
// need no sort and reverse scans walk the index backwards.
func (db *DB) execCoveringIndexSelect(qctx context.Context, plan *Plan, params []any) (*ResultSet, error) {
	cols := plan.IndexCols
	cache, err := db.secondaryIndexForLocked(plan.Schema.Name, cols)
	if err != nil {
		return nil, err
	}
	colPos := map[string]int{}
	for i, c := range cols {
		colPos[strings.ToLower(c.Name)] = i
	}
	projIdx := make([]int, len(plan.Columns))
	for i, name := range plan.Columns {
		ix, ok := colPos[strings.ToLower(name)]
		if !ok {
			projIdx[i] = -1
			continue
		}
		projIdx[i] = ix
	}
	orderIdx := make([]int, len(plan.OrderBy))
	for i, o := range plan.OrderBy {
		name := o.Column
		if name == "" {
			if ref, ok := o.Expr.(*query.ColumnRef); ok {
				name = ref.Name
			}
		}
		orderIdx[i] = colPos[strings.ToLower(name)]
	}
	offset, limit := int64(0), int64(-1)
	if plan.Offset != nil {
		offset = *plan.Offset
	}
	if plan.Limit != nil {
		limit = *plan.Limit
	}
	type cRow struct {
		vals []any
		keys []any
	}
	var rows []cRow
	var seen uint64
	conds := plan.IndexConds
	if len(conds) == 0 && plan.IndexCol != nil && len(plan.RangeConds) > 0 {
		for _, rc := range plan.RangeConds {
			conds = append(conds, indexCond{Pos: 0, Op: rc.Op, Key: rc.Key})
		}
	}
	entries, err := db.secondaryIndexQueryEntries(cache, cols, conds, params, plan.ReverseIndexScan)
	if err != nil {
		return nil, err
	}
	db.noteIndexCandidateSlots(int64(len(entries)))
	needSort := len(plan.OrderBy) > 0 && !plan.IndexOrder
	for i := range entries {
		seen++
		if seen&255 == 0 {
			if err := qctx.Err(); err != nil {
				return nil, err
			}
		}
		entry := entries[i]
		valsMap := make(map[string]any, len(cols))
		for j, c := range cols {
			valsMap[strings.ToLower(c.Name)] = entry.vals[j]
		}
		if plan.Where != nil {
			v, err := evalMapExpr(plan.Where, plan.Schema, valsMap, params)
			if err != nil {
				return nil, err
			}
			ok, err := truthyValue(v)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
		}
		outVals := make([]any, len(plan.Columns))
		for j, ix := range projIdx {
			if ix >= 0 && ix < len(entry.vals) {
				outVals[j] = entry.vals[ix]
			}
		}
		var keys []any
		if needSort {
			keys = make([]any, len(orderIdx))
			for k, ix := range orderIdx {
				if ix >= 0 && ix < len(entry.vals) {
					v := entry.vals[ix]
					if ix < len(cols) {
						v = coerceEnumSortKey(cols[ix].Type, v)
					}
					keys[k] = v
				}
			}
		}
		rows = append(rows, cRow{vals: outVals, keys: keys})
		if !needSort && limit >= 0 && int64(len(rows)) >= offset+limit {
			break
		}
	}
	if needSort {
		db.noteSortRows(int64(len(rows)))
		sort.SliceStable(rows, func(i, j int) bool {
			for k, o := range plan.OrderBy {
				cmp, hasNull, err := compareValues(rows[i].keys[k], rows[j].keys[k])
				if err != nil {
					return false
				}
				if hasNull {
					if rows[i].keys[k] == nil && rows[j].keys[k] == nil {
						continue
					}
					if rows[i].keys[k] == nil {
						return !o.Desc
					}
					return o.Desc
				}
				if cmp == 0 {
					continue
				}
				if o.Desc {
					return cmp > 0
				}
				return cmp < 0
			}
			return false
		})
	}
	if offset > 0 {
		if offset >= int64(len(rows)) {
			rows = nil
		} else {
			rows = rows[offset:]
		}
	}
	if limit >= 0 && limit < int64(len(rows)) {
		rows = rows[:limit]
	}
	out := make([][]any, len(rows))
	for i, r := range rows {
		out[i] = r.vals
	}
	return &ResultSet{Columns: plan.Columns, Rows: out, ColMeta: schemaResultMeta(plan.Schema, plan.Columns)}, nil
}

func (db *DB) execUpdateLegacy(u *query.Update, params []any) (Result, error) {
	if u.Unsupported != "" {
		return Result{}, fmt.Errorf("unsupported UPDATE in v0 executor: %s", u.Unsupported)
	}
	t, err := db.table(u.Table)
	if err != nil {
		return Result{}, err
	}
	s := t.Schema
	if len(u.Assignments) == 0 {
		return Result{}, fmt.Errorf("UPDATE requires at least one assignment")
	}
	seen := map[string]bool{}
	for _, a := range u.Assignments {
		col := strings.ToLower(a.Column)
		i := s.ColumnIndex(col)
		if i < 0 {
			return Result{}, fmt.Errorf("unknown column %q in table %s", a.Column, s.Name)
		}
		if seen[col] {
			return Result{}, fmt.Errorf("duplicate assignment to column %q", a.Column)
		}
		seen[col] = true
		if err := validateExprColumns(a.Expr, s); err != nil {
			return Result{}, err
		}
		if s.Columns[i].Primary && s.PKMode == "rowid" {
			return Result{}, fmt.Errorf("updating primary key column %s is unsupported in v0 (fixed slot addressing)", s.Columns[i].Name)
		}
	}
	if u.Where != nil {
		if err := validateExprColumns(u.Where, s); err != nil {
			return Result{}, err
		}
	}
	plan, err := db.planSelectParams(&query.Select{Table: s.Name, Star: true, Where: u.Where}, params)
	if err != nil {
		return Result{}, err
	}
	type change struct {
		slot    uint64
		oldVals map[string]any
		newVals map[string]any
		row     []byte
	}
	var changes []change
	var matchedSlots []uint64
	// Pass 1 derives the target slot set from the access plan and WHERE
	// predicate before any old row image is decoded for mutation.
	var candidateSlots []uint64
	seenCandidates := map[uint64]bool{}
	err = db.scanPlanRows(plan, params, func(slot uint64, raw []byte) error {
		if plan.Where != nil {
			v, err := evalRowExpr(plan.Where, s, raw, params)
			if err != nil {
				return err
			}
			ok, err := truthyValue(v)
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
		}
		if !seenCandidates[slot] {
			seenCandidates[slot] = true
			candidateSlots = append(candidateSlots, slot)
		}
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	if len(candidateSlots) == 0 {
		return Result{RowsMatched: 0, Message: "0 row(s) updated"}, nil
	}
	if err := db.acquireRowLocks(s.Name, candidateSlots); err != nil {
		return Result{}, err
	}
	if res, handled, rawErr := db.tryExecUpdateLegacyRaw(t, s, u, params, plan, candidateSlots); handled {
		return res, rawErr
	}
	// Pass 2 reads old row images and evaluates assignments after the target
	// slot locks (acquired in sorted slot order) are held.
	pendingIdx := map[string]map[string]bool{}
	for _, slot := range candidateSlots {
		raw, err := db.readVisibleRow(t, slot)
		if err != nil {
			return Result{}, err
		}
		if len(raw) == 0 || raw[0] != StatusLive {
			continue
		}
		if plan.Where != nil {
			v, err := evalRowExpr(plan.Where, s, raw, params)
			if err != nil {
				return Result{}, err
			}
			ok, err := truthyValue(v)
			if err != nil {
				return Result{}, err
			}
			if !ok {
				continue
			}
		}
		oldVals, err := DecodeRow(s, raw)
		if err != nil {
			return Result{}, err
		}
		newVals := map[string]any{}
		for k, v := range oldVals {
			newVals[k] = v
		}
		assignedCols := make(map[string]bool, len(u.Assignments))
		for _, a := range u.Assignments {
			col := strings.ToLower(a.Column)
			assignedCols[col] = true
			v, err := evalMapExpr(a.Expr, s, oldVals, params)
			if err != nil {
				return Result{}, err
			}
			newVals[col] = v
		}
		if err := db.prepareRowWrite(s, newVals, int(slot)+1); err != nil {
			return Result{}, err
		}
		if err := db.runBeforeTriggersLocked(s, "update", oldVals, newVals); err != nil {
			return Result{}, err
		}
		matchedSlots = append(matchedSlots, slot)
		var unchanged bool
		if len(db.triggers) == 0 && len(db.pendingTriggers) == 0 {
			unchanged, err = updateValuesEqualColumns(s, oldVals, newVals, assignedCols)
		} else {
			unchanged, err = updateValuesEqual(s, oldVals, newVals)
		}
		if err != nil {
			return Result{}, err
		}
		if unchanged {
			continue
		}
		if err := db.checkSpecialUniqueIndexesLocked(s, newVals, slot, nil); err != nil {
			return Result{}, err
		}
		newRow, err := EncodeRow(s, newVals, StatusLive)
		if err != nil {
			return Result{}, err
		}
		// Unique constraint checks.
		for _, col := range indexedColumns(s) {
			oldV, newV := oldVals[col.Name], newVals[col.Name]
			var oldKey, newKey []byte
			if oldV != nil {
				oldKey, _ = keyBytesForColumn(col, oldV)
			}
			if newV != nil {
				newKey, err = keyBytesForColumn(col, newV)
				if err != nil {
					return Result{}, err
				}
				if string(oldKey) != string(newKey) {
					if idx, ok := db.indexesForTable(s.Name)[col.Name]; ok {
						if rid, found := idx.Find(newKey); found && rid != slot {
							return Result{}, duplicateEntryError(s.Name, uniqueIndexNameForColumn(s, col.Name), newVals[col.Name])
						}
					}
					if pendingIdx[col.Name] == nil {
						pendingIdx[col.Name] = map[string]bool{}
					}
					if pendingIdx[col.Name][string(newKey)] {
						return Result{}, duplicateEntryError(s.Name, uniqueIndexNameForColumn(s, col.Name), newVals[col.Name])
					}
					pendingIdx[col.Name][string(newKey)] = true
				}
			}
		}
		changes = append(changes, change{slot: slot, oldVals: oldVals, newVals: newVals, row: newRow})
	}
	if len(changes) == 0 {
		return Result{RowsMatched: int64(len(matchedSlots)), Message: "0 row(s) updated"}, nil
	}
	tx, err := db.beginTableTxn(t)
	if err != nil {
		return Result{}, err
	}
	for _, ch := range changes {
		if err := db.putRowUndoLocked(t, tx, ch.slot, ch.row); err != nil {
			_ = tx.Rollback()
			return Result{}, err
		}
	}
	if err := db.commitDataTxn(tx); err != nil {
		return Result{}, err
	}
	// Update unique indexes.
	for _, ch := range changes {
		for _, col := range indexedColumns(s) {
			idx, ok := db.indexesForTable(s.Name)[col.Name]
			if !ok {
				continue
			}
			oldV, newV := ch.oldVals[col.Name], ch.newVals[col.Name]
			var oldKey, newKey []byte
			if oldV != nil {
				oldKey, _ = keyBytesForColumn(col, oldV)
			}
			if newV != nil {
				newKey, _ = keyBytesForColumn(col, newV)
			}
			if string(oldKey) == string(newKey) && (oldV == nil) == (newV == nil) {
				continue
			}
			if oldV != nil {
				idx.Delete(oldKey)
			}
			if newV != nil {
				if err := idx.Insert(newKey, ch.slot); err != nil {
					return Result{}, err
				}
			}
		}
	}
	if len(changes) == 1 {
		db.maintainSecondaryIndexesForChangeLocked(s, changes[0].slot, changes[0].oldVals, changes[0].newVals)
	} else {
		idxChanges := make([]secondaryIndexChange, 0, len(changes))
		for _, ch := range changes {
			idxChanges = append(idxChanges, secondaryIndexChange{slot: ch.slot, oldVals: ch.oldVals, newVals: ch.newVals})
		}
		db.maintainSecondaryIndexesForChangesLocked(s, idxChanges)
	}
	return Result{RowsAffected: int64(len(changes)), RowsMatched: int64(len(matchedSlots)), Message: fmt.Sprintf("%d row(s) updated", len(changes))}, nil
}

func (db *DB) execDeleteLegacy(d *query.Delete, params []any) (Result, error) {
	if d.Unsupported != "" {
		return Result{}, fmt.Errorf("unsupported DELETE in v0 executor: %s", d.Unsupported)
	}
	t, err := db.table(d.Table)
	if err != nil {
		return Result{}, err
	}
	s := t.Schema
	if d.Where != nil {
		if err := validateExprColumns(d.Where, s); err != nil {
			return Result{}, err
		}
	}
	plan, err := db.planSelectParams(&query.Select{Table: s.Name, Star: true, Where: d.Where}, params)
	if err != nil {
		return Result{}, err
	}
	type deletedRow struct {
		slot    uint64
		oldVals map[string]any
		row     []byte
	}
	var del []deletedRow
	var delSlots []uint64
	// Pass 1 derives the target slot set from the access plan and WHERE
	// predicate before old row images are decoded for deletion.
	var candidateSlots []uint64
	seenCandidates := map[uint64]bool{}
	err = db.scanPlanRows(plan, params, func(slot uint64, raw []byte) error {
		if plan.Where != nil {
			v, err := evalRowExpr(plan.Where, s, raw, params)
			if err != nil {
				return err
			}
			ok, err := truthyValue(v)
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
		}
		if !seenCandidates[slot] {
			seenCandidates[slot] = true
			candidateSlots = append(candidateSlots, slot)
		}
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	if len(candidateSlots) == 0 {
		return Result{RowsAffected: 0, Message: "0 row(s) deleted"}, nil
	}
	if err := db.acquireRowLocks(s.Name, candidateSlots); err != nil {
		return Result{}, err
	}
	// Pass 2 reads old row images after the sorted per-slot locks are held.
	for _, slot := range candidateSlots {
		raw, err := db.readVisibleRow(t, slot)
		if err != nil {
			return Result{}, err
		}
		if len(raw) == 0 || raw[0] != StatusLive {
			continue
		}
		if plan.Where != nil {
			v, err := evalRowExpr(plan.Where, s, raw, params)
			if err != nil {
				return Result{}, err
			}
			ok, err := truthyValue(v)
			if err != nil {
				return Result{}, err
			}
			if !ok {
				continue
			}
		}
		oldVals, err := DecodeRow(s, raw)
		if err != nil {
			return Result{}, err
		}
		rowBytes := make([]byte, len(raw))
		copy(rowBytes, raw)
		rowBytes[0] = StatusDeleted
		delSlots = append(delSlots, slot)
		del = append(del, deletedRow{slot: slot, oldVals: oldVals, row: rowBytes})
	}
	if len(del) == 0 {
		return Result{RowsAffected: 0, Message: "0 row(s) deleted"}, nil
	}
	tx, err := db.beginTableTxn(t)
	if err != nil {
		return Result{}, err
	}
	for _, r := range del {
		if err := db.putRowUndoLocked(t, tx, r.slot, r.row); err != nil {
			_ = tx.Rollback()
			return Result{}, err
		}
	}
	if err := db.commitDataTxn(tx); err != nil {
		return Result{}, err
	}
	t.noteSlotsFreed(delSlots)
	// Remove keys from unique indexes.
	if len(del) == 1 {
		r := del[0]
		for _, col := range indexedColumns(s) {
			idx, ok := db.indexesForTable(s.Name)[col.Name]
			if !ok {
				continue
			}
			if v := r.oldVals[col.Name]; v != nil {
				if key, err := keyBytesForColumn(col, v); err == nil {
					idx.Delete(key)
				}
			}
		}
		db.maintainSecondaryIndexesForChangeLocked(s, r.slot, r.oldVals, nil)
	} else {
		changes := make([]secondaryIndexChange, 0, len(del))
		for _, r := range del {
			for _, col := range indexedColumns(s) {
				idx, ok := db.indexesForTable(s.Name)[col.Name]
				if !ok {
					continue
				}
				if v := r.oldVals[col.Name]; v != nil {
					if key, err := keyBytesForColumn(col, v); err == nil {
						idx.Delete(key)
					}
				}
			}
			changes = append(changes, secondaryIndexChange{slot: r.slot, oldVals: r.oldVals})
		}
		db.maintainSecondaryIndexesForChangesLocked(s, changes)
	}
	return Result{RowsAffected: int64(len(del)), Message: fmt.Sprintf("%d row(s) deleted", len(del))}, nil
}

// slotRange is an inclusive primary-key slot range used for range-scoped gap
// locks. The zero-valid flag distinguishes an unsatisfiable predicate from a
// full-table range.
type slotRange struct {
	lo, hi uint64
}

func fullSlotRange() slotRange {
	return slotRange{lo: 0, hi: ^uint64(0)}
}

func slotOfPrimaryID(id int64) (uint64, bool) {
	if id < 1 {
		return 0, false
	}
	return uint64(id - 1), true
}

// insertGapRange derives the primary-key slot range touched by an INSERT from
// its literal values. Generated/auto keys and non-rowid primary keys fall back
// to the full table range.
func (db *DB) insertGapRange(tbl string, in *query.Insert, params []any) slotRange {
	full := fullSlotRange()
	if in == nil {
		return full
	}
	t := db.tableOrNil(tbl)
	if t == nil || t.Schema == nil {
		return full
	}
	s := t.Schema
	if s.PKMode != "rowid" || s.PrimaryKey == "" {
		return full
	}
	pkName := strings.ToLower(s.PrimaryKey)
	pkIdx := s.ColumnIndex(pkName)
	if pkIdx < 0 {
		return full
	}
	pos := -1
	if len(in.Columns) > 0 {
		for i, cn := range in.Columns {
			n := strings.ToLower(strings.TrimSpace(cn))
			if j := strings.LastIndexByte(n, '.'); j >= 0 {
				n = n[j+1:]
			}
			if n == pkName {
				pos = i
				break
			}
		}
		if pos < 0 {
			return full
		}
	} else {
		pos = pkIdx
	}
	var lo, hi uint64
	found := false
	addID := func(id int64) bool {
		slot, ok := slotOfPrimaryID(id)
		if !ok {
			return false
		}
		if !found {
			lo, hi, found = slot, slot, true
			return true
		}
		if slot < lo {
			lo = slot
		}
		if slot > hi {
			hi = slot
		}
		return true
	}
	if len(in.Rows) > 0 {
		for _, row := range in.Rows {
			if pos < 0 || pos >= len(row) {
				return full
			}
			v, err := evalConst(row[pos], params)
			if err != nil || v == nil {
				return full
			}
			id, ok := asInt(v)
			if !ok || id == 0 {
				return full
			}
			if !addID(id) {
				return full
			}
		}
	} else if len(in.SetAssignments) > 0 {
		matched := false
		for _, a := range in.SetAssignments {
			n := strings.ToLower(strings.TrimSpace(a.Column))
			if j := strings.LastIndexByte(n, '.'); j >= 0 {
				n = n[j+1:]
			}
			if n != pkName {
				continue
			}
			v, err := evalConst(a.Expr, params)
			if err != nil || v == nil {
				return full
			}
			id, ok := asInt(v)
			if !ok || id == 0 {
				return full
			}
			if !addID(id) {
				return full
			}
			matched = true
		}
		if !matched {
			return full
		}
	} else {
		return full
	}
	if !found {
		return full
	}
	return slotRange{lo: lo, hi: hi}
}

// predicateGapRange extracts a primary-key slot range from simple conjunctive
// range predicates in WHERE. The bool result is false when the predicate is
// provably unsatisfiable. Unknown/non-rowid predicates fall back to full range.
func (db *DB) predicateGapRange(tbl string, where query.Expr, params []any) (slotRange, bool) {
	full := fullSlotRange()
	if where == nil {
		return full, true
	}
	t := db.tableOrNil(tbl)
	if t == nil || t.Schema == nil {
		return full, true
	}
	s := t.Schema
	if s.PKMode != "rowid" || s.PrimaryKey == "" {
		return full, true
	}
	pkName := strings.ToLower(s.PrimaryKey)
	var lo, hi uint64 = 0, ^uint64(0)
	found := false
	apply := func(hasLo bool, l uint64, hasHi bool, h uint64) bool {
		if hasLo {
			found = true
			if l > lo {
				lo = l
			}
		}
		if hasHi {
			found = true
			if h < hi {
				hi = h
			}
		}
		if lo > hi {
			return false
		}
		return true
	}
	isPKCol := func(e query.Expr) bool {
		cr, ok := e.(*query.ColumnRef)
		if !ok {
			return false
		}
		n := strings.ToLower(cr.Name)
		if j := strings.LastIndexByte(n, '.'); j >= 0 {
			n = n[j+1:]
		}
		return n == pkName
	}
	constInt := func(e query.Expr) (int64, bool) {
		v, err := evalConst(e, params)
		if err != nil || v == nil {
			return 0, false
		}
		id, ok := asInt(v)
		return id, ok
	}
	var walk func(e query.Expr) bool
	walk = func(e query.Expr) bool {
		if e == nil {
			return true
		}
		switch x := e.(type) {
		case *query.BinaryExpr:
			op := strings.ToUpper(x.Op)
			if op == "AND" {
				return walk(x.Left) && walk(x.Right)
			}
			var lit query.Expr
			colOnLeft := false
			switch {
			case isPKCol(x.Left) && isConstExpr(x.Right):
				lit, colOnLeft = x.Right, true
			case isPKCol(x.Right) && isConstExpr(x.Left):
				lit, colOnLeft = x.Left, false
			default:
				return true
			}
			id, ok := constInt(lit)
			if !ok {
				return true
			}
			if !colOnLeft {
				switch op {
				case "<":
					op = ">"
				case "<=":
					op = ">="
				case ">":
					op = "<"
				case ">=":
					op = "<="
				}
			}
			switch op {
			case "=":
				slot, ok := slotOfPrimaryID(id)
				if !ok {
					return false
				}
				return apply(true, slot, true, slot)
			case ">=":
				if id <= 1 {
					return true
				}
				slot, _ := slotOfPrimaryID(id)
				return apply(true, slot, false, 0)
			case ">":
				if id < 1 {
					return true
				}
				// id > X  <=>  slot >= X
				return apply(true, uint64(id), false, 0)
			case "<=":
				slot, ok := slotOfPrimaryID(id)
				if !ok {
					return false
				}
				return apply(false, 0, true, slot)
			case "<":
				if id <= 1 {
					return false
				}
				return apply(false, 0, true, uint64(id-2))
			}
			return true
		case *query.BetweenExpr:
			if x.Not || !isPKCol(x.X) {
				return true
			}
			lid, ok1 := constInt(x.Low)
			hid, ok2 := constInt(x.High)
			if !ok1 || !ok2 {
				return true
			}
			ls, lsok := slotOfPrimaryID(lid)
			hs, hsok := slotOfPrimaryID(hid)
			if !lsok && !hsok {
				return false
			}
			hasLo, hasHi := lsok, hsok
			if !lsok {
				ls = 0
			}
			if !hsok {
				hs = 0
			}
			if hasLo && hasHi && ls > hs {
				return false
			}
			return apply(hasLo, ls, hasHi, hs)
		case *query.InExpr:
			if x.Not || x.Query != nil || !isPKCol(x.X) || len(x.List) == 0 {
				return true
			}
			var minS, maxS uint64
			any := false
			for _, it := range x.List {
				id, ok := constInt(it)
				if !ok {
					return true
				}
				slot, ok := slotOfPrimaryID(id)
				if !ok {
					continue
				}
				if !any {
					minS, maxS, any = slot, slot, true
				} else {
					if slot < minS {
						minS = slot
					}
					if slot > maxS {
						maxS = slot
					}
				}
			}
			if !any {
				return false
			}
			return apply(true, minS, true, maxS)
		}
		return true
	}
	if !walk(where) {
		return slotRange{}, false
	}
	if !found {
		return full, true
	}
	return slotRange{lo: lo, hi: hi}, true
}

var reSetTxIsolation = regexp.MustCompile(`(?is)^\s*set\s+(?:(session|local|global)\s+)?transaction\s+isolation\s+level\s+(.+?)\s*;?\s*$`)
var reSetTxAccessMode = regexp.MustCompile(`(?is)^\s*set\s+(?:(session|local|global)\s+)?transaction(?:\s+read\s+(?:only|write))?\s*;?\s*$`)

// execSetTransactionSQL handles SET [SESSION|GLOBAL] TRANSACTION ISOLATION
// LEVEL ... statements, which the parser accepts as generic SET statements.
func (db *DB) execSetTransactionSQL(sql string) (bool, error) {
	if m := reSetTxIsolation.FindStringSubmatch(sql); m != nil {
		scope := strings.ToLower(m[1])
		level := strings.TrimSpace(m[2])
		if i := strings.IndexByte(level, ','); i >= 0 {
			level = strings.TrimSpace(level[:i])
		}
		canon, ok := normalizeIsolationLevel(level)
		if !ok {
			return true, &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Variable 'transaction_isolation' can't be set to the value of '%s'", level)}
		}
		switch scope {
		case "":
			if db.txActive {
				return true, &mysqlDiagnosticError{code: 1568, state: "25001", message: "Transaction characteristics can't be changed while a transaction is in progress"}
			}
			db.txIsolation = canon
		case "session", "local":
			if err := db.setServerVarSQL("session", "transaction_isolation", canon); err != nil {
				return true, err
			}
		case "global":
			if err := db.setServerVarSQL("global", "transaction_isolation", canon); err != nil {
				return true, err
			}
		}
		return true, nil
	}
	if reSetTxAccessMode.MatchString(sql) {
		return true, nil
	}
	return false, nil
}

// serializableScanGapLock acquires a shared gap lock over the primary-key
// range scanned by a SERIALIZABLE transaction, preventing concurrent inserts
// into the scanned range (phantom protection).
func (db *DB) serializableScanGapLock(plan *Plan, params []any) error {
	if db == nil || !db.txActive || plan == nil {
		return nil
	}
	if db.effectiveIsolation() != "SERIALIZABLE" {
		return nil
	}
	t := plan.Table
	if t == nil || t.Schema == nil || t.snapshotBase != nil {
		return nil
	}
	r := fullSlotRange()
	switch plan.Kind {
	case planPointRowid:
		if plan.PKExpr != nil {
			if v, err := evalConst(plan.PKExpr, params); err == nil {
				if id, ok := asInt(v); ok {
					if slot, ok := slotOfPrimaryID(id); ok {
						r = slotRange{lo: slot, hi: slot}
					}
				}
			}
		}
	default:
		if plan.Where != nil {
			pr, valid := db.predicateGapRange(t.Schema.Name, plan.Where, params)
			if !valid {
				return nil
			}
			r = pr
		}
	}
	return db.acquireGapLockRangeOnIndex(t.Schema.Name, "PRIMARY", r.lo, r.hi, gapModeS)
}

// serializableQueryGapLock acquires shared range gap locks for every base
// table read by a SERIALIZABLE query, using simple primary-key range
// predicates when available and the full table range otherwise.
func (db *DB) serializableQueryGapLock(st *query.Statement, params []any) error {
	if db == nil || !db.txActive || st == nil || st.Select == nil {
		return nil
	}
	if db.effectiveIsolation() != "SERIALIZABLE" {
		return nil
	}
	switch st.Kind {
	case "select", "with_select", "values":
	default:
		return nil
	}
	set := map[string]bool{}
	if !db.collectTablesInSelect(st.Select, map[string]bool{}, set) {
		return nil
	}
	if len(set) == 0 {
		return nil
	}
	names := make([]string, 0, len(set))
	for name := range set {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		t := db.tableOrNil(name)
		if t == nil || t.Schema == nil || t.snapshotBase != nil {
			continue
		}
		r := fullSlotRange()
		if len(names) == 1 {
			pr, valid := db.predicateGapRange(name, st.Select.Where, params)
			if !valid {
				continue
			}
			r = pr
		}
		if err := db.acquireGapLockRangeOnIndex(name, "PRIMARY", r.lo, r.hi, gapModeS); err != nil {
			return err
		}
	}
	return nil
}
