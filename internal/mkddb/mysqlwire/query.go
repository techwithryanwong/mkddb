package mysqlwire

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb"
	"world.local/playground/internal/mkddb/query"
)

func isShowWarningsOrCount(sql string) bool {
	low := strings.ToLower(strings.TrimSpace(sql))
	return strings.HasPrefix(low, "show warnings") || strings.HasPrefix(low, "show errors") ||
		(strings.HasPrefix(low, "show count") && (strings.Contains(low, "warnings") || strings.Contains(low, "errors")))
}

func wireIsQueryKind(kind string) bool {
	switch kind {
	case "select", "with_select", "values", "explain", "explain_other", "show", "describe", "desc", "vexplain":
		return true
	}
	return false
}

func wireIsTxStatementKind(kind string) bool {
	return kind == "transaction" || kind == "savepoint" || kind == "release"
}

func (sess *session) handleQuery(seq byte, raw string) error {
	if sess.clientCaps&capMultiStatements != 0 {
		parts := splitMultiStatements(raw)
		if len(parts) > 1 {
			cur := seq
			for i, part := range parts {
				sess.moreResults = i < len(parts)-1
				if err := sess.handleQuerySingle(&cur, part); err != nil {
					sess.moreResults = false
					return err
				}
			}
			sess.moreResults = false
			return nil
		}
	}
	sess.moreResults = false
	return sess.handleQuerySingle(&seq, raw)
}

func (sess *session) handleQuerySingle(seq *byte, raw string) error {
	sql := strings.TrimSpace(raw)
	for strings.HasSuffix(sql, ";") {
		sql = strings.TrimSpace(strings.TrimSuffix(sql, ";"))
	}
	if sql == "" {
		return sess.sqlError(seq, 1065, "42000", "Query was empty")
	}
	sess.currentSQL = sql
	st, err := sess.db.ParseCached(sql)
	if err != nil {
		return sess.sqlError(seq, 1064, "42000", canonicalSyntaxErrorMessage(err, sql))
	}
	if err := sess.db.AuthorizeStatement(sess.user, sess.currentRole, st, sql); err != nil {
		return sess.writeMappedError(seq, err)
	}
	if st.Kind == "show" && strings.Contains(strings.ToLower(sql), "grants") {
		return sess.handleShow(seq, sql)
	}
	if wireIsTxStatementKind(st.Kind) {
		return sess.handleTransactionCommand(seq, sql, st)
	}
	if st.Kind == "show" && isShowWarningsOrCount(sql) {
		return sess.executeQueryCommand(seq, sql, st)
	}
	if st.Kind == "xa" && strings.Contains(strings.ToUpper(sql), "RECOVER") {
		qctx, cancel := sess.queryContext()
		defer cancel()
		rs, err := sess.db.QueryStatementContext(qctx, st, sql)
		if err != nil {
			return sess.writeQueryError(seq, qctx, err)
		}
		return sess.writeTextResultSet(seq, rs.Columns, rs.Rows)
	}
	hasInto := st.Select != nil && st.Select.Into != nil
	hasUserVars := strings.Contains(sql, "@") || strings.Contains(strings.ToLower(sql), "mysql_query_attribute_string")
	if st.Kind == "explain" {
		// EXPLAIN only renders plan metadata and never reads table rows; skip
		// creating an MVCC snapshot view for it.
		return sess.executeQueryCommand(seq, sql, st)
	}
	if !sess.txOwner && wireIsQueryKind(st.Kind) && !hasInto && !hasUserVars {
		return sess.executeSnapshotQueryCommand(seq, sql, st)
	}
	return sess.executeQueryCommand(seq, sql, st)
}

// executeSnapshotQueryCommand runs a read-only query against an MVCC snapshot
// of the latest committed version. It holds the DB read lock while the snapshot
// is alive (protecting table mappings/DDL), but bypasses the exclusive
// transaction gate so other connections can read consistent committed state
// while an explicit transaction is open.
func (sess *session) executeSnapshotQueryCommand(seq *byte, sql string, st *query.Statement) error {
	if st.Kind == "select" || st.Kind == "with_select" || st.Kind == "values" {
		if st.Select != nil && !st.Select.SelectsValues() {
			if handled, err := sess.handleTrivialSelect(seq, st.Select); handled {
				if strings.Contains(strings.ToLower(sql), "warning_count") || strings.Contains(strings.ToLower(sql), "error_count") {
					if err == nil {
						sess.db.ClearSessionWarnings()
					}
				}
				return err
			}
		}
	}
	qctx, cancel := sess.queryContext()
	defer cancel()
	if st.Kind == "select" && (st.Select == nil || st.Select.Into == nil) {
		if handled, serr := sess.streamSnapshotTextSelect(seq, qctx, st, sql); handled {
			return serr
		}
	}
	rs, err := sess.db.SnapshotQueryCurrent(qctx, st, sql)
	if err != nil {
		return sess.writeQueryError(seq, qctx, err)
	}
	return sess.writeTextResultSetMeta(seq, rs.Columns, rs.Rows, rs.ColMeta)
}

func (sess *session) handleTransactionCommand(seq *byte, sql string, st *query.Statement) error {
	up := strings.ToUpper(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(sql), ";")))
	isBegin := strings.HasPrefix(up, "BEGIN") || strings.HasPrefix(up, "START TRANSACTION")
	isEnd := up == "COMMIT" || up == "COMMIT WORK" || (strings.HasPrefix(up, "ROLLBACK") && !strings.HasPrefix(up, "ROLLBACK TO"))
	// Each connection owns its transaction state (per-session DB view), so
	// explicit transactions on different connections run concurrently without
	// a global transaction gate.
	if isBegin && !sess.txOwner {
		sess.txOwner = true
	}
	res, err := sess.db.ExecStatement(st, sql)
	if err != nil {
		if isBegin && sess.txOwner {
			sess.cleanupTransaction()
		} else if isEnd && sess.txOwner {
			sess.cleanupTransaction()
		}
		return sess.writeMappedError(seq, err)
	}
	if isEnd && sess.txOwner {
		sess.txOwner = false
	}
	return sess.writeOKSeq(seq, affectedNonNeg(sess.resultAffectedRows(res)), lastIDNonNeg(res.LastInsertID))
}

func affectedNonNeg(v int64) uint64 {
	if v < 0 {
		return 0
	}
	return uint64(v)
}

func lastIDNonNeg(v int64) uint64 {
	if v < 0 {
		return 0
	}
	return uint64(v)
}

func (sess *session) queryContext() (context.Context, context.CancelFunc) {
	ctx := &wireDeadlineCtx{done: make(chan struct{})}
	if d := sess.srv.queryTimeout(); d > 0 {
		if sess.srv.clockNs.Load() == 0 {
			sess.srv.startClock()
		}
		// Arm and check from the server's cached atomic clock: time.Now() is
		// expensive in constrained/virtualized environments and would otherwise
		// be paid per query and inside scan-loop cancellation checks.
		now := sess.srv.clockNs.Load()
		if d < 5*time.Millisecond {
			ctx.deadlineNano = now - 1
		} else {
			ctx.deadlineNano = now + int64(d)
		}
		ctx.clock = &sess.srv.clockNs
	}
	sess.activeQuery.Store(ctx)
	if sess.connClosed.Load() {
		ctx.cancel()
	}
	cancel := func() {
		ctx.cancel()
		sess.activeQuery.CompareAndSwap(ctx, nil)
	}
	return ctx, cancel
}

func (sess *session) writeMappedError(seq *byte, err error) error {
	code, state, msg := wireErrorDetails(err, sess.currentDB, sess.currentSQL)
	if code == 3024 {
		return sess.sqlError(seq, 3024, "HY000", "Query execution was interrupted, maximum statement execution time exceeded")
	}
	return sess.sqlError(seq, code, state, msg)
}

func (sess *session) writeQueryError(seq *byte, qctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) || (qctx != nil && errors.Is(qctx.Err(), context.DeadlineExceeded)) {
		return sess.sqlError(seq, 3024, "HY000", "Query execution was interrupted, maximum statement execution time exceeded")
	}
	return sess.writeMappedError(seq, err)
}

func (sess *session) streamTextSelect(seq *byte, qctx context.Context, st *query.Statement, sql string) (bool, error) {
	if st.Select == nil || st.Select.CountStar {
		return false, nil
	}
	lim := sess.srv.maxResultRowsLimit()
	emitted := int64(0)
	var rowMeta []mkddb.ColumnMeta
	handled, err := sess.db.StreamSelectContextMeta(qctx, st, sql, nil,
		func(names []string, meta []mkddb.ColumnMeta) error {
			rowMeta = meta
			return sess.writeTextResultHeaderMeta(seq, names, meta)
		},
		func(row []any) error {
			emitted++
			if lim > 0 && emitted > lim {
				return fmt.Errorf("result set exceeds max_result_rows (%d)", lim)
			}
			sess.rowBuf = appendTextRowWithMeta(sess.rowBuf[:0], row, rowMeta)
			if err := sess.pc.writePacket(*seq, sess.rowBuf); err != nil {
				return err
			}
			*seq++
			return nil
		})
	if !handled {
		return false, nil
	}
	if err != nil {
		return true, sess.writeQueryError(seq, qctx, err)
	}
	if err := sess.pc.writePacket(*seq, sess.eofOrOK(sess.responseStatus(), sess.warningCount())); err != nil {
		return true, err
	}
	*seq++
	return true, sess.pc.flush()
}

func (sess *session) streamSnapshotTextSelect(seq *byte, qctx context.Context, st *query.Statement, sql string) (bool, error) {
	lim := sess.srv.maxResultRowsLimit()
	emitted := int64(0)
	var rowMeta []mkddb.ColumnMeta
	handled, err := sess.db.StreamSnapshotQueryCurrentMeta(qctx, st, sql, nil,
		func(names []string, meta []mkddb.ColumnMeta) error {
			rowMeta = meta
			return sess.writeTextResultHeaderMeta(seq, names, meta)
		},
		func(row []any) error {
			emitted++
			if lim > 0 && emitted > lim {
				return fmt.Errorf("result set exceeds max_result_rows (%d)", lim)
			}
			sess.rowBuf = appendTextRowWithMeta(sess.rowBuf[:0], row, rowMeta)
			if err := sess.pc.writePacket(*seq, sess.rowBuf); err != nil {
				return err
			}
			*seq++
			return nil
		})
	if !handled {
		return false, nil
	}
	if err != nil {
		return true, sess.writeQueryError(seq, qctx, err)
	}
	if err := sess.pc.writePacket(*seq, sess.eofOrOK(sess.responseStatus(), sess.warningCount())); err != nil {
		return true, err
	}
	*seq++
	return true, sess.pc.flush()
}

func (sess *session) executeQueryCommand(seq *byte, sql string, st *query.Statement) error {
	if wireIsQueryKind(st.Kind) {
		if st.Kind == "select" || st.Kind == "with_select" || st.Kind == "values" {
			if st.Select != nil && !st.Select.SelectsValues() {
				if handled, err := sess.handleTrivialSelect(seq, st.Select); handled {
					if strings.Contains(strings.ToLower(sql), "warning_count") || strings.Contains(strings.ToLower(sql), "error_count") {
						if err == nil {
							sess.db.ClearSessionWarnings()
						}
					}
					return err
				}
			}
		}
		qctx, cancel := sess.queryContext()
		defer cancel()
		if st.Kind == "select" && (st.Select == nil || st.Select.Into == nil) {
			handled, serr := sess.streamTextSelect(seq, qctx, st, sql)
			if handled {
				return serr
			}
		}
		rs, err := sess.db.QueryStatementContext(qctx, st, sql)
		if err != nil {
			return sess.writeQueryError(seq, qctx, err)
		}
		if len(rs.Columns) == 0 && len(rs.Rows) == 0 {
			return sess.writeOKSeq(seq, 0, 0)
		}
		return sess.writeTextResultSetMeta(seq, rs.Columns, rs.Rows, rs.ColMeta)
	}
	if st.Kind == "load" && isLoadDataLocalSQL(sql) {
		return sess.handleLoadDataLocal(seq, sql)
	}
	res, err := sess.db.ExecStatement(st, sql)
	if err != nil {
		return sess.writeMappedError(seq, err)
	}
	if st.Kind == "execute" {
		if rs := sess.db.TakePreparedQueryResult(); rs != nil {
			return sess.writeTextResultSetMeta(seq, rs.Columns, rs.Rows, rs.ColMeta)
		}
	}
	switch st.Kind {
	case "set":
		sess.applySet(sql)
	case "use":
		if name := cleanIdentifier(extractAfterKeyword(sql, "USE")); name != "" {
			sess.currentDB = name
			if sess.db != nil {
				sess.db.SetCurrentDatabase(name)
			}
		}
	case "transaction", "savepoint", "release":
		sess.applyTransaction(sql)
	}
	return sess.writeOKSeq(seq, affectedNonNeg(sess.resultAffectedRows(res)), lastIDNonNeg(res.LastInsertID))
}

func setAssignmentValue(lowSQL, sql, key string) (string, bool) {
	idx := strings.Index(lowSQL, strings.ToLower(key))
	if idx < 0 {
		return "", false
	}
	rest := sql[idx+len(key):]
	eq := strings.Index(rest, "=")
	if eq < 0 {
		return "", false
	}
	val := strings.TrimSpace(rest[eq+1:])
	val = strings.TrimSpace(strings.TrimSuffix(val, ";"))
	val = strings.Trim(val, "'\"")
	return val, true
}

func parseSwitchBool(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "on", "1", "true", "yes":
		return true
	}
	return false
}

func (sess *session) applySet(sql string) {
	// Track a small subset of user variables (@name = literal) for compatibility.
	up := strings.ToUpper(strings.TrimSpace(sql))
	if !strings.HasPrefix(up, "SET ") {
		return
	}
	lowSet := strings.ToLower(strings.TrimSpace(sql))
	if v, ok := setAssignmentValue(lowSet, sql, "session_track_schema"); ok {
		sess.trackSchema = parseSwitchBool(v)
		sess.db.SetSessionVariable("session_track_schema", boolONOFF(sess.trackSchema))
	}
	if v, ok := setAssignmentValue(lowSet, sql, "session_track_state_change"); ok {
		sess.trackState = parseSwitchBool(v)
		sess.db.SetSessionVariable("session_track_state_change", boolONOFF(sess.trackState))
	}
	if v, ok := setAssignmentValue(lowSet, sql, "session_track_system_variables"); ok {
		sess.trackSysRaw = v
		sess.lastTracked = map[string]string{}
		sess.db.SetSessionVariable("session_track_system_variables", v)
	}
	if v, ok := setAssignmentValue(lowSet, sql, "session_track_transaction_info"); ok {
		sess.trackInfo = strings.ToUpper(strings.TrimSpace(v))
		sess.db.SetSessionVariable("session_track_transaction_info", sess.trackInfo)
	}
	if v, ok := setAssignmentValue(lowSet, sql, "session_track_gtids"); ok {
		sess.trackGTIDs = strings.ToUpper(strings.TrimSpace(v))
		sess.db.SetSessionVariable("session_track_gtids", sess.trackGTIDs)
	}
	if strings.Contains(lowSet, "sql_mode") {
		if i := strings.Index(lowSet, "="); i >= 0 {
			val := strings.TrimSpace(sql[i+1:])
			val = strings.TrimSpace(strings.TrimSuffix(val, ";"))
			val = strings.Trim(val, "'\"")
			sess.db.SetSQLMode(val)
		}
	}
	if strings.Contains(lowSet, "collation_connection") || strings.Contains(lowSet, "collation_server") {
		if i := strings.Index(lowSet, "="); i >= 0 {
			val := strings.TrimSpace(sql[i+1:])
			val = strings.TrimSpace(strings.TrimSuffix(val, ";"))
			val = strings.Trim(val, "'\"")
			sess.db.SetCollation(val)
		}
	}
	if strings.HasPrefix(lowSet, "set role") {
		rest := strings.TrimSpace(sql[len("set role"):])
		switch strings.ToUpper(strings.TrimSpace(rest)) {
		case "NONE", "":
			sess.currentRole = "NONE"
		case "ALL", "DEFAULT":
			sess.currentRole = "ALL"
		default:
			sess.currentRole = strings.TrimSpace(rest)
		}
		if sess.db != nil {
			sess.db.SetSessionRole(sess.currentRole)
		}
	}
	if strings.HasPrefix(lowSet, "set default role") {
		sess.currentRole = ""
		if sess.db != nil {
			sess.db.SetSessionRole("")
		}
	}
	// autocommit handling
	if v, ok := setAssignmentValue(lowSet, sql, "autocommit"); ok {
		if parseSwitchBool(v) {
			sess.status |= serverStatusAutocommit
		} else {
			sess.status &^= serverStatusAutocommit
		}
	}
}

func (sess *session) applyTransaction(sql string) {
	up := strings.ToUpper(strings.TrimSpace(sql))
	switch {
	case strings.HasPrefix(up, "START TRANSACTION"), strings.HasPrefix(up, "BEGIN"), strings.HasPrefix(up, "COMMIT"), strings.HasPrefix(up, "ROLLBACK"):
		sess.status |= serverStatusAutocommit // keep autocommit status stable for single-connection clients
	}
}

// ---- trivial SELECT (no FROM / FROM DUAL) for drivers and handshake queries ----

func (sess *session) handleTrivialSelect(seq *byte, sel *query.Select) (bool, error) {
	names, rows, ok := sess.evalTrivialSelect(sel)
	if !ok {
		return false, nil
	}
	if err := sess.writeTextResultSet(seq, names, rows); err != nil {
		return true, err
	}
	return true, nil
}

func (sess *session) evalTrivialSelect(sel *query.Select) ([]string, [][]any, bool) {
	if sel == nil {
		return nil, nil, false
	}
	for _, m := range sel.Modifiers {
		if m != "ALL" {
			return nil, nil, false
		}
	}
	if sel.With != nil || len(sel.Unions) > 0 || len(sel.GroupBy) > 0 || sel.Having != nil ||
		len(sel.Window) > 0 || sel.Lock != "" || len(sel.OrderBy) > 0 || sel.Into != nil {
		return nil, nil, false
	}
	if sel.Where != nil || sel.Star || sel.CountStar {
		return nil, nil, false
	}
	fromOK := sel.NoFrom
	if tn, ok := sel.From.(*query.TableName); ok && !tn.HasAlias && len(tn.Qualifiers) == 0 &&
		len(tn.Partitions) == 0 && !tn.IndexHints && !tn.VindexHints && strings.EqualFold(tn.Name, "dual") {
		fromOK = true
	}
	if !fromOK {
		return nil, nil, false
	}
	if len(sel.Items) == 0 {
		return nil, nil, false
	}
	row := make([]any, 0, len(sel.Items))
	names := make([]string, 0, len(sel.Items))
	for _, it := range sel.Items {
		if it.Star || it.Expr == nil {
			return nil, nil, false
		}
		v, ok := sess.evalWireExpr(it.Expr)
		if !ok {
			return nil, nil, false
		}
		row = append(row, v)
		names = append(names, wireItemName(it))
	}
	rows := [][]any{row}
	if sel.Offset != nil && *sel.Offset > 0 {
		rows = nil
	}
	if sel.Limit != nil {
		limit := *sel.Limit
		if limit < 0 {
			limit = 0
		}
		if limit < int64(len(rows)) {
			rows = rows[:limit]
		}
	}
	return names, rows, true
}

func wireItemName(it query.SelectItem) string {
	if it.HasAlias {
		return it.Alias
	}
	switch x := it.Expr.(type) {
	case *query.VariableExpr:
		if x.Kind == "system" {
			return "@@" + x.Name
		}
		return "@" + x.Name
	case *query.FuncCall:
		return strings.ToUpper(x.Name) + "()"
	case *query.ColumnRef:
		return x.Name
	case *query.Literal:
		if x.Value == nil {
			return "NULL"
		}
		return fmt.Sprint(x.Value)
	}
	return "?"
}

func (sess *session) evalWireExpr(e query.Expr) (any, bool) {
	switch x := e.(type) {
	case *query.Literal:
		return x.Value, true
	case *query.Placeholder:
		if x.Index >= 0 && x.Index < len(sess.bindParams) {
			return sess.bindParams[x.Index], true
		}
		return nil, false
	case *query.VariableExpr:
		switch x.Kind {
		case "system":
			if sessionOnlyGlobalSystemVar(x.Name) {
				// Let the engine evaluator produce MySQL error 1238 for
				// referencing a session-only variable with @@global.
				return nil, false
			}
			return sess.systemVar(x.Name), true
		case "user":
			if sess.db != nil {
				if v, ok := sess.db.UserVar(x.Name); ok {
					return v, true
				}
			}
			v, ok := sess.userVars[strings.ToLower(x.Name)]
			if !ok {
				return nil, true
			}
			return v, true
		}
		return nil, false
	case *query.IsNullExpr:
		v, ok := sess.evalWireExpr(x.X)
		if !ok {
			return nil, false
		}
		var b bool
		switch x.What {
		case "", "NULL":
			b = v == nil
		case "TRUE":
			b = truthyWire(v)
		case "FALSE":
			b = !truthyWire(v) && v != nil
		default:
			b = false
		}
		if x.Not {
			b = !b
		}
		return b, true
	case *query.UnaryExpr:
		v, ok := sess.evalWireExpr(x.X)
		if !ok {
			return nil, false
		}
		switch x.Op {
		case "+":
			return v, true
		case "-":
			switch n := v.(type) {
			case int64:
				return -n, true
			case float64:
				return -n, true
			}
			return nil, false
		case "NOT":
			return !truthyWire(v), true
		}
		return nil, false
	case *query.FuncCall:
		return sess.evalWireFunc(x)
	case *query.BinaryExpr:
		lv, ok := sess.evalWireExpr(x.Left)
		if !ok {
			return nil, false
		}
		rv, ok := sess.evalWireExpr(x.Right)
		if !ok {
			return nil, false
		}
		return evalWireBinary(x.Op, lv, rv)
	}
	return nil, false
}

func truthyWire(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case int64:
		return x != 0
	case float64:
		return x != 0
	case string:
		return x != "" && x != "0"
	}
	return false
}

func toWireInt(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case uint64:
		if x <= 1<<63-1 {
			return int64(x), true
		}
	case float64:
		if float64(int64(x)) == x {
			return int64(x), true
		}
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		if err == nil {
			return n, true
		}
	}
	return 0, false
}

func toWireFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int64:
		return float64(x), true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		if err == nil {
			return f, true
		}
	}
	return 0, false
}

func evalWireBinary(op string, l, r any) (any, bool) {
	if l == nil || r == nil {
		return nil, true
	}
	if li, ok1 := toWireInt(l); ok1 {
		if ri, ok2 := toWireInt(r); ok2 {
			switch op {
			case "+":
				return li + ri, true
			case "-":
				return li - ri, true
			case "*":
				return li * ri, true
			case "/":
				if ri == 0 {
					return nil, true
				}
				return float64(li) / float64(ri), true
			case "%":
				if ri == 0 {
					return nil, true
				}
				return li % ri, true
			case "=":
				return li == ri, true
			case "!=":
				return li != ri, true
			case "<":
				return li < ri, true
			case "<=":
				return li <= ri, true
			case ">":
				return li > ri, true
			case ">=":
				return li >= ri, true
			}
		}
	}
	if lf, ok1 := toWireFloat(l); ok1 {
		if rf, ok2 := toWireFloat(r); ok2 {
			switch op {
			case "+":
				return lf + rf, true
			case "-":
				return lf - rf, true
			case "*":
				return lf * rf, true
			case "/":
				if rf == 0 {
					return nil, true
				}
				return lf / rf, true
			case "=":
				return lf == rf, true
			case "!=":
				return lf != rf, true
			case "<":
				return lf < rf, true
			case "<=":
				return lf <= rf, true
			case ">":
				return lf > rf, true
			case ">=":
				return lf >= rf, true
			}
		}
	}
	ls, ok1 := l.(string)
	rs, ok2 := r.(string)
	if ok1 && ok2 {
		switch op {
		case "=":
			return ls == rs, true
		case "!=":
			return ls != rs, true
		case "<":
			return ls < rs, true
		case "<=":
			return ls <= rs, true
		case ">":
			return ls > rs, true
		case ">=":
			return ls >= rs, true
		}
	}
	return nil, false
}

func (sess *session) evalWireFunc(fc *query.FuncCall) (any, bool) {
	if fc.Over != nil || fc.Distinct || fc.Star || len(fc.OrderBy) > 0 || fc.Limit != nil ||
		fc.Separator != "" || fc.UsingCharset != "" || len(fc.Qualifiers) > 0 {
		return nil, false
	}
	name := strings.ToUpper(fc.Name)
	args := make([]any, len(fc.Args))
	for i, a := range fc.Args {
		v, ok := sess.evalWireExpr(a)
		if !ok {
			return nil, false
		}
		args[i] = v
	}
	switch name {
	case "VERSION":
		return sess.srv.serverVersion, true
	case "DATABASE", "SCHEMA":
		if sess.currentDB == "" {
			return nil, true
		}
		return sess.currentDB, true
	case "CURRENT_USER", "USER", "SESSION_USER", "SYSTEM_USER":
		return sess.user + "@localhost", true
	case "CONNECTION_ID":
		return int64(sess.connID), true
	case "LAST_INSERT_ID":
		return int64(0), true
	case "NOW", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP", "SYSDATE":
		loc := time.UTC
		if sess.db != nil {
			loc = sess.db.SessionLocation()
		}
		return time.Now().In(loc).Format("2006-01-02 15:04:05"), true
	case "CURRENT_DATE", "CURDATE":
		loc := time.UTC
		if sess.db != nil {
			loc = sess.db.SessionLocation()
		}
		return time.Now().In(loc).Format("2006-01-02"), true
	case "CURRENT_TIME", "CURTIME":
		loc := time.UTC
		if sess.db != nil {
			loc = sess.db.SessionLocation()
		}
		return time.Now().In(loc).Format("15:04:05"), true
	case "UTC_DATE":
		return time.Now().UTC().Format("2006-01-02"), true
	case "UTC_TIME":
		return time.Now().UTC().Format("15:04:05"), true
	case "UTC_TIMESTAMP":
		return time.Now().UTC().Format("2006-01-02 15:04:05"), true
	case "COALESCE", "IFNULL":
		for _, a := range args {
			if a != nil {
				return a, true
			}
		}
		return nil, true
	case "IF":
		if len(args) != 3 {
			return nil, false
		}
		if truthyWire(args[0]) {
			return args[1], true
		}
		return args[2], true
	case "ABS":
		if len(args) == 1 {
			if i, ok := toWireInt(args[0]); ok {
				if i < 0 {
					return -i, true
				}
				return i, true
			}
			if f, ok := toWireFloat(args[0]); ok {
				if f < 0 {
					return -f, true
				}
				return f, true
			}
		}
	}
	return nil, false
}

func sessionOnlyGlobalSystemVar(rawName string) bool {
	n := strings.ToLower(strings.TrimSpace(rawName))
	n = strings.TrimPrefix(n, "@@")
	for _, p := range []string{"global.", "persist.", "persist_only."} {
		if strings.HasPrefix(n, p) && strings.TrimPrefix(n, p) == "resultset_metadata" {
			return true
		}
	}
	return false
}

func (sess *session) systemVar(rawName string) any {
	n := strings.ToLower(strings.TrimSpace(rawName))
	n = strings.TrimPrefix(n, "@@")
	for _, p := range []string{"session.", "global.", "local.", "persist_only.", "persist."} {
		if strings.HasPrefix(n, p) {
			n = n[len(p):]
			break
		}
	}
	if sess.db != nil {
		if v, ok := sess.db.SessionVariable(n); ok {
			return v
		}
	}
	vars := sess.serverVariables()
	if v, ok := vars[n]; ok {
		return v
	}
	return nil
}

func boolONOFF(v bool) string {
	if v {
		return "ON"
	}
	return "OFF"
}

func (sess *session) serverVariables() map[string]string {
	auto := "ON"
	if sess.status&serverStatusAutocommit == 0 {
		auto = "OFF"
	}
	vars := map[string]string{
		"version":                        sess.srv.serverVersion,
		"version_comment":                "mkddb MySQL-compatible wire server",
		"version_compile_os":             runtime.GOOS,
		"version_compile_machine":        runtime.GOARCH,
		"protocol_version":               "10",
		"max_allowed_packet":             "67108864",
		"net_buffer_length":              "16384",
		"character_set_server":           "utf8mb4",
		"character_set_database":         "utf8mb4",
		"character_set_client":           "utf8mb4",
		"character_set_connection":       "utf8mb4",
		"character_set_results":          "utf8mb4",
		"collation_server":               "utf8mb4_general_ci",
		"collation_database":             "utf8mb4_general_ci",
		"collation_connection":           sess.db.Collation(),
		"lower_case_table_names":         "1",
		"sql_mode":                       sess.db.SQLMode(),
		"autocommit":                     auto,
		"transaction_isolation":          "REPEATABLE-READ",
		"tx_isolation":                   "REPEATABLE-READ",
		"transaction_read_only":          "OFF",
		"time_zone":                      "SYSTEM",
		"system_time_zone":               "UTC",
		"license":                        "MIT",
		"init_connect":                   "",
		"interactive_timeout":            "28800",
		"wait_timeout":                   "28800",
		"net_read_timeout":               "30",
		"net_write_timeout":              "60",
		"query_cache_type":               "OFF",
		"query_cache_size":               "0",
		"have_ssl":                       "DISABLED",
		"have_openssl":                   "DISABLED",
		"default_storage_engine":         "mkddb",
		"default_tmp_storage_engine":     "mkddb",
		"sql_auto_is_null":               "0",
		"sql_select_limit":               "18446744073709551615",
		"session_track_gtids":            "OFF",
		"gtid_mode":                      "OFF",
		"local_infile":                   boolONOFF(sess.srv.localInfileEnabled()),
		"performance_schema":             "ON",
		"group_concat_max_len":           "1024",
		"foreign_key_checks":             "ON",
		"unique_checks":                  "ON",
		"session_track_schema":           boolONOFF(sess.trackSchema),
		"session_track_state_change":     boolONOFF(sess.trackState),
		"session_track_system_variables": sess.trackSysRaw,
		"session_track_transaction_info": sess.trackInfo,
	}
	if sess.db != nil {
		vars["resultset_metadata"] = sess.resultsetMetadataText()
		if v, ok := sess.db.SessionVariable("optimizer_trace"); ok {
			vars["optimizer_trace"] = fmt.Sprint(v)
		}
		if v, ok := sess.db.SessionVariable("optimizer_trace_max_mem_size"); ok {
			vars["optimizer_trace_max_mem_size"] = fmt.Sprint(v)
		}
	} else {
		vars["resultset_metadata"] = "FULL"
	}
	if sess.srv.tlsConfig != nil {
		vars["have_ssl"] = "YES"
		vars["have_openssl"] = "YES"
	} else if sess.usedTLS {
		vars["have_ssl"] = "YES"
		vars["have_openssl"] = "YES"
	}
	if sess.db != nil {
		keep := map[string]string{}
		for _, k := range []string{"sql_mode", "collation_connection", "character_set_client", "character_set_connection", "character_set_results", "character_set_database", "collation_database", "autocommit"} {
			if v, ok := vars[k]; ok {
				keep[k] = v
			}
		}
		for _, name := range sess.db.AllVariableNames() {
			if v, ok := sess.db.VariableDisplayValue(name); ok {
				vars[strings.ToLower(name)] = v
			}
		}
		for k, v := range keep {
			vars[k] = v
		}
	}
	return vars
}

// ---- SHOW / DESCRIBE ----

var (
	reShowDatabases = regexp.MustCompile(`(?is)^\s*show\s+(?:full\s+|extended\s+)*(?:databases|schemas)\b`)
	reShowTables    = regexp.MustCompile(`(?is)^\s*show\s+(full\s+|extended\s+)*tables\b`)
	reShowColumns   = regexp.MustCompile(`(?is)^\s*show\s+(?:full\s+|extended\s+)*(?:columns|fields)\s+(?:from|in)\s+([^\s]+)`)
	reShowIndex     = regexp.MustCompile(`(?is)^\s*show\s+(?:extended\s+)?(?:index|indexes|keys)\s+(?:from|in)\s+([^\s]+)`)
	reShowCreateTbl = regexp.MustCompile(`(?is)^\s*show\s+create\s+table\s+([^\s]+)`)
	reShowVars      = regexp.MustCompile(`(?is)^\s*show\s+(global\s+|session\s+)?variables\b`)
	reShowStatus    = regexp.MustCompile(`(?is)^\s*show\s+(global\s+|session\s+)?status\b`)
	reShowWarnings  = regexp.MustCompile(`(?is)^\s*show\s+(?:count\(\*\)\s+)?(warnings|errors)\b`)
	reShowEngines   = regexp.MustCompile(`(?is)^\s*show\s+(?:storage\s+)?engines\b`)
	reShowProcess   = regexp.MustCompile(`(?is)^\s*show\s+(?:full\s+)?processlist\b`)
	reShowGrants    = regexp.MustCompile(`(?is)^\s*show\s+grants\b`)
	reShowCollation = regexp.MustCompile(`(?is)^\s*show\s+collation\b`)
	reShowCharset   = regexp.MustCompile(`(?is)^\s*show\s+(?:character\s+set|charset)\b`)
	reShowProfiles  = regexp.MustCompile(`(?is)^\s*show\s+profiles?\b`)
	reShowOpenTabs  = regexp.MustCompile(`(?is)^\s*show\s+open\s+tables\b`)
	reShowTriggers  = regexp.MustCompile(`(?is)^\s*show\s+triggers\b`)
	reShowEvents    = regexp.MustCompile(`(?is)^\s*show\s+events\b`)
)

func (sess *session) handleShow(seq *byte, sql string) error {
	switch {
	case reShowDatabases.MatchString(sql):
		dbName := sess.currentDB
		if dbName == "" {
			dbName = filepath.Base(sess.db.Dir())
		}
		return sess.writeTextResultSet(seq, []string{"Database"}, [][]any{{dbName}})
	case reShowTables.MatchString(sql):
		full := strings.Contains(strings.ToLower(sql), "show full")
		names := sess.db.TableNames()
		colName := "Tables_in_" + sess.currentDB
		cols := []string{colName}
		if full {
			cols = append(cols, "Table_type")
		}
		rows := make([][]any, 0, len(names))
		for _, n := range names {
			row := []any{n}
			if full {
				row = append(row, "BASE TABLE")
			}
			rows = append(rows, row)
		}
		return sess.writeTextResultSet(seq, cols, rows)
	case reShowColumns.MatchString(sql):
		m := reShowColumns.FindStringSubmatch(sql)
		return sess.showColumns(seq, cleanIdentifier(m[1]))
	case reShowIndex.MatchString(sql):
		m := reShowIndex.FindStringSubmatch(sql)
		return sess.showIndexes(seq, cleanIdentifier(m[1]))
	case reShowCreateTbl.MatchString(sql):
		m := reShowCreateTbl.FindStringSubmatch(sql)
		return sess.showCreateTable(seq, cleanIdentifier(m[1]))
	case reShowVars.MatchString(sql):
		return sess.showVariables(seq, sql)
	case reShowStatus.MatchString(sql):
		return sess.showStatus(seq, sql)
	case reShowWarnings.MatchString(sql):
		return sess.writeTextResultSet(seq, []string{"Level", "Code", "Message"}, nil)
	case reShowEngines.MatchString(sql):
		return sess.writeTextResultSet(seq, []string{"Engine", "Support", "Comment", "Transactions", "XA", "Savepoints"},
			[][]any{{"mkddb", "DEFAULT", "mkddb fixed-width engine", "NO", "NO", "NO"}})
	case reShowProcess.MatchString(sql):
		return sess.writeTextResultSet(seq, []string{"Id", "User", "Host", "db", "Command", "Time", "State", "Info"},
			[][]any{{int64(sess.connID), sess.user, "localhost", sess.currentDB, "Query", int64(0), "", sql}})
	case reShowGrants.MatchString(sql):
		target := sess.user
		low := strings.ToLower(sql)
		if i := strings.Index(low, " for "); i >= 0 {
			rest := strings.TrimSpace(sql[i+5:])
			rest = strings.TrimSpace(strings.TrimSuffix(rest, ";"))
			if rest != "" {
				target = cleanIdentifier(rest)
			}
		}
		col := "Grants for " + target + "@localhost"
		rows := sess.db.AuthzGrantsRows(target)
		if len(rows) == 0 {
			rows = []string{"GRANT ALL PRIVILEGES ON *.* TO `" + target + "`@`localhost`"}
		}
		out := make([][]any, 0, len(rows))
		for _, r := range rows {
			out = append(out, []any{r})
		}
		return sess.writeTextResultSet(seq, []string{col}, out)
	case reShowCollation.MatchString(sql):
		return sess.writeTextResultSet(seq, []string{"Collation", "Charset", "Id", "Default", "Compiled", "Sortlen"},
			[][]any{{"utf8mb4_general_ci", "utf8mb4", int64(45), "Yes", "Yes", int64(1)}, {"binary", "binary", int64(63), "", "Yes", int64(1)}})
	case reShowCharset.MatchString(sql):
		return sess.writeTextResultSet(seq, []string{"Charset", "Description", "Default collation", "Maxlen"},
			[][]any{{"utf8mb4", "UTF-8 Unicode", "utf8mb4_general_ci", int64(4)}})
	case reShowProfiles.MatchString(sql):
		return sess.writeTextResultSet(seq, []string{"Query_ID", "Duration", "Query"}, nil)
	case reShowOpenTabs.MatchString(sql):
		return sess.writeTextResultSet(seq, []string{"Database", "Name", "In_use", "Name_locked"}, nil)
	case reShowTriggers.MatchString(sql):
		return sess.writeTextResultSet(seq, []string{"Trigger", "Event", "Table", "Statement", "Timing", "Created", "sql_mode", "Definer", "character_set_client", "collation_connection", "Database Collation"}, nil)
	case reShowEvents.MatchString(sql):
		return sess.writeTextResultSet(seq, []string{"Db", "Name", "Definer", "Time zone", "Type", "Execute at", "Interval value", "Interval field", "Starts", "Ends", "Status", "Originator", "character_set_client", "collation_connection", "Database Collation"}, nil)
	default:
		return sess.sqlError(seq, 1235, "42000", "SHOW form is parsed but not supported by the mkddb wire layer yet")
	}
}

func (sess *session) showColumns(seq *byte, table string) error {
	schema, err := sess.db.TableSchema(table)
	if err != nil {
		return sess.sqlError(seq, 1146, "42S02", fmt.Sprintf("Table '%s.%s' doesn't exist", sess.currentDB, table))
	}
	rows := make([][]any, 0, len(schema.Columns))
	for _, c := range schema.Columns {
		key := ""
		if c.Primary {
			key = "PRI"
		} else if c.Unique {
			key = "UNI"
		}
		nullable := "YES"
		if !c.Nullable {
			nullable = "NO"
		}
		extra := ""
		if c.AutoIncrement {
			extra = "auto_increment"
		}
		rows = append(rows, []any{c.Name, strings.ToLower(c.Type.String()), nullable, key, nil, extra})
	}
	return sess.writeTextResultSet(seq, []string{"Field", "Type", "Null", "Key", "Default", "Extra"}, rows)
}

func (sess *session) showIndexes(seq *byte, table string) error {
	rs, err := sess.db.ShowIndexesResult(table)
	if err != nil {
		return sess.sqlError(seq, 1146, "42S02", fmt.Sprintf("Table '%s.%s' doesn't exist", sess.currentDB, table))
	}
	return sess.writeTextResultSet(seq,
		[]string{"Table", "Non_unique", "Key_name", "Seq_in_index", "Column_name", "Collation", "Cardinality", "Sub_part", "Packed", "Null", "Index_type", "Comment", "Index_comment", "Visible", "Expression"}, rs.Rows)
}

func (sess *session) showCreateTable(seq *byte, table string) error {
	schema, err := sess.db.TableSchema(table)
	if err != nil {
		return sess.sqlError(seq, 1146, "42S02", fmt.Sprintf("Table '%s.%s' doesn't exist", sess.currentDB, table))
	}
	var b strings.Builder
	b.WriteString("CREATE TABLE `" + schema.Name + "` (\n")
	for i, c := range schema.Columns {
		b.WriteString("  `" + c.Name + "` " + c.Type.String())
		if !c.Nullable {
			b.WriteString(" NOT NULL")
		}
		if c.AutoIncrement {
			b.WriteString(" AUTO_INCREMENT")
		}
		if i < len(schema.Columns)-1 || schema.PrimaryKey != "" {
			b.WriteString(",")
		}
		b.WriteString("\n")
	}
	if schema.PrimaryKey != "" {
		b.WriteString("  PRIMARY KEY (`" + schema.PrimaryKey + "`)\n")
	}
	b.WriteString(")")
	return sess.writeTextResultSet(seq, []string{"Table", "Create Table"}, [][]any{{schema.Name, b.String()}})
}

func (sess *session) showVariables(seq *byte, sql string) error {
	vars := sess.serverVariables()
	lowSQL := strings.ToLower(sql)
	if strings.Contains(lowSQL, "global variables") || strings.HasPrefix(strings.TrimSpace(lowSQL), "show global") {
		delete(vars, "resultset_metadata")
	}
	keys := make([]string, 0, len(vars))
	for k := range vars {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	pat := parseLikePattern(sql)
	rows := make([][]any, 0, len(keys))
	for _, k := range keys {
		if pat != "" && !likeMatch(pat, k) {
			continue
		}
		rows = append(rows, []any{k, vars[k]})
	}
	return sess.writeTextResultSet(seq, []string{"Variable_name", "Value"}, rows)
}

func (sess *session) showStatus(seq *byte, sql string) error {
	pat := parseLikePattern(sql)
	rows := sess.db.ShowStatusRows(pat)
	return sess.writeTextResultSet(seq, []string{"Variable_name", "Value"}, rows)
}

func (sess *session) handleDescribe(seq *byte, sql string) error {
	rest := sql
	if i := strings.Index(strings.ToLower(rest), "describe"); i >= 0 {
		rest = rest[i+len("describe"):]
	} else if i := strings.Index(strings.ToLower(rest), "desc"); i >= 0 {
		rest = rest[i+len("desc"):]
	}
	rest = strings.TrimSpace(rest)
	if rest == "" {
		return sess.sqlError(seq, 1064, "42000", "DESCRIBE requires a table name")
	}
	token := rest
	if i := strings.IndexAny(token, " \t\r\n"); i >= 0 {
		token = token[:i]
	}
	return sess.showColumns(seq, cleanIdentifier(token))
}

func parseLikePattern(sql string) string {
	low := strings.ToLower(sql)
	i := strings.Index(low, " like ")
	if i < 0 {
		return ""
	}
	rest := strings.TrimSpace(sql[i+6:])
	if rest == "" {
		return ""
	}
	quote := rest[0]
	if quote != '\'' && quote != '"' {
		return ""
	}
	var b strings.Builder
	for j := 1; j < len(rest); j++ {
		c := rest[j]
		if c == '\\' && j+1 < len(rest) {
			b.WriteByte(rest[j+1])
			j++
			continue
		}
		if c == quote {
			if j+1 < len(rest) && rest[j+1] == quote {
				b.WriteByte(quote)
				j++
				continue
			}
			break
		}
		b.WriteByte(c)
	}
	return b.String()
}

func likeMatch(pattern, s string) bool {
	p := []rune(strings.ToLower(pattern))
	v := []rune(strings.ToLower(s))
	dp := make([][]bool, len(p)+1)
	for i := range dp {
		dp[i] = make([]bool, len(v)+1)
	}
	dp[0][0] = true
	for i := 1; i <= len(p); i++ {
		if p[i-1] == '%' {
			dp[i][0] = dp[i-1][0]
		}
	}
	for i := 1; i <= len(p); i++ {
		for j := 1; j <= len(v); j++ {
			switch p[i-1] {
			case '%':
				dp[i][j] = dp[i-1][j] || dp[i][j-1]
			case '_':
				dp[i][j] = dp[i-1][j-1]
			default:
				dp[i][j] = dp[i-1][j-1] && p[i-1] == v[j-1]
			}
		}
	}
	return dp[len(p)][len(v)]
}

func (sess *session) validDatabaseName(name string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	if n == "" {
		return false
	}
	if strings.EqualFold(n, sess.currentDB) {
		return true
	}
	if n == "mkddb" || n == "information_schema" || n == "performance_schema" || n == "mysql" || n == "sys" {
		return true
	}
	if sess.db != nil && strings.EqualFold(n, filepath.Base(sess.db.Dir())) {
		return true
	}
	return false
}

func sqlWildcardMatch(pattern, s string) bool {
	p := []rune(strings.ToLower(pattern))
	t := []rune(strings.ToLower(s))
	pi, ti := 0, 0
	star, match := -1, 0
	for ti < len(t) {
		if pi < len(p) && (p[pi] == '_' || p[pi] == t[ti]) {
			pi++
			ti++
		} else if pi < len(p) && p[pi] == '%' {
			star = pi
			match = ti
			pi++
		} else if star >= 0 {
			pi = star + 1
			match++
			ti = match
		} else {
			return false
		}
	}
	for pi < len(p) && p[pi] == '%' {
		pi++
	}
	return pi == len(p)
}

func (sess *session) handleFieldList(seq byte, data []byte) error {
	table := string(data)
	wildcard := ""
	if i := strings.IndexByte(table, 0); i >= 0 {
		wildcard = table[i+1:]
		table = table[:i]
	}
	table = cleanIdentifier(table)
	schema, err := sess.db.TableSchema(table)
	if err != nil {
		return sess.writeErrPacket(seq, 1146, "42S02", fmt.Sprintf("Table '%s.%s' doesn't exist", sess.currentDB, table))
	}
	cur := seq
	cols := make([]columnDef, 0, len(schema.Columns))
	for _, c := range schema.Columns {
		cols = append(cols, columnDefFromSchema(c))
	}
	for _, c := range cols {
		if wildcard != "" && !sqlWildcardMatch(wildcard, c.Name) {
			continue
		}
		if err := sess.pc.writePacket(cur, columnDefPacket(c)); err != nil {
			return err
		}
		cur++
	}
	if err := sess.pc.writePacket(cur, sess.eofOrOK(sess.status, sess.warningCount())); err != nil {
		return err
	}
	return sess.pc.flush()
}

func columnDefFromSchema(c mkddb.Column) columnDef {
	return columnDefFromMeta(mkddb.ColumnMeta{
		Name: c.Name, OrgName: c.Name, Type: c.Type, HasType: true, Unsigned: c.Unsigned,
		Collation: c.Collation, Nullable: c.Nullable, Primary: c.Primary, Unique: c.Unique,
	})
}

func extractAfterKeyword(sql, keyword string) string {
	rest := strings.TrimSpace(sql)
	if len(rest) >= len(keyword) && strings.EqualFold(rest[:len(keyword)], keyword) {
		rest = strings.TrimSpace(rest[len(keyword):])
	}
	if rest == "" {
		return ""
	}
	if i := strings.IndexAny(rest, " \t\r\n"); i >= 0 {
		rest = rest[:i]
	}
	return rest
}

func cleanIdentifier(s string) string {
	s = strings.TrimSpace(s)
	s = strings.Trim(s, "`'\"")
	if i := strings.LastIndexByte(s, '.'); i >= 0 {
		s = s[i+1:]
	}
	return strings.Trim(s, "`'\"")
}

// splitMultiStatements splits a COM_QUERY payload on top-level semicolons while
// respecting single/double/backtick quotes and line comments.
func splitMultiStatements(sql string) []string {
	var parts []string
	start := 0
	var quote byte
	lineComment := false
	for i := 0; i < len(sql); i++ {
		c := sql[i]
		if lineComment {
			if c == '\n' {
				lineComment = false
			}
			continue
		}
		if quote != 0 {
			if c == '\\' {
				i++
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			quote = c
			continue
		}
		if c == '-' && i+1 < len(sql) && sql[i+1] == '-' {
			lineComment = true
			i++
			continue
		}
		if c == ';' {
			if p := strings.TrimSpace(sql[start:i]); p != "" {
				parts = append(parts, p)
			}
			start = i + 1
		}
	}
	if p := strings.TrimSpace(sql[start:]); p != "" {
		parts = append(parts, p)
	}
	return parts
}

func (sess *session) resultAffectedRows(res mkddb.Result) int64 {
	if sess.clientCaps&capFoundRows != 0 && res.RowsMatched > res.RowsAffected {
		return res.RowsMatched
	}
	return res.RowsAffected
}
