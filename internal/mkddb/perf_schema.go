package mkddb

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/query"
)

const perfHistoryLimit = 256

type perfStmtEvent struct {
	ThreadID     uint64
	EventID      uint64
	EndEventID   uint64
	Name         string
	TimerStart   uint64
	TimerEnd     uint64
	TimerWait    uint64
	RowsAffected int64
	RowsSent     int64
	RowsExamined int64
	ErrNo        int
	SQLState     string
	MessageText  string
	SQLText      string
	Digest       string
	DigestText   string
	Schema       string
	Warnings     int64
	Time         int64
}

type perfDigestPair struct {
	text string
	hash string
}

type perfDigestStat struct {
	Schema          string
	Digest          string
	DigestText      string
	Count           int64
	SumTimer        int64
	MinTimer        int64
	MaxTimer        int64
	SumRowsAffected int64
	SumRowsSent     int64
	SumRowsExamined int64
	SumErrors       int64
	SumWarnings     int64
	FirstSeen       time.Time
	LastSeen        time.Time
}

type perfTxEvent struct {
	ThreadID  uint64
	EventID   uint64
	State     string
	Name      string
	TimerWait int64
	TrxID     uint64
	Time      time.Time
}

func perfStatementEventName(st *query.Statement, sql string) string {
	kind := ""
	if st != nil {
		kind = st.Kind
	}
	switch kind {
	case "select", "with_select", "values", "explain", "vexplain":
		return "statement/sql/select"
	case "show", "describe", "desc":
		return "statement/sql/show"
	case "insert", "replace":
		return "statement/sql/insert"
	case "update":
		return "statement/sql/update"
	case "delete":
		return "statement/sql/delete"
	case "create_table", "create_index", "create_view", "create_procedure", "create_function", "create_database", "create_other":
		return "statement/sql/create"
	case "drop_table", "drop_index", "drop_view", "drop_routine", "drop_database", "drop_other":
		return "statement/sql/drop"
	case "alter_table", "alter_view", "alter_database", "alter_other":
		return "statement/sql/alter"
	case "truncate", "truncaterow":
		return "statement/sql/truncate"
	case "rename_table":
		return "statement/sql/rename_table"
	case "":
		return "statement/sql/error"
	}
	if kind == "set" {
		return "statement/sql/set_option"
	}
	if strings.HasPrefix(kind, "transaction") || kind == "begin" {
		return "statement/sql/transaction"
	}
	return "statement/sql/" + kind
}

// perfDigestSQL normalizes SQL text into a digest form: literals become ?,
// whitespace collapses, and identifiers/keywords are uppercased.
func perfDigestSQL(sql string) string {
	var b strings.Builder
	prevSpace := false
	writeSpace := func() {
		if b.Len() > 0 && !prevSpace {
			b.WriteByte(' ')
			prevSpace = true
		}
	}
	i := 0
	for i < len(sql) {
		c := sql[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			writeSpace()
			i++
		case c == '\'' || c == '"':
			q := c
			i++
			for i < len(sql) {
				if sql[i] == '\\' && i+1 < len(sql) {
					i += 2
					continue
				}
				if sql[i] == q {
					if i+1 < len(sql) && sql[i+1] == q {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			b.WriteByte('?')
			prevSpace = false
		case c == '`':
			i++
			start := i
			for i < len(sql) && sql[i] != '`' {
				i++
			}
			id := strings.ToLower(sql[start:i])
			if i < len(sql) {
				i++
			}
			b.WriteByte('`')
			b.WriteString(id)
			b.WriteByte('`')
			prevSpace = false
		case c >= '0' && c <= '9':
			for i < len(sql) && ((sql[i] >= '0' && sql[i] <= '9') || sql[i] == '.') {
				i++
			}
			b.WriteByte('?')
			prevSpace = false
		case (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '$':
			start := i
			for i < len(sql) && ((sql[i] >= 'a' && sql[i] <= 'z') || (sql[i] >= 'A' && sql[i] <= 'Z') || (sql[i] >= '0' && sql[i] <= '9') || sql[i] == '_' || sql[i] == '$') {
				i++
			}
			b.WriteString(strings.ToUpper(sql[start:i]))
			prevSpace = false
		default:
			b.WriteByte(c)
			prevSpace = false
			i++
		}
	}
	return strings.TrimSpace(b.String())
}

func (db *DB) recordPerfStatement(st *query.Statement, sql string, rowsSent, rowsAffected int64, err error, dur time.Duration, at time.Time) {
	if db == nil || db.core == nil || db.snapshotID != 0 {
		return
	}
	threadID := db.ownerID
	if threadID == 0 {
		threadID = 1
	}
	durNs := dur.Nanoseconds()
	if durNs < 1 {
		durNs = 1
	}
	name := perfStatementEventName(st, sql)
	warns := db.warningCount()
	c := db.core
	c.perfMu.Lock()
	if !perfConsumerOnLocked(c, "global_instrumentation") {
		c.perfMu.Unlock()
		return
	}
	if en, _ := perfInstrumentStateLocked(c, name); !en {
		c.perfMu.Unlock()
		return
	}
	keepHistory := perfConsumerOnLocked(c, "events_statements_current") ||
		perfConsumerOnLocked(c, "events_statements_history") ||
		perfConsumerOnLocked(c, "events_statements_history_long")
	keepDigest := perfConsumerOnLocked(c, "statements_digest")
	var digestText, digest string
	if keepHistory || keepDigest {
		if pair, ok := c.perfDigestCache[sql]; ok {
			digestText, digest = pair.text, pair.hash
		} else {
			digestText = perfDigestSQL(sql)
			sum := sha256.Sum256([]byte(digestText))
			digest = hex.EncodeToString(sum[:])
			if c.perfDigestCache == nil {
				c.perfDigestCache = map[string]perfDigestPair{}
			}
			if len(c.perfDigestCache) < 4096 {
				c.perfDigestCache[sql] = perfDigestPair{text: digestText, hash: digest}
			}
		}
	}
	ev := perfStmtEvent{
		ThreadID:     threadID,
		Name:         name,
		TimerWait:    uint64(durNs),
		RowsSent:     rowsSent,
		RowsAffected: rowsAffected,
		SQLState:     "00000",
		SQLText:      sql,
		Digest:       digest,
		DigestText:   digestText,
		Schema:       baseDirName(db.dir),
		Time:         at.UnixNano(),
	}
	if err != nil {
		cond := conditionFromError(err)
		ev.ErrNo = cond.ErrNo
		if cond.SQLState != "" {
			ev.SQLState = cond.SQLState
		}
		ev.MessageText = cond.MessageText
	}
	if warns > 0 {
		ev.Warnings = warns
	}
	c.perfStmtSeq++
	ev.EventID = c.perfStmtSeq
	ev.EndEventID = c.perfStmtSeq
	startNs := uint64(at.UnixNano())
	endNs := startNs + uint64(durNs)
	ev.TimerStart = startNs
	ev.TimerEnd = endNs
	if endNs > ev.TimerWait {
		ev.TimerStart = endNs - ev.TimerWait
	} else {
		ev.TimerStart = 0
	}
	if keepHistory {
		ringAppend(&c.perfStmts, &c.perfStmtsHead, perfHistoryLimit, ev)
	}
	if keepDigest {
		if c.perfDigests == nil {
			c.perfDigests = map[string]*perfDigestStat{}
		}
		d := c.perfDigests[digestText]
		if d == nil {
			d = &perfDigestStat{Schema: ev.Schema, Digest: digest, DigestText: digestText, MinTimer: durNs, MaxTimer: durNs, FirstSeen: at}
			c.perfDigests[digestText] = d
		}
		d.Count++
		d.SumTimer += durNs
		if durNs < d.MinTimer {
			d.MinTimer = durNs
		}
		if durNs > d.MaxTimer {
			d.MaxTimer = durNs
		}
		d.SumRowsAffected += rowsAffected
		d.SumRowsSent += rowsSent
		if err != nil {
			d.SumErrors++
		}
		d.SumWarnings += warns
		d.LastSeen = at
	}
	c.perfMu.Unlock()
}

func (db *DB) recordPerfTx(state string) {
	if db == nil || db.core == nil || db.snapshotID != 0 {
		return
	}
	threadID := db.ownerID
	if threadID == 0 {
		threadID = 1
	}
	c := db.core
	c.perfMu.Lock()
	c.perfTxSeq++
	ev := perfTxEvent{ThreadID: threadID, EventID: c.perfTxSeq, State: state, Name: "transaction", Time: time.Now()}
	ringAppend(&c.perfTxs, &c.perfTxsHead, perfHistoryLimit, ev)
	c.perfMu.Unlock()
}

func perfRel(alias string, cols []relColumn, rows []map[string]any) *relation {
	rel := &relation{cols: cols}
	if rows == nil {
		rel.rows = [][]any{}
	} else {
		rel.rows = make([][]any, len(rows))
		for i, m := range rows {
			row := make([]any, len(cols))
			for j, c := range cols {
				if v, ok := m[c.Name]; ok {
					row[j] = v
				}
			}
			rel.rows[i] = row
		}
	}
	for i := range rel.cols {
		rel.cols[i].Table = alias
		rel.cols[i].OrgTable = alias
	}
	return rel
}

func perfStmtColumns() []relColumn {
	return []relColumn{
		vcolInt("THREAD_ID"), vcolInt("EVENT_ID"), vcolInt("END_EVENT_ID"),
		vcol("EVENT_NAME", TypeVarchar, 64), vcol("SOURCE", TypeVarchar, 64),
		vcolInt("TIMER_START"), vcolInt("TIMER_END"), vcolInt("TIMER_WAIT"),
		vcolInt("LOCK_TIME"), vcolInt("NESTING_EVENT_ID"), vcol("NESTING_EVENT_TYPE", TypeVarchar, 32),
		vcol("OBJECT_TYPE", TypeVarchar, 32), vcol("OBJECT_SCHEMA", TypeVarchar, 64), vcol("OBJECT_NAME", TypeVarchar, 128),
		vcolInt("OBJECT_INSTANCE_BEGIN"), vcolInt("MYSQL_ERRNO"), vcol("RETURNED_SQLSTATE", TypeVarchar, 5),
		vcol("MESSAGE_TEXT", TypeVarchar, 512), vcolInt("ERRORS"), vcolInt("WARNINGS"),
		vcolInt("ROWS_AFFECTED"), vcolInt("ROWS_SENT"), vcolInt("ROWS_EXAMINED"),
		vcolInt("CREATED_TMP_DISK_TABLES"), vcolInt("CREATED_TMP_TABLES"),
		vcolInt("SELECT_FULL_JOIN"), vcolInt("SELECT_FULL_RANGE_JOIN"), vcolInt("SELECT_RANGE"),
		vcolInt("SELECT_RANGE_CHECKED"), vcolInt("SELECT_SCAN"), vcolInt("SORT_MERGE_PASSES"),
		vcolInt("SORT_RANGE"), vcolInt("SORT_ROWS"), vcolInt("SORT_SCAN"),
		vcolInt("NO_INDEX_USED"), vcolInt("NO_GOOD_INDEX_USED"), vcolInt("NESTING_EVENT_LEVEL"),
		vcolInt("STATEMENT_ID"), vcolInt("CPU_TIME"), vcol("EXECUTION_ENGINE", TypeVarchar, 32),
		vcol("SQL_TEXT", TypeVarchar, 1024), vcol("DIGEST", TypeVarchar, 64), vcol("DIGEST_TEXT", TypeVarchar, 1024),
		vcol("CURRENT_SCHEMA", TypeVarchar, 64),
	}
}

func perfStmtRowMap(ev perfStmtEvent) map[string]any {
	return map[string]any{
		"THREAD_ID": int64(ev.ThreadID), "EVENT_ID": int64(ev.EventID), "END_EVENT_ID": int64(ev.EndEventID),
		"EVENT_NAME": ev.Name, "SOURCE": "mkddb",
		"TIMER_START": int64(ev.TimerStart), "TIMER_END": int64(ev.TimerEnd), "TIMER_WAIT": int64(ev.TimerWait),
		"LOCK_TIME": int64(0), "NESTING_EVENT_ID": nil, "NESTING_EVENT_TYPE": nil,
		"OBJECT_TYPE": nil, "OBJECT_SCHEMA": nil, "OBJECT_NAME": nil, "OBJECT_INSTANCE_BEGIN": nil,
		"MYSQL_ERRNO": int64(ev.ErrNo), "RETURNED_SQLSTATE": ev.SQLState, "MESSAGE_TEXT": ev.MessageText,
		"ERRORS": int64(0), "WARNINGS": ev.Warnings,
		"ROWS_AFFECTED": ev.RowsAffected, "ROWS_SENT": ev.RowsSent, "ROWS_EXAMINED": ev.RowsExamined,
		"CREATED_TMP_DISK_TABLES": int64(0), "CREATED_TMP_TABLES": int64(0),
		"SELECT_FULL_JOIN": int64(0), "SELECT_FULL_RANGE_JOIN": int64(0), "SELECT_RANGE": int64(0),
		"SELECT_RANGE_CHECKED": int64(0), "SELECT_SCAN": int64(0), "SORT_MERGE_PASSES": int64(0),
		"SORT_RANGE": int64(0), "SORT_ROWS": int64(0), "SORT_SCAN": int64(0),
		"NO_INDEX_USED": int64(0), "NO_GOOD_INDEX_USED": int64(0), "NESTING_EVENT_LEVEL": int64(0),
		"STATEMENT_ID": int64(ev.EventID), "CPU_TIME": int64(ev.TimerWait), "EXECUTION_ENGINE": "PRIMARY",
		"SQL_TEXT": ev.SQLText, "DIGEST": ev.Digest, "DIGEST_TEXT": ev.DigestText, "CURRENT_SCHEMA": ev.Schema,
	}
}

func (db *DB) perfSnapshotEvents() []perfStmtEvent {
	if db == nil || db.core == nil {
		return nil
	}
	db.core.perfMu.Lock()
	defer db.core.perfMu.Unlock()
	return ringSnapshot(db.core.perfStmts, db.core.perfStmtsHead, perfHistoryLimit)
}

func (db *DB) perfSnapshotDigests() []*perfDigestStat {
	if db == nil || db.core == nil {
		return nil
	}
	db.core.perfMu.Lock()
	defer db.core.perfMu.Unlock()
	out := make([]*perfDigestStat, 0, len(db.core.perfDigests))
	for _, d := range db.core.perfDigests {
		cp := *d
		out = append(out, &cp)
	}
	return out
}

func (db *DB) perfSnapshotTxs() []perfTxEvent {
	if db == nil || db.core == nil {
		return nil
	}
	db.core.perfMu.Lock()
	defer db.core.perfMu.Unlock()
	return ringSnapshot(db.core.perfTxs, db.core.perfTxsHead, perfHistoryLimit)
}

func (db *DB) perfVariableRows() []map[string]any {
	keys := append([]string(nil), systemVarNames...)
	sort.Strings(keys)
	rows := make([]map[string]any, 0, len(keys))
	for _, k := range keys {
		var val any = systemVarValueSQL(k)
		if v, ok := db.serverVarValue(k); ok {
			val = v
		}
		switch k {
		case "sql_mode":
			val = db.SQLMode()
		case "collation_connection", "collation_database", "collation_server":
			val = db.Collation()
		case "character_set_client", "character_set_connection", "character_set_results", "character_set_database", "character_set_server":
			val = charsetOfCollation(db.Collation())
		case "div_precision_increment":
			val = db.divPrecisionIncrement()
		case "warning_count":
			val = db.warningCount()
		case "error_count":
			val = db.errorCount()
		case "last_insert_id", "identity":
			val = db.lastInsertID
		case "optimizer_trace":
			val = db.optimizerTraceDisplayValue()
		case "optimizer_trace_max_mem_size":
			if db.optimizerTrace != nil {
				st := db.optimizerTrace
				st.mu.Lock()
				val = st.maxMem
				st.mu.Unlock()
			}
		}
		if db.sessionVars != nil {
			if sv, ok := db.sessionVars[k]; ok && sv != "" {
				val = sv
			}
		}
		rows = append(rows, map[string]any{"VARIABLE_NAME": k, "VARIABLE_VALUE": varDisplayText(k, val)})
	}
	return rows
}

func perfTxColumns() []relColumn {
	return []relColumn{
		vcolInt("THREAD_ID"), vcolInt("EVENT_ID"), vcolInt("END_EVENT_ID"),
		vcol("STATE", TypeVarchar, 32), vcol("EVENT_NAME", TypeVarchar, 64), vcol("SOURCE", TypeVarchar, 64),
		vcolInt("TIMER_START"), vcolInt("TIMER_END"), vcolInt("TIMER_WAIT"),
		vcol("ACCESS_MODE", TypeVarchar, 32), vcol("ISOLATION_LEVEL", TypeVarchar, 32), vcol("AUTOCOMMIT", TypeVarchar, 3),
		vcolInt("NUMBER_OF_SAVEPOINTS"), vcolInt("NUMBER_OF_ROLLBACK_TO_SAVEPOINT"), vcolInt("NUMBER_OF_RELEASE_SAVEPOINT"),
		vcol("OBJECT_TYPE", TypeVarchar, 32), vcol("OBJECT_SCHEMA", TypeVarchar, 64), vcol("OBJECT_NAME", TypeVarchar, 128),
		vcolInt("OBJECT_INSTANCE_BEGIN"), vcolInt("NESTING_EVENT_ID"), vcol("NESTING_EVENT_TYPE", TypeVarchar, 32), vcolInt("NESTING_EVENT_LEVEL"),
	}
}

func perfTxRowMap(ev perfTxEvent) map[string]any {
	return map[string]any{
		"THREAD_ID": int64(ev.ThreadID), "EVENT_ID": int64(ev.EventID), "END_EVENT_ID": int64(ev.EventID),
		"STATE": ev.State, "EVENT_NAME": ev.Name, "SOURCE": "mkddb",
		"TIMER_START": int64(0), "TIMER_END": int64(ev.TimerWait), "TIMER_WAIT": int64(ev.TimerWait),
		"ACCESS_MODE": "READ WRITE", "ISOLATION_LEVEL": "REPEATABLE READ", "AUTOCOMMIT": "NO",
		"NUMBER_OF_SAVEPOINTS": int64(0), "NUMBER_OF_ROLLBACK_TO_SAVEPOINT": int64(0), "NUMBER_OF_RELEASE_SAVEPOINT": int64(0),
		"OBJECT_TYPE": nil, "OBJECT_SCHEMA": nil, "OBJECT_NAME": nil, "OBJECT_INSTANCE_BEGIN": nil,
		"NESTING_EVENT_ID": nil, "NESTING_EVENT_TYPE": nil, "NESTING_EVENT_LEVEL": int64(0),
	}
}

// perfSchemaRelation provides performance_schema virtual tables backed by live
// engine state and recorded statement/transaction events.
func (db *DB) perfSchemaRelation(name, alias string) (*relation, bool, error) {
	switch name {
	case "user_defined_functions":
		cols := []relColumn{
			vcol("UDF_NAME", TypeVarchar, 64), vcol("UDF_RETURN_TYPE", TypeVarchar, 20),
			vcol("UDF_TYPE", TypeVarchar, 20), vcol("UDF_LIBRARY", TypeVarchar, 1024),
			vcolInt("UDF_USAGE_COUNT"),
		}
		var rows []map[string]any
		names := make([]string, 0, len(db.routines))
		for n, rd := range db.routines {
			if rd.Kind == "udf" {
				names = append(names, n)
			}
		}
		sort.Strings(names)
		for _, n := range names {
			rd := db.routines[n]
			ret := "integer"
			switch strings.ToLower(rd.ReturnType) {
			case "string":
				ret = "char"
			case "real":
				ret = "real"
			case "integer", "int":
				ret = "integer"
			case "decimal", "dec":
				ret = "decimal"
			}
			utype := "function"
			if rd.Aggregate {
				utype = "aggregate"
			}
			rows = append(rows, map[string]any{
				"UDF_NAME": rd.Name, "UDF_RETURN_TYPE": ret, "UDF_TYPE": utype,
				"UDF_LIBRARY": rd.Library, "UDF_USAGE_COUNT": int64(1),
			})
		}
		return perfRel(alias, cols, rows), true, nil
	case "threads":
		cols := []relColumn{
			vcolInt("THREAD_ID"), vcol("NAME", TypeVarchar, 128), vcol("TYPE", TypeVarchar, 16),
			vcolInt("PROCESSLIST_ID"), vcol("PROCESSLIST_USER", TypeVarchar, 32),
			vcol("PROCESSLIST_HOST", TypeVarchar, 64), vcol("PROCESSLIST_DB", TypeVarchar, 64),
			vcol("PROCESSLIST_COMMAND", TypeVarchar, 32), vcolInt("PROCESSLIST_TIME"),
			vcol("PROCESSLIST_STATE", TypeVarchar, 64), vcol("PROCESSLIST_INFO", TypeVarchar, 512),
			vcolInt("PARENT_THREAD_ID"), vcol("ROLE", TypeVarchar, 32), vcol("INSTRUMENTED", TypeVarchar, 3),
			vcol("RESOURCE_GROUP", TypeVarchar, 64),
		}
		tid := db.ownerID
		if tid == 0 {
			tid = 1
		}
		cmd := db.lastCommand
		if cmd == "" {
			cmd = "Sleep"
		}
		rows := []map[string]any{{
			"THREAD_ID": int64(tid), "NAME": "thread/sql/one_connection", "TYPE": "FOREGROUND",
			"PROCESSLIST_ID": int64(tid), "PROCESSLIST_USER": "root", "PROCESSLIST_HOST": "localhost",
			"PROCESSLIST_DB": baseDirName(db.dir), "PROCESSLIST_COMMAND": cmd, "PROCESSLIST_TIME": int64(0),
			"PROCESSLIST_STATE": "", "PROCESSLIST_INFO": db.lastSQL, "PARENT_THREAD_ID": nil,
			"ROLE": nil, "INSTRUMENTED": "YES", "RESOURCE_GROUP": db.resourceGroupForThread(tid),
		}}
		return perfRel(alias, cols, rows), true, nil
	case "events_statements_current":
		if !db.perfConsumerOn("events_statements_current") {
			return perfRel(alias, perfStmtColumns(), nil), true, nil
		}
		events := db.perfSnapshotEvents()
		var rows []map[string]any
		if len(events) > 0 {
			rows = append(rows, perfStmtRowMap(events[len(events)-1]))
		}
		return perfRel(alias, perfStmtColumns(), rows), true, nil
	case "events_statements_history", "events_statements_history_long":
		consumer := "events_statements_history"
		if name == "events_statements_history_long" {
			consumer = "events_statements_history_long"
		}
		if !db.perfConsumerOn(consumer) {
			return perfRel(alias, perfStmtColumns(), nil), true, nil
		}
		events := db.perfSnapshotEvents()
		rows := make([]map[string]any, 0, len(events))
		for _, ev := range events {
			rows = append(rows, perfStmtRowMap(ev))
		}
		return perfRel(alias, perfStmtColumns(), rows), true, nil
	case "events_statements_summary_by_digest":
		if !db.perfConsumerOn("statements_digest") {
			cols := []relColumn{
				vcol("SCHEMA_NAME", TypeVarchar, 64), vcol("DIGEST", TypeVarchar, 64), vcol("DIGEST_TEXT", TypeVarchar, 1024),
				vcolInt("COUNT_STAR"), vcolInt("SUM_TIMER_WAIT"), vcolInt("MIN_TIMER_WAIT"), vcolInt("AVG_TIMER_WAIT"), vcolInt("MAX_TIMER_WAIT"),
				vcolInt("SUM_LOCK_TIME"), vcolInt("SUM_ERRORS"), vcolInt("SUM_WARNINGS"),
				vcolInt("SUM_ROWS_AFFECTED"), vcolInt("SUM_ROWS_SENT"), vcolInt("SUM_ROWS_EXAMINED"),
			}
			return perfRel(alias, cols, nil), true, nil
		}
		cols := []relColumn{
			vcol("SCHEMA_NAME", TypeVarchar, 64), vcol("DIGEST", TypeVarchar, 64), vcol("DIGEST_TEXT", TypeVarchar, 1024),
			vcolInt("COUNT_STAR"), vcolInt("SUM_TIMER_WAIT"), vcolInt("MIN_TIMER_WAIT"), vcolInt("AVG_TIMER_WAIT"), vcolInt("MAX_TIMER_WAIT"),
			vcolInt("SUM_LOCK_TIME"), vcolInt("SUM_ERRORS"), vcolInt("SUM_WARNINGS"),
			vcolInt("SUM_ROWS_AFFECTED"), vcolInt("SUM_ROWS_SENT"), vcolInt("SUM_ROWS_EXAMINED"),
			vcolInt("SUM_CREATED_TMP_DISK_TABLES"), vcolInt("SUM_CREATED_TMP_TABLES"),
			vcolInt("SUM_SELECT_FULL_JOIN"), vcolInt("SUM_SELECT_FULL_RANGE_JOIN"), vcolInt("SUM_SELECT_RANGE"),
			vcolInt("SUM_SELECT_RANGE_CHECKED"), vcolInt("SUM_SELECT_SCAN"),
			vcolInt("SUM_SORT_MERGE_PASSES"), vcolInt("SUM_SORT_RANGE"), vcolInt("SUM_SORT_ROWS"), vcolInt("SUM_SORT_SCAN"),
			vcolInt("SUM_NO_INDEX_USED"), vcolInt("SUM_NO_GOOD_INDEX_USED"),
			vcol("FIRST_SEEN", TypeVarchar, 32), vcol("LAST_SEEN", TypeVarchar, 32),
			vcolInt("QUANTILE_95"), vcolInt("QUANTILE_99"), vcolInt("QUANTILE_999"),
		}
		digs := db.perfSnapshotDigests()
		sort.Slice(digs, func(i, j int) bool { return digs[i].DigestText < digs[j].DigestText })
		rows := make([]map[string]any, 0, len(digs))
		for _, d := range digs {
			avg := int64(0)
			if d.Count > 0 {
				avg = d.SumTimer / d.Count
			}
			rows = append(rows, map[string]any{
				"SCHEMA_NAME": d.Schema, "DIGEST": d.Digest, "DIGEST_TEXT": d.DigestText,
				"COUNT_STAR": d.Count, "SUM_TIMER_WAIT": d.SumTimer, "MIN_TIMER_WAIT": d.MinTimer,
				"AVG_TIMER_WAIT": avg, "MAX_TIMER_WAIT": d.MaxTimer,
				"SUM_LOCK_TIME": int64(0), "SUM_ERRORS": d.SumErrors, "SUM_WARNINGS": d.SumWarnings,
				"SUM_ROWS_AFFECTED": d.SumRowsAffected, "SUM_ROWS_SENT": d.SumRowsSent, "SUM_ROWS_EXAMINED": d.SumRowsExamined,
				"SUM_CREATED_TMP_DISK_TABLES": int64(0), "SUM_CREATED_TMP_TABLES": int64(0),
				"SUM_SELECT_FULL_JOIN": int64(0), "SUM_SELECT_FULL_RANGE_JOIN": int64(0), "SUM_SELECT_RANGE": int64(0),
				"SUM_SELECT_RANGE_CHECKED": int64(0), "SUM_SELECT_SCAN": int64(0),
				"SUM_SORT_MERGE_PASSES": int64(0), "SUM_SORT_RANGE": int64(0), "SUM_SORT_ROWS": int64(0), "SUM_SORT_SCAN": int64(0),
				"SUM_NO_INDEX_USED": int64(0), "SUM_NO_GOOD_INDEX_USED": int64(0),
				"FIRST_SEEN": d.FirstSeen.Format("2006-01-02 15:04:05"), "LAST_SEEN": d.LastSeen.Format("2006-01-02 15:04:05"),
				"QUANTILE_95": d.MaxTimer, "QUANTILE_99": d.MaxTimer, "QUANTILE_999": d.MaxTimer,
			})
		}
		return perfRel(alias, cols, rows), true, nil
	case "events_statements_summary_global_by_event_name":
		cols := []relColumn{
			vcol("EVENT_NAME", TypeVarchar, 64), vcolInt("COUNT_STAR"), vcolInt("SUM_TIMER_WAIT"),
			vcolInt("MIN_TIMER_WAIT"), vcolInt("AVG_TIMER_WAIT"), vcolInt("MAX_TIMER_WAIT"),
			vcolInt("SUM_ERRORS"), vcolInt("SUM_WARNINGS"), vcolInt("SUM_ROWS_AFFECTED"),
			vcolInt("SUM_ROWS_SENT"), vcolInt("SUM_ROWS_EXAMINED"), vcolInt("SUM_NO_INDEX_USED"), vcolInt("SUM_NO_GOOD_INDEX_USED"),
		}
		type agg struct {
			count, sum, min, max, errs, warns, aff, sent, ex int64
		}
		m := map[string]*agg{}
		for _, ev := range db.perfSnapshotEvents() {
			a := m[ev.Name]
			if a == nil {
				a = &agg{min: int64(ev.TimerWait), max: int64(ev.TimerWait)}
				m[ev.Name] = a
			}
			a.count++
			a.sum += int64(ev.TimerWait)
			if int64(ev.TimerWait) < a.min {
				a.min = int64(ev.TimerWait)
			}
			if int64(ev.TimerWait) > a.max {
				a.max = int64(ev.TimerWait)
			}
			if ev.ErrNo != 0 {
				a.errs++
			}
			a.warns += ev.Warnings
			a.aff += ev.RowsAffected
			a.sent += ev.RowsSent
			a.ex += ev.RowsExamined
		}
		names := make([]string, 0, len(m))
		for n := range m {
			names = append(names, n)
		}
		sort.Strings(names)
		rows := make([]map[string]any, 0, len(names))
		for _, n := range names {
			a := m[n]
			avg := int64(0)
			if a.count > 0 {
				avg = a.sum / a.count
			}
			rows = append(rows, map[string]any{
				"EVENT_NAME": n, "COUNT_STAR": a.count, "SUM_TIMER_WAIT": a.sum, "MIN_TIMER_WAIT": a.min,
				"AVG_TIMER_WAIT": avg, "MAX_TIMER_WAIT": a.max, "SUM_ERRORS": a.errs, "SUM_WARNINGS": a.warns,
				"SUM_ROWS_AFFECTED": a.aff, "SUM_ROWS_SENT": a.sent, "SUM_ROWS_EXAMINED": a.ex,
				"SUM_NO_INDEX_USED": int64(0), "SUM_NO_GOOD_INDEX_USED": int64(0),
			})
		}
		return perfRel(alias, cols, rows), true, nil
	case "events_transactions_current":
		txs := db.perfSnapshotTxs()
		var rows []map[string]any
		if db.activeTxCount() > 0 {
			if len(txs) > 0 {
				last := txs[len(txs)-1]
				last.State = "ACTIVE"
				rows = append(rows, perfTxRowMap(last))
			} else {
				rows = append(rows, perfTxRowMap(perfTxEvent{ThreadID: 1, EventID: 1, State: "ACTIVE", Name: "transaction"}))
			}
		} else if len(txs) > 0 {
			rows = append(rows, perfTxRowMap(txs[len(txs)-1]))
		}
		return perfRel(alias, perfTxColumns(), rows), true, nil
	case "events_transactions_history", "events_transactions_history_long":
		txs := db.perfSnapshotTxs()
		rows := make([]map[string]any, 0, len(txs))
		for _, tx := range txs {
			rows = append(rows, perfTxRowMap(tx))
		}
		return perfRel(alias, perfTxColumns(), rows), true, nil
	case "events_waits_current", "events_waits_history", "events_waits_history_long":
		cols := []relColumn{
			vcolInt("THREAD_ID"), vcolInt("EVENT_ID"), vcolInt("END_EVENT_ID"), vcol("EVENT_NAME", TypeVarchar, 128),
			vcol("SOURCE", TypeVarchar, 64), vcolInt("TIMER_START"), vcolInt("TIMER_END"), vcolInt("TIMER_WAIT"),
			vcolInt("NESTING_EVENT_ID"), vcol("NESTING_EVENT_TYPE", TypeVarchar, 32), vcol("OBJECT_TYPE", TypeVarchar, 32),
			vcol("OBJECT_SCHEMA", TypeVarchar, 64), vcol("OBJECT_NAME", TypeVarchar, 128), vcol("INDEX_NAME", TypeVarchar, 128),
			vcolInt("OBJECT_INSTANCE_BEGIN"), vcol("OPERATION", TypeVarchar, 32), vcolInt("NUMBER_OF_BYTES"),
			vcol("FLAGS", TypeVarchar, 32), vcolInt("NESTING_EVENT_LEVEL"),
		}
		consumer := "events_waits_history"
		if name == "events_waits_history_long" {
			consumer = "events_waits_history_long"
		} else if name == "events_waits_current" {
			consumer = "events_waits_current"
		}
		if !db.perfConsumerOn(consumer) {
			return perfRel(alias, cols, nil), true, nil
		}
		events := db.perfSnapshotWaits()
		if name == "events_waits_current" {
			if len(events) > 1 {
				events = events[len(events)-1:]
			}
		}
		rows := make([]map[string]any, 0, len(events))
		for _, w := range events {
			timerStart := w.Time.UnixNano() - int64(w.TimerWait)
			if timerStart < 0 {
				timerStart = 0
			}
			rows = append(rows, map[string]any{
				"THREAD_ID": int64(w.ThreadID), "EVENT_ID": int64(w.EventID), "END_EVENT_ID": int64(w.EventID),
				"EVENT_NAME": w.Name, "SOURCE": "mkddb", "TIMER_START": timerStart,
				"TIMER_END": w.Time.UnixNano(), "TIMER_WAIT": int64(w.TimerWait),
				"NESTING_EVENT_ID": nil, "NESTING_EVENT_TYPE": nil, "OBJECT_TYPE": w.ObjectType,
				"OBJECT_SCHEMA": w.Schema, "OBJECT_NAME": w.Table, "INDEX_NAME": w.Index,
				"OBJECT_INSTANCE_BEGIN": int64(w.EventID), "OPERATION": "lock", "NUMBER_OF_BYTES": int64(0),
				"FLAGS": "N", "NESTING_EVENT_LEVEL": int64(0),
			})
		}
		return perfRel(alias, cols, rows), true, nil
	case "events_waits_summary_global_by_event_name", "events_waits_summary_by_thread_by_event_name":
		cols := []relColumn{
			vcolInt("THREAD_ID"), vcol("EVENT_NAME", TypeVarchar, 128), vcolInt("COUNT_STAR"), vcolInt("SUM_TIMER_WAIT"),
			vcolInt("MIN_TIMER_WAIT"), vcolInt("AVG_TIMER_WAIT"), vcolInt("MAX_TIMER_WAIT"),
		}
		type agg struct{ count, sum, min, max int64 }
		m := map[string]*agg{}
		threadAgg := map[string]map[string]*agg{}
		for _, w := range db.perfSnapshotWaits() {
			a := m[w.Name]
			if a == nil {
				a = &agg{min: int64(w.TimerWait), max: int64(w.TimerWait)}
				m[w.Name] = a
			}
			a.count++
			a.sum += int64(w.TimerWait)
			if int64(w.TimerWait) < a.min {
				a.min = int64(w.TimerWait)
			}
			if int64(w.TimerWait) > a.max {
				a.max = int64(w.TimerWait)
			}
			if threadAgg[w.Name] == nil {
				threadAgg[w.Name] = map[string]*agg{}
			}
			key := fmt.Sprintf("%d", w.ThreadID)
			ta := threadAgg[w.Name][key]
			if ta == nil {
				ta = &agg{min: int64(w.TimerWait), max: int64(w.TimerWait)}
				threadAgg[w.Name][key] = ta
			}
			ta.count++
			ta.sum += int64(w.TimerWait)
			if int64(w.TimerWait) < ta.min {
				ta.min = int64(w.TimerWait)
			}
			if int64(w.TimerWait) > ta.max {
				ta.max = int64(w.TimerWait)
			}
		}
		var rows []map[string]any
		if name == "events_waits_summary_global_by_event_name" {
			names := make([]string, 0, len(m))
			for n := range m {
				names = append(names, n)
			}
			sort.Strings(names)
			for _, n := range names {
				a := m[n]
				avg := int64(0)
				if a.count > 0 {
					avg = a.sum / a.count
				}
				rows = append(rows, map[string]any{"THREAD_ID": int64(1), "EVENT_NAME": n, "COUNT_STAR": a.count,
					"SUM_TIMER_WAIT": a.sum, "MIN_TIMER_WAIT": a.min, "AVG_TIMER_WAIT": avg, "MAX_TIMER_WAIT": a.max})
			}
		} else {
			for ev, tm := range threadAgg {
				for tid, a := range tm {
					avg := int64(0)
					if a.count > 0 {
						avg = a.sum / a.count
					}
					var tidNum int64
					fmt.Sscanf(tid, "%d", &tidNum)
					rows = append(rows, map[string]any{"THREAD_ID": tidNum, "EVENT_NAME": ev, "COUNT_STAR": a.count,
						"SUM_TIMER_WAIT": a.sum, "MIN_TIMER_WAIT": a.min, "AVG_TIMER_WAIT": avg, "MAX_TIMER_WAIT": a.max})
				}
			}
		}
		return perfRel(alias, cols, rows), true, nil
	case "events_stages_current", "events_stages_history", "events_stages_history_long":
		cols := []relColumn{
			vcolInt("THREAD_ID"), vcolInt("EVENT_ID"), vcolInt("END_EVENT_ID"), vcol("EVENT_NAME", TypeVarchar, 128),
			vcol("SOURCE", TypeVarchar, 64), vcolInt("TIMER_START"), vcolInt("TIMER_END"), vcolInt("TIMER_WAIT"),
			vcolInt("WORK_COMPLETED"), vcolInt("WORK_ESTIMATED"), vcolInt("NESTING_EVENT_ID"),
			vcol("NESTING_EVENT_TYPE", TypeVarchar, 32), vcol("OBJECT_TYPE", TypeVarchar, 32),
			vcol("OBJECT_SCHEMA", TypeVarchar, 64), vcol("OBJECT_NAME", TypeVarchar, 128), vcol("INDEX_NAME", TypeVarchar, 128),
			vcolInt("NESTING_EVENT_LEVEL"),
		}
		consumer := "events_stages_history"
		if name == "events_stages_history_long" {
			consumer = "events_stages_history_long"
		} else if name == "events_stages_current" {
			consumer = "events_stages_current"
		}
		if !db.perfConsumerOn(consumer) {
			return perfRel(alias, cols, nil), true, nil
		}
		events := db.perfSnapshotStages()
		if name == "events_stages_current" && len(events) > 1 {
			events = events[len(events)-1:]
		}
		rows := make([]map[string]any, 0, len(events))
		for _, st := range events {
			timerEnd := st.Time.UnixNano()
			timerStart := timerEnd - int64(st.TimerWait)
			if timerStart < 0 {
				timerStart = 0
			}
			rows = append(rows, map[string]any{
				"THREAD_ID": int64(st.ThreadID), "EVENT_ID": int64(st.EventID), "END_EVENT_ID": int64(st.EventID),
				"EVENT_NAME": st.Name, "SOURCE": "mkddb", "TIMER_START": timerStart, "TIMER_END": timerEnd,
				"TIMER_WAIT": int64(st.TimerWait), "WORK_COMPLETED": nil, "WORK_ESTIMATED": nil,
				"NESTING_EVENT_ID": nil, "NESTING_EVENT_TYPE": nil, "OBJECT_TYPE": nil,
				"OBJECT_SCHEMA": nil, "OBJECT_NAME": nil, "INDEX_NAME": nil, "NESTING_EVENT_LEVEL": int64(0),
			})
		}
		return perfRel(alias, cols, rows), true, nil
	case "events_stages_summary_global_by_event_name", "events_stages_summary_by_thread_by_event_name":
		cols := []relColumn{
			vcolInt("THREAD_ID"), vcol("EVENT_NAME", TypeVarchar, 128), vcolInt("COUNT_STAR"), vcolInt("SUM_TIMER_WAIT"),
			vcolInt("MIN_TIMER_WAIT"), vcolInt("AVG_TIMER_WAIT"), vcolInt("MAX_TIMER_WAIT"),
		}
		type agg struct{ count, sum, min, max int64 }
		m := map[string]*agg{}
		for _, st := range db.perfSnapshotStages() {
			a := m[st.Name]
			if a == nil {
				a = &agg{min: int64(st.TimerWait), max: int64(st.TimerWait)}
				m[st.Name] = a
			}
			a.count++
			a.sum += int64(st.TimerWait)
			if int64(st.TimerWait) < a.min {
				a.min = int64(st.TimerWait)
			}
			if int64(st.TimerWait) > a.max {
				a.max = int64(st.TimerWait)
			}
		}
		names := make([]string, 0, len(m))
		for n := range m {
			names = append(names, n)
		}
		sort.Strings(names)
		var rows []map[string]any
		for _, n := range names {
			a := m[n]
			avg := int64(0)
			if a.count > 0 {
				avg = a.sum / a.count
			}
			tid := db.perfThreadID()
			rows = append(rows, map[string]any{"THREAD_ID": int64(tid), "EVENT_NAME": n, "COUNT_STAR": a.count,
				"SUM_TIMER_WAIT": a.sum, "MIN_TIMER_WAIT": a.min, "AVG_TIMER_WAIT": avg, "MAX_TIMER_WAIT": a.max})
		}
		return perfRel(alias, cols, rows), true, nil
	case "setup_instruments":
		cols := []relColumn{vcol("NAME", TypeVarchar, 128), vcol("ENABLED", TypeVarchar, 3), vcol("TIMED", TypeVarchar, 3), vcol("DOCUMENTATION", TypeVarchar, 256)}
		raw := db.perfSetupInstrumentRows()
		rows := make([]map[string]any, 0, len(raw))
		for _, r := range raw {
			rows = append(rows, map[string]any{"NAME": r[0], "ENABLED": r[1], "TIMED": r[2], "DOCUMENTATION": r[3]})
		}
		return perfRel(alias, cols, rows), true, nil
	case "setup_consumers":
		cols := []relColumn{vcol("NAME", TypeVarchar, 128), vcol("ENABLED", TypeVarchar, 3)}
		raw := db.perfSetupConsumerRows()
		rows := make([]map[string]any, 0, len(raw))
		for _, r := range raw {
			rows = append(rows, map[string]any{"NAME": r[0], "ENABLED": r[1]})
		}
		return perfRel(alias, cols, rows), true, nil
	case "setup_timers":
		cols := []relColumn{vcol("NAME", TypeVarchar, 64), vcol("TIMER_NAME", TypeVarchar, 64)}
		rows := []map[string]any{
			{"NAME": "idle", "TIMER_NAME": "MICROSECOND"}, {"NAME": "stage", "TIMER_NAME": "NANOSECOND"},
			{"NAME": "statement", "TIMER_NAME": "NANOSECOND"}, {"NAME": "wait", "TIMER_NAME": "NANOSECOND"},
		}
		return perfRel(alias, cols, rows), true, nil
	case "setup_actors":
		cols := []relColumn{vcol("HOST", TypeVarchar, 128), vcol("USER", TypeVarchar, 128), vcol("ROLE", TypeVarchar, 128), vcol("ENABLED", TypeVarchar, 3), vcol("HISTORY", TypeVarchar, 3)}
		return perfRel(alias, cols, []map[string]any{{"HOST": "%", "USER": "%", "ROLE": "%", "ENABLED": "YES", "HISTORY": "YES"}}), true, nil
	case "setup_objects":
		cols := []relColumn{vcol("OBJECT_TYPE", TypeVarchar, 32), vcol("OBJECT_SCHEMA", TypeVarchar, 64), vcol("OBJECT_NAME", TypeVarchar, 128), vcol("ENABLED", TypeVarchar, 3), vcol("TIMED", TypeVarchar, 3)}
		rows := []map[string]any{
			{"OBJECT_TYPE": "TABLE", "OBJECT_SCHEMA": "%", "OBJECT_NAME": "%", "ENABLED": "YES", "TIMED": "YES"},
			{"OBJECT_TYPE": "EVENT", "OBJECT_SCHEMA": "%", "OBJECT_NAME": "%", "ENABLED": "YES", "TIMED": "YES"},
		}
		return perfRel(alias, cols, rows), true, nil
	case "global_status":
		cols := []relColumn{vcol("VARIABLE_NAME", TypeVarchar, 128), vcol("VARIABLE_VALUE", TypeVarchar, 512)}
		status := db.showStatusRows("")
		rows := make([]map[string]any, 0, len(status))
		for _, r := range status {
			rows = append(rows, map[string]any{"VARIABLE_NAME": fmt.Sprint(r[0]), "VARIABLE_VALUE": fmt.Sprint(r[1])})
		}
		return perfRel(alias, cols, rows), true, nil
	case "global_variables":
		cols := []relColumn{vcol("VARIABLE_NAME", TypeVarchar, 128), vcol("VARIABLE_VALUE", TypeVarchar, 512)}
		return perfRel(alias, cols, db.perfVariableRows()), true, nil
	case "session_variables":
		cols := []relColumn{vcol("VARIABLE_NAME", TypeVarchar, 128), vcol("VARIABLE_VALUE", TypeVarchar, 512), vcolInt("THREAD_ID")}
		tid := db.ownerID
		if tid == 0 {
			tid = 1
		}
		vars := db.perfVariableRows()
		rows := make([]map[string]any, 0, len(vars))
		for _, v := range vars {
			v["THREAD_ID"] = int64(tid)
			rows = append(rows, v)
		}
		return perfRel(alias, cols, rows), true, nil
	case "user_variables_by_thread":
		cols := []relColumn{vcolInt("THREAD_ID"), vcol("VARIABLE_NAME", TypeVarchar, 128), vcol("VARIABLE_VALUE", TypeVarchar, 512)}
		tid := db.ownerID
		if tid == 0 {
			tid = 1
		}
		keys := make([]string, 0, len(db.userVars))
		for k := range db.userVars {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		rows := make([]map[string]any, 0, len(keys))
		for _, k := range keys {
			rows = append(rows, map[string]any{"THREAD_ID": int64(tid), "VARIABLE_NAME": k, "VARIABLE_VALUE": systemVarText(db.userVars[k])})
		}
		return perfRel(alias, cols, rows), true, nil
	case "file_instances":
		cols := []relColumn{vcol("FILE_NAME", TypeVarchar, 512), vcol("EVENT_NAME", TypeVarchar, 128), vcolInt("OPEN_COUNT")}
		entries, _ := os.ReadDir(db.dir)
		var names []string
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			names = append(names, e.Name())
		}
		sort.Strings(names)
		rows := make([]map[string]any, 0, len(names))
		for _, fn := range names {
			ev := "wait/io/file/sql/datafile"
			switch filepath.Ext(fn) {
			case ".wal":
				ev = "wait/io/file/sql/wal"
			case ".hist":
				ev = "wait/io/file/sql/hist"
			case ".btree":
				ev = "wait/io/file/sql/btree"
			case ".json":
				ev = "wait/io/file/sql/catalog"
			case ".idx":
				ev = "wait/io/file/sql/index"
			case ".log":
				ev = "wait/io/file/sql/binlog"
			}
			rows = append(rows, map[string]any{"FILE_NAME": filepath.Join(db.dir, fn), "EVENT_NAME": ev, "OPEN_COUNT": int64(1)})
		}
		return perfRel(alias, cols, rows), true, nil
	case "table_io_waits_summary_by_table":
		cols := []relColumn{
			vcol("OBJECT_TYPE", TypeVarchar, 32), vcol("OBJECT_SCHEMA", TypeVarchar, 64), vcol("OBJECT_NAME", TypeVarchar, 128),
			vcolInt("COUNT_STAR"), vcolInt("SUM_TIMER_WAIT"), vcolInt("MIN_TIMER_WAIT"), vcolInt("AVG_TIMER_WAIT"), vcolInt("MAX_TIMER_WAIT"),
			vcolInt("COUNT_READ"), vcolInt("SUM_TIMER_READ"), vcolInt("COUNT_WRITE"), vcolInt("SUM_TIMER_WRITE"),
			vcolInt("COUNT_FETCH"), vcolInt("SUM_TIMER_FETCH"), vcolInt("COUNT_INSERT"), vcolInt("SUM_TIMER_INSERT"),
			vcolInt("COUNT_UPDATE"), vcolInt("SUM_TIMER_UPDATE"), vcolInt("COUNT_DELETE"), vcolInt("SUM_TIMER_DELETE"),
		}
		stats := db.perfSnapshotTableIO()
		var rows []map[string]any
		for _, s := range db.fkCatalogSchemasLocked() {
			st := stats[strings.ToLower(s.Name)]
			avg := int64(0)
			if st.CountStar > 0 {
				avg = st.TimerTotal / st.CountStar
			}
			rows = append(rows, map[string]any{
				"OBJECT_TYPE": "TABLE", "OBJECT_SCHEMA": baseDirName(db.dir), "OBJECT_NAME": s.Name,
				"COUNT_STAR": st.CountStar, "SUM_TIMER_WAIT": st.TimerTotal, "MIN_TIMER_WAIT": int64(0),
				"AVG_TIMER_WAIT": avg, "MAX_TIMER_WAIT": st.TimerTotal,
				"COUNT_READ": st.CountRead, "SUM_TIMER_READ": st.TimerRead, "COUNT_WRITE": st.CountInsert + st.CountUpdate + st.CountDelete,
				"SUM_TIMER_WRITE": st.TimerInsert + st.TimerUpdate + st.TimerDelete,
				"COUNT_FETCH":     st.CountRead, "SUM_TIMER_FETCH": st.TimerRead, "COUNT_INSERT": st.CountInsert, "SUM_TIMER_INSERT": st.TimerInsert,
				"COUNT_UPDATE": st.CountUpdate, "SUM_TIMER_UPDATE": st.TimerUpdate, "COUNT_DELETE": st.CountDelete, "SUM_TIMER_DELETE": st.TimerDelete,
			})
		}
		return perfRel(alias, cols, rows), true, nil
	case "table_lock_waits_summary_by_table":
		cols := []relColumn{
			vcol("OBJECT_TYPE", TypeVarchar, 32), vcol("OBJECT_SCHEMA", TypeVarchar, 64), vcol("OBJECT_NAME", TypeVarchar, 128),
			vcolInt("COUNT_STAR"), vcolInt("SUM_TIMER_WAIT"), vcolInt("MIN_TIMER_WAIT"), vcolInt("AVG_TIMER_WAIT"), vcolInt("MAX_TIMER_WAIT"),
			vcolInt("COUNT_READ"), vcolInt("SUM_TIMER_READ"), vcolInt("COUNT_WRITE"), vcolInt("SUM_TIMER_WRITE"),
			vcolInt("COUNT_READ_WITH_SHARED_LOCKS"), vcolInt("COUNT_READ_WITH_EXCLUSIVE_LOCKS"),
		}
		stats := db.perfSnapshotTableIO()
		var rows []map[string]any
		for _, s := range db.fkCatalogSchemasLocked() {
			st := stats[strings.ToLower(s.Name)]
			avg := int64(0)
			if st.LockWaitCnt > 0 {
				avg = st.LockWaitSum / st.LockWaitCnt
			}
			rows = append(rows, map[string]any{
				"OBJECT_TYPE": "TABLE", "OBJECT_SCHEMA": baseDirName(db.dir), "OBJECT_NAME": s.Name,
				"COUNT_STAR": st.LockWaitCnt, "SUM_TIMER_WAIT": st.LockWaitSum, "MIN_TIMER_WAIT": int64(0),
				"AVG_TIMER_WAIT": avg, "MAX_TIMER_WAIT": st.LockWaitSum,
				"COUNT_READ": int64(0), "SUM_TIMER_READ": int64(0), "COUNT_WRITE": st.LockWaitCnt, "SUM_TIMER_WRITE": st.LockWaitSum,
				"COUNT_READ_WITH_SHARED_LOCKS": int64(0), "COUNT_READ_WITH_EXCLUSIVE_LOCKS": int64(0),
			})
		}
		return perfRel(alias, cols, rows), true, nil
	case "memory_summary_global_by_event_name":
		cols := []relColumn{
			vcol("EVENT_NAME", TypeVarchar, 128), vcolInt("COUNT_ALLOC"), vcolInt("COUNT_FREE"),
			vcolInt("SUM_NUMBER_OF_BYTES_ALLOC"), vcolInt("SUM_NUMBER_OF_BYTES_FREE"),
			vcolInt("LOW_COUNT_USED"), vcolInt("CURRENT_COUNT_USED"), vcolInt("HIGH_COUNT_USED"),
			vcolInt("LOW_NUMBER_OF_BYTES_USED"), vcolInt("CURRENT_NUMBER_OF_BYTES_USED"), vcolInt("HIGH_NUMBER_OF_BYTES_USED"),
		}
		var tableBytes int64
		usedHigh := tableBytes
		for _, s := range db.fkCatalogSchemasLocked() {
			if t := db.tables[s.Name]; t != nil {
				tableBytes += int64(t.SlotCount()) * int64(s.RowWidth)
			}
		}
		if tableBytes > usedHigh {
			usedHigh = tableBytes
		}
		db.queryCacheMu.Lock()
		qcN := int64(len(db.queryCache))
		var qcBytes int64
		for _, e := range db.queryCache {
			if e != nil {
				qcBytes += int64(e.bytes)
			}
		}
		db.queryCacheMu.Unlock()
		var prepBytes int64
		for _, sql := range db.prepared {
			prepBytes += int64(len(sql) + 64)
		}
		prepN := int64(len(db.prepared))
		bp := db.bufferPoolCounters()
		rows := []map[string]any{
			{"EVENT_NAME": "memory/innodb/mkddb_rows", "COUNT_ALLOC": int64(1), "COUNT_FREE": int64(0),
				"SUM_NUMBER_OF_BYTES_ALLOC": tableBytes, "SUM_NUMBER_OF_BYTES_FREE": int64(0),
				"LOW_COUNT_USED": int64(0), "CURRENT_COUNT_USED": int64(1), "HIGH_COUNT_USED": int64(1),
				"LOW_NUMBER_OF_BYTES_USED": tableBytes, "CURRENT_NUMBER_OF_BYTES_USED": tableBytes, "HIGH_NUMBER_OF_BYTES_USED": usedHigh},
			{"EVENT_NAME": "memory/innodb/buf_buf_pool", "COUNT_ALLOC": int64(1), "COUNT_FREE": int64(0),
				"SUM_NUMBER_OF_BYTES_ALLOC": bp.bytes, "SUM_NUMBER_OF_BYTES_FREE": int64(0),
				"LOW_COUNT_USED": int64(0), "CURRENT_COUNT_USED": int64(1), "HIGH_COUNT_USED": int64(1),
				"LOW_NUMBER_OF_BYTES_USED": bp.bytes, "CURRENT_NUMBER_OF_BYTES_USED": bp.bytes, "HIGH_NUMBER_OF_BYTES_USED": bp.bytes},
			{"EVENT_NAME": "memory/sql/query_cache", "COUNT_ALLOC": qcN, "COUNT_FREE": int64(0),
				"SUM_NUMBER_OF_BYTES_ALLOC": qcBytes, "SUM_NUMBER_OF_BYTES_FREE": int64(0),
				"LOW_COUNT_USED": int64(0), "CURRENT_COUNT_USED": qcN, "HIGH_COUNT_USED": qcN,
				"LOW_NUMBER_OF_BYTES_USED": qcBytes, "CURRENT_NUMBER_OF_BYTES_USED": qcBytes, "HIGH_NUMBER_OF_BYTES_USED": qcBytes},
			{"EVENT_NAME": "memory/sql/prepared_stmt", "COUNT_ALLOC": prepN, "COUNT_FREE": int64(0),
				"SUM_NUMBER_OF_BYTES_ALLOC": prepBytes, "SUM_NUMBER_OF_BYTES_FREE": int64(0),
				"LOW_COUNT_USED": int64(0), "CURRENT_COUNT_USED": prepN, "HIGH_COUNT_USED": prepN,
				"LOW_NUMBER_OF_BYTES_USED": prepBytes, "CURRENT_NUMBER_OF_BYTES_USED": prepBytes, "HIGH_NUMBER_OF_BYTES_USED": prepBytes},
		}
		return perfRel(alias, cols, rows), true, nil
	case "mutex_instances":
		cols := []relColumn{vcol("NAME", TypeVarchar, 128), vcolInt("OBJECT_INSTANCE_BEGIN"), vcolInt("LOCKED_BY_THREAD_ID")}
		rows := []map[string]any{
			{"NAME": "wait/synch/mutex/mkddb/DB.mu", "OBJECT_INSTANCE_BEGIN": int64(1), "LOCKED_BY_THREAD_ID": nil},
			{"NAME": "wait/synch/mutex/mkddb/lockManager.mu", "OBJECT_INSTANCE_BEGIN": int64(2), "LOCKED_BY_THREAD_ID": nil},
		}
		return perfRel(alias, cols, rows), true, nil
	case "data_locks":
		cols := []relColumn{
			vcol("ENGINE", TypeVarchar, 32), vcol("ENGINE_LOCK_ID", TypeVarchar, 128), vcolInt("ENGINE_TRANSACTION_ID"),
			vcolInt("THREAD_ID"), vcolInt("EVENT_ID"), vcol("OBJECT_SCHEMA", TypeVarchar, 64),
			vcol("OBJECT_NAME", TypeVarchar, 128), vcol("INDEX_NAME", TypeVarchar, 128),
			vcol("LOCK_TYPE", TypeVarchar, 32), vcol("LOCK_MODE", TypeVarchar, 32), vcol("LOCK_STATUS", TypeVarchar, 16),
			vcol("LOCK_DATA", TypeVarchar, 128),
		}
		var rows []map[string]any
		if db.locks != nil {
			locks, _ := db.locks.snapshotLockRows()
			for _, l := range locks {
				th := db.ownerID
				if l.Owner != 0 {
					th = l.Owner
				}
				indexName := l.Index
				if indexName == "" {
					indexName = "PRIMARY"
				}
				lockID := fmt.Sprintf("%s:%d:%s", l.Table, l.Slot, l.Mode)
				lockData := strconv.FormatUint(l.Slot+1, 10)
				if l.Gap {
					lockID = fmt.Sprintf("%s:%s:%d-%d:%s", l.Table, indexName, l.Lo, l.Hi, l.Mode)
					if l.Hi == ^uint64(0) {
						lockData = fmt.Sprintf("%d..supremum", l.Lo+1)
					} else {
						lockData = fmt.Sprintf("%d..%d", l.Lo+1, l.Hi+1)
					}
				}
				rows = append(rows, map[string]any{
					"ENGINE": "mkddb", "ENGINE_LOCK_ID": lockID,
					"ENGINE_TRANSACTION_ID": int64(0), "THREAD_ID": int64(th), "EVENT_ID": nil,
					"OBJECT_SCHEMA": baseDirName(db.dir), "OBJECT_NAME": l.Table, "INDEX_NAME": indexName,
					"LOCK_TYPE": l.LockType, "LOCK_MODE": l.Mode, "LOCK_STATUS": "GRANTED", "LOCK_DATA": lockData,
				})
			}
		}
		return perfRel(alias, cols, rows), true, nil
	case "data_lock_waits":
		cols := []relColumn{
			vcol("ENGINE", TypeVarchar, 32), vcol("REQUESTING_ENGINE_LOCK_ID", TypeVarchar, 128),
			vcolInt("REQUESTING_ENGINE_TRANSACTION_ID"), vcolInt("REQUESTING_THREAD_ID"), vcolInt("REQUESTING_EVENT_ID"),
			vcolInt("REQUESTING_OBJECT_INSTANCE_BEGIN"), vcol("BLOCKING_ENGINE_LOCK_ID", TypeVarchar, 128),
			vcolInt("BLOCKING_ENGINE_TRANSACTION_ID"), vcolInt("BLOCKING_THREAD_ID"), vcolInt("BLOCKING_EVENT_ID"),
			vcolInt("BLOCKING_OBJECT_INSTANCE_BEGIN"),
		}
		var rows []map[string]any
		if db.locks != nil {
			_, waits := db.locks.snapshotLockRows()
			for _, w := range waits {
				rows = append(rows, map[string]any{
					"ENGINE": "mkddb", "REQUESTING_ENGINE_LOCK_ID": fmt.Sprintf("%d", w[0]),
					"REQUESTING_ENGINE_TRANSACTION_ID": int64(0), "REQUESTING_THREAD_ID": int64(w[0]),
					"REQUESTING_EVENT_ID": nil, "REQUESTING_OBJECT_INSTANCE_BEGIN": nil,
					"BLOCKING_ENGINE_LOCK_ID": fmt.Sprintf("%d", w[1]), "BLOCKING_ENGINE_TRANSACTION_ID": int64(0),
					"BLOCKING_THREAD_ID": int64(w[1]), "BLOCKING_EVENT_ID": nil, "BLOCKING_OBJECT_INSTANCE_BEGIN": nil,
				})
			}
		}
		return perfRel(alias, cols, rows), true, nil
	case "processlist":
		cols := []relColumn{
			vcolInt("ID"), vcol("USER", TypeVarchar, 64), vcol("HOST", TypeVarchar, 128),
			vcol("DB", TypeVarchar, 64), vcol("COMMAND", TypeVarchar, 32), vcolInt("TIME"),
			vcol("STATE", TypeVarchar, 64), vcol("INFO", TypeVarchar, 1024),
		}
		tid := db.ownerID
		if tid == 0 {
			tid = 1
		}
		cmd := db.lastCommand
		if cmd == "" {
			cmd = "Sleep"
		}
		rows := []map[string]any{{
			"ID": int64(tid), "USER": "root", "HOST": "localhost", "DB": baseDirName(db.dir),
			"COMMAND": cmd, "TIME": int64(0), "STATE": "", "INFO": db.lastSQL,
		}}
		return perfRel(alias, cols, rows), true, nil
	case "prepared_statements_instances":
		cols := []relColumn{
			vcolInt("OBJECT_INSTANCE_BEGIN"), vcolInt("STATEMENT_ID"), vcol("STATEMENT_NAME", TypeVarchar, 128),
			vcol("SQL_TEXT", TypeVarchar, 1024), vcolInt("PARAM_COUNT"), vcolInt("OWNER_THREAD_ID"),
			vcolInt("OWNER_EVENT_ID"), vcolInt("TIMER_PREPARE"), vcolInt("COUNT_REPREPARE"), vcolInt("COUNT_EXECUTE"),
			vcolInt("SUM_TIMER_EXECUTE"), vcolInt("MIN_TIMER_EXECUTE"), vcolInt("AVG_TIMER_EXECUTE"), vcolInt("MAX_TIMER_EXECUTE"),
			vcol("DIGEST", TypeVarchar, 64), vcol("DIGEST_TEXT", TypeVarchar, 1024),
		}
		names := make([]string, 0, len(db.prepared))
		for n := range db.prepared {
			names = append(names, n)
		}
		sort.Strings(names)
		rows := make([]map[string]any, 0, len(names))
		for i, n := range names {
			sql := db.prepared[n]
			dt := perfDigestSQL(sql)
			sum := sha256.Sum256([]byte(dt))
			rows = append(rows, map[string]any{
				"OBJECT_INSTANCE_BEGIN": int64(i + 1), "STATEMENT_ID": int64(i + 1), "STATEMENT_NAME": n,
				"SQL_TEXT": sql, "PARAM_COUNT": int64(strings.Count(sql, "?")), "OWNER_THREAD_ID": int64(1),
				"OWNER_EVENT_ID": nil, "TIMER_PREPARE": int64(0), "COUNT_REPREPARE": int64(0), "COUNT_EXECUTE": int64(0),
				"SUM_TIMER_EXECUTE": int64(0), "MIN_TIMER_EXECUTE": int64(0), "AVG_TIMER_EXECUTE": int64(0), "MAX_TIMER_EXECUTE": int64(0),
				"DIGEST": hex.EncodeToString(sum[:]), "DIGEST_TEXT": dt,
			})
		}
		return perfRel(alias, cols, rows), true, nil
	case "events_errors_summary_global_by_error":
		cols := []relColumn{
			vcolInt("ERROR_NUMBER"), vcol("ERROR_NAME", TypeVarchar, 128), vcol("SQL_STATE", TypeVarchar, 5),
			vcolInt("SUM_ERROR_RAISED"), vcolInt("SUM_ERROR_HANDLED"), vcolInt("FIRST_SEEN"), vcolInt("LAST_SEEN"),
			vcolInt("SUM_ERROR_RAISED_DURING"), vcolInt("SUM_ERROR_HANDLED_DURING"),
		}
		type werr struct {
			state string
			count int64
		}
		m := map[int]*werr{}
		for _, ev := range db.perfSnapshotEvents() {
			if ev.ErrNo == 0 {
				continue
			}
			w := m[ev.ErrNo]
			if w == nil {
				w = &werr{state: ev.SQLState}
				m[ev.ErrNo] = w
			}
			w.count++
		}
		for _, w := range db.Warnings() {
			if strings.EqualFold(w.Level, "Error") {
				we := m[w.Code]
				if we == nil {
					we = &werr{state: mysqlStateForCode(w.Code)}
					m[w.Code] = we
				}
				we.count++
			}
		}
		nums := make([]int, 0, len(m))
		for n := range m {
			nums = append(nums, n)
		}
		sort.Ints(nums)
		rows := make([]map[string]any, 0, len(nums))
		for _, n := range nums {
			we := m[n]
			rows = append(rows, map[string]any{
				"ERROR_NUMBER": int64(n), "ERROR_NAME": fmt.Sprintf("ER_ERROR_%d", n), "SQL_STATE": we.state,
				"SUM_ERROR_RAISED": we.count, "SUM_ERROR_HANDLED": int64(0), "FIRST_SEEN": int64(0), "LAST_SEEN": int64(0),
				"SUM_ERROR_RAISED_DURING": int64(0), "SUM_ERROR_HANDLED_DURING": int64(0),
			})
		}
		return perfRel(alias, cols, rows), true, nil
	case "replication_connection_status":
		cols := []relColumn{
			vcol("CHANNEL_NAME", TypeVarchar, 64), vcol("SERVICE_STATE", TypeVarchar, 32),
			vcol("SOURCE_HOST", TypeVarchar, 128), vcolInt("SOURCE_PORT"), vcol("SOURCE_UUID", TypeVarchar, 64),
			vcol("SOURCE_LOG_FILE", TypeVarchar, 128), vcolInt("SOURCE_LOG_POS"), vcol("RECEIVED_TRANSACTION_SET", TypeVarchar, 512),
			vcol("LAST_ERROR_MESSAGE", TypeVarchar, 512), vcolInt("LAST_ERROR_NUMBER"), vcolInt("LAST_HEARTBEAT_TIMESTAMP"),
			vcol("CONNECTION_STATUS", TypeVarchar, 32), vcol("AUTO_POSITION", TypeVarchar, 3),
		}
		var rows []map[string]any
		if db.core != nil {
			db.core.replMu.Lock()
			names := make([]string, 0, len(db.core.replChannels))
			for n := range db.core.replChannels {
				names = append(names, n)
			}
			sort.Strings(names)
			for _, n := range names {
				ch := db.core.replChannels[n]
				ch.mu.Lock()
				disp := ch.name
				if disp == "" {
					disp = n
				}
				state := "OFF"
				if ch.running {
					state = "ON"
				}
				conn := "OFF"
				if ch.connected {
					conn = "ON"
				}
				msg := ch.ioErr
				rows = append(rows, map[string]any{
					"CHANNEL_NAME": disp, "SERVICE_STATE": state, "SOURCE_HOST": ch.cfg.Host, "SOURCE_PORT": int64(ch.cfg.Port),
					"SOURCE_UUID": "", "SOURCE_LOG_FILE": ch.sourceLogFile, "SOURCE_LOG_POS": int64(ch.sourceLogPos),
					"RECEIVED_TRANSACTION_SET": "", "LAST_ERROR_MESSAGE": msg, "LAST_ERROR_NUMBER": int64(0),
					"LAST_HEARTBEAT_TIMESTAMP": int64(ch.lastEventTime.Unix()), "CONNECTION_STATUS": conn,
					"AUTO_POSITION": func() string {
						if ch.cfg.AutoPosition {
							return "1"
						}
						return "0"
					}(),
				})
				ch.mu.Unlock()
			}
			db.core.replMu.Unlock()
		}
		return perfRel(alias, cols, rows), true, nil
	case "replication_applier_status":
		cols := []relColumn{
			vcol("CHANNEL_NAME", TypeVarchar, 64), vcol("SERVICE_STATE", TypeVarchar, 32),
			vcolInt("REMAINING_DELAY"), vcolInt("COUNT_TRANSACTIONS_RETRIES"),
		}
		var rows []map[string]any
		if db.core != nil {
			db.core.replMu.Lock()
			for n, ch := range db.core.replChannels {
				ch.mu.Lock()
				disp := ch.name
				if disp == "" {
					disp = n
				}
				state := "OFF"
				if ch.running {
					state = "ON"
				}
				rows = append(rows, map[string]any{
					"CHANNEL_NAME": disp, "SERVICE_STATE": state,
					"REMAINING_DELAY": int64(0), "COUNT_TRANSACTIONS_RETRIES": int64(0),
				})
				ch.mu.Unlock()
			}
			db.core.replMu.Unlock()
		}
		return perfRel(alias, cols, rows), true, nil
	case "replication_applier_status_by_worker":
		cols := []relColumn{
			vcol("CHANNEL_NAME", TypeVarchar, 64), vcolInt("WORKER_ID"), vcolInt("THREAD_ID"),
			vcol("SERVICE_STATE", TypeVarchar, 32), vcol("LAST_ERROR_MESSAGE", TypeVarchar, 512),
			vcolInt("LAST_ERROR_NUMBER"), vcolInt("LAST_APPLIED_TRANSACTION"), vcolInt("APPLYING_TRANSACTION"),
		}
		var rows []map[string]any
		if db.core != nil {
			db.core.replMu.Lock()
			for n, ch := range db.core.replChannels {
				ch.mu.Lock()
				disp := ch.name
				if disp == "" {
					disp = n
				}
				state := "OFF"
				if ch.running {
					state = "ON"
				}
				rows = append(rows, map[string]any{
					"CHANNEL_NAME": disp, "WORKER_ID": int64(1), "THREAD_ID": int64(1), "SERVICE_STATE": state,
					"LAST_ERROR_MESSAGE": ch.sqlErr, "LAST_ERROR_NUMBER": int64(0), "LAST_APPLIED_TRANSACTION": int64(0), "APPLYING_TRANSACTION": int64(0),
				})
				ch.mu.Unlock()
			}
			db.core.replMu.Unlock()
		}
		return perfRel(alias, cols, rows), true, nil
	case "replication_group_members":
		cols := []relColumn{
			vcol("CHANNEL_NAME", TypeVarchar, 64), vcol("MEMBER_ID", TypeVarchar, 64), vcol("MEMBER_HOST", TypeVarchar, 128),
			vcolInt("MEMBER_PORT"), vcol("MEMBER_STATE", TypeVarchar, 32), vcol("MEMBER_ROLE", TypeVarchar, 32),
			vcol("MEMBER_VERSION", TypeVarchar, 64), vcol("MEMBER_COMMUNICATION_STACK", TypeVarchar, 32),
		}
		return perfRel(alias, cols, db.GroupMembersRows()), true, nil
	case "replication_group_member_stats":
		cols := []relColumn{
			vcol("CHANNEL_NAME", TypeVarchar, 64), vcol("VIEW_ID", TypeVarchar, 64), vcol("MEMBER_ID", TypeVarchar, 64),
			vcolInt("COUNT_TRANSACTIONS_IN_QUEUE"), vcolInt("COUNT_TRANSACTIONS_CHECKED"), vcolInt("COUNT_CONFLICTS_DETECTED"),
			vcolInt("COUNT_TRANSACTIONS_ROWS_VALIDATING"), vcol("TRANSACTIONS_COMMITTED_ALL_MEMBERS", TypeVarchar, 512),
			vcolInt("LAST_CONFLICT_FREE_TRANSACTION"), vcol("COUNT_TRANSACTIONS_REMOTE_IN_APPLIER_QUEUE", TypeVarchar, 32),
			vcolInt("COUNT_TRANSACTIONS_REMOTE_APPLIED"), vcolInt("COUNT_TRANSACTIONS_LOCAL_PROPOSED"), vcolInt("COUNT_TRANSACTIONS_LOCAL_ROLLBACK"),
		}
		return perfRel(alias, cols, db.GroupMemberStatsRows()), true, nil
	case "socket_instances":
		cols := []relColumn{
			vcol("EVENT_NAME", TypeVarchar, 128), vcolInt("OBJECT_INSTANCE_BEGIN"), vcolInt("THREAD_ID"),
			vcolInt("SOCKET_ID"), vcol("IP", TypeVarchar, 64), vcolInt("PORT"), vcol("STATE", TypeVarchar, 16),
		}
		sockets := db.perfSocketSnapshot()
		sort.Slice(sockets, func(i, j int) bool { return sockets[i].ID < sockets[j].ID })
		var rows []map[string]any
		for _, s := range sockets {
			if s.Closed {
				continue
			}
			rows = append(rows, map[string]any{
				"EVENT_NAME": "wait/io/socket/sql/client_connection", "OBJECT_INSTANCE_BEGIN": int64(s.ID),
				"THREAD_ID": int64(s.ThreadID), "SOCKET_ID": int64(s.ID), "IP": s.IP,
				"PORT": s.Port, "STATE": s.State,
			})
		}
		return perfRel(alias, cols, rows), true, nil
	case "socket_summary_by_instance":
		cols := []relColumn{
			vcol("EVENT_NAME", TypeVarchar, 128), vcolInt("OBJECT_INSTANCE_BEGIN"),
			vcolInt("COUNT_READ"), vcolInt("SUM_TIMER_WAIT"), vcolInt("MIN_TIMER_WAIT"), vcolInt("AVG_TIMER_WAIT"), vcolInt("MAX_TIMER_WAIT"),
			vcolInt("COUNT_WRITE"), vcolInt("SUM_NUMBER_OF_BYTES_READ"), vcolInt("SUM_NUMBER_OF_BYTES_WRITE"),
			vcolInt("COUNT_MISC"), vcolInt("SUM_TIMER_MISC"), vcolInt("MIN_TIMER_MISC"), vcolInt("AVG_TIMER_MISC"), vcolInt("MAX_TIMER_MISC"),
		}
		sockets := db.perfSocketSnapshot()
		sort.Slice(sockets, func(i, j int) bool { return sockets[i].ID < sockets[j].ID })
		var rows []map[string]any
		for _, s := range sockets {
			avgR := int64(0)
			if s.ReadOps > 0 {
				avgR = s.ReadTime / s.ReadOps
			}
			avgW := int64(0)
			if s.WriteOps > 0 {
				avgW = s.WrTime / s.WriteOps
			}
			totalDur := s.ReadTime + s.WrTime
			rows = append(rows, map[string]any{
				"EVENT_NAME": "wait/io/socket/sql/client_connection", "OBJECT_INSTANCE_BEGIN": int64(s.ID),
				"COUNT_READ": int64(s.ReadOps), "SUM_TIMER_WAIT": totalDur, "MIN_TIMER_WAIT": min64(s.ReadMin, s.WrMin),
				"AVG_TIMER_WAIT": (avgR + avgW) / 2, "MAX_TIMER_WAIT": max64(s.ReadMax, s.WrMax),
				"COUNT_WRITE": int64(s.WriteOps), "SUM_NUMBER_OF_BYTES_READ": s.ReadBytes,
				"SUM_NUMBER_OF_BYTES_WRITE": s.WrBytes, "COUNT_MISC": int64(0),
				"SUM_TIMER_MISC": int64(0), "MIN_TIMER_MISC": int64(0), "AVG_TIMER_MISC": int64(0), "MAX_TIMER_MISC": int64(0),
			})
		}
		return perfRel(alias, cols, rows), true, nil
	case "socket_summary_by_event_name":
		cols := []relColumn{
			vcol("EVENT_NAME", TypeVarchar, 128),
			vcolInt("COUNT_READ"), vcolInt("SUM_TIMER_WAIT"), vcolInt("MIN_TIMER_WAIT"), vcolInt("AVG_TIMER_WAIT"), vcolInt("MAX_TIMER_WAIT"),
			vcolInt("COUNT_WRITE"), vcolInt("SUM_NUMBER_OF_BYTES_READ"), vcolInt("SUM_NUMBER_OF_BYTES_WRITE"),
			vcolInt("COUNT_MISC"), vcolInt("SUM_TIMER_MISC"), vcolInt("MIN_TIMER_MISC"), vcolInt("AVG_TIMER_MISC"), vcolInt("MAX_TIMER_MISC"),
		}
		sockets := db.perfSocketSnapshot()
		var (
			readOps, writeOps, readBytes, writeBytes int64
			readTime, writeTime, readMin, readMax    int64
			writeMin, writeMax                       int64
			first                                    = true
		)
		for _, s := range sockets {
			readOps += s.ReadOps
			writeOps += s.WriteOps
			readBytes += s.ReadBytes
			writeBytes += s.WrBytes
			readTime += s.ReadTime
			writeTime += s.WrTime
			if s.ReadOps > 0 {
				if first || s.ReadMin < readMin {
					readMin = s.ReadMin
				}
				if first || s.ReadMax > readMax {
					readMax = s.ReadMax
				}
			}
			if s.WriteOps > 0 {
				if first || s.WrMin < writeMin {
					writeMin = s.WrMin
				}
				if first || s.WrMax > writeMax {
					writeMax = s.WrMax
				}
			}
			if s.ReadOps > 0 || s.WriteOps > 0 {
				first = false
			}
		}
		var rows []map[string]any
		if readOps > 0 || writeOps > 0 {
			avgR, avgW := int64(0), int64(0)
			if readOps > 0 {
				avgR = readTime / readOps
			}
			if writeOps > 0 {
				avgW = writeTime / writeOps
			}
			rows = append(rows, map[string]any{
				"EVENT_NAME": "wait/io/socket/sql/client_connection",
				"COUNT_READ": int64(readOps), "SUM_TIMER_WAIT": readTime + writeTime, "MIN_TIMER_WAIT": min64(readMin, writeMin),
				"AVG_TIMER_WAIT": (avgR + avgW) / 2, "MAX_TIMER_WAIT": max64(readMax, writeMax),
				"COUNT_WRITE": int64(writeOps), "SUM_NUMBER_OF_BYTES_READ": readBytes,
				"SUM_NUMBER_OF_BYTES_WRITE": writeBytes, "COUNT_MISC": int64(0),
				"SUM_TIMER_MISC": int64(0), "MIN_TIMER_MISC": int64(0), "AVG_TIMER_MISC": int64(0), "MAX_TIMER_MISC": int64(0),
			})
		}
		return perfRel(alias, cols, rows), true, nil
	case "metadata_locks":
		cols := []relColumn{
			vcol("OBJECT_TYPE", TypeVarchar, 32), vcol("OBJECT_SCHEMA", TypeVarchar, 64), vcol("OBJECT_NAME", TypeVarchar, 128),
			vcol("LOCK_TYPE", TypeVarchar, 32), vcol("LOCK_DURATION", TypeVarchar, 32), vcol("LOCK_STATUS", TypeVarchar, 32),
			vcol("SOURCE", TypeVarchar, 64), vcolInt("OWNER_THREAD_ID"), vcolInt("OWNER_EVENT_ID"),
		}
		return perfRel(alias, cols, nil), true, nil
	}
	return nil, false, nil
}
