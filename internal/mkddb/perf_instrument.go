package mkddb

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/query"
)

const perfEventLimit = 256

func ringAppend[T any](buf *[]T, head *int, limit int, ev T) {
	if len(*buf) < limit {
		*buf = append(*buf, ev)
		return
	}
	(*buf)[*head] = ev
	*head = (*head + 1) % limit
}

func ringSnapshot[T any](buf []T, head, limit int) []T {
	if len(buf) == 0 {
		return nil
	}
	if len(buf) < limit || head == 0 {
		return append([]T(nil), buf...)
	}
	out := make([]T, 0, len(buf))
	out = append(out, buf[head:]...)
	out = append(out, buf[:head]...)
	return out
}

// perfVersion performs no work; retained only as a compile-time anchor for the
// ring helpers below.
const perfVersion = 1

type perfStageEvent struct {
	ThreadID  uint64
	EventID   uint64
	Name      string
	TimerWait uint64
	Time      time.Time
}

type perfWaitEvent struct {
	ThreadID   uint64
	EventID    uint64
	Name       string
	ObjectType string
	Schema     string
	Table      string
	Index      string
	TimerWait  uint64
	Success    bool
	ErrNo      int
	Time       time.Time
}

type perfTableIOStat struct {
	CountStar   int64
	TimerTotal  int64
	CountRead   int64
	RowsRead    int64
	TimerRead   int64
	CountInsert int64
	TimerInsert int64
	CountUpdate int64
	TimerUpdate int64
	CountDelete int64
	TimerDelete int64
	LockCount   int64
	LockTimer   int64
	LockWaitCnt int64
	LockWaitSum int64
}

var perfConsumerDefaults = []string{
	"global_instrumentation", "thread_instrumentation", "statements_digest",
	"events_statements_current", "events_statements_history", "events_statements_history_long",
	"events_transactions_current", "events_transactions_history", "events_transactions_history_long",
	"events_waits_current", "events_waits_history", "events_waits_history_long",
	"events_stages_current", "events_stages_history", "events_stages_history_long",
	"events_errors_summary_global_by_error", "events_errors_summary_by_account_by_error",
	"events_errors_summary_by_user_by_error", "events_errors_summary_by_host_by_error",
}

var perfInstrumentNames = []string{
	"statement/sql/select", "statement/sql/insert", "statement/sql/update", "statement/sql/delete",
	"statement/sql/create", "statement/sql/drop", "statement/sql/alter", "statement/sql/show",
	"statement/sql/transaction", "statement/sql/commit", "statement/sql/rollback", "statement/sql/error",
	"stage/sql/parsing", "stage/sql/optimizing", "stage/sql/executing", "stage/sql/starting",
	"stage/sql/end", "stage/sql/fetching", "stage/sql/sending_data",
	"wait/io/file/sql/datafile", "wait/io/file/sql/wal", "wait/io/file/sql/hist",
	"wait/io/file/sql/btree", "wait/io/file/sql/binlog", "wait/io/file/sql/catalog",
	"wait/io/table/sql/handler", "wait/lock/table/sql/handler", "wait/lock/row/mkddb/lock",
	"wait/lock/metadata/sql/mdl", "wait/synch/mutex/mkddb/DB.mu", "transaction",
}

func perfConsumerOnLocked(c *dbCore, name string) bool {
	if c.perfConsumers == nil {
		c.perfConsumers = map[string]bool{}
	}
	if v, ok := c.perfConsumers[name]; ok {
		return v
	}
	return true
}

func perfInstrumentStateLocked(c *dbCore, name string) (enabled, timed bool) {
	if c.perfInstruments == nil {
		c.perfInstruments = map[string]map[string]string{}
	}
	st, ok := c.perfInstruments[name]
	if !ok {
		return true, true
	}
	en := strings.ToUpper(st["ENABLED"])
	tm := strings.ToUpper(st["TIMED"])
	return en != "NO" && en != "OFF" && en != "0" && en != "FALSE",
		tm != "NO" && tm != "OFF" && tm != "0" && tm != "FALSE"
}

func (db *DB) perfThreadID() uint64 {
	if db == nil || db.ownerID == 0 {
		return 1
	}
	return db.ownerID
}

func (db *DB) perfConsumerOn(name string) bool {
	if db == nil || db.core == nil {
		return true
	}
	db.core.perfMu.Lock()
	defer db.core.perfMu.Unlock()
	return perfConsumerOnLocked(db.core, name)
}

func (db *DB) recordPerfStage(name string, dur time.Duration, at time.Time) {
	if db == nil || db.core == nil || db.snapshotID != 0 {
		return
	}
	c := db.core
	c.perfMu.Lock()
	defer c.perfMu.Unlock()
	if !perfConsumerOnLocked(c, "global_instrumentation") {
		return
	}
	if !perfConsumerOnLocked(c, "events_stages_history") && !perfConsumerOnLocked(c, "events_stages_history_long") &&
		!perfConsumerOnLocked(c, "events_stages_current") {
		return
	}
	en, _ := perfInstrumentStateLocked(c, name)
	if !en {
		return
	}
	c.perfStageSeq++
	durNs := uint64(dur.Nanoseconds())
	if durNs == 0 {
		durNs = 1
	}
	ev := perfStageEvent{ThreadID: db.perfThreadID(), EventID: c.perfStageSeq, Name: name, TimerWait: durNs, Time: at}
	ringAppend(&c.perfStages, &c.perfStagesHead, perfEventLimit, ev)
}

func (db *DB) recordPerfWait(name, objectType, table, index string, dur time.Duration, success bool, errno int) {
	if db == nil || db.core == nil || db.snapshotID != 0 {
		return
	}
	c := db.core
	c.perfMu.Lock()
	defer c.perfMu.Unlock()
	if !perfConsumerOnLocked(c, "global_instrumentation") {
		return
	}
	if !perfConsumerOnLocked(c, "events_waits_history") && !perfConsumerOnLocked(c, "events_waits_history_long") &&
		!perfConsumerOnLocked(c, "events_waits_current") {
		return
	}
	en, _ := perfInstrumentStateLocked(c, name)
	if !en {
		return
	}
	c.perfWaitSeq++
	durNs := uint64(dur.Nanoseconds())
	if durNs == 0 {
		durNs = 1
	}
	ev := perfWaitEvent{ThreadID: db.perfThreadID(), EventID: c.perfWaitSeq, Name: name,
		ObjectType: objectType, Schema: baseDirName(db.dir), Table: table, Index: index,
		TimerWait: durNs, Success: success, ErrNo: errno, Time: time.Now()}
	ringAppend(&c.perfWaits, &c.perfWaitsHead, perfEventLimit, ev)
}

func (c *dbCore) perfTableStatLocked(table string) *perfTableIOStat {
	if c.perfTableIO == nil {
		c.perfTableIO = map[string]*perfTableIOStat{}
	}
	table = strings.ToLower(table)
	st := c.perfTableIO[table]
	if st == nil {
		st = &perfTableIOStat{}
		c.perfTableIO[table] = st
	}
	return st
}

func (c *dbCore) noteTableIO(table, op string, rows int64, dur time.Duration) {
	if c == nil || table == "" {
		return
	}
	ns := dur.Nanoseconds()
	if ns <= 0 {
		ns = 1
	}
	if rows < 0 {
		rows = 0
	}
	c.perfMu.Lock()
	defer c.perfMu.Unlock()
	st := c.perfTableStatLocked(table)
	st.CountStar++
	st.TimerTotal += ns
	switch op {
	case "read":
		st.CountRead++
		st.RowsRead += rows
		st.TimerRead += ns
	case "insert":
		st.CountInsert++
		st.TimerInsert += ns
	case "update":
		st.CountUpdate++
		st.TimerUpdate += ns
	case "delete":
		st.CountDelete++
		st.TimerDelete += ns
	}
}

func (db *DB) notePerfDML(st *query.Statement, sql string, affected int64, dur time.Duration) {
	if db == nil || db.core == nil || st == nil || affected < 0 {
		return
	}
	table := ""
	op := st.Kind
	switch st.Kind {
	case "insert", "replace":
		if st.Insert != nil {
			table = cleanTableToken(st.Insert.Table)
		}
	case "update":
		if st.Update != nil {
			table = cleanTableToken(st.Update.Table)
		}
	case "delete":
		if st.Delete != nil {
			table = cleanTableToken(st.Delete.Table)
		}
	default:
		return
	}
	if table != "" {
		db.core.noteTableIO(table, op, affected, dur)
	}
}

func (db *DB) notePerfLockWait(table string, dur time.Duration, err error) {
	if db == nil || db.core == nil {
		return
	}
	ns := dur.Nanoseconds()
	if ns <= 0 {
		ns = 1
	}
	db.core.perfMu.Lock()
	st := db.core.perfTableStatLocked(table)
	st.LockWaitCnt++
	st.LockWaitSum += ns
	db.core.perfMu.Unlock()
	errno := 0
	success := err == nil
	if err != nil {
		errno = 1205
		if strings.Contains(strings.ToLower(err.Error()), "deadlock") {
			errno = 1213
		}
	}
	db.recordPerfWait("wait/lock/row/mkddb/lock", "TABLE", table, "PRIMARY", dur, success, errno)
}

func (db *DB) perfSnapshotStages() []perfStageEvent {
	if db == nil || db.core == nil {
		return nil
	}
	db.core.perfMu.Lock()
	defer db.core.perfMu.Unlock()
	return ringSnapshot(db.core.perfStages, db.core.perfStagesHead, perfEventLimit)
}

func (db *DB) perfSnapshotWaits() []perfWaitEvent {
	if db == nil || db.core == nil {
		return nil
	}
	db.core.perfMu.Lock()
	defer db.core.perfMu.Unlock()
	return ringSnapshot(db.core.perfWaits, db.core.perfWaitsHead, perfEventLimit)
}

func (db *DB) perfSnapshotTableIO() map[string]perfTableIOStat {
	out := map[string]perfTableIOStat{}
	if db == nil || db.core == nil {
		return out
	}
	db.core.perfMu.Lock()
	defer db.core.perfMu.Unlock()
	for k, v := range db.core.perfTableIO {
		out[k] = *v
	}
	return out
}

func (db *DB) perfSetupConsumerRows() [][]any {
	c := db.core
	c.perfMu.Lock()
	defer c.perfMu.Unlock()
	rows := make([][]any, 0, len(perfConsumerDefaults))
	for _, n := range perfConsumerDefaults {
		en := "YES"
		if !perfConsumerOnLocked(c, n) {
			en = "NO"
		}
		rows = append(rows, []any{n, en})
	}
	return rows
}

func (db *DB) perfSetupInstrumentRows() [][]any {
	c := db.core
	c.perfMu.Lock()
	defer c.perfMu.Unlock()
	rows := make([][]any, 0, len(perfInstrumentNames))
	for _, n := range perfInstrumentNames {
		en, tm := perfInstrumentStateLocked(c, n)
		enS, tmS := "YES", "YES"
		if !en {
			enS = "NO"
		}
		if !tm {
			tmS = "NO"
		}
		rows = append(rows, []any{n, enS, tmS, "mkddb instrument"})
	}
	return rows
}

var (
	rePerfSetupUpdate = regexp.MustCompile(`(?is)^\s*update\s+performance_schema\.(setup_[a-z_]+)\s+set\s+(.+?)(?:\s+where\s+(.+?))?\s*;?\s*$`)
	rePerfSetupWhere  = regexp.MustCompile(`(?is)name\s*(=|like)\s*'((?:[^'\\]|\\.)*)'`)
	rePerfTruncate    = regexp.MustCompile(`(?is)^\s*truncate\s+(?:table\s+)?performance_schema\.([a-z0-9_]+)\s*;?\s*$`)
)

// execPerfSetupSQL intercepts UPDATE performance_schema.setup_* and TRUNCATE
// performance_schema.* statements so containment/consumers are mutable and
// history tables can be cleared like MySQL.
func (db *DB) execPerfSetupSQL(st *query.Statement, sql string) (Result, bool, error) {
	trimmed := strings.TrimSpace(sql)
	if !strings.Contains(strings.ToLower(trimmed), "performance_schema.") {
		return Result{}, false, nil
	}
	if m := rePerfSetupUpdate.FindStringSubmatch(trimmed); m != nil {
		table := strings.ToLower(m[1])
		setPart := strings.TrimSpace(m[2])
		wherePart := strings.TrimSpace(m[3])
		assigns := splitTopLevelCommaSQL(setPart)
		assignMap := map[string]string{}
		for _, a := range assigns {
			eq := findTopLevelAssign(a)
			if eq < 0 {
				continue
			}
			col := strings.ToUpper(strings.TrimSpace(a[:eq]))
			val := strings.ToUpper(strings.Trim(strings.TrimSpace(a[eq+1:]), "'\"` "))
			assignMap[col] = val
		}
		var pattern string
		var likeMode bool
		if wherePart != "" {
			if wm := rePerfSetupWhere.FindStringSubmatch(wherePart); wm != nil {
				likeMode = strings.EqualFold(wm[1], "like")
				pattern = wm[2]
			}
		}
		c := db.core
		c.perfMu.Lock()
		defer c.perfMu.Unlock()
		affected := int64(0)
		switch table {
		case "setup_consumers":
			if c.perfConsumers == nil {
				c.perfConsumers = map[string]bool{}
			}
			for _, n := range perfConsumerDefaults {
				if pattern != "" {
					matched := n == pattern
					if likeMode {
						matched = likeSQL(pattern, n)
					}
					if !matched {
						continue
					}
				}
				if v, ok := assignMap["ENABLED"]; ok {
					on := v != "NO" && v != "OFF" && v != "0" && v != "FALSE"
					if perfConsumerOnLocked(c, n) != on {
						affected++
					}
					c.perfConsumers[n] = on
				}
				affected++
			}
		case "setup_instruments":
			if c.perfInstruments == nil {
				c.perfInstruments = map[string]map[string]string{}
			}
			for _, n := range perfInstrumentNames {
				if pattern != "" {
					matched := n == pattern
					if likeMode {
						matched = likeSQL(pattern, n)
					}
					if !matched {
						continue
					}
				}
				st := c.perfInstruments[n]
				if st == nil {
					st = map[string]string{"ENABLED": "YES", "TIMED": "YES"}
					c.perfInstruments[n] = st
				}
				if v, ok := assignMap["ENABLED"]; ok {
					st["ENABLED"] = v
				}
				if v, ok := assignMap["TIMED"]; ok {
					st["TIMED"] = v
				}
				affected++
			}
		default:
			return Result{RowsAffected: 0}, true, nil
		}
		return Result{RowsAffected: affected, Message: fmt.Sprintf("Rows matched: %d  Changed: %d  Warnings: 0", affected, affected)}, true, nil
	}
	if m := rePerfTruncate.FindStringSubmatch(trimmed); m != nil {
		name := strings.ToLower(m[1])
		c := db.core
		c.perfMu.Lock()
		defer c.perfMu.Unlock()
		switch name {
		case "events_statements_history", "events_statements_history_long", "events_statements_current":
			c.perfStmts = nil
			c.perfStmtsHead = 0
		case "events_statements_summary_by_digest":
			c.perfDigests = map[string]*perfDigestStat{}
			c.perfStmts = nil
			c.perfStmtsHead = 0
		case "events_transactions_history", "events_transactions_history_long", "events_transactions_current":
			c.perfTxs = nil
			c.perfTxsHead = 0
		case "events_stages_history", "events_stages_history_long", "events_stages_current":
			c.perfStages = nil
			c.perfStagesHead = 0
		case "events_waits_history", "events_waits_history_long", "events_waits_current":
			c.perfWaits = nil
			c.perfWaitsHead = 0
		case "table_io_waits_summary_by_table", "table_lock_waits_summary_by_table":
			c.perfTableIO = map[string]*perfTableIOStat{}
		case "events_errors_summary_global_by_error":
			db.clearWarnings()
		default:
			return Result{}, true, &mysqlDiagnosticError{code: 1105, state: "HY000", message: fmt.Sprintf("Cannot truncate performance_schema.%s", name)}
		}
		return Result{RowsAffected: 0, Message: fmt.Sprintf("Truncated performance_schema.%s", name)}, true, nil
	}
	return Result{}, false, nil
}
