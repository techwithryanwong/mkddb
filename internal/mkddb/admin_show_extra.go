package mkddb

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

func (db *DB) showStatusRows(pat string) [][]any {
	var uptime int64
	if db.core != nil && db.core.openedAt > 0 {
		uptime = time.Now().Unix() - db.core.openedAt
		if uptime < 0 {
			uptime = 0
		}
	}
	var q, sel, ins, upd, del, com, rb int64
	var bytesRecv, bytesSent, conns, threadsConn, aborted int64
	if db.core != nil {
		q = db.core.statQuestions.Load()
		sel = db.core.statSelects.Load()
		ins = db.core.statInserts.Load()
		upd = db.core.statUpdates.Load()
		del = db.core.statDeletes.Load()
		com = db.core.statCommits.Load()
		rb = db.core.statRollbacks.Load()
		bytesRecv = db.core.statBytesReceived.Load()
		bytesSent = db.core.statBytesSent.Load()
		conns = db.core.statConnections.Load()
		threadsConn = db.core.statThreadsConnected.Load()
		aborted = db.core.statAbortedConnects.Load()
	}
	if threadsConn < 1 {
		threadsConn = 1
	}
	if conns < 1 {
		conns = 1
	}
	bp := db.bufferPoolCounters()
	vals := map[string]string{
		"Uptime":                    fmt.Sprintf("%d", uptime),
		"Threads_connected":         fmt.Sprintf("%d", threadsConn),
		"Threads_running":           "1",
		"Threads_cached":            "0",
		"Connections":               fmt.Sprintf("%d", conns),
		"Aborted_connects":          fmt.Sprintf("%d", aborted),
		"Questions":                 fmt.Sprintf("%d", q),
		"Queries":                   fmt.Sprintf("%d", q),
		"Com_select":                fmt.Sprintf("%d", sel),
		"Com_insert":                fmt.Sprintf("%d", ins),
		"Com_update":                fmt.Sprintf("%d", upd),
		"Com_delete":                fmt.Sprintf("%d", del),
		"Com_commit":                fmt.Sprintf("%d", com),
		"Com_rollback":              fmt.Sprintf("%d", rb),
		"Slow_queries":              "0",
		"Bytes_received":            fmt.Sprintf("%d", bytesRecv),
		"Bytes_sent":                fmt.Sprintf("%d", bytesSent),
		"Open_tables":               fmt.Sprintf("%d", len(db.tables)+len(db.tempTables)),
		"Opened_tables":             fmt.Sprintf("%d", len(db.tables)),
		"Uptime_since_flush_status": fmt.Sprintf("%d", uptime),
	}
	if db.core != nil {
		vals["mkddb_pool_wait_ns"] = int64Str(db.core.statPoolWaitNS.Load())
		vals["mkddb_streamed_dml_scans"] = fmt.Sprintf("%d", db.core.streamedDMLScans.Load())
		vals["mkddb_streamed_dml_rows_matched"] = fmt.Sprintf("%d", db.core.streamedDMLMatched.Load())
		vals["mkddb_index_candidate_slots"] = fmt.Sprintf("%d", db.core.indexCandidateSlots.Load())
		vals["mkddb_index_base_builds"] = fmt.Sprintf("%d", db.core.indexBaseBuilds.Load())
		vals["mkddb_index_delta_entries"] = fmt.Sprintf("%d", db.core.indexDeltaEntries.Load())
		vals["mkddb_index_compactions"] = fmt.Sprintf("%d", db.core.indexCompactions.Load())
		vals["mkddb_subquery_cache_builds"] = fmt.Sprintf("%d", db.core.subqueryCacheBuilds.Load())
		vals["mkddb_correlated_agg_builds"] = fmt.Sprintf("%d", db.core.correlatedAggBuilds.Load())
		vals["mkddb_correlated_agg_inner_rows"] = fmt.Sprintf("%d", db.core.correlatedAggInnerRows.Load())
		vals["mkddb_correlated_agg_probes"] = fmt.Sprintf("%d", db.core.correlatedAggProbes.Load())
		vals["mkddb_join_candidates"] = fmt.Sprintf("%d", db.core.joinCandidates.Load())
		vals["mkddb_topk_streamed"] = fmt.Sprintf("%d", db.core.topKStreamed.Load())
		vals["mkddb_stream_groups_built"] = fmt.Sprintf("%d", db.core.streamGroupsBuilt.Load())
		vals["mkddb_plan_cache_hits"] = fmt.Sprintf("%d", db.core.planCacheHits.Load())
		vals["mkddb_plan_cache_misses"] = fmt.Sprintf("%d", db.core.planCacheMisses.Load())
		for k, v := range db.ReadPathCounters().statusVals() {
			vals[k] = v
		}
		for k, v := range db.WritePathCounters().statusVals() {
			vals[k] = v
		}
	}
	for k, v := range bp.statusVals() {
		vals[k] = v
	}
	for k, v := range db.GroupStatusVals() {
		vals[k] = v
	}
	for k, v := range db.SemiSyncStatusRows() {
		vals[k] = v
	}
	keys := make([]string, 0, len(vals))
	for k := range vals {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var rows [][]any
	for _, k := range keys {
		if pat != "" && !likeSQL(pat, k) {
			continue
		}
		rows = append(rows, []any{k, vals[k]})
	}
	return rows
}

func (db *DB) showCollationResult(sql string) *ResultSet {
	pat := parseQuotedPattern(sql)
	defs := append([]mysqlCollationDef(nil), mysqlCollationDefs...)
	sort.Slice(defs, func(i, j int) bool { return defs[i].Name < defs[j].Name })
	rows := make([][]any, 0, len(defs))
	for _, d := range defs {
		if pat != "" && !likeSQL(pat, d.Name) {
			continue
		}
		def := ""
		if d.Default {
			def = "Yes"
		}
		rows = append(rows, []any{d.Name, d.Charset, int64(d.ID), def, "Yes", int64(1)})
	}
	return &ResultSet{Columns: []string{"Collation", "Charset", "Id", "Default", "Compiled", "Sortlen"}, Rows: rows}
}

func (db *DB) showOpenTablesResult() *ResultSet {
	names := db.TableNames()
	vnames := make([]string, 0, len(db.views))
	for n := range db.views {
		vnames = append(vnames, n)
	}
	sort.Strings(vnames)
	for _, n := range vnames {
		found := false
		for _, e := range names {
			if e == n {
				found = true
				break
			}
		}
		if !found {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	rows := make([][]any, 0, len(names))
	for _, n := range names {
		rows = append(rows, []any{baseDirName(db.dir), n, int64(0), int64(0)})
	}
	return &ResultSet{Columns: []string{"Database", "Table", "In_use", "Name_locked"}, Rows: rows}
}

func routineDefinerSQL(d string) string {
	if d == "" {
		d = "root@localhost"
	}
	if i := strings.IndexByte(d, '@'); i >= 0 {
		return "`" + d[:i] + "`@`" + d[i+1:] + "`"
	}
	return "`" + d + "`@`localhost`"
}

func (db *DB) showCreateRoutineSQL(kind, name string) string {
	n := cleanTableToken(name)
	rd := db.routines[n]
	if rd == nil {
		return ""
	}
	if rd.Kind == "udf" {
		agg := ""
		if rd.Aggregate {
			agg = "AGGREGATE "
		}
		rt := strings.ToLower(rd.ReturnType)
		if rt == "" {
			rt = "int"
		}
		return fmt.Sprintf("CREATE %sFUNCTION `%s` RETURNS %s SONAME '%s'", agg, rd.Name, rt, rd.Library)
	}
	params := rd.ParamsSQL
	definer := routineDefinerSQL(rd.Definer)
	body := trimStoredRoutineBody(rd.BodySQL)
	if rd.Kind == "function" || kind == "function" {
		rt := strings.ToLower(rd.ReturnType)
		if rt == "" {
			rt = "int"
		}
		if body == "" {
			body = "RETURN NULL"
		} else if !strings.HasPrefix(strings.ToUpper(body), "BEGIN") && !strings.HasPrefix(strings.ToUpper(body), "RETURN") {
			body = "RETURN " + body
		}
		var b strings.Builder
		fmt.Fprintf(&b, "CREATE DEFINER=%s FUNCTION `%s`(%s) RETURNS %s", definer, rd.Name, params, rt)
		if rd.Deterministic {
			b.WriteString("\n    DETERMINISTIC")
		}
		if rd.DataAccess != "" && !strings.EqualFold(rd.DataAccess, "CONTAINS SQL") {
			b.WriteString("\n    " + strings.ToUpper(rd.DataAccess))
		}
		if rd.Security != "" && !strings.EqualFold(rd.Security, "DEFINER") {
			b.WriteString("\n    SQL SECURITY " + strings.ToUpper(rd.Security))
		}
		if rd.Comment != "" {
			b.WriteString("\n    COMMENT '" + strings.ReplaceAll(rd.Comment, "'", "''") + "'")
		}
		b.WriteString("\n" + body)
		return b.String()
	}
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE DEFINER=%s PROCEDURE `%s`(%s)", definer, rd.Name, params)
	if rd.DataAccess != "" && !strings.EqualFold(rd.DataAccess, "CONTAINS SQL") {
		b.WriteString("\n    " + strings.ToUpper(rd.DataAccess))
	}
	if rd.Security != "" && !strings.EqualFold(rd.Security, "DEFINER") {
		b.WriteString("\n    SQL SECURITY " + strings.ToUpper(rd.Security))
	}
	if rd.Comment != "" {
		b.WriteString("\n    COMMENT '" + strings.ReplaceAll(rd.Comment, "'", "''") + "'")
	}
	b.WriteString("\n" + body)
	return b.String()
}

func (db *DB) showCreateTriggerSQL(name string) string {
	n := cleanTableToken(name)
	tr := db.triggers[n]
	if tr == nil {
		return ""
	}
	return fmt.Sprintf("CREATE DEFINER=`root`@`localhost` TRIGGER `%s` %s %s ON `%s` FOR EACH ROW %s",
		tr.Name, strings.ToUpper(tr.Timing), strings.ToUpper(tr.Event), tr.Table, strings.TrimSpace(tr.BodySQL))
}
