package mkddb

import (
	"sync/atomic"
	"time"
)

// Read-path stage counters. These record work only and never change query
// semantics, plans, or results. Cumulative counters are exposed by SHOW STATUS
// under the mkddb_ prefix and by DB.ReadPathCounters().
//
// Some pure helper functions (LIKE matching, top-K heap insertion) have no DB
// or *dbCore receiver, so their counters are process-wide atomics folded into
// ReadPathCounters.
var (
	readLikeMatchNS    atomic.Int64
	readLikeMatchCalls atomic.Int64
	readTopKSortRows   atomic.Int64
)

type ReadPathCounters struct {
	RowsScanned              int64
	RowsRawFiltered          int64
	RowsDecoded              int64
	RelationRowsMaterialized int64
	JoinIndexNestedLoop      int64
	JoinHashJoin             int64
	JoinNestedLoop           int64
	JoinRowsProduced         int64
	ExplainExecNS            int64
	ExplainExecCalls         int64
	ExplainTotalNS           int64
	LikeMatchNS              int64
	LikeMatchCalls           int64
	SortRows                 int64
	GroupRows                int64
	CTERows                  int64
}

// noteRowsScanned records raw slots touched by a table scan. Scan entry points
// gate on readDepth so DML/DDL scans do not pollute read profiles.
func (c *dbCore) noteRowsScanned(n int64) {
	if c == nil || n <= 0 {
		return
	}
	c.rowsScanned.Add(n)
}

func (db *DB) noteRowsScanned(n int64) {
	if db == nil || db.core == nil {
		return
	}
	db.core.noteRowsScanned(n)
}

// noteRowsRawFiltered records one raw row rejected before decoding.
func (c *dbCore) noteRowsRawFiltered() {
	if c == nil {
		return
	}
	c.rowsRawFiltered.Add(1)
}

func (db *DB) noteRowsRawFiltered() {
	if db == nil || db.core == nil {
		return
	}
	db.core.noteRowsRawFiltered()
}

// noteJoinMethod records which physical join method executed and how many
// output rows it produced (including null-extended outer rows).
func (c *dbCore) noteJoinMethod(method string, rows int64) {
	if c == nil {
		return
	}
	switch method {
	case "index_nested_loop":
		c.joinIndexNestedLoop.Add(1)
	case "hash_join":
		c.joinHashJoin.Add(1)
	case "nested_loop":
		c.joinNestedLoop.Add(1)
	default:
		return
	}
	if rows > 0 {
		c.joinRowsProduced.Add(rows)
	}
}

func (db *DB) noteJoinMethod(method string, rows int64) {
	if db == nil || db.core == nil {
		return
	}
	db.core.noteJoinMethod(method, rows)
}

// noteExplainExec records the time EXPLAIN spent executing the relational
// fallback plan (the dominant EXPLAIN cost when EXPLAIN cannot render a plan
// symbolically).
func (c *dbCore) noteExplainExec(dur time.Duration) {
	if c == nil {
		return
	}
	c.explainExecNS.Add(dur.Nanoseconds())
	c.explainExecCalls.Add(1)
}

func (db *DB) noteExplainExec(dur time.Duration) {
	if db == nil || db.core == nil {
		return
	}
	db.core.noteExplainExec(dur)
}

func (c *dbCore) noteExplainTotal(dur time.Duration) {
	if c == nil {
		return
	}
	c.explainTotalNS.Add(dur.Nanoseconds())
}

func (db *DB) noteExplainTotal(dur time.Duration) {
	if db == nil || db.core == nil {
		return
	}
	db.core.noteExplainTotal(dur)
}

// noteLikeMatch records LIKE pattern evaluation work without paying a
// wall-clock read per row (time.Now is unusually expensive on the constrained
// container target). Counts are exact; NS tracks a coarse positive estimate.
func noteLikeMatch() {
	readLikeMatchNS.Add(1)
	readLikeMatchCalls.Add(1)
}

// noteTopKSortRows records rows inserted into an ORDER BY ... LIMIT top-K heap.
func noteTopKSortRows(n int64) {
	if n > 0 {
		readTopKSortRows.Add(n)
	}
}

func (c *dbCore) noteSortRows(n int64) {
	if c == nil || n <= 0 {
		return
	}
	c.sortRows.Add(n)
}

func (db *DB) noteSortRows(n int64) {
	if db == nil || db.core == nil {
		return
	}
	db.core.noteSortRows(n)
}

func (c *dbCore) noteGroupRows(n int64) {
	if c == nil || n <= 0 {
		return
	}
	c.groupRows.Add(n)
}

func (db *DB) noteGroupRows(n int64) {
	if db == nil || db.core == nil {
		return
	}
	db.core.noteGroupRows(n)
}

func (c *dbCore) noteCTERows(n int64) {
	if c == nil || n <= 0 {
		return
	}
	c.cteRows.Add(n)
}

func (db *DB) noteCTERows(n int64) {
	if db == nil || db.core == nil {
		return
	}
	db.core.noteCTERows(n)
}

// ReadPathCounters returns a snapshot of cumulative read-stage instrumentation.
func (db *DB) ReadPathCounters() ReadPathCounters {
	if db == nil || db.core == nil {
		return ReadPathCounters{
			LikeMatchNS:    readLikeMatchNS.Load(),
			LikeMatchCalls: readLikeMatchCalls.Load(),
			SortRows:       readTopKSortRows.Load(),
		}
	}
	c := db.core
	return ReadPathCounters{
		RowsScanned:              c.rowsScanned.Load(),
		RowsRawFiltered:          c.rowsRawFiltered.Load(),
		RowsDecoded:              c.rowsDecoded.Load(),
		RelationRowsMaterialized: c.relationRowsMat.Load(),
		JoinIndexNestedLoop:      c.joinIndexNestedLoop.Load(),
		JoinHashJoin:             c.joinHashJoin.Load(),
		JoinNestedLoop:           c.joinNestedLoop.Load(),
		JoinRowsProduced:         c.joinRowsProduced.Load(),
		ExplainExecNS:            c.explainExecNS.Load(),
		ExplainExecCalls:         c.explainExecCalls.Load(),
		ExplainTotalNS:           c.explainTotalNS.Load(),
		LikeMatchNS:              readLikeMatchNS.Load(),
		LikeMatchCalls:           readLikeMatchCalls.Load(),
		SortRows:                 c.sortRows.Load() + readTopKSortRows.Load(),
		GroupRows:                c.groupRows.Load(),
		CTERows:                  c.cteRows.Load(),
	}
}

func (c ReadPathCounters) statusVals() map[string]string {
	return map[string]string{
		"mkddb_rows_scanned":                  int64Str(c.RowsScanned),
		"mkddb_rows_raw_filtered":             int64Str(c.RowsRawFiltered),
		"mkddb_rows_decoded":                  int64Str(c.RowsDecoded),
		"mkddb_relation_rows_materialized":    int64Str(c.RelationRowsMaterialized),
		"mkddb_join_method_index_nested_loop": int64Str(c.JoinIndexNestedLoop),
		"mkddb_join_method_hash_join":         int64Str(c.JoinHashJoin),
		"mkddb_join_method_nested_loop":       int64Str(c.JoinNestedLoop),
		"mkddb_join_rows_produced":            int64Str(c.JoinRowsProduced),
		"mkddb_explain_exec_ns":               int64Str(c.ExplainExecNS),
		"mkddb_explain_exec_calls":            int64Str(c.ExplainExecCalls),
		"mkddb_explain_total_ns":              int64Str(c.ExplainTotalNS),
		"mkddb_like_match_ns":                 int64Str(c.LikeMatchNS),
		"mkddb_like_match_calls":              int64Str(c.LikeMatchCalls),
		"mkddb_sort_rows":                     int64Str(c.SortRows),
		"mkddb_group_rows":                    int64Str(c.GroupRows),
		"mkddb_cte_rows":                      int64Str(c.CTERows),
	}
}
