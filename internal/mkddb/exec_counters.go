package mkddb

// ExecutionCounters exposes engine instrumentation counters used by tests,
// perf diagnostics and benchmark harnesses. All values are cumulative for the
// database's lifetime.
type ExecutionCounters struct {
	RowsScanned              int64
	RowsRawFiltered          int64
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
	RelationRowsMaterialized int64
	StreamedDMLScans         int64
	StreamedDMLRowsMatched   int64
	IndexCandidateSlots      int64
	IndexBaseBuilds          int64
	IndexDeltaEntries        int64
	IndexCompactions         int64
	SubqueryCacheBuilds      int64
	CorrelatedAggBuilds      int64
	CorrelatedAggInnerRows   int64
	CorrelatedAggProbes      int64
	RowsDecoded              int64
	JoinCandidates           int64
	TopKStreamed             int64
	StreamGroupsBuilt        int64
	PlanCacheHits            int64
	PlanCacheMisses          int64
}

func (db *DB) noteRelationRows(n int64) {
	if db == nil || db.core == nil || n <= 0 {
		return
	}
	db.core.relationRowsMat.Add(n)
}

func (db *DB) noteStreamedDML(matched int64) {
	if db == nil || db.core == nil {
		return
	}
	db.core.streamedDMLScans.Add(1)
	if matched > 0 {
		db.core.streamedDMLMatched.Add(matched)
	}
}

func (ctx *evalCtx) noteSubqueryCacheBuild() {
	if ctx == nil || ctx.db == nil || ctx.db.core == nil {
		return
	}
	ctx.db.core.subqueryCacheBuilds.Add(1)
}

func (db *DB) noteIndexCandidateSlots(n int64) {
	if db == nil || db.core == nil || n <= 0 {
		return
	}
	db.core.indexCandidateSlots.Add(n)
}

// ExecutionCounters returns a snapshot of cumulative execution counters.
func (db *DB) ExecutionCounters() ExecutionCounters {
	if db == nil || db.core == nil {
		return ExecutionCounters{}
	}
	c := db.core
	r := db.ReadPathCounters()
	return ExecutionCounters{
		RowsScanned:              r.RowsScanned,
		RowsRawFiltered:          r.RowsRawFiltered,
		JoinIndexNestedLoop:      r.JoinIndexNestedLoop,
		JoinHashJoin:             r.JoinHashJoin,
		JoinNestedLoop:           r.JoinNestedLoop,
		JoinRowsProduced:         r.JoinRowsProduced,
		ExplainExecNS:            r.ExplainExecNS,
		ExplainExecCalls:         r.ExplainExecCalls,
		ExplainTotalNS:           r.ExplainTotalNS,
		LikeMatchNS:              r.LikeMatchNS,
		LikeMatchCalls:           r.LikeMatchCalls,
		SortRows:                 r.SortRows,
		GroupRows:                r.GroupRows,
		CTERows:                  r.CTERows,
		RelationRowsMaterialized: c.relationRowsMat.Load(),
		StreamedDMLScans:         c.streamedDMLScans.Load(),
		StreamedDMLRowsMatched:   c.streamedDMLMatched.Load(),
		IndexCandidateSlots:      c.indexCandidateSlots.Load(),
		IndexBaseBuilds:          c.indexBaseBuilds.Load(),
		IndexDeltaEntries:        c.indexDeltaEntries.Load(),
		IndexCompactions:         c.indexCompactions.Load(),
		SubqueryCacheBuilds:      c.subqueryCacheBuilds.Load(),
		CorrelatedAggBuilds:      c.correlatedAggBuilds.Load(),
		CorrelatedAggInnerRows:   c.correlatedAggInnerRows.Load(),
		CorrelatedAggProbes:      c.correlatedAggProbes.Load(),
		RowsDecoded:              c.rowsDecoded.Load(),
		JoinCandidates:           c.joinCandidates.Load(),
		TopKStreamed:             c.topKStreamed.Load(),
		StreamGroupsBuilt:        c.streamGroupsBuilt.Load(),
		PlanCacheHits:            c.planCacheHits.Load(),
		PlanCacheMisses:          c.planCacheMisses.Load(),
	}
}

// ExecutionCountersJSON renders the counters as a plain map for perf exports.
func (db *DB) ExecutionCountersJSON() map[string]int64 {
	c := db.ExecutionCounters()
	return map[string]int64{
		"rows_scanned":                  c.RowsScanned,
		"rows_raw_filtered":             c.RowsRawFiltered,
		"join_method_index_nested_loop": c.JoinIndexNestedLoop,
		"join_method_hash_join":         c.JoinHashJoin,
		"join_method_nested_loop":       c.JoinNestedLoop,
		"join_rows_produced":            c.JoinRowsProduced,
		"explain_exec_ns":               c.ExplainExecNS,
		"explain_exec_calls":            c.ExplainExecCalls,
		"explain_total_ns":              c.ExplainTotalNS,
		"like_match_ns":                 c.LikeMatchNS,
		"like_match_calls":              c.LikeMatchCalls,
		"sort_rows":                     c.SortRows,
		"group_rows":                    c.GroupRows,
		"cte_rows":                      c.CTERows,
		"relation_rows_materialized":    c.RelationRowsMaterialized,
		"streamed_dml_scans":            c.StreamedDMLScans,
		"streamed_dml_rows_matched":     c.StreamedDMLRowsMatched,
		"index_candidate_slots":         c.IndexCandidateSlots,
		"index_base_builds":             c.IndexBaseBuilds,
		"index_delta_entries":           c.IndexDeltaEntries,
		"index_compactions":             c.IndexCompactions,
		"subquery_cache_builds":         c.SubqueryCacheBuilds,
		"correlated_agg_builds":         c.CorrelatedAggBuilds,
		"correlated_agg_inner_rows":     c.CorrelatedAggInnerRows,
		"correlated_agg_probes":         c.CorrelatedAggProbes,
		"rows_decoded":                  c.RowsDecoded,
		"join_candidates":               c.JoinCandidates,
		"topk_streamed":                 c.TopKStreamed,
		"plan_cache_hits":               c.PlanCacheHits,
		"plan_cache_misses":             c.PlanCacheMisses,
	}
}
