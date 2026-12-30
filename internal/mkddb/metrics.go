package mkddb

import (
	"fmt"
	"os"
	"sort"
	"sync"
	"time"
)

// SetSlowQueryLog configures MySQL-style slow query logging to path for
// statements whose wall duration meets or exceeds threshold.
func (db *DB) SetSlowQueryLog(path string, threshold time.Duration) {
	if db == nil {
		return
	}
	if db.slowLogMu == nil {
		db.slowLogMu = &sync.Mutex{}
	}
	if db.root != nil {
		if db.root.slowLogMu == nil {
			db.root.slowLogMu = db.slowLogMu
		}
		db.slowLogMu = db.root.slowLogMu
	}
	db.slowLogMu.Lock()
	db.slowLogPath = path
	db.slowLogThreshold = threshold
	db.slowLogMu.Unlock()
}

// SlowQueryLogConfig returns the configured log path and threshold.
func (db *DB) SlowQueryLogConfig() (path string, threshold time.Duration) {
	if db == nil || db.slowLogMu == nil {
		return db.slowLogPath, db.slowLogThreshold
	}
	db.slowLogMu.Lock()
	path, threshold = db.slowLogPath, db.slowLogThreshold
	db.slowLogMu.Unlock()
	return
}

func (db *DB) logSlowQuery(sql string, dur time.Duration) {
	if db == nil {
		return
	}
	path := db.slowLogPath
	if path == "" {
		return
	}
	if dur < db.slowLogThreshold {
		return
	}
	mu := db.slowLogMu
	if mu == nil {
		mu = &sync.Mutex{}
	}
	now := time.Now().UTC()
	line := fmt.Sprintf("# Time: %s\n# Query_time: %.6f  Lock_time: 0.000000  Rows_sent: 0  Rows_examined: 0\nSET timestamp=%d;\n%s;\n",
		now.Format("2006-01-02T15:04:05.000000Z"), dur.Seconds(), now.Unix(), sql)
	mu.Lock()
	defer mu.Unlock()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return
	}
	_, _ = f.WriteString(line)
	_ = f.Close()
}

// MetricsSnapshot returns a flat map of engine counters suitable for
// Prometheus-style scraping and operational monitoring.
func (db *DB) MetricsSnapshot() map[string]int64 {
	out := map[string]int64{}
	if db == nil {
		return out
	}
	if db.core != nil {
		c := db.core
		out["questions_total"] = c.statQuestions.Load()
		out["selects_total"] = c.statSelects.Load()
		out["inserts_total"] = c.statInserts.Load()
		out["updates_total"] = c.statUpdates.Load()
		out["deletes_total"] = c.statDeletes.Load()
		out["commits_total"] = c.statCommits.Load()
		out["rollbacks_total"] = c.statRollbacks.Load()
		out["active_transactions"] = int64(c.activeTx.Load())
		out["join_hash_joins_total"] = c.joinHashJoins.Load()
		out["join_index_loops_total"] = c.joinIndexLoops.Load()
		out["vector_scans_total"] = c.vectorScans.Load()
		out["parallel_windows_total"] = c.parallelWindows.Load()
		out["query_spills_total"] = c.querySpills.Load()
		out["query_spilled_bytes_total"] = c.querySpilledBytes.Load()
	}
	out["query_cache_hits_total"] = db.queryCacheHits.Load()
	out["query_cache_misses_total"] = db.queryCacheMiss.Load()
	db.mu.RLock()
	out["tables"] = int64(len(db.tables))
	txPending := 0
	for _, t := range db.tables {
		if t.CurrentWALSize() > 0 {
			txPending++
		}
	}
	out["tables_with_wal"] = int64(txPending)
	db.mu.RUnlock()
	return out
}

// MetricsText renders MetricsSnapshot in Prometheus text exposition format.
func (db *DB) MetricsText() string {
	snap := db.MetricsSnapshot()
	keys := make([]string, 0, len(snap))
	for k := range snap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b []byte
	b = append(b, "# HELP mkddb_info mkddb engine metrics\n# TYPE mkddb_info gauge\n"...)
	for _, k := range keys {
		b = append(b, ("mkddb_" + k + " " + fmt.Sprintf("%d", snap[k]) + "\n")...)
	}
	return string(b)
}
