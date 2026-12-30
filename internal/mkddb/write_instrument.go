package mkddb

import (
	"runtime"
	"strconv"
	"time"
)

// Write-path instrumentation counters. These record wall-clock time only and
// never change commit ordering, sync behavior, or durability guarantees.
type WritePathCounters struct {
	WALAppendNS      int64
	WALAppendBytes   int64
	WALApplyNS       int64
	WALReadbackBytes int64
	WALSyncNS        int64
	WALSyncCalls     int64
	WALSyncMaxNS     int64
	WALSyncBytes     int64
	WALGraceWaits    int64
	WALWriteCalls    int64
	FDBWriteCalls    int64
	HistWriteCalls   int64
	DBMuHoldNS       int64
	GTIDAppendNS     int64
	GTIDAppendBytes  int64
	GTIDSyncNS       int64
	GTIDSyncCalls    int64
	CommitNS         int64
	CommitCount      int64
	CommitTables     int64
	LockWaitNS       int64
	IndexNS          int64
	FKNS             int64
	AllocBytesTotal  int64
	GCPauseNS        int64
}

func (c *dbCore) noteWALAppend(dur time.Duration, bytes int64) {
	if c == nil || bytes <= 0 {
		return
	}
	c.walAppendNS.Add(dur.Nanoseconds())
	c.walAppendBytes.Add(bytes)
}

func (c *dbCore) noteWALApply(dur time.Duration) {
	if c == nil {
		return
	}
	c.walApplyNS.Add(dur.Nanoseconds())
}

func (c *dbCore) noteWALReadback(n int64) {
	if c == nil || n <= 0 {
		return
	}
	c.walReadbackBytes.Add(n)
}

func (c *dbCore) noteWALWrite() {
	if c == nil {
		return
	}
	c.walWriteCalls.Add(1)
}

func (c *dbCore) noteFDBWrite() {
	if c == nil {
		return
	}
	c.fdbWriteCalls.Add(1)
}

func (c *dbCore) noteHistWrite() {
	if c == nil {
		return
	}
	c.histWriteCalls.Add(1)
}

func (c *dbCore) noteDBMuHold(dur time.Duration) {
	if c == nil {
		return
	}
	if ns := dur.Nanoseconds(); ns > 0 {
		c.dbMuHoldNS.Add(ns)
	}
}

func (c *dbCore) noteWALSync(dur time.Duration, bytes int64) {
	if c == nil {
		return
	}
	ns := dur.Nanoseconds()
	c.walSyncNS.Add(ns)
	c.walSyncCalls.Add(1)
	c.walSyncBytes.Add(bytes)
	for {
		prev := c.walSyncMaxNS.Load()
		if ns <= prev || c.walSyncMaxNS.CompareAndSwap(prev, ns) {
			break
		}
	}
}

func (c *dbCore) noteCommit(dur time.Duration, tables int) {
	if c == nil {
		return
	}
	c.commitNS.Add(dur.Nanoseconds())
	c.commitCount.Add(1)
	if tables > 0 {
		c.commitTables.Add(int64(tables))
	}
}

func (c *dbCore) noteLockWait(dur time.Duration) {
	if c == nil {
		return
	}
	c.lockWaitNS.Add(dur.Nanoseconds())
}

func (c *dbCore) noteIndexTime(dur time.Duration) {
	if c == nil {
		return
	}
	c.indexNS.Add(dur.Nanoseconds())
}

func (c *dbCore) noteFKTime(dur time.Duration) {
	if c == nil {
		return
	}
	c.fkNS.Add(dur.Nanoseconds())
}

// WritePathCounters returns a snapshot of cumulative write-path instrumentation.
func (db *DB) WritePathCounters() WritePathCounters {
	if db == nil || db.core == nil {
		return WritePathCounters{}
	}
	c := db.core
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return WritePathCounters{
		WALAppendNS:      c.walAppendNS.Load(),
		WALAppendBytes:   c.walAppendBytes.Load(),
		WALApplyNS:       c.walApplyNS.Load(),
		WALReadbackBytes: c.walReadbackBytes.Load(),
		WALSyncNS:        c.walSyncNS.Load(),
		WALSyncCalls:     c.walSyncCalls.Load(),
		WALSyncMaxNS:     c.walSyncMaxNS.Load(),
		WALSyncBytes:     c.walSyncBytes.Load(),
		WALGraceWaits:    c.walGraceWaits.Load(),
		WALWriteCalls:    c.walWriteCalls.Load(),
		FDBWriteCalls:    c.fdbWriteCalls.Load(),
		HistWriteCalls:   c.histWriteCalls.Load(),
		DBMuHoldNS:       c.dbMuHoldNS.Load(),
		GTIDAppendNS:     c.gtidAppendNS.Load(),
		GTIDAppendBytes:  c.gtidAppendBytes.Load(),
		GTIDSyncNS:       c.gtidSyncNS.Load(),
		GTIDSyncCalls:    c.gtidSyncCalls.Load(),
		CommitNS:         c.commitNS.Load(),
		CommitCount:      c.commitCount.Load(),
		CommitTables:     c.commitTables.Load(),
		LockWaitNS:       c.lockWaitNS.Load(),
		IndexNS:          c.indexNS.Load(),
		FKNS:             c.fkNS.Load(),
		AllocBytesTotal:  int64(ms.TotalAlloc),
		GCPauseNS:        int64(ms.PauseTotalNs),
	}
}

func (c WritePathCounters) statusVals() map[string]string {
	return map[string]string{
		"mkddb_write_wal_append_ns":      int64Str(c.WALAppendNS),
		"mkddb_write_wal_append_bytes":   int64Str(c.WALAppendBytes),
		"mkddb_write_wal_apply_ns":       int64Str(c.WALApplyNS),
		"mkddb_write_wal_readback_bytes": int64Str(c.WALReadbackBytes),
		"mkddb_write_wal_sync_ns":        int64Str(c.WALSyncNS),
		"mkddb_write_wal_sync_calls":     int64Str(c.WALSyncCalls),
		"mkddb_write_wal_sync_max_ns":    int64Str(c.WALSyncMaxNS),
		"mkddb_write_wal_sync_bytes":     int64Str(c.WALSyncBytes),
		"mkddb_write_wal_grace_waits":    int64Str(c.WALGraceWaits),
		"mkddb_write_wal_write_calls":    int64Str(c.WALWriteCalls),
		"mkddb_write_fdb_write_calls":    int64Str(c.FDBWriteCalls),
		"mkddb_write_hist_write_calls":   int64Str(c.HistWriteCalls),
		"mkddb_write_db_mu_hold_ns":      int64Str(c.DBMuHoldNS),
		"mkddb_write_gtid_append_ns":     int64Str(c.GTIDAppendNS),
		"mkddb_write_gtid_append_bytes":  int64Str(c.GTIDAppendBytes),
		"mkddb_write_gtid_sync_ns":       int64Str(c.GTIDSyncNS),
		"mkddb_write_gtid_sync_calls":    int64Str(c.GTIDSyncCalls),
		"mkddb_write_commit_ns":          int64Str(c.CommitNS),
		"mkddb_write_commit_count":       int64Str(c.CommitCount),
		"mkddb_write_commit_tables":      int64Str(c.CommitTables),
		"mkddb_write_lock_wait_ns":       int64Str(c.LockWaitNS),
		"mkddb_write_index_ns":           int64Str(c.IndexNS),
		"mkddb_write_fk_ns":              int64Str(c.FKNS),
		"mkddb_write_alloc_bytes_total":  int64Str(c.AllocBytesTotal),
		"mkddb_write_gc_pause_ns":        int64Str(c.GCPauseNS),
	}
}

func int64Str(v int64) string {
	if v < 0 {
		return "0"
	}
	return strconv.FormatInt(v, 10)
}
