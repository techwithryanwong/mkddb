package mkddb

import (
	"fmt"
	"time"
)

// perfSocketStat tracks real per-socket network instrumentation so
// performance_schema.socket_instances and socket summary tables report live
// connection activity rather than synthetic rows.
type perfSocketStat struct {
	ID        uint64
	ThreadID  uint64
	IP        string
	Port      int64
	State     string
	Closed    bool
	OpenTime  time.Time
	ReadOps   int64
	ReadBytes int64
	ReadTime  int64
	ReadMin   int64
	ReadMax   int64
	WriteOps  int64
	WrBytes   int64
	WrTime    int64
	WrMin     int64
	WrMax     int64
}

func (db *DB) initRuntimeStats() {
	if db == nil || db.core == nil {
		return
	}
	// The embedding handle counts as one baseline connection/thread, matching
	// the pre-existing embedded status behavior; wire connections add to it.
	if db.core.statConnections.Load() == 0 {
		db.core.statConnections.Store(1)
	}
	if db.core.statThreadsConnected.Load() == 0 {
		db.core.statThreadsConnected.Store(1)
	}
}

// NoteConnectionOpened records an accepted wire client connection.
func (db *DB) NoteConnectionOpened() {
	if db == nil || db.core == nil {
		return
	}
	db.core.statConnections.Add(1)
	db.core.statThreadsConnected.Add(1)
}

// NoteConnectionClosed records a closed wire client connection.
func (db *DB) NoteConnectionClosed() {
	if db == nil || db.core == nil {
		return
	}
	if n := db.core.statThreadsConnected.Add(-1); n < 1 {
		db.core.statThreadsConnected.Store(1)
	}
}

// NoteAbortedConnect records a handshake/connection failure.
func (db *DB) NoteAbortedConnect() {
	if db == nil || db.core == nil {
		return
	}
	db.core.statAbortedConnects.Add(1)
}

// NoteCommandPoolWait records time spent waiting for a wire command slot.
func (db *DB) NoteCommandPoolWait(d time.Duration) {
	if db != nil && db.core != nil {
		db.core.statPoolWaitNS.Add(d.Nanoseconds())
	}
}

// NoteNetworkRead records wire bytes received from clients.
func (db *DB) NoteNetworkRead(n int64) {
	if db == nil || db.core == nil || n <= 0 {
		return
	}
	db.core.statBytesReceived.Add(n)
}

// NoteNetworkWrite records wire bytes sent to clients.
func (db *DB) NoteNetworkWrite(n int64) {
	if db == nil || db.core == nil || n <= 0 {
		return
	}
	db.core.statBytesSent.Add(n)
}

// NoteSocketOpen registers a wire socket instance for performance_schema.
func (db *DB) NoteSocketOpen(id uint64, ip string, port int64) {
	if db == nil || db.core == nil {
		return
	}
	c := db.core
	c.perfMu.Lock()
	if c.perfSockets == nil {
		c.perfSockets = map[uint64]*perfSocketStat{}
	}
	th := db.ownerID
	if th == 0 {
		th = 1
	}
	c.perfSockets[id] = &perfSocketStat{
		ID: id, ThreadID: th, IP: ip, Port: port, State: "IDLE", OpenTime: time.Now(),
	}
	c.perfMu.Unlock()
}

// NoteSocketState updates the state shown by socket_instances.
func (db *DB) NoteSocketState(id uint64, state string) {
	if db == nil || db.core == nil {
		return
	}
	c := db.core
	c.perfMu.Lock()
	if s := c.perfSockets[id]; s != nil && !s.Closed {
		s.State = state
	}
	c.perfMu.Unlock()
}

// NoteSocketRead records a socket read event.
func (db *DB) NoteSocketRead(id uint64, bytes int64, dur time.Duration) {
	if db == nil || db.core == nil {
		return
	}
	ns := dur.Nanoseconds()
	if ns < 1 {
		ns = 1
	}
	c := db.core
	c.perfMu.Lock()
	if s := c.perfSockets[id]; s != nil {
		s.ReadOps++
		s.ReadBytes += bytes
		s.ReadTime += ns
		if s.ReadOps == 1 || ns < s.ReadMin {
			s.ReadMin = ns
		}
		if ns > s.ReadMax {
			s.ReadMax = ns
		}
	}
	c.perfMu.Unlock()
}

// NoteSocketWrite records a socket write event.
func (db *DB) NoteSocketWrite(id uint64, bytes int64, dur time.Duration) {
	if db == nil || db.core == nil {
		return
	}
	ns := dur.Nanoseconds()
	if ns < 1 {
		ns = 1
	}
	c := db.core
	c.perfMu.Lock()
	if s := c.perfSockets[id]; s != nil {
		s.WriteOps++
		s.WrBytes += bytes
		s.WrTime += ns
		if s.WriteOps == 1 || ns < s.WrMin {
			s.WrMin = ns
		}
		if ns > s.WrMax {
			s.WrMax = ns
		}
	}
	c.perfMu.Unlock()
}

// NoteSocketClose marks a socket instance closed.
func (db *DB) NoteSocketClose(id uint64) {
	if db == nil || db.core == nil {
		return
	}
	c := db.core
	c.perfMu.Lock()
	if s := c.perfSockets[id]; s != nil {
		s.Closed = true
		s.State = "CLOSED"
	}
	c.perfMu.Unlock()
}

func (db *DB) perfSocketSnapshot() []*perfSocketStat {
	if db == nil || db.core == nil {
		return nil
	}
	c := db.core
	c.perfMu.Lock()
	defer c.perfMu.Unlock()
	out := make([]*perfSocketStat, 0, len(c.perfSockets))
	for _, s := range c.perfSockets {
		cp := *s
		out = append(out, &cp)
	}
	return out
}

// noteBufRead records one logical row/page read request and whether it was
// served from mmap (the OS page cache) or required an explicit file read.
func (c *dbCore) noteBufRead(mmapHit bool) {
	if c == nil {
		return
	}
	c.bufReadRequests.Add(1)
	if !mmapHit {
		c.bufReads.Add(1)
	}
}

// noteBufWrite records a data-file write batch and marks its touched pages
// dirty until the next checkpoint flush.
func (c *dbCore) noteBufWrite(n int64) {
	if c == nil || n <= 0 {
		return
	}
	pages := (n + 16383) / 16384
	if pages < 1 {
		pages = 1
	}
	c.bufWriteRequests.Add(1)
	c.bufPagesDirty.Add(pages)
}

// noteBufFlush records data-file pages flushed by checkpoint/Sync.
func (c *dbCore) noteBufFlush() {
	if c == nil {
		return
	}
	if dirty := c.bufPagesDirty.Swap(0); dirty > 0 {
		c.bufPagesFlushed.Add(dirty)
	}
}

type bufferPoolCounters struct {
	totalPages int64
	dataPages  int64
	freePages  int64
	dirtyPages int64
	bytes      int64
	readReqs   int64
	reads      int64
	writeReqs  int64
	flushed    int64
}

// bufferPoolCounters derives page totals from the mapped fixed-width table
// files and combines them with real read/write/flush event counters.
func (db *DB) bufferPoolCounters() bufferPoolCounters {
	var bp bufferPoolCounters
	if db == nil || db.core == nil {
		return bp
	}
	for _, t := range db.tables {
		if t == nil || t.Schema == nil {
			continue
		}
		slots := t.SlotCount()
		size := int64(HeaderSize) + int64(slots)*int64(t.Schema.RowWidth)
		if size < 0 {
			continue
		}
		pages := (size + 16383) / 16384
		if pages < 1 {
			pages = 1
		}
		bp.totalPages += pages
		bp.dataPages += pages
		bp.bytes += size
	}
	bp.dirtyPages = db.core.bufPagesDirty.Load()
	bp.readReqs = db.core.bufReadRequests.Load()
	bp.reads = db.core.bufReads.Load()
	bp.writeReqs = db.core.bufWriteRequests.Load()
	bp.flushed = db.core.bufPagesFlushed.Load()
	return bp
}

func min64(a, b int64) int64 {
	if a == 0 {
		return b
	}
	if b == 0 || a < b {
		return a
	}
	return b
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func (bp bufferPoolCounters) hitRate() float64 {
	if bp.readReqs <= 0 {
		return 0
	}
	hits := bp.readReqs - bp.reads
	if hits < 0 {
		hits = 0
	}
	return float64(hits) * 100 / float64(bp.readReqs)
}

func (bp bufferPoolCounters) statusVals() map[string]string {
	return map[string]string{
		"Innodb_buffer_pool_pages_total":    fmt.Sprintf("%d", bp.totalPages),
		"Innodb_buffer_pool_pages_data":     fmt.Sprintf("%d", bp.dataPages),
		"Innodb_buffer_pool_pages_free":     fmt.Sprintf("%d", bp.freePages),
		"Innodb_buffer_pool_pages_dirty":    fmt.Sprintf("%d", bp.dirtyPages),
		"Innodb_buffer_pool_pages_flushed":  fmt.Sprintf("%d", bp.flushed),
		"Innodb_buffer_pool_pages_misc":     "0",
		"Innodb_buffer_pool_read_requests":  fmt.Sprintf("%d", bp.readReqs),
		"Innodb_buffer_pool_reads":          fmt.Sprintf("%d", bp.reads),
		"Innodb_buffer_pool_write_requests": fmt.Sprintf("%d", bp.writeReqs),
		"Innodb_buffer_pool_bytes_data":     fmt.Sprintf("%d", bp.bytes),
	}
}

// ShowStatusRows returns SHOW STATUS rows with lock handling for callers
// outside the SQL executor (the MySQL wire SHOW path).
func (db *DB) ShowStatusRows(pat string) [][]any {
	if db == nil {
		return nil
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.showStatusRows(pat)
}

// ShowStatusValue returns one global status value.
func (db *DB) ShowStatusValue(name string) string {
	for _, r := range db.ShowStatusRows("") {
		if len(r) >= 2 && fmt.Sprint(r[0]) == name {
			return fmt.Sprint(r[1])
		}
	}
	return "0"
}
