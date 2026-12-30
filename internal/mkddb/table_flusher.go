package mkddb

import (
	"sync"
	"time"
)

// tableFlushGroup replaces per-table 10ms ticker goroutines with one shared
// database-level ticker. With many per-client table copies, per-table timers
// dominated single-CPU write workloads.
type tableFlushGroup struct {
	mu      sync.Mutex
	tables  map[*Table]struct{}
	running bool
	stop    chan struct{}
}

func newTableFlushGroup() *tableFlushGroup {
	return &tableFlushGroup{tables: map[*Table]struct{}{}}
}

func (fg *tableFlushGroup) register(t *Table) {
	fg.mu.Lock()
	defer fg.mu.Unlock()
	fg.tables[t] = struct{}{}
	if !fg.running {
		stop := make(chan struct{})
		fg.stop = stop
		fg.running = true
		go fg.loop(stop)
	}
}

func (fg *tableFlushGroup) unregister(t *Table) {
	fg.mu.Lock()
	delete(fg.tables, t)
	if len(fg.tables) == 0 && fg.running {
		close(fg.stop)
		fg.stop = nil
		fg.running = false
	}
	fg.mu.Unlock()
}

func (fg *tableFlushGroup) stopAll() {
	fg.mu.Lock()
	if fg.running {
		close(fg.stop)
		fg.stop = nil
		fg.running = false
	}
	fg.tables = map[*Table]struct{}{}
	fg.mu.Unlock()
}

func (fg *tableFlushGroup) loop(stop chan struct{}) {
	for {
		select {
		case <-stop:
			return
		default:
		}
		// Sleep instead of a Ticker channel: timer channel sends call time.Now
		// on the constrained target, while a sleeping goroutine is cheap.
		time.Sleep(10 * time.Millisecond)
		select {
		case <-stop:
			return
		default:
		}
		fg.mu.Lock()
		for t := range fg.tables {
			if !t.flushDirtyPending.Load() && !t.flushHistPending.Load() {
				continue
			}
			t.flushTick()
		}
		fg.mu.Unlock()
	}
}

func (t *Table) flushTick() {
	t.mu.Lock()
	if t.dataFile == nil && t.histFile == nil {
		t.mu.Unlock()
		return
	}
	needDirty := len(t.dirty) > 0 && t.dirtyBytes > 0 &&
		(t.dirtyBytes >= 8<<20 || (!t.dirtySince.IsZero() && time.Since(t.dirtySince) >= 50*time.Millisecond))
	needHist := len(t.histBuf) > 0 &&
		(len(t.histBuf) >= 64<<10 || (!t.histBufSince.IsZero() && time.Since(t.histBufSince) >= 10*time.Millisecond))
	if needDirty || needHist {
		t.maybeTrimHistoryLocked()
		if needDirty {
			_ = t.flushDirtyAsyncLocked()
			if needHist {
				_ = t.flushHistoryLocked()
			}
		} else {
			_ = t.flushHistoryLocked()
		}
	}
	if len(t.dirty) == 0 {
		t.flushDirtyPending.Store(false)
	}
	if len(t.histBuf) == 0 {
		t.flushHistPending.Store(false)
	}
	t.mu.Unlock()
}
