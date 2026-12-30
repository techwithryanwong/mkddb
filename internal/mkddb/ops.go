package mkddb

import (
	"fmt"
	"sync"
	"time"
)

// ConfigureBackgroundCheckpoint enables periodic checkpoints and/or a
// WAL-size-triggered checkpoint barrier. interval<=0 disables the ticker;
// walBytes<=0 disables size-triggered checkpoints.
func (db *DB) ConfigureBackgroundCheckpoint(interval time.Duration, walBytes int64) {
	if db == nil {
		return
	}
	root := db.root
	if root == nil {
		root = db
	}
	root.mu.Lock()
	root.checkpointInterval = interval
	root.walCheckpointBytes = walBytes
	shouldStart := interval > 0 && !root.bgCheckpointStarted && root.bgCheckpointStop == nil
	if interval <= 0 && root.bgCheckpointStarted {
		stop := root.bgCheckpointStop
		root.bgCheckpointStop = nil
		root.bgCheckpointStarted = false
		root.mu.Unlock()
		if stop != nil {
			close(stop)
		}
		root.bgCheckpointWG.Wait()
		return
	}
	if shouldStart {
		stop := make(chan struct{})
		root.bgCheckpointStop = stop
		root.bgCheckpointStarted = true
		root.bgCheckpointWG.Add(1)
		root.mu.Unlock()
		go root.runBackgroundCheckpoint(interval, stop)
		return
	}
	root.mu.Unlock()
}

func (db *DB) stopBackgroundCheckpoint() {
	if db == nil {
		return
	}
	root := db.root
	if root == nil {
		root = db
	}
	root.mu.Lock()
	stop := root.bgCheckpointStop
	root.bgCheckpointStop = nil
	root.bgCheckpointStarted = false
	root.mu.Unlock()
	if stop != nil {
		close(stop)
		root.bgCheckpointWG.Wait()
	}
}

func (db *DB) runBackgroundCheckpoint(interval time.Duration, stop chan struct{}) {
	defer db.bgCheckpointWG.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if db.activeTxCount() > 0 {
				continue
			}
			db.mu.RLock()
			dirty := false
			for _, t := range db.tables {
				if t.CurrentWALSize() > 0 {
					dirty = true
					break
				}
			}
			db.mu.RUnlock()
			if !dirty {
				continue
			}
			if err := db.CheckpointAllParallel(); err != nil {
				// Background checkpoint errors leave WAL durable; next tick retries.
				_ = err
			}
		}
	}
}

func (db *DB) totalWALBytes() int64 {
	db.mu.RLock()
	tables := make([]*Table, 0, len(db.tables))
	for _, t := range db.tables {
		tables = append(tables, t)
	}
	db.mu.RUnlock()
	var total int64
	for _, t := range tables {
		total += t.CurrentWALSize()
	}
	return total
}

func (db *DB) checkpointTargetTables() []*Table {
	db.mu.RLock()
	defer db.mu.RUnlock()
	out := make([]*Table, 0, len(db.tables))
	for _, t := range db.tables {
		out = append(out, t)
	}
	return out
}

// CheckpointAllParallel checkpoints every table concurrently.
func (db *DB) CheckpointAllParallel() error {
	if !db.core.checkpointRunning.CompareAndSwap(false, true) {
		return nil
	}
	defer db.core.checkpointRunning.Store(false)
	tables := db.checkpointTargetTables()
	if len(tables) == 0 {
		return nil
	}
	var wg sync.WaitGroup
	errs := make([]error, len(tables))
	workers := len(tables)
	if workers > 8 {
		workers = 8
	}
	jobs := make(chan int)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				errs[i] = tables[i].Checkpoint()
			}
		}()
	}
	for i := range tables {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) maybeTriggerWALCheckpoint(st interface{}) {
	if db == nil || db.core == nil {
		return
	}
	root := db.root
	if root == nil {
		root = db
	}
	root.mu.RLock()
	threshold := root.walCheckpointBytes
	root.mu.RUnlock()
	if threshold <= 0 || db.txActive || db.activeTxCount() > 0 {
		return
	}
	if db.totalWALBytes() < threshold {
		return
	}
	if db.core.checkpointRunning.Load() {
		return
	}
	go func() {
		_ = db.CheckpointAllParallel()
	}()
}

// SetDirectIO enables runtime-validated direct-I/O probing. When direct I/O is
// unavailable the engine transparently keeps buffered page-cache I/O.
func (db *DB) SetDirectIO(enabled bool) {
	db.mu.Lock()
	db.directIO = enabled
	db.directIOActive = enabled && directIOProbe(db.dir)
	db.mu.Unlock()
}

// DirectIOActive reports whether direct I/O was requested and validated at runtime.
func (db *DB) DirectIOActive() bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.directIOActive
}

// IOBackendStatus reports runtime validation for optional I/O backends.
type IOBackendStatus struct {
	IOUringAvailable  bool
	DirectIOAvailable bool
	DirectIOActive    bool
}

func (db *DB) IOBackendStatus() IOBackendStatus {
	return IOBackendStatus{
		IOUringAvailable:  ioUringProbe(),
		DirectIOAvailable: directIOProbe(db.dir),
		DirectIOActive:    db.DirectIOActive(),
	}
}

var _ = fmt.Sprintf
