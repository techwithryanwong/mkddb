package mkddb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	HeaderSize    = 4096
	fileMagic     = "FIXDB01\n"
	fileFormatVer = uint32(1)
)

// ReadInstrumentation allows tests to prove a single direct row read.
type ReadInstrumentation struct {
	Hook func(offset int64, length int)
}

// Table is a fixed-width table file with direct offset math and WAL durability.
type Table struct {
	Schema         *Schema
	dir            string
	dataPath       string
	walPath        string
	lockPath       string
	histPath       string
	lockFile       *os.File
	dataFile       *os.File
	walFile        *os.File
	histFile       *os.File
	mu             sync.RWMutex
	mmap           []byte
	mmapLen        int
	mmapOK         bool
	slotCount      uint64
	writeMu        sync.Mutex
	applyMu        sync.Mutex
	walMu          sync.Mutex
	walSize        int64
	walCap         int64
	walPreallocOff bool
	lsn            uint64
	commitSeq      atomic.Uint64
	publishSeq     atomic.Uint64
	asyncWAL       atomic.Bool
	compressWAL    atomic.Bool
	useIOUring     atomic.Bool
	freeCursor     atomic.Uint64
	Inst           ReadInstrumentation
	perfCore       *dbCore

	// Group-commit sync barrier: waiters share one fsync of the WAL file.
	syncMu          sync.Mutex
	syncCond        *sync.Cond
	syncedBytes     int64
	syncedFullBytes int64
	syncing         bool
	syncPendingMax  int64
	syncErr         error
	syncNotify      chan struct{}
	syncCalls       atomic.Int64
	walWriters      atomic.Int64 // In-flight statements on this table, including WAL waiters.
	mirrorPoints    []walMirrorPoint
	lastMirrorEpoch atomic.Uint64

	// Row-version history for MVCC snapshot reads. History entries are recorded
	// under mu before a committed row overwrite; snapshot clones share the base
	// table pointer and reconstruct rows as of a DB commit version.
	snapshotBase    *Table
	snapshotVersion uint64
	rowHist         map[uint64][]rowVersionEntry
	histSize        int64
	histMaxVersion  uint64
	histVersion     byte
	histBuf         []byte
	histFlushOff    int64
	histBufSince    time.Time
	historyDisabled atomic.Bool
	historyAuto     atomic.Bool
	historyMaxBytes int64
	snapState       *snapshotState

	// Writable-mmap dirty write-behind state (protected by mu).
	dirty      []dirtyRange
	dirtyBytes int64
	dirtySince time.Time

	// Bounded per-table background dirty/history flusher.
	bgStop            chan struct{}
	bgWG              sync.WaitGroup
	adviceMode        atomic.Int32
	flushDirtyPending atomic.Bool
	flushHistPending  atomic.Bool

	// Derived used-slot bitmap (protected by mu). See used_bitmap.go.
	usedWords []uint64
	usedCount uint64
	usedReady bool
	usedDirty bool
	writeSeq  atomic.Uint64
	// emptyRow is the immutable all-zero pre-image for rows that did not exist.
	emptyRow []byte

	onlineMu     sync.Mutex
	onlineBuilds map[*onlineIndexBuild]struct{}
	onlineActive atomic.Int32
}

type rowVersionEntry struct {
	version   uint64
	old       []byte
	pendingID uint64
	owner     uint64
}

type walMirrorPoint struct {
	walEnd    int64
	mirrorEnd int64
}

type dirtyRange struct {
	start int64
	end   int64
}

type pendingRow struct {
	slot uint64
	row  []byte
	old  []byte // captured pre-image, reused for WAL undo and history capture
}

type recoveredHistEvent struct {
	slot   uint64
	oldRow []byte
	newRow []byte
	unit   string
}

func tablePaths(dir string, schema *Schema) (data, wal, lock string) {
	base := filepath.Join(dir, fileBase(schema.Name))
	return base + ".fdb", base + ".wal", base + ".lock"
}

func tableHistPath(dir string, schema *Schema) string {
	return filepath.Join(dir, fileBase(schema.Name)+".hist")
}

func buildHeader(schema *Schema) []byte {
	h := make([]byte, HeaderSize)
	copy(h[0:8], fileMagic)
	binary.LittleEndian.PutUint32(h[8:12], fileFormatVer)
	binary.LittleEndian.PutUint32(h[12:16], uint32(schema.RowWidth))
	binary.LittleEndian.PutUint32(h[16:20], uint32(schema.NullBitmapBytes))
	binary.LittleEndian.PutUint32(h[20:24], uint32(len(schema.Columns)))
	copy(h[24:88], []byte(schema.SchemaHash))
	return h
}

func validateHeader(h []byte, schema *Schema) error {
	if len(h) < HeaderSize {
		return fmt.Errorf("short header")
	}
	if string(h[0:8]) != fileMagic {
		return fmt.Errorf("bad file magic %q", string(h[0:8]))
	}
	if v := binary.LittleEndian.Uint32(h[8:12]); v != fileFormatVer {
		return fmt.Errorf("unsupported file format version %d", v)
	}
	rw := int(binary.LittleEndian.Uint32(h[12:16]))
	nb := int(binary.LittleEndian.Uint32(h[16:20]))
	nc := int(binary.LittleEndian.Uint32(h[20:24]))
	sh := string(h[24:88])
	if rw != schema.RowWidth || nb != schema.NullBitmapBytes || nc != len(schema.Columns) {
		return fmt.Errorf("header/schema mismatch: row_width %d/%d null %d/%d cols %d/%d", rw, schema.RowWidth, nb, schema.NullBitmapBytes, nc, len(schema.Columns))
	}
	if sh != schema.SchemaHash {
		return fmt.Errorf("schema hash mismatch in table header")
	}
	return nil
}

// CreateTableFile creates a new empty .fdb file with its fixed header.
func CreateTableFile(dir string, schema *Schema) error {
	dataPath, _, _ := tablePaths(dir, schema)
	if _, err := os.Stat(dataPath); err == nil {
		return fmt.Errorf("table file already exists: %s", dataPath)
	}
	f, err := os.OpenFile(dataPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.WriteAt(buildHeader(schema), 0); err != nil {
		return err
	}
	return f.Sync()
}

// OpenTable opens an existing table, takes a cross-process writer lock, recovers
// the WAL, validates the fixed file math, and maps the file for direct reads.
func OpenTable(dir string, schema *Schema) (*Table, error) {
	return openTableWithOptionsFull(dir, schema, false, false, readPersistedVersion(dir))
}

func readPersistedVersion(dir string) uint64 {
	f, err := os.Open(filepath.Join(dir, "version"))
	if err != nil {
		return 0
	}
	defer f.Close()
	var buf [8]byte
	if _, err := f.ReadAt(buf[:], 0); err != nil {
		return 0
	}
	return binary.LittleEndian.Uint64(buf[:])
}

func openTableWithOptions(dir string, schema *Schema, disableHistory bool) (*Table, error) {
	return openTableWithOptionsFull(dir, schema, disableHistory, false, readPersistedVersion(dir))
}

func openTableWithOptionsFull(dir string, schema *Schema, disableHistory bool, historyAuto bool, persistedVersion uint64) (*Table, error) {
	dataPath, walPath, lockPath := tablePaths(dir, schema)
	histPath := tableHistPath(dir, schema)
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lockFile.Close()
		return nil, fmt.Errorf("table %s is locked by another process: %w", schema.Name, err)
	}
	releaseLock := func() {
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		_ = lockFile.Close()
	}
	dataFile, err := os.OpenFile(dataPath, os.O_RDWR, 0o644)
	if err != nil {
		releaseLock()
		return nil, err
	}
	hdr := make([]byte, HeaderSize)
	if _, err := dataFile.ReadAt(hdr, 0); err != nil {
		dataFile.Close()
		releaseLock()
		return nil, fmt.Errorf("read header: %w", err)
	}
	if err := validateHeader(hdr, schema); err != nil {
		dataFile.Close()
		releaseLock()
		return nil, err
	}
	walHadFrames := false
	if st, serr := os.Stat(walPath); serr == nil && st.Size() > 0 {
		walHadFrames = true
	}
	// Crash-recovery .hist completeness (T02): each autocommit Put records its
	// pre-image as a walUndo frame, so recoverWALWithCommitsHook can hand the
	// exact pre-image of every committed WAL row to this callback before replay.
	// After loadHistory we append any pre-images whose buffered .hist WriteAt
	// was lost in the crash (see recoverMissingHistory). This avoids flushing
	// .hist synchronously on the commit path while keeping SnapshotView exact
	// after kill -9.
	var recoveredEvents []recoveredHistEvent
	var applyHook walApplyCallback
	if !disableHistory && persistedVersion > 0 {
		applyHook = func(slot uint64, oldRow, newRow []byte, txID string, groupIdx int) {
			unit := txID
			if unit == "" {
				unit = "stmt:" + fmt.Sprint(groupIdx)
			}
			recoveredEvents = append(recoveredEvents, recoveredHistEvent{
				slot:   slot,
				oldRow: oldRow,
				newRow: newRow,
				unit:   unit,
			})
		}
	}
	if err := recoverWALWithCommitsHook(dataPath, walPath, schema.RowWidth, readCommitLog(dir), applyHook); err != nil {
		dataFile.Close()
		releaseLock()
		return nil, err
	}
	st, err := dataFile.Stat()
	if err != nil {
		dataFile.Close()
		releaseLock()
		return nil, err
	}
	if err := validateFileSize(st.Size(), schema.RowWidth); err != nil {
		dataFile.Close()
		releaseLock()
		return nil, err
	}
	walFile, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		dataFile.Close()
		releaseLock()
		return nil, err
	}
	histFile, err := os.OpenFile(histPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		dataFile.Close()
		walFile.Close()
		releaseLock()
		return nil, err
	}
	t := &Table{
		Schema:      schema,
		dir:         dir,
		dataPath:    dataPath,
		walPath:     walPath,
		lockPath:    lockPath,
		histPath:    histPath,
		lockFile:    lockFile,
		dataFile:    dataFile,
		walFile:     walFile,
		histFile:    histFile,
		slotCount:   uint64((st.Size() - HeaderSize) / int64(schema.RowWidth)),
		emptyRow:    make([]byte, schema.RowWidth),
		walSize:     0,
		rowHist:     map[uint64][]rowVersionEntry{},
		histVersion: 2,
	}
	if cur := binary.LittleEndian.Uint64(hdr[88:96]); cur <= t.slotCount {
		t.freeCursor.Store(cur)
	}
	t.syncCond = sync.NewCond(&t.syncMu)
	t.historyDisabled.Store(disableHistory)
	t.historyAuto.Store(historyAuto)
	if err := t.mapFile(); err != nil {
		// Fallback to ReadAt is allowed; mmap failure is non-fatal.
		t.mmapOK = false
	}
	if err := t.loadHistory(persistedVersion); err != nil {
		_ = syscall.Munmap(t.mmap)
		t.mmapOK = false
		dataFile.Close()
		walFile.Close()
		histFile.Close()
		releaseLock()
		return nil, err
	}
	if !disableHistory && len(recoveredEvents) > 0 {
		t.recoverMissingHistory(recoveredEvents, persistedVersion)
	}
	t.initUsedBitmapOnOpen(walHadFrames)
	return t, nil
}

func validateFileSize(size int64, rowWidth int) error {
	if size < HeaderSize {
		return fmt.Errorf("table file smaller than header: %d", size)
	}
	if (size-HeaderSize)%int64(rowWidth) != 0 {
		return fmt.Errorf("table file size %d violates fixed-row math (size-4096 must be multiple of row_width %d)", size, rowWidth)
	}
	return nil
}

// mmapCapacity rounds a file size up to a power-of-two virtual mapping length
// (at least 1 MiB) so growing the file via ftruncate does not require a
// munmap/mmap round trip on every new slot.
func mmapCapacity(fileSize int64) int {
	const minCap = int64(1 << 20)
	capSize := minCap
	for capSize < fileSize {
		if capSize > int64(1)<<40 {
			return int(fileSize)
		}
		capSize <<= 1
	}
	if capSize > int64(^uint(0)>>1) {
		return int(fileSize)
	}
	return int(capSize)
}

func (t *Table) mapFile() error {
	if t.mmapOK {
		_ = syscall.Munmap(t.mmap)
		t.mmap = nil
		t.mmapLen = 0
		t.mmapOK = false
	}
	st, err := t.dataFile.Stat()
	if err != nil {
		return err
	}
	if st.Size() == 0 {
		return errors.New("empty table file")
	}
	mapLen := mmapCapacity(st.Size())
	m, err := syscall.Mmap(int(t.dataFile.Fd()), 0, mapLen, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return err
	}
	t.mmap = m
	t.mmapLen = int(st.Size())
	t.mmapOK = true
	madviseRandom(m[:t.mmapLen])
	t.adviceMode.Store(1)
	return nil
}

func (t *Table) startFlusher() {
	if t.snapshotBase != nil || t.bgStop != nil {
		return
	}
	stop := make(chan struct{})
	t.bgStop = stop
	if t.perfCore != nil && t.perfCore.flushGroup != nil {
		t.perfCore.flushGroup.register(t)
		return
	}
	t.bgWG.Add(1)
	go func() {
		defer t.bgWG.Done()
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				if !t.flushDirtyPending.Load() && !t.flushHistPending.Load() {
					continue
				}
				t.flushTick()
			}
		}
	}()
}

func (t *Table) stopFlusher() {
	if t.bgStop != nil {
		if t.perfCore != nil && t.perfCore.flushGroup != nil {
			t.perfCore.flushGroup.unregister(t)
			close(t.bgStop)
			t.bgStop = nil
			return
		}
		close(t.bgStop)
		t.bgStop = nil
		t.bgWG.Wait()
	}
}

// Close checkpoints the WAL into the data file, releases the mmap and lock.
func (t *Table) Close() error {
	t.stopFlusher()
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	t.applyMu.Lock()
	defer t.applyMu.Unlock()
	var firstErr error
	if err := t.checkpointLocked(); err != nil {
		firstErr = err
	}
	// Drain in-flight table readers (they hold t.mu.RLock) before unmapping.
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.mmapOK {
		_ = syscall.Munmap(t.mmap)
		t.mmap = nil
		t.mmapOK = false
	}
	if t.walFile != nil {
		if err := t.walFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		t.walFile = nil
	}
	if t.dataFile != nil {
		if err := t.dataFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		t.dataFile = nil
	}
	if t.histFile != nil {
		_ = t.histFile.Sync()
		if err := t.histFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		t.histFile = nil
	}
	if t.lockFile != nil {
		_ = syscall.Flock(int(t.lockFile.Fd()), syscall.LOCK_UN)
		if err := t.lockFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		t.lockFile = nil
	}
	return firstErr
}

// SyncWAL fsyncs the WAL file (used to flush deferred transaction commits).
// Concurrent callers share a single group-commit fsync.
func (t *Table) SyncWAL() error {
	return t.WaitSyncedBytes(t.CurrentWALSize())
}

// groupCommitGrace bounds how long a sync leader with concurrent writers waits
// for another commit to publish its WAL end before issuing its fsync. It is a
// variable so tests can tune batch latency deterministically.
var groupCommitGrace = 2 * time.Millisecond

// WaitSyncedBytes ensures WAL bytes through end are durable under the
// configured sync mode. Concurrent waiters coalesce behind one fsync barrier
// (group commit): the leader syncs the WAL file once for its own target, then
// any waiters whose target was not covered elect a new leader for one more sync.
func (t *Table) WaitSyncedBytes(end int64) error {
	return t.waitSyncedBytes(end, false)
}

// needsFullSync reports whether bytes through end still lack the periodic
// full device sync that backs the ordered WAL barrier on macOS.
func (t *Table) needsFullSync(end int64) bool {
	if end <= 0 {
		return false
	}
	t.syncMu.Lock()
	defer t.syncMu.Unlock()
	return t.syncedFullBytes < end
}

// markFullSynced records that a device-wide full sync durably covers bytes
// through end for this table (used by the coalesced durability flusher).
func (t *Table) markFullSynced(end int64) {
	if end <= 0 {
		return
	}
	t.syncMu.Lock()
	if end > t.syncedFullBytes {
		t.syncedFullBytes = end
	}
	t.syncMu.Unlock()
}

// publishWALSyncEnd makes an appended commit available to the next sync leader
// before its own waiter reaches the barrier.
func (t *Table) publishWALSyncEnd(end int64) {
	t.syncMu.Lock()
	t.publishWALSyncEndLocked(end)
	t.syncMu.Unlock()
}

func (t *Table) publishWALSyncEndLocked(end int64) {
	if end > t.syncedBytes && end > t.syncPendingMax {
		t.syncPendingMax = end
		if t.syncNotify != nil {
			close(t.syncNotify)
			t.syncNotify = nil
		}
	}
}

func (t *Table) waitSyncedBytes(end int64, forceFull bool) error {
	if end <= 0 || t.asyncWAL.Load() {
		return nil
	}
	if g := t.activeWALGroup(); g != nil {
		if target, ok := t.mirrorTargetFor(end); ok {
			return g.waitOffset(t, target)
		}
	}
	t.syncMu.Lock()
	defer t.syncMu.Unlock()
	// Capture this request as pending so whichever caller leads next covers it.
	t.publishWALSyncEndLocked(end)
	graceWaited := false
	for {
		covered := t.syncedBytes
		if forceFull {
			covered = t.syncedFullBytes
		}
		if covered >= end {
			break
		}
		if t.syncErr != nil {
			err := t.syncErr
			t.syncErr = nil
			return err
		}
		if t.syncing {
			t.syncCond.Wait()
			continue
		}
		if !graceWaited && !forceFull && t.walWriters.Load() > 1 && t.syncPendingMax <= end {
			// Only another writer to this WAL can join this fsync barrier.
			graceWaited = true
			if t.perfCore != nil {
				t.perfCore.walGraceWaits.Add(1)
			}
			if t.syncNotify == nil {
				t.syncNotify = make(chan struct{})
			}
			notify := t.syncNotify
			t.syncMu.Unlock()
			timer := time.NewTimer(groupCommitGrace)
			select {
			case <-notify:
				timer.Stop()
			case <-timer.C:
			}
			t.syncMu.Lock()
			continue
		}
		t.syncing = true
		if t.syncNotify != nil {
			close(t.syncNotify)
			t.syncNotify = nil
		}
		target := t.syncPendingMax
		if target < end {
			target = end
		}
		t.syncPendingMax = 0
		t.syncMu.Unlock()
		err := t.syncWALFile(target, forceFull)
		t.syncMu.Lock()
		t.syncing = false
		if err != nil {
			t.syncErr = err
		} else {
			if target > t.syncedBytes {
				t.syncedBytes = target
			}
			if forceFull && target > t.syncedFullBytes {
				t.syncedFullBytes = target
			}
		}
		t.syncCond.Broadcast()
	}
	return t.syncErr
}

func (t *Table) syncWALFile(syncBytes int64, forceFull bool) error {
	if t.walFile == nil {
		return errors.New("table is closed")
	}
	t.syncCalls.Add(1)
	start := time.Now()
	var err error
	switch {
	case !forceFull && t.perfCore != nil && t.perfCore.orderedWALSync.Load():
		// Ordered barrier (~0.4 ms on APFS) instead of F_FULLFSYNC (~20 ms).
		err = syncOrdered(t.walFile)
	case t.useIOUring.Load():
		if handled, handledErr := ioUringFsync(int(t.walFile.Fd())); handled {
			err = handledErr
		} else {
			err = syncWALFileDurable(t.walFile)
		}
	default:
		err = syncWALFileDurable(t.walFile)
	}
	if t.perfCore != nil {
		t.perfCore.noteWALSync(time.Since(start), syncBytes)
	}
	return err
}

// Checkpoint flushes dirty mmap ranges and buffered history, fsyncs data and
// empties the WAL. Committed rows remain durable in .fdb.
func (t *Table) Checkpoint() error {
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	t.applyMu.Lock()
	defer t.applyMu.Unlock()
	return t.checkpointLocked()
}

func (t *Table) checkpointLocked() error {
	if t.dataFile == nil || t.walFile == nil {
		t.mu.Lock()
		err := t.flushHistoryLocked()
		t.mu.Unlock()
		if t.histFile != nil {
			_ = t.histFile.Sync()
		}
		return err
	}
	t.mu.Lock()
	var cursorBuf [8]byte
	binary.LittleEndian.PutUint64(cursorBuf[:], t.freeCursor.Load())
	if t.mmapOK && t.mmapLen >= 96 {
		copy(t.mmap[88:96], cursorBuf[:])
		t.addDirtyRangeLocked(88, 8)
	} else {
		if _, err := t.dataFile.WriteAt(cursorBuf[:], 88); err != nil {
			t.mu.Unlock()
			return err
		}
	}
	if err := t.flushDirtyLocked(); err != nil {
		t.mu.Unlock()
		return err
	}
	t.mu.Unlock()
	if t.histFile != nil {
		// History, the used bitmap and the WAL truncate only need ordering
		// relative to the single full data-file sync below; avoid three extra
		// full device cache drains per table checkpoint.
		if err := syncOrdered(t.histFile); err != nil {
			return err
		}
	}
	if err := durabilityFullSync(t.dataFile); err != nil {
		return err
	}
	if err := t.saveUsedBitmap(); err != nil {
		return err
	}
	if t.perfCore != nil {
		t.perfCore.noteBufFlush()
	}
	// A shared WAL group must record the checkpoint marker durably before the
	// per-table WAL is truncated, so crash recovery knows old mirrored frames
	// are already reflected in the checkpointed .fdb.
	if g := t.activeWALGroup(); g != nil {
		end, err := g.append(walGroupKindCheckpoint, t.Schema.Name, 0, nil)
		if err != nil {
			return err
		}
		if err := g.waitOffset(t, end); err != nil {
			return err
		}
	}
	t.walMu.Lock()
	if err := t.walFile.Truncate(0); err != nil {
		t.walMu.Unlock()
		return err
	}
	if _, err := t.walFile.Seek(0, io.SeekStart); err != nil {
		t.walMu.Unlock()
		return err
	}
	if err := syncOrdered(t.walFile); err != nil {
		t.walMu.Unlock()
		return err
	}
	t.walSize = 0
	t.walCap = 0
	t.walPreallocOff = false
	t.lsn = 0
	t.walMu.Unlock()
	t.syncMu.Lock()
	if t.syncedBytes > 0 {
		// WAL was truncated; previous byte watermarks no longer apply.
		t.syncedBytes = 0
		t.syncedFullBytes = 0
		t.syncPendingMax = 0
	}
	t.mirrorPoints = nil
	t.syncMu.Unlock()
	return nil
}

func (t *Table) addDirtyRangeLocked(off int64, n int) {
	if n <= 0 {
		return
	}
	const pageSize = int64(4096)
	start := off &^ (pageSize - 1)
	end := (off + int64(n) + pageSize - 1) &^ (pageSize - 1)
	if end <= start {
		end = start + pageSize
	}
	if k := len(t.dirty); k > 0 && t.dirty[k-1].end >= start {
		if end > t.dirty[k-1].end {
			t.dirty[k-1].end = end
		}
	} else {
		t.dirty = append(t.dirty, dirtyRange{start: start, end: end})
	}
	t.dirtyBytes += int64(n)
	if t.dirtySince.IsZero() {
		t.dirtySince = time.Now()
	}
	t.flushDirtyPending.Store(true)
}

func (t *Table) flushDirtyRangesLocked() error {
	return t.flushDirtyRangesModeLocked(true)
}

// flushDirtyAsyncLocked schedules asynchronous write-back for dirty mmap
// spans (MS_ASYNC). Used by the periodic write-behind flusher: it bounds dirty
// page memory without blocking on a synchronous device cache drain. The WAL
// still provides durability until the next checkpoint's synchronous flush.
func (t *Table) flushDirtyRangesAsyncLocked() error {
	return t.flushDirtyRangesModeLocked(false)
}

func (t *Table) flushDirtyRangesModeLocked(sync bool) error {
	if len(t.dirty) == 0 {
		return nil
	}
	var firstErr error
	if t.mmapOK && t.mmap != nil {
		for _, r := range t.dirty {
			if r.start < 0 {
				r.start = 0
			}
			if r.end > int64(t.mmapLen) {
				r.end = int64(t.mmapLen)
			}
			if r.end <= r.start {
				continue
			}
			var err error
			if sync {
				err = msyncSpan(t.mmap[r.start:r.end])
			} else {
				err = msyncSpanAsync(t.mmap[r.start:r.end])
			}
			if err != nil {
				firstErr = err
				break
			}
		}
	} else if sync {
		firstErr = errMsyncNoMmap
	}
	if firstErr != nil && sync && t.dataFile != nil {
		if err := t.dataFile.Sync(); err != nil {
			return err
		}
		firstErr = nil
	}
	if firstErr != nil && sync {
		// Keep dirty ranges for a later checkpoint retry rather than dropping
		// them after a failed synchronous flush.
		return firstErr
	}
	t.dirty = t.dirty[:0]
	t.dirtyBytes = 0
	t.dirtySince = time.Time{}
	if t.perfCore != nil {
		t.perfCore.noteFDBWrite()
	}
	return nil
}

var errMsyncNoMmap = errors.New("mmap unavailable; falling back to file sync")

// flushDirtyLocked flushes dirty mmap page spans and buffered history records.
// Caller holds t.mu for writing.
func (t *Table) flushDirtyLocked() error {
	if err := t.flushDirtyRangesLocked(); err != nil {
		return err
	}
	return t.flushHistoryLocked()
}

// flushDirtyAsyncLocked schedules asynchronous write-back of dirty mmap spans
// and flushes buffered history records. Caller holds t.mu for writing.
func (t *Table) flushDirtyAsyncLocked() error {
	if err := t.flushDirtyRangesAsyncLocked(); err != nil {
		return err
	}
	return t.flushHistoryLocked()
}

func (t *Table) flushHistoryLocked() error {
	if len(t.histBuf) == 0 {
		return nil
	}
	if t.histFile == nil {
		t.histBuf = t.histBuf[:0]
		t.histBufSince = time.Time{}
		return nil
	}
	if _, err := t.histFile.WriteAt(t.histBuf, t.histFlushOff); err != nil {
		return err
	}
	if t.perfCore != nil {
		t.perfCore.noteHistWrite()
	}
	t.histFlushOff += int64(len(t.histBuf))
	t.histBuf = t.histBuf[:0]
	t.histBufSince = time.Time{}
	return nil
}

// growDataFileLocked extends the fixed-width data file only when a committed
// write targets a slot beyond the current high-water mark. Holes are
// zero-filled (StatusEmpty = 0). Caller holds t.mu.
func (t *Table) growDataFileLocked(newSlotCount uint64) error {
	if newSlotCount <= t.slotCount {
		return nil
	}
	newSize := int64(HeaderSize) + int64(newSlotCount)*int64(t.Schema.RowWidth)
	if err := t.dataFile.Truncate(newSize); err != nil {
		return err
	}
	t.slotCount = newSlotCount
	if t.mmapOK && newSize <= int64(len(t.mmap)) {
		// The existing mapping already covers the extended file; only the
		// logical valid length changes. Pages become accessible after the
		// ftruncate above.
		t.mmapLen = int(newSize)
		return nil
	}
	if err := t.mapFile(); err != nil {
		// Keep ReadAt fallback.
		t.mmapOK = false
		t.mmapLen = 0
	}
	return nil
}

// WriteSeq returns the committed row-change sequence for cache validation.
func (t *Table) WriteSeq() uint64 {
	if t == nil {
		return 0
	}
	if t.snapshotBase != nil {
		return t.snapshotBase.WriteSeq()
	}
	return t.writeSeq.Load()
}

// SlotOffset returns the direct offset formula: HeaderSize + slot*row_width.
func (t *Table) SlotOffset(slot uint64) int64 {
	return int64(HeaderSize) + int64(slot)*int64(t.Schema.RowWidth)
}

// SlotCount returns the number of allocated slots derived from file length.
func (t *Table) SlotCount() uint64 {
	if t.snapshotBase != nil {
		return t.snapshotBase.SlotCount()
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.slotCount
}

// snapshotClone returns a read-only Table view that reconstructs rows as of the
// given DB commit version from the shared history chain.
func (t *Table) snapshotClone(version uint64) *Table {
	return &Table{
		Schema:          t.Schema,
		dir:             t.dir,
		dataPath:        t.dataPath,
		walPath:         t.walPath,
		lockPath:        t.lockPath,
		snapshotBase:    t,
		snapshotVersion: version,
	}
}

// snapshotOldRowLocked returns the earliest pre-image recorded after version,
// which is the row as it existed at version. Caller holds base.mu.
func (t *Table) snapshotOldRowLocked(slot uint64, raw []byte, version uint64) []byte {
	for _, h := range t.rowHist[slot] {
		if h.version > version {
			return h.old
		}
	}
	return raw
}

// pruneRowHistory removes pre-images at or before minVersion. Caller must
// ensure no active snapshot older than minVersion can still need them.
func (t *Table) pruneRowHistory(minVersion uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pruneRowHistoryLocked(minVersion)
}

// pruneRowHistoryLocked removes pre-images at or before minVersion. Caller holds t.mu.
func (t *Table) pruneRowHistoryLocked(minVersion uint64) {
	if len(t.rowHist) == 0 {
		return
	}
	changed := false
	for slot, entries := range t.rowHist {
		keep := make([]rowVersionEntry, 0, len(entries))
		for _, e := range entries {
			if e.version > minVersion && e.pendingID == 0 {
				keep = append(keep, e)
			} else if e.version <= minVersion && e.pendingID == 0 {
				changed = true
			} else if e.pendingID != 0 {
				keep = append(keep, e)
			}
		}
		if len(keep) == 0 {
			delete(t.rowHist, slot)
		} else {
			t.rowHist[slot] = keep
		}
	}
	if changed {
		_ = t.rewriteHistoryLocked()
	}
}

const histMagic = "FMVCHIST"
const histHeaderSize = 16
const histFormatV1 = byte(1)
const histFormatV2 = byte(2)
const histFlushBytes = 64 << 10

type histV2Parsed struct {
	version uint64
	slot    uint64
	mask    []byte
	status  byte
	nulls   []byte
	vals    []byte
}

func parseHistV2Record(data []byte, off int, s *Schema) (histV2Parsed, int, error) {
	var rec histV2Parsed
	if off+16 > len(data) {
		return rec, off, io.ErrUnexpectedEOF
	}
	rec.version = binary.LittleEndian.Uint64(data[off : off+8])
	rec.slot = binary.LittleEndian.Uint64(data[off+8 : off+16])
	maskLen := (len(s.Columns) + 7) / 8
	nb := s.NullBitmapBytes
	p := off + 16
	if maskLen+1+nb > len(data)-p {
		return rec, off, io.ErrUnexpectedEOF
	}
	rec.mask = data[p : p+maskLen]
	p += maskLen
	rec.status = data[p]
	p++
	rec.nulls = data[p : p+nb]
	p += nb
	valsStart := p
	for i := range s.Columns {
		if rec.mask[i/8]&(1<<uint(i%8)) != 0 {
			if rec.nulls[i/8]&(1<<uint(i%8)) == 0 {
				p += s.Columns[i].Width
				if p > len(data) {
					return rec, off, io.ErrUnexpectedEOF
				}
			}
		}
	}
	rec.vals = data[valsStart:p]
	return rec, p, nil
}

func encodeHistV2Record(dst []byte, version, slot uint64, oldRow, newRow []byte, s *Schema) []byte {
	maskLen := (len(s.Columns) + 7) / 8
	nb := s.NullBitmapBytes
	var maskStack [16]byte
	var mask []byte
	if maskLen <= len(maskStack) {
		mask = maskStack[:maskLen]
	} else {
		mask = make([]byte, maskLen)
	}
	for i := range mask {
		mask[i] = 0
	}
	full := newRow == nil || len(newRow) != s.RowWidth || len(oldRow) != s.RowWidth
	for i := range s.Columns {
		if full {
			mask[i/8] |= 1 << uint(i%8)
			continue
		}
		col := &s.Columns[i]
		oldNull := oldRow[1+i/8]&(1<<uint(i%8)) != 0
		newNull := newRow[1+i/8]&(1<<uint(i%8)) != 0
		if oldNull != newNull {
			mask[i/8] |= 1 << uint(i%8)
			continue
		}
		if !oldNull && !bytes.Equal(oldRow[col.Offset:col.Offset+col.Width], newRow[col.Offset:col.Offset+col.Width]) {
			mask[i/8] |= 1 << uint(i%8)
		}
	}
	var hdr [16]byte
	binary.LittleEndian.PutUint64(hdr[0:8], version)
	binary.LittleEndian.PutUint64(hdr[8:16], slot)
	dst = append(dst, hdr[:]...)
	dst = append(dst, mask...)
	dst = append(dst, oldRow[0])
	dst = append(dst, oldRow[1:1+nb]...)
	for i := range s.Columns {
		if mask[i/8]&(1<<uint(i%8)) == 0 {
			continue
		}
		if oldRow[1+i/8]&(1<<uint(i%8)) != 0 {
			continue
		}
		col := &s.Columns[i]
		dst = append(dst, oldRow[col.Offset:col.Offset+col.Width]...)
	}
	return dst
}

func applyHistDelta(cur []byte, rec histV2Parsed, s *Schema) []byte {
	old := make([]byte, s.RowWidth)
	if len(cur) == s.RowWidth {
		copy(old, cur)
	}
	old[0] = rec.status
	copy(old[1:1+s.NullBitmapBytes], rec.nulls)
	vi := 0
	for i := range s.Columns {
		if rec.mask[i/8]&(1<<uint(i%8)) == 0 {
			continue
		}
		col := &s.Columns[i]
		if rec.nulls[i/8]&(1<<uint(i%8)) != 0 {
			for k := 0; k < col.Width; k++ {
				old[col.Offset+k] = 0
			}
			continue
		}
		if vi+col.Width > len(rec.vals) {
			break
		}
		copy(old[col.Offset:col.Offset+col.Width], rec.vals[vi:vi+col.Width])
		vi += col.Width
	}
	return old
}

func (t *Table) currentRowForHistory(slot uint64) []byte {
	if slot >= t.slotCount {
		return nil
	}
	off := t.SlotOffset(slot)
	buf := make([]byte, t.Schema.RowWidth)
	if t.mmapOK && int(off)+t.Schema.RowWidth <= t.mmapLen {
		copy(buf, t.mmap[off:int(off)+t.Schema.RowWidth])
		return buf
	}
	if t.dataFile != nil {
		if _, err := t.dataFile.ReadAt(buf, off); err == nil || errors.Is(err, io.EOF) {
			return buf
		}
	}
	return nil
}

func (t *Table) loadHistory(persistedVersion uint64) error {
	if t.histFile == nil || t.historyDisabled.Load() {
		return nil
	}
	st, err := t.histFile.Stat()
	if err != nil {
		return err
	}
	if st.Size() < histHeaderSize {
		return nil
	}
	data := make([]byte, st.Size())
	if _, err := t.histFile.ReadAt(data, 0); err != nil && err != io.EOF {
		return err
	}
	if string(data[:8]) != histMagic {
		return nil
	}
	t.histVersion = data[8]
	if t.histVersion == histFormatV1 {
		recSize := 16 + t.Schema.RowWidth
		off := histHeaderSize
		for off+recSize <= len(data) {
			rec := data[off : off+recSize]
			ver := binary.LittleEndian.Uint64(rec[0:8])
			slot := binary.LittleEndian.Uint64(rec[8:16])
			if ver == 0 || ver > persistedVersion {
				break
			}
			old := make([]byte, t.Schema.RowWidth)
			copy(old, rec[16:])
			t.rowHist[slot] = append(t.rowHist[slot], rowVersionEntry{version: ver, old: old})
			if ver > t.histMaxVersion {
				t.histMaxVersion = ver
			}
			off += recSize
		}
		t.histSize = int64(off)
		t.histFlushOff = int64(off)
		if int64(off) < st.Size() {
			_ = t.histFile.Truncate(int64(off))
		}
		return nil
	}
	if t.histVersion != histFormatV2 {
		return nil
	}
	bySlot := map[uint64][]histV2Parsed{}
	off := histHeaderSize
	for off < len(data) {
		rec, next, perr := parseHistV2Record(data, off, t.Schema)
		if perr != nil {
			break
		}
		if rec.version == 0 || rec.version > persistedVersion {
			break
		}
		bySlot[rec.slot] = append(bySlot[rec.slot], rec)
		if rec.version > t.histMaxVersion {
			t.histMaxVersion = rec.version
		}
		if next <= off {
			break
		}
		off = next
	}
	lastValid := off
	for slot, recs := range bySlot {
		cur := t.currentRowForHistory(slot)
		if cur == nil {
			cur = make([]byte, t.Schema.RowWidth)
			cur[0] = StatusEmpty
		}
		olds := make([][]byte, len(recs))
		for i := len(recs) - 1; i >= 0; i-- {
			old := applyHistDelta(cur, recs[i], t.Schema)
			olds[i] = old
			cur = old
		}
		for i, rec := range recs {
			t.rowHist[slot] = append(t.rowHist[slot], rowVersionEntry{version: rec.version, old: olds[i]})
		}
	}
	t.histSize = int64(lastValid)
	t.histFlushOff = int64(lastValid)
	if int64(lastValid) < st.Size() {
		_ = t.histFile.Truncate(int64(lastValid))
	}
	return nil
}

func (t *Table) appendHistoryLocked(version uint64, slot uint64, oldRow, newRow []byte) error {
	if t.histFile == nil || version == 0 || t.historyDisabled.Load() {
		return nil
	}
	if len(oldRow) != t.Schema.RowWidth {
		return fmt.Errorf("history row length %d != row_width %d", len(oldRow), t.Schema.RowWidth)
	}
	if t.histSize < histHeaderSize {
		var hdr [histHeaderSize]byte
		copy(hdr[:], []byte(histMagic))
		if t.histVersion != histFormatV1 {
			t.histVersion = histFormatV2
		}
		hdr[8] = t.histVersion
		t.histBuf = append(t.histBuf, hdr[:]...)
		t.histSize = histHeaderSize
		if t.histBufSince.IsZero() {
			t.histBufSince = time.Now()
		}
	}
	start := len(t.histBuf)
	if t.histVersion == histFormatV1 {
		n := 16 + t.Schema.RowWidth
		t.histBuf = append(t.histBuf, make([]byte, n)...)
		rec := t.histBuf[start:]
		binary.LittleEndian.PutUint64(rec[0:8], version)
		binary.LittleEndian.PutUint64(rec[8:16], slot)
		copy(rec[16:], oldRow)
	} else {
		t.histBuf = encodeHistV2Record(t.histBuf, version, slot, oldRow, newRow, t.Schema)
		if t.histBufSince.IsZero() {
			t.histBufSince = time.Now()
		}
	}
	t.histSize += int64(len(t.histBuf) - start)
	t.flushHistPending.Store(true)
	if version > t.histMaxVersion {
		t.histMaxVersion = version
	}
	if len(t.histBuf) >= histFlushBytes {
		return t.flushHistoryLocked()
	}
	return nil
}

// maybeTrimHistoryLocked prunes history that no active snapshot can need and
// enforces historyMaxBytes subject to the oldest active snapshot's boundary.
// Caller holds t.mu.
func (t *Table) maybeTrimHistoryLocked() {
	hasActive := false
	var minActive uint64
	if t.snapState != nil {
		t.snapState.mu.Lock()
		for _, v := range t.snapState.active {
			if !hasActive || v < minActive {
				minActive = v
				hasActive = true
			}
		}
		t.snapState.mu.Unlock()
	}
	if hasActive {
		t.pruneRowHistoryLocked(minActive)
	}
	max := t.historyMaxBytes
	if max <= 0 || t.histSize <= max || t.histSize <= histHeaderSize {
		return
	}
	minVersion := ^uint64(0)
	if hasActive {
		minVersion = minActive
	}
	t.pruneRowHistoryLocked(minVersion)
}

// rewriteHistoryLocked compacts the on-disk history to match rowHist.
// Caller holds t.mu.
func (t *Table) rewriteHistoryLocked() error {
	if t.histFile == nil {
		return nil
	}
	if err := t.histFile.Truncate(0); err != nil {
		return err
	}
	t.histBuf = t.histBuf[:0]
	t.histSize = 0
	t.histFlushOff = 0
	t.histMaxVersion = 0
	t.histVersion = histFormatV2
	t.histBufSince = time.Time{}
	if len(t.rowHist) == 0 {
		return nil
	}
	for slot, entries := range t.rowHist {
		committed := make([]rowVersionEntry, 0, len(entries))
		for _, e := range entries {
			if e.pendingID == 0 {
				committed = append(committed, e)
			}
		}
		if len(committed) == 0 {
			continue
		}
		curRow := t.currentRowForHistory(slot)
		for i, e := range committed {
			var newRow []byte
			if i+1 < len(committed) {
				newRow = committed[i+1].old
			} else {
				newRow = curRow
			}
			if err := t.appendHistoryLocked(e.version, slot, e.old, newRow); err != nil {
				return err
			}
		}
	}
	return nil
}

// patchPendingHistory assigns the final commit version to pending pre-images
// for slot/pendingID and persists them to the history file.
func (t *Table) patchPendingHistory(slot uint64, pendingID, version uint64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	entries := t.rowHist[slot]
	for i := range entries {
		if entries[i].pendingID == pendingID {
			entries[i].version = version
			entries[i].pendingID = 0
			if err := t.appendHistoryLocked(version, slot, entries[i].old, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

// recoverMissingHistory appends pre-image records for committed WAL rows that
// were replayed during crash recovery but whose buffered .hist write was lost.
// Version numbers are interpolated between the last persisted history version
// and the persisted DB version, one version per WAL commit unit.
func (t *Table) recoverMissingHistory(events []recoveredHistEvent, persistedVersion uint64) {
	if len(events) == 0 || persistedVersion == 0 || t.historyDisabled.Load() {
		return
	}
	base := t.histMaxVersion
	if persistedVersion <= base {
		return
	}
	avail := persistedVersion - base
	bySlot := map[uint64][]int{}
	for i, ev := range events {
		bySlot[ev.slot] = append(bySlot[ev.slot], i)
	}
	missing := map[int]bool{}
	for slot, idxs := range bySlot {
		existing := t.rowHist[slot]
		m := len(existing)
		e := len(idxs)
		maxf := m
		if e < maxf {
			maxf = e
		}
		flushed := 0
		for cand := maxf; cand >= 0; cand-- {
			ok := true
			for j := 0; j < cand; j++ {
				if !bytes.Equal(existing[m-cand+j].old, events[idxs[j]].oldRow) {
					ok = false
					break
				}
			}
			if ok {
				flushed = cand
				break
			}
		}
		for j := flushed; j < e; j++ {
			missing[idxs[j]] = true
		}
	}
	if len(missing) == 0 {
		return
	}
	var unitOrder []string
	seenUnit := map[string]bool{}
	for i := range events {
		if !missing[i] {
			continue
		}
		u := events[i].unit
		if u == "" {
			u = "stmt:0"
		}
		if !seenUnit[u] {
			seenUnit[u] = true
			unitOrder = append(unitOrder, u)
		}
	}
	unitVer := map[string]uint64{}
	nUnits := len(unitOrder)
	for j, u := range unitOrder {
		var v uint64
		if nUnits <= 1 || avail <= 1 {
			v = persistedVersion
		} else {
			v = base + 1 + uint64(int64(j)*int64(avail-1)/int64(nUnits-1))
		}
		if v <= base {
			v = base + 1
		}
		if v > persistedVersion {
			v = persistedVersion
		}
		unitVer[u] = v
	}
	for i, ev := range events {
		if !missing[i] {
			continue
		}
		u := ev.unit
		if u == "" {
			u = "stmt:0"
		}
		ver := unitVer[u]
		if ver == 0 {
			continue
		}
		if err := t.appendHistoryLocked(ver, ev.slot, ev.oldRow, ev.newRow); err != nil {
			break
		}
		t.rowHist[ev.slot] = append(t.rowHist[ev.slot], rowVersionEntry{version: ver, old: ev.oldRow})
	}
}

// CheckHistoryFile validates the .hist file layout (v1 fixed records or v2
// variable-length delta records) for doctor/maintenance checks.
func CheckHistoryFile(path string, s *Schema) error {
	st, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if st.Size() == 0 {
		return nil
	}
	if st.Size() < histHeaderSize {
		return fmt.Errorf("history file smaller than header")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if s == nil {
		return fmt.Errorf("nil schema")
	}
	if st.Size() > 1<<30 {
		return fmt.Errorf("history file too large: %d", st.Size())
	}
	data := make([]byte, st.Size())
	if _, err := f.ReadAt(data, 0); err != nil && err != io.EOF {
		return err
	}
	if string(data[:8]) != histMagic {
		return fmt.Errorf("bad history file magic")
	}
	switch data[8] {
	case histFormatV1:
		recSize := 16 + s.RowWidth
		if (st.Size()-histHeaderSize)%int64(recSize) != 0 {
			return fmt.Errorf("history size %d not aligned to record size %d", st.Size(), recSize)
		}
	case histFormatV2:
		off := histHeaderSize
		for off < len(data) {
			_, next, perr := parseHistV2Record(data, off, s)
			if perr != nil {
				return fmt.Errorf("history v2 record at offset %d invalid: %v", off, perr)
			}
			if next <= off {
				return fmt.Errorf("history v2 record at offset %d did not advance", off)
			}
			off = next
		}
	default:
		return fmt.Errorf("unsupported history format version %d", data[8])
	}
	return nil
}

// CurrentWALSize returns the current WAL end offset.
func (t *Table) CurrentWALSize() int64 {
	t.walMu.Lock()
	defer t.walMu.Unlock()
	return t.walSize
}

// removePendingHistory discards an uncommitted pre-image.
func (t *Table) removePendingHistory(slot uint64, pendingID uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	entries := t.rowHist[slot]
	for i := range entries {
		if entries[i].pendingID == pendingID {
			entries = append(entries[:i], entries[i+1:]...)
			break
		}
	}
	if len(entries) == 0 {
		delete(t.rowHist, slot)
	} else {
		t.rowHist[slot] = entries
	}
}

func (t *Table) snapshotScanRange(startSlot, endSlot uint64, fn func(slot uint64, raw []byte) error) error {
	b := t.snapshotBase
	b.ensureUsedReady()
	b.mu.RLock()
	defer b.mu.RUnlock()
	version := t.snapshotVersion
	return b.scanRangeLocked(startSlot, endSlot, func(slot uint64, raw []byte) error {
		if old := b.snapshotOldRowLocked(slot, raw, version); old != nil {
			raw = old
		}
		return fn(slot, raw)
	})
}

// ReadRow reads one fixed-width row (copy) at its computed offset.
func (t *Table) ReadRow(slot uint64) ([]byte, error) {
	if t.perfCore != nil {
		t.perfCore.noteTableIO(t.Schema.Name, "read", 1, 0)
	}
	if t.snapshotBase != nil {
		b := t.snapshotBase
		b.mu.RLock()
		defer b.mu.RUnlock()
		raw, err := b.readRowLocked(slot)
		if err != nil {
			return nil, err
		}
		if old := b.snapshotOldRowLocked(slot, raw, t.snapshotVersion); old != nil && &old[0] != &raw[0] {
			out := make([]byte, len(old))
			copy(out, old)
			return out, nil
		}
		return raw, nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.mmapOK && t.adviceMode.Swap(1) != 1 {
		madviseRandom(t.mmap[:t.mmapLen])
	}
	return t.readRowLocked(slot)
}

// WithRawRow invokes fn with a direct read-only view of the raw fixed-width
// row while the table read lock is held. The slice (and any pooled fallback
// buffer it may reference) is only valid for the duration of fn; callers must
// copy data they need to retain.
func (t *Table) WithRawRow(slot uint64, fn func(raw []byte) error) error {
	if t.snapshotBase != nil {
		b := t.snapshotBase
		b.mu.RLock()
		defer b.mu.RUnlock()
		if slot >= b.slotCount {
			return fmt.Errorf("slot %d out of range (slots=%d)", slot, b.slotCount)
		}
		off := b.SlotOffset(slot)
		if b.Inst.Hook != nil {
			b.Inst.Hook(off, b.Schema.RowWidth)
		}
		bb := b.getRowBuf(b.Schema.RowWidth)
		defer b.putRowBuf(bb)
		raw, err := b.readRawAtLocked(slot, bb.b)
		if err != nil {
			return err
		}
		if old := b.snapshotOldRowLocked(slot, raw, t.snapshotVersion); old != nil {
			raw = old
		}
		return fn(raw)
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if slot >= t.slotCount {
		return fmt.Errorf("slot %d out of range (slots=%d)", slot, t.slotCount)
	}
	if t.mmapOK && t.adviceMode.Swap(1) != 1 {
		madviseRandom(t.mmap[:t.mmapLen])
	}
	off := t.SlotOffset(slot)
	if t.Inst.Hook != nil {
		t.Inst.Hook(off, t.Schema.RowWidth)
	}
	bb := t.getRowBuf(t.Schema.RowWidth)
	defer t.putRowBuf(bb)
	raw, err := t.readRawAtLocked(slot, bb.b)
	if err != nil {
		return err
	}
	return fn(raw)
}

// ReadRowInto copies one row into a caller-owned buffer of at least RowWidth.
func (t *Table) ReadRowInto(slot uint64, dst []byte) error {
	if len(dst) < t.Schema.RowWidth {
		return fmt.Errorf("destination buffer %d < row_width %d", len(dst), t.Schema.RowWidth)
	}
	if t.snapshotBase != nil {
		row, err := t.ReadRow(slot)
		if err != nil {
			return err
		}
		copy(dst, row)
		return nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if slot >= t.slotCount {
		return fmt.Errorf("slot %d out of range (slots=%d)", slot, t.slotCount)
	}
	off := t.SlotOffset(slot)
	if t.Inst.Hook != nil {
		t.Inst.Hook(off, t.Schema.RowWidth)
	}
	bb := t.getRowBuf(t.Schema.RowWidth)
	defer t.putRowBuf(bb)
	raw, err := t.readRawAtLocked(slot, bb.b)
	if err != nil {
		return err
	}
	copy(dst, raw)
	return nil
}

func (t *Table) readRowLocked(slot uint64) ([]byte, error) {
	if slot >= t.slotCount {
		return nil, fmt.Errorf("slot %d out of range (slots=%d)", slot, t.slotCount)
	}
	off := t.SlotOffset(slot)
	if t.Inst.Hook != nil {
		t.Inst.Hook(off, t.Schema.RowWidth)
	}
	if t.mmapOK && int(off)+t.Schema.RowWidth <= t.mmapLen {
		if t.perfCore != nil {
			t.perfCore.noteBufRead(true)
		}
		out := make([]byte, t.Schema.RowWidth)
		copy(out, t.mmap[off:int(off)+t.Schema.RowWidth])
		return out, nil
	}
	buf := make([]byte, t.Schema.RowWidth)
	if _, err := t.dataFile.ReadAt(buf, off); err != nil {
		return nil, err
	}
	if t.perfCore != nil {
		t.perfCore.noteBufRead(false)
	}
	return buf, nil
}

// Scan iterates allocated slots in order using the used-slot bitmap. The raw
// row slice is only valid during fn.
func (t *Table) Scan(fn func(slot uint64, raw []byte) error) error {
	rows := int64(0)
	wrapped := func(slot uint64, raw []byte) error {
		rows++
		return fn(slot, raw)
	}
	noteIO := func() {
		if t.perfCore != nil {
			t.perfCore.noteTableIO(t.Schema.Name, "read", rows, 0)
			if t.perfCore.readDepth.Load() > 0 {
				t.perfCore.noteRowsScanned(rows)
			}
		}
	}
	if t.snapshotBase != nil {
		err := t.snapshotScanRange(0, t.snapshotBase.SlotCount(), wrapped)
		noteIO()
		return err
	}
	t.ensureUsedReady()
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.mmapOK && t.adviceMode.Swap(2) != 2 {
		madviseSequential(t.mmap[:t.mmapLen])
	}
	err := t.scanRangeLocked(0, t.slotCount, wrapped)
	noteIO()
	return err
}

// ScanRange iterates allocated slots in [startSlot, endSlot) in order.
func (t *Table) ScanRange(startSlot, endSlot uint64, fn func(slot uint64, raw []byte) error) error {
	rows := int64(0)
	wrapped := func(slot uint64, raw []byte) error {
		rows++
		return fn(slot, raw)
	}
	noteIO := func() {
		if t.perfCore != nil {
			t.perfCore.noteTableIO(t.Schema.Name, "read", rows, 0)
			if t.perfCore.readDepth.Load() > 0 {
				t.perfCore.noteRowsScanned(rows)
			}
		}
	}
	if t.snapshotBase != nil {
		err := t.snapshotScanRange(startSlot, endSlot, wrapped)
		noteIO()
		return err
	}
	t.ensureUsedReady()
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.mmapOK {
		if startSlot == 0 && endSlot >= t.slotCount {
			if t.adviceMode.Swap(2) != 2 {
				madviseSequential(t.mmap[:t.mmapLen])
			}
		} else if endSlot > startSlot {
			lo := t.SlotOffset(startSlot) &^ 4095
			hi := t.SlotOffset(endSlot-1) + int64(t.Schema.RowWidth)
			hi = (hi + 4095) &^ 4095
			if lo < 0 {
				lo = 0
			}
			if hi > int64(t.mmapLen) {
				hi = int64(t.mmapLen)
			}
			if hi > lo {
				madviseWillNeed(t.mmap[lo:hi])
			}
		}
	}
	err := t.scanRangeLocked(startSlot, endSlot, wrapped)
	noteIO()
	return err
}

// readRawAtLocked returns a raw slice into the read-only mmap (or buf for the
// ReadAt fallback). Callers must hold t.mu.RLock for the full lifetime of the
// returned slice; once the lock is released the slice may be invalidated by a
// concurrent grow/remap. Use ReadRowInto/ReadRow for caller-owned copies.
func (t *Table) readRawAtLocked(slot uint64, buf []byte) ([]byte, error) {
	off := t.SlotOffset(slot)
	if t.mmapOK && int(off)+t.Schema.RowWidth <= t.mmapLen {
		if t.perfCore != nil {
			t.perfCore.noteBufRead(true)
		}
		return t.mmap[off : int(off)+t.Schema.RowWidth], nil
	}
	if _, err := t.dataFile.ReadAt(buf, off); err != nil {
		return nil, err
	}
	if t.perfCore != nil {
		t.perfCore.noteBufRead(false)
	}
	return buf, nil
}

func (t *Table) scanRangeDirectLocked(startSlot, endSlot uint64, fn func(slot uint64, raw []byte) error) error {
	if endSlot > t.slotCount {
		endSlot = t.slotCount
	}
	buf := make([]byte, t.Schema.RowWidth)
	for slot := startSlot; slot < endSlot; slot++ {
		raw, err := t.readRawAtLocked(slot, buf)
		if err != nil {
			return err
		}
		if err := fn(slot, raw); err != nil {
			return err
		}
	}
	return nil
}

func (t *Table) scanRangeLocked(startSlot, endSlot uint64, fn func(slot uint64, raw []byte) error) error {
	if endSlot > t.slotCount {
		endSlot = t.slotCount
	}
	if startSlot >= endSlot {
		return nil
	}
	// When the bitmap is unavailable (defensive fallback) or the table is
	// dense, keep sequential I/O over the contiguous slot range.
	if !t.usedReady || t.usedDenseLocked() {
		return t.scanRangeDirectLocked(startSlot, endSlot, fn)
	}
	firstWord := startSlot >> 6
	lastWord := (endSlot - 1) >> 6
	buf := make([]byte, t.Schema.RowWidth)
	for wi := firstWord; wi <= lastWord; wi++ {
		if wi >= uint64(len(t.usedWords)) {
			break
		}
		w := t.usedWords[wi]
		if wi == firstWord {
			off := startSlot & 63
			if off != 0 {
				w &^= (uint64(1) << off) - 1
			}
		}
		if wi == lastWord {
			off := endSlot & 63
			if off != 0 {
				w &= (uint64(1) << off) - 1
			}
		}
		base := wi << 6
		for w != 0 {
			bit := uint64(bits.TrailingZeros64(w))
			w &= w - 1
			slot := base + bit
			if slot >= endSlot {
				break
			}
			raw, err := t.readRawAtLocked(slot, buf)
			if err != nil {
				return err
			}
			if err := fn(slot, raw); err != nil {
				return err
			}
		}
	}
	return nil
}

// Begin starts a single-table WAL transaction. By default the transaction
// takes the table's applyMu from Begin through Commit/Rollback; executor paths
// that already hold applyMu use beginTxn(true) / db.beginTableTxn.
func (t *Table) Begin() (*Txn, error) {
	return t.beginTxnMode(false, true)
}

func (t *Table) beginTxn(applyHeld bool) (*Txn, error) {
	return t.beginTxnMode(applyHeld, true)
}

// beginTxnStaged starts a transaction whose WAL frames are buffered in memory
// and flushed in one WriteAt when Commit runs. Statement paths use it because
// no observer needs intermediate WAL state before the statement commits.
func (t *Table) beginTxnStaged(applyHeld bool) (*Txn, error) {
	return t.beginTxnMode(applyHeld, false)
}

func (t *Table) beginTxnMode(applyHeld, immediateWAL bool) (*Txn, error) {
	if !applyHeld {
		t.applyMu.Lock()
	}
	t.walMu.Lock()
	if t.walFile == nil || t.dataFile == nil {
		t.walMu.Unlock()
		if !applyHeld {
			t.applyMu.Unlock()
		}
		return nil, errors.New("table is closed")
	}
	fb := t.getCommitBuf(512)
	tx := &Txn{
		t:            t,
		start:        t.walSize,
		seq:          t.commitSeq.Add(1),
		lsn:          t.lsn,
		closed:       false,
		walBufPool:   fb,
		walBuf:       fb.b[:0],
		immediateWAL: immediateWAL,
		applyHeld:    true,
		applyOwned:   !applyHeld,
	}
	tx.frames = tx.frameArr[:0]
	t.walMu.Unlock()
	return tx, nil
}

// beginTableTxn starts a table transaction, reusing the applyMu already held
// by the current session's statement when present. Frames are staged until
// Commit so a multi-row statement issues one WAL WriteAt instead of one per
// frame or per row.
func (db *DB) beginTableTxn(t *Table) (*Txn, error) {
	if db != nil && db.applyHeld != nil && db.applyHeld[t] {
		return t.beginTxnStaged(true)
	}
	return t.beginTxnStaged(false)
}

// walStagedFrame describes one logical WAL frame waiting to be encoded into
// the transaction's contiguous output buffer. Payloads alias row buffers that
// stay alive until Commit/Rollback, so no per-frame copy happens while staging.
type walStagedFrame struct {
	typ     byte
	slot    uint64
	payload []byte
}

// Txn is a single-table WAL transaction with full-row after-images.
type Txn struct {
	t               *Table
	start           int64
	end             int64
	seq             uint64
	lsn             uint64
	bytesWritten    int64
	hasBegin        bool
	hasRows         bool
	closed          bool
	deferSync       bool
	noHistory       bool
	txMarkerWritten bool
	frames          []walStagedFrame
	frameArr        [4]walStagedFrame
	walBuf          []byte
	walBufPool      *byteBuf
	immediateWAL    bool
	commitVersion   uint64
	pendingID       uint64
	pendingOwner    uint64
	changedSlots    []uint64
	pending         []pendingRow
	pendingBufs     []*byteBuf
	applyHeld       bool
	applyOwned      bool
}

// writeFrame queues one logical frame on the transaction. Encoding, LSN
// assignment, CRCs and the single WriteAt all happen in flushFrames.
func (tx *Txn) writeFrame(typ byte, slot uint64, payload []byte) error {
	if tx.closed {
		return errors.New("transaction closed")
	}
	tx.frames = append(tx.frames, walStagedFrame{typ: typ, slot: slot, payload: payload})
	return nil
}

func (tx *Txn) canCollapseSingleRow() bool {
	if tx.txMarkerWritten || tx.t.compressWAL.Load() || len(tx.pending) != 1 || len(tx.frames) < 2 {
		return false
	}
	f := tx.frames
	if f[0].typ != walBegin || f[len(f)-1].typ != walRow {
		return false
	}
	if len(f) == 2 {
		return true
	}
	if len(f) == 3 && (f[1].typ == walUndo || f[1].typ == walUndoEmpty) {
		return true
	}
	return false
}

func (t *Table) ensureWALCapacityLocked(need int64) {
	if !walPreallocationSupported || t.walPreallocOff || t.walFile == nil || need <= t.walCap {
		return
	}
	next := t.walCap
	if next < walPreallocChunk {
		next = walPreallocChunk
	}
	for next < need {
		if next > int64(^uint64(0)>>2) {
			next = need
			break
		}
		next *= 2
	}
	if err := walPreallocateFile(t.walFile, t.walCap, next); err != nil {
		// Fall back to ordinary grow-on-append; fdatasync remains durable.
		t.walPreallocOff = true
		return
	}
	t.walCap = next
}

// flushFrames encodes all staged frames (or a single combined autocommit
// single-row frame when collapse is true) with sequential LSNs and CRCs and
// writes them in one WriteAt under walMu.
func (tx *Txn) flushFrames(collapse bool) error {
	if len(tx.frames) == 0 {
		return nil
	}
	t := tx.t
	t.walMu.Lock()
	defer t.walMu.Unlock()
	if t.walFile == nil {
		return errors.New("table is closed")
	}
	tx.walBuf = tx.walBuf[:0]
	lsn := t.lsn
	if collapse {
		f := tx.frames
		var flags byte
		var oldRow []byte
		if len(f) == 3 {
			switch f[1].typ {
			case walUndo:
				flags = walSingleFlagHasOld
				oldRow = f[1].payload
			case walUndoEmpty:
				flags = walSingleFlagEmpty
			}
		}
		rowFrame := f[len(f)-1]
		lsn++
		tx.walBuf = encodeSingleRowFrameInto(tx.walBuf[:0], lsn, rowFrame.slot, flags, oldRow, rowFrame.payload)
	} else {
		for _, f := range tx.frames {
			lsn++
			n := walFrameHeaderLen + len(f.payload)
			start := len(tx.walBuf)
			tx.walBuf = append(tx.walBuf, make([]byte, n)...)
			encodeWalFrameInto(tx.walBuf[start:start+n], f.typ, lsn, f.slot, f.payload)
		}
	}
	off := t.walSize
	t.ensureWALCapacityLocked(off + int64(len(tx.walBuf)))
	if _, err := t.walFile.WriteAt(tx.walBuf, off); err != nil {
		return err
	}
	walEnd := off + int64(len(tx.walBuf))
	mirrorEnd, err := t.appendMirrorWALLocked(off, tx.walBuf)
	if err != nil {
		return err
	}
	if mirrorEnd > 0 {
		t.recordMirrorPoint(walEnd, mirrorEnd)
	}
	t.walSize = walEnd
	t.lsn = lsn
	tx.lsn = lsn
	tx.bytesWritten += int64(len(tx.walBuf))
	if t.perfCore != nil {
		t.perfCore.noteWALWrite()
	}
	tx.frames = tx.frames[:0]
	tx.walBuf = tx.walBuf[:0]
	return nil
}

func (tx *Txn) flushWAL() error {
	return tx.flushFrames(false)
}

func rowAllZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func (tx *Txn) recordsHistory() bool {
	if tx.noHistory || tx.t.historyDisabled.Load() {
		return false
	}
	if tx.t.historyAuto.Load() && !tx.t.shouldRecordHistoryLocked() {
		// In history=auto mode with no active transaction/snapshot consumer,
		// skip the pre-image undo frame entirely.
		return false
	}
	return true
}

// capturePreimage returns the pre-image captured for undo/history purposes. It
// returns nil when history capture is disabled, a shared zero row for slots
// that did not exist, and one fresh row-sized allocation otherwise. The slice
// is reused for both WAL undo encoding and the applied history entry so the
// commit path never reads or allocates the old row a second time.
func (tx *Txn) capturePreimage(slot uint64) ([]byte, error) {
	if !tx.recordsHistory() {
		return nil, nil
	}
	return tx.readPreimageCopy(slot)
}

// readPreimageCopy reads the current row image of slot into a fresh buffer (or
// the shared empty row when the slot does not exist yet).
func (tx *Txn) readPreimageCopy(slot uint64) ([]byte, error) {
	t := tx.t
	if slot >= t.slotCount {
		return t.emptyRow, nil
	}
	oldRaw := make([]byte, t.Schema.RowWidth)
	raw, err := t.readRawAtLocked(slot, oldRaw)
	if err != nil {
		return nil, err
	}
	if len(raw) != len(oldRaw) || &raw[0] != &oldRaw[0] {
		copy(oldRaw, raw)
	}
	return oldRaw, nil
}

func (tx *Txn) writeUndoFrame(slot uint64, oldRaw []byte) error {
	if oldRaw == nil {
		return nil
	}
	if rowAllZero(oldRaw) {
		return tx.writeFrame(walUndoEmpty, slot, nil)
	}
	return tx.writeFrame(walUndo, slot, oldRaw)
}

func (tx *Txn) appendPendingRow(slot uint64, row, old []byte) []byte {
	bb := tx.t.getRowBuf(tx.t.Schema.RowWidth)
	copy(bb.b, row)
	tx.pending = append(tx.pending, pendingRow{slot: slot, row: bb.b, old: old})
	tx.pendingBufs = append(tx.pendingBufs, bb)
	return bb.b
}

func (tx *Txn) appendPending(slot uint64, row []byte) {
	tx.appendPendingRow(slot, row, nil)
}

// Put writes a full fixed-width row after-image for slot.
func (tx *Txn) Put(slot uint64, row []byte) error {
	if tx.closed {
		return errors.New("transaction closed")
	}
	if len(row) != tx.t.Schema.RowWidth {
		return fmt.Errorf("row length %d != row_width %d", len(row), tx.t.Schema.RowWidth)
	}
	oldRaw, err := tx.capturePreimage(slot)
	if err != nil {
		return err
	}
	if !tx.hasBegin {
		if err := tx.writeFrame(walBegin, 0, nil); err != nil {
			return err
		}
		tx.hasBegin = true
	}
	if err := tx.writeUndoFrame(slot, oldRaw); err != nil {
		return err
	}
	rowCopy := tx.appendPendingRow(slot, row, oldRaw)
	if err := tx.writeRowFrame(slot, rowCopy); err != nil {
		return err
	}
	tx.hasRows = true
	if tx.immediateWAL {
		return tx.flushWAL()
	}
	return nil
}

// PutWithUndo writes an explicit-transaction row change: a TXBEGIN marker
// (identifying the transaction in the recovery decision log), the pre-image
// undo frame, and the after-image row frame.
func (tx *Txn) PutWithUndo(txID string, slot uint64, newRow, oldRow []byte) error {
	if tx.closed {
		return errors.New("transaction closed")
	}
	if len(newRow) != tx.t.Schema.RowWidth || len(oldRow) != tx.t.Schema.RowWidth {
		return fmt.Errorf("row length / undo length mismatch with row_width %d", tx.t.Schema.RowWidth)
	}
	if txID != "" && !tx.txMarkerWritten {
		if err := tx.writeFrame(walTxBegin, 0, []byte(txID)); err != nil {
			return err
		}
		tx.txMarkerWritten = true
	}
	if !tx.hasBegin {
		if err := tx.writeFrame(walBegin, 0, nil); err != nil {
			return err
		}
		tx.hasBegin = true
	}
	if err := tx.writeUndoFrame(slot, oldRow); err != nil {
		return err
	}
	rowCopy := tx.appendPendingRow(slot, newRow, oldRow)
	if err := tx.writeRowFrame(slot, rowCopy); err != nil {
		return err
	}
	tx.hasRows = true
	if tx.immediateWAL {
		return tx.flushWAL()
	}
	return nil
}

// PutWithPreimage writes an autocommit row change using a pre-image the caller
// already captured (for example during a raw-row UPDATE fast path). oldRow is
// retained as the history pre-image when history recording is enabled.
func (tx *Txn) PutWithPreimage(slot uint64, newRow, oldRow []byte) error {
	if tx.closed {
		return errors.New("transaction closed")
	}
	if len(newRow) != tx.t.Schema.RowWidth {
		return fmt.Errorf("row length %d != row_width %d", len(newRow), tx.t.Schema.RowWidth)
	}
	if oldRow != nil && len(oldRow) != tx.t.Schema.RowWidth {
		return fmt.Errorf("undo length %d != row_width %d", len(oldRow), tx.t.Schema.RowWidth)
	}
	if !tx.recordsHistory() {
		oldRow = nil
	}
	if !tx.hasBegin {
		if err := tx.writeFrame(walBegin, 0, nil); err != nil {
			return err
		}
		tx.hasBegin = true
	}
	if err := tx.writeUndoFrame(slot, oldRow); err != nil {
		return err
	}
	rowCopy := tx.appendPendingRow(slot, newRow, oldRow)
	if err := tx.writeRowFrame(slot, rowCopy); err != nil {
		return err
	}
	tx.hasRows = true
	if tx.immediateWAL {
		return tx.flushWAL()
	}
	return nil
}

func (tx *Txn) writeRowFrame(slot uint64, row []byte) error {
	if tx.t.compressWAL.Load() {
		if compressed, ok := compressRowPayload(row); ok {
			return tx.writeFrame(walRowCompressed, slot, compressed)
		}
	}
	return tx.writeFrame(walRow, slot, row)
}

// Commit writes the WAL commit frame, flushes (and fsyncs unless deferred or
// async WAL is enabled), then applies committed after-images to .fdb. When
// deferSync is set, the caller is responsible for calling WaitSyncedBytes on
// the returned tx.end offset (group commit).
func (tx *Txn) Commit() error {
	if tx.closed {
		return errors.New("transaction closed")
	}
	if !tx.hasBegin {
		if err := tx.writeFrame(walBegin, 0, nil); err != nil {
			tx.finish(true)
			return err
		}
		tx.hasBegin = true
	}
	collapse := tx.canCollapseSingleRow()
	if !collapse {
		if err := tx.writeFrame(walCommit, 0, nil); err != nil {
			tx.finish(true)
			return err
		}
	}
	commitStart := time.Now()
	if err := tx.flushFrames(collapse); err != nil {
		tx.finish(true)
		return err
	}
	if tx.t.perfCore != nil {
		tx.t.perfCore.noteWALAppend(0, tx.bytesWritten)
	}
	tx.end = tx.t.CurrentWALSize()
	if !tx.deferSync {
		if err := tx.t.WaitSyncedBytes(tx.end); err != nil {
			tx.finish(true)
			return fmt.Errorf("fsync WAL: %w", err)
		}
	}
	// Apply committed rows from the in-memory pending slice (no WAL readback).
	// applyMu is held from Begin (or by the enclosing executor statement), so
	// commitSeq order equals apply order and publishSeq advances monotonically.
	tx.t.mu.Lock()
	slots, applyErr := tx.t.applyCommittedRowsLocked(tx.pending, tx.commitVersion, tx.pendingID, tx.noHistory, tx.pendingOwner)
	if applyErr == nil {
		tx.t.publishSeq.Store(tx.seq)
	}
	tx.t.mu.Unlock()
	if applyErr != nil {
		tx.finish(true)
		return applyErr
	}
	if tx.t.perfCore != nil {
		tx.t.perfCore.noteWALApply(time.Since(commitStart))
	}
	tx.changedSlots = slots
	tx.finish(true)
	return nil
}

// Rollback discards this transaction's WAL bytes without touching .fdb. When
// the transaction is the sole WAL tail writer its frames are truncated;
// otherwise an abort marker is appended under walMu so later frames are not
// disturbed.
func (tx *Txn) Rollback() error {
	if tx.closed {
		return nil
	}
	t := tx.t
	var err error
	if tx.bytesWritten > 0 {
		t.walMu.Lock()
		if tx.start+tx.bytesWritten == t.walSize {
			if terr := t.walFile.Truncate(tx.start); terr != nil {
				err = terr
			} else {
				if t.walCap > tx.start {
					t.walCap = tx.start
				}
				t.walSize = tx.start
				t.clearMirrorPointsAfter(tx.start)
			}
		} else {
			t.lsn++
			frame := encodeWalFrame(walAbort, t.lsn, 0, nil)
			off := t.walSize
			t.ensureWALCapacityLocked(off + int64(len(frame)))
			if _, werr := t.walFile.WriteAt(frame, off); werr != nil {
				t.lsn--
				err = werr
			} else {
				walEnd := off + int64(len(frame))
				mirrorEnd, merr := t.appendMirrorWALLocked(off, frame)
				if merr != nil {
					t.lsn--
					err = merr
				} else {
					if mirrorEnd > 0 {
						t.recordMirrorPoint(walEnd, mirrorEnd)
					}
					t.walSize = walEnd
					if t.perfCore != nil {
						t.perfCore.noteWALAppend(0, int64(len(frame)))
						t.perfCore.noteWALWrite()
					}
				}
			}
		}
		t.walMu.Unlock()
	}
	tx.finish(true)
	return err
}

func (tx *Txn) finish(release bool) {
	if tx.closed {
		return
	}
	tx.closed = true
	for _, bb := range tx.pendingBufs {
		tx.t.putRowBuf(bb)
	}
	tx.pendingBufs = nil
	tx.pending = nil
	tx.frames = tx.frames[:0]
	if tx.walBufPool != nil {
		tx.walBufPool.b = tx.walBuf
		tx.t.putCommitBuf(tx.walBufPool)
		tx.walBufPool = nil
		tx.walBuf = nil
	}
	if release && tx.applyOwned {
		tx.applyOwned = false
		tx.t.applyMu.Unlock()
	}
}

// appendTxCommitFrame writes a durable per-WAL commit-decision frame.
func (t *Table) appendTxCommitFrame(txID string) (int64, error) {
	t.walMu.Lock()
	defer t.walMu.Unlock()
	if t.walFile == nil {
		return 0, errors.New("table is closed")
	}
	t.lsn++
	frame := encodeWalFrame(walTxCommit, t.lsn, 0, []byte(txID))
	off := t.walSize
	t.ensureWALCapacityLocked(off + int64(len(frame)))
	if _, err := t.walFile.WriteAt(frame, off); err != nil {
		t.lsn--
		return 0, err
	}
	walEnd := off + int64(len(frame))
	mirrorEnd, merr := t.appendMirrorWALLocked(off, frame)
	if merr != nil {
		t.lsn--
		return 0, merr
	}
	if mirrorEnd > 0 {
		t.recordMirrorPoint(walEnd, mirrorEnd)
	}
	if t.perfCore != nil {
		t.perfCore.noteWALAppend(0, int64(len(frame)))
		t.perfCore.noteWALWrite()
	}
	t.walSize = walEnd
	return t.walSize, nil
}

// shouldRecordHistoryLocked reports whether pre-images should be captured for
// the next committed row write. In "auto" mode history is only recorded while
// an explicit transaction or an active snapshot view needs it.
func (t *Table) shouldRecordHistoryLocked() bool {
	if t.historyDisabled.Load() {
		return false
	}
	if !t.historyAuto.Load() {
		return true
	}
	if t.perfCore != nil && t.perfCore.activeTx.Load() > 0 {
		return true
	}
	if t.snapState != nil {
		t.snapState.mu.Lock()
		active := len(t.snapState.active) > 0
		t.snapState.mu.Unlock()
		return active
	}
	return false
}

func (t *Table) applyCommittedRowsLocked(rows []pendingRow, commitVersion uint64, pendingID uint64, noHistory bool, owner uint64) ([]uint64, error) {
	if len(rows) == 0 {
		t.maybeTrimHistoryLocked()
		return nil, nil
	}
	var maxSlot uint64
	for i, r := range rows {
		if len(r.row) != t.Schema.RowWidth {
			return nil, fmt.Errorf("apply row payload length %d != row_width %d", len(r.row), t.Schema.RowWidth)
		}
		if i == 0 || r.slot > maxSlot {
			maxSlot = r.slot
		}
	}
	if maxSlot+1 > t.slotCount {
		if err := t.growDataFileLocked(maxSlot + 1); err != nil {
			return nil, fmt.Errorf("grow data file: %w", err)
		}
	}
	var changed []uint64
	seenSlot := func(slot uint64) {
		if n := len(changed); n > 0 && changed[n-1] == slot {
			return
		}
		changed = append(changed, slot)
	}
	recordHist := !noHistory && commitVersion > 0 && t.shouldRecordHistoryLocked()
	for _, r := range rows {
		if r.row[0] != StatusEmpty {
			t.markSlotUsedLocked(r.slot)
		}
		if recordHist {
			if t.rowHist == nil {
				t.rowHist = map[uint64][]rowVersionEntry{}
			}
			oldRow := r.old
			if len(oldRow) != t.Schema.RowWidth {
				oldRow = make([]byte, t.Schema.RowWidth)
				oldRow[0] = StatusEmpty
				if prev, err := t.readRowLocked(r.slot); err == nil {
					oldRow = prev
				}
			}
			entry := rowVersionEntry{version: commitVersion, old: oldRow, pendingID: pendingID, owner: owner}
			if pendingID != 0 {
				entry.version = ^uint64(0)
			} else if err := t.appendHistoryLocked(commitVersion, r.slot, oldRow, r.row); err != nil {
				return nil, fmt.Errorf("append history: %w", err)
			}
			t.rowHist[r.slot] = append(t.rowHist[r.slot], entry)
		}
		off := t.SlotOffset(r.slot)
		if t.mmapOK && int(off)+t.Schema.RowWidth <= t.mmapLen {
			copy(t.mmap[off:int(off)+t.Schema.RowWidth], r.row)
			t.addDirtyRangeLocked(off, t.Schema.RowWidth)
		} else {
			if _, err := t.dataFile.WriteAt(r.row, off); err != nil {
				return nil, fmt.Errorf("apply row slot %d: %w", r.slot, err)
			}
		}
		if t.perfCore != nil {
			t.perfCore.noteBufWrite(int64(t.Schema.RowWidth))
		}
		seenSlot(r.slot)
	}
	if len(changed) > 0 {
		t.writeSeq.Add(1)
	}
	t.maybeTrimHistoryLocked()
	return changed, nil
}

// ApplyCommittedRowsForTest is used by recovery tests; normal code uses Txn.
func (t *Table) applyWALFile() error {
	return recoverWAL(t.dataPath, t.walPath, t.Schema.RowWidth)
}
