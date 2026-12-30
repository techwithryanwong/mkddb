package mkddb

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

func walGroupBytesZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// wal.group is a database-level durability journal. On Linux, per-table WAL
// writes are also appended here and flushed with one shared fdatasync barrier
// (group commit) instead of one fsync per table WAL. Recovery repairs any
// non-durable per-table WAL tail from wal.group before table recovery runs.
const (
	walGroupFileName  = "wal.group"
	walGroupMagic     = "FWG1"
	walGroupHeaderLen = 24
	walGroupVersion   = byte(1)

	walGroupKindWrite      = byte(1)
	walGroupKindCheckpoint = byte(2)
)

type walGroupRecord struct {
	kind   byte
	table  string
	walOff int64
	data   []byte
}

type walGroup struct {
	mu          sync.Mutex
	cond        *sync.Cond
	file        *os.File
	dir         string
	core        *dbCore
	size        int64
	cap         int64
	preallocOff bool
	synced      int64
	pendingMax  int64
	syncing     bool
	err         error
	epoch       uint64
	closed      bool
}

func walGroupPath(dir string) string { return filepath.Join(dir, walGroupFileName) }

func encodeWALGroupRecord(kind byte, table string, walOff int64, data []byte) ([]byte, error) {
	if len(table) > 0xffff || len(data) > 0xffffffff {
		return nil, fmt.Errorf("wal group record too large")
	}
	n := walGroupHeaderLen + len(table) + len(data)
	b := make([]byte, n)
	copy(b[0:4], walGroupMagic)
	b[4] = walGroupVersion
	b[5] = kind
	binary.LittleEndian.PutUint16(b[6:8], uint16(len(table)))
	binary.LittleEndian.PutUint64(b[8:16], uint64(walOff))
	binary.LittleEndian.PutUint32(b[16:20], uint32(len(data)))
	copy(b[walGroupHeaderLen:walGroupHeaderLen+len(table)], table)
	copy(b[walGroupHeaderLen+len(table):], data)
	crc := crc32.Checksum(b[:20], crcTable)
	crc = crc32.Update(crc, crcTable, b[walGroupHeaderLen:])
	binary.LittleEndian.PutUint32(b[20:24], crc)
	return b, nil
}

func decodeWALGroupRecord(data []byte, off int) (walGroupRecord, int, error) {
	if off+walGroupHeaderLen > len(data) {
		return walGroupRecord{}, off, io.ErrUnexpectedEOF
	}
	h := data[off : off+walGroupHeaderLen]
	if string(h[0:4]) != walGroupMagic {
		return walGroupRecord{}, off, fmt.Errorf("bad wal.group magic")
	}
	if h[4] != walGroupVersion {
		return walGroupRecord{}, off, fmt.Errorf("unsupported wal.group version %d", h[4])
	}
	tl := int(binary.LittleEndian.Uint16(h[6:8]))
	dl := int(binary.LittleEndian.Uint32(h[16:20]))
	if tl < 0 || dl < 0 || off+walGroupHeaderLen+tl+dl > len(data) {
		return walGroupRecord{}, off, io.ErrUnexpectedEOF
	}
	want := binary.LittleEndian.Uint32(h[20:24])
	crc := crc32.Checksum(h[:20], crcTable)
	crc = crc32.Update(crc, crcTable, data[off+walGroupHeaderLen:off+walGroupHeaderLen+tl+dl])
	if crc != want {
		return walGroupRecord{}, off, fmt.Errorf("wal.group CRC mismatch")
	}
	rec := walGroupRecord{
		kind:   h[5],
		table:  string(data[off+walGroupHeaderLen : off+walGroupHeaderLen+tl]),
		walOff: int64(binary.LittleEndian.Uint64(h[8:16])),
	}
	if rec.kind == walGroupKindWrite {
		rec.data = data[off+walGroupHeaderLen+tl : off+walGroupHeaderLen+tl+dl]
	}
	return rec, off + walGroupHeaderLen + tl + dl, nil
}

func repairWALGroup(dir string, known map[string]bool) error {
	path := walGroupPath(dir)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if len(data) == 0 {
		return nil
	}
	type tableFile struct {
		f *os.File
	}
	handles := map[string]*tableFile{}
	closeAll := func() {
		for _, th := range handles {
			if th.f != nil {
				_ = th.f.Close()
			}
		}
	}
	defer closeAll()
	openHandle := func(table string) (*os.File, error) {
		if th := handles[table]; th != nil && th.f != nil {
			return th.f, nil
		}
		tname := rawGeneralColName(table)
		if len(known) > 0 && !known[tname] {
			return nil, os.ErrNotExist
		}
		p := filepath.Join(dir, fileBase(tname)+".wal")
		f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR, 0o644)
		if err != nil {
			return nil, err
		}
		handles[table] = &tableFile{f: f}
		return f, nil
	}
	off := 0
	for off+walGroupHeaderLen <= len(data) {
		rec, next, derr := decodeWALGroupRecord(data, off)
		if derr != nil {
			if walGroupBytesZero(data[off:]) {
				break
			}
			// Torn/corrupt tail: stop at the last fully valid record.
			break
		}
		switch rec.kind {
		case walGroupKindWrite:
			f, ferr := openHandle(rec.table)
			if ferr != nil {
				if os.IsNotExist(ferr) {
					off = next
					continue
				}
				return ferr
			}
			if _, werr := f.WriteAt(rec.data, rec.walOff); werr != nil {
				return werr
			}
		case walGroupKindCheckpoint:
			f, ferr := openHandle(rec.table)
			if ferr != nil {
				if os.IsNotExist(ferr) {
					off = next
					continue
				}
				return ferr
			}
			if terr := f.Truncate(0); terr != nil {
				return terr
			}
		default:
			off = next
			continue
		}
		off = next
	}
	// Make repaired per-table WALs durable before discarding wal.group.
	for _, th := range handles {
		if th.f == nil {
			continue
		}
		if serr := th.f.Sync(); serr != nil {
			return serr
		}
	}
	gf, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if terr := gf.Truncate(0); terr != nil {
		gf.Close()
		return terr
	}
	if serr := gf.Sync(); serr != nil {
		gf.Close()
		return serr
	}
	return gf.Close()
}

func openWALGroup(dir string, core *dbCore) *walGroup {
	g := &walGroup{dir: dir, core: core}
	g.cond = sync.NewCond(&g.mu)
	return g
}

func (g *walGroup) ensureFileLocked() error {
	if g.file != nil {
		return nil
	}
	f, err := os.OpenFile(walGroupPath(g.dir), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	g.file = f
	return nil
}

func (g *walGroup) ensureCapacityLocked(need int64) {
	if !walPreallocationSupported || g.preallocOff || g.file == nil || need <= g.cap {
		return
	}
	next := g.cap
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
	if err := walPreallocateFile(g.file, g.cap, next); err != nil {
		g.preallocOff = true
		return
	}
	g.cap = next
}

func (g *walGroup) append(kind byte, table string, walOff int64, data []byte) (int64, error) {
	rec, err := encodeWALGroupRecord(kind, table, walOff, data)
	if err != nil {
		return 0, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return 0, fmt.Errorf("wal group closed")
	}
	if g.err != nil {
		return 0, g.err
	}
	if err := g.ensureFileLocked(); err != nil {
		g.err = err
		return 0, err
	}
	off := g.size
	g.ensureCapacityLocked(off + int64(len(rec)))
	if _, err := g.file.WriteAt(rec, off); err != nil {
		g.err = err
		return 0, err
	}
	g.size = off + int64(len(rec))
	return g.size, nil
}

const walGroupCommitGrace = 1 * time.Millisecond

// waitOffset blocks until the shared wal.group is durable through target
// mirror offset. All concurrent waiters share one fdatasync; newer targets
// arriving during a sync elect the next leader.
func (g *walGroup) waitOffset(tbl *Table, target int64) error {
	if target <= 0 {
		return nil
	}
	g.mu.Lock()
	if g.synced >= target {
		g.mu.Unlock()
		return nil
	}
	if g.err != nil {
		err := g.err
		g.mu.Unlock()
		return err
	}
	for {
		if g.synced >= target {
			epoch := g.epoch
			g.mu.Unlock()
			if tbl != nil && epoch > 0 {
				tbl.markMirrorSyncEpoch(epoch)
			}
			return nil
		}
		if g.err != nil {
			err := g.err
			g.mu.Unlock()
			return err
		}
		if target > g.pendingMax {
			g.pendingMax = target
		}
		if g.syncing {
			g.cond.Wait()
			continue
		}
		g.syncing = true
		doGrace := walGroupCommitGrace > 0 && tbl != nil && tbl.walWriters.Load() > 1
		if doGrace {
			// Same-table writers are contending for the barrier; release the
			// lock briefly so they can join this durable sync batch. Disjoint
			// table WALs never pay this delay.
			g.mu.Unlock()
			time.Sleep(walGroupCommitGrace)
			g.mu.Lock()
		}
		syncTarget := g.pendingMax
		if syncTarget < target {
			syncTarget = target
		}
		g.pendingMax = 0
		prevSynced := g.synced
		g.mu.Unlock()
		start := time.Now()
		err := syncWALFileDurable(g.file)
		dur := time.Since(start)
		g.mu.Lock()
		g.syncing = false
		if err != nil {
			g.err = err
		} else {
			if syncTarget > g.synced {
				g.synced = syncTarget
			}
			g.epoch++
			if g.core != nil {
				g.core.noteWALSync(dur, syncTarget-prevSynced)
			}
		}
		g.cond.Broadcast()
		if err != nil {
			g.mu.Unlock()
			return err
		}
	}
}

func (g *walGroup) waitTargets(tables []*Table, targets []int64) error {
	return g.waitTargetsMode(tables, targets, false)
}

func (g *walGroup) waitTargetsMode(tables []*Table, targets []int64, forceGrace bool) error {
	if len(tables) == 0 {
		return nil
	}
	maxTarget := int64(0)
	for _, t := range targets {
		if t > maxTarget {
			maxTarget = t
		}
	}
	if maxTarget <= 0 {
		return nil
	}
	g.mu.Lock()
	initialSynced := g.synced
	if initialSynced >= maxTarget {
		g.mu.Unlock()
		return nil
	}
	if g.err != nil {
		err := g.err
		g.mu.Unlock()
		return err
	}
	for {
		if g.synced >= maxTarget {
			epoch := g.epoch
			g.mu.Unlock()
			if epoch > 0 {
				for i, t := range tables {
					if targets[i] > initialSynced {
						t.markMirrorSyncEpoch(epoch)
					}
				}
			}
			return nil
		}
		if g.err != nil {
			err := g.err
			g.mu.Unlock()
			return err
		}
		if maxTarget > g.pendingMax {
			g.pendingMax = maxTarget
		}
		if g.syncing {
			g.cond.Wait()
			continue
		}
		g.syncing = true
		sameTableWriters := forceGrace
		if !sameTableWriters && walGroupCommitGrace > 0 {
			for _, t := range tables {
				if t != nil && t.walWriters.Load() > 1 {
					sameTableWriters = true
					break
				}
			}
		}
		if sameTableWriters {
			g.mu.Unlock()
			time.Sleep(walGroupCommitGrace)
			g.mu.Lock()
		}
		syncTarget := g.pendingMax
		if syncTarget < maxTarget {
			syncTarget = maxTarget
		}
		g.pendingMax = 0
		prevSynced := g.synced
		g.mu.Unlock()
		start := time.Now()
		err := syncWALFileDurable(g.file)
		dur := time.Since(start)
		g.mu.Lock()
		g.syncing = false
		if err != nil {
			g.err = err
		} else {
			if syncTarget > g.synced {
				g.synced = syncTarget
			}
			g.epoch++
			if g.core != nil {
				g.core.noteWALSync(dur, syncTarget-prevSynced)
			}
		}
		g.cond.Broadcast()
		if err != nil {
			g.mu.Unlock()
			return err
		}
	}
}

func (g *walGroup) Close() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return nil
	}
	g.closed = true
	if g.file == nil {
		return nil
	}
	var firstErr error
	if err := g.file.Truncate(0); err != nil {
		firstErr = err
	}
	if err := g.file.Sync(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := g.file.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	g.file = nil
	g.size = 0
	g.cap = 0
	g.synced = 0
	return firstErr
}

// activeWALGroup returns the database-level durability group for this table
// when the shared WAL barrier is enabled (Linux serve path).
func (t *Table) activeWALGroup() *walGroup {
	if t == nil || t.perfCore == nil || t.perfCore.walGroup == nil || t.dir != t.perfCore.dir {
		return nil
	}
	return t.perfCore.walGroup
}

func (t *Table) appendMirrorWALLocked(walOff int64, data []byte) (int64, error) {
	g := t.activeWALGroup()
	if g == nil {
		return 0, nil
	}
	return g.append(walGroupKindWrite, t.Schema.Name, walOff, data)
}

func (t *Table) recordMirrorPoint(walEnd, mirrorEnd int64) {
	if mirrorEnd <= 0 {
		return
	}
	t.syncMu.Lock()
	t.mirrorPoints = append(t.mirrorPoints, walMirrorPoint{walEnd: walEnd, mirrorEnd: mirrorEnd})
	t.syncMu.Unlock()
}

func (t *Table) mirrorTargetFor(walEnd int64) (int64, bool) {
	if walEnd <= 0 {
		return 0, false
	}
	t.syncMu.Lock()
	defer t.syncMu.Unlock()
	for _, p := range t.mirrorPoints {
		if p.walEnd >= walEnd {
			return p.mirrorEnd, true
		}
	}
	return 0, false
}

func (t *Table) clearMirrorPointsAfter(walEnd int64) {
	t.syncMu.Lock()
	if len(t.mirrorPoints) == 0 {
		t.syncMu.Unlock()
		return
	}
	keep := t.mirrorPoints[:0]
	for _, p := range t.mirrorPoints {
		if p.walEnd <= walEnd {
			keep = append(keep, p)
		}
	}
	t.mirrorPoints = keep
	t.syncMu.Unlock()
}

func (t *Table) resetMirrorPoints() {
	t.syncMu.Lock()
	t.mirrorPoints = nil
	t.syncMu.Unlock()
}

func (t *Table) markMirrorSyncEpoch(epoch uint64) {
	if epoch == 0 {
		return
	}
	for {
		prev := t.lastMirrorEpoch.Load()
		if prev >= epoch {
			return
		}
		if t.lastMirrorEpoch.CompareAndSwap(prev, epoch) {
			t.syncCalls.Add(1)
			return
		}
	}
}
