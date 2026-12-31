package txn

import (
	"encoding/binary"
	"io"
	"os"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// UndoEntry reverts one write (document -> pre-image).
type UndoEntry struct {
	DocID    uint64
	PreImage []byte // nil means the document did not exist before (delete on rollback)
}

// UndoLog records write pre-images for rollback and savepoints.
//
// Memory budget per transaction: when the byte budget is exceeded the log
// spills entries to a temporary file and removes it on Close. The spill file
// is a sequence of length-prefixed records:
//
//	recLen:u32 | docID:u64 | flags:u8 (bit0=preImage present) | [preLen:u32 | preImage]
//
// All entries have nil-vs-empty PreImage fidelity. Rollback walks entries in
// reverse order, stopping at the first revert error and leaving the failed
// entry (and earlier entries) intact for a subsequent retry.
type UndoLog struct {
	Entries    []UndoEntry // entries retained in memory
	savepoints []int

	mu        sync.Mutex
	budget    int64
	dir       string
	count     int // total entries (file + memory tail)
	fileCount int // entries persisted in spill file
	memBytes  int64
	spilled   bool
	file      *os.File
	filePath  string
	fileSize  int64
	closed    bool
	firstErr  error
}

// NewUndoLog creates an undo log with a byte budget (<=0 means unlimited).
func NewUndoLog(budgetBytes int64) *UndoLog {
	return &UndoLog{budget: budgetBytes}
}

// NewUndoLogWithDir creates an undo log whose spill file lives in dir.
func NewUndoLogWithDir(budgetBytes int64, dir string) *UndoLog {
	return &UndoLog{budget: budgetBytes, dir: dir}
}

// Budget returns the configured memory budget.
func (u *UndoLog) Budget() int64 {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.budget
}

// Spilled reports whether the log currently has a spill file.
func (u *UndoLog) Spilled() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.spilled
}

// Len returns the total number of recorded entries.
func (u *UndoLog) Len() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.count
}

// SpillPath returns the temporary spill file path (empty if not spilled).
func (u *UndoLog) SpillPath() string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.filePath
}

func undoEntrySize(e UndoEntry) int64 {
	return 4 + 8 + 1 + 4 + int64(len(e.PreImage))
}

func encodeUndoRecord(e UndoEntry) []byte {
	// recLen = docID(8)+flags(1)+[preLen(4)+pre when PreImage != nil]
	recLen := 8 + 1
	if e.PreImage != nil {
		recLen += 4 + len(e.PreImage)
	}
	buf := make([]byte, 4+recLen)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(recLen))
	binary.LittleEndian.PutUint64(buf[4:12], e.DocID)
	if e.PreImage == nil {
		buf[12] = 0
	} else {
		buf[12] = 1
		binary.LittleEndian.PutUint32(buf[13:17], uint32(len(e.PreImage)))
		copy(buf[17:], e.PreImage)
	}
	return buf
}

func decodeUndoRecord(b []byte) (UndoEntry, int, error) {
	if len(b) < 4 {
		return UndoEntry{}, 0, core.Newf(core.KindCorrupt, "undo spill record truncated")
	}
	recLen := int(binary.LittleEndian.Uint32(b[0:4]))
	if recLen < 9 || recLen > 64*1024*1024 || 4+recLen > len(b) {
		return UndoEntry{}, 0, core.Newf(core.KindCorrupt, "invalid undo spill record length %d", recLen)
	}
	body := b[4 : 4+recLen]
	docID := binary.LittleEndian.Uint64(body[0:8])
	flags := body[8]
	var pre []byte
	if flags&1 != 0 {
		if len(body) < 13 {
			return UndoEntry{}, 0, core.Newf(core.KindCorrupt, "truncated undo spill pre-image header")
		}
		n := int(binary.LittleEndian.Uint32(body[9:13]))
		if n < 0 || 13+n != len(body) {
			return UndoEntry{}, 0, core.Newf(core.KindCorrupt, "invalid undo spill pre-image length %d", n)
		}
		if n == 0 {
			pre = []byte{}
		} else {
			pre = make([]byte, n)
			copy(pre, body[13:])
		}
	} else if len(body) != 9 {
		return UndoEntry{}, 0, core.Newf(core.KindCorrupt, "unexpected trailing bytes in undo spill record")
	}
	return UndoEntry{DocID: docID, PreImage: pre}, 4 + recLen, nil
}

func cloneUndoEntry(e UndoEntry) UndoEntry {
	cp := e
	if e.PreImage != nil {
		if len(e.PreImage) == 0 {
			cp.PreImage = []byte{}
		} else {
			cp.PreImage = append([]byte(nil), e.PreImage...)
		}
	}
	return cp
}

// Record appends an undo entry. Errors (e.g. spill write failure) are retained
// and surfaced by RollbackTo/LastError rather than panicking.
func (u *UndoLog) Record(e UndoEntry) {
	_ = u.RecordErr(e)
}

// RecordErr appends an undo entry and returns any spill/persistence error.
// On a spill write failure the entry is still retained in memory so no undo
// data is lost.
func (u *UndoLog) RecordErr(e UndoEntry) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		err := core.Newf(core.KindInternal, "undo log is closed")
		u.firstErr = err
		return err
	}
	e = cloneUndoEntry(e)
	size := undoEntrySize(e)
	if !u.spilled && u.budget > 0 && u.memBytes+size > u.budget {
		if err := u.spillLocked(); err != nil {
			// Keep entry in memory on spill failure; record error.
			u.Entries = append(u.Entries, e)
			u.memBytes += size
			u.count++
			u.firstErr = err
			return err
		}
	}
	if u.spilled {
		rec := encodeUndoRecord(e)
		if _, err := u.file.WriteAt(rec, u.fileSize); err != nil {
			werr := core.Wrap(core.KindIO, err, "undo spill write failed")
			u.Entries = append(u.Entries, e)
			u.memBytes += size
			u.count++
			u.firstErr = werr
			return werr
		}
		u.fileSize += int64(len(rec))
		u.fileCount++
		u.count++
		return nil
	}
	u.Entries = append(u.Entries, e)
	u.memBytes += size
	u.count++
	return nil
}

func (u *UndoLog) spillLocked() error {
	dir := u.dir
	if dir == "" {
		dir = os.TempDir()
	}
	f, err := os.CreateTemp(dir, "mkdocument-undo-*.spill")
	if err != nil {
		return core.Wrap(core.KindIO, err, "create undo spill file")
	}
	// Ensure restrictive permissions regardless of umask.
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return core.Wrap(core.KindIO, err, "chmod undo spill file")
	}
	var offset int64
	for _, e := range u.Entries {
		rec := encodeUndoRecord(e)
		n, werr := f.WriteAt(rec, offset)
		if werr != nil || n != len(rec) {
			_ = f.Close()
			_ = os.Remove(f.Name())
			if werr == nil {
				werr = io.ErrShortWrite
			}
			return core.Wrap(core.KindIO, werr, "write undo spill file")
		}
		offset += int64(len(rec))
	}
	u.file = f
	u.filePath = f.Name()
	u.fileSize = offset
	u.fileCount = len(u.Entries)
	u.spilled = true
	u.Entries = nil
	u.memBytes = 0
	return nil
}

// scanFileLocked decodes all entries currently persisted in the spill file and
// returns the entries plus a table of offsets where offsets[i] is the file
// offset after i entries (len(fileCount+1)).
func (u *UndoLog) scanFileLocked() ([]UndoEntry, []int64, error) {
	if !u.spilled || u.fileCount == 0 {
		return nil, []int64{0}, nil
	}
	entries := make([]UndoEntry, 0, u.fileCount)
	offsets := make([]int64, 0, u.fileCount+1)
	offsets = append(offsets, 0)
	var off int64
	for i := 0; i < u.fileCount; i++ {
		var lenBuf [4]byte
		if _, err := u.file.ReadAt(lenBuf[:], off); err != nil {
			return nil, nil, core.Wrap(core.KindCorrupt, err, "read undo spill record length")
		}
		recLen := int(binary.LittleEndian.Uint32(lenBuf[:]))
		if recLen < 9 || recLen > 64*1024*1024 {
			return nil, nil, core.Newf(core.KindCorrupt, "invalid undo spill record length %d", recLen)
		}
		buf := make([]byte, 4+recLen)
		copy(buf[:4], lenBuf[:])
		if _, err := u.file.ReadAt(buf[4:], off+4); err != nil {
			return nil, nil, core.Wrap(core.KindCorrupt, err, "read undo spill record")
		}
		e, n, err := decodeUndoRecord(buf)
		if err != nil {
			return nil, nil, err
		}
		entries = append(entries, e)
		off += int64(n)
		offsets = append(offsets, off)
	}
	if off != u.fileSize {
		return nil, nil, core.Newf(core.KindCorrupt, "undo spill file size %d does not match scanned %d", u.fileSize, off)
	}
	return entries, offsets, nil
}

// truncateLocked drops entries with index >= newCount. offsets must come from
// scanFileLocked for the current file.
func (u *UndoLog) truncateLocked(newCount int, offsets []int64) error {
	if newCount < 0 || newCount > u.count {
		return core.Newf(core.KindValidation, "invalid undo truncate count %d (have %d)", newCount, u.count)
	}
	if u.spilled {
		newFileCount := newCount
		if newFileCount > u.fileCount {
			newFileCount = u.fileCount
		}
		if newFileCount < u.fileCount {
			cutOff := offsets[newFileCount]
			if err := u.file.Truncate(cutOff); err != nil {
				return core.Wrap(core.KindIO, err, "truncate undo spill file")
			}
			u.fileSize = cutOff
			u.fileCount = newFileCount
		}
	}
	newTailLen := newCount - u.fileCount
	if newTailLen < 0 {
		newTailLen = 0
	}
	if newTailLen < len(u.Entries) {
		u.Entries = u.Entries[:newTailLen]
	}
	// Recompute memory bytes for retained tail.
	var mem int64
	for _, e := range u.Entries {
		mem += undoEntrySize(e)
	}
	u.memBytes = mem
	u.count = newCount
	// Drop savepoints beyond the new end (keep savepoint equal to newCount? no,
	// those beyond can never be rolled back to).
	kept := u.savepoints[:0]
	for _, sp := range u.savepoints {
		if sp <= u.count {
			kept = append(kept, sp)
		}
	}
	u.savepoints = kept
	return nil
}

// Savepoint marks the current position and returns the mark.
func (u *UndoLog) Savepoint() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	mark := u.count
	u.savepoints = append(u.savepoints, mark)
	return mark
}

// ReleaseSavepoint removes a savepoint mark (and any nested savepoints after
// it). It returns KindValidation if the mark is not an active savepoint.
func (u *UndoLog) ReleaseSavepoint(mark int) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	idx := -1
	for i, sp := range u.savepoints {
		if sp == mark {
			idx = i
			break
		}
	}
	if idx < 0 {
		return core.Newf(core.KindValidation, "savepoint %d not found", mark)
	}
	u.savepoints = append([]int(nil), u.savepoints[:idx]...)
	return nil
}

// RollbackTo reverts entries down to mark, invoking revert for each entry in
// reverse order. On a revert error it stops, keeps the failed and earlier
// entries, drops already-reverted later entries, and returns the error.
func (u *UndoLog) RollbackTo(mark int, revert func(UndoEntry) error) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return core.Newf(core.KindInternal, "undo log is closed")
	}
	if mark < 0 || mark > u.count {
		return core.Newf(core.KindValidation, "invalid undo mark %d (have %d)", mark, u.count)
	}
	fileEntries, offsets, err := u.scanFileLocked()
	if err != nil {
		return err
	}
	// Build combined view of entries [mark, count) only.
	all := make([]UndoEntry, 0, u.count)
	all = append(all, fileEntries...)
	all = append(all, u.Entries...)
	finalCount := u.count
	var revertErr error
	for i := u.count - 1; i >= mark; i-- {
		if revert != nil {
			if err := revert(all[i]); err != nil {
				finalCount = i + 1
				revertErr = err
				break
			}
		}
		finalCount = i
	}
	if terr := u.truncateLocked(finalCount, offsets); terr != nil {
		if revertErr != nil {
			return revertErr
		}
		return terr
	}
	if revertErr != nil {
		return revertErr
	}
	return u.firstErr
}

// RollbackAll reverts every entry.
func (u *UndoLog) RollbackAll(revert func(UndoEntry) error) error {
	return u.RollbackTo(0, revert)
}

// LastError returns the first spill/IO error observed, if any.
func (u *UndoLog) LastError() error {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.firstErr
}

// Close removes the temporary spill file and releases resources. It is
// idempotent.
func (u *UndoLog) Close() error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return nil
	}
	u.closed = true
	var first error
	if u.file != nil {
		if err := u.file.Close(); err != nil && first == nil {
			first = err
		}
		u.file = nil
	}
	if u.filePath != "" {
		if err := os.Remove(u.filePath); err != nil && !os.IsNotExist(err) && first == nil {
			first = err
		}
		u.filePath = ""
	}
	if first != nil {
		return core.Wrap(core.KindIO, first, "close undo log")
	}
	return nil
}
