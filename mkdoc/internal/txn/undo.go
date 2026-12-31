package txn

// UndoEntry reverts one write (document -> pre-image).
type UndoEntry struct {
	DocID    uint64
	PreImage []byte // nil means the document did not exist before (delete on rollback)
}

// UndoLog records write pre-images for rollback and savepoints.
//
// TODO(M1): memory budget per transaction: spill to a temp file when exceeding
// the configured budget. Rollback walks entries in reverse calling revert.
type UndoLog struct {
	Entries    []UndoEntry
	savepoints []int
}

// Record appends an undo entry.
func (u *UndoLog) Record(e UndoEntry) { u.Entries = append(u.Entries, e) }

// Savepoint marks the current position and returns the mark.
func (u *UndoLog) Savepoint() int {
	mark := len(u.Entries)
	u.savepoints = append(u.savepoints, mark)
	return mark
}

// RollbackTo reverts entries down to mark, invoking revert for each in reverse.
// TODO(M1): implement; enforce memory budget; report revert errors (stop and surface).
func (u *UndoLog) RollbackTo(mark int, revert func(UndoEntry) error) error {
	panic("TODO(M1): undo rollback")
}
