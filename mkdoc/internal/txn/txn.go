package txn

import (
	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
)

// State is a transaction state.
type State uint8

const (
	StateActive State = iota
	StateCommitted
	StateAborted
)

// Transaction is one (possibly multi-statement) transaction.
type Transaction struct {
	ID           core.TxnID
	Snapshot     Snapshot
	State        State
	Isolation    IsolationLevel
	ReadConcern  ReadConcern
	WriteConcern WriteConcern
	Undo         UndoLog
	// TODO: read set, write buffer, savepoint marks, deadline.
}

// TxnManager begins, commits, and aborts transactions.
//
// TODO(M1): single-doc/autocommit + explicit multi-statement transactions (per
// session); commit path:
//  1. validate read set / locks
//  2. assign commit_ts via the commit sequencer
//  3. append WAL commit marker (with write set) -> group commit durability
//  4. apply versions to storage + indexes
//  5. notify change stream/oplog
//  6. release locks, wake waiters
//
// TODO(M7): 2PC coordination when writes span shards.
type TxnManager struct{}

// Begin starts a transaction, registering its snapshot with the registry.
func (m *TxnManager) Begin(isolation IsolationLevel, rc ReadConcern) (*Transaction, error) {
	panic("TODO(M1): TxnManager.Begin")
}

// Commit commits the transaction (single-node fast path or 2PC coordinator).
func (m *TxnManager) Commit(t *Transaction, wc WriteConcern) error {
	panic("TODO(M1): TxnManager.Commit")
}

// Abort aborts the transaction and rolls back via undo.
func (m *TxnManager) Abort(t *Transaction) error {
	panic("TODO(M1): TxnManager.Abort")
}
