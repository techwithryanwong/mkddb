package server

import (
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/protocol"
)

type pendingTxnCmd struct {
	DB   string
	Cmd  string
	Args core.Document
}

type pendingTxn struct {
	DB      string
	Cmds    []pendingTxnCmd
	Created time.Time
}

// txnBuffer holds lightweight session-scoped write buffers for standalone
// multi-document transactions. Commands are buffered until commitTransaction,
// then replayed under the global write-batch lock so they are atomic with
// respect to other writes.
type txnBuffer struct {
	mu   sync.Mutex
	txns map[protocol.SessionID]*pendingTxn
}

func newTxnBuffer() *txnBuffer {
	return &txnBuffer{txns: make(map[protocol.SessionID]*pendingTxn)}
}

func (b *txnBuffer) start(id protocol.SessionID, db string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.txns[id] = &pendingTxn{DB: db, Created: time.Now()}
}

func (b *txnBuffer) append(id protocol.SessionID, db, cmd string, args core.Document) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	t := b.txns[id]
	if t == nil {
		return false
	}
	t.Cmds = append(t.Cmds, pendingTxnCmd{DB: db, Cmd: cmd, Args: args})
	return true
}

func (b *txnBuffer) take(id protocol.SessionID) *pendingTxn {
	b.mu.Lock()
	defer b.mu.Unlock()
	t := b.txns[id]
	delete(b.txns, id)
	return t
}

func (b *txnBuffer) abort(id protocol.SessionID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.txns, id)
}

func (b *txnBuffer) active(id protocol.SessionID) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.txns[id] != nil
}
