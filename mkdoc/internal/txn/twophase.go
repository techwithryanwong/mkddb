package txn

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// Vote is a participant's prepare vote.
type Vote uint8

const (
	VoteYes Vote = iota
	VoteNo
)

// Participant is a 2PC participant (one shard).
type Participant interface {
	Prepare(txn core.TxnID) (Vote, error)
	Commit(txn core.TxnID) error
	Abort(txn core.TxnID) error
}

// Coordinator runs two-phase commit for cross-shard transactions.
//
// Flow:
//  1. write TxPrepare to the coordinator WAL with the participant list
//  2. send Prepare to each participant; collect votes
//  3. all yes -> write TxCommit (durable decision!) then send Commit to all;
//     any no/timeout -> write TxAbort then send Abort to all
//  4. on coordinator crash: recovery reads the decision and redoes it
//
// Participants keep prepared locks/data until they receive the decision; the
// recovery protocol asks the coordinator (or looks up the decision by txn id).
//
// TODO(M7): implement; idempotent RPCs keyed by txn id; tests crash at every step.
type Coordinator struct{}

// Commit runs the 2PC protocol over participants.
func (c *Coordinator) Commit(txn core.TxnID, participants []Participant) error {
	panic("TODO(M7): 2PC coordinator")
}
