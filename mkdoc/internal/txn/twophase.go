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

// DecisionLog durably records the commit/abort decision for a 2PC transaction.
// The decision MUST be replicated (design D16): the anchor shard's Raft group
// proposes it as a replicated log entry, or a dedicated tx-coordinator Raft
// group does. A node-local WAL is NOT sufficient — if the anchor node dies after
// participants prepared, a new leader must still be able to answer
// LookupDecision.
type DecisionLog interface {
	// ProposeDecision replicates the decision (commit=true/false) for txn.
	ProposeDecision(txn core.TxnID, commit bool) error
	// LookupDecision returns (decided, commit, err).
	LookupDecision(txn core.TxnID) (decided bool, commit bool, err error)
}

// Coordinator runs two-phase commit for cross-shard transactions.
//
// Flow:
//  1. replicate TxPrepare (via DecisionLog) with the participant list
//  2. send Prepare to each participant; collect votes
//  3. all yes -> REPLICATE TxCommit (the durable decision, via DecisionLog),
//     then send Commit to all; any no/timeout -> replicate TxAbort, send Abort
//  4. on coordinator crash/leader change: a new leader reads the decision from
//     the replicated log and redoes Commit/Abort; participants can query the
//     decision by txn id
//
// Participants keep prepared locks/data until they receive the decision.
//
// TODO(M7): implement; idempotent RPCs keyed by txn id; tests crash at every step
// including coordinator leader change between prepare and decision.
type Coordinator struct {
	Log DecisionLog
}

// Commit runs the 2PC protocol over participants, recording the decision through
// the replicated DecisionLog.
func (c *Coordinator) Commit(txn core.TxnID, participants []Participant) error {
	panic("TODO(M7): 2PC coordinator")
}
