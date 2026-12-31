package txn

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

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

// PrepareLog is the replicated coordinator journal. Prepare is idempotent
// for the same participant list. ProposeDecision must retain the first decision
// and reject an opposing one, including across leadership changes.
type PrepareLog interface {
	DecisionLog
	ProposePrepare(core.TxnID, []string) error
	PreparedTransactions() ([]PreparedTransaction, error)
}

type PreparedTransaction struct {
	ID           core.TxnID
	Participants []string
}

type NamedParticipant struct {
	ID          string
	Participant Participant
}

// ContextParticipant allows a transport to enforce the coordinator deadline.
type ContextParticipant interface {
	PrepareContext(context.Context, core.TxnID) (Vote, error)
	DecideContext(context.Context, core.TxnID, bool) error
}

type Coordinator struct {
	Log DecisionLog
	// AttemptTimeout and Attempts apply to context-aware participants. Zero
	// values use the request context and three attempts.
	AttemptTimeout time.Duration
	Attempts       int
}

// Commit uses positional participant IDs. Use CommitContext with stable shard
// IDs when recovery must resolve participants independently.
func (c *Coordinator) Commit(id core.TxnID, participants []Participant) error {
	named := make([]NamedParticipant, len(participants))
	for i, p := range participants {
		named[i] = NamedParticipant{ID: fmt.Sprint(i), Participant: p}
	}
	return c.CommitContext(context.Background(), id, named)
}

func (c *Coordinator) CommitContext(ctx context.Context, id core.TxnID, participants []NamedParticipant) error {
	log, ok := c.Log.(PrepareLog)
	if !ok {
		return core.Newf(core.KindValidation, "2PC requires a replicated prepare log")
	}
	ids := make([]string, 0, len(participants))
	seen := make(map[string]bool, len(participants))
	for _, p := range participants {
		if p.ID == "" || p.Participant == nil || seen[p.ID] {
			return core.Newf(core.KindValidation, "invalid or duplicate 2PC participant %q", p.ID)
		}
		ids = append(ids, p.ID)
		seen[p.ID] = true
	}
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.KindTimeout, err, "2PC canceled")
	}
	slices.Sort(ids)
	if err := log.ProposePrepare(id, ids); err != nil {
		return err
	}
	decided, commit, err := log.LookupDecision(id)
	if err != nil {
		return err
	}
	var voteErr error
	if !decided {
		commit = true
		for _, p := range participants {
			if err = ctx.Err(); err != nil {
				voteErr = core.Wrap(core.KindTimeout, err, "2PC prepare canceled")
				commit = false
				break
			}
			var vote Vote
			if rpc, ok := p.Participant.(ContextParticipant); ok {
				err = c.retry(ctx, func(attempt context.Context) error {
					vote, err = rpc.PrepareContext(attempt, id)
					return err
				})
			} else {
				vote, err = p.Participant.Prepare(id)
			}
			if err != nil || vote != VoteYes {
				commit = false
				voteErr = err
				break
			}
		}
		if err = ctx.Err(); err != nil && commit {
			voteErr = core.Wrap(core.KindTimeout, err, "2PC prepare canceled")
			commit = false
		}
		if err := log.ProposeDecision(id, commit); err != nil {
			return errors.Join(voteErr, err)
		}
	}
	err = c.deliver(ctx, id, participants, commit)
	if !commit && voteErr == nil {
		voteErr = core.Newf(core.KindConflict, "transaction %d aborted by 2PC", id)
	}
	return errors.Join(voteErr, err)
}

func (c *Coordinator) deliver(ctx context.Context, id core.TxnID, participants []NamedParticipant, commit bool) error {
	var errs []error
	for _, p := range participants {
		var err error
		if rpc, ok := p.Participant.(ContextParticipant); ok {
			err = c.retry(ctx, func(attempt context.Context) error { return rpc.DecideContext(attempt, id, commit) })
		} else if commit {
			err = p.Participant.Commit(id)
		} else {
			err = p.Participant.Abort(id)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("deliver 2PC decision to %s: %w", p.ID, err))
		}
	}
	return errors.Join(errs...)
}

func (c *Coordinator) retry(ctx context.Context, invoke func(context.Context) error) error {
	attempts := c.Attempts
	if attempts <= 0 {
		attempts = 3
	}
	var err error
	for range attempts {
		if canceled := ctx.Err(); canceled != nil {
			return core.Wrap(core.KindTimeout, canceled, "2PC RPC canceled")
		}
		attempt := ctx
		cancel := func() {}
		if c.AttemptTimeout > 0 {
			attempt, cancel = context.WithTimeout(ctx, c.AttemptTimeout)
		}
		err = invoke(attempt)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) && !core.IsKind(err, core.KindTimeout) &&
			!core.IsKind(err, core.KindIO) && !core.IsKind(err, core.KindOverloaded) {
			return err
		}
	}
	return err
}

// Recover delivers durable decisions again and aborts undecided prepares. The
// caller runs it as the active leader, with the replicated log fencing writes
// from prior leaders.
func (c *Coordinator) Recover(ctx context.Context, resolve func(string) (Participant, error)) error {
	log, ok := c.Log.(PrepareLog)
	if !ok || resolve == nil {
		return core.Newf(core.KindValidation, "2PC recovery requires prepare log and participant resolver")
	}
	pending, err := log.PreparedTransactions()
	if err != nil {
		return err
	}
	var errs []error
	for _, tx := range pending {
		if err := ctx.Err(); err != nil {
			return errors.Join(errors.Join(errs...), core.Wrap(core.KindTimeout, err, "2PC recovery canceled"))
		}
		decided, commit, err := log.LookupDecision(tx.ID)
		if err == nil && !decided {
			err = log.ProposeDecision(tx.ID, false)
			commit = false
		}
		if err != nil {
			errs = append(errs, err)
			continue
		}
		var participants []NamedParticipant
		for _, id := range tx.Participants {
			participant, err := resolve(id)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if participant == nil {
				errs = append(errs, core.Newf(core.KindNotFound, "2PC participant %s", id))
				continue
			}
			participants = append(participants, NamedParticipant{ID: id, Participant: participant})
		}
		if err = c.deliver(ctx, tx.ID, participants, commit); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ParticipantStateStore atomically persists prepare/decision with the local
// write set and its locks. A successful Stage must retain the locks until
// Finish, including after a local restart. Both operations must be idempotent.
type ParticipantStateStore interface {
	Stage(context.Context, core.TxnID) (Vote, error)
	Finish(context.Context, core.TxnID, bool) error
}

// LocalParticipant adapts durable storage/WAL hooks to coordinator RPCs.
type LocalParticipant struct{ Store ParticipantStateStore }

func (p LocalParticipant) PrepareContext(ctx context.Context, id core.TxnID) (Vote, error) {
	if p.Store == nil {
		return VoteNo, core.Newf(core.KindValidation, "missing participant store")
	}
	return p.Store.Stage(ctx, id)
}
func (p LocalParticipant) DecideContext(ctx context.Context, id core.TxnID, commit bool) error {
	if p.Store == nil {
		return core.Newf(core.KindValidation, "missing participant store")
	}
	return p.Store.Finish(ctx, id, commit)
}
func (p LocalParticipant) Prepare(id core.TxnID) (Vote, error) {
	return p.PrepareContext(context.Background(), id)
}
func (p LocalParticipant) Commit(id core.TxnID) error {
	return p.DecideContext(context.Background(), id, true)
}
func (p LocalParticipant) Abort(id core.TxnID) error {
	return p.DecideContext(context.Background(), id, false)
}
