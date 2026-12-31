package txn

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type decisionFixture struct {
	prepares  map[core.TxnID][]string
	decisions map[core.TxnID]bool
	fail      string
}

func (l *decisionFixture) ProposePrepare(id core.TxnID, ids []string) error {
	if old, ok := l.prepares[id]; ok && !slices.Equal(old, ids) {
		return errors.New("changed participants")
	}
	l.prepares[id] = slices.Clone(ids)
	if l.fail == "prepare" {
		return errors.New("leader lost after prepare")
	}
	return nil
}
func (l *decisionFixture) PreparedTransactions() ([]PreparedTransaction, error) {
	var out []PreparedTransaction
	for id, participants := range l.prepares {
		out = append(out, PreparedTransaction{id, participants})
	}
	return out, nil
}
func (l *decisionFixture) ProposeDecision(id core.TxnID, commit bool) error {
	if previous, ok := l.decisions[id]; ok && previous != commit {
		return errors.New("conflicting decision")
	}
	if l.fail == "vote" {
		return errors.New("leader lost after votes")
	}
	l.decisions[id] = commit
	if l.fail == "decision" {
		return errors.New("leader lost after decision")
	}
	return nil
}
func (l *decisionFixture) LookupDecision(id core.TxnID) (bool, bool, error) {
	commit, ok := l.decisions[id]
	return ok, commit, nil
}

type participantFixture struct{ prepared, decided, commit, fail bool }

func (p *participantFixture) Prepare(core.TxnID) (Vote, error) {
	p.prepared = true
	return VoteYes, nil
}
func (p *participantFixture) Commit(id core.TxnID) error { return p.finish(true) }
func (p *participantFixture) Abort(id core.TxnID) error  { return p.finish(false) }
func (p *participantFixture) finish(commit bool) error {
	if p.fail {
		return errors.New("shard disconnected")
	}
	if p.decided && p.commit != commit {
		return errors.New("conflicting decision")
	}
	if commit && !p.prepared {
		return errors.New("commit before prepare")
	}
	p.commit, p.decided = commit, true
	return nil
}

func TestTwoPhaseLeaderRecovery(t *testing.T) {
	for _, step := range []string{"prepare", "vote", "decision", "apply", "complete"} {
		t.Run(step, func(t *testing.T) {
			log := &decisionFixture{prepares: map[core.TxnID][]string{}, decisions: map[core.TxnID]bool{}, fail: step}
			a, b := &participantFixture{}, &participantFixture{fail: step == "apply"}
			leader := Coordinator{Log: log}
			participants := []NamedParticipant{{"b", b}, {"a", a}}
			if err := leader.CommitContext(context.Background(), 1, participants); (err != nil) != (step != "complete") {
				t.Fatalf("commit error %v", err)
			}
			log.fail, b.fail = "", false
			replacement := Coordinator{Log: log}
			resolve := func(id string) (Participant, error) {
				if id == "a" {
					return a, nil
				}
				return b, nil
			}
			for range 2 {
				if err := replacement.Recover(context.Background(), resolve); err != nil {
					t.Fatal(err)
				}
			}
			commit := step != "prepare" && step != "vote"
			if !a.decided || !b.decided || a.commit != commit || b.commit != commit {
				t.Fatalf("participants %+v %+v", a, b)
			}
			err := replacement.CommitContext(context.Background(), 1, participants)
			if commit && err != nil || !commit && !core.IsKind(err, core.KindConflict) {
				t.Fatalf("retry error %v", err)
			}
			if err = replacement.Commit(2, nil); err != nil {
				t.Fatalf("empty commit: %v", err)
			}
		})
	}
}
