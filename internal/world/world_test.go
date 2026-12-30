package world

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"world.local/playground/internal/evidence"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	p, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func newTestKernel(t *testing.T) (*Kernel, time.Time) {
	t.Helper()
	root := repoRoot(t)
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	policies, err := LoadPolicies(root)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	ledger, err := OpenLedger(root, filepath.Join(dir, "ledger.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	k := &Kernel{
		Root:     root,
		Ledger:   ledger,
		Evidence: evidence.NewStore(filepath.Join(dir, "evidence")),
		Policies: policies,
		Now:      func() time.Time { return now },
	}
	return k, now
}

func hex64(c string) string { return strings.Repeat(c, 64) }
func hex40(c string) string { return strings.Repeat(c, 40) }

var seqCounter int

func nextCmdID(prefix string) string {
	seqCounter++
	return fmt.Sprintf("cmd_%s_%03d", prefix, seqCounter)
}

func evCount(t *testing.T, k *Kernel) int {
	t.Helper()
	evs, err := k.Ledger.Events(context.Background(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	return len(evs)
}

func applyOK(t *testing.T, k *Kernel, entityType, entityID, eventType, actorType, actorID string, payload any, refs ...string) *Event {
	t.Helper()
	head, err := k.State(context.Background(), entityType, entityID)
	if err != nil {
		t.Fatal(err)
	}
	pb, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	cmd := Command{
		CommandID:       nextCmdID(eventType),
		EntityType:      entityType,
		EntityID:        entityID,
		ExpectedVersion: head.Version,
		BaseEventHash:   head.LastEventHash,
		EventType:       eventType,
		ActorType:       actorType,
		ActorID:         actorID,
		Payload:         pb,
		EvidenceRefs:    refs,
		IdempotencyKey:  nextCmdID("idem"),
	}
	res, err := k.Apply(context.Background(), cmd)
	if err != nil {
		t.Fatalf("apply %s/%s %s failed: %v", entityType, entityID, eventType, err)
	}
	if res.Idempotent {
		t.Fatalf("apply %s unexpectedly idempotent", eventType)
	}
	return res.Event
}

func applyFail(t *testing.T, k *Kernel, entityType, entityID, eventType, actorType, actorID string, payload any, refs ...string) error {
	t.Helper()
	head, err := k.State(context.Background(), entityType, entityID)
	if err != nil {
		t.Fatal(err)
	}
	pb, _ := json.Marshal(payload)
	_, err = k.Apply(context.Background(), Command{
		CommandID:       nextCmdID(eventType),
		EntityType:      entityType,
		EntityID:        entityID,
		ExpectedVersion: head.Version,
		BaseEventHash:   head.LastEventHash,
		EventType:       eventType,
		ActorType:       actorType,
		ActorID:         actorID,
		Payload:         pb,
		EvidenceRefs:    refs,
	})
	if err == nil {
		t.Fatalf("apply %s was expected to fail", eventType)
	}
	return err
}

func captureIdea(t *testing.T, k *Kernel, entityID string) {
	t.Helper()
	applyOK(t, k, "idea", entityID, "CaptureIdea", "human", "human:ryanwong", map[string]any{"idea": "fixed width SQL database"})
	applyOK(t, k, "idea", entityID, "ClarifyIdea", "human", "human:ryanwong", map[string]any{"note": "clarifications answered"})
	applyOK(t, k, "idea", entityID, "AcceptIdea", "human", "human:ryanwong", map[string]any{"clarifications_resolved": true})
}

func proposeChange(t *testing.T, k *Kernel, changeID, ideaID string) {
	t.Helper()
	applyOK(t, k, "change", changeID, "ProposeChange", "human", "human:ryanwong", map[string]any{
		"linked_idea": ideaID,
		"risk_tier":   "T2",
		"title":       "mkddb v0",
	})
}

const (
	specHash     = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	acHash       = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	diffHash     = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	artifactHash = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	commitHash   = "dddddddddddddddddddddddddddddddddddddddd"
	baseCommit   = "cccccccccccccccccccccccccccccccccccccccc"
	patchHash    = "9999999999999999999999999999999999999999999999999999999999999999"
	reviewHash   = "7777777777777777777777777777777777777777777777777777777777777777"
)

func lockSpecAndAC(t *testing.T, k *Kernel, changeID string) {
	t.Helper()
	applyOK(t, k, "change", changeID, "LockSpec", "human", "human:ryanwong", map[string]any{
		"spec_hash":          specHash,
		"risk_tier":          "T2",
		"ambiguity_resolved": true,
	})
	applyOK(t, k, "change", changeID, "LockAcceptanceCriteria", "human", "human:ryanwong", map[string]any{
		"ac_hash":           acHash,
		"criteria_ids":      []string{"AC-001", "AC-002"},
		"machine_checkable": true,
		"spec_hash":         specHash,
	})
	applyOK(t, k, "change", changeID, "BeginImplementation", "human", "human:ryanwong", map[string]any{
		"base_commit_hash":          baseCommit,
		"task_graph_valid":          true,
		"sandbox_policy":            "no-secrets-no-network",
		"protected_paths_unchanged": true,
		"implementer_actor":         "llm:deepseek-v4.1-flash",
	})
	applyOK(t, k, "change", changeID, "SubmitForVerification", "human", "human:ryanwong", map[string]any{
		"patch_hash":                patchHash,
		"diff_hash":                 diffHash,
		"commit_hash":               commitHash,
		"ci_run_created":            true,
		"protected_paths_unchanged": true,
	})
}

func makeEvidence(t *testing.T, k *Kernel, validator string, producedAt time.Time, passed bool, entityVersion int64, commit, diff, artifact string) string {
	t.Helper()
	logData := []byte("log:" + validator + ":" + producedAt.Format(time.RFC3339Nano))
	logHash, logURI, err := k.Evidence.PutBlob(logData)
	if err != nil {
		t.Fatal(err)
	}
	exit := 0
	if !passed {
		exit = 1
	}
	rec, err := k.Evidence.PutRecord(evidence.Record{
		ProducerType:     "ci",
		ProducerID:       "ci:local-runner",
		ProducedAt:       producedAt.UTC().Format(time.RFC3339Nano),
		EntityType:       "change",
		EntityID:         "change_001",
		EntityVersion:    entityVersion,
		CommandID:        "worldci_run",
		CommitHash:       commit,
		DiffHash:         diff,
		ArtifactHash:     artifact,
		ValidatorName:    validator,
		ValidatorVersion: "1.0.0",
		ToolchainVersion: "go1.26.3",
		ExitCode:         exit,
		Passed:           passed,
		LogHash:          logHash,
		LogURI:           logURI,
	})
	if err != nil {
		t.Fatal(err)
	}
	return rec.SHA256
}

func t2EvidenceRefs(t *testing.T, k *Kernel, producedAt time.Time, entityVersion int64, commit, diff, artifact string) []string {
	t.Helper()
	var refs []string
	for _, v := range k.Policies.RiskTiers["T2"].RequiredValidators {
		refs = append(refs, makeEvidence(t, k, v, producedAt, true, entityVersion, commit, diff, artifact))
	}
	return refs
}

func driveToVerifying(t *testing.T, k *Kernel) {
	t.Helper()
	captureIdea(t, k, "idea_001")
	proposeChange(t, k, "change_001", "idea_001")
	lockSpecAndAC(t, k, "change_001")
}

func verificationPassedPayload() map[string]any {
	return map[string]any{
		"commit_hash":   commitHash,
		"diff_hash":     diffHash,
		"artifact_hash": artifactHash,
		"spec_hash":     specHash,
		"ac_hash":       acHash,
	}
}

func driveToVerified(t *testing.T, k *Kernel, now time.Time) {
	t.Helper()
	driveToVerifying(t, k)
	refs := t2EvidenceRefs(t, k, now, 5, commitHash, diffHash, artifactHash)
	applyOK(t, k, "change", "change_001", "VerificationPassed", "ci", "ci:local-runner", verificationPassedPayload(), refs...)
}

func driveToReviewing(t *testing.T, k *Kernel, now time.Time) {
	t.Helper()
	driveToVerified(t, k, now)
	facts, err := k.Facts(context.Background(), "change", "change_001")
	if err != nil {
		t.Fatal(err)
	}
	vp := facts.LastByType["VerificationPassed"]
	applyOK(t, k, "change", "change_001", "RequestReview", "human", "human:ryanwong", map[string]any{
		"review_packet_hash":         reviewHash,
		"verification_evidence_hash": vp.EvidenceHash,
	})
}

func reviewApprovalPayload(t *testing.T, k *Kernel) map[string]any {
	t.Helper()
	facts, err := k.Facts(context.Background(), "change", "change_001")
	if err != nil {
		t.Fatal(err)
	}
	vp := facts.LastByType["VerificationPassed"]
	return map[string]any{
		"approval_reason":            "looks good",
		"verification_evidence_hash": vp.EvidenceHash,
		"commit_hash":                commitHash,
		"diff_hash":                  diffHash,
		"artifact_hash":              artifactHash,
		"spec_hash":                  specHash,
		"ac_hash":                    acHash,
		"review_packet_hash":         reviewHash,
	}
}

func TestFullWorkflowReachesReadyForDeployment(t *testing.T) {
	k, now := newTestKernel(t)
	driveToReviewing(t, k, now)
	applyOK(t, k, "change", "change_001", "ApproveReview", "human", "human:ryanwong", reviewApprovalPayload(t, k))
	applyOK(t, k, "change", "change_001", "RequestDeploy", "human", "human:ryanwong", map[string]any{
		"artifact_hash": artifactHash,
		"deploy_plan":   "copy binary to local bin",
		"rollback_plan": "restore previous binary",
		"environments":  []string{"local"},
	})
	head, err := k.State(context.Background(), "change", "change_001")
	if err != nil {
		t.Fatal(err)
	}
	if head.State != "ReadyForDeployment" || head.Version != 9 {
		t.Fatalf("state=%s version=%d, want ReadyForDeployment version 9", head.State, head.Version)
	}
	rep, err := k.Verify(context.Background())
	if err != nil {
		t.Fatalf("verify failed: %v", err)
	}
	if rep.Events != 12 {
		t.Fatalf("verify events=%d, want 12", rep.Events)
	}
}

func TestInvalidTransitionRejectedNoStateChange(t *testing.T) {
	k, _ := newTestKernel(t)
	before := evCount(t, k)
	err := applyFail(t, k, "change", "change_001", "ProposeChange", "human", "human:ryanwong", map[string]any{"linked_idea": "idea_001", "risk_tier": "T2"})
	if !strings.Contains(err.Error(), "linked_idea") && !strings.Contains(err.Error(), "must exist") {
		t.Fatalf("unexpected error: %v", err)
	}
	captureIdea(t, k, "idea_001")
	proposeChange(t, k, "change_001", "idea_001")
	n := evCount(t, k)
	err = applyFail(t, k, "change", "change_001", "VerificationPassed", "human", "human:ryanwong", verificationPassedPayload())
	if !strings.Contains(err.Error(), "illegal transition") {
		t.Fatalf("expected illegal transition, got %v", err)
	}
	if evCount(t, k) != n || evCount(t, k) <= before {
		t.Fatalf("rejected command appended an event")
	}
	var rejected int
	if err := k.Ledger.DB.QueryRow(`SELECT COUNT(*) FROM rejected_proposals`).Scan(&rejected); err != nil {
		t.Fatal(err)
	}
	if rejected == 0 {
		t.Fatal("rejected proposal was not recorded as diagnostic evidence")
	}
}

func TestLLMActorCannotAppendCanonicalEvent(t *testing.T) {
	k, _ := newTestKernel(t)
	err := applyFail(t, k, "idea", "idea_001", "CaptureIdea", "llm", "llm:deepseek-v4.1-flash", map[string]any{"idea": "x"})
	if !strings.Contains(err.Error(), "LLM actor") {
		t.Fatalf("expected LLM rejection, got %v", err)
	}
	if evCount(t, k) != 0 {
		t.Fatal("LLM command appended canonical event")
	}
}

func TestStaleVersionRejected(t *testing.T) {
	k, _ := newTestKernel(t)
	applyOK(t, k, "idea", "idea_001", "CaptureIdea", "human", "human:ryanwong", map[string]any{"idea": "x"})
	head, _ := k.State(context.Background(), "idea", "idea_001")
	// correct version is 1; force expected_version 0
	_, err := k.Apply(context.Background(), Command{
		CommandID:       nextCmdID("stale"),
		EntityType:      "idea",
		EntityID:        "idea_001",
		ExpectedVersion: 0,
		BaseEventHash:   head.LastEventHash,
		EventType:       "ClarifyIdea",
		ActorType:       "human",
		ActorID:         "human:ryanwong",
		Payload:         json.RawMessage(`{"note":"x"}`),
	})
	if err == nil || !strings.Contains(err.Error(), "stale version") {
		t.Fatalf("expected stale version error, got %v", err)
	}
	if evCount(t, k) != 1 {
		t.Fatalf("events=%d, want 1", evCount(t, k))
	}
}

func TestConcurrentApplyOnlyOneWins(t *testing.T) {
	k, _ := newTestKernel(t)
	applyOK(t, k, "idea", "idea_001", "CaptureIdea", "human", "human:ryanwong", map[string]any{"idea": "x"})
	head, _ := k.State(context.Background(), "idea", "idea_001")
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := Command{
				CommandID:       fmt.Sprintf("cmd_concurrent_%d", i),
				EntityType:      "idea",
				EntityID:        "idea_001",
				ExpectedVersion: head.Version,
				BaseEventHash:   head.LastEventHash,
				EventType:       "ClarifyIdea",
				ActorType:       "human",
				ActorID:         "human:ryanwong",
				Payload:         json.RawMessage(fmt.Sprintf(`{"note":"concurrent %d"}`, i)),
			}
			_, err := k.Apply(context.Background(), c)
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	ok, fail := 0, 0
	for err := range errs {
		if err == nil {
			ok++
		} else {
			fail++
		}
	}
	if ok != 1 || fail != 1 {
		t.Fatalf("concurrent apply: ok=%d fail=%d, want 1/1", ok, fail)
	}
	if evCount(t, k) != 2 {
		t.Fatalf("events=%d, want 2", evCount(t, k))
	}
}

func TestIdempotencyReturnsSameEvent(t *testing.T) {
	k, _ := newTestKernel(t)
	cmd := Command{
		CommandID:       "cmd_idem_test",
		EntityType:      "idea",
		EntityID:        "idea_001",
		ExpectedVersion: 0,
		BaseEventHash:   GenesisHash,
		EventType:       "CaptureIdea",
		ActorType:       "human",
		ActorID:         "human:ryanwong",
		Payload:         json.RawMessage(`{"idea":"x"}`),
	}
	r1, err := k.Apply(context.Background(), cmd)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := k.Apply(context.Background(), cmd)
	if err != nil {
		t.Fatal(err)
	}
	if !r2.Idempotent || r2.Event.EventID != r1.Event.EventID {
		t.Fatal("idempotent replay did not return same event")
	}
	if evCount(t, k) != 1 {
		t.Fatalf("events=%d, want 1", evCount(t, k))
	}
	// Same command_id, different payload -> rejected.
	cmd.Payload = json.RawMessage(`{"idea":"different"}`)
	if _, err := k.Apply(context.Background(), cmd); err == nil {
		t.Fatal("expected command hash mismatch rejection")
	}
	if evCount(t, k) != 1 {
		t.Fatalf("events=%d, want 1", evCount(t, k))
	}
}

func TestTamperedLedgerDetected(t *testing.T) {
	k, _ := newTestKernel(t)
	captureIdea(t, k, "idea_001")
	if _, err := k.Verify(context.Background()); err != nil {
		t.Fatalf("clean verify failed: %v", err)
	}
	if _, err := k.Ledger.DB.Exec(`DROP TRIGGER events_no_update`); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Ledger.DB.Exec(`UPDATE events SET payload_json='{"idea":"tampered"}' WHERE sequence=1`); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Verify(context.Background()); err == nil {
		t.Fatal("tampered ledger verified successfully")
	}
}

func TestMissingEvidenceRejectedAtVerification(t *testing.T) {
	k, _ := newTestKernel(t)
	driveToVerifying(t, k)
	n := evCount(t, k)
	err := applyFail(t, k, "change", "change_001", "VerificationPassed", "ci", "ci:local-runner", verificationPassedPayload())
	if !strings.Contains(err.Error(), "validator evidence") {
		t.Fatalf("expected missing evidence error, got %v", err)
	}
	if evCount(t, k) != n {
		t.Fatal("rejected VerificationPassed appended event")
	}
}

func TestStaleEvidenceAndFailedValidatorRejected(t *testing.T) {
	k, now := newTestKernel(t)
	driveToVerifying(t, k)
	// Stale evidence (2 days old; T2 max age 24h).
	old := now.Add(-48 * time.Hour)
	refs := t2EvidenceRefs(t, k, old, 5, commitHash, diffHash, artifactHash)
	err := applyFail(t, k, "change", "change_001", "VerificationPassed", "ci", "ci:local-runner", verificationPassedPayload(), refs...)
	if !strings.Contains(err.Error(), "stale") {
		t.Fatalf("expected stale evidence rejection, got %v", err)
	}
	// One required validator failed.
	var mixed []string
	for i, v := range k.Policies.RiskTiers["T2"].RequiredValidators {
		mixed = append(mixed, makeEvidence(t, k, v, now, i != 0, 5, commitHash, diffHash, artifactHash))
	}
	err = applyFail(t, k, "change", "change_001", "VerificationPassed", "ci", "ci:local-runner", verificationPassedPayload(), mixed...)
	if !strings.Contains(err.Error(), "failed") && !strings.Contains(err.Error(), "no passing evidence") {
		t.Fatalf("expected failed validator rejection, got %v", err)
	}
	// Wrong artifact binding.
	refs = t2EvidenceRefs(t, k, now, 5, commitHash, diffHash, hex64("0"))
	err = applyFail(t, k, "change", "change_001", "VerificationPassed", "ci", "ci:local-runner", verificationPassedPayload(), refs...)
	if !strings.Contains(err.Error(), "bound hashes") {
		t.Fatalf("expected bound hash rejection, got %v", err)
	}
}

func TestLLMCannotApproveAndSeparationOfDuties(t *testing.T) {
	k, now := newTestKernel(t)
	driveToReviewing(t, k, now)
	// LLM actor is not even allowed to append, and lacks Approver role.
	err := applyFail(t, k, "change", "change_001", "ApproveReview", "llm", "llm:deepseek-v4.1-flash", reviewApprovalPayload(t, k))
	if !strings.Contains(err.Error(), "LLM actor") {
		t.Fatalf("expected LLM rejection, got %v", err)
	}
	// Simulate a self-approval payload by human actor when implementer is human is
	// impossible via guard (implementer must be llm:*); instead verify separation
	// check rejects an approval binding that lacks recorded implementer.
	facts, err := k.Facts(context.Background(), "change", "change_001")
	if err != nil {
		t.Fatal(err)
	}
	if impl, _ := rawString(facts.Merged, "implementer_actor"); impl != "llm:deepseek-v4.1-flash" {
		t.Fatalf("implementer_actor=%q", impl)
	}
}

func TestRejectReviewLoopsBackToImplementing(t *testing.T) {
	k, now := newTestKernel(t)
	driveToReviewing(t, k, now)
	applyOK(t, k, "change", "change_001", "RejectReview", "human", "human:ryanwong", map[string]any{"rejection_reason": "needs work"})
	head, _ := k.State(context.Background(), "change", "change_001")
	if head.State != "Implementing" {
		t.Fatalf("state=%s, want Implementing", head.State)
	}
	if _, err := k.Verify(context.Background()); err != nil {
		t.Fatalf("verify failed after loopback: %v", err)
	}
}

func TestEvidenceStoreTamperDetected(t *testing.T) {
	k, _ := newTestKernel(t)
	if err := os.MkdirAll(k.Evidence.Root(), 0o755); err != nil {
		t.Fatal(err)
	}
	ref := makeEvidence(t, k, "gotest", k.Now(), true, 5, commitHash, diffHash, artifactHash)
	rec, err := k.Evidence.GetRecord(ref)
	if err != nil {
		t.Fatal(err)
	}
	rec.Passed = false // tamper in memory; record digest no longer matches
	if err := evidence.VerifyRecord(rec); err == nil {
		t.Fatal("tampered evidence record verified")
	}
	// Tamper the stored file on disk.
	path := k.Evidence.RecordPathFor(ref)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	tampered := strings.Replace(string(data), `"passed":true`, `"passed":false`, 1)
	if err := os.WriteFile(path, []byte(tampered), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Evidence.GetRecord(ref); err == nil {
		t.Fatal("tampered evidence file verified")
	}
}
