package world

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"world.local/playground/internal/evidence"
)

// GuardContext carries everything needed to evaluate one transition guard.
type GuardContext struct {
	Cmd            Command
	Payload        map[string]json.RawMessage
	Facts          Facts
	Evidence       []evidence.Record
	Transition     Transition
	Policies       *Policies
	RiskTier       string
	Now            time.Time
	GetEntityState func(entityType, entityID string) (state string, exists bool, err error)
}

// GuardError is a deterministic guard/validation rejection.
type GuardError struct{ Reason string }

func (e *GuardError) Error() string { return e.Reason }

func rejectf(format string, args ...any) error {
	return &GuardError{Reason: fmt.Sprintf(format, args...)}
}

// EvaluateGuards runs common and event-specific deterministic guards.
func EvaluateGuards(gc GuardContext) error {
	if !IsKnownEntityType(gc.Cmd.EntityType) {
		return rejectf("unknown entity type %q", gc.Cmd.EntityType)
	}
	if !gc.Policies.IsRegisteredActor(gc.Cmd.ActorID) {
		return rejectf("actor %q is not registered in policies/roles.json", gc.Cmd.ActorID)
	}
	if ActorTypeFor(gc.Cmd.ActorID) == "llm" {
		return rejectf("LLM actor %q may not append canonical events", gc.Cmd.ActorID)
	}
	for _, r := range gc.Policies.ActorRoles(gc.Cmd.ActorID) {
		if ActorTypeFor(gc.Cmd.ActorID) == "llm" && gc.Policies.IsLLMForbiddenRole(r) {
			return rejectf("LLM actor may not hold role %q", r)
		}
	}
	if !gc.Policies.HasAnyRole(gc.Cmd.ActorID, gc.Transition.AllowedRoles) {
		return rejectf("actor %q lacks required role (need one of %v; held %v)", gc.Cmd.ActorID, gc.Transition.AllowedRoles, gc.Policies.ActorRoles(gc.Cmd.ActorID))
	}
	if gc.Transition.HumanOnly && ActorTypeFor(gc.Cmd.ActorID) != "human" {
		return rejectf("%s is human-only; actor type %q rejected", gc.Cmd.EventType, ActorTypeFor(gc.Cmd.ActorID))
	}

	p := gc.Payload
	switch gc.Cmd.EntityType + ":" + gc.Cmd.EventType {
	case "idea:CaptureIdea":
		if v, ok := rawString(p, "idea"); !ok || strings.TrimSpace(v) == "" {
			if v2, ok2 := rawString(p, "title"); !ok2 || strings.TrimSpace(v2) == "" {
				return rejectf("CaptureIdea requires non-empty payload.idea or payload.title")
			}
		}
	case "idea:ClarifyIdea":
		if v, ok := rawString(p, "note"); !ok || strings.TrimSpace(v) == "" {
			if vs, ok2 := rawStringSlice(p, "questions"); !ok2 || len(vs) == 0 {
				if _, ok3 := rawString(p, "questions"); !ok3 {
					return rejectf("ClarifyIdea requires payload.note or payload.questions")
				}
			}
		}
	case "idea:AcceptIdea":
		if b, ok := rawBool(p, "clarifications_resolved"); ok && b {
			// ok
		} else if v, ok := rawString(p, "decisions"); ok && strings.TrimSpace(v) != "" {
			// ok
		} else {
			return rejectf("AcceptIdea requires clarifications_resolved=true or non-empty payload.decisions")
		}
	case "idea:RejectIdea", "idea:SupersedeIdea":
		if _, ok := rawString(p, "reason"); !ok {
			return rejectf("%s requires payload.reason", gc.Cmd.EventType)
		}

	case "change:ProposeChange":
		linked, ok := rawString(p, "linked_idea")
		if !ok || linked == "" {
			return rejectf("ProposeChange requires payload.linked_idea")
		}
		rt, ok := rawString(p, "risk_tier")
		if !ok {
			return rejectf("ProposeChange requires payload.risk_tier")
		}
		if _, ok := gc.Policies.RiskTiers[rt]; !ok {
			return rejectf("unknown risk tier %q", rt)
		}
		if gc.GetEntityState != nil {
			state, exists, err := gc.GetEntityState("idea", linked)
			if err != nil {
				return rejectf("lookup linked idea: %v", err)
			}
			if !exists || state != "Accepted" {
				return rejectf("linked idea %q must exist and be Accepted (have exists=%v state=%q)", linked, exists, state)
			}
		}

	case "change:LockSpec":
		specHash, err := requireHex(p, "spec_hash", 64, 64)
		if err != nil {
			return err
		}
		_ = specHash
		if _, err := requireHex(p, "acceptance_criteria_path_hash", 0, 64); err != nil {
			// optional; only validate if present
			if _, ok := p["acceptance_criteria_path_hash"]; ok {
				return err
			}
		}
		rt, ok := rawString(p, "risk_tier")
		if !ok {
			return rejectf("LockSpec requires payload.risk_tier")
		}
		if _, ok := gc.Policies.RiskTiers[rt]; !ok {
			return rejectf("unknown risk tier %q", rt)
		}
		if factRT, ok := rawString(gc.Facts.Merged, "risk_tier"); ok && factRT != rt {
			return rejectf("risk tier cannot change silently: declared %q, locked %q", factRT, rt)
		}
		if b, ok := rawBool(p, "ambiguity_resolved"); !ok || !b {
			return rejectf("LockSpec requires ambiguity_resolved=true")
		}

	case "change:LockAcceptanceCriteria":
		if _, err := requireHex(p, "ac_hash", 64, 64); err != nil {
			return err
		}
		ids, ok := rawStringSlice(p, "criteria_ids")
		if !ok || len(ids) == 0 {
			return rejectf("LockAcceptanceCriteria requires non-empty payload.criteria_ids")
		}
		if _, ok := rawBool(p, "machine_checkable"); !ok {
			return rejectf("LockAcceptanceCriteria requires payload.machine_checkable boolean")
		}
		if err := requireFactMatch(gc.Facts, p, "spec_hash"); err != nil {
			return err
		}

	case "change:BeginImplementation":
		if _, err := requireHex(p, "base_commit_hash", 7, 64); err != nil {
			return err
		}
		if b, ok := rawBool(p, "task_graph_valid"); !ok || !b {
			return rejectf("BeginImplementation requires task_graph_valid=true")
		}
		if v, ok := rawString(p, "sandbox_policy"); !ok || strings.TrimSpace(v) == "" {
			return rejectf("BeginImplementation requires payload.sandbox_policy")
		}
		if b, ok := rawBool(p, "protected_paths_unchanged"); !ok || !b {
			return rejectf("BeginImplementation requires protected_paths_unchanged=true")
		}
		impl, ok := rawString(p, "implementer_actor")
		if !ok || !strings.HasPrefix(impl, "llm:") {
			return rejectf("BeginImplementation requires payload.implementer_actor starting with llm:")
		}

	case "change:SubmitForVerification":
		if _, err := requireHex(p, "patch_hash", 64, 64); err != nil {
			return err
		}
		if _, err := requireHex(p, "diff_hash", 64, 64); err != nil {
			return err
		}
		if _, err := requireHex(p, "commit_hash", 7, 64); err != nil {
			return err
		}
		if b, ok := rawBool(p, "ci_run_created"); !ok || !b {
			return rejectf("SubmitForVerification requires ci_run_created=true")
		}
		if b, ok := rawBool(p, "protected_paths_unchanged"); !ok || !b {
			return rejectf("SubmitForVerification requires protected_paths_unchanged=true")
		}

	case "change:VerificationPassed":
		return guardVerificationPassed(gc)

	case "change:VerificationFailed":
		if len(gc.Evidence) == 0 {
			return rejectf("VerificationFailed requires failure evidence")
		}
		if v, ok := rawString(p, "failure_reason"); !ok || strings.TrimSpace(v) == "" {
			return rejectf("VerificationFailed requires payload.failure_reason")
		}
		if n, ok := rawInt(p, "repair_attempts_remaining"); !ok || n <= 0 {
			return rejectf("VerificationFailed requires positive repair_attempts_remaining (repair budget)")
		}

	case "change:RequestReview":
		if _, err := requireHex(p, "review_packet_hash", 64, 64); err != nil {
			return err
		}
		prior, ok := gc.Facts.LastByType["VerificationPassed"]
		if !ok {
			return rejectf("RequestReview requires prior VerificationPassed event")
		}
		if v, ok := rawString(p, "verification_evidence_hash"); !ok || v != prior.EvidenceHash {
			return rejectf("RequestReview requires verification_evidence_hash matching VerificationPassed evidence hash")
		}
		recs, err := evidenceFromEvent(prior)
		if err != nil {
			return rejectf("RequestReview: prior verification evidence invalid: %v", err)
		}
		policy, ok := gc.Policies.RiskTiers[gc.RiskTier]
		if !ok {
			return rejectf("unknown risk tier %q", gc.RiskTier)
		}
		maxAge := time.Duration(policy.MaxEvidenceAgeSeconds) * time.Second
		for _, r := range recs {
			if err := evidence.VerifyFresh(r, gc.Now, maxAge); err != nil {
				return rejectf("RequestReview: verification evidence stale: %v", err)
			}
		}

	case "change:ApproveReview":
		impl, ok := rawString(gc.Facts.Merged, "implementer_actor")
		if !ok || impl == "" {
			return rejectf("ApproveReview requires recorded implementer_actor")
		}
		if gc.Cmd.ActorID == impl {
			return rejectf("separation of duties: implementer %q cannot approve own work", impl)
		}
		if v, ok := rawString(p, "approval_reason"); !ok || strings.TrimSpace(v) == "" {
			return rejectf("ApproveReview requires payload.approval_reason")
		}
		for _, k := range []string{"commit_hash", "diff_hash", "artifact_hash", "spec_hash", "ac_hash", "review_packet_hash"} {
			if err := requireFactMatch(gc.Facts, p, k); err != nil {
				return err
			}
		}
		priorVP, ok := gc.Facts.LastByType["VerificationPassed"]
		if !ok {
			return rejectf("ApproveReview requires prior VerificationPassed")
		}
		if v, ok := rawString(p, "verification_evidence_hash"); !ok || v != priorVP.EvidenceHash {
			return rejectf("ApproveReview requires verification_evidence_hash matching VerificationPassed evidence hash")
		}
		if _, ok := gc.Facts.LastByType["RequestReview"]; !ok {
			return rejectf("ApproveReview requires prior RequestReview")
		}

	case "change:RejectReview":
		if v, ok := rawString(p, "rejection_reason"); !ok || strings.TrimSpace(v) == "" {
			return rejectf("RejectReview requires payload.rejection_reason")
		}
		impl, _ := rawString(gc.Facts.Merged, "implementer_actor")
		if impl != "" && gc.Cmd.ActorID == impl {
			return rejectf("separation of duties: implementer cannot review own work")
		}

	case "change:RequestDeploy":
		if err := requireFactMatch(gc.Facts, p, "artifact_hash"); err != nil {
			return err
		}
		for _, k := range []string{"deploy_plan", "rollback_plan"} {
			if v, ok := rawString(p, k); !ok || strings.TrimSpace(v) == "" {
				return rejectf("RequestDeploy requires payload.%s", k)
			}
		}
		if envs, ok := rawStringSlice(p, "environments"); !ok || len(envs) == 0 {
			return rejectf("RequestDeploy requires non-empty payload.environments")
		}
		if freeze, ok := rawBool(gc.Facts.Merged, "deployment_freeze"); ok && freeze {
			return rejectf("deployment freeze active")
		}
		if _, ok := gc.Facts.LastByType["ApproveReview"]; !ok {
			return rejectf("RequestDeploy requires prior ApproveReview")
		}

	case "change:StartDeploy":
		if err := requireFactMatch(gc.Facts, p, "artifact_hash"); err != nil {
			return err
		}
		if v, ok := rawString(p, "rollback_target"); !ok || strings.TrimSpace(v) == "" {
			return rejectf("StartDeploy requires payload.rollback_target")
		}
		if freeze, ok := rawBool(gc.Facts.Merged, "deployment_freeze"); ok && freeze {
			return rejectf("deployment freeze active")
		}

	case "change:DeploySucceeded":
		if err := requireFactMatch(gc.Facts, p, "artifact_hash"); err != nil {
			return err
		}
		if v, ok := rawString(p, "deployed_artifact_hash"); !ok || v != factString(gc.Facts, "artifact_hash") {
			return rejectf("DeploySucceeded deployed_artifact_hash does not match approved artifact_hash")
		}

	case "change:DeployFailed":
		if v, ok := rawString(p, "failure_reason"); !ok || strings.TrimSpace(v) == "" {
			return rejectf("DeployFailed requires payload.failure_reason")
		}

	case "change:ProductionChecksPassed":
		if b, ok := rawBool(p, "smoke_checks_passed"); !ok || !b {
			return rejectf("ProductionChecksPassed requires smoke_checks_passed=true")
		}
		if b, ok := rawBool(p, "reconciler_passed"); !ok || !b {
			return rejectf("ProductionChecksPassed requires reconciler_passed=true")
		}

	case "change:ProductionChecksFailed":
		if v, ok := rawString(p, "failure_reason"); !ok || strings.TrimSpace(v) == "" {
			return rejectf("ProductionChecksFailed requires payload.failure_reason")
		}

	case "change:CloseChange":
		incidents, ok := rawStringSlice(p, "unresolved_incidents")
		if ok && len(incidents) > 0 {
			return rejectf("CloseChange blocked by unresolved incidents: %v", incidents)
		}
		if b, ok := rawBool(p, "reconciler_passed"); !ok || !b {
			return rejectf("CloseChange requires reconciler_passed=true")
		}

	case "change:OpenIncidentOrInvalidate":
		if v, ok := rawString(p, "reason"); !ok || strings.TrimSpace(v) == "" {
			return rejectf("OpenIncidentOrInvalidate requires payload.reason")
		}

	case "change:ReopenForRepair":
		if _, err := requireHex(p, "rollback_evidence_hash", 64, 64); err != nil {
			return err
		}
		if v, ok := rawString(p, "repair_plan"); !ok || strings.TrimSpace(v) == "" {
			return rejectf("ReopenForRepair requires payload.repair_plan")
		}

	case "change:ResumeImplementation":
		if v, ok := rawString(p, "reason"); !ok || strings.TrimSpace(v) == "" {
			return rejectf("ResumeImplementation requires payload.reason")
		}
		if _, ok := rawBool(p, "approvals_revalidated"); !ok {
			return rejectf("ResumeImplementation requires payload.approvals_revalidated")
		}

	case "change:Abandon":
		if v, ok := rawString(p, "reason"); !ok || strings.TrimSpace(v) == "" {
			return rejectf("Abandon requires payload.reason")
		}
		if fact, ok := rawString(gc.Facts.Merged, "deployed_artifact_hash"); ok && fact != "" {
			return rejectf("Abandon cannot silently discard a deployed artifact; use ExceptionFSM")
		}
	}
	return nil
}

func guardVerificationPassed(gc GuardContext) error {
	p := gc.Payload
	bound := map[string]string{}
	for _, k := range []string{"artifact_hash", "diff_hash", "spec_hash", "ac_hash"} {
		v, err := requireHex(p, k, 64, 64)
		if err != nil {
			return err
		}
		bound[k] = v
	}
	commit, err := requireHex(p, "commit_hash", 7, 64)
	if err != nil {
		return err
	}
	bound["commit_hash"] = commit

	// Bind to facts from previous locked/verification events.
	if fv, ok := factStringOK(gc.Facts, "spec_hash"); !ok || fv != bound["spec_hash"] {
		return rejectf("VerificationPassed spec_hash does not match locked spec")
	}
	if fv, ok := factStringOK(gc.Facts, "ac_hash"); !ok || fv != bound["ac_hash"] {
		return rejectf("VerificationPassed ac_hash does not match locked acceptance criteria")
	}
	if fv, ok := factStringOK(gc.Facts, "commit_hash"); !ok || fv != bound["commit_hash"] {
		return rejectf("VerificationPassed commit_hash does not match submitted commit")
	}
	if fv, ok := factStringOK(gc.Facts, "diff_hash"); !ok || fv != bound["diff_hash"] {
		return rejectf("VerificationPassed diff_hash does not match submitted diff")
	}

	policy, ok := gc.Policies.RiskTiers[gc.RiskTier]
	if !ok {
		return rejectf("unknown risk tier %q", gc.RiskTier)
	}
	maxAge := time.Duration(policy.MaxEvidenceAgeSeconds) * time.Second
	if len(gc.Evidence) == 0 {
		return rejectf("VerificationPassed requires validator evidence")
	}
	passedValidators := map[string]bool{}
	failedValidators := map[string]bool{}
	for _, r := range gc.Evidence {
		if err := evidence.VerifyRecord(r); err != nil {
			return rejectf("evidence record invalid: %v", err)
		}
		if r.ProducerType != "ci" || r.ProducerID != "ci:local-runner" {
			return rejectf("evidence %s from untrusted producer %s:%s", r.EvidenceID, r.ProducerType, r.ProducerID)
		}
		if r.EntityType != "change" || r.EntityID != gc.Cmd.EntityID {
			return rejectf("evidence %s is bound to %s/%s, not change/%s", r.EvidenceID, r.EntityType, r.EntityID, gc.Cmd.EntityID)
		}
		if r.EntityVersion != gc.Cmd.ExpectedVersion {
			return rejectf("evidence %s entity_version %d != expected %d", r.EvidenceID, r.EntityVersion, gc.Cmd.ExpectedVersion)
		}
		if r.CommitHash != bound["commit_hash"] || r.DiffHash != bound["diff_hash"] || r.ArtifactHash != bound["artifact_hash"] {
			return rejectf("evidence %s bound hashes do not match VerificationPassed payload", r.EvidenceID)
		}
		if !evidence.IsDigest(r.LogHash) {
			return rejectf("evidence %s missing valid log_hash", r.EvidenceID)
		}
		if err := evidence.VerifyFresh(r, gc.Now, maxAge); err != nil {
			return rejectf("evidence %s rejected: %v", r.EvidenceID, err)
		}
		if !r.Passed {
			failedValidators[r.ValidatorName] = true
		} else {
			passedValidators[r.ValidatorName] = true
		}
	}
	for _, req := range policy.RequiredValidators {
		if failedValidators[req] {
			return rejectf("required validator %q failed", req)
		}
		if !passedValidators[req] {
			return rejectf("required validator %q has no passing evidence", req)
		}
	}
	return nil
}

func evidenceFromEvent(e Event) ([]evidence.Record, error) {
	var recs []evidence.Record
	if e.EvidenceJSON == "" {
		return recs, nil
	}
	if err := json.Unmarshal([]byte(e.EvidenceJSON), &recs); err != nil {
		return nil, err
	}
	for _, r := range recs {
		if err := evidence.VerifyRecord(r); err != nil {
			return nil, err
		}
	}
	return recs, nil
}

func requireHex(m map[string]json.RawMessage, key string, minLen, maxLen int) (string, error) {
	v, ok := rawString(m, key)
	if !ok || strings.TrimSpace(v) == "" {
		return "", rejectf("payload.%s is required", key)
	}
	if !IsHexHash(v, minLen, maxLen) {
		return "", rejectf("payload.%s must be hex with length %d..%d", key, minLen, maxLen)
	}
	return v, nil
}

func factStringOK(f Facts, key string) (string, bool) {
	return rawString(f.Merged, key)
}

func factString(f Facts, key string) string {
	v, _ := rawString(f.Merged, key)
	return v
}

func requireFactMatch(f Facts, p map[string]json.RawMessage, key string) error {
	want, ok := rawString(f.Merged, key)
	if !ok || want == "" {
		return rejectf("no prior recorded %s to bind against", key)
	}
	got, ok := rawString(p, key)
	if !ok || got == "" {
		return rejectf("payload.%s is required", key)
	}
	if got != want {
		return rejectf("payload.%s %q does not match bound value %q", key, got, want)
	}
	return nil
}

func rawInt(m map[string]json.RawMessage, key string) (int64, bool) {
	raw, ok := m[key]
	if !ok {
		return 0, false
	}
	var n int64
	if err := json.Unmarshal(raw, &n); err != nil {
		return 0, false
	}
	return n, true
}
