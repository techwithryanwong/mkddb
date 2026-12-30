# WORLD.md — Constitution for the `fixdb` methodology playground

This is the human-readable constitution; the Go FSM registry in `internal/world/` is the executable law (`law-v1`). It adapts `../methodology.md` for a vertical slice through evidence in this repository.

## 1. Allowed stack (pinned)
- Backend: Go `go1.26.3` (stdlib for `fixdb`).
- HTTP/server rendering/UI: `net/http`, `html/template`, HTMX, vanilla JS, Tailwind — **deferred / not used in v0**.
- Persistence for the methodology ledger: SQLite in WAL mode via allowlisted `modernc.org/sqlite` (pin exact version in `go.mod`/`go.sum`).
- Benchmark-only client: allowlisted `github.com/go-sql-driver/mysql` (must not be imported by `fixdb`).
- Operational baseline: Docker `mysql:8.4` if available; otherwise local MariaDB `11.7.2` (labeled honestly as MySQL-compatible).

## 2. Forbidden stack
React, Next.js, Vue, Svelte, Angular, large JavaScript frameworks, unapproved Go frameworks, unapproved ORMs, unapproved runtime dependencies, hidden client-side application state, framework sprawl. `fixdb` may not import any non-stdlib package. No direct network server or daemon in v0.

## 3. Dependency law
Runtime dependencies require an allowlist entry (`policies/dependency_allowlist.json`) recording name, version, hash, license, purpose, and `allowed_by`; adding or changing one requires an accepted event and evidence (allowlist, license, security, build/test). The allowlist validator and `go list -deps ./cmd/fixdb` enforce this.

## 4. Roles and actors
Every event identifies an authenticated (asserted, in this local playground) actor:
- formats: `human:<identity>`, `llm:<model>:<run_id>`, `ci:<runner_id>`, `deployer:<service_id>`, `reconciler:<service_id>`, `kernel:<instance_id>`.
- Roles: Observer, Author, Approver, Deployer, IncidentCommander, LawAuthority, CI Runner, Deployment Controller, Reconciler, Kernel, LLM.
- Hard rules: LLM can never be Approver, Deployer, IncidentCommander, or LawAuthority. The implementer cannot be the sole reviewer. Break-glass requires two humans (ExceptionFSM deferred). Human approval in chat is not canonical until recorded as an accepted event.
- `policies/roles.json` maps local actors to roles. Identity authentication is asserted in this playground slice; this is a recorded conformance gap.

## 5. Executable law (`law-v1`)

### IdeaFSM
States: `Captured`, `Clarifying`, `Accepted`, `Rejected`, `Superseded`.
Events/transitions: `CaptureIdea` (None -> Captured), `ClarifyIdea` (Captured -> Clarifying), `AcceptIdea` (Clarifying -> Accepted), `RejectIdea` (Clarifying -> Rejected), `SupersedeIdea` (Accepted -> Superseded).

### ChangeFSM
States: `Proposed`, `SpecLocked`, `AcceptanceLocked`, `Implementing`, `Verifying`, `Verified`, `Reviewing`, `Reviewed`, `ReadyForDeployment`, `Deploying`, `Deployed`, `ProductionConfirmed`, `Closed`, `Reopened`, `Reverted`, `Abandoned`.

Events and legal transitions follow methodology §5.2 exactly:
- `ProposeChange` None -> Proposed; `LockSpec` Proposed -> SpecLocked; `LockAcceptanceCriteria` SpecLocked -> AcceptanceLocked; `BeginImplementation` AcceptanceLocked -> Implementing; `SubmitForVerification` Implementing -> Verifying; `VerificationPassed` Verifying -> Verified; `VerificationFailed` Verifying -> Implementing; `RequestReview` Verified -> Reviewing; `ApproveReview` Reviewing -> Reviewed; `RejectReview` Reviewing -> Implementing; `RequestDeploy` Reviewed -> ReadyForDeployment; `StartDeploy` ReadyForDeployment -> Deploying; `DeploySucceeded` Deploying -> Deployed; `DeployFailed` Deploying -> Reopened; `ProductionChecksPassed` Deployed -> ProductionConfirmed; `ProductionChecksFailed` Deployed -> Reverted; `CloseChange` ProductionConfirmed -> Closed; `OpenIncidentOrInvalidate` Deployed/ProductionConfirmed/Closed -> Reopened; `ReopenForRepair` Reverted -> Reopened; `ResumeImplementation` Reopened -> Implementing; `Abandon` Proposed/SpecLocked/AcceptanceLocked/Implementing -> Abandoned.
- No guardless transitions; no hidden asynchronous states.

### Guards
Every transition has a guard that checks: legal current state, current `expected_version`, asserted actor identity and role, separation of duties, required evidence refs present, evidence hashes valid, freshness within risk-tier age, bound hashes equal (commit/diff/artifact/spec/AC), required validators passed, protected paths untouched, dependency/stack law respected, risk-tier guard set satisfied, and no deployment freeze. Any failure appends no canonical event; a rejected proposal is stored separately.

### Risk tiers
T0 docs/static; T1 small reversible code; T2 normal product change; T3 high-risk (auth, authz, payments, data deletion, schema migration, secret handling, production config, deployment infra, FSM/guard/validator changes). Tier is declared at `SpecLocked` (or `ProposeChange` payload) and cannot be downgraded silently. `policies/risk_tiers.json` holds guard sets and evidence max age. Change 001 is T2.

### Approval binding
Approval events bind actor, entity/version, spec hash, acceptance criteria hash, commit hash, diff hash, artifact hash, risk tier, reason, timestamp. Any changed bound hash invalidates the approval. Approvals expire on stale evidence.

## 6. Event ledger and evidence
- Append-only SQLite ledger (`.world/ledger.sqlite`) in WAL mode, schema per methodology §6.2, plus separate `rejected_proposals` diagnostics (§6.6). Triggers forbid UPDATE/DELETE on `events`.
- Each event records `law_version`, `guard_set_hash`, `validator_bundle_hash`, per-entity chain head, global chain head, payload/evidence hashes, and canonical `event_hash = sha256("world-event-v1\n" || canonical_json(...))`.
- Corrections are new events; history is never erased. Genesis chain value is 64 zeros.
- Evidence is content-addressed in `.world/evidence/sha256/<digest>`, immutable, bound to exact hashes/version/toolchain, timestamped, produced by trusted validators. Stale evidence rejected.

## 7. Definition of done
Canonically done only when an accepted `Closed` event exists reached through legal transitions with locked spec and AC, passing deterministic validation, bound human review, approved artifact hash, successful deployment evidence, production confirmation, reconciliation pass, and no unresolved blocking incidents. **In this vertical slice, deployment controller and reconciler are deferred; Change 001 stops at `ReadyForDeployment` and is not `Closed`.**

## 8. Correction, exception, amendment
- Corrections: append-only correction events (`Reopened`, `Reverted`, `SpecAmended`, `Superseded`) with reason and evidence.
- ExceptionFSM (break-glass): required before any exception; deferred in this slice — no silent bypass.
- AmendmentFSM: changes to this file, FSM definitions, guards, validators, deployment/permission policy, dependency allowlist, or stack law require Drafted -> Reviewing -> Ratified -> Active with rationale, diff, compatibility/replay analysis, security review, and two-person ratification. Deferred in this slice; law changes are versioned and protected paths may not be touched by normal patches.

## 9. Protected paths
```
WORLD.md
internal/world/fsm.go
internal/world/guards.go
internal/world/law.go
internal/validators/
internal/evidence/
migrations/
ci/
policies/
```
Normal implementation patches may not modify these. Any change requires AmendmentFSM or a stricter approved path.

## 10. Operational chokepoints (local slice)
- Git: local repo in this directory, `main` baseline commit; change work on `change-001-fixdb`; protected-path validator compares `main..HEAD`.
- Validation: `cmd/worldci` runs deterministic validators from `ci/validator_bundle.json` using local runner identity `ci:local-runner`; evidence is content-addressed and hash-bound. Remote CI is deferred and recorded as a gap.
- Ledger: only `worldd` (kernel) appends accepted events; SQLite triggers + verification.
- Deployment: humans/LLM have no production credentials (no deployment controller in this slice; production ops deferred).
- Reconciliation: deferred; `REPORT.md` records the gap.
