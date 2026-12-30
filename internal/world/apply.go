package world

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"world.local/playground/internal/evidence"
)

// Kernel is the only component allowed to append canonical events.
type Kernel struct {
	Root     string
	Ledger   *Ledger
	Evidence *evidence.Store
	Policies *Policies
	Now      func() time.Time
}

// NewKernel loads policies, opens the evidence store and ledger.
func NewKernel(root, dbPath string) (*Kernel, error) {
	if dbPath == "" {
		dbPath = filepath.Join(root, ".world", "ledger.sqlite")
	}
	policies, err := LoadPolicies(root)
	if err != nil {
		return nil, err
	}
	ledger, err := OpenLedger(root, dbPath)
	if err != nil {
		return nil, err
	}
	store := evidence.NewStore(filepath.Join(root, ".world", "evidence"))
	return &Kernel{
		Root:     root,
		Ledger:   ledger,
		Evidence: store,
		Policies: policies,
		Now:      func() time.Time { return time.Now().UTC() },
	}, nil
}

// Close closes the kernel ledger.
func (k *Kernel) Close() error {
	if k.Ledger != nil {
		return k.Ledger.Close()
	}
	return nil
}

// ApplyResult reports whether Apply appended a new event or replayed an idempotent one.
type ApplyResult struct {
	Event      *Event `json:"event"`
	Idempotent bool   `json:"idempotent"`
}

// Apply implements methodology §9.3. If any step fails, nothing is appended.
func (k *Kernel) Apply(ctx context.Context, in Command) (*ApplyResult, error) {
	if err := in.Normalize(); err != nil {
		return nil, err
	}
	cmdHash, err := in.CommandHash()
	if err != nil {
		return nil, err
	}
	now := k.Now().UTC()
	reject := func(reason string, head EntityHead) error {
		rp := RejectedProposal{
			ProposalID:       in.CommandID,
			EntityType:       in.EntityType,
			EntityID:         in.EntityID,
			BaseEventHash:    head.LastEventHash,
			ProposalHash:     cmdHash,
			ActorType:        in.ActorType,
			ActorID:          in.ActorID,
			ProposalType:     in.EventType,
			RejectionReason:  reason,
			ValidatorResults: "{}",
			CreatedAt:        now.Format(time.RFC3339Nano),
		}
		if rp.BaseEventHash == "" {
			rp.BaseEventHash = in.BaseEventHash
		}
		_ = k.Ledger.RecordRejected(ctx, rp)
		return &GuardError{Reason: reason}
	}

	conn, err := k.Ledger.DB.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return nil, fmt.Errorf("begin immediate: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), `ROLLBACK`)
		}
	}()

	// 2. Check idempotency.
	if hash, eventID, found, err := k.Ledger.LookupCommand(conn, in.CommandID); err != nil {
		return nil, err
	} else if found {
		if hash != cmdHash {
			_, _ = conn.ExecContext(ctx, `ROLLBACK`)
			committed = true // rolled back explicitly
			return nil, reject("command_id reused with different command hash", EntityHead{})
		}
		if eventID == "" {
			return nil, reject("idempotent command has no bound event", EntityHead{})
		}
		ev, err := k.Ledger.EventByID(ctx, eventID)
		if err != nil {
			return nil, fmt.Errorf("load idempotent event: %w", err)
		}
		if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
			return nil, err
		}
		committed = true
		return &ApplyResult{Event: ev, Idempotent: true}, nil
	}

	// 3. Load current canonical state from ledger.
	head, err := k.Ledger.EntityHead(conn, in.EntityType, in.EntityID)
	if err != nil {
		return nil, err
	}
	globalHead, err := k.Ledger.GlobalHead(conn)
	if err != nil {
		return nil, err
	}

	// 4. Verify expected_version and base_event_hash.
	if in.ExpectedVersion != head.Version {
		reason := fmt.Sprintf("stale version: expected_version=%d, current=%d", in.ExpectedVersion, head.Version)
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		committed = true
		return nil, reject(reason, head)
	}
	if in.BaseEventHash != head.LastEventHash {
		reason := fmt.Sprintf("base_event_hash mismatch: have %s want %s", in.BaseEventHash, head.LastEventHash)
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		committed = true
		return nil, reject(reason, head)
	}

	// 5. Load active law version.
	if in.LawVersion != "" && in.LawVersion != LawVersion {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		committed = true
		return nil, reject(fmt.Sprintf("law_version %q is not active (active=%s)", in.LawVersion, LawVersion), head)
	}

	// 6. Find legal transition under active law.
	t, ok := FindTransition(in.EntityType, head.State, in.EventType)
	if !ok {
		reason := fmt.Sprintf("illegal transition: %s/%s in state %s with event %s", in.EntityType, in.EntityID, head.State, in.EventType)
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		committed = true
		return nil, reject(reason, head)
	}

	// 7-9. Validate payload, evidence refs, and prior facts.
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(in.Payload, &payload); err != nil {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		committed = true
		return nil, reject(fmt.Sprintf("payload is not a JSON object: %v", err), head)
	}
	recs := make([]evidence.Record, 0, len(in.EvidenceRefs))
	for _, ref := range in.EvidenceRefs {
		r, err := k.Evidence.GetRecord(ref)
		if err != nil {
			_, _ = conn.ExecContext(ctx, `ROLLBACK`)
			committed = true
			return nil, reject(fmt.Sprintf("evidence ref %q invalid: %v", ref, err), head)
		}
		recs = append(recs, r)
	}
	priorEvents, err := k.Ledger.entityEventsOnConn(conn, in.EntityType, in.EntityID)
	if err != nil {
		return nil, err
	}
	facts := BuildFacts(priorEvents)
	riskTier, _ := rawString(facts.Merged, "risk_tier")
	if riskTier == "" {
		riskTier = "T2"
	}
	if _, ok := k.Policies.RiskTiers[riskTier]; !ok {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		committed = true
		return nil, reject(fmt.Sprintf("unknown risk tier %q", riskTier), head)
	}

	getState := func(entityType, entityID string) (string, bool, error) {
		var st string
		err := conn.QueryRowContext(ctx, `SELECT to_state FROM events WHERE entity_type=? AND entity_id=? ORDER BY version DESC LIMIT 1`, entityType, entityID).Scan(&st)
		if errors.Is(err, sql.ErrNoRows) {
			return "None", false, nil
		}
		if err != nil {
			return "", false, err
		}
		return st, true, nil
	}

	// 10. Execute guards.
	gc := GuardContext{
		Cmd:            in,
		Payload:        payload,
		Facts:          facts,
		Evidence:       recs,
		Transition:     t,
		Policies:       k.Policies,
		RiskTier:       riskTier,
		Now:            now,
		GetEntityState: getState,
	}
	if err := EvaluateGuards(gc); err != nil {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		committed = true
		return nil, reject(err.Error(), head)
	}

	// 11. Build canonical event.
	createdAt := now.Format(time.RFC3339Nano)
	eventID := "evt_" + HashBytes([]byte(in.EntityType + "|" + in.EntityID + "|" + fmt.Sprint(head.Version+1) + "|" + in.CommandID + "|" + createdAt))[:16]
	payloadJSON := string(in.Payload)
	payloadHash := HashBytes(in.Payload)
	evidenceJSONBytes, err := CanonicalMarshal(recs)
	if err != nil {
		return nil, err
	}
	evidenceJSON := string(evidenceJSONBytes)
	evidenceHash := HashBytes(evidenceJSONBytes)
	ev := Event{
		EventID:                 eventID,
		EntityType:              in.EntityType,
		EntityID:                in.EntityID,
		ExpectedVersion:         head.Version,
		Version:                 head.Version + 1,
		EventType:               in.EventType,
		FromState:               head.State,
		ToState:                 t.To,
		ActorType:               in.ActorType,
		ActorID:                 in.ActorID,
		CommandID:               in.CommandID,
		CommandHash:             cmdHash,
		PayloadJSON:             payloadJSON,
		PayloadHash:             payloadHash,
		EvidenceJSON:            evidenceJSON,
		EvidenceHash:            evidenceHash,
		LawVersion:              LawVersion,
		GuardSetHash:            GuardSetHash(),
		ValidatorBundleHash:     k.Policies.ValidatorBundleHash,
		PreviousEntityEventHash: head.LastEventHash,
		PreviousGlobalEventHash: globalHead,
		CreatedAt:               createdAt,
	}
	if ev.FromState == "" {
		ev.FromState = "None"
	}
	evHash, err := ComputeEventHash(ev)
	if err != nil {
		return nil, err
	}
	ev.EventHash = evHash

	// 12-13. Append atomically.
	res, err := conn.ExecContext(ctx, `
		INSERT INTO events (
			event_id, entity_type, entity_id, expected_version, version, event_type,
			from_state, to_state, actor_type, actor_id, command_id, command_hash,
			payload_json, payload_hash, evidence_json, evidence_hash, law_version,
			guard_set_hash, validator_bundle_hash, previous_entity_event_hash,
			previous_global_event_hash, event_hash, created_at
		) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		ev.EventID, ev.EntityType, ev.EntityID, ev.ExpectedVersion, ev.Version, ev.EventType,
		ev.FromState, ev.ToState, ev.ActorType, ev.ActorID, ev.CommandID, ev.CommandHash,
		ev.PayloadJSON, ev.PayloadHash, ev.EvidenceJSON, ev.EvidenceHash, ev.LawVersion,
		ev.GuardSetHash, ev.ValidatorBundleHash, ev.PreviousEntityEventHash,
		ev.PreviousGlobalEventHash, ev.EventHash, ev.CreatedAt)
	if err != nil {
		return nil, fmt.Errorf("append event: %w", err)
	}
	seq, _ := res.LastInsertId()
	ev.Sequence = seq
	if _, err := conn.ExecContext(ctx, `INSERT INTO commands (command_id, command_hash, event_id, created_at) VALUES (?,?,?,?)`,
		in.CommandID, cmdHash, ev.EventID, createdAt); err != nil {
		return nil, fmt.Errorf("insert command: %w", err)
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}
	committed = true
	return &ApplyResult{Event: &ev, Idempotent: false}, nil
}

// State returns the projected head for an entity.
func (k *Kernel) State(ctx context.Context, entityType, entityID string) (EntityHead, error) {
	conn, err := k.Ledger.DB.Conn(ctx)
	if err != nil {
		return EntityHead{}, err
	}
	defer conn.Close()
	return k.Ledger.EntityHead(conn, entityType, entityID)
}

// Verify runs full ledger verification.
func (k *Kernel) Verify(ctx context.Context) (VerifyReport, error) {
	return k.Ledger.Verify(ctx)
}

// Facts returns replayed facts for an entity.
func (k *Kernel) Facts(ctx context.Context, entityType, entityID string) (Facts, error) {
	evs, err := k.Ledger.Events(ctx, entityType, entityID)
	if err != nil {
		return Facts{}, err
	}
	return BuildFacts(evs), nil
}

// ParseCommandFile decodes a command JSON file.
func ParseCommandJSON(data []byte) (Command, error) {
	var c Command
	dec := json.NewDecoder(strings.NewReader(string(data)))
	if err := dec.Decode(&c); err != nil {
		return Command{}, err
	}
	return c, nil
}
