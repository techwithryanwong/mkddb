package world

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// Ledger is the append-only SQLite event ledger.
type Ledger struct {
	DB   *sql.DB
	Path string
	Root string
}

// EntityHead is the projected head of one entity.
type EntityHead struct {
	Exists        bool
	State         string
	Version       int64
	LastEventHash string
}

// VerifyReport summarizes a full ledger verification.
type VerifyReport struct {
	Events   int `json:"events"`
	Entities int `json:"entities"`
}

// OpenLedger opens (creating if needed) the SQLite ledger and applies migrations.
func OpenLedger(root, path string) (*Ledger, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	dsn := "file:" + path + "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(ON)&_pragma=synchronous(FULL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(4)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("open ledger: %w", err)
	}
	if _, err := db.ExecContext(ctx, `PRAGMA journal_mode=WAL`); err != nil {
		db.Close()
		return nil, fmt.Errorf("enable WAL: %w", err)
	}
	migSQL, err := os.ReadFile(filepath.Join(root, "migrations", "001_events.sql"))
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("read migration: %w", err)
	}
	if _, err := db.ExecContext(ctx, string(migSQL)); err != nil {
		db.Close()
		return nil, fmt.Errorf("apply migration: %w", err)
	}
	return &Ledger{DB: db, Path: path, Root: root}, nil
}

// Close closes the ledger DB.
func (l *Ledger) Close() error { return l.DB.Close() }

// EntityHead reads the current projected head for an entity using conn.
func (l *Ledger) EntityHead(conn *sql.Conn, entityType, entityID string) (EntityHead, error) {
	var e Event
	err := conn.QueryRowContext(context.Background(), `
		SELECT sequence, event_id, entity_type, entity_id, expected_version, version, event_type,
		       from_state, to_state, actor_type, actor_id, command_id, command_hash,
		       payload_json, payload_hash, evidence_json, evidence_hash, law_version,
		       guard_set_hash, validator_bundle_hash, previous_entity_event_hash,
		       previous_global_event_hash, event_hash, created_at
		FROM events WHERE entity_type=? AND entity_id=? ORDER BY version DESC LIMIT 1`,
		entityType, entityID).Scan(eventScanArgs(&e)...)
	if errors.Is(err, sql.ErrNoRows) {
		return EntityHead{Exists: false, State: "None", Version: 0, LastEventHash: GenesisHash}, nil
	}
	if err != nil {
		return EntityHead{}, err
	}
	return EntityHead{Exists: true, State: e.ToState, Version: e.Version, LastEventHash: e.EventHash}, nil
}

// GlobalHead returns the global chain head or genesis.
func (l *Ledger) GlobalHead(conn *sql.Conn) (string, error) {
	var h string
	err := conn.QueryRowContext(context.Background(), `SELECT event_hash FROM events ORDER BY sequence DESC LIMIT 1`).Scan(&h)
	if errors.Is(err, sql.ErrNoRows) {
		return GenesisHash, nil
	}
	if err != nil {
		return "", err
	}
	return h, nil
}

// LookupCommand checks idempotency state for a command id.
func (l *Ledger) LookupCommand(conn *sql.Conn, commandID string) (hash string, eventID string, found bool, err error) {
	var eid sql.NullString
	err = conn.QueryRowContext(context.Background(), `SELECT command_hash, event_id FROM commands WHERE command_id=?`, commandID).Scan(&hash, &eid)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	return hash, eid.String, true, nil
}

// EventByID loads one event by event_id.
func (l *Ledger) EventByID(ctx context.Context, eventID string) (*Event, error) {
	var e Event
	err := l.DB.QueryRowContext(ctx, `
		SELECT sequence, event_id, entity_type, entity_id, expected_version, version, event_type,
		       from_state, to_state, actor_type, actor_id, command_id, command_hash,
		       payload_json, payload_hash, evidence_json, evidence_hash, law_version,
		       guard_set_hash, validator_bundle_hash, previous_entity_event_hash,
		       previous_global_event_hash, event_hash, created_at
		FROM events WHERE event_id=?`, eventID).Scan(eventScanArgs(&e)...)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

// Events returns accepted events in sequence order, optionally filtered to an entity.
func (l *Ledger) Events(ctx context.Context, entityType, entityID string) ([]Event, error) {
	q := `SELECT sequence, event_id, entity_type, entity_id, expected_version, version, event_type,
	             from_state, to_state, actor_type, actor_id, command_id, command_hash,
	             payload_json, payload_hash, evidence_json, evidence_hash, law_version,
	             guard_set_hash, validator_bundle_hash, previous_entity_event_hash,
	             previous_global_event_hash, event_hash, created_at FROM events`
	var args []any
	if entityType != "" {
		q += ` WHERE entity_type=?`
		args = append(args, entityType)
		if entityID != "" {
			q += ` AND entity_id=?`
			args = append(args, entityID)
		}
	}
	q += ` ORDER BY sequence ASC`
	rows, err := l.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEvents(rows)
}

func scanEvents(rows *sql.Rows) ([]Event, error) {
	var out []Event
	for rows.Next() {
		var e Event
		if err := rows.Scan(eventScanArgs(&e)...); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func eventScanArgs(e *Event) []any {
	return []any{
		&e.Sequence, &e.EventID, &e.EntityType, &e.EntityID, &e.ExpectedVersion, &e.Version,
		&e.EventType, &e.FromState, &e.ToState, &e.ActorType, &e.ActorID, &e.CommandID,
		&e.CommandHash, &e.PayloadJSON, &e.PayloadHash, &e.EvidenceJSON, &e.EvidenceHash,
		&e.LawVersion, &e.GuardSetHash, &e.ValidatorBundleHash, &e.PreviousEntityEventHash,
		&e.PreviousGlobalEventHash, &e.EventHash, &e.CreatedAt,
	}
}

// entityEventsOnConn loads all accepted events for an entity inside a transaction.
func (l *Ledger) entityEventsOnConn(conn *sql.Conn, entityType, entityID string) ([]Event, error) {
	rows, err := conn.QueryContext(context.Background(), `
		SELECT sequence, event_id, entity_type, entity_id, expected_version, version, event_type,
		       from_state, to_state, actor_type, actor_id, command_id, command_hash,
		       payload_json, payload_hash, evidence_json, evidence_hash, law_version,
		       guard_set_hash, validator_bundle_hash, previous_entity_event_hash,
		       previous_global_event_hash, event_hash, created_at
		FROM events WHERE entity_type=? AND entity_id=? ORDER BY version ASC`, entityType, entityID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanEvents(rows)
}

// RecordRejected stores a rejected proposal as diagnostic evidence (never canonical).
func (l *Ledger) RecordRejected(ctx context.Context, p RejectedProposal) error {
	_, err := l.DB.ExecContext(ctx, `
		INSERT INTO rejected_proposals
		(proposal_id, entity_type, entity_id, base_event_hash, proposal_hash, actor_type, actor_id, proposal_type, rejection_reason, validator_results, created_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
		p.ProposalID, p.EntityType, p.EntityID, p.BaseEventHash, p.ProposalHash, p.ActorType, p.ActorID,
		p.ProposalType, p.RejectionReason, p.ValidatorResults, p.CreatedAt)
	return err
}

// RejectedProposal matches methodology §6.6 fields.
type RejectedProposal struct {
	ProposalID       string `json:"proposal_id"`
	EntityType       string `json:"entity_type"`
	EntityID         string `json:"entity_id"`
	BaseEventHash    string `json:"base_event_hash"`
	ProposalHash     string `json:"proposal_hash"`
	ActorType        string `json:"actor_type"`
	ActorID          string `json:"actor_id"`
	ProposalType     string `json:"proposal_type"`
	RejectionReason  string `json:"rejection_reason"`
	ValidatorResults string `json:"validator_results"`
	CreatedAt        string `json:"created_at"`
}

// Verify replays the entire ledger, checking chains, hashes, versions, states,
// law versions, transitions, payload/evidence hashes, and command links.
func (l *Ledger) Verify(ctx context.Context) (VerifyReport, error) {
	events, err := l.Events(ctx, "", "")
	if err != nil {
		return VerifyReport{}, err
	}
	globalHead := GenesisHash
	entityHeads := map[string]string{}
	entityStates := map[string]string{}
	entityVersions := map[string]int64{}
	seenEventIDs := map[string]bool{}

	for i, e := range events {
		if seenEventIDs[e.EventID] {
			return VerifyReport{}, fmt.Errorf("sequence %d: duplicate event_id %s", e.Sequence, e.EventID)
		}
		seenEventIDs[e.EventID] = true
		key := e.EntityType + "|" + e.EntityID
		prevEntity := entityHeads[key]
		if prevEntity == "" {
			prevEntity = GenesisHash
		}
		if e.PreviousGlobalEventHash != globalHead {
			return VerifyReport{}, fmt.Errorf("event %s: global chain mismatch: have %s want %s", e.EventID, e.PreviousGlobalEventHash, globalHead)
		}
		if e.PreviousEntityEventHash != prevEntity {
			return VerifyReport{}, fmt.Errorf("event %s: entity chain mismatch: have %s want %s", e.EventID, e.PreviousEntityEventHash, prevEntity)
		}
		prevVersion := entityVersions[key]
		if e.ExpectedVersion != prevVersion || e.Version != prevVersion+1 {
			return VerifyReport{}, fmt.Errorf("event %s: version mismatch expected_version=%d version=%d prev=%d", e.EventID, e.ExpectedVersion, e.Version, prevVersion)
		}
		curState := entityStates[key]
		if curState == "" {
			curState = "None"
		}
		if e.FromState != curState {
			return VerifyReport{}, fmt.Errorf("event %s: from_state %s != projected state %s", e.EventID, e.FromState, curState)
		}
		if !IsKnownLawVersion(e.LawVersion) {
			return VerifyReport{}, fmt.Errorf("event %s: unknown law_version %s", e.EventID, e.LawVersion)
		}
		t, ok := FindTransition(e.EntityType, e.FromState, e.EventType)
		if !ok {
			return VerifyReport{}, fmt.Errorf("event %s: no legal transition %s: %s -> %s", e.EventID, e.EventType, e.FromState, e.ToState)
		}
		if t.To != e.ToState {
			return VerifyReport{}, fmt.Errorf("event %s: transition target %s != event to_state %s", e.EventID, t.To, e.ToState)
		}
		if !IsKnownEntityType(e.EntityType) {
			return VerifyReport{}, fmt.Errorf("event %s: unknown entity type %s", e.EventID, e.EntityType)
		}
		if !strings.HasPrefix(e.ActorID, e.ActorType+":") {
			return VerifyReport{}, fmt.Errorf("event %s: actor_id %s does not match actor_type %s", e.EventID, e.ActorID, e.ActorType)
		}
		if HashBytes([]byte(e.PayloadJSON)) != e.PayloadHash {
			return VerifyReport{}, fmt.Errorf("event %s: payload hash mismatch", e.EventID)
		}
		if HashBytes([]byte(e.EvidenceJSON)) != e.EvidenceHash {
			return VerifyReport{}, fmt.Errorf("event %s: evidence hash mismatch", e.EventID)
		}
		wantHash, err := ComputeEventHash(e)
		if err != nil {
			return VerifyReport{}, err
		}
		if wantHash != e.EventHash {
			return VerifyReport{}, fmt.Errorf("event %s: event hash mismatch: have %s want %s", e.EventID, e.EventHash, wantHash)
		}
		var cmdHash, cmdEventID sql.NullString
		if err := l.DB.QueryRowContext(ctx, `SELECT command_hash, event_id FROM commands WHERE command_id=?`, e.CommandID).Scan(&cmdHash, &cmdEventID); err != nil {
			return VerifyReport{}, fmt.Errorf("event %s: command row missing: %w", e.EventID, err)
		}
		if cmdHash.String != e.CommandHash || cmdEventID.String != e.EventID {
			return VerifyReport{}, fmt.Errorf("event %s: command binding mismatch", e.EventID)
		}
		entityHeads[key] = e.EventHash
		entityStates[key] = e.ToState
		entityVersions[key] = e.Version
		globalHead = e.EventHash
		_ = i
	}
	return VerifyReport{Events: len(events), Entities: len(entityStates)}, nil
}
