package world

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

// EventSchemaVersion is included in canonical event hashes.
const EventSchemaVersion = "world-event-v1"

// GenesisHash is the previous hash value for a new chain head.
var GenesisHash = strings.Repeat("0", 64)

// Command is the input to Kernel.Apply (methodology §9.2).
type Command struct {
	CommandID       string          `json:"command_id"`
	EntityType      string          `json:"entity_type"`
	EntityID        string          `json:"entity_id"`
	ExpectedVersion int64           `json:"expected_version"`
	BaseEventHash   string          `json:"base_event_hash"`
	EventType       string          `json:"event_type"`
	ActorType       string          `json:"actor_type"`
	ActorID         string          `json:"actor_id"`
	LawVersion      string          `json:"law_version,omitempty"`
	Payload         json.RawMessage `json:"payload"`
	EvidenceRefs    []string        `json:"evidence_refs"`
	IdempotencyKey  string          `json:"idempotency_key"`
	Signature       string          `json:"signature,omitempty"`
}

// commandHashPayload fixes field order for command hashing (signature excluded:
// identity authentication is asserted in this local playground).
type commandHashPayload struct {
	CommandID       string          `json:"command_id"`
	EntityType      string          `json:"entity_type"`
	EntityID        string          `json:"entity_id"`
	ExpectedVersion int64           `json:"expected_version"`
	BaseEventHash   string          `json:"base_event_hash"`
	EventType       string          `json:"event_type"`
	ActorType       string          `json:"actor_type"`
	ActorID         string          `json:"actor_id"`
	LawVersion      string          `json:"law_version,omitempty"`
	Payload         json.RawMessage `json:"payload"`
	EvidenceRefs    []string        `json:"evidence_refs"`
	IdempotencyKey  string          `json:"idempotency_key"`
}

// Normalize compacts payload JSON and validates required command identity fields.
func (c *Command) Normalize() error {
	if c.CommandID == "" {
		return fmt.Errorf("command_id is required")
	}
	if c.EntityType == "" || c.EntityID == "" {
		return fmt.Errorf("entity_type and entity_id are required")
	}
	if c.EventType == "" {
		return fmt.Errorf("event_type is required")
	}
	if !strings.HasPrefix(c.ActorID, c.ActorType+":") {
		return fmt.Errorf("actor_id %q does not match actor_type %q", c.ActorID, c.ActorType)
	}
	if len(c.Payload) == 0 {
		c.Payload = json.RawMessage(`{}`)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, c.Payload); err != nil {
		return fmt.Errorf("payload is not valid JSON: %w", err)
	}
	c.Payload = append(json.RawMessage(nil), compact.Bytes()...)
	if c.BaseEventHash == "" {
		c.BaseEventHash = GenesisHash
	}
	return nil
}

// CommandHash computes the canonical command hash.
func (c Command) CommandHash() (string, error) {
	p := commandHashPayload{
		CommandID:       c.CommandID,
		EntityType:      c.EntityType,
		EntityID:        c.EntityID,
		ExpectedVersion: c.ExpectedVersion,
		BaseEventHash:   c.BaseEventHash,
		EventType:       c.EventType,
		ActorType:       c.ActorType,
		ActorID:         c.ActorID,
		LawVersion:      c.LawVersion,
		Payload:         c.Payload,
		EvidenceRefs:    c.EvidenceRefs,
		IdempotencyKey:  c.IdempotencyKey,
	}
	b, err := CanonicalMarshal(p)
	if err != nil {
		return "", err
	}
	return HashBytes(b), nil
}

// Event is one canonical accepted transition (methodology §6.2).
type Event struct {
	Sequence                int64  `json:"sequence"`
	EventID                 string `json:"event_id"`
	EntityType              string `json:"entity_type"`
	EntityID                string `json:"entity_id"`
	ExpectedVersion         int64  `json:"expected_version"`
	Version                 int64  `json:"version"`
	EventType               string `json:"event_type"`
	FromState               string `json:"from_state"`
	ToState                 string `json:"to_state"`
	ActorType               string `json:"actor_type"`
	ActorID                 string `json:"actor_id"`
	CommandID               string `json:"command_id"`
	CommandHash             string `json:"command_hash"`
	PayloadJSON             string `json:"payload_json"`
	PayloadHash             string `json:"payload_hash"`
	EvidenceJSON            string `json:"evidence_json"`
	EvidenceHash            string `json:"evidence_hash"`
	LawVersion              string `json:"law_version"`
	GuardSetHash            string `json:"guard_set_hash"`
	ValidatorBundleHash     string `json:"validator_bundle_hash"`
	PreviousEntityEventHash string `json:"previous_entity_event_hash"`
	PreviousGlobalEventHash string `json:"previous_global_event_hash"`
	EventHash               string `json:"event_hash"`
	CreatedAt               string `json:"created_at"`
}

// eventHashPayload defines the fixed field order and schema version for hashing.
type eventHashPayload struct {
	SchemaVersion           string `json:"schema_version"`
	EventID                 string `json:"event_id"`
	EntityType              string `json:"entity_type"`
	EntityID                string `json:"entity_id"`
	ExpectedVersion         int64  `json:"expected_version"`
	Version                 int64  `json:"version"`
	EventType               string `json:"event_type"`
	FromState               string `json:"from_state"`
	ToState                 string `json:"to_state"`
	ActorType               string `json:"actor_type"`
	ActorID                 string `json:"actor_id"`
	CommandID               string `json:"command_id"`
	CommandHash             string `json:"command_hash"`
	PayloadJSON             string `json:"payload_json"`
	PayloadHash             string `json:"payload_hash"`
	EvidenceJSON            string `json:"evidence_json"`
	EvidenceHash            string `json:"evidence_hash"`
	LawVersion              string `json:"law_version"`
	GuardSetHash            string `json:"guard_set_hash"`
	ValidatorBundleHash     string `json:"validator_bundle_hash"`
	PreviousEntityEventHash string `json:"previous_entity_event_hash"`
	PreviousGlobalEventHash string `json:"previous_global_event_hash"`
	CreatedAt               string `json:"created_at"`
}

// ComputeEventHash computes the canonical event hash per methodology §6.3.
// event_hash = sha256("world-event-v1\n" || canonical_json(fields in fixed order))
func ComputeEventHash(e Event) (string, error) {
	p := eventHashPayload{
		SchemaVersion:           EventSchemaVersion,
		EventID:                 e.EventID,
		EntityType:              e.EntityType,
		EntityID:                e.EntityID,
		ExpectedVersion:         e.ExpectedVersion,
		Version:                 e.Version,
		EventType:               e.EventType,
		FromState:               e.FromState,
		ToState:                 e.ToState,
		ActorType:               e.ActorType,
		ActorID:                 e.ActorID,
		CommandID:               e.CommandID,
		CommandHash:             e.CommandHash,
		PayloadJSON:             e.PayloadJSON,
		PayloadHash:             e.PayloadHash,
		EvidenceJSON:            e.EvidenceJSON,
		EvidenceHash:            e.EvidenceHash,
		LawVersion:              e.LawVersion,
		GuardSetHash:            e.GuardSetHash,
		ValidatorBundleHash:     e.ValidatorBundleHash,
		PreviousEntityEventHash: e.PreviousEntityEventHash,
		PreviousGlobalEventHash: e.PreviousGlobalEventHash,
		CreatedAt:               e.CreatedAt,
	}
	b, err := CanonicalMarshal(p)
	if err != nil {
		return "", err
	}
	input := append([]byte(EventSchemaVersion+"\n"), b...)
	sum := sha256.Sum256(input)
	return hex.EncodeToString(sum[:]), nil
}

// CanonicalMarshal serializes structs with fixed field order, UTF-8, no
// insignificant whitespace and no HTML escaping. Trailing newline is removed.
func CanonicalMarshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// HashBytes returns lowercase hex sha256.
func HashBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// HashString returns sha256:<hex> for a string.
func HashString(s string) string { return "sha256:" + HashBytes([]byte(s)) }

// IsHexHash checks lowercase/uppercase hex length bounds.
func IsHexHash(s string, minLen, maxLen int) bool {
	if len(s) < minLen || len(s) > maxLen {
		return false
	}
	for _, c := range s {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}
