-- 001_events.sql — canonical append-only ledger schema (methodology §6.2 + §6.6)
-- PRAGMAs (journal_mode=WAL, foreign_keys=ON, busy_timeout) are set by ledger.Open.

CREATE TABLE IF NOT EXISTS events (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,

    event_id TEXT NOT NULL UNIQUE,
    entity_type TEXT NOT NULL,
    entity_id TEXT NOT NULL,

    expected_version INTEGER NOT NULL,
    version INTEGER NOT NULL,

    event_type TEXT NOT NULL,
    from_state TEXT NOT NULL,
    to_state TEXT NOT NULL,

    actor_type TEXT NOT NULL,
    actor_id TEXT NOT NULL,

    command_id TEXT NOT NULL,
    command_hash TEXT NOT NULL,

    payload_json TEXT NOT NULL,
    payload_hash TEXT NOT NULL,

    evidence_json TEXT NOT NULL,
    evidence_hash TEXT NOT NULL,

    law_version TEXT NOT NULL,
    guard_set_hash TEXT NOT NULL,
    validator_bundle_hash TEXT NOT NULL,

    previous_entity_event_hash TEXT NOT NULL,
    previous_global_event_hash TEXT NOT NULL,
    event_hash TEXT NOT NULL,

    created_at TEXT NOT NULL,

    UNIQUE(entity_id, version)
);

CREATE TABLE IF NOT EXISTS commands (
    command_id TEXT PRIMARY KEY,
    command_hash TEXT NOT NULL,
    event_id TEXT,
    created_at TEXT NOT NULL
);

CREATE TRIGGER IF NOT EXISTS events_no_update
BEFORE UPDATE ON events
BEGIN
    SELECT RAISE(ABORT, 'events table is append-only');
END;

CREATE TRIGGER IF NOT EXISTS events_no_delete
BEFORE DELETE ON events
BEGIN
    SELECT RAISE(ABORT, 'events table is append-only');
END;

-- Separate diagnostic log for rejected proposals (§6.6). Never canonical state.
CREATE TABLE IF NOT EXISTS rejected_proposals (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    proposal_id TEXT NOT NULL,
    entity_type TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    base_event_hash TEXT NOT NULL,
    proposal_hash TEXT NOT NULL,
    actor_type TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    proposal_type TEXT NOT NULL,
    rejection_reason TEXT NOT NULL,
    validator_results TEXT NOT NULL,
    created_at TEXT NOT NULL
);
