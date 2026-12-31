package doc

// Migration describes an explicit schema upcast rule (rename field, add default,
// drop field, set default — attached to a version step).
type Migration struct {
	FromVersion uint32
	ToVersion   uint32
	// Transform is the registered rule/UDF name (WASM upcasts arrive in M11).
	Transform string
}

// BackfillState tracks a schema backfill job.
//
// Model:
//   - schema_version on the collection manifest (monotonic)
//   - optional per-document `_sv`; each version registers an upcast function
//   - on read: if doc version < current, apply upcasts in memory (read-only)
//   - backfill job: scan old-version docs, upcast, write back (idempotent,
//     resumable); tracked with a cursor + stats; pausable/rollbackable
//   - writes always produce the current version
//
// TODO(M2): ship v1 with explicit migration rules + backfill job; add WASM
// upcasts in M11.
type BackfillState struct {
	Scanned  uint64
	Migrated uint64
	Done     bool
}

// Step runs a bounded step of backfill.
func (b *BackfillState) Step() error { panic("TODO(M2): schema backfill step") }
