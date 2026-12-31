// Package edge implements edge / embedded / offline-first capabilities with the
// SAME engine:
//
//   - embedded.go: open a local data directory in-process (no server); single-file
//     snapshot mode; in-memory mode; WASM target scaffolding
//   - crdt.go: conflict-free replicated data types (LWW-register, G/PN-counter,
//     OR-set, LWW-map, RGA text) for deterministic merges
//   - sync.go: bidirectional sync protocol (scopes, change feed, delta batches,
//     checkpoints/resume, compression, auth) with server reconciliation
//   - offline.go: offline mutation queue, idempotency keys, retry/backoff, resume
//   - wasm.go: WASM UDF/trigger/validator runtime (wazero), sandbox, fuel/memory
//     limits, host functions, hot reload
//
// Recommended M11 order: embedded API + sync (LWW) -> CRDT types -> WASM UDFs.
//
// Planned deps: github.com/tetratelabs/wazero (pure-Go WASM runtime, no cgo),
// tinygo/WASM targets for UDF authors.
package edge
