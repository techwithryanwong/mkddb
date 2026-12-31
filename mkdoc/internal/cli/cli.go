// Package cli implements the `mkdoc` command-line tool (embedded engine,
// SQLite-shell style + admin). Subcommands (planned):
//
//	init             create a data directory
//	shell [--uri]    interactive MQL REPL (minimal mongosh-like)
//	exec "<mql>"     one-shot command
//	import/export    JSON/CSV/BSON (extended JSON)
//	explain "<mql>"  run EXPLAIN
//	stats/doctor     inspect collection/storage/WAL health
//	backup/restore   consistent backup dir or single-file snapshot
//	index ...        list/create/drop indexes
//	bench            built-in microbench (also see mkdoc/bench/)
//	admin ...        cluster/replica set admin commands (later)
//
// TODO(M2): implement with the standard flag package (or a small subcommand
// dispatcher); REPL with history; output formatting (table/JSON/extended JSON);
// uses the embedded engine API (internal/edge or internal/doc + storage).
package cli

// CLI command reference, config/flags and limits catalog: docs/OPERATIONS.md.
