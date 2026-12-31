//! # mkdoc-cli
//!
//! The `mkdoc` command-line tool (embedded engine, SQLite-shell style + admin).
//! Subcommands (planned):
//! - `mkdoc init`             create a data directory
//! - `mkdoc shell [--uri]`    interactive MQL REPL (mongosh-like minimal)
//! - `mkdoc exec "<mql>"`     one-shot command
//! - `mkdoc import/export`    JSON/CSV/BSON (extended JSON)
//! - `mkdoc explain "<mql>"`  run EXPLAIN
//! - `mkdoc stats/doctor`     inspect collection/storage/WAL health
//! - `mkdoc backup/restore`   consistent backup dir or single-file snapshot
//! - `mkdoc index ...`        list/create/drop indexes
//! - `mkdoc bench`            built-in microbench (also see `bench/`)
//! - `mkdoc admin ...`        cluster/replica set admin commands (later)
//!
//! TODO(M2): implement with arg parsing (hand-rolled or clap); REPL with command
//! history; output formatting (table/JSON/extended JSON); uses embedded engine API.
#![allow(dead_code, unused_variables, unused_imports)]

pub mod repl;
