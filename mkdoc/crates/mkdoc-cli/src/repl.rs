//! Interactive MQL REPL (minimal mongosh-like experience).
//!
//! TODO(M2): read line, parse `db.collection.find({...})`, `db.collection.insertOne(
//! {...})`, `db.collection.aggregate([...])`, `show dbs/collections`, `use db`,
//! `exit`; pretty-print JSON results; multiline input accumulation until balanced
//! braces/brackets; persistent history file; Ctrl-C cancels current input.

use mkdoc_core::Result;

pub fn run_repl(_data_dir: &std::path::Path) -> Result<()> {
    todo!("M2: REPL loop")
}
