package cli

// RunREPL runs an interactive MQL REPL (minimal mongosh-like experience).
//
// TODO(M2): read lines (bufio.Scanner or readline-style with a simple in-memory
// history), parse `db.collection.find({...})`, `db.collection.insertOne({...})`,
// `db.collection.aggregate([...])`, `show dbs/collections`, `use db`, `exit`;
// accumulate multiline input until braces/brackets balance; pretty-print JSON
// results; Ctrl-C cancels current input.
func RunREPL(dataDir string) error { panic("TODO(M2): REPL loop") }
