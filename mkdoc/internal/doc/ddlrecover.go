package doc

// DDL crash recovery and orphan data GC (task M2-17, audit G13).
// The DDL WAL record is the source of truth; startup reconciles catalog,
// per-collection manifests (epoch/collection ID), directory tree, and temp
// manifests, completing or rolling back create/drop/rename/collMod.
// TODO(M2-17): implement ReconcileDDL and call it from catalog/engine open.
type DDLCrashRecoveryReport struct {
	Completed      int
	RolledBack     int
	OrphansRemoved int
}

// ReconcileDDL reconciles catalog/WAL/temp files and orphan collection dirs.
func ReconcileDDL(dataDir string) (DDLCrashRecoveryReport, error) {
	panic("TODO(M2-17): reconcile DDL after crash")
}
