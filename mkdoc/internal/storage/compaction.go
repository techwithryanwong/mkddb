package storage

// Background maintenance: tombstone vacuum, hot file compaction (pack live
// docs), warm block rewrites, optional LSM compaction, index compaction.
//
// TODO(M1): vacuum/compact for the hot tier, coordinated with MVCC GC (respect
// the oldest active snapshot). Compaction may move a document to another slot;
// only the DocID->Locator entry changes, so index entries stay valid. All jobs
// are throttled, resumable after restart, with metrics and yield points.
//
// LSM storage mode (memtable -> SSTable, leveled/tiered compaction) is deferred
// to post-v1 (D17): the v1 fixed-width hot tier + warm block store is the only
// supported layout until benchmarks show a need. See docs/DECISIONS.md.

// MaintenanceJob enumerates maintenance job kinds.
type MaintenanceJob uint8

const (
	JobVacuumTombstones MaintenanceJob = iota
	JobCompactHot
	JobCompactWarm
	JobCompactIndexes
	JobCompactHistory
)

// MaintenanceScheduler decides which jobs are due and runs them.
type MaintenanceScheduler struct{}

// RunDue runs due jobs with I/O throttling and snapshot awareness.
func (s *MaintenanceScheduler) RunDue() ([]MaintenanceJob, error) {
	panic("TODO(M1): maintenance scheduler")
}
