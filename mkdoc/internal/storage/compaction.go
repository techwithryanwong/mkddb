package storage

// Background maintenance: tombstone vacuum, hot file compaction (pack live
// docs), warm block rewrites, optional LSM compaction, index compaction.
//
// TODO(M1): vacuum/compact for the hot tier, coordinated with MVCC GC (respect
// the oldest active snapshot) and slot remapping (slot moves require index
// rebuild/update). All jobs throttled, resumable after restart, with metrics and
// yield points.
// TODO(M10): LSM storage mode: memtable -> SSTable flush, leveled/tiered
// compaction (optional per collection).

// MaintenanceJob enumerates maintenance job kinds.
type MaintenanceJob uint8

const (
	JobVacuumTombstones MaintenanceJob = iota
	JobCompactHot
	JobCompactWarm
	JobCompactIndexes
	JobLSMCompaction
)

// MaintenanceScheduler decides which jobs are due and runs them.
type MaintenanceScheduler struct{}

// RunDue runs due jobs with I/O throttling and snapshot awareness.
func (s *MaintenanceScheduler) RunDue() ([]MaintenanceJob, error) {
	panic("TODO(M1): maintenance scheduler")
}
