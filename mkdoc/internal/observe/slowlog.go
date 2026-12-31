package observe

// SlowQueryEntry is one recorded slow query.
type SlowQueryEntry struct {
	ShapeHash    uint64
	Namespace    string
	DurationMS   uint64
	RowsExamined uint64
	RowsReturned uint64
	PlanSummary  string
}

// SlowLog is a ring buffer of slow queries.
//
// TODO(M12):
//   - ring buffer of recent slow queries (shape hash, remote, namespace, duration,
//     rows examined, keys examined, plan summary, error, timestamp)
//   - configurable threshold (slowms) and sample rate (sampleRate), per-DB
//   - profiler levels (off/slow/all) with a capped system.profile collection
//   - aggregation of query shapes: count, mean/p99 latency, rows examined per row
//     returned (index advisor input)
type SlowLog struct {
	ThresholdMS uint64
	Entries     []SlowQueryEntry
}

// Record records an entry if it is above the threshold / sampled.
func (s *SlowLog) Record(entry SlowQueryEntry) {
	if entry.DurationMS >= s.ThresholdMS {
		s.Entries = append(s.Entries, entry)
	}
}
