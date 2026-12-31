package index

// TTLSweeper deletes documents ExpireAfterSecs after a date field.
//
// TODO(M3): periodic task (e.g. every 60s, configurable) scans the TTL index
// range (expiry <= now), batch-deletes expired docs through the normal delete
// path so change streams/oplog/indexes stay consistent; distributed coordination
// (only the primary / shard owner sweeps); metrics (expired docs, sweep time);
// validation (compound indexes cannot be TTL; field must be date).
type TTLSweeper struct {
	IntervalMS uint64
	BatchSize  int
}

// Sweep runs one sweep against the collection TTL index at nowMS, returning the
// number of deleted documents.
func (t *TTLSweeper) Sweep(nowMS int64) (uint64, error) { panic("TODO(M3): TTL sweep") }
