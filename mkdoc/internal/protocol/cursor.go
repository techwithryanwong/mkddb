package protocol

// Server-side cursor management: create cursors from query execution (streaming
// batches with backpressure), getMore with batchSize, tailable cursors for change
// streams, timeout/cleanup, killCursors, maxTimeMS.
//
// TODO(M5):
//   - cursor id = random uint64, registry per connection (and per session for
//     transactions); a cursor owns an executor operator/stream handle
//   - batch memory cap; backpressure: prefetch only one batch ahead
//   - idle timeout (default 10 minutes like Mongo, configurable); sweep goroutine
//   - tailable/awaitData cursors for change streams (await new oplog entries)
//   - kill on connection close / session end
type CursorID uint64

// CursorConfig tunes the cursor registry.
type CursorConfig struct {
	DefaultBatchSize uint32
	IdleTimeoutMS    uint64
	MaxOpenCursors   int
}

// DefaultCursorConfig returns defaults.
func DefaultCursorConfig() CursorConfig {
	return CursorConfig{DefaultBatchSize: 101, IdleTimeoutMS: 600_000, MaxOpenCursors: 4096}
}

// CursorRegistry manages open cursors.
type CursorRegistry struct {
	Config CursorConfig
}

// NewCursorRegistry creates a registry.
func NewCursorRegistry(cfg CursorConfig) *CursorRegistry { return &CursorRegistry{Config: cfg} }

// Open registers a new cursor and returns its id.
func (r *CursorRegistry) Open() (CursorID, error) { panic("TODO(M5): open cursor") }

// GetMore fetches the next batch (bounded) or marks the cursor exhausted.
func (r *CursorRegistry) GetMore(id CursorID, batchSize uint32) ([][]byte, error) {
	panic("TODO(M5): getMore batch")
}

// Kill closes a cursor.
func (r *CursorRegistry) Kill(id CursorID) error { panic("TODO(M5): kill cursor") }
