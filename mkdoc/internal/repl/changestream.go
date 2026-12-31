package repl

// Change streams: tailable cursors over the oplog with optional pipeline.
//
// Stages supported: `$changeStream` (options: fullDocument, fullDocumentBeforeChange,
// resumeAfter, startAfter, startAtOperationTime, showExpandedEvents), plus regular
// aggregation stages applied to change events.
//
// TODO(M8):
//   - event shape: {_id: resumeToken, operationType: "insert"|"update"|"delete"|
//     "replace"|"invalidate", clusterTime, ns: {db, coll}, documentKey,
//     fullDocument, fullDocumentBeforeChange, updateDescription: {updatedFields,
//     removedFields, truncatedArrays}, lsid, txnNumber}
//   - awaitData blocking with timeout: wait for new oplog entries (channel/condvar)
//   - resume semantics: resumeAfter (exclusive), startAfter (inclusive for
//     invalidate), startAtOperationTime; resume on primary change using the token
//   - backpressure: per-cursor bounded queue; a slow consumer does not block the oplog

// ChangeStreamOptions configures a change stream.
type ChangeStreamOptions struct {
	ResumeAfter              []byte
	StartAfter               []byte
	StartAtOperationTime     *uint64
	FullDocument             string
	FullDocumentBeforeChange string
	MaxAwaitTimeMS           uint64
}

// ChangeStream is an open change stream cursor.
type ChangeStream struct {
	Options ChangeStreamOptions
}

// OpenChangeStream opens a stream at a resume point.
func OpenChangeStream(opts ChangeStreamOptions) (*ChangeStream, error) {
	panic("TODO(M8): open change stream")
}

// NextEvent returns the next event (blocking up to MaxAwaitTimeMS); ok=false
// when the await timed out without an event.
func (c *ChangeStream) NextEvent() (event []byte, ok bool, err error) {
	panic("TODO(M8): poll/long-poll oplog")
}
