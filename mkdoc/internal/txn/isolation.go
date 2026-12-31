package txn

// IsolationLevel is the transaction isolation level.
type IsolationLevel uint8

const (
	// IsolationSnapshot is snapshot isolation (default): consistent snapshot,
	// write-write conflicts abort.
	IsolationSnapshot IsolationLevel = iota
	// IsolationSerializable is SSI: read-set/predicate validation preventing
	// write skew. TODO(M7): design (predicate locks or read-set validation).
	IsolationSerializable
	// IsolationReadCommitted refreshes the snapshot per statement (compat only,
	// low priority).
	IsolationReadCommitted
)
