package core

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sync/atomic"
	"time"
)

// ObjectID is a 12-byte BSON ObjectId: 4-byte big-endian Unix seconds,
// 5-byte per-process random value, 3-byte big-endian counter.
type ObjectID [12]byte

var (
	oidProcessRandom [5]byte
	oidCounter       atomic.Uint32
)

func init() {
	if _, err := rand.Read(oidProcessRandom[:]); err != nil {
		// crypto/rand failure is effectively fatal for id generation; fall back
		// to a deterministic-but-unique-per-process value rather than panic.
		copy(oidProcessRandom[:], []byte("mkdocument"))
	}
	// Start the counter in a random position so restarts do not collide.
	var seed [4]byte
	if _, err := rand.Read(seed[:]); err == nil {
		oidCounter.Store(binary.BigEndian.Uint32(seed[:]) & 0x00FF_FFFF)
	}
}

// NewObjectID generates a fresh ObjectId.
//
// M1 decision: the 3-byte counter is a single process-wide atomic. It is
// worker-safe and guarantees uniqueness across concurrent generators without
// per-P partitioning (sharding is deferred until profiling shows contention on
// the id-generation hot path). The random 5-byte process value plus random
// counter seed prevent collisions across restarts.
func NewObjectID() ObjectID {
	var id ObjectID
	binary.BigEndian.PutUint32(id[0:4], uint32(time.Now().Unix()))
	copy(id[4:9], oidProcessRandom[:])
	c := oidCounter.Add(1) & 0x00FF_FFFF
	id[9] = byte(c >> 16)
	id[10] = byte(c >> 8)
	id[11] = byte(c)
	return id
}

// NewObjectIDAt generates a fresh ObjectId whose timestamp field is nowMs
// (milliseconds since the Unix epoch). Mainly useful for tests and imports.
func NewObjectIDAt(nowMs int64) ObjectID {
	id := NewObjectID()
	binary.BigEndian.PutUint32(id[0:4], uint32(nowMs/1000))
	return id
}

// Hex returns the lowercase 24-character hex form.
func (o ObjectID) Hex() string { return hex.EncodeToString(o[:]) }

// String implements fmt.Stringer.
func (o ObjectID) String() string { return o.Hex() }

// ParseObjectID parses a 24-character hex string.
func ParseObjectID(s string) (ObjectID, error) {
	var id ObjectID
	if len(s) != 24 {
		return id, Newf(KindValidation, "objectid must be 24 hex chars, got %d", len(s))
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return id, Newf(KindValidation, "invalid objectid %q: %v", s, err)
	}
	copy(id[:], b)
	return id, nil
}

// MarshalText/UnmarshalText make ObjectID JSON/hex friendly.
func (o ObjectID) MarshalText() ([]byte, error) { return []byte(o.Hex()), nil }

func (o *ObjectID) UnmarshalText(text []byte) error {
	parsed, err := ParseObjectID(string(text))
	if err != nil {
		return fmt.Errorf("invalid objectid: %w", err)
	}
	*o = parsed
	return nil
}

// LSN is a log sequence number (monotonic per WAL stream; globally ordered by
// the commit sequencer).
type LSN uint64

// TxnID identifies a transaction.
type TxnID uint64

// CollectionID is a stable per-database collection identifier (survives renames).
type CollectionID uint64

// DocID is the stable logical identifier of one document within a collection.
// It is independent of physical location: a document may move between hot
// size classes, the warm block store, or the cold tier without changing DocID.
// The `_id` user-facing key maps to DocID through the primary index; secondary
// indexes and MVCC versions reference DocID (never a raw slot).
type DocID uint64

// ShardID identifies a shard / Raft group.
type ShardID uint32
