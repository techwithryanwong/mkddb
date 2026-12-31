package edge

// CRDT types for conflict-free merges across offline clients and regions.
//
// TODO(M11) implement with deterministic merge (associative, commutative,
// idempotent) and convergence tests under random reordering/duplication:
//   - LWWRegister: (HL timestamp + node id tiebreak, value)
//   - GCounter / PNCounters: per-node counts -> merge = max per node; value = sum
//   - ORSet: add/remove with unique tags (observed-remove set)
//   - LWWMap: per-key LWW register
//   - RGAText: sequence CRDT for collaborative text
//   - merge(docA, docB, schema) -> resolved doc; schema maps field paths to CRDT
//     types; custom resolvers (WASM UDF) for arbitrary merge rules
//
// Integration: server-side per-field conflict resolution in cross-region
// replication (M8) reuses these types; the sync protocol carries version vectors.

// VersionVector maps nodeID -> logical counter.
type VersionVector struct {
	Clocks map[uint64]uint64
}

// Merge merges other into v (pointwise max).
func (v *VersionVector) Merge(other VersionVector) { panic("TODO(M11): version vector merge") }

// LWWRegister is a last-writer-wins register.
type LWWRegister struct {
	TS      uint64 // hybrid logical clock wall ms
	Logical uint32
	Node    uint64
	Value   []byte
}

// Merge returns the deterministic winner by (TS, Logical, Node).
func (r LWWRegister) Merge(other LWWRegister) LWWRegister { panic("TODO(M11): LWW merge") }
