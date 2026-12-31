package edge

// CRDT types for conflict-free merges across offline clients and regions.
//
// TODO(M11) implement with deterministic merge (associative, commutative,
// idempotent) and convergence property tests under random reordering/duplication:
//   - LWWRegister: (HL timestamp + node id tiebreak, value)
//   - GCounter / PNCounter: per-node counts -> merge = max per node; value = sum
//   - ORSet: add/remove with unique tags (observed-remove set)
//   - LWWMap: per-key LWW register
//   - RGAText: sequence CRDT for collaborative text
//   - merge(docA, docB, schema) -> resolved doc; schema maps field paths to CRDT
//     types; custom resolvers (WASM UDF) for arbitrary merge rules
//
// Integration: server-side per-field conflict resolution in cross-region
// replication (M8) and offline sync (M11, docs/OFFLINE_SYNC.md §7) reuses these
// types; the sync protocol carries version vectors / HLC timestamps.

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

// GCounter is a grow-only counter (merge = pointwise max; value = sum).
type GCounter struct {
	Counts map[uint64]uint64
}

// Merge merges other into g. TODO(M11): implement.
func (g *GCounter) Merge(other GCounter) { panic("TODO(M11): GCounter merge") }

// PNCounter is a positive-negative counter (per-node inc/dec counts).
type PNCounter struct {
	Pos map[uint64]uint64
	Neg map[uint64]uint64
}

// Increment records +1 by node. TODO(M11): implement.
func (c *PNCounter) Increment(node uint64) { panic("TODO(M11): PNCounter increment") }

// Decrement records -1 by node. TODO(M11): implement.
func (c *PNCounter) Decrement(node uint64) { panic("TODO(M11): PNCounter decrement") }

// Merge merges other into c (pointwise max on both halves). TODO(M11).
func (c *PNCounter) Merge(other PNCounter) { panic("TODO(M11): PNCounter merge") }

// ORSet is an observed-remove set; add/remove carry unique per-node tags.
type ORSet struct {
	AddTags map[string]map[uint64]struct{} // element -> node tag set
	RemTags map[string]map[uint64]struct{} // observed tags to remove
}

// Add adds element with node's tag. TODO(M11): implement.
func (s *ORSet) Add(element string, node uint64) { panic("TODO(M11): ORSet add") }

// Remove removes element observing the given tags. TODO(M11): implement.
func (s *ORSet) Remove(element string, observed map[uint64]struct{}) {
	panic("TODO(M11): ORSet remove")
}

// Merge merges other into s. TODO(M11): implement.
func (s *ORSet) Merge(other ORSet) { panic("TODO(M11): ORSet merge") }

// LWWMap is a map of per-key LWW registers.
type LWWMap struct {
	Entries map[string]LWWRegister
}

// Merge merges other into m per key. TODO(M11): implement.
func (m *LWWMap) Merge(other LWWMap) { panic("TODO(M11): LWWMap merge") }

// TextOp is one RGA text operation (insert after ParentID with a unique ID).
type TextOp struct {
	ID       string
	ParentID string
	Node     uint64
	Char     rune
}

// RGAText is a replicated growable array for collaborative text.
type RGAText struct {
	Ops []TextOp
}

// Merge merges other into t (deterministic order by ID/ParentID). TODO(M11).
func (t *RGAText) Merge(other RGAText) { panic("TODO(M11): RGAText merge") }
