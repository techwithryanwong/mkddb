package repl

// Cross-region async replication and global tables with per-field conflict
// resolution strategies: LWW (default), max/min, merge, custom resolver (WASM in
// M11), CRDT types (counters, OR-set, LWW-map), causal consistency tokens.
//
// TODO(M8/M11):
//   - region topology: local primary + remote replicas, async apply with lag tracking
//   - conflict detection: version vectors / HLC + origin region on each write
//   - per-collection policy config; deterministic tie-break for LWW
//   - causal consistency: client carries a token (map region->clock); reads wait
//     until the region has applied at least that clock
//   - anti-entropy/repair: merkle/hash ranges to detect divergence and repair

// ConflictPolicy selects a conflict resolution strategy.
type ConflictPolicy uint8

const (
	ConflictLWW ConflictPolicy = iota
	ConflictMax
	ConflictMin
	ConflictMergeMap
	ConflictCustom
)

// GlobalTable resolves conflicting versions.
type GlobalTable struct{}

// Resolve resolves a conflict between local and remote versions.
func (g *GlobalTable) Resolve(policy ConflictPolicy, local, remote []byte) ([]byte, error) {
	panic("TODO(M8): conflict resolution")
}
