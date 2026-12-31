package query

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// TraversalSpec configures a graph traversal ($graphLookup / TRAVERSE).
//
// Graph traversal over documents: edges are documents in an edge collection
// (or self-referencing parent/children fields), traversed with index-backed
// expansion, with cycle detection, depth limits, and breadth/depth-first modes.
//
// TODO(M6/M4): $graphLookup (from, startWith, connectFromField, connectToField,
// as, maxDepth, depthField, restrictSearchWithMatch); multi-hop shortest path
// later; ensure visited-set memory bounds.
type TraversalSpec struct {
	Collection   string
	StartField   string
	ConnectField string
	MaxDepth     uint32
}

// Traverse runs a graph traversal.
func Traverse(spec TraversalSpec) ([]core.Document, error) { panic("TODO(M6): graph traversal") }
