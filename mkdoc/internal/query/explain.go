package query

import (
	"fmt"
	"strings"
)

// ExplainNode is one node of an explain tree.
//
// Explain output: text, JSON (Mongo-compatible-ish), tree view; optimizer trace
// with considered alternatives and cost numbers; index bounds; rejected plans.
// Plan stability: users can pin a plan hash or provide hints.
//
// TODO(M4): serialize to text/JSON; add query profile counters (rows examined,
// keys examined, time per stage) from actual execution.
type ExplainNode struct {
	Operator      string
	EstimatedRows float64
	ActualRows    uint64
	Cost          float64
	Details       map[string]string
	Children      []ExplainNode
}

// RenderText renders an explain tree as indented text.
func RenderText(root *ExplainNode) string {
	var b strings.Builder
	var walk func(n *ExplainNode, depth int)
	walk = func(n *ExplainNode, depth int) {
		fmt.Fprintf(&b, "%s%s (est rows %.0f, cost %.1f)\n", strings.Repeat("  ", depth), n.Operator, n.EstimatedRows, n.Cost)
		for _, c := range n.Children {
			walk(&c, depth+1)
		}
	}
	walk(root, 0)
	return b.String()
}
