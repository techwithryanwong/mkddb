package doc

import (
	"sort"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// SecondaryKeyField describes one key field of a secondary index in order.
type SecondaryKeyField struct {
	Path string
	Desc bool
}

// SecondaryIndexInfo is the planner-facing description of a secondary index.
type SecondaryIndexInfo struct {
	Name          string
	Keys          []SecondaryKeyField
	Unique        bool
	Kind          string
	PartialFilter string
}

// SecondaryDocRef is an index entry pointing at a document version.
type SecondaryDocRef struct {
	DocID   core.DocID
	Version uint64
}

// SecondaryIndexReader is implemented by the server's index manager adapter to
// allow CollectionHandle.Find to satisfy predicates from secondary indexes
// instead of scanning the entire collection.
type SecondaryIndexReader interface {
	SecondaryIndexes() []SecondaryIndexInfo
	// SecondaryLookupEq performs an exact lookup on a full key tuple.
	SecondaryLookupEq(name string, values []core.Value) ([]SecondaryDocRef, error)
	// SecondaryLookupRange performs an inclusive range scan between two full
	// key tuples. Residual filtering handles strict bound endpoints.
	SecondaryLookupRange(name string, lo, hi []core.Value) ([]SecondaryDocRef, error)
	// SecondaryTextSearch returns up to limit BM25-ranked document refs for a $text query.
	SecondaryTextSearch(query string, limit int) ([]SecondaryDocRef, error)
}

// secondaryPred is one top-level conjunctive condition extracted from a filter.
type secondaryPred struct {
	Path   string
	Eq     []core.Value // equality values ($eq or scalar; $in expands to many)
	Range  bool
	Low    core.Value
	High   core.Value
	HasLow bool
	HasHigh bool
}

// extractFieldPredicates pulls top-level conjunctive predicates from a decoded
// MQL filter document. Complex operators ($or, $regex, $ne, ...) are ignored;
// the residual filter always re-checks every predicate.
func extractFieldPredicates(d core.Document) map[string]*secondaryPred {
	out := map[string]*secondaryPred{}
	var walk func(doc core.Document)
	walk = func(doc core.Document) {
		for _, f := range doc {
			if f.Key == "$and" && f.Value.Kind == core.KindArray {
				for _, v := range f.Value.Array {
					if v.Kind == core.KindDocument {
						walk(v.Doc)
					}
				}
				continue
			}
			if len(f.Key) > 0 && f.Key[0] == '$' {
				continue
			}
			p := out[f.Key]
			if p == nil {
				p = &secondaryPred{Path: f.Key}
				out[f.Key] = p
			}
			v := f.Value
			if v.Kind == core.KindDocument && isOperatorDoc(v.Doc) {
				for _, op := range v.Doc {
					switch op.Key {
					case "$eq":
						p.Eq = append(p.Eq, op.Value)
					case "$in":
						if op.Value.Kind == core.KindArray {
							p.Eq = append(p.Eq, op.Value.Array...)
						}
					case "$gt", "$gte":
						if !p.HasLow || core.CompareBSON(op.Value, p.Low) > 0 {
							p.Low, p.HasLow, p.Range = op.Value, true, true
						}
					case "$lt", "$lte":
						if !p.HasHigh || core.CompareBSON(op.Value, p.High) < 0 {
							p.High, p.HasHigh, p.Range = op.Value, true, true
						}
					}
				}
			} else if v.Kind != core.KindDocument && v.Kind != core.KindArray {
				p.Eq = append(p.Eq, v)
			}
		}
	}
	walk(d)
	return out
}

func isOperatorDoc(d core.Document) bool {
	for _, f := range d {
		if len(f.Key) > 0 && f.Key[0] == '$' {
			return true
		}
	}
	return false
}

// textSearchQuery extracts the $search string from a top-level $text predicate.
func textSearchQuery(d core.Document) (string, bool) {
	for _, f := range d {
		if f.Key == "$text" && f.Value.Kind == core.KindDocument {
			for _, op := range f.Value.Doc {
				if op.Key == "$search" && op.Value.Kind == core.KindString {
					return op.Value.Str, true
				}
			}
		}
	}
	return "", false
}

// secondaryPlan picks the best usable secondary index for preds.
type secondaryPlan struct {
	Index       SecondaryIndexInfo
	EqPrefix    int
	Constrained int
	Values      []core.Value // full exact tuple
	Range       bool
	Lo, Hi      []core.Value
	InValues    [][]core.Value // one full lower-bound tuple per $in branch
}

func chooseSecondaryIndex(indexes []SecondaryIndexInfo, preds map[string]*secondaryPred) *secondaryPlan {
	var best *secondaryPlan
	score := func(s *secondaryPlan) int {
		// Prefer more constrained keys, more equalities, unique indexes, and
		// tighter (non-wildcard) range bounds.
		return s.Constrained*10000 + s.EqPrefix*1000 + boolToInt(s.Index.Unique)*100 - boolToInt(s.Range)*10
	}
	for _, idx := range indexes {
		if idx.Kind == "text" || idx.Kind == "hash" || len(idx.Keys) == 0 {
			continue
		}
		if !partialIndexUsable(idx.PartialFilter, preds) {
			continue
		}
		plan := matchSecondaryIndex(idx, preds)
		if plan == nil {
			continue
		}
		if best == nil || score(plan) > score(best) {
			best = plan
		}
	}
	return best
}

// partialIndexUsable checks simple equality partial filter expressions such as
// {"status": "scheduled"} against the query's equality predicates.
func partialIndexUsable(filter string, preds map[string]*secondaryPred) bool {
	if filter == "" {
		return true
	}
	p, err := ParseFilter(filter)
	if err != nil {
		return false
	}
	// Conservative: require every top-level field in the partial expression to
	// have a single equality predicate matching its literal value.
	doc, err := codec.FromJSON(filter)
	if err != nil {
		return false
	}
	for _, f := range doc {
		cp := preds[f.Key]
		if cp == nil || len(cp.Eq) != 1 || !core.EqualBSON(cp.Eq[0], f.Value) {
			return false
		}
	}
	_ = p
	return true
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// matchSecondaryIndex builds full-tuple inclusive bounds for an ordered index.
// Unconstrained middle keys are filled with MinKey..MaxKey so indexes whose
// leading key is constrained can still serve queries with gaps or ranges on
// later keys (residual filtering removes any false positives).
func matchSecondaryIndex(idx SecondaryIndexInfo, preds map[string]*secondaryPred) *secondaryPlan {
	n := len(idx.Keys)
	lo := make([]core.Value, n)
	hi := make([]core.Value, n)
	eqCount, rangeCount, constrained := 0, 0, 0
	inPos := -1
	for i, k := range idx.Keys {
		p := preds[k.Path]
		lo[i], hi[i] = minKeyValue(), maxKeyValue()
		if p == nil {
			continue
		}
		switch {
		case len(p.Eq) == 1:
			lo[i], hi[i] = p.Eq[0], p.Eq[0]
			eqCount++
			constrained++
		case len(p.Eq) > 1:
			if inPos < 0 {
				inPos = i
				constrained++
			}
		case p.Range && (p.HasLow || p.HasHigh):
			lowV := p.Low
			if !p.HasLow {
				lowV = minKeyValue()
			}
			highV := p.High
			if !p.HasHigh {
				highV = maxKeyValue()
			}
			lo[i], hi[i] = lowV, highV
			rangeCount++
			constrained++
		}
	}
	if constrained == 0 {
		return nil
	}
	if inPos >= 0 {
		branches := make([][]core.Value, 0, len(preds[idx.Keys[inPos].Path].Eq))
		for _, v := range preds[idx.Keys[inPos].Path].Eq {
			loB := append([]core.Value{}, lo...)
			hiB := append([]core.Value{}, hi...)
			loB[inPos], hiB[inPos] = v, v
			branches = append(branches, loB)
			_ = hiB
		}
		return &secondaryPlan{Index: idx, EqPrefix: eqCount, Constrained: constrained, Range: true, Lo: lo, Hi: hi, InValues: branches}
	}
	if eqCount == n {
		return &secondaryPlan{Index: idx, EqPrefix: eqCount, Constrained: constrained, Values: lo}
	}
	return &secondaryPlan{Index: idx, EqPrefix: eqCount, Constrained: constrained, Range: rangeCount > 0, Lo: lo, Hi: hi}
}

func minKeyValue() core.Value {
	return core.Value{Kind: core.KindMinKey}
}

func maxKeyValue() core.Value {
	return core.Value{Kind: core.KindMaxKey}
}

// sortedDocRefs deduplicates refs by DocID and sorts by DocID for deterministic
// cursor ordering.
func dedupDocRefs(refs []SecondaryDocRef) []SecondaryDocRef {
	if len(refs) == 0 {
		return nil
	}
	seen := make(map[core.DocID]struct{}, len(refs))
	out := make([]SecondaryDocRef, 0, len(refs))
	for _, r := range refs {
		if _, ok := seen[r.DocID]; ok {
			continue
		}
		seen[r.DocID] = struct{}{}
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DocID < out[j].DocID })
	return out
}
