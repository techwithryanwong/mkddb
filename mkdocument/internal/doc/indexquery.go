package doc

import (
	"sort"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// SecondaryKeyField describes one key field of a secondary index in order.
type SecondaryKeyField struct {
	Path string
	Desc bool
}

// SecondaryIndexInfo is the planner-facing description of a secondary index.
type SecondaryIndexInfo struct {
	Name   string
	Keys   []SecondaryKeyField
	Unique bool
	Kind   string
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
	Index     SecondaryIndexInfo
	EqPrefix  int
	Values    []core.Value // full tuple for equality, or eq prefix + bound filler
	Range     bool
	Lo, Hi    []core.Value
	InValues  [][]core.Value // one full tuple per $in branch (when applicable)
}

func chooseSecondaryIndex(indexes []SecondaryIndexInfo, preds map[string]*secondaryPred) *secondaryPlan {
	var best *secondaryPlan
	score := func(s *secondaryPlan) int {
		// Prefer more equality prefix fields, unique indexes, then any range.
		return s.EqPrefix*1000 + boolToInt(s.Index.Unique)*100 + boolToInt(s.Range)
	}
	for _, idx := range indexes {
		if idx.Kind == "text" || len(idx.Keys) == 0 {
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

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func matchSecondaryIndex(idx SecondaryIndexInfo, preds map[string]*secondaryPred) *secondaryPlan {
	eqPrefixValues := make([]core.Value, 0, len(idx.Keys))
	eqCount := 0
	for i, k := range idx.Keys {
		p := preds[k.Path]
		if p == nil {
			break
		}
		if len(p.Eq) == 1 {
			eqPrefixValues = append(eqPrefixValues, p.Eq[0])
			eqCount++
			continue
		}
		if len(p.Eq) > 1 {
			// $in on the current key: expand branches if remaining keys have no predicates.
			restHasPred := false
			for j := i + 1; j < len(idx.Keys); j++ {
				if preds[idx.Keys[j].Path] != nil {
					restHasPred = true
					break
				}
			}
			if !restHasPred {
				branches := make([][]core.Value, 0, len(p.Eq))
				for _, v := range p.Eq {
					tuple := append([]core.Value{}, eqPrefixValues...)
					tuple = append(tuple, v)
					branches = append(branches, tuple)
				}
				return &secondaryPlan{Index: idx, EqPrefix: eqCount, InValues: branches}
			}
		}
		if p.Range && (p.HasLow || p.HasHigh) {
			lo := append([]core.Value{}, eqPrefixValues...)
			hi := append([]core.Value{}, eqPrefixValues...)
			lowV := p.Low
			if !p.HasLow {
				lowV = minKeyValue(idx.Kind)
			}
			highV := p.High
			if !p.HasHigh {
				highV = maxKeyValue(idx.Kind)
			}
			lo = append(lo, lowV)
			hi = append(hi, highV)
			return &secondaryPlan{Index: idx, EqPrefix: eqCount, Range: true, Lo: lo, Hi: hi}
		}
		break
	}
	if eqCount == 0 {
		return nil
	}
	if eqCount == len(idx.Keys) {
		return &secondaryPlan{Index: idx, EqPrefix: eqCount, Values: eqPrefixValues}
	}
	// Ordered indexes support an inclusive prefix range [eqPrefix, MinKey...,
	// eqPrefix, MaxKey...], which avoids a full collection scan for queries
	// constraining only a leading prefix of the index key.
	if idx.Kind == "" || idx.Kind == "btree" || idx.Kind == "multikey" {
		lo := append([]core.Value{}, eqPrefixValues...)
		hi := append([]core.Value{}, eqPrefixValues...)
		for i := eqCount; i < len(idx.Keys); i++ {
			lo = append(lo, minKeyValue(idx.Kind))
			hi = append(hi, maxKeyValue(idx.Kind))
		}
		return &secondaryPlan{Index: idx, EqPrefix: eqCount, Range: true, Lo: lo, Hi: hi}
	}
	return nil
}

func minKeyValue(kind string) core.Value {
	return core.Value{Kind: core.KindMinKey}
}

func maxKeyValue(kind string) core.Value {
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
