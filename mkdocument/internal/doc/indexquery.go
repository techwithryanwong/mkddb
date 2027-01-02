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
	Sparse        bool
	Kind          string
	PartialFilter string
}

// SecondaryDocRef is an index entry pointing at a document version.
type SecondaryDocRef struct {
	DocID   core.DocID
	Version uint64
}

// SecondaryDocEntry is an index entry together with its decoded key values
// (aligned with the index's key field order). Callers use the key values to
// discard entries that cannot satisfy indexed predicates before fetching the
// full document.
type SecondaryDocEntry struct {
	DocID   core.DocID
	Version uint64
	Key     []core.Value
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

// SecondaryEntryReader is an optional extension of SecondaryIndexReader that// SecondaryKeyConstraint is a predicate bound on one index key field. The
// server adapter uses it to discard non-matching index entries from their raw
// encoded bytes before decoding keys or fetching documents.
type SecondaryKeyConstraint struct {
	Field           int
	Eq              []core.Value
	Range           bool
	Low, High       core.Value
	HasLow, HasHigh bool
	LowStrict       bool
	HighStrict      bool
}

// ConstrainedEntryReader extends SecondaryEntryReader with pre-decoding key
// predicate filtering.
// FullIndexScanner scans every visible entry of a named index without
// fetching documents.
type FullIndexScanner interface {
	SecondaryScanAllEntries(name string, snapshot uint64) ([]SecondaryDocEntry, error)
}

// DistinctIndexReader returns the distinct values of one index key field
// without materializing document entries.
type DistinctIndexReader interface {
	DistinctIndexValues(name string, field int, snapshot uint64) ([]core.Value, error)
}

// RangeDistinctIndexReader optionally returns distinct values of a field
// within a key range, with ok=false when cardinality exceeds maxValues.
type RangeDistinctIndexReader interface {
	DistinctFieldValuesInRange(name string, field int, lo, hi []core.Value, snapshot uint64, maxValues int) ([]core.Value, bool, error)
}

// FilteredDistinctIndexReader returns distinct values of a field restricted to
// a precomputed set of DocIDs, without fetching documents.
type FilteredDistinctIndexReader interface {
	DistinctFieldValuesForDocIDs(name string, field int, allowed map[uint64]struct{}, snapshot uint64, maxValues int) ([]core.Value, bool, error)
}

type ConstrainedEntryReader interface {
	SecondaryLookupEqEntriesConstrained(name string, values []core.Value, snapshot uint64, constraints []SecondaryKeyConstraint, decodeKeys bool) ([]SecondaryDocEntry, error)
	SecondaryLookupRangeEntriesConstrained(name string, lo, hi []core.Value, snapshot uint64, constraints []SecondaryKeyConstraint, decodeKeys bool) ([]SecondaryDocEntry, error)
}

// OrderedConstrainedEntryReader adds reverse-order range scans so a Find with
// a compatible sort can consume index order lazily and stop at its limit.
type OrderedConstrainedEntryReader interface {
	SecondaryLookupRangeEntriesConstrainedOrdered(name string, lo, hi []core.Value, snapshot uint64, constraints []SecondaryKeyConstraint, decodeKeys bool, reverse bool) ([]SecondaryDocEntry, error)
}

// LimitedOrderedConstrainedEntryReader optionally stops scanning once limit
// matching entries have been collected.
type LimitedOrderedConstrainedEntryReader interface {
	SecondaryLookupRangeEntriesConstrainedOrderedLimit(name string, lo, hi []core.Value, snapshot uint64, constraints []SecondaryKeyConstraint, decodeKeys bool, reverse bool, limit int) ([]SecondaryDocEntry, error)
}

// yields index keys alongside document refs and honors a visibility snapshot.
type SecondaryEntryReader interface {
	SecondaryLookupEqEntries(name string, values []core.Value, snapshot uint64) ([]SecondaryDocEntry, error)
	SecondaryLookupRangeEntries(name string, lo, hi []core.Value, snapshot uint64) ([]SecondaryDocEntry, error)
}

// secondaryPred is one top-level conjunctive condition extracted from a filter.
type secondaryPred struct {
	Path       string
	Eq         []core.Value // equality values ($eq or scalar; $in expands to many)
	Range      bool
	Low        core.Value
	High       core.Value
	HasLow     bool
	HasHigh    bool
	LowStrict  bool
	HighStrict bool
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
						strict := op.Key == "$gt"
						cmp := 0
						if p.HasLow {
							cmp = core.CompareBSON(op.Value, p.Low)
						}
						if !p.HasLow || cmp > 0 {
							p.Low, p.HasLow, p.Range, p.LowStrict = op.Value, true, true, strict
						} else if cmp == 0 && strict {
							p.LowStrict = true
						}
					case "$lt", "$lte":
						strict := op.Key == "$lt"
						cmp := 0
						if p.HasHigh {
							cmp = core.CompareBSON(op.Value, p.High)
						}
						if !p.HasHigh || cmp < 0 {
							p.High, p.HasHigh, p.Range, p.HighStrict = op.Value, true, true, strict
						} else if cmp == 0 && strict {
							p.HighStrict = true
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
type secondaryBounds struct {
	Lo, Hi []core.Value
}

type secondaryPlan struct {
	Index       SecondaryIndexInfo
	EqPrefix    int
	Prefix      int
	Constrained int
	Values      []core.Value // full exact tuple
	Range       bool
	Lo, Hi      []core.Value
	InBounds    []secondaryBounds // one full bound pair per $in branch
}

func chooseSecondaryIndex(indexes []SecondaryIndexInfo, preds map[string]*secondaryPred) *secondaryPlan {
	var best *secondaryPlan
	score := func(s *secondaryPlan) int {
		// Strongly prefer indexes whose leading keys are constrained without a
		// gap: gap keys force a wider scan prefix and only key-level residual
		// filtering can recover the later constraints.
		return s.Prefix*1000000 + s.Constrained*10000 + s.EqPrefix*1000 + boolToInt(s.Index.Unique)*100 - boolToInt(s.Range)*10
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

// chooseCoveringIndex selects an index that contains every predicate path and
// every required output path so a grouped aggregate can be answered from index
// keys alone.
func chooseCoveringIndex(indexes []SecondaryIndexInfo, preds map[string]*secondaryPred, required []string) *secondaryPlan {
	var best *secondaryPlan
	score := func(s *secondaryPlan) int {
		return s.Prefix*1000000 + s.Constrained*10000 + s.EqPrefix*1000 + boolToInt(s.Index.Unique)*100
	}
	for _, idx := range indexes {
		if idx.Kind == "text" || idx.Kind == "hash" || len(idx.Keys) == 0 {
			continue
		}
		if !partialIndexUsable(idx.PartialFilter, preds) {
			continue
		}
		have := make(map[string]bool, len(idx.Keys))
		hasKeyPred := false
		for _, k := range idx.Keys {
			have[k.Path] = true
			if preds[k.Path] != nil {
				hasKeyPred = true
			}
		}
		if idx.Sparse && !hasKeyPred {
			continue
		}
		covered := true
		for p := range preds {
			if !have[p] {
				covered = false
				break
			}
		}
		if !covered {
			continue
		}
		for _, p := range required {
			if !have[p] {
				covered = false
				break
			}
		}
		if !covered {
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

// filterIsSimpleRange reports whether every conjunctive predicate is an
// equality, $in, or simple range that the index-entry filter can evaluate
// exactly (no $or/$regex/$ne/$exists or nested-document equality).
func filterIsSimpleRange(d core.Document) bool {
	for _, f := range d {
		if f.Key == "$and" && f.Value.Kind == core.KindArray {
			for _, v := range f.Value.Array {
				if v.Kind != core.KindDocument || !filterIsSimpleRange(v.Doc) {
					return false
				}
			}
			continue
		}
		if len(f.Key) == 0 || f.Key[0] == '$' {
			return false
		}
		v := f.Value
		if v.Kind == core.KindDocument && isOperatorDoc(v.Doc) {
			for _, op := range v.Doc {
				switch op.Key {
				case "$eq", "$gt", "$gte", "$lt", "$lte":
					if op.Value.Kind == core.KindDocument || op.Value.Kind == core.KindArray || op.Value.Kind == core.KindRegex {
						return false
					}
				case "$in":
					if op.Value.Kind != core.KindArray {
						return false
					}
					for _, e := range op.Value.Array {
						if e.Kind == core.KindDocument || e.Kind == core.KindArray || e.Kind == core.KindRegex {
							return false
						}
					}
				default:
					return false
				}
			}
			continue
		}
		if v.Kind == core.KindDocument || v.Kind == core.KindArray || v.Kind == core.KindRegex {
			return false
		}
	}
	return true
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
	prefix := 0
	for i := range idx.Keys {
		if preds[idx.Keys[i].Path] != nil {
			prefix++
			continue
		}
		break
	}
	if inPos >= 0 {
		vals := preds[idx.Keys[inPos].Path].Eq
		branches := make([]secondaryBounds, 0, len(vals))
		for _, v := range vals {
			loB := append([]core.Value{}, lo...)
			hiB := append([]core.Value{}, hi...)
			loB[inPos], hiB[inPos] = v, v
			branches = append(branches, secondaryBounds{Lo: loB, Hi: hiB})
		}
		return &secondaryPlan{Index: idx, EqPrefix: eqCount, Prefix: prefix, Constrained: constrained, Range: true, Lo: lo, Hi: hi, InBounds: branches}
	}
	if eqCount == n {
		return &secondaryPlan{Index: idx, EqPrefix: eqCount, Prefix: prefix, Constrained: constrained, Values: lo}
	}
	return &secondaryPlan{Index: idx, EqPrefix: eqCount, Prefix: prefix, Constrained: constrained, Range: rangeCount > 0, Lo: lo, Hi: hi}
}

func predMatchesKeyValue(p *secondaryPred, v core.Value) bool {
	if p == nil {
		return true
	}
	// An index key carrying an array (non-multikey index over an array field)
	// cannot be safely compared element-wise here; keep the entry and let the
	// residual filter decide.
	if v.Kind == core.KindArray {
		return true
	}
	if len(p.Eq) > 0 {
		matched := false
		for _, e := range p.Eq {
			if core.EqualBSON(v, e) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	if p.Range {
		if p.HasLow {
			cmp := core.CompareBSON(v, p.Low)
			if cmp < 0 || (cmp == 0 && p.LowStrict) {
				return false
			}
		}
		if p.HasHigh {
			cmp := core.CompareBSON(v, p.High)
			if cmp > 0 || (cmp == 0 && p.HighStrict) {
				return false
			}
		}
	}
	return true
}

// filterSecondaryEntries removes entries whose decoded key values cannot
// satisfy the indexed predicates. It never removes an entry that might match;
// the residual filter still evaluates the complete filter after fetching.
func filterSecondaryEntries(entries []SecondaryDocEntry, plan *secondaryPlan, preds map[string]*secondaryPred) []SecondaryDocRef {
	if len(entries) == 0 {
		return nil
	}
	out := make([]SecondaryDocRef, 0, len(entries))
	for _, e := range entries {
		if len(e.Key) == len(plan.Index.Keys) {
			ok := true
			for i, kf := range plan.Index.Keys {
				p := preds[kf.Path]
				if p == nil {
					continue
				}
				if !predMatchesKeyValue(p, e.Key[i]) {
					ok = false
					break
				}
			}
			if !ok {
				continue
			}
		}
		out = append(out, SecondaryDocRef{DocID: e.DocID, Version: e.Version})
	}
	return out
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
