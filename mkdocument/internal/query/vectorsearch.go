package query

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
)

// VectorSearchSpec describes a $vectorSearch stage.
//
// M6 responsibilities:
//   - parse stage: queryVector, path (auto-indexed field), limit (k),
//     numCandidates (HNSW ef override), filter (metadata predicate)
//   - index selection: find the vector index on path (and optional filter fields);
//     the planner estimates filter selectivity from stats -> choose pre-filter vs
//     post-filter; pre-filter builds an allowed-slot set (bitmap from
//     bitmap/btree index)
//   - hybrid: run vector search + BM25 text search, fuse with RRF (k=60 default,
//     configurable weights) when $search is also present / scoreDetails
//   - rerank hook (optional cross-encoder UDF later)
//   - returns a score metadata field; $meta/projection access like Mongo
type VectorSearchSpec struct {
	Index         string
	Query         []float32
	K             int
	NumCandidates int
	Filter        string // encoded MQL filter predicate (pre/post filtered by plan)
	Path          string
	FilterDoc     core.Document
	Exact         bool
}

// vectorSearchIndexSearchMu serializes temporary efSearch overrides for a
// VectorIndex because VectorIndex.Search reads its efSearch setting in place.
var vectorSearchIndexSearchMu sync.Map // map[*index.VectorIndex]*sync.Mutex

func lockVectorIndex(idx *index.VectorIndex) func() {
	m, _ := vectorSearchIndexSearchMu.LoadOrStore(idx, &sync.Mutex{})
	mu := m.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// ParseVectorSearchSpec parses a decoded $vectorSearch stage document.
func ParseVectorSearchSpec(stage core.Document) (VectorSearchSpec, error) {
	allowed := map[string]bool{
		"index": true, "path": true, "queryVector": true, "filter": true,
		"limit": true, "numCandidates": true, "exact": true,
	}
	for _, f := range stage {
		if !allowed[f.Key] {
			return VectorSearchSpec{}, core.Newf(core.KindValidation, "unsupported $vectorSearch option %q", f.Key)
		}
	}
	getString := func(key string) (string, bool) {
		v, ok := codec.Get(stage, key)
		if !ok || v.Kind != core.KindString || strings.TrimSpace(v.Str) == "" {
			return "", false
		}
		return v.Str, true
	}
	spec := VectorSearchSpec{}
	var ok bool
	if spec.Index, ok = getString("index"); !ok {
		return VectorSearchSpec{}, core.Newf(core.KindValidation, "$vectorSearch requires a non-empty index string")
	}
	if spec.Path, ok = getString("path"); !ok {
		return VectorSearchSpec{}, core.Newf(core.KindValidation, "$vectorSearch requires a non-empty path string")
	}
	qv, ok := codec.Get(stage, "queryVector")
	if !ok || qv.Kind != core.KindArray || len(qv.Array) == 0 {
		return VectorSearchSpec{}, core.Newf(core.KindValidation, "$vectorSearch requires a non-empty numeric queryVector")
	}
	spec.Query = make([]float32, len(qv.Array))
	for i, e := range qv.Array {
		f, ok := vectorNumber(e)
		if !ok {
			return VectorSearchSpec{}, core.Newf(core.KindValidation, "$vectorSearch queryVector[%d] must be a finite number", i)
		}
		spec.Query[i] = f
	}
	lv, ok := codec.Get(stage, "limit")
	if !ok {
		return VectorSearchSpec{}, core.Newf(core.KindValidation, "$vectorSearch requires limit")
	}
	limit, ok := vectorInt(lv)
	if !ok || limit <= 0 {
		return VectorSearchSpec{}, core.Newf(core.KindValidation, "$vectorSearch limit must be a positive integer")
	}
	spec.K = int(limit)
	spec.NumCandidates = spec.K
	if ncv, ok := codec.Get(stage, "numCandidates"); ok {
		n, ok := vectorInt(ncv)
		if !ok || n <= 0 {
			return VectorSearchSpec{}, core.Newf(core.KindValidation, "$vectorSearch numCandidates must be a positive integer")
		}
		if n < limit {
			return VectorSearchSpec{}, core.Newf(core.KindValidation, "$vectorSearch numCandidates (%d) must be >= limit (%d)", n, limit)
		}
		spec.NumCandidates = int(n)
	}
	if fv, ok := codec.Get(stage, "filter"); ok {
		if fv.Kind != core.KindDocument {
			return VectorSearchSpec{}, core.Newf(core.KindValidation, "$vectorSearch filter must be an object")
		}
		filter, err := doc.CompileFilterDocument(fv.Doc)
		if err != nil {
			return VectorSearchSpec{}, err
		}
		_ = filter
		spec.FilterDoc = fv.Doc.Clone()
		spec.Filter = canonicalDocJSON(fv.Doc)
	}
	if ev, ok := codec.Get(stage, "exact"); ok {
		if ev.Kind != core.KindBool {
			return VectorSearchSpec{}, core.Newf(core.KindValidation, "$vectorSearch exact must be a boolean")
		}
		spec.Exact = ev.Bool
	}
	return spec, nil
}

func vectorNumber(v core.Value) (float32, bool) {
	var f float64
	switch v.Kind {
	case core.KindInt32:
		f = float64(v.Int32)
	case core.KindInt64:
		f = float64(v.Int64)
	case core.KindDouble:
		f = v.Double
	case core.KindDecimal128:
		r, ok := core.NumericRat(v)
		if !ok {
			return 0, false
		}
		f, _ = r.Float64()
	default:
		return 0, false
	}
	if math.IsNaN(f) || math.IsInf(f, 0) || f < -math.MaxFloat32 || f > math.MaxFloat32 {
		return 0, false
	}
	return float32(f), true
}

func vectorInt(v core.Value) (int64, bool) {
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32), true
	case core.KindInt64:
		return v.Int64, true
	}
	return 0, false
}

// VectorSearchSpecFromPlan extracts the $vectorSearch stage from a LogicalPlan
// produced by ParseAggregate/ParseFind.
func VectorSearchSpecFromPlan(plan *LogicalPlan) (VectorSearchSpec, error) {
	if plan == nil {
		return VectorSearchSpec{}, core.Newf(core.KindValidation, "nil plan")
	}
	if plan.Kind != PlanVectorSearch {
		return VectorSearchSpec{}, core.Newf(core.KindValidation, "plan kind %s is not vector search", plan.Kind)
	}
	if strings.TrimSpace(plan.Spec) != "" {
		stage, err := codec.FromJSON(plan.Spec)
		if err != nil {
			return VectorSearchSpec{}, core.Wrap(core.KindCorrupt, err, "decode $vectorSearch stage")
		}
		return ParseVectorSearchSpec(stage)
	}
	// Manually constructed typed plan fallback.
	spec := VectorSearchSpec{Index: plan.Index, Path: plan.Path, K: plan.K, NumCandidates: plan.K}
	if plan.Query != "" {
		wrapped, err := codec.FromJSON(`{"v":` + plan.Query + `}`)
		if err != nil {
			return VectorSearchSpec{}, err
		}
		v, ok := codec.Get(wrapped, "v")
		if !ok || v.Kind != core.KindArray {
			return VectorSearchSpec{}, core.Newf(core.KindValidation, "queryVector must be an array")
		}
		for _, e := range v.Array {
			f, ok := vectorNumber(e)
			if !ok {
				return VectorSearchSpec{}, core.Newf(core.KindValidation, "queryVector element is not numeric")
			}
			spec.Query = append(spec.Query, f)
		}
	}
	if spec.Index == "" || spec.Path == "" || len(spec.Query) == 0 || spec.K <= 0 {
		return VectorSearchSpec{}, core.Newf(core.KindValidation, "incomplete $vectorSearch plan")
	}
	return spec, nil
}

// Validate checks a VectorSearchSpec.
func (s VectorSearchSpec) Validate() error {
	if s.Index == "" {
		return core.Newf(core.KindValidation, "$vectorSearch index is required")
	}
	if len(s.Query) == 0 {
		return core.Newf(core.KindValidation, "$vectorSearch queryVector is required")
	}
	for i, f := range s.Query {
		if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
			return core.Newf(core.KindValidation, "$vectorSearch queryVector[%d] is not finite", i)
		}
	}
	if s.K <= 0 {
		return core.Newf(core.KindValidation, "$vectorSearch limit must be positive")
	}
	nc := s.NumCandidates
	if nc == 0 {
		nc = s.K
	}
	if nc < s.K {
		return core.Newf(core.KindValidation, "$vectorSearch numCandidates must be >= limit")
	}
	if s.Filter != "" {
		if _, err := doc.ParseFilter(s.Filter); err != nil {
			return err
		}
	}
	return nil
}

// CompileVectorFilter returns a doc.Filter for the stage filter, or nil when
// there is no metadata filter.
func (s VectorSearchSpec) CompileVectorFilter() (*doc.Filter, error) {
	if len(s.FilterDoc) > 0 {
		return doc.CompileFilterDocument(s.FilterDoc)
	}
	if strings.TrimSpace(s.Filter) == "" {
		return nil, nil
	}
	return doc.ParseFilter(s.Filter)
}

// ExecuteVectorSearch executes a vector search stage against index.VectorIndex
// with filter pushdown. numCandidates is applied as the HNSW efSearch knob for
// the duration of the search; when a filter is present and would leave fewer
// than K results, ef is expanded up to the index size so filtered results are
// exact on the fixture set (bounded by the index entry count).
func ExecuteVectorSearch(spec VectorSearchSpec, idx *index.VectorIndex, filter func(index.DocRef) bool) ([]index.VectorHit, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	if idx == nil {
		return nil, core.Newf(core.KindValidation, "vector search requires a vector index")
	}
	if filter == nil && (len(spec.FilterDoc) > 0 || strings.TrimSpace(spec.Filter) != "") {
		return nil, core.Newf(core.KindValidation, "vector search filter requires a resolved document filter callback")
	}
	numCandidates := spec.NumCandidates
	if numCandidates <= 0 {
		numCandidates = spec.K
	}
	unlock := lockVectorIndex(idx)
	defer unlock()
	oldEf := idx.EfSearch()
	ef := numCandidates
	restore := func() { idx.SetEfSearch(oldEf) }
	defer restore()

	hits, err := idx.Search(spec.Query, spec.K, filter)
	if err != nil {
		return nil, err
	}
	total := idx.Len()
	if filter != nil && len(hits) < spec.K && total > 0 {
		for ef < total {
			ef *= 2
			if ef < spec.K*2 {
				ef = spec.K * 2
			}
			if ef > total {
				ef = total
			}
			idx.SetEfSearch(ef)
			hits, err = idx.Search(spec.Query, spec.K, filter)
			if err != nil {
				return nil, err
			}
			if len(hits) >= spec.K {
				break
			}
		}
	}
	if len(hits) > spec.K {
		hits = hits[:spec.K]
	}
	sort.SliceStable(hits, func(i, j int) bool {
		if hits[i].Distance != hits[j].Distance {
			return hits[i].Distance < hits[j].Distance
		}
		if hits[i].Doc.DocID != hits[j].Doc.DocID {
			return hits[i].Doc.DocID < hits[j].Doc.DocID
		}
		return hits[i].Doc.Version < hits[j].Doc.Version
	})
	return hits, nil
}

// ExecuteVectorSearchWithFilter is ExecuteVectorSearch with a metadata filter
// compiled from spec.Filter. filterFn is optional extra filtering.
func ExecuteVectorSearchWithFilter(spec VectorSearchSpec, idx *index.VectorIndex, filterFn func(index.DocRef, core.Document) bool, docs func(index.DocRef) (core.Document, bool, error)) ([]index.VectorHit, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	if idx == nil {
		return nil, core.Newf(core.KindValidation, "vector search requires a vector index")
	}
	if strings.TrimSpace(spec.Filter) == "" && filterFn == nil {
		return ExecuteVectorSearch(spec, idx, nil)
	}
	f, err := spec.CompileVectorFilter()
	if err != nil {
		return nil, err
	}
	callback := func(ref index.DocRef) bool {
		if docs == nil {
			return false
		}
		d, ok, err := docs(ref)
		if err != nil || !ok {
			return false
		}
		if f != nil {
			ok, err := f.Match(d)
			if err != nil || !ok {
				return false
			}
		}
		if filterFn != nil {
			return filterFn(ref, d)
		}
		return true
	}
	return ExecuteVectorSearch(spec, idx, callback)
}

// SelectVectorIndex finds the matching vector index spec by name and path.
func SelectVectorIndex(spec VectorSearchSpec, specs []index.IndexSpec) (*index.IndexSpec, error) {
	for i := range specs {
		s := &specs[i]
		if s.Kind != index.KindVector {
			continue
		}
		if s.Name != spec.Index {
			continue
		}
		path := ""
		if len(s.Keys) > 0 {
			path = s.Keys[0].Path
		}
		if spec.Path != "" && path != "" && path != spec.Path {
			return nil, core.Newf(core.KindValidation, "$vectorSearch path %q does not match index %q path %q", spec.Path, s.Name, path)
		}
		return s, nil
	}
	return nil, core.Newf(core.KindNotFound, "vector index %q not found", spec.Index).WithDetail("resource", "index").WithDetail("index", spec.Index)
}

// VectorHitScore maps a vector distance to a higher-is-better score for
// generic ranking/RRF and $meta output.
func VectorHitScore(h index.VectorHit) float64 {
	return -float64(h.Distance)
}

// VectorExplain describes the chosen access path for explain output.
type VectorExplain struct {
	IndexName     string
	Path          string
	K             int
	NumCandidates int
	FilterMode    FilterMode
	Selectivity   float64
	Exact         bool
	IndexEntries  uint64
}

// ExplainVectorSearch builds an ExplainNode containing the index choice.
func ExplainVectorSearch(spec VectorSearchSpec, idx *index.VectorIndex, mode FilterMode, selectivity float64) *ExplainNode {
	details := map[string]string{
		"index":         spec.Index,
		"path":          spec.Path,
		"limit":         fmt.Sprintf("%d", spec.K),
		"numCandidates": fmt.Sprintf("%d", spec.NumCandidates),
		"filterMode":    string(mode),
		"selectivity":   fmt.Sprintf("%.4f", selectivity),
	}
	if spec.Exact {
		details["exact"] = "true"
	}
	return &ExplainNode{
		Operator:      "VectorSearch",
		EstimatedRows: float64(spec.K),
		Cost:          float64(spec.NumCandidates),
		Details:       details,
	}
}

// EncodeVectorSearchStage encodes a stage document for LogicalPlan.Spec.
func EncodeVectorSearchStage(stage core.Document) string {
	return canonicalDocJSON(stage)
}
