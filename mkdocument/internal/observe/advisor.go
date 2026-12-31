package observe

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/query"
)

// AIFeature names an opt-in AI-native feature.
type AIFeature string

const (
	FeatureIndexAdvisor    AIFeature = "index_advisor"
	FeatureQueryRegression AIFeature = "query_regression"
	FeatureNLQuery         AIFeature = "nl_query"
)

// AuditHook receives AI feature audit events. Implementations must never log
// secrets (provider API keys, passwords, encrypted field values).
type AuditHook func(event string, details map[string]any) error

// AIConfig is the master configuration for AI-native features (M12-12). The
// zero value disables every feature; features run only when explicitly opted
// in through the Enabled master switch plus the per-feature flag.
type AIConfig struct {
	Enabled            bool
	IndexAdvisor       bool
	QueryRegression    bool
	NLQuery            bool
	AutoApproveIndexes bool
	AutoRunReadOnly    bool
	AllowWrites        bool
	DataResidency      string
}

// DefaultAIConfig returns the off-by-default AI feature configuration.
func DefaultAIConfig() AIConfig { return AIConfig{} }

// FeatureEnabled reports whether a feature is explicitly enabled.
func (c AIConfig) FeatureEnabled(f AIFeature) bool {
	if !c.Enabled {
		return false
	}
	switch f {
	case FeatureIndexAdvisor:
		return c.IndexAdvisor
	case FeatureQueryRegression:
		return c.QueryRegression
	case FeatureNLQuery:
		return c.NLQuery
	default:
		return false
	}
}

// Validate enforces the opt-in dependencies between AI feature flags.
func (c AIConfig) Validate() error {
	anyFeature := c.IndexAdvisor || c.QueryRegression || c.NLQuery || c.AutoApproveIndexes || c.AutoRunReadOnly || c.AllowWrites
	if anyFeature && !c.Enabled {
		return core.Newf(core.KindValidation, "ai features require the master Enabled flag")
	}
	if c.AutoApproveIndexes && !c.IndexAdvisor {
		return core.Newf(core.KindValidation, "ai auto-approve requires the index advisor feature")
	}
	if c.AutoRunReadOnly && !c.NLQuery {
		return core.Newf(core.KindValidation, "ai auto-run read-only requires the nl_query feature")
	}
	if c.AllowWrites && !c.NLQuery {
		return core.Newf(core.KindValidation, "ai writes require the nl_query feature")
	}
	if len(c.DataResidency) > 128 {
		return core.Newf(core.KindValidation, "ai data residency policy exceeds 128 bytes")
	}
	for _, r := range c.DataResidency {
		if r < 0x20 || r == 0x7f {
			return core.Newf(core.KindValidation, "ai data residency policy contains control characters")
		}
	}
	return nil
}

// Recommendation is one index-advisor suggestion. Action is one of the
// Action* constants below; EstimatedImprovementPct is the simulated improvement
// over the current access path weighted by observed query count.
type Recommendation struct {
	ID                      string
	Version                 uint64
	Collection              string
	Action                  string
	EstimatedImprovementPct float32
	Rationale               string
	IndexName               string
	IndexSpec               index.IndexSpec
	DropIndex               string
	QueryCount              uint64
	EstimatedRows           float64
	EstimatedCost           float64
	Status                  string
	AppliedAtMS             int64
	RejectedReason          string
	LastError               string
}

const (
	ActionCreateIndex   = "create_index"
	ActionDropIndex     = "drop_index"
	ActionReorderIndex  = "reorder_index"
	ActionCoveringIndex = "covering_index"
)

const (
	RecStatusProposed    = "proposed"
	RecStatusApplied     = "applied"
	RecStatusRejected    = "rejected"
	RecStatusApplyFailed = "apply_failed"
)

// IndexApplier performs index DDL for advisor apply / auto-approve. online is
// true when the build should run online (background build with change replay).
type IndexApplier interface {
	CreateIndex(ctx context.Context, collection string, spec index.IndexSpec, online bool) error
	DropIndex(ctx context.Context, collection, name string) error
}

// IndexInfo describes one collection index and its usage counters over the
// observation window.
type IndexInfo struct {
	Namespace   string
	Collection  string
	Spec        index.IndexSpec
	Usage       index.IndexStats
	CreatedAtMS int64
}

// SortKey is one sort clause of a query shape.
type SortKey struct {
	Field      string
	Descending bool
}

// QueryShape is one normalized workload observation for the index advisor.
// Filter is an MQL filter document; Sort/Projection are the request clauses.
type QueryShape struct {
	Namespace    string
	Collection   string
	Filter       core.Document
	Sort         []SortKey
	Projection   []string
	Limit        uint64
	Count        uint64
	P50MS        float64
	P99MS        float64
	RowsExamined uint64
	RowsReturned uint64
	PlanSummary  string
	IndexUsed    string
	Multikey     []string
}

// AdvisorConfig configures the index advisor.
type AdvisorConfig struct {
	AI                      AIConfig
	Applier                 IndexApplier
	Audit                   AuditHook
	AutoApproveThresholdPct float64
	AutoApproveMinQueries   uint64
	MinImprovementPct       float64
	MaxIndexKeys            int
	MultikeyFields          map[string][]string
	Now                     func() time.Time
}

// DefaultAdvisorConfig returns defaults (advisor disabled).
func DefaultAdvisorConfig() AdvisorConfig {
	return AdvisorConfig{
		AutoApproveThresholdPct: 25,
		AutoApproveMinQueries:   10,
		MinImprovementPct:       5,
		MaxIndexKeys:            8,
	}
}

// Validate validates the advisor configuration.
func (c AdvisorConfig) Validate() error {
	if err := c.AI.Validate(); err != nil {
		return err
	}
	if c.AutoApproveThresholdPct < 0 || c.AutoApproveThresholdPct > 100 {
		return core.Newf(core.KindValidation, "advisor auto-approve threshold must be in [0,100]")
	}
	if c.MinImprovementPct < 0 || c.MinImprovementPct > 100 {
		return core.Newf(core.KindValidation, "advisor minimum improvement must be in [0,100]")
	}
	if c.MaxIndexKeys < 0 || c.MaxIndexKeys > 32 {
		return core.Newf(core.KindValidation, "advisor max index keys must be in [0,32]")
	}
	if c.AI.Enabled && c.AI.IndexAdvisor && c.AI.AutoApproveIndexes && c.Applier == nil {
		return core.Newf(core.KindValidation, "ai auto-approve requires an index applier")
	}
	return nil
}

// Advisor analyzes query logs + stats and recommends indexes.
//
// Inputs: query shapes (filter predicates + sort + projections), collection
// stats, existing indexes and per-index usage counters. Output: create/reorder/
// covering index recommendations with simulated benefit, plus drop
// recommendations for unused and duplicate indexes. Recommendations are
// versioned and can be applied or rejected; opt-in auto-approve builds matching
// indexes through the online index builder.
type Advisor struct {
	mu       sync.Mutex
	cfg      AdvisorConfig
	now      func() time.Time
	queries  []QueryShape
	stats    map[string]query.CollectionStats
	indexes  map[string][]IndexInfo
	multikey map[string]map[string]bool
	version  uint64
	recs     map[string]Recommendation
	history  []Recommendation
	seq      uint64
}

// NewAdvisor creates an index advisor. An empty config leaves it disabled.
func NewAdvisor(cfg AdvisorConfig) (*Advisor, error) {
	def := DefaultAdvisorConfig()
	if cfg.AutoApproveThresholdPct == 0 {
		cfg.AutoApproveThresholdPct = def.AutoApproveThresholdPct
	}
	if cfg.AutoApproveMinQueries == 0 {
		cfg.AutoApproveMinQueries = def.AutoApproveMinQueries
	}
	if cfg.MinImprovementPct == 0 {
		cfg.MinImprovementPct = def.MinImprovementPct
	}
	if cfg.MaxIndexKeys == 0 {
		cfg.MaxIndexKeys = def.MaxIndexKeys
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	a := &Advisor{
		cfg:      cfg,
		now:      cfg.Now,
		stats:    make(map[string]query.CollectionStats),
		indexes:  make(map[string][]IndexInfo),
		multikey: make(map[string]map[string]bool),
		recs:     make(map[string]Recommendation),
	}
	if a.now == nil {
		a.now = time.Now
	}
	for coll, fields := range cfg.MultikeyFields {
		for _, f := range fields {
			a.markMultikeyLocked(coll, f)
		}
	}
	return a, nil
}

// Enabled reports whether the index advisor feature is on.
func (a *Advisor) Enabled() bool {
	return a != nil && a.cfg.AI.FeatureEnabled(FeatureIndexAdvisor)
}

// SetEnabled toggles the advisor feature at runtime.
func (a *Advisor) SetEnabled(enabled bool) {
	if a == nil {
		return
	}
	a.mu.Lock()
	a.cfg.AI.Enabled = enabled
	a.cfg.AI.IndexAdvisor = enabled
	if !enabled {
		a.cfg.AI.AutoApproveIndexes = false
	}
	a.ensureLocked()
	a.mu.Unlock()
}

func (a *Advisor) ensureLocked() {
	if a.stats == nil {
		a.stats = map[string]query.CollectionStats{}
	}
	if a.indexes == nil {
		a.indexes = map[string][]IndexInfo{}
	}
	if a.multikey == nil {
		a.multikey = map[string]map[string]bool{}
	}
	if a.recs == nil {
		a.recs = map[string]Recommendation{}
	}
	if a.now == nil {
		a.now = time.Now
	}
}

// AddQuery records one query shape observation.
func (a *Advisor) AddQuery(shape QueryShape) {
	if a == nil {
		return
	}
	shape = cloneQueryShape(shape)
	a.mu.Lock()
	a.ensureLocked()
	a.queries = append(a.queries, shape)
	coll := shapeCollection(shape)
	if coll != "" {
		if a.multikey[coll] == nil {
			a.multikey[coll] = map[string]bool{}
		}
		for _, f := range shape.Multikey {
			a.multikey[coll][f] = true
		}
	}
	a.mu.Unlock()
}

// SetStats sets collection statistics used for benefit simulation.
func (a *Advisor) SetStats(collection string, st query.CollectionStats) {
	if a == nil {
		return
	}
	a.mu.Lock()
	a.ensureLocked()
	a.stats[collection] = st
	a.mu.Unlock()
}

// SetIndexes replaces the index catalog and usage counters for a collection.
func (a *Advisor) SetIndexes(collection string, indexes []IndexInfo) {
	if a == nil {
		return
	}
	cp := make([]IndexInfo, len(indexes))
	for i, info := range indexes {
		if info.Collection == "" {
			info.Collection = collection
		}
		if info.Namespace == "" {
			info.Namespace = info.Collection
		}
		cp[i] = cloneIndexInfo(info)
	}
	a.mu.Lock()
	a.ensureLocked()
	a.indexes[collection] = cp
	a.mu.Unlock()
}

// MarkMultikey marks a field as array-valued (multikey candidate detection).
func (a *Advisor) MarkMultikey(collection, field string) {
	if a == nil {
		return
	}
	a.mu.Lock()
	a.ensureLocked()
	a.markMultikeyLocked(collection, field)
	a.mu.Unlock()
}

func (a *Advisor) markMultikeyLocked(collection, field string) {
	if a.multikey[collection] == nil {
		a.multikey[collection] = map[string]bool{}
	}
	a.multikey[collection][field] = true
}

func cloneQueryShape(s QueryShape) QueryShape {
	out := s
	if s.Filter != nil {
		out.Filter = s.Filter.Clone()
	}
	out.Sort = append([]SortKey(nil), s.Sort...)
	out.Projection = append([]string(nil), s.Projection...)
	out.Multikey = append([]string(nil), s.Multikey...)
	return out
}

func cloneIndexInfo(i IndexInfo) IndexInfo {
	out := i
	out.Spec = cloneIndexSpec(i.Spec)
	return out
}

func cloneIndexSpec(s index.IndexSpec) index.IndexSpec {
	out := s
	out.Keys = append([]index.IndexField(nil), s.Keys...)
	out.WildcardProjection = append([]string(nil), s.WildcardProjection...)
	out.Weights = append([]index.FieldWeight(nil), s.Weights...)
	if s.ExpireAfterSecs != nil {
		v := *s.ExpireAfterSecs
		out.ExpireAfterSecs = &v
	}
	if s.Vector != nil {
		v := *s.Vector
		out.Vector = &v
	}
	if s.Geo != nil {
		v := *s.Geo
		out.Geo = &v
	}
	return out
}

func shapeCollection(s QueryShape) string {
	if s.Collection != "" {
		return s.Collection
	}
	return s.Namespace
}

// Analyze runs the index advisor over the recorded workload and returns
// current recommendations (versioned). When the feature is off it returns no
// recommendations and nil error.
func (a *Advisor) Analyze() ([]Recommendation, error) {
	return a.AnalyzeContext(context.Background())
}

// AnalyzeContext is Analyze with a context for auto-approve online builds.
func (a *Advisor) AnalyzeContext(ctx context.Context) ([]Recommendation, error) {
	if a == nil {
		return nil, core.Newf(core.KindValidation, "nil advisor")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.Enabled() {
		return nil, nil
	}
	a.ensureLocked()
	if ctx == nil {
		ctx = context.Background()
	}
	a.version++
	version := a.version

	byColl := make(map[string][]QueryShape)
	for _, q := range a.queries {
		if coll := shapeCollection(q); coll != "" {
			byColl[coll] = append(byColl[coll], q)
		}
	}
	collections := make([]string, 0, len(byColl))
	for coll := range byColl {
		collections = append(collections, coll)
	}
	// Also inspect indexes for collections with stats but no queries only for
	// duplicate detection; unused drop needs an observed workload.
	indexCollections := make([]string, 0, len(a.indexes))
	for coll := range a.indexes {
		indexCollections = append(indexCollections, coll)
	}
	sort.Strings(indexCollections)
	for _, coll := range indexCollections {
		if _, ok := byColl[coll]; !ok {
			collections = append(collections, coll)
		}
	}
	sort.Strings(collections)

	candidates := make(map[string]*candidateAggregate)
	var drops []Recommendation
	hasQueries := len(a.queries) > 0

	for _, coll := range collections {
		existing := a.indexes[coll]
		existingInfos := make([]IndexInfo, len(existing))
		for i, info := range existing {
			if info.Collection == "" {
				info.Collection = coll
			}
			existingInfos[i] = info
		}
		dropRecs := a.detectDropCandidatesLocked(coll, existingInfos, hasQueries)
		drops = append(drops, dropRecs...)
		flaggedDrops := make(map[string]bool)
		for _, d := range dropRecs {
			flaggedDrops[d.DropIndex] = true
		}
		for _, q := range byColl[coll] {
			norm := a.normalizeShapeLocked(coll, q)
			if len(norm.EqFields) == 0 && len(norm.Sort) == 0 && len(norm.RangeFields) == 0 {
				continue
			}
			cand, ok := a.buildCandidateLocked(coll, norm, existingInfos, flaggedDrops)
			if !ok {
				continue
			}
			agg := candidates[cand.key]
			if agg == nil {
				agg = &candidateAggregate{candidate: cand}
				candidates[cand.key] = agg
			}
			agg.queryCount += maxUint64(q.Count, 1)
			agg.improvementSum += cand.improvement * float64(maxUint64(q.Count, 1))
			agg.maxRows = maxFloat64(agg.maxRows, cand.estimatedRows)
			agg.estimatedCost = maxFloat64(agg.estimatedCost, cand.estimatedCost)
			if cand.noExistingBetter {
				agg.noExistingBetter = true
			}
		}
	}

	creates := make([]Recommendation, 0, len(candidates))
	candKeys := make([]string, 0, len(candidates))
	for k := range candidates {
		candKeys = append(candKeys, k)
	}
	sort.Strings(candKeys)
	for _, k := range candKeys {
		agg := candidates[k]
		c := agg.candidate
		if c.improvement < a.cfg.MinImprovementPct {
			continue
		}
		weight := agg.queryCount
		avgImprovement := agg.improvementSum / float64(maxUint64(weight, 1))
		action := ActionCreateIndex
		if c.existingIndexName != "" {
			if c.covering && !c.existingCoversProjection {
				action = ActionCoveringIndex
			} else {
				action = ActionReorderIndex
			}
		} else if c.covering && c.existingCoveringCandidate {
			action = ActionCoveringIndex
		}
		rationale := c.rationale
		if action == ActionReorderIndex {
			rationale = fmt.Sprintf("%s; reorder existing index %q for equality/sort prefix", rationale, c.existingIndexName)
		} else if action == ActionCoveringIndex {
			if c.existingIndexName != "" {
				rationale = fmt.Sprintf("%s; extend existing index %q into a covering index", rationale, c.existingIndexName)
			} else {
				rationale = fmt.Sprintf("%s; covers projected fields to avoid document fetches", rationale)
			}
		}
		collName := c.key
		if i := strings.IndexByte(c.key, 0); i >= 0 {
			collName = c.key[:i]
		}
		creates = append(creates, Recommendation{
			Collection:              collName,
			Action:                  action,
			EstimatedImprovementPct: float32(roundPct(avgImprovement)),
			Rationale:               rationale,
			IndexName:               c.spec.Name,
			IndexSpec:               c.spec,
			QueryCount:              weight,
			EstimatedRows:           agg.maxRows,
			EstimatedCost:           agg.estimatedCost,
			Status:                  RecStatusProposed,
		})
	}
	recs := make([]Recommendation, 0, len(creates)+len(drops))
	recs = append(recs, creates...)
	recs = append(recs, drops...)
	sortRecommendations(recs)

	nowMS := a.now().UnixMilli()
	a.recs = make(map[string]Recommendation, len(recs))
	for i := range recs {
		a.seq++
		recs[i].ID = fmt.Sprintf("adv-%d-%d-%d", version, nowMS, a.seq)
		recs[i].Version = version
		a.recs[recs[i].ID] = recs[i]
	}
	a.history = append(a.history, recs...)

	if a.cfg.AI.AutoApproveIndexes && a.cfg.Applier != nil {
		for i := range recs {
			rec := &recs[i]
			if rec.Action != ActionCreateIndex && rec.Action != ActionReorderIndex && rec.Action != ActionCoveringIndex {
				continue
			}
			if float64(rec.EstimatedImprovementPct) < a.cfg.AutoApproveThresholdPct || rec.QueryCount < a.cfg.AutoApproveMinQueries {
				continue
			}
			if err := a.applyRecLocked(ctx, rec, true); err != nil {
				a.storeRecLocked(*rec)
				return recs, err
			}
			a.storeRecLocked(*rec)
		}
	} else {
		for i := range recs {
			a.storeRecLocked(recs[i])
		}
	}
	return append([]Recommendation(nil), recs...), nil
}

func (a *Advisor) storeRecLocked(rec Recommendation) {
	a.recs[rec.ID] = rec
	a.history = append(a.history, rec)
}

// Recommendations returns the current recommendation set.
func (a *Advisor) Recommendations() []Recommendation {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]Recommendation, 0, len(a.recs))
	for _, rec := range a.recs {
		out = append(out, rec)
	}
	sortRecommendations(out)
	return out
}

// History returns every recommendation state transition.
func (a *Advisor) History() []Recommendation {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]Recommendation(nil), a.history...)
}

// Version returns the current advisor analysis version.
func (a *Advisor) Version() uint64 {
	if a == nil {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.version
}

// Apply applies a recommendation by ID (create/reorder/covering builds online;
// drop removes the index). The decision is audited and versioned.
func (a *Advisor) Apply(ctx context.Context, id string) error {
	if a == nil {
		return core.Newf(core.KindValidation, "nil advisor")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.Enabled() {
		return core.Newf(core.KindUnsupported, "index advisor is disabled")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rec, ok := a.recs[id]
	if !ok {
		return core.Newf(core.KindNotFound, "recommendation %q not found", id)
	}
	if rec.Status == RecStatusApplied || rec.Status == RecStatusRejected {
		return core.Newf(core.KindConflict, "recommendation %q already %s", id, rec.Status)
	}
	if err := a.applyRecLocked(ctx, &rec, true); err != nil {
		a.storeRecLocked(rec)
		return err
	}
	a.storeRecLocked(rec)
	return nil
}

// Reject records the user rejecting a recommendation (no index change).
func (a *Advisor) Reject(id, reason string) error {
	if a == nil {
		return core.Newf(core.KindValidation, "nil advisor")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	rec, ok := a.recs[id]
	if !ok {
		return core.Newf(core.KindNotFound, "recommendation %q not found", id)
	}
	if rec.Status == RecStatusApplied {
		return core.Newf(core.KindConflict, "recommendation %q already applied", id)
	}
	rec.Status = RecStatusRejected
	rec.RejectedReason = reason
	a.storeRecLocked(rec)
	return a.auditLocked("ai.advisor.rejected", map[string]any{
		"recommendation_id": id, "collection": rec.Collection, "index": rec.IndexName,
		"action": rec.Action, "reason": reason, "version": rec.Version,
	})
}

func (a *Advisor) applyRecLocked(ctx context.Context, rec *Recommendation, online bool) error {
	if a.cfg.Applier == nil {
		rec.Status = RecStatusApplyFailed
		rec.LastError = "no index applier configured"
		return core.Newf(core.KindUnsupported, "index advisor has no index applier configured")
	}
	var err error
	switch rec.Action {
	case ActionCreateIndex, ActionReorderIndex, ActionCoveringIndex:
		spec := cloneIndexSpec(rec.IndexSpec)
		if rec.IndexName != "" {
			spec.Name = rec.IndexName
		}
		if verr := spec.Validate(); verr != nil {
			rec.Status = RecStatusApplyFailed
			rec.LastError = verr.Error()
			return verr
		}
		err = a.cfg.Applier.CreateIndex(ctx, rec.Collection, spec, online)
	case ActionDropIndex:
		name := rec.DropIndex
		if name == "" {
			name = rec.IndexName
		}
		err = a.cfg.Applier.DropIndex(ctx, rec.Collection, name)
	default:
		err = core.Newf(core.KindValidation, "unknown advisor action %q", rec.Action)
	}
	if err != nil {
		rec.Status = RecStatusApplyFailed
		rec.LastError = err.Error()
		_ = a.auditLocked("ai.advisor.apply_failed", map[string]any{
			"recommendation_id": rec.ID, "collection": rec.Collection, "index": rec.IndexName,
			"action": rec.Action, "error": err.Error(), "version": rec.Version,
		})
		return err
	}
	rec.Status = RecStatusApplied
	rec.AppliedAtMS = a.now().UnixMilli()
	rec.LastError = ""
	return a.auditLocked("ai.advisor.applied", map[string]any{
		"recommendation_id": rec.ID, "collection": rec.Collection, "index": rec.IndexName,
		"action": rec.Action, "online": online, "version": rec.Version,
	})
}

func (a *Advisor) auditLocked(event string, details map[string]any) error {
	if a.cfg.Audit == nil {
		return nil
	}
	if err := a.cfg.Audit(event, details); err != nil {
		return core.Wrap(core.KindInternal, err, "audit %s", event)
	}
	return nil
}

func (a *Advisor) detectDropCandidatesLocked(collection string, indexes []IndexInfo, hasQueries bool) []Recommendation {
	if len(indexes) == 0 {
		return nil
	}
	bySig := make(map[string][]IndexInfo)
	var order []string
	for _, info := range indexes {
		if skipAdvisorDrop(info) {
			continue
		}
		sig := indexSpecSignature(info.Spec)
		if _, ok := bySig[sig]; !ok {
			order = append(order, sig)
		}
		bySig[sig] = append(bySig[sig], info)
	}
	sort.Strings(order)
	flagged := make(map[string]bool)
	var drops []Recommendation
	for _, sig := range order {
		group := bySig[sig]
		if len(group) > 1 {
			keep := group[0]
			for _, other := range group[1:] {
				if indexUsageTotal(other.Usage) > indexUsageTotal(keep.Usage) ||
					(indexUsageTotal(other.Usage) == indexUsageTotal(keep.Usage) && other.Spec.Name < keep.Spec.Name) {
					keep = other
				}
			}
			for _, info := range group {
				if info.Spec.Name == keep.Spec.Name {
					continue
				}
				flagged[info.Spec.Name] = true
				drops = append(drops, Recommendation{
					Collection: collection,
					Action:     ActionDropIndex,
					Rationale:  fmt.Sprintf("duplicate index spec (same keys/options) of %q; drop redundant copy", keep.Spec.Name),
					IndexName:  info.Spec.Name,
					DropIndex:  info.Spec.Name,
					Status:     RecStatusProposed,
				})
			}
		}
	}
	if hasQueries {
		for _, info := range indexes {
			if flagged[info.Spec.Name] || skipAdvisorUnused(info) {
				continue
			}
			if indexUsageTotal(info.Usage) != 0 {
				continue
			}
			drops = append(drops, Recommendation{
				Collection: collection,
				Action:     ActionDropIndex,
				Rationale:  fmt.Sprintf("unused index %q: 0 lookups and 0 range scans over the observed workload window", info.Spec.Name),
				IndexName:  info.Spec.Name,
				DropIndex:  info.Spec.Name,
				Status:     RecStatusProposed,
			})
		}
	}
	return drops
}

func skipAdvisorDrop(info IndexInfo) bool {
	if info.Spec.Name == "_id_" || strings.HasPrefix(info.Spec.Name, "_id") {
		return true
	}
	if info.Spec.Unique || info.Spec.ExpireAfterSecs != nil || info.Spec.Hidden || info.Spec.Kind != index.KindBTree && info.Spec.Kind != index.KindMultikey && info.Spec.Kind != index.KindHash {
		return true
	}
	return false
}

func skipAdvisorUnused(info IndexInfo) bool {
	return skipAdvisorDrop(info)
}

func indexUsageTotal(u index.IndexStats) uint64 {
	return u.Lookups + u.RangeScans
}

func indexSpecSignature(s index.IndexSpec) string {
	var b strings.Builder
	fmt.Fprintf(&b, "kind=%d;unique=%t;sparse=%t;partial=%s;collation=%s;keys=", s.Kind, s.Unique, s.Sparse, s.PartialFilter, s.Collation)
	for _, k := range s.Keys {
		fmt.Fprintf(&b, "%s:%d,", k.Path, k.Dir)
	}
	return b.String()
}

type candidateAggregate struct {
	candidate        advisorCandidate
	queryCount       uint64
	improvementSum   float64
	maxRows          float64
	estimatedCost    float64
	noExistingBetter bool
}

type eqPredicate struct {
	field    string
	values   []core.Value
	hasIn    bool
	hasLower bool
	lower    core.Value
	hasUpper bool
	upper    core.Value
	upperInc bool
	lowerInc bool
	multikey bool
}

type normalizedShape struct {
	Collection  string
	EqFields    []eqPredicate
	RangeFields []string
	Sort        []SortKey
	Projection  []string
	Multikey    map[string]bool
}

type advisorCandidate struct {
	key                       string
	spec                      index.IndexSpec
	improvement               float64
	estimatedRows             float64
	estimatedCost             float64
	covering                  bool
	existingCoveringCandidate bool
	existingIndexName         string
	existingCoversProjection  bool
	noExistingBetter          bool
	rationale                 string
}

func (a *Advisor) normalizeShapeLocked(collection string, shape QueryShape) normalizedShape {
	norm := normalizedShape{
		Collection: collection,
		Sort:       append([]SortKey(nil), shape.Sort...),
		Multikey:   map[string]bool{},
	}
	for f, on := range a.multikey[collection] {
		if on {
			norm.Multikey[f] = true
		}
	}
	for _, f := range shape.Multikey {
		norm.Multikey[f] = true
	}
	seenProj := map[string]bool{}
	for _, f := range shape.Projection {
		f = strings.TrimSpace(f)
		if f == "" || f == "_id" || seenProj[f] || strings.ContainsAny(f, "$=(") {
			continue
		}
		seenProj[f] = true
		norm.Projection = append(norm.Projection, f)
	}
	if shape.Filter != nil {
		parseFilterFields(shape.Filter, &norm)
	}
	// If the shape recorded a plan summary with a Collection, keep sorting
	// deterministic; only fields resolved from the filter drive candidates.
	sort.SliceStable(norm.EqFields, func(i, j int) bool {
		return norm.EqFields[i].field < norm.EqFields[j].field
	})
	norm.RangeFields = uniqueSorted(norm.RangeFields)
	return norm
}

func parseFilterFields(doc core.Document, norm *normalizedShape) {
	eqIndex := map[string]int{}
	addEq := func(p eqPredicate) {
		if idx, ok := eqIndex[p.field]; ok {
			cur := &norm.EqFields[idx]
			if p.hasIn {
				cur.hasIn = true
				cur.values = append(cur.values, p.values...)
			} else if len(p.values) > 0 {
				cur.values = append(cur.values, p.values...)
			}
			cur.multikey = cur.multikey || p.multikey
			return
		}
		eqIndex[p.field] = len(norm.EqFields)
		norm.EqFields = append(norm.EqFields, p)
	}
	addRange := func(field string, low, high core.Value, hasLow, hasHigh, lowInc, highInc, multikey bool) {
		if multikey {
			norm.Multikey[field] = true
		}
		for i := range norm.EqFields {
			if norm.EqFields[i].field != field {
				continue
			}
			if hasLow {
				norm.EqFields[i].hasLower = true
				norm.EqFields[i].lower = low.Clone()
				norm.EqFields[i].lowerInc = lowInc
			}
			if hasHigh {
				norm.EqFields[i].hasUpper = true
				norm.EqFields[i].upper = high.Clone()
				norm.EqFields[i].upperInc = highInc
			}
			return
		}
		norm.RangeFields = append(norm.RangeFields, field)
	}
	var walk func(d core.Document, depth int)
	walk = func(d core.Document, depth int) {
		if depth > 12 {
			return
		}
		for _, f := range d {
			if f.Key == "$and" && f.Value.Kind == core.KindArray {
				for _, item := range f.Value.Array {
					if item.Kind == core.KindDocument {
						walk(item.Doc, depth+1)
					}
				}
				continue
			}
			if f.Key == "$or" || f.Key == "$nor" {
				if f.Value.Kind == core.KindArray {
					for _, item := range f.Value.Array {
						if item.Kind == core.KindDocument {
							walk(item.Doc, depth+1)
						}
					}
				}
				continue
			}
			if strings.HasPrefix(f.Key, "$") {
				continue
			}
			if f.Value.Kind != core.KindDocument {
				addEq(eqPredicate{field: f.Key, values: []core.Value{f.Value.Clone()}})
				continue
			}
			hasOp := false
			for _, of := range f.Value.Doc {
				if strings.HasPrefix(of.Key, "$") {
					hasOp = true
					break
				}
			}
			if !hasOp {
				addEq(eqPredicate{field: f.Key, values: []core.Value{f.Value.Clone()}})
				continue
			}
			p := eqPredicate{field: f.Key}
			rangeAdded := false
			var low, high core.Value
			var hasLow, hasHigh, lowInc, highInc bool
			for _, of := range f.Value.Doc {
				switch of.Key {
				case "$eq":
					p.values = append(p.values, of.Value.Clone())
				case "$in":
					if of.Value.Kind == core.KindArray && len(of.Value.Array) > 0 {
						p.hasIn = true
						for _, item := range of.Value.Array {
							p.values = append(p.values, item.Clone())
						}
					}
				case "$gt":
					hasLow, low, lowInc = true, of.Value, false
					rangeAdded = true
				case "$gte":
					hasLow, low, lowInc = true, of.Value, true
					rangeAdded = true
				case "$lt":
					hasHigh, high, highInc = true, of.Value, false
					rangeAdded = true
				case "$lte":
					hasHigh, high, highInc = true, of.Value, true
					rangeAdded = true
				case "$elemMatch", "$all", "$size":
					p.multikey = true
				}
			}
			if len(p.values) > 0 || p.multikey {
				addEq(p)
			}
			if rangeAdded {
				addRange(f.Key, low, high, hasLow, hasHigh, lowInc, highInc, p.multikey)
			}
		}
	}
	walk(doc, 0)
}

func (a *Advisor) buildCandidateLocked(collection string, norm normalizedShape, existing []IndexInfo, flaggedDrops map[string]bool) (advisorCandidate, bool) {
	stats := a.stats[collection]
	cm := query.DefaultCostModel()
	docCount := stats.DocCount
	avgDocSize := stats.AvgDocSize
	if docCount == 0 {
		docCount = 1000
	}
	if avgDocSize <= 0 {
		avgDocSize = 512
	}
	type rankedEq struct {
		p   eqPredicate
		sel float64
	}
	ranked := make([]rankedEq, 0, len(norm.EqFields))
	for _, p := range norm.EqFields {
		sel := estimateEqSelectivity(stats, p, cm)
		ranked = append(ranked, rankedEq{p: p, sel: sel})
	}
	sort.SliceStable(ranked, func(i, j int) bool {
		if ranked[i].sel != ranked[j].sel {
			return ranked[i].sel < ranked[j].sel
		}
		return ranked[i].p.field < ranked[j].p.field
	})
	keys := make([]string, 0, 8)
	directions := map[string]bool{}
	multikey := false
	selectivity := 1.0
	eqNames := map[string]bool{}
	for _, r := range ranked {
		keys = append(keys, r.p.field)
		eqNames[r.p.field] = true
		if norm.Multikey[r.p.field] || r.p.multikey {
			multikey = true
		}
		selectivity *= clampSelectivity(r.sel, docCount)
	}
	// Equality predicates on the same field with range constraints use the
	// range selectivity in addition where available.
	for _, r := range ranked {
		if r.p.hasLower || r.p.hasUpper {
			selectivity *= clampSelectivity(rangeSelectivityFor(stats, r.p, cm), docCount)
		}
	}
	sortProvided := true
	for _, sk := range norm.Sort {
		if sk.Field == "" {
			sortProvided = false
			continue
		}
		if eqNames[sk.Field] {
			continue
		}
		if directions[sk.Field] {
			sortProvided = false
			continue
		}
		keys = append(keys, sk.Field)
		directions[sk.Field] = sk.Descending
		if norm.Multikey[sk.Field] {
			multikey = true
		}
	}
	// Range fields after sort keys (ESR rule); range fields not in eq/sort go last.
	for _, f := range norm.RangeFields {
		if eqNames[f] || directions[f] {
			continue
		}
		keys = append(keys, f)
		selectivity *= clampSelectivity(query.RangeSelectivity(stats, f, core.Value{}, core.Value{}, false, false, cm), docCount)
		if norm.Multikey[f] {
			multikey = true
		}
	}
	if len(keys) == 0 {
		return advisorCandidate{}, false
	}
	// Covering variant: append projected fields not already in the index.
	covering := false
	if len(norm.Projection) > 0 {
		covering = true
		for _, f := range norm.Projection {
			if containsString(keys, f) {
				continue
			}
			if len(keys) >= a.cfg.MaxIndexKeys {
				covering = false
				break
			}
			if norm.Multikey[f] {
				multikey = true
			}
			keys = append(keys, f)
		}
	}
	kind := index.KindBTree
	if multikey {
		kind = index.KindMultikey
	}
	spec := index.IndexSpec{Name: advisorIndexName(collection, keys, directions, kind), Kind: kind}
	for _, f := range keys {
		dir := index.Asc
		if directions[f] {
			dir = index.Desc
		}
		spec.Keys = append(spec.Keys, index.IndexField{Path: f, Dir: dir})
	}
	estRows := float64(docCount) * selectivity
	if estRows < 1 {
		estRows = 1
	}
	scan := cm.SeqScanCost(docCount, avgDocSize)
	scanCost := scan.Total
	if !sortProvided {
		scanCost += cm.SortCost(float64(docCount))
	}
	idxCostEst := cm.IndexScanCost(3, estRows, covering, avgDocSize, !covering && len(norm.EqFields)+len(norm.RangeFields) > 0)
	idxCost := idxCostEst.Total
	if !sortProvided {
		idxCost += cm.SortCost(estRows)
	}
	if scanCost <= 0 {
		return advisorCandidate{}, false
	}
	improvement := (scanCost - idxCost) / scanCost * 100
	if improvement < 0 {
		improvement = 0
	}
	if improvement > 99.9 {
		improvement = 99.9
	}
	cand := advisorCandidate{
		key:           collection + "\x00" + indexSpecSignature(spec),
		spec:          spec,
		improvement:   improvement,
		estimatedRows: estRows,
		estimatedCost: idxCost,
		covering:      covering,
		rationale: fmt.Sprintf(
			"simulated %d-doc scan cost %.1f -> index cost %.1f (%.1f%% better; estimated %.0f matching rows)",
			docCount, scanCost, idxCost, improvement, estRows),
	}

	// Compare against existing indexes.
	for _, info := range existing {
		sig := info.Spec
		if prefixMatch(sig, spec) {
			// Existing index serves predicates/sort. If the candidate only
			// extends it for covering, recommend a covering extension; if the
			// projection is already covered too there is nothing to do.
			if sameKeys(sig, spec) {
				return advisorCandidate{}, false
			}
			if covering && len(norm.Projection) > 0 {
				cand.existingIndexName = sig.Name
				cand.existingCoversProjection = false
				cand.existingCoveringCandidate = true
				// still recommend covering extension with lower priority
				if cand.improvement <= 0 {
					return advisorCandidate{}, false
				}
				return cand, true
			}
			return advisorCandidate{}, false
		}
		if sameKeySetDifferentOrder(sig, spec) {
			cand.existingIndexName = sig.Name
			cand.noExistingBetter = true
			return cand, true
		}
	}
	return cand, true
}

func estimateEqSelectivity(stats query.CollectionStats, p eqPredicate, cm query.CostModel) float64 {
	if len(p.values) == 0 {
		if p.hasIn {
			return 0.1
		}
		return cm.DefaultEqSelectivity
	}
	if p.hasIn {
		total := 0.0
		for _, v := range p.values {
			total += query.EqSelectivity(stats, p.field, v, cm)
		}
		if total <= 0 {
			return cm.DefaultEqSelectivity
		}
		if total > 1 {
			return 1
		}
		return total
	}
	if len(p.values) == 1 {
		return query.EqSelectivity(stats, p.field, p.values[0], cm)
	}
	// Multiple equality constraints on one field: intersection selectivity.
	sel := 1.0
	for _, v := range p.values {
		sel *= query.EqSelectivity(stats, p.field, v, cm)
	}
	return sel
}

func rangeSelectivityFor(stats query.CollectionStats, p eqPredicate, cm query.CostModel) float64 {
	return query.RangeSelectivity(stats, p.field, p.lower, p.upper, p.hasLower, p.hasUpper, cm)
}

func clampSelectivity(s float64, docCount uint64) float64 {
	if s <= 0 || s > 1 {
		if s > 1 {
			s = 1
		} else {
			s = 0.0001
		}
	}
	if docCount > 0 {
		minSel := 1.0 / float64(docCount)
		if s < minSel {
			s = minSel
		}
	}
	return s
}

func prefixMatch(existing, candidate index.IndexSpec) bool {
	if len(existing.Keys) == 0 || len(existing.Keys) > len(candidate.Keys) {
		return false
	}
	if !kindCompatible(existing.Kind, candidate.Kind) {
		return false
	}
	for i, k := range existing.Keys {
		if k.Path != candidate.Keys[i].Path || k.Dir != candidate.Keys[i].Dir {
			return false
		}
	}
	return true
}

func sameKeys(a, b index.IndexSpec) bool {
	if len(a.Keys) != len(b.Keys) || !kindCompatible(a.Kind, b.Kind) {
		return false
	}
	for i := range a.Keys {
		if a.Keys[i] != b.Keys[i] {
			return false
		}
	}
	return true
}

func sameKeySetDifferentOrder(a, b index.IndexSpec) bool {
	if len(a.Keys) != len(b.Keys) || len(a.Keys) == 0 || !kindCompatible(a.Kind, b.Kind) {
		return false
	}
	seen := map[string]bool{}
	for _, k := range a.Keys {
		seen[k.Path] = true
	}
	for _, k := range b.Keys {
		if !seen[k.Path] {
			return false
		}
	}
	return !sameKeys(a, b)
}

func kindCompatible(a, b index.IndexKind) bool {
	if a == b {
		return true
	}
	return (a == index.KindBTree || a == index.KindMultikey) && (b == index.KindBTree || b == index.KindMultikey)
}

func advisorIndexName(collection string, keys []string, directions map[string]bool, kind index.IndexKind) string {
	parts := make([]string, 0, len(keys)+2)
	parts = append(parts, "adv")
	if kind == index.KindMultikey {
		parts = append(parts, "mk")
	}
	for _, k := range keys {
		dir := "1"
		if directions[k] {
			dir = "-1"
		}
		name := strings.Map(func(r rune) rune {
			switch {
			case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
				return r
			default:
				return '_'
			}
		}, k)
		if len(name) > 24 {
			name = name[:24]
		}
		parts = append(parts, name+"_"+dir)
	}
	name := strings.Join(parts, "_")
	if len(name) > 120 {
		sum := sha256.Sum256([]byte(collection + "\x00" + name))
		suffix := hex.EncodeToString(sum[:4])
		name = name[:110] + "_" + suffix
	}
	return name
}

func sortRecommendations(recs []Recommendation) {
	sort.SliceStable(recs, func(i, j int) bool {
		a, b := recs[i], recs[j]
		if a.Collection != b.Collection {
			return a.Collection < b.Collection
		}
		if a.Action != b.Action {
			return a.Action < b.Action
		}
		if a.EstimatedImprovementPct != b.EstimatedImprovementPct {
			return a.EstimatedImprovementPct > b.EstimatedImprovementPct
		}
		if a.DropIndex != b.DropIndex {
			return a.DropIndex < b.DropIndex
		}
		if a.IndexName != b.IndexName {
			return a.IndexName < b.IndexName
		}
		return a.Rationale < b.Rationale
	})
}

func roundPct(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return float64(int(v*10+0.5)) / 10
}

func maxUint64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}

func maxFloat64(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func uniqueSorted(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func containsString(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

// QueryShapeFromFind builds a QueryShape from an MQL find command JSON string.
func QueryShapeFromFind(commandJSON string) (QueryShape, error) {
	if _, err := query.ParseFind(commandJSON); err != nil {
		return QueryShape{}, err
	}
	doc, err := codec.FromJSON(commandJSON)
	if err != nil {
		return QueryShape{}, core.Wrap(core.KindValidation, err, "parse find command")
	}
	var shape QueryShape
	for _, f := range doc {
		switch f.Key {
		case "find":
			if f.Value.Kind == core.KindString {
				shape.Namespace = f.Value.Str
				shape.Collection = f.Value.Str
			}
		case "filter":
			if f.Value.Kind == core.KindDocument {
				shape.Filter = f.Value.Doc.Clone()
			}
		case "sort":
			if f.Value.Kind == core.KindDocument {
				for _, sf := range f.Value.Doc {
					desc := false
					switch sf.Value.Kind {
					case core.KindInt32:
						desc = sf.Value.Int32 < 0
					case core.KindInt64:
						desc = sf.Value.Int64 < 0
					case core.KindDouble:
						desc = sf.Value.Double < 0
					}
					shape.Sort = append(shape.Sort, SortKey{Field: sf.Key, Descending: desc})
				}
			}
		case "projection":
			if f.Value.Kind == core.KindDocument {
				for _, pf := range f.Value.Doc {
					if pf.Key == "_id" {
						continue
					}
					truthy := true
					switch pf.Value.Kind {
					case core.KindBool:
						truthy = pf.Value.Bool
					case core.KindInt32:
						truthy = pf.Value.Int32 != 0
					case core.KindInt64:
						truthy = pf.Value.Int64 != 0
					}
					if truthy {
						shape.Projection = append(shape.Projection, pf.Key)
					}
				}
			}
		case "limit":
			switch f.Value.Kind {
			case core.KindInt32:
				if f.Value.Int32 > 0 {
					shape.Limit = uint64(f.Value.Int32)
				}
			case core.KindInt64:
				if f.Value.Int64 > 0 {
					shape.Limit = uint64(f.Value.Int64)
				}
			}
		}
	}
	return shape, nil
}
