package observe

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// ProfilerLevel selects which queries the profiler and slow log capture.
type ProfilerLevel uint8

const (
	// ProfilerOff disables capture.
	ProfilerOff ProfilerLevel = iota
	// ProfilerSlow captures queries whose duration meets the slow threshold.
	ProfilerSlow
	// ProfilerAll captures every query (bounded by ProfileCap and sampling).
	ProfilerAll
)

// String returns off/slow/all.
func (p ProfilerLevel) String() string {
	switch p {
	case ProfilerOff:
		return "off"
	case ProfilerSlow:
		return "slow"
	case ProfilerAll:
		return "all"
	default:
		return "unknown"
	}
}

// ParseProfilerLevel parses off/slow/all (0/1/2 also accepted).
func ParseProfilerLevel(s string) (ProfilerLevel, error) {
	switch s {
	case "off", "0":
		return ProfilerOff, nil
	case "slow", "1":
		return ProfilerSlow, nil
	case "all", "2":
		return ProfilerAll, nil
	default:
		return ProfilerOff, core.Newf(core.KindValidation, "invalid profiler level %q (want off, slow, or all)", s)
	}
}

// SlowQueryEntry is one recorded slow query or profiler sample.
type SlowQueryEntry struct {
	ShapeHash    uint64
	Shape        string
	Namespace    string
	Collection   string
	Remote       string
	Operation    string
	DurationMS   uint64
	RowsExamined uint64
	RowsReturned uint64
	KeysExamined uint64
	PlanSummary  string
	Error        string
	TimestampMS  int64
	TraceID      string
}

// SystemProfileCollection is the capped system collection exposing profiler
// samples (docs/OPERATIONS.md; IMPLEMENTATION_PLAN M12-09).
const SystemProfileCollection = core.SystemCollProfile

// DBPolicy overrides the slow log settings for one database/namespace.
type DBPolicy struct {
	ThresholdMS uint64
	SampleRate  float64
	Level       *ProfilerLevel
}

// SlowLogConfig configures NewSlowLog. Zero values use operational defaults:
// threshold 100 ms, capacity 1024, sample rate 1.0, profiler level slow,
// profile cap 1000.
type SlowLogConfig struct {
	ThresholdMS   uint64
	Capacity      int
	SampleRate    float64
	Level         ProfilerLevel
	ProfileCap    int
	PerDB         map[string]DBPolicy
	Seed          int64
	Now           func() time.Time
	Deterministic bool
}

// SlowLog is a ring buffer of recent slow queries plus a capped query profiler
// and per-shape latency/row aggregates.
type SlowLog struct {
	mu          sync.Mutex
	thresholdMS uint64
	capacity    int
	sampleRate  float64
	sampleSet   bool
	level       ProfilerLevel
	levelSet    bool
	profileCap  int
	perDB       map[string]DBPolicy
	seed        int64
	nowFn       func() time.Time
	rng         *rand.Rand

	entries  []SlowQueryEntry
	profile  []SlowQueryEntry
	shapes   map[uint64]*shapeAccum
	seen     uint64
	recorded uint64
	sampled  uint64

	// ThresholdMS mirrors thresholdMS for callers of the original skeleton API.
	ThresholdMS uint64
}

type shapeAccum struct {
	namespace    string
	shape        string
	count        uint64
	sumMS        uint64
	rowsExamined uint64
	rowsReturned uint64
	durations    []uint64
}

const maxShapeSamples = 4096

// NewSlowLog returns a configured slow log.
func NewSlowLog(cfg SlowLogConfig) *SlowLog {
	s := &SlowLog{
		thresholdMS: cfg.ThresholdMS,
		capacity:    cfg.Capacity,
		sampleRate:  cfg.SampleRate,
		level:       cfg.Level,
		levelSet:    true,
		profileCap:  cfg.ProfileCap,
		perDB:       make(map[string]DBPolicy, len(cfg.PerDB)),
		seed:        cfg.Seed,
		nowFn:       cfg.Now,
		shapes:      make(map[uint64]*shapeAccum),
		sampleSet:   true,
	}
	if cfg.ThresholdMS == 0 {
		s.thresholdMS = 100
	}
	// The zero config value for the level means "slow" (operational default);
	// NewSlowLogDetailed allows configuring ProfilerOff explicitly.
	if s.level == ProfilerOff {
		s.level = ProfilerSlow
	}
	if cfg.Capacity <= 0 {
		s.capacity = 1024
	}
	if cfg.SampleRate <= 0 {
		s.sampleRate = 1
	}
	if cfg.ProfileCap <= 0 {
		s.profileCap = 1000
	}
	for k, v := range cfg.PerDB {
		s.perDB[k] = v
	}
	s.ThresholdMS = s.thresholdMS
	return s
}

// NewSlowLogDetailed allows an explicitly configured level (including off).
func NewSlowLogDetailed(cfg SlowLogConfig) *SlowLog {
	s := NewSlowLog(cfg)
	s.mu.Lock()
	s.level = cfg.Level
	s.levelSet = true
	s.mu.Unlock()
	return s
}

func (s *SlowLog) ensureDefaultsLocked() {
	if s.capacity <= 0 {
		s.capacity = 1024
	}
	if !s.sampleSet {
		if s.sampleRate == 0 {
			s.sampleRate = 1
		}
		s.sampleSet = true
	}
	if s.sampleRate < 0 {
		s.sampleRate = 0
	}
	if s.sampleRate > 1 {
		s.sampleRate = 1
	}
	if s.profileCap <= 0 {
		s.profileCap = 1000
	}
	if s.shapes == nil {
		s.shapes = make(map[uint64]*shapeAccum)
	}
	if !s.levelSet {
		if s.level == ProfilerOff {
			s.level = ProfilerSlow
		}
		s.levelSet = true
	}
	if s.ThresholdMS != 0 && s.thresholdMS == 0 {
		s.thresholdMS = s.ThresholdMS
	}
}

func (s *SlowLog) now() time.Time {
	if s.nowFn != nil {
		return s.nowFn()
	}
	return time.Now()
}

func (s *SlowLog) pickSampleLocked(rate float64) bool {
	if rate >= 1 {
		return true
	}
	if rate <= 0 {
		s.sampled++
		return false
	}
	if s.rng == nil {
		seed := s.seed
		if seed == 0 {
			seed = 1
		}
		s.rng = rand.New(rand.NewSource(seed))
	}
	if s.rng.Float64() >= rate {
		s.sampled++
		return false
	}
	return true
}

func (s *SlowLog) policyLocked(entry SlowQueryEntry) (threshold uint64, rate float64, level ProfilerLevel) {
	threshold = s.thresholdMS
	rate = s.sampleRate
	level = s.level
	if len(s.perDB) == 0 {
		return
	}
	for _, key := range []string{entry.Namespace, entry.Collection} {
		if key == "" {
			continue
		}
		p, ok := s.perDB[key]
		if !ok {
			continue
		}
		if p.ThresholdMS > 0 {
			threshold = p.ThresholdMS
		}
		if p.SampleRate > 0 {
			rate = p.SampleRate
		}
		if p.Level != nil {
			level = *p.Level
		}
		break
	}
	return
}

// Record captures entry if it qualifies and is sampled. It reports whether the
// entry was stored.
func (s *SlowLog) Record(entry SlowQueryEntry) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensureDefaultsLocked()
	s.seen++
	threshold, rate, level := s.policyLocked(entry)
	if level == ProfilerOff {
		return false
	}
	if level == ProfilerSlow && entry.DurationMS < threshold {
		return false
	}
	if !s.pickSampleLocked(rate) {
		return false
	}
	if entry.TimestampMS == 0 {
		entry.TimestampMS = s.now().UnixMilli()
	}
	if entry.Collection == "" && entry.Namespace != "" {
		entry.Collection = entry.Namespace
	}
	s.recorded++
	s.entries = append(s.entries, entry)
	if len(s.entries) > s.capacity {
		s.entries = append(s.entries[:0], s.entries[len(s.entries)-s.capacity:]...)
	}
	s.profile = append(s.profile, entry)
	if len(s.profile) > s.profileCap {
		s.profile = append(s.profile[:0], s.profile[len(s.profile)-s.profileCap:]...)
	}
	if s.shapes == nil {
		s.shapes = make(map[uint64]*shapeAccum)
	}
	acc := s.shapes[entry.ShapeHash]
	if acc == nil {
		acc = &shapeAccum{}
		s.shapes[entry.ShapeHash] = acc
	}
	acc.namespace = entry.Namespace
	acc.shape = entry.Shape
	acc.count++
	acc.sumMS += entry.DurationMS
	acc.rowsExamined += entry.RowsExamined
	acc.rowsReturned += entry.RowsReturned
	if len(acc.durations) < maxShapeSamples {
		acc.durations = append(acc.durations, entry.DurationMS)
	} else if entry.DurationMS > 0 {
		// Reservoir replacement keeps percentiles representative for long runs.
		idx := int(s.recorded % maxShapeSamples)
		acc.durations[idx] = entry.DurationMS
	}
	return true
}

// ShouldProfile reports whether entry would be captured under the current
// level/threshold (without consuming sampling randomness).
func (s *SlowLog) ShouldProfile(entry SlowQueryEntry) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensureDefaultsLocked()
	threshold, _, level := s.policyLocked(entry)
	if level == ProfilerOff {
		return false
	}
	if level == ProfilerAll {
		return true
	}
	return entry.DurationMS >= threshold
}

// SetLevel sets the profiler level.
func (s *SlowLog) SetLevel(level ProfilerLevel) {
	s.mu.Lock()
	s.level = level
	s.levelSet = true
	s.mu.Unlock()
}

// Level returns the current profiler level.
func (s *SlowLog) Level() ProfilerLevel {
	if s == nil {
		return ProfilerOff
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensureDefaultsLocked()
	return s.level
}

// SetThreshold updates the slow threshold in milliseconds.
func (s *SlowLog) SetThreshold(ms uint64) {
	s.mu.Lock()
	s.thresholdMS = ms
	s.ThresholdMS = ms
	s.mu.Unlock()
}

// SetSampleRate updates the slow log sampling rate (0 disables, 1 captures all).
func (s *SlowLog) SetSampleRate(rate float64) {
	s.mu.Lock()
	if rate < 0 {
		rate = 0
	}
	if rate > 1 {
		rate = 1
	}
	s.sampleRate = rate
	s.sampleSet = true
	s.mu.Unlock()
}

// SetProfileCap updates the capped system.profile retention.
func (s *SlowLog) SetProfileCap(n int) {
	s.mu.Lock()
	if n > 0 {
		s.profileCap = n
		if len(s.profile) > n {
			s.profile = append(s.profile[:0], s.profile[len(s.profile)-n:]...)
		}
	}
	s.mu.Unlock()
}

// Recent returns the most recent n slow query entries in chronological order.
func (s *SlowLog) Recent(n int) []SlowQueryEntry {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if n <= 0 || n >= len(s.entries) {
		return append([]SlowQueryEntry(nil), s.entries...)
	}
	return append([]SlowQueryEntry(nil), s.entries[len(s.entries)-n:]...)
}

// Profile returns the most recent n profiler samples in chronological order.
func (s *SlowLog) Profile(n int) []SlowQueryEntry {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if n <= 0 || n >= len(s.profile) {
		return append([]SlowQueryEntry(nil), s.profile...)
	}
	return append([]SlowQueryEntry(nil), s.profile[len(s.profile)-n:]...)
}

// Len returns the number of retained slow entries.
func (s *SlowLog) Len() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}

// ProfileLen returns the number of retained profiler samples.
func (s *SlowLog) ProfileLen() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.profile)
}

// Counters returns seen, recorded and sampled-out totals.
func (s *SlowLog) Counters() (seen, recorded, sampledOut uint64) {
	if s == nil {
		return 0, 0, 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen, s.recorded, s.sampled
}

// Reset clears the slow log, profiler and aggregates.
func (s *SlowLog) Reset() {
	s.mu.Lock()
	s.entries = nil
	s.profile = nil
	s.shapes = make(map[uint64]*shapeAccum)
	s.seen, s.recorded, s.sampled = 0, 0, 0
	s.rng = nil
	s.mu.Unlock()
}

// ProfileDocuments exposes profiler samples shaped as system.profile entries.
// The profiler is capped at ProfileCap so the collection stays bounded.
func (s *SlowLog) ProfileDocuments() []core.Document {
	samples := s.Profile(0)
	out := make([]core.Document, 0, len(samples))
	for _, e := range samples {
		d := core.Document{
			{Key: "ts", Value: core.Value{Kind: core.KindDateTime, TimeMs: e.TimestampMS}},
			{Key: "ns", Value: core.Value{Kind: core.KindString, Str: e.Namespace}},
			{Key: "op", Value: core.Value{Kind: core.KindString, Str: e.Operation}},
			{Key: "millis", Value: core.Value{Kind: core.KindInt64, Int64: int64(e.DurationMS)}},
			{Key: "docsExamined", Value: core.Value{Kind: core.KindInt64, Int64: int64(e.RowsExamined)}},
			{Key: "nreturned", Value: core.Value{Kind: core.KindInt64, Int64: int64(e.RowsReturned)}},
			{Key: "planSummary", Value: core.Value{Kind: core.KindString, Str: e.PlanSummary}},
			{Key: "shapeHash", Value: core.Value{Kind: core.KindInt64, Int64: int64(e.ShapeHash)}},
		}
		if e.Error != "" {
			d = append(d, core.Field{Key: "errmsg", Value: core.Value{Kind: core.KindString, Str: e.Error}})
		}
		if e.TraceID != "" {
			d = append(d, core.Field{Key: "traceId", Value: core.Value{Kind: core.KindString, Str: e.TraceID}})
		}
		out = append(out, d)
	}
	return out
}

// ShapeStats aggregates latency and row counts for one query shape.
type ShapeStats struct {
	ShapeHash    uint64  `json:"shapeHash"`
	Namespace    string  `json:"namespace"`
	Shape        string  `json:"shape,omitempty"`
	Count        uint64  `json:"count"`
	MeanMS       float64 `json:"meanMs"`
	P50MS        uint64  `json:"p50Ms"`
	P95MS        uint64  `json:"p95Ms"`
	P99MS        uint64  `json:"p99Ms"`
	RowsExamined uint64  `json:"rowsExamined"`
	RowsReturned uint64  `json:"rowsReturned"`
}

func nearestRank(sorted []uint64, p int) uint64 {
	if len(sorted) == 0 {
		return 0
	}
	rank := (p*len(sorted) + 99) / 100
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

// ShapeAggregates returns per-shape aggregates ordered by count desc, then
// shape hash ascending.
func (s *SlowLog) ShapeAggregates() []ShapeStats {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ShapeStats, 0, len(s.shapes))
	for hash, acc := range s.shapes {
		if acc == nil || acc.count == 0 {
			continue
		}
		durs := append([]uint64(nil), acc.durations...)
		sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
		out = append(out, ShapeStats{
			ShapeHash:    hash,
			Namespace:    acc.namespace,
			Shape:        acc.shape,
			Count:        acc.count,
			MeanMS:       float64(acc.sumMS) / float64(acc.count),
			P50MS:        nearestRank(durs, 50),
			P95MS:        nearestRank(durs, 95),
			P99MS:        nearestRank(durs, 99),
			RowsExamined: acc.rowsExamined,
			RowsReturned: acc.rowsReturned,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].ShapeHash < out[j].ShapeHash
	})
	return out
}

// ShapeAggregate returns the aggregate for one shape hash.
func (s *SlowLog) ShapeAggregate(hash uint64) (ShapeStats, bool) {
	for _, st := range s.ShapeAggregates() {
		if st.ShapeHash == hash {
			return st, true
		}
	}
	return ShapeStats{}, false
}

// FNV1aHash64 computes the stable shape hash used for aggregation keys.
func FNV1aHash64(data []string) uint64 {
	const offset = 14695981039346656037
	const prime = 1099511628211
	h := uint64(offset)
	for _, part := range data {
		for i := 0; i < len(part); i++ {
			h ^= uint64(part[i])
			h *= prime
		}
		h ^= 0xff
		h *= prime
	}
	return h
}

// NormalizeQueryShape builds a coarse query shape string from operation and
// filter keys (field values replaced with "?").
func NormalizeQueryShape(operation, collection string, fields []string) (uint64, string) {
	sorted := append([]string(nil), fields...)
	sort.Strings(sorted)
	shape := fmt.Sprintf("%s:%s(%s)", operation, collection, joinFields(sorted))
	return FNV1aHash64([]string{operation, collection, joinFields(sorted)}), shape
}

func joinFields(fields []string) string {
	out := ""
	for i, f := range fields {
		if i > 0 {
			out += ","
		}
		out += f
	}
	return out
}
