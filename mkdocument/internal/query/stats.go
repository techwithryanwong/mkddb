package query

import (
	"encoding/hex"
	"encoding/json"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// Collected statistics tuning constants.
const (
	// DefaultStatsSampleSize is the default deterministic sample cap used by
	// StatsStore.Analyze when sampleSize <= 0.
	DefaultStatsSampleSize = 10000
	// DefaultStatsSeed is the default deterministic PRNG seed. It is mixed
	// with the collection name so independent collections sample independently
	// while remaining reproducible across runs.
	DefaultStatsSeed = uint64(0x9e3779b97f4a7c15)
	// DefaultStatsRefreshThreshold is the number of writes after which the
	// next stats lookup lazily re-analyzes the collection.
	DefaultStatsRefreshThreshold = uint64(1000)

	statsFormatVersion     = 1
	statsMaxMCV            = 32
	statsMaxHistogramBins  = 16
	statsMaxFieldDepth     = 32
	statsPersistDir        = "stats"
	statsPersistFileName   = "stats.json"
	statsSampleSeedMixBase = uint64(14695981039346656037)
)

// MCVEntry is one most-common-value estimate. Value is canonical JSON bytes
// (see EncodeStatValue); Freq is the fraction of documents in the collection
// that have this value (0..1).
type MCVEntry struct {
	Value []byte  `json:"value"`
	Freq  float64 `json:"freq"`
}

// FieldStats holds per-field statistics used by the optimizer.
type FieldStats struct {
	NDV             uint64     `json:"ndv"`
	NullCount       uint64     `json:"null_count,omitempty"`
	MissingCount    uint64     `json:"missing_count,omitempty"`
	Min             []byte     `json:"min,omitempty"`
	Max             []byte     `json:"max,omitempty"`
	MCV             []MCVEntry `json:"mcv,omitempty"`
	HistogramBounds [][]byte   `json:"histogram_bounds,omitempty"`
	HistogramCounts []uint64   `json:"histogram_counts,omitempty"`
}

// SizeBucket is one document-size histogram bucket. MaxBytes <= 0 denotes the
// open-ended final bucket (documents larger than the previous bucket bound).
type SizeBucket struct {
	MaxBytes int64  `json:"max_bytes"`
	Count    uint64 `json:"count"`
}

// CollectionStats holds per-collection statistics.
type CollectionStats struct {
	DocCount      uint64                `json:"doc_count"`
	AvgDocSize    float64               `json:"avg_doc_size"`
	Fields        map[string]FieldStats `json:"fields,omitempty"`
	SizeHistogram []SizeBucket          `json:"size_histogram,omitempty"`
	Epoch         uint64                `json:"epoch,omitempty"`
	SampleCount   uint64                `json:"sample_count,omitempty"`
	Sampled       bool                  `json:"sampled,omitempty"`
}

// StatsCatalog provides collection statistics to the optimizer.
type StatsCatalog interface {
	CollectionStats(collection string) (CollectionStats, bool)
}

// StatsSource scans documents for Analyze. *storage.DiskEngine and QueryStore
// satisfy it.
type StatsSource interface {
	ScanDocs(collection string, snapshot storage.SnapshotTS, fn func(storage.DocRecord) error) error
}

// StatsStoreOptions configures a StatsStore.
type StatsStoreOptions struct {
	DataDir          string
	Seed             uint64
	SampleSize       int
	RefreshThreshold uint64
	EpochProvider    func(collection string) uint64
}

// StatsPredicate describes a predicate for StatsStore.Selectivity.
type StatsPredicate struct {
	Op      string // eq, ne, in, nin, gt, gte, lt, lte, range, exists, regex
	Value   core.Value
	Values  []core.Value
	Low     core.Value
	High    core.Value
	HasLow  bool
	HasHigh bool
	Exists  bool
}

// EqStatsPredicate builds an equality predicate.
func EqStatsPredicate(v core.Value) StatsPredicate {
	return StatsPredicate{Op: "eq", Value: v}
}

// InStatsPredicate builds an $in predicate.
func InStatsPredicate(vals ...core.Value) StatsPredicate {
	return StatsPredicate{Op: "in", Values: append([]core.Value(nil), vals...)}
}

// RangeStatsPredicate builds a range predicate; nil bounds are open.
func RangeStatsPredicate(low, high *core.Value) StatsPredicate {
	p := StatsPredicate{Op: "range"}
	if low != nil {
		p.Low, p.HasLow = *low, true
	}
	if high != nil {
		p.High, p.HasHigh = *high, true
	}
	return p
}

// StatsStore collects, caches and persists per-collection statistics.
//
// Analyze(collection, sampleSize) scans the collection through the configured
// StatsSource, keeps an exact running document count/average size/size
// histogram and a deterministic reservoir sample capped at sampleSize. Small
// collections (docCount <= sampleSize) are analyzed exactly. Per-field stats
// include NDV, null/missing counts, min/max, MCV entries and an equi-depth
// histogram. Results are persisted atomically as
// <dataDir>/stats/<collection>/stats.json (when DataDir is set) and include the
// collection epoch.
//
// Writes are recorded with RecordWrites; once the accumulated delta reaches
// the configured refresh threshold (or the collection epoch changes, or
// Invalidate is called for DDL), the next CollectionStats lookup lazily
// re-analyzes the collection.
type StatsStore struct {
	mu                sync.RWMutex
	source            StatsSource
	dataDir           string
	seed              uint64
	defaultSampleSize int
	refreshThreshold  uint64
	epochProvider     func(collection string) uint64

	stats map[string]CollectionStats
	dirty map[string]uint64
}

// NewStatsStore creates a StatsStore using default tuning values.
func NewStatsStore(source StatsSource, dataDir string) *StatsStore {
	return NewStatsStoreWithOptions(source, StatsStoreOptions{DataDir: dataDir})
}

// NewStatsStoreWithOptions creates a StatsStore with explicit options.
func NewStatsStoreWithOptions(source StatsSource, opts StatsStoreOptions) *StatsStore {
	seed := opts.Seed
	if seed == 0 {
		seed = DefaultStatsSeed
	}
	sample := opts.SampleSize
	if sample <= 0 {
		sample = DefaultStatsSampleSize
	}
	threshold := opts.RefreshThreshold
	if threshold == 0 {
		threshold = DefaultStatsRefreshThreshold
	}
	return &StatsStore{
		source:            source,
		dataDir:           opts.DataDir,
		seed:              seed,
		defaultSampleSize: sample,
		refreshThreshold:  threshold,
		epochProvider:     opts.EpochProvider,
		stats:             make(map[string]CollectionStats),
		dirty:             make(map[string]uint64),
	}
}

// SetSource replaces the document source used by Analyze.
func (s *StatsStore) SetSource(source StatsSource) {
	s.mu.Lock()
	s.source = source
	s.mu.Unlock()
}

// SetDataDir sets the directory used for persisted stats ("" disables persistence).
func (s *StatsStore) SetDataDir(dir string) {
	s.mu.Lock()
	s.dataDir = dir
	s.mu.Unlock()
}

// SetSeed sets the deterministic sampling seed.
func (s *StatsStore) SetSeed(seed uint64) {
	s.mu.Lock()
	if seed == 0 {
		seed = DefaultStatsSeed
	}
	s.seed = seed
	s.mu.Unlock()
}

// SetDefaultSampleSize sets the sample cap used by lazy/auto Analyze calls.
func (s *StatsStore) SetDefaultSampleSize(n int) {
	s.mu.Lock()
	if n <= 0 {
		n = DefaultStatsSampleSize
	}
	s.defaultSampleSize = n
	s.mu.Unlock()
}

// SetRefreshThreshold sets the write-delta threshold for lazy re-analysis.
// A non-positive threshold resets to the default.
func (s *StatsStore) SetRefreshThreshold(threshold uint64) {
	s.mu.Lock()
	if threshold == 0 {
		threshold = DefaultStatsRefreshThreshold
	}
	s.refreshThreshold = threshold
	s.mu.Unlock()
}

// SetEpochProvider installs a callback returning the current collection epoch.
// When the returned epoch differs from stored stats, cached stats are treated
// as stale (DDL invalidation).
func (s *StatsStore) SetEpochProvider(fn func(collection string) uint64) {
	s.mu.Lock()
	s.epochProvider = fn
	s.mu.Unlock()
}

// RecordWrites records delta document writes against a collection. The delta
// accumulates until a successful Analyze resets it; CollectionStats lazily
// refreshes once it reaches the refresh threshold.
func (s *StatsStore) RecordWrites(collection string, delta uint64) {
	if delta == 0 {
		return
	}
	s.mu.Lock()
	if s.dirty == nil {
		s.dirty = make(map[string]uint64)
	}
	s.dirty[collection] += delta
	s.mu.Unlock()
}

// NotifyWrite records a single document write.
func (s *StatsStore) NotifyWrite(collection string) { s.RecordWrites(collection, 1) }

// Invalidate drops cached and persisted statistics for a collection (used for
// DDL drops/renames/collMod and explicit invalidation). The next lookup
// re-analyzes if a source is configured.
func (s *StatsStore) Invalidate(collection string) {
	s.mu.Lock()
	delete(s.stats, collection)
	delete(s.dirty, collection)
	dir := s.statsDirLocked(collection)
	s.mu.Unlock()
	if dir != "" {
		_ = os.Remove(filepath.Join(dir, statsPersistFileName))
		_ = os.Remove(dir)
	}
}

// StatsFilePath returns the persisted stats.json path for a collection, or ""
// when persistence is disabled.
func (s *StatsStore) StatsFilePath(collection string) string {
	s.mu.RLock()
	dir := s.statsDirLocked(collection)
	s.mu.RUnlock()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, statsPersistFileName)
}

func (s *StatsStore) statsDir(collection string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.statsDirLocked(collection)
}

func (s *StatsStore) statsDirLocked(collection string) string {
	if s.dataDir == "" {
		return ""
	}
	return filepath.Join(s.dataDir, statsPersistDir, safeCollectionSegment(collection))
}

func safeCollectionSegment(name string) string {
	if name != "" && name != "." && name != ".." && len(name) <= 128 {
		safe := true
		for i := 0; i < len(name); i++ {
			c := name[i]
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_') {
				safe = false
				break
			}
		}
		if safe {
			return name
		}
	}
	return "x-" + hex.EncodeToString([]byte(name))
}

type persistedCollectionStats struct {
	Version    int             `json:"version"`
	Collection string          `json:"collection"`
	Epoch      uint64          `json:"epoch"`
	Stats      CollectionStats `json:"stats"`
}

type fieldValueCount struct {
	value core.Value
	count uint64
}

type fieldAccumulator struct {
	present uint64
	nulls   uint64
	values  []core.Value
	byHash  map[uint64][]fieldValueCount
}

func newFieldAccumulator() *fieldAccumulator {
	return &fieldAccumulator{byHash: make(map[uint64][]fieldValueCount)}
}

func (a *fieldAccumulator) add(v core.Value) {
	a.present++
	if v.Kind == core.KindNull {
		a.nulls++
	}
	a.values = append(a.values, v)
	h := core.HashValue(v)
	bucket := a.byHash[h]
	for i := range bucket {
		if core.EqualBSON(bucket[i].value, v) {
			bucket[i].count++
			a.byHash[h] = bucket
			return
		}
	}
	a.byHash[h] = append(bucket, fieldValueCount{value: v, count: 1})
}

var statsSizeBounds = []int64{64, 256, 1024, 4096, 16384, 65536, 262144, 1048576}

func sizeBucketIndex(n int) int {
	for i, bound := range statsSizeBounds {
		if int64(n) <= bound {
			return i
		}
	}
	return len(statsSizeBounds)
}

func newSizeHistogram() []SizeBucket {
	h := make([]SizeBucket, len(statsSizeBounds)+1)
	for i, bound := range statsSizeBounds {
		h[i].MaxBytes = bound
	}
	h[len(statsSizeBounds)].MaxBytes = -1
	return h
}

func mixCollectionSeed(seed uint64, collection string) uint64 {
	// FNV-1a over the collection name, mixed with the configured seed.
	h := uint64(statsSampleSeedMixBase)
	for i := 0; i < len(collection); i++ {
		h ^= uint64(collection[i])
		h *= 1099511628211
	}
	x := seed ^ h
	// splitmix64 finalizer for well-distributed deterministic seeds.
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	if x == 0 {
		x = 1
	}
	return x
}

func collectStatFieldValues(prefix string, v core.Value, depth int, out map[string]core.Value) {
	if depth > statsMaxFieldDepth {
		if prefix != "" {
			out[prefix] = v
		}
		return
	}
	if v.Kind == core.KindDocument && len(v.Doc) > 0 {
		for _, f := range v.Doc {
			path := f.Key
			if prefix != "" {
				path = prefix + "." + f.Key
			}
			collectStatFieldValues(path, f.Value, depth+1, out)
		}
		return
	}
	if prefix != "" {
		out[prefix] = v
	}
}

func scaleStatCount(n, sample, total uint64) uint64 {
	if n == 0 || sample == 0 || total == 0 {
		return 0
	}
	if sample == total {
		return n
	}
	scaled := uint64(math.Round(float64(n) * float64(total) / float64(sample)))
	if scaled > total {
		scaled = total
	}
	return scaled
}

// Analyze computes statistics for a collection.
func (s *StatsStore) Analyze(collection string, sampleSize int) (CollectionStats, error) {
	if strings.TrimSpace(collection) == "" {
		return CollectionStats{}, core.Newf(core.KindValidation, "stats analyze requires a collection name")
	}
	s.mu.RLock()
	source := s.source
	seed := s.seed
	defaultSample := s.defaultSampleSize
	epochProvider := s.epochProvider
	s.mu.RUnlock()
	if source == nil {
		return CollectionStats{}, core.Newf(core.KindValidation, "stats analyze requires a document source")
	}
	if sampleSize <= 0 {
		sampleSize = defaultSample
	}
	if sampleSize <= 0 {
		sampleSize = DefaultStatsSampleSize
	}

	rng := rand.New(rand.NewSource(int64(mixCollectionSeed(seed, collection) & 0x7fffffffffffffff)))
	reservoir := make([][]byte, 0, min(sampleSize, 1024))
	sizeHistogram := newSizeHistogram()
	var docCount uint64
	var totalBytes uint64

	err := source.ScanDocs(collection, storage.SnapshotTS(math.MaxUint64), func(rec storage.DocRecord) error {
		if rec.Deleted {
			return nil
		}
		docCount++
		size := len(rec.Bytes)
		totalBytes += uint64(size)
		sizeHistogram[sizeBucketIndex(size)].Count++

		if len(reservoir) < sampleSize {
			reservoir = append(reservoir, append([]byte(nil), rec.Bytes...))
			return nil
		}
		// Reservoir sampling: replace a slot with probability sampleSize/docCount.
		maxN := docCount
		if maxN > math.MaxInt64 {
			maxN = math.MaxInt64
		}
		if j := rng.Int63n(int64(maxN)); j < int64(sampleSize) {
			reservoir[j] = append([]byte(nil), rec.Bytes...)
		}
		return nil
	})
	if err != nil {
		return CollectionStats{}, err
	}

	sampleCount := uint64(len(reservoir))
	stats := CollectionStats{
		DocCount:      docCount,
		SizeHistogram: sizeHistogram,
		SampleCount:   sampleCount,
		Sampled:       docCount > sampleCount,
		Fields:        make(map[string]FieldStats),
	}
	if docCount > 0 {
		stats.AvgDocSize = float64(totalBytes) / float64(docCount)
	}

	accumulators := make(map[string]*fieldAccumulator)
	for _, raw := range reservoir {
		document, derr := codec.DecodeBSON(raw)
		if derr != nil {
			return CollectionStats{}, derr
		}
		values := make(map[string]core.Value)
		for _, f := range document {
			collectStatFieldValues(f.Key, f.Value, 0, values)
		}
		for path, val := range values {
			acc := accumulators[path]
			if acc == nil {
				acc = newFieldAccumulator()
				accumulators[path] = acc
			}
			acc.add(val)
		}
	}

	for path, acc := range accumulators {
		if acc.present == 0 {
			continue
		}
		fs := FieldStats{
			NullCount:    scaleStatCount(acc.nulls, sampleCount, docCount),
			MissingCount: scaleStatCount(sampleCount-acc.present, sampleCount, docCount),
		}
		distinct := uint64(0)
		type mcvCandidate struct {
			value core.Value
			count uint64
		}
		candidates := make([]mcvCandidate, 0, len(acc.byHash))
		for _, bucket := range acc.byHash {
			for _, vc := range bucket {
				distinct++
				candidates = append(candidates, mcvCandidate{value: vc.value, count: vc.count})
			}
		}
		fs.NDV = distinct
		sort.Slice(candidates, func(i, j int) bool {
			if candidates[i].count != candidates[j].count {
				return candidates[i].count > candidates[j].count
			}
			return core.CompareBSON(candidates[i].value, candidates[j].value) < 0
		})
		if len(candidates) > statsMaxMCV {
			candidates = candidates[:statsMaxMCV]
		}
		if sampleCount > 0 {
			fs.MCV = make([]MCVEntry, 0, len(candidates))
			for _, c := range candidates {
				fs.MCV = append(fs.MCV, MCVEntry{
					Value: EncodeStatValue(c.value),
					Freq:  float64(c.count) / float64(sampleCount),
				})
			}
		}
		if len(acc.values) > 0 {
			sorted := append([]core.Value(nil), acc.values...)
			sort.Slice(sorted, func(i, j int) bool {
				return core.CompareBSON(sorted[i], sorted[j]) < 0
			})
			fs.Min = EncodeStatValue(sorted[0])
			fs.Max = EncodeStatValue(sorted[len(sorted)-1])
			m := len(sorted)
			if m >= 2 && distinct > 1 {
				bins := m / 2
				if bins > statsMaxHistogramBins {
					bins = statsMaxHistogramBins
				}
				if bins < 1 {
					bins = 1
				}
				bounds := make([][]byte, 0, bins+1)
				counts := make([]uint64, 0, bins)
				bounds = append(bounds, EncodeStatValue(sorted[0]))
				for i := 0; i < bins; i++ {
					start := i * m / bins
					end := (i + 1) * m / bins
					counts = append(counts, uint64(end-start))
					if i == bins-1 {
						bounds = append(bounds, EncodeStatValue(sorted[m-1]))
					} else {
						bounds = append(bounds, EncodeStatValue(sorted[end]))
					}
				}
				fs.HistogramBounds = bounds
				fs.HistogramCounts = counts
			}
		}
		stats.Fields[path] = fs
	}

	if epochProvider != nil {
		stats.Epoch = epochProvider(collection)
	}

	s.mu.Lock()
	if s.stats == nil {
		s.stats = make(map[string]CollectionStats)
	}
	if s.dirty == nil {
		s.dirty = make(map[string]uint64)
	}
	s.stats[collection] = stats
	s.dirty[collection] = 0
	dir := s.statsDirLocked(collection)
	s.mu.Unlock()

	if dir != "" {
		if err := persistCollectionStats(dir, collection, stats); err != nil {
			return stats, err
		}
	}
	return stats, nil
}

func persistCollectionStats(dir, collection string, stats CollectionStats) error {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return core.Newf(core.KindIO, "create stats dir: %v", err)
	}
	payload, err := json.MarshalIndent(persistedCollectionStats{
		Version:    statsFormatVersion,
		Collection: collection,
		Epoch:      stats.Epoch,
		Stats:      stats,
	}, "", "  ")
	if err != nil {
		return core.Newf(core.KindInternal, "encode stats: %v", err)
	}
	tmp, err := os.CreateTemp(dir, ".stats-*.tmp")
	if err != nil {
		return core.Newf(core.KindIO, "create temp stats: %v", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if _, err := tmp.Write(payload); err != nil {
		cleanup()
		return core.Newf(core.KindIO, "write temp stats: %v", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return core.Newf(core.KindIO, "sync temp stats: %v", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return core.Newf(core.KindIO, "close temp stats: %v", err)
	}
	if err := os.Chmod(tmpName, 0644); err != nil {
		_ = os.Remove(tmpName)
		return core.Newf(core.KindIO, "chmod temp stats: %v", err)
	}
	finalPath := filepath.Join(dir, statsPersistFileName)
	if err := os.Rename(tmpName, finalPath); err != nil {
		_ = os.Remove(tmpName)
		return core.Newf(core.KindIO, "rename stats: %v", err)
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func loadPersistedStats(dir, collection string) (CollectionStats, bool, error) {
	if dir == "" {
		return CollectionStats{}, false, nil
	}
	raw, err := os.ReadFile(filepath.Join(dir, statsPersistFileName))
	if err != nil {
		if os.IsNotExist(err) {
			return CollectionStats{}, false, nil
		}
		return CollectionStats{}, false, core.Newf(core.KindIO, "read stats: %v", err)
	}
	var p persistedCollectionStats
	if err := json.Unmarshal(raw, &p); err != nil {
		return CollectionStats{}, false, core.Newf(core.KindCorrupt, "parse stats: %v", err)
	}
	if p.Version != statsFormatVersion {
		return CollectionStats{}, false, core.Newf(core.KindCorrupt, "unsupported stats version %d", p.Version)
	}
	if p.Collection != "" && p.Collection != collection {
		return CollectionStats{}, false, core.Newf(core.KindCorrupt, "stats collection mismatch: %q != %q", p.Collection, collection)
	}
	if p.Stats.Fields == nil {
		p.Stats.Fields = make(map[string]FieldStats)
	}
	if p.Epoch > p.Stats.Epoch {
		p.Stats.Epoch = p.Epoch
	}
	return p.Stats, true, nil
}

// Persist writes the cached statistics for a collection to disk atomically.
func (s *StatsStore) Persist(collection string) error {
	s.mu.RLock()
	stats, ok := s.stats[collection]
	dir := s.statsDirLocked(collection)
	s.mu.RUnlock()
	if !ok {
		return core.Newf(core.KindNotFound, "no stats for collection %q", collection)
	}
	if dir == "" {
		return core.Newf(core.KindValidation, "stats persistence disabled (empty data dir)")
	}
	return persistCollectionStats(dir, collection, stats)
}

// SetStats injects statistics into the cache (also used after external
// collection of facts). It does not write to disk until Persist is called.
func (s *StatsStore) SetStats(collection string, stats CollectionStats) {
	if stats.Fields == nil {
		stats.Fields = make(map[string]FieldStats)
	}
	if stats.SampleCount == 0 && stats.DocCount > 0 {
		stats.SampleCount = stats.DocCount
	}
	s.mu.Lock()
	if s.stats == nil {
		s.stats = make(map[string]CollectionStats)
	}
	if s.dirty == nil {
		s.dirty = make(map[string]uint64)
	}
	s.stats[collection] = stats
	s.dirty[collection] = 0
	s.mu.Unlock()
}

// CollectionStats implements StatsCatalog. It returns cached/persisted stats
// and lazily analyzes when missing or when the write-delta threshold or epoch
// has invalidated the cached entry.
func (s *StatsStore) CollectionStats(collection string) (CollectionStats, bool) {
	s.mu.RLock()
	stats, ok := s.stats[collection]
	source := s.source
	dirty := s.dirty[collection]
	threshold := s.refreshThreshold
	defaultSample := s.defaultSampleSize
	epochProvider := s.epochProvider
	dir := s.statsDirLocked(collection)
	s.mu.RUnlock()

	if !ok && dir != "" {
		loaded, found, err := loadPersistedStats(dir, collection)
		if err == nil && found {
			s.mu.Lock()
			s.stats[collection] = loaded
			s.mu.Unlock()
			stats, ok = loaded, true
		}
	}

	if ok && epochProvider != nil {
		if current := epochProvider(collection); current != stats.Epoch {
			// DDL change invalidated persisted/cached stats.
			s.mu.Lock()
			delete(s.stats, collection)
			delete(s.dirty, collection)
			s.mu.Unlock()
			if dir != "" {
				_ = os.Remove(filepath.Join(dir, statsPersistFileName))
			}
			ok = false
			dirty = 0
		}
	}

	needRefresh := !ok || (dirty > 0 && dirty >= threshold)
	if needRefresh && source != nil {
		refreshed, err := s.Analyze(collection, defaultSample)
		if err == nil {
			return refreshed, true
		}
		if ok {
			return stats, true
		}
		return CollectionStats{}, false
	}
	if !ok {
		return CollectionStats{}, false
	}
	return stats, true
}

// Selectivity estimates the fraction of documents matching a predicate on a
// field using the collection's analyzed/persisted statistics. Unknown
// collections or predicates fall back to the cost model defaults.
func (s *StatsStore) Selectivity(collection, field string, pred StatsPredicate) float64 {
	cm := DefaultCostModel()
	stats, ok := s.CollectionStats(collection)
	if !ok || stats.DocCount == 0 {
		return 0
	}
	op := strings.ToLower(strings.TrimSpace(pred.Op))
	switch op {
	case "", "eq", "$eq":
		return EqSelectivity(stats, field, pred.Value, cm)
	case "ne", "$ne":
		return clampSel(1-EqSelectivity(stats, field, pred.Value, cm), stats.DocCount)
	case "in", "$in":
		var total float64
		for _, v := range pred.Values {
			total += EqSelectivity(stats, field, v, cm)
		}
		return clampSel(total, stats.DocCount)
	case "nin", "$nin":
		var total float64
		for _, v := range pred.Values {
			total += EqSelectivity(stats, field, v, cm)
		}
		return clampSel(1-total, stats.DocCount)
	case "gt", "$gt", "gte", "$gte":
		return RangeSelectivity(stats, field, pred.Value, core.Value{}, true, false, cm)
	case "lt", "$lt", "lte", "$lte":
		return RangeSelectivity(stats, field, core.Value{}, pred.Value, false, true, cm)
	case "range":
		return RangeSelectivity(stats, field, pred.Low, pred.High, pred.HasLow, pred.HasHigh, cm)
	case "exists", "$exists":
		fs, ok := stats.Fields[field]
		if !ok {
			if pred.Exists {
				return 0
			}
			return 1
		}
		missing := float64(fs.MissingCount)
		if stats.DocCount > 0 {
			missing /= float64(stats.DocCount)
		}
		if pred.Exists {
			return clampSel(1-missing, stats.DocCount)
		}
		return clampSel(missing, stats.DocCount)
	case "regex", "$regex":
		// Conservative default; regex selectivity is not derivable from MCV.
		return clampSel(cm.DefaultEqSelectivity, stats.DocCount)
	default:
		return clampSel(cm.DefaultEqSelectivity, stats.DocCount)
	}
}

// EstimateGroupCard estimates the number of distinct groups produced by
// grouping on fields using field NDV values. Multiple fields use the product of
// their NDVs capped at the collection document count.
func (s *StatsStore) EstimateGroupCard(collection string, fields ...string) float64 {
	stats, ok := s.CollectionStats(collection)
	if !ok {
		return 0
	}
	return stats.EstimateGroupCard(fields...)
}

// EstimateGroupCard estimates distinct groups for this collection's stats.
func (cs CollectionStats) EstimateGroupCard(fields ...string) float64 {
	if cs.DocCount == 0 || len(fields) == 0 {
		return 0
	}
	card := 1.0
	for _, f := range fields {
		fs, ok := cs.Fields[f]
		if !ok {
			// Unknown field: assume worst case, one group per document.
			return float64(cs.DocCount)
		}
		ndv := float64(fs.NDV)
		if ndv < 1 {
			ndv = 1
		}
		card *= ndv
		if card >= float64(cs.DocCount) {
			return float64(cs.DocCount)
		}
	}
	if card < 1 {
		card = 1
	}
	if card > float64(cs.DocCount) {
		card = float64(cs.DocCount)
	}
	return card
}

// EstimateFilterSelectivityFromStats is a convenience wrapper around the
// doc.Filter-aware estimator using a stored collection's stats.
func (s *StatsStore) EstimateFilterSelectivityFromStats(collection string, f *doc.Filter) float64 {
	stats, ok := s.CollectionStats(collection)
	if !ok {
		return 0.5
	}
	return EstimateFilterSelectivity(f, stats)
}
