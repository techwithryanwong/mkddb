package timeseries

import (
	"bytes"
	"math"
	"sort"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

type TimeSeriesConfig struct {
	TimeField      string
	MetaField      string
	Granularity    string
	BucketSpanSecs uint64
}

func DefaultTimeSeriesConfig() TimeSeriesConfig {
	return TimeSeriesConfig{TimeField: "ts", Granularity: "seconds"}
}

const maxBucketPoints = 1000
const targetBucketBytes = 50 * 1024

type Point struct {
	TimeMS  int64
	Encoded []byte
	Meta    string
}

type BucketInfo struct {
	Meta                 string
	MinTimeMS, MaxTimeMS int64
	Count                int
	Sealed               bool
}

type bucket struct {
	info     BucketInfo
	times    []int64
	ends     []uint32
	data     []byte
	rawBytes int
}

type series struct {
	windows []int64
	buckets map[int64][]*bucket
	span    int64
	pending []Point
	frozen  bool
}

const minAdaptiveSpanMS = 1000
const adaptiveSamplePoints = 8

// BucketStore keeps one time and one payload column per bucket. The zero value
// uses second granularity. Sealed payload columns are compressed in memory.
type BucketStore struct {
	mu     sync.RWMutex
	cfg    TimeSeriesConfig
	span   int64
	series map[string]*series
}

func NewBucketStore(cfg TimeSeriesConfig) (*BucketStore, error) {
	if cfg.TimeField == "" {
		cfg.TimeField = "ts"
	}
	var span uint64
	switch cfg.Granularity {
	case "", "seconds":
		span = 3600
	case "minutes":
		span = 24 * 3600
	case "hours":
		span = 30 * 24 * 3600
	default:
		return nil, core.Newf(core.KindValidation, "unknown time-series granularity %q", cfg.Granularity)
	}
	if cfg.BucketSpanSecs != 0 {
		span = cfg.BucketSpanSecs
	}
	if span > math.MaxInt64/1000 {
		return nil, core.Newf(core.KindValidation, "time-series bucket span too large")
	}
	if _, err := codec.ParsePath(cfg.TimeField); err != nil {
		return nil, err
	}
	if cfg.MetaField != "" {
		if _, err := codec.ParsePath(cfg.MetaField); err != nil {
			return nil, err
		}
	}
	return &BucketStore{cfg: cfg, span: int64(span) * 1000, series: make(map[string]*series)}, nil
}

func bucketWindow(ts, span int64) int64 {
	window := ts / span
	if ts%span < 0 {
		window--
	}
	return window
}

func chooseAdaptiveSpan(defaultSpan int64, points []Point) int64 {
	if defaultSpan <= 0 {
		defaultSpan = 3600000
	}
	if len(points) < 2 {
		return defaultSpan
	}
	minT, maxT := points[0].TimeMS, points[0].TimeMS
	for _, p := range points[1:] {
		minT = min(minT, p.TimeMS)
		maxT = max(maxT, p.TimeMS)
	}
	rangeMS := maxT - minT
	if rangeMS <= 0 {
		return min(defaultSpan, minAdaptiveSpanMS)
	}
	span := rangeMS * int64(maxBucketPoints/2) / int64(len(points))
	if span < minAdaptiveSpanMS {
		span = minAdaptiveSpanMS
	}
	if span > defaultSpan {
		span = defaultSpan
	}
	return span
}

func (s *series) bucketSpan(fallback int64) int64 {
	if s != nil && s.span > 0 {
		return s.span
	}
	if fallback > 0 {
		return fallback
	}
	return 3600000
}

func (b *BucketStore) seriesLocked(meta string) *series {
	s := b.series[meta]
	if s == nil {
		s = &series{buckets: make(map[int64][]*bucket)}
		if b.cfg.BucketSpanSecs != 0 {
			s.span = b.span
			s.frozen = true
		}
		b.series[meta] = s
	}
	return s
}

func (b *BucketStore) insertLocked(s *series, p Point) {
	span := s.bucketSpan(b.span)
	window := bucketWindow(p.TimeMS, span)
	list := s.buckets[window]
	var target *bucket
	if len(list) > 0 {
		target = list[len(list)-1]
	}
	if target == nil || target.info.Sealed || target.rawBytes+len(p.Encoded) > targetBucketBytes && target.info.Count > 0 {
		if target != nil {
			target.seal()
		}
		if len(list) == 0 {
			pos := sort.Search(len(s.windows), func(i int) bool { return s.windows[i] >= window })
			s.windows = append(s.windows, 0)
			copy(s.windows[pos+1:], s.windows[pos:])
			s.windows[pos] = window
		}
		target = &bucket{info: BucketInfo{Meta: p.Meta, MinTimeMS: p.TimeMS, MaxTimeMS: p.TimeMS}}
		s.buckets[window] = append(list, target)
	}
	target.info.MinTimeMS = min(target.info.MinTimeMS, p.TimeMS)
	target.info.MaxTimeMS = max(target.info.MaxTimeMS, p.TimeMS)
	target.times = append(target.times, p.TimeMS)
	target.data = append(target.data, p.Encoded...)
	target.rawBytes += len(p.Encoded)
	target.ends = append(target.ends, uint32(len(target.data)))
	target.info.Count++
	if target.info.Count >= maxBucketPoints || target.rawBytes >= targetBucketBytes {
		target.seal()
	}
}

func (b *BucketStore) flushSeriesLocked(s *series) {
	if s == nil || len(s.pending) == 0 {
		return
	}
	if !s.frozen {
		s.span = chooseAdaptiveSpan(b.span, s.pending)
		s.frozen = true
	}
	pending := s.pending
	s.pending = nil
	for _, p := range pending {
		b.insertLocked(s, p)
	}
}

func (b *BucketStore) flushAllLocked() {
	for _, s := range b.series {
		b.flushSeriesLocked(s)
	}
}

func (b *BucketStore) Append(points []Point) error {
	for _, p := range points {
		if len(p.Encoded) > core.MaxDocumentBytes {
			return core.Newf(core.KindValidation, "time-series point exceeds document limit")
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.series == nil {
		b.series = make(map[string]*series)
		b.span = 3600000
		b.cfg = DefaultTimeSeriesConfig()
	}
	for _, p := range points {
		s := b.seriesLocked(p.Meta)
		if s.frozen || b.cfg.BucketSpanSecs != 0 {
			if !s.frozen {
				s.span = b.span
				s.frozen = true
			}
			b.flushSeriesLocked(s)
			b.insertLocked(s, p)
			continue
		}
		s.pending = append(s.pending, p)
		if len(s.pending) >= adaptiveSamplePoints {
			b.flushSeriesLocked(s)
		}
	}
	return nil
}

// Sealing compacts finalized columns. A late point still uses its original
// time window and an available bucket in that window.
func (b *bucket) seal() {
	if b.info.Sealed {
		return
	}
	b.info.Sealed = true
	if len(b.data) == 0 {
		return
	}
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		return
	}
	compressed := encoder.EncodeAll(b.data, nil)
	_ = encoder.Close()
	if len(compressed) < len(b.data) {
		b.data = compressed
	}
}

func (b *BucketStore) SealBefore(beforeMS int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.flushAllLocked()
	for _, s := range b.series {
		for _, window := range s.windows {
			for _, bucket := range s.buckets[window] {
				if bucket.info.MaxTimeMS < beforeMS {
					bucket.seal()
				}
			}
		}
	}
}

type BucketScanStats struct{ BucketsRead, PointsRead uint64 }

// VisitRange prunes by meta, window and bucket zone maps before decoding a
// single matching payload column at a time. Callbacks may retain the point.
func (b *BucketStore) VisitRange(meta *string, fromMS, toMS int64, visit func(Point) error) (BucketScanStats, error) {
	var stats BucketScanStats
	if fromMS > toMS || visit == nil {
		return stats, core.Newf(core.KindValidation, "invalid time-series range")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.flushAllLocked()
	if len(b.series) == 0 {
		return stats, nil
	}
	var decoder *zstd.Decoder
	defer func() {
		if decoder != nil {
			decoder.Close()
		}
	}()
	scan := func(s *series) error {
		if s == nil {
			return nil
		}
		span := s.bucketSpan(b.span)
		first, last := bucketWindow(fromMS, span), bucketWindow(toMS, span)
		i := sort.Search(len(s.windows), func(i int) bool { return s.windows[i] >= first })
		for ; i < len(s.windows) && s.windows[i] <= last; i++ {
			for _, bucket := range s.buckets[s.windows[i]] {
				if bucket.info.MaxTimeMS < fromMS || bucket.info.MinTimeMS > toMS {
					continue
				}
				stats.BucketsRead++
				data := bucket.data
				if len(data) != bucket.rawBytes {
					if decoder == nil {
						var err error
						decoder, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(32<<20))
						if err != nil {
							return err
						}
					}
					var err error
					data, err = decoder.DecodeAll(data, nil)
					if err != nil {
						return err
					}
				}
				var start uint32
				for j, ts := range bucket.times {
					end := bucket.ends[j]
					if ts >= fromMS && ts <= toMS {
						stats.PointsRead++
						if err := visit(Point{TimeMS: ts, Meta: bucket.info.Meta, Encoded: bytes.Clone(data[start:end])}); err != nil {
							return err
						}
					}
					start = end
				}
			}
		}
		return nil
	}
	if meta != nil {
		err := scan(b.series[*meta])
		return stats, err
	}
	names := make([]string, 0, len(b.series))
	for name := range b.series {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if err := scan(b.series[name]); err != nil {
			return stats, err
		}
	}
	return stats, nil
}

func (b *BucketStore) ScanRange(fromMS, toMS int64) ([][]byte, error) {
	var data [][]byte
	_, err := b.VisitRange(nil, fromMS, toMS, func(p Point) error { data = append(data, p.Encoded); return nil })
	return data, err
}

func (b *BucketStore) BucketMetadata() []BucketInfo {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.flushAllLocked()
	var out []BucketInfo
	for _, s := range b.series {
		for _, window := range s.windows {
			for _, bucket := range s.buckets[window] {
				out = append(out, bucket.info)
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Meta != out[j].Meta {
			return out[i].Meta < out[j].Meta
		}
		return out[i].MinTimeMS < out[j].MinTimeMS
	})
	return out
}

func (b *BucketStore) AppendDocument(d core.Document) error {
	b.mu.RLock()
	cfg := b.cfg
	b.mu.RUnlock()
	if cfg.TimeField == "" {
		cfg = DefaultTimeSeriesConfig()
	}
	path, _ := codec.ParsePath(cfg.TimeField)
	ts, ok := codec.GetPath(d, path)
	if !ok || ts.Kind != core.KindDateTime {
		return core.Newf(core.KindValidation, "time-series field %q must be a date", cfg.TimeField)
	}
	var meta string
	if cfg.MetaField != "" {
		path, _ := codec.ParsePath(cfg.MetaField)
		v, _ := codec.GetPath(d, path)
		encoded, err := codec.ToExtendedJSON(core.Document{{Key: "meta", Value: v}})
		if err != nil {
			return err
		}
		meta = encoded
	}
	data, err := codec.EncodeBSON(d)
	if err != nil {
		return err
	}
	return b.Append([]Point{{TimeMS: ts.TimeMs, Meta: meta, Encoded: data}})
}

// VisitDocuments exposes bucket rows to the document collection query path.
func (b *BucketStore) VisitDocuments(meta *string, fromMS, toMS int64, visit func(core.Document) error) (BucketScanStats, error) {
	if visit == nil {
		return BucketScanStats{}, core.Newf(core.KindValidation, "missing time-series document visitor")
	}
	return b.VisitRange(meta, fromMS, toMS, func(point Point) error {
		row, err := codec.DecodeBSON(point.Encoded)
		if err != nil {
			return err
		}
		return visit(row)
	})
}
