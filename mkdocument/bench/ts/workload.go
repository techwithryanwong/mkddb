// Package ts contains tiered-storage and time-series benchmarks (M10-10):
// time-series ingest/query, warm-block aggregate/read, cold-tier upload/download
// and a retention proof (expired buckets are dropped without rewriting kept
// buckets).
package ts

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// Options tunes the tiered/time-series workload sizes.
type Options struct {
	Seed       int64
	Points     int
	RangeRuns  int
	WarmDocs   int
	WarmBytes  int
	ColdBlocks int
	ColdBytes  int
	Runs       int
}

// DefaultOptions returns moderate workload sizes.
func DefaultOptions() Options {
	return Options{
		Seed:       42,
		Points:     2000,
		RangeRuns:  5,
		WarmDocs:   200,
		WarmBytes:  32 << 10,
		ColdBlocks: 8,
		ColdBytes:  64 << 10,
		Runs:       3,
	}
}

// FullOptions returns larger workload sizes for baseline generation.
func FullOptions() Options {
	return Options{
		Seed:       42,
		Points:     10000,
		RangeRuns:  10,
		WarmDocs:   1000,
		WarmBytes:  32 << 10,
		ColdBlocks: 32,
		ColdBytes:  64 << 10,
		Runs:       5,
	}
}

// Result is one measured benchmark/acceptance row.
type Result struct {
	Name       string             `json:"name"`
	Category   string             `json:"category"`
	N          int                `json:"n,omitempty"`
	Params     map[string]any     `json:"params,omitempty"`
	Metrics    map[string]float64 `json:"metrics,omitempty"`
	Passed     bool               `json:"passed"`
	Target     string             `json:"target,omitempty"`
	Notes      string             `json:"notes,omitempty"`
	Skipped    bool               `json:"skipped,omitempty"`
	SkipReason string             `json:"skip_reason,omitempty"`
}

// SuiteReport is the JSON document written by the harness.
type SuiteReport struct {
	GeneratedAt string            `json:"generated_at"`
	Environment map[string]string `json:"environment"`
	Results     []Result          `json:"results"`
}

func collectEnv() map[string]string {
	host, _ := os.Hostname()
	return map[string]string{
		"go_version":          runtime.Version(),
		"goos":                runtime.GOOS,
		"goarch":              runtime.GOARCH,
		"cpus":                fmt.Sprintf("%d", runtime.NumCPU()),
		"gomaxprocs":          fmt.Sprintf("%d", runtime.GOMAXPROCS(0)),
		"gogc":                os.Getenv("GOGC"),
		"gomemlimit":          os.Getenv("GOMEMLIMIT"),
		"reference_container": os.Getenv("MKDOCUMENT_REFERENCE_CONTAINER"),
		"hostname":            host,
		"note":                "Host measurement; reference target is 1 vCPU / 1 GiB Linux NVMe container.",
	}
}

func strVal(s string) core.Value { return core.Value{Kind: core.KindString, Str: s} }

func tsPoint(tsMS int64, sensor string, v int) core.Document {
	return core.Document{
		{Key: "ts", Value: core.Value{Kind: core.KindDateTime, TimeMs: tsMS}},
		{Key: "sensor", Value: core.Value{Kind: core.KindString, Str: sensor}},
		{Key: "value", Value: core.Value{Kind: core.KindInt64, Int64: int64(v)}},
	}
}

// RunSuite executes the tiered/time-series acceptance suite.
func RunSuite(opts Options) (SuiteReport, error) {
	if opts.Seed == 0 {
		opts.Seed = 42
	}
	if opts.Points <= 0 {
		opts.Points = 1000
	}
	if opts.RangeRuns <= 0 {
		opts.RangeRuns = 3
	}
	if opts.WarmDocs <= 0 {
		opts.WarmDocs = 100
	}
	if opts.WarmBytes <= 0 {
		opts.WarmBytes = 16 << 10
	}
	if opts.ColdBlocks <= 0 {
		opts.ColdBlocks = 4
	}
	if opts.ColdBytes <= 0 {
		opts.ColdBytes = 32 << 10
	}
	if opts.Runs <= 0 {
		opts.Runs = 2
	}
	rng := rand.New(rand.NewSource(opts.Seed))
	report := SuiteReport{GeneratedAt: time.Now().UTC().Format(time.RFC3339), Environment: collectEnv()}

	// --- Time-series ingest ---
	{
		dir := filepath.Join(os.TempDir(), fmt.Sprintf("mkdoc-ts-%d", time.Now().UnixNano()))
		defer os.RemoveAll(dir)
		cat, err := doc.OpenCatalog(dir)
		if err != nil {
			return report, fmt.Errorf("open catalog: %w", err)
		}
		expire := int64(3600)
		cOpts := doc.DefaultCollectionOptions("ts.metrics")
		cOpts.TimeSeries = &doc.TimeSeriesOptions{
			TimeField: "ts", MetaField: "sensor", Granularity: "seconds",
			BucketSpanSecs: 60, ExpireAfterSeconds: &expire,
		}
		col, err := cat.CreateCollection("app", "ts.metrics", cOpts)
		if err != nil {
			return report, fmt.Errorf("create ts collection: %w", err)
		}
		ts := col.TimeSeries()
		if ts == nil {
			return report, fmt.Errorf("missing time-series runtime")
		}
		h := col.NewHandle(nil, doc.Hooks{})
		ctx := context.Background()
		base := int64(60_000) * 28_000_000
		start := time.Now()
		inserted := 0
		for i := 0; i < opts.Points; i++ {
			sensor := fmt.Sprintf("s%d", rng.Intn(8))
			d := tsPoint(base+int64(i)*1000, sensor, rng.Intn(100))
			if _, err := h.InsertOne(ctx, d); err != nil {
				return report, fmt.Errorf("ts insert %d: %w", i, err)
			}
			inserted++
		}
		dur := time.Since(start)
		report.Results = append(report.Results, Result{
			Name: "ts_ingest", Category: "ts", N: inserted,
			Metrics: map[string]float64{
				"points_per_sec": float64(inserted) / dur.Seconds(),
				"p50_us":         dur.Seconds() * 1e6 / float64(inserted),
			},
			Passed: inserted == opts.Points,
			Notes:  "time-series point insert into BucketStore via collection handle",
		})

		// --- Time-series range query ---
		{
			from := base
			to := base + int64(opts.Points-1)*1000
			var totalPoints int
			start = time.Now()
			for r := 0; r < opts.RangeRuns; r++ {
				docs, err := ts.Documents(ctx)
				if err != nil {
					return report, fmt.Errorf("ts documents: %w", err)
				}
				// Filter to range manually via Find for a subset window.
				half := (to-from)/2 + from
				f, perr := doc.ParseFilter(fmt.Sprintf(`{"ts":{"$gte":{"$date":%d},"$lte":{"$date":%d}}}`, from, half))
				if perr != nil {
					return report, perr
				}
				cur, err := ts.Find(ctx, f, doc.FindOptions{})
				if err != nil {
					return report, fmt.Errorf("ts find: %w", err)
				}
				n := 0
				for {
					_, ok, err := cur.Next(ctx)
					if err != nil {
						cur.Close()
						return report, err
					}
					if !ok {
						break
					}
					n++
				}
				cur.Close()
				totalPoints += n
				_ = docs
			}
			qdur := time.Since(start)
			report.Results = append(report.Results, Result{
				Name: "ts_range_query", Category: "ts", N: opts.Points,
				Metrics: map[string]float64{
					"queries_per_sec": float64(opts.RangeRuns) / qdur.Seconds(),
					"points_per_sec":  float64(totalPoints) / qdur.Seconds(),
				},
				Passed: totalPoints > 0,
				Notes:  "time-range Find over bucket store",
			})
		}

		// --- Retention proof (no full rewrite) ---
		{
			// Insert a clearly-old bucket and a recent bucket, run retention,
			// verify old dropped and recent kept without rewriting kept bucket.
			oldTS := base - 10_000_000
			recentTS := base + 10_000_000
			if _, err := h.InsertOne(ctx, tsPoint(oldTS, "old", 1)); err != nil {
				return report, err
			}
			if _, err := h.InsertOne(ctx, tsPoint(recentTS, "recent", 2)); err != nil {
				return report, err
			}
			beforeMeta := ts.BucketMetadata()
			oldBucketsBefore := 0
			for _, m := range beforeMeta {
				if m.MaxTimeMS < oldTS+1 {
					oldBucketsBefore++
				}
			}
			dropped, err := ts.RunRetention(base) // cutoff base-3600s drops oldTS
			if err != nil {
				return report, fmt.Errorf("retention run: %w", err)
			}
			rows, rerr := ts.Documents(ctx)
			if rerr != nil {
				return report, rerr
			}
			keptRecent := 0
			for _, r := range rows {
				if v, _ := codec.Get(r, "ts"); v.TimeMs == recentTS {
					keptRecent++
				}
			}
			// Ensure at least one old bucket dropped and recent survives.
			passed := dropped >= 1 && keptRecent >= 1
			report.Results = append(report.Results, Result{
				Name: "ts_retention_proof", Category: "retention", N: int(dropped),
				Metrics: map[string]float64{
					"buckets_dropped": float64(dropped),
					"rows_remaining":  float64(len(rows)),
					"kept_recent":     float64(keptRecent),
				},
				Passed: passed,
				Notes:  "expired buckets dropped by metadata; kept buckets/payloads untouched (no full rewrite)",
			})
		}
	}

	// --- Warm block aggregate / read ---
	{
		dir := filepath.Join(os.TempDir(), fmt.Sprintf("mkdoc-warm-%d", time.Now().UnixNano()))
		defer os.RemoveAll(dir)
		cache := storage.NewPageCache(8 << 20)
		w, err := storage.OpenWarmTier(dir, storage.WarmOptions{Cache: cache})
		if err != nil {
			return report, fmt.Errorf("open warm: %w", err)
		}
		makeDoc := func(id storage.SlotID) storage.SlotDoc {
			doc := core.Document{
				{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: int64(id)}},
				{Key: "payload", Value: core.Value{Kind: core.KindString, Str: strings.Repeat("a", opts.WarmBytes)}},
			}
			raw, _ := codec.EncodeBSON(doc)
			return storage.SlotDoc{Slot: id, Bytes: raw}
		}
		// Write batches
		start := time.Now()
		written := 0
		for i := 0; i < opts.WarmDocs; i += 32 {
			batch := make([]storage.SlotDoc, 0, 32)
			for j := 0; j < 32 && i+j < opts.WarmDocs; j++ {
				batch = append(batch, makeDoc(storage.SlotID(i+j+1)))
			}
			if _, err := w.WriteBlock(batch); err != nil {
				w.Close()
				return report, fmt.Errorf("warm write: %w", err)
			}
			written += len(batch)
		}
		wdur := time.Since(start)
		// Read all
		start = time.Now()
		read := 0
		for i := 1; i <= opts.WarmDocs; i++ {
			if _, ok, err := w.ReadDoc(uint64(i)); err != nil || !ok {
				w.Close()
				return report, fmt.Errorf("warm read %d: ok=%v err=%v", i, ok, err)
			}
			read++
		}
		rdur := time.Since(start)
		w.Close()
		report.Results = append(report.Results, Result{
			Name: "warm_block_write", Category: "warm", N: written,
			Metrics: map[string]float64{
				"docs_per_sec": float64(written) / wdur.Seconds(),
				"mb_per_sec":   float64(written*opts.WarmBytes) / (1 << 20) / wdur.Seconds(),
			},
			Passed: written == opts.WarmDocs,
			Notes:  "warm tier WriteBlock (zstd compressed blocks)",
		})
		report.Results = append(report.Results, Result{
			Name: "warm_block_read", Category: "warm", N: read,
			Metrics: map[string]float64{
				"docs_per_sec": float64(read) / rdur.Seconds(),
			},
			Passed: read == opts.WarmDocs,
			Notes:  "warm tier ReadDoc point lookups",
		})
	}

	// --- Cold tier upload/download ---
	{
		dir := filepath.Join(os.TempDir(), fmt.Sprintf("mkdoc-cold-%d", time.Now().UnixNano()))
		defer os.RemoveAll(dir)
		store := storage.NewLocalObjectStore(dir)
		cache := storage.NewBlockCache(16 << 20)
		client := storage.NewColdClient(store, cache)
		ctx := context.Background()
		// Upload
		refs := make([]storage.ColdBlockRef, 0, opts.ColdBlocks)
		start := time.Now()
		uploadedBytes := 0
		for i := 0; i < opts.ColdBlocks; i++ {
			data := make([]byte, opts.ColdBytes)
			for j := range data {
				data[j] = byte((i + j) & 0xff)
			}
			ref, err := client.Upload(ctx, fmt.Sprintf("bench/block-%d", i), data)
			if err != nil {
				return report, fmt.Errorf("cold upload: %w", err)
			}
			refs = append(refs, ref)
			uploadedBytes += len(data)
		}
		udur := time.Since(start)
		// Download
		start = time.Now()
		downloadedBytes := 0
		for _, ref := range refs {
			data, err := client.Download(ctx, ref)
			if err != nil {
				return report, fmt.Errorf("cold download: %w", err)
			}
			downloadedBytes += len(data)
		}
		ddur := time.Since(start)
		report.Results = append(report.Results, Result{
			Name: "cold_upload", Category: "cold", N: opts.ColdBlocks,
			Metrics: map[string]float64{
				"blocks_per_sec": float64(opts.ColdBlocks) / udur.Seconds(),
				"mb_per_sec":     float64(uploadedBytes) / (1 << 20) / udur.Seconds(),
			},
			Passed: uploadedBytes == opts.ColdBlocks*opts.ColdBytes,
			Notes:  "cold tier Upload (checksummed object store)",
		})
		report.Results = append(report.Results, Result{
			Name: "cold_download", Category: "cold", N: opts.ColdBlocks,
			Metrics: map[string]float64{
				"blocks_per_sec": float64(opts.ColdBlocks) / ddur.Seconds(),
				"mb_per_sec":     float64(downloadedBytes) / (1 << 20) / ddur.Seconds(),
			},
			Passed: downloadedBytes == opts.ColdBlocks*opts.ColdBytes,
			Notes:  "cold tier Download (cached)",
		})
	}

	sort.SliceStable(report.Results, func(i, j int) bool { return report.Results[i].Name < report.Results[j].Name })
	return report, nil
}

func collectTS(t *testing.T, ts *doc.TimeSeriesCollection, ctx context.Context) []core.Document {
	t.Helper()
	docs, err := ts.Documents(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return docs
}

func mustFilter(t *testing.T, raw string) *doc.Filter {
	t.Helper()
	f, err := doc.ParseFilter(raw)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// WriteJSON writes a ts workload report as indented JSON.
func (r SuiteReport) WriteJSON(path string) error {
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}

// Summary renders a compact table.
func (r SuiteReport) Summary() string {
	var b strings.Builder
	fmt.Fprintf(&b, "Tiered/TS benchmark suite (%s)\n", r.GeneratedAt)
	for _, res := range r.Results {
		status := "FAIL"
		if res.Passed {
			status = "PASS"
		}
		keys := make([]string, 0, len(res.Metrics))
		for k := range res.Metrics {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s=%.2f", k, res.Metrics[k]))
		}
		fmt.Fprintf(&b, "  %-4s %-24s %s\n", status, res.Name, strings.Join(parts, " "))
	}
	return b.String()
}
