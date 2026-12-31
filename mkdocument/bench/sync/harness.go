// Package sync contains the M11-12 offline sync benchmark harness: push/pull
// batch throughput and latency, conflict/rebase mix, bootstrap, idempotency
// replay, outbox depth/cache eviction and sharded scope merge.
package sync

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/edge"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/shard"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/txn"
)

const (
	targetPullP95MS       = 300.0
	targetPushP95MS       = 400.0
	targetConflictP95MS   = 600.0
	targetBootstrapDocsPS = 2000.0
	targetStreamP95MS     = 100.0
	targetOutboxFlushMS   = 5000.0
	targetPullBytes       = 8 << 20
)

// Options tunes dataset sizes. Defaults stay modest so `go test -race` finishes
// quickly; set Full for the BENCHMARKS §2.1 100k-doc bootstrap / 10k outbox.
type Options struct {
	Seed        int64
	DocBytes    int
	PullN       int
	PushN       int
	ConflictMix float64
	BootstrapN  int
	OutboxN     int
	MergeN      int
	StreamN     int
	Runs        int
	Full        bool
	GateTargets bool
}

// DefaultOptions returns a routine acceptance suite.
func DefaultOptions() Options {
	return Options{
		Seed:        42,
		DocBytes:    1024,
		PullN:       1000,
		PushN:       256,
		ConflictMix: 0.30,
		BootstrapN:  2000,
		OutboxN:     1024,
		MergeN:      3000,
		StreamN:     20,
		Runs:        5,
	}
}

// FullOptions returns BENCHMARKS §2.1 dataset sizes.
func FullOptions() Options {
	opts := DefaultOptions()
	opts.Full = true
	opts.BootstrapN = 100_000
	opts.OutboxN = 10_000
	opts.MergeN = 12_000
	return opts
}

// Result is one measured benchmark row.
type Result struct {
	Name    string             `json:"name"`
	N       int                `json:"n,omitempty"`
	Params  map[string]any     `json:"params,omitempty"`
	Metrics map[string]float64 `json:"metrics,omitempty"`
	Passed  bool               `json:"passed"`
	Target  string             `json:"target,omitempty"`
	Notes   string             `json:"notes,omitempty"`
}

// SuiteReport is the JSON document written by the harness.
type SuiteReport struct {
	GeneratedAt string            `json:"generated_at"`
	Environment map[string]string `json:"environment"`
	Results     []Result          `json:"results"`
	Sync        SyncCounters      `json:"sync"`
}

// SyncCounters are the extra sync metrics BENCHMARKS §2.1 requires.
type SyncCounters struct {
	OutboxDepth        int            `json:"outbox_depth"`
	ConflictsByPolicy  map[string]int `json:"conflicts_by_policy"`
	ResyncCount        int            `json:"resync_count"`
	IdempotencyHitRate float64        `json:"idempotency_hit_rate"`
	IdempotencyHits    int            `json:"idempotency_hits"`
	IdempotencyLookups int            `json:"idempotency_lookups"`
}

func collectEnvironment() map[string]string {
	host, _ := os.Hostname()
	return map[string]string{
		"go_version":     runtime.Version(),
		"goos":           runtime.GOOS,
		"goarch":         runtime.GOARCH,
		"gomaxprocs":     fmt.Sprintf("%d", runtime.GOMAXPROCS(0)),
		"num_cpu":        fmt.Sprintf("%d", runtime.NumCPU()),
		"hostname":       host,
		"gogc":           os.Getenv("GOGC"),
		"gomemlimit":     os.Getenv("GOMEMLIMIT"),
		"reference_note": "host measurement unless run on the BENCHMARKS.md §1 container",
	}
}

func benchScope() edge.Scope {
	return edge.Scope{
		ID:   "bench",
		Hash: "bench-hash",
		Collections: map[string]edge.ScopeCollection{
			"shop.orders": {Filter: `{"kind":"order"}`},
		},
	}
}

func padDoc(id string, n int, extra string) []byte {
	if n < 128 {
		n = 128
	}
	payload := strings.Repeat("x", n)
	raw := fmt.Sprintf(`{"_id":%q,"kind":"order","tenant":"t1","status":"new","n":%s,"payload":%q}`, id, extra, payload)
	// Trim payload so the encoded extended JSON is close to n bytes.
	doc, err := codec.FromJSON(raw)
	if err != nil {
		return []byte(raw)
	}
	enc, err := codec.ToExtendedJSON(doc)
	if err != nil {
		return []byte(raw)
	}
	if len(enc) > n+64 {
		over := len(enc) - n
		if over < len(payload) {
			payload = payload[:len(payload)-over]
			raw = fmt.Sprintf(`{"_id":%q,"kind":"order","tenant":"t1","status":"new","n":%s,"payload":%q}`, id, extra, payload)
			doc, err = codec.FromJSON(raw)
			if err == nil {
				if enc2, err2 := codec.ToExtendedJSON(doc); err2 == nil {
					return []byte(enc2)
				}
			}
		}
	}
	return []byte(enc)
}

func newBenchServer() (*edge.SyncServer, error) {
	return edge.NewSyncServer(edge.SyncServerConfig{
		MaxPullChanges:   1000,
		MaxPullBytes:     8 << 20,
		MaxBootstrapDocs: 1000,
		StreamPollMS:     5,
		Limits: edge.HandshakeResponse{
			MaxPushOps:   256,
			MaxPushBytes: 2 << 20,
		},
	})
}

func percentilesMS(samples []time.Duration) (p50, p95, p99 float64) {
	if len(samples) == 0 {
		return 0, 0, 0
	}
	cp := append([]time.Duration(nil), samples...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	at := func(p float64) float64 {
		idx := int(float64(len(cp)-1) * p)
		return float64(cp[idx]) / float64(time.Millisecond)
	}
	return at(0.50), at(0.95), at(0.99)
}

func rssBytes() uint64 {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.Sys
}

func insertDocs(srv *edge.SyncServer, scope edge.Scope, n, docBytes int, prefix string) error {
	ctx := context.Background()
	const batch = 256
	for i := 0; i < n; {
		end := i + batch
		if end > n {
			end = n
		}
		ops := make([]edge.PushOp, 0, end-i)
		for j := i; j < end; j++ {
			id := fmt.Sprintf("%s%06d", prefix, j)
			ops = append(ops, edge.PushOp{
				OpID:      fmt.Sprintf("%s-ins-%d", prefix, j),
				Op:        edge.OpInsert,
				Namespace: "shop.orders",
				ID:        id,
				Doc:       padDoc(id, docBytes, "0"),
			})
		}
		res, err := srv.Push(ctx, "bench-writer", scope, edge.PushRequest{Ops: ops})
		if err != nil {
			return err
		}
		for _, r := range res.Results {
			if r.Status != edge.StatusApplied && r.Status != edge.StatusDuplicate {
				return fmt.Errorf("insert %s status %s", r.OpID, r.Status)
			}
		}
		i = end
	}
	return nil
}

func measurePull(opts Options) (Result, error) {
	srv, err := newBenchServer()
	if err != nil {
		return Result{}, err
	}
	scope := benchScope()
	if err := insertDocs(srv, scope, opts.PullN, opts.DocBytes, "p"); err != nil {
		return Result{}, err
	}
	ctx := context.Background()
	samples := make([]time.Duration, 0, opts.Runs)
	var lastBytes int
	var lastN int
	for i := 0; i < opts.Runs; i++ {
		start := time.Now()
		batch, err := srv.Pull(ctx, "bench-reader", scope, "", opts.PullN, 8<<20)
		if err != nil {
			return Result{}, err
		}
		samples = append(samples, time.Since(start))
		lastN = len(batch.Changes)
		lastBytes = 0
		for _, ch := range batch.Changes {
			lastBytes += len(ch.Doc) + len(ch.UpdatedFields)
		}
		if lastN != opts.PullN {
			return Result{}, fmt.Errorf("pull returned %d changes, want %d", lastN, opts.PullN)
		}
	}
	p50, p95, p99 := percentilesMS(samples)
	passed := lastN == opts.PullN && lastBytes <= targetPullBytes
	if opts.GateTargets && p95 > targetPullP95MS {
		passed = false
	}
	return Result{
		Name: "pull_batch", N: opts.PullN,
		Params: map[string]any{"limit": opts.PullN, "doc_bytes": opts.DocBytes},
		Metrics: map[string]float64{
			"p50_ms": p50, "p95_ms": p95, "p99_ms": p99,
			"changes": float64(lastN), "response_bytes": float64(lastBytes),
			"rss_bytes": float64(rssBytes()),
		},
		Passed: passed,
		Target: "p95 ≤ 300 ms; response/working memory ≤ 8 MiB",
		Notes:  "in-process SyncServer pull of a scoped 1 KB change batch",
	}, nil
}

func prepareConflictDocs(srv *edge.SyncServer, scope edge.Scope, n, docBytes int) error {
	if err := insertDocs(srv, scope, n, docBytes, "c"); err != nil {
		return err
	}
	ops := make([]edge.PushOp, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("c%06d", i)
		ops[i] = edge.PushOp{
			OpID: fmt.Sprintf("c-adv-%d", i), Op: edge.OpUpdate, Namespace: "shop.orders",
			ID: id, BaseVersion: "v1", UpdatedFields: []byte(`{"status":"paid"}`),
		}
	}
	_, err := srv.Push(context.Background(), "bench-writer", scope, edge.PushRequest{Ops: ops})
	return err
}

func measurePush(opts Options, conflictMix float64, name, target string, p95Limit float64) (Result, int, error) {
	scope := benchScope()
	ctx := context.Background()
	samples := make([]time.Duration, 0, opts.Runs)
	conflicts := 0
	applied := 0
	for run := 0; run < opts.Runs; run++ {
		srv, err := newBenchServer()
		if err != nil {
			return Result{}, 0, err
		}
		if conflictMix > 0 {
			if err := prepareConflictDocs(srv, scope, opts.PushN, opts.DocBytes); err != nil {
				return Result{}, 0, err
			}
		}
		ops := make([]edge.PushOp, opts.PushN)
		conflictEvery := 0
		if conflictMix > 0 {
			conflictEvery = int(1.0 / conflictMix)
			if conflictEvery < 1 {
				conflictEvery = 1
			}
		}
		for i := 0; i < opts.PushN; i++ {
			if conflictMix > 0 {
				id := fmt.Sprintf("c%06d", i)
				base := "v2"
				if i%conflictEvery == 0 {
					base = "v1" // stale → conflict + rebase hint
				}
				ops[i] = edge.PushOp{
					OpID: fmt.Sprintf("c-mix-%d-%d", run, i), Op: edge.OpUpdate, Namespace: "shop.orders",
					ID: id, BaseVersion: base, UpdatedFields: []byte(`{"status":"shipped"}`),
				}
			} else {
				id := fmt.Sprintf("u%06d-%d", run, i)
				ops[i] = edge.PushOp{
					OpID: fmt.Sprintf("u-ins-%d-%d", run, i), Op: edge.OpInsert, Namespace: "shop.orders",
					ID: id, Doc: padDoc(id, opts.DocBytes, "0"),
				}
			}
		}
		start := time.Now()
		res, err := srv.Push(ctx, "bench-client", scope, edge.PushRequest{Ops: ops})
		samples = append(samples, time.Since(start))
		if err != nil {
			return Result{}, 0, err
		}
		if len(res.Results) != opts.PushN {
			return Result{}, 0, fmt.Errorf("push results %d want %d", len(res.Results), opts.PushN)
		}
		for i, r := range res.Results {
			if r.OpID != ops[i].OpID {
				return Result{}, 0, fmt.Errorf("push results out of request order at %d", i)
			}
			switch r.Status {
			case edge.StatusApplied, edge.StatusAppliedMerged:
				applied++
			case edge.StatusConflict:
				conflicts++
				if r.Conflict == nil || r.Conflict.ServerVersion == "" {
					return Result{}, 0, fmt.Errorf("conflict missing rebase hint for %s", r.OpID)
				}
			default:
				return Result{}, 0, fmt.Errorf("unexpected push status %s", r.Status)
			}
		}
	}
	p50, p95, p99 := percentilesMS(samples)
	passed := applied+conflicts == opts.PushN*opts.Runs
	if conflictMix > 0 && conflicts == 0 {
		passed = false
	}
	if opts.GateTargets && p95 > p95Limit {
		passed = false
	}
	return Result{
		Name: name, N: opts.PushN,
		Params: map[string]any{"batch": opts.PushN, "conflict_mix": conflictMix, "doc_bytes": opts.DocBytes},
		Metrics: map[string]float64{
			"p50_ms": p50, "p95_ms": p95, "p99_ms": p99,
			"applied": float64(applied), "conflicts": float64(conflicts),
			"rss_bytes": float64(rssBytes()),
		},
		Passed: passed,
		Target: target,
	}, conflicts, nil
}

func measureBootstrap(opts Options) (Result, error) {
	srv, err := newBenchServer()
	if err != nil {
		return Result{}, err
	}
	scope := benchScope()
	if err := insertDocs(srv, scope, opts.BootstrapN, opts.DocBytes, "b"); err != nil {
		return Result{}, err
	}
	ctx := context.Background()
	start := time.Now()
	got := 0
	token := ""
	pages := 0
	var firstPageDocs int
	redownload := 0
	for {
		page, err := srv.Bootstrap(ctx, "bench-boot", scope, token, 500)
		if err != nil {
			return Result{}, err
		}
		pages++
		got += len(page.Docs)
		if pages == 1 {
			firstPageDocs = len(page.Docs)
			if page.HasMore && page.PageToken != "" {
				resumed, rerr := srv.Bootstrap(ctx, "bench-boot", scope, page.PageToken, 500)
				if rerr != nil {
					return Result{}, rerr
				}
				redownload = len(resumed.Docs)
			}
		}
		if !page.HasMore {
			break
		}
		token = page.PageToken
		if pages > opts.BootstrapN+2 {
			return Result{}, fmt.Errorf("bootstrap exceeded page bound")
		}
	}
	elapsed := time.Since(start)
	docsPS := 0.0
	if elapsed > 0 {
		docsPS = float64(got) / elapsed.Seconds()
	}
	passed := got == opts.BootstrapN && redownload <= 500
	if opts.Full && opts.GateTargets && docsPS < targetBootstrapDocsPS {
		passed = false
	}
	return Result{
		Name: "bootstrap", N: opts.BootstrapN,
		Params: map[string]any{"page_size": 500, "doc_bytes": opts.DocBytes, "full": opts.Full},
		Metrics: map[string]float64{
			"docs": float64(got), "docs_per_sec": docsPS, "pages": float64(pages),
			"elapsed_ms":      float64(elapsed) / float64(time.Millisecond),
			"first_page_docs": float64(firstPageDocs), "resume_page_docs": float64(redownload),
			"rss_bytes": float64(rssBytes()),
		},
		Passed: passed,
		Target: "server-side ≥ 2,000 docs/s (full 100k); resume mid-page re-downloads ≤ 1 page",
	}, nil
}

func measureIdempotency(opts Options) (Result, int, int, error) {
	srv, err := newBenchServer()
	if err != nil {
		return Result{}, 0, 0, err
	}
	scope := benchScope()
	ctx := context.Background()
	ops := make([]edge.PushOp, opts.PushN)
	for i := 0; i < opts.PushN; i++ {
		id := fmt.Sprintf("i%06d", i)
		ops[i] = edge.PushOp{
			OpID: fmt.Sprintf("idem-%d", i), Op: edge.OpInsert, Namespace: "shop.orders",
			ID: id, Doc: padDoc(id, opts.DocBytes, "0"),
		}
	}
	if _, err := srv.Push(ctx, "bench-idem", scope, edge.PushRequest{Ops: ops}); err != nil {
		return Result{}, 0, 0, err
	}
	start := time.Now()
	res, err := srv.Push(ctx, "bench-idem", scope, edge.PushRequest{Ops: ops})
	elapsed := time.Since(start)
	if err != nil {
		return Result{}, 0, 0, err
	}
	hits := 0
	for _, r := range res.Results {
		if r.Status == edge.StatusDuplicate {
			hits++
		}
	}
	rate := 0.0
	if len(res.Results) > 0 {
		rate = float64(hits) / float64(len(res.Results))
	}
	passed := hits == opts.PushN
	return Result{
		Name: "idempotency_replay", N: opts.PushN,
		Metrics: map[string]float64{
			"p95_ms": float64(elapsed) / float64(time.Millisecond),
			"hits":   float64(hits), "hit_rate": rate,
		},
		Passed: passed,
		Target: "replay of the same (clientId, opId) batch is a full idempotency hit",
	}, hits, len(res.Results), nil
}

func measureOutbox(opts Options) (Result, int, error) {
	store := edge.NewMemoryOutboxStore()
	q, err := edge.OpenOfflineQueue(store)
	if err != nil {
		return Result{}, 0, err
	}
	srv, err := newBenchServer()
	if err != nil {
		return Result{}, 0, err
	}
	scope := benchScope()
	ctx := context.Background()
	for i := 0; i < opts.OutboxN; i++ {
		id := fmt.Sprintf("o%06d", i)
		if err := q.Enqueue(edge.PendingOp{
			ClientID: "bench-outbox", OpID: fmt.Sprintf("ob-%d", i), ScopeID: scope.ID,
			Namespace: "shop.orders", ID: id, Op: edge.OpInsert, Payload: padDoc(id, opts.DocBytes, "0"),
		}); err != nil {
			return Result{}, 0, err
		}
	}
	depth := q.Depth()
	entries := make([]edge.CacheEntry, 0, 32)
	for i := 0; i < 32; i++ {
		id := fmt.Sprintf("cache-%d", i)
		if i < 4 {
			id = fmt.Sprintf("o%06d", i) // pending docs must not be evicted
		}
		entries = append(entries, edge.CacheEntry{Namespace: "shop.orders", ID: id, Bytes: 1024})
	}
	evict := q.PlanCacheEviction(entries, 8*1024)
	for _, e := range evict {
		if strings.HasPrefix(e.ID, "o") {
			return Result{}, 0, fmt.Errorf("cache eviction selected pending doc %s", e.ID)
		}
	}

	start := time.Now()
	flushed := 0
	for flushed < opts.OutboxN {
		end := flushed + 256
		if end > opts.OutboxN {
			end = opts.OutboxN
		}
		ops := make([]edge.PushOp, 0, end-flushed)
		acked := make([]string, 0, end-flushed)
		for i := flushed; i < end; i++ {
			id := fmt.Sprintf("o%06d", i)
			opID := fmt.Sprintf("ob-%d", i)
			ops = append(ops, edge.PushOp{
				OpID: opID, Op: edge.OpInsert, Namespace: "shop.orders", ID: id, Doc: padDoc(id, opts.DocBytes, "0"),
			})
			acked = append(acked, opID)
		}
		if _, err := srv.Push(ctx, "bench-outbox", scope, edge.PushRequest{Ops: ops}); err != nil {
			return Result{}, 0, err
		}
		if err := q.TrimAcked(acked); err != nil {
			return Result{}, 0, err
		}
		flushed = end
	}
	elapsed := time.Since(start)
	passed := depth == opts.OutboxN && q.Depth() == 0
	if opts.Full && opts.GateTargets && float64(elapsed)/float64(time.Millisecond) > targetOutboxFlushMS {
		passed = false
	}
	return Result{
		Name: "outbox_flush_cache", N: opts.OutboxN,
		Params: map[string]any{"batch": 256},
		Metrics: map[string]float64{
			"outbox_depth": float64(depth), "flush_ms": float64(elapsed) / float64(time.Millisecond),
			"remaining_depth": float64(q.Depth()), "cache_evictions": float64(len(evict)),
			"outbox_bytes": float64(q.Bytes()),
		},
		Passed: passed,
		Target: "10k queued ops flush ≤ 5 s; pending docs never evicted from local cache",
	}, depth, nil
}

func measureMerge(opts Options) (Result, error) {
	shards := []string{"s0", "s1", "s2"}
	per := opts.MergeN / len(shards)
	if per < 1 {
		per = 1
	}
	sources := make([]shard.SyncSource, len(shards))
	for i, id := range shards {
		seq := uint64(0)
		n := per
		shardID := id
		sources[i] = shard.SyncSource{
			ShardID: shardID,
			Next: func() (shard.SyncEntry, error) {
				if seq >= uint64(n) {
					return shard.SyncEntry{}, io.EOF
				}
				seq++
				return shard.SyncEntry{
					ClusterTime: txn.ClusterTime{Time: seq, Inc: uint32(i)},
					ShardID:     shardID,
					Seq:         seq,
					OpIndex:     0,
					Data:        []byte(fmt.Sprintf("%s-%d", shardID, seq)),
				}, nil
			},
		}
	}
	var merged []shard.SyncEntry
	start := time.Now()
	_, err := shard.MergeSync(sources, shard.SyncCheckpoint{Sequences: map[string]uint64{}}, opts.MergeN+8, 32<<20, func(group []shard.SyncEntry) error {
		merged = append(merged, group...)
		return nil
	})
	elapsed := time.Since(start)
	if err != nil {
		return Result{}, err
	}
	ordered := true
	for i := 1; i < len(merged); i++ {
		if shard.CompareSyncEntries(merged[i-1], merged[i]) > 0 {
			ordered = false
			break
		}
	}
	want := per * len(shards)
	return Result{
		Name: "sharded_scope_merge", N: want,
		Params: map[string]any{"shards": len(shards)},
		Metrics: map[string]float64{
			"merged": float64(len(merged)), "elapsed_ms": float64(elapsed) / float64(time.Millisecond),
			"ordered": boolFloat(ordered),
		},
		Passed: ordered && len(merged) == want,
		Target: "sharded scope merge emits (ClusterTime, ShardID, opIndex) order",
	}, nil
}

func measureStream(opts Options) (Result, int, error) {
	srv, err := newBenchServer()
	if err != nil {
		return Result{}, 0, err
	}
	scope := benchScope()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := srv.Stream(ctx, "bench-stream", scope, "")
	if err != nil {
		return Result{}, 0, err
	}
	samples := make([]time.Duration, 0, opts.StreamN)
	resyncs := 0
	for i := 0; i < opts.StreamN; i++ {
		id := fmt.Sprintf("s%06d", i)
		start := time.Now()
		if _, err := srv.Push(ctx, "bench-writer", scope, edge.PushRequest{Ops: []edge.PushOp{{
			OpID: fmt.Sprintf("st-%d", i), Op: edge.OpInsert, Namespace: "shop.orders", ID: id, Doc: padDoc(id, 128, "0"),
		}}}); err != nil {
			return Result{}, 0, err
		}
		select {
		case batch, ok := <-ch:
			if !ok {
				return Result{}, 0, fmt.Errorf("stream closed early")
			}
			if batch.ResyncRequired {
				resyncs++
			}
			samples = append(samples, time.Since(start))
		case <-time.After(2 * time.Second):
			return Result{}, 0, fmt.Errorf("stream delivery timed out at %d", i)
		}
	}
	p50, p95, p99 := percentilesMS(samples)
	passed := len(samples) == opts.StreamN
	if opts.GateTargets && p95 > targetStreamP95MS {
		passed = false
	}
	return Result{
		Name: "live_stream", N: opts.StreamN,
		Metrics: map[string]float64{"p50_ms": p50, "p95_ms": p95, "p99_ms": p99, "resyncs": float64(resyncs)},
		Passed:  passed,
		Target:  "commit → stream event p95 ≤ 100 ms (loopback / in-process)",
	}, resyncs, nil
}

func boolFloat(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func normalizeOptions(opts Options) Options {
	def := DefaultOptions()
	if opts.Full {
		full := FullOptions()
		if opts.BootstrapN <= 0 {
			opts.BootstrapN = full.BootstrapN
		}
		if opts.OutboxN <= 0 {
			opts.OutboxN = full.OutboxN
		}
		if opts.MergeN <= 0 {
			opts.MergeN = full.MergeN
		}
	}
	if opts.Seed == 0 {
		opts.Seed = def.Seed
	}
	if opts.DocBytes <= 0 {
		opts.DocBytes = def.DocBytes
	}
	if opts.PullN <= 0 {
		opts.PullN = def.PullN
	}
	if opts.PushN <= 0 {
		opts.PushN = def.PushN
	}
	if opts.ConflictMix <= 0 {
		opts.ConflictMix = def.ConflictMix
	}
	if opts.BootstrapN <= 0 {
		opts.BootstrapN = def.BootstrapN
	}
	if opts.OutboxN <= 0 {
		opts.OutboxN = def.OutboxN
	}
	if opts.MergeN <= 0 {
		opts.MergeN = def.MergeN
	}
	if opts.StreamN <= 0 {
		opts.StreamN = def.StreamN
	}
	if opts.Runs <= 0 {
		opts.Runs = def.Runs
	}
	return opts
}

// RunSuite executes the sync benchmark suite.
func RunSuite(opts Options) (SuiteReport, error) {
	opts = normalizeOptions(opts)
	report := SuiteReport{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Environment: collectEnvironment(),
		Sync: SyncCounters{
			ConflictsByPolicy: map[string]int{},
		},
	}
	pull, err := measurePull(opts)
	if err != nil {
		return report, err
	}
	report.Results = append(report.Results, pull)

	push, _, err := measurePush(opts, 0, "push_batch", "p95 ≤ 400 ms (Balanced, 256 × 1 KB)", targetPushP95MS)
	if err != nil {
		return report, err
	}
	report.Results = append(report.Results, push)

	conflict, nConflict, err := measurePush(opts, opts.ConflictMix, "push_conflict_rebase", "p95 ≤ 600 ms; per-op results in request order", targetConflictP95MS)
	if err != nil {
		return report, err
	}
	report.Results = append(report.Results, conflict)
	report.Sync.ConflictsByPolicy["reject"] = nConflict

	boot, err := measureBootstrap(opts)
	if err != nil {
		return report, err
	}
	report.Results = append(report.Results, boot)

	idem, hits, lookups, err := measureIdempotency(opts)
	if err != nil {
		return report, err
	}
	report.Results = append(report.Results, idem)
	report.Sync.IdempotencyHits = hits
	report.Sync.IdempotencyLookups = lookups
	if lookups > 0 {
		report.Sync.IdempotencyHitRate = float64(hits) / float64(lookups)
	}

	outbox, depth, err := measureOutbox(opts)
	if err != nil {
		return report, err
	}
	report.Results = append(report.Results, outbox)
	report.Sync.OutboxDepth = depth

	merge, err := measureMerge(opts)
	if err != nil {
		return report, err
	}
	report.Results = append(report.Results, merge)

	stream, resyncs, err := measureStream(opts)
	if err != nil {
		return report, err
	}
	report.Results = append(report.Results, stream)
	report.Sync.ResyncCount = resyncs
	return report, nil
}

// WriteJSON writes a report as indented JSON.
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

// Summary renders a compact human-readable table.
func (r SuiteReport) Summary() string {
	var b strings.Builder
	fmt.Fprintf(&b, "Sync benchmark suite (%s)\n", r.GeneratedAt)
	for _, res := range r.Results {
		status := "FAIL"
		if res.Passed {
			status = "PASS"
		}
		fmt.Fprintf(&b, "  %s %-24s n=%d p95=%.3fms target=%s\n", status, res.Name, res.N, res.Metrics["p95_ms"], res.Target)
	}
	fmt.Fprintf(&b, "  outbox_depth=%d conflicts=%v resyncs=%d idempotency_hit_rate=%.3f\n",
		r.Sync.OutboxDepth, r.Sync.ConflictsByPolicy, r.Sync.ResyncCount, r.Sync.IdempotencyHitRate)
	return b.String()
}
