package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/techwithryanwong/mkddb/mkdocument/bench/results"
	"github.com/techwithryanwong/mkddb/mkdocument/bench/workloads"
)

type measurement struct {
	name   string
	dur    time.Duration
	rows   int
	err    error
	skip   bool
	reason string
}

func main() {
	workload := flag.String("workload", "cms", "workload name")
	deployment := flag.String("deployment", "container", "deployment size")
	mix := flag.String("mix", "", "workload mix name")
	durability := flag.String("durability", "", "durability variant")
	seed := flag.Int64("seed", 42, "random seed")
	concurrency := flag.Int("concurrency", 1, "concurrency")
	warmup := flag.Int("warmup", 2, "warmup operations (total across workers, discarded)")
	runs := flag.Int("runs", 1, "measured operations (total across workers)")
	uri := flag.String("uri", "mongodb://127.0.0.1:27017/", "mongo uri")
	dbname := flag.String("db", "workloadbench", "database name")
	out := flag.String("out", "", "output json path")
	seedOnly := flag.Bool("seed-only", false, "seed only")
	skipSeed := flag.Bool("skip-seed", false, "skip seeding")
	maxDocs := flag.Int("max-docs", 0, "cap seeded docs per collection (0 = spec deployment size)")
	scale := flag.Float64("scale", 1, "scale all spec deployment counts (e.g. 0.04 for ~1 GiB container)")
	ignoreIndexErrors := flag.Bool("ignore-index-errors", false, "record unsupported index failures instead of aborting")
	flag.Parse()

	workloads.MaxDocs = *maxDocs
	workloads.Scale = *scale
	workloads.IgnoreIndexErrors = *ignoreIndexErrors
	ctx := context.Background()
	mc, err := workloads.ConnectMongo(ctx, *uri, *dbname, *durability)
	if err != nil {
		fmt.Fprintln(os.Stderr, "connect:", err)
		os.Exit(1)
	}
	defer mc.Close(ctx)

	w, err := workloads.Load(*workload)
	if err != nil {
		fmt.Fprintln(os.Stderr, "load:", err)
		os.Exit(1)
	}

	state := &workloads.SeedState{}
	if !*skipSeed {
		fmt.Println("seeding...")
		if err := workloads.Seed(ctx, mc, w, *deployment, *seed, state); err != nil {
			fmt.Fprintln(os.Stderr, "seed:", err)
			os.Exit(1)
		}
		fmt.Println("seeded")
	} else {
		st, err := workloads.LoadSeedState(ctx, mc, w, *seed)
		if err != nil {
			fmt.Fprintln(os.Stderr, "load seed state:", err)
			os.Exit(1)
		}
		state = st
	}
	if *seedOnly {
		return
	}

	dur := *durability
	if dur == "" {
		dur = "balanced"
	}
	now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	resolver := workloads.NewParamResolver(state, now)
	exec := &workloads.MongoExecutor{Conn: mc, State: state, Durability: dur}

	mixes := []string{}
	if *mix != "" {
		mixes = append(mixes, *mix)
	} else {
		for m := range w.WorkloadMixes {
			mixes = append(mixes, m)
		}
		sort.Strings(mixes)
	}
	if len(mixes) == 0 {
		mixes = []string{""}
	}

	for _, mx := range mixes {
		fmt.Printf("running mix=%s\n", mx)
		nWorkers := *concurrency
		if nWorkers < 1 {
			nWorkers = 1
		}
		// Per-worker RNGs persist across warmup so measured parameter sequences
		// stay deterministic and identical between engines.
		rngs := make([]*rand.Rand, nWorkers)
		for wi := 0; wi < nWorkers; wi++ {
			rngs[wi] = rand.New(rand.NewSource(*seed + int64(wi)*1000003))
		}

		runWorker := func(wi, nIter int, record bool) []measurement {
			var recs []measurement
			rng := rngs[wi]
			for i := 0; i < nIter; i++ {
				var opName string
				if mx != "" {
					opName = w.SelectOperationForMix(rng, mx)
				} else {
					opName = w.SelectOperation(rng)
				}
				op, ok := findOpByName(w, opName)
				if !ok {
					if len(w.Operations) > 0 {
						op = w.Operations[0]
						opName = op.Name
					}
				}
				params, rerr := resolver(ctx, w, op, rng)
				if rerr != nil {
					if record {
						recs = append(recs, measurement{name: op.Name, err: rerr})
					}
					continue
				}
				if params == nil {
					params = map[string]any{}
				}
				if _, ok := params["now"]; !ok {
					params["now"] = now
				}
				substituted := workloads.SubstituteOperation(op, params)
				t0 := time.Now()
				r, xerr := exec.Execute(ctx, substituted, params)
				dur := time.Since(t0)
				skip := false
				if xerr != nil && (xerr == workloads.ErrUnsupported ||
					containsFold(xerr.Error(), "not supported by the standalone server engine") ||
					containsFold(xerr.Error(), "not implemented locally") ||
					containsFold(xerr.Error(), "text index") || containsFold(xerr.Error(), "$text")) {
					skip = true
				}
				reason := ""
				if skip && xerr != nil {
					reason = xerr.Error()
				}
				if record || skip {
					recs = append(recs, measurement{name: op.Name, dur: dur, rows: r.Rows, err: xerr, skip: skip, reason: reason})
				}
			}
			return recs
		}

		split := func(total, workers int) []int {
			if total < 0 {
				total = 0
			}
			per := total / workers
			rem := total % workers
			out := make([]int, workers)
			for i := range out {
				out[i] = per
				if i < rem {
					out[i]++
				}
			}
			return out
		}
		runPhase := func(total int, record bool) ([]measurement, time.Duration) {
			counts := split(total, nWorkers)
			done := make(chan []measurement, nWorkers)
			start := time.Now()
			for wi := 0; wi < nWorkers; wi++ {
				go func(worker, nIter int) { done <- runWorker(worker, nIter, record) }(wi, counts[wi])
			}
			var all []measurement
			for wi := 0; wi < nWorkers; wi++ {
				all = append(all, <-done...)
			}
			return all, time.Since(start)
		}

		// Discarded warmup phase followed by a separately timed measured phase.
		warmRecs, _ := runPhase(*warmup, false)
		all, wall := runPhase(*runs, true)
		measuredSeconds := wall.Seconds()
		if measuredSeconds <= 0 {
			measuredSeconds = 1e-9
		}

		opLat := map[string][]time.Duration{}
		opRows := map[string]int{}
		opErrs := map[string]int{}
		opErrSample := map[string]string{}
		opSkipped := map[string]bool{}
		opSkipReason := map[string]string{}
		totalErrors := 0
		totalSkipped := 0
		for _, r := range append(warmRecs, all...) {
			if r.skip {
				opSkipped[r.name] = true
				if opSkipReason[r.name] == "" {
					opSkipReason[r.name] = r.reason
				}
				if r.err != nil {
					totalSkipped++
				}
			}
		}
		for _, r := range all {
			if r.skip {
				continue
			}
			opLat[r.name] = append(opLat[r.name], r.dur)
			opRows[r.name] += r.rows
			if r.err != nil {
				opErrs[r.name]++
				totalErrors++
				if opErrSample[r.name] == "" {
					opErrSample[r.name] = r.err.Error()
				}
			}
		}

		var resultRows []results.Result
		opNames := make([]string, 0, len(opLat))
		for n := range opLat {
			opNames = append(opNames, n)
		}
		sort.Strings(opNames)
		for _, name := range opNames {
			lats := opLat[name]
			if len(lats) == 0 {
				continue
			}
			sorted := append([]time.Duration{}, lats...)
			sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
			pctl := func(q float64) time.Duration {
				idx := int(float64(len(sorted)-1) * q)
				if idx < 0 {
					idx = 0
				}
				if idx >= len(sorted) {
					idx = len(sorted) - 1
				}
				return sorted[idx]
			}
			var totalDur time.Duration
			for _, d := range lats {
				totalDur += d
			}
			meanMs := 0.0
			opsPerSec := 0.0
			if totalDur > 0 {
				opsPerSec = float64(len(lats)) / totalDur.Seconds()
				meanMs = float64(totalDur.Microseconds()) / 1000.0 / float64(len(lats))
			}
			// offered_ops_per_sec is the operation's share of aggregate measured
			// wall-clock throughput; ops_per_sec remains the per-operation rate
			// (count / summed latency) for compatibility with earlier baselines.
			offeredPerSec := float64(len(lats)) / measuredSeconds
			skipped := opSkipped[name]
			rr := results.Result{
				Name:   name,
				N:      len(lats),
				Passed: opErrs[name] == 0 && !skipped,
				Metrics: map[string]float64{
					"ops_per_sec":         opsPerSec,
					"offered_ops_per_sec": offeredPerSec,
					"mean_ms":             meanMs,
					"p50_ms":              float64(pctl(0.50).Microseconds()) / 1000.0,
					"p95_ms":              float64(pctl(0.95).Microseconds()) / 1000.0,
					"p99_ms":              float64(pctl(0.99).Microseconds()) / 1000.0,
					"rows":                float64(opRows[name]),
				},
			}
			if skipped {
				rr.Skipped = true
				rr.SkipReason = opSkipReason[name]
				if rr.SkipReason == "" {
					rr.SkipReason = "operation not supported by this adapter"
				}
			}
			if opErrs[name] > 0 {
				rr.Notes = fmt.Sprintf("errors=%d: %s", opErrs[name], opErrSample[name])
			}
			resultRows = append(resultRows, rr)
		}
		// Always report unsupported job operations as skipped with a reason.
		for _, op := range w.Operations {
			if _, ok := op.Operation["job"]; !ok {
				continue
			}
			if _, ok := opLat[op.Name]; ok {
				continue
			}
			reason := opSkipReason[op.Name]
			if reason == "" {
				reason = "retention job not yet engine-backed"
			}
			resultRows = append(resultRows, results.Result{
				Name:       op.Name,
				Skipped:    true,
				SkipReason: reason,
				Passed:     true,
			})
		}
		for name := range opSkipped {
			if _, ok := opLat[name]; ok {
				continue
			}
			found := false
			for _, rr := range resultRows {
				if rr.Name == name {
					found = true
					break
				}
			}
			if found {
				continue
			}
			resultRows = append(resultRows, results.Result{
				Name:       name,
				Skipped:    true,
				SkipReason: opSkipReason[name],
				Passed:     true,
			})
		}

		rss, diskBytes, version := collectServerInfo(ctx, mc, w)
		env := map[string]string{
			"go_version":          runtime.Version(),
			"goos":                runtime.GOOS,
			"goarch":              runtime.GOARCH,
			"gomaxprocs":          strconv.Itoa(runtime.GOMAXPROCS(0)),
			"gogc":                envOr("GOGC", "default"),
			"gomemlimit":          envOr("GOMEMLIMIT", "default"),
			"cpus":                strconv.Itoa(runtime.NumCPU()),
			"workload":            *workload,
			"mix":                 mx,
			"deployment":          *deployment,
			"scale":               strconv.FormatFloat(*scale, 'g', -1, 64),
			"durability":          dur,
			"concurrency":         strconv.Itoa(*concurrency),
			"uri":                 *uri,
			"warmup":              strconv.Itoa(*warmup),
			"runs":                strconv.Itoa(*runs),
			"duration_s":          strconv.FormatFloat(measuredSeconds, 'f', 6, 64),
			"offered_ops_per_sec": strconv.FormatFloat(float64(len(all))/measuredSeconds, 'f', 3, 64),
			"server_version":      version,
			"server_rss_bytes":    strconv.FormatInt(rss, 10),
			"server_disk_bytes":   strconv.FormatInt(diskBytes, 10),
		}
		if host, herr := os.Hostname(); herr == nil {
			env["hostname"] = host
		}
		fsyncP50, fsyncP99 := fsyncBaseline()
		env["fsync_p50_ms"] = strconv.FormatFloat(fsyncP50, 'f', 3, 64)
		env["fsync_p99_ms"] = strconv.FormatFloat(fsyncP99, 'f', 3, 64)
		if len(state.SkippedIndexes) > 0 {
			env["skipped_indexes"] = strings.Join(state.SkippedIndexes, " | ")
		}

		resultRows = append(resultRows, results.Result{
			Name:   "mix_summary",
			N:      len(all),
			Passed: totalErrors == 0,
			Metrics: map[string]float64{
				"offered_ops_per_sec":   float64(len(all)) / measuredSeconds,
				"measured_wall_seconds": measuredSeconds,
				"measured_ops":          float64(len(all)),
				"error_ops":             float64(totalErrors),
				"skipped_ops":           float64(totalSkipped),
				"server_rss_bytes":      float64(rss),
				"server_disk_bytes":     float64(diskBytes),
				"fsync_p50_ms":          fsyncP50,
				"fsync_p99_ms":          fsyncP99,
			},
		})
		sort.Slice(resultRows, func(i, j int) bool { return resultRows[i].Name < resultRows[j].Name })

		report := results.SuiteReport{
			GeneratedAt: time.Now().UTC().Format(time.RFC3339),
			Environment: env,
			Results:     resultRows,
		}
		outPath := *out
		if outPath == "" {
			outPath = fmt.Sprintf("%s-%s-%s.json", *workload, mx, time.Now().Format("20060102-150405"))
		}
		f, err := os.Create(outPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, "create out:", err)
			os.Exit(1)
		}
		enc := json.NewEncoder(f)
		enc.SetIndent("", "  ")
		if err := enc.Encode(report); err != nil {
			f.Close()
			fmt.Fprintln(os.Stderr, "encode:", err)
			os.Exit(1)
		}
		f.Close()
		fmt.Printf("wrote %s\n", outPath)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func containsFold(s, sub string) bool {
	return strings.Contains(strings.ToLower(s), strings.ToLower(sub))
}

func findOpByName(w *workloads.Workload, name string) (workloads.Operation, bool) {
	for _, op := range w.Operations {
		if op.Name == name {
			return op, true
		}
	}
	return workloads.Operation{}, false
}

func fsyncBaseline() (p50, p99 float64) {
	f, err := os.CreateTemp("", "mkdocument-fsync-*")
	if err != nil {
		return 0, 0
	}
	path := f.Name()
	defer func() { f.Close(); os.Remove(path) }()
	buf := make([]byte, 16384)
	samples := make([]float64, 0, 5)
	for i := 0; i < 5; i++ {
		if _, err := f.WriteAt(buf, int64(i*len(buf))); err != nil {
			return 0, 0
		}
		t0 := time.Now()
		if err := f.Sync(); err != nil {
			return 0, 0
		}
		samples = append(samples, float64(time.Since(t0).Microseconds())/1000.0)
	}
	sort.Float64s(samples)
	p50 = samples[len(samples)/2]
	idx := int(float64(len(samples)-1) * 0.99)
	p99 = samples[idx]
	return p50, p99
}

func collectServerInfo(ctx context.Context, mc *workloads.MongoConn, w *workloads.Workload) (rss, diskBytes int64, version string) {
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var status bson.M
	if err := mc.Client.Database("admin").RunCommand(cctx, bson.D{{Key: "serverStatus", Value: 1}}).Decode(&status); err == nil {
		if v, ok := status["version"].(string); ok {
			version = v
		}
		if pid, ok := bsonInt64(status["pid"]); ok && pid > 0 {
			rss = processRSS(pid)
		}
	}
	for _, c := range w.Collections {
		var cs bson.M
		if err := mc.DB.RunCommand(cctx, bson.D{{Key: "collStats", Value: c.Name}}).Decode(&cs); err != nil {
			continue
		}
		if n, ok := bsonInt64(cs["storageSize"]); ok {
			diskBytes += n
		} else if n, ok := bsonInt64(cs["size"]); ok {
			diskBytes += n
		}
		if diskBytes == 0 {
			if n, ok := bsonInt64(cs["totalIndexSize"]); ok {
				diskBytes += n
			}
		}
	}
	return rss, diskBytes, version
}

func bsonInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, false
		}
		return int64(x), true
	case int:
		return int64(x), true
	}
	return 0, false
}

func processRSS(pid int64) int64 {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.FormatInt(pid, 10)).Output()
	if err == nil {
		if kb, perr := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64); perr == nil && kb > 0 {
			return kb * 1024
		}
	}
	if data, rerr := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid)); rerr == nil {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "VmRSS:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					if kb, perr := strconv.ParseInt(fields[1], 10, 64); perr == nil {
						return kb * 1024
					}
				}
			}
		}
	}
	return 0
}
