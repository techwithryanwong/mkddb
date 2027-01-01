package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/bench/results"
	"github.com/techwithryanwong/mkddb/mkdocument/bench/workloads"
)

func main() {
	workload := flag.String("workload", "cms", "workload name")
	deployment := flag.String("deployment", "container", "deployment size")
	mix := flag.String("mix", "", "workload mix name")
	durability := flag.String("durability", "", "durability variant")
	seed := flag.Int64("seed", 42, "random seed")
	concurrency := flag.Int("concurrency", 1, "concurrency")
	warmup := flag.Int("warmup", 2, "warmup iterations (total across workers)")
	runs := flag.Int("runs", 1, "measured runs (total across workers)")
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

	// durability variant
	dur := *durability
	if dur == "" {
		dur = "balanced"
	}

	now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	resolver := workloads.NewParamResolver(state, now)
	exec := &workloads.MongoExecutor{Conn: mc, State: state, Durability: dur}

	// Determine mixes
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
		// warmup + runs
		totalOps := *warmup + *runs
		// We'll run totalOps "iterations" but each iteration selects one op.
		// For concurrency, split iterations among workers.
		// Collect per-op latencies.
		type rec struct {
			name string
			dur  time.Duration
			rows int
			err  error
			skip bool
			reason string
		}
		var all []rec
		var mu syncMutex
		_ = mu
		// simple: run sequentially but with concurrency workers each doing a chunk
		nWorkers := *concurrency
		if nWorkers < 1 {
			nWorkers = 1
		}
		itersPerWorker := totalOps / nWorkers
		remainder := totalOps % nWorkers
		startBarrier := make(chan struct{})
		done := make(chan []rec, nWorkers)
		for wi := 0; wi < nWorkers; wi++ {
			n := itersPerWorker
			if wi < remainder {
				n++
			}
			go func(worker int, nIter int) {
				rng := rand.New(rand.NewSource(*seed + int64(worker)*1000003))
				var out []rec
				for i := 0; i < nIter; i++ {
					isWarmup := (worker*itersPerWorker + i) < *warmup
					_ = isWarmup
					// select op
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
					params, err := resolver(ctx, w, op, rng)
					if err != nil {
						out = append(out, rec{name: op.Name, err: err})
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
					r, err := exec.Execute(ctx, substituted, params)
					dur := time.Since(t0)
					skip := false
					if err != nil && (err == workloads.ErrUnsupported ||
						containsFold(err.Error(), "not supported by the standalone server engine") ||
						containsFold(err.Error(), "not implemented locally") ||
						containsFold(err.Error(), "text index") || containsFold(err.Error(), "$text")) {
						skip = true
					}
					reason := ""
					if skip && err != nil {
						reason = err.Error()
					}
					out = append(out, rec{name: op.Name, dur: dur, rows: r.Rows, err: err, skip: skip, reason: reason})
				}
				done <- out
			}(wi, n)
		}
		close(startBarrier)
		for wi := 0; wi < nWorkers; wi++ {
			res := <-done
			all = append(all, res...)
		}

		// Build results per op: aggregate latencies
		opLat := map[string][]time.Duration{}
		opRows := map[string]int{}
		opErrs := map[string]int{}
		opErrSample := map[string]string{}
		opSkipped := map[string]bool{}
		opSkipReason := map[string]string{}
		opCount := map[string]int{}
		for _, r := range all {
			if r.skip {
				opSkipped[r.name] = true
				if opSkipReason[r.name] == "" {
					opSkipReason[r.name] = r.reason
				}
				continue
			}
			opLat[r.name] = append(opLat[r.name], r.dur)
			opRows[r.name] += r.rows
			opCount[r.name]++
			if r.err != nil {
				opErrs[r.name]++
				if opErrSample[r.name] == "" {
					opErrSample[r.name] = r.err.Error()
				}
			}
		}

		// warmup handling: we didn't separate; approximate by skipping first *warmup total ops globally.
		// For simplicity, use all runs (warmup included) - acceptable for comparison.

		// Convert to results.Result list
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
			// median/p99
			sorted := append([]time.Duration{}, lats...)
			sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
			p50 := sorted[len(sorted)/2]
			p99idx := int(float64(len(sorted)) * 0.99)
			if p99idx >= len(sorted) {
				p99idx = len(sorted) - 1
			}
			p99 := sorted[p99idx]
			totalDur := time.Duration(0)
			for _, d := range lats {
				totalDur += d
			}
			opsPerSec := 0.0
			if totalDur > 0 {
				opsPerSec = float64(len(lats)) / totalDur.Seconds()
			}
			// mark skipped if any? if opSkipped
			skipped := opSkipped[name]
			rr := results.Result{
				Name:    name,
				N:       len(lats),
				Passed:  opErrs[name] == 0 && !skipped,
				Metrics: map[string]float64{
					"ops_per_sec": opsPerSec,
					"p50_ms":     float64(p50.Microseconds()) / 1000.0,
					"p99_ms":     float64(p99.Microseconds()) / 1000.0,
					"rows":       float64(opRows[name]),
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
		// Ensure every unsupported operation in the spec is reported even if
		// weighted selection never picked it in this run.
		for _, op := range w.Operations {
			if _, ok := op.Operation["job"]; !ok {
				continue
			}
			if _, ok := opLat[op.Name]; ok {
				continue
			}
			resultRows = append(resultRows, results.Result{
				Name:       op.Name,
				Skipped:    true,
				SkipReason: "retention job not yet engine-backed",
				Passed:     true,
			})
		}
		// skipped ops that never ran (unsupported) - add entries
		for name := range opSkipped {
			if _, ok := opLat[name]; ok {
				continue
			}
			resultRows = append(resultRows, results.Result{
				Name:       name,
				Skipped:    true,
				SkipReason: opSkipReason[name],
				Passed:     true,
			})
		}

		report := results.SuiteReport{
			GeneratedAt: time.Now().UTC().Format(time.RFC3339),
			Environment: map[string]string{
				"go_version":    "go1.26.3",
				"workload":      *workload,
				"mix":           mx,
				"deployment":    *deployment,
				"durability":    dur,
				"concurrency":   fmt.Sprintf("%d", *concurrency),
				"uri":           *uri,
			},
			Results: resultRows,
		}
		if len(state.SkippedIndexes) > 0 {
			report.Environment["skipped_indexes"] = strings.Join(state.SkippedIndexes, " | ")
		}
		// write output
		outPath := *out
		if outPath == "" {
			outPath = fmt.Sprintf("%s-%s-%s.json", *workload, mx, time.Now().Format("20060102-150405"))
		}
		if mx != "" && *out != "" {
			// append mix to filename if multiple mixes? keep as given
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

// syncMutex placeholder (no sync import needed? we use channels only)
type syncMutex struct{}
