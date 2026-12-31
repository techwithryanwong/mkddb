package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/techwithryanwong/mkddb/mkdocument/bench/results"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	fs := flag.NewFlagSet("benchcompare", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	validateOnly := fs.Bool("validate", false, "schema-validate the given path and exit")
	jsonOut := fs.Bool("json", false, "write the comparison report as JSON")
	throughput := fs.Float64("throughput-pct", results.DefaultThroughputPct, "throughput regression percent")
	p99 := fs.Float64("p99-pct", results.DefaultP99Pct, "p99 regression percent")
	alpha := fs.Float64("alpha", results.DefaultAlpha, "significance level")
	minRuns := fs.Int("min-runs", results.DefaultMinRuns, "runs required before applying p-values")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, "Usage: benchcompare [flags] BASELINE CANDIDATE\n")
		fmt.Fprintf(os.Stderr, "       benchcompare --validate PATH\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *validateOnly {
		if fs.NArg() != 1 {
			fs.Usage()
			return 2
		}
		if err := results.ValidatePath(fs.Arg(0)); err != nil {
			fmt.Fprintf(os.Stderr, "schema invalid: %v\n", err)
			return 2
		}
		fmt.Printf("schema ok: %s\n", fs.Arg(0))
		return 0
	}
	if fs.NArg() != 2 {
		fs.Usage()
		return 2
	}
	gate := results.GateConfig{
		ThroughputPct: *throughput,
		P99Pct:        *p99,
		Alpha:         *alpha,
		MinRuns:       *minRuns,
	}
	report, err := results.ComparePaths(fs.Arg(0), fs.Arg(1), gate)
	if err != nil {
		fmt.Fprintf(os.Stderr, "compare failed: %v\n", err)
		return 2
	}
	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(report); err != nil {
			fmt.Fprintf(os.Stderr, "encode report: %v\n", err)
			return 2
		}
	} else {
		fmt.Print(results.FormatReport(report))
	}
	if !report.Passed {
		return 1
	}
	return 0
}
