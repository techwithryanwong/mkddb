package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime/pprof"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "usage: realecomscale <extract|gen-seed|load|run> [flags]\n")
		os.Exit(2)
	}
	cmd := os.Args[1]
	args := os.Args[2:]
	switch cmd {
	case "extract":
		fs := flag.NewFlagSet(cmd, flag.ExitOnError)
		md := fs.String("md", "../../REALECOMTEST.md", "REALECOMTEST.md path")
		out := fs.String("out", "bench/realecom/manifest.json", "manifest JSON output")
		_ = fs.Parse(args)
		data, err := os.ReadFile(*md)
		if err != nil {
			fatal(err)
		}
		m, err := buildManifest(*md, data)
		if err != nil {
			fatal(err)
		}
		if err := saveManifest(*out, m); err != nil {
			fatal(err)
		}
		fmt.Printf("wrote %s: %d queries (%d read, %d write), %d sections, %d tables, %d reference counts\n",
			*out, m.QueryCount, m.ReadCount, m.WriteCount, m.Sections, len(m.Tables), len(m.ReferenceCounts))
	case "gen-seed":
		fs := flag.NewFlagSet(cmd, flag.ExitOnError)
		md := fs.String("md", "../../REALECOMTEST.md", "REALECOMTEST.md path")
		tier := fs.String("tier", "smoke", "seed tier: smoke|mid|reference")
		out := fs.String("out", "bench/realecom/seed", "TSV output directory")
		_ = fs.Parse(args)
		_, info, err := generateSeed(*md, *out, *tier)
		if err != nil {
			fatal(err)
		}
		fmt.Printf("tier=%s rows=%d tables=%d combined_tsv_sha256=%s dir=%s\n", info.Tier, info.TotalRows, len(info.Tables), info.TSVSHA256, *out)
	case "load":
		fs := flag.NewFlagSet(cmd, flag.ExitOnError)
		manifestPath := fs.String("manifest", "bench/realecom/manifest.json", "manifest path")
		seedDir := fs.String("seed-dir", "bench/realecom/seed", "TSV seed directory")
		addr := fs.String("addr", "127.0.0.1:3306", "MySQL-protocol server addr")
		user := fs.String("user", "root", "user")
		pass := fs.String("password", "", "password")
		dbName := fs.String("db", "realecom_bench", "database")
		fresh := fs.Bool("fresh", false, "drop seed tables first")
		batch := fs.Int("batch", 500, "rows per INSERT statement")
		_ = fs.Parse(args)
		m, err := loadManifest(*manifestPath)
		if err != nil {
			fatal(err)
		}
		cfg := RunConfig{Addr: *addr, User: *user, Password: *pass, DBName: *dbName}
		if err := loadSeed(cfg, m, *seedDir, *batch, *fresh); err != nil {
			fatal(err)
		}
		fmt.Printf("loaded %s into %s at %s\n", *seedDir, *dbName, *addr)
	case "update-manifest":
		fs := flag.NewFlagSet(cmd, flag.ExitOnError)
		manifestPath := fs.String("manifest", "bench/realecom/manifest.json", "manifest path")
		readReport := fs.String("read-report", "", "read benchmark report JSON")
		writeReport := fs.String("write-report", "", "write benchmark report JSON")
		_ = fs.Parse(args)
		m, err := loadManifest(*manifestPath)
		if err != nil {
			fatal(err)
		}
		for _, rp := range []string{*readReport, *writeReport} {
			if rp == "" {
				continue
			}
			b, err := os.ReadFile(rp)
			if err != nil {
				fatal(err)
			}
			var rep BenchmarkReport
			if err := json.Unmarshal(b, &rep); err != nil {
				fatal(err)
			}
			applyManifestExpectations(m, &rep)
		}
		if err := saveManifest(*manifestPath, m); err != nil {
			fatal(err)
		}
		fmt.Printf("updated %s expected checksums/affected/state hashes\n", *manifestPath)
	case "run":
		fs := flag.NewFlagSet(cmd, flag.ExitOnError)
		cfg := RunConfig{}
		fs.StringVar(&cfg.ManifestPath, "manifest", "bench/realecom/manifest.json", "manifest path")
		fs.StringVar(&cfg.Addr, "addr", "127.0.0.1:3306", "MySQL-protocol server addr")
		fs.StringVar(&cfg.User, "user", "root", "user")
		fs.StringVar(&cfg.Password, "password", "", "password")
		fs.StringVar(&cfg.DBName, "db", "realecom_bench", "database")
		fs.StringVar(&cfg.Workload, "workload", "read", "read|write|mixed")
		fs.IntVar(&cfg.Clients, "clients", 1, "concurrent clients")
		fs.IntVar(&cfg.Trials, "trials", 1, "repeated measured trials")
		fs.IntVar(&cfg.Warmup, "warmup", 0, "read warmup passes")
		fs.StringVar(&cfg.Order, "order", "original", "original|shuffled")
		fs.BoolVar(&cfg.Explain, "explain", false, "capture EXPLAIN plan labels outside timing")
		fs.BoolVar(&cfg.ProfileCnt, "profile-counters", false, "capture mkddb per-query counter deltas")
		fs.BoolVar(&cfg.StateHash, "state-hash", false, "compute final table state hashes after writes")
		fs.StringVar(&cfg.BaselinePath, "baseline", "", "baseline report JSON to compare")
		fs.StringVar(&cfg.OutPath, "out", "", "report JSON output path")
		fs.StringVar(&cfg.Label, "label", "", "report cell label")
		fs.BoolVar(&cfg.Cold, "cold", false, "label run as cold-cache trial")
		fs.DurationVar(&cfg.Timeout, "timeout", 60*time.Second, "per-query timeout")
		fs.BoolVar(&cfg.UpdateManifest, "update-manifest", false, "write expected checksums into the manifest")
		fs.StringVar(&cfg.MKDDDataDir, "mkddb-data-dir", "", "mkddb data directory (record file sizes and row widths)")
		fs.StringVar(&cfg.WidthMode, "width-mode", "", "declared (default) or optimized width comparison label")
		cpuProfile := fs.String("cpuprofile", "", "write CPU profile to this file for the run")
		memProfile := fs.String("memprofile", "", "write heap profile to this file after the run")
		_ = fs.Parse(args)
		if cfg.MKDDDataDir == "" {
			cfg.MKDDDataDir = os.Getenv("MKDD_DATA_DIR")
		}
		if cfg.MKDDDataDir == "" {
			cfg.MKDDDataDir = os.Getenv("MKDD_DB_DIR")
		}
		if cfg.WidthMode == "" {
			cfg.WidthMode = os.Getenv("WIDTH_MODE")
		}
		if cfg.WidthMode == "" {
			cfg.WidthMode = "declared"
		}
		m, err := loadManifest(cfg.ManifestPath)
		if err != nil {
			fatal(err)
		}
		if *cpuProfile != "" {
			f, cerr := os.Create(*cpuProfile)
			if cerr != nil {
				fatal(cerr)
			}
			if perr := pprof.StartCPUProfile(f); perr != nil {
				fatal(perr)
			}
			defer func() { pprof.StopCPUProfile(); _ = f.Close() }()
		}
		rep, err := runBenchmark(cfg, m)
		if *memProfile != "" {
			if f, cerr := os.Create(*memProfile); cerr == nil {
				_ = pprof.WriteHeapProfile(f)
				_ = f.Close()
			}
		}
		if err != nil {
			fatal(err)
		}
		if cfg.UpdateManifest {
			applyManifestExpectations(m, rep)
			if err := saveManifest(cfg.ManifestPath, m); err != nil {
				fatal(err)
			}
		}
		if cfg.OutPath == "" {
			writeStdout(rep)
		} else {
			fmt.Printf("wrote report %s: engine=%s workload=%s queries=%d errors=%d wall_ms=%.1f qps=%.2f\n",
				cfg.OutPath, rep.Engine, rep.Workload, rep.QueryCount, rep.ErrorCount, rep.WallMs, rep.ThroughputQPS)
			if len(rep.BaselineMismatches) > 0 {
				fmt.Printf("baseline mismatches: %d\n", len(rep.BaselineMismatches))
			}
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", cmd)
		os.Exit(2)
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
