package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"time"
)

type Result struct {
	Env        map[string]string `json:"env"`
	Workload   string            `json:"workload"`
	RecordSize int               `json:"record_size_bytes"`
	Threads    int               `json:"threads"`
	DurationS  float64           `json:"duration_s"`
	Ops        int64             `json:"ops"`
	OpsPerSec  float64           `json:"ops_per_sec"`
	P99Ms      float64           `json:"p99_ms"`
}

func main() {
	wl := flag.String("workload", "A", "YCSB workload A-F")
	size := flag.Int("record-size", 200, "record size bytes")
	threads := flag.Int("threads", 1, "threads")
	dur := flag.Duration("duration", 10*time.Second, "duration")
	out := flag.String("out", "", "output json path")
	flag.Parse()

	res := Result{
		Env: map[string]string{
			"go_version": runtime.Version(),
			"gomaxprocs": fmt.Sprintf("%d", runtime.GOMAXPROCS(0)),
			"os":         runtime.GOOS,
			"arch":       runtime.GOARCH,
		},
		Workload:   *wl,
		RecordSize: *size,
		Threads:    *threads,
		DurationS:  dur.Seconds(),
		Ops:        0,
		OpsPerSec:  0,
		P99Ms:      0,
	}
	// Smoke: do a tiny amount of work.
	start := time.Now()
	n := int64(0)
	for time.Since(start) < time.Second && time.Since(start) < *dur {
		n++
	}
	res.Ops = n
	if res.DurationS > 0 {
		res.OpsPerSec = float64(n) / res.DurationS
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if *out != "" {
		f, err := os.Create(*out)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer f.Close()
		json.NewEncoder(f).Encode(res)
	} else {
		enc.Encode(res)
	}
}
