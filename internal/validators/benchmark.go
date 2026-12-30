package validators

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"
)

type benchResults struct {
	Passed bool   `json:"passed"`
	Error  string `json:"error,omitempty"`
}

func runBenchmark(ctx Context) Result {
	var log []byte
	outPath := filepath.Join(ctx.Root, ".world", "bench", "results.json")
	if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
		return failLog(1, log, "mkdir bench output: "+err.Error())
	}
	ctx.Timeout = 20 * time.Minute
	args := []string{"go", "run", "./cmd/mkbench", "--root", ctx.Root, "--out", outPath}
	exit, out := execCmd(ctx, ctx.Root, args...)
	log = append(log, logHeader(args...)...)
	log = append(log, out...)
	if exit != 0 {
		return failLog(exit, log, "mkbench exited nonzero")
	}
	b, err := os.ReadFile(outPath)
	if err != nil {
		return failLog(1, log, "read benchmark results: "+err.Error())
	}
	var br benchResults
	if err := json.Unmarshal(b, &br); err != nil {
		return failLog(1, log, "parse benchmark results: "+err.Error())
	}
	log = append(log, []byte("\nbenchmark results:\n")...)
	log = append(log, b...)
	if !br.Passed {
		return failLog(1, log, "benchmark acceptance thresholds not met")
	}
	return okLog(0, log)
}
