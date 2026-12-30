package validators

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"time"
)

// Context is the deterministic input for a validator run.
type Context struct {
	Root         string
	BaseCommit   string
	Commit       string
	DiffHash     string
	ArtifactPath string
	Timeout      time.Duration
}

// Result is the structured output of one deterministic validator.
type Result struct {
	Name         string
	Version      string
	Passed       bool
	ExitCode     int
	Log          []byte
	ArtifactPath string
	ArtifactHash string
}

// Run dispatches a validator by name from the validator bundle.
func Run(name, version string, ctx Context) Result {
	var r Result
	switch name {
	case "gofmt":
		r = runGofmt(ctx)
	case "govet":
		r = runGovet(ctx)
	case "gobuild":
		r = runGoBuild(ctx)
	case "gotest":
		r = runGoTest(ctx)
	case "acceptance":
		r = runAcceptance(ctx)
	case "dependencies":
		r = runDependencies(ctx)
	case "stacklaw":
		r = runStackLaw(ctx)
	case "templates":
		r = runTemplates(ctx)
	case "protected_paths":
		r = runProtectedPaths(ctx)
	case "artifact_hash":
		r = runArtifactHash(ctx)
	case "benchmark":
		r = runBenchmark(ctx)
	default:
		r = Result{Passed: false, ExitCode: 127, Log: []byte("unknown validator " + name)}
	}
	r.Name = name
	r.Version = version
	if r.Log == nil {
		r.Log = []byte{}
	}
	return r
}

// execCmd runs a command in ctx.Root and returns exit code and combined output.
func execCmd(ctx Context, dir string, args ...string) (int, []byte) {
	if dir == "" {
		dir = ctx.Root
	}
	timeout := ctx.Timeout
	if timeout == 0 {
		timeout = 5 * time.Minute
	}
	cctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, args[0], args[1:]...)
	cmd.Dir = dir
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	exit := 0
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			exit = ee.ExitCode()
		} else {
			exit = 127
			fmt.Fprintf(&buf, "\nexec error: %v\n", err)
		}
		if cctx.Err() == context.DeadlineExceeded {
			fmt.Fprintf(&buf, "\ntimeout after %s\n", timeout)
			if exit == 0 {
				exit = 124
			}
		}
	}
	return exit, buf.Bytes()
}

func logHeader(args ...string) []byte {
	return []byte("$ " + joinArgs(args) + "\n")
}

func joinArgs(args []string) string {
	out := ""
	for i, a := range args {
		if i > 0 {
			out += " "
		}
		out += a
	}
	return out
}

func failLog(exit int, log []byte, reason string) Result {
	return Result{Passed: false, ExitCode: exit, Log: append(log, []byte("\nFAIL: "+reason+"\n")...)}
}

func okLog(exit int, log []byte) Result {
	return Result{Passed: exit == 0, ExitCode: exit, Log: log}
}
