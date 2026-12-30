package validators

import (
	"os"
	"path/filepath"
)

func runGoBuild(ctx Context) Result {
	// Build all packages first.
	argsAll := []string{"go", "build", "./..."}
	exit, out := execCmd(ctx, ctx.Root, argsAll...)
	log := append(logHeader(argsAll...), out...)
	if exit != 0 {
		return failLog(exit, log, "go build ./... failed")
	}
	// Build the mkddb artifact.
	artifact := ctx.ArtifactPath
	if artifact == "" {
		artifact = filepath.Join(ctx.Root, ".world", "artifacts", "mkddb")
	}
	if err := os.MkdirAll(filepath.Dir(artifact), 0o755); err != nil {
		return failLog(1, log, "mkdir artifacts: "+err.Error())
	}
	args := []string{"go", "build", "-o", artifact, "./cmd/mkddb"}
	exit, out = execCmd(ctx, ctx.Root, args...)
	log = append(log, logHeader(args...)...)
	log = append(log, out...)
	if exit != 0 {
		return failLog(exit, log, "go build mkddb failed")
	}
	return Result{
		Passed:       true,
		ExitCode:     0,
		Log:          append(log, []byte("mkddb artifact built: "+artifact+"\n")...),
		ArtifactPath: artifact,
	}
}
