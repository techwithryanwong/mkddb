package validators

import (
	"os"
	"path/filepath"
	"strings"
)

func runProtectedPaths(ctx Context) Result {
	var log []byte
	base := ctx.BaseCommit
	if base == "" {
		base = "main"
	}
	commit := ctx.Commit
	if commit == "" {
		commit = "HEAD"
	}
	args := []string{"git", "-C", ctx.Root, "diff", "--name-only", base + ".." + commit}
	exit, out := execCmd(ctx, ctx.Root, args...)
	log = append(log, logHeader(args...)...)
	log = append(log, out...)
	if exit != 0 {
		return failLog(exit, log, "git diff failed")
	}
	protectedBytes, err := os.ReadFile(filepath.Join(ctx.Root, "ci", "protected_paths.txt"))
	if err != nil {
		return failLog(1, log, "read protected paths: "+err.Error())
	}
	var patterns []string
	for _, line := range strings.Split(string(protectedBytes), "\n") {
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "#") {
			patterns = append(patterns, line)
		}
	}
	var violations []string
	for _, line := range strings.Split(string(out), "\n") {
		p := strings.TrimSpace(line)
		if p == "" {
			continue
		}
		for _, pat := range patterns {
			if strings.HasSuffix(pat, "/") {
				if strings.HasPrefix(p, pat) {
					violations = append(violations, p+" matches protected "+pat)
				}
			} else if p == pat {
				violations = append(violations, p+" is protected")
			}
		}
	}
	if len(violations) > 0 {
		log = append(log, []byte("protected path violations:\n"+strings.Join(violations, "\n")+"\n")...)
		return failLog(1, log, "protected paths modified")
	}
	return okLog(0, append(log, []byte("protected paths untouched in "+base+".."+commit+"\n")...))
}
