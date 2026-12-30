package validators

import "strings"

func runGofmt(ctx Context) Result {
	args := []string{"gofmt", "-l", "."}
	exit, out := execCmd(ctx, ctx.Root, args...)
	log := append(logHeader(args...), out...)
	if exit != 0 {
		return failLog(exit, log, "gofmt exited nonzero")
	}
	if strings.TrimSpace(string(out)) != "" {
		return failLog(1, log, "gofmt reports unformatted files")
	}
	return okLog(0, append(log, []byte("gofmt clean\n")...))
}
