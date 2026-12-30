package validators

func runAcceptance(ctx Context) Result {
	args := []string{"go", "test", "./internal/mkddb/...", "-count=1"}
	exit, out := execCmd(ctx, ctx.Root, args...)
	log := append(logHeader(args...), out...)
	if exit != 0 {
		return failLog(exit, log, "mkddb acceptance suite failed")
	}
	return okLog(exit, append(log, []byte("mkddb acceptance suite passed\n")...))
}
