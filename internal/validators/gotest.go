package validators

func runGoTest(ctx Context) Result {
	args := []string{"go", "test", "./...", "-count=1"}
	exit, out := execCmd(ctx, ctx.Root, args...)
	log := append(logHeader(args...), out...)
	if exit != 0 {
		return failLog(exit, log, "go test ./... failed")
	}
	return okLog(exit, log)
}
