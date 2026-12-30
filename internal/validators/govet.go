package validators

func runGovet(ctx Context) Result {
	args := []string{"go", "vet", "./..."}
	exit, out := execCmd(ctx, ctx.Root, args...)
	log := append(logHeader(args...), out...)
	if exit != 0 {
		return failLog(exit, log, "go vet failed")
	}
	return okLog(exit, append(log, []byte("go vet clean\n")...))
}
