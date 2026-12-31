// Command mkdocd is the mkdoc server daemon.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/server"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	opts, err := server.ParseArgs(args, os.Getenv)
	if err != nil {
		if errors.Is(err, server.ErrHelp) {
			fmt.Fprint(os.Stdout, server.Usage())
			return 0
		}
		fmt.Fprintf(os.Stderr, "mkdocd: %v\n", err)
		fmt.Fprintln(os.Stderr, "Run 'mkdocd --help' for usage.")
		return 2
	}
	node, err := server.StartNode(*opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "mkdocd: %v\n", err)
		return 1
	}

	sigCh := make(chan os.Signal, 4)
	signal.Notify(sigCh, syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	for {
		select {
		case sig := <-sigCh:
			if sig == syscall.SIGHUP {
				if rerr := node.Reload(); rerr != nil {
					fmt.Fprintf(os.Stderr, "mkdocd: certificate reload failed: %v\n", rerr)
				} else {
					fmt.Fprintln(os.Stderr, "mkdocd: reloaded TLS certificates")
				}
				continue
			}
			shutdown(node)
			return 0
		case aerr := <-node.AcceptErrors():
			fmt.Fprintf(os.Stderr, "mkdocd: listener error: %v\n", aerr)
			shutdown(node)
			return 1
		}
	}
}

func shutdown(node *server.Node) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := node.Shutdown(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "mkdocd: shutdown error: %v\n", err)
	}
}
