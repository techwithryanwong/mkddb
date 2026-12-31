// Command mkdoc is the mkdoc CLI (embedded shell, import/export, admin).
//
// TODO(M2): wire subcommands documented in internal/cli/cli.go.
package main

import (
	"fmt"
	"os"
)

func main() {
	args := os.Args[1:]
	if len(args) == 0 {
		fmt.Println("mkdoc skeleton (greenfield Go NoSQL engine)")
		fmt.Println("subcommands: init shell exec import export explain stats doctor backup restore index bench admin")
		return
	}
	switch args[0] {
	case "init", "shell", "exec", "import", "export", "explain", "stats", "doctor",
		"backup", "restore", "index", "bench", "admin":
		fmt.Fprintf(os.Stderr, "mkdoc %q not implemented yet — see mkdoc/docs/IMPLEMENTATION_PLAN.md\n", args[0])
		os.Exit(2)
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", args[0])
		os.Exit(2)
	}
}
