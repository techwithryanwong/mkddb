// Command mkdoc is the mkdoc CLI (embedded shell, import/export, admin).
package main

import (
	"os"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/cli"
)

func main() {
	os.Exit(cli.Run(os.Args[1:]))
}
