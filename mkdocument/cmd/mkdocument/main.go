// Command mkdocument is the mkdocument CLI (embedded shell, import/export, admin).
package main

import (
	"os"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/cli"
)

func main() {
	os.Exit(cli.Run(os.Args[1:]))
}
