package main

import (
	"encoding/json"
	"os"
)

func writeStdout(v any) {
	b, _ := json.MarshalIndent(v, "", "  ")
	_, _ = os.Stdout.Write(append(b, '\n'))
}
