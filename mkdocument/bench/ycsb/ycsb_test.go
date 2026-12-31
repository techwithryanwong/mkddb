package main

import (
	"os/exec"
	"testing"
)

func TestYCSBSmoke(t *testing.T) {
	cmd := exec.Command("go", "run", ".", "-duration", "1s")
	cmd.Dir = "."
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("ycsb run failed: %v\n%s", err, out)
	}
}
