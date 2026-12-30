package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"world.local/playground/internal/mkddb/query"
)

func TestSmokeExpectedErrorAllowlist(t *testing.T) {
	// Pinned cases must parse and synthesize cleanly enough to reach execution.
	for id, exp := range smokeExpectedErrors {
		if exp.Code == 0 || len(exp.State) != 5 {
			t.Errorf("%s has invalid expectation %+v", id, exp)
		}
	}
	// Only whitelisted IDs may pass the matcher.
	if smokeErrorMatches("V0061", nil) || smokeErrorMatches("V0001", nil) {
		t.Fatal("unexpected match for non-allowlisted case")
	}
	// A mismatch in code must not be swallowed.
	if smokeErrorMatches("V0632", &fakeSmokeErr{code: 1067, state: "42000"}) {
		t.Fatal("wrong code unexpectedly matched expected error")
	}
	if !smokeErrorMatches("V0632", &fakeSmokeErr{code: 1505, state: "HY000"}) {
		t.Fatal("expected 1505/HY000 did not match")
	}
	if smokeErrorMatches("V0632", &fakeSmokeErr{code: 1505, state: "42000"}) {
		t.Fatal("wrong state unexpectedly matched expected error")
	}
}

type fakeSmokeErr struct {
	code  int
	state string
}

func (e *fakeSmokeErr) Error() string      { return "fake" }
func (e *fakeSmokeErr) MySQLCode() int     { return e.code }
func (e *fakeSmokeErr) MySQLState() string { return e.state }

// TestVitessCorpusConformance locks in the syntax conformance result:
// every validSQL case must parse and every invalidSQL case must be rejected.
func TestVitessCorpusConformance(t *testing.T) {
	dir := filepath.Join("..", "..", "testdata", "mysql_syntax")
	load := func(name string) []sqlCase {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		var cases []sqlCase
		if err := json.Unmarshal(b, &cases); err != nil {
			t.Fatal(err)
		}
		return cases
	}
	valid := load("vitess_valid_sql.json")
	invalid := load("vitess_invalid_sql.json")
	if len(valid) != 1614 || len(invalid) != 65 {
		t.Fatalf("unexpected corpus size: valid=%d invalid=%d", len(valid), len(invalid))
	}
	validFailed := 0
	for _, c := range valid {
		if _, err := query.Parse(c.Input); err != nil {
			validFailed++
			if validFailed <= 10 {
				t.Errorf("valid case %s failed to parse: %v\ninput: %s", c.ID, err, c.Input)
			}
		}
	}
	invalidAccepted := 0
	for _, c := range invalid {
		if _, err := query.Parse(c.Input); err == nil {
			invalidAccepted++
			if invalidAccepted <= 10 {
				t.Errorf("invalid case %s was accepted\ninput: %s", c.ID, c.Input)
			}
		}
	}
	if validFailed != 0 || invalidAccepted != 0 {
		t.Fatalf("Vitess corpus conformance failed: valid_failed=%d/%d invalid_accepted=%d/%d",
			validFailed, len(valid), invalidAccepted, len(invalid))
	}
	t.Logf("Vitess corpus conformance: %d/%d valid parsed, %d/%d invalid rejected",
		len(valid), len(valid), len(invalid), len(invalid))
}
