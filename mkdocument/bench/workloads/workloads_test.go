package workloads

import (
	"context"
	"math/rand"
	"testing"
)

func TestLoadEmbeddedWorkloads(t *testing.T) {
	all, err := LoadEmbedded()
	if err != nil {
		t.Fatalf("LoadEmbedded: %v", err)
	}
	if len(all) != len(Names) {
		t.Fatalf("loaded %d workloads, want %d", len(all), len(Names))
	}
	for _, name := range Names {
		w := all[name]
		if w == nil {
			t.Fatalf("missing workload %q", name)
		}
		if w.Workload != name {
			t.Errorf("%s: workload field = %q", name, w.Workload)
		}
		if len(w.Collections) == 0 || len(w.Operations) == 0 || len(w.Indexes) == 0 {
			t.Errorf("%s: empty collections/operations/indexes", name)
		}
		if w.TotalWeight() <= 0 {
			t.Errorf("%s: total weight <= 0", name)
		}
		// Every operation must reference a known collection or be explicitly
		// cross-collection/transactional; we just check the op map is non-empty
		// for structural sanity here.
		if len(w.OperationNames()) != len(w.Operations) {
			t.Errorf("%s: operation names length mismatch", name)
		}
	}
}

func TestParseRejectsBadWorkloads(t *testing.T) {
	cases := []string{
		`{}`,
		`{"workload":"x","version":1,"collections":[],"operations":[]}`,
		`{"workload":"x","version":1,"collections":[{"name":"c"}],"operations":[]}`,
		`{"workload":"x","version":1,"collections":[{"name":"c"}],"operations":[{"name":"o","weight":0,"phase":"read","operation":{"find":"c"}}]}`,
		`{"workload":"x","version":1,"collections":[{"name":"c"}],"operations":[{"name":"o","weight":1,"phase":"read","operation":{"find":"c"}}],"indexes":[{"collection":"missing","name":"i","key":{"a":1}}]}`,
	}
	for i, c := range cases {
		if _, err := Parse([]byte(c)); err == nil {
			t.Errorf("case %d: expected error, got nil", i)
		}
	}
}

func TestSelectOperationDeterministic(t *testing.T) {
	w, err := Load("cms")
	if err != nil {
		t.Fatal(err)
	}
	r1 := rand.New(rand.NewSource(42))
	r2 := rand.New(rand.NewSource(42))
	for i := 0; i < 100; i++ {
		a := w.SelectOperation(r1)
		b := w.SelectOperation(r2)
		if a == "" || a != b {
			t.Fatalf("iteration %d: %q != %q", i, a, b)
		}
	}
}

func TestParameterSubstitution(t *testing.T) {
	params := map[string]any{"n": 7, "s": "hi"}
	got := SubstituteParams(map[string]any{
		"a": "{{n}}",
		"b": []any{"{{s}}", 3},
		"c": "x{{n}}y",
	}, params)
	m := got.(map[string]any)
	if m["a"] != 7 {
		t.Fatalf("a=%v", m["a"])
	}
	arr := m["b"].([]any)
	if arr[0] != "hi" || arr[1] != 3 {
		t.Fatalf("b=%v", arr)
	}
	if m["c"] != "x7y" {
		t.Fatalf("c=%v", m["c"])
	}
}

func TestResultCollector(t *testing.T) {
	c := &MemoryCollector{}
	c.Record(Result{Operation: "op", Rows: 2})
	c.Add(Result{Operation: "op2"})
	if len(c.Results) != 2 {
		t.Fatalf("len=%d", len(c.Results))
	}
	if c.Results[0].Operation != "op" || c.Results[0].Rows != 2 {
		t.Fatalf("bad result: %+v", c.Results[0])
	}
}

func TestWeightedMixSelection(t *testing.T) {
	w, err := Load("cms")
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(1))
	mix := "read_heavy"
	if _, ok := w.WorkloadMixes[mix]; !ok {
		t.Skip("no mix")
	}
	name := w.SelectOperationForMix(rng, mix)
	if name == "" {
		t.Fatal("empty selection")
	}
}

func TestRunnerContract(t *testing.T) {
	w, err := Load("cms")
	if err != nil {
		t.Fatal(err)
	}
	mem := &MemoryCollector{}
	runner := NewRunner()
	report, err := runner.Run(context.Background(), w, func(ctx context.Context, op Operation, params map[string]any) (Result, error) {
		return Result{Rows: 1}, nil
	}, RunOptions{Seed: 9, Iterations: 4, Warmup: 1, Collector: mem})
	if err != nil {
		t.Fatal(err)
	}
	if report.Total != 5 {
		t.Fatalf("total=%d", report.Total)
	}
	if len(mem.Results) != 5 {
		t.Fatalf("collector=%d", len(mem.Results))
	}
}
