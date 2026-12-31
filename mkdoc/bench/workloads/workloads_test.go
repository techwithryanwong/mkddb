package workloads

import (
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
