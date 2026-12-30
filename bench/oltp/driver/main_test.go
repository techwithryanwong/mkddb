package main

import "testing"

func TestPaddedValueStableAndLength(t *testing.T) {
	a := paddedValue("y", 12, 3, 60)
	b := paddedValue("y", 12, 3, 60)
	if a != b {
		t.Fatalf("paddedValue not deterministic: %q vs %q", a, b)
	}
	if len(a) != 60 {
		t.Fatalf("paddedValue len=%d want 60", len(a))
	}
	if c := paddedValue("y", 13, 3, 60); c == a {
		t.Fatalf("paddedValue collision %q", c)
	}
}

func TestComputeLatencyPercentiles(t *testing.T) {
	durs := make([]float64, 1000)
	for i := range durs {
		durs[i] = float64(i + 1)
	}
	st := computeLatency(durs)
	if st.Count != 1000 {
		t.Fatalf("count=%d", st.Count)
	}
	if st.P50 != 500 || st.P99 != 990 || st.P999 != 999 {
		t.Fatalf("unexpected percentiles: %+v", st)
	}
	if st.Max != 1000 || st.Mean != 500.5 {
		t.Fatalf("unexpected max/mean: %+v", st)
	}
}

func TestDiffStatus(t *testing.T) {
	d := diffStatus(
		map[string]int64{"mkddb_write_commit_count": 10, "mkddb_write_wal_sync_calls": 8},
		map[string]int64{"mkddb_write_commit_count": 15, "mkddb_write_wal_sync_calls": 12},
	)
	if d["mkddb_write_commit_count"] != 5 || d["mkddb_write_wal_sync_calls"] != 4 {
		t.Fatalf("unexpected delta: %v", d)
	}
	if got := diffStatus(nil, map[string]int64{"x": 1}); got != nil {
		t.Fatalf("expected nil for empty before, got %v", got)
	}
}
