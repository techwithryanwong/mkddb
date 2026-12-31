package observe

import (
	"testing"
	"time"
)

func TestSlowLogThresholdAndRing(t *testing.T) {
	now := int64(1_700_000_000_000)
	sl := NewSlowLog(SlowLogConfig{
		ThresholdMS: 10,
		Capacity:    2,
		Now:         func() time.Time { return time.UnixMilli(now) },
	})
	if sl.Record(SlowQueryEntry{Namespace: "db.c", DurationMS: 5}) {
		t.Fatal("below-threshold query should not be recorded")
	}
	if sl.Len() != 0 {
		t.Fatalf("len = %d want 0", sl.Len())
	}
	if !sl.Record(SlowQueryEntry{Namespace: "db.c", DurationMS: 10, ShapeHash: 1}) {
		t.Fatal("equal-threshold query should be recorded")
	}
	if !sl.Record(SlowQueryEntry{Namespace: "db.c", DurationMS: 50, ShapeHash: 1}) {
		t.Fatal("slow query should be recorded")
	}
	if !sl.Record(SlowQueryEntry{Namespace: "db.c", DurationMS: 20, ShapeHash: 2}) {
		t.Fatal("slow query should be recorded")
	}
	if sl.Len() != 2 {
		t.Fatalf("ring capacity violated: len=%d", sl.Len())
	}
	recent := sl.Recent(0)
	if len(recent) != 2 || recent[0].DurationMS != 50 || recent[1].DurationMS != 20 {
		t.Fatalf("ring contents = %+v", recent)
	}
	if recent[0].TimestampMS != now {
		t.Fatalf("timestamp = %d want %d", recent[0].TimestampMS, now)
	}
	if got := sl.Recent(1); len(got) != 1 || got[0].DurationMS != 20 {
		t.Fatalf("Recent(1) = %+v", got)
	}
	seen, recorded, sampled := sl.Counters()
	if seen != 4 || recorded != 3 || sampled != 0 {
		t.Fatalf("counters = seen %d recorded %d sampled %d", seen, recorded, sampled)
	}
	// SetThreshold takes effect for subsequent records.
	sl.SetThreshold(100)
	if sl.Record(SlowQueryEntry{Namespace: "db.c", DurationMS: 50}) {
		t.Fatal("new threshold not enforced")
	}
	sl.SetLevel(ProfilerOff)
	if sl.Record(SlowQueryEntry{Namespace: "db.c", DurationMS: 5000}) {
		t.Fatal("off level recorded entry")
	}
}

func TestSlowLogSamplingDeterministic(t *testing.T) {
	mk := func() (int, int) {
		sl := NewSlowLog(SlowLogConfig{ThresholdMS: 1, Capacity: 10000, SampleRate: 0.5, Seed: 42})
		recorded := 0
		for i := 0; i < 1000; i++ {
			if sl.Record(SlowQueryEntry{Namespace: "db.c", DurationMS: 5}) {
				recorded++
			}
		}
		seen, rec, sampled := sl.Counters()
		if seen != 1000 || uint64(recorded) != rec || uint64(1000-recorded) != sampled {
			t.Fatalf("counters inconsistent: seen=%d rec=%d sampled=%d recorded=%d", seen, rec, sampled, recorded)
		}
		return recorded, sl.Len()
	}
	r1, l1 := mk()
	r2, l2 := mk()
	if r1 != r2 || l1 != l2 {
		t.Fatalf("sampling not deterministic: %d/%d vs %d/%d", r1, l1, r2, l2)
	}
	if r1 < 400 || r1 > 600 {
		t.Fatalf("sample count %d out of expected range for p=0.5", r1)
	}
	// Sample rate 1 records everything.
	all := NewSlowLog(SlowLogConfig{ThresholdMS: 1, SampleRate: 1})
	for i := 0; i < 50; i++ {
		all.Record(SlowQueryEntry{DurationMS: 5})
	}
	if all.Len() != 50 {
		t.Fatalf("rate 1 recorded %d want 50", all.Len())
	}
}

func TestSlowLogProfilerLevelsAndCap(t *testing.T) {
	sl := NewSlowLogDetailed(SlowLogConfig{ThresholdMS: 10, Level: ProfilerSlow, ProfileCap: 3, Capacity: 100})
	for i := 1; i <= 5; i++ {
		sl.Record(SlowQueryEntry{Namespace: "db.c", DurationMS: uint64(i * 10), ShapeHash: uint64(i)})
	}
	if sl.ProfileLen() != 3 {
		t.Fatalf("profile slow len = %d want 3 (5 >= threshold, cap 3)", sl.ProfileLen())
	}
	if !sl.ShouldProfile(SlowQueryEntry{DurationMS: 10}) || sl.ShouldProfile(SlowQueryEntry{DurationMS: 9}) {
		t.Fatal("ShouldProfile slow semantics wrong")
	}

	sl.SetLevel(ProfilerAll)
	if !sl.ShouldProfile(SlowQueryEntry{DurationMS: 0}) {
		t.Fatal("all should profile every query")
	}
	for i := 1; i <= 5; i++ {
		sl.Record(SlowQueryEntry{Namespace: "db.c", DurationMS: uint64(i * 100), ShapeHash: 99})
	}
	prof := sl.Profile(0)
	if len(prof) != 3 {
		t.Fatalf("profile cap = %d want 3", len(prof))
	}
	if prof[0].DurationMS != 300 || prof[1].DurationMS != 400 || prof[2].DurationMS != 500 {
		t.Fatalf("profile cap kept wrong entries: %+v", prof)
	}
	docs := sl.ProfileDocuments()
	if len(docs) != 3 {
		t.Fatalf("profile docs = %d want 3", len(docs))
	}
	if name := sl.Profile(1)[0].Namespace; name != "db.c" {
		t.Fatalf("doc namespace = %q", name)
	}

	sl.SetLevel(ProfilerOff)
	if sl.ShouldProfile(SlowQueryEntry{DurationMS: 100000}) {
		t.Fatal("off should not profile")
	}

	levels := map[ProfilerLevel]string{ProfilerOff: "off", ProfilerSlow: "slow", ProfilerAll: "all"}
	for lvl, want := range levels {
		if lvl.String() != want {
			t.Fatalf("level %d string = %q want %q", lvl, lvl.String(), want)
		}
		got, err := ParseProfilerLevel(want)
		if err != nil || got != lvl {
			t.Fatalf("ParseProfilerLevel(%q) = %v, %v", want, got, err)
		}
	}
	if _, err := ParseProfilerLevel("bogus"); err == nil {
		t.Fatal("expected parse error")
	}
}

func TestSlowLogPerShapeAggregation(t *testing.T) {
	sl := NewSlowLog(SlowLogConfig{ThresholdMS: 1, Capacity: 1000, ProfileCap: 1000})
	hash, shape := NormalizeQueryShape("find", "orders", []string{"status", "_id"})
	hash2, _ := NormalizeQueryShape("find", "orders", []string{"_id", "status"})
	if hash != hash2 || shape != "find:orders(_id,status)" {
		t.Fatalf("shape normalization = %d %q / %d", hash, shape, hash2)
	}
	for i := 1; i <= 100; i++ {
		sl.Record(SlowQueryEntry{
			ShapeHash: hash, Shape: shape, Namespace: "db.orders",
			DurationMS: uint64(i), RowsExamined: uint64(i), RowsReturned: 2, Operation: "find",
		})
	}
	// A second shape with a different latency distribution.
	for i := 0; i < 10; i++ {
		sl.Record(SlowQueryEntry{ShapeHash: 999, Namespace: "db.users", DurationMS: 500, RowsExamined: 100, RowsReturned: 0})
	}
	aggs := sl.ShapeAggregates()
	if len(aggs) != 2 {
		t.Fatalf("aggregates = %+v", aggs)
	}
	first := aggs[0]
	if first.ShapeHash != hash || first.Count != 100 {
		t.Fatalf("first aggregate = %+v", first)
	}
	if first.P50MS != 50 || first.P95MS != 95 || first.P99MS != 99 {
		t.Fatalf("percentiles = p50 %d p95 %d p99 %d", first.P50MS, first.P95MS, first.P99MS)
	}
	if first.MeanMS != 50.5 {
		t.Fatalf("mean = %v want 50.5", first.MeanMS)
	}
	if first.RowsExamined != 5050 || first.RowsReturned != 200 {
		t.Fatalf("row totals = %d/%d", first.RowsExamined, first.RowsReturned)
	}
	second, ok := sl.ShapeAggregate(999)
	if !ok || second.Count != 10 || second.MeanMS != 500 || second.P99MS != 500 {
		t.Fatalf("second aggregate = %+v ok=%v", second, ok)
	}
	sl.Reset()
	if len(sl.ShapeAggregates()) != 0 || sl.Len() != 0 || sl.ProfileLen() != 0 {
		t.Fatal("reset did not clear state")
	}
}
