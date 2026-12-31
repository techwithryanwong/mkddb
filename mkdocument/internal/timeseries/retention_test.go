package timeseries

import (
	"context"
	"math"
	"math/rand"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func tsTestDoc(ts int64, meta string, amount float64) core.Document {
	return core.Document{
		{Key: "ts", Value: core.Value{Kind: core.KindDateTime, TimeMs: ts}},
		{Key: "meta", Value: core.Value{Kind: core.KindString, Str: meta}},
		{Key: "amount", Value: core.Value{Kind: core.KindDouble, Double: amount}},
	}
}

func newRetentionStore(t *testing.T) (*BucketStore, int64) {
	t.Helper()
	store, err := NewBucketStore(TimeSeriesConfig{TimeField: "ts", MetaField: "meta", BucketSpanSecs: 60})
	if err != nil {
		t.Fatal(err)
	}
	base := int64(60000) * 28_000_000 // 1_680_000_000_000, aligned to 60s bucket windows
	return store, base
}

func TestRetentionDropsWholeExpiredBuckets(t *testing.T) {
	store, base := newRetentionStore(t)
	// old windows: base+10_000 (max=+10_000), two metas
	// boundary window: base+60_000..base+90_000 (max=+90_000) -> kept at cutoff base+80_000
	// recent window: base+120_000..base+170_000
	oldA := tsTestDoc(base+10_000, "a", 1)
	oldB := tsTestDoc(base+5_000, "b", 2)
	boundary := tsTestDoc(base+90_000, "a", 3)
	recent := tsTestDoc(base+170_000, "a", 4)
	for _, d := range []core.Document{oldA, oldB, boundary, recent} {
		if err := store.AppendDocument(d); err != nil {
			t.Fatal(err)
		}
	}
	store.SealBefore(math.MaxInt64)
	metaBefore := store.BucketMetadata()
	if len(metaBefore) != 4 {
		t.Fatalf("buckets before retention=%d want 4: %+v", len(metaBefore), metaBefore)
	}
	// Capture surviving bucket payloads (keyed by identity) to prove no rewrite.
	keptBefore := map[string][]byte{}
	store.mu.Lock()
	for _, s := range store.series {
		for _, win := range s.windows {
			for _, bk := range s.buckets[win] {
				if bk.info.MinTimeMS >= base+60_000 {
					key := bk.info.Meta + "|" + itoaTS(bk.info.MinTimeMS) + "|" + itoaTS(bk.info.MaxTimeMS)
					keptBefore[key] = append([]byte(nil), bk.data...)
				}
			}
		}
	}
	store.mu.Unlock()

	now := base + 3_680_000 // cutoff = now - 3600s = base + 80_000
	job := &RetentionJob{Policy: RetentionPolicy{ExpireAfterSecs: 3600}, Store: store, Now: func() int64 { return now }}
	dropped, err := job.Run(now)
	if err != nil {
		t.Fatal(err)
	}
	if dropped != 2 {
		t.Fatalf("dropped=%d want 2", dropped)
	}
	metaAfter := store.BucketMetadata()
	if len(metaAfter) != 2 {
		t.Fatalf("buckets after retention=%d want 2: %+v", len(metaAfter), metaAfter)
	}
	for _, m := range metaAfter {
		if m.MaxTimeMS < base+80_000 {
			t.Fatalf("expired bucket not dropped: %+v", m)
		}
	}
	// Boundary bucket kept (max == base+90_000 >= cutoff base+80_000).
	foundBoundary := false
	for _, m := range metaAfter {
		if m.MaxTimeMS == base+90_000 {
			foundBoundary = true
		}
	}
	if !foundBoundary {
		t.Fatalf("boundary bucket dropped: %+v", metaAfter)
	}
	// Surviving buckets remain readable with exact payloads; expired are gone.
	rows, err := store.ScanRange(base, base+1_000_000)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("remaining rows=%d want 2", len(rows))
	}
	gotDocs := make(map[string]bool)
	for _, raw := range rows {
		d, err := codec.DecodeBSON(raw)
		if err != nil {
			t.Fatal(err)
		}
		ts, _ := fieldPathValue(d, "ts")
		if ts.TimeMs < base+80_000 {
			t.Fatalf("expired point returned: ts=%d", ts.TimeMs)
		}
		gotDocs[string(raw)] = true
	}
	// Kept bucket payload bytes were not rewritten (same content).
	checkedKept := 0
	store.mu.Lock()
	for _, s := range store.series {
		for _, win := range s.windows {
			for _, bk := range s.buckets[win] {
				key := bk.info.Meta + "|" + itoaTS(bk.info.MinTimeMS) + "|" + itoaTS(bk.info.MaxTimeMS)
				if before, ok := keptBefore[key]; ok {
					checkedKept++
					if string(bk.data) != string(before) {
						store.mu.Unlock()
						t.Fatal("surviving bucket payload was rewritten")
					}
				}
			}
		}
	}
	store.mu.Unlock()
	if checkedKept != len(keptBefore) {
		t.Fatalf("checked kept buckets=%d want %d", checkedKept, len(keptBefore))
	}
	// Second run drops nothing; metrics accumulate.
	dropped2, err := job.Run(now)
	if err != nil || dropped2 != 0 {
		t.Fatalf("second run dropped=%d err=%v", dropped2, err)
	}
	metrics := job.Metrics()
	if metrics.BucketsDropped != 2 || metrics.Runs != 2 || metrics.LastDropped != 0 {
		t.Fatalf("metrics=%+v", metrics)
	}
	// Validation errors.
	if _, err := (&RetentionJob{Store: store}).Run(now); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("zero expire err=%v", err)
	}
	if _, err := (&RetentionJob{Policy: RetentionPolicy{ExpireAfterSecs: 1}}).Run(now); err == nil {
		t.Fatal("nil store should error")
	}
}

func TestRetentionSchedulerJitterAndLifecycle(t *testing.T) {
	store, base := newRetentionStore(t)
	if err := store.AppendDocument(tsTestDoc(base, "m", 1)); err != nil {
		t.Fatal(err)
	}
	now := base + 1_000_000_000
	job := &RetentionJob{
		Policy: RetentionPolicy{ExpireAfterSecs: 10}, Store: store,
		Now: func() int64 { return now }, JitterFraction: 0.2, Rand: rand.New(rand.NewSource(1)),
	}
	// Jitter stays within +/- fraction of the interval.
	for i := 0; i < 100; i++ {
		d := job.jitter(100 * time.Millisecond)
		if d < 80*time.Millisecond || d > 120*time.Millisecond {
			t.Fatalf("jitter out of bounds: %v", d)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 4)
	done := job.Start(ctx, 2*time.Millisecond, func(err error) { errCh <- err })
	deadline := time.After(2 * time.Second)
	for {
		if job.Metrics().Runs >= 1 {
			break
		}
		select {
		case err := <-errCh:
			t.Fatalf("scheduler error: %v", err)
		case <-deadline:
			t.Fatal("scheduler did not run")
		case <-time.After(2 * time.Millisecond):
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("scheduler did not stop")
	}
	if job.Metrics().BucketsDropped == 0 {
		t.Fatalf("scheduler run did not drop expired bucket: %+v", job.Metrics())
	}
}

func itoaTS(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	if neg {
		b = append([]byte{'-'}, b...)
	}
	return string(b)
}
