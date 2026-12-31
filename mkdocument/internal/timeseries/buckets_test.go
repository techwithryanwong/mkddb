package timeseries

import (
	"bytes"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestBucketSplitPruneAndLatePoint(t *testing.T) {
	store, err := NewBucketStore(TimeSeriesConfig{BucketSpanSecs: 1})
	if err != nil {
		t.Fatal(err)
	}
	points := make([]Point, maxBucketPoints+2)
	for i := range points {
		points[i] = Point{TimeMS: 1050, Meta: "a", Encoded: []byte("a")}
	}
	points[len(points)-1] = Point{TimeMS: 2050, Meta: "b", Encoded: []byte("b")}
	if err = store.Append(points); err != nil {
		t.Fatal(err)
	}
	store.SealBefore(2000)
	if err = store.Append([]Point{{TimeMS: 999, Meta: "a", Encoded: []byte("old")}, {TimeMS: 1049, Meta: "a", Encoded: []byte("late")}, {TimeMS: -1, Meta: "a", Encoded: []byte("negative")}}); err != nil {
		t.Fatal(err)
	}
	a := "a"
	var found [][]byte
	stats, err := store.VisitRange(&a, 1049, 1050, func(p Point) error { found = append(found, p.Encoded); return nil })
	if err != nil || len(found) != maxBucketPoints+2 || stats.BucketsRead != 3 || stats.PointsRead != uint64(len(found)) || !bytes.Equal(found[len(found)-1], []byte("late")) {
		t.Fatalf("scan count %d stats %+v error %v", len(found), stats, err)
	}
	buckets := store.BucketMetadata()
	if len(buckets) != 6 || buckets[0].MinTimeMS != -1 || !buckets[3].Sealed {
		t.Fatalf("metadata %+v", buckets)
	}
}

func TestAdaptiveSpanFromMeasuredDensity(t *testing.T) {
	dense, err := NewBucketStore(DefaultTimeSeriesConfig())
	if err != nil {
		t.Fatal(err)
	}
	points := make([]Point, 600)
	for i := range points {
		points[i] = Point{TimeMS: int64(i * 10), Meta: "a", Encoded: []byte("d")}
	}
	if err = dense.Append(points); err != nil {
		t.Fatal(err)
	}
	if got := dense.BucketMetadata(); len(got) < 2 {
		t.Fatalf("dense span kept a single bucket window: %+v", got)
	}
	sparse, err := NewBucketStore(DefaultTimeSeriesConfig())
	if err != nil {
		t.Fatal(err)
	}
	for i := range 16 {
		if err = sparse.Append([]Point{{TimeMS: int64(i) * 60_000, Meta: "a", Encoded: []byte("s")}}); err != nil {
			t.Fatal(err)
		}
	}
	if got := sparse.BucketMetadata(); len(got) != 1 {
		t.Fatalf("sparse series split too aggressively: %+v", got)
	}
	fixed, err := NewBucketStore(TimeSeriesConfig{BucketSpanSecs: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err = fixed.Append([]Point{{TimeMS: 10, Encoded: []byte("a")}, {TimeMS: 1500, Encoded: []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	if got := fixed.BucketMetadata(); len(got) != 2 {
		t.Fatalf("explicit span %+v", got)
	}
}

func TestBucketDocumentRoundTripAndMemoryBound(t *testing.T) {
	store, err := NewBucketStore(TimeSeriesConfig{TimeField: "ts", MetaField: "host", BucketSpanSecs: 60})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		doc := core.Document{
			{Key: "ts", Value: core.Value{Kind: core.KindDateTime, TimeMs: int64(i * 1000)}},
			{Key: "host", Value: core.Value{Kind: core.KindString, Str: "a"}},
			{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: int32(i)}},
		}
		if err = store.AppendDocument(doc); err != nil {
			t.Fatal(err)
		}
	}
	var seen int
	_, err = store.VisitDocuments(nil, 0, 2500, func(d core.Document) error {
		seen++
		n, _ := codec.Get(d, "n")
		if n.Kind != core.KindInt32 {
			t.Fatalf("row %+v", d)
		}
		return nil
	})
	if err != nil || seen != 3 {
		t.Fatalf("documents %d %v", seen, err)
	}
	if meta := store.BucketMetadata(); len(meta) != 1 || meta[0].Count != 3 {
		t.Fatalf("retention metadata %+v", meta)
	}
}
