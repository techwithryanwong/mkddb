package conformance

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// 1M-row cursor constant-RSS measurement helper (task M5-14).
//
// Enable explicitly:
//
//	MKDOCUMENT_CONFORMANCE_RSS=1 go test ./conformance -run TestCursor1MConstantRSS -v -timeout 30m
//
// Rows default to 1,000,000 (override with MKDOCUMENT_CONFORMANCE_ROWS). The test
// seeds a large collection in batches, iterates it through a batched cursor
// and samples the mkdocumentd process RSS to verify memory stays bounded (no
// full-scope materialization) while streaming. When MKDOCUMENT_CONFORMANCE_URI is
// used (external server), RSS sampling is skipped and throughput is reported.

const rssDocPayload = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx" // 100 bytes

type rssSampler struct {
	pid     int
	enabled bool
}

func (s *rssSampler) read() int64 {
	if !s.enabled || s.pid <= 0 {
		return 0
	}
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(s.pid)).Output()
	if err != nil {
		return 0
	}
	rssKB, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		return 0
	}
	return rssKB * 1024
}

// CursorRSSReport summarizes the measurement.
type CursorRSSReport struct {
	Rows            int
	RSSStartBytes   int64
	RSSAfterSeed    int64
	RSSMaxBytes     int64
	RSSMinAfterWarm int64
	GrowthBytes     int64
	Elapsed         time.Duration
}

func TestCursor1MConstantRSS(t *testing.T) {
	if os.Getenv("MKDOCUMENT_CONFORMANCE_RSS") != "1" {
		t.Skip("set MKDOCUMENT_CONFORMANCE_RSS=1 to run the 1M-row cursor RSS measurement")
	}
	rows := 1_000_000
	if raw := os.Getenv("MKDOCUMENT_CONFORMANCE_ROWS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			t.Fatalf("invalid MKDOCUMENT_CONFORMANCE_ROWS %q", raw)
		}
		rows = n
	}
	batchSize := 1000
	insertBatch := 5000
	maxGrowthMB := int64(128)
	if raw := os.Getenv("MKDOCUMENT_CONFORMANCE_MAX_GROWTH_MB"); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 {
			maxGrowthMB = n
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	srv := startServer(t, false)
	client := connectClient(t, srv.uri, "", "")
	db := client.Database("conformance_rss")
	coll := db.Collection("rows")
	_ = coll.Drop(ctx)

	sampler := &rssSampler{pid: srv.pid, enabled: srv.managed}
	rssStart := sampler.read()
	start := time.Now()

	// Seed in batches; each batch is small so server memory must not scale with
	// the full collection size between batches.
	payload := strings.Repeat("x", 100)
	for startIdx := 0; startIdx < rows; startIdx += insertBatch {
		end := startIdx + insertBatch
		if end > rows {
			end = rows
		}
		batch := make([]any, 0, end-startIdx)
		for i := startIdx; i < end; i++ {
			batch = append(batch, bson.D{
				{Key: "_id", Value: i},
				{Key: "payload", Value: payload},
				{Key: "group", Value: i % 7},
			})
		}
		if _, err := coll.InsertMany(ctx, batch); err != nil {
			t.Fatalf("seed batch at %d: %v", startIdx, err)
		}
		t.Logf("seeded rows %d..%d in %s", startIdx, end-1, time.Since(start))
	}
	rssAfterSeed := sampler.read()

	// Stream the entire collection through a bounded cursor.
	cur, err := coll.Find(ctx, bson.D{}, options.Find().SetBatchSize(int32(batchSize)))
	if err != nil {
		t.Fatalf("find cursor: %v", err)
	}
	defer func() { _ = cur.Close(ctx) }()
	if cur.ID() == 0 {
		t.Fatalf("cursor id = 0; server did not return a cursor for %d rows", rows)
	}
	rssMinAfterWarm := int64(-1)
	rssMax := rssAfterSeed
	count := 0
	sampleEvery := 5000
	for cur.Next(ctx) {
		count++
		if count%sampleEvery == 0 && sampler.enabled {
			rss := sampler.read()
			if rss > rssMax {
				rssMax = rss
			}
			if count >= sampleEvery*2 { // after warm-up
				if rssMinAfterWarm < 0 || rss < rssMinAfterWarm {
					rssMinAfterWarm = rss
				}
			}
			if count%(sampleEvery*20) == 0 {
				t.Logf("cursor rows=%d rss=%d MiB", count, rss>>20)
			}
		}
	}
	if err := cur.Err(); err != nil {
		t.Fatalf("cursor error after %d rows: %v", count, err)
	}
	if count != rows {
		t.Fatalf("cursor returned %d rows want %d", count, rows)
	}
	elapsed := time.Since(start)
	report := CursorRSSReport{
		Rows:            rows,
		RSSStartBytes:   rssStart,
		RSSAfterSeed:    rssAfterSeed,
		RSSMaxBytes:     rssMax,
		RSSMinAfterWarm: rssMinAfterWarm,
		Elapsed:         elapsed,
	}
	if sampler.enabled {
		growth := int64(0)
		if rssMax > rssAfterSeed {
			growth = rssMax - rssAfterSeed
		}
		report.GrowthBytes = growth
		t.Logf("1M cursor RSS: start=%d MiB after_seed=%d MiB max=%d MiB after_warm_min=%d MiB growth=%d MiB elapsed=%s",
			rssStart>>20, rssAfterSeed>>20, rssMax>>20, rssMinAfterWarm>>20, growth>>20, elapsed)
		if growth > maxGrowthMB<<20 {
			t.Fatalf("cursor RSS growth %d MiB exceeds bound %d MiB (rows=%d)", growth>>20, maxGrowthMB, rows)
		}
	} else {
		t.Logf("1M cursor (external server, RSS sampling skipped): rows=%d elapsed=%s", rows, elapsed)
	}
	_ = coll.Drop(ctx)
}
