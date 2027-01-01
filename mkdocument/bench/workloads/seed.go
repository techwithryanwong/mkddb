package workloads

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// SeedState holds lookup data needed by the parameter resolver.
type SeedState struct {
	Workload string
	// cms
	Tenants        []string
	Sites          []string // site ids
	SiteByTenant   map[string][]string
	ContentIDs      []interface{} // bson.ObjectID
	ContentTenants  []string
	ContentSlugs    []string
	RecentContent   []interface{}
	RevisionIDs    []interface{}
	AssetIDs       []interface{}
	CommentIDs     []interface{}
	Slugs          []string
	Authors        []string
	Tags           []string
	Categories     []string
	// reddit
	Subreddits     []string
	Users          []string
	PostIDs        []interface{}
	PostAuthors    []string
	PostSubs       []string
	CommentPostIDs []interface{}
	// logging
	Services       []string
	Loggers        []string
	Hosts          []string
	Metrics        []string
	// generic
	Now            time.Time
	RNG            *rand.Rand
	SkippedIndexes []string
}

// CreateIndexes creates all spec indexes, recording failures if IgnoreIndexErrors.
func CreateIndexes(ctx context.Context, mc *MongoConn, w *Workload, state *SeedState) error {
	for _, idx := range w.Indexes {
		if err := mc.CreateIndex(ctx, idx.Collection, idx); err != nil {
			if IgnoreIndexErrors && state != nil {
				state.SkippedIndexes = append(state.SkippedIndexes, idx.Collection+"."+idx.Name+": "+err.Error())
				fmt.Printf("skipped index %s.%s: %v\n", idx.Collection, idx.Name, err)
				continue
			}
			return fmt.Errorf("index %s: %w", idx.Name, err)
		}
	}
	return nil
}

// IgnoreIndexErrors, when true, records index creation failures instead of
// aborting seeding (useful for comparing engines with different index support).
var IgnoreIndexErrors bool

// SeedState.SkippedIndexes holds index names that could not be created.

// Seed dispatches to the workload-specific seeder.
func Seed(ctx context.Context, mc *MongoConn, w *Workload, deployment string, seed int64, state *SeedState) error {
	if state == nil {
		state = &SeedState{}
	}
	mc.DropDB(ctx)
	state.Workload = w.Workload
	rng := rand.New(rand.NewSource(seed))
	state.RNG = rng
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	state.Now = base
	switch w.Workload {
	case "cms":
		return seedCMS(ctx, mc, w, deployment, rng, state)
	case "reddit":
		return seedReddit(ctx, mc, w, deployment, rng, state)
	case "logging_analytics":
		return seedLogging(ctx, mc, w, deployment, rng, state)
	default:
		return fmt.Errorf("unknown workload %s", w.Workload)
	}
}

// helper: oid
func newOID() bson.ObjectID { return bson.NewObjectID() }

// helper: zipf-ish pick
func pickZipf(rng *rand.Rand, items []string, skew float64) string {
	if len(items) == 0 {
		return ""
	}
	// simple: power-law index
	u := rng.Float64()
	idx := int(float64(len(items)) * (1 - (1-u)*(1-u))) // skew toward low indices
	if idx >= len(items) {
		idx = len(items) - 1
	}
	if idx < 0 {
		idx = 0
	}
	return items[idx]
}

// helper: uniform string id
func fmtID(prefix string, n int) string {
	return fmt.Sprintf("%s-%06d", prefix, n)
}

var _ = bson.ObjectID{}
