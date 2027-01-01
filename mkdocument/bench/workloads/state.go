package workloads

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// LoadSeedState rebuilds the SeedState lookup tables from an already-seeded
// database. Used with --skip-seed so parameter resolution stays valid across
// benchmark runs without re-seeding. Samples are deterministic for a given seed.
func LoadSeedState(ctx context.Context, mc *MongoConn, w *Workload, seed int64) (*SeedState, error) {
	state := &SeedState{
		Workload: w.Workload,
		Now:      time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		RNG:      rand.New(rand.NewSource(seed)),
	}
	// Deterministic sample: sort by _id and skip through the collection with a
	// fixed stride so we cover the whole dataset with bounded memory.
	const sampleCap = 4000
	sample := func(coll string, fn func(bson.M)) error {
		opts := options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetProjection(bson.M{"_id": 1})
		cur, err := mc.Coll(coll).Find(ctx, bson.M{}, opts)
		if err != nil {
			return fmt.Errorf("%s: %w", coll, err)
		}
		defer cur.Close(ctx)
		n := 0
		for cur.Next(ctx) {
			var m bson.M
			if err := cur.Decode(&m); err != nil {
				return err
			}
			if n < sampleCap || (n%max(1, n/64) == 0) {
				fn(m)
			}
			n++
		}
		return cur.Err()
	}
	get := func(m bson.M, key string) any { return m[key] }
	getStr := func(m bson.M, key string) string {
		if s, ok := m[key].(string); ok {
			return s
		}
		return ""
	}
	switch w.Workload {
	case "cms":
		_ = sample("cms_sites", func(m bson.M) {
			if s := getStr(m, "_id"); s != "" {
				state.Sites = append(state.Sites, s)
				if t := getStr(m, "tenantId"); t != "" {
					state.Tenants = appendUnique(state.Tenants, t)
					state.SiteByTenant = ensureMap(state.SiteByTenant)
					state.SiteByTenant[t] = append(state.SiteByTenant[t], s)
				}
			}
		})
		if len(state.Tenants) == 0 {
			state.Tenants = []string{"t-0000"}
		}
		_ = sample("cms_content", func(m bson.M) {
			state.ContentIDs = append(state.ContentIDs, get(m, "_id"))
			if s := getStr(m, "slug"); s != "" {
				state.Slugs = append(state.Slugs, s)
			}
			if t := getStr(m, "tenantId"); t != "" {
				state.ContentTenants = append(state.ContentTenants, t)
			}
			if status, _ := m["status"].(string); status == "published" {
				state.RecentContent = append(state.RecentContent, get(m, "_id"))
			}
			if a := getStr(m, "authorId"); a != "" {
				state.Authors = appendUnique(state.Authors, a)
			}
			if tags, ok := m["tags"].(bson.A); ok {
				for _, v := range tags {
					if s, ok := v.(string); ok {
						state.Tags = appendUnique(state.Tags, s)
					}
				}
			}
			if cats, ok := m["categoryIds"].(bson.A); ok {
				for _, v := range cats {
					if s, ok := v.(string); ok {
						state.Categories = appendUnique(state.Categories, s)
					}
				}
			}
		})
		_ = sample("cms_revisions", func(m bson.M) {
			state.RevisionIDs = append(state.RevisionIDs, get(m, "_id"))
		})
		_ = sample("cms_assets", func(m bson.M) {
			state.AssetIDs = append(state.AssetIDs, get(m, "_id"))
		})
		_ = sample("cms_comments", func(m bson.M) {
			state.CommentIDs = append(state.CommentIDs, get(m, "_id"))
		})
		if len(state.RecentContent) == 0 {
			state.RecentContent = state.ContentIDs
		}
	case "reddit":
		_ = sample("reddit_users", func(m bson.M) {
			if s := getStr(m, "_id"); s != "" {
				state.Users = append(state.Users, s)
			}
		})
		_ = sample("reddit_subreddits", func(m bson.M) {
			if s := getStr(m, "_id"); s != "" {
				state.Subreddits = append(state.Subreddits, s)
			}
		})
		_ = sample("reddit_posts", func(m bson.M) {
			state.PostIDs = append(state.PostIDs, get(m, "_id"))
			if s := getStr(m, "authorId"); s != "" {
				state.PostAuthors = append(state.PostAuthors, s)
			}
			if s := getStr(m, "subredditId"); s != "" {
				state.PostSubs = append(state.PostSubs, s)
			}
		})
	case "logging_analytics":
		state.Services = []string{"checkout", "auth", "search", "payments", "inventory", "notifications", "gateway", "billing", "shipping", "analytics"}
		state.Loggers = []string{"app", "worker", "db", "http"}
		state.Metrics = []string{"cache.hit.ratio", "cpu.util", "disk.io.write", "gc.pause.ms", "http.req.rate", "mem.used", "net.rx.bytes", "net.tx.bytes", "queue.depth"}
		_ = sample("logs_events", func(m bson.M) {
			if s := getStr(m, "host"); s != "" {
				state.Hosts = appendUnique(state.Hosts, s)
			}
		})
	}
	return state, nil
}

func appendUnique(dst []string, v string) []string {
	if v == "" {
		return dst
	}
	for _, x := range dst {
		if x == v {
			return dst
		}
	}
	return append(dst, v)
}

var _ = mongo.ErrNoDocuments
