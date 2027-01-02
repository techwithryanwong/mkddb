package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

var versionCounter atomic.Uint64

// versionRunBase offsets generated revision versions per process so repeated
// benchmark runs against the same seeded database do not collide on the
// content_version_unique index.
var versionRunBase = 100000 + int(time.Now().UnixNano()%1_000_000_000)

// NewParamResolver returns a ParamResolver bound to state.
func NewParamResolver(state *SeedState, now time.Time) ParamResolver {
	return func(ctx context.Context, w *Workload, op Operation, rng *rand.Rand) (map[string]any, error) {
		if state.Now.IsZero() {
			state.Now = now
		}
		if rng == nil {
			rng = rand.New(rand.NewSource(1))
		}
		// parse sources
		sources := map[string]map[string]any{}
		for k, raw := range w.ParameterSources {
			var m map[string]any
			if err := json.Unmarshal(raw, &m); err != nil {
				m = map[string]any{}
			}
			sources[k] = m
		}
		params := map[string]any{}
		params["now"] = state.Now
		// resolve with dependency passes
		for pass := 0; pass < 10; pass++ {
			progress := false
			for name, src := range sources {
				if _, done := params[name]; done {
					continue
				}
				// check dependsOn
				if deps, ok := src["dependsOn"].([]any); ok {
					ready := true
					for _, d := range deps {
						if dn, ok := d.(string); ok {
							if _, ok := params[dn]; !ok {
								ready = false
								break
							}
						}
					}
					if !ready {
						continue
					}
				}
				v, err := resolveSource(name, src, w, state, params, rng)
				if err != nil {
					return nil, err
				}
				params[name] = v
				progress = true
			}
			if !progress {
				break
			}
		}
		// fill missing with nil
		for name := range sources {
			if _, ok := params[name]; !ok {
				params[name] = nil
			}
		}
		// derived convenience params used by ops
		derivedTimes := map[string]time.Duration{
			"feedWindowStart":   -24 * time.Hour,
			"nowMinus5m":        -5 * time.Minute,
			"nowMinus15m":       -15 * time.Minute,
			"nowMinus1h":        -time.Hour,
			"nowMinus6h":        -6 * time.Hour,
			"nowMinus24h":       -24 * time.Hour,
			"nowMinus7d":        -7 * 24 * time.Hour,
			"nowMinus30d":       -30 * 24 * time.Hour,
			"createdBefore":     0,
			"windowEnd":         0,
			"cursorPublishedAt": 0,
		}
		for k, d := range derivedTimes {
			if _, ok := params[k]; !ok {
				params[k] = state.Now.Add(d)
			}
		}
		if _, ok := params["nowMinus24hMs"]; !ok {
			params["nowMinus24hMs"] = state.Now.Add(-24 * time.Hour).UnixMilli()
		}
		if _, ok := params["activeSubredditIds"]; !ok {
			out := []any{}
			for i := 0; i < 20 && i < len(state.Subreddits); i++ {
				out = append(out, state.Subreddits[rng.Intn(len(state.Subreddits))])
			}
			params["activeSubredditIds"] = out
		}
		if _, ok := params["parentCommentIds"]; !ok {
			params["parentCommentIds"] = []any{}
		}
		if _, ok := params["parentId"]; !ok {
			params["parentId"] = nil
		}
		if _, ok := params["postAuthorId"]; !ok {
			if len(state.PostAuthors) > 0 {
				params["postAuthorId"] = state.PostAuthors[rng.Intn(len(state.PostAuthors))]
			} else if len(state.Users) > 0 {
				params["postAuthorId"] = state.Users[rng.Intn(len(state.Users))]
			} else {
				params["postAuthorId"] = "u-000000"
			}
		}
		if _, ok := params["windowStart"]; !ok {
			params["windowStart"] = state.Now.Add(-7 * 24 * time.Hour)
		}
		if _, ok := params["windowEnd"]; !ok {
			params["windowEnd"] = state.Now
		}
		if _, ok := params["createdBefore"]; !ok {
			params["createdBefore"] = state.Now
		}
		if _, ok := params["hourAgo"]; !ok {
			params["hourAgo"] = state.Now.Add(-1 * time.Hour)
		}
		if _, ok := params["nowMinus1h"]; !ok {
			params["nowMinus1h"] = state.Now.Add(-1 * time.Hour)
		}
		// computedHotRank
		if _, ok := params["computedHotRank"]; !ok {
			params["computedHotRank"] = rng.Float64()
		}
		// parentDepthPlusOne etc
		if _, ok := params["parentDepthPlusOne"]; !ok {
			params["parentDepthPlusOne"] = 1
		}
		if _, ok := params["parentPath"]; !ok {
			params["parentPath"] = ""
		}
		if _, ok := params["newContentId"]; !ok {
			params["newContentId"] = bson.NewObjectID()
		}
		if _, ok := params["newSlug"]; !ok {
			params["newSlug"] = fmt.Sprintf("draft-%d-%x", time.Now().UnixNano(), rng.Intn(1<<30))
		}
		if _, ok := params["newTitle"]; !ok {
			params["newTitle"] = "New Title"
		}
		if _, ok := params["body"]; !ok {
			params["body"] = randomString(rng, 1000)
		}
		if _, ok := params["title"]; !ok {
			params["title"] = "Title"
		}
		if _, ok := params["newPostId"]; !ok {
			params["newPostId"] = bson.NewObjectID()
		}
		if _, ok := params["newBody"]; !ok {
			params["newBody"] = randomString(rng, 500)
		}
		if _, ok := params["newCommentId"]; !ok {
			params["newCommentId"] = bson.NewObjectID()
		}
		if _, ok := params["commentBody"]; !ok {
			params["commentBody"] = randomString(rng, 200)
		}
		if _, ok := params["newSubId"]; !ok {
			params["newSubId"] = bson.NewObjectID()
		}
		if _, ok := params["newRevisionId"]; !ok {
			params["newRevisionId"] = bson.NewObjectID()
		}
		// Operations that insert a revision need a fresh unique _id each time.
		params["revisionId"] = bson.NewObjectID()
		if _, ok := params["version"]; !ok {
			// Monotonic high version range avoids collisions with seeded and
			// concurrently generated revisions under content_version_unique.
			params["version"] = int(versionCounter.Add(1)) + versionRunBase
		}
		if _, ok := params["tag"]; !ok {
			if len(state.Tags) > 0 {
				params["tag"] = state.Tags[rng.Intn(len(state.Tags))]
			} else {
				params["tag"] = "tag"
			}
		}
		if _, ok := params["newTitle"]; !ok {
			params["newTitle"] = "New Title"
		}
		// window variants for relative-time 'window'
		if _, ok := params["window"]; !ok {
			variants := []time.Duration{15 * time.Minute, time.Hour, 6 * time.Hour, 24 * time.Hour, 7 * 24 * time.Hour}
			params["window"] = variants[rng.Intn(len(variants))]
		}
		// feedWindowStart
		if _, ok := params["feedWindowStart"]; !ok {
			params["feedWindowStart"] = state.Now.Add(-24 * time.Hour)
		}
		// parentCommentIds placeholder (resolved below if needed)
		_ = state
		return params, nil
	}
}

func resolveSource(name string, src map[string]any, w *Workload, state *SeedState, params map[string]any, rng *rand.Rand) (any, error) {
	kind, _ := src["kind"].(string)
	switch kind {
	case "clock":
		return state.Now, nil
	case "sample", "sampled":
		if vals, ok := src["values"].([]any); ok && len(vals) > 0 {
			return vals[rng.Intn(len(vals))], nil
		}
		return nil, nil
	case "relative-time":
		// return a time based on now
		// variants
		if vs, ok := src["variants"].([]any); ok && len(vs) > 0 {
			v := vs[rng.Intn(len(vs))]
			if s, ok := v.(string); ok {
				dur, err := parseDur(s)
				if err == nil {
					return state.Now.Add(-dur), nil
				}
			}
		}
		return state.Now.Add(-24 * time.Hour), nil
	case "weighted":
		vals, _ := src["values"].(map[string]any)
		// pick weighted key
		type kv struct {
			k string
			w float64
		}
		var items []kv
		total := 0.0
		for k, v := range vals {
			wt := 1.0
			if f, ok := v.(float64); ok {
				wt = f
			}
			items = append(items, kv{k, wt})
			total += wt
		}
		x := rng.Float64() * total
		acc := 0.0
		for _, it := range items {
			acc += it.w
			if x < acc {
				return it.k, nil
			}
		}
		if len(items) > 0 {
			return items[len(items)-1].k, nil
		}
		return nil, nil
	case "uniform":
		vals, _ := src["values"].(string)
		// range like u-000000..u-020000
		if vals != "" {
			// try parse prefix and range
			if id := genUniformID(rng, vals); id != "" {
				return id, nil
			}
		}
		// service accounts / user ids for logging actor
		if vals == "user ids + service accounts" {
			if rng.Intn(2) == 0 {
				return fmt.Sprintf("u-%06d", rng.Intn(20000)), nil
			}
			return "svc-account", nil
		}
		// host lookup? handled by lookup
		return nil, nil
	case "zipf":
		// determine by name / collection
		switch name {
		case "tenantId":
			if len(state.Tenants) > 0 {
				return pickZipfStr(rng, state.Tenants, 1.1), nil
			}
		case "categoryId":
			if len(state.Categories) > 0 {
				return pickZipfStr(rng, state.Categories, 1.2), nil
			}
		case "service":
			if len(state.Services) > 0 {
				return pickZipfStr(rng, state.Services, 1.0), nil
			}
		case "subredditId":
			if len(state.Subreddits) > 0 {
				return pickZipfStr(rng, state.Subreddits, 1.2), nil
			}
		case "userId":
			if len(state.Users) > 0 {
				return pickZipfStr(rng, state.Users, 1.15), nil
			}
		case "tag":
			if len(state.Tags) > 0 {
				return pickZipfStr(rng, state.Tags, 1.2), nil
			}
		}
		// fallback: pick from collection if specified
		if coll, ok := src["collection"].(string); ok {
			ids := collectionIDs(state, coll)
			if len(ids) > 0 {
				return ids[rng.Intn(len(ids))], nil
			}
		}
		return nil, nil
	case "zipf-recent":
		switch name {
		case "contentId":
			if len(state.RecentContent) > 0 {
				idx := rng.Intn(len(state.RecentContent))
				// skew toward end (recent)
				idx = len(state.RecentContent) - 1 - rng.Intn(len(state.RecentContent)/5+1)
				if idx < 0 {
					idx = 0
				}
				return state.RecentContent[idx], nil
			}
			if len(state.ContentIDs) > 0 {
				return state.ContentIDs[rng.Intn(len(state.ContentIDs))], nil
			}
		case "postId":
			if len(state.PostIDs) > 0 {
				idx := len(state.PostIDs) - 1 - rng.Intn(len(state.PostIDs)/5+1)
				if idx < 0 {
					idx = 0
				}
				return state.PostIDs[idx], nil
			}
		}
		// fallback collection
		if coll, ok := src["collection"].(string); ok {
			ids := collectionIDs(state, coll)
			if len(ids) > 0 {
				return ids[rng.Intn(len(ids))], nil
			}
		}
		return nil, nil
	case "lookup":
		// collection-based lookup
		coll, _ := src["collection"].(string)
		// host pinned to service
		if name == "host" {
			svc, _ := params["service"].(string)
			// find hosts for service
			// state doesn't map; generate
			return fmt.Sprintf("host-%s-0", svc), nil
		}
		if name == "httpPath" {
			svc, _ := params["service"].(string)
			return fmt.Sprintf("/api/%s", svc), nil
		}
		if name == "slug" {
			if len(state.Slugs) > 0 {
				return state.Slugs[rng.Intn(len(state.Slugs))], nil
			}
			return fmt.Sprintf("post-%d", rng.Intn(1000)), nil
		}
		if name == "assetHash" {
			return fmt.Sprintf("hash-%d", rng.Intn(1000000)), nil
		}
		if name == "traceId" {
			if len(state.PostIDs) > 0 { // no; use logs trace range
			}
			return fmt.Sprintf("trace-%d", rng.Intn(500000)), nil
		}
		if name == "parentCommentIds" {
			// return empty list; executor handles
			return []any{}, nil
		}
		if name == "subscribedSubredditIds" {
			// sample up to 50 subreddit ids
			out := []any{}
			for i := 0; i < 50 && i < len(state.Subreddits); i++ {
				out = append(out, state.Subreddits[rng.Intn(len(state.Subreddits))])
			}
			return out, nil
		}
		if name == "commentId" {
			ids := collectionIDs(state, coll)
			if len(ids) > 0 {
				return ids[rng.Intn(len(ids))], nil
			}
			return bson.NewObjectID(), nil
		}
		// generic lookup from collection
		ids := collectionIDs(state, coll)
		if len(ids) > 0 {
			// if filter/limit present, just sample
			limit := 1
			if l, ok := src["limit"].(float64); ok {
				limit = int(l)
			}
			if limit <= 1 {
				return ids[rng.Intn(len(ids))], nil
			}
			out := []any{}
			for i := 0; i < limit && i < len(ids); i++ {
				out = append(out, ids[rng.Intn(len(ids))])
			}
			return out, nil
		}
		// assetHash etc already handled
		return nil, nil
	}
	return nil, nil
}

func collectionIDs(state *SeedState, coll string) []interface{} {
	switch coll {
	case "cms_content":
		return state.ContentIDs
	case "cms_revisions":
		return state.RevisionIDs
	case "cms_assets":
		return state.AssetIDs
	case "cms_comments":
		return state.CommentIDs
	case "cms_sites":
		// return site ids as strings
		out := make([]interface{}, len(state.Sites))
		for i, s := range state.Sites {
			out[i] = s
		}
		return out
	case "reddit_posts":
		return state.PostIDs
	case "reddit_users":
		out := make([]interface{}, len(state.Users))
		for i, s := range state.Users {
			out[i] = s
		}
		return out
	case "reddit_subreddits":
		out := make([]interface{}, len(state.Subreddits))
		for i, s := range state.Subreddits {
			out[i] = s
		}
		return out
	case "reddit_comments":
		// not stored ids; generate
		return nil
	case "reddit_subscriptions":
		return nil
	case "logs_events", "logs_metrics", "logs_spans", "logs_audit":
		return nil
	}
	return nil
}

func parseDur(s string) (time.Duration, error) {
	// supports 15m, 1h, 6h, 24h, 7d
	if len(s) == 0 {
		return 0, fmt.Errorf("empty")
	}
	unit := s[len(s)-1]
	num := s[:len(s)-1]
	n := 0
	fmt.Sscan(num, &n)
	switch unit {
	case 'm':
		return time.Duration(n) * time.Minute, nil
	case 'h':
		return time.Duration(n) * time.Hour, nil
	case 'd':
		return time.Duration(n) * 24 * time.Hour, nil
	}
	return 0, fmt.Errorf("bad dur")
}

func genUniformID(rng *rand.Rand, spec string) string {
	// spec like u-000000..u-020000
	parts := split2(spec, "..")
	if len(parts) != 2 {
		return ""
	}
	left, _ := parts[0], parts[1]
	_ = left
	// find numeric range
	// strip common prefix
	// simple: if contains u-%06d pattern
	if contains(left, "u-") {
		// range 0..20000
		n := rng.Intn(20001)
		return fmt.Sprintf("u-%06d", n)
	}
	if contains(left, "s-") {
		return ""
	}
	return ""
}

func split2(s, sep string) []string {
	idx := indexOf(s, sep)
	if idx < 0 {
		return []string{s}
	}
	return []string{s[:idx], s[idx+len(sep):]}
}

func ensureSlugs(state *SeedState) {
	if len(state.Slugs) == 0 && len(state.ContentIDs) > 0 {
		// generate placeholder slugs
		for i := 0; i < len(state.ContentIDs) && i < 1000; i++ {
			state.Slugs = append(state.Slugs, fmt.Sprintf("post-%d", i))
		}
	}
}
