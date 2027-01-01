package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// MaxDocs, when > 0, caps every collection's seeded document count. Used for
// quick apples-to-apples smoke comparisons on both engines.
var MaxDocs int

// Scale multiplies all spec deployment counts (default 1). Values < 1 produce
// a scaled-down but proportionally identical dataset for 1 vCPU / 1 GiB runs.
var Scale = 1.0

func scaleCount(n int) int {
	if MaxDocs > 0 && n > MaxDocs {
		return MaxDocs
	}
	if Scale > 0 && Scale < 1 {
		scaled := int(float64(n) * Scale)
		if scaled < 1 && n > 0 {
			scaled = 1
		}
		return scaled
	}
	return n
}

func depCount(w *Workload, deployment, coll string) int {
	for _, c := range w.Collections {
		if c.Name != coll {
			continue
		}
		if v, ok := c.DocCount[deployment]; ok {
			return scaleCount(v)
		}
	}
	return 0
}

func seedCMS(ctx context.Context, mc *MongoConn, w *Workload, deployment string, rng *rand.Rand, state *SeedState) error {
	// drop + create collections
	for _, c := range w.Collections {
		mc.CreateCollection(ctx, c.Name, map[string]any{})
	}
	// sites
	tenants := depInt(w, deployment, "tenants", 200)
	sitesPerTenant := depRange(w, deployment, "sites_per_tenant_range", []int{1, 4})
	// fallback counts
	nTenants := tenants
	if nTenants == 0 {
		nTenants = 200
	}
	// build tenant list
	for i := 0; i < nTenants; i++ {
		state.Tenants = append(state.Tenants, fmt.Sprintf("t-%04d", i))
	}
	// sites
	var sites []map[string]any
	siteIDs := []string{}
	for _, t := range state.Tenants {
		n := sitesPerTenant[0] + rng.Intn(sitesPerTenant[1]-sitesPerTenant[0]+1)
		for s := 0; s < n; s++ {
			id := fmt.Sprintf("s-%s-%d-%d", t, s, len(siteIDs))
			siteIDs = append(siteIDs, id)
			sites = append(sites, map[string]any{
				"_id":       id,
				"tenantId":  t,
				"name":      "site " + id,
				"createdAt": state.Now,
			})
			state.SiteByTenant = ensureMap(state.SiteByTenant)
			state.SiteByTenant[t] = append(state.SiteByTenant[t], id)
		}
	}
	state.Sites = siteIDs
	if err := mc.BulkInsert(ctx, "cms_sites", sites, 1000, false); err != nil {
		return err
	}

	// tags / categories
	tags := make([]string, 2000)
	for i := range tags {
		tags[i] = fmt.Sprintf("tag-%d", i)
	}
	state.Tags = tags
	cats := make([]string, 300)
	for i := range cats {
		cats[i] = fmt.Sprintf("cat-%d", i)
	}
	state.Categories = cats
	authors := make([]string, 20000)
	for i := range authors {
		authors[i] = fmt.Sprintf("u-%06d", i)
	}
	state.Authors = authors

	// content
	nContent := depCount(w, deployment, "cms_content")
	contentDocs := make([]map[string]any, 0, nContent)
	contentIDs := make([]interface{}, 0, nContent)
	recent := make([]interface{}, 0)
	statuses := []string{"published", "draft", "review", "scheduled", "archived"}
	statusWeights := []float64{0.72, 0.15, 0.05, 0.03, 0.05}
	contentTypes := []string{"article", "page", "blog_post", "product"}
	contentTypeWeights := []float64{0.5, 0.2, 0.2, 0.1}
	for i := 0; i < nContent; i++ {
		oid := bson.NewObjectID()
		tenant := pickZipfStr(rng, state.Tenants, 1.1)
		sitesForT := state.SiteByTenant[tenant]
		site := sitesForT[rng.Intn(len(sitesForT))]
		status := weightedChoice(rng, statuses, statusWeights)
		ctype := weightedChoice(rng, contentTypes, contentTypeWeights)
		nTags := rng.Intn(9)
		docTags := make([]string, nTags)
		for t := 0; t < nTags; t++ {
			docTags[t] = pickZipfStr(rng, tags, 1.2)
		}
		nCats := 1 + rng.Intn(3)
		docCats := make([]string, nCats)
		for c := 0; c < nCats; c++ {
			docCats[c] = pickZipfStr(rng, cats, 1.2)
		}
		slug := fmt.Sprintf("post-%d-%x", i, rng.Intn(1<<32))
		bodyBytes := 4096 + rng.Intn(4096)
		body := randomString(rng, bodyBytes)
		updatedAt := state.Now.Add(time.Duration(rng.Intn(730*24)) * time.Hour)
		publishedAt := interface{}(nil)
		if status == "published" {
			publishedAt = updatedAt
		}
		doc := map[string]any{
			"_id":          oid,
			"tenantId":     tenant,
			"siteId":       site,
			"slug":         slug,
			"title":        fmt.Sprintf("Title %d", i),
			"excerpt":      "excerpt",
			"body":         body,
			"type":         ctype,
			"status":       status,
			"tags":         docTags,
			"categoryIds":  docCats,
			"authorId":     authors[rng.Intn(len(authors))],
			"createdAt":    state.Now.Add(-time.Duration(rng.Intn(730*24)) * time.Hour),
			"updatedAt":    updatedAt,
			"publishedAt":  publishedAt,
			"scheduledFor": nil,
			"version":      1,
			"stats":        map[string]any{"views": rng.Intn(100000), "likes": rng.Intn(1000)},
		}
		contentDocs = append(contentDocs, doc)
		contentIDs = append(contentIDs, oid)
		state.ContentTenants = append(state.ContentTenants, tenant)
		state.ContentSlugs = append(state.ContentSlugs, slug)
		state.Slugs = append(state.Slugs, slug)
		if status == "published" {
			recent = append(recent, oid)
		}
		if i%5000 == 0 {
			if err := mc.BulkInsert(ctx, "cms_content", contentDocs, 1500, false); err != nil {
				return err
			}
			contentDocs = contentDocs[:0]
		}
	}
	if len(contentDocs) > 0 {
		if err := mc.BulkInsert(ctx, "cms_content", contentDocs, 1500, false); err != nil {
			return err
		}
	}
	state.ContentIDs = contentIDs
	// recent = last 80% published; approximate: take last 80% of published ids
	state.RecentContent = recent
	if len(state.RecentContent) > len(contentIDs)*4/5 {
		state.RecentContent = state.RecentContent[len(state.RecentContent)*1/5:]
	}

	// revisions: mean 3.6 per content, published >=1
	revDocs := make([]map[string]any, 0)
	revIDs := make([]interface{}, 0)
	for i := 0; i < nContent; i++ {
		nRev := rng.Intn(13)
		if nRev == 0 {
			nRev = 1
		}
		for v := 1; v <= nRev; v++ {
			rid := bson.NewObjectID()
			revIDs = append(revIDs, rid)
			revDocs = append(revDocs, map[string]any{
				"_id":           rid,
				"contentId":     contentIDs[i],
				"tenantId":      state.ContentTenants[i],
				"version":       v,
				"body":          randomString(rng, 2048),
				"editorId":      authors[rng.Intn(len(authors))],
				"createdAt":     state.Now.Add(time.Duration(rng.Intn(730*24)) * time.Hour),
				"changeSummary": "edit",
			})
			if len(revDocs) >= 5000 {
				if err := mc.BulkInsert(ctx, "cms_revisions", revDocs, 2000, false); err != nil {
					return err
				}
				revDocs = revDocs[:0]
			}
		}
	}
	// fix tenantId: we lost mapping; redo tenant assignment by re-reading? Instead store tenant per content.
	// We'll patch: recompute tenant for each content index not stored. To avoid complexity, set tenantId above using a parallel slice.
	if len(revDocs) > 0 {
		if err := mc.BulkInsert(ctx, "cms_revisions", revDocs, 2000, false); err != nil {
			return err
		}
	}
	state.RevisionIDs = revIDs

	// assets
	nAssets := depCount(w, deployment, "cms_assets")
	assetDocs := make([]map[string]any, 0, nAssets)
	assetIDs := make([]interface{}, 0, nAssets)
	for i := 0; i < nAssets; i++ {
		aid := bson.NewObjectID()
		assetIDs = append(assetIDs, aid)
		assetDocs = append(assetDocs, map[string]any{
			"_id":       aid,
			"tenantId":  state.Tenants[rng.Intn(len(state.Tenants))],
			"contentId": contentIDs[rng.Intn(len(contentIDs))],
			"sha256":    fmt.Sprintf("hash-%d", i),
			"tags":      []string{tags[rng.Intn(len(tags))]},
			"createdAt": state.Now,
		})
		if len(assetDocs) >= 5000 {
			if err := mc.BulkInsert(ctx, "cms_assets", assetDocs, 2000, false); err != nil {
				return err
			}
			assetDocs = assetDocs[:0]
		}
	}
	if len(assetDocs) > 0 {
		if err := mc.BulkInsert(ctx, "cms_assets", assetDocs, 2000, false); err != nil {
			return err
		}
	}
	state.AssetIDs = assetIDs

	// comments
	nComments := depCount(w, deployment, "cms_comments")
	commentDocs := make([]map[string]any, 0, nComments)
	commentIDs := make([]interface{}, 0, nComments)
	for i := 0; i < nComments; i++ {
		cid := bson.NewObjectID()
		commentIDs = append(commentIDs, cid)
		statuses2 := []string{"approved", "pending", "spam"}
		commentDocs = append(commentDocs, map[string]any{
			"_id":       cid,
			"tenantId":  state.Tenants[rng.Intn(len(state.Tenants))],
			"contentId": contentIDs[rng.Intn(len(contentIDs))],
			"author":    map[string]any{"id": authors[rng.Intn(len(authors))], "name": "Reader", "email": "r@x.com"},
			"body":      randomString(rng, 200),
			"status":    statuses2[rng.Intn(len(statuses2))],
			"spamScore": rng.Float64(),
			"parentId":  nil,
			"createdAt": state.Now.Add(time.Duration(rng.Intn(730*24)) * time.Hour),
			"updatedAt": state.Now,
		})
		if len(commentDocs) >= 5000 {
			if err := mc.BulkInsert(ctx, "cms_comments", commentDocs, 5000, false); err != nil {
				return err
			}
			commentDocs = commentDocs[:0]
		}
	}
	if len(commentDocs) > 0 {
		if err := mc.BulkInsert(ctx, "cms_comments", commentDocs, 5000, false); err != nil {
			return err
		}
	}
	state.CommentIDs = commentIDs

	// indexes
	return CreateIndexes(ctx, mc, w, state)
}

// placeholders for helpers
func depInt(w *Workload, deployment, key string, def int) int {
	for _, c := range w.Collections {
		_ = c
	}
	// parse deployments raw for top-level keys? deployments is map[string]json.RawMessage
	raw, ok := w.Deployments[deployment]
	if !ok {
		return def
	}
	var m map[string]any
	if err := jsonUnmarshal(raw, &m); err != nil {
		return def
	}
	if v, ok := m[key]; ok {
		if n, ok := toInt64(v); ok {
			if key == "tenants" {
				return scaleCount(int(n))
			}
			return int(n)
		}
	}
	return def
}

func depRange(w *Workload, deployment, key string, def []int) []int {
	raw, ok := w.Deployments[deployment]
	if !ok {
		return def
	}
	var m map[string]any
	if err := jsonUnmarshal(raw, &m); err != nil {
		return def
	}
	if v, ok := m[key]; ok {
		if arr, ok := v.([]any); ok && len(arr) >= 2 {
			a, _ := toInt64(arr[0])
			b, _ := toInt64(arr[1])
			return []int{int(a), int(b)}
		}
	}
	return def
}

func pickZipfStr(rng *rand.Rand, items []string, skew float64) string {
	if len(items) == 0 {
		return ""
	}
	u := rng.Float64()
	idx := int(float64(len(items)) * (1 - (1-u)*(1-u)))
	if idx >= len(items) {
		idx = len(items) - 1
	}
	if idx < 0 {
		idx = 0
	}
	return items[idx]
}

func weightedChoice(rng *rand.Rand, items []string, weights []float64) string {
	total := 0.0
	for _, w := range weights {
		total += w
	}
	x := rng.Float64() * total
	acc := 0.0
	for i, w := range weights {
		acc += w
		if x < acc {
			return items[i]
		}
	}
	return items[len(items)-1]
}

var textVocab = []string{
	"caching", "deployment", "guide", "security", "policy", "release", "notes", "pricing",
	"onboarding", "api", "reference", "incident", "report", "database", "index", "query",
	"performance", "latency", "storage", "tier", "cluster", "replica", "shard", "backup",
	"restore", "metrics", "logs", "events", "trace", "service", "tenant", "content",
	"page", "draft", "published", "revision", "comment", "asset", "tag", "category",
	"design", "architecture", "migration", "upgrade", "testing", "benchmark", "plan",
	"document", "field", "filter", "sort", "projection", "pipeline", "transaction",
	"timeout", "connection", "refused", "panic", "deadline", "exceeded", "memory",
	"rate", "limit", "error", "warning", "info", "debug", "server", "client", "driver",
	"config", "option", "default", "cache", "warm", "cold", "hot", "block", "journal",
	"checkpoint", "compaction", "vacuum", "retention", "expiry", "snapshot", "version",
	"update", "insert", "delete", "aggregate", "lookup", "unwind", "group", "match",
	"developers", "build", "release", "pipeline", "workflow", "automation", "tooling",
}

// randomString generates realistic word-based prose of approximately n bytes
// (important for full-text indexes: random character noise creates millions of
// unique tokens and makes BM25 backfill intractable).
func randomString(rng *rand.Rand, n int) string {
	if n <= 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(n)
	for b.Len() < n {
		word := textVocab[rng.Intn(len(textVocab))]
		if b.Len()+len(word)+1 > n {
			break
		}
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(word)
	}
	return b.String()
}

func contentDocsTenant(ids []interface{}, i int) string {
	// not used meaningfully; revisions tenantId patched below? We'll leave empty and fix via map.
	return ""
}

func ensureMap(m map[string][]string) map[string][]string {
	if m == nil {
		return map[string][]string{}
	}
	return m
}

// jsonUnmarshal helper (avoid import cycle name)
func jsonUnmarshal(data []byte, v any) error {
	return json.Unmarshal(data, v)
}
