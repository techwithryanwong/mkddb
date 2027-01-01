package workloads

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func seedReddit(ctx context.Context, mc *MongoConn, w *Workload, deployment string, rng *rand.Rand, state *SeedState) error {
	for _, c := range w.Collections {
		mc.CreateCollection(ctx, c.Name, map[string]any{})
	}
	// users
	nUsers := depCount(w, deployment, "reddit_users")
	users := make([]string, nUsers)
	userDocs := make([]map[string]any, 0, 5000)
	for i := 0; i < nUsers; i++ {
		id := fmt.Sprintf("u-%06d", i)
		users[i] = id
		userDocs = append(userDocs, map[string]any{
			"_id":         id,
			"username":    id,
			"karma":       rng.Intn(10000),
			"postKarma":   rng.Intn(5000),
			"commentKarma": rng.Intn(5000),
			"createdAt":   state.Now,
		})
		if len(userDocs) >= 5000 {
			if err := mc.BulkInsert(ctx, "reddit_users", userDocs, 5000, false); err != nil {
				return err
			}
			userDocs = userDocs[:0]
		}
	}
	if len(userDocs) > 0 {
		if err := mc.BulkInsert(ctx, "reddit_users", userDocs, 5000, false); err != nil {
			return err
		}
	}
	state.Users = users

	// subreddits
	nSubs := depCount(w, deployment, "reddit_subreddits")
	subs := make([]string, nSubs)
	subDocs := make([]map[string]any, 0, 5000)
	for i := 0; i < nSubs; i++ {
		id := fmt.Sprintf("r-%05d", i)
		subs[i] = id
		subDocs = append(subDocs, map[string]any{
			"_id":             id,
			"name":            id,
			"subscriberCount": rng.Intn(100000),
			"postCount":       rng.Intn(10000),
			"createdAt":       state.Now,
		})
		if len(subDocs) >= 5000 {
			if err := mc.BulkInsert(ctx, "reddit_subreddits", subDocs, 5000, false); err != nil {
				return err
			}
			subDocs = subDocs[:0]
		}
	}
	if len(subDocs) > 0 {
		if err := mc.BulkInsert(ctx, "reddit_subreddits", subDocs, 5000, false); err != nil {
			return err
		}
	}
	state.Subreddits = subs

	// posts
	nPosts := depCount(w, deployment, "reddit_posts")
	postIDs := make([]interface{}, 0, nPosts)
	postAuthors := make([]string, 0, nPosts)
	postSubs := make([]string, 0, nPosts)
	postDocs := make([]map[string]any, 0, 5000)
	for i := 0; i < nPosts; i++ {
		oid := bson.NewObjectID()
		postIDs = append(postIDs, oid)
		author := users[rng.Intn(len(users))]
		sub := subs[rng.Intn(len(subs))]
		postAuthors = append(postAuthors, author)
		postSubs = append(postSubs, sub)
		hotRank := rng.Float64()
		createdAt := state.Now.Add(-time.Duration(rng.Intn(7*24)) * time.Hour)
		postDocs = append(postDocs, map[string]any{
			"_id":          oid,
			"subredditId":  sub,
			"authorId":     author,
			"type":         "text",
			"title":        fmt.Sprintf("post %d", i),
			"body":         randomString(rng, 500),
			"url":          nil,
			"domain":       nil,
			"score":        rng.Intn(10000),
			"upvotes":      rng.Intn(5000),
			"downvotes":    rng.Intn(500),
			"controversiality": 0,
			"commentCount": rng.Intn(500),
			"hotRank":      hotRank,
			"state":        "published",
			"flair":        nil,
			"tags":         []string{},
			"awards":       []any{},
			"createdAt":    createdAt,
			"updatedAt":    createdAt,
		})
		if len(postDocs) >= 5000 {
			if err := mc.BulkInsert(ctx, "reddit_posts", postDocs, 5000, false); err != nil {
				return err
			}
			postDocs = postDocs[:0]
		}
	}
	if len(postDocs) > 0 {
		if err := mc.BulkInsert(ctx, "reddit_posts", postDocs, 5000, false); err != nil {
			return err
		}
	}
	state.PostIDs = postIDs
	// store author/sub per post in parallel slices? Need for params. We'll store in state by re-deriving? 
	// Store in SeedState extra slices.
	state.PostAuthors = postAuthors
	state.PostSubs = postSubs

	// comments
	nComments := depCount(w, deployment, "reddit_comments")
	commentDocs := make([]map[string]any, 0, 5000)
	for i := 0; i < nComments; i++ {
		pid := postIDs[rng.Intn(len(postIDs))]
		author := users[rng.Intn(len(users))]
		depth := rng.Intn(4)
		parentId := interface{}(nil)
		path := ""
		if depth > 0 {
			parentId = bson.NewObjectID()
			path = parentId.(bson.ObjectID).Hex()
		}
		commentDocs = append(commentDocs, map[string]any{
			"_id":          bson.NewObjectID(),
			"postId":       pid,
			"parentId":     parentId,
			"path":         path,
			"authorId":     author,
			"body":         randomString(rng, 200),
			"score":        rng.Intn(1000),
			"controversiality": 0,
			"depth":        depth,
			"replyCount":   0,
			"state":        "visible",
			"awards":       []any{},
			"createdAt":    state.Now.Add(-time.Duration(rng.Intn(7*24)) * time.Hour),
			"updatedAt":    state.Now,
		})
		if len(commentDocs) >= 5000 {
			if err := mc.BulkInsert(ctx, "reddit_comments", commentDocs, 5000, false); err != nil {
				return err
			}
			commentDocs = commentDocs[:0]
		}
	}
	if len(commentDocs) > 0 {
		if err := mc.BulkInsert(ctx, "reddit_comments", commentDocs, 5000, false); err != nil {
			return err
		}
	}

	// votes
	nVotes := depCount(w, deployment, "reddit_votes")
	voteDocs := make([]map[string]any, 0, 5000)
	for i := 0; i < nVotes; i++ {
		voteDocs = append(voteDocs, map[string]any{
			"_id":        bson.NewObjectID(),
			"userId":     users[rng.Intn(len(users))],
			"targetId":   postIDs[rng.Intn(len(postIDs))],
			"targetType": "post",
			"value":      []int{-1, 1}[rng.Intn(2)],
			"createdAt":  state.Now.Add(-time.Duration(rng.Intn(7*24)) * time.Hour),
			"updatedAt":  state.Now,
		})
		if len(voteDocs) >= 5000 {
			if err := mc.BulkInsert(ctx, "reddit_votes", voteDocs, 5000, false); err != nil {
				return err
			}
			voteDocs = voteDocs[:0]
		}
	}
	if len(voteDocs) > 0 {
		if err := mc.BulkInsert(ctx, "reddit_votes", voteDocs, 5000, false); err != nil {
			return err
		}
	}

	// subscriptions
	nSubs2 := depCount(w, deployment, "reddit_subscriptions")
	subDocs2 := make([]map[string]any, 0, 5000)
	for i := 0; i < nSubs2; i++ {
		subDocs2 = append(subDocs2, map[string]any{
			"_id":             bson.NewObjectID(),
			"userId":          users[rng.Intn(len(users))],
			"subredditId":     subs[rng.Intn(len(subs))],
			"sortPreference":  "hot",
			"createdAt":       state.Now,
		})
		if len(subDocs2) >= 5000 {
			if err := mc.BulkInsert(ctx, "reddit_subscriptions", subDocs2, 5000, false); err != nil {
				return err
			}
			subDocs2 = subDocs2[:0]
		}
	}
	if len(subDocs2) > 0 {
		if err := mc.BulkInsert(ctx, "reddit_subscriptions", subDocs2, 5000, false); err != nil {
			return err
		}
	}

	// mod_log
	nMod := depCount(w, deployment, "reddit_mod_log")
	modDocs := make([]map[string]any, 0, 5000)
	for i := 0; i < nMod; i++ {
		modDocs = append(modDocs, map[string]any{
			"_id":          bson.NewObjectID(),
			"subredditId":  subs[rng.Intn(len(subs))],
			"action":       "remove",
			"targetId":     postIDs[rng.Intn(len(postIDs))],
			"createdAt":    state.Now.Add(-time.Duration(rng.Intn(7*24)) * time.Hour),
		})
		if len(modDocs) >= 5000 {
			if err := mc.BulkInsert(ctx, "reddit_mod_log", modDocs, 5000, false); err != nil {
				return err
			}
			modDocs = modDocs[:0]
		}
	}
	if len(modDocs) > 0 {
		if err := mc.BulkInsert(ctx, "reddit_mod_log", modDocs, 5000, false); err != nil {
			return err
		}
	}

	return CreateIndexes(ctx, mc, w, state)
}

// extra state fields
// add to SeedState via init? We'll add fields in seed.go
