package main

import (
	"fmt"
	"math"
	"strings"
	"time"
)

// SeedPlan is a parsed schema plus scaled row counts for a seed profile.
type SeedPlan struct {
	Tables []TableDef       `json:"tables"`
	Counts map[string]int64 `json:"counts"`
	Scale  float64          `json:"scale"`
	DDL    []string         `json:"-"`
}

// BuildSeedPlan parses the markdown schema/reference counts and scales them.
func BuildSeedPlan(md []byte, scale float64) (*SeedPlan, error) {
	if scale <= 0 {
		return nil, fmt.Errorf("scale must be > 0")
	}
	tables, err := ParseSchemaDDL(md)
	if err != nil {
		return nil, err
	}
	refs := ParseReferenceCounts(md)
	if len(refs) == 0 {
		return nil, fmt.Errorf("reference row counts not found in markdown")
	}
	counts := map[string]int64{}
	for name, ref := range refs {
		n := int64(math.Round(float64(ref) * scale))
		if n < 1 {
			n = 1
		}
		counts[name] = n
	}
	for _, td := range tables {
		if _, ok := counts[td.Name]; !ok {
			return nil, fmt.Errorf("missing reference row count for table %s", td.Name)
		}
	}
	return &SeedPlan{Tables: tables, Counts: counts, Scale: scale, DDL: extractDDLStatements(md)}, nil
}

var seedBase = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

func seedDateTime(dayOffset, secOffset int64) string {
	if dayOffset < 0 {
		dayOffset = 0
	}
	if dayOffset > 1084 {
		dayOffset = 1084
	}
	if secOffset < 0 {
		secOffset = 0
	}
	secOffset %= 86400
	t := seedBase.AddDate(0, 0, int(dayOffset)).Add(time.Duration(secOffset) * time.Second)
	return t.Format("2006-01-02 15:04:05")
}

func seedDateOnly(dayOffset int64) string {
	if dayOffset < 0 {
		dayOffset = 0
	}
	if dayOffset > 1084 {
		dayOffset = 1084
	}
	return seedBase.AddDate(0, 0, int(dayOffset)).Format("2006-01-02")
}

func seedDay(i, mult int64) int64 {
	v := (i * mult) % 1085
	if v < 0 {
		v += 1085
	}
	return v
}

func seedStrftimeDay(i, mult int64) string {
	return seedDateTime(seedDay(i, mult), (i*97)%86400)
}

func seedTrim(s string, max int) string {
	if max > 0 && len(s) > max {
		return s[:max]
	}
	return s
}

func pairRef(i, nA int64) (int64, int64) {
	if nA < 1 {
		nA = 1
	}
	x := i - 1
	return x%nA + 1, x / nA
}

func genValue(td *TableDef, col ColDef, table string, i int64, counts map[string]int64) any {
	nUsers := counts["users"]
	if nUsers < 1 {
		nUsers = 1
	}
	nPosts := counts["posts"]
	if nPosts < 1 {
		nPosts = 1
	}
	nComments := counts["comments"]
	if nComments < 1 {
		nComments = 1
	}
	nConvs := counts["conversations"]
	if nConvs < 1 {
		nConvs = 1
	}
	nHashtags := counts["hashtags"]
	if nHashtags < 1 {
		nHashtags = 1
	}
	nStories := counts["stories"]
	if nStories < 1 {
		nStories = 1
	}
	nSessions := counts["sessions"]
	if nSessions < 1 {
		nSessions = 1
	}
	statusVals := []string{"active", "pending", "hidden", "deleted"}
	_ = statusVals
	created := seedStrftimeDay(i, 31)
	updated := seedStrftimeDay(i+7, 31)
	var v any
	switch table {
	case "users":
		switch col.Name {
		case "id":
			v = i
		case "username":
			if i == 1 {
				v = "alice"
			} else {
				v = seedTrim(fmt.Sprintf("u%06d", i), col.Length)
			}
		case "email":
			v = seedTrim(fmt.Sprintf("user%06d@example.test", i), col.Length)
		case "password_hash":
			v = seedTrim("$2b$12$xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", col.Length)
		case "display_name":
			v = seedTrim(fmt.Sprintf("User %d", i), col.Length)
		case "status":
			v = "active"
			if i%17 == 0 {
				v = "deleted"
			} else if i%7 == 0 {
				v = "suspended"
			}
		case "country":
			countries := []string{"US", "DE", "JP", "IN", "GB", "CA", "AU", "KR", "FR", "BR"}
			v = countries[(i-1)%int64(len(countries))]
		case "timezone":
			tzs := []string{"UTC", "America/New_York", "Europe/Berlin", "Asia/Tokyo", "Asia/Kolkata"}
			v = seedTrim(tzs[(i-1)%int64(len(tzs))], col.Length)
		case "follower_count", "following_count", "post_count":
			v = int64((i * 13) % 500)
		case "is_verified":
			v = int64(0)
			if i%7 == 0 {
				v = int64(1)
			}
		case "last_login_at":
			if i%6 == 0 {
				v = nil
			} else {
				v = seedStrftimeDay(i, 29)
			}
		case "created_at":
			v = created
		case "updated_at":
			v = updated
		}
	case "profiles":
		switch col.Name {
		case "user_id":
			v = i
		case "bio":
			v = seedTrim(fmt.Sprintf("Profile bio %d", i), col.Length)
		case "avatar_url":
			v = seedTrim(fmt.Sprintf("https://cdn.example.test/avatar/%d.jpg", i), col.Length)
		case "cover_url":
			v = seedTrim(fmt.Sprintf("https://cdn.example.test/cover/%d.jpg", i), col.Length)
		case "website":
			v = seedTrim(fmt.Sprintf("https://%d.example.test", i), col.Length)
		case "location":
			locs := []string{"Berlin", "Tokyo", "Paris", "London", "New York", "Sydney", "Toronto", "Lisbon"}
			v = seedTrim(locs[(i-1)%int64(len(locs))], col.Length)
		case "birth_date":
			v = seedDateOnly(seedDay(i, 17))
		case "is_private":
			v = int64(i % 4)
			if i%4 != 0 {
				v = int64(0)
			} else {
				v = int64(1)
			}
		case "allow_messages_from":
			opts := []string{"everyone", "following", "nobody"}
			v = opts[(i-1)%3]
		case "updated_at":
			v = updated
		}
	case "sessions":
		switch col.Name {
		case "id":
			v = i
		case "user_id":
			v = (i-1)%nUsers + 1
		case "token_hash":
			v = fmt.Sprintf("%064x", i)
		case "ip_address":
			v = fmt.Sprintf("203.0.113.%d", 1+(i%250))
		case "device":
			v = seedTrim(fmt.Sprintf("Device %d", i%50), col.Length)
		case "created_at":
			v = created
		case "last_seen_at":
			v = updated
		case "expires_at":
			v = seedDateTime(seedDay(i, 31)+7, 0)
		case "revoked_at":
			if i%4 == 0 {
				v = "2024-12-01 00:00:00"
			} else {
				v = nil
			}
		}
	case "follows", "blocks", "mutes":
		switch col.Name {
		case "follower_id", "blocker_id", "muter_id":
			a, _ := pairRef(i, nUsers)
			v = a
		case "followee_id", "blocked_id", "muted_id":
			a, q := pairRef(i, nUsers)
			v = ((q + a) % nUsers) + 1
		case "status":
			if i%4 == 0 {
				v = "pending"
			} else {
				v = "active"
			}
		case "mute_posts", "mute_stories":
			v = int64(1)
			if col.Name == "mute_stories" && i%3 == 0 {
				v = int64(0)
			}
		case "created_at":
			v = created
		case "accepted_at":
			if i%4 == 0 {
				v = nil
			} else {
				v = created
			}
		}
	case "posts":
		kinds := []string{"original", "reply", "repost", "quote"}
		vis := []string{"public", "followers", "private"}
		kind := kinds[(i-1)%4]
		switch col.Name {
		case "id":
			v = i
		case "user_id":
			v = (i-1)%nUsers + 1
		case "parent_post_id":
			if kind == "original" || i <= 1 {
				v = nil
			} else {
				v = int64(1 + ((i / 2) % (i - 1)))
			}
		case "kind":
			v = kind
		case "body":
			base := fmt.Sprintf("Seed post body %d", i)
			if i%13 == 0 {
				base += " launch great update"
			}
			v = seedTrim(base, col.Length)
		case "visibility":
			v = vis[(i-1)%3]
		case "status":
			st := "published"
			if i%19 == 0 {
				st = "deleted"
			} else if i%11 == 0 {
				st = "hidden"
			}
			v = st
		case "like_count", "comment_count", "repost_count", "view_count":
			v = int64((i * 7) % 500)
		case "created_at":
			v = created
		case "updated_at":
			v = updated
		case "deleted_at":
			if (i % 19) == 0 {
				v = "2024-06-01 00:00:00"
			} else {
				v = nil
			}
		}
	case "comments":
		show := (i-1)%nPosts + 1
		switch col.Name {
		case "id":
			v = i
		case "post_id":
			v = show
		case "user_id":
			v = (i*7-1)%nUsers + 1
		case "parent_comment_id":
			v = nil
		case "body":
			base := fmt.Sprintf("Seed comment body %d", i)
			if i%17 == 0 {
				base += " great post"
			}
			v = seedTrim(base, col.Length)
		case "status":
			st := "visible"
			if i%23 == 0 {
				st = "deleted"
			} else if i%13 == 0 {
				st = "hidden"
			}
			v = st
		case "like_count", "reply_count":
			v = int64((i * 5) % 300)
		case "created_at":
			v = created
		case "updated_at":
			v = updated
		case "deleted_at":
			if i%23 == 0 {
				v = "2024-07-01 00:00:00"
			} else {
				v = nil
			}
		}
	case "post_likes":
		post, q := pairRef(i, nPosts)
		switch col.Name {
		case "post_id":
			v = post
		case "user_id":
			v = ((q + post) % nUsers) + 1
		case "reaction":
			rs := []string{"like", "love", "wow"}
			v = rs[(i-1)%3]
		case "created_at":
			v = created
		}
	case "comment_likes":
		comment, q := pairRef(i, nComments)
		switch col.Name {
		case "comment_id":
			v = comment
		case "user_id":
			v = ((q + comment) % nUsers) + 1
		case "created_at":
			v = created
		}
	case "hashtags":
		curated := []string{"music", "travel", "food", "tech", "sports", "news", "art", "fashion", "gaming", "fitness", "movies", "books", "nature", "photography", "business", "science", "history", "comedy", "dance", "health"}
		switch col.Name {
		case "id":
			v = i
		case "tag":
			if i <= int64(len(curated)) {
				v = curated[i-1]
			} else {
				v = seedTrim(fmt.Sprintf("tag%d", i), col.Length)
			}
		case "post_count":
			v = int64((i * 11) % 1000)
		case "last_used_at":
			if i%5 == 0 {
				v = nil
			} else {
				v = updated
			}
		case "created_at":
			if i%7 == 0 {
				v = "2023-06-01 00:00:00"
			} else {
				v = created
			}
		}
	case "post_hashtags":
		post, q := pairRef(i, nPosts)
		switch col.Name {
		case "post_id":
			v = post
		case "hashtag_id":
			v = ((q + post) % nHashtags) + 1
		case "position":
			v = int64((i - 1) % 3)
		case "created_at":
			v = created
		}
	case "post_media":
		switch col.Name {
		case "id":
			v = i
		case "post_id":
			v = (i-1)%nPosts + 1
		case "media_type":
			ts := []string{"image", "video", "gif"}
			v = ts[(i-1)%3]
		case "storage_key":
			v = seedTrim(fmt.Sprintf("seed/media/%07d.jpg", i), col.Length)
		case "width":
			v = int64(100 + (i % 1900))
		case "height":
			v = int64(100 + ((i * 3) % 1900))
		case "duration_ms":
			v = int64((i * 17) % 60000)
		case "byte_size":
			v = int64(1024 + (i*997)%10000000)
		case "alt_text":
			v = seedTrim(fmt.Sprintf("alt text %d", i), col.Length)
		case "status":
			st := "ready"
			if i%23 == 0 {
				st = "failed"
			} else if i%19 == 0 {
				st = "processing"
			}
			v = st
		case "created_at":
			v = created
		}
	case "bookmarks":
		user, q := pairRef(i, nUsers)
		switch col.Name {
		case "user_id":
			v = user
		case "post_id":
			v = ((q + user) % nPosts) + 1
		case "collection":
			cols := []string{"default", "readlater", "favorites"}
			v = seedTrim(cols[(i-1)%3], col.Length)
		case "created_at":
			v = created
		}
	case "conversations":
		switch col.Name {
		case "id":
			v = i
		case "kind":
			if i%3 == 0 {
				v = "group"
			} else {
				v = "direct"
			}
		case "title":
			v = seedTrim(fmt.Sprintf("Conversation %d", i), col.Length)
		case "last_message_at":
			if i%9 == 0 {
				v = nil
			} else {
				v = updated
			}
		case "message_count":
			v = int64((i * 3) % 100)
		case "created_at":
			v = created
		case "updated_at":
			v = updated
		}
	case "conversation_participants":
		conv, q := pairRef(i, nConvs)
		switch col.Name {
		case "conversation_id":
			v = conv
		case "user_id":
			v = ((q + conv) % nUsers) + 1
		case "role":
			if i%11 == 0 {
				v = "admin"
			} else {
				v = "member"
			}
		case "joined_at":
			v = created
		case "last_read_at":
			if i%4 == 0 {
				v = nil
			} else {
				v = updated
			}
		case "is_muted":
			v = int64(i % 2)
		case "left_at":
			if i%17 == 0 {
				v = "2025-01-05 00:00:00"
			} else {
				v = nil
			}
		}
	case "messages":
		switch col.Name {
		case "id":
			v = i
		case "conversation_id":
			v = (i-1)%nConvs + 1
		case "sender_id":
			v = (i-1)%nUsers + 1
		case "body":
			v = seedTrim(fmt.Sprintf("Seed message body %d", i), col.Length)
		case "attachment_key":
			if i%5 == 0 {
				v = seedTrim(fmt.Sprintf("seed/attachments/%07d.jpg", i), col.Length)
			} else {
				v = ""
			}
		case "status":
			sts := []string{"sent", "delivered", "read", "deleted"}
			v = sts[(i-1)%4]
		case "created_at":
			v = created
		case "delivered_at":
			if i%4 == 0 {
				v = nil
			} else {
				v = seedStrftimeDay(i, 31)
			}
		case "read_at":
			if i%4 < 2 {
				v = nil
			} else {
				v = seedStrftimeDay(i, 31)
			}
		case "deleted_at":
			if i%4 == 3 {
				v = "2024-08-01 00:00:00"
			} else {
				v = nil
			}
		}
	case "stories":
		switch col.Name {
		case "id":
			v = i
		case "user_id":
			v = (i-1)%nUsers + 1
		case "media_key":
			v = seedTrim(fmt.Sprintf("seed/story/%07d.jpg", i), col.Length)
		case "caption":
			v = seedTrim(fmt.Sprintf("Seed story caption %d", i), col.Length)
		case "status":
			if i%5 == 0 {
				v = "expired"
			} else {
				v = "active"
			}
		case "view_count":
			v = int64((i * 5) % 500)
		case "created_at":
			v = created
		case "expires_at":
			if i%5 == 0 {
				v = "2024-09-01 00:00:00"
			} else {
				v = seedDateTime(seedDay(i, 31)+2, 0)
			}
		}
	case "story_views":
		story, q := pairRef(i, nStories)
		switch col.Name {
		case "story_id":
			v = story
		case "viewer_id":
			v = ((q + story) % nUsers) + 1
		case "viewed_at":
			v = created
		case "reaction":
			if i%3 == 0 {
				v = "like"
			} else {
				v = ""
			}
		}
	case "notifications":
		switch col.Name {
		case "id":
			v = i
		case "user_id":
			v = (i-1)%nUsers + 1
		case "actor_id":
			if i%5 == 0 {
				v = nil
			} else {
				v = (i*3-1)%nUsers + 1
			}
		case "kind":
			kinds := []string{"like", "comment", "follow", "mention"}
			v = kinds[(i-1)%4]
		case "entity_type":
			ets := []string{"post", "comment", "story", ""}
			v = ets[(i-1)%4]
		case "entity_id":
			if i%4 == 3 {
				v = nil
			} else {
				v = int64((i-1)%nPosts + 1)
			}
		case "title":
			v = seedTrim(fmt.Sprintf("Notification title %d", i), col.Length)
		case "body":
			v = seedTrim(fmt.Sprintf("Notification body %d", i), col.Length)
		case "read_at":
			if i%3 == 0 {
				v = "2024-11-01 00:00:00"
			} else {
				v = nil
			}
		case "created_at":
			v = created
		}
	case "reports":
		switch col.Name {
		case "id":
			v = i
		case "reporter_id":
			v = (i-1)%nUsers + 1
		case "target_type":
			tts := []string{"post", "comment", "user"}
			v = tts[(i-1)%3]
		case "target_id":
			v = int64((i-1)%nPosts + 1)
		case "reason":
			rs := []string{"spam", "abuse", "harassment", "misinformation"}
			v = rs[(i-1)%4]
		case "details":
			v = seedTrim(fmt.Sprintf("Report details %d", i), col.Length)
		case "status":
			sts := []string{"open", "reviewing", "actioned", "dismissed"}
			v = sts[(i-1)%4]
		case "moderator_id":
			if i%3 == 0 {
				v = nil
			} else {
				v = (i*5-1)%nUsers + 1
			}
		case "resolution":
			if (i-1)%4 == 2 {
				v = "removed"
			} else if (i-1)%4 == 3 {
				v = "no_action"
			} else {
				v = ""
			}
		case "resolved_at":
			if (i-1)%4 == 3 {
				v = "2024-10-01 00:00:00"
			} else {
				v = nil
			}
		case "created_at":
			v = created
		case "updated_at":
			v = updated
		}
	case "user_daily_stats":
		user, q := pairRef(i, nUsers)
		switch col.Name {
		case "user_id":
			v = user
		case "stat_date":
			if user%2 == 0 {
				v = seedDateOnly(q)
			} else {
				v = seedDateOnly(1000 + q)
			}
		case "posts_count", "comments_count", "likes_given", "likes_received", "follows_gained", "message_count":
			v = int64((i * 3) % 100)
		case "updated_at":
			v = updated
		}
	case "hashtag_daily_stats":
		hid, q := pairRef(i, nHashtags)
		switch col.Name {
		case "hashtag_id":
			v = hid
		case "stat_date":
			if hid%2 == 0 {
				v = seedDateOnly(q)
			} else {
				v = seedDateOnly(1000 + q)
			}
		case "post_count", "view_count", "unique_authors":
			v = int64((i * 7) % 1000)
		case "updated_at":
			v = updated
		}
	}
	if v == nil && col.Name != "parent_post_id" && col.Name != "parent_comment_id" &&
		col.Name != "accepted_at" && col.Name != "revoked_at" && col.Name != "deleted_at" &&
		col.Name != "read_at" && col.Name != "delivered_at" && col.Name != "last_login_at" &&
		col.Name != "last_read_at" && col.Name != "left_at" && col.Name != "moderator_id" &&
		col.Name != "actor_id" && col.Name != "entity_id" && col.Name != "resolved_at" &&
		col.Name != "last_used_at" && col.Name != "last_message_at" && col.Name != "birth_date" {
		v = genericSeedValue(col, i)
	}
	return v
}

func genericSeedValue(col ColDef, i int64) any {
	switch col.TypeName {
	case "BIGINT", "INT", "MEDIUMINT", "SMALLINT":
		return i
	case "TINYINT":
		return int64(i % 2)
	case "DATE":
		return seedDateOnly(seedDay(i, 13))
	case "DATETIME":
		return seedDateTime(seedDay(i, 29), (i*61)%86400)
	case "DECIMAL", "FLOAT", "DOUBLE":
		return float64((i*13)%1000) / 10
	}
	if col.Name == "id" {
		return i
	}
	return seedTrim(fmt.Sprintf("%s-%d", col.Name, i), col.Length)
}

func formatSQLLiteral(v any, col ColDef) string {
	if v == nil {
		return "NULL"
	}
	switch x := v.(type) {
	case int:
		return fmt.Sprintf("%d", x)
	case int64:
		return fmt.Sprintf("%d", x)
	case uint64:
		return fmt.Sprintf("%d", x)
	case float64:
		return strings.TrimRight(strings.TrimRight(fmt.Sprintf("%.4f", x), "0"), ".")
	case bool:
		if x {
			return "1"
		}
		return "0"
	}
	s := fmt.Sprint(v)
	if col.Length > 0 && col.TypeName != "DATE" && col.TypeName != "DATETIME" {
		s = seedTrim(s, col.Length)
	}
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// EmitSeedStatements streams CREATE TABLE and batched INSERT statements.
func (p *SeedPlan) EmitSeedStatements(batchSize int, emit func(stmt string) error) error {
	if batchSize <= 0 {
		batchSize = 500
	}
	for _, stmt := range p.DDL {
		if err := emit(stmt); err != nil {
			return err
		}
	}
	for ti := range p.Tables {
		td := &p.Tables[ti]
		n := p.Counts[td.Name]
		if n <= 0 {
			continue
		}
		cols := make([]string, len(td.Columns))
		for i, c := range td.Columns {
			cols[i] = c.Name
		}
		colList := strings.Join(cols, ", ")
		prefix := fmt.Sprintf("INSERT INTO %s (%s) VALUES ", td.Name, colList)
		batch := make([]string, 0, batchSize)
		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			stmt := prefix + strings.Join(batch, ",")
			batch = batch[:0]
			return emit(stmt)
		}
		for i := int64(1); i <= n; i++ {
			vals := make([]string, len(td.Columns))
			for ci, c := range td.Columns {
				vals[ci] = formatSQLLiteral(genValue(td, c, td.Name, i, p.Counts), c)
			}
			batch = append(batch, "("+strings.Join(vals, ", ")+")")
			if len(batch) >= batchSize {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		if err := flush(); err != nil {
			return err
		}
	}
	return nil
}

// EmitSeedSQL returns all seed statements (used by tests and script dumps).
func (p *SeedPlan) EmitSeedSQL(batchSize int) ([]string, error) {
	var out []string
	err := p.EmitSeedStatements(batchSize, func(stmt string) error {
		out = append(out, stmt)
		return nil
	})
	return out, err
}
