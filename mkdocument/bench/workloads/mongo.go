// Package workloads contains the MongoDB execution adapter for the application-
// shaped workload specs (cms, reddit, logging_analytics). This file provides
// the shared Mongo helpers used by the seeder, executor and CLI.
package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// MongoConn wraps a mongo client + database handle.
type MongoConn struct {
	Client *mongo.Client
	DB     *mongo.Database
	URI    string
	DBName string
}

// ConnectMongo dials uri and pings.
func ConnectMongo(ctx context.Context, uri, dbName, durability string) (*MongoConn, error) {
	copts := options.Client().ApplyURI(uri)
	switch durability {
	case "fast":
		copts.SetWriteConcern(writeconcern.W1())
	case "balanced", "strict":
		copts.SetWriteConcern(writeconcern.Journaled())
	}
	c, err := mongo.Connect(copts)
	if err != nil {
		return nil, err
	}
	if err := c.Ping(ctx, nil); err != nil {
		c.Disconnect(ctx)
		return nil, err
	}
	if dbName == "" {
		dbName = "workloadbench"
	}
	return &MongoConn{Client: c, DB: c.Database(dbName), URI: uri, DBName: dbName}, nil
}

func (m *MongoConn) Close(ctx context.Context) { m.Client.Disconnect(ctx) }

func (m *MongoConn) DropDB(ctx context.Context) error {
	cur, err := m.DB.ListCollections(ctx, bson.M{})
	if err != nil {
		return err
	}
	defer cur.Close(ctx)
	for cur.Next(ctx) {
		var doc bson.M
		if err := cur.Decode(&doc); err != nil {
			continue
		}
		name, _ := doc["name"].(string)
		if name == "" {
			continue
		}
		m.DB.Collection(name).Drop(ctx)
	}
	return nil
}

// Coll returns a collection handle.
func (m *MongoConn) Coll(name string) *mongo.Collection {
	return m.DB.Collection(name)
}

// CreateCollection creates a collection with the given options. Best-effort:
// ignores "already exists". Supports capped, validator, collation, timeseries,
// expireAfterSeconds via the options map.
func (m *MongoConn) CreateCollection(ctx context.Context, name string, opts map[string]any) error {
	copts := options.CreateCollection()
	if v, ok := opts["capped"].(bool); ok && v {
		copts.SetCapped(true)
	}
	if v, ok := opts["size"]; ok {
		if n, ok := toInt64(v); ok {
			copts.SetSizeInBytes(n)
		}
	}
	if v, ok := opts["max"]; ok {
		if n, ok := toInt64(v); ok {
			copts.SetMaxDocuments(n)
		}
	}
	if v, ok := opts["validator"]; ok {
		copts.SetValidator(v)
	}
	if v, ok := opts["collation"]; ok {
		copts.SetCollation(toCollation(v))
	}
	if v, ok := opts["timeseries"]; ok {
		// accept map with timeField/metaField/granularity
		if tm, ok := v.(map[string]any); ok {
			tsOpts := options.TimeSeries()
			if tf, ok := tm["timeField"].(string); ok {
				tsOpts.SetTimeField(tf)
			}
			if mf, ok := tm["metaField"].(string); ok {
				tsOpts.SetMetaField(mf)
			}
			if g, ok := tm["granularity"].(string); ok {
				tsOpts.SetGranularity(g)
			}
			copts.SetTimeSeriesOptions(tsOpts)
		}
	}
	if v, ok := opts["expireAfterSeconds"]; ok {
		if n, ok := toInt64(v); ok {
			copts.SetExpireAfterSeconds(n)
		}
	}
	err := m.DB.CreateCollection(ctx, name, copts)
	if err != nil && !isAlreadyExists(err) {
		return err
	}
	return nil
}

// CreateIndex creates one index. Returns nil on duplicate.
func (m *MongoConn) CreateIndex(ctx context.Context, coll string, idx Index) error {
	keys := bson.D{}
	ordered := append([]string{}, idx.KeyOrder...)
	seen := map[string]bool{}
	for _, k := range ordered {
		v, ok := idx.Key[k]
		if !ok || seen[k] {
			continue
		}
		seen[k] = true
		if s, ok := v.(string); ok {
			keys = append(keys, bson.E{Key: k, Value: s})
		} else {
			iv, _ := toInt32(v)
			keys = append(keys, bson.E{Key: k, Value: iv})
		}
	}
	if len(keys) < len(idx.Key) {
		rest := make([]string, 0, len(idx.Key)-len(keys))
		for k := range idx.Key {
			if !seen[k] {
				rest = append(rest, k)
			}
		}
		sort.Strings(rest)
		for _, k := range rest {
			v := idx.Key[k]
			if s, ok := v.(string); ok {
				keys = append(keys, bson.E{Key: k, Value: s})
			} else {
				iv, _ := toInt32(v)
				keys = append(keys, bson.E{Key: k, Value: iv})
			}
		}
	}
	iopts := options.Index()
	iopts.SetName(idx.Name)
	getOpt := func(key string) (any, bool) {
		raw, ok := idx.Options[key]
		if !ok {
			return nil, false
		}
		var v any
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, false
		}
		return v, true
	}
	if v, ok := getOpt("unique"); ok {
		if b, _ := v.(bool); b {
			iopts.SetUnique(true)
		}
	}
	if v, ok := getOpt("sparse"); ok {
		if b, _ := v.(bool); b {
			iopts.SetSparse(true)
		}
	}
	if v, ok := getOpt("expireAfterSeconds"); ok {
		if n, ok := toInt64(v); ok {
			iopts.SetExpireAfterSeconds(int32(n))
		}
	}
	if v, ok := getOpt("partialFilterExpression"); ok {
		iopts.SetPartialFilterExpression(v)
	}
	if v, ok := getOpt("weights"); ok {
		iopts.SetWeights(v)
	}
	if v, ok := getOpt("default_language"); ok {
		if s, ok := v.(string); ok {
			iopts.SetDefaultLanguage(s)
		}
	}
	model := mongo.IndexModel{Keys: keys, Options: iopts}
	_, err := m.Coll(coll).Indexes().CreateOne(ctx, model)
	if err != nil && !isAlreadyExists(err) {
		return err
	}
	return nil
}

// BulkInsert inserts docs in batches.
func (m *MongoConn) BulkInsert(ctx context.Context, coll string, docs []map[string]any, batchSize int, ordered bool) error {
	if len(docs) == 0 {
		return nil
	}
	if batchSize <= 0 {
		batchSize = 1000
	}
	for i := 0; i < len(docs); i += batchSize {
		end := i + batchSize
		if end > len(docs) {
			end = len(docs)
		}
		batch := make([]any, end-i)
		for j := i; j < end; j++ {
			batch[j-i] = docs[j]
		}
		opts := options.InsertMany().SetOrdered(ordered)
		_, err := m.Coll(coll).InsertMany(ctx, batch, opts)
		if err != nil {
			return fmt.Errorf("%s: %w", coll, err)
		}
	}
	return nil
}

// CollectionStats returns doc count and (approx) data size.
func (m *MongoConn) CollectionStats(ctx context.Context, coll string) (int64, int64, error) {
	n, err := m.Coll(coll).CountDocuments(ctx, bson.M{})
	if err != nil {
		return 0, 0, err
	}
	var res bson.M
	if err := m.DB.RunCommand(ctx, bson.D{{Key: "collStats", Value: coll}}).Decode(&res); err != nil {
		return n, 0, nil
	}
	size := int64(0)
	if v, ok := res["size"]; ok {
		size = toInt64Val(v)
	}
	return n, size, nil
}

// helpers

func toInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case float64:
		return int64(x), true
	case float32:
		return int64(x), true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case bson.M:
		// no
	case map[string]any:
		_ = x
	}
	// json.Number? not here
	if n, ok := v.(jsonNumber); ok {
		i, err := n.Int64()
		if err == nil {
			return i, true
		}
	}
	return 0, false
}

type jsonNumber interface{ Int64() (int64, error) }

func toInt32(v any) (int32, bool) {
	n, ok := toInt64(v)
	if !ok {
		return 0, false
	}
	return int32(n), true
}

func toInt64Val(v any) int64 {
	n, _ := toInt64(v)
	return n
}

func isAlreadyExists(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return contains(s, "already exists") || contains(s, "NamespaceExists") || contains(s, "Index already exists") || contains(s, "duplicate key error")
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	})()
}

func toCollation(v any) *options.Collation {
	m, ok := v.(map[string]any)
	if !ok {
		return nil
	}
	c := &options.Collation{}
	if l, ok := m["locale"].(string); ok {
		c.Locale = l
	}
	if s, ok := m["strength"].(float64); ok {
		c.Strength = int(s)
	}
	return c
}

// SetWriteConcern helper applied to collection operations via options is handled
// in executor; this is a no-op placeholder.
var _ = time.Second
var _ = fmt.Sprintf
var _ = bson.M{}
var _ = mongo.Connect
