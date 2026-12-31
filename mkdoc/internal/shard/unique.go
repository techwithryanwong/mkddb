package shard

import (
	"context"
	"hash/fnv"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/index"
)

func DefaultShardKey() ShardKeySpec {
	return ShardKeySpec{Fields: []string{"_id"}, Strategy: ShardHashed}
}

// ValidateUniqueIndex requires the shard key as a prefix so two documents with
// equal unique keys are routed to the same owner.
func ValidateUniqueIndex(shardKey ShardKeySpec, spec index.IndexSpec) error {
	if !spec.Unique {
		return nil
	}
	if len(shardKey.Fields) == 0 {
		shardKey = DefaultShardKey()
	}
	if len(spec.Keys) >= len(shardKey.Fields) {
		matches := true
		for i, path := range shardKey.Fields {
			matches = matches && spec.Keys[i].Path == path
		}
		if matches {
			if spec.Collation == "" || spec.Collation == "simple" {
				return nil
			}
			return core.Newf(core.KindValidation, "sharded unique index %q requires simple collation", spec.Name)
		}
	}
	return core.Newf(core.KindValidation, "unique index %q must begin with the shard key fields", spec.Name)
}

func (s ShardKeySpec) HashKey(key []byte) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(key)
	return h.Sum64()
}

func (s ShardKeySpec) Extract(document core.Document) ([]byte, error) {
	if len(s.Fields) == 0 {
		s = DefaultShardKey()
	}
	values := make([]core.Value, 0, len(s.Fields))
	for _, field := range s.Fields {
		path, err := codec.ParsePath(field)
		if err != nil {
			return nil, err
		}
		value, ok := codec.GetPath(document, path)
		if !ok || value.Kind == core.KindArray {
			return nil, core.Newf(core.KindValidation, "missing or array-valued shard key field %q", field)
		}
		values = append(values, value)
	}
	k, err := index.EncodeKey(values)
	return k.Bytes, err
}

type UpsertMatch struct {
	ShardID  string
	Document core.Document
}
type UpsertRoute struct {
	Scatter bool
	Target  string
}

// UpsertBackend applies the original predicate atomically on the target. For
// insert attempts it enforces local unique indexes and reports duplicate keys.
// Route must use the current ownership metadata and reject stale ownership.
type UpsertBackend interface {
	FindMatches(context.Context, []string, *core.Value) ([]UpsertMatch, error)
	Route(context.Context, []byte) (string, error)
	ApplyUpsert(context.Context, string, *core.Value, core.Document, bool) error
}

// ScatterUpsert locates an existing match then targets its owner. On a miss the
// candidate's complete shard key determines the single insert owner.
func ScatterUpsert(ctx context.Context, backend UpsertBackend, key ShardKeySpec, shards []string, predicate *core.Value, candidate core.Document) (UpsertRoute, error) {
	route := UpsertRoute{Scatter: len(shards) > 1}
	if backend == nil || len(shards) == 0 {
		return route, core.Newf(core.KindValidation, "upsert requires shard owners")
	}
	hits, err := backend.FindMatches(ctx, shards, predicate)
	if err != nil {
		return route, err
	}
	if len(hits) > 1 {
		return route, core.Newf(core.KindDuplicateKey, "scatter upsert matched multiple documents")
	}
	encoded, err := key.Extract(candidate)
	if err != nil {
		return route, err
	}
	route.Target, err = backend.Route(ctx, encoded)
	if err != nil {
		return route, err
	}
	if len(hits) == 1 {
		old, err := key.Extract(hits[0].Document)
		if err != nil {
			return route, err
		}
		if string(old) != string(encoded) || hits[0].ShardID != route.Target {
			return route, core.Newf(core.KindConflict, "upsert changes shard key or ownership")
		}
	}
	return route, backend.ApplyUpsert(ctx, route.Target, predicate, candidate, len(hits) == 0)
}
