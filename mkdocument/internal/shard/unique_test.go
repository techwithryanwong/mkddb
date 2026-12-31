package shard

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
)

type uniqueUpsertFixture struct {
	written atomic.Bool
	doc     core.Document
}

func (f *uniqueUpsertFixture) FindMatches(context.Context, []string, *core.Value) ([]UpsertMatch, error) {
	// Concurrent misses can all occur before the owner commits.
	return nil, nil
}
func (f *uniqueUpsertFixture) Route(_ context.Context, key []byte) (string, error) {
	if len(key) == 0 {
		return "", core.Newf(core.KindValidation, "missing key")
	}
	return "owner", nil
}
func (f *uniqueUpsertFixture) ApplyUpsert(_ context.Context, owner string, _ *core.Value, d core.Document, insert bool) error {
	if owner != "owner" || !insert {
		return core.Newf(core.KindValidation, "wrong route")
	}
	if !f.written.CompareAndSwap(false, true) {
		return core.Newf(core.KindDuplicateKey, "duplicate key")
	}
	f.doc = d.Clone()
	return nil
}
func TestScatterUpsertUniqueOwner(t *testing.T) {
	spec := index.SimpleIndexSpec("email", "email")
	spec.Unique = true
	if err := ValidateUniqueIndex(DefaultShardKey(), spec); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("unique validation error %v", err)
	}
	spec.Keys = append([]index.IndexField{{Path: "_id"}}, spec.Keys...)
	if err := ValidateUniqueIndex(DefaultShardKey(), spec); err != nil {
		t.Fatal(err)
	}
	fixture := &uniqueUpsertFixture{}
	var successes atomic.Int64
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			shards := []string{"owner", "other"}
			if i%2 == 0 {
				shards[0], shards[1] = shards[1], shards[0]
			}
			route, err := ScatterUpsert(context.Background(), fixture, DefaultShardKey(), shards, nil, core.Document{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: 7}}})
			if !route.Scatter || route.Target != "owner" {
				t.Errorf("route %+v", route)
			}
			if err == nil {
				successes.Add(1)
			} else if !core.IsKind(err, core.KindDuplicateKey) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if successes.Load() != 1 || len(fixture.doc) != 1 {
		t.Fatalf("successes %d", successes.Load())
	}
}
