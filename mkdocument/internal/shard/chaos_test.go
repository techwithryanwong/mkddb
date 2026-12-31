package shard

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/txn"
)

func chaosInt(v int32) core.Value { return core.Value{Kind: core.KindInt32, Int32: v} }

func chaosStr(v string) core.Value { return core.Value{Kind: core.KindString, Str: v} }

func chaosDoc(id string, k, g int32, val string) core.Document {
	return core.Document{
		{Key: "_id", Value: chaosStr(id)},
		{Key: "k", Value: chaosInt(k)},
		{Key: "g", Value: chaosInt(g)},
		{Key: "v", Value: chaosStr(val)},
	}
}

func chaosDocID(doc core.Document) string {
	for _, f := range doc {
		if f.Key == "_id" && f.Value.Kind == core.KindString {
			return f.Value.Str
		}
	}
	return ""
}

func chaosDocsEqual(a, b core.Document) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Key != b[i].Key || a[i].Value.Kind != b[i].Value.Kind {
			return false
		}
		switch a[i].Value.Kind {
		case core.KindString:
			if a[i].Value.Str != b[i].Value.Str {
				return false
			}
		case core.KindInt32:
			if a[i].Value.Int32 != b[i].Value.Int32 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func chaosMapFromDocs(docs []core.Document) map[string]core.Document {
	out := make(map[string]core.Document, len(docs))
	for _, d := range docs {
		out[chaosDocID(d)] = d.Clone()
	}
	return out
}

func chaosAssertDocMaps(t *testing.T, got, want map[string]core.Document, label string) {
	t.Helper()
	if len(got) != len(want) {
		var extra, missing []string
		for id := range got {
			if _, ok := want[id]; !ok {
				extra = append(extra, id)
			}
		}
		for id := range want {
			if _, ok := got[id]; !ok {
				missing = append(missing, id)
			}
		}
		sort.Strings(extra)
		sort.Strings(missing)
		t.Fatalf("%s: doc count got=%d want=%d extra=%v missing=%v", label, len(got), len(want), extra, missing)
	}
	for id, w := range want {
		g, ok := got[id]
		if !ok {
			t.Fatalf("%s: missing doc %q", label, id)
		}
		if !chaosDocsEqual(g, w) {
			t.Fatalf("%s: doc %q mismatch got=%v want=%v", label, id, g, w)
		}
	}
}

func chaosNewManagers(t *testing.T, ids ...core.ShardID) (*ChunkManager, *MemoryConfigStore, *MemoryShardData) {
	t.Helper()
	infos := make(map[core.ShardID]ShardInfo, len(ids))
	for _, id := range ids {
		infos[id] = ShardInfo{ID: id, Host: fmt.Sprintf("shard-%d:27017", id)}
	}
	store := NewMemoryConfigStore(ClusterConfig{Shards: infos})
	data := NewMemoryShardData()
	mgr, err := NewChunkManager(store, data)
	if err != nil {
		t.Fatalf("NewChunkManager: %v", err)
	}
	return mgr, store, data
}

func chaosRecordMap(recs []ShardRecord) map[string]string {
	out := make(map[string]string, len(recs))
	for _, r := range recs {
		if r.Deleted {
			continue
		}
		out[string(r.Key)] = string(r.Value)
	}
	return out
}

func chaosAssertRecordMaps(t *testing.T, got, want map[string]string, label string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: record count got=%d want=%d", label, len(got), len(want))
	}
	for k, w := range want {
		g, ok := got[k]
		if !ok || g != w {
			t.Fatalf("%s: record %q = %q (ok=%v) want %q", label, k, g, ok, w)
		}
	}
}

func chaosScatter(t *testing.T, mgr *ChunkManager, ns string, bounds ShardKeyBounds) ([]ShardRecord, int, []core.ShardID) {
	t.Helper()
	coll, err := mgr.DescribeCollection(ns)
	if err != nil {
		t.Fatalf("DescribeCollection: %v", err)
	}
	var out []ShardRecord
	matchedChunks := 0
	shards := map[core.ShardID]bool{}
	for _, ch := range coll.Chunks {
		if bounds.CanPrune(ch.Min, ch.Max) {
			continue
		}
		matchedChunks++
		shards[ch.Shard] = true
		recs, _, err := mgr.Data.Snapshot(ch.Shard, ns, ch.Min, ch.Max)
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		for _, r := range recs {
			if bounds.MatchesKey(r.Key) {
				out = append(out, r)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	list := make([]core.ShardID, 0, len(shards))
	for id := range shards {
		list = append(list, id)
	}
	sort.Slice(list, func(i, j int) bool { return list[i] < list[j] })
	return out, matchedChunks, list
}

func chaosRefRecords(ref map[string]string) []ShardRecord {
	out := make([]ShardRecord, 0, len(ref))
	for k, v := range ref {
		out = append(out, ShardRecord{Key: []byte(k), Value: []byte(v)})
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	return out
}

func chaosBoundsFilter(t *testing.T, spec ShardKeySpec, filter core.Document) ShardKeyBounds {
	t.Helper()
	b, err := spec.ExtractBounds(filter)
	if err != nil {
		t.Fatalf("ExtractBounds %v: %v", filter, err)
	}
	return b
}

func TestChaosThreeShardScatterChunkMigrationsBalancerReference(t *testing.T) {
	const seed = int64(90210)
	rng := rand.New(rand.NewSource(seed))
	spec := ShardKeySpec{Fields: []string{"k"}, Strategy: ShardRange}
	const ns = "chaos.scatter"

	mgr, store, _ := chaosNewManagers(t, 1, 2, 3)
	// Bound chunk ranges using encoded shard keys k=10 and k=20.
	keyFor := func(k int32) []byte {
		doc := chaosDoc(fmt.Sprintf("d-%d", k), k, 0, "")
		key, err := spec.Extract(doc)
		if err != nil {
			t.Fatalf("Extract(k=%d): %v", k, err)
		}
		return key
	}
	k10, k20 := keyFor(10), keyFor(20)
	chunks := []Chunk{
		{Min: nil, Max: k10, Shard: 1},
		{Min: k10, Max: k20, Shard: 2},
		{Min: k20, Max: nil, Shard: 3},
	}
	if err := mgr.CreateCollectionChunks(ns, chunks); err != nil {
		t.Fatalf("CreateCollectionChunks: %v", err)
	}
	// Single-shard reference manager with the exact same data writes.
	refMgr, _, _ := chaosNewManagers(t, 1)
	if err := refMgr.CreateCollection(ns, 1); err != nil {
		t.Fatalf("ref CreateCollection: %v", err)
	}
	ref := map[string]string{}
	putBoth := func(k int32, val string) {
		key := keyFor(k)
		cur, err := mgr.Lookup(ns, key)
		if err != nil {
			t.Fatalf("Lookup: %v", err)
		}
		if _, err := mgr.Write(ns, key, cur.Epoch, []byte(val), false); err != nil {
			t.Fatalf("sharded write: %v", err)
		}
		if _, err := refMgr.Write(ns, key, 0, []byte(val), false); err != nil {
			t.Fatalf("ref write: %v", err)
		}
		ref[string(key)] = val
	}
	deleteBoth := func(k int32) {
		key := keyFor(k)
		cur, err := mgr.Lookup(ns, key)
		if err != nil {
			t.Fatalf("Lookup delete: %v", err)
		}
		if _, err := mgr.Write(ns, key, cur.Epoch, nil, true); err != nil {
			t.Fatalf("sharded delete: %v", err)
		}
		if _, err := refMgr.Write(ns, key, 0, nil, true); err != nil {
			t.Fatalf("ref delete: %v", err)
		}
		delete(ref, string(key))
	}
	for k := int32(0); k < 40; k++ {
		putBoth(k, fmt.Sprintf("val-%d", k))
	}
	// Equalize reference manager records to sharded manager (sanity).
	recs, err := mgr.CollectionRecords(ns)
	if err != nil {
		t.Fatalf("CollectionRecords: %v", err)
	}
	chaosAssertRecordMaps(t, chaosRecordMap(recs), chaosRecordMap(chaosRefRecords(ref)), "initial")
	refRecs, err := refMgr.CollectionRecords(ns)
	if err != nil {
		t.Fatalf("ref CollectionRecords: %v", err)
	}
	chaosAssertRecordMaps(t, chaosRecordMap(recs), chaosRecordMap(refRecs), "initial-vs-refMgr")

	// --- Scatter-gather vs single-shard reference queries ---
	queries := []struct {
		name       string
		filter     core.Document
		wantChunks int
		wantShards []core.ShardID
	}{
		{name: "equality", filter: core.Document{{Key: "k", Value: chaosInt(12)}}, wantChunks: 1, wantShards: []core.ShardID{2}},
		{name: "range", filter: core.Document{{Key: "k", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "$gte", Value: chaosInt(7)}, {Key: "$lt", Value: chaosInt(18)}}}}}, wantChunks: 2, wantShards: []core.ShardID{1, 2}},
		{name: "in", filter: core.Document{{Key: "k", Value: core.Value{Kind: core.KindArray, Array: []core.Value{chaosInt(5), chaosInt(25)}}}}, wantChunks: 2, wantShards: []core.ShardID{1, 3}},
		{name: "or", filter: core.Document{{Key: "$or", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
			{Kind: core.KindDocument, Doc: core.Document{{Key: "k", Value: chaosInt(3)}}},
			{Kind: core.KindDocument, Doc: core.Document{{Key: "k", Value: chaosInt(29)}}},
		}}}}, wantChunks: 2, wantShards: []core.ShardID{1, 3}},
		{name: "unbounded", filter: nil, wantChunks: 3, wantShards: []core.ShardID{1, 2, 3}},
	}
	// Adjust $in query to use operator document.
	queries[2].filter = core.Document{{Key: "k", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "$in", Value: core.Value{Kind: core.KindArray, Array: []core.Value{chaosInt(5), chaosInt(25)}}}}}}}
	// Adjust equality filter: direct scalar is equality; fine.
	for _, q := range queries {
		bounds := chaosBoundsFilter(t, spec, q.filter)
		var scattered []ShardRecord
		matchedChunks := len(mgr.collectionChunksForTest(t, ns)) // placeholder overwritten below
		shards := []core.ShardID(nil)
		scattered, matchedChunks, shards = chaosScatter(t, mgr, ns, bounds)
		refScatter, _, _ := chaosScatter(t, refMgr, ns, bounds)
		if chaosRecordMap(scattered) == nil || chaosRecordMap(refScatter) == nil {
			t.Fatal("nil record map")
		}
		chaosAssertRecordMaps(t, chaosRecordMap(scattered), chaosRecordMap(refScatter), "scatter "+q.name)
		// Reference filtered by bounds over the full ref map.
		wantRef := map[string]string{}
		for k, v := range ref {
			if bounds.MatchesKey([]byte(k)) {
				wantRef[k] = v
			}
		}
		chaosAssertRecordMaps(t, chaosRecordMap(scattered), wantRef, "scatter-vs-ref "+q.name)
		if matchedChunks != q.wantChunks {
			t.Fatalf("%s matched chunks = %d want %d", q.name, matchedChunks, q.wantChunks)
		}
		if fmt.Sprint(shards) != fmt.Sprint(q.wantShards) {
			t.Fatalf("%s matched shards = %v want %v", q.name, shards, q.wantShards)
		}
	}
	// Unsatisfiable bounds yield no records.
	emptyBounds := chaosBoundsFilter(t, spec, core.Document{{Key: "k", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "$gt", Value: chaosInt(1000)}}}}})
	emptyRecs, _, _ := chaosScatter(t, mgr, ns, emptyBounds)
	if len(emptyRecs) != 0 {
		t.Fatalf("unsatisfiable query matched %d records", len(emptyRecs))
	}

	// --- Seeded chaos writes + chunk splits/migrations/balancer with exact reference ---
	ops := 0
	for i := 0; i < 80; i++ {
		k := int32(rng.Intn(40))
		if rng.Intn(4) == 0 {
			deleteBoth(k)
		} else {
			putBoth(k, fmt.Sprintf("val-%d-v%d", k, rng.Intn(100)))
		}
		ops++
		if i%17 == 0 {
			coll, err := mgr.DescribeCollection(ns)
			if err != nil {
				t.Fatal(err)
			}
			if len(coll.Chunks) > 0 {
				ch := coll.Chunks[rng.Intn(len(coll.Chunks))]
				// Try a random split inside the chunk range.
				splitIdx := rng.Intn(40)
				splitKey := keyFor(int32(splitIdx))
				_ = mgr.SplitChunk(ns, ch, splitKey) // errors for boundary/stale are expected
			}
		}
		if i%23 == 0 {
			coll, err := mgr.DescribeCollection(ns)
			if err == nil && len(coll.Chunks) > 0 {
				ch := coll.Chunks[rng.Intn(len(coll.Chunks))]
				target := core.ShardID(1 + rng.Intn(3))
				if target != ch.Shard {
					_, _ = mgr.Migrate(ns, ch, target)
				}
			}
		}
		if i%29 == 0 {
			_, _ = mgr.Balance(BalanceOptions{Threshold: 1, MaxMoves: 2})
		}
	}
	if ops == 0 {
		t.Fatal("no chaos ops executed")
	}
	final, err := mgr.CollectionRecords(ns)
	if err != nil {
		t.Fatalf("CollectionRecords: %v", err)
	}
	chaosAssertRecordMaps(t, chaosRecordMap(final), chaosRecordMap(chaosRefRecords(ref)), "after chaos writes/migrations")
	refFinal, err := refMgr.CollectionRecords(ns)
	if err != nil {
		t.Fatalf("ref CollectionRecords: %v", err)
	}
	chaosAssertRecordMaps(t, chaosRecordMap(final), chaosRecordMap(refFinal), "after chaos vs single-shard reference")

	// --- Chunk migration with writes interleaved in flight (snapshot/catchup) ---
	coll, err := mgr.DescribeCollection(ns)
	if err != nil {
		t.Fatal(err)
	}
	// Pick a chunk and migrate it to another shard, writing between phases.
	var victim Chunk
	found := false
	for _, ch := range coll.Chunks {
		target := core.ShardID(1)
		if ch.Shard == 1 {
			target = 2
		}
		if target != ch.Shard {
			victim = ch
			found = true
			break
		}
	}
	if !found {
		t.Fatal("no chunk available for migration")
	}
	target := core.ShardID(2)
	if victim.Shard == 2 {
		target = 3
	}
	jobID, err := mgr.StartMigration(ns, victim, target)
	if err != nil {
		t.Fatalf("StartMigration: %v", err)
	}
	targetIdx := rng.Intn(40)
	putBoth(int32(30+rng.Intn(10)), "during-snapshot")
	if err := mgr.AdvanceMigration(jobID); err != nil { // snapshot -> catchup
		t.Fatalf("advance snapshot: %v", err)
	}
	putBoth(int32(rng.Intn(40)), "during-catchup-1")
	deleteBoth(int32(rng.Intn(40)))
	for step := 0; step < 20; step++ {
		pending, err := mgr.PendingMigrations()
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) == 0 {
			break
		}
		if pending[0].Phase == MigrationCutover || pending[0].Phase == MigrationCleanup {
			break
		}
		if err := mgr.AdvanceMigration(jobID); err != nil {
			t.Fatalf("advance catchup: %v", err)
		}
		if rng.Intn(2) == 0 {
			putBoth(int32(rng.Intn(40)), fmt.Sprintf("catchup-write-%d", step))
		}
	}
	// Quiesce for cutover/cleanup.
	for step := 0; step < 10; step++ {
		pending, err := mgr.PendingMigrations()
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) == 0 {
			break
		}
		if err := mgr.AdvanceMigration(jobID); err != nil {
			t.Fatalf("advance cutover/cleanup: %v", err)
		}
	}
	if pending, _ := mgr.PendingMigrations(); len(pending) != 0 {
		t.Fatalf("migration did not complete: %+v", pending)
	}
	// Writes after cutover continue through the new owner.
	putBoth(int32(targetIdx), "post-cutover")
	afterMigration, err := mgr.CollectionRecords(ns)
	if err != nil {
		t.Fatal(err)
	}
	chaosAssertRecordMaps(t, chaosRecordMap(afterMigration), chaosRecordMap(chaosRefRecords(ref)), "after migration with writes")

	// --- Balancer convergence + drain/remove shard data integrity ---
	rep, err := mgr.Balance(BalanceOptions{Threshold: 1, MaxMoves: 50})
	if err != nil {
		t.Fatalf("Balance converge: %v", err)
	}
	if rep.SkewAfter > 1 && rep.SkewAfter > rep.SkewBefore {
		t.Fatalf("balancer diverged: before=%d after=%d report=%+v", rep.SkewBefore, rep.SkewAfter, rep)
	}
	if total := countChunksForTest(t, mgr, ns); total == 0 {
		t.Fatal("no chunks after balance")
	}
	if err := mgr.DrainShard(3); err != nil {
		t.Fatalf("DrainShard: %v", err)
	}
	rep, err = mgr.Balance(BalanceOptions{Threshold: 0, MaxMoves: 100})
	if err != nil {
		t.Fatalf("draining Balance: %v", err)
	}
	if rep.ChunksPerShardAfter[3] != 0 {
		t.Fatalf("drained shard still owns chunks: %+v", rep.ChunksPerShardAfter)
	}
	if err := mgr.RemoveShard(3); err != nil {
		t.Fatalf("RemoveShard: %v", err)
	}
	afterDrain, err := mgr.CollectionRecords(ns)
	if err != nil {
		t.Fatal(err)
	}
	chaosAssertRecordMaps(t, chaosRecordMap(afterDrain), chaosRecordMap(chaosRefRecords(ref)), "after drain/remove shard")

	// Random scatter queries again after all metadata churn: exact reference.
	for i := 0; i < 25; i++ {
		var bounds ShardKeyBounds
		switch rng.Intn(4) {
		case 0:
			k := int32(rng.Intn(40))
			bounds = chaosBoundsFilter(t, spec, core.Document{{Key: "k", Value: chaosInt(k)}})
		case 1:
			lo := int32(rng.Intn(25))
			hi := lo + int32(1+rng.Intn(10))
			bounds = chaosBoundsFilter(t, spec, core.Document{{Key: "k", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
				{Key: "$gte", Value: chaosInt(lo)}, {Key: "$lt", Value: chaosInt(hi)},
			}}}})
		case 2:
			a, b := int32(rng.Intn(40)), int32(rng.Intn(40))
			bounds = chaosBoundsFilter(t, spec, core.Document{{Key: "k", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
				{Key: "$in", Value: core.Value{Kind: core.KindArray, Array: []core.Value{chaosInt(a), chaosInt(b)}}},
			}}}})
		default:
			a, b := int32(rng.Intn(40)), int32(rng.Intn(40))
			bounds = chaosBoundsFilter(t, spec, core.Document{{Key: "$or", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
				{Kind: core.KindDocument, Doc: core.Document{{Key: "k", Value: chaosInt(a)}}},
				{Kind: core.KindDocument, Doc: core.Document{{Key: "k", Value: chaosInt(b)}}},
			}}}})
		}
		scattered, _, _ := chaosScatter(t, mgr, ns, bounds)
		refScatter, _, _ := chaosScatter(t, refMgr, ns, bounds)
		chaosAssertRecordMaps(t, chaosRecordMap(scattered), chaosRecordMap(refScatter), fmt.Sprintf("random scatter seed=%d iter=%d", seed, i))
		wantRef := map[string]string{}
		for k, v := range ref {
			if bounds.MatchesKey([]byte(k)) {
				wantRef[k] = v
			}
		}
		chaosAssertRecordMaps(t, chaosRecordMap(scattered), wantRef, fmt.Sprintf("random scatter-vs-ref seed=%d iter=%d", seed, i))
	}
	_ = store
}

func (m *ChunkManager) collectionChunksForTest(t *testing.T, ns string) []Chunk {
	t.Helper()
	coll, err := m.DescribeCollection(ns)
	if err != nil {
		t.Fatalf("DescribeCollection: %v", err)
	}
	return coll.Chunks
}

func countChunksForTest(t *testing.T, m *ChunkManager, ns string) int {
	t.Helper()
	return len(m.collectionChunksForTest(t, ns))
}

func TestChaosReshardUnderWritesMatchesReference(t *testing.T) {
	ctx := context.Background()
	for _, seed := range []int64{7, 42, 1337} {
		rng := rand.New(rand.NewSource(seed))
		infos := map[core.ShardID]ShardInfo{
			1: {ID: 1, Host: "s1"},
			2: {ID: 2, Host: "s2"},
			3: {ID: 3, Host: "s3"},
		}
		store := NewMemoryConfigStore(ClusterConfig{Shards: infos})
		data := NewMemoryShardData()
		mgr, err := NewChunkManager(store, data)
		if err != nil {
			t.Fatal(err)
		}
		const ns = "chaos.reshard"
		if err := mgr.CreateCollection(ns, 1); err != nil {
			t.Fatal(err)
		}
		coord, err := NewReshardCoordinator(store, data, ns)
		if err != nil {
			t.Fatal(err)
		}
		if err := coord.SetShardKey(ShardKeySpec{Fields: []string{"k"}, Strategy: ShardRange}); err != nil {
			t.Fatal(err)
		}
		ref := map[string]core.Document{}
		var refMu sync.Mutex
		for i := 0; i < 90; i++ {
			doc := chaosDoc(fmt.Sprintf("doc-%03d", i), int32(i), int32(rng.Intn(100)), fmt.Sprintf("v-%d", i))
			if err := coord.Put(ctx, doc); err != nil {
				t.Fatalf("seed put: %v", err)
			}
			ref[chaosDocID(doc)] = doc.Clone()
		}

		if _, err := coord.StartReshard(ReshardSpec{
			Collection:   ns,
			NewKey:       ShardKeySpec{Fields: []string{"g"}, Strategy: ShardRange},
			TargetShards: []core.ShardID{1, 2, 3},
		}); err != nil {
			t.Fatalf("StartReshard: %v", err)
		}
		var writers sync.WaitGroup
		stopCh := make(chan struct{})
		errCh := make(chan error, 32)
		writer := func(wseed int64) {
			defer writers.Done()
			wr := rand.New(rand.NewSource(wseed))
			for iter := 0; iter < 160; iter++ {
				select {
				case <-stopCh:
					return
				default:
				}
				id := fmt.Sprintf("doc-%03d", wr.Intn(110))
				switch wr.Intn(10) {
				case 0, 1:
					refMu.Lock()
					err := coord.Delete(ctx, chaosStr(id))
					if err == nil {
						delete(ref, id)
					}
					refMu.Unlock()
					if err != nil {
						errCh <- err
						return
					}
				case 2:
					if _, _, err := coord.Get(ctx, chaosStr(id)); err != nil {
						errCh <- err
						return
					}
				default:
					doc := chaosDoc(id, int32(wr.Intn(120)), int32(wr.Intn(120)), fmt.Sprintf("w-%d", wr.Intn(1000)))
					refMu.Lock()
					err := coord.Put(ctx, doc)
					if err == nil {
						ref[id] = doc.Clone()
					}
					refMu.Unlock()
					if err != nil {
						errCh <- err
						return
					}
				}
			}
		}
		for i := 0; i < 4; i++ {
			writers.Add(1)
			go writer(seed*100 + int64(i+1))
		}
		var st ReshardState
		for step := 0; step < 300; step++ {
			next, err := coord.Advance()
			if err != nil {
				t.Fatalf("seed %d Advance step %d: %v", seed, step, err)
			}
			st = next
			if st == ReshardComplete {
				break
			}
		}
		if st != ReshardComplete {
			t.Fatalf("seed %d reshard did not complete: %s", seed, st)
		}
		close(stopCh)
		writers.Wait()
		select {
		case err := <-errCh:
			t.Fatalf("seed %d writer error: %v", seed, err)
		default:
		}
		docs, err := coord.Scan(ctx)
		if err != nil {
			t.Fatalf("seed %d Scan: %v", seed, err)
		}
		got := chaosMapFromDocs(docs)
		refMu.Lock()
		want := make(map[string]core.Document, len(ref))
		for id, d := range ref {
			want[id] = d.Clone()
		}
		refMu.Unlock()
		chaosAssertDocMaps(t, got, want, fmt.Sprintf("reshard seed=%d", seed))
		// Final layout is distributed across all 3 target shards and reshard
		// metadata is committed.
		cfg, err := store.Load()
		if err != nil {
			t.Fatal(err)
		}
		coll := cfg.Collections[ns]
		shards := map[core.ShardID]bool{}
		for _, ch := range coll.Chunks {
			shards[ch.Shard] = true
		}
		if len(shards) != 3 {
			t.Fatalf("seed %d final chunks not spread across 3 shards: %v", seed, shards)
		}
		if coll.ShardKey.Fields[0] != "g" {
			t.Fatalf("seed %d shard key not switched: %+v", seed, coll.ShardKey)
		}
		if coll.Reshard != nil && coll.Reshard.State != ReshardComplete && coll.Reshard.State != ReshardIdle {
			t.Fatalf("seed %d reshard job left active: %+v", seed, coll.Reshard)
		}
	}
}

func TestChaosZonePoliciesAndBalancerPlacement(t *testing.T) {
	infos := map[core.ShardID]ShardInfo{
		1: {ID: 1, Host: "east", Tags: []string{"east"}},
		2: {ID: 2, Host: "west", Tags: []string{"west"}},
		3: {ID: 3, Host: "north", Tags: []string{"north"}},
	}
	store := NewMemoryConfigStore(ClusterConfig{Shards: infos})
	data := NewMemoryShardData()
	mgr, err := NewChunkManager(store, data)
	if err != nil {
		t.Fatal(err)
	}
	const ns = "chaos.zones"
	chunks := []Chunk{
		{Min: nil, Max: []byte("f"), Shard: 1},
		{Min: []byte("f"), Max: []byte("m"), Shard: 1},
		{Min: []byte("m"), Max: []byte("p"), Shard: 1},
		{Min: []byte("p"), Max: []byte("t"), Shard: 1},
		{Min: []byte("t"), Max: nil, Shard: 3},
	}
	if err := mgr.CreateCollectionChunks(ns, chunks); err != nil {
		t.Fatalf("CreateCollectionChunks: %v", err)
	}
	ref := map[string]string{}
	for _, key := range []string{"a", "g", "n", "q", "u", "z"} {
		cur, err := mgr.Lookup(ns, []byte(key))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.Write(ns, []byte(key), cur.Epoch, []byte("v-"+key), false); err != nil {
			t.Fatal(err)
		}
		ref[key] = "v-" + key
	}
	east := NewZone("east", []string{"east"}, []ZoneRange{{Min: nil, Max: []byte("m")}})
	west := NewZone("west", []string{"west"}, []ZoneRange{{Min: []byte("m"), Max: []byte("t")}})
	north := NewZone("north", []string{"north"}, []ZoneRange{{Min: []byte("t"), Max: nil}})
	zones := []Zone{east, west, north}
	if err := ValidateZones(zones); err != nil {
		t.Fatalf("ValidateZones disjoint: %v", err)
	}
	// Basic zone policy surface.
	if !east.ContainsKey([]byte("a")) || east.ContainsKey([]byte("m")) {
		t.Fatal("zone range containment wrong")
	}
	if !NewZone("all", nil, nil).ContainsKey([]byte("zzz")) {
		t.Fatal("empty-range zone should match all keys")
	}
	if _, ok := LookupZone(zones, []byte("n")); !ok {
		t.Fatal("LookupZone missed west")
	}
	if name, _ := LookupZone(zones, []byte("u")); name != "north" {
		t.Fatalf("LookupZone(u) = %q", name)
	}
	if err := StrictResidencyCheck(zones, []byte("a")); err != nil {
		t.Fatalf("residency allowed key rejected: %v", err)
	}
	if err := StrictResidencyCheck([]Zone{east, west}, []byte("zz")); err == nil {
		t.Fatal("residency outside zone accepted")
	}
	if err := StrictResidencyCheck(nil, []byte("anything")); err != nil {
		t.Fatalf("empty residency rejected: %v", err)
	}
	if got := ZonesForTag(zones, "west"); len(got) != 1 || got[0].Name != "west" {
		t.Fatalf("ZonesForTag = %+v", got)
	}
	if !east.MatchShard([]string{"east", "other"}) || east.MatchShard([]string{"west"}) {
		t.Fatal("Zone.MatchShard wrong")
	}
	overlap1 := NewZone("o1", []string{"x"}, []ZoneRange{{Min: []byte("a"), Max: []byte("n")}})
	if err := ValidateZones([]Zone{east, overlap1}); err == nil {
		t.Fatal("cross-zone overlap accepted")
	}
	overlap2 := NewZone("o2", []string{"x"}, []ZoneRange{{Min: []byte("a"), Max: []byte("m")}, {Min: []byte("g"), Max: []byte("h")}})
	if err := ValidateZones([]Zone{overlap2}); err == nil {
		t.Fatal("overlapping ranges inside zone accepted")
	}
	sorted := append([]Zone(nil), zones...)
	SortZonesByName(sorted)
	for i := 1; i < len(sorted); i++ {
		if sorted[i-1].Name > sorted[i].Name {
			t.Fatalf("SortZonesByName unsorted: %+v", sorted)
		}
	}

	// Zone-constrained balancer: west chunks on shard 1 must move to shard 2
	// (tag west); east chunks stay on shard 1; nothing moves to a disallowed tag.
	rep, err := mgr.Balance(BalanceOptions{Threshold: 0, MaxMoves: 20, Zones: zones})
	if err != nil {
		t.Fatalf("zone Balance: %v", err)
	}
	if len(rep.Moves) != 2 {
		t.Fatalf("zone moves = %+v want 2 west-chunk moves", rep.Moves)
	}
	for _, mv := range rep.Moves {
		if mv.To != 2 {
			t.Fatalf("chunk moved to non-west shard %d: %+v", mv.To, mv)
		}
	}
	coll, err := mgr.DescribeCollection(ns)
	if err != nil {
		t.Fatal(err)
	}
	for _, ch := range coll.Chunks {
		for _, z := range zones {
			for _, r := range z.allRanges() {
				if rangesOverlap(r, ZoneRange{Min: ch.Min, Max: ch.Max}) {
					if !z.MatchShard(infos[ch.Shard].Tags) {
						t.Fatalf("chunk %q..%q on shard %d violates zone %q tags=%v", ch.Min, ch.Max, ch.Shard, z.Name, infos[ch.Shard].Tags)
					}
				}
			}
		}
	}
	// Data identical after zone migrations.
	recs, err := mgr.CollectionRecords(ns)
	if err != nil {
		t.Fatal(err)
	}
	chaosAssertRecordMaps(t, chaosRecordMap(recs), ref, "zone balance data")
	// Zone-aware migration rejects a move to a non-matching shard only through
	// the balancer; direct metadata Migrate is allowed, so verify the helper
	// itself denies forbidden placement.
	eastChunk := coll.Chunks[0]
	if chunkZoneAllowed(zones, infos[2].Tags, eastChunk) {
		t.Fatal("zone policy allowed east chunk on west shard")
	}
	if !chunkZoneAllowed(zones, infos[1].Tags, eastChunk) {
		t.Fatal("zone policy denied allowed east chunk on east shard")
	}
}

func TestChaosShardedScopeStrictOrderAndAtomicGroups(t *testing.T) {
	for _, seed := range []int64{3, 19, 77} {
		chaosShardedOrderSeed(t, seed)
	}
}

func chaosShardedOrderSeed(t *testing.T, seed int64) {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	shardIDs := []string{"s1", "s2", "s3"}
	const cutoffWall = uint64(150)
	type event struct {
		wall    uint64
		inc     uint32
		shard   string
		txnID   string
		data    string
		opIndex uint32
	}
	// Build events in deterministic wall order; transaction groups occupy their
	// own wall clock so grouping never changes global flatten order.
	var events []event
	txSeq := 0
	for wall := uint64(100); wall <= 180; wall += 2 {
		if wall%10 == 0 {
			// Cross-shard atomic txn group: one entry per participating shard at
			// the same clock, shared TxnID.
			txSeq++
			txnID := fmt.Sprintf("tx-%d", txSeq)
			for si, sid := range shardIDs {
				if (int(wall)+si+int(seed))%3 == 0 {
					continue
				}
				events = append(events, event{
					wall: wall, inc: 0, shard: sid, txnID: txnID,
					data: fmt.Sprintf("txn:%s:%s:%d", txnID, sid, wall),
				})
			}
			continue
		}
		n := 1 + rng.Intn(3)
		for i := 0; i < n; i++ {
			sid := shardIDs[rng.Intn(3)]
			inc := uint32(rng.Intn(2))
			events = append(events, event{
				wall: wall, inc: inc, shard: sid,
				data: fmt.Sprintf("%s:%d:%d:%d", sid, wall, inc, i),
			})
		}
	}
	// Sort globally by (wall, inc, shard, opIndex) and assign per-shard seqs.
	sort.SliceStable(events, func(i, j int) bool {
		if events[i].wall != events[j].wall {
			return events[i].wall < events[j].wall
		}
		if events[i].inc != events[j].inc {
			return events[i].inc < events[j].inc
		}
		if events[i].shard != events[j].shard {
			return events[i].shard < events[j].shard
		}
		if events[i].txnID != events[j].txnID {
			return events[i].txnID < events[j].txnID
		}
		return events[i].data < events[j].data
	})
	perShard := map[string][]SyncEntry{}
	seqs := map[string]uint64{}
	for _, ev := range events {
		seqs[ev.shard]++
		seq := seqs[ev.shard]
		perShard[ev.shard] = append(perShard[ev.shard], SyncEntry{
			ClusterTime: txn.ClusterTime{Time: ev.wall, Inc: ev.inc},
			ShardID:     ev.shard, Seq: seq, OpIndex: uint32(len(perShard[ev.shard])),
			TxnID: ev.txnID, Data: []byte(ev.data),
		})
	}
	// Inject duplicate deliveries adjacent in each shard source stream.
	for _, sid := range shardIDs {
		entries := perShard[sid]
		if len(entries) > 2 && seed%2 != 0 {
			dup := entries[len(entries)/2]
			withDup := make([]SyncEntry, 0, len(entries)+1)
			withDup = append(withDup, entries[:len(entries)/2+1]...)
			withDup = append(withDup, dup)
			withDup = append(withDup, entries[len(entries)/2+1:]...)
			perShard[sid] = withDup
		}
	}

	// Oracle: global order of unique entries by CompareSyncEntries.
	unique := map[string]SyncEntry{}
	for _, sid := range shardIDs {
		for _, e := range perShard[sid] {
			key := fmt.Sprintf("%s:%d", e.ShardID, e.Seq)
			if _, ok := unique[key]; ok {
				continue
			}
			unique[key] = e
		}
	}
	var oracle []SyncEntry
	for _, e := range unique {
		oracle = append(oracle, e)
	}
	sort.Slice(oracle, func(i, j int) bool { return CompareSyncEntries(oracle[i], oracle[j]) < 0 })

	entriesFor := func(pred func(SyncEntry) bool) map[string][]SyncEntry {
		out := map[string][]SyncEntry{}
		for _, sid := range shardIDs {
			for _, e := range perShard[sid] {
				if pred(e) {
					out[sid] = append(out[sid], e)
				}
			}
		}
		return out
	}
	sourcesFor := func(input map[string][]SyncEntry) []SyncSource {
		var out []SyncSource
		for _, sid := range shardIDs {
			list := append([]SyncEntry(nil), input[sid]...)
			out = append(out, SyncSource{ShardID: sid, Next: func() (SyncEntry, error) {
				if len(list) == 0 {
					return SyncEntry{}, io.EOF
				}
				e := list[0]
				list = list[1:]
				return e, nil
			}})
		}
		return out
	}

	// Phase 1 (clock <= cutoff), then resume phase 2 from checkpoint.
	phase1 := entriesFor(func(e SyncEntry) bool { return e.ClusterTime.Time <= cutoffWall })
	phase2 := entriesFor(func(e SyncEntry) bool { return e.ClusterTime.Time > cutoffWall })

	scopeSeq := uint64(0)
	var emitted []string
	emittedSeq := []uint64{}
	groupTxnCount := map[string]int{}
	txnInGroup := map[string]int{}
	runMerge := func(sources []SyncSource, cp SyncCheckpoint) (SyncMergeResult, error) {
		return MergeSync(sources, cp, 4096, 16<<20, func(group []SyncEntry) error {
			txnsInGroup := map[string]bool{}
			for _, e := range group {
				scopeSeq++
				emittedSeq = append(emittedSeq, scopeSeq)
				emitted = append(emitted, string(e.Data))
				if e.TxnID != "" {
					txnsInGroup[e.TxnID] = true
				}
			}
			for tx := range txnsInGroup {
				groupTxnCount[tx]++
			}
			if len(group) > 0 {
				// Cross-shard atomic group changes are delivered contiguously in
				// one callback; entries of one TxnID never split across groups.
				seen := map[string]bool{}
				for _, e := range group {
					if e.TxnID == "" {
						continue
					}
					if txnsInGroup[e.TxnID] && !seen[e.TxnID] {
						seen[e.TxnID] = true
						txnInGroup[e.TxnID] += countTxnEntries(group, e.TxnID)
					}
				}
			}
			return nil
		})
	}

	cp := SyncCheckpoint{Sequences: map[string]uint64{}}
	res1, err := runMerge(sourcesFor(phase1), cp)
	if err != nil {
		t.Fatalf("seed %d phase1 merge: %v", seed, err)
	}
	if res1.ResyncReason != "" {
		t.Fatalf("seed %d phase1 resync: %s", seed, res1.ResyncReason)
	}
	res2, err := runMerge(sourcesFor(phase2), res1.Checkpoint)
	if err != nil {
		t.Fatalf("seed %d phase2 merge: %v", seed, err)
	}
	if res2.ResyncReason != "" {
		t.Fatalf("seed %d phase2 resync: %s", seed, res2.ResyncReason)
	}
	// Strictly increasing per-scope sequence stream.
	for i := 1; i < len(emittedSeq); i++ {
		if emittedSeq[i] <= emittedSeq[i-1] {
			t.Fatalf("seed %d scope seq not strictly increasing at %d: %d <= %d", seed, i, emittedSeq[i], emittedSeq[i-1])
		}
	}
	// Exact global order oracle (deduped duplicates).
	var want []string
	for _, e := range oracle {
		want = append(want, string(e.Data))
	}
	if len(emitted) != len(want) {
		t.Fatalf("seed %d emitted %d entries want %d", seed, len(emitted), len(want))
	}
	for i := range want {
		if emitted[i] != want[i] {
			t.Fatalf("seed %d order mismatch at %d: got %q want %q", seed, i, emitted[i], want[i])
		}
	}
	// Cross-shard transaction groups: each TxnID delivered in exactly one group
	// and all its entries contiguous.
	for tx, count := range txnInGroup {
		if count == 0 {
			continue
		}
		if groupTxnCount[tx] != 1 {
			t.Fatalf("seed %d txn %s split across %d groups", seed, tx, groupTxnCount[tx])
		}
		first, last := -1, -1
		for i, d := range emitted {
			if strings.HasPrefix(d, "txn:"+tx+":") {
				if first < 0 {
					first = i
				}
				last = i
			}
		}
		if first < 0 || last-first+1 != count {
			t.Fatalf("seed %d txn %s not contiguous: first=%d last=%d count=%d", seed, tx, first, last, count)
		}
	}
	// Checkpoint sequences/watermark track consumed entries.
	if len(perShard) > 0 {
		for _, sid := range shardIDs {
			var maxSeq uint64
			for _, e := range unique {
				if e.ShardID == sid && e.ClusterTime.Time <= cutoffWall && e.Seq > maxSeq {
					maxSeq = e.Seq
				}
			}
			if res1.Checkpoint.Sequences[sid] != maxSeq {
				t.Fatalf("seed %d phase1 checkpoint %s=%d want %d", seed, sid, res1.Checkpoint.Sequences[sid], maxSeq)
			}
			var finalSeq uint64
			for _, e := range unique {
				if e.ShardID == sid && e.Seq > finalSeq {
					finalSeq = e.Seq
				}
			}
			if res2.Checkpoint.Sequences[sid] != finalSeq {
				t.Fatalf("seed %d final checkpoint %s=%d want %d", seed, sid, res2.Checkpoint.Sequences[sid], finalSeq)
			}
		}
	}
	// Tombstone gap: compaction beyond a checkpoint signals resync and never emits.
	gapSources := sourcesFor(entriesFor(func(e SyncEntry) bool { return e.ClusterTime.Time > cutoffWall }))
	for i := range gapSources {
		gapSources[i].RetainedFrom = 1000
	}
	gapEmit := false
	gapRes, err := MergeSync(gapSources, res1.Checkpoint, 4096, 16<<20, func([]SyncEntry) error {
		gapEmit = true
		return nil
	})
	if err != nil {
		t.Fatalf("seed %d gap merge err: %v", seed, err)
	}
	if gapRes.ResyncReason != "tombstone_gap" || gapEmit {
		t.Fatalf("seed %d tombstone gap resync=%q emitted=%v", seed, gapRes.ResyncReason, gapEmit)
	}
	// Spool bounds enforced.
	overEmit := false
	_, err = MergeSync(sourcesFor(entriesFor(func(SyncEntry) bool { return true })), SyncCheckpoint{}, 4096, 100, func([]SyncEntry) error {
		overEmit = true
		return nil
	})
	if err == nil || !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("seed %d spool bound error = %v", seed, err)
	}
	if overEmit {
		t.Fatalf("seed %d spool bound still emitted", seed)
	}
}

func countTxnEntries(group []SyncEntry, txnID string) int {
	n := 0
	for _, e := range group {
		if e.TxnID == txnID {
			n++
		}
	}
	return n
}
