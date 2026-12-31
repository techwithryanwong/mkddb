package shard

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func newTestChunkManager(t *testing.T, shardIDs ...core.ShardID) (*ChunkManager, *MemoryConfigStore, *MemoryShardData) {
	t.Helper()
	store := NewMemoryConfigStore(ClusterConfig{})
	data := NewMemoryShardData()
	mgr, err := NewChunkManager(store, data)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range shardIDs {
		if err := mgr.AddShard(ShardInfo{ID: id, Host: fmt.Sprintf("shard%d:27017", id)}); err != nil {
			t.Fatalf("AddShard(%d): %v", id, err)
		}
	}
	return mgr, store, data
}

func chunkKey(s string) []byte { return []byte(s) }

func TestChunkSplitMergeAndAutoSplit(t *testing.T) {
	mgr, _, data := newTestChunkManager(t, 1, 2)
	if err := mgr.CreateCollection("db.c", 1); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	ch, err := mgr.Lookup("db.c", chunkKey("a"))
	if err != nil || ch.Shard != 1 || ch.Epoch == 0 || ch.Min != nil || ch.Max != nil {
		t.Fatalf("initial chunk = %+v err=%v", ch, err)
	}
	if err := mgr.CreateCollection("db.c", 1); err == nil {
		t.Fatal("duplicate collection should fail")
	}
	// Split validation.
	if err := mgr.SplitChunk("db.c", ch, nil); err == nil {
		t.Fatal("nil split key should fail")
	}
	// Valid split at "m".
	if err := mgr.SplitChunk("db.c", ch, chunkKey("m")); err != nil {
		t.Fatalf("Split: %v", err)
	}
	left, err := mgr.Lookup("db.c", chunkKey("a"))
	if err != nil || left.Shard != 1 || !bytes.Equal(left.Min, nil) || !bytes.Equal(left.Max, chunkKey("m")) || left.Epoch != ch.Epoch+1 {
		t.Fatalf("left = %+v err=%v", left, err)
	}
	right, err := mgr.Lookup("db.c", chunkKey("z"))
	if err != nil || right.Shard != 1 || !bytes.Equal(right.Min, chunkKey("m")) || right.Max != nil || right.Epoch != ch.Epoch+1 {
		t.Fatalf("right = %+v err=%v", right, err)
	}
	// Stale epoch split rejected with stale config.
	if err := mgr.SplitChunk("db.c", ch, chunkKey("x")); !IsStaleConfig(err) {
		t.Fatalf("stale split err = %v", err)
	}
	// Out of range split rejected.
	if err := mgr.SplitChunk("db.c", left, chunkKey("z")); err == nil {
		t.Fatal("out-of-range split should fail")
	}
	// Missing chunk.
	if err := mgr.SplitChunk("db.c", Chunk{Namespace: "db.c", Min: chunkKey("nope"), Max: chunkKey("zzz")}, chunkKey("o")); !IsChunkNotFound(err) {
		t.Fatalf("missing chunk err = %v", err)
	}
	// Merge requires adjacent chunks.
	mergedLeft := right
	if err := mgr.Merge("db.c", left, mergedLeft); err != nil {
		t.Fatalf("Merge: %v", err)
	}
	all, err := mgr.Lookup("db.c", chunkKey("zzz"))
	if err != nil || all.Min != nil || all.Max != nil || all.Epoch <= left.Epoch {
		t.Fatalf("merged chunk = %+v err=%v", all, err)
	}
	if err := mgr.Merge("db.c", left, right); err == nil {
		t.Fatal("merging stale chunks after merge should fail")
	}

	// AutoSplit on size threshold with sampled split points.
	if err := mgr.CreateCollection("db.big", 1); err != nil {
		t.Fatal(err)
	}
	big, _ := mgr.Lookup("db.big", nil)
	val := bytes.Repeat([]byte("x"), 100)
	for _, k := range []string{"a", "b", "c", "d"} {
		if _, err := mgr.Write("db.big", chunkKey(k), big.Epoch, append([]byte(k), val...), false); err != nil {
			t.Fatal(err)
		}
	}
	threshold := int64(150)
	out, err := mgr.MaybeSplit("db.big", big, [][]byte{chunkKey("b"), chunkKey("c")}, threshold)
	if err != nil {
		t.Fatalf("MaybeSplit: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("MaybeSplit chunks = %+v", out)
	}
	// Median sample \"c\" is the split point.
	leftBig, _ := mgr.Lookup("db.big", chunkKey("b"))
	rightBig, _ := mgr.Lookup("db.big", chunkKey("c"))
	if !bytes.Equal(leftBig.Max, chunkKey("c")) || !bytes.Equal(rightBig.Min, chunkKey("c")) {
		t.Fatalf("split point mismatch left=%+v right=%+v", leftBig, rightBig)
	}
	// Under threshold does not split.
	again, err := mgr.MaybeSplit("db.big", leftBig, nil, 1<<20)
	if err != nil || len(again) != 1 {
		t.Fatalf("MaybeSplit under threshold = %+v err=%v", again, err)
	}
	// No samples uses computed midpoint.
	mid, err := midpointBytes(chunkKey("a"), chunkKey("z"))
	if err != nil || bytes.Compare(mid, chunkKey("a")) <= 0 || bytes.Compare(mid, chunkKey("z")) >= 0 {
		t.Fatalf("midpoint = %q err=%v", mid, err)
	}
	// Collection chunk metadata rejects gaps/overlaps.
	badChunks := []Chunk{
		{Min: nil, Max: chunkKey("m"), Shard: 1},
		{Min: chunkKey("n"), Max: nil, Shard: 1},
	}
	if err := mgr.CreateCollectionChunks("db.bad", badChunks); err == nil {
		t.Fatal("expected coverage gap rejection")
	}
	if err := mgr.CreateCollectionChunks("db.bad2", []Chunk{{Min: nil, Max: nil, Shard: 99}}); err == nil {
		t.Fatal("expected unknown shard rejection")
	}
	// Metrics reflect split/merge counters.
	mt := mgr.Metrics()
	if mt.Splits < 2 || mt.Merges < 1 {
		t.Fatalf("metrics = %+v", mt)
	}
	_ = data
}

func TestChunkMigrationEpochStaleAndWrites(t *testing.T) {
	mgr, _, data := newTestChunkManager(t, 1, 2)
	if err := mgr.CreateCollection("db.t", 1); err != nil {
		t.Fatal(err)
	}
	ch, _ := mgr.Lookup("db.t", nil)
	ref := map[string]string{}
	writeRef := func(key, val string) {
		ref[key] = val
		if _, err := mgr.Write("db.t", chunkKey(key), ch.Epoch, []byte(val), false); err != nil {
			t.Fatalf("write %s: %v", key, err)
		}
	}
	for i := 0; i < 5; i++ {
		writeRef(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
	// Start migration to shard 2.
	jobID, err := mgr.StartMigration("db.t", ch, 2)
	if err != nil {
		t.Fatalf("StartMigration: %v", err)
	}
	if pending, _ := mgr.PendingMigrations(); len(pending) != 1 || pending[0].Phase != MigrationSnapshot {
		t.Fatalf("pending = %+v", pending)
	}
	// Another migration for the same collection is rejected.
	if _, err := mgr.StartMigration("db.t", ch, 2); err == nil {
		t.Fatal("concurrent collection migration should be rejected")
	}
	if err := mgr.AdvanceMigration(jobID); err != nil { // snapshot -> catchup
		t.Fatalf("advance snapshot: %v", err)
	}
	// Write during catch-up goes to the donor and is captured by change log.
	writeRef("k5", "v5")
	if err := mgr.AdvanceMigration(jobID); err != nil { // catch-up applies k5, stays catchup
		t.Fatalf("advance catchup 1: %v", err)
	}
	if err := mgr.AdvanceMigration(jobID); err != nil { // no changes -> cutover phase
		t.Fatalf("advance catchup 2: %v", err)
	}
	if err := mgr.AdvanceMigration(jobID); err != nil { // cutover: metadata ownership -> shard 2, epoch+1
		t.Fatalf("advance cutover: %v", err)
	}
	// Old epoch writes are rejected with StaleConfig; router retry uses new epoch.
	if _, err := mgr.Write("db.t", chunkKey("stale"), ch.Epoch, []byte("bad"), false); !IsStaleConfig(err) {
		t.Fatalf("stale epoch write err = %v", err)
	}
	newCh, err := mgr.Lookup("db.t", chunkKey("k0"))
	if err != nil || newCh.Shard != 2 || newCh.Epoch != ch.Epoch+1 {
		t.Fatalf("new owner = %+v err=%v", newCh, err)
	}
	ref["k6"] = "v6"
	if _, err := mgr.Write("db.t", chunkKey("k6"), newCh.Epoch, []byte("v6"), false); err != nil {
		t.Fatalf("write after cutover: %v", err)
	}
	// Finish cleanup phase: donor range deleted and job removed.
	if err := mgr.AdvanceMigration(jobID); err != nil {
		t.Fatalf("advance cleanup: %v", err)
	}
	if pending, _ := mgr.PendingMigrations(); len(pending) != 0 {
		t.Fatalf("migration not removed: %+v", pending)
	}
	if recs := data.Scan(1, "db.t", nil, nil); len(recs) != 0 {
		t.Fatalf("donor still has records after cutover: %d", len(recs))
	}
	// Data on shard 2 equals the single-shard reference.
	recs, err := mgr.CollectionRecords("db.t")
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != len(ref) {
		t.Fatalf("migrated record count = %d want %d", len(recs), len(ref))
	}
	for _, r := range recs {
		if want, ok := ref[string(r.Key)]; !ok || string(r.Value) != want {
			t.Fatalf("record %q=%q want %q", r.Key, r.Value, want)
		}
	}
	mt := mgr.Metrics()
	if mt.MigrationsStarted != 1 || mt.MigrationsCompleted != 1 || mt.ActiveMigrations != 0 {
		t.Fatalf("metrics = %+v", mt)
	}

	// Migration validation: draining target and unknown shard rejected.
	if err := mgr.DrainShard(2); err != nil {
		t.Fatal(err)
	}
	if err := mgr.CreateCollection("db.drain", 1); err != nil {
		t.Fatal(err)
	}
	drainCh, _ := mgr.Lookup("db.drain", nil)
	if _, err := mgr.StartMigration("db.drain", drainCh, 2); err == nil {
		t.Fatal("migration to draining shard should fail")
	}
	if _, err := mgr.StartMigration("db.drain", drainCh, 99); err == nil {
		t.Fatal("migration to unknown shard should fail")
	}
	cur, _ := mgr.Lookup("db.t", chunkKey("k0"))
	// Migrate convenience + merge split chunks reference correctness.
	if err := mgr.SplitChunk("db.t", cur, chunkKey("k3")); err != nil {
		t.Fatalf("split before migrate: %v", err)
	}
	leftAfter, _ := mgr.Lookup("db.t", chunkKey("k0"))
	// shard2 was set draining; reactivate it.
	if err := mgr.ActivateShard(2); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Migrate("db.t", leftAfter, 1); err != nil {
		t.Fatalf("Migrate split chunk: %v", err)
	}
	recs, err = mgr.CollectionRecords("db.t")
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != len(ref) {
		t.Fatalf("after split/migrate record count = %d want %d", len(recs), len(ref))
	}
	// Stale metadata split rejected after cutover epoch bump.
	if err := mgr.SplitChunk("db.t", leftAfter, chunkKey("k1")); !IsStaleConfig(err) && !IsChunkNotFound(err) {
		t.Fatalf("stale split after migration err = %v", err)
	}
}

func TestChunkMigrationCrashResumeAtEachPhase(t *testing.T) {
	// Simulate crashes by creating a fresh ChunkManager over the same
	// persisted store/data after each phase.
	mgr, store, data := newTestChunkManager(t, 1, 2)
	if err := mgr.CreateCollection("db.crash", 1); err != nil {
		t.Fatal(err)
	}
	ch, _ := mgr.Lookup("db.crash", nil)
	for i := 0; i < 3; i++ {
		if _, err := mgr.Write("db.crash", chunkKey(fmt.Sprintf("a%d", i)), ch.Epoch, []byte("val"), false); err != nil {
			t.Fatal(err)
		}
	}
	jobID, err := mgr.StartMigration("db.crash", ch, 2)
	if err != nil {
		t.Fatal(err)
	}
	// Crash right after start (phase snapshot persisted) -> resume from new manager.
	mgr2, err := NewChunkManager(store, data)
	if err != nil {
		t.Fatal(err)
	}
	pending, _ := mgr2.PendingMigrations()
	if len(pending) != 1 || pending[0].Phase != MigrationSnapshot {
		t.Fatalf("persisted pending = %+v", pending)
	}
	if err := mgr2.AdvanceMigration(jobID); err != nil { // snapshot done, phase catchup
		t.Fatal(err)
	}
	// Write while "crashed"; new coordinator resumes catch-up.
	cur, _ := mgr2.Lookup("db.crash", chunkKey("x"))
	if _, err := mgr2.Write("db.crash", chunkKey("b0"), cur.Epoch, []byte("during"), false); err != nil {
		t.Fatal(err)
	}
	mgr3, _ := NewChunkManager(store, data)
	if err := mgr3.ResumeMigration(jobID); err != nil {
		t.Fatalf("resume after snapshot crash: %v", err)
	}
	if pending, _ := mgr3.PendingMigrations(); len(pending) != 0 {
		t.Fatalf("pending after resume = %+v", pending)
	}
	recs, err := mgr3.CollectionRecords("db.crash")
	if err != nil || len(recs) != 4 {
		t.Fatalf("records after resume = %d err=%v", len(recs), err)
	}
	foundB0 := false
	for _, r := range recs {
		if string(r.Key) == "b0" && string(r.Value) == "during" {
			foundB0 = true
		}
	}
	if !foundB0 {
		t.Fatalf("write during crash catch-up lost")
	}

	// Crash after cutover (phase cleanup persisted) -> new manager resumes cleanup.
	if err := mgr3.CreateCollection("db.crash2", 1); err != nil {
		t.Fatal(err)
	}
	ch2, _ := mgr3.Lookup("db.crash2", nil)
	if _, err := mgr3.Write("db.crash2", chunkKey("z"), ch2.Epoch, []byte("zz"), false); err != nil {
		t.Fatal(err)
	}
	job2, err := mgr3.StartMigration("db.crash2", ch2, 2)
	if err != nil {
		t.Fatal(err)
	}
	mgr3.Now = nil
	for step := 0; step < 20; step++ {
		pending, _ := mgr3.PendingMigrations()
		if len(pending) == 0 {
			break
		}
		if pending[0].Phase == MigrationCleanup {
			break
		}
		if err := mgr3.AdvanceMigration(job2); err != nil {
			t.Fatal(err)
		}
	}
	pending, _ = mgr3.PendingMigrations()
	if len(pending) != 1 || pending[0].Phase != MigrationCleanup {
		t.Fatalf("expected cleanup phase before crash, got %+v", pending)
	}
	mgr4, _ := NewChunkManager(store, data)
	if err := mgr4.ResumeMigration(job2); err != nil {
		t.Fatalf("resume cleanup: %v", err)
	}
	if pending, _ := mgr4.PendingMigrations(); len(pending) != 0 {
		t.Fatalf("pending after cleanup resume = %+v", pending)
	}
	if recs := data.Scan(1, "db.crash2", nil, nil); len(recs) != 0 {
		t.Fatalf("donor not cleaned after resumed cleanup: %d", len(recs))
	}
	if r, ok := data.Get(2, "db.crash2", chunkKey("z")); !ok || string(r.Value) != "zz" {
		t.Fatalf("target missing record after cleanup resume: %+v ok=%v", r, ok)
	}

	// Multiple pending migrations across collections resumed together.
	for i := 0; i < 2; i++ {
		ns := fmt.Sprintf("db.multi%d", i)
		if err := mgr4.CreateCollection(ns, 1); err != nil {
			t.Fatal(err)
		}
		c, _ := mgr4.Lookup(ns, nil)
		if _, err := mgr4.Write(ns, chunkKey("k"), c.Epoch, []byte(ns), false); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr4.StartMigration(ns, c, 2); err != nil {
			t.Fatal(err)
		}
	}
	ids, err := mgr4.ResumeMigrations()
	if err != nil || len(ids) != 2 {
		t.Fatalf("ResumeMigrations ids=%v err=%v", ids, err)
	}
	if pending, _ := mgr4.PendingMigrations(); len(pending) != 0 {
		t.Fatalf("pending after ResumeMigrations = %+v", pending)
	}
}

func TestChunkBalancerConvergesThrottleDrainingZones(t *testing.T) {
	mgr, _, _ := newTestChunkManager(t, 1, 2, 3)
	// Six chunks, all initially on shard 1.
	chunks := []Chunk{
		{Min: nil, Max: chunkKey("b"), Shard: 1},
		{Min: chunkKey("b"), Max: chunkKey("c"), Shard: 1},
		{Min: chunkKey("c"), Max: chunkKey("d"), Shard: 1},
		{Min: chunkKey("d"), Max: chunkKey("e"), Shard: 1},
		{Min: chunkKey("e"), Max: chunkKey("f"), Shard: 1},
		{Min: chunkKey("f"), Max: nil, Shard: 1},
	}
	if err := mgr.CreateCollectionChunks("db.items", chunks); err != nil {
		t.Fatal(err)
	}
	for i, key := range []string{"a", "b", "c", "d", "e", "f", "z"} {
		if _, err := mgr.Write("db.items", chunkKey(key), 0, []byte(fmt.Sprintf("v%d", i)), false); err != nil {
			t.Fatal(err)
		}
	}
	// Throttle: MaxMoves=1 performs one move.
	rep, err := mgr.Balance(BalanceOptions{Threshold: 0, MaxMoves: 1})
	if err != nil {
		t.Fatalf("Balance throttle: %v", err)
	}
	if len(rep.Moves) != 1 || rep.SkewBefore != 6 || rep.SkewAfter >= rep.SkewBefore {
		t.Fatalf("throttled balance report = %+v", rep)
	}
	// Full convergence to equal chunk counts within threshold.
	rep, err = mgr.Balance(BalanceOptions{Threshold: 1, MaxMoves: 20})
	if err != nil {
		t.Fatalf("Balance: %v", err)
	}
	for id, n := range rep.ChunksPerShardAfter {
		if n != 2 {
			t.Fatalf("shard %d chunks=%d after balance (all=%v)", id, n, rep.ChunksPerShardAfter)
		}
	}
	if rep.SkewAfter > 1 {
		t.Fatalf("skew after = %d", rep.SkewAfter)
	}
	// Data remains complete and correct after balancing.
	recs, err := mgr.CollectionRecords("db.items")
	if err != nil || len(recs) != 7 {
		t.Fatalf("records after balance = %d err=%v", len(recs), err)
	}
	// Draining shard 2 moves its chunks elsewhere and allows removal.
	if err := mgr.DrainShard(2); err != nil {
		t.Fatal(err)
	}
	rep, err = mgr.Balance(BalanceOptions{Threshold: 0, MaxMoves: 10})
	if err != nil {
		t.Fatal(err)
	}
	if rep.ChunksPerShardAfter[2] != 0 {
		t.Fatalf("draining shard still owns chunks: %v", rep.ChunksPerShardAfter)
	}
	if err := mgr.RemoveShard(2); err != nil {
		t.Fatalf("RemoveShard: %v", err)
	}
	if mt := mgr.Metrics(); mt.BalanceRuns == 0 || mt.ChunksBalanced == 0 || mt.MigrationsCompleted == 0 {
		t.Fatalf("metrics = %+v", mt)
	}

	// Zone-aware balancing: chunks move only to shard tags allowed by zones.
	storeZ := NewMemoryConfigStore(ClusterConfig{})
	dataZ := NewMemoryShardData()
	mz, _ := NewChunkManager(storeZ, dataZ)
	if err := mz.AddShard(ShardInfo{ID: 1, Host: "east", Tags: []string{"east"}}); err != nil {
		t.Fatal(err)
	}
	if err := mz.AddShard(ShardInfo{ID: 2, Host: "west", Tags: []string{"west"}}); err != nil {
		t.Fatal(err)
	}
	zchunks := []Chunk{
		{Min: nil, Max: chunkKey("m"), Shard: 1},
		{Min: chunkKey("m"), Max: nil, Shard: 1},
	}
	if err := mz.CreateCollectionChunks("db.z", zchunks); err != nil {
		t.Fatal(err)
	}
	zones := []Zone{
		{Name: "east", ShardTags: []string{"east"}, Ranges: []ZoneRange{{Min: nil, Max: chunkKey("m")}}},
		{Name: "west", ShardTags: []string{"west"}, Ranges: []ZoneRange{{Min: chunkKey("m"), Max: nil}}},
	}
	repZ, err := mz.Balance(BalanceOptions{Threshold: 0, MaxMoves: 10, Zones: zones})
	if err != nil {
		t.Fatalf("zone balance: %v", err)
	}
	if len(repZ.Moves) != 1 || repZ.Moves[0].To != 2 || bytes.Compare(repZ.Moves[0].Chunk.Min, chunkKey("m")) != 0 {
		t.Fatalf("zone moves = %+v", repZ.Moves)
	}
	if repZ.ChunksPerShardAfter[1] != 1 || repZ.ChunksPerShardAfter[2] != 1 {
		t.Fatalf("zone counts = %v", repZ.ChunksPerShardAfter)
	}
}

func TestChunkConcurrentConfigCASAndWritesRace(t *testing.T) {
	mgr, _, _ := newTestChunkManager(t)
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := 1; i <= 3; i++ {
		wg.Add(1)
		go func(id core.ShardID) {
			defer wg.Done()
			if err := mgr.AddShard(ShardInfo{ID: id, Host: fmt.Sprintf("s%d", id)}); err != nil {
				errCh <- err
			}
		}(core.ShardID(i))
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent AddShard failed: %v", err)
	}
	if err := mgr.CreateCollection("db.race", 1); err != nil {
		t.Fatal(err)
	}
	ch, _ := mgr.Lookup("db.race", nil)
	// Concurrent writes + lookups on the same chunk under -race.
	var wwg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wwg.Add(1)
		go func(n int) {
			defer wwg.Done()
			for i := 0; i < 20; i++ {
				key := chunkKey(fmt.Sprintf("k-%d-%d", n, i))
				cur, err := mgr.Lookup("db.race", key)
				if err != nil {
					errCh <- err
					return
				}
				if _, err := mgr.Write("db.race", key, cur.Epoch, []byte("v"), false); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}
	wwg.Wait()
	if ch.Shard != 1 {
		t.Fatalf("chunk shard changed unexpectedly")
	}
	recs, err := mgr.CollectionRecords("db.race")
	if err != nil || len(recs) != 160 {
		t.Fatalf("concurrent written records = %d err=%v", len(recs), err)
	}
}
