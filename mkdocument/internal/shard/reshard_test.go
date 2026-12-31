package shard

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func reshardDoc(id string, a, b int) core.Document {
	return core.Document{
		{Key: "_id", Value: core.Value{Kind: core.KindString, Str: id}},
		{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: int32(a)}},
		{Key: "b", Value: core.Value{Kind: core.KindInt32, Int32: int32(b)}},
	}
}

func reshardDocID(t *testing.T, doc core.Document) string {
	t.Helper()
	for _, f := range doc {
		if f.Key == "_id" && f.Value.Kind == core.KindString {
			return f.Value.Str
		}
	}
	t.Fatalf("document has no string _id: %+v", doc)
	return ""
}

func reshardIndexKey(t *testing.T, spec ShardKeySpec, doc core.Document) []byte {
	t.Helper()
	k, err := extractShardKey(spec, doc)
	if err != nil {
		t.Fatalf("extractShardKey: %v", err)
	}
	return k
}

type reshardTestEnv struct {
	store *MemoryConfigStore
	data  *MemoryShardData
	coord *ReshardCoordinator
	ns    string
}

func newReshardTestEnv(t *testing.T, shards ...core.ShardID) *reshardTestEnv {
	t.Helper()
	if len(shards) == 0 {
		shards = []core.ShardID{1, 2, 3}
	}
	infos := make(map[core.ShardID]ShardInfo, len(shards))
	for _, id := range shards {
		infos[id] = ShardInfo{ID: id, Host: fmt.Sprintf("shard%d:27017", id)}
	}
	store := NewMemoryConfigStore(ClusterConfig{Shards: infos})
	data := NewMemoryShardData()
	mgr, err := NewChunkManager(store, data)
	if err != nil {
		t.Fatal(err)
	}
	ns := "app.docs"
	if err := mgr.CreateCollection(ns, shards[0]); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	coord, err := NewReshardCoordinator(store, data, ns)
	if err != nil {
		t.Fatal(err)
	}
	if err := coord.SetShardKey(ShardKeySpec{Fields: []string{"a"}, Strategy: ShardRange}); err != nil {
		t.Fatalf("SetShardKey: %v", err)
	}
	return &reshardTestEnv{store: store, data: data, coord: coord, ns: ns}
}

func (e *reshardTestEnv) putRef(t *testing.T, ref map[string]core.Document, doc core.Document) {
	t.Helper()
	if err := e.coord.Put(context.Background(), doc); err != nil {
		t.Fatalf("Put %v: %v", doc, err)
	}
	ref[reshardDocID(t, doc)] = doc.Clone()
}

func (e *reshardTestEnv) seed(t *testing.T, ref map[string]core.Document, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("d%03d", i)
		e.putRef(t, ref, reshardDoc(id, i, (i*7)%50))
	}
}

func (e *reshardTestEnv) newCoord() *ReshardCoordinator {
	c, err := NewReshardCoordinator(e.store, e.data, e.ns)
	if err != nil {
		panic(err)
	}
	return c
}

func (e *reshardTestEnv) scanMap(t *testing.T) map[string]core.Document {
	t.Helper()
	docs, err := e.coord.Scan(context.Background())
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	out := make(map[string]core.Document, len(docs))
	for _, d := range docs {
		if _, dup := out[reshardDocID(t, d)]; dup {
			t.Fatalf("duplicate live document in final state: %v", reshardDocID(t, d))
		}
		out[reshardDocID(t, d)] = d
	}
	return out
}

func assertDocsEqual(t *testing.T, got, want map[string]core.Document) {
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
		t.Fatalf("document count got=%d want=%d extra=%v missing=%v", len(got), len(want), extra, missing)
	}
	for id, w := range want {
		g, ok := got[id]
		if !ok {
			t.Fatalf("missing document %q", id)
		}
		if !reflect.DeepEqual(g, w) {
			t.Fatalf("document %q mismatch:\n got=%v\nwant=%v", id, g, w)
		}
	}
}

func reshardNewSpec() ReshardSpec {
	return ReshardSpec{
		Collection:   "app.docs",
		NewKey:       ShardKeySpec{Fields: []string{"b"}, Strategy: ShardRange},
		TargetShards: []core.ShardID{2, 3, 1},
	}
}

func expectState(t *testing.T, st, want ReshardState, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("advance to %s: %v", want, err)
	}
	if st != want {
		t.Fatalf("state = %s, want %s", st, want)
	}
}

func TestReshardPhaseSequenceAndFinalLayout(t *testing.T) {
	env := newReshardTestEnv(t)
	ref := map[string]core.Document{}
	env.seed(t, ref, 40)

	job, err := env.coord.StartReshard(reshardNewSpec())
	if err != nil {
		t.Fatal(err)
	}
	if job.State != ReshardDualWrite {
		t.Fatalf("initial state = %s", job.State)
	}
	if len(job.NewChunks) < 2 {
		t.Fatalf("expected auto chunks across target shards, got %+v", job.NewChunks)
	}
	if job.ReshardEpoch <= 1 {
		t.Fatalf("reshard epoch = %d", job.ReshardEpoch)
	}
	// A second start while active is rejected.
	if _, err := env.coord.StartReshard(reshardNewSpec()); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("duplicate start err = %v", err)
	}
	// Dual writes after start are readable from old routing and staged.
	extra := reshardDoc("extra", 100, 12)
	env.putRef(t, ref, extra)

	st, err := job.Step()
	expectState(t, st, ReshardBackfill, err)
	st, err = job.Step()
	expectState(t, st, ReshardCatchUp, err)
	// A write during catch-up/backfill window must be captured.
	env.putRef(t, ref, reshardDoc("midcatchup", 200, 44))
	st, err = job.Step()
	expectState(t, st, ReshardCutover, err)
	st, err = job.Step()
	expectState(t, st, ReshardCutover, err)
	st, err = job.Step()
	expectState(t, st, ReshardComplete, err)

	got := env.scanMap(t)
	assertDocsEqual(t, got, ref)
	cur, err := env.coord.CurrentJob()
	if err != nil || cur != nil {
		t.Fatalf("CurrentJob after completion = %+v err=%v", cur, err)
	}
	// Collection metadata now carries the new layout and shard key, epoch bumped.
	cfg, _ := env.store.Load()
	coll := cfg.Collections[env.ns]
	if coll.ShardKey.Fields[0] != "b" || coll.Epoch != job.ReshardEpoch {
		t.Fatalf("collection metadata after cutover = %+v", coll)
	}
	// No staging data and no old-layout duplicate records remain on any shard.
	for _, sh := range []core.ShardID{1, 2, 3} {
		if recs := env.data.Scan(sh, job.StagingNamespace, nil, nil); len(recs) != 0 {
			t.Fatalf("staging data left on shard %d: %d", sh, len(recs))
		}
	}
	live := env.data.AllLive(env.ns)
	if len(live) != len(ref) {
		t.Fatalf("live records across shards = %d, want %d", len(live), len(ref))
	}
	// Every live record sits on its new owner shard.
	newKey := ShardKeySpec{Fields: []string{"b"}, Strategy: ShardRange}
	for _, sh := range []core.ShardID{1, 2, 3} {
		for _, rec := range env.data.Scan(sh, env.ns, nil, nil) {
			doc, err := decodeRecordDoc(rec)
			if err != nil {
				t.Fatal(err)
			}
			key := reshardIndexKey(t, newKey, doc)
			owner, err := routeChunks(coll.Chunks, key)
			if err != nil {
				t.Fatal(err)
			}
			if owner != sh {
				t.Fatalf("record %s on shard %d but owned by %d", rec.Key, sh, owner)
			}
		}
	}
	m := env.coord.Metrics()
	if m.JobsStarted != 1 || m.JobsCompleted != 1 || m.RecordsCopied == 0 {
		t.Fatalf("metrics = %+v", m)
	}
}

func decodeRecordDoc(rec ShardRecord) (core.Document, error) {
	return codec.DecodeBSON(rec.Value)
}

func TestReshardUnderConcurrentLoadMatchesReference(t *testing.T) {
	env := newReshardTestEnv(t)
	ref := map[string]core.Document{}
	env.seed(t, ref, 80)
	var refMu sync.Mutex
	var stopWrites sync.WaitGroup
	stopCh := make(chan struct{})
	errCh := make(chan error, 32)

	worker := func(seed int64, base int) {
		defer stopWrites.Done()
		rng := rand.New(rand.NewSource(seed))
		for iteration := 0; iteration < 120; iteration++ {
			select {
			case <-stopCh:
				return
			default:
			}
			id := fmt.Sprintf("d%03d", base+rng.Intn(80))
			switch rng.Intn(10) {
			case 0, 1:
				refMu.Lock()
				err := env.coord.Delete(context.Background(), core.Value{Kind: core.KindString, Str: id})
				if err == nil {
					delete(ref, id)
				}
				refMu.Unlock()
				if err != nil {
					errCh <- err
					return
				}
			case 2, 3:
				if _, _, err := env.coord.Get(context.Background(), core.Value{Kind: core.KindString, Str: id}); err != nil {
					errCh <- err
					return
				}
			default:
				doc := reshardDoc(id, rng.Intn(100), rng.Intn(100))
				refMu.Lock()
				err := env.coord.Put(context.Background(), doc)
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

	if _, err := env.coord.StartReshard(reshardNewSpec()); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		stopWrites.Add(1)
		go worker(int64(i+1), 0)
	}
	// Drive phases concurrently with the writers.
	st := ReshardDualWrite
	for step := 0; step < 200 && st != ReshardComplete; step++ {
		next, err := env.coord.Advance()
		if err != nil {
			t.Fatalf("Advance at %s: %v", st, err)
		}
		st = next
		if st == ReshardCutover || st == ReshardCatchUp || st == ReshardBackfill {
			time.Sleep(time.Millisecond)
		}
	}
	if st != ReshardComplete {
		t.Fatalf("reshard did not complete, final state %s", st)
	}
	close(stopCh)
	stopWrites.Wait()
	select {
	case err := <-errCh:
		t.Fatalf("worker error: %v", err)
	default:
	}
	got := env.scanMap(t)
	refMu.Lock()
	want := make(map[string]core.Document, len(ref))
	for id, d := range ref {
		want[id] = d.Clone()
	}
	refMu.Unlock()
	assertDocsEqual(t, got, want)
	// Also verify every Get matches the reference.
	for id, d := range want {
		row, ok, err := env.coord.Get(context.Background(), core.Value{Kind: core.KindString, Str: id})
		if err != nil || !ok {
			t.Fatalf("Get(%s) ok=%v err=%v", id, ok, err)
		}
		if !reflect.DeepEqual(row, d) {
			t.Fatalf("Get(%s) = %v want %v", id, row, d)
		}
	}
}

func TestReshardCrashResumeAtEachState(t *testing.T) {
	cases := []struct {
		name       string
		advances   int
		wantBefore ReshardState
	}{
		{"after_start_dual_write", 0, ReshardDualWrite},
		{"after_snapshot_backfill", 1, ReshardBackfill},
		{"after_backfill_catchup", 2, ReshardCatchUp},
		{"after_catchup_cutover_pending", 3, ReshardCutover},
		{"after_cutover_commit_cleanup_pending", 4, ReshardCutover},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newReshardTestEnv(t)
			ref := map[string]core.Document{}
			env.seed(t, ref, 30)
			if _, err := env.coord.StartReshard(reshardNewSpec()); err != nil {
				t.Fatal(err)
			}
			var st ReshardState
			for i := 0; i < tc.advances; i++ {
				next, err := env.coord.Advance()
				if err != nil {
					t.Fatalf("advance %d: %v", i+1, err)
				}
				st = next
			}
			if tc.advances > 0 && st != tc.wantBefore {
				t.Fatalf("state after %d advances = %s, want %s", tc.advances, st, tc.wantBefore)
			}
			// Crash: construct a fresh coordinator over the same persisted
			// store/data and issue writes while "down".
			fresh := env.newCoord()
			if tc.advances < 4 {
				// Still in dual-write window: writes via the fresh coordinator
				// must survive the crash and resume.
				during := reshardDoc("during-crash", 777, 22)
				if err := fresh.Put(context.Background(), during); err != nil {
					t.Fatalf("Put during crash: %v", err)
				}
				ref["during-crash"] = during
			}
			cur, err := fresh.CurrentJob()
			if err != nil || cur == nil {
				t.Fatalf("persisted job missing after crash: %+v err=%v", cur, err)
			}
			finalState, err := fresh.Resume()
			if err != nil {
				t.Fatalf("Resume: %v", err)
			}
			if finalState != ReshardComplete {
				t.Fatalf("Resume final state = %s", finalState)
			}
			got := env.scanMap(t)
			assertDocsEqual(t, got, ref)
			if cur, _ := fresh.CurrentJob(); cur != nil {
				t.Fatalf("job still present after resume: %+v", cur)
			}
			live := env.data.AllLive(env.ns)
			if len(live) != len(ref) {
				t.Fatalf("live records = %d want %d", len(live), len(ref))
			}
		})
	}
}

func TestReshardRollbackBeforeCutoverAndAfterCommitRejected(t *testing.T) {
	env := newReshardTestEnv(t)
	ref := map[string]core.Document{}
	env.seed(t, ref, 25)
	job, err := env.coord.StartReshard(reshardNewSpec())
	if err != nil {
		t.Fatal(err)
	}
	// Dual writes plus a progress step into catch-up.
	env.putRef(t, ref, reshardDoc("dual", 42, 17))
	if _, err := job.Step(); err != nil {
		t.Fatal(err)
	}
	if _, err := job.Step(); err != nil {
		t.Fatal(err)
	}
	// Inject a failure during cutover before commit.
	env.coord.FailureHook = func(phase ReshardState) error {
		if phase == ReshardCutover {
			return core.Newf(core.KindIO, "injected cutover failure")
		}
		return nil
	}
	// Next advance transitions catch-up -> cutover metadata state; the
	// following advance executes the cutover phase and hits the injected error.
	if st, err := env.coord.Advance(); err != nil || st != ReshardCutover {
		t.Fatalf("advance to cutover state: st=%s err=%v", st, err)
	}
	if _, err = env.coord.Advance(); err == nil {
		t.Fatal("expected injected cutover failure")
	}
	if err := env.coord.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if cur, _ := env.coord.CurrentJob(); cur != nil {
		t.Fatalf("job still active after rollback: %+v", cur)
	}
	// Staging space was discarded on every target shard.
	for _, sh := range []core.ShardID{1, 2, 3} {
		if recs := env.data.Scan(sh, job.StagingNamespace, nil, nil); len(recs) != 0 {
			t.Fatalf("staging data survived rollback on shard %d: %d", sh, len(recs))
		}
	}
	// Old routing still serves the reference state and accepts new writes.
	got := env.scanMap(t)
	assertDocsEqual(t, got, ref)
	afterRollback := reshardDoc("after-rollback", 99, 9)
	env.putRef(t, ref, afterRollback)
	got = env.scanMap(t)
	assertDocsEqual(t, got, ref)
	if m := env.coord.Metrics(); m.Rollbacks != 1 {
		t.Fatalf("rollbacks metric = %d", m.Rollbacks)
	}

	// A fresh reshard can start and commit; rollback after cutover commit is rejected.
	env.coord.FailureHook = nil
	job2, err := env.coord.StartReshard(reshardNewSpec())
	if err != nil {
		t.Fatalf("restart reshard after rollback: %v", err)
	}
	for i := 0; i < 4; i++ {
		if _, err := job2.Step(); err != nil {
			t.Fatalf("step %d: %v", i+1, err)
		}
	}
	cur, err := env.coord.CurrentJob()
	if err != nil || cur == nil || !cur.Committed {
		t.Fatalf("expected committed reshard job, got %+v err=%v", cur, err)
	}
	if err := env.coord.Rollback(); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("rollback after commit err = %v, want conflict", err)
	}
	if _, err := env.coord.Resume(); err != nil {
		t.Fatalf("resume cleanup and finish: %v", err)
	}
	got = env.scanMap(t)
	assertDocsEqual(t, got, ref)
}

func TestReshardValidationAndExplicitChunkLayout(t *testing.T) {
	env := newReshardTestEnv(t)
	ref := map[string]core.Document{}
	env.seed(t, ref, 12)

	// Invalid new key rejected.
	if _, err := env.coord.StartReshard(ReshardSpec{
		Collection: env.ns,
		NewKey:     ShardKeySpec{Fields: []string{"b"}, Strategy: ShardKeyStrategy(99)},
	}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid new key err = %v", err)
	}
	// Unknown target shard rejected.
	if _, err := env.coord.StartReshard(ReshardSpec{
		Collection:   env.ns,
		NewKey:       ShardKeySpec{Fields: []string{"b"}, Strategy: ShardRange},
		TargetShards: []core.ShardID{99},
	}); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("unknown target shard err = %v", err)
	}
	// Explicit chunk layout with a gap rejected.
	newKey := ShardKeySpec{Fields: []string{"b"}, Strategy: ShardRange}
	badChunks := []Chunk{
		{Min: nil, Max: reshardIndexKey(t, newKey, reshardDoc("x", 0, 10)), Shard: 2},
		{Min: reshardIndexKey(t, newKey, reshardDoc("x", 0, 20)), Max: nil, Shard: 3},
	}
	if _, err := env.coord.StartReshard(ReshardSpec{
		Collection: env.ns,
		NewKey:     newKey,
		NewChunks:  badChunks,
	}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("chunk gap err = %v", err)
	}

	// Explicit valid layout across all three shards.
	split1 := reshardIndexKey(t, newKey, reshardDoc("x", 0, 20))
	split2 := reshardIndexKey(t, newKey, reshardDoc("x", 0, 40))
	chunks := []Chunk{
		{Min: nil, Max: split1, Shard: 2},
		{Min: split1, Max: split2, Shard: 3},
		{Min: split2, Max: nil, Shard: 1},
	}
	job, err := env.coord.StartReshard(ReshardSpec{Collection: env.ns, NewKey: newKey, NewChunks: chunks})
	if err != nil {
		t.Fatalf("StartReshard explicit: %v", err)
	}
	if len(job.NewChunks) != 3 || !bytes.Equal(job.NewChunks[0].Max, split1) {
		t.Fatalf("explicit chunks not preserved: %+v", job.NewChunks)
	}
	if st, err := env.coord.Resume(); err != nil || st != ReshardComplete {
		t.Fatalf("Resume explicit layout: state=%s err=%v", st, err)
	}
	got := env.scanMap(t)
	assertDocsEqual(t, got, ref)
	cfg, _ := env.store.Load()
	coll := cfg.Collections[env.ns]
	var mins []string
	for _, ch := range coll.Chunks {
		mins = append(mins, fmt.Sprintf("%x", ch.Min))
	}
	if len(coll.Chunks) != 3 || coll.Chunks[0].Shard != 2 || coll.Chunks[2].Shard != 1 {
		t.Fatalf("final chunks = %+v", coll.Chunks)
	}
	sort.Strings(mins)
	// Pending migration guard: a migration cannot start for this collection
	// during reshard because reshard is tracked independently of migrations;
	// ensure rollback with no active job is a no-op.
	if err := env.coord.Rollback(); err != nil {
		t.Fatalf("no-op rollback: %v", err)
	}
}
