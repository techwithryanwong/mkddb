package storage

import (
	"context"
	"errors"
	"math"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func makeTierDoc(id int, text string) []byte {
	data, err := codec.EncodeBSON(core.Document{
		{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: int32(id)}},
		{Key: "text", Value: core.Value{Kind: core.KindString, Str: text}},
	})
	if err != nil {
		panic(err)
	}
	return data
}

func TestTierPolicyHysteresisAndColdThresholds(t *testing.T) {
	p := DefaultTierPolicy()
	p.MinDwellMS = 0
	p.ColdAfterMS = 1000
	now := int64(100000)
	hotMax := p.HotMaxBytes
	warmMax := p.WarmMaxBytes

	cases := []struct {
		name       string
		cur        Tier
		size       int
		heat       float64
		reads      uint64
		lastAccess int64
		wantTier   Tier
		wantMove   bool
	}{
		// Hysteresis band: moderate heat keeps the current tier.
		{"hot band stays", TierHot, 100, 0.5, 10, now - 10, TierHot, false},
		{"warm band stays", TierWarm, 100, 0.5, 10, now - 10, TierWarm, false},
		{"cold band stays", TierCold, 100, 0.5, 10, now - 10, TierCold, false},
		// Hot demotion/promotion thresholds.
		{"hot below demote -> warm", TierHot, 100, p.DemoteHeat - 0.01, 10, now - 10, TierWarm, true},
		{"hot above promote stays", TierHot, 100, p.PromoteHeat + 0.1, 10, now - 10, TierHot, false},
		// Size-based thresholds.
		{"hot too big -> warm", TierHot, hotMax + 1, 5.0, 100, now - 10, TierWarm, true},
		{"hot too big for warm -> cold", TierHot, warmMax + 1, 5.0, 100, now - 10, TierCold, true},
		{"warm oversized not promoted hot", TierWarm, hotMax + 1, p.PromoteHeat + 1, 100, now - 10, TierWarm, false},
		// Warm promotion requires PromoteHeat.
		{"warm promote", TierWarm, 100, p.PromoteHeat + 0.05, 3, now - 10, TierHot, true},
		{"warm low heat not idle stays", TierWarm, 100, p.DemoteHeat - 0.05, 10, now - 10, TierWarm, false},
		// Cold demotion requires low reads and idleness beyond ColdAfterMS.
		{"hot low reads idle -> cold", TierHot, 100, 0.05, 1, now - 5000, TierCold, true},
		{"hot low reads not idle -> warm", TierHot, 100, 0.05, 1, now - 10, TierWarm, true},
		{"warm low reads idle -> cold", TierWarm, 100, 0.05, 1, now - 5000, TierCold, true},
		// Cold promotion.
		{"cold promote small -> hot", TierCold, 100, p.PromoteHeat + 0.1, 3, now - 10, TierHot, true},
		{"cold promote large -> warm", TierCold, hotMax + 1, p.PromoteHeat + 0.1, 3, now - 10, TierWarm, true},
		{"cold cold stays", TierCold, 100, 0.1, 3, now - 10, TierCold, false},
	}
	for _, c := range cases {
		gotTier, gotMove := p.Decide(c.cur, c.size, c.heat, c.reads, c.lastAccess, now, 0)
		if gotTier != c.wantTier || gotMove != c.wantMove {
			t.Errorf("%s: Decide(%d,size=%d,heat=%v,reads=%d)= (%d,%v) want (%d,%v)",
				c.name, c.cur, c.size, c.heat, c.reads, gotTier, gotMove, c.wantTier, c.wantMove)
		}
	}
	// Minimum dwell time blocks migration right after a migration.
	dwell := p
	dwell.MinDwellMS = 1000
	recent := now - 100
	if tier, move := dwell.Decide(TierHot, 100, 0, 0, now-10, now, recent); move || tier != TierHot {
		t.Fatalf("min dwell should block migration: tier=%d move=%v", tier, move)
	}
	// Inverted thresholds normalize to a valid band.
	bad := TierPolicy{PromoteHeat: 0.2, DemoteHeat: 0.9}
	n := bad.normalized()
	if !(n.DemoteHeat < n.PromoteHeat) {
		t.Fatalf("inverted thresholds not normalized: %+v", n)
	}
	// No oscillation under steady heat across many passes: once in a tier,
	// steady band heat never triggers another move.
	for _, start := range []Tier{TierHot, TierWarm, TierCold} {
		cur := start
		for i := 0; i < 25; i++ {
			next, move := p.Decide(cur, 100, 0.5, 5, now-int64(i*10), now, 0)
			if move {
				t.Fatalf("oscillation detected from %d at iteration %d", start, i)
			}
			if next != cur {
				t.Fatalf("tier changed %d -> %d", cur, next)
			}
		}
	}
}

func TestHeatTrackerDecayAndNoPerAccessAllocation(t *testing.T) {
	h := NewHeatTracker(1) // 1s half-life
	const docID core.DocID = 5
	// Unseen doc has zero heat.
	if h.Heat(docID, 1000) != 0 {
		t.Fatal("unseen doc heat != 0")
	}
	h.RecordRead(docID, 100, 1000)
	allocsAfterFirst := h.HeapAllocations()
	base := h.Heat(docID, 1000)
	if base <= 0 {
		t.Fatalf("heat after access = %v", base)
	}
	if h.Reads(docID) != 1 || h.LastAccessMS(docID) != 1000 {
		t.Fatalf("reads=%d last=%d", h.Reads(docID), h.LastAccessMS(docID))
	}
	// Decay: after one half-life heat drops to half.
	half := h.Heat(docID, 2000)
	if math.Abs(half-base/2) > 1e-9 {
		t.Fatalf("heat at half-life=%v want %v", half, base/2)
	}
	// Many accesses on the same doc do not allocate new entry slices.
	for i := 0; i < 2000; i++ {
		h.RecordRead(docID, 100, int64(3000+i))
	}
	if h.HeapAllocations() != allocsAfterFirst {
		t.Fatalf("per-access allocation detected: allocs %d -> %d", allocsAfterFirst, h.HeapAllocations())
	}
	// New high DocID grows geometrically, amortized.
	h.RecordRead(1000, 100, 5000)
	if h.Len() <= 1000 {
		t.Fatalf("len=%d", h.Len())
	}
	// Write weight differs from read weight.
	h2 := NewHeatTracker(60)
	h2.RecordWrite(core.DocID(1), 100, 0)
	w := h2.Heat(core.DocID(1), 0)
	h3 := NewHeatTracker(60)
	h3.RecordRead(core.DocID(1), 100, 0)
	r := h3.Heat(core.DocID(1), 0)
	if !(w < r) {
		t.Fatalf("write heat %v should be below read heat %v", w, r)
	}
	// MarkMigrated resets reads and records migration time; Forget clears.
	h.MarkMigrated(docID, 9000)
	if h.Reads(docID) != 0 || h.LastMigrationMS(docID) != 9000 {
		t.Fatalf("after migration reads=%d lastMig=%d", h.Reads(docID), h.LastMigrationMS(docID))
	}
	h.Forget(docID)
	if h.Heat(docID, 9000) != 0 {
		t.Fatal("forget did not clear heat")
	}
}

func TestDiskEngineTierMigrationPreservesSnapshotsAndBoundedBatches(t *testing.T) {
	engine := openMemDiskEngine(t, nil, DiskEngineOptions{})
	defer engine.Close()
	if err := engine.CreateCollection(DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	// doc1 has two versions; doc2/doc3 one version.
	id1, err := engine.PutDoc("docs", nil, makeTierDoc(1, "v1"), 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDoc("docs", &id1, makeTierDoc(1, "version-two"), 2); err != nil {
		t.Fatal(err)
	}
	id2, err := engine.PutDoc("docs", nil, makeTierDoc(2, "two"), 3)
	if err != nil {
		t.Fatal(err)
	}
	id3, err := engine.PutDoc("docs", nil, makeTierDoc(3, "three"), 4)
	if err != nil {
		t.Fatal(err)
	}
	// Snapshot reads before migration.
	rec, ok, err := engine.GetDoc("docs", id1, 1)
	if err != nil || !ok || string(rec.Bytes) != string(makeTierDoc(1, "v1")) {
		t.Fatalf("snapshot 1 before migrate: %+v ok=%v err=%v", rec, ok, err)
	}
	recLatest, ok, err := engine.GetDoc("docs", id1, SnapshotTS(math.MaxUint64))
	if err != nil || !ok || string(recLatest.Bytes) != string(makeTierDoc(1, "version-two")) {
		t.Fatalf("latest before migrate: %+v ok=%v err=%v", recLatest, ok, err)
	}

	now := int64(1_000_000)
	heat := NewHeatTracker(3600)
	policy := TierPolicy{
		HotMaxBytes: 16384, PromoteHeat: 0.7, DemoteHeat: 0.2,
		ColdAfterReads: 2, WarmMaxBytes: 1 << 20, ColdAfterMS: 1 << 40, MinDwellMS: 0,
	}
	job := &TieringJob{
		Policy: policy, Collection: "docs", Store: engine, Heat: heat,
		Now: func() int64 { return now }, BatchSize: 2, MaxBatchBytes: 1 << 20,
	}
	// Batch bounded by BatchSize: first batch moves at most 2 docs.
	if err := job.RunBatch(); err != nil {
		t.Fatal(err)
	}
	if got := job.Metrics().Migrated; got != 2 {
		t.Fatalf("first batch migrated=%d want 2", got)
	}
	// Continue until the pass completes.
	for i := 0; i < 5; i++ {
		if err := job.RunBatch(); err != nil {
			t.Fatal(err)
		}
	}
	allWarm := 0
	for _, id := range []core.DocID{id1, id2, id3} {
		loc, ok, err := engine.DocLocator("docs", id)
		if err != nil || !ok {
			t.Fatalf("locator %d err=%v ok=%v", id, err, ok)
		}
		if loc.Tier == TierWarm {
			allWarm++
		}
	}
	if allWarm != 3 {
		t.Fatalf("only %d/3 docs moved warm", allWarm)
	}
	if job.Metrics().Migrated != 3 {
		t.Fatalf("migrated=%d", job.Metrics().Migrated)
	}
	// Snapshot reads and latest reads preserved across migration.
	rec, ok, err = engine.GetDoc("docs", id1, 1)
	if err != nil || !ok || string(rec.Bytes) != string(makeTierDoc(1, "v1")) {
		t.Fatalf("snapshot 1 after migrate: %+v ok=%v err=%v", rec, ok, err)
	}
	rec, ok, err = engine.GetDoc("docs", id1, SnapshotTS(math.MaxUint64))
	if err != nil || !ok || string(rec.Bytes) != string(makeTierDoc(1, "version-two")) {
		t.Fatalf("latest after migrate: %+v ok=%v err=%v", rec, ok, err)
	}
	for _, pair := range []struct {
		id core.DocID
		tx string
	}{{id2, "two"}, {id3, "three"}} {
		r, ok, err := engine.GetDoc("docs", pair.id, SnapshotTS(math.MaxUint64))
		if err != nil || !ok || string(r.Bytes) != string(makeTierDoc(int(pair.id), pair.tx)) {
			t.Fatalf("doc %d after migrate: ok=%v err=%v", pair.id, ok, err)
		}
	}
	// ScanDocs returns all docs intact while some are warm.
	var scanned int
	if err := engine.ScanDocs("docs", SnapshotTS(math.MaxUint64), func(r DocRecord) error {
		scanned++
		return nil
	}); err != nil || scanned != 3 {
		t.Fatalf("scan docs=%d err=%v", scanned, err)
	}

	// Promote doc1: repeated accesses raise heat above PromoteHeat.
	now += 100
	for i := 0; i < 5; i++ {
		heat.RecordRead(id1, len(makeTierDoc(1, "version-two")), now)
	}
	for i := 0; i < 6; i++ {
		if err := job.RunBatch(); err != nil {
			t.Fatal(err)
		}
	}
	loc1, _, _ := engine.DocLocator("docs", id1)
	if loc1.Tier != TierHot {
		t.Fatalf("doc1 not promoted hot: tier=%d", loc1.Tier)
	}
	// Steady moderate heat (below promote threshold) never oscillates: the
	// remaining warm docs stay warm across repeated passes.
	for batch := 0; batch < 6; batch++ {
		if err := job.RunBatch(); err != nil {
			t.Fatal(err)
		}
	}
	loc2, _, _ := engine.DocLocator("docs", id2)
	if loc2.Tier != TierWarm {
		t.Fatalf("doc2 oscillated: tier=%d", loc2.Tier)
	}
	// Snapshot still readable after promote (MVCC history preserved).
	rec, ok, err = engine.GetDoc("docs", id1, 1)
	if err != nil || !ok || string(rec.Bytes) != string(makeTierDoc(1, "v1")) {
		t.Fatalf("snapshot 1 after promote: %+v ok=%v err=%v", rec, ok, err)
	}
	if job.Metrics().ByTarget[TierHot] != 1 {
		t.Fatalf("byTarget=%v", job.Metrics().ByTarget)
	}
}

func TestTieringJobResumeAfterHookFailureAndSnapshotPin(t *testing.T) {
	engine := openMemDiskEngine(t, nil, DiskEngineOptions{})
	defer engine.Close()
	if err := engine.CreateCollection(DefaultCollectionOptions("c")); err != nil {
		t.Fatal(err)
	}
	var ids []core.DocID
	for i := 0; i < 5; i++ {
		id, err := engine.PutDoc("c", nil, makeTierDoc(i+1, "doc"), uint64(i+1))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	now := int64(50000)
	policy := TierPolicy{HotMaxBytes: 16384, PromoteHeat: 0.7, DemoteHeat: 0.2, WarmMaxBytes: 1 << 20, ColdAfterMS: 1 << 40, ColdAfterReads: 100, MinDwellMS: 0}
	hookCalls := 0
	var hookErr error
	job := &TieringJob{
		Policy: policy, Collection: "c", Store: engine, Heat: NewHeatTracker(60),
		Now: func() int64 { return now }, BatchSize: 2,
		OnMigrate: func(rec MigrationRecord) error {
			hookCalls++
			if hookCalls == 1 {
				hookErr = errors.New("injected wal hook failure")
				return hookErr
			}
			return nil
		},
	}
	err := job.RunBatch()
	if err == nil || !errors.Is(err, hookErr) {
		t.Fatalf("expected hook error, got %v", err)
	}
	// The failing doc was already relocated; cursor advanced past it. Resuming
	// continues with remaining docs and finishes.
	relocatedAtFailure := 0
	for _, id := range ids {
		if loc, _, _ := engine.DocLocator("c", id); loc.Tier == TierWarm {
			relocatedAtFailure++
		}
	}
	if relocatedAtFailure != 1 {
		t.Fatalf("relocated before hook failure=%d", relocatedAtFailure)
	}
	for i := 0; i < 10; i++ {
		if err := job.RunBatch(); err != nil {
			t.Fatal(err)
		}
	}
	warmCount := 0
	for _, id := range ids {
		if loc, _, _ := engine.DocLocator("c", id); loc.Tier == TierWarm {
			warmCount++
		}
	}
	if warmCount != 5 {
		t.Fatalf("after resume warm=%d want 5", warmCount)
	}

	// Idempotent re-migration: calling MigrateDocTier to the same target is a no-op.
	if err := engine.MigrateDocTier("c", ids[0], TierWarm, 0); err != nil {
		t.Fatalf("idempotent migrate: %v", err)
	}
	// MigrateDocTier rejects stale version.
	if err := engine.MigrateDocTier("c", ids[0], TierHot, 999); err == nil || !core.IsKind(err, core.KindConflict) {
		t.Fatalf("stale version err=%v", err)
	}

	// SnapshotPin skips pinned documents.
	if err := engine.MigrateDocTier("c", ids[0], TierHot, 0); err != nil {
		t.Fatal(err)
	}
	pinned := ids[0]
	job2 := &TieringJob{
		Policy: policy, Collection: "c", Store: engine, Heat: NewHeatTracker(60),
		Now: func() int64 { return now }, BatchSize: 10,
		SnapshotPin: func(id core.DocID) bool { return id == pinned },
	}
	for i := 0; i < 4; i++ {
		if err := job2.RunBatch(); err != nil {
			t.Fatal(err)
		}
	}
	if loc, _, _ := engine.DocLocator("c", pinned); loc.Tier != TierHot {
		t.Fatalf("pinned doc was migrated: tier=%d", loc.Tier)
	}
	// Cold target unsupported on DiskEngine.
	if err := engine.MigrateDocTier("c", ids[0], TierCold, 0); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("cold err=%v", err)
	}
}

// fakeTierStore is an in-memory store implementing DocStore + TierMigrator for
// hot/warm/cold policy tests.
type fakeTierStore struct {
	mu     sync.Mutex
	docs   map[core.DocID]*fakeTierDoc
	nextID core.DocID
	moves  []MigrationRecord
}

type fakeTierDoc struct {
	data    []byte
	version uint64
	tier    Tier
}

func newFakeTierStore() *fakeTierStore {
	return &fakeTierStore{docs: make(map[core.DocID]*fakeTierDoc), nextID: 1}
}

func (f *fakeTierStore) add(data []byte, version uint64, tier Tier) core.DocID {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := f.nextID
	f.nextID++
	f.docs[id] = &fakeTierDoc{data: append([]byte(nil), data...), version: version, tier: tier}
	return id
}

func (f *fakeTierStore) GetDoc(coll string, id core.DocID, snapshot SnapshotTS) (DocRecord, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.docs[id]
	if !ok {
		return DocRecord{}, false, nil
	}
	return DocRecord{DocID: id, Version: d.version, Bytes: append([]byte(nil), d.data...)}, true, nil
}
func (f *fakeTierStore) PutDoc(coll string, id *core.DocID, data []byte, version uint64) (core.DocID, error) {
	if id == nil {
		return f.add(data, version, TierHot), nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	d := f.docs[*id]
	if d == nil {
		return 0, core.Newf(core.KindNotFound, "missing")
	}
	d.data = append([]byte(nil), data...)
	d.version = version
	return *id, nil
}
func (f *fakeTierStore) DeleteDoc(coll string, id core.DocID, version uint64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.docs[id]; !ok {
		return false, nil
	}
	delete(f.docs, id)
	return true, nil
}
func (f *fakeTierStore) DocLocator(coll string, id core.DocID) (Locator, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.docs[id]
	if !ok {
		return Locator{}, false, nil
	}
	return Locator{Tier: d.tier}, true, nil
}
func (f *fakeTierStore) MoveDoc(coll string, id core.DocID, loc Locator) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if d := f.docs[id]; d != nil {
		d.tier = loc.Tier
	}
	return nil
}
func (f *fakeTierStore) ScanDocs(coll string, snapshot SnapshotTS, fn func(DocRecord) error) error {
	f.mu.Lock()
	ids := make([]core.DocID, 0, len(f.docs))
	for id := range f.docs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	f.mu.Unlock()
	for _, id := range ids {
		f.mu.Lock()
		d := f.docs[id]
		if d == nil {
			f.mu.Unlock()
			continue
		}
		rec := DocRecord{DocID: id, Version: d.version, Bytes: append([]byte(nil), d.data...)}
		f.mu.Unlock()
		if err := fn(rec); err != nil {
			return err
		}
	}
	return nil
}
func (f *fakeTierStore) MigrateDocTier(coll string, id core.DocID, target Tier, version uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	d := f.docs[id]
	if d == nil {
		return core.Newf(core.KindNotFound, "missing")
	}
	if d.tier == target {
		return nil
	}
	f.moves = append(f.moves, MigrationRecord{Collection: coll, DocID: id, From: d.tier, To: target, Version: d.version, Size: len(d.data)})
	d.tier = target
	return nil
}

func TestTieringJobColdAndWarmTransitionsFakeStore(t *testing.T) {
	store := newFakeTierStore()
	now := int64(10_000_000)
	heat := NewHeatTracker(1) // very short half-life: decays fast
	coldID := store.add(makeTierDoc(1, "cold"), 1, TierHot)
	// One read long ago: heat decayed to ~0 and reads < ColdAfterReads.
	heat.RecordRead(coldID, 20, 1)
	hotID := store.add(makeTierDoc(2, "hot"), 2, TierHot)
	for i := 0; i < 20; i++ {
		heat.RecordRead(hotID, 20, now)
	}
	size := len(makeTierDoc(3, "large"))
	largeData := make([]byte, 20000)
	copy(largeData, makeTierDoc(3, "large"))
	warmID := store.add(largeData, 3, TierWarm)
	for i := 0; i < 20; i++ {
		heat.RecordRead(warmID, size, now)
	}
	policy := TierPolicy{
		HotMaxBytes: 16384, PromoteHeat: 0.7, DemoteHeat: 0.2,
		ColdAfterReads: 2, WarmMaxBytes: 30000, ColdAfterMS: 1000, MinDwellMS: 0,
	}
	job := &TieringJob{Policy: policy, Collection: "c", Store: store, Heat: heat, Now: func() int64 { return now }, BatchSize: 10}
	if err := job.RunBatch(); err != nil {
		t.Fatal(err)
	}
	locCold, _, _ := store.DocLocator("c", coldID)
	if locCold.Tier != TierCold {
		t.Fatalf("cold doc tier=%d want cold", locCold.Tier)
	}
	locHot, _, _ := store.DocLocator("c", hotID)
	if locHot.Tier != TierHot {
		t.Fatalf("hot doc tier=%d want hot", locHot.Tier)
	}
	locWarm, _, _ := store.DocLocator("c", warmID)
	if locWarm.Tier != TierWarm {
		t.Fatalf("large warm doc tier=%d want warm", locWarm.Tier)
	}
	if job.Metrics().ByTarget[TierCold] != 1 {
		t.Fatalf("byTarget=%v", job.Metrics().ByTarget)
	}
	// Promote the cold doc: many recent accesses -> Cold -> Hot.
	for i := 0; i < 20; i++ {
		heat.RecordRead(coldID, 20, now)
	}
	if err := job.RunBatch(); err != nil {
		t.Fatal(err)
	}
	locCold, _, _ = store.DocLocator("c", coldID)
	if locCold.Tier != TierHot {
		t.Fatalf("cold doc not promoted hot: tier=%d", locCold.Tier)
	}
	if job.Metrics().ByTarget[TierHot] != 1 {
		t.Fatalf("byTarget=%v", job.Metrics().ByTarget)
	}
	// No oscillation across steady passes.
	movesBefore := len(store.moves)
	for i := 0; i < 5; i++ {
		if err := job.RunBatch(); err != nil {
			t.Fatal(err)
		}
	}
	if len(store.moves) != movesBefore {
		t.Fatalf("oscillation: moves %d -> %d", movesBefore, len(store.moves))
	}
	// Bounded memory: MaxBatchBytes smaller than two docs processes one doc per batch.
	store2 := newFakeTierStore()
	for i := 0; i < 4; i++ {
		store2.add(makeTierDoc(i, "x"), 1, TierHot)
	}
	job2 := &TieringJob{Policy: policy, Collection: "c2", Store: store2, Heat: NewHeatTracker(60), Now: func() int64 { return now }, BatchSize: 10, MaxBatchBytes: 30}
	migratedPerBatch := []uint64{}
	prev := uint64(0)
	for i := 0; i < 8; i++ {
		if err := job2.RunBatch(); err != nil {
			t.Fatal(err)
		}
		m := job2.Metrics().Migrated
		if m-prev > 1 {
			t.Fatalf("batch %d migrated %d docs, want <=1", i, m-prev)
		}
		migratedPerBatch = append(migratedPerBatch, m-prev)
		prev = m
		if m == 4 {
			break
		}
	}
	if job2.Metrics().Migrated != 4 {
		t.Fatalf("bounded batches migrated=%d want 4", job2.Metrics().Migrated)
	}
	// Scheduler hook runs and stops cleanly.
	ctx, cancel := context.WithCancel(context.Background())
	done := job2.Start(ctx, 5*time.Millisecond, func(error) {})
	cancel()
	<-done
}

// keep imports used even if test edits change
var _ = sort.Ints
var _ = sync.Mutex{}
