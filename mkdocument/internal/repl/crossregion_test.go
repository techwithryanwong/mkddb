package repl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestGlobalTableUnversionedPolicies(t *testing.T) {
	var g GlobalTable
	// LWW without metadata is deterministic regardless of argument order.
	a, err := g.Resolve(ConflictLWW, []byte("alpha"), []byte("beta"))
	if err != nil || string(a) != "beta" {
		t.Fatalf("lww = %q, %v", a, err)
	}
	b, err := g.Resolve(ConflictLWW, []byte("beta"), []byte("alpha"))
	if err != nil || string(b) != "beta" {
		t.Fatalf("lww swapped = %q, %v", b, err)
	}

	maxV, err := g.Resolve(ConflictMax, []byte("10"), []byte("2"))
	if err != nil || string(maxV) != "10" {
		t.Fatalf("max = %q, %v", maxV, err)
	}
	minV, err := g.Resolve(ConflictMin, []byte("10"), []byte("2"))
	if err != nil || string(minV) != "2" {
		t.Fatalf("min = %q, %v", minV, err)
	}
	// Quoted JSON numbers and decimals are accepted.
	dec, err := g.Resolve(ConflictMax, []byte(`"1.5"`), []byte("1.25"))
	if err != nil || string(dec) != `"1.5"` {
		t.Fatalf("decimal max = %q, %v", dec, err)
	}
	// Non-numeric values fail cleanly with a validation error.
	if _, err := g.Resolve(ConflictMax, []byte("abc"), []byte("2")); err == nil {
		t.Fatal("expected error for non-numeric max conflict")
	}

	merged, err := g.Resolve(ConflictMergeMap, []byte(`{"a":1,"nested":{"x":1,"shared":"l"}}`), []byte(`{"b":2,"nested":{"y":2,"shared":"r"}}`))
	if err != nil {
		t.Fatalf("merge: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(merged, &m); err != nil {
		t.Fatalf("merge output invalid json: %v", err)
	}
	if m["a"] == nil || m["b"] == nil {
		t.Fatalf("merge lost keys: %s", merged)
	}
	nested := m["nested"].(map[string]any)
	if nested["x"] == nil || nested["y"] == nil || nested["shared"] == nil {
		t.Fatalf("nested merge lost keys: %s", merged)
	}
	// Merge is commutative for unversioned values too.
	mergedSwap, err := g.Resolve(ConflictMergeMap, []byte(`{"b":2,"nested":{"y":2,"shared":"r"}}`), []byte(`{"a":1,"nested":{"x":1,"shared":"l"}}`))
	if err != nil {
		t.Fatalf("merge swapped: %v", err)
	}
	if !bytes.Equal(merged, mergedSwap) {
		t.Fatalf("merge not commutative:\n%s\n%s", merged, mergedSwap)
	}

	if _, err := g.Resolve(ConflictCustom, []byte("a"), []byte("b")); err == nil {
		t.Fatal("expected error with no custom resolver")
	}
	if err := g.SetResolver("items", func(ctx ConflictContext) ([]byte, error) {
		if len(ctx.Remote.Value) > len(ctx.Local.Value) {
			return ctx.Remote.Value, nil
		}
		return ctx.Local.Value, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := g.SetPolicy("items", ConflictCustom); err != nil {
		t.Fatal(err)
	}
	local := RegionRecord{Collection: "items", Key: "k", Value: []byte("short"), Version: RegionVersion{HLC: core.HLC{WallMs: 1}, Origin: "r1", Vector: map[string]uint64{"r1": 1}}}
	remote := RegionRecord{Collection: "items", Key: "k", Value: []byte("much-longer"), Version: RegionVersion{HLC: core.HLC{WallMs: 2}, Origin: "r2", Vector: map[string]uint64{"r2": 1}}}
	resolved, err := g.ResolveRecord("items", local, remote)
	if err != nil {
		t.Fatalf("resolve record: %v", err)
	}
	if string(resolved.Value) != "much-longer" {
		t.Fatalf("custom resolver value = %q", resolved.Value)
	}
	if resolved.Version.Vector["r1"] != 1 || resolved.Version.Vector["r2"] != 1 {
		t.Fatalf("resolved vector did not merge: %+v", resolved.Version.Vector)
	}
	if _, err := g.Resolve(ConflictPolicy(99), []byte("a"), []byte("b")); err == nil {
		t.Fatal("expected error for unknown policy")
	}
	if err := g.SetPolicy("", ConflictLWW); err == nil {
		t.Fatal("expected error for empty collection")
	}
}

func TestGlobalTableVersionedLWWAndTieBreak(t *testing.T) {
	g := NewGlobalTable()
	mk := func(value string, hlC core.HLC, origin string) RegionRecord {
		return RegionRecord{Collection: "c", Key: "k", Value: []byte(value), Version: RegionVersion{
			HLC: hlC, Origin: origin, Vector: map[string]uint64{origin: 1},
		}}
	}
	as := RegionVersion{HLC: core.HLC{WallMs: 10, Logical: 0}, Origin: "us", Vector: map[string]uint64{"us": 1}}
	eu := RegionVersion{HLC: core.HLC{WallMs: 10, Logical: 0}, Origin: "eu", Vector: map[string]uint64{"eu": 1}}
	if !as.Concurrent(eu) {
		t.Fatal("versions should be concurrent")
	}
	// Equal HLC: lexicographically larger origin wins deterministically.
	r1, err := g.ResolveRecord("c", mk("us", as.HLC, "us"), mk("eu", eu.HLC, "eu"))
	if err != nil {
		t.Fatal(err)
	}
	r2, err := g.ResolveRecord("c", mk("eu", eu.HLC, "eu"), mk("us", as.HLC, "us"))
	if err != nil {
		t.Fatal(err)
	}
	if string(r1.Value) != "us" || string(r2.Value) != "us" {
		t.Fatalf("tie-break not deterministic: %q %q", r1.Value, r2.Value)
	}
	// Higher HLC wins.
	newer := RegionVersion{HLC: core.HLC{WallMs: 20}, Origin: "eu", Vector: map[string]uint64{"eu": 1}}
	r3, err := g.ResolveRecord("c", mk("us", as.HLC, "us"), mk("eu-new", newer.HLC, "eu"))
	if err != nil || string(r3.Value) != "eu-new" {
		t.Fatalf("higher HLC did not win: %q %v", r3.Value, err)
	}
	// Dominance: superset vector wins without consulting policy.
	dom := RegionVersion{HLC: core.HLC{WallMs: 1}, Origin: "us", Vector: map[string]uint64{"us": 2}}
	if !dom.Dominates(as) || as.Dominates(dom) {
		t.Fatal("dominance relation wrong")
	}
	staleRec := mk("stale", as.HLC, "us")
	freshRec := mk("fresh", dom.HLC, "us")
	freshRec.Version.Vector = map[string]uint64{"us": 2}
	fr, err := g.ResolveRecord("c", staleRec, freshRec)
	if err != nil {
		t.Fatal(err)
	}
	// ResolveRecord itself only resolves; applyLocked handles dominance. Both
	// values are valid inputs, but callers must not lose the newer vector.
	if fr.Version.Vector["us"] != 2 {
		t.Fatalf("merged vector lost dominance: %+v", fr.Version.Vector)
	}
}

func newTestCrossRegion(t *testing.T, cfg CrossRegionConfig) *CrossRegion {
	t.Helper()
	c, err := NewCrossRegion(cfg)
	if err != nil {
		t.Fatalf("NewCrossRegion: %v", err)
	}
	return c
}

func mustConverge(t *testing.T, c *CrossRegion, regions []string, collection, key, want string) {
	t.Helper()
	for _, region := range regions {
		rec, ok := c.ReadAt(region, collection, key)
		if !ok {
			t.Fatalf("region %s missing key %s/%s", region, collection, key)
		}
		if string(rec.Value) != want {
			t.Fatalf("region %s value = %q, want %q", region, rec.Value, want)
		}
	}
}

func TestCrossRegionAsyncApplyLagAndTopology(t *testing.T) {
	var now atomic.Int64
	now.Store(1000)
	regions := []string{"us", "eu", "ap"}
	c := newTestCrossRegion(t, CrossRegionConfig{
		LocalRegion: "us",
		Regions:     regions,
		Now:         func() int64 { return now.Load() },
	})
	rec, err := c.Write("users", "u1", []byte("alice"))
	if err != nil {
		t.Fatal(err)
	}
	if string(rec.Value) != "alice" || rec.Version.Origin != "us" {
		t.Fatalf("returned record = %+v", rec)
	}
	if got, ok := c.Read("users", "u1"); !ok || string(got.Value) != "alice" {
		t.Fatalf("local read = %+v ok=%v", got, ok)
	}
	if _, ok := c.ReadAt("eu", "users", "u1"); ok {
		t.Fatal("write should not be applied remotely before async delivery")
	}
	if c.Pending() != 2 {
		t.Fatalf("pending = %d, want 2", c.Pending())
	}
	if c.PendingLag("eu") != 1 || c.PendingLag("ap") != 1 {
		t.Fatalf("pending lag mismatch: eu=%d ap=%d", c.PendingLag("eu"), c.PendingLag("ap"))
	}
	now.Store(1350)
	if lag := c.Lag("eu"); lag != 350*time.Millisecond {
		t.Fatalf("lag = %v, want 350ms", lag)
	}
	if rlag := c.ReplicationLag("eu", "us"); rlag != 1000*time.Millisecond {
		t.Fatalf("replication lag = %v, want 1s", rlag)
	}

	n, err := c.Step()
	if err != nil || !n {
		t.Fatalf("step = %v, %v", n, err)
	}
	if c.Pending() != 1 {
		t.Fatalf("pending after one step = %d", c.Pending())
	}
	applied, err := c.Replicate()
	if err != nil || applied != 1 {
		t.Fatalf("replicate applied=%d err=%v", applied, err)
	}
	if c.Pending() != 0 || c.Lag("eu") != 0 {
		t.Fatalf("queue not drained: pending=%d lag=%v", c.Pending(), c.Lag("eu"))
	}
	mustConverge(t, c, regions, "users", "u1", "alice")
	if rlag := c.ReplicationLag("eu", "us"); rlag != 0 {
		t.Fatalf("lag after replicate = %v", rlag)
	}
	m := c.Metrics()
	if m.Writes != 1 || m.Applied != 2 || m.ConflictsResolved != 0 || m.PendingOps != 0 {
		t.Fatalf("metrics = %+v", m)
	}
	if len(c.SyncState()) != 3 {
		t.Fatalf("sync state regions = %d", len(c.SyncState()))
	}
	// Idempotent replay of an already-applied record is a no-op.
	again, err := c.ApplyRemote("eu", rec)
	if err != nil || again {
		t.Fatalf("idempotent apply changed=%v err=%v", again, err)
	}
	// Stale records are ignored.
	stale := rec.Clone()
	stale.Value = []byte("old")
	stale.Version.HLC = core.HLC{WallMs: 1}
	stale.Version.Vector = map[string]uint64{"us": 0}
	if changed, err := c.ApplyRemote("eu", stale); err != nil || changed {
		t.Fatalf("stale apply changed=%v err=%v", changed, err)
	}
	if c.Metrics().IgnoredStale == 0 {
		t.Fatal("expected stale metric")
	}
	// Drain loop returns 0 at empty.
	if n, err := c.Replicate(); err != nil || n != 0 {
		t.Fatalf("empty replicate = %d, %v", n, err)
	}
}

func TestCrossRegionConflictPoliciesConverge(t *testing.T) {
	regions := []string{"us", "eu"}
	type scenario struct {
		name      string
		policy    ConflictPolicy
		resolver  ConflictResolver
		usValue   string
		euValue   string
		usTime    int64
		euTime    int64
		wantValue string
	}
	cases := []scenario{
		{name: "lww-higher-hlc", policy: ConflictLWW, usValue: "us-old", euValue: "eu-new", usTime: 100, euTime: 200, wantValue: "eu-new"},
		{name: "lww-tie-origin", policy: ConflictLWW, usValue: "us-val", euValue: "eu-val", usTime: 100, euTime: 100, wantValue: "us-val"},
		{name: "max", policy: ConflictMax, usValue: "10", euValue: "42", usTime: 100, euTime: 100, wantValue: "42"},
		{name: "min", policy: ConflictMin, usValue: "10", euValue: "42", usTime: 100, euTime: 100, wantValue: "10"},
		{name: "merge", policy: ConflictMergeMap,
			usValue: `{"a":1,"shared":"us"}`, euValue: `{"b":2,"shared":"eu"}`,
			usTime: 100, euTime: 200, wantValue: `{"a":1,"b":2,"shared":"eu"}`},
		{name: "custom", policy: ConflictCustom, usValue: "us-long-value", euValue: "eu-custom-winner",
			usTime: 100, euTime: 50, wantValue: "eu-custom-winner"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var now atomic.Int64
			cfg := CrossRegionConfig{
				LocalRegion: "us",
				Regions:     regions,
				Policies:    map[string]ConflictPolicy{"c": tc.policy},
				Now:         func() int64 { return now.Load() },
			}
			if tc.policy == ConflictCustom {
				cfg.Resolvers = map[string]ConflictResolver{"c": func(ctx ConflictContext) ([]byte, error) {
					if len(ctx.Local.Value) >= len(ctx.Remote.Value) {
						return ctx.Local.Value, nil
					}
					return ctx.Remote.Value, nil
				}}
			}
			c := newTestCrossRegion(t, cfg)
			now.Store(tc.usTime)
			if _, err := c.WriteAt("us", "c", "k", []byte(tc.usValue)); err != nil {
				t.Fatal(err)
			}
			now.Store(tc.euTime)
			if _, err := c.WriteAt("eu", "c", "k", []byte(tc.euValue)); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Replicate(); err != nil {
				t.Fatalf("replicate: %v", err)
			}
			mustConverge(t, c, regions, "c", "k", tc.wantValue)
			us, _ := c.ReadAt("us", "c", "k")
			eu, _ := c.ReadAt("eu", "c", "k")
			if !us.Version.Equal(eu.Version) {
				t.Fatalf("versions did not converge: us=%+v eu=%+v", us.Version, eu.Version)
			}
			if us.Version.Vector["us"] == 0 || us.Version.Vector["eu"] == 0 {
				t.Fatalf("merged vector missing origin: %+v", us.Version.Vector)
			}
			m := c.Metrics()
			if m.ConflictsResolved < 2 {
				t.Fatalf("expected conflict resolutions at both regions, got %+v", m)
			}
			if m.ByPolicy[tc.policy.String()] == 0 {
				t.Fatalf("policy metric missing: %+v", m.ByPolicy)
			}
			// Subsequent write causally dominates the merged version and
			// replicates everywhere.
			now.Store(1000)
			if _, err := c.WriteAt("us", "c", "k", []byte("after-merge")); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Replicate(); err != nil {
				t.Fatal(err)
			}
			mustConverge(t, c, regions, "c", "k", "after-merge")
		})
	}
}

func TestCrossRegionCausalTokensWait(t *testing.T) {
	var now atomic.Int64
	now.Store(500)
	c := newTestCrossRegion(t, CrossRegionConfig{
		LocalRegion: "us",
		Regions:     []string{"us", "eu"},
		Now:         func() int64 { return now.Load() },
	})
	if _, err := c.WriteAt("eu", "c", "k", []byte("from-eu")); err != nil {
		t.Fatal(err)
	}
	token := c.TokenAt("eu")
	if len(token) == 0 || token["eu"].WallMs != 500 {
		t.Fatalf("eu token = %+v", token)
	}
	// Local region has not applied the EU clock yet: a bounded wait times out.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	err := c.WaitCausal(ctx, token)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitCausal before replicate = %v, want deadline exceeded", err)
	}

	done := make(chan error, 1)
	go func() {
		wctx, wcancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer wcancel()
		done <- c.WaitCausal(wctx, token)
	}()
	// Give the waiter a moment to park, then replicate; not a timing assertion,
	// just avoids the common already-satisfied fast path.
	time.Sleep(10 * time.Millisecond)
	if _, err := c.Replicate(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("WaitCausal after replicate: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WaitCausal did not wake after replicate")
	}
	// Once satisfied, an immediate waiter returns nil and an empty token is a
	// no-op.
	if err := c.WaitCausal(context.Background(), token); err != nil {
		t.Fatalf("already satisfied wait: %v", err)
	}
	if err := c.WaitCausal(context.Background(), nil); err != nil {
		t.Fatalf("nil token wait: %v", err)
	}
	localToken := c.CausalToken()
	if core.CompareHLC(localToken["eu"], token["eu"]) < 0 {
		t.Fatalf("local applied clock %+v behind token %+v", localToken["eu"], token["eu"])
	}
	// A future token times out cleanly.
	future := map[string]core.HLC{"eu": {WallMs: 9_999_999}}
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Millisecond)
	err = c.WaitCausal(ctx, future)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("future token wait = %v, want deadline exceeded", err)
	}
}

func TestCrossRegionAntiEntropyRepair(t *testing.T) {
	regions := []string{"us", "eu", "ap"}
	c := newTestCrossRegion(t, CrossRegionConfig{
		LocalRegion: "us",
		Regions:     regions,
		Policies:    map[string]ConflictPolicy{"c": ConflictMax},
	})
	if _, err := c.Write("c", "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write("c", "b", []byte("2")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Replicate(); err != nil {
		t.Fatal(err)
	}
	// All regions agree initially.
	rootUS, err := c.MerkleRoot("us", "c")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"eu", "ap"} {
		root, err := c.MerkleRoot(name, "c")
		if err != nil {
			t.Fatal(err)
		}
		if root != rootUS {
			t.Fatalf("converged regions have different merkle roots (%s)", name)
		}
	}

	// Inject divergence: EU has an unreplicated newer value for "a", AP is
	// missing "b", and AP has a completely new key "c".
	if err := c.Inject("eu", RegionRecord{
		Collection: "c", Key: "a", Value: []byte("99"),
		Version: RegionVersion{
			HLC: core.HLC{WallMs: 500}, Origin: "eu",
			Vector: map[string]uint64{"us": 1, "eu": 1},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Inject("ap", RegionRecord{
		Collection: "c", Key: "c", Value: []byte("7"),
		Version: RegionVersion{
			HLC: core.HLC{WallMs: 600}, Origin: "ap",
			Vector: map[string]uint64{"ap": 1},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Remove "b" from AP by injecting an older tombstone? Simpler: a region
	// missing a key is modeled by fresh divergence in another topology below.
	rootEU, err := c.MerkleRoot("eu", "c")
	if err != nil {
		t.Fatal(err)
	}
	rootAP, err := c.MerkleRoot("ap", "c")
	if err != nil {
		t.Fatal(err)
	}
	if rootEU == rootUS || rootAP == rootUS {
		t.Fatal("merkle roots should differ after divergence")
	}

	report, err := c.AntiEntropy("c")
	if err != nil {
		t.Fatalf("anti-entropy: %v", err)
	}
	if report.DivergentKeys < 2 || report.Repairs == 0 {
		t.Fatalf("report = %+v, want divergent keys and repairs", report)
	}
	if report.MerkleRanges == 0 || report.MismatchedRanges == 0 {
		t.Fatalf("merkle range detection not reported: %+v", report)
	}
	// "a" resolves to max=99, "c" propagates, "b" stays 2.
	mustConverge(t, c, regions, "c", "a", "99")
	mustConverge(t, c, regions, "c", "b", "2")
	mustConverge(t, c, regions, "c", "c", "7")
	afterUS, _ := c.MerkleRoot("us", "c")
	for _, name := range []string{"eu", "ap"} {
		root, err := c.MerkleRoot(name, "c")
		if err != nil {
			t.Fatal(err)
		}
		if root != afterUS {
			t.Fatalf("merkle roots differ after repair (%s)", name)
		}
	}
	if c.Metrics().AntiEntropyRepairs == 0 {
		t.Fatal("anti-entropy repair metric not incremented")
	}
	// Second pass is clean.
	report2, err := c.AntiEntropy("c")
	if err != nil {
		t.Fatal(err)
	}
	if report2.DivergentKeys != 0 || report2.Repairs != 0 {
		t.Fatalf("second anti-entropy pass not clean: %+v", report2)
	}
	// Empty collection means all collections.
	if _, err := c.Write("other", "x", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Replicate(); err != nil {
		t.Fatal(err)
	}
	all, err := c.AntiEntropy("")
	if err != nil {
		t.Fatal(err)
	}
	if len(all.Collections) != 2 {
		t.Fatalf("all collections = %v", all.Collections)
	}
}

func TestCrossRegionAntiEntropyMissingKeyRepair(t *testing.T) {
	c := newTestCrossRegion(t, CrossRegionConfig{LocalRegion: "us", Regions: []string{"us", "eu"}})
	if _, err := c.Write("c", "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Replicate(); err != nil {
		t.Fatal(err)
	}
	// Simulate a missing key at EU by rebuilding a record only at US via a
	// fresh injection after removing EU's copy through a divergent replacement
	// is not destructive, so create a new key present only in US.
	if err := c.Inject("us", RegionRecord{
		Collection: "c", Key: "only-us", Value: []byte("x"),
		Version: RegionVersion{HLC: core.HLC{WallMs: 10}, Origin: "us", Vector: map[string]uint64{"us": 5}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.ReadAt("eu", "c", "only-us"); ok {
		t.Fatal("fixture key should be absent at eu before repair")
	}
	report, err := c.AntiEntropy("c")
	if err != nil {
		t.Fatal(err)
	}
	if report.DivergentKeys != 1 || report.Repairs != 1 {
		t.Fatalf("report = %+v", report)
	}
	rec, ok := c.ReadAt("eu", "c", "only-us")
	if !ok || string(rec.Value) != "x" {
		t.Fatalf("missing key not repaired: %+v ok=%v", rec, ok)
	}
}

func TestCrossRegionTombstonesAndValidation(t *testing.T) {
	c := newTestCrossRegion(t, CrossRegionConfig{LocalRegion: "us", Regions: []string{"us", "eu"}})
	if _, err := c.Write("c", "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Replicate(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Delete("c", "k"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Replicate(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"us", "eu"} {
		rec, ok := c.ReadAt(name, "c", "k")
		if !ok || !rec.Deleted {
			t.Fatalf("%s delete not replicated: %+v ok=%v", name, rec, ok)
		}
	}
	if _, err := c.Write("c", "", []byte("v")); err == nil {
		t.Fatal("expected empty key error")
	}
	if _, err := c.WriteAt("nowhere", "c", "k", []byte("v")); err == nil {
		t.Fatal("expected unknown region error")
	}
	if _, ok := c.ReadAt("nowhere", "c", "k"); ok {
		t.Fatal("expected missing read on unknown region")
	}
	if _, err := c.MerkleRoot("nowhere", "c"); err == nil {
		t.Fatal("expected unknown region merkle error")
	}
	if err := c.Inject("nowhere", RegionRecord{Collection: "c", Key: "k"}); err == nil {
		t.Fatal("expected inject unknown region error")
	}
	if err := c.SetPolicy("c", ConflictPolicy(200)); err == nil {
		t.Fatal("expected invalid policy error")
	}
	if err := c.SetResolver("", nil); err == nil {
		t.Fatal("expected invalid resolver error")
	}

	badConfigs := []CrossRegionConfig{
		{LocalRegion: "us"},
		{Regions: []string{"us"}},
		{LocalRegion: "us", Regions: []string{""}},
		{LocalRegion: "us", Regions: []string{"us", "us"}},
		{LocalRegion: "eu", Regions: []string{"us"}},
		{LocalRegion: "us", Regions: []string{"us"}, Policies: map[string]ConflictPolicy{"c": ConflictPolicy(9)}},
		{LocalRegion: "us", Regions: []string{"us"}, Resolvers: map[string]ConflictResolver{"": nil}},
	}
	for i, cfg := range badConfigs {
		if _, err := NewCrossRegion(cfg); err == nil {
			t.Fatalf("bad config %d accepted", i)
		}
	}
}

func TestCrossRegionDeleteConcurrentUpdate(t *testing.T) {
	var now atomic.Int64
	now.Store(100)
	c := newTestCrossRegion(t, CrossRegionConfig{
		LocalRegion: "us",
		Regions:     []string{"us", "eu"},
		Now:         func() int64 { return now.Load() },
	})
	if _, err := c.WriteAt("us", "c", "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	// EU independently deletes at a later timestamp; LWW means delete wins.
	now.Store(200)
	if _, err := c.DeleteAt("eu", "c", "k"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Replicate(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"us", "eu"} {
		rec, ok := c.ReadAt(name, "c", "k")
		if !ok || !rec.Deleted {
			t.Fatalf("%s expected tombstone, got %+v ok=%v", name, rec, ok)
		}
	}
}

func TestCrossRegionCustomResolverErrorPropagates(t *testing.T) {
	boom := errors.New("resolver boom")
	c := newTestCrossRegion(t, CrossRegionConfig{
		LocalRegion: "us",
		Regions:     []string{"us", "eu"},
		Policies:    map[string]ConflictPolicy{"c": ConflictCustom},
		Resolvers: map[string]ConflictResolver{"c": func(ctx ConflictContext) ([]byte, error) {
			return nil, boom
		}},
	})
	if _, err := c.WriteAt("us", "c", "k", []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.WriteAt("eu", "c", "k", []byte("b")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Replicate(); !errors.Is(err, boom) {
		t.Fatalf("replicate error = %v, want resolver error", err)
	}
	if err := c.SetResolver("c", func(ctx ConflictContext) ([]byte, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	// Missing custom resolver on another collection errors during apply.
	c2 := newTestCrossRegion(t, CrossRegionConfig{
		LocalRegion: "us",
		Regions:     []string{"us", "eu"},
		Policies:    map[string]ConflictPolicy{"c": ConflictCustom},
	})
	if _, err := c2.WriteAt("us", "c", "k", []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := c2.WriteAt("eu", "c", "k", []byte("b")); err != nil {
		t.Fatal(err)
	}
	if _, err := c2.Replicate(); err == nil {
		t.Fatal("expected missing custom resolver error")
	}
}
