package query

import (
	"context"
	"errors"
	"io"
	"math"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func testQueryStore(t *testing.T) *storage.DiskEngine {
	t.Helper()
	cfg := core.DefaultConfig()
	cfg.DataDir = "/query"
	cfg.ReservedDiskBytes = 0
	store, err := storage.OpenDiskEngineWithOptions(cfg, storage.DiskEngineOptions{VFS: storage.NewMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestExecutorSpillSortAndCancel(t *testing.T) {
	store := testQueryStore(t)
	const name = "app.docs"
	if err := store.CreateCollection(storage.DefaultCollectionOptions(name)); err != nil {
		t.Fatal(err)
	}
	for n := int32(50); n > 0; n-- {
		raw, err := codec.EncodeBSON(core.Document{{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: n}}, {Key: "text", Value: core.Value{Kind: core.KindString, Str: strings.Repeat("x", 80)}}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = store.PutDoc(name, nil, raw, 1); err != nil {
			t.Fatal(err)
		}
	}
	spill, err := NewSpillManager(SpillConfig{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer spill.Close()
	exec := Executor{Store: store, Spill: spill, Stats: &ExecutionStats{}, Config: ExecutionConfig{MaxBatchRows: 3, MemoryBudgetBytes: 2000, AllowDiskUse: true}}
	scan := NewScanPlan(name)
	filter := LogicalPlan{Kind: PlanFilter, Input: &scan, Predicate: `{"n":{"$gte":6}}`}
	sort := LogicalPlan{Kind: PlanTopK, Input: &filter, Keys: `{"n":1}`, Offset: 1, Limit: 16}
	cursor, err := exec.ExecuteContext(context.Background(), &sort, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer cursor.Close()
	expected := int32(7)
	for {
		batch, err := cursor.NextBatch(5)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if batch.NumRows > 3 {
			t.Fatalf("batch rows %d", batch.NumRows)
		}
		for i := range batch.NumRows {
			row, err := batch.Document(i)
			n, _ := codec.Get(row, "n")
			if err != nil || n.Int32 != expected {
				t.Fatalf("row %v expected %d error %v", row, expected, err)
			}
			expected++
		}
	}
	if expected != 23 || exec.Stats.SpilledRuns.Load() == 0 || spill.Metrics().Files != 0 {
		t.Fatalf("returned through %d stats %+v", expected, spill.Metrics())
	}
	exec.Config.AllowDiskUse = false
	cursor, err = exec.ExecuteContext(context.Background(), &sort, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = cursor.NextBatch(3); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("budget error %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cursor, err = exec.ExecuteContext(ctx, &scan, 1)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err = cursor.NextBatch(1); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("cancel %v", err)
	}
}

func TestExecutorPolicyAppliesToIndexAndLookup(t *testing.T) {
	store := testQueryStore(t)
	for _, name := range []string{"app.left", "app.right"} {
		if err := store.CreateCollection(storage.DefaultCollectionOptions(name)); err != nil {
			t.Fatal(err)
		}
	}
	registry := security.NewRoleRegistry()
	registry.AddRole(security.Role{Name: "tenant", DocPolicy: "tenantId == principal.tenant", Privileges: map[string][]security.Action{"*": {security.ActionFind}}})
	policy := &doc.DocumentPolicy{Registry: registry}
	handles := make(map[string]*doc.CollectionHandle)
	for _, name := range []string{"app.left", "app.right"} {
		for i, tenant := range []string{"a", "b"} {
			d := core.Document{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: int32(i)}}, {Key: "tenantId", Value: core.Value{Kind: core.KindString, Str: tenant}}, {Key: "link", Value: core.Value{Kind: core.KindInt32, Int32: 42}}}
			raw, err := codec.EncodeBSON(d)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = store.PutDoc(name, nil, raw, 1); err != nil {
				t.Fatal(err)
			}
		}
		handles[name] = doc.NewCollectionHandle(name, store, doc.Hooks{Policy: policy})
	}
	indexes, err := index.OpenManager("app.left", "", store)
	if err != nil {
		t.Fatal(err)
	}
	if err = indexes.CreateIndex(index.SimpleIndexSpec("link", "link")); err != nil {
		t.Fatal(err)
	}
	exec := Executor{Store: store, Index: func(_, name string) (index.Index, bool) { return indexes.GetIndex(name) }, Collection: func(name string) (*doc.CollectionHandle, error) { return handles[name], nil }}
	scan := NewIndexScanPlan("app.left", "link", nil)
	lookup := LogicalPlan{Kind: PlanLookup, Input: &scan, RightCollection: "app.right", LocalField: "link", ForeignField: "link", AsField: "joined"}
	ctx := doc.WithPrincipal(context.Background(), security.Principal{Name: "user", Roles: []string{"tenant"}, Attributes: map[string]string{"tenant": "a"}})
	c, err := exec.ExecuteContext(ctx, &lookup, math.MaxUint64)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	batch, err := c.NextBatch(10)
	if err != nil || batch.NumRows != 1 {
		t.Fatalf("batch %+v %v", batch, err)
	}
	d, err := batch.Document(0)
	join, _ := codec.Get(d, "joined")
	if err != nil || len(join.Array) != 1 {
		t.Fatalf("joined %+v %v", join, err)
	}
	tenant, _ := codec.Get(join.Array[0].Doc, "tenantId")
	if tenant.Str != "a" {
		t.Fatalf("leaked tenant %q", tenant.Str)
	}
}

type syntheticScan struct {
	end core.DocID
}

func (s syntheticScan) GetDoc(_ string, id core.DocID, _ storage.SnapshotTS) (storage.DocRecord, bool, error) {
	var raw [12]byte
	// BSON document {n: <int32>} with one fixed-width payload.
	raw[0], raw[4], raw[5] = 12, 0x10, 'n'
	raw[7], raw[8], raw[9], raw[10] = byte(id), byte(id>>8), byte(id>>16), byte(id>>24)
	return storage.DocRecord{DocID: id, Bytes: raw[:]}, id <= s.end, nil
}
func (s syntheticScan) ScanDocs(name string, snapshot storage.SnapshotTS, visit func(storage.DocRecord) error) error {
	next, _ := s.DocIteratorRange(name, snapshot, 0, s.end)
	for {
		r, err := next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err = visit(r); err != nil {
			return err
		}
	}
}
func (s syntheticScan) DocIDHighWater(string) (core.DocID, error) { return s.end, nil }
func (s syntheticScan) DocIteratorRange(name string, snapshot storage.SnapshotTS, after, through core.DocID) (func() (storage.DocRecord, error), error) {
	return func() (storage.DocRecord, error) {
		if after >= min(through, s.end) {
			return storage.DocRecord{}, io.EOF
		}
		after++
		r, _, err := s.GetDoc(name, after, snapshot)
		return r, err
	}, nil
}

func TestExecutorBoundedParallelMorsels(t *testing.T) {
	count := core.DocID(4096)
	if !testing.Short() {
		count = 1_000_000
	}
	e := Executor{Store: syntheticScan{end: count}, Config: ExecutionConfig{MaxBatchRows: 127, MemoryBudgetBytes: 128 << 20, Parallel: true}}
	plan := NewScanPlan("app.docs")
	c, err := e.ExecuteContext(context.Background(), &plan, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var next core.DocID = 1
	for {
		b, err := c.NextBatch(127)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || b.NumRows > 127 {
			t.Fatalf("batch %+v %v", b, err)
		}
		for i := range b.NumRows {
			row, err := b.Document(i)
			n, _ := codec.Get(row, "n")
			if err != nil || core.DocID(n.Int32) != next {
				t.Fatalf("out of order %+v expected %d: %v", n, next, err)
			}
			next++
		}
	}
	if next != count+1 {
		t.Fatalf("rows %d", next-1)
	}
}
