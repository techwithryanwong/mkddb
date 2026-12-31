package doc

import (
	"context"
	"encoding/json"
	"math"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func testDocHandle(t *testing.T, name string, hooks Hooks) (*CollectionHandle, *storage.DiskEngine) {
	t.Helper()
	cfg := core.DefaultConfig()
	cfg.DataDir = "/test"
	cfg.ReservedDiskBytes = 0
	engine, err := storage.OpenDiskEngineWithOptions(cfg, storage.DiskEngineOptions{VFS: storage.NewMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	if err = engine.CreateCollection(storage.DefaultCollectionOptions(name)); err != nil {
		t.Fatal(err)
	}
	return NewCollectionHandle(name, engine, hooks), engine
}

func registerTestMigrations(t *testing.T, r *SchemaRegistry) {
	t.Helper()
	for ver := uint32(1); ver <= 2; ver++ {
		name := string(rune('a' + ver))
		err := r.Register(name, func(d core.Document) (core.Document, error) {
			return append(d, core.Field{Key: name, Value: core.Value{Kind: core.KindBool, Bool: true}}), nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err = r.AddMigration(Migration{FromVersion: ver, ToVersion: ver + 1, Transform: name}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSchemaUpcastAndResume(t *testing.T) {
	ctx := context.Background()
	registry := NewSchemaRegistry(1)
	registerTestMigrations(t, registry)
	h, store := testDocHandle(t, "db.docs", Hooks{Schema: registry})
	for range 3 {
		if _, err := h.InsertOne(ctx, core.Document{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := registry.SetVersion(3); err != nil {
		t.Fatal(err)
	}
	rows, err := h.FindAll(ctx, nil, FindOptions{})
	if err != nil || len(rows) != 3 {
		t.Fatalf("rows %v %v", rows, err)
	}
	for _, row := range rows {
		if v, _ := documentSchemaVersion(row); v != 3 {
			t.Fatalf("version %d", v)
		}
		for _, field := range []string{"b", "c"} {
			if v, _ := codec.Get(row, field); !v.Bool {
				t.Fatalf("missing %s", field)
			}
		}
	}
	raw, _, err := store.GetDoc(h.Name, 1, storage.SnapshotTS(math.MaxUint64))
	if err != nil {
		t.Fatal(err)
	}
	old, err := codec.DecodeBSON(raw.Bytes)
	if v, _ := documentSchemaVersion(old); err != nil || v != 1 {
		t.Fatalf("persisted v%d %v", v, err)
	}
	state := BackfillState{Collection: h, BatchRows: 1}
	if err = state.Step(); err != nil {
		t.Fatal(err)
	}
	checkpoint, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	var resumed BackfillState
	if err = json.Unmarshal(checkpoint, &resumed); err != nil {
		t.Fatal(err)
	}
	resumed.Collection = h
	resumed.Paused = true
	if err = resumed.Step(); err != nil || resumed.Scanned != 1 {
		t.Fatalf("paused %+v %v", resumed, err)
	}
	resumed.Paused = false
	for !resumed.Done {
		if err = resumed.Step(); err != nil {
			t.Fatal(err)
		}
	}
	if resumed.Migrated != 3 {
		t.Fatalf("state %+v", resumed)
	}
	again := BackfillState{Collection: h}
	if err = again.Step(); err != nil || again.Migrated != 0 || !again.Done {
		t.Fatalf("idempotent %+v %v", again, err)
	}
}
