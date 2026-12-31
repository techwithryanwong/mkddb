package doc_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func mustOpenCatalog(t *testing.T, dir string) *doc.Catalog {
	t.Helper()
	cat, err := doc.OpenCatalog(dir)
	if err != nil {
		t.Fatalf("OpenCatalog(%q): %v", dir, err)
	}
	return cat
}

func mustCreateCollection(t *testing.T, cat *doc.Catalog, db, coll string, opts doc.CollectionOptions) *doc.Collection {
	t.Helper()
	col, err := cat.CreateCollection(db, coll, opts)
	if err != nil {
		t.Fatalf("CreateCollection(%s.%s): %v", db, coll, err)
	}
	return col
}

func TestCatalogCreateDropRenamePersistence(t *testing.T) {
	root := t.TempDir()
	cat := mustOpenCatalog(t, root)
	if _, err := doc.OpenCatalog(""); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("OpenCatalog empty dir err=%v want validation", err)
	}
	if _, err := doc.OpenCollection(root, "missing"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("OpenCollection missing err=%v want not_found", err)
	}

	if err := cat.CreateDatabase("app"); err != nil {
		t.Fatal(err)
	}
	if got := cat.GlobalEpoch(); got != 1 {
		t.Fatalf("epoch after CreateDatabase = %d, want 1", got)
	}
	epoch := cat.GlobalEpoch()
	if err := cat.CreateDatabase("app"); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("duplicate CreateDatabase err=%v want conflict", err)
	}
	if cat.GlobalEpoch() != epoch {
		t.Fatalf("duplicate CreateDatabase bumped epoch to %d", cat.GlobalEpoch())
	}

	opts := doc.DefaultCollectionOptions("users")
	opts.Validator = `{"bsonType":"object"}`
	users := mustCreateCollection(t, cat, "app", "users", opts)
	if users.ID == 0 || users.DB != "app" || users.Name() != "users" {
		t.Fatalf("unexpected created collection: %+v", users)
	}
	if users.Epoch() != cat.GlobalEpoch() || users.Epoch() <= epoch {
		t.Fatalf("collection epoch %d, global %d, previous %d", users.Epoch(), cat.GlobalEpoch(), epoch)
	}
	if users.Options.Name != "users" || users.Options.Validator != opts.Validator {
		t.Fatalf("collection options not preserved: %+v", users.Options)
	}
	createEpoch := cat.GlobalEpoch()
	if _, err := cat.CreateCollection("app", "users", doc.DefaultCollectionOptions("users")); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("duplicate CreateCollection err=%v want duplicate_key", err)
	}
	if cat.GlobalEpoch() != createEpoch {
		t.Fatalf("duplicate CreateCollection bumped epoch to %d", cat.GlobalEpoch())
	}

	accounts := mustCreateCollection(t, cat, "app", "accounts", doc.DefaultCollectionOptions("accounts"))
	zebra := mustCreateCollection(t, cat, "app", "zebra", doc.DefaultCollectionOptions("zebra"))
	if accounts.ID == users.ID || zebra.ID == users.ID || zebra.ID == accounts.ID {
		t.Fatalf("collection IDs not unique: %d %d %d", users.ID, accounts.ID, zebra.ID)
	}
	if got, want := cat.ListDatabases(), []string{"app"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("ListDatabases = %v, want %v", got, want)
	}
	if got, want := cat.ListCollections("app"), []string{"accounts", "users", "zebra"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("ListCollections = %v, want %v", got, want)
	}
	if got := cat.ListCollections("missing"); len(got) != 0 {
		t.Fatalf("ListCollections(missing) = %v", got)
	}

	m, err := storage.LoadManifest(filepath.Join(root, "app", "users"))
	if err != nil || m == nil {
		t.Fatalf("LoadManifest users: %+v, %v", m, err)
	}
	if m.CollectionID != users.ID || m.Name != "app.users" || m.CatalogEpoch != users.Epoch() || m.SchemaVersion != 1 {
		t.Fatalf("manifest = %+v", m)
	}
	var manifestOpts doc.CollectionOptions
	if err := json.Unmarshal(m.Options, &manifestOpts); err != nil {
		t.Fatalf("manifest options: %v", err)
	}
	if manifestOpts.Validator != opts.Validator || manifestOpts.ConflictPolicy != doc.ConflictReject {
		t.Fatalf("manifest options = %+v", manifestOpts)
	}

	reopened := mustOpenCatalog(t, root)
	if reopened.GlobalEpoch() != cat.GlobalEpoch() {
		t.Fatalf("reopened epoch = %d, want %d", reopened.GlobalEpoch(), cat.GlobalEpoch())
	}
	gotUsers, err := reopened.GetCollection("app", "users")
	if err != nil {
		t.Fatal(err)
	}
	if gotUsers.ID != users.ID || gotUsers.Epoch() != users.Epoch() || gotUsers.DB != "app" ||
		!reflect.DeepEqual(gotUsers.Options, users.Options) {
		t.Fatalf("reopened users = %+v, want ID=%d epoch=%d opts=%+v", gotUsers, users.ID, users.Epoch(), users.Options)
	}
	// New IDs must continue past all persisted IDs after reopen.
	zeta := mustCreateCollection(t, reopened, "app", "zeta", doc.DefaultCollectionOptions("zeta"))
	if zeta.ID <= zebra.ID {
		t.Fatalf("post-reopen ID %d not greater than previous max %d", zeta.ID, zebra.ID)
	}
	if reopened.GlobalEpoch() <= cat.GlobalEpoch() {
		t.Fatalf("epoch did not advance after reopen: %d <= %d", reopened.GlobalEpoch(), cat.GlobalEpoch())
	}
}

func TestCollectionOptionsValidateAndCatalogNormalization(t *testing.T) {
	opts := doc.CollectionOptions{Name: "docs"}
	if err := opts.Validate(); err != nil {
		t.Fatal(err)
	}
	if opts.HotMaxBytes != core.DefaultHotMaxBytes || opts.DocMaxBytes != core.MaxDocumentBytes ||
		opts.Durability != core.DurabilityBalanced || opts.ConflictPolicy != doc.ConflictReject ||
		opts.SchemaVersion != 1 || opts.StorageMode != doc.StorageHybrid {
		t.Fatalf("zero-value options not normalized: %+v", opts)
	}
	if (*doc.CollectionOptions)(nil).Validate() == nil || !core.IsKind((*doc.CollectionOptions)(nil).Validate(), core.KindValidation) {
		t.Fatal("nil options must fail validation")
	}

	expire := int64(60)
	valid := doc.CollectionOptions{
		Name:           "metrics",
		HotMaxBytes:    1024,
		DocMaxBytes:    4096,
		Durability:     core.DurabilityStrict,
		Validator:      `{"type":"object"}`,
		StorageMode:    doc.StorageLSM,
		AllowWarmTier:  true,
		SchemaVersion:  3,
		ConflictPolicy: doc.ConflictCustom,
		FieldConflictPolicies: []doc.FieldConflictPolicy{
			{Path: "nested.value", Policy: doc.ConflictLWW, CRDTType: "lww_register"},
		},
		TimeSeries: &doc.TimeSeriesOptions{
			TimeField: "ts", MetaField: "sensor", Granularity: "minutes",
			BucketSpanSecs: 60, ExpireAfterSeconds: &expire,
		},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid options rejected: %v", err)
	}

	bad := []struct {
		name string
		mut  func(*doc.CollectionOptions)
	}{
		{"empty name", func(o *doc.CollectionOptions) { o.Name = "" }},
		{"negative hot", func(o *doc.CollectionOptions) { o.HotMaxBytes = -1 }},
		{"negative doc", func(o *doc.CollectionOptions) { o.DocMaxBytes = -1 }},
		{"hot greater than doc", func(o *doc.CollectionOptions) { o.HotMaxBytes = 8192; o.DocMaxBytes = 4096 }},
		{"doc over limit", func(o *doc.CollectionOptions) { o.HotMaxBytes = 1024; o.DocMaxBytes = core.MaxDocumentBytes + 1 }},
		{"invalid durability", func(o *doc.CollectionOptions) { o.Durability = core.DurabilityLevel("bogus") }},
		{"invalid storage mode", func(o *doc.CollectionOptions) { o.StorageMode = doc.StorageMode(99) }},
		{"invalid conflict policy", func(o *doc.CollectionOptions) { o.ConflictPolicy = doc.ConflictPolicy("bogus") }},
		{"field policy empty path", func(o *doc.CollectionOptions) {
			o.FieldConflictPolicies = []doc.FieldConflictPolicy{{Path: "", Policy: doc.ConflictLWW}}
		}},
		{"field policy bad path", func(o *doc.CollectionOptions) {
			o.FieldConflictPolicies = []doc.FieldConflictPolicy{{Path: "a..b", Policy: doc.ConflictLWW}}
		}},
		{"field policy dollar path", func(o *doc.CollectionOptions) {
			o.FieldConflictPolicies = []doc.FieldConflictPolicy{{Path: "$bad", Policy: doc.ConflictLWW}}
		}},
		{"field policy bad enum", func(o *doc.CollectionOptions) {
			o.FieldConflictPolicies = []doc.FieldConflictPolicy{{Path: "a", Policy: doc.ConflictPolicy("bogus")}}
		}},
		{"field policy empty enum", func(o *doc.CollectionOptions) {
			o.FieldConflictPolicies = []doc.FieldConflictPolicy{{Path: "a"}}
		}},
		{"time-series missing timeField", func(o *doc.CollectionOptions) {
			o.TimeSeries = &doc.TimeSeriesOptions{TimeField: ""}
		}},
		{"time-series equal fields", func(o *doc.CollectionOptions) {
			o.TimeSeries = &doc.TimeSeriesOptions{TimeField: "ts", MetaField: "ts"}
		}},
		{"time-series bad granularity", func(o *doc.CollectionOptions) {
			o.TimeSeries = &doc.TimeSeriesOptions{TimeField: "ts", Granularity: "weeks"}
		}},
		{"time-series negative expiry", func(o *doc.CollectionOptions) {
			neg := int64(-1)
			o.TimeSeries = &doc.TimeSeriesOptions{TimeField: "ts", ExpireAfterSeconds: &neg}
		}},
		{"time-series dollar meta", func(o *doc.CollectionOptions) {
			o.TimeSeries = &doc.TimeSeriesOptions{TimeField: "ts", MetaField: "$bad"}
		}},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			o := valid
			o.FieldConflictPolicies = append([]doc.FieldConflictPolicy(nil), valid.FieldConflictPolicies...)
			ts := *valid.TimeSeries
			o.TimeSeries = &ts
			tc.mut(&o)
			if err := o.Validate(); err == nil || !core.IsKind(err, core.KindValidation) {
				t.Fatalf("Validate err=%v want KindValidation (opts=%+v)", err, o)
			}
		})
	}

	root := t.TempDir()
	cat := mustOpenCatalog(t, root)
	// Invalid options must not create a database/collection or bump epoch.
	invalid := doc.DefaultCollectionOptions("bad")
	invalid.HotMaxBytes = invalid.DocMaxBytes + 1
	if _, err := cat.CreateCollection("app", "bad", invalid); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid options err=%v want validation", err)
	}
	if _, err := cat.GetCollection("app", "bad"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("invalid collection was persisted: %v", err)
	}
	if cat.GlobalEpoch() != 0 || len(cat.ListDatabases()) != 0 || len(cat.Collections()) != 0 {
		t.Fatalf("failed create mutated catalog: epoch=%d dbs=%v colls=%v", cat.GlobalEpoch(), cat.ListDatabases(), cat.Collections())
	}

	// Zero-valued options are normalized before persistence.
	normalized := mustCreateCollection(t, cat, "app", "normalized", doc.CollectionOptions{})
	if normalized.Name() != "normalized" || normalized.Options.Name != "normalized" {
		t.Fatalf("normalized name = %q / %q", normalized.Name(), normalized.Options.Name)
	}
	if normalized.Options.HotMaxBytes != core.DefaultHotMaxBytes || normalized.Options.DocMaxBytes != core.MaxDocumentBytes ||
		normalized.Options.Durability != core.DurabilityBalanced || normalized.Options.ConflictPolicy != doc.ConflictReject ||
		normalized.Options.SchemaVersion != 1 {
		t.Fatalf("catalog did not normalize options: %+v", normalized.Options)
	}

	// Explicit valid options survive reopen unchanged.
	explicit := doc.CollectionOptions{
		Name:           "configured",
		HotMaxBytes:    2048,
		DocMaxBytes:    8192,
		Durability:     core.DurabilityFast,
		Validator:      `{"required":["x"]}`,
		StorageMode:    doc.StorageLSM,
		AllowWarmTier:  false,
		SchemaVersion:  6,
		ConflictPolicy: doc.ConflictMergeOps,
		FieldConflictPolicies: []doc.FieldConflictPolicy{
			{Path: "a.b", Policy: doc.ConflictReject},
		},
	}
	created := mustCreateCollection(t, cat, "app", "configured", explicit)
	if !reflect.DeepEqual(created.Options, explicit) {
		t.Fatalf("explicit options = %+v, want %+v", created.Options, explicit)
	}
	reopened := mustOpenCatalog(t, root)
	got, err := reopened.GetCollection("app", "configured")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Options, explicit) {
		t.Fatalf("reopened explicit options = %+v, want %+v", got.Options, explicit)
	}
	// Mutating a returned handle's options must not mutate catalog state.
	got.Options.FieldConflictPolicies[0].Path = "mutated"
	got.Options.Validator = "mutated"
	again, err := reopened.GetCollection("app", "configured")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(again.Options, explicit) {
		t.Fatalf("catalog options mutated via handle: %+v", again.Options)
	}
}

func TestCatalogRenameDropAndValidation(t *testing.T) {
	root := t.TempDir()
	cat := mustOpenCatalog(t, root)
	oldCol := mustCreateCollection(t, cat, "app", "old", doc.DefaultCollectionOptions("old"))
	marker := filepath.Join(root, "app", "old", "payload.marker")
	if err := os.WriteFile(marker, []byte("payload"), 0600); err != nil {
		t.Fatal(err)
	}
	mustCreateCollection(t, cat, "app", "target", doc.DefaultCollectionOptions("target"))

	epoch := cat.GlobalEpoch()
	if err := cat.RenameCollection("app", "old", "target"); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("rename to existing err=%v want duplicate_key", err)
	}
	if err := cat.RenameCollection("app", "missing", "other"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("rename missing err=%v want not_found", err)
	}
	for _, badName := range []string{"", "bad/name", "$bad", "system.users", "sessions"} {
		if err := cat.RenameCollection("app", "old", badName); !core.IsKind(err, core.KindValidation) {
			t.Fatalf("rename to %q err=%v want validation", badName, err)
		}
	}
	if cat.GlobalEpoch() != epoch {
		t.Fatalf("failed renames bumped epoch %d -> %d", epoch, cat.GlobalEpoch())
	}
	if _, err := cat.GetCollection("app", "old"); err != nil {
		t.Fatalf("old collection disappeared after failed rename: %v", err)
	}

	if err := cat.RenameCollection("app", "old", "new"); err != nil {
		t.Fatal(err)
	}
	renameEpoch := cat.GlobalEpoch()
	if renameEpoch <= epoch {
		t.Fatalf("rename epoch %d not greater than %d", renameEpoch, epoch)
	}
	if _, err := cat.GetCollection("app", "old"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("old name still present: %v", err)
	}
	renamed, err := cat.GetCollection("app", "new")
	if err != nil {
		t.Fatal(err)
	}
	if renamed.ID != oldCol.ID || renamed.Name() != "new" || renamed.Options.Name != "new" || renamed.Epoch() != renameEpoch {
		t.Fatalf("renamed collection = %+v", renamed)
	}
	if data, err := os.ReadFile(filepath.Join(root, "app", "new", "payload.marker")); err != nil || string(data) != "payload" {
		t.Fatalf("renamed payload missing: %q %v", data, err)
	}
	if _, err := os.Stat(filepath.Join(root, "app", "old")); !os.IsNotExist(err) {
		t.Fatalf("old collection directory survived rename: %v", err)
	}
	m, err := storage.LoadManifest(filepath.Join(root, "app", "new"))
	if err != nil || m == nil || m.CollectionID != oldCol.ID || m.Name != "app.new" || m.CatalogEpoch != renameEpoch {
		t.Fatalf("renamed manifest = %+v, %v", m, err)
	}

	epoch = cat.GlobalEpoch()
	if err := cat.DropCollection("app", "missing"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("drop missing err=%v want not_found", err)
	}
	for _, ns := range [][2]string{{"admin", "system.users"}, {"app", "system.profile"}, {"app", "sessions"}} {
		if err := cat.DropCollection(ns[0], ns[1]); !core.IsKind(err, core.KindValidation) {
			t.Fatalf("drop reserved %s.%s err=%v want validation", ns[0], ns[1], err)
		}
	}
	if cat.GlobalEpoch() != epoch {
		t.Fatalf("failed drops bumped epoch to %d", cat.GlobalEpoch())
	}
	if err := cat.DropCollection("app", "target"); err != nil {
		t.Fatal(err)
	}
	if cat.GlobalEpoch() <= epoch {
		t.Fatalf("drop epoch %d not greater than %d", cat.GlobalEpoch(), epoch)
	}
	if _, err := cat.GetCollection("app", "target"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("dropped collection still resolvable: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "app", "target")); !os.IsNotExist(err) {
		t.Fatalf("dropped collection directory survived: %v", err)
	}

	reopened := mustOpenCatalog(t, root)
	if _, err := reopened.GetCollection("app", "new"); err != nil {
		t.Fatalf("renamed collection lost after reopen: %v", err)
	}
	if _, err := reopened.GetCollection("app", "target"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("dropped collection resurrected: %v", err)
	}
	if got, want := reopened.ListCollections("app"), []string{"new"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("reopened collections = %v, want %v", got, want)
	}

	// Database drop validates names, removes collections, and is persistent.
	for _, reserved := range []string{"admin", "local", "config", "encryption"} {
		if err := reopened.CreateDatabase(reserved); !core.IsKind(err, core.KindValidation) {
			t.Fatalf("CreateDatabase(%q) err=%v want validation", reserved, err)
		}
		if err := reopened.DropDatabase(reserved); !core.IsKind(err, core.KindValidation) {
			t.Fatalf("DropDatabase(%q) err=%v want validation", reserved, err)
		}
	}
	mustCreateCollection(t, reopened, "tempdb", "c1", doc.DefaultCollectionOptions("c1"))
	epoch = reopened.GlobalEpoch()
	if err := reopened.DropDatabase("tempdb"); err != nil {
		t.Fatal(err)
	}
	if reopened.GlobalEpoch() <= epoch {
		t.Fatalf("DropDatabase did not bump epoch")
	}
	if _, err := reopened.GetCollection("tempdb", "c1"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("dropped database collection still present: %v", err)
	}
	if got := reopened.ListDatabases(); !reflect.DeepEqual(got, []string{"app"}) {
		t.Fatalf("ListDatabases after drop = %v", got)
	}
	epoch = reopened.GlobalEpoch()
	if err := reopened.DropDatabase("tempdb"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("second DropDatabase err=%v want not_found", err)
	}
	if reopened.GlobalEpoch() != epoch {
		t.Fatalf("failed DropDatabase bumped epoch")
	}
	final := mustOpenCatalog(t, root)
	if _, err := final.GetCollection("app", "new"); err != nil {
		t.Fatalf("final reopen lost collection: %v", err)
	}
	if got := final.ListDatabases(); !reflect.DeepEqual(got, []string{"app"}) {
		t.Fatalf("final ListDatabases = %v", got)
	}
}

func TestCatalogCollModOptionsAndEpoch(t *testing.T) {
	root := t.TempDir()
	cat := mustOpenCatalog(t, root)
	opts := doc.DefaultCollectionOptions("users")
	opts.SchemaVersion = 2
	col := mustCreateCollection(t, cat, "app", "users", opts)
	epoch := cat.GlobalEpoch()

	if err := cat.CollMod("app", "missing", &opts); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("CollMod missing err=%v want not_found", err)
	}
	badSchema := col.Options
	badSchema.SchemaVersion = 1
	if err := cat.CollMod("app", "users", &badSchema); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("CollMod schema decrease err=%v want validation", err)
	}
	badSize := col.Options
	badSize.SchemaVersion = 3
	badSize.HotMaxBytes = badSize.DocMaxBytes + 1
	if err := cat.CollMod("app", "users", &badSize); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("CollMod invalid size err=%v want validation", err)
	}
	badTS := col.Options
	badTS.SchemaVersion = 3
	badTS.TimeSeries = &doc.TimeSeriesOptions{TimeField: "ts"}
	if err := cat.CollMod("app", "users", &badTS); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("CollMod regular->time-series err=%v want validation", err)
	}
	if cat.GlobalEpoch() != epoch {
		t.Fatalf("failed CollMod bumped epoch %d -> %d", epoch, cat.GlobalEpoch())
	}

	next := col.Options
	next.SchemaVersion = 3
	next.HotMaxBytes = 2048
	next.DocMaxBytes = 8192
	next.ConflictPolicy = doc.ConflictLWW
	next.Validator = `{"bsonType":"object"}`
	next.FieldConflictPolicies = []doc.FieldConflictPolicy{{Path: "name", Policy: doc.ConflictReject}}
	if err := cat.CollMod("app", "users", &next); err != nil {
		t.Fatal(err)
	}
	collModEpoch := cat.GlobalEpoch()
	if collModEpoch <= epoch {
		t.Fatalf("CollMod epoch %d not greater than %d", collModEpoch, epoch)
	}
	got, err := cat.GetCollection("app", "users")
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != col.ID || got.Epoch() != collModEpoch || !reflect.DeepEqual(got.Options, next) {
		t.Fatalf("collection after collMod = %+v, want options %+v", got, next)
	}
	m, err := storage.LoadManifest(filepath.Join(root, "app", "users"))
	if err != nil || m == nil || m.SchemaVersion != 3 || m.CatalogEpoch != collModEpoch {
		t.Fatalf("manifest after collMod = %+v, %v", m, err)
	}
	var manifestOpts doc.CollectionOptions
	if err := json.Unmarshal(m.Options, &manifestOpts); err != nil {
		t.Fatal(err)
	}
	if manifestOpts.SchemaVersion != 3 || manifestOpts.ConflictPolicy != doc.ConflictLWW ||
		manifestOpts.HotMaxBytes != 2048 || manifestOpts.DocMaxBytes != 8192 {
		t.Fatalf("manifest options = %+v", manifestOpts)
	}

	// nil opts still bumps epoch but leaves options intact.
	if err := cat.CollMod("app", "users", nil); err != nil {
		t.Fatal(err)
	}
	nilEpoch := cat.GlobalEpoch()
	if nilEpoch <= collModEpoch {
		t.Fatalf("CollMod nil opts did not bump epoch")
	}
	got2, err := cat.GetCollection("app", "users")
	if err != nil {
		t.Fatal(err)
	}
	if got2.Epoch() != nilEpoch || !reflect.DeepEqual(got2.Options, next) {
		t.Fatalf("collection after nil collMod = %+v", got2)
	}

	// Reserved namespaces are DDL-protected.
	if err := cat.CollMod("app", "system.profile", &next); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("CollMod reserved collection err=%v want validation", err)
	}
	if err := cat.CollMod("admin", "system.users", &next); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("CollMod reserved database err=%v want validation", err)
	}

	reopened := mustOpenCatalog(t, root)
	persisted, err := reopened.GetCollection("app", "users")
	if err != nil {
		t.Fatal(err)
	}
	if persisted.ID != col.ID || persisted.Epoch() != nilEpoch || !reflect.DeepEqual(persisted.Options, next) {
		t.Fatalf("reopened collection = %+v, want epoch %d opts %+v", persisted, nilEpoch, next)
	}

	// Time-series collMod validation and runtime update.
	tsOpts := doc.DefaultCollectionOptions("metrics")
	tsOpts.TimeSeries = &doc.TimeSeriesOptions{TimeField: "ts", MetaField: "sensor", Granularity: "seconds", BucketSpanSecs: 60}
	tsCol := mustCreateCollection(t, reopened, "app", "metrics", tsOpts)
	tsEpoch := reopened.GlobalEpoch()
	badMeta := tsCol.Options
	badMeta.TimeSeries = &doc.TimeSeriesOptions{TimeField: "ts", MetaField: "other", Granularity: "seconds", BucketSpanSecs: 60}
	if err := reopened.CollMod("app", "metrics", &badMeta); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("CollMod immutable metaField err=%v want validation", err)
	}
	badTime := tsCol.Options
	badTime.TimeSeries = &doc.TimeSeriesOptions{TimeField: "other", MetaField: "sensor", Granularity: "seconds", BucketSpanSecs: 60}
	if err := reopened.CollMod("app", "metrics", &badTime); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("CollMod immutable timeField err=%v want validation", err)
	}
	toRegular := tsCol.Options
	toRegular.TimeSeries = nil
	if err := reopened.CollMod("app", "metrics", &toRegular); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("CollMod time-series->regular err=%v want validation", err)
	}
	if reopened.GlobalEpoch() != tsEpoch {
		t.Fatalf("failed time-series CollMod bumped epoch")
	}
	expire := int64(120)
	goodTS := tsCol.Options
	goodTS.TimeSeries = &doc.TimeSeriesOptions{
		TimeField: "ts", MetaField: "sensor", Granularity: "seconds",
		BucketSpanSecs: 60, ExpireAfterSeconds: &expire,
	}
	if err := reopened.CollMod("app", "metrics", &goodTS); err != nil {
		t.Fatal(err)
	}
	gotTS, err := reopened.GetCollection("app", "metrics")
	if err != nil {
		t.Fatal(err)
	}
	if gotTS.Epoch() != reopened.GlobalEpoch() || gotTS.Options.TimeSeries == nil ||
		gotTS.Options.TimeSeries.ExpireAfterSeconds == nil || *gotTS.Options.TimeSeries.ExpireAfterSeconds != 120 {
		t.Fatalf("time-series after collMod = %+v", gotTS)
	}
	if rtOpts := gotTS.TimeSeries().Options(); rtOpts.TimeSeries == nil ||
		rtOpts.TimeSeries.ExpireAfterSeconds == nil || *rtOpts.TimeSeries.ExpireAfterSeconds != 120 {
		t.Fatalf("time-series runtime not updated: %+v", rtOpts)
	}
}

func TestCatalogEpochMonotonicAndCollectionEpochHelpers(t *testing.T) {
	root := t.TempDir()
	cat := mustOpenCatalog(t, root)
	expectEpoch := func(want uint64, op string) {
		t.Helper()
		if got := cat.GlobalEpoch(); got != want {
			t.Fatalf("epoch after %s = %d, want %d", op, got, want)
		}
	}
	expectEpoch(0, "open")
	if err := cat.CreateDatabase("a"); err != nil {
		t.Fatal(err)
	}
	expectEpoch(1, "CreateDatabase")
	c1 := mustCreateCollection(t, cat, "a", "c1", doc.DefaultCollectionOptions("c1"))
	expectEpoch(2, "CreateCollection c1")
	if c1.Epoch() != 2 {
		t.Fatalf("c1 epoch = %d, want 2", c1.Epoch())
	}
	_ = mustCreateCollection(t, cat, "a", "c2", doc.DefaultCollectionOptions("c2"))
	expectEpoch(3, "CreateCollection c2")
	if err := cat.RenameCollection("a", "c1", "c1r"); err != nil {
		t.Fatal(err)
	}
	expectEpoch(4, "RenameCollection")
	c1r, err := cat.GetCollection("a", "c1r")
	if err != nil || c1r.Epoch() != 4 {
		t.Fatalf("c1r epoch %v err=%v, want 4", c1r, err)
	}
	c2, err := cat.GetCollection("a", "c2")
	if err != nil {
		t.Fatal(err)
	}
	next := c2.Options
	next.SchemaVersion = 2
	if err := cat.CollMod("a", "c2", &next); err != nil {
		t.Fatal(err)
	}
	expectEpoch(5, "CollMod")
	// Failures are no-ops for the global epoch.
	_, _ = cat.CreateCollection("a", "c2", doc.DefaultCollectionOptions("c2"))
	_ = cat.RenameCollection("a", "missing", "x")
	_ = cat.DropCollection("a", "missing")
	_ = cat.CreateDatabase("a")
	_ = cat.CollMod("a", "c2", &doc.CollectionOptions{Name: "c2", SchemaVersion: 1})
	expectEpoch(5, "failed mutations")

	if err := cat.DropCollection("a", "c2"); err != nil {
		t.Fatal(err)
	}
	expectEpoch(6, "DropCollection")
	if err := cat.CreateDatabase("a"); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("existing db err=%v want conflict", err)
	}
	recreated := mustCreateCollection(t, cat, "a", "c2", doc.DefaultCollectionOptions("c2"))
	expectEpoch(7, "recreate c2")
	if recreated.ID <= c2.ID || recreated.Epoch() != 7 {
		t.Fatalf("recreated c2 ID=%d epoch=%d, old ID=%d", recreated.ID, recreated.Epoch(), c2.ID)
	}
	if err := cat.DropDatabase("a"); err != nil {
		t.Fatal(err)
	}
	expectEpoch(8, "DropDatabase")

	// Handle-level epoch helpers are local and synchronized.
	cur := c1r.Epoch()
	c1r.SetEpoch(cur + 10)
	if got := c1r.Epoch(); got != cur+10 {
		t.Fatalf("SetEpoch got %d, want %d", got, cur+10)
	}
	if got := c1r.BumpEpoch(); got != cur+11 || c1r.Epoch() != cur+11 {
		t.Fatalf("BumpEpoch got %d/%d, want %d", got, c1r.Epoch(), cur+11)
	}
	if c1r.Name() != "c1r" || c1r.DB != "a" || c1r.ID != c1.ID {
		t.Fatalf("handle identity changed: %+v", c1r)
	}

	reopened := mustOpenCatalog(t, root)
	if reopened.GlobalEpoch() != 8 {
		t.Fatalf("reopened epoch = %d, want 8", reopened.GlobalEpoch())
	}
	if err := reopened.CreateDatabase("b"); err != nil {
		t.Fatal(err)
	}
	if reopened.GlobalEpoch() != 9 {
		t.Fatalf("post-reopen epoch = %d, want 9", reopened.GlobalEpoch())
	}
	created := mustCreateCollection(t, reopened, "b", "c", doc.DefaultCollectionOptions("c"))
	if created.ID <= recreated.ID || created.Epoch() != 10 || reopened.GlobalEpoch() != 10 {
		t.Fatalf("post-reopen create ID=%d epoch=%d global=%d, want ID>%d epoch=10", created.ID, created.Epoch(), reopened.GlobalEpoch(), recreated.ID)
	}
	final := mustOpenCatalog(t, root)
	if final.GlobalEpoch() != 10 {
		t.Fatalf("final reopen epoch = %d, want 10", final.GlobalEpoch())
	}
}

func TestCatalogSystemAndReservedCollections(t *testing.T) {
	root := t.TempDir()
	cat := mustOpenCatalog(t, root)
	badNamespaces := [][2]string{
		{"admin", "system.users"},
		{"local", "oplog.rs"},
		{"app", "system.profile"},
		{"app", "system.indexes"},
		{"app", "sessions"},
		{"app", "sync_sessions"},
		{"bad/name", "ok"},
		{"app", "bad$name"},
	}
	for _, ns := range badNamespaces {
		if _, err := cat.CreateCollection(ns[0], ns[1], doc.DefaultCollectionOptions(ns[1])); !core.IsKind(err, core.KindValidation) {
			t.Fatalf("CreateCollection(%s.%s) err=%v want validation", ns[0], ns[1], err)
		}
	}
	if cat.GlobalEpoch() != 0 || len(cat.Collections()) != 0 {
		t.Fatalf("reserved/invalid create mutated catalog: %+v", cat.Collections())
	}

	sysOpts := doc.DefaultCollectionOptions("system.users")
	sys, err := cat.CreateSystemCollection("admin", "system.users", sysOpts)
	if err != nil {
		t.Fatal(err)
	}
	if sys.ID == 0 || sys.DB != "admin" || sys.Name() != "system.users" || sys.Epoch() != cat.GlobalEpoch() {
		t.Fatalf("system collection = %+v", sys)
	}
	sysEpoch := cat.GlobalEpoch()
	again, err := cat.CreateSystemCollection("admin", "system.users", doc.CollectionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if again.ID != sys.ID || again.Epoch() != sys.Epoch() || cat.GlobalEpoch() != sysEpoch {
		t.Fatalf("repeat CreateSystemCollection changed state: first=%+v second=%+v epoch=%d want=%d", sys, again, cat.GlobalEpoch(), sysEpoch)
	}

	reserved, err := cat.CreateReservedCollection("app", "sessions", doc.CollectionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if reserved.DB != "app" || reserved.Name() != "sessions" || reserved.Options.SchemaVersion != 1 {
		t.Fatalf("reserved collection = %+v", reserved)
	}
	reservedAgain, err := cat.CreateReservedCollection("app", "sessions", doc.DefaultCollectionOptions("sessions"))
	if err != nil || reservedAgain.ID != reserved.ID || reservedAgain.Epoch() != reserved.Epoch() {
		t.Fatalf("repeat CreateReservedCollection = %+v, %v", reservedAgain, err)
	}

	for _, ns := range [][2]string{{"admin", "system.users"}, {"app", "sessions"}} {
		if err := cat.DropCollection(ns[0], ns[1]); !core.IsKind(err, core.KindValidation) {
			t.Fatalf("DropCollection(%s.%s) err=%v want validation", ns[0], ns[1], err)
		}
	}
	if err := cat.RenameCollection("app", "sessions", "normal"); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("RenameCollection reserved err=%v want validation", err)
	}
	if err := cat.CollMod("admin", "system.users", &sysOpts); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("CollMod reserved err=%v want validation", err)
	}
	if got := cat.ListCollections("admin"); !reflect.DeepEqual(got, []string{"system.users"}) {
		t.Fatalf("admin collections = %v", got)
	}
	if got := cat.ListDatabases(); !reflect.DeepEqual(got, []string{"admin", "app"}) {
		t.Fatalf("databases = %v", got)
	}

	reopened := mustOpenCatalog(t, root)
	gotSys, err := reopened.GetCollection("admin", "system.users")
	if err != nil || gotSys.ID != sys.ID || gotSys.Epoch() != sys.Epoch() {
		t.Fatalf("reopened system collection = %+v, %v", gotSys, err)
	}
	gotReserved, err := reopened.GetCollection("app", "sessions")
	if err != nil || gotReserved.ID != reserved.ID {
		t.Fatalf("reopened reserved collection = %+v, %v", gotReserved, err)
	}
}

func TestOpenCollectionForms(t *testing.T) {
	root := t.TempDir()
	cat := mustOpenCatalog(t, root)
	defaultCol := mustCreateCollection(t, cat, "default", "docs", doc.DefaultCollectionOptions("docs"))
	appCol := mustCreateCollection(t, cat, "app", "users", doc.DefaultCollectionOptions("users"))

	byDefault := mustOpenCollection(t, root, "docs")
	if byDefault.ID != defaultCol.ID || byDefault.DB != "default" || byDefault.Name() != "docs" {
		t.Fatalf("OpenCollection(root, docs) = %+v", byDefault)
	}
	byNS := mustOpenCollection(t, root, "app", "users")
	if byNS.ID != appCol.ID || byNS.DB != "app" || byNS.Name() != "users" {
		t.Fatalf("OpenCollection(root, app, users) = %+v", byNS)
	}
	if _, err := doc.OpenCollection(""); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("OpenCollection empty err=%v want validation", err)
	}
	if _, err := doc.OpenCollection(root, ""); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("OpenCollection empty name err=%v want validation", err)
	}
	if _, err := doc.OpenCollection(root, "app", "missing"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("OpenCollection missing err=%v want not_found", err)
	}
}

func mustOpenCollection(t *testing.T, args ...interface{}) *doc.Collection {
	t.Helper()
	col, err := doc.OpenCollection(args...)
	if err != nil {
		t.Fatalf("OpenCollection(%v): %v", args, err)
	}
	return col
}

func TestCatalogConcurrentReadsAndDDL(t *testing.T) {
	root := t.TempDir()
	cat := mustOpenCatalog(t, root)
	_ = mustCreateCollection(t, cat, "app", "base", doc.DefaultCollectionOptions("base"))

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = cat.ListDatabases()
					_ = cat.ListCollections("app")
					_ = cat.Collections()
					_ = cat.GlobalEpoch()
					if col, err := cat.GetCollection("app", "base"); err == nil {
						_ = col.Epoch()
						_ = col.Name()
					}
				}
			}
		}()
	}

	for i := 0; i < 12; i++ {
		name := fmt.Sprintf("c%02d", i)
		col, err := cat.CreateCollection("app", name, doc.DefaultCollectionOptions(name))
		if err != nil {
			t.Fatalf("concurrent create %s: %v", name, err)
		}
		next := col.Options
		next.SchemaVersion = 2
		if err := cat.CollMod("app", name, &next); err != nil {
			t.Fatalf("concurrent collMod %s: %v", name, err)
		}
		if i%3 == 0 {
			if err := cat.RenameCollection("app", name, name+"r"); err != nil {
				t.Fatalf("concurrent rename %s: %v", name, err)
			}
		} else if i%4 == 0 {
			if err := cat.DropCollection("app", name); err != nil {
				t.Fatalf("concurrent drop %s: %v", name, err)
			}
		}
	}
	close(stop)
	wg.Wait()

	reopened := mustOpenCatalog(t, root)
	if got, want := reopened.ListCollections("app"), cat.ListCollections("app"); !reflect.DeepEqual(got, want) {
		t.Fatalf("reopened collections = %v, want %v", got, want)
	}
}

func TestCatalogConcurrentInstancesDetectEpochConflict(t *testing.T) {
	root := t.TempDir()
	c1 := mustOpenCatalog(t, root)
	c2 := mustOpenCatalog(t, root)

	if _, err := c1.CreateCollection("app", "first", doc.DefaultCollectionOptions("first")); err != nil {
		t.Fatal(err)
	}
	if _, err := c2.CreateCollection("app", "second", doc.DefaultCollectionOptions("second")); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("stale catalog create err=%v want conflict", err)
	}
	if c2.GlobalEpoch() != c1.GlobalEpoch() {
		t.Fatalf("stale catalog not refreshed: c2=%d c1=%d", c2.GlobalEpoch(), c1.GlobalEpoch())
	}
	if _, err := c2.GetCollection("app", "second"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("conflicting create leaked into catalog: %v", err)
	}
	if _, err := c2.GetCollection("app", "first"); err != nil {
		t.Fatalf("stale catalog did not refresh entries: %v", err)
	}
	if _, err := c2.CreateCollection("app", "second", doc.DefaultCollectionOptions("second")); err != nil {
		t.Fatalf("retry after refresh: %v", err)
	}
	if c2.GlobalEpoch() != 2 {
		t.Fatalf("epoch after retry = %d, want 2", c2.GlobalEpoch())
	}
	if _, err := c1.CreateCollection("app", "third", doc.DefaultCollectionOptions("third")); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("second stale catalog create err=%v want conflict", err)
	}

	reopened := mustOpenCatalog(t, root)
	if got, want := reopened.ListCollections("app"), []string{"first", "second"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("collections after concurrent catalogs = %v, want %v", got, want)
	}
	if reopened.GlobalEpoch() != 2 {
		t.Fatalf("reopened epoch = %d, want 2", reopened.GlobalEpoch())
	}
}

func TestCatalogAtomicWriteFaultRecovery(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission-fault test requires a non-root user")
	}
	root := t.TempDir()
	cat := mustOpenCatalog(t, root)
	if err := cat.CreateDatabase("pre"); err != nil {
		t.Fatal(err)
	}
	baseEpoch := cat.GlobalEpoch()
	if baseEpoch != 1 {
		t.Fatalf("base epoch = %d, want 1", baseEpoch)
	}
	// Make the data directory read-only so publishing the catalog/manifest
	// projections fails after the authoritative DDL WAL record is appended.
	if err := os.Chmod(root, 0555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(root, 0755) })
	if _, err := cat.CreateCollection("app", "docs", doc.DefaultCollectionOptions("docs")); err == nil {
		t.Fatal("expected catalog publish failure")
	}
	if cat.GlobalEpoch() != baseEpoch || len(cat.Collections()) != 0 || len(cat.ListDatabases()) != 1 {
		t.Fatalf("failed publish leaked in-memory state: epoch=%d colls=%v dbs=%v",
			cat.GlobalEpoch(), cat.Collections(), cat.ListDatabases())
	}
	if _, err := cat.GetCollection("app", "docs"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("failed collection resolvable in memory: %v", err)
	}
	if err := os.Chmod(root, 0755); err != nil {
		t.Fatal(err)
	}
	recovered := mustOpenCatalog(t, root)
	if recovered.GlobalEpoch() != baseEpoch+1 || len(recovered.Collections()) != 1 {
		t.Fatalf("recovered catalog = epoch %d colls %v", recovered.GlobalEpoch(), recovered.Collections())
	}
	e := recovered.Collections()[0]
	if e.Database != "app" || e.Name != "docs" {
		t.Fatalf("recovered entry = %+v", e)
	}
	m, err := storage.LoadManifest(filepath.Join(root, "app", "docs"))
	if err != nil || m == nil || m.CollectionID != e.ID || m.Name != "app.docs" || m.CatalogEpoch != e.Epoch {
		t.Fatalf("recovered manifest = %+v, %v", m, err)
	}
	if _, err := os.Stat(filepath.Join(root, "catalog.json")); err != nil {
		t.Fatalf("catalog image not republished: %v", err)
	}
	if _, err := recovered.CreateCollection("app", "more", doc.DefaultCollectionOptions("more")); err != nil {
		t.Fatal(err)
	}
	if recovered.GlobalEpoch() != baseEpoch+2 {
		t.Fatalf("post-recovery epoch = %d, want %d", recovered.GlobalEpoch(), baseEpoch+2)
	}
}
