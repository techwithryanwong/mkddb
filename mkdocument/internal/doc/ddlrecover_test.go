package doc

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func TestDDLRecoverCommittedBeforeCatalogPublish(t *testing.T) {
	root := t.TempDir()
	cat, err := OpenCatalog(root)
	if err != nil {
		t.Fatal(err)
	}
	// Interrupt each operation after the authoritative WAL record and before
	// publishing a manifest/catalog. Reopen twice to check idempotence.
	for _, action := range []string{"create", "rename", "collMod", "drop"} {
		t.Run(action, func(t *testing.T) {
			previous := cat.image()
			next := cat.image()
			next.Epoch++
			switch action {
			case "create":
				next.Entries = []CatalogEntry{{Database: "app", Name: "things", ID: 1, Epoch: next.Epoch, Options: DefaultCollectionOptions("things")}}
				next.NextID = 2
			case "rename":
				next.Entries[0].Name = "new"
				next.Entries[0].Options.Name = "new"
			case "collMod":
				next.Entries[0].Options.SchemaVersion = 2
			case "drop":
				next.Entries = nil
			}
			if len(next.Entries) > 0 {
				next.Entries[0].Epoch = next.Epoch
			}
			data, err := json.Marshal(next)
			if err != nil {
				t.Fatal(err)
			}
			if err = appendCatalogDDL(root, data); err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(cat.path()+".tmp", []byte("partial"), 0600); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				cat, err = OpenCatalog(root)
				if err != nil {
					t.Fatal(err)
				}
				if cat.GlobalEpoch() != next.Epoch || len(cat.Collections()) != len(next.Entries) {
					t.Fatalf("wrong recovered catalog %+v", cat.image())
				}
			}
			if len(next.Entries) > 0 {
				e := next.Entries[0]
				dir := filepath.Join(root, e.Database, e.Name)
				m, err := storage.LoadManifest(dir)
				if err != nil || m == nil || m.CollectionID != e.ID || m.SchemaVersion != uint64(e.Options.SchemaVersion) {
					t.Fatalf("manifest %+v %v", m, err)
				}
				marker := filepath.Join(dir, "test-data")
				if action == "create" {
					if err = os.WriteFile(marker, []byte("persist"), 0600); err != nil {
						t.Fatal(err)
					}
				}
				if data, err := os.ReadFile(marker); err != nil || string(data) != "persist" {
					t.Fatalf("collection payload %q %v", data, err)
				}
			}
			if action == "rename" || action == "drop" {
				e := previous.Entries[0]
				if _, err = os.Stat(filepath.Join(root, e.Database, e.Name)); !os.IsNotExist(err) {
					t.Fatalf("orphan survived: %v", err)
				}
			}
		})
	}
}

func TestDDLRecoversCorruptCatalogAndOrphan(t *testing.T) {
	root := t.TempDir()
	cat, err := OpenCatalog(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = cat.CreateCollection("app", "docs", DefaultCollectionOptions("docs")); err != nil {
		t.Fatal(err)
	}
	orphan := filepath.Join(root, "app", "interrupted")
	if err = os.MkdirAll(orphan, 0755); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(storage.ManifestPath(orphan)+".tmp", []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(cat.path(), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	report, err := ReconcileDDL(root)
	if err != nil || report.OrphansRemoved != 1 {
		t.Fatalf("reconcile %+v %v", report, err)
	}
	recovered, err := OpenCatalog(root)
	if err != nil || len(recovered.Collections()) != 1 {
		t.Fatalf("reopen %v", err)
	}
}
