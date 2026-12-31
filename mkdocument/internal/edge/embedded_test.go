package edge

import (
	"context"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
)

func TestEmbeddedCRUDAndReopen(t *testing.T) {
	for _, mode := range []string{"memory", "disk"} {
		t.Run(mode, func(t *testing.T) {
			path := t.TempDir()
			open := func() (*EmbeddedDB, error) {
				if mode == "memory" {
					return OpenInMemory()
				}
				return OpenEmbedded(path)
			}
			db, err := open()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			ctx := context.Background()
			users := db.Collection("users")
			spec := index.SimpleIndexSpec("name", "name")
			spec.Unique = true
			if err = users.CreateIndex(ctx, spec); err != nil {
				t.Fatal(err)
			}
			d, err := codec.FromJSON(`{"name":"Ada","age":30}`)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = users.InsertOne(ctx, d); err != nil {
				t.Fatal(err)
			}
			if _, err = users.InsertOne(ctx, d); !core.IsKind(err, core.KindDuplicateKey) {
				t.Fatalf("duplicate error %v", err)
			}
			cursor, err := users.Find(ctx, `{"name":"Ada"}`)
			if err != nil {
				t.Fatal(err)
			}
			if result, err := users.UpdateOne(ctx, `{"name":"Ada"}`, `{"$inc":{"age":1}}`); err != nil || result.ModifiedCount != 1 {
				t.Fatalf("update %+v %v", result, err)
			}
			old, ok, err := cursor.Next(ctx)
			age, _ := codec.Get(old, "age")
			if !ok || err != nil || !core.EqualBSON(age, core.Value{Kind: core.KindInt32, Int32: 30}) {
				t.Fatalf("snapshot = %+v %t %v", old, ok, err)
			}
			_ = cursor.Close()
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					c, err := users.Find(ctx, `{"age":31}`)
					if err != nil {
						t.Error(err)
						return
					}
					defer c.Close()
					if _, ok, err := c.Next(ctx); !ok || err != nil {
						t.Errorf("read %t %v", ok, err)
					}
				})
			}
			wg.Wait()
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			if _, err = users.Find(canceled, `{}`); !core.IsKind(err, core.KindTimeout) {
				t.Fatalf("cancel error %v", err)
			}
			if _, err = users.InsertOne(ctx, core.Document{{Key: "name", Value: core.Value{Kind: core.KindString, Str: "persist"}}}); err != nil {
				t.Fatal(err)
			}
			if result, err := users.DeleteOne(ctx, `{"name":"Ada"}`); err != nil || result.DeletedCount != 1 {
				t.Fatalf("delete %+v %v", result, err)
			}
			if err = db.Close(); err != nil {
				t.Fatal(err)
			}
			db, err = open()
			if err != nil {
				t.Fatal(err)
			}
			users = db.Collection("default.users")
			result, err := users.Find(ctx, `{}`)
			if err != nil {
				t.Fatal(err)
			}
			first, ok, err := result.Next(ctx)
			if err != nil || ok != (mode == "disk") {
				t.Fatalf("reopen %+v %t %v", first, ok, err)
			}
			if _, ok, err = result.Next(ctx); ok || err != nil {
				t.Fatalf("extra row %t %v", ok, err)
			}
			if mode == "disk" {
				specs, err := users.ListIndexes(ctx)
				if err != nil || len(specs) != 1 || !specs[0].Unique {
					t.Fatalf("index catalog %+v %v", specs, err)
				}
			}
		})
	}
}
