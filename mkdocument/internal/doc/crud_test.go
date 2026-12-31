package doc

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func crudDiskHandle(t *testing.T, name string, hooks Hooks) (*CollectionHandle, *storage.DiskEngine) {
	t.Helper()
	cfg := core.DefaultConfig()
	cfg.DataDir = "/test"
	cfg.ReservedDiskBytes = 0
	engine, err := storage.OpenDiskEngineWithOptions(cfg, storage.DiskEngineOptions{VFS: storage.NewMemVFS()})
	if err != nil {
		t.Fatal(err)
	}
	if err = engine.CreateCollection(storage.DefaultCollectionOptions(name)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	return NewCollectionHandle(name, engine, hooks), engine
}

func crudDoc(t *testing.T, raw string) core.Document {
	t.Helper()
	d, err := codec.FromJSON(raw)
	if err != nil {
		t.Fatalf("parse document %s: %v", raw, err)
	}
	return d
}

func crudFilter(t *testing.T, raw string) *Filter {
	t.Helper()
	f, err := ParseFilter(raw)
	if err != nil {
		t.Fatalf("parse filter %s: %v", raw, err)
	}
	return f
}

func crudUpdate(t *testing.T, raw string) *UpdateSpec {
	t.Helper()
	u, err := ParseUpdate(raw, nil)
	if err != nil {
		t.Fatalf("parse update %s: %v", raw, err)
	}
	return u
}

func crudInt(t *testing.T, v core.Value, ok bool, label string) int64 {
	t.Helper()
	if !ok {
		t.Fatalf("%s missing", label)
	}
	n, ok := mqExactInt64(v)
	if !ok {
		t.Fatalf("%s not an integer: %v", label, v)
	}
	return n
}

func crudIDs(t *testing.T, docs []core.Document) []int64 {
	t.Helper()
	ids := make([]int64, 0, len(docs))
	for _, d := range docs {
		v, ok := codec.Get(d, "_id")
		ids = append(ids, crudInt(t, v, ok, "_id"))
	}
	return ids
}

func crudSortedIDs(t *testing.T, docs []core.Document) []int64 {
	t.Helper()
	ids := crudIDs(t, docs)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func crudIntsEqual(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func crudRequireIDs(t *testing.T, docs []core.Document, want ...int64) {
	t.Helper()
	got := crudSortedIDs(t, docs)
	sorted := append([]int64(nil), want...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	if !crudIntsEqual(got, sorted) {
		t.Fatalf("ids = %v, want %v", got, sorted)
	}
}

func TestCRUDInsertFindMatrix(t *testing.T) {
	ctx := context.Background()
	h, _ := crudDiskHandle(t, "app.crud", Hooks{})

	id, err := h.InsertOne(ctx, crudDoc(t, `{"_id":1,"name":"alpha","nested":{"a":1,"b":[1,2]},"tags":["x","y"],"nil":null}`))
	if err != nil || id.Int32 != 1 {
		t.Fatalf("insert explicit id=%v err=%v", id, err)
	}
	for _, raw := range []string{
		`{"_id":2,"name":"beta","nested":{"a":2},"tags":["y","z"]}`,
		`{"_id":3,"name":"gamma","nested":{"a":1},"tags":[]}`,
	} {
		id, err = h.InsertOne(ctx, crudDoc(t, raw))
		if err != nil {
			t.Fatalf("insert %s: %v", raw, err)
		}
	}
	if _, err = h.InsertOne(ctx, crudDoc(t, `{"_id":1}`)); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("duplicate _id err = %v", err)
	}
	if _, err = h.InsertOne(ctx, crudDoc(t, `{"_id":[1]}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("array _id err = %v", err)
	}

	rows, err := h.FindAll(ctx, crudFilter(t, `{"nested.a":1}`), FindOptions{})
	if err != nil {
		t.Fatal(err)
	}
	crudRequireIDs(t, rows, 1, 3)

	rows, err = h.FindAll(ctx, crudFilter(t, `{"tags":"y"}`), FindOptions{})
	if err != nil {
		t.Fatal(err)
	}
	crudRequireIDs(t, rows, 1, 2)

	rows, err = h.FindAll(ctx, crudFilter(t, `{"tags":{"$size":0}}`), FindOptions{})
	if err != nil {
		t.Fatal(err)
	}
	crudRequireIDs(t, rows, 3)

	rows, err = h.FindAll(ctx, crudFilter(t, `{"nil":{"$exists":true}}`), FindOptions{})
	if err != nil {
		t.Fatal(err)
	}
	crudRequireIDs(t, rows, 1)
	rows, err = h.FindAll(ctx, crudFilter(t, `{"nil":{"$exists":false}}`), FindOptions{})
	if err != nil {
		t.Fatal(err)
	}
	crudRequireIDs(t, rows, 2, 3)

	if rows, err = h.FindAll(ctx, crudFilter(t, `{"nested.b":2}`), FindOptions{}); err != nil {
		t.Fatal(err)
	}
	crudRequireIDs(t, rows, 1)

	// Sort + projection + skip/limit.
	rows, err = h.FindAll(ctx, nil, FindOptions{
		Sort:       `{"nested.a":-1,"_id":1}`,
		Projection: `{"name":1,"_id":0}`,
		Skip:       1,
		Limit:      2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("sorted rows len=%d", len(rows))
	}
	if _, ok := codec.Get(rows[0], "_id"); ok {
		t.Fatalf("projection kept _id: %v", rows[0])
	}
	name, _ := codec.Get(rows[0], "name")
	if name.Kind != core.KindString {
		t.Fatalf("projected name = %v", name)
	}

	// SingleBatch caps at BatchSize (and honours Limit when smaller).
	rows, err = h.FindAll(ctx, nil, FindOptions{BatchSize: 2, SingleBatch: true})
	if err != nil || len(rows) != 2 {
		t.Fatalf("singleBatch rows=%d err=%v", len(rows), err)
	}
	rows, err = h.FindAll(ctx, nil, FindOptions{BatchSize: 3, SingleBatch: true, Limit: 1})
	if err != nil || len(rows) != 1 {
		t.Fatalf("singleBatch limit rows=%d err=%v", len(rows), err)
	}

	count, err := h.CountDocuments(ctx, crudFilter(t, `{"nested.a":1}`))
	if err != nil || count != 2 {
		t.Fatalf("count=%d err=%v", count, err)
	}
	est, err := h.EstimatedDocumentCount(ctx)
	if err != nil || est != 3 {
		t.Fatalf("estimated=%d err=%v", est, err)
	}
	distinct, err := h.Distinct(ctx, "tags", nil)
	if err != nil {
		t.Fatal(err)
	}
	gotTags := map[string]bool{}
	for _, v := range distinct {
		if v.Kind == core.KindString {
			gotTags[v.Str] = true
		}
	}
	if len(gotTags) != 3 || !gotTags["x"] || !gotTags["y"] || !gotTags["z"] {
		t.Fatalf("distinct tags = %v", distinct)
	}
	distinct, err = h.Distinct(ctx, "nested.a", crudFilter(t, `{"_id":{"$in":[1,2]}}`))
	if err != nil || len(distinct) != 2 {
		t.Fatalf("distinct nested.a = %v err=%v", distinct, err)
	}

	// Generated ObjectID _id.
	genID, err := h.InsertOne(ctx, crudDoc(t, `{"name":"generated"}`))
	if err != nil {
		t.Fatal(err)
	}
	if genID.Kind != core.KindObjectIDValue {
		t.Fatalf("generated _id kind = %v", genID.Kind)
	}
	if est, err = h.EstimatedDocumentCount(ctx); err != nil || est != 4 {
		t.Fatalf("estimated after generated insert=%d err=%v", est, err)
	}
}

func TestCRUDUpdateReplaceDeleteMatrix(t *testing.T) {
	ctx := context.Background()
	h, _ := crudDiskHandle(t, "app.mutate", Hooks{})
	for _, raw := range []string{
		`{"_id":1,"a":1,"nested":{"x":"a"},"tags":["t1"]}`,
		`{"_id":2,"a":2,"tags":["t2"]}`,
		`{"_id":3,"a":2,"tags":[]}`,
	} {
		if _, err := h.InsertOne(ctx, crudDoc(t, raw)); err != nil {
			t.Fatal(err)
		}
	}

	res, err := h.UpdateOne(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"nested.x":"b","nested.y":2},"$inc":{"a":4},"$push":{"tags":{"$each":["t3","t4"]}}}`))
	if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
		t.Fatalf("update result=%+v err=%v", res, err)
	}
	doc, err := h.FindOneAndUpdate(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"nested.x":"b"}}`), false)
	if err != nil || doc == nil {
		t.Fatalf("find update noop doc=%v err=%v", doc, err)
	}
	v, _ := codec.GetPath(doc, mustPath("nested.x"))
	if v.Str != "b" {
		t.Fatalf("nested.x = %v", v)
	}
	v, _ = codec.GetPath(doc, mustPath("a"))
	if n, _ := mqExactInt64(v); n != 5 {
		t.Fatalf("a = %v", v)
	}
	v, _ = codec.GetPath(doc, mustPath("tags"))
	if v.Kind != core.KindArray || len(v.Array) != 3 {
		t.Fatalf("tags = %v", v)
	}

	// No-op update reports MatchedCount but not ModifiedCount.
	res, err = h.UpdateOne(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"nested.x":"b"}}`))
	if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 0 {
		t.Fatalf("noop update result=%+v err=%v", res, err)
	}
	// Missing match.
	res, err = h.UpdateOne(ctx, crudFilter(t, `{"_id":99}`), crudUpdate(t, `{"$set":{"a":1}}`))
	if err != nil || res.MatchedCount != 0 || res.ModifiedCount != 0 || res.UpsertedID != nil {
		t.Fatalf("missing update result=%+v err=%v", res, err)
	}
	// _id is immutable.
	if _, err = h.UpdateOne(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"_id":9}}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("update _id err=%v", err)
	}
	if _, err = h.UpdateOne(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$unset":{"_id":true}}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("unset _id err=%v", err)
	}

	res, err = h.UpdateMany(ctx, crudFilter(t, `{"a":2}`), crudUpdate(t, `{"$set":{"bulk":true}}`))
	if err != nil || res.MatchedCount != 2 || res.ModifiedCount != 2 {
		t.Fatalf("updateMany result=%+v err=%v", res, err)
	}
	rows, err := h.FindAll(ctx, crudFilter(t, `{"bulk":true}`), FindOptions{})
	if err != nil {
		t.Fatal(err)
	}
	crudRequireIDs(t, rows, 2, 3)
	res, err = h.UpdateMany(ctx, crudFilter(t, `{"a":2}`), crudUpdate(t, `{"$set":{"bulk":true}}`))
	if err != nil || res.MatchedCount != 2 || res.ModifiedCount != 0 {
		t.Fatalf("noop updateMany result=%+v err=%v", res, err)
	}
	if _, err = h.UpdateMany(ctx, crudFilter(t, `{"a":2}`), crudUpdate(t, `{"$set":{"_id":8}}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("updateMany _id err=%v", err)
	}

	// Replace preserves _id and detects no-ops / _id changes.
	res, err = h.ReplaceOne(ctx, crudFilter(t, `{"_id":1}`), crudDoc(t, `{"replaced":true}`))
	if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
		t.Fatalf("replace result=%+v err=%v", res, err)
	}
	rows, err = h.FindAll(ctx, crudFilter(t, `{"_id":1}`), FindOptions{})
	if err != nil || len(rows) != 1 || len(rows[0]) == 0 {
		t.Fatalf("replace rows=%v err=%v", rows, err)
	}
	if _, ok := codec.Get(rows[0], "a"); ok {
		t.Fatalf("replacement kept old fields: %v", rows[0])
	}
	res, err = h.ReplaceOne(ctx, crudFilter(t, `{"_id":1}`), crudDoc(t, `{"replaced":true}`))
	if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 0 {
		t.Fatalf("noop replace result=%+v err=%v", res, err)
	}
	if _, err = h.ReplaceOne(ctx, crudFilter(t, `{"_id":1}`), crudDoc(t, `{"_id":2,"replaced":true}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("replace _id err=%v", err)
	}
	res, err = h.ReplaceOne(ctx, crudFilter(t, `{"_id":99}`), crudDoc(t, `{"replaced":true}`))
	if err != nil || res.MatchedCount != 0 {
		t.Fatalf("replace missing result=%+v err=%v", res, err)
	}

	// FindAndModify update before/after.
	before, err := h.FindOneAndUpdate(ctx, crudFilter(t, `{"_id":2}`), crudUpdate(t, `{"$inc":{"a":3}}`), false)
	if err != nil || before == nil {
		t.Fatalf("fAM update before doc=%v err=%v", before, err)
	}
	if v, ok := codec.Get(before, "a"); !ok || crudInt(t, v, ok, "a") != 2 {
		t.Fatalf("fAM before a=%v", v)
	}
	after, err := h.FindOneAndUpdate(ctx, crudFilter(t, `{"_id":2}`), crudUpdate(t, `{"$set":{"seen":true}}`), true)
	if err != nil || after == nil {
		t.Fatalf("fAM update after doc=%v err=%v", after, err)
	}
	if v, ok := codec.Get(after, "seen"); !ok || !v.Bool {
		t.Fatalf("fAM after seen=%v", v)
	}
	none, err := h.FindOneAndUpdate(ctx, crudFilter(t, `{"_id":99}`), crudUpdate(t, `{"$set":{"x":1}}`), true)
	if err != nil || none != nil {
		t.Fatalf("fAM missing doc=%v err=%v", none, err)
	}

	// FindAndModify replace before/after.
	before, err = h.FindOneAndReplace(ctx, crudFilter(t, `{"_id":3}`), crudDoc(t, `{"fresh":1}`), false)
	if err != nil || before == nil {
		t.Fatalf("fAM replace before doc=%v err=%v", before, err)
	}
	if _, ok := codec.Get(before, "bulk"); !ok {
		t.Fatalf("fAM replace before missing bulk: %v", before)
	}
	after, err = h.FindOneAndReplace(ctx, crudFilter(t, `{"_id":3}`), crudDoc(t, `{"fresh":2}`), true)
	if err != nil || after == nil {
		t.Fatalf("fAM replace after doc=%v err=%v", after, err)
	}
	if v, ok := codec.Get(after, "fresh"); !ok || crudInt(t, v, ok, "fresh") != 2 {
		t.Fatalf("fAM replace after fresh=%v", v)
	}
	if _, err = h.FindOneAndReplace(ctx, crudFilter(t, `{"_id":3}`), crudDoc(t, `{"_id":77}`), true); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("fAM replace _id err=%v", err)
	}
	none, err = h.FindOneAndReplace(ctx, crudFilter(t, `{"_id":99}`), crudDoc(t, `{"x":1}`), true)
	if err != nil || none != nil {
		t.Fatalf("fAM replace missing doc=%v err=%v", none, err)
	}

	// FindAndModify delete.
	before, err = h.FindOneAndDelete(ctx, crudFilter(t, `{"_id":3}`))
	if err != nil || before == nil {
		t.Fatalf("fAM delete doc=%v err=%v", before, err)
	}
	if v, ok := codec.Get(before, "_id"); !ok || crudInt(t, v, ok, "_id") != 3 {
		t.Fatalf("fAM delete id=%v", v)
	}
	none, err = h.FindOneAndDelete(ctx, crudFilter(t, `{"_id":3}`))
	if err != nil || none != nil {
		t.Fatalf("fAM delete missing doc=%v err=%v", none, err)
	}

	// DeleteOne / DeleteMany.
	res, err = h.DeleteOne(ctx, crudFilter(t, `{"_id":99}`))
	if err != nil || res.DeletedCount != 0 {
		t.Fatalf("delete missing result=%+v err=%v", res, err)
	}
	res, err = h.DeleteOne(ctx, crudFilter(t, `{"_id":1}`))
	if err != nil || res.DeletedCount != 1 {
		t.Fatalf("delete one result=%+v err=%v", res, err)
	}
	res, err = h.DeleteMany(ctx, nil)
	if err != nil || res.DeletedCount != 1 {
		t.Fatalf("delete many result=%+v err=%v", res, err)
	}
	if remaining, err := h.CountDocuments(ctx, nil); err != nil || remaining != 0 {
		t.Fatalf("remaining=%d err=%v", remaining, err)
	}
}

func TestCRUDManyOperations(t *testing.T) {
	ctx := context.Background()
	h, _ := crudDiskHandle(t, "app.many", Hooks{})
	docs := []core.Document{
		crudDoc(t, `{"_id":1,"v":1}`),
		crudDoc(t, `{"_id":2,"v":2}`),
		crudDoc(t, `{"_id":3,"v":3}`),
	}
	res, err := h.InsertMany(ctx, docs)
	if err != nil || len(res.InsertedIDs) != 3 {
		t.Fatalf("insertMany result=%+v err=%v", res, err)
	}
	if count, err := h.EstimatedDocumentCount(ctx); err != nil || count != 3 {
		t.Fatalf("estimated=%d err=%v", count, err)
	}

	// Unordered insert continues past duplicate and returns the first error.
	res, err = h.InsertMany(ctx, []core.Document{
		crudDoc(t, `{"_id":4,"v":4}`),
		crudDoc(t, `{"_id":1,"v":99}`),
		crudDoc(t, `{"_id":5,"v":5}`),
	}, false)
	if !core.IsKind(err, core.KindDuplicateKey) || len(res.InsertedIDs) != 2 {
		t.Fatalf("unordered insertMany result=%+v err=%v", res, err)
	}
	// Ordered stops at the duplicate.
	res, err = h.InsertMany(ctx, []core.Document{
		crudDoc(t, `{"_id":6,"v":6}`),
		crudDoc(t, `{"_id":1,"v":99}`),
		crudDoc(t, `{"_id":7,"v":7}`),
	})
	if !core.IsKind(err, core.KindDuplicateKey) || len(res.InsertedIDs) != 1 {
		t.Fatalf("ordered insertMany result=%+v err=%v", res, err)
	}
	if rows, err := h.FindAll(ctx, crudFilter(t, `{"_id":7}`), FindOptions{}); err != nil || len(rows) != 0 {
		t.Fatalf("ordered insert continued past error rows=%v err=%v", rows, err)
	}
}

func TestCRUDUpsertMatrix(t *testing.T) {
	ctx := context.Background()
	h, _ := crudDiskHandle(t, "app.upsert", Hooks{})

	spec := crudUpdate(t, `{"$set":{"name":"new"},"$setOnInsert":{"created":true,"meta.v":1}}`)
	res, err := h.UpdateOneWithOptions(ctx, crudFilter(t, `{"k":"v"}`), spec, true, nil)
	if err != nil || res.UpsertedID == nil || res.MatchedCount != 0 {
		t.Fatalf("operator upsert result=%+v err=%v", res, err)
	}
	if res.UpsertedID == nil || res.UpsertedID.Kind != core.KindObjectIDValue {
		t.Fatalf("upsert generated id = %v", res.UpsertedID)
	}
	rows, err := h.FindAll(ctx, crudFilter(t, `{"k":"v","name":"new","created":true}`), FindOptions{})
	if err != nil || len(rows) != 1 {
		t.Fatalf("upsert rows=%v err=%v", rows, err)
	}
	if v, ok := codec.GetPath(rows[0], mustPath("meta.v")); !ok || crudInt(t, v, ok, "meta.v") != 1 {
		t.Fatalf("upsert meta.v = %v", v)
	}

	// Filter equality seeds _id and other fields.
	res, err = h.UpdateOneWithOptions(ctx, crudFilter(t, `{"_id":42,"key":"seed"}`), crudUpdate(t, `{"$set":{"x":1}}`), true, nil)
	if err != nil || res.UpsertedID == nil || res.UpsertedID.Int32 != 42 {
		t.Fatalf("seeded upsert result=%+v err=%v", res, err)
	}
	seedRow, err := h.FindAll(ctx, crudFilter(t, `{"_id":42}`), FindOptions{})
	if err != nil || len(seedRow) != 1 {
		t.Fatalf("seed row=%v err=%v", seedRow, err)
	}
	if v, ok := codec.Get(seedRow[0], "key"); !ok || v.Str != "seed" {
		t.Fatalf("seeded key=%v", v)
	}
	if v, ok := codec.Get(seedRow[0], "x"); !ok || crudInt(t, v, ok, "x") != 1 {
		t.Fatalf("seeded x=%v", v)
	}

	// Caller seed overrides equality fields.
	res, err = h.UpdateOneWithOptions(ctx, crudFilter(t, `{"_id":100,"a":1}`), crudUpdate(t, `{"$set":{"b":2}}`), true, crudDoc(t, `{"_id":99}`))
	if err != nil || res.UpsertedID == nil || res.UpsertedID.Int32 != 99 {
		t.Fatalf("override seed result=%+v err=%v", res, err)
	}

	// $setOnInsert is ignored when the document already exists.
	res, err = h.UpdateOneWithOptions(ctx, crudFilter(t, `{"_id":42}`), crudUpdate(t, `{"$set":{"y":2},"$setOnInsert":{"created":true}}`), true, nil)
	if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
		t.Fatalf("existing upsert result=%+v err=%v", res, err)
	}
	row, err := h.FindAll(ctx, crudFilter(t, `{"_id":42}`), FindOptions{})
	if err != nil || len(row) != 1 {
		t.Fatal(err)
	}
	if _, ok := codec.Get(row[0], "created"); ok {
		t.Fatalf("$setOnInsert applied on existing doc: %v", row[0])
	}

	// Replacement upsert inherits filter _id.
	res, err = h.ReplaceOneWithOptions(ctx, crudFilter(t, `{"_id":7}`), crudDoc(t, `{"name":"replacement"}`), true, nil)
	if err != nil || res.UpsertedID == nil || res.UpsertedID.Int32 != 7 {
		t.Fatalf("replace upsert result=%+v err=%v", res, err)
	}
	row, err = h.FindAll(ctx, crudFilter(t, `{"_id":7,"name":"replacement"}`), FindOptions{})
	if err != nil || len(row) != 1 {
		t.Fatalf("replace upsert row=%v err=%v", row, err)
	}
}

func TestFindAndModifyMatrix(t *testing.T) {
	ctx := context.Background()
	h, _ := crudDiskHandle(t, "app.fam", Hooks{})
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":1,"v":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":2,"v":2}`)); err != nil {
		t.Fatal(err)
	}

	before, err := h.FindOneAndUpdate(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$inc":{"v":5}}`), false)
	if err != nil || before == nil {
		t.Fatalf("before=%v err=%v", before, err)
	}
	if v, ok := codec.Get(before, "v"); !ok || crudInt(t, v, ok, "v") != 1 {
		t.Fatalf("before v=%v", v)
	}
	after, err := h.FindOneAndUpdate(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$inc":{"v":5}}`), true)
	if err != nil || after == nil {
		t.Fatalf("after=%v err=%v", after, err)
	}
	if v, ok := codec.Get(after, "v"); !ok || crudInt(t, v, ok, "v") != 11 {
		t.Fatalf("after v=%v", v)
	}
	// Unchanged findAndModify returns the matched document.
	same, err := h.FindOneAndUpdate(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"v":11}}`), true)
	if err != nil || same == nil {
		t.Fatalf("noop fam same=%v err=%v", same, err)
	}
	if v, ok := codec.Get(same, "v"); !ok || crudInt(t, v, ok, "v") != 11 {
		t.Fatalf("noop fam v=%v", v)
	}

	// Replace before/after.
	before, err = h.FindOneAndReplace(ctx, crudFilter(t, `{"_id":2}`), crudDoc(t, `{"replaced":true}`), false)
	if err != nil || before == nil {
		t.Fatalf("replace before=%v err=%v", before, err)
	}
	if v, ok := codec.Get(before, "v"); !ok || crudInt(t, v, ok, "v") != 2 {
		t.Fatalf("replace before v=%v", v)
	}
	after, err = h.FindOneAndReplace(ctx, crudFilter(t, `{"_id":2}`), crudDoc(t, `{"replaced":2}`), true)
	if err != nil || after == nil {
		t.Fatalf("replace after=%v err=%v", after, err)
	}
	if v, ok := codec.Get(after, "replaced"); !ok || crudInt(t, v, ok, "replaced") != 2 {
		t.Fatalf("replace after replaced=%v", v)
	}

	// Delete.
	deleted, err := h.FindOneAndDelete(ctx, crudFilter(t, `{"_id":2}`))
	if err != nil || deleted == nil {
		t.Fatalf("delete doc=%v err=%v", deleted, err)
	}
	if v, ok := codec.Get(deleted, "replaced"); !ok || crudInt(t, v, ok, "replaced") != 2 {
		t.Fatalf("deleted doc=%v", deleted)
	}
	if missing, err := h.FindOneAndDelete(ctx, crudFilter(t, `{"_id":2}`)); err != nil || missing != nil {
		t.Fatalf("delete missing doc=%v err=%v", missing, err)
	}
}

func TestBulkWriteMatrix(t *testing.T) {
	ctx := context.Background()
	h, _ := crudDiskHandle(t, "app.bulk", Hooks{})
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":1,"v":10}`)); err != nil {
		t.Fatal(err)
	}
	models := []WriteModel{
		{Operation: WriteInsert, Document: crudDoc(t, `{"_id":2,"v":20}`)},
		{Operation: WriteUpdate, Filter: crudFilter(t, `{"_id":1}`), Update: crudUpdate(t, `{"$inc":{"v":5}}`)},
		{Operation: WriteReplace, Filter: crudFilter(t, `{"_id":2}`), Document: crudDoc(t, `{"v":25}`)},
		{Operation: WriteUpdate, Filter: crudFilter(t, `{"_id":3}`), Update: crudUpdate(t, `{"$set":{"v":30}}`), Upsert: true},
		{Operation: WriteDelete, Filter: crudFilter(t, `{"_id":1}`)},
	}
	results := h.BulkWrite(ctx, models, true)
	if len(results) != len(models) {
		t.Fatalf("ordered results len=%d", len(results))
	}
	for i, r := range results {
		if r.Error != nil {
			t.Fatalf("ordered model %d error=%v", i, r.Error)
		}
	}
	if results[0].Result.InsertedIDs[0].Int32 != 2 {
		t.Fatalf("bulk insert id = %v", results[0].Result.InsertedIDs)
	}
	if results[1].Result.MatchedCount != 1 || results[1].Result.ModifiedCount != 1 {
		t.Fatalf("bulk update result = %+v", results[1].Result)
	}
	if results[2].Result.MatchedCount != 1 || results[2].Result.ModifiedCount != 1 {
		t.Fatalf("bulk replace result = %+v", results[2].Result)
	}
	if results[3].Result.UpsertedID == nil || results[3].Result.UpsertedID.Int32 != 3 {
		t.Fatalf("bulk upsert result = %+v", results[3].Result)
	}
	if results[4].Result.DeletedCount != 1 {
		t.Fatalf("bulk delete result = %+v", results[4].Result)
	}
	rows, err := h.FindAll(ctx, nil, FindOptions{Sort: `{"_id":1}`})
	if err != nil {
		t.Fatal(err)
	}
	crudRequireIDs(t, rows, 2, 3)
	if v, _ := codec.GetPath(rows[0], mustPath("v")); crudInt(t, v, true, "v") != 25 {
		t.Fatalf("bulk replaced v = %v", v)
	}

	// Ordered stops at the first error.
	ordered := h.BulkWrite(ctx, []WriteModel{
		{Operation: WriteInsert, Document: crudDoc(t, `{"_id":4}`)},
		{Operation: WriteInsert, Document: crudDoc(t, `{"_id":4}`)},
		{Operation: WriteInsert, Document: crudDoc(t, `{"_id":5}`)},
	}, true)
	if len(ordered) != 2 || ordered[0].Error != nil || !core.IsKind(ordered[1].Error, core.KindDuplicateKey) {
		t.Fatalf("ordered bulk = %+v", ordered)
	}
	if found, err := h.CountDocuments(ctx, crudFilter(t, `{"_id":5}`)); err != nil || found != 0 {
		t.Fatalf("ordered bulk continued: count=%d err=%v", found, err)
	}

	// Unordered runs all operations and reports per-op errors.
	unordered := h.BulkWrite(ctx, []WriteModel{
		{Operation: WriteInsert, Document: crudDoc(t, `{"_id":6}`)},
		{Operation: WriteInsert, Document: crudDoc(t, `{"_id":6}`)},
		{Operation: WriteInsert, Document: crudDoc(t, `{"_id":7}`)},
		{Operation: WriteOperation(200), Filter: nil},
	}, false)
	if len(unordered) != 4 || unordered[0].Error != nil || !core.IsKind(unordered[1].Error, core.KindDuplicateKey) ||
		unordered[2].Error != nil || !core.IsKind(unordered[3].Error, core.KindValidation) {
		t.Fatalf("unordered bulk = %+v", unordered)
	}
	if found, err := h.CountDocuments(ctx, crudFilter(t, `{"_id":{"$in":[6,7]}}`)); err != nil || found != 2 {
		t.Fatalf("unordered bulk rows count=%d err=%v", found, err)
	}
}

type crudIndexEvent struct {
	op            string
	collection    string
	docID         core.DocID
	before, after core.Document
}

type crudIndexHook struct {
	mu     sync.Mutex
	events []crudIndexEvent
	err    error
}

func (h *crudIndexHook) record(ev crudIndexEvent) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.err != nil {
		return h.err
	}
	h.events = append(h.events, ev)
	return nil
}

func (h *crudIndexHook) OnInsert(coll string, id core.DocID, doc core.Document) error {
	return h.record(crudIndexEvent{op: "insert", collection: coll, docID: id, after: doc.Clone()})
}

func (h *crudIndexHook) OnUpdate(coll string, id core.DocID, before, after core.Document) error {
	return h.record(crudIndexEvent{op: "update", collection: coll, docID: id, before: before.Clone(), after: after.Clone()})
}

func (h *crudIndexHook) OnDelete(coll string, id core.DocID, doc core.Document) error {
	return h.record(crudIndexEvent{op: "delete", collection: coll, docID: id, before: doc.Clone()})
}

func (h *crudIndexHook) snapshot() []crudIndexEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]crudIndexEvent(nil), h.events...)
}

type crudOplog struct {
	mu      sync.Mutex
	changes []DocumentChange
	err     error
}

func (o *crudOplog) OnCommit(changes []DocumentChange) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.err != nil {
		return o.err
	}
	for _, c := range changes {
		c.Before = c.Before.Clone()
		c.After = c.After.Clone()
		o.changes = append(o.changes, c)
	}
	return nil
}

func (o *crudOplog) snapshot() []DocumentChange {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]DocumentChange(nil), o.changes...)
}

func TestCRUDHooksMatrix(t *testing.T) {
	ctx := context.Background()
	index := &crudIndexHook{}
	oplog := &crudOplog{}
	h, _ := crudDiskHandle(t, "app.hooks", Hooks{Index: index, Oplog: oplog})

	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":1,"v":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.UpdateOne(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"v":2}}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.ReplaceOne(ctx, crudFilter(t, `{"_id":1}`), crudDoc(t, `{"v":3}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.DeleteOne(ctx, crudFilter(t, `{"_id":1}`)); err != nil {
		t.Fatal(err)
	}
	events := index.snapshot()
	if len(events) != 4 {
		t.Fatalf("index events = %d: %+v", len(events), events)
	}
	wantOps := []string{"insert", "update", "update", "delete"}
	for i, ev := range events {
		if ev.op != wantOps[i] || ev.collection != "app.hooks" || ev.docID == 0 {
			t.Fatalf("event %d = %+v", i, ev)
		}
	}
	if events[0].before != nil {
		t.Fatalf("insert before = %v", events[0].before)
	}
	if v, _ := codec.Get(events[0].after, "v"); crudInt(t, v, true, "v") != 1 {
		t.Fatalf("insert after = %v", events[0].after)
	}
	if v, _ := codec.Get(events[1].before, "v"); crudInt(t, v, true, "v") != 1 {
		t.Fatalf("update before = %v", events[1].before)
	}
	if v, _ := codec.Get(events[1].after, "v"); crudInt(t, v, true, "v") != 2 {
		t.Fatalf("update after = %v", events[1].after)
	}
	if v, _ := codec.Get(events[2].after, "v"); crudInt(t, v, true, "v") != 3 {
		t.Fatalf("replace after = %v", events[2].after)
	}
	if events[3].after != nil {
		t.Fatalf("delete after = %v", events[3].after)
	}

	changes := oplog.snapshot()
	if len(changes) != 4 {
		t.Fatalf("oplog changes = %d", len(changes))
	}
	var lastVersion uint64
	for i, c := range changes {
		if c.Version <= lastVersion {
			t.Fatalf("change %d version %d not increasing after %d", i, c.Version, lastVersion)
		}
		lastVersion = c.Version
		if c.Collection != "app.hooks" || c.DocID == 0 {
			t.Fatalf("change %d = %+v", i, c)
		}
	}
	if changes[0].Before != nil || changes[0].After == nil {
		t.Fatalf("insert change = %+v", changes[0])
	}
	if changes[3].After != nil || changes[3].Before == nil {
		t.Fatalf("delete change = %+v", changes[3])
	}

	// Hook error prevents persistence and oplog notification.
	index.mu.Lock()
	index.err = core.Newf(core.KindIO, "index unavailable")
	index.mu.Unlock()
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":2}`)); !core.IsKind(err, core.KindIO) {
		t.Fatalf("hook failure err = %v", err)
	}
	if count, err := h.CountDocuments(ctx, crudFilter(t, `{"_id":2}`)); err != nil || count != 0 {
		t.Fatalf("hook failure persisted doc: count=%d err=%v", count, err)
	}
	if got := len(oplog.snapshot()); got != 4 {
		t.Fatalf("oplog notified on failed write: %d", got)
	}
	index.mu.Lock()
	index.err = nil
	index.mu.Unlock()
}

func TestCRUDValidatorAndSchemaUpcast(t *testing.T) {
	ctx := context.Background()
	validator, err := CompileValidator(`{"$jsonSchema":{"bsonType":"object","required":["_id","name"],"properties":{"name":{"bsonType":"string"}}}}`)
	if err != nil {
		t.Fatal(err)
	}
	index := &crudIndexHook{}
	oplog := &crudOplog{}
	h, engine := crudDiskHandle(t, "app.valid", Hooks{Validator: validator, Index: index, Oplog: oplog})
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":1,"name":"ok"}`)); err != nil {
		t.Fatal(err)
	}
	_, err = h.InsertOne(ctx, crudDoc(t, `{"_id":2}`))
	if !core.IsKind(err, core.KindValidation) {
		t.Fatalf("validator insert err = %v", err)
	}
	if ce, ok := core.AsError(err); !ok || ce.Details["keyword"] == "" || ce.Details["json_pointer"] == "" {
		t.Fatalf("validator error details = %v", ce)
	}
	if count, _ := h.CountDocuments(ctx, nil); count != 1 {
		t.Fatalf("invalid insert stored: count=%d", count)
	}
	if _, err = h.UpdateOne(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"name":42}}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("validator update err = %v", err)
	}
	if _, err = h.ReplaceOne(ctx, crudFilter(t, `{"_id":1}`), crudDoc(t, `{"name":false}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("validator replace err = %v", err)
	}
	rows, err := h.FindAll(ctx, crudFilter(t, `{"_id":1}`), FindOptions{})
	if err != nil || len(rows) != 1 {
		t.Fatal(err)
	}
	if v, _ := codec.Get(rows[0], "name"); v.Str != "ok" {
		t.Fatalf("failed update changed document: %v", rows[0])
	}
	if got := len(oplog.snapshot()); got != 1 {
		t.Fatalf("failed validation notified oplog: %d", got)
	}
	if got := len(index.snapshot()); got != 1 {
		t.Fatalf("failed validation notified index: %d", got)
	}

	// Schema upcast on read does not mutate stored data.
	oldReg := NewSchemaRegistry(1)
	oldHandle := NewCollectionHandle("app.schema", engine, Hooks{Schema: oldReg})
	if err := engine.CreateCollection(storage.DefaultCollectionOptions("app.schema")); err != nil {
		t.Fatal(err)
	}
	if _, err = oldHandle.InsertOne(ctx, crudDoc(t, `{"_id":1,"legacy":true}`)); err != nil {
		t.Fatal(err)
	}
	newReg := NewSchemaRegistry(1)
	if err = newReg.Register("add-v2", func(d core.Document) (core.Document, error) {
		d = d.Clone()
		codec.Set(&d, "upgraded", core.Value{Kind: core.KindBool, Bool: true})
		return d, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = newReg.AddMigration(Migration{FromVersion: 1, ToVersion: 2, Transform: "add-v2"}); err != nil {
		t.Fatal(err)
	}
	if err = newReg.SetVersion(2); err != nil {
		t.Fatal(err)
	}
	readHandle := NewCollectionHandle("app.schema", engine, Hooks{Schema: newReg})
	rows, err = readHandle.FindAll(ctx, nil, FindOptions{})
	if err != nil || len(rows) != 1 {
		t.Fatalf("schema read rows=%v err=%v", rows, err)
	}
	if v, ok := codec.Get(rows[0], "upgraded"); !ok || !v.Bool {
		t.Fatalf("read did not upcast: %v", rows[0])
	}
	if v, ok := codec.Get(rows[0], "_sv"); !ok || crudInt(t, v, ok, "_sv") != 2 {
		t.Fatalf("upcasted _sv = %v", v)
	}
	raw, ok, err := engine.GetDoc("app.schema", 1, storage.SnapshotTS(math.MaxUint64))
	if err != nil || !ok {
		t.Fatal(err)
	}
	stored, err := codec.DecodeBSON(raw.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := codec.Get(stored, "upgraded"); exists {
		t.Fatalf("read-time upcast mutated stored document: %v", stored)
	}
	if v, ok := codec.Get(stored, "_sv"); !ok || crudInt(t, v, ok, "_sv") != 1 {
		t.Fatalf("stored _sv = %v", v)
	}
	// Updating through the new schema writes the current version.
	if _, err = readHandle.UpdateOne(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"legacy":false}}`)); err != nil {
		t.Fatal(err)
	}
	raw, ok, err = engine.GetDoc("app.schema", 1, storage.SnapshotTS(math.MaxUint64))
	if err != nil || !ok {
		t.Fatal(err)
	}
	stored, err = codec.DecodeBSON(raw.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := codec.Get(stored, "_sv"); !ok || crudInt(t, v, ok, "_sv") != 2 {
		t.Fatalf("updated _sv = %v", v)
	}
}

type crudStaticPolicy struct {
	filter string
}

func (p *crudStaticPolicy) Filter(_ security.Principal, _ string) (*Filter, error) {
	return ParseFilter(p.filter)
}

func (p *crudStaticPolicy) ValidateWrite(_ security.Principal, _ string, d core.Document) error {
	v, ok := codec.Get(d, "tenant")
	if !ok || v.Kind != core.KindString || v.Str != "a" {
		return core.Newf(core.KindValidation, "write rejected by policy")
	}
	return nil
}

func TestCRUDPolicyHook(t *testing.T) {
	ctx := WithPrincipal(context.Background(), security.Principal{Name: "user"})
	policy := &crudStaticPolicy{filter: `{"tenant":"a"}`}
	h, engine := crudDiskHandle(t, "app.policy", Hooks{Policy: policy})
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":1,"tenant":"a"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":2,"tenant":"b"}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("policy write validation err = %v", err)
	}
	// Seed a hidden document directly in storage.
	hidden, err := codec.EncodeBSON(crudDoc(t, `{"_id":3,"tenant":"b","v":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = engine.PutDoc("app.policy", ptrDocID(3), hidden, 1); err != nil {
		t.Fatal(err)
	}
	h2 := NewCollectionHandle("app.policy", engine, Hooks{Policy: policy})
	rows, err := h2.FindAll(ctx, nil, FindOptions{})
	if err != nil {
		t.Fatal(err)
	}
	crudRequireIDs(t, rows, 1)
	if res, err := h2.UpdateOne(ctx, crudFilter(t, `{"_id":3}`), crudUpdate(t, `{"$set":{"v":2}}`)); err != nil || res.MatchedCount != 0 {
		t.Fatalf("policy hidden update result=%+v err=%v", res, err)
	}
	if res, err := h2.DeleteOne(ctx, crudFilter(t, `{"_id":3}`)); err != nil || res.DeletedCount != 0 {
		t.Fatalf("policy hidden delete result=%+v err=%v", res, err)
	}
	if _, err := h2.UpdateOne(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"tenant":"b"}}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("policy post-image update err = %v", err)
	}
	if _, err := h2.FindAll(context.Background(), nil, FindOptions{}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("policy anonymous read err = %v", err)
	}
}

func ptrDocID(id core.DocID) *core.DocID { return &id }

func TestCRUDOCCRetry(t *testing.T) {
	ctx := context.Background()
	h, engine := crudDiskHandle(t, "app.occ", Hooks{})
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":1,"n":0,"status":"open"}`)); err != nil {
		t.Fatal(err)
	}
	calls := 0
	h.Commit = func(change DocumentChange, data []byte) error {
		calls++
		if calls <= 2 {
			return core.Newf(core.KindConflict, "injected conflict")
		}
		return nil
	}
	res, err := h.UpdateOne(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$inc":{"n":1}}`))
	if err != nil || res.MatchedCount != 1 || res.ModifiedCount != 1 {
		t.Fatalf("occ update result=%+v err=%v", res, err)
	}
	if calls != 3 {
		t.Fatalf("commit calls = %d, want 3", calls)
	}
	rows, err := h.FindAll(ctx, crudFilter(t, `{"_id":1}`), FindOptions{})
	if err != nil || len(rows) != 1 {
		t.Fatal(err)
	}
	if v, _ := codec.Get(rows[0], "n"); crudInt(t, v, true, "n") != 1 {
		t.Fatalf("$inc applied more than once: %v", rows[0])
	}

	// Retry re-reads and re-evaluates the filter: a conflict that coincides
	// with a concurrent status change causes the update to skip the document.
	calls = 0
	h.Commit = func(change DocumentChange, data []byte) error {
		calls++
		if calls == 1 {
			updated := crudDoc(t, `{"_id":1,"n":1,"status":"closed"}`)
			raw, err := codec.EncodeBSON(setSchemaVersion(updated, 1))
			if err != nil {
				return err
			}
			if _, err = engine.PutDoc("app.occ", ptrDocID(1), raw, change.Version+1); err != nil {
				return err
			}
			return core.Newf(core.KindConflict, "concurrent write")
		}
		return core.Newf(core.KindConflict, "unexpected retry")
	}
	res, err = h.UpdateOne(ctx, crudFilter(t, `{"_id":1,"status":"open"}`), crudUpdate(t, `{"$set":{"n":99}}`))
	if err != nil || res.MatchedCount != 0 || res.ModifiedCount != 0 {
		t.Fatalf("re-evaluated filter result=%+v err=%v", res, err)
	}
	if calls != 1 {
		t.Fatalf("re-evaluated filter commit calls = %d, want 1", calls)
	}
	raw, ok, err := engine.GetDoc("app.occ", 1, storage.SnapshotTS(math.MaxUint64))
	if err != nil || !ok {
		t.Fatalf("read concurrent doc ok=%v err=%v", ok, err)
	}
	current, err := codec.DecodeBSON(raw.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if v, _ := codec.Get(current, "status"); v.Str != "closed" {
		t.Fatalf("concurrent status not preserved: %v", current)
	}
	if v, _ := codec.Get(current, "n"); crudInt(t, v, true, "n") != 1 {
		t.Fatalf("stale update applied after conflict: %v", current)
	}

	// UpdateMany retries each document independently.
	h.Commit = nil
	h2, _ := crudDiskHandle(t, "app.occ2", Hooks{})
	for _, raw := range []string{`{"_id":1,"n":0}`, `{"_id":2,"n":0}`} {
		if _, err := h2.InsertOne(ctx, crudDoc(t, raw)); err != nil {
			t.Fatal(err)
		}
	}
	failures := 0
	h2.Commit = func(change DocumentChange, data []byte) error {
		if failures < 2 {
			failures++
			return core.Newf(core.KindConflict, "conflict")
		}
		return nil
	}
	res, err = h2.UpdateMany(ctx, crudFilter(t, `{}`), crudUpdate(t, `{"$inc":{"n":1}}`))
	if err != nil || res.MatchedCount != 2 || res.ModifiedCount != 2 {
		t.Fatalf("occ updateMany result=%+v err=%v", res, err)
	}
	rows, err = h2.FindAll(ctx, nil, FindOptions{Sort: `{"_id":1}`})
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if v, _ := codec.Get(row, "n"); crudInt(t, v, true, "n") != 1 {
			t.Fatalf("updateMany double applied: %v", row)
		}
	}

	// Exhausted retries return the conflict and leave data untouched.
	h2.Commit = func(DocumentChange, []byte) error { return core.Newf(core.KindConflict, "always") }
	if _, err = h2.UpdateOne(ctx, crudFilter(t, `{"_id":1}`), crudUpdate(t, `{"$set":{"n":50}}`)); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("exhausted occ err = %v", err)
	}
	rows, err = h2.FindAll(ctx, crudFilter(t, `{"_id":1}`), FindOptions{})
	if err != nil || len(rows) != 1 {
		t.Fatal(err)
	}
	if v, _ := codec.Get(rows[0], "n"); crudInt(t, v, true, "n") != 1 {
		t.Fatalf("exhausted conflict modified doc: %v", rows[0])
	}
}

type crudCountingStore struct {
	inner       CollectionStore
	mu          sync.Mutex
	gets, scans int
}

func (s *crudCountingStore) GetDoc(coll string, id core.DocID, snap storage.SnapshotTS) (storage.DocRecord, bool, error) {
	s.mu.Lock()
	s.gets++
	s.mu.Unlock()
	return s.inner.GetDoc(coll, id, snap)
}

func (s *crudCountingStore) ScanDocs(coll string, snap storage.SnapshotTS, fn func(storage.DocRecord) error) error {
	s.mu.Lock()
	s.scans++
	s.mu.Unlock()
	return s.inner.ScanDocs(coll, snap, fn)
}

func (s *crudCountingStore) PutDoc(coll string, id *core.DocID, data []byte, version uint64) (core.DocID, error) {
	return s.inner.PutDoc(coll, id, data, version)
}

func (s *crudCountingStore) DeleteDoc(coll string, id core.DocID, version uint64) (bool, error) {
	return s.inner.DeleteDoc(coll, id, version)
}

func TestCRUDPrimaryIndexFastPath(t *testing.T) {
	ctx := context.Background()
	h, engine := crudDiskHandle(t, "app.primary", Hooks{})
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":1,"v":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":2,"v":2}`)); err != nil {
		t.Fatal(err)
	}
	counting := &crudCountingStore{inner: engine}
	h.Store = counting
	rows, err := h.FindAll(ctx, crudFilter(t, `{"_id":2}`), FindOptions{})
	if err != nil || len(rows) != 1 {
		t.Fatalf("find by id rows=%v err=%v", rows, err)
	}
	if counting.scans != 0 || counting.gets == 0 {
		t.Fatalf("find by _id used scan path: gets=%d scans=%d", counting.gets, counting.scans)
	}
	before := counting.scans
	if res, err := h.UpdateOne(ctx, crudFilter(t, `{"_id":2}`), crudUpdate(t, `{"$set":{"v":20}}`)); err != nil || res.ModifiedCount != 1 {
		t.Fatalf("update by id result=%+v err=%v", res, err)
	}
	if counting.scans != before {
		t.Fatalf("update by _id scanned: before=%d after=%d", before, counting.scans)
	}
	before = counting.scans
	if res, err := h.DeleteOne(ctx, crudFilter(t, `{"_id":1}`)); err != nil || res.DeletedCount != 1 {
		t.Fatalf("delete by id result=%+v err=%v", res, err)
	}
	if counting.scans != before {
		t.Fatalf("delete by _id scanned: before=%d after=%d", before, counting.scans)
	}
}

func TestCursorStreamingCloseCancel(t *testing.T) {
	ctx := context.Background()
	h, _ := crudDiskHandle(t, "app.cursor", Hooks{})
	for i := int32(1); i <= 5; i++ {
		if _, err := h.InsertOne(ctx, crudDoc(t, fmt.Sprintf(`{"_id":%d,"n":%d}`, i, i))); err != nil {
			t.Fatal(err)
		}
	}
	cur, err := h.Find(ctx, nil, FindOptions{BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	var got []int64
	for {
		d, ok, err := cur.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		v, _ := codec.Get(d, "_id")
		got = append(got, crudInt(t, v, true, "_id"))
	}
	if !crudIntsEqual(got, []int64{1, 2, 3, 4, 5}) {
		t.Fatalf("cursor ids = %v", got)
	}
	// Exhaustion closes the cursor.
	if d, ok, err := cur.Next(ctx); err != nil || ok || d != nil {
		t.Fatalf("after exhaustion doc=%v ok=%v err=%v", d, ok, err)
	}
	if err := cur.Close(); err != nil {
		t.Fatalf("close after exhaustion: %v", err)
	}
	if _, ok, err := cur.Next(ctx); err != nil || ok {
		t.Fatalf("next after close ok=%v err=%v", ok, err)
	}

	// Early close.
	cur, err = h.Find(ctx, nil, FindOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := cur.Next(ctx); err != nil || !ok {
		t.Fatalf("first next ok=%v err=%v", ok, err)
	}
	if err = cur.Close(); err != nil {
		t.Fatal(err)
	}
	if d, ok, err := cur.Next(ctx); err != nil || ok || d != nil {
		t.Fatalf("next after early close doc=%v ok=%v err=%v", d, ok, err)
	}

	// Cancellation mid-stream propagates as KindTimeout and closes the cursor.
	cctx, cancel := context.WithCancel(ctx)
	cur, err = h.Find(cctx, nil, FindOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := cur.Next(cctx); err != nil || !ok {
		t.Fatalf("first next ok=%v err=%v", ok, err)
	}
	cancel()
	if _, ok, err := cur.Next(cctx); !core.IsKind(err, core.KindTimeout) || ok {
		t.Fatalf("canceled next ok=%v err=%v", ok, err)
	}
	if _, ok, err := cur.Next(cctx); err != nil || ok {
		t.Fatalf("closed canceled cursor ok=%v err=%v", ok, err)
	}

	// Canceled context fails Find immediately.
	if _, err := h.Find(cctx, nil, FindOptions{}); !core.IsKind(err, core.KindTimeout) {
		t.Fatalf("canceled find err = %v", err)
	}

	// maxTimeMS deadline.
	cur, err = h.Find(ctx, nil, FindOptions{MaxTimeMS: 1})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if _, ok, err := cur.Next(ctx); !core.IsKind(err, core.KindTimeout) || ok {
		t.Fatalf("deadline next ok=%v err=%v", ok, err)
	}

	// Snapshot isolation: inserts after Find are not visible to that cursor.
	cur, err = h.Find(ctx, crudFilter(t, `{"_id":{"$lte":3}}`), FindOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.InsertOne(ctx, crudDoc(t, `{"_id":6}`)); err != nil {
		t.Fatal(err)
	}
	got = nil
	for {
		d, ok, err := cur.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		v, _ := codec.Get(d, "_id")
		got = append(got, crudInt(t, v, true, "_id"))
	}
	if !crudIntsEqual(got, []int64{1, 2, 3}) {
		t.Fatalf("snapshot cursor ids = %v", got)
	}
}

func TestCursorSortBatchAndProjection(t *testing.T) {
	ctx := context.Background()
	h, _ := crudDiskHandle(t, "app.cursor2", Hooks{})
	for i := int32(1); i <= 5; i++ {
		if _, err := h.InsertOne(ctx, crudDoc(t, fmt.Sprintf(`{"_id":%d,"g":%d,"name":"d%d"}`, i, i%2, i))); err != nil {
			t.Fatal(err)
		}
	}
	cur, err := h.Find(ctx, crudFilter(t, `{}`), FindOptions{
		Sort:        `{"g":1,"_id":-1}`,
		Projection:  `{"name":1,"_id":0}`,
		Skip:        1,
		Limit:       2,
		BatchSize:   2,
		SingleBatch: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	var names []string
	for {
		d, ok, err := cur.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		if _, hasID := codec.Get(d, "_id"); hasID {
			t.Fatalf("projection included _id: %v", d)
		}
		v, _ := codec.Get(d, "name")
		names = append(names, v.Str)
	}
	// Sort g ascending: [4,2] then [5,3,1] desc => [4,2,5,3,1]; skip 1,
	// limit 2 => ids 2,5 ("d2","d5").
	if len(names) != 2 || names[0] != "d2" || names[1] != "d5" {
		t.Fatalf("sorted projection names = %v", names)
	}
}
