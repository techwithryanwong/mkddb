package doc

import (
	"context"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

func TestDocumentPolicyAcrossCRUD(t *testing.T) {
	registry := security.NewRoleRegistry()
	role := security.Role{Name: "tenant", Privileges: map[string][]security.Action{"app.users": {
		security.ActionFind, security.ActionInsert, security.ActionUpdate, security.ActionRemove, security.ActionChangeStream,
	}}, DocPolicy: "tenantId == principal.tenant"}
	registry.AddRole(role)
	policy := &DocumentPolicy{Registry: registry}
	h, _ := testDocHandle(t, "app.users", Hooks{Policy: policy})
	tenant := func(name string) context.Context {
		return WithPrincipal(context.Background(), security.Principal{Name: name, Roles: []string{"tenant"}, Attributes: map[string]string{"tenant": name}})
	}
	a, b := tenant("a"), tenant("b")
	parse := func(raw string) core.Document {
		d, err := codec.FromJSON(raw)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	rowA, rowB := parse(`{"_id":1,"tenantId":"a","number":10}`), parse(`{"_id":2,"tenantId":"b","number":20}`)
	if _, err := h.InsertOne(a, rowA); err != nil {
		t.Fatal(err)
	}
	if _, err := h.InsertOne(b, rowB); err != nil {
		t.Fatal(err)
	}
	if _, err := h.InsertOne(a, parse(`{"tenantId":["a","b"]}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("array policy bypass %v", err)
	}
	if n, err := h.CountDocuments(a, nil); n != 1 || err != nil {
		t.Fatalf("count %d %v", n, err)
	}
	if got, err := h.Distinct(a, "number", nil); len(got) != 1 || got[0].Int32 != 10 || err != nil {
		t.Fatalf("distinct %+v %v", got, err)
	}
	f, err := ParseFilter(`{"_id":2}`)
	if err != nil {
		t.Fatal(err)
	}
	update, err := ParseUpdate(`{"$set":{"tenantId":"b"}}`, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := h.UpdateOne(a, f, update); err != nil || result.MatchedCount != 0 {
		t.Fatalf("cross tenant update %+v %v", result, err)
	}
	if result, err := h.DeleteOne(a, f); err != nil || result.DeletedCount != 0 {
		t.Fatalf("cross tenant delete %+v %v", result, err)
	}
	if _, err = h.UpdateOne(a, nil, update); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("post-image bypass %v", err)
	}
	if _, err = h.UpdateOneWithOptions(a, f, update, true, parse(`{"_id":3}`)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("upsert bypass %v", err)
	}
	if before, after, err := h.VisibleChange(a, DocumentChange{Before: rowA, After: rowB}); !before || after || err != nil {
		t.Fatalf("change stream %t %t %v", before, after, err)
	}
	if _, err = h.FindAll(context.Background(), nil, FindOptions{}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("anonymous access %v", err)
	}
	if row, err := h.FindOneAndUpdate(a, f, update, true); row != nil || err != nil {
		t.Fatalf("findAndModify bypass %v %v", row, err)
	}
	batch := h.BulkWrite(a, []WriteModel{
		{Operation: WriteUpdate, Filter: f, Update: update},
		{Operation: WriteInsert, Document: parse(`{"tenantId":"b"}`)},
		{Operation: WriteDelete, Filter: f},
	}, false)
	if len(batch) != 3 || batch[0].Result.MatchedCount != 0 || !core.IsKind(batch[1].Error, core.KindValidation) || batch[2].Result.DeletedCount != 0 {
		t.Fatalf("bulk policy bypass %+v", batch)
	}
	cursor, err := h.Find(a, nil, FindOptions{})
	if err != nil {
		t.Fatal(err)
	}
	registry.RemoveRole(role.Name)
	if _, _, err = cursor.Next(a); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("revoked cursor %v", err)
	}
	if _, err = h.CountDocuments(a, nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("stale cached policy %v", err)
	}
}

func TestDocumentPolicyOverheadSmoke(t *testing.T) {
	registry := security.NewRoleRegistry()
	registry.AddRole(security.Role{Name: "tenant", Privileges: map[string][]security.Action{"app.users": {security.ActionFind, security.ActionInsert}}, DocPolicy: "tenantId == principal.tenant"})
	policy := &DocumentPolicy{Registry: registry}
	h, _ := testDocHandle(t, "app.users", Hooks{Policy: policy})
	ctx := WithPrincipal(context.Background(), security.Principal{Name: "a", Roles: []string{"tenant"}, Attributes: map[string]string{"tenant": "a"}})
	for i := range 200 {
		doc := core.Document{{Key: "_id", Value: core.Value{Kind: core.KindInt32, Int32: int32(i)}}, {Key: "tenantId", Value: core.Value{Kind: core.KindString, Str: "a"}}}
		if _, err := h.InsertOne(ctx, doc); err != nil {
			t.Fatal(err)
		}
	}
	n, err := h.CountDocuments(ctx, nil)
	if err != nil || n != 200 {
		t.Fatalf("policy count %d %v", n, err)
	}
}
