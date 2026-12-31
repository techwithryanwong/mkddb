package edge

import (
	"context"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

func TestScopePersistenceCoverageAndExit(t *testing.T) {
	ctx := context.Background()
	db, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store := doc.NewCollectionHandle(ScopeCollectionName, db.store, doc.Hooks{})
	registry := security.NewRoleRegistry()
	registry.AddRole(security.Role{Name: "tenant", Privileges: map[string][]security.Action{"app.events": {security.ActionFind}}, DocPolicy: "tenantId == principal.tenant"})
	policy := &doc.DocumentPolicy{Registry: registry}
	scopes, err := OpenScopeEngine(ctx, store, policy)
	if err != nil {
		t.Fatal(err)
	}
	owner := security.Principal{Name: "alice", Roles: []string{"tenant"}, Attributes: map[string]string{"tenant": "a"}}
	definition := Scope{ID: "recent", Collections: map[string]ScopeCollection{"app.events": {Filter: `{"active":true,"kind":"example"}`, Fields: []string{"kind", "active"}}}}
	first, err := scopes.Put(ctx, "device", owner, definition)
	if err != nil {
		t.Fatal(err)
	}
	definition.Collections["app.events"] = ScopeCollection{Filter: `{ "kind": "example", "active": true }`, Fields: []string{"active", "kind"}}
	same, err := scopes.Put(ctx, "device", owner, definition)
	if err != nil || same.Hash != first.Hash {
		t.Fatalf("hash %q %q %v", first.Hash, same.Hash, err)
	}
	scopes, err = OpenScopeEngine(ctx, store, policy)
	if err != nil {
		t.Fatal(err)
	}
	if paths := scopes.Coverage("device", "recent", "app.events"); len(paths) != 3 || paths[0] != "active" || paths[2] != "tenantId" {
		t.Fatalf("coverage %+v", paths)
	}
	before, _ := codec.FromJSON(`{"tenantId":"a","active":true,"kind":"example"}`)
	after, _ := codec.FromJSON(`{"tenantId":"b","active":true,"kind":"example"}`)
	events, err := scopes.Evaluate("app.other", Change{}, before, after)
	if len(events) != 0 || err != nil || scopes.Evaluated() != 0 {
		t.Fatalf("unrelated scope evaluation %v %v", events, err)
	}
	events, err = scopes.Evaluate("app.events", Change{Op: OpUpdate}, before, after)
	if len(events) != 1 || err != nil || events[0].Change.Op != OpScopeExit || events[0].Change.Doc != nil {
		t.Fatalf("scope exit %+v %v", events, err)
	}
	epoch := scopes.AuthzEpoch()
	registry.BumpAuthzEpoch()
	if scopes.AuthzEpoch() <= epoch {
		t.Fatal("authorization epoch didn't change")
	}
	tooMany := definition
	tooMany.Collections = make(map[string]ScopeCollection)
	for i := range MaxCollectionsPerScope + 1 {
		tooMany.Collections["app."+string(rune('a'+i))] = ScopeCollection{}
	}
	if _, err = scopes.Put(ctx, "device", owner, tooMany); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("limit error %v", err)
	}
}
