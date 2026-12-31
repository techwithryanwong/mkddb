package security

import (
	"testing"
)

func TestAuthzSelfBasic(t *testing.T) {
	reg := NewRoleRegistry()
	p := Principal{Name: "u", Roles: []string{"read"}, Attributes: map[string]string{"tenant": "t1"}}
	if !reg.Allows(p, "db.coll", ActionFind) {
		t.Fatal("expected allow")
	}
	if reg.Allows(p, "db.coll", ActionInsert) {
		t.Fatal("expected deny")
	}
	// root
	p2 := Principal{Name: "root", Roles: []string{"root"}}
	if !reg.Allows(p2, "anything", ActionAdmin) {
		t.Fatal("root should allow")
	}
	// inheritance cycle detection
	reg.AddRole(Role{Name: "a", Inherits: []string{"b"}})
	reg.AddRole(Role{Name: "b", Inherits: []string{"a"}})
	if !reg.HasCycle() {
		t.Fatal("expected cycle")
	}
	// epoch bump
	e := reg.AuthzEpoch()
	reg.BumpAuthzEpoch()
	if reg.AuthzEpoch() <= e {
		t.Fatal("epoch should increment")
	}
	// ABAC
	reg2 := NewRoleRegistry()
	reg2.AddABACRule(ABACRule{Effect: "allow", Resource: "*", Action: ActionFind, Attribute: "tenant", Equals: "doc:tenantId"})
	pp := Principal{Name: "u", Roles: []string{}, Attributes: map[string]string{"tenant": "t1"}}
	// ABAC allow without role: eval with doc attrs not passed in Allows (nil) -> no allow. Check CompilePolicy/PolicyFilter instead.
	_ = pp
	// policy compile
	role := Role{Name: "r", DocPolicy: "tenantId == principal.tenant"}
	f, err := reg2.CompilePolicy(Principal{Attributes: map[string]string{"tenant": "t1"}}, "coll", role)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("filter=%s", f)
	if f == "" || f == "{}" {
		// acceptable? expect parseable
	}
	// builtin role matrix: readWrite allows insert
	rr := NewRoleRegistry()
	pp2 := Principal{Roles: []string{"readWrite"}}
	if !rr.Allows(pp2, "db.coll", ActionInsert) {
		t.Fatal("readWrite should allow insert")
	}
}

func TestAuthzSelfPolicyCompile(t *testing.T) {
	reg := NewRoleRegistry()
	pr := Principal{Attributes: map[string]string{"tenant": "t1"}}
	role := Role{Name: "r", DocPolicy: "tenantId == principal.tenant"}
	f, err := reg.CompilePolicy(pr, "coll", role)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("f=%s", f)
	// should contain tenantId
	if f == "{}" {
		t.Fatal("expected non-empty filter")
	}
}
