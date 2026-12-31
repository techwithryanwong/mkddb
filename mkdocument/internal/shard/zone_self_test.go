package shard

import (
	"testing"
)

func TestZoneSelfBasic(t *testing.T) {
	z := NewZone("z1", []string{"tag1"}, []ZoneRange{{Min: []byte("a"), Max: []byte("m")}})
	if !z.ContainsKey([]byte("b")) {
		t.Fatal("expected contains")
	}
	if z.ContainsKey([]byte("z")) {
		t.Fatal("expected not contains")
	}
	if !z.MatchShard([]string{"tag1", "tag2"}) {
		t.Fatal("match should pass")
	}
	if z.MatchShard([]string{"other"}) {
		t.Fatal("match should fail")
	}
	// overlap validation
	z2 := NewZone("z2", nil, []ZoneRange{{Min: []byte("k"), Max: []byte("z")}})
	if err := ValidateZones([]Zone{z, z2}); err == nil {
		t.Fatal("expected overlap error")
	}
	// strict residency
	if err := StrictResidencyCheck([]Zone{z}, []byte("z")); err == nil {
		t.Fatal("expected strict error")
	}
	// lookup
	name, ok := LookupZone([]Zone{z}, []byte("b"))
	if !ok || name != "z1" {
		t.Fatalf("lookup %s %v", name, ok)
	}
	// AssignZone (no-op) returns nil
	if err := AssignZone([]byte("a"), []byte("b"), "z"); err != nil {
		t.Fatal(err)
	}
}
