package core

import "testing"

func TestObjectIDHexAndUniqueness(t *testing.T) {
	a := NewObjectID()
	b := NewObjectID()
	if len(a.Hex()) != 24 {
		t.Fatalf("hex length = %d, want 24", len(a.Hex()))
	}
	if a == b {
		t.Fatal("two generated ObjectIDs collided")
	}
	parsed, err := ParseObjectID(a.Hex())
	if err != nil || parsed != a {
		t.Fatalf("ParseObjectID round-trip failed: %v %v", parsed, err)
	}
}

func TestValueTypeNames(t *testing.T) {
	cases := map[string]Value{
		"long":   {Kind: KindInt64, Int64: 1},
		"string": {Kind: KindString, Str: "x"},
		"array":  {Kind: KindArray},
		"null":   {},
	}
	for want, v := range cases {
		if got := v.TypeName(); got != want {
			t.Errorf("TypeName = %q, want %q", got, want)
		}
	}
}
