package doc

import (
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestOIDMapSetGetDeleteGrow(t *testing.T) {
	var m oidMap
	for i := 0; i < 500; i++ {
		var k core.ObjectID
		k[0] = byte(i)
		k[1] = byte(i >> 8)
		k[11] = byte(i * 7)
		m.Set(k, core.DocID(i+1))
	}
	if m.Len() != 500 {
		t.Fatalf("len=%d want 500", m.Len())
	}
	for i := 0; i < 500; i++ {
		var k core.ObjectID
		k[0] = byte(i)
		k[1] = byte(i >> 8)
		k[11] = byte(i * 7)
		got, ok := m.Get(k)
		if !ok || got != core.DocID(i+1) {
			t.Fatalf("get %d = %d,%v", i, got, ok)
		}
	}
	// Delete every other entry, then reinsert and grow through tombstones.
	for i := 0; i < 500; i += 2 {
		var k core.ObjectID
		k[0] = byte(i)
		k[1] = byte(i >> 8)
		k[11] = byte(i * 7)
		m.Delete(k)
	}
	for i := 0; i < 500; i += 2 {
		var k core.ObjectID
		k[0] = byte(i)
		k[1] = byte(i >> 8)
		k[11] = byte(i * 7)
		if _, ok := m.Get(k); ok {
			t.Fatalf("deleted %d still present", i)
		}
	}
	for i := 0; i < 1000; i++ {
		var k core.ObjectID
		k[0] = byte(i)
		k[1] = byte(i >> 8)
		k[2] = 9
		m.Set(k, core.DocID(i+1000))
	}
	if m.Len() != 250+1000 {
		t.Fatalf("len=%d want 1250", m.Len())
	}
	for i := 0; i < 1000; i++ {
		var k core.ObjectID
		k[0] = byte(i)
		k[1] = byte(i >> 8)
		k[2] = 9
		if got, ok := m.Get(k); !ok || got != core.DocID(i+1000) {
			t.Fatalf("reinsert get %d = %d,%v", i, got, ok)
		}
	}
}
