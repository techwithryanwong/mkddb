package index

import (
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestTTLSpecValidationEdges(t *testing.T) {
	expire := int64(60)
	good := IndexSpec{
		Name:            "ttl",
		Keys:            []IndexField{{Path: "createdAt", Dir: Asc}},
		Kind:            KindBTree,
		ExpireAfterSecs: &expire,
	}
	if err := good.Validate(); err != nil {
		t.Fatalf("valid TTL spec rejected: %v", err)
	}
	if err := ValidateTTLSpec(good); err != nil {
		t.Fatalf("ValidateTTLSpec rejected valid spec: %v", err)
	}

	desc := good
	desc.Name = "ttl_desc"
	desc.Keys = []IndexField{{Path: "createdAt", Dir: Desc}}
	if err := desc.Validate(); err != nil {
		t.Fatalf("descending TTL spec rejected: %v", err)
	}
	if err := ValidateTTLSpec(desc); err != nil {
		t.Fatalf("ValidateTTLSpec rejected descending spec: %v", err)
	}

	compound := good
	compound.Name = "ttl_compound"
	compound.Keys = []IndexField{{Path: "createdAt"}, {Path: "tenant"}}
	if err := compound.Validate(); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("compound TTL spec err = %v, want validation", err)
	}
	if err := ValidateTTLSpec(compound); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("ValidateTTLSpec compound err = %v, want validation", err)
	}

	hash := good
	hash.Name = "ttl_hash"
	hash.Kind = KindHash
	if err := hash.Validate(); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("hash TTL spec err = %v, want validation", err)
	}
	if err := ValidateTTLSpec(hash); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("ValidateTTLSpec hash err = %v, want validation", err)
	}

	multikey := good
	multikey.Name = "ttl_multi"
	multikey.Kind = KindMultikey
	if err := multikey.Validate(); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("multikey TTL spec err = %v, want validation", err)
	}

	negValue := int64(-1)
	neg := good
	neg.Name = "ttl_neg"
	neg.ExpireAfterSecs = &negValue
	if err := neg.Validate(); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("negative TTL spec err = %v, want validation", err)
	}
	if err := ValidateTTLSpec(neg); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("ValidateTTLSpec negative err = %v, want validation", err)
	}

	noExpire := good
	noExpire.Name = "ttl_none"
	noExpire.ExpireAfterSecs = nil
	if err := ValidateTTLSpec(noExpire); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("ValidateTTLSpec missing expiry err = %v, want validation", err)
	}

	// create with existing index duplicate name detection
	existing := good
	existing.Name = "ttl"
	if err := good.Validate(existing); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("duplicate name err = %v, want duplicate key", err)
	}
}

func TestTTLIndexSkipsNonDateValues(t *testing.T) {
	f := newTTLFixture(t, 5, false)
	f.insert(t, "str", core.Value{Kind: core.KindString, Str: "2020-01-01"})
	f.insert(t, "num", core.Value{Kind: core.KindInt32, Int32: 42})
	f.insert(t, "date", ttlDate(1_700_000_000_000-60000))
	idx, ok := f.manager.GetIndex("ttl_createdAt")
	if !ok {
		t.Fatal("ttl index missing")
	}
	refs, err := idx.LookupRange(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 {
		t.Fatalf("ttl index entries = %d, want 1 (only the date document)", len(refs))
	}
	sw := &TTLSweeper{Manager: f.manager, Collection: f.handle}
	n, err := sw.Sweep(1_700_000_000_000)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("sweep deleted = %d, want 1", n)
	}
	if !f.has(t, "str") || !f.has(t, "num") {
		t.Fatal("non-date documents must not be deleted by TTL sweeps")
	}
}
