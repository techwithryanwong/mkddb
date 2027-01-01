package index

import (
	"fmt"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func specBase() IndexSpec {
	return IndexSpec{
		Name: "idx",
		Kind: KindBTree,
		Keys: []IndexField{{Path: "a", Dir: Asc}},
	}
}

type specCase struct {
	name     string
	spec     func() IndexSpec
	valid    bool
	wantKind core.Kind
}

func TestIndexSpecValidateTable(t *testing.T) {
	manyKeys := func(n int) []IndexField {
		keys := make([]IndexField, n)
		for i := range keys {
			keys[i] = IndexField{Path: fmt.Sprintf("f%d", i), Dir: Asc}
		}
		return keys
	}
	compoundKeys := func() []IndexField {
		return []IndexField{{Path: "a", Dir: Asc}, {Path: "b.c", Dir: Desc}}
	}
	expire := func(v int64) *int64 { return &v }

	cases := []specCase{
		// ---- valid specs ----
		{name: "btree asc", spec: specBase, valid: true},
		{name: "btree desc", spec: func() IndexSpec {
			s := specBase()
			s.Keys = []IndexField{{Path: "a", Dir: Desc}}
			return s
		}, valid: true},
		{name: "compound asc desc", spec: func() IndexSpec {
			s := specBase()
			s.Keys = compoundKeys()
			return s
		}, valid: true},
		{name: "max compound fields", spec: func() IndexSpec {
			s := specBase()
			s.Keys = manyKeys(core.MaxCompoundIndexFields)
			return s
		}, valid: true},
		{name: "unique btree", spec: func() IndexSpec {
			s := specBase()
			s.Unique = true
			return s
		}, valid: true},
		{name: "unique hash", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindHash
			s.Unique = true
			return s
		}, valid: true},
		{name: "unique multikey", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindMultikey
			s.Unique = true
			return s
		}, valid: true},
		{name: "sparse", spec: func() IndexSpec {
			s := specBase()
			s.Sparse = true
			return s
		}, valid: true},
		{name: "partial filter", spec: func() IndexSpec {
			s := specBase()
			s.PartialFilter = `{"active":true}`
			return s
		}, valid: true},
		{name: "partial empty object", spec: func() IndexSpec {
			s := specBase()
			s.PartialFilter = `{}`
			return s
		}, valid: true},
		{name: "hidden", spec: func() IndexSpec {
			s := specBase()
			s.Hidden = true
			return s
		}, valid: true},
		{name: "nested path", spec: func() IndexSpec {
			s := specBase()
			s.Keys = []IndexField{{Path: "a.b.c", Dir: Asc}}
			return s
		}, valid: true},
		{name: "escaped path", spec: func() IndexSpec {
			s := specBase()
			s.Keys = []IndexField{{Path: `a\.b`, Dir: Asc}}
			return s
		}, valid: true},
		{name: "name max length", spec: func() IndexSpec {
			s := specBase()
			s.Name = strings.Repeat("n", 255)
			return s
		}, valid: true},
		{name: "collation simple", spec: func() IndexSpec {
			s := specBase()
			s.Collation = "simple"
			return s
		}, valid: true},
		{name: "collation locale", spec: func() IndexSpec {
			s := specBase()
			s.Collation = `{"locale":"en","strength":2}`
			return s
		}, valid: true},
		{name: "ttl zero", spec: func() IndexSpec {
			s := specBase()
			s.ExpireAfterSecs = expire(0)
			return s
		}, valid: true},
		{name: "ttl descending", spec: func() IndexSpec {
			s := specBase()
			s.Keys = []IndexField{{Path: "createdAt", Dir: Desc}}
			s.ExpireAfterSecs = expire(60)
			return s
		}, valid: true},
		{name: "ttl sparse", spec: func() IndexSpec {
			s := specBase()
			s.Sparse = true
			s.ExpireAfterSecs = expire(60)
			return s
		}, valid: true},
		{name: "text with weights", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindText
			s.Keys = []IndexField{{Path: "title", Dir: Asc}, {Path: "body", Dir: Asc}}
			s.Weights = []FieldWeight{{Path: "title", Weight: 3}, {Path: "body", Weight: 1}}
			s.DefaultLanguage = "english"
			return s
		}, valid: true},
		{name: "text minimal", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindText
			return s
		}, valid: true},
		{name: "vector cosine int8", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindVector
			s.Vector = &VectorParams{Dim: 4, Metric: MetricCosine, M: 8, EfConstruction: 64, NList: 4, NProbe: 2, Quantizer: "int8"}
			return s
		}, valid: true},
		{name: "vector l2 binary", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindVector
			s.Vector = &VectorParams{Dim: 1, Metric: MetricL2, Quantizer: "binary"}
			return s
		}, valid: true},
		{name: "vector dot defaults", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindVector
			s.Vector = &VectorParams{Dim: 65536, Metric: MetricDot}
			return s
		}, valid: true},
		{name: "geo 2d", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindGeo2d
			s.Geo = &GeoParams{Kind: "2d"}
			return s
		}, valid: true},
		{name: "geo 2dsphere", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindGeo2dsphere
			s.Geo = &GeoParams{Kind: "2dsphere"}
			return s
		}, valid: true},
		{name: "geo nil params", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindGeo2d
			return s
		}, valid: true},
		{name: "wildcard", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindWildcard
			s.Keys = []IndexField{{Path: "$**", Dir: Asc}}
			s.WildcardProjection = []string{"a", "b.c"}
			return s
		}, valid: true},
		{name: "functional", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindFunctional
			return s
		}, valid: true},
		{name: "bitmap", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindBitmap
			return s
		}, valid: true},

		// ---- invalid names ----
		{name: "empty name", spec: func() IndexSpec {
			s := specBase()
			s.Name = ""
			return s
		}, wantKind: core.KindValidation},
		{name: "whitespace name", spec: func() IndexSpec {
			s := specBase()
			s.Name = "   "
			return s
		}, wantKind: core.KindValidation},
		{name: "name too long", spec: func() IndexSpec {
			s := specBase()
			s.Name = strings.Repeat("n", 256)
			return s
		}, wantKind: core.KindValidation},
		{name: "name slash", spec: func() IndexSpec {
			s := specBase()
			s.Name = "a/b"
			return s
		}, wantKind: core.KindValidation},
		{name: "name backslash", spec: func() IndexSpec {
			s := specBase()
			s.Name = `a\b`
			return s
		}, wantKind: core.KindValidation},
		{name: "name nul", spec: func() IndexSpec {
			s := specBase()
			s.Name = "a\x00b"
			return s
		}, wantKind: core.KindValidation},
		{name: "name dot", spec: func() IndexSpec {
			s := specBase()
			s.Name = "."
			return s
		}, wantKind: core.KindValidation},
		{name: "name dotdot", spec: func() IndexSpec {
			s := specBase()
			s.Name = ".."
			return s
		}, wantKind: core.KindValidation},

		// ---- invalid kinds and keys ----
		{name: "invalid kind", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindFunctional + 1
			return s
		}, wantKind: core.KindValidation},
		{name: "no keys", spec: func() IndexSpec {
			s := specBase()
			s.Keys = nil
			return s
		}, wantKind: core.KindValidation},
		{name: "too many keys", spec: func() IndexSpec {
			s := specBase()
			s.Keys = manyKeys(core.MaxCompoundIndexFields + 1)
			return s
		}, wantKind: core.KindValidation},
		{name: "empty key path", spec: func() IndexSpec {
			s := specBase()
			s.Keys = []IndexField{{Path: "", Dir: Asc}}
			return s
		}, wantKind: core.KindValidation},
		{name: "invalid path escape", spec: func() IndexSpec {
			s := specBase()
			s.Keys = []IndexField{{Path: `a\q`, Dir: Asc}}
			return s
		}, wantKind: core.KindValidation},
		{name: "trailing escape", spec: func() IndexSpec {
			s := specBase()
			s.Keys = []IndexField{{Path: `a\`, Dir: Asc}}
			return s
		}, wantKind: core.KindValidation},
		{name: "invalid direction", spec: func() IndexSpec {
			s := specBase()
			s.Keys = []IndexField{{Path: "a", Dir: SortDir(2)}}
			return s
		}, wantKind: core.KindValidation},
		{name: "duplicate key path", spec: func() IndexSpec {
			s := specBase()
			s.Keys = []IndexField{{Path: "a", Dir: Asc}, {Path: "a", Dir: Desc}}
			return s
		}, wantKind: core.KindValidation},

		// ---- unique unsupported kinds ----
		{name: "unique text", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindText
			s.Unique = true
			return s
		}, wantKind: core.KindValidation},
		{name: "unique vector", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindVector
			s.Unique = true
			s.Vector = &VectorParams{Dim: 2}
			return s
		}, wantKind: core.KindValidation},
		{name: "unique geo", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindGeo2d
			s.Unique = true
			return s
		}, wantKind: core.KindValidation},
		{name: "unique wildcard", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindWildcard
			s.Unique = true
			return s
		}, wantKind: core.KindValidation},
		{name: "unique functional", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindFunctional
			s.Unique = true
			return s
		}, wantKind: core.KindValidation},
		{name: "unique bitmap", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindBitmap
			s.Unique = true
			return s
		}, wantKind: core.KindValidation},

		// ---- sparse and partial filter ----
		{name: "sparse plus partial", spec: func() IndexSpec {
			s := specBase()
			s.Sparse = true
			s.PartialFilter = `{"active":true}`
			return s
		}, wantKind: core.KindValidation},
		{name: "malformed partial filter", spec: func() IndexSpec {
			s := specBase()
			s.PartialFilter = `{"a":}`
			return s
		}, wantKind: core.KindValidation},

		// ---- TTL ----
		{name: "negative ttl", spec: func() IndexSpec {
			s := specBase()
			s.ExpireAfterSecs = expire(-1)
			return s
		}, wantKind: core.KindValidation},
		{name: "compound ttl", spec: func() IndexSpec {
			s := specBase()
			s.Keys = compoundKeys()
			s.ExpireAfterSecs = expire(60)
			return s
		}, wantKind: core.KindValidation},
		{name: "hash ttl", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindHash
			s.ExpireAfterSecs = expire(60)
			return s
		}, wantKind: core.KindValidation},
		{name: "multikey ttl", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindMultikey
			s.ExpireAfterSecs = expire(60)
			return s
		}, wantKind: core.KindValidation},
		{name: "geo ttl", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindGeo2d
			s.ExpireAfterSecs = expire(60)
			return s
		}, wantKind: core.KindValidation},

		// ---- collation ----
		{name: "malformed collation", spec: func() IndexSpec {
			s := specBase()
			s.Collation = `{`
			return s
		}, wantKind: core.KindValidation},
		{name: "collation missing locale", spec: func() IndexSpec {
			s := specBase()
			s.Collation = `{"strength":2}`
			return s
		}, wantKind: core.KindValidation},
		{name: "simple collation with options", spec: func() IndexSpec {
			s := specBase()
			s.Collation = `{"locale":"simple","strength":2}`
			return s
		}, wantKind: core.KindValidation},
		{name: "collation strength out of range", spec: func() IndexSpec {
			s := specBase()
			s.Collation = `{"locale":"en","strength":6}`
			return s
		}, wantKind: core.KindValidation},
		{name: "collation unsupported caseFirst", spec: func() IndexSpec {
			s := specBase()
			s.Collation = `{"locale":"en","caseFirst":"upper"}`
			return s
		}, wantKind: core.KindValidation},
		{name: "collation trailing data", spec: func() IndexSpec {
			s := specBase()
			s.Collation = `{"locale":"en"} {"locale":"fr"}`
			return s
		}, wantKind: core.KindValidation},
		{name: "collation unknown field", spec: func() IndexSpec {
			s := specBase()
			s.Collation = `{"locale":"en","bogus":true}`
			return s
		}, wantKind: core.KindValidation},

		// ---- text settings ----
		{name: "weights on btree", spec: func() IndexSpec {
			s := specBase()
			s.Weights = []FieldWeight{{Path: "a", Weight: 1}}
			return s
		}, wantKind: core.KindValidation},
		{name: "default language on hash", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindHash
			s.DefaultLanguage = "english"
			return s
		}, wantKind: core.KindValidation},
		{name: "text weight zero", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindText
			s.Weights = []FieldWeight{{Path: "a", Weight: 0}}
			return s
		}, wantKind: core.KindValidation},
		{name: "text weight unknown key", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindText
			s.Weights = []FieldWeight{{Path: "missing", Weight: 2}}
			return s
		}, wantKind: core.KindValidation},
		{name: "text duplicate weight", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindText
			s.Weights = []FieldWeight{{Path: "a", Weight: 1}, {Path: "a", Weight: 2}}
			return s
		}, wantKind: core.KindValidation},

		// ---- vector params ----
		{name: "vector params on btree", spec: func() IndexSpec {
			s := specBase()
			s.Vector = &VectorParams{Dim: 4}
			return s
		}, wantKind: core.KindValidation},
		{name: "vector kind without params", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindVector
			return s
		}, wantKind: core.KindValidation},
		{name: "vector dim zero", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindVector
			s.Vector = &VectorParams{Dim: 0}
			return s
		}, wantKind: core.KindValidation},
		{name: "vector dim too large", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindVector
			s.Vector = &VectorParams{Dim: 65537}
			return s
		}, wantKind: core.KindValidation},
		{name: "vector invalid metric", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindVector
			s.Vector = &VectorParams{Dim: 4, Metric: MetricL2 + 1}
			return s
		}, wantKind: core.KindValidation},
		{name: "vector negative M", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindVector
			s.Vector = &VectorParams{Dim: 4, M: -1}
			return s
		}, wantKind: core.KindValidation},
		{name: "vector negative EfConstruction", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindVector
			s.Vector = &VectorParams{Dim: 4, EfConstruction: -1}
			return s
		}, wantKind: core.KindValidation},
		{name: "vector negative NList", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindVector
			s.Vector = &VectorParams{Dim: 4, NList: -1}
			return s
		}, wantKind: core.KindValidation},
		{name: "vector negative NProbe", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindVector
			s.Vector = &VectorParams{Dim: 4, NProbe: -1}
			return s
		}, wantKind: core.KindValidation},
		{name: "vector NProbe exceeds NList", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindVector
			s.Vector = &VectorParams{Dim: 4, NList: 2, NProbe: 3}
			return s
		}, wantKind: core.KindValidation},
		{name: "vector invalid quantizer", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindVector
			s.Vector = &VectorParams{Dim: 4, Quantizer: "fp16"}
			return s
		}, wantKind: core.KindValidation},

		// ---- geo params ----
		{name: "geo params on btree", spec: func() IndexSpec {
			s := specBase()
			s.Geo = &GeoParams{Kind: "2d"}
			return s
		}, wantKind: core.KindValidation},
		{name: "geo 2d mismatched params", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindGeo2d
			s.Geo = &GeoParams{Kind: "2dsphere"}
			return s
		}, wantKind: core.KindValidation},
		{name: "geo 2dsphere mismatched params", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindGeo2dsphere
			s.Geo = &GeoParams{Kind: "2d"}
			return s
		}, wantKind: core.KindValidation},
		{name: "geo 2d empty params kind", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindGeo2d
			s.Geo = &GeoParams{}
			return s
		}, wantKind: core.KindValidation},

		// ---- wildcard projection ----
		{name: "wildcard projection on btree", spec: func() IndexSpec {
			s := specBase()
			s.WildcardProjection = []string{"a"}
			return s
		}, wantKind: core.KindValidation},
		{name: "wildcard projection empty path", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindWildcard
			s.Keys = []IndexField{{Path: "$**", Dir: Asc}}
			s.WildcardProjection = []string{""}
			return s
		}, wantKind: core.KindValidation},
		{name: "wildcard projection bad escape", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindWildcard
			s.Keys = []IndexField{{Path: "$**", Dir: Asc}}
			s.WildcardProjection = []string{`a\q`}
			return s
		}, wantKind: core.KindValidation},
		{name: "wildcard projection duplicate", spec: func() IndexSpec {
			s := specBase()
			s.Kind = KindWildcard
			s.Keys = []IndexField{{Path: "$**", Dir: Asc}}
			s.WildcardProjection = []string{"a", "a"}
			return s
		}, wantKind: core.KindValidation},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := tc.spec()
			err := spec.Validate()
			if tc.valid {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil for valid spec %+v", err, spec)
				}
				return
			}
			if err == nil {
				t.Fatalf("Validate() = nil, want %s for spec %+v", tc.wantKind, spec)
			}
			if !core.IsKind(err, tc.wantKind) {
				t.Fatalf("Validate() error = %v (kind %v), want %s", err, err, tc.wantKind)
			}
		})
	}
}

func TestIndexSpecValidateExistingNames(t *testing.T) {
	existing := specBase()
	existing.Name = "other"
	existing.Keys = []IndexField{{Path: "b", Dir: Asc}}
	spec := specBase()
	if err := spec.Validate(existing); err != nil {
		t.Fatalf("Validate with different existing name: %v", err)
	}
	// Same key pattern under a distinct name is allowed by name-uniqueness validation.
	if err := spec.Validate(existing); err != nil {
		t.Fatalf("distinct name validation failed: %v", err)
	}
	duplicate := specBase()
	if err := spec.Validate(existing, duplicate); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("duplicate name error = %v, want KindDuplicateKey", err)
	}
	// Duplicate detection happens before key validation of the candidate.
	bad := specBase()
	bad.Keys = nil
	if err := bad.Validate(duplicate); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("duplicate name with bad keys error = %v, want KindDuplicateKey", err)
	}
	// Validation failure of a candidate does not reject a different valid spec.
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate without existing: %v", err)
	}
}

func TestManagerRejectsInvalidSpecsWithoutCatalogMutation(t *testing.T) {
	dir := t.TempDir()
	mgr, err := OpenManager("app.docs", dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	good := SimpleIndexSpec("good", "a")
	good.Hidden = true
	if err := mgr.CreateIndex(good); err != nil {
		t.Fatalf("create valid index: %v", err)
	}
	negative := int64(-5)
	compoundTTL := SimpleIndexSpec("ttl_bad", "createdAt")
	compoundTTL.Keys = []IndexField{{Path: "createdAt", Dir: Asc}, {Path: "tenant", Dir: Asc}}
	compoundTTL.ExpireAfterSecs = &negative
	badSpecs := []struct {
		name     string
		spec     IndexSpec
		wantKind core.Kind
	}{
		{name: "empty spec", spec: IndexSpec{}, wantKind: core.KindValidation},
		{name: "duplicate name", spec: SimpleIndexSpec("good", "b"), wantKind: core.KindDuplicateKey},
		{name: "bad direction", spec: func() IndexSpec {
			s := SimpleIndexSpec("bad_dir", "a")
			s.Keys[0].Dir = SortDir(2)
			return s
		}(), wantKind: core.KindValidation},
		{name: "sparse plus partial", spec: func() IndexSpec {
			s := SimpleIndexSpec("sparse_partial", "a")
			s.Sparse = true
			s.PartialFilter = `{"a":1}`
			return s
		}(), wantKind: core.KindValidation},
		{name: "negative ttl", spec: compoundTTL, wantKind: core.KindValidation},
		{name: "bad collation", spec: func() IndexSpec {
			s := SimpleIndexSpec("bad_collation", "a")
			s.Collation = `{"locale":"en","strength":9}`
			return s
		}(), wantKind: core.KindValidation},
		{name: "bad vector", spec: func() IndexSpec {
			s := SimpleIndexSpec("bad_vector", "a")
			s.Kind = KindVector
			s.Vector = &VectorParams{Dim: 0}
			return s
		}(), wantKind: core.KindValidation},
		{name: "bad geo", spec: func() IndexSpec {
			s := SimpleIndexSpec("bad_geo", "a")
			s.Kind = KindGeo2d
			s.Geo = &GeoParams{Kind: "2dsphere"}
			return s
		}(), wantKind: core.KindValidation},
		{name: "bad wildcard projection", spec: func() IndexSpec {
			s := SimpleIndexSpec("bad_wildcard", "$**")
			s.Kind = KindWildcard
			s.WildcardProjection = []string{"a", "a"}
			return s
		}(), wantKind: core.KindValidation},
		{name: "valid spec of unsupported managed kind", spec: func() IndexSpec {
			s := SimpleIndexSpec("functional_idx", "a")
			s.Kind = KindFunctional
			return s
		}(), wantKind: core.KindUnsupported},
	}
	for _, tc := range badSpecs {
		t.Run(tc.name, func(t *testing.T) {
			err := mgr.CreateIndex(tc.spec)
			if !core.IsKind(err, tc.wantKind) {
				t.Fatalf("CreateIndex error = %v (kind %v), want %s", err, err, tc.wantKind)
			}
		})
	}
	// Failed creates must leave the catalog intact.
	specs := mgr.ListIndexes()
	if len(specs) != 1 || specs[0].Name != "good" || !specs[0].Hidden {
		t.Fatalf("catalog after rejected creates = %+v, want only good", specs)
	}
	if ttl := mgr.TTLIndexes(); len(ttl) != 0 {
		t.Fatalf("TTL indexes after rejected creates = %+v, want none", ttl)
	}
	if got, ok := mgr.GetIndex("bad_dir"); ok || got != nil {
		t.Fatalf("rejected index visible in catalog: %v", got)
	}
	if err := mgr.DropIndex("bad_dir"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("DropIndex of rejected spec error = %v, want KindNotFound", err)
	}

	// Valid compound + descending + TTL specs are accepted and persisted.
	ttlSpec := SimpleIndexSpec("ttl_ok", "createdAt")
	expire := int64(30)
	ttlSpec.ExpireAfterSecs = &expire
	ttlSpec.Keys[0].Dir = Desc
	compound := SimpleIndexSpec("compound_ok", "a")
	compound.Keys = []IndexField{{Path: "a", Dir: Desc}, {Path: "b.c", Dir: Asc}}
	for _, spec := range []IndexSpec{ttlSpec, compound} {
		if err := mgr.CreateIndex(spec); err != nil {
			t.Fatalf("create valid spec %q: %v", spec.Name, err)
		}
	}
	if ttl := mgr.TTLIndexes(); len(ttl) != 1 || ttl[0].Name != "ttl_ok" {
		t.Fatalf("TTL indexes = %+v", ttl)
	}
	reopened, err := OpenManager("app.docs", dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	reopenedSpecs := reopened.ListIndexes()
	if len(reopenedSpecs) != 3 {
		t.Fatalf("reopened catalog = %+v, want 3 indexes", reopenedSpecs)
	}
	foundTTL := false
	for _, spec := range reopenedSpecs {
		switch spec.Name {
		case "ttl_ok":
			if spec.ExpireAfterSecs == nil || *spec.ExpireAfterSecs != 30 ||
				len(spec.Keys) != 1 || spec.Keys[0].Dir != Desc {
				t.Fatalf("reopened TTL spec = %+v", spec)
			}
			foundTTL = true
		case "compound_ok":
			if len(spec.Keys) != 2 || spec.Keys[0].Dir != Desc || spec.Keys[1].Dir != Asc {
				t.Fatalf("reopened compound spec = %+v", spec)
			}
		}
	}
	if !foundTTL {
		t.Fatalf("reopened catalog missing TTL index: %+v", reopenedSpecs)
	}
}
