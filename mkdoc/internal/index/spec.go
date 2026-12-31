package index

import (
	"strings"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/collation"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/doc"
)

// IndexKind selects the index implementation.
type IndexKind uint8

const (
	KindBTree IndexKind = iota
	KindHash
	KindMultikey
	KindText
	KindVector
	KindGeo2d
	KindGeo2dsphere
	KindBitmap
	KindWildcard
	KindFunctional
)

// SortDir is the index direction.
type SortDir uint8

const (
	Asc SortDir = iota
	Desc
)

// IndexField is one key field of an index.
type IndexField struct {
	Path string
	Dir  SortDir
}

// VectorMetric is the vector distance metric.
type VectorMetric uint8

const (
	MetricCosine VectorMetric = iota
	MetricDot
	MetricL2
)

// VectorParams configures a vector index.
type VectorParams struct {
	Dim            int
	Metric         VectorMetric
	M              int
	EfConstruction int
	NList          int
	NProbe         int
	// Quantizer: "", "int8", "binary".
	Quantizer string
}

// GeoParams configures a geo index.
type GeoParams struct {
	// Kind is "2d" or "2dsphere".
	Kind string
}

// IndexSpec is a user index request plus planner-facing metadata. It maps 1:1
// onto Mongo createIndex semantics plus vector/search extensions.
type IndexSpec struct {
	Name               string
	Keys               []IndexField
	Kind               IndexKind
	Unique             bool
	Sparse             bool
	PartialFilter      string // serialized MQL filter: only matching docs indexed
	ExpireAfterSecs    *int64 // TTL: delete docs this long after the date field
	Hidden             bool
	Collation          string
	WildcardProjection []string
	Weights            []FieldWeight
	DefaultLanguage    string
	Vector             *VectorParams
	Geo                *GeoParams
}

// FieldWeight is a text-index field weight.
type FieldWeight struct {
	Path   string
	Weight uint32
}

// SimpleIndexSpec builds a single-field ascending B+tree index spec.
func SimpleIndexSpec(name, path string) IndexSpec {
	return IndexSpec{
		Name: name,
		Keys: []IndexField{{Path: path, Dir: Asc}},
		Kind: KindBTree,
	}
}

// Validate checks index options before any keys or catalog state are changed.
func (s IndexSpec) Validate(existing ...IndexSpec) error {
	if strings.TrimSpace(s.Name) == "" || len(s.Name) > 255 || strings.ContainsAny(s.Name, "/\\\x00") || s.Name == "." || s.Name == ".." {
		return core.Newf(core.KindValidation, "invalid index name %q", s.Name)
	}
	for _, other := range existing {
		if other.Name == s.Name {
			return core.Newf(core.KindDuplicateKey, "index %q already exists", s.Name)
		}
	}
	if s.Kind > KindFunctional || len(s.Keys) == 0 || len(s.Keys) > 32 {
		return core.Newf(core.KindValidation, "invalid index key pattern")
	}
	paths := make(map[string]bool, len(s.Keys))
	for _, field := range s.Keys {
		if _, err := codec.ParsePath(field.Path); err != nil {
			return err
		}
		if field.Dir > Desc || paths[field.Path] {
			return core.Newf(core.KindValidation, "invalid or duplicate index key %q", field.Path)
		}
		paths[field.Path] = true
	}
	if s.Unique && s.Kind != KindBTree && s.Kind != KindHash && s.Kind != KindMultikey {
		return core.Newf(core.KindValidation, "index type does not support uniqueness")
	}
	if s.Sparse && s.PartialFilter != "" {
		return core.Newf(core.KindValidation, "sparse and partial are mutually exclusive")
	}
	if s.PartialFilter != "" {
		if _, err := doc.ParseFilter(s.PartialFilter); err != nil {
			return err
		}
	}
	if s.ExpireAfterSecs != nil && (*s.ExpireAfterSecs < 0 || len(s.Keys) != 1 || s.Kind != KindBTree) {
		return core.Newf(core.KindValidation, "TTL requires one ordered date key and nonnegative expiry")
	}
	if _, err := s.keyCollation(); err != nil {
		return err
	}
	if s.Vector != nil || s.Kind == KindVector {
		p := s.Vector
		if s.Kind != KindVector || p == nil || p.Dim < 1 || p.Dim > 65536 || p.Metric > MetricL2 || p.M < 0 || p.EfConstruction < 0 || p.NList < 0 || p.NProbe < 0 || p.NProbe > p.NList || (p.Quantizer != "" && p.Quantizer != "int8" && p.Quantizer != "binary") {
			return core.Newf(core.KindValidation, "invalid vector index parameters")
		}
	}
	if s.Geo != nil || s.Kind == KindGeo2d || s.Kind == KindGeo2dsphere {
		if s.Geo != nil && ((s.Kind != KindGeo2d || s.Geo.Kind != "2d") && (s.Kind != KindGeo2dsphere || s.Geo.Kind != "2dsphere")) {
			return core.Newf(core.KindValidation, "invalid geo index parameters")
		}
	}
	if (len(s.Weights) > 0 || s.DefaultLanguage != "") && s.Kind != KindText {
		return core.Newf(core.KindValidation, "text settings require a text index")
	}
	seen := make(map[string]bool)
	for _, w := range s.Weights {
		if !paths[w.Path] || w.Weight == 0 || seen[w.Path] {
			return core.Newf(core.KindValidation, "invalid text field weight %q", w.Path)
		}
		seen[w.Path] = true
	}
	if len(s.WildcardProjection) > 0 && s.Kind != KindWildcard {
		return core.Newf(core.KindValidation, "wildcard projection requires a wildcard index")
	}
	clear(seen)
	for _, p := range s.WildcardProjection {
		if _, err := codec.ParsePath(p); err != nil {
			return err
		}
		if seen[p] {
			return core.Newf(core.KindValidation, "duplicate wildcard projection field %q", p)
		}
		seen[p] = true
	}
	return nil
}

func (s IndexSpec) keyCollation() (collation.Collation, error) {
	if s.Collation == "" || s.Collation == "simple" {
		return collation.Collation{}, nil
	}
	return collation.Parse(s.Collation)
}
