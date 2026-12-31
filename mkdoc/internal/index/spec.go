package index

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
