package doc

import (
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// StorageMode etc already defined above.

// Collection is one collection's metadata handle.
type Collection struct {
	mu       sync.RWMutex
	ID       uint64
	DB       string
	DataDir  string
	Options  CollectionOptions
	EpochVal uint64
	ts       *TimeSeriesCollection
}

// Name returns the collection name.
func (c *Collection) Name() string { return c.Options.Name }

// Epoch returns the collection epoch.
func (c *Collection) Epoch() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.EpochVal
}

// SetEpoch sets epoch (internal).
func (c *Collection) SetEpoch(e uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.EpochVal = e
}

// BumpEpoch increments epoch.
func (c *Collection) BumpEpoch() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.EpochVal++
	return c.EpochVal
}

// ValidateOptions validates and normalizes collection options in place.
func (o *CollectionOptions) Validate() error {
	if o == nil {
		return core.Newf(core.KindValidation, "collection options required")
	}
	if o.Name == "" {
		return core.Newf(core.KindValidation, "collection name must not be empty")
	}
	if o.HotMaxBytes < 0 || o.DocMaxBytes < 0 {
		return core.Newf(core.KindValidation, "collection size limits must be >= 0")
	}
	if o.HotMaxBytes == 0 {
		o.HotMaxBytes = core.DefaultHotMaxBytes
	}
	if o.DocMaxBytes == 0 {
		o.DocMaxBytes = core.MaxDocumentBytes
	}
	if o.HotMaxBytes > o.DocMaxBytes {
		return core.Newf(core.KindValidation, "HotMaxBytes must be <= DocMaxBytes")
	}
	if o.DocMaxBytes > core.MaxDocumentBytes {
		return core.Newf(core.KindValidation, "DocMaxBytes must be <= %d", core.MaxDocumentBytes)
	}
	if o.Durability == "" {
		o.Durability = core.DurabilityBalanced
	}
	if !o.Durability.Valid() {
		return core.Newf(core.KindValidation, "invalid durability level %q", o.Durability)
	}
	if o.StorageMode != StorageHybrid && o.StorageMode != StorageLSM {
		return core.Newf(core.KindValidation, "invalid storage mode")
	}
	if o.SchemaVersion == 0 {
		o.SchemaVersion = 1
	}
	// time-series collection options
	if o.TimeSeries != nil {
		if err := o.TimeSeries.Validate(); err != nil {
			return err
		}
	}
	// conflict policy
	if o.ConflictPolicy == "" {
		o.ConflictPolicy = ConflictReject
	}
	switch o.ConflictPolicy {
	case ConflictReject, ConflictLWW, ConflictMergeOps, ConflictCRDT, ConflictCustom:
	default:
		return core.Newf(core.KindValidation, "invalid conflict policy %q", o.ConflictPolicy)
	}
	for i := range o.FieldConflictPolicies {
		fp := &o.FieldConflictPolicies[i]
		if fp.Path == "" {
			return core.Newf(core.KindValidation, "field conflict policy %d requires a path", i)
		}
		p, err := codec.ParsePath(fp.Path)
		if err != nil || p.Wildcard || len(p.Segments) == 0 || hasDollarSegment(p) {
			return core.Newf(core.KindValidation, "invalid field conflict policy path %q", fp.Path)
		}
		switch fp.Policy {
		case ConflictReject, ConflictLWW, ConflictMergeOps, ConflictCRDT, ConflictCustom:
		default:
			return core.Newf(core.KindValidation, "invalid field conflict policy %q", fp.Policy)
		}
	}
	return nil
}

// cloneCollectionOptions returns a deep copy safe to store in catalog entries.
func cloneCollectionOptions(o CollectionOptions) CollectionOptions {
	out := o
	if o.TimeSeries != nil {
		ts := *o.TimeSeries
		out.TimeSeries = &ts
	}
	if len(o.FieldConflictPolicies) > 0 {
		out.FieldConflictPolicies = append([]FieldConflictPolicy(nil), o.FieldConflictPolicies...)
	}
	return out
}

// DefaultCollectionOptions already defined.

// --- type definitions restored ---
type StorageMode uint8

const (
	StorageHybrid StorageMode = iota
	StorageLSM
)

type TimeSeriesOptions struct {
	TimeField          string
	MetaField          string
	Granularity        string
	BucketSpanSecs     uint64
	ExpireAfterSeconds *int64
}

// Validate checks time-series collection options.
func (o TimeSeriesOptions) Validate() error {
	if o.TimeField == "" {
		return core.Newf(core.KindValidation, "time-series requires timeField")
	}
	tp, err := codec.ParsePath(o.TimeField)
	if err != nil || tp.Wildcard || len(tp.Segments) == 0 || hasDollarSegment(tp) {
		return core.Newf(core.KindValidation, "invalid time-series timeField %q", o.TimeField)
	}
	if o.MetaField != "" {
		mp, err := codec.ParsePath(o.MetaField)
		if err != nil || mp.Wildcard || len(mp.Segments) == 0 || hasDollarSegment(mp) {
			return core.Newf(core.KindValidation, "invalid time-series metaField %q", o.MetaField)
		}
		if o.MetaField == o.TimeField {
			return core.Newf(core.KindValidation, "time-series timeField and metaField must differ")
		}
	}
	switch o.Granularity {
	case "", "seconds", "minutes", "hours":
	default:
		return core.Newf(core.KindValidation, "invalid time-series granularity %q", o.Granularity)
	}
	if o.BucketSpanSecs > uint64(1<<53/1000) {
		return core.Newf(core.KindValidation, "time-series bucketSpanSecs too large")
	}
	if o.ExpireAfterSeconds != nil && *o.ExpireAfterSeconds < 0 {
		return core.Newf(core.KindValidation, "time-series expireAfterSeconds must be non-negative")
	}
	return nil
}

func hasDollarSegment(p codec.Path) bool {
	for _, seg := range p.Segments {
		if strings.HasPrefix(seg.Raw, "$") {
			return true
		}
	}
	return false
}

// TimeSeries returns the time-series runtime for this collection (nil for
// regular collections).
func (c *Collection) TimeSeries() *TimeSeriesCollection {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.ts
}

// NewHandle creates a CollectionHandle bound to this collection, enabling
// transparent time-series insert/find routing when TimeSeries options are set.
func (c *Collection) NewHandle(store CollectionStore, hooks Hooks) *CollectionHandle {
	h := NewCollectionHandle(c.Name(), store, hooks)
	if ts := c.TimeSeries(); ts != nil {
		h.TimeSeries = ts
	}
	return h
}

type ConflictPolicy string

const (
	ConflictReject   ConflictPolicy = "reject"
	ConflictLWW      ConflictPolicy = "lww"
	ConflictMergeOps ConflictPolicy = "merge_ops"
	ConflictCRDT     ConflictPolicy = "crdt"
	ConflictCustom   ConflictPolicy = "custom"
)

type FieldConflictPolicy struct {
	Path     string
	Policy   ConflictPolicy
	CRDTType string
}

type CollectionOptions struct {
	Name                  string
	HotMaxBytes           int
	DocMaxBytes           int
	Durability            core.DurabilityLevel
	Validator             string
	TimeSeries            *TimeSeriesOptions
	StorageMode           StorageMode
	AllowWarmTier         bool
	SchemaVersion         uint32
	ConflictPolicy        ConflictPolicy
	FieldConflictPolicies []FieldConflictPolicy
}

func DefaultCollectionOptions(name string) CollectionOptions {
	return CollectionOptions{
		Name:           name,
		HotMaxBytes:    16 * 1024,
		DocMaxBytes:    16 * 1024 * 1024,
		Durability:     core.DurabilityBalanced,
		AllowWarmTier:  true,
		SchemaVersion:  1,
		ConflictPolicy: ConflictReject,
	}
}

// OpenCollection opens an existing collection. Flexible args: (dataDir, name) or (dataDir, db, name).
func OpenCollection(args ...interface{}) (*Collection, error) {
	var dataDir, db, name string
	for _, a := range args {
		switch v := a.(type) {
		case string:
			if dataDir == "" {
				dataDir = v
			} else if db == "" {
				db = v
			} else {
				name = v
			}
		}
	}
	if name == "" {
		// (dataDir, name) form: db defaults to "test"? Use "default"
		name = db
		db = "default"
	}
	if dataDir == "" {
		return nil, core.Newf(core.KindValidation, "dataDir required")
	}
	if name == "" {
		return nil, core.Newf(core.KindValidation, "collection name required")
	}
	cat, err := OpenCatalog(dataDir)
	if err != nil {
		return nil, err
	}
	return cat.GetCollection(db, name)
}

// CreateCollectionCatalog etc handled by Catalog.
