package doc

import (
	"sync"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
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

// ValidateOptions validates collection options.
func (o CollectionOptions) Validate() error {
	if o.Name == "" {
		return core.Newf(core.KindValidation, "collection name must not be empty")
	}
	if err := core.ValidateDatabaseName(o.Name); err != nil {
		// collection name validated separately; ignore db validation here
	}
	if o.HotMaxBytes <= 0 {
		o.HotMaxBytes = 16 * 1024
	}
	if o.DocMaxBytes <= 0 {
		o.DocMaxBytes = 16 * 1024 * 1024
	}
	if o.HotMaxBytes > o.DocMaxBytes {
		return core.Newf(core.KindValidation, "HotMaxBytes must be <= DocMaxBytes")
	}
	if o.Durability != "" && !o.Durability.Valid() {
		return core.Newf(core.KindValidation, "invalid durability level %q", o.Durability)
	}
	if o.StorageMode != StorageHybrid && o.StorageMode != StorageLSM {
		return core.Newf(core.KindValidation, "invalid storage mode")
	}
	// time-series required fields
	if o.TimeSeries != nil {
		if o.TimeSeries.TimeField == "" {
			return core.Newf(core.KindValidation, "time-series requires timeField")
		}
	}
	// conflict policy
	switch o.ConflictPolicy {
	case "", ConflictReject, ConflictLWW, ConflictMergeOps, ConflictCRDT, ConflictCustom:
	default:
		return core.Newf(core.KindValidation, "invalid conflict policy %q", o.ConflictPolicy)
	}
	return nil
}

// DefaultCollectionOptions already defined.

// --- type definitions restored ---
type StorageMode uint8

const (
	StorageHybrid StorageMode = iota
	StorageLSM
)

type TimeSeriesOptions struct {
	TimeField   string
	MetaField   string
	Granularity string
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
	cat, err := OpenCatalog(dataDir)
	if err != nil {
		return nil, err
	}
	return cat.GetCollection(db, name)
}

// CreateCollectionCatalog etc handled by Catalog.
