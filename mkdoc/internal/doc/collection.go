package doc

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// StorageMode selects the per-collection storage layout.
// v1 supports only StorageHybrid (fixed-width hot slots + warm block store).
// StorageLSM is reserved: an LSM mode is explicitly deferred to post-v1 (D17)
// until benchmarks justify a second storage layout and its test matrix.
type StorageMode uint8

const (
	// StorageHybrid is the default (and only v1) layout: fixed-width hot slots
	// plus the warm compressed block store.
	StorageHybrid StorageMode = iota
	// StorageLSM is reserved for a future write-optimized mode; not in v1.
	StorageLSM
)

// TimeSeriesOptions enables time-series behavior on a collection.
type TimeSeriesOptions struct {
	TimeField   string
	MetaField   string
	Granularity string // "seconds" | "minutes" | "hours"
}

// CollectionOptions configures a collection. A collection is a catalog entry
// referencing storage tables (hot size classes / warm block store), index
// definitions, a validator, a durability tier, doc size caps, and optional
// time-series options.
//
// TODO(M2): Catalog (persistent list of collections + epoch, loaded at startup,
// updated on DDL with an atomic manifest swap + WAL DDL record); create, drop,
// rename, collMod (change validator/TTL/hidden etc.); validation of index specs
// (unique names, TTL only on a single-field date index, no compound TTL).
// Documents > HotMaxBytes payload go to the warm block store (D19) unless
// AllowWarmTier is false, in which case inserts fail with KindValidation.
type CollectionOptions struct {
	Name          string
	HotMaxBytes   int
	DocMaxBytes   int
	Durability    core.DurabilityLevel
	Validator     string // $jsonSchema text, empty = no validation
	TimeSeries    *TimeSeriesOptions
	StorageMode   StorageMode
	AllowWarmTier bool
}

// DefaultCollectionOptions returns defaults for a new collection.
func DefaultCollectionOptions(name string) CollectionOptions {
	return CollectionOptions{
		Name:          name,
		HotMaxBytes:   16 * 1024,
		DocMaxBytes:   16 * 1024 * 1024,
		Durability:    core.DurabilityBalanced,
		AllowWarmTier: true,
	}
}

// Collection is one collection's metadata handle.
type Collection struct {
	ID      uint64
	Options CollectionOptions
	// TODO(M2): storage handles per size class, index manager, validator, stats
}

// Name returns the collection name.
func (c *Collection) Name() string { return c.Options.Name }

// OpenCollection opens an existing collection (load manifest, indexes, validator).
func OpenCollection(dbDir, name string) (*Collection, error) {
	panic("TODO(M2): OpenCollection")
}
