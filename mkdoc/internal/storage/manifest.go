package storage

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// Manifest is the durable per-collection metadata:
//
//	format_version, collection_id, name, options (size classes, tiers, durability),
//	schema/validator version, index specs, checkpoint_lsn, catalog_epoch,
//	tier file inventory (hot-*.dat, warm blocks, cold refs).
//
// Written atomically: write manifest.json.tmp, fsync, rename, fsync dir.
// TODO(M1): implement with encoding/json (+ CRC sidecar or envelope); loading
// returns (nil, nil) when absent.
type Manifest struct {
	FormatVersion uint32
	CollectionID  uint64
	Name          string
	CheckpointLSN core.LSN
	CatalogEpoch  uint64
}

// LoadManifest reads <collectionDir>/manifest.json. TODO(M1): implement.
func LoadManifest(collectionDir string) (*Manifest, error) {
	panic("TODO(M1): manifest load")
}

// StoreAtomic writes the manifest atomically (tmp + fsync + rename + dir fsync).
// TODO(M1): implement.
func (m *Manifest) StoreAtomic(collectionDir string) error {
	panic("TODO(M1): manifest atomic store")
}
