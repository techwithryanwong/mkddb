package storage

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// Manifest is the durable per-collection metadata:
//
//	format_version, collection_id, name, options (size classes, tiers, durability),
//	schema/validator version, index specs, checkpoint_lsn, catalog_epoch,
//	history_start_version (oldest version still needed by snapshots),
//	tier file inventory (hot-<width>.dat, warm blocks, cold refs, history.dat).
//
// Written atomically: write manifest.json.tmp, fsync, rename, fsync dir.
// Format policy (D21): readers accept current and N-1 format versions; rolling
// upgrades require every node to understand N-1 before enabling N features.
// TODO(M1): implement with encoding/json (+ CRC sidecar or envelope); loading
// returns (nil, nil) when absent.
type Manifest struct {
	FormatVersion       uint32
	CollectionID        uint64
	Name                string
	CheckpointLSN       core.LSN
	CatalogEpoch        uint64
	HistoryStartVersion uint64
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
