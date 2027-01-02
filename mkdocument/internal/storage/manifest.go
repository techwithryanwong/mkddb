package storage

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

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
//
// On-disk representation is a small JSON envelope carrying the raw manifest
// JSON plus its CRC32C, so truncation/bit-flips are detected even when the
// JSON itself would still parse. Current format version is 2; version 1 is the
// accepted N-1 format (its optional fields default to zero).
const (
	ManifestFormatVersion     uint32 = 2
	ManifestPrevFormatVersion uint32 = 1
	ManifestEnvelopeFormat    int    = 1
	manifestMagic             string = "mkdocument-manifest"
	manifestFileName          string = "manifest.json"
)

// ManifestFile describes one tracked data file belonging to a collection.
type ManifestFile struct {
	Kind       string `json:"kind"` // hot | warm | cold | history | index
	Name       string `json:"name"`
	SizeBytes  int64  `json:"size_bytes,omitempty"`
	Checksum   uint32 `json:"checksum,omitempty"`
	Pages      uint64 `json:"pages,omitempty"`
	Path       string `json:"path,omitempty"`
	Generation uint64 `json:"generation,omitempty"`
}

// Manifest is the durable per-collection metadata.
type Manifest struct {
	FormatVersion       uint32          `json:"format_version"`
	CollectionID        uint64          `json:"collection_id"`
	Name                string          `json:"name"`
	Options             json.RawMessage `json:"options,omitempty"`
	SchemaVersion       uint64          `json:"schema_version,omitempty"`
	ValidatorVersion    uint64          `json:"validator_version,omitempty"`
	IndexSpecs          json.RawMessage `json:"index_specs,omitempty"`
	CheckpointLSN       core.LSN        `json:"checkpoint_lsn"`
	CatalogEpoch        uint64          `json:"catalog_epoch"`
	HistoryStartVersion uint64          `json:"history_start_version"`
	DocVersionHighWater uint64          `json:"doc_version_high_water,omitempty"`
	Files               []ManifestFile  `json:"files,omitempty"`
}

type manifestEnvelope struct {
	Magic    string          `json:"magic"`
	Format   int             `json:"envelope_format"`
	Checksum uint32          `json:"checksum"`
	Manifest json.RawMessage `json:"manifest"`
}

// Fault-injection hooks used by crash tests (task M1-08). Tests may replace
// these and restore them; production code never mutates them.
var (
	fsyncFile        = func(f *os.File) error { return f.Sync() }
	renameFile       = os.Rename
	manifestWriteRaw = func(f *os.File, data []byte) (int, error) { return f.Write(data) }
)

// ManifestPath returns the manifest path inside collectionDir.
func ManifestPath(collectionDir string) string {
	return filepath.Join(collectionDir, manifestFileName)
}

// MarshalManifest encodes m into the checksum-protected envelope.
func MarshalManifest(m *Manifest) ([]byte, error) {
	if m == nil {
		return nil, core.Newf(core.KindValidation, "nil manifest")
	}
	cp := *m
	if cp.FormatVersion == 0 {
		cp.FormatVersion = ManifestFormatVersion
	}
	raw, err := json.Marshal(&cp)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "encode manifest")
	}
	env := manifestEnvelope{
		Magic:    manifestMagic,
		Format:   ManifestEnvelopeFormat,
		Checksum: Checksum(raw),
		Manifest: raw,
	}
	data, err := json.Marshal(&env)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "encode manifest envelope")
	}
	data = append(data, '\n')
	return data, nil
}

// UnmarshalManifest decodes and validates a checksum-protected envelope.
func UnmarshalManifest(data []byte) (*Manifest, error) {
	if len(data) == 0 {
		return nil, core.Newf(core.KindCorrupt, "manifest is empty")
	}
	var env manifestEnvelope
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "parse manifest envelope")
	}
	if env.Magic != manifestMagic {
		return nil, core.Newf(core.KindCorrupt, "manifest magic %q is invalid", env.Magic)
	}
	if env.Format != ManifestEnvelopeFormat {
		return nil, core.Newf(core.KindValidation, "unsupported manifest envelope format %d", env.Format)
	}
	if len(env.Manifest) == 0 {
		return nil, core.Newf(core.KindCorrupt, "manifest payload is empty")
	}
	got := Checksum(env.Manifest)
	if got != env.Checksum {
		return nil, &core.Error{
			Kind: core.KindCorrupt,
			Msg:  "manifest checksum mismatch",
			Details: map[string]string{
				"expected": utoa32(env.Checksum),
				"actual":   utoa32(got),
			},
		}
	}
	var m Manifest
	if err := json.Unmarshal(env.Manifest, &m); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "parse manifest payload")
	}
	if m.FormatVersion < ManifestPrevFormatVersion || m.FormatVersion > ManifestFormatVersion {
		return nil, core.Newf(core.KindValidation, "unsupported manifest format version %d (accept %d..%d)", m.FormatVersion, ManifestPrevFormatVersion, ManifestFormatVersion)
	}
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return &m, nil
}

// Validate checks structural invariants of a manifest.
func (m *Manifest) Validate() error {
	if m == nil {
		return core.Newf(core.KindValidation, "nil manifest")
	}
	if m.FormatVersion < ManifestPrevFormatVersion || m.FormatVersion > ManifestFormatVersion {
		return core.Newf(core.KindValidation, "unsupported manifest format version %d", m.FormatVersion)
	}
	if len(m.Name) == 0 {
		return core.Newf(core.KindValidation, "manifest collection name must not be empty")
	}
	if len(m.Options) > 0 && !json.Valid(m.Options) {
		return core.Newf(core.KindValidation, "manifest options is not valid JSON")
	}
	if len(m.IndexSpecs) > 0 && !json.Valid(m.IndexSpecs) {
		return core.Newf(core.KindValidation, "manifest index specs is not valid JSON")
	}
	for _, f := range m.Files {
		if f.Kind == "" || f.Name == "" {
			return core.Newf(core.KindValidation, "manifest file entry requires kind and name")
		}
		if f.SizeBytes < 0 {
			return core.Newf(core.KindValidation, "manifest file %q has negative size %d", f.Name, f.SizeBytes)
		}
	}
	return nil
}

// LoadManifest reads <collectionDir>/manifest.json. It returns (nil, nil) when
// the manifest is absent. Current and N-1 format versions are accepted.
func LoadManifest(collectionDir string) (*Manifest, error) {
	if collectionDir == "" {
		return nil, core.Newf(core.KindValidation, "collection directory must not be empty")
	}
	path := ManifestPath(collectionDir)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, core.Wrap(core.KindIO, err, "read manifest %q", path)
	}
	m, err := UnmarshalManifest(data)
	if err != nil {
		return nil, err
	}
	return m, nil
}

// StoreAtomic writes the manifest atomically (tmp + fsync + rename + dir fsync).
// On any failure the previous manifest.json remains intact and the temp file is
// removed.
func (m *Manifest) StoreAtomic(collectionDir string) error {
	if m == nil {
		return core.Newf(core.KindValidation, "nil manifest")
	}
	if collectionDir == "" {
		return core.Newf(core.KindValidation, "collection directory must not be empty")
	}
	if m.FormatVersion == 0 {
		m.FormatVersion = ManifestFormatVersion
	}
	if err := m.Validate(); err != nil {
		return err
	}
	data, err := MarshalManifest(m)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(collectionDir, 0o755); err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "create collection directory %q", collectionDir))
	}
	finalPath := ManifestPath(collectionDir)
	tmpPath := finalPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "create manifest temp %q", tmpPath))
	}
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(tmpPath)
	}
	n, werr := manifestWriteRaw(f, data)
	if werr != nil {
		cleanup()
		return MapStorageError(core.Wrap(core.KindIO, werr, "write manifest temp %q", tmpPath))
	}
	if n != len(data) {
		cleanup()
		return core.Newf(core.KindIO, "short write to manifest temp %q: %d of %d bytes", tmpPath, n, len(data))
	}
	if err := fsyncFile(f); err != nil {
		cleanup()
		return MapStorageError(core.Wrap(core.KindIO, err, "fsync manifest temp %q", tmpPath))
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return core.Wrap(core.KindIO, err, "close manifest temp %q", tmpPath)
	}
	if err := renameFile(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return core.Wrap(core.KindIO, err, "rename manifest temp %q to %q", tmpPath, finalPath)
	}
	dir, err := os.Open(collectionDir)
	if err != nil {
		return core.Wrap(core.KindIO, err, "open collection directory %q for fsync", collectionDir)
	}
	syncErr := fsyncFile(dir)
	closeErr := dir.Close()
	if syncErr != nil {
		return core.Wrap(core.KindIO, syncErr, "fsync collection directory %q", collectionDir)
	}
	if closeErr != nil {
		return core.Wrap(core.KindIO, closeErr, "close collection directory %q", collectionDir)
	}
	return nil
}
