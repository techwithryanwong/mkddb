package backup

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// FormatKind names an on-disk format family gated for rolling upgrades.
type FormatKind string

const (
	FormatManifest FormatKind = "manifest"
	FormatBackup   FormatKind = "backup"
	FormatIndex    FormatKind = "index"
	FormatOnDisk   FormatKind = "ondisk"

	// OnDiskFormatVersion is the current WAL/page on-disk layout version.
	OnDiskFormatVersion     uint32 = 1
	OnDiskPrevFormatVersion uint32 = 0

	// BackupPrevFormatVersion is the accepted N-1 backup manifest version.
	BackupPrevFormatVersion uint32 = 0
	// IndexPrevFormatVersion is the accepted N-1 index file version.
	IndexPrevFormatVersion uint32 = 0

	upgradeMarkerName = "upgrade.marker"
	upgradePhaseUp    = "upgrading"
	upgradePhaseDone  = "committed"
)

// FormatSpec is the current and N-1 version pair for one format family.
type FormatSpec struct {
	Kind    FormatKind
	Current uint32
	Prev    uint32
}

// FormatSpecs returns the rolling-upgrade gates: readers accept current and N-1.
func FormatSpecs() []FormatSpec {
	return []FormatSpec{
		{Kind: FormatManifest, Current: storage.ManifestFormatVersion, Prev: storage.ManifestPrevFormatVersion},
		{Kind: FormatBackup, Current: BackupFormatVersion, Prev: BackupPrevFormatVersion},
		{Kind: FormatIndex, Current: index.IndexFileFormatVersion, Prev: IndexPrevFormatVersion},
		{Kind: FormatOnDisk, Current: OnDiskFormatVersion, Prev: OnDiskPrevFormatVersion},
	}
}

// SpecFor returns the gate for kind.
func SpecFor(kind FormatKind) (FormatSpec, error) {
	for _, spec := range FormatSpecs() {
		if spec.Kind == kind {
			return spec, nil
		}
	}
	return FormatSpec{}, core.Newf(core.KindValidation, "unknown format kind %q", kind)
}

// AcceptsFormat reports whether version is current or N-1 for kind.
func AcceptsFormat(kind FormatKind, version uint32) bool {
	spec, err := SpecFor(kind)
	if err != nil {
		return false
	}
	return version == spec.Current || version == spec.Prev
}

// CheckFormat accepts current and N-1 and rejects any other version with a
// clear error naming the accepted range.
func CheckFormat(kind FormatKind, version uint32) error {
	spec, err := SpecFor(kind)
	if err != nil {
		return err
	}
	if version == spec.Current || version == spec.Prev {
		return nil
	}
	if version > spec.Current {
		return core.Newf(core.KindCorrupt, "unsupported %s format version %d: reader accepts %d..%d (newer than current %d)", kind, version, spec.Prev, spec.Current, spec.Current)
	}
	return core.Newf(core.KindCorrupt, "unsupported %s format version %d: reader accepts %d..%d", kind, version, spec.Prev, spec.Current)
}

// CheckFormatForReader rejects a file version newer than the reader, which is
// the rollback/old-binary path: an N reader must refuse N+1 clearly.
func CheckFormatForReader(kind FormatKind, fileVersion, readerCurrent uint32) error {
	if fileVersion > readerCurrent {
		return core.Newf(core.KindCorrupt, "unsupported %s format version %d: reader version %d cannot read a newer format", kind, fileVersion, readerCurrent)
	}
	if readerCurrent == 0 {
		return core.Newf(core.KindValidation, "reader format version must be positive")
	}
	prev := uint32(0)
	if readerCurrent > 0 {
		prev = readerCurrent - 1
	}
	if fileVersion == readerCurrent || fileVersion == prev {
		return nil
	}
	return core.Newf(core.KindCorrupt, "unsupported %s format version %d: reader version %d accepts %d..%d", kind, fileVersion, readerCurrent, prev, readerCurrent)
}

// FeatureGate is one upgrade-time feature that may be enabled only after every
// node understands MinVersion of Kind.
type FeatureGate struct {
	Name       string
	Kind       FormatKind
	MinVersion uint32
}

// DefaultFeatureGates are the rolling-upgrade feature flags.
func DefaultFeatureGates() []FeatureGate {
	return []FeatureGate{
		{Name: "manifest_v2", Kind: FormatManifest, MinVersion: storage.ManifestFormatVersion},
		{Name: "backup_encryption", Kind: FormatBackup, MinVersion: BackupFormatVersion},
		{Name: "index_checksum_header", Kind: FormatIndex, MinVersion: index.IndexFileFormatVersion},
		{Name: "ondisk_wal_v1", Kind: FormatOnDisk, MinVersion: OnDiskFormatVersion},
	}
}

// FeatureFlags is the set of enabled upgrade features.
type FeatureFlags map[string]bool

// ClusterFormatMins is the minimum format version understood by every node.
type ClusterFormatMins map[FormatKind]uint32

// CanEnableFeature reports whether every node understands the feature's format.
func CanEnableFeature(gate FeatureGate, mins ClusterFormatMins) error {
	if gate.Name == "" {
		return core.Newf(core.KindValidation, "feature gate requires a name")
	}
	min, ok := mins[gate.Kind]
	if !ok {
		return core.Newf(core.KindValidation, "feature %q cannot enable: cluster minimum for %s is unknown", gate.Name, gate.Kind)
	}
	if min < gate.MinVersion {
		return core.Newf(core.KindValidation, "feature %q requires %s format >= %d; cluster minimum is %d", gate.Name, gate.Kind, gate.MinVersion, min)
	}
	return nil
}

// EnableFeature sets flag name when the cluster minimum allows it.
func EnableFeature(flags FeatureFlags, gate FeatureGate, mins ClusterFormatMins) error {
	if flags == nil {
		return core.Newf(core.KindValidation, "feature flags map is required")
	}
	if err := CanEnableFeature(gate, mins); err != nil {
		return err
	}
	flags[gate.Name] = true
	return nil
}

// FeatureEnabled reports whether name is on.
func FeatureEnabled(flags FeatureFlags, name string) bool {
	return flags != nil && flags[name]
}

// UpgradeMarker records an in-progress or committed format upgrade.
type UpgradeMarker struct {
	FromVersion uint32            `json:"from_version"`
	ToVersion   uint32            `json:"to_version"`
	StartedAtMS int64             `json:"started_at_ms"`
	Phase       string            `json:"phase"`
	Features    []string          `json:"features,omitempty"`
	Formats     map[string]uint32 `json:"formats,omitempty"`
}

func upgradeMarkerPath(dir string) string {
	return filepath.Join(dir, upgradeMarkerName)
}

// WriteUpgradeMarker atomically writes the upgrade marker into dir.
func WriteUpgradeMarker(dir string, marker UpgradeMarker) error {
	if dir == "" {
		return core.Newf(core.KindValidation, "upgrade marker directory is required")
	}
	if marker.ToVersion == 0 {
		return core.Newf(core.KindValidation, "upgrade marker requires to_version")
	}
	if marker.Phase == "" {
		marker.Phase = upgradePhaseUp
	}
	if marker.StartedAtMS == 0 {
		marker.StartedAtMS = time.Now().UnixMilli()
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return core.Wrap(core.KindIO, err, "create upgrade marker directory")
	}
	raw, err := json.MarshalIndent(marker, "", "  ")
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode upgrade marker")
	}
	raw = append(raw, '\n')
	return writeFileAtomic(upgradeMarkerPath(dir), raw, 0o600)
}

// LoadUpgradeMarker reads the upgrade marker. A missing marker returns (nil, nil).
func LoadUpgradeMarker(dir string) (*UpgradeMarker, error) {
	if dir == "" {
		return nil, core.Newf(core.KindValidation, "upgrade marker directory is required")
	}
	raw, err := os.ReadFile(upgradeMarkerPath(dir))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, core.Wrap(core.KindIO, err, "read upgrade marker")
	}
	var marker UpgradeMarker
	if err := json.Unmarshal(raw, &marker); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "parse upgrade marker")
	}
	if marker.ToVersion == 0 || marker.Phase == "" {
		return nil, core.Newf(core.KindCorrupt, "upgrade marker is incomplete")
	}
	return &marker, nil
}

// ClearUpgradeMarker removes the upgrade marker if present.
func ClearUpgradeMarker(dir string) error {
	if dir == "" {
		return core.Newf(core.KindValidation, "upgrade marker directory is required")
	}
	err := os.Remove(upgradeMarkerPath(dir))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return core.Wrap(core.KindIO, err, "remove upgrade marker")
	}
	return nil
}

const formatStateName = "format.versions.json"

func formatStatePath(dir string) string {
	return filepath.Join(dir, formatStateName)
}

func writeFormatState(dir string, versions map[FormatKind]uint32) error {
	wire := make(map[string]uint32, len(versions))
	for k, v := range versions {
		wire[string(k)] = v
	}
	raw, err := json.MarshalIndent(wire, "", "  ")
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode format state")
	}
	raw = append(raw, '\n')
	return writeFileAtomic(formatStatePath(dir), raw, 0o600)
}

func readFormatState(dir string) (map[FormatKind]uint32, error) {
	raw, err := os.ReadFile(formatStatePath(dir))
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "read format state")
	}
	var wire map[string]uint32
	if err := json.Unmarshal(raw, &wire); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "parse format state")
	}
	out := make(map[FormatKind]uint32, len(wire))
	for k, v := range wire {
		out[FormatKind(k)] = v
	}
	return out, nil
}

func currentFormatState() map[FormatKind]uint32 {
	out := make(map[FormatKind]uint32, 4)
	for _, spec := range FormatSpecs() {
		out[spec.Kind] = spec.Current
	}
	return out
}

func prevFormatState() map[FormatKind]uint32 {
	out := make(map[FormatKind]uint32, 4)
	for _, spec := range FormatSpecs() {
		out[spec.Kind] = spec.Prev
	}
	return out
}

func nextFormatState() map[FormatKind]uint32 {
	out := make(map[FormatKind]uint32, 4)
	for _, spec := range FormatSpecs() {
		out[spec.Kind] = spec.Current + 1
	}
	return out
}

// CheckFormatState validates every recorded family against current/N-1 gates.
func CheckFormatState(versions map[FormatKind]uint32) error {
	for _, spec := range FormatSpecs() {
		v, ok := versions[spec.Kind]
		if !ok {
			return core.Newf(core.KindCorrupt, "format state missing %s version", spec.Kind)
		}
		if err := CheckFormat(spec.Kind, v); err != nil {
			return err
		}
	}
	return nil
}

// RollbackUpgrade restores the previous format versions when an upgrade marker
// is still in the upgrading phase, then clears the marker. A committed upgrade
// is left in place.
func RollbackUpgrade(dir string) error {
	marker, err := LoadUpgradeMarker(dir)
	if err != nil {
		return err
	}
	if marker == nil {
		return core.Newf(core.KindNotFound, "no upgrade marker in %q", dir)
	}
	if marker.Phase == upgradePhaseDone {
		return core.Newf(core.KindValidation, "upgrade already committed; rollback requires restore from backup")
	}
	prev := prevFormatState()
	// During N→N+1 the "previous" on-disk state is the pre-upgrade current (N).
	if marker.FromVersion > 0 {
		for _, spec := range FormatSpecs() {
			if spec.Current == marker.FromVersion || spec.Prev == marker.FromVersion {
				prev[spec.Kind] = marker.FromVersion
			} else {
				prev[spec.Kind] = spec.Current
			}
		}
	} else {
		prev = currentFormatState()
	}
	if marker.Formats != nil {
		for k, v := range marker.Formats {
			prev[FormatKind(k)] = v
		}
	}
	if err := writeFormatState(dir, prev); err != nil {
		return err
	}
	return ClearUpgradeMarker(dir)
}

// RunUpgradeRollbackHarness executes N→N+1→rollback on dir:
//  1. write current (N) format versions
//  2. begin upgrade: marker + N+1 versions
//  3. an N reader rejects N+1 with a clear error
//  4. rollback restores N and an N reader accepts again
func RunUpgradeRollbackHarness(dir string) error {
	if dir == "" {
		return core.Newf(core.KindValidation, "upgrade harness directory is required")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return core.Wrap(core.KindIO, err, "create upgrade harness directory")
	}
	nState := currentFormatState()
	if err := writeFormatState(dir, nState); err != nil {
		return err
	}
	if err := CheckFormatState(nState); err != nil {
		return err
	}

	from := storage.ManifestFormatVersion
	to := from + 1
	pre := make(map[string]uint32, len(nState))
	for k, v := range nState {
		pre[string(k)] = v
	}
	if err := WriteUpgradeMarker(dir, UpgradeMarker{
		FromVersion: from,
		ToVersion:   to,
		Phase:       upgradePhaseUp,
		Features:    []string{"manifest_v2"},
		Formats:     pre,
	}); err != nil {
		return err
	}
	n1 := nextFormatState()
	if err := writeFormatState(dir, n1); err != nil {
		return err
	}
	for _, spec := range FormatSpecs() {
		if err := CheckFormat(spec.Kind, n1[spec.Kind]); err == nil {
			return core.Newf(core.KindInternal, "N+1 %s version %d was accepted by the current reader", spec.Kind, n1[spec.Kind])
		} else if !core.IsKind(err, core.KindCorrupt) {
			return err
		}
		if err := CheckFormatForReader(spec.Kind, n1[spec.Kind], spec.Current); err == nil {
			return core.Newf(core.KindInternal, "old reader accepted newer %s format %d", spec.Kind, n1[spec.Kind])
		}
	}
	if err := RollbackUpgrade(dir); err != nil {
		return err
	}
	restored, err := readFormatState(dir)
	if err != nil {
		return err
	}
	if err := CheckFormatState(restored); err != nil {
		return err
	}
	marker, err := LoadUpgradeMarker(dir)
	if err != nil {
		return err
	}
	if marker != nil {
		return core.Newf(core.KindInternal, "upgrade marker remained after rollback")
	}
	return nil
}
