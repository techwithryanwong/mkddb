package backup

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

func TestFormatGatesAcceptNMinusOneAndRejectNewer(t *testing.T) {
	for _, spec := range FormatSpecs() {
		if err := CheckFormat(spec.Kind, spec.Current); err != nil {
			t.Fatalf("%s current %d: %v", spec.Kind, spec.Current, err)
		}
		if err := CheckFormat(spec.Kind, spec.Prev); err != nil {
			t.Fatalf("%s N-1 %d: %v", spec.Kind, spec.Prev, err)
		}
		if !AcceptsFormat(spec.Kind, spec.Current) || !AcceptsFormat(spec.Kind, spec.Prev) {
			t.Fatalf("%s AcceptsFormat rejected current/N-1", spec.Kind)
		}
		err := CheckFormat(spec.Kind, spec.Current+1)
		if err == nil {
			t.Fatalf("%s accepted N+1 version %d", spec.Kind, spec.Current+1)
		}
		if !core.IsKind(err, core.KindCorrupt) {
			t.Fatalf("%s N+1 error kind = %v", spec.Kind, err)
		}
		if !strings.Contains(err.Error(), "newer than current") && !strings.Contains(err.Error(), "unsupported") {
			t.Fatalf("%s N+1 error not clear: %v", spec.Kind, err)
		}
		if AcceptsFormat(spec.Kind, spec.Current+1) {
			t.Fatalf("%s AcceptsFormat allowed N+1", spec.Kind)
		}
	}
	if err := CheckFormat(FormatKind("nope"), 1); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("unknown kind err = %v", err)
	}
}

func TestOldReaderRejectsNewerFormatClearly(t *testing.T) {
	for _, spec := range FormatSpecs() {
		if err := CheckFormatForReader(spec.Kind, spec.Current, spec.Current); err != nil {
			t.Fatalf("reader N should accept N for %s: %v", spec.Kind, err)
		}
		if spec.Current > 0 {
			if err := CheckFormatForReader(spec.Kind, spec.Prev, spec.Current); err != nil {
				t.Fatalf("reader N should accept N-1 for %s: %v", spec.Kind, err)
			}
		}
		err := CheckFormatForReader(spec.Kind, spec.Current+1, spec.Current)
		if err == nil {
			t.Fatalf("old reader accepted newer %s format", spec.Kind)
		}
		if !strings.Contains(err.Error(), "cannot read a newer format") {
			t.Fatalf("old reader error not clear: %v", err)
		}
	}
}

func TestFeatureGatesRequireClusterMinimum(t *testing.T) {
	flags := FeatureFlags{}
	mins := ClusterFormatMins{
		FormatManifest: storage.ManifestPrevFormatVersion,
		FormatBackup:   BackupPrevFormatVersion,
		FormatIndex:    IndexPrevFormatVersion,
		FormatOnDisk:   OnDiskPrevFormatVersion,
	}
	for _, gate := range DefaultFeatureGates() {
		if err := EnableFeature(flags, gate, mins); err == nil {
			t.Fatalf("feature %q enabled before cluster understood %s %d", gate.Name, gate.Kind, gate.MinVersion)
		}
		if FeatureEnabled(flags, gate.Name) {
			t.Fatalf("feature %q flag set after rejected enable", gate.Name)
		}
	}
	mins[FormatManifest] = storage.ManifestFormatVersion
	mins[FormatBackup] = BackupFormatVersion
	mins[FormatIndex] = index.IndexFileFormatVersion
	mins[FormatOnDisk] = OnDiskFormatVersion
	for _, gate := range DefaultFeatureGates() {
		if err := EnableFeature(flags, gate, mins); err != nil {
			t.Fatalf("enable %q: %v", gate.Name, err)
		}
		if !FeatureEnabled(flags, gate.Name) {
			t.Fatalf("feature %q not set", gate.Name)
		}
	}
	if err := EnableFeature(nil, DefaultFeatureGates()[0], mins); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nil flags err = %v", err)
	}
}

func TestUpgradeMarkerRoundTripAndRollbackHarness(t *testing.T) {
	dir := t.TempDir()
	if marker, err := LoadUpgradeMarker(dir); err != nil || marker != nil {
		t.Fatalf("absent marker = %+v err=%v", marker, err)
	}
	if err := RunUpgradeRollbackHarness(dir); err != nil {
		t.Fatalf("N→N+1→rollback: %v", err)
	}
	restored, err := readFormatState(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckFormatState(restored); err != nil {
		t.Fatalf("restored state: %v", err)
	}
	for _, spec := range FormatSpecs() {
		if restored[spec.Kind] != spec.Current {
			t.Fatalf("restored %s = %d want current %d", spec.Kind, restored[spec.Kind], spec.Current)
		}
	}
}

func TestRollbackUpgradeRequiresMarkerAndHonorsCommitted(t *testing.T) {
	dir := t.TempDir()
	if err := RollbackUpgrade(dir); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("missing marker err = %v", err)
	}
	if err := WriteUpgradeMarker(dir, UpgradeMarker{FromVersion: 2, ToVersion: 3, Phase: upgradePhaseDone}); err != nil {
		t.Fatal(err)
	}
	if err := RollbackUpgrade(dir); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("committed rollback err = %v", err)
	}
	if err := ClearUpgradeMarker(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, upgradeMarkerName)); !os.IsNotExist(err) {
		t.Fatalf("marker still present: %v", err)
	}
}

func TestNMinusOneBackupManifestStillLoads(t *testing.T) {
	dataDir, _ := backupCreateData(t, "shop.orders", 1)
	dir := t.TempDir()
	if _, err := Create(dataDir, dir, false, false); err != nil {
		t.Fatalf("create backup: %v", err)
	}
	m, err := LoadManifest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckFormat(FormatBackup, m.FormatVersion); err != nil {
		t.Fatalf("current backup format: %v", err)
	}
	if err := CheckFormat(FormatBackup, BackupPrevFormatVersion); err != nil {
		t.Fatalf("N-1 backup format gate: %v", err)
	}
}
