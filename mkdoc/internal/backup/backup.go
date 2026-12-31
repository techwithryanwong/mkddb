// Package backup implements consistent backups, incremental backups, restore,
// verification, and point-in-time recovery (PITR).
//
// Design (D21):
//   - A full backup takes a consistent MVCC snapshot S (read timestamp),
//     captures the per-collection manifests + hot/warm/cold files as of S
//     (copy-on-write or file copy while writers continue), and records the WAL
//     position/checkpoint LSN <= S so the backup can be opened cleanly.
//   - Incremental backups copy only files/segments changed since the previous
//     backup's checkpoint LSN (page-level diff or WAL segment range).
//   - PITR replays WAL/oplog segments from the backup's checkpoint LSN up to the
//     target cluster time; replay is idempotent and stops at the target.
//   - Indexes are optional in backups: copying them speeds restore, rebuilding
//     them from data is the fallback and must produce identical results.
//   - Manifest is a checksummed JSON (format_version, backup_id, cluster time,
//     checkpoint_lsn, per-file sizes + SHA-256). Restore verifies every file
//     before atomically swapping into place; backup encryption keys are wrapped
//     via internal/security KMS (TODO M12).
//   - Upgrades: both backup reader and on-disk formats accept current and N-1
//     format versions; rolling upgrades require all nodes to understand N-1
//     before enabling N features (see docs/DECISIONS.md D21).
//
// Restore/backup are also exposed in the CLI (`mkdoc backup|restore`) and the
// admin API. See IMPLEMENTATION_PLAN.md milestone M13.
package backup

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// FileEntry describes one backed-up file and its checksum.
type FileEntry struct {
	Path   string
	Size   int64
	SHA256 [32]byte
}

// Manifest is the checksummed backup metadata.
type Manifest struct {
	FormatVersion  uint32
	BackupID       string
	CreatedAtMS    int64
	ClusterTime    uint64 // HLC timestamp of the snapshot
	CheckpointLSN  core.LSN
	Incremental    bool
	BaseBackupID   string
	IncludeIndexes bool
	Files          []FileEntry
}

// Create takes a consistent full (or incremental) backup of dataDir into backupDir.
// TODO(M13): implement using a pinned MVCC snapshot + copy-on-write/file copy +
// manifest checksums; must not block writers for the duration of the copy.
func Create(dataDir, backupDir string, includeIndexes, incremental bool) (*Manifest, error) {
	panic("TODO(M13): consistent backup")
}

// Restore restores backupDir into a fresh dataDir after verifying checksums.
// TODO(M13): implement; verify manifest + every file before swapping; refuse to
// restore over an existing non-empty dataDir unless explicitly forced.
func Restore(backupDir, dataDir string) error {
	panic("TODO(M13): restore")
}

// Verify recomputes the manifest checksums and returns an error on mismatch.
// TODO(M13): implement.
func Verify(backupDir string) error {
	panic("TODO(M13): verify backup")
}

// PointInTime restores backupDir into dataDir and replays WAL/oplog up to
// targetClusterTime (inclusive). TODO(M13): implement with idempotent replay and
// a clear error when the target is before the backup or beyond available WAL.
func PointInTime(backupDir, dataDir string, targetClusterTime uint64) error {
	panic("TODO(M13): point-in-time recovery")
}
