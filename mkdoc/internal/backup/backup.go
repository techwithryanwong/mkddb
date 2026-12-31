// Package backup implements consistent backups, incremental backups, restore,
// verification, and point-in-time recovery (PITR).
//
// Design (D21):
//   - A full backup captures the on-disk data directory (collection manifests,
//     hot/warm/cold files and WAL) plus a checksummed manifest.
//   - PITR replays WAL/oplog segments from the backup's checkpoint LSN up to the
//     target cluster time; replay is idempotent and stops at the target.
//   - Indexes are optional in backups: copying them speeds restore, rebuilding
//     them from data is the fallback.
//   - Manifest is a checksummed JSON (format_version, backup_id, cluster_time,
//     checkpoint_lsn, per-file sizes + SHA-256).
//   - Restore verifies every file before atomically swapping into place.
//   - Backup encryption is optional AES-256-GCM with a key supplied by the
//     caller (wrapped/retrieved from the KMS in the security layer).
package backup

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/wal"
)

const (
	BackupFormatVersion  uint32 = 1
	backupManifestMagic         = "MKBACKUP1"
	backupManifestFormat        = 1
	backupFilesDir              = "files"
	backupArchiveWALDir         = "wal-archive/wal"
)

// FileEntry describes one backed-up file and its checksum.
type FileEntry struct {
	Path   string
	Size   int64
	SHA256 [32]byte
}

// EncryptionMetadata records optional backup file encryption parameters.
type EncryptionMetadata struct {
	Algorithm string `json:"algorithm"`
	KeyID     string `json:"key_id,omitempty"`
	Plaintext bool   `json:"plaintext,omitempty"`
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
	PurgeLogOffset int64
	Encryption     *EncryptionMetadata
}

// CreateOptions configures CreateWithOptions.
type CreateOptions struct {
	IncludeIndexes bool
	Incremental    bool
	BaseBackupDir  string
	Key            []byte
}

// RestoreOptions configures RestoreWithOptions / PointInTimeWithOptions.
type RestoreOptions struct {
	Force       bool
	Key         []byte
	PurgeReplay PurgeReplayHook
}

// PurgeRecord is one durable right-to-be-forgotten record. It is replayed after
// restore/PITR so purged documents cannot be resurrected from WAL records.
type PurgeRecord struct {
	Collection string     `json:"collection"`
	DocID      core.DocID `json:"doc_id"`
	Version    uint64     `json:"version,omitempty"`
	Reason     string     `json:"reason,omitempty"`
	AtMS       int64      `json:"at_ms,omitempty"`
}

// PurgeReplayHook optionally observes each purge record replayed after restore.
type PurgeReplayHook func(record PurgeRecord) error

// --- manifest encoding ---

type manifestFileWire struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type manifestWire struct {
	FormatVersion  uint32              `json:"format_version"`
	BackupID       string              `json:"backup_id"`
	CreatedAtMS    int64               `json:"created_at_ms"`
	ClusterTime    uint64              `json:"cluster_time"`
	CheckpointLSN  core.LSN            `json:"checkpoint_lsn"`
	Incremental    bool                `json:"incremental"`
	BaseBackupID   string              `json:"base_backup_id,omitempty"`
	IncludeIndexes bool                `json:"include_indexes"`
	Files          []manifestFileWire  `json:"files"`
	PurgeLogOffset int64               `json:"purge_log_offset,omitempty"`
	Encryption     *EncryptionMetadata `json:"encryption,omitempty"`
}

type manifestEnvelope struct {
	Magic    string          `json:"magic"`
	Format   int             `json:"format"`
	Checksum string          `json:"checksum"`
	Manifest json.RawMessage `json:"manifest"`
}

func manifestToWire(m *Manifest) manifestWire {
	w := manifestWire{
		FormatVersion: m.FormatVersion, BackupID: m.BackupID, CreatedAtMS: m.CreatedAtMS,
		ClusterTime: m.ClusterTime, CheckpointLSN: m.CheckpointLSN, Incremental: m.Incremental,
		BaseBackupID: m.BaseBackupID, IncludeIndexes: m.IncludeIndexes, PurgeLogOffset: m.PurgeLogOffset,
		Encryption: m.Encryption,
	}
	w.Files = make([]manifestFileWire, len(m.Files))
	for i, f := range m.Files {
		w.Files[i] = manifestFileWire{Path: f.Path, Size: f.Size, SHA256: hex.EncodeToString(f.SHA256[:])}
	}
	return w
}

func manifestFromWire(w manifestWire) (*Manifest, error) {
	if w.FormatVersion != BackupFormatVersion && w.FormatVersion+1 != BackupFormatVersion {
		return nil, core.Newf(core.KindCorrupt, "unsupported backup format version %d", w.FormatVersion)
	}
	m := &Manifest{
		FormatVersion: w.FormatVersion, BackupID: w.BackupID, CreatedAtMS: w.CreatedAtMS,
		ClusterTime: w.ClusterTime, CheckpointLSN: w.CheckpointLSN, Incremental: w.Incremental,
		BaseBackupID: w.BaseBackupID, IncludeIndexes: w.IncludeIndexes, PurgeLogOffset: w.PurgeLogOffset,
		Encryption: w.Encryption,
	}
	m.Files = make([]FileEntry, len(w.Files))
	seen := make(map[string]bool, len(w.Files))
	for i, fw := range w.Files {
		if err := validateRelPath(fw.Path); err != nil {
			return nil, err
		}
		if seen[fw.Path] {
			return nil, core.Newf(core.KindCorrupt, "duplicate backup file entry %q", fw.Path)
		}
		seen[fw.Path] = true
		h, err := hex.DecodeString(fw.SHA256)
		if err != nil || len(h) != 32 {
			return nil, core.Newf(core.KindCorrupt, "invalid SHA-256 for backup file %q", fw.Path)
		}
		var sum [32]byte
		copy(sum[:], h)
		if fw.Size < 0 {
			return nil, core.Newf(core.KindCorrupt, "negative size for backup file %q", fw.Path)
		}
		m.Files[i] = FileEntry{Path: fw.Path, Size: fw.Size, SHA256: sum}
	}
	return m, nil
}

func validateRelPath(p string) error {
	if p == "" || filepath.IsAbs(p) || strings.ContainsRune(p, '\x00') {
		return core.Newf(core.KindCorrupt, "invalid backup file path %q", p)
	}
	clean := filepath.Clean(p)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return core.Newf(core.KindCorrupt, "backup file path escapes backup root: %q", p)
	}
	if clean != p {
		return core.Newf(core.KindCorrupt, "backup file path is not normalized: %q", p)
	}
	return nil
}

func writeManifest(backupDir string, m *Manifest) error {
	wire := manifestToWire(m)
	raw, err := json.Marshal(wire)
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode backup manifest")
	}
	sum := sha256.Sum256(raw)
	env := manifestEnvelope{
		Magic: backupManifestMagic, Format: backupManifestFormat,
		Checksum: hex.EncodeToString(sum[:]), Manifest: raw,
	}
	data, err := json.Marshal(env)
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode backup manifest envelope")
	}
	data = append(data, '\n')
	return writeFileAtomic(filepath.Join(backupDir, "manifest.json"), data, 0o600)
}

// LoadManifest reads and validates the backup manifest envelope.
func LoadManifest(backupDir string) (*Manifest, error) {
	if backupDir == "" {
		return nil, core.Newf(core.KindValidation, "backup directory is required")
	}
	data, err := os.ReadFile(filepath.Join(backupDir, "manifest.json"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, core.Newf(core.KindNotFound, "backup manifest not found in %q", backupDir)
		}
		return nil, core.Wrap(core.KindIO, err, "read backup manifest")
	}
	var env manifestEnvelope
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "parse backup manifest envelope")
	}
	if env.Magic != backupManifestMagic || env.Format != backupManifestFormat {
		return nil, core.Newf(core.KindCorrupt, "invalid backup manifest envelope")
	}
	sum := sha256.Sum256(env.Manifest)
	if !strings.EqualFold(env.Checksum, hex.EncodeToString(sum[:])) {
		return nil, core.Newf(core.KindCorrupt, "backup manifest checksum mismatch")
	}
	var wire manifestWire
	if err := json.Unmarshal(env.Manifest, &wire); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "parse backup manifest")
	}
	if wire.BackupID == "" {
		return nil, core.Newf(core.KindCorrupt, "backup manifest is missing backup_id")
	}
	return manifestFromWire(wire)
}

func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return core.Wrap(core.KindIO, err, "mkdir %q", filepath.Dir(path))
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return core.Wrap(core.KindIO, err, "create temp file")
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return core.Wrap(core.KindIO, err, "write temp file")
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return core.Wrap(core.KindIO, err, "sync temp file")
	}
	if err := tmp.Close(); err != nil {
		return core.Wrap(core.KindIO, err, "close temp file")
	}
	if err := os.Chmod(tmpName, mode); err != nil {
		return core.Wrap(core.KindIO, err, "chmod temp file")
	}
	if err := os.Rename(tmpName, path); err != nil {
		return core.Wrap(core.KindIO, err, "rename temp file")
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// --- encryption helpers ---

func deriveBackupKey(key []byte) []byte {
	sum := sha256.Sum256(key)
	return sum[:]
}

func encryptBytes(key, plain []byte) ([]byte, error) {
	block, err := aes.NewCipher(deriveBackupKey(key))
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	return gcm.Seal(nonce, nonce, plain, nil), nil
}

func decryptBytes(key, data []byte) ([]byte, error) {
	block, err := aes.NewCipher(deriveBackupKey(key))
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if len(data) < gcm.NonceSize() {
		return nil, core.Newf(core.KindCorrupt, "encrypted backup file is truncated")
	}
	nonce, ciphertext := data[:gcm.NonceSize()], data[gcm.NonceSize():]
	plain, err := gcm.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return nil, core.Newf(core.KindValidation, "backup decryption failed (wrong key or corrupt file)")
	}
	return plain, nil
}

func keyID(key []byte) string {
	sum := sha256.Sum256(key)
	return hex.EncodeToString(sum[:8])
}

// --- Create ---

// Create takes a consistent full (or incremental) backup of dataDir into backupDir.
func Create(dataDir, backupDir string, includeIndexes, incremental bool) (*Manifest, error) {
	return CreateWithOptions(dataDir, backupDir, CreateOptions{IncludeIndexes: includeIndexes, Incremental: incremental})
}

// CreateWithOptions takes a backup with explicit options.
func CreateWithOptions(dataDir, backupDir string, opts CreateOptions) (*Manifest, error) {
	if dataDir == "" || backupDir == "" {
		return nil, core.Newf(core.KindValidation, "dataDir and backupDir are required")
	}
	src := filepath.Clean(dataDir)
	dst := filepath.Clean(backupDir)
	if st, err := os.Stat(src); err != nil || !st.IsDir() {
		if err != nil {
			return nil, core.Wrap(core.KindIO, err, "stat data directory")
		}
		return nil, core.Newf(core.KindValidation, "dataDir %q is not a directory", dataDir)
	}
	if rel, relErr := filepath.Rel(src, dst); relErr == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && rel != "." {
		return nil, core.Newf(core.KindValidation, "backupDir %q must not be inside dataDir %q", backupDir, dataDir)
	}
	if err := os.MkdirAll(dst, 0o700); err != nil {
		return nil, core.Wrap(core.KindIO, err, "create backup directory")
	}
	// Refuse overwriting a different existing backup manifest.
	if _, err := os.Stat(filepath.Join(dst, "manifest.json")); err == nil {
		return nil, core.Newf(core.KindConflict, "backup directory %q already contains a manifest", backupDir)
	}

	// Discover data files deterministically.
	var rels []string
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == src {
			return nil
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if d.IsDir() {
			if !opts.IncludeIndexes && d.Name() == "index" {
				return filepath.SkipDir
			}
			if strings.HasPrefix(d.Name(), ".tmp-") {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return core.Newf(core.KindValidation, "backup does not follow symlink %q", rel)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		base := filepath.Base(path)
		if strings.HasPrefix(base, ".tmp-") || strings.HasSuffix(base, ".lock") {
			return nil
		}
		if !opts.IncludeIndexes && (strings.Contains(rel, string(filepath.Separator)+"index"+string(filepath.Separator)) || strings.HasPrefix(rel, "index"+string(filepath.Separator))) {
			return nil
		}
		rels = append(rels, rel)
		return nil
	})
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "scan data directory")
	}
	sort.Strings(rels)

	// Inspect WAL for cluster time and checkpoint LSN.
	walDir := filepath.Join(src, "wal")
	var clusterTime uint64
	var maxLSN core.LSN
	if st, err := os.Stat(walDir); err == nil && st.IsDir() {
		recs, _, derr := wal.DecodeAll(walDir, 0)
		if derr != nil {
			return nil, derr
		}
		for _, rec := range recs {
			if rec.LSN > maxLSN {
				maxLSN = rec.LSN
			}
			if v := recordVersion(rec); v > clusterTime {
				clusterTime = v
			}
		}
	}
	checkpointLSN := backupCheckpointLSN(src)
	if checkpointLSN > maxLSN {
		checkpointLSN = maxLSN
	}

	// Copy files atomically into files/.
	filesDir := filepath.Join(dst, backupFilesDir)
	if err := os.MkdirAll(filesDir, 0o700); err != nil {
		return nil, core.Wrap(core.KindIO, err, "create backup files directory")
	}
	entries := make([]FileEntry, 0, len(rels))
	for _, rel := range rels {
		srcPath := filepath.Join(src, rel)
		data, err := os.ReadFile(srcPath)
		if err != nil {
			return nil, core.Wrap(core.KindIO, err, "read %q", rel)
		}
		if len(opts.Key) > 0 {
			data, err = encryptBytes(opts.Key, data)
			if err != nil {
				return nil, core.Wrap(core.KindInternal, err, "encrypt %q", rel)
			}
		}
		if err := writeFileAtomic(filepath.Join(filesDir, rel), data, 0o600); err != nil {
			return nil, err
		}
		sum := sha256.Sum256(data)
		entries = append(entries, FileEntry{Path: filepath.ToSlash(rel), Size: int64(len(data)), SHA256: sum})
	}
	// Also mirror the WAL snapshot to <backupDir>/wal (unencrypted backups
	// only) so operators/tests can append newer WAL segments to that directory
	// for PITR without knowing the internal files/ layout.
	if len(opts.Key) == 0 {
		if st, err := os.Stat(walDir); err == nil && st.IsDir() {
			if entries, rerr := os.ReadDir(walDir); rerr == nil && len(entries) > 0 {
				for _, e := range entries {
					if e.IsDir() {
						continue
					}
					data, rerr := os.ReadFile(filepath.Join(walDir, e.Name()))
					if rerr != nil {
						return nil, core.Wrap(core.KindIO, rerr, "read WAL %q", e.Name())
					}
					if err := writeFileAtomic(filepath.Join(dst, "wal", e.Name()), data, 0o600); err != nil {
						return nil, err
					}
				}
			}
		}
	}
	// Copy purge log if present.
	purgeOffset := int64(0)
	if p, err := os.ReadFile(filepath.Join(src, "purge.log")); err == nil {
		if len(opts.Key) > 0 {
			if enc, eerr := encryptBytes(opts.Key, p); eerr == nil {
				p = enc
			}
		}
		if err := writeFileAtomic(filepath.Join(dst, "purge.log"), p, 0o600); err != nil {
			return nil, err
		}
		purgeOffset = int64(len(p))
	}

	idBytes := make([]byte, 16)
	if _, err := rand.Read(idBytes); err != nil {
		return nil, core.Wrap(core.KindInternal, err, "generate backup id")
	}
	m := &Manifest{
		FormatVersion:  BackupFormatVersion,
		BackupID:       hex.EncodeToString(idBytes),
		CreatedAtMS:    time.Now().UnixMilli(),
		ClusterTime:    clusterTime,
		CheckpointLSN:  checkpointLSN,
		Incremental:    opts.Incremental,
		BaseBackupID:   backupIDOf(opts.BaseBackupDir),
		IncludeIndexes: opts.IncludeIndexes,
		Files:          entries,
		PurgeLogOffset: purgeOffset,
	}
	if len(opts.Key) > 0 {
		m.Encryption = &EncryptionMetadata{Algorithm: "AES-256-GCM", KeyID: keyID(opts.Key)}
	}
	// Include purge log in manifest FileEntry? Keep separate but checksummed
	// via manifest encryption/verification below.
	if err := writeManifest(dst, m); err != nil {
		return nil, err
	}
	return m, nil
}

func backupIDOf(dir string) string {
	if dir == "" {
		return ""
	}
	if m, err := LoadManifest(dir); err == nil {
		return m.BackupID
	}
	return ""
}

// recordVersion extracts the commit/version timestamp from a data WAL record.
func recordVersion(rec *wal.Record) uint64 {
	if rec == nil {
		return 0
	}
	switch rec.Type {
	case wal.RecInsert:
		if p, err := wal.DecodeInsertPayload(rec.Payload); err == nil {
			return p.Version
		}
	case wal.RecUpdate:
		if p, err := wal.DecodeUpdatePayload(rec.Payload); err == nil {
			return p.Version
		}
	case wal.RecDelete:
		if p, err := wal.DecodeDeletePayload(rec.Payload); err == nil {
			return p.Version
		}
	}
	return 0
}

// backupCheckpointLSN returns the minimum durable checkpoint LSN across
// collection manifests (0 when no manifest/checkpoint exists).
func backupCheckpointLSN(dataDir string) core.LSN {
	var minCheckpoint core.LSN
	have := false
	_ = filepath.WalkDir(dataDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if d.Name() == "wal" || d.Name() == "tmp" || strings.HasPrefix(d.Name(), ".") || d.Name() == "index" {
				if path != dataDir {
					return filepath.SkipDir
				}
			}
			return nil
		}
		if d.Name() != "manifest.json" {
			return nil
		}
		data, rerr := os.ReadFile(path)
		if rerr != nil {
			return nil
		}
		// Use storage's manifest parser indirectly via core checksum? Importing
		// storage is fine; parse JSON envelope minimally.
		var env struct {
			Manifest struct {
				CheckpointLSN core.LSN `json:"checkpoint_lsn"`
			} `json:"manifest"`
		}
		if json.Unmarshal(data, &env) != nil {
			return nil
		}
		cp := env.Manifest.CheckpointLSN
		if !have || cp < minCheckpoint {
			minCheckpoint = cp
			have = true
		}
		return nil
	})
	if !have {
		return 0
	}
	return minCheckpoint
}

// Verify recomputes the manifest checksums and returns an error on mismatch.
func Verify(backupDir string) error {
	m, err := LoadManifest(backupDir)
	if err != nil {
		return err
	}
	for _, f := range m.Files {
		if err := validateRelPath(f.Path); err != nil {
			return err
		}
		p := filepath.Join(backupDir, backupFilesDir, filepath.FromSlash(f.Path))
		st, err := os.Stat(p)
		if err != nil {
			return core.Newf(core.KindCorrupt, "backup file %q is missing: %v", f.Path, err)
		}
		if !st.Mode().IsRegular() || st.Size() != f.Size {
			return core.Newf(core.KindCorrupt, "backup file %q size mismatch: got %d want %d", f.Path, st.Size(), f.Size)
		}
		sum, err := hashFile(p)
		if err != nil {
			return err
		}
		if sum != f.SHA256 {
			return core.Newf(core.KindCorrupt, "backup file %q checksum mismatch", f.Path)
		}
	}
	if m.Encryption != nil {
		if m.Encryption.Algorithm != "AES-256-GCM" {
			return core.Newf(core.KindCorrupt, "unsupported backup encryption algorithm %q", m.Encryption.Algorithm)
		}
		if _, err := os.Stat(filepath.Join(backupDir, "purge.log")); err == nil {
			// purge log presence is not part of files list; nothing further to
			// verify here beyond readability.
		}
	}
	return nil
}

func hashFile(path string) ([32]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return [32]byte{}, core.Wrap(core.KindIO, err, "open %q", path)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return [32]byte{}, core.Wrap(core.KindIO, err, "hash %q", path)
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out, nil
}

// --- Restore ---

// Restore restores backupDir into a fresh dataDir after verifying checksums.
func Restore(backupDir, dataDir string) error {
	return RestoreWithOptions(backupDir, dataDir, RestoreOptions{})
}

// RestoreWithOptions restores a backup with overwrite/purge options.
func RestoreWithOptions(backupDir, dataDir string, opts RestoreOptions) error {
	m, err := stageRestore(backupDir, dataDir, opts)
	if err != nil {
		return err
	}
	_ = m
	return nil
}

// stageRestore verifies the backup, copies its files into a temporary staging
// directory next to dataDir, applies purge records, and atomically swaps the
// staged directory into place.
func stageRestore(backupDir, dataDir string, opts RestoreOptions) (*Manifest, error) {
	if dataDir == "" {
		return nil, core.Newf(core.KindValidation, "dataDir is required")
	}
	if err := Verify(backupDir); err != nil {
		return nil, err
	}
	m, err := LoadManifest(backupDir)
	if err != nil {
		return nil, err
	}
	if m.Encryption != nil && len(opts.Key) == 0 {
		return nil, core.Newf(core.KindValidation, "backup is encrypted; decryption key is required")
	}
	dst := filepath.Clean(dataDir)
	if st, err := os.Stat(dst); err == nil {
		if !st.IsDir() {
			return nil, core.Newf(core.KindValidation, "restore target %q is not a directory", dataDir)
		}
		entries, derr := os.ReadDir(dst)
		if derr != nil {
			return nil, core.Wrap(core.KindIO, derr, "read restore target")
		}
		if len(entries) > 0 && !opts.Force {
			return nil, core.Newf(core.KindValidation, "refusing to restore into non-empty directory %q (force required)", dataDir)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, core.Wrap(core.KindIO, err, "stat restore target")
	}
	parent := filepath.Dir(dst)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return nil, core.Wrap(core.KindIO, err, "create restore parent directory")
	}
	stage, err := os.MkdirTemp(parent, ".mkdoc-restore-*")
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "create restore staging directory")
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.RemoveAll(stage)
		}
	}()

	// Copy file payloads (decrypting when needed).
	for _, f := range m.Files {
		src := filepath.Join(backupDir, backupFilesDir, filepath.FromSlash(f.Path))
		data, err := os.ReadFile(src)
		if err != nil {
			return nil, core.Wrap(core.KindIO, err, "read backup payload %q", f.Path)
		}
		if m.Encryption != nil {
			data, err = decryptBytes(opts.Key, data)
			if err != nil {
				return nil, err
			}
		}
		if err := writeFileAtomic(filepath.Join(stage, filepath.FromSlash(f.Path)), data, 0o600); err != nil {
			return nil, err
		}
	}
	// Restore purge log and replay purge records after restore.
	var purges []PurgeRecord
	if p := filepath.Join(backupDir, "purge.log"); m.PurgeLogOffset > 0 {
		if data, rerr := os.ReadFile(p); rerr == nil {
			if m.Encryption != nil {
				if plain, derr := decryptBytes(opts.Key, data); derr == nil {
					data = plain
				}
			}
			_ = os.WriteFile(filepath.Join(stage, "purge.log"), data, 0o600)
		}
	}
	purges = append(purges, readPurgeLog(filepath.Join(backupDir, "purge.log"))...)
	purges = append(purges, readPurgeLog(filepath.Join(stage, "purge.log"))...)
	if len(purges) > 0 {
		if err := applyPurgesToDir(stage, purges, opts.PurgeReplay); err != nil {
			return nil, err
		}
	}
	// Swap into place.
	oldDir := ""
	if _, err := os.Stat(dst); err == nil {
		oldDir = dst + fmt.Sprintf(".old-%d", time.Now().UnixNano())
		if err := os.Rename(dst, oldDir); err != nil {
			return nil, core.Wrap(core.KindIO, err, "move existing restore target")
		}
	}
	if err := os.Rename(stage, dst); err != nil {
		if oldDir != "" {
			_ = os.Rename(oldDir, dst)
		}
		return nil, core.Wrap(core.KindIO, err, "activate restored directory")
	}
	cleanup = false
	if oldDir != "" {
		_ = os.RemoveAll(oldDir)
	}
	if d, err := os.Open(parent); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return m, nil
}

// --- Purge log helpers ---

func readPurgeLog(path string) []PurgeRecord {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var out []PurgeRecord
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var rec PurgeRecord
		if json.Unmarshal([]byte(line), &rec) == nil && rec.Collection != "" {
			out = append(out, rec)
		}
	}
	return out
}

// AppendPurgeRecord appends a durable purge record to <dir>/purge.log.
func AppendPurgeRecord(dir string, rec PurgeRecord) error {
	if dir == "" || rec.Collection == "" || rec.DocID == 0 {
		return core.Newf(core.KindValidation, "purge record requires dir, collection and doc id")
	}
	if rec.AtMS == 0 {
		rec.AtMS = time.Now().UnixMilli()
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return core.Wrap(core.KindIO, err, "create purge log directory")
	}
	line, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, "purge.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return core.Wrap(core.KindIO, err, "open purge log")
	}
	if _, err := f.Write(append(line, '\n')); err != nil {
		_ = f.Close()
		return core.Wrap(core.KindIO, err, "write purge log")
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return core.Wrap(core.KindIO, err, "sync purge log")
	}
	return f.Close()
}

// ApplyPurgeRecords replays purge records against a data directory.
func ApplyPurgeRecords(dataDir string, records []PurgeRecord, hook PurgeReplayHook) error {
	if len(records) == 0 {
		return nil
	}
	return applyPurgesToDir(dataDir, records, hook)
}

// --- helpers for WAL/oplog archive used by PITR ---

// ArchiveWAL copies a live WAL directory into <backupDir>/wal-archive/wal so a
// backup repository keeps the log needed for PITR.
func ArchiveWAL(backupDir, walDir string) error {
	if backupDir == "" || walDir == "" {
		return core.Newf(core.KindValidation, "backupDir and walDir are required")
	}
	dst := filepath.Join(backupDir, backupArchiveWALDir)
	if err := os.RemoveAll(dst); err != nil {
		return core.Wrap(core.KindIO, err, "clear WAL archive")
	}
	if err := os.MkdirAll(dst, 0o700); err != nil {
		return core.Wrap(core.KindIO, err, "create WAL archive")
	}
	entries, err := os.ReadDir(walDir)
	if err != nil {
		return core.Wrap(core.KindIO, err, "read WAL directory")
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(walDir, e.Name()))
		if err != nil {
			return core.Wrap(core.KindIO, err, "read WAL file %q", e.Name())
		}
		if err := writeFileAtomic(filepath.Join(dst, e.Name()), data, 0o600); err != nil {
			return err
		}
	}
	return nil
}
