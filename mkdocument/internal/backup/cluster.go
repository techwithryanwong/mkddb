package backup

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/repl"
)

const (
	ClusterBackupFormatVersion uint32 = 1
	clusterManifestMagic              = "MKCLUST1"
	clusterManifestName               = "cluster.json"
	clusterShardsDir                  = "shards"
	IncarnationFileName               = "incarnation.json"
)

// IncarnationState is the durable data-directory incarnation. Restore and PITR
// bump this value so sync clients receive resyncRequired(server_restored).
type IncarnationState struct {
	Incarnation uint64 `json:"incarnation"`
}

// ClusterShardSpec describes one shard (or Raft group) captured by a cluster backup.
type ClusterShardSpec struct {
	ShardID       string
	DataDir       string
	CheckpointLSN core.LSN
	RaftIndex     uint64
	Membership    repl.RaftMembership
	Config        []byte
}

// ClusterCreateOptions configures CreateCluster.
type ClusterCreateOptions struct {
	Shards         []ClusterShardSpec
	IncludeIndexes bool
	ClusterTime    uint64
	Key            []byte
}

// ClusterShardManifest is the per-shard snapshot metadata stored in cluster.json.
type ClusterShardManifest struct {
	ShardID       string              `json:"shard_id"`
	BackupID      string              `json:"backup_id"`
	CheckpointLSN core.LSN            `json:"checkpoint_lsn"`
	RaftIndex     uint64              `json:"raft_index"`
	ClusterTime   uint64              `json:"cluster_time"`
	Membership    repl.RaftMembership `json:"membership"`
	Config        json.RawMessage     `json:"config,omitempty"`
}

// ClusterManifest is the checksummed cluster-wide backup metadata.
type ClusterManifest struct {
	FormatVersion uint32                 `json:"format_version"`
	BackupID      string                 `json:"backup_id"`
	CreatedAtMS   int64                  `json:"created_at_ms"`
	ClusterTime   uint64                 `json:"cluster_time"`
	Incarnation   uint64                 `json:"incarnation"`
	Shards        []ClusterShardManifest `json:"shards"`
}

type clusterEnvelope struct {
	Magic    string          `json:"magic"`
	Format   int             `json:"format"`
	Checksum string          `json:"checksum"`
	Manifest json.RawMessage `json:"manifest"`
}

// ClusterRestoreOptions configures RestoreCluster / PointInTimeCluster.
type ClusterRestoreOptions struct {
	RestoreOptions
	// SingleNode merges every shard into Dest as one data directory.
	// When false, each shard is restored under Dest/shards/<shardID>.
	SingleNode bool
}

// ReadIncarnation returns the data-directory incarnation (1 when unset).
func ReadIncarnation(dataDir string) uint64 {
	if dataDir == "" {
		return 1
	}
	raw, err := os.ReadFile(filepath.Join(dataDir, IncarnationFileName))
	if err != nil {
		return 1
	}
	var st IncarnationState
	if json.Unmarshal(raw, &st) != nil || st.Incarnation == 0 {
		return 1
	}
	return st.Incarnation
}

// WriteIncarnation persists incarnation into dataDir.
func WriteIncarnation(dataDir string, incarnation uint64) error {
	if dataDir == "" {
		return core.Newf(core.KindValidation, "dataDir is required")
	}
	if incarnation == 0 {
		incarnation = 1
	}
	raw, err := json.MarshalIndent(IncarnationState{Incarnation: incarnation}, "", "  ")
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode incarnation")
	}
	raw = append(raw, '\n')
	return writeFileAtomic(filepath.Join(dataDir, IncarnationFileName), raw, 0o600)
}

// BumpIncarnation increments the data-directory incarnation and returns the new value.
func BumpIncarnation(dataDir string) (uint64, error) {
	next := ReadIncarnation(dataDir) + 1
	if err := WriteIncarnation(dataDir, next); err != nil {
		return 0, err
	}
	return next, nil
}

func bumpRestoreIncarnation(dataDir string, previous uint64) error {
	next := previous + 1
	if cur := ReadIncarnation(dataDir); cur+1 > next {
		next = cur + 1
	}
	return WriteIncarnation(dataDir, next)
}

// CreateCluster takes a global snapshot across shards: one cluster time, per-shard
// checkpoints, Raft membership/config, and a nested backup of each shard data dir.
func CreateCluster(backupDir string, opts ClusterCreateOptions) (*ClusterManifest, error) {
	if backupDir == "" {
		return nil, core.Newf(core.KindValidation, "backupDir is required")
	}
	if len(opts.Shards) == 0 {
		return nil, core.Newf(core.KindValidation, "cluster backup requires at least one shard")
	}
	dst := filepath.Clean(backupDir)
	if err := os.MkdirAll(dst, 0o700); err != nil {
		return nil, core.Wrap(core.KindIO, err, "create cluster backup directory")
	}
	if _, err := os.Stat(filepath.Join(dst, clusterManifestName)); err == nil {
		return nil, core.Newf(core.KindConflict, "cluster backup directory %q already contains a manifest", backupDir)
	}
	seen := map[string]bool{}
	var clusterTime = opts.ClusterTime
	var maxInc uint64 = 1
	shards := make([]ClusterShardManifest, 0, len(opts.Shards))
	for _, spec := range opts.Shards {
		id := strings.TrimSpace(spec.ShardID)
		if id == "" || strings.ContainsAny(id, `/\`) {
			return nil, core.Newf(core.KindValidation, "invalid shard id %q", spec.ShardID)
		}
		if seen[id] {
			return nil, core.Newf(core.KindValidation, "duplicate shard id %q", id)
		}
		seen[id] = true
		if spec.DataDir == "" {
			return nil, core.Newf(core.KindValidation, "shard %q data directory is required", id)
		}
		shardBackup := filepath.Join(dst, clusterShardsDir, id)
		m, err := CreateWithOptions(spec.DataDir, shardBackup, CreateOptions{
			IncludeIndexes: opts.IncludeIndexes,
			Key:            opts.Key,
		})
		if err != nil {
			return nil, err
		}
		if err := Verify(shardBackup); err != nil {
			return nil, err
		}
		ct := m.ClusterTime
		if ct > clusterTime {
			clusterTime = ct
		}
		if inc := ReadIncarnation(spec.DataDir); inc > maxInc {
			maxInc = inc
		}
		cp := spec.CheckpointLSN
		if cp == 0 {
			cp = m.CheckpointLSN
		}
		entry := ClusterShardManifest{
			ShardID:       id,
			BackupID:      m.BackupID,
			CheckpointLSN: cp,
			RaftIndex:     spec.RaftIndex,
			ClusterTime:   ct,
			Membership:    spec.Membership,
		}
		if len(spec.Config) > 0 {
			entry.Config = append(json.RawMessage(nil), spec.Config...)
		}
		shards = append(shards, entry)
	}
	sort.Slice(shards, func(i, j int) bool { return shards[i].ShardID < shards[j].ShardID })
	idBytes := make([]byte, 16)
	if _, err := rand.Read(idBytes); err != nil {
		return nil, core.Wrap(core.KindInternal, err, "generate cluster backup id")
	}
	man := &ClusterManifest{
		FormatVersion: ClusterBackupFormatVersion,
		BackupID:      hex.EncodeToString(idBytes),
		CreatedAtMS:   time.Now().UnixMilli(),
		ClusterTime:   clusterTime,
		Incarnation:   maxInc,
		Shards:        shards,
	}
	if err := writeClusterManifest(dst, man); err != nil {
		return nil, err
	}
	return man, nil
}

func writeClusterManifest(backupDir string, m *ClusterManifest) error {
	raw, err := json.Marshal(m)
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode cluster manifest")
	}
	sum := sha256.Sum256(raw)
	env := clusterEnvelope{
		Magic: clusterManifestMagic, Format: 1,
		Checksum: hex.EncodeToString(sum[:]), Manifest: raw,
	}
	data, err := json.Marshal(env)
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode cluster manifest envelope")
	}
	data = append(data, '\n')
	return writeFileAtomic(filepath.Join(backupDir, clusterManifestName), data, 0o600)
}

// LoadClusterManifest reads and validates cluster.json.
func LoadClusterManifest(backupDir string) (*ClusterManifest, error) {
	if backupDir == "" {
		return nil, core.Newf(core.KindValidation, "backup directory is required")
	}
	data, err := os.ReadFile(filepath.Join(backupDir, clusterManifestName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, core.Newf(core.KindNotFound, "cluster manifest not found in %q", backupDir)
		}
		return nil, core.Wrap(core.KindIO, err, "read cluster manifest")
	}
	var env clusterEnvelope
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "parse cluster manifest envelope")
	}
	if env.Magic != clusterManifestMagic {
		return nil, core.Newf(core.KindCorrupt, "cluster manifest magic mismatch")
	}
	sum := sha256.Sum256(env.Manifest)
	if hex.EncodeToString(sum[:]) != env.Checksum {
		return nil, core.Newf(core.KindCorrupt, "cluster manifest checksum mismatch")
	}
	var m ClusterManifest
	if err := json.Unmarshal(env.Manifest, &m); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "parse cluster manifest")
	}
	if err := CheckFormat(FormatBackup, m.FormatVersion); err != nil && m.FormatVersion != ClusterBackupFormatVersion && m.FormatVersion != BackupPrevFormatVersion {
		return nil, core.Newf(core.KindCorrupt, "unsupported cluster backup format version %d", m.FormatVersion)
	}
	if m.FormatVersion != ClusterBackupFormatVersion && m.FormatVersion != BackupPrevFormatVersion {
		return nil, core.Newf(core.KindCorrupt, "unsupported cluster backup format version %d", m.FormatVersion)
	}
	if len(m.Shards) == 0 {
		return nil, core.Newf(core.KindCorrupt, "cluster manifest has no shards")
	}
	return &m, nil
}

// VerifyCluster recomputes the cluster manifest checksum and every shard backup.
func VerifyCluster(backupDir string) error {
	m, err := LoadClusterManifest(backupDir)
	if err != nil {
		return err
	}
	for _, shard := range m.Shards {
		dir := filepath.Join(backupDir, clusterShardsDir, shard.ShardID)
		if err := Verify(dir); err != nil {
			return err
		}
		sm, err := LoadManifest(dir)
		if err != nil {
			return err
		}
		if shard.BackupID != "" && sm.BackupID != shard.BackupID {
			return core.Newf(core.KindCorrupt, "shard %q backup id mismatch", shard.ShardID)
		}
	}
	return nil
}

// RestoreCluster restores a cluster backup into destRoot. With SingleNode, shard
// collections are merged into destRoot as one data directory; otherwise each
// shard is restored under destRoot/shards/<shardID>. Restore bumps incarnation.
func RestoreCluster(backupDir, destRoot string, opts ClusterRestoreOptions) error {
	if err := VerifyCluster(backupDir); err != nil {
		return err
	}
	m, err := LoadClusterManifest(backupDir)
	if err != nil {
		return err
	}
	if destRoot == "" {
		return core.Newf(core.KindValidation, "restore destination is required")
	}
	prev := uint64(1)
	if st, err := os.Stat(destRoot); err == nil && st.IsDir() {
		prev = ReadIncarnation(destRoot)
		entries, derr := os.ReadDir(destRoot)
		if derr != nil {
			return core.Wrap(core.KindIO, derr, "read restore destination")
		}
		if len(entries) > 0 && !opts.Force {
			return core.Newf(core.KindValidation, "refusing to restore into non-empty directory %q (force required)", destRoot)
		}
	}
	if opts.SingleNode {
		if err := restoreClusterSingleNode(backupDir, destRoot, m, opts); err != nil {
			return err
		}
		return bumpRestoreIncarnation(destRoot, prev)
	}
	if err := os.MkdirAll(destRoot, 0o755); err != nil {
		return core.Wrap(core.KindIO, err, "create cluster restore root")
	}
	for _, shard := range m.Shards {
		target := filepath.Join(destRoot, clusterShardsDir, shard.ShardID)
		if err := RestoreWithOptions(filepath.Join(backupDir, clusterShardsDir, shard.ShardID), target, opts.RestoreOptions); err != nil {
			return err
		}
	}
	if raw, err := json.MarshalIndent(m, "", "  "); err == nil {
		_ = writeFileAtomic(filepath.Join(destRoot, clusterManifestName), append(raw, '\n'), 0o600)
	}
	return bumpRestoreIncarnation(destRoot, prev)
}

func restoreClusterSingleNode(backupDir, destRoot string, m *ClusterManifest, opts ClusterRestoreOptions) error {
	stageParent := filepath.Dir(filepath.Clean(destRoot))
	stage, err := os.MkdirTemp(stageParent, ".mkdocument-cluster-restore-*")
	if err != nil {
		return core.Wrap(core.KindIO, err, "create cluster restore staging directory")
	}
	defer os.RemoveAll(stage)
	merged := filepath.Join(stage, "merged")
	if err := os.MkdirAll(merged, 0o755); err != nil {
		return core.Wrap(core.KindIO, err, "create merged restore directory")
	}
	var catalogs []catalogImage
	for _, shard := range m.Shards {
		tmp := filepath.Join(stage, "shard-"+shard.ShardID)
		if err := RestoreWithOptions(filepath.Join(backupDir, clusterShardsDir, shard.ShardID), tmp, opts.RestoreOptions); err != nil {
			return err
		}
		img, err := readCatalogImage(tmp)
		if err != nil {
			return err
		}
		catalogs = append(catalogs, img)
		if err := copyCollectionTrees(tmp, merged); err != nil {
			return err
		}
	}
	if err := writeMergedCatalog(merged, catalogs); err != nil {
		return err
	}
	if st, err := os.Stat(destRoot); err == nil {
		if !opts.Force && dirNonEmpty(destRoot) {
			return core.Newf(core.KindValidation, "refusing to restore into non-empty directory %q (force required)", destRoot)
		}
		if err := os.RemoveAll(destRoot); err != nil {
			return core.Wrap(core.KindIO, err, "replace restore destination")
		}
		_ = st
	} else if !errors.Is(err, os.ErrNotExist) {
		return core.Wrap(core.KindIO, err, "stat restore destination")
	}
	if err := os.Rename(merged, destRoot); err != nil {
		return core.Wrap(core.KindIO, err, "activate merged restore")
	}
	return nil
}

// PointInTimeCluster restores a cluster backup and replays per-shard WAL/oplog
// archives up to targetClusterTime (inclusive).
func PointInTimeCluster(backupDir, destRoot string, targetClusterTime uint64, opts ClusterRestoreOptions) error {
	m, err := LoadClusterManifest(backupDir)
	if err != nil {
		return err
	}
	if targetClusterTime < m.ClusterTime {
		return core.Newf(core.KindValidation, "PITR target cluster time %d is before backup snapshot time %d", targetClusterTime, m.ClusterTime)
	}
	if err := RestoreCluster(backupDir, destRoot, opts); err != nil {
		return err
	}
	for _, shard := range m.Shards {
		shardBackup := filepath.Join(backupDir, clusterShardsDir, shard.ShardID)
		var dataDir string
		if opts.SingleNode {
			dataDir = destRoot
		} else {
			dataDir = filepath.Join(destRoot, clusterShardsDir, shard.ShardID)
		}
		oplog := filepath.Join(shardBackup, "oplog.jsonl")
		if st, err := os.Stat(oplog); err == nil && !st.IsDir() {
			recs, maxTime, rerr := readOplogFile(oplog)
			if rerr != nil {
				return rerr
			}
			if targetClusterTime > maxTime {
				return core.Newf(core.KindValidation, "PITR target cluster time %d is beyond available oplog for shard %s (max %d)", targetClusterTime, shard.ShardID, maxTime)
			}
			if err := replayOplogRecords(dataDir, recs, targetClusterTime); err != nil {
				return err
			}
			continue
		}
		walDir := filepath.Join(shardBackup, "wal-archive", "wal")
		if st, err := os.Stat(walDir); err == nil && st.IsDir() {
			sm, lerr := LoadManifest(shardBackup)
			if lerr != nil {
				return lerr
			}
			if err := ReplayWAL(dataDir, walDir, sm.CheckpointLSN, targetClusterTime); err != nil {
				return err
			}
		}
	}
	return nil
}

type catalogImage struct {
	Version   int                `json:"version"`
	Entries   []doc.CatalogEntry `json:"entries"`
	Epoch     uint64             `json:"epoch"`
	Databases []string           `json:"databases,omitempty"`
	NextID    uint64             `json:"next_id"`
}

func readCatalogImage(dataDir string) (catalogImage, error) {
	raw, err := os.ReadFile(filepath.Join(dataDir, "catalog.json"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return catalogImage{Version: 1, NextID: 1}, nil
		}
		return catalogImage{}, core.Wrap(core.KindIO, err, "read catalog")
	}
	var img catalogImage
	if err := json.Unmarshal(raw, &img); err != nil {
		return catalogImage{}, core.Wrap(core.KindCorrupt, err, "parse catalog")
	}
	if img.Version == 0 {
		img.Version = 1
	}
	if img.NextID == 0 {
		img.NextID = 1
	}
	return img, nil
}

func writeMergedCatalog(dataDir string, images []catalogImage) error {
	out := catalogImage{Version: 1, NextID: 1}
	seen := map[string]bool{}
	dbs := map[string]bool{}
	for _, img := range images {
		if img.Epoch > out.Epoch {
			out.Epoch = img.Epoch
		}
		for _, db := range img.Databases {
			dbs[db] = true
		}
		for _, e := range img.Entries {
			key := e.Database + "\x00" + e.Name
			if seen[key] {
				return core.Newf(core.KindConflict, "collection %s.%s exists on more than one shard", e.Database, e.Name)
			}
			seen[key] = true
			dbs[e.Database] = true
			if e.ID >= out.NextID {
				out.NextID = e.ID + 1
			}
			out.Entries = append(out.Entries, e)
		}
	}
	for db := range dbs {
		out.Databases = append(out.Databases, db)
	}
	sort.Strings(out.Databases)
	sort.Slice(out.Entries, func(i, j int) bool {
		if out.Entries[i].Database != out.Entries[j].Database {
			return out.Entries[i].Database < out.Entries[j].Database
		}
		return out.Entries[i].Name < out.Entries[j].Name
	})
	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode merged catalog")
	}
	return writeFileAtomic(filepath.Join(dataDir, "catalog.json"), append(raw, '\n'), 0o600)
}

func copyCollectionTrees(src, dst string) error {
	entries, err := os.ReadDir(src)
	if err != nil {
		return core.Wrap(core.KindIO, err, "read shard data directory")
	}
	for _, e := range entries {
		name := e.Name()
		if name == "catalog.json" || name == "wal" || name == ".embedded" || name == IncarnationFileName || strings.HasPrefix(name, ".") {
			continue
		}
		if !e.IsDir() {
			continue
		}
		if err := copyDir(filepath.Join(src, name), filepath.Join(dst, name)); err != nil {
			return err
		}
	}
	return nil
}

func copyDir(src, dst string) error {
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, rerr := filepath.Rel(src, path)
		if rerr != nil {
			return rerr
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if d.Type()&os.ModeSymlink != 0 {
			return core.Newf(core.KindValidation, "cluster restore does not follow symlink %q", rel)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		data, rerr := os.ReadFile(path)
		if rerr != nil {
			return core.Wrap(core.KindIO, rerr, "read %q", path)
		}
		return writeFileAtomic(target, data, 0o600)
	})
}

func dirNonEmpty(dir string) bool {
	entries, err := os.ReadDir(dir)
	return err == nil && len(entries) > 0
}
