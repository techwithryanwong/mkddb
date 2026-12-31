package backup

import (
	"bufio"
	"encoding/json"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

// PointInTime restores backupDir into dataDir and replays WAL/oplog up to
// targetClusterTime (inclusive). WAL is taken from <backupDir>/wal-archive/wal
// when present (see ArchiveWAL), otherwise from the WAL snapshot captured by
// the backup itself. An oplog archive at <backupDir>/oplog.jsonl is supported
// for cluster PITR archives.
func PointInTime(backupDir, dataDir string, targetClusterTime uint64) error {
	return PointInTimeWithOptions(backupDir, dataDir, targetClusterTime, RestoreOptions{})
}

// PointInTimeOptions configures PITR (forces overwrite, decryption key, purge
// replay hook, and an optional explicit WAL/oplog archive directory).
type PointInTimeOptions struct {
	RestoreOptions
	WALDir    string
	OplogFile string
}

// PointInTimeWithOptions performs PITR with restore options.
func PointInTimeWithOptions(backupDir, dataDir string, targetClusterTime uint64, opts RestoreOptions) error {
	return PointInTimeFrom(backupDir, dataDir, targetClusterTime, PointInTimeOptions{RestoreOptions: opts})
}

// PointInTimeFrom performs PITR with an explicit WAL/oplog source when set.
func PointInTimeFrom(backupDir, dataDir string, targetClusterTime uint64, opts PointInTimeOptions) error {
	if backupDir == "" || dataDir == "" {
		return core.Newf(core.KindValidation, "backupDir and dataDir are required")
	}
	if err := Verify(backupDir); err != nil {
		return err
	}
	m, err := LoadManifest(backupDir)
	if err != nil {
		return err
	}
	if targetClusterTime < m.ClusterTime {
		return core.Newf(core.KindValidation, "PITR target cluster time %d is before backup snapshot time %d", targetClusterTime, m.ClusterTime)
	}

	// Locate the log archive. Explicit override wins; then oplog archive; then
	// unencrypted WAL archive; otherwise extract the backup's WAL snapshot.
	oplogPath := opts.OplogFile
	if oplogPath == "" {
		candidate := filepath.Join(backupDir, "oplog.jsonl")
		if st, err := os.Stat(candidate); err == nil && !st.IsDir() {
			oplogPath = candidate
		}
	}
	var walDir string
	var cleanupWAL func()
	if oplogPath == "" {
		var perr error
		walDir, cleanupWAL, perr = resolvePITRWALDir(backupDir, m, opts.WALDir, opts.Key)
		if perr != nil {
			return perr
		}
		if cleanupWAL != nil {
			defer cleanupWAL()
		}
	}

	// Determine the maximum available log time before mutating dataDir.
	if oplogPath != "" {
		recs, maxTime, err := readOplogFile(oplogPath)
		if err != nil {
			return err
		}
		if targetClusterTime > maxTime {
			return core.Newf(core.KindValidation, "PITR target cluster time %d is beyond available oplog (max %d)", targetClusterTime, maxTime)
		}
		// Restore, then replay oplog and purge records.
		if err := RestoreWithOptions(backupDir, dataDir, opts.RestoreOptions); err != nil {
			return err
		}
		if err := replayOplogRecords(dataDir, recs, targetClusterTime); err != nil {
			return err
		}
		return replayPurgesAfterPITR(backupDir, dataDir, opts.PurgeReplay, targetClusterTime)
	}
	if walDir == "" {
		if targetClusterTime > m.ClusterTime {
			return core.Newf(core.KindValidation, "PITR target cluster time %d is beyond available WAL (max %d)", targetClusterTime, m.ClusterTime)
		}
		return RestoreWithOptions(backupDir, dataDir, opts.RestoreOptions)
	}
	maxTime, err := maxWALVersion(walDir)
	if err != nil {
		return err
	}
	if targetClusterTime > maxTime {
		return core.Newf(core.KindValidation, "PITR target cluster time %d is beyond available WAL (max %d)", targetClusterTime, maxTime)
	}
	if err := RestoreWithOptions(backupDir, dataDir, opts.RestoreOptions); err != nil {
		return err
	}
	if err := ReplayWAL(dataDir, walDir, m.CheckpointLSN, targetClusterTime); err != nil {
		return err
	}
	return replayPurgesAfterPITR(backupDir, dataDir, opts.PurgeReplay, targetClusterTime)
}

func resolvePITRWALDir(backupDir string, m *Manifest, explicit string, key []byte) (string, func(), error) {
	if explicit != "" {
		st, err := os.Stat(explicit)
		if err != nil || !st.IsDir() {
			return "", nil, core.Newf(core.KindNotFound, "WAL source directory %q not found", explicit)
		}
		return explicit, nil, nil
	}
	archive := filepath.Join(backupDir, "wal-archive", "wal")
	if st, err := os.Stat(archive); err == nil && st.IsDir() {
		return archive, nil, nil
	}
	if archiveRoot := filepath.Join(backupDir, "wal-archive"); hasWALSegment(archiveRoot) {
		return archiveRoot, nil, nil
	}
	if direct := filepath.Join(backupDir, "wal"); hasWALSegment(direct) {
		return direct, nil, nil
	}
	// Extract the WAL snapshot captured inside the backup (decrypting when the
	// backup is encrypted).
	filesDir := filepath.Join(backupDir, backupFilesDir)
	var walEntries []FileEntry
	for _, f := range m.Files {
		if f.Path == "wal" || strings.HasPrefix(f.Path, "wal/") {
			walEntries = append(walEntries, f)
		}
	}
	if len(walEntries) == 0 {
		return "", nil, nil
	}
	tmp, err := os.MkdirTemp("", "mkdocument-pitr-wal-*")
	if err != nil {
		return "", nil, core.Wrap(core.KindIO, err, "create PITR WAL temp directory")
	}
	cleanup := func() { _ = os.RemoveAll(tmp) }
	for _, f := range walEntries {
		if f.Path == "wal" {
			continue
		}
		rel := strings.TrimPrefix(f.Path, "wal/")
		if rel == "" || strings.Contains(rel, "/") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(filesDir, filepath.FromSlash(f.Path)))
		if err != nil {
			cleanup()
			return "", nil, core.Wrap(core.KindIO, err, "read backed-up WAL %q", f.Path)
		}
		if m.Encryption != nil {
			if len(key) == 0 {
				cleanup()
				return "", nil, core.Newf(core.KindValidation, "backup is encrypted; decryption key is required")
			}
			data, err = decryptBytes(key, data)
			if err != nil {
				cleanup()
				return "", nil, err
			}
		}
		if err := os.WriteFile(filepath.Join(tmp, rel), data, 0o600); err != nil {
			cleanup()
			return "", nil, core.Wrap(core.KindIO, err, "extract WAL file")
		}
	}
	return tmp, cleanup, nil
}

func hasWALSegment(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if strings.HasPrefix(name, "wal.") || name == "wal.index" {
			return true
		}
	}
	return false
}

func maxWALVersion(walDir string) (uint64, error) {
	if st, err := os.Stat(walDir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, core.Wrap(core.KindIO, err, "stat WAL directory")
	} else if !st.IsDir() {
		return 0, core.Newf(core.KindValidation, "WAL path %q is not a directory", walDir)
	}
	recs, _, err := wal.DecodeAll(walDir, 0)
	if err != nil {
		return 0, err
	}
	var maxVersion uint64
	for _, r := range recs {
		if v := recordVersion(r); v > maxVersion {
			maxVersion = v
		}
	}
	return maxVersion, nil
}

// ReplayWAL replays committed WAL records with LSN > sinceLSN and record
// version <= targetClusterTime into dataDir. Replay is idempotent: records
// whose DocID is already at an equal/newer version are skipped.
func ReplayWAL(dataDir, walDir string, sinceLSN core.LSN, targetClusterTime uint64) error {
	if dataDir == "" || walDir == "" {
		return core.Newf(core.KindValidation, "dataDir and walDir are required")
	}
	recs, _, err := wal.DecodeAll(walDir, 0)
	if err != nil {
		return err
	}
	cfg := core.DefaultConfig()
	cfg.DataDir = dataDir
	cfg.ReservedDiskBytes = 0
	cfg.BackgroundMaintenance = false
	engine, err := storage.OpenDiskEngine(cfg)
	if err != nil {
		return err
	}
	defer engine.Close()
	if err := applyWALRecords(engine, dataDir, recs, sinceLSN, targetClusterTime); err != nil {
		return err
	}
	return engine.Flush()
}

func applyWALRecords(engine *storage.DiskEngine, dataDir string, recs []*wal.Record, sinceLSN core.LSN, target uint64) error {
	names, err := collectionIDMap(dataDir, engine)
	if err != nil {
		return err
	}
	for _, rec := range recs {
		if rec == nil || rec.LSN <= sinceLSN {
			continue
		}
		var version uint64
		switch rec.Type {
		case wal.RecInsert:
			p, derr := wal.DecodeInsertPayload(rec.Payload)
			if derr != nil {
				return derr
			}
			version = p.Version
			if version > target {
				continue
			}
			coll, ok := names[rec.CollectionID]
			if !ok {
				return core.Newf(core.KindCorrupt, "WAL record LSN %d references unknown collection id %d", rec.LSN, rec.CollectionID)
			}
			if err := applyPutIdempotent(engine, coll, p.DocID, p.Data, version); err != nil {
				return err
			}
		case wal.RecUpdate:
			p, derr := wal.DecodeUpdatePayload(rec.Payload)
			if derr != nil {
				return derr
			}
			version = p.Version
			if version > target {
				continue
			}
			if p.PostImage == nil {
				return core.Newf(core.KindCorrupt, "WAL update LSN %d has no post-image", rec.LSN)
			}
			coll, ok := names[rec.CollectionID]
			if !ok {
				return core.Newf(core.KindCorrupt, "WAL record LSN %d references unknown collection id %d", rec.LSN, rec.CollectionID)
			}
			if err := applyPutIdempotent(engine, coll, p.DocID, p.PostImage, version); err != nil {
				return err
			}
		case wal.RecDelete:
			p, derr := wal.DecodeDeletePayload(rec.Payload)
			if derr != nil {
				return derr
			}
			version = p.Version
			if version > target {
				continue
			}
			coll, ok := names[rec.CollectionID]
			if !ok {
				return core.Newf(core.KindCorrupt, "WAL record LSN %d references unknown collection id %d", rec.LSN, rec.CollectionID)
			}
			if err := applyDeleteIdempotent(engine, coll, p.DocID, version); err != nil {
				return err
			}
		}
	}
	return nil
}

func applyPutIdempotent(engine *storage.DiskEngine, coll string, id core.DocID, data []byte, version uint64) error {
	if id == 0 {
		return core.Newf(core.KindCorrupt, "WAL data record has DocID 0")
	}
	cur, ok, err := engine.GetDoc(coll, id, storage.SnapshotTS(math.MaxUint64))
	if err != nil {
		return err
	}
	if ok && cur.Version > version {
		return nil
	}
	if ok && cur.Version == version && !cur.Deleted && string(cur.Bytes) == string(data) {
		return nil
	}
	if ok && cur.Version == version && cur.Deleted && version > 0 {
		return nil
	}
	_, err = engine.PutDoc(coll, &id, data, version)
	return err
}

func applyDeleteIdempotent(engine *storage.DiskEngine, coll string, id core.DocID, version uint64) error {
	if id == 0 {
		return core.Newf(core.KindCorrupt, "WAL delete record has DocID 0")
	}
	cur, ok, err := engine.GetDoc(coll, id, storage.SnapshotTS(math.MaxUint64))
	if err != nil {
		return err
	}
	if ok && cur.Version > version {
		return nil
	}
	if ok && cur.Version == version && cur.Deleted {
		return nil
	}
	if !ok && version == 0 {
		return nil
	}
	_, err = engine.DeleteDoc(coll, id, version)
	return err
}

func collectionIDMap(dataDir string, engine *storage.DiskEngine) (map[core.CollectionID]string, error) {
	out := make(map[core.CollectionID]string)
	// Manifest collection ids (authoritative for DiskEngine collections).
	err := filepath.WalkDir(dataDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if d.IsDir() {
			name := d.Name()
			if path != dataDir && (name == "wal" || name == "tmp" || name == "index" || strings.HasPrefix(name, ".")) {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Name() != "manifest.json" {
			return nil
		}
		m, lerr := storage.LoadManifest(filepath.Dir(path))
		if lerr == nil && m != nil {
			out[core.CollectionID(m.CollectionID)] = m.Name
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Catalog ids (used by embedded WALs).
	if data, err := os.ReadFile(filepath.Join(dataDir, "catalog.json")); err == nil {
		var cf struct {
			Entries []struct {
				Database string `json:"db"`
				Name     string `json:"name"`
				ID       uint64 `json:"id"`
			} `json:"entries"`
		}
		if json.Unmarshal(data, &cf) == nil {
			existing := map[string]bool{}
			if names, lerr := engine.ListCollections(); lerr == nil {
				for _, n := range names {
					existing[n] = true
				}
			}
			for _, e := range cf.Entries {
				id := core.CollectionID(e.ID)
				if _, ok := out[id]; ok {
					continue
				}
				if existing[e.Name] {
					out[id] = e.Name
				} else if existing[e.Database+"."+e.Name] {
					out[id] = e.Database + "." + e.Name
				}
			}
		}
	}
	return out, nil
}

// --- oplog archive replay ---

// OplogFileRecord is one JSON-lines entry in an oplog archive used for cluster
// PITR (backupDir/oplog.jsonl).
type OplogFileRecord struct {
	Collection  string     `json:"collection"`
	DocID       core.DocID `json:"doc_id"`
	Version     uint64     `json:"version"`
	ClusterTime uint64     `json:"cluster_time,omitempty"`
	Op          string     `json:"op"` // insert, update, delete
	PostImage   []byte     `json:"post_image,omitempty"`
	Tombstone   bool       `json:"tombstone,omitempty"`
	Purge       bool       `json:"purge,omitempty"`
}

func readOplogFile(path string) ([]OplogFileRecord, uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, core.Wrap(core.KindIO, err, "open oplog archive")
	}
	defer f.Close()
	var out []OplogFileRecord
	var maxTime uint64
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 32*1024*1024)
	line := 0
	for sc.Scan() {
		line++
		text := strings.TrimSpace(sc.Text())
		if text == "" {
			continue
		}
		var rec OplogFileRecord
		if err := json.Unmarshal([]byte(text), &rec); err != nil {
			return nil, 0, core.Newf(core.KindCorrupt, "oplog archive line %d: %v", line, err)
		}
		ts := oplogTime(rec)
		if ts > maxTime {
			maxTime = ts
		}
		out = append(out, rec)
	}
	if err := sc.Err(); err != nil {
		return nil, 0, core.Wrap(core.KindIO, err, "read oplog archive")
	}
	return out, maxTime, nil
}

func oplogTime(rec OplogFileRecord) uint64 {
	if rec.ClusterTime > 0 {
		return rec.ClusterTime
	}
	return rec.Version
}

func replayOplogRecords(dataDir string, recs []OplogFileRecord, target uint64) error {
	cfg := core.DefaultConfig()
	cfg.DataDir = dataDir
	cfg.ReservedDiskBytes = 0
	cfg.BackgroundMaintenance = false
	engine, err := storage.OpenDiskEngine(cfg)
	if err != nil {
		return err
	}
	defer engine.Close()
	existing := map[string]bool{}
	if names, err := engine.ListCollections(); err == nil {
		for _, n := range names {
			existing[n] = true
		}
	}
	resolve := func(coll string) string {
		if existing[coll] {
			return coll
		}
		if i := strings.IndexByte(coll, '.'); i >= 0 {
			if existing[coll[i+1:]] {
				return coll[i+1:]
			}
		}
		return ""
	}
	sort.SliceStable(recs, func(i, j int) bool {
		ti, tj := oplogTime(recs[i]), oplogTime(recs[j])
		if ti != tj {
			return ti < tj
		}
		if recs[i].Version != recs[j].Version {
			return recs[i].Version < recs[j].Version
		}
		return recs[i].DocID < recs[j].DocID
	})
	for _, rec := range recs {
		ts := oplogTime(rec)
		if ts > target {
			continue
		}
		coll := resolve(rec.Collection)
		if coll == "" {
			continue
		}
		version := rec.Version
		if version == 0 {
			version = ts
		}
		if rec.Purge || rec.Tombstone || rec.Op == "delete" {
			if err := applyDeleteIdempotent(engine, coll, rec.DocID, version); err != nil {
				return err
			}
		} else {
			if err := applyPutIdempotent(engine, coll, rec.DocID, rec.PostImage, version); err != nil {
				return err
			}
		}
	}
	return engine.Flush()
}

// --- purge replay ---

func replayPurgesAfterPITR(backupDir, dataDir string, hook PurgeReplayHook, target uint64) error {
	var purges []PurgeRecord
	purges = append(purges, readPurgeLog(filepath.Join(backupDir, "purge.log"))...)
	purges = append(purges, readPurgeLog(filepath.Join(dataDir, "purge.log"))...)
	// Also include archived purge log beside archived WAL, if present.
	purges = append(purges, readPurgeLog(filepath.Join(backupDir, "wal-archive", "purge.log"))...)
	if len(purges) > 0 {
		// Ensure the purge tombstone is newer than every record in the PITR
		// target window so replayed pre-purge data cannot resurrect the doc.
		for i := range purges {
			if purges[i].Version <= target {
				purges[i].Version = target + 1
			}
		}
		if err := applyPurgesToDir(dataDir, purges, hook); err != nil {
			return err
		}
	}
	return nil
}

// applyPurgesToDir deletes purged documents from a data directory, writing a
// tombstone at a version above any replayed record so later WAL replay cannot
// resurrect them. The purge log is also retained in the directory.
func applyPurgesToDir(dataDir string, records []PurgeRecord, hook PurgeReplayHook) error {
	if len(records) == 0 {
		return nil
	}
	cfg := core.DefaultConfig()
	cfg.DataDir = dataDir
	cfg.ReservedDiskBytes = 0
	cfg.BackgroundMaintenance = false
	engine, err := storage.OpenDiskEngine(cfg)
	if err != nil {
		return err
	}
	defer engine.Close()
	names, err := engine.ListCollections()
	if err != nil {
		return err
	}
	existing := map[string]bool{}
	for _, n := range names {
		existing[n] = true
	}
	resolve := func(coll string) string {
		if existing[coll] {
			return coll
		}
		if i := strings.IndexByte(coll, '.'); i >= 0 && existing[coll[i+1:]] {
			return coll[i+1:]
		}
		return ""
	}
	for _, rec := range records {
		if hook != nil {
			if err := hook(rec); err != nil {
				return err
			}
		}
		if rec.Collection == "" || rec.DocID == 0 {
			continue
		}
		coll := resolve(rec.Collection)
		if coll == "" {
			continue
		}
		cur, ok, err := engine.GetDoc(coll, rec.DocID, storage.SnapshotTS(math.MaxUint64))
		if err != nil {
			return err
		}
		version := rec.Version
		if uint64(rec.AtMS) > version {
			version = uint64(rec.AtMS)
		}
		if ok && cur.Version+1 > version {
			version = cur.Version + 1
		}
		if version == 0 {
			version = uint64(time.Now().UnixMilli())
		}
		if _, err := engine.DeleteDoc(coll, rec.DocID, version); err != nil {
			return err
		}
	}
	// Keep purge log durable in the restored directory.
	var b strings.Builder
	for _, rec := range records {
		line, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		b.Write(line)
		b.WriteByte('\n')
	}
	if err := writeFileAtomic(filepath.Join(dataDir, "purge.log"), []byte(b.String()), 0o600); err != nil {
		return err
	}
	if err := engine.Flush(); err != nil {
		return err
	}
	return nil
}
