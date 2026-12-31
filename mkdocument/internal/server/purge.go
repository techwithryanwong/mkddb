package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/backup"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/edge"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// Right-to-be-forgotten purge, retention/legal hold, device revocation and
// backup propagation (task M11-09, docs/OFFLINE_SYNC.md §9.3).
//
// Admin purge removes the document, its MVCC history, tombstones and derived
// index entries; writes a durable purge record/purge log retained at least as
// long as the configured backup/PITR retention; emits sync scope_exit/purge
// tombstones; and propagates the purge record into registered backup
// directories so restore/PITR replay cannot resurrect purged data. Offline
// clients whose checkpoint falls behind the tombstone/oplog retention window
// get resyncRequired(tombstone_gap) on reconnect. Legal-hold policy is durable
// and blocks purge. Device revocation/logout produces device_revoked plus a
// persistent remote-wipe signal. Retention/compaction jobs align with
// Config.Sync and the retention matrix is enforced at startup.

const (
	defaultPurgeBackupRetention = 30 * 24 * time.Hour
	purgeLogFileName            = "purge.log"
	legalHoldFileName           = "legal-hold.json"
)

// ValidateRetentionMatrix enforces the sync retention matrix (OFFLINE_SYNC
// §9.1 / D26) at startup. It is also invoked by Config.Validate.
func ValidateRetentionMatrix(s core.SyncConfig) error {
	fieldErr := func(field, format string, args ...any) error {
		e := core.Newf(core.KindValidation, format, args...)
		e.Details = map[string]string{"field": field}
		return e
	}
	if s.OplogRetentionSecs < s.TombstoneRetentionSecs {
		return fieldErr("sync.oplog_retention_secs", "sync.oplog_retention_secs (%d) must be >= sync.tombstone_retention_secs (%d)", s.OplogRetentionSecs, s.TombstoneRetentionSecs)
	}
	if s.TombstoneRetentionSecs < core.MaxOfflineWindowSecs {
		return fieldErr("sync.tombstone_retention_secs", "sync.tombstone_retention_secs (%d) must be >= longest offline window (%d)", s.TombstoneRetentionSecs, core.MaxOfflineWindowSecs)
	}
	if s.IdempotencyRetentionSecs < core.MinRetryWindowSecs {
		return fieldErr("sync.idempotency_retention_secs", "sync.idempotency_retention_secs (%d) must be >= retry window (%d)", s.IdempotencyRetentionSecs, core.MinRetryWindowSecs)
	}
	if s.ConflictSiblingRetentionSecs < 0 {
		return fieldErr("sync.conflict_sibling_retention_secs", "sync.conflict_sibling_retention_secs must be >= 0, got %d", s.ConflictSiblingRetentionSecs)
	}
	if s.MaxScopesPerClient <= 0 {
		return fieldErr("sync.max_scopes_per_client", "sync.max_scopes_per_client must be > 0")
	}
	if s.MaxCollectionsPerScope <= 0 {
		return fieldErr("sync.max_collections_per_scope", "sync.max_collections_per_scope must be > 0")
	}
	if s.MaxPushOps <= 0 {
		return fieldErr("sync.max_push_ops", "sync.max_push_ops must be > 0")
	}
	if s.MaxPushBytes <= 0 {
		return fieldErr("sync.max_push_bytes", "sync.max_push_bytes must be > 0")
	}
	if s.MaxPullChanges <= 0 {
		return fieldErr("sync.max_pull_changes", "sync.max_pull_changes must be > 0")
	}
	if s.MaxPullBytes <= 0 {
		return fieldErr("sync.max_pull_bytes", "sync.max_pull_bytes must be > 0")
	}
	if s.MaxFilterDepth <= 0 {
		return fieldErr("sync.max_filter_depth", "sync.max_filter_depth must be > 0")
	}
	if s.MaxProjectionFields <= 0 {
		return fieldErr("sync.max_projection_fields", "sync.max_projection_fields must be > 0")
	}
	if s.MaxTxnGroupOps <= 0 {
		return fieldErr("sync.max_txn_group_ops", "sync.max_txn_group_ops must be > 0")
	}
	return nil
}

// SyncRetentionFromConfig converts Config.Sync windows into SyncServer
// retention milliseconds so tombstone/oplog/idempotency trimming stays aligned
// with the configured retention matrix.
func SyncRetentionFromConfig(sc core.SyncConfig) edge.SyncRetention {
	secs := func(v int) int64 {
		if v <= 0 {
			return 0
		}
		return int64(v) * 1000
	}
	return edge.SyncRetention{
		IdempotencyMS: secs(sc.IdempotencyRetentionSecs),
		OplogMS:       secs(sc.OplogRetentionSecs),
		TombstoneMS:   secs(sc.TombstoneRetentionSecs),
	}
}

// LegalHoldEntry records an explicit legal-hold operator policy. An empty
// Collection and ID holds every document; empty ID holds the whole collection.
type LegalHoldEntry struct {
	Collection string `json:"collection,omitempty"`
	ID         string `json:"id,omitempty"`
	Active     bool   `json:"active"`
	Reason     string `json:"reason,omitempty"`
	SetBy      string `json:"set_by,omitempty"`
	SetAtMS    int64  `json:"set_at_ms,omitempty"`
}

type legalHoldFile struct {
	Version int              `json:"version"`
	Holds   []LegalHoldEntry `json:"holds"`
}

// PurgeItem reports one purged document.
type PurgeItem struct {
	Collection    string             `json:"collection"`
	ID            string             `json:"id"`
	DocID         core.DocID         `json:"doc_id"`
	Version       uint64             `json:"version"`
	SyncEventSent bool               `json:"sync_event_sent"`
	PurgeRecord   backup.PurgeRecord `json:"-"`
}

// PurgeRequest selects documents for right-to-be-forgotten purge.
type PurgeRequest struct {
	Database    string
	Collection  string
	IDs         []string
	Reason      string
	RequestedBy string
}

// PurgeResult is returned by Purge.
type PurgeResult struct {
	Purged  []PurgeItem
	Records []backup.PurgeRecord
}

// PurgeServiceConfig configures a PurgeService.
type PurgeServiceConfig struct {
	Config core.Config
	// DataDir defaults to Config.DataDir.
	DataDir string
	// Disk/Catalog may be supplied by an already-running Node; when Disk is nil
	// the service opens the data directory itself.
	Disk    *storage.DiskEngine
	Catalog *doc.Catalog
	// Node is optional; when set, cached collection handles are evicted after a
	// purge so stale primary/index state cannot leak the purged document.
	Node *Node

	Audit *security.AuditLog
	// Sync receives scope_exit/delete tombstones for purged documents.
	Sync *edge.SyncServer
	// Auth/Store back device-credential revocation.
	Auth  *security.AuthService
	Store *security.UserStore
	// Devices tracks sync device revocation and remote wipe signals.
	Devices *DeviceRegistry
	// BackupDirs receive durable purge records so restore cannot resurrect data.
	BackupDirs      []string
	BackupRetention time.Duration
	PurgeRetention  time.Duration
	// IndexManagers optionally supplies live collection index managers to clean
	// in memory; otherwise managers are opened on demand.
	IndexManagers map[string]*index.Manager
	Now           func() time.Time
}

// PurgeService implements admin purge, retention, legal holds and device
// revocation/wipe for a server data directory.
type PurgeService struct {
	cfg        PurgeServiceConfig
	dataDir    string
	disk       *storage.DiskEngine
	catalog    *doc.Catalog
	ownedDisk  bool
	audit      *security.AuditLog
	syncServer *edge.SyncServer
	auth       *security.AuthService
	store      *security.UserStore
	devices    *DeviceRegistry
	backupDirs []string
	backupRet  time.Duration
	purgeRet   time.Duration
	nowFn      func() time.Time
	node       *Node

	mu       sync.Mutex
	holds    []LegalHoldEntry
	managers map[string]*index.Manager
	replayed int
}

// NewPurgeService validates configuration (including the retention matrix) and
// opens storage when needed.
func NewPurgeService(cfg PurgeServiceConfig) (*PurgeService, error) {
	if cfg.DataDir == "" {
		cfg.DataDir = cfg.Config.DataDir
	}
	if cfg.Config.DataDir == "" {
		cfg.Config.DataDir = cfg.DataDir
	}
	if cfg.DataDir == "" {
		return nil, core.Newf(core.KindValidation, "purge service requires a data directory")
	}
	// Fill defaults when the caller supplied only a data directory, preserving
	// any explicitly provided sync config/listen values.
	if cfg.Config.HotMaxBytes == 0 && cfg.Config.DocMaxBytes == 0 && cfg.Config.WALSegmentBytes == 0 && cfg.Config.SnapshotLease == 0 {
		def := core.DefaultConfig()
		def.DataDir = cfg.DataDir
		if cfg.Config.Sync != (core.SyncConfig{}) {
			def.Sync = cfg.Config.Sync
		}
		if cfg.Config.Listen != nil {
			def.Listen = cfg.Config.Listen
		}
		if cfg.Config.ReservedDiskBytes != 0 {
			def.ReservedDiskBytes = cfg.Config.ReservedDiskBytes
		}
		cfg.Config = def
	}
	if err := cfg.Config.Validate(); err != nil {
		return nil, err
	}
	if err := ValidateRetentionMatrix(cfg.Config.Sync); err != nil {
		return nil, err
	}
	backupRet := cfg.BackupRetention
	if backupRet == 0 {
		backupRet = defaultPurgeBackupRetention
	}
	if backupRet < 0 {
		return nil, core.Newf(core.KindValidation, "backup retention must be >= 0").WithDetail("field", "backup_retention")
	}
	purgeRet := cfg.PurgeRetention
	if purgeRet == 0 {
		purgeRet = backupRet
	}
	if purgeRet < backupRet {
		return nil, core.Newf(core.KindValidation, "purge retention (%s) must be >= backup/PITR retention (%s)", purgeRet, backupRet).WithDetail("field", "purge_retention")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	s := &PurgeService{
		cfg:        cfg,
		dataDir:    cfg.DataDir,
		audit:      cfg.Audit,
		syncServer: cfg.Sync,
		auth:       cfg.Auth,
		store:      cfg.Store,
		devices:    cfg.Devices,
		backupRet:  backupRet,
		purgeRet:   purgeRet,
		nowFn:      cfg.Now,
		node:       cfg.Node,
		managers:   map[string]*index.Manager{},
	}
	if s.auth == nil && s.store != nil {
		s.auth = security.NewAuthService(s.store)
	}
	if cfg.Disk != nil {
		s.disk = cfg.Disk
		s.catalog = cfg.Catalog
	} else {
		catalog := cfg.Catalog
		if catalog == nil {
			var err error
			catalog, err = doc.OpenCatalog(cfg.DataDir)
			if err != nil {
				return nil, err
			}
		}
		s.catalog = catalog
		disk, err := storage.OpenDiskEngineWithOptions(cfg.Config, storage.DiskEngineOptions{
			WALRecovery: storage.WALRecoveryFunc(func(engine *storage.DiskEngine) error {
				_, rerr := restoreWAL(engine, catalog, cfg.DataDir)
				return rerr
			}),
		})
		if err != nil {
			return nil, err
		}
		s.disk = disk
		s.ownedDisk = true
	}
	for _, dir := range cfg.BackupDirs {
		s.AddBackupDir(dir)
	}
	for coll, mgr := range cfg.IndexManagers {
		if mgr != nil {
			s.managers[coll] = mgr
		}
	}
	if err := s.loadLegalHolds(); err != nil {
		if s.ownedDisk {
			_ = s.disk.Close()
		}
		return nil, err
	}
	return s, nil
}

// Close releases resources owned by the service.
func (s *PurgeService) Close() error {
	if s == nil || !s.ownedDisk || s.disk == nil {
		return nil
	}
	err := s.disk.Close()
	s.disk = nil
	return err
}

func (s *PurgeService) now() time.Time {
	if s.nowFn != nil {
		return s.nowFn()
	}
	return time.Now()
}

// DataDir returns the service data directory.
func (s *PurgeService) DataDir() string { return s.dataDir }

// Disk returns the underlying disk engine.
func (s *PurgeService) Disk() *storage.DiskEngine { return s.disk }

// PurgeLogPath returns the durable purge log path.
func (s *PurgeService) PurgeLogPath() string { return filepath.Join(s.dataDir, purgeLogFileName) }

// PurgeRetention returns the configured purge-log retention window.
func (s *PurgeService) PurgeRetention() time.Duration { return s.purgeRet }

// BackupRetention returns the configured backup/PITR retention window.
func (s *PurgeService) BackupRetention() time.Duration { return s.backupRet }

// AddBackupDir registers a backup directory to receive purge records and
// rotation propagation.
func (s *PurgeService) AddBackupDir(dir string) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, existing := range s.backupDirs {
		if existing == dir {
			return
		}
	}
	s.backupDirs = append(s.backupDirs, dir)
}

// SetIndexManager registers a live index manager for a collection so purge
// removes its in-memory entries immediately.
func (s *PurgeService) SetIndexManager(collection string, mgr *index.Manager) {
	if collection == "" || mgr == nil {
		return
	}
	s.mu.Lock()
	s.managers[collection] = mgr
	s.mu.Unlock()
}

// Devices returns the configured device registry (may be nil).
func (s *PurgeService) Devices() *DeviceRegistry { return s.devices }

// --- legal hold policy ---

func (s *PurgeService) legalHoldPath() string { return filepath.Join(s.dataDir, legalHoldFileName) }

func (s *PurgeService) loadLegalHolds() error {
	data, err := os.ReadFile(s.legalHoldPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return core.Wrap(core.KindIO, err, "read legal hold policy")
	}
	if len(data) == 0 {
		return nil
	}
	var f legalHoldFile
	if err := json.Unmarshal(data, &f); err != nil {
		return core.Wrap(core.KindCorrupt, err, "parse legal hold policy")
	}
	s.holds = f.Holds
	return nil
}

func (s *PurgeService) persistLegalHoldsLocked() error {
	f := legalHoldFile{Version: 1, Holds: append([]LegalHoldEntry(nil), s.holds...)}
	data, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmp := s.legalHoldPath() + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return core.Wrap(core.KindIO, err, "write legal hold policy")
	}
	if err := os.Rename(tmp, s.legalHoldPath()); err != nil {
		return core.Wrap(core.KindIO, err, "replace legal hold policy")
	}
	return nil
}

// SetLegalHold records or clears a legal-hold policy. Active holds block
// purge for the matching global/collection/document scope. The policy is
// persisted with who/when/why and audited.
func (s *PurgeService) SetLegalHold(collection, id, reason, by string, active bool) error {
	collection = strings.TrimSpace(collection)
	id = strings.TrimSpace(id)
	s.mu.Lock()
	now := s.now()
	idx := -1
	for i := range s.holds {
		if s.holds[i].Collection == collection && s.holds[i].ID == id {
			idx = i
			break
		}
	}
	if active {
		entry := LegalHoldEntry{Collection: collection, ID: id, Active: true, Reason: reason, SetBy: by, SetAtMS: now.UnixMilli()}
		if idx >= 0 {
			s.holds[idx] = entry
		} else {
			s.holds = append(s.holds, entry)
		}
	} else if idx >= 0 {
		s.holds = append(s.holds[:idx], s.holds[idx+1:]...)
	}
	if err := s.persistLegalHoldsLocked(); err != nil {
		s.mu.Unlock()
		return err
	}
	s.mu.Unlock()
	action := "legal_hold.set"
	outcome := "success"
	if !active {
		action = "legal_hold.clear"
	}
	s.auditEmit(by, action, joinScope(collection, id), outcome, map[string]any{"reason": reason, "active": active})
	return nil
}

// ClearLegalHold removes a matching legal hold policy.
func (s *PurgeService) ClearLegalHold(collection, id, by string) error {
	return s.SetLegalHold(collection, id, "", by, false)
}

// LegalHoldEntries returns a copy of the recorded legal hold policies.
func (s *PurgeService) LegalHoldEntries() []LegalHoldEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]LegalHoldEntry(nil), s.holds...)
}

// IsLegalHoldActive reports whether a legal hold blocks purging collection/id.
func (s *PurgeService) IsLegalHoldActive(collection, id string) (bool, LegalHoldEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var best *LegalHoldEntry
	for i := range s.holds {
		h := &s.holds[i]
		if !h.Active {
			continue
		}
		if h.Collection != "" && h.Collection != collection {
			continue
		}
		if h.ID != "" && h.ID != id {
			continue
		}
		// Prefer the most specific hold (doc > collection > global).
		if best == nil || level(*h) > level(*best) {
			best = h
		}
	}
	if best == nil {
		return false, LegalHoldEntry{}
	}
	return true, *best
}

func level(h LegalHoldEntry) int {
	switch {
	case h.Collection != "" && h.ID != "":
		return 3
	case h.Collection != "":
		return 2
	case h.ID != "":
		return 1
	default:
		return 0
	}
}

func joinScope(collection, id string) string {
	if id == "" {
		if collection == "" {
			return "*"
		}
		return collection
	}
	return collection + "/" + id
}

func (s *PurgeService) auditEmit(principal, action, resource, outcome string, details map[string]any) {
	if s.audit == nil {
		return
	}
	if principal == "" {
		principal = "admin"
	}
	_ = s.audit.EmitAdmin(principal, "", action, resource, outcome, details)
}

// --- collection & id resolution ---

func (s *PurgeService) resolveCollectionName(req PurgeRequest) (string, error) {
	coll := strings.TrimSpace(req.Collection)
	db := strings.TrimSpace(req.Database)
	if coll == "" {
		return "", core.Newf(core.KindValidation, "purge requires a collection").WithDetail("field", "collection")
	}
	name := coll
	if db != "" && !strings.Contains(coll, ".") {
		name = db + "." + coll
	}
	names, err := s.disk.ListCollections()
	if err != nil {
		return "", err
	}
	for _, n := range names {
		if n == name {
			return name, nil
		}
	}
	if !strings.Contains(name, ".") {
		matches := []string{}
		for _, n := range names {
			if strings.HasSuffix(n, "."+name) {
				matches = append(matches, n)
			}
		}
		if len(matches) == 1 {
			return matches[0], nil
		}
		if len(matches) > 1 {
			return "", core.Newf(core.KindValidation, "ambiguous collection %q; qualify with database", coll).WithDetail("field", "collection")
		}
	}
	return "", core.Newf(core.KindNotFound, "collection %q not found", name).
		WithDetail("reason", "collection_not_found").WithDetail("resource", "collection")
}

func (s *PurgeService) resolveCollectionByName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", errors.New("empty collection")
	}
	names, err := s.disk.ListCollections()
	if err != nil {
		return "", err
	}
	for _, n := range names {
		if n == name {
			return name, nil
		}
	}
	if !strings.Contains(name, ".") {
		matches := []string{}
		for _, n := range names {
			if strings.HasSuffix(n, "."+name) {
				matches = append(matches, n)
			}
		}
		if len(matches) == 1 {
			return matches[0], nil
		}
	}
	return "", core.Newf(core.KindNotFound, "collection %q not found", name)
}

func purgeIDCandidates(id string) []core.Value {
	out := []core.Value{}
	add := func(v core.Value) {
		for _, e := range out {
			if core.EqualBSON(e, v) {
				return
			}
		}
		out = append(out, v)
	}
	add(core.Value{Kind: core.KindString, Str: id})
	if n, err := strconv.ParseInt(id, 10, 64); err == nil {
		add(core.Value{Kind: core.KindInt64, Int64: n})
		if n >= math.MinInt32 && n <= math.MaxInt32 {
			add(core.Value{Kind: core.KindInt32, Int32: int32(n)})
		}
	}
	if oid, err := core.ParseObjectID(id); err == nil {
		add(core.Value{Kind: core.KindObjectIDValue, OID: oid})
	}
	return out
}

func syncIDString(v core.Value, fallback string) string {
	switch v.Kind {
	case core.KindString:
		return v.Str
	case core.KindInt32:
		return strconv.FormatInt(int64(v.Int32), 10)
	case core.KindInt64:
		return strconv.FormatInt(v.Int64, 10)
	case core.KindObjectIDValue:
		return v.OID.Hex()
	}
	if fallback != "" {
		return fallback
	}
	return strings.TrimSpace(fmt.Sprint(v))
}

func (s *PurgeService) docIDValue(coll string, docID core.DocID) (core.Value, bool, error) {
	val, ok, err := s.disk.DocIDField(coll, docID, "_id")
	if err != nil {
		return core.Value{}, false, err
	}
	return val, ok, nil
}

func (s *PurgeService) managerFor(coll string) (*index.Manager, error) {
	s.mu.Lock()
	if mgr := s.managers[coll]; mgr != nil {
		s.mu.Unlock()
		return mgr, nil
	}
	if s.cfg.IndexManagers != nil {
		// map copied at construction; no entry present
	}
	s.mu.Unlock()
	dir, err := s.disk.CollectionDir(coll)
	if err != nil {
		return nil, err
	}
	mgr, err := index.OpenManager(coll, dir, s.disk)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if existing := s.managers[coll]; existing != nil {
		s.mu.Unlock()
		return existing, nil
	}
	s.managers[coll] = mgr
	s.mu.Unlock()
	return mgr, nil
}

// --- purge execution ---

// Purge removes the requested documents (doc + MVCC history + tombstone +
// index entries), writes durable purge records/log, emits sync purge events,
// and updates registered backups. Legal holds block the purge.
func (s *PurgeService) Purge(ctx context.Context, req PurgeRequest) (PurgeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return PurgeResult{}, core.Wrap(core.KindTimeout, err, "purge canceled")
	}
	if len(req.IDs) == 0 {
		return PurgeResult{}, core.Newf(core.KindValidation, "purge requires at least one document id")
	}
	coll, err := s.resolveCollectionName(req)
	if err != nil {
		return PurgeResult{}, err
	}
	now := s.now()
	nowMS := now.UnixMilli()

	type resolvedDoc struct {
		idStr   string
		docID   core.DocID
		version uint64
		live    bool
		syncID  string
	}
	var resolved []resolvedDoc
	seen := map[core.DocID]bool{}
	for _, raw := range req.IDs {
		idStr := strings.TrimSpace(raw)
		if idStr == "" {
			return PurgeResult{}, core.Newf(core.KindValidation, "purge document id must not be empty")
		}
		if active, hold := s.IsLegalHoldActive(coll, idStr); active {
			s.auditEmit(req.RequestedBy, "admin.purge", joinScope(coll, idStr), "blocked", map[string]any{
				"reason": req.Reason, "legal_hold": hold.Reason,
			})
			e := core.Newf(core.KindConflict, "purge of %s/%s blocked by legal hold: %s", coll, idStr, hold.Reason)
			e.Details = map[string]string{"reason": "legal_hold", "legal_hold_reason": hold.Reason, "collection": coll, "id": idStr}
			return PurgeResult{}, e
		}
		var docID core.DocID
		found := false
		for _, cand := range purgeIDCandidates(idStr) {
			id, ok, ferr := s.disk.FindDocID(coll, cand)
			if ferr != nil {
				return PurgeResult{}, ferr
			}
			if ok {
				docID, found = id, true
				break
			}
		}
		if !found {
			e := core.Newf(core.KindNotFound, "document %q not found in collection %s", idStr, coll)
			e.Details = map[string]string{"reason": "document_not_found", "collection": coll, "id": idStr}
			return PurgeResult{}, e
		}
		if seen[docID] {
			continue
		}
		seen[docID] = true
		rec, ok, gerr := s.disk.GetDoc(coll, docID, storage.SnapshotTS(math.MaxUint64))
		if gerr != nil {
			return PurgeResult{}, gerr
		}
		version := uint64(0)
		live := false
		syncID := idStr
		if ok {
			version = rec.Version
			live = !rec.Deleted
			if !rec.Deleted && len(rec.Bytes) > 0 {
				if d, derr := codec.DecodeBSON(rec.Bytes); derr == nil {
					if idv, has := codec.Get(d, "_id"); has {
						syncID = syncIDString(idv, idStr)
					}
				}
			}
		}
		if version == 0 {
			if idv, has, derr := s.disk.DocIDField(coll, docID, "_id"); derr == nil && has {
				syncID = syncIDString(idv, idStr)
			}
		}
		resolved = append(resolved, resolvedDoc{idStr: idStr, docID: docID, version: version, live: live, syncID: syncID})
	}

	result := PurgeResult{}
	for _, rd := range resolved {
		if err := ctx.Err(); err != nil {
			return result, core.Wrap(core.KindTimeout, err, "purge canceled")
		}
		if err := s.disk.PurgeDoc(coll, rd.docID); err != nil {
			return result, err
		}
		if mgr, merr := s.managerFor(coll); merr == nil {
			if rerr := mgr.RemoveDocument(rd.docID); rerr != nil {
				return result, rerr
			}
			if cerr := mgr.Checkpoint(); cerr != nil {
				return result, cerr
			}
		} else if !core.IsKind(merr, core.KindNotFound) {
			return result, merr
		}
		syncSent := false
		if s.syncServer != nil && rd.syncID != "" {
			serr := s.syncServer.PurgeDocument(coll, rd.syncID)
			if serr != nil && !core.IsKind(serr, core.KindNotFound) {
				return result, serr
			}
			syncSent = serr == nil
		}
		purgeRec := backup.PurgeRecord{
			Collection: coll,
			DocID:      rd.docID,
			Version:    rd.version + 1,
			Reason:     req.Reason,
			AtMS:       nowMS,
		}
		if err := s.appendPurgeRecord(purgeRec); err != nil {
			return result, err
		}
		item := PurgeItem{
			Collection: coll, ID: rd.idStr, DocID: rd.docID, Version: rd.version,
			SyncEventSent: syncSent, PurgeRecord: purgeRec,
		}
		result.Purged = append(result.Purged, item)
		result.Records = append(result.Records, purgeRec)
		s.auditEmit(req.RequestedBy, "admin.purge", joinScope(coll, rd.idStr), "success", map[string]any{
			"reason":      req.Reason,
			"doc_id":      rd.docID,
			"version":     rd.version,
			"sync_event":  syncSent,
			"legacy_tier": "hard_removed",
		})
		if s.node != nil {
			s.node.evictCollection(coll)
		}
	}
	return result, nil
}

// evictCollection drops cached document/index handles so subsequent queries
// reopen from storage and cannot observe a purged document.
func (n *Node) evictCollection(coll string) {
	if n == nil || n.service == nil {
		return
	}
	svc := n.service
	svc.mu.Lock()
	delete(svc.handles, coll)
	delete(svc.managers, coll)
	delete(svc.ids, coll)
	svc.mu.Unlock()
}

// PurgeByDocID removes a document by stable DocID and returns whether the
// record was present. It is used by backup/PITR purge replay.
func (s *PurgeService) PurgeByDocID(ctx context.Context, collection string, docID core.DocID, reason string) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if docID == 0 {
		return false, core.Newf(core.KindValidation, "purge requires DocID >= 1")
	}
	coll, err := s.resolveCollectionByName(collection)
	if err != nil {
		if core.IsKind(err, core.KindNotFound) {
			return false, nil // backup may contain purges for a dropped collection
		}
		return false, err
	}
	if _, ok, gerr := s.disk.GetDoc(coll, docID, storage.SnapshotTS(math.MaxUint64)); gerr != nil {
		return false, gerr
	} else if !ok {
		return false, nil
	}
	syncID := ""
	if idv, has, derr := s.disk.DocIDField(coll, docID, "_id"); derr == nil && has {
		syncID = syncIDString(idv, "")
	}
	if err := s.disk.PurgeDoc(coll, docID); err != nil {
		return false, err
	}
	if mgr, merr := s.managerFor(coll); merr == nil {
		if rerr := mgr.RemoveDocument(docID); rerr != nil {
			return true, rerr
		}
		if cerr := mgr.Checkpoint(); cerr != nil {
			return true, cerr
		}
	}
	if s.syncServer != nil && syncID != "" {
		serr := s.syncServer.PurgeDocument(coll, syncID)
		if serr != nil && !core.IsKind(serr, core.KindNotFound) {
			return true, serr
		}
	}
	s.auditEmit("system", "admin.purge.reapply", joinScope(coll, syncID), "success", map[string]any{"reason": reason, "doc_id": docID})
	if s.node != nil {
		s.node.evictCollection(coll)
	}
	return true, nil
}

// PurgeReplayHook returns a backup.RestoreOptions.PurgeReplay hook installed by
// M13 restore/PITR. It records replayed purges in the audit log and accounts
// for them; storage-level resurrection prevention is performed by the backup
// restore itself, and ReapplyAllPurges hard-purges any residual copies.
func (s *PurgeService) PurgeReplayHook() backup.PurgeReplayHook {
	return func(rec backup.PurgeRecord) error {
		s.mu.Lock()
		s.replayed++
		s.mu.Unlock()
		s.auditEmit("system", "admin.purge.restore_replay", joinScope(rec.Collection, ""), "success", map[string]any{
			"doc_id": rec.DocID, "reason": rec.Reason, "at_ms": rec.AtMS,
		})
		return nil
	}
}

// ReplayedCount returns how many purge records have been observed by the
// replay hook.
func (s *PurgeService) ReplayedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.replayed
}

// ReapplyAllPurges re-applies the dataset's purge log against the service's
// storage. Called after restore/PITR so pre-image history and index entries
// included in an older backup cannot resurrect purged documents.
func (s *PurgeService) ReapplyAllPurges(ctx context.Context) (int, error) {
	records, err := s.PurgeLogRecords()
	if err != nil {
		return 0, err
	}
	applied := 0
	for _, rec := range records {
		if err := ctx.Err(); err != nil {
			return applied, core.Wrap(core.KindTimeout, err, "purge reapply canceled")
		}
		ok, rerr := s.PurgeByDocID(ctx, rec.Collection, rec.DocID, rec.Reason)
		if rerr != nil {
			return applied, rerr
		}
		if ok {
			applied++
		}
	}
	return applied, nil
}

// --- purge log persistence and retention ---

func (s *PurgeService) appendPurgeRecord(rec backup.PurgeRecord) error {
	if err := backup.AppendPurgeRecord(s.dataDir, rec); err != nil {
		return err
	}
	s.mu.Lock()
	dirs := append([]string(nil), s.backupDirs...)
	s.mu.Unlock()
	for _, dir := range dirs {
		if dir == s.dataDir {
			continue
		}
		if st, err := os.Stat(dir); err != nil || !st.IsDir() {
			continue
		}
		if err := backup.AppendPurgeRecord(dir, rec); err != nil {
			return err
		}
	}
	return nil
}

// PurgeLogRecords reads the durable purge log from the data directory.
func (s *PurgeService) PurgeLogRecords() ([]backup.PurgeRecord, error) {
	return ReadPurgeLogRecords(s.dataDir)
}

// ReadPurgeLogRecords parses <dir>/purge.log JSONL records.
func ReadPurgeLogRecords(dir string) ([]backup.PurgeRecord, error) {
	path := filepath.Join(dir, purgeLogFileName)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, core.Wrap(core.KindIO, err, "read purge log")
	}
	out := []backup.PurgeRecord{}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var rec backup.PurgeRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "parse purge log record")
		}
		out = append(out, rec)
	}
	return out, nil
}

// TrimPurgeLog removes purge records older than the purge retention window
// (which is validated >= backup/PITR retention).
func (s *PurgeService) TrimPurgeLog(now time.Time) (int, error) {
	ret := s.purgeRet
	if s.backupRet > ret {
		ret = s.backupRet
	}
	if ret <= 0 {
		return 0, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	records, err := s.PurgeLogRecords()
	if err != nil {
		return 0, err
	}
	cutoff := now.Add(-ret).UnixMilli()
	kept := make([]backup.PurgeRecord, 0, len(records))
	removed := 0
	for _, rec := range records {
		if rec.AtMS > 0 && rec.AtMS < cutoff {
			removed++
			continue
		}
		kept = append(kept, rec)
	}
	if removed == 0 {
		return 0, nil
	}
	var b strings.Builder
	for _, rec := range kept {
		line, jerr := json.Marshal(rec)
		if jerr != nil {
			return 0, jerr
		}
		b.Write(line)
		b.WriteByte('\n')
	}
	tmp := s.PurgeLogPath() + ".tmp"
	if err := os.WriteFile(tmp, []byte(b.String()), 0o600); err != nil {
		return 0, core.Wrap(core.KindIO, err, "rewrite purge log")
	}
	if err := os.Rename(tmp, s.PurgeLogPath()); err != nil {
		return 0, core.Wrap(core.KindIO, err, "replace purge log")
	}
	return removed, nil
}

// Rotation helper ---

// RotateBackups applies backup retention/rotation policy, defaulting the
// purge-based retention to the service's purge retention window. Backups with
// a legal hold manifest are never deleted by backup.RotateBackups.
func (s *PurgeService) RotateBackups(dirs []string, policy backup.RotationPolicy) ([]string, error) {
	if policy.PurgeRetentionMS == 0 && s.purgeRet > 0 {
		policy.PurgeRetentionMS = s.purgeRet.Milliseconds()
	}
	if policy.NowMS == 0 {
		policy.NowMS = s.now().UnixMilli()
	}
	return backup.RotateBackups(dirs, policy)
}

// --- retention / compaction job ---

// RetentionReport summarizes one retention job run.
type RetentionReport struct {
	PurgeRecordsTrimmed int
	SyncTrimmed         bool
	PurgeRecordsLeft    int
}

// RunRetentionJob enforces purge-log retention and sync tombstone/oplog
// compaction aligned with Config.Sync at now.
func (s *PurgeService) RunRetentionJob(ctx context.Context, now time.Time) (RetentionReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RetentionReport{}, core.Wrap(core.KindTimeout, err, "retention job canceled")
	}
	trimmed, err := s.TrimPurgeLog(now)
	if err != nil {
		return RetentionReport{}, err
	}
	report := RetentionReport{PurgeRecordsTrimmed: trimmed}
	if s.syncServer != nil {
		changed, serr := s.syncServer.TrimRetention(now.UnixMilli())
		if serr != nil {
			return report, serr
		}
		report.SyncTrimmed = changed
	}
	if recs, rerr := s.PurgeLogRecords(); rerr == nil {
		report.PurgeRecordsLeft = len(recs)
	}
	return report, nil
}

// PurgeRetentionJob is a leader-fenced background Job aligning purge-log
// retention and sync tombstone compaction with Config.Sync.
type PurgeRetentionJob struct {
	Service *PurgeService
	Sync    *edge.SyncServer
	Now     func() time.Time
	JobName string
}

func (j *PurgeRetentionJob) Name() string {
	if j != nil && strings.TrimSpace(j.JobName) != "" {
		return j.JobName
	}
	return "purge_retention_compaction"
}

func (j *PurgeRetentionJob) now() time.Time {
	if j != nil && j.Now != nil {
		return j.Now()
	}
	return time.Now()
}

func (j *PurgeRetentionJob) RunOnce(ctx context.Context, fence FenceToken) error {
	if err := fence.Check(); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.KindTimeout, err, "retention job canceled")
	}
	now := j.now()
	svc := j.Service
	syncSrv := j.Sync
	if svc != nil {
		report, err := svc.RunRetentionJob(ctx, now)
		if err != nil {
			return err
		}
		if syncSrv != nil && syncSrv != svc.syncServer && !report.SyncTrimmed {
			if _, err := syncSrv.TrimRetention(now.UnixMilli()); err != nil {
				return err
			}
		}
		return nil
	}
	if syncSrv != nil {
		if _, err := syncSrv.TrimRetention(now.UnixMilli()); err != nil {
			return err
		}
	}
	return nil
}

// --- device revocation / remote wipe ---

// DeviceRecord is one sync device credential tracked for revocation and remote
// wipe signals.
type DeviceRecord struct {
	DeviceID     string   `json:"device_id"`
	ClientID     string   `json:"client_id,omitempty"`
	Username     string   `json:"username,omitempty"`
	Source       string   `json:"source,omitempty"`
	Roles        []string `json:"roles,omitempty"`
	TokenHash    string   `json:"token_hash,omitempty"`
	RegisteredMS int64    `json:"registered_at_ms,omitempty"`
	Revoked      bool     `json:"revoked"`
	RevokedAtMS  int64    `json:"revoked_at_ms,omitempty"`
	RevokeReason string   `json:"revoke_reason,omitempty"`
	WipeRequired bool     `json:"wipe_required,omitempty"`
	WipedAtMS    int64    `json:"wiped_at_ms,omitempty"`
}

// DeviceRegistration registers a sync device credential.
type DeviceRegistration struct {
	DeviceID string
	ClientID string
	Username string
	Source   string
	Roles    []string
	Token    string // optional bearer token; generated when empty
}

type deviceRegistryFile struct {
	Version int            `json:"version"`
	Devices []DeviceRecord `json:"devices"`
}

// DeviceRegistry stores sync device credentials and revocation/wipe state.
type DeviceRegistry struct {
	mu     sync.Mutex
	path   string
	byID   map[string]*DeviceRecord
	byHash map[string]string // token hash -> device id
}

// NewDeviceRegistry opens or creates a device registry; path may be empty for
// in-memory use.
func NewDeviceRegistry(path string) (*DeviceRegistry, error) {
	r := &DeviceRegistry{path: path, byID: map[string]*DeviceRecord{}, byHash: map[string]string{}}
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, core.Wrap(core.KindIO, err, "read device registry")
		}
		if len(data) > 0 {
			var f deviceRegistryFile
			if err := json.Unmarshal(data, &f); err != nil {
				return nil, core.Wrap(core.KindCorrupt, err, "parse device registry")
			}
			for i := range f.Devices {
				rec := f.Devices[i]
				cp := rec
				r.byID[rec.DeviceID] = &cp
				if rec.TokenHash != "" {
					r.byHash[rec.TokenHash] = rec.DeviceID
				}
			}
		}
	}
	return r, nil
}

func hashDeviceToken(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

func randomHexToken(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", core.Wrap(core.KindInternal, err, "generate device token")
	}
	return hex.EncodeToString(b), nil
}

func (r *DeviceRegistry) persistLocked() error {
	if r == nil || r.path == "" {
		return nil
	}
	f := deviceRegistryFile{Version: 1}
	ids := make([]string, 0, len(r.byID))
	for id := range r.byID {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		rec := *r.byID[id]
		rec.Roles = append([]string(nil), rec.Roles...)
		f.Devices = append(f.Devices, rec)
	}
	data, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(r.path), 0o700); err != nil {
		return core.Wrap(core.KindIO, err, "create device registry dir")
	}
	tmp := r.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return core.Wrap(core.KindIO, err, "write device registry")
	}
	if err := os.Rename(tmp, r.path); err != nil {
		return core.Wrap(core.KindIO, err, "replace device registry")
	}
	return nil
}

// Register adds or updates a device credential and returns its bearer token.
func (r *DeviceRegistry) Register(reg DeviceRegistration) (string, error) {
	if r == nil {
		return "", core.Newf(core.KindInternal, "nil device registry")
	}
	deviceID := strings.TrimSpace(reg.DeviceID)
	if deviceID == "" {
		var err error
		deviceID, err = randomHexToken(16)
		if err != nil {
			return "", err
		}
	}
	token := strings.TrimSpace(reg.Token)
	if token == "" {
		var err error
		token, err = randomHexToken(32)
		if err != nil {
			return "", err
		}
	}
	hash := hashDeviceToken(token)
	nowMS := time.Now().UnixMilli()
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, ok := r.byID[deviceID]; ok && old.TokenHash != "" && old.TokenHash != hash {
		delete(r.byHash, old.TokenHash)
	}
	if existingID, ok := r.byHash[hash]; ok && existingID != deviceID {
		return "", core.Newf(core.KindConflict, "device token already registered")
	}
	rec := &DeviceRecord{
		DeviceID:     deviceID,
		ClientID:     reg.ClientID,
		Username:     reg.Username,
		Source:       reg.Source,
		Roles:        append([]string(nil), reg.Roles...),
		TokenHash:    hash,
		RegisteredMS: nowMS,
	}
	if old, ok := r.byID[deviceID]; ok {
		rec.RegisteredMS = old.RegisteredMS
		rec.Revoked = old.Revoked
		rec.RevokedAtMS = old.RevokedAtMS
		rec.RevokeReason = old.RevokeReason
		rec.WipeRequired = old.WipeRequired
		rec.WipedAtMS = old.WipedAtMS
	}
	r.byID[deviceID] = rec
	r.byHash[hash] = deviceID
	if err := r.persistLocked(); err != nil {
		return "", err
	}
	return token, nil
}

// LookupToken resolves a bearer token to a SyncDevice. Revoked devices are
// returned with Revoked=true so the sync HTTP authenticator answers
// device_revoked (and clients wipe local data).
func (r *DeviceRegistry) LookupToken(token string) (SyncDevice, bool, error) {
	if r == nil || token == "" {
		return SyncDevice{}, false, nil
	}
	hash := hashDeviceToken(token)
	r.mu.Lock()
	defer r.mu.Unlock()
	id, ok := r.byHash[hash]
	if !ok {
		return SyncDevice{}, false, nil
	}
	rec := r.byID[id]
	if rec == nil {
		return SyncDevice{}, false, nil
	}
	return SyncDevice{
		ClientID:  rec.ClientID,
		DeviceID:  rec.DeviceID,
		Principal: security.Principal{Name: rec.Username, Roles: append([]string(nil), rec.Roles...)},
		Revoked:   rec.Revoked,
	}, true, nil
}

// Revoke marks a device revoked and requests a client wipe. It is idempotent.
func (r *DeviceRegistry) Revoke(deviceID, reason string) error {
	if r == nil {
		return core.Newf(core.KindInternal, "nil device registry")
	}
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return core.Newf(core.KindValidation, "device id is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.byID[deviceID]
	if rec == nil {
		rec = &DeviceRecord{DeviceID: deviceID, RegisteredMS: time.Now().UnixMilli()}
		r.byID[deviceID] = rec
	}
	if !rec.Revoked {
		rec.Revoked = true
		rec.RevokedAtMS = time.Now().UnixMilli()
		rec.RevokeReason = reason
	}
	rec.WipeRequired = true
	return r.persistLocked()
}

// Logout marks a device logged out and requests a local wipe.
func (r *DeviceRegistry) Logout(deviceID string) error {
	return r.Revoke(deviceID, "logout")
}

// WipeSignal reports whether the device must wipe its local cache/outbox on
// next contact.
func (r *DeviceRegistry) WipeSignal(deviceID string) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.byID[strings.TrimSpace(deviceID)]
	return rec != nil && rec.WipeRequired
}

// ClearWipe acknowledges a completed remote wipe, keeping the revocation.
func (r *DeviceRegistry) ClearWipe(deviceID string) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.byID[strings.TrimSpace(deviceID)]
	if rec == nil {
		return core.Newf(core.KindNotFound, "device %q not found", deviceID)
	}
	rec.WipeRequired = false
	rec.WipedAtMS = time.Now().UnixMilli()
	return r.persistLocked()
}

// DeviceStatus returns a copy of a device record.
func (r *DeviceRegistry) DeviceStatus(deviceID string) (DeviceRecord, bool) {
	if r == nil {
		return DeviceRecord{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.byID[strings.TrimSpace(deviceID)]
	if rec == nil {
		return DeviceRecord{}, false
	}
	cp := *rec
	cp.Roles = append([]string(nil), rec.Roles...)
	return cp, true
}

// DeviceRevocation is the result of revoking a device/logout wipe.
type DeviceRevocation struct {
	DeviceID     string         `json:"device_id"`
	Revoked      bool           `json:"revoked"`
	WipeRequired bool           `json:"wipe_required"`
	ErrorCode    edge.ErrorCode `json:"error_code"`
	Reason       string         `json:"reason,omitempty"`
}

// RevokeDevice revokes a device credential in the user store/auth service and
// device registry, audits the action, and returns the device_revoked + wipe
// signal for the next sync contact.
func (s *PurgeService) RevokeDevice(ctx context.Context, cred security.Credential, deviceID, reason string) (DeviceRevocation, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return DeviceRevocation{}, core.Newf(core.KindValidation, "device id is required")
	}
	if err := ctx.Err(); err != nil {
		return DeviceRevocation{}, core.Wrap(core.KindTimeout, err, "device revocation canceled")
	}
	if strings.TrimSpace(cred.Username) == "" {
		return DeviceRevocation{}, core.Newf(core.KindValidation, "device revocation requires a user credential")
	}
	if strings.TrimSpace(cred.Source) == "" {
		cred.Source = "admin"
	}
	if strings.TrimSpace(reason) == "" {
		reason = "revoked"
	}
	if s.auth != nil {
		if err := s.auth.RevokeDevice(cred, deviceID); err != nil {
			s.auditEmit(cred.Username, "device.revoke", deviceID, "failure", map[string]any{"reason": reason})
			return DeviceRevocation{}, err
		}
	} else if s.devices == nil {
		return DeviceRevocation{}, core.Newf(core.KindUnsupported, "no authentication or device registry configured")
	}
	if s.devices != nil {
		if err := s.devices.Revoke(deviceID, reason); err != nil {
			return DeviceRevocation{}, err
		}
	}
	s.auditEmit(cred.Username, "device.revoke", deviceID, "success", map[string]any{"reason": reason, "wipe_required": true})
	return DeviceRevocation{
		DeviceID:     deviceID,
		Revoked:      true,
		WipeRequired: true,
		ErrorCode:    edge.ErrDeviceRevoked,
		Reason:       reason,
	}, nil
}

// LogoutWipe revokes the device on logout and sets the local-wipe signal so
// the next sync contact returns device_revoked and the client wipes its cache.
func (s *PurgeService) LogoutWipe(ctx context.Context, cred security.Credential, deviceID string) (DeviceRevocation, error) {
	res, err := s.RevokeDevice(ctx, cred, deviceID, "logout")
	if err != nil {
		return DeviceRevocation{}, err
	}
	if s.devices != nil {
		if lerr := s.devices.Logout(deviceID); lerr != nil {
			return res, lerr
		}
	}
	s.auditEmit(cred.Username, "device.logout_wipe", deviceID, "success", map[string]any{"wipe_required": true})
	return res, nil
}

// WipeSignal delegates to the device registry.
func (s *PurgeService) WipeSignal(deviceID string) bool {
	if s == nil || s.devices == nil {
		return false
	}
	return s.devices.WipeSignal(deviceID)
}
