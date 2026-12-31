package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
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

type purgeTestClock struct {
	mu sync.Mutex
	t  time.Time
}

func newPurgeTestClock(t time.Time) *purgeTestClock { return &purgeTestClock{t: t} }
func (c *purgeTestClock) NowTime() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}
func (c *purgeTestClock) NowMS() int64 { return c.NowTime().UnixMilli() }
func (c *purgeTestClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
	return c.t
}

type purgeEnv struct {
	dir     string
	cfg     core.Config
	catalog *doc.Catalog
	disk    *storage.DiskEngine
	collDir string
	manager *index.Manager
	handle  *doc.CollectionHandle
	audit   *security.AuditLog
	syncSrv *edge.SyncServer
	clock   *purgeTestClock
	svc     *PurgeService
	cleanup []func()
	closed  bool
}

func newPurgeEnv(t *testing.T, mutate func(*PurgeServiceConfig)) *purgeEnv {
	t.Helper()
	dir := t.TempDir()
	cfg := core.DefaultConfig()
	cfg.DataDir = dir
	cfg.ReservedDiskBytes = 0
	cfg.BackgroundMaintenance = false
	catalog, err := doc.OpenCatalog(dir)
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	disk, err := storage.OpenDiskEngine(cfg)
	if err != nil {
		t.Fatalf("open disk: %v", err)
	}
	opts := doc.DefaultCollectionOptions("orders")
	opts.HotMaxBytes = cfg.HotMaxBytes
	opts.DocMaxBytes = cfg.DocMaxBytes
	opts.Durability = cfg.Durability
	opts.AllowWarmTier = true
	if _, err := catalog.CreateCollection("shop", "orders", opts); err != nil {
		_ = disk.Close()
		t.Fatalf("create collection: %v", err)
	}
	if err := disk.AttachCollection("shop.orders"); err != nil {
		_ = disk.Close()
		t.Fatalf("attach collection: %v", err)
	}
	collDir, err := disk.CollectionDir("shop.orders")
	if err != nil {
		_ = disk.Close()
		t.Fatalf("collection dir: %v", err)
	}
	mgr, err := index.OpenManager("shop.orders", collDir, disk)
	if err != nil {
		_ = disk.Close()
		t.Fatalf("open index manager: %v", err)
	}
	handle := doc.NewCollectionHandle("shop.orders", disk, doc.Hooks{Index: mgr, Schema: doc.NewSchemaRegistry(opts.SchemaVersion)})
	clock := newPurgeTestClock(time.Unix(1_700_000_000, 0))
	audit := security.NewMemoryAuditLog()
	syncSrv, err := edge.NewSyncServer(edge.SyncServerConfig{
		ClusterID:        "purge-test",
		NowMS:            clock.NowMS,
		Retention:        SyncRetentionFromConfig(cfg.Sync),
		MaxPullChanges:   100,
		MaxPullBytes:     1 << 20,
		MaxBootstrapDocs: 100,
	})
	if err != nil {
		_ = disk.Close()
		t.Fatalf("new sync server: %v", err)
	}
	svcCfg := PurgeServiceConfig{
		Config:        cfg,
		DataDir:       dir,
		Disk:          disk,
		Catalog:       catalog,
		Audit:         audit,
		Sync:          syncSrv,
		Now:           clock.NowTime,
		IndexManagers: map[string]*index.Manager{"shop.orders": mgr},
	}
	if mutate != nil {
		mutate(&svcCfg)
	}
	svc, err := NewPurgeService(svcCfg)
	if err != nil {
		_ = disk.Close()
		t.Fatalf("new purge service: %v", err)
	}
	e := &purgeEnv{dir: dir, cfg: cfg, catalog: catalog, disk: disk, collDir: collDir, manager: mgr, handle: handle, audit: audit, syncSrv: syncSrv, clock: clock, svc: svc}
	t.Cleanup(func() {
		_ = svc.Close()
		if !e.closed {
			_ = disk.Close()
		}
	})
	return e
}

func (e *purgeEnv) closeDisk() {
	if !e.closed {
		_ = e.disk.Close()
		e.closed = true
	}
}

func purgeTestDoc(id, status string, extra ...core.Field) core.Document {
	doc := core.Document{
		{Key: "_id", Value: core.Value{Kind: core.KindString, Str: id}},
		{Key: "status", Value: core.Value{Kind: core.KindString, Str: status}},
	}
	return append(doc, extra...)
}

func (e *purgeEnv) insert(t *testing.T, d core.Document) core.DocID {
	t.Helper()
	if _, err := e.handle.InsertOne(context.Background(), d); err != nil {
		t.Fatalf("insert %v: %v", d, err)
	}
	idv, _ := codec.Get(d, "_id")
	docID, ok, err := e.disk.FindDocID("shop.orders", idv)
	if err != nil || !ok {
		t.Fatalf("find inserted docID: ok=%v err=%v", ok, err)
	}
	return docID
}

func (e *purgeEnv) updateSet(t *testing.T, id, setJSON string) {
	t.Helper()
	filter, err := doc.ParseFilter(fmt.Sprintf(`{"_id":%q}`, id))
	if err != nil {
		t.Fatal(err)
	}
	upd, err := doc.ParseUpdate(fmt.Sprintf(`{"$set":%s}`, setJSON), nil)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := e.handle.UpdateOne(context.Background(), filter, upd); err != nil || res.MatchedCount != 1 {
		t.Fatalf("update %s: %+v err=%v", id, res, err)
	}
}

func (e *purgeEnv) deleteDoc(t *testing.T, id string) {
	t.Helper()
	filter, err := doc.ParseFilter(fmt.Sprintf(`{"_id":%q}`, id))
	if err != nil {
		t.Fatal(err)
	}
	if res, err := e.handle.DeleteOne(context.Background(), filter); err != nil || res.DeletedCount != 1 {
		t.Fatalf("delete %s: %+v err=%v", id, res, err)
	}
}

func (e *purgeEnv) docID(t *testing.T, id string) core.DocID {
	t.Helper()
	docID, ok, err := e.disk.FindDocID("shop.orders", core.Value{Kind: core.KindString, Str: id})
	if err != nil || !ok {
		t.Fatalf("find docID %s: ok=%v err=%v", id, ok, err)
	}
	return docID
}

func purgeDirContainsMarker(t *testing.T, dir string, marker []byte) (bool, string) {
	t.Helper()
	found := false
	where := ""
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		data, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		if bytes.Contains(data, marker) {
			found = true
			where = path
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return found, where
}

func TestPurgeRemovesDocHistoryTombstoneAndIndexEntries(t *testing.T) {
	env := newPurgeEnv(t, nil)
	ctx := context.Background()

	if err := env.manager.CreateIndex(index.SimpleIndexSpec("by_status", "status")); err != nil {
		t.Fatalf("create index: %v", err)
	}
	marker := "PURGE_MARKER_SECRET_12345"
	e := core.Field{Key: "secret", Value: core.Value{Kind: core.KindString, Str: marker}}
	p1ID := env.insert(t, purgeTestDoc("p1", "open", e))
	env.updateSet(t, "p1", `{"status":"closed"}`)
	p2ID := env.insert(t, purgeTestDoc("p2", "open"))
	env.deleteDoc(t, "p2")
	p3ID := env.insert(t, purgeTestDoc("p3", "open", core.Field{Key: "secret", Value: core.Value{Kind: core.KindString, Str: "keep"}}))

	// Sanity: history contains the secret pre-image before purge and the index
	// has entries for the documents.
	if found, where := purgeDirContainsMarker(t, env.collDir, []byte(marker)); !found {
		t.Fatalf("expected marker %q in collection dir before purge", marker)
	} else {
		t.Logf("marker located pre-purge in %s", filepath.Base(where))
	}
	idx, ok := env.manager.GetIndex("by_status")
	if !ok {
		t.Fatal("by_status index missing")
	}
	closedKey, err := index.EncodeKey([]core.Value{{Kind: core.KindString, Str: "closed"}})
	if err != nil {
		t.Fatal(err)
	}
	refs, err := idx.LookupEq(closedKey)
	if err != nil || len(refs) != 1 || refs[0].DocID != uint64(p1ID) {
		t.Fatalf("closed index pre-purge = %+v err=%v", refs, err)
	}
	if _, ok, err := env.disk.GetDoc("shop.orders", p2ID, storage.SnapshotTS(math.MaxUint64)); err != nil || !ok {
		t.Fatalf("p2 tombstone missing pre-purge: ok=%v err=%v", ok, err)
	}

	res, err := env.svc.Purge(ctx, PurgeRequest{
		Database:    "shop",
		Collection:  "orders",
		IDs:         []string{"p1", "p2"},
		Reason:      "right_to_be_forgotten",
		RequestedBy: "alice",
	})
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if len(res.Purged) != 2 || len(res.Records) != 2 {
		t.Fatalf("purge result = %+v", res)
	}

	// No live copy, tombstone or snapshot-visible version remains.
	for _, docID := range []core.DocID{p1ID, p2ID} {
		for _, snap := range []storage.SnapshotTS{storage.SnapshotTS(math.MaxUint64), storage.SnapshotTS(1)} {
			rec, ok, gerr := env.disk.GetDoc("shop.orders", docID, snap)
			if gerr != nil {
				t.Fatalf("get purged doc: %v", gerr)
			}
			if ok {
				t.Fatalf("purged doc %d still visible at snapshot %d: %+v", docID, snap, rec)
			}
		}
	}
	if _, ok, err := env.disk.FindDocID("shop.orders", core.Value{Kind: core.KindString, Str: "p1"}); err != nil || ok {
		t.Fatalf("FindDocID(p1) after purge ok=%v err=%v", ok, err)
	}
	if _, ok, err := env.disk.FindDocID("shop.orders", core.Value{Kind: core.KindString, Str: "p2"}); err != nil || ok {
		t.Fatalf("FindDocID(p2) after purge ok=%v err=%v", ok, err)
	}
	// Surviving document remains queryable.
	var liveIDs []string
	if err := env.disk.ScanDocs("shop.orders", storage.SnapshotTS(math.MaxUint64), func(rec storage.DocRecord) error {
		d, derr := codec.DecodeBSON(rec.Bytes)
		if derr != nil {
			return derr
		}
		if v, ok := codec.Get(d, "_id"); ok && v.Kind == core.KindString {
			liveIDs = append(liveIDs, v.Str)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(liveIDs) != 1 || liveIDs[0] != "p3" {
		t.Fatalf("live docs after purge = %v, want [p3]", liveIDs)
	}

	// Index entries for purged DocIDs are gone.
	refs, err = idx.LookupEq(closedKey)
	if err != nil || len(refs) != 0 {
		t.Fatalf("closed index after purge = %+v err=%v", refs, err)
	}
	openKey, _ := index.EncodeKey([]core.Value{{Kind: core.KindString, Str: "open"}})
	refs, err = idx.LookupEq(openKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range refs {
		if r.DocID == uint64(p1ID) || r.DocID == uint64(p2ID) {
			t.Fatalf("purged DocID %d still present in open index: %+v", r.DocID, refs)
		}
	}
	if len(refs) != 1 || refs[0].DocID != uint64(p3ID) {
		t.Fatalf("open index after purge = %+v, want only p3", refs)
	}

	// Raw collection files no longer contain the purged payload (hot slot and
	// history segment rewritten).
	if found, where := purgeDirContainsMarker(t, env.collDir, []byte(marker)); found {
		t.Fatalf("purged payload marker still present in %s", where)
	}

	// Durable purge records are written to <data-dir>/purge.log and are not
	// exposed in audit details.
	records, err := env.svc.PurgeLogRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 {
		t.Fatalf("purge log records = %+v", records)
	}
	for _, rec := range records {
		if rec.Collection != "shop.orders" || rec.Reason != "right_to_be_forgotten" || rec.DocID == 0 || rec.Version == 0 {
			t.Fatalf("purge record = %+v", rec)
		}
		if rec.AtMS != env.clock.NowMS() {
			t.Fatalf("purge record AtMS = %d, want %d", rec.AtMS, env.clock.NowMS())
		}
	}
	if st, err := os.Stat(env.svc.PurgeLogPath()); err != nil || st.IsDir() {
		t.Fatalf("purge.log missing: %v", err)
	}
	auditEntries, err := env.audit.Search(security.AuditFilter{Action: "admin.purge"})
	if err != nil || len(auditEntries) < 2 {
		t.Fatalf("audit purge entries = %+v err=%v", auditEntries, err)
	}
	if strings.Contains(fmt.Sprint(auditEntries[0].Details), marker) {
		t.Fatalf("audit leaked purged payload: %+v", auditEntries[0].Details)
	}
	if auditEntries[0].Principal != "alice" {
		t.Fatalf("audit principal = %q", auditEntries[0].Principal)
	}
}

func TestPurgeSurvivesReopen(t *testing.T) {
	env := newPurgeEnv(t, nil)
	ctx := context.Background()
	marker := "REOPEN_PURGE_SECRET_MARKER"
	e := core.Field{Key: "secret", Value: core.Value{Kind: core.KindString, Str: marker}}
	if err := env.manager.CreateIndex(index.SimpleIndexSpec("by_status", "status")); err != nil {
		t.Fatal(err)
	}
	p1ID := env.insert(t, purgeTestDoc("p1", "open", e))
	env.updateSet(t, "p1", `{"status":"closed"}`)
	env.insert(t, purgeTestDoc("p2", "open", core.Field{Key: "secret", Value: core.Value{Kind: core.KindString, Str: "other"}}))
	if err := env.disk.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := env.svc.Purge(ctx, PurgeRequest{Database: "shop", Collection: "orders", IDs: []string{"p1"}, Reason: "gdpr", RequestedBy: "alice"}); err != nil {
		t.Fatal(err)
	}
	env.closeDisk()

	// Reopen the data directory and verify the purge persisted.
	disk2, err := storage.OpenDiskEngine(env.cfg)
	if err != nil {
		t.Fatalf("reopen disk: %v", err)
	}
	defer disk2.Close()
	if rec, ok, gerr := disk2.GetDoc("shop.orders", p1ID, storage.SnapshotTS(math.MaxUint64)); gerr != nil || ok {
		t.Fatalf("p1 after reopen ok=%v rec=%+v err=%v", ok, rec, gerr)
	}
	if _, ok, err := disk2.FindDocID("shop.orders", core.Value{Kind: core.KindString, Str: "p1"}); err != nil || ok {
		t.Fatalf("p1 FindDocID after reopen ok=%v err=%v", ok, err)
	}
	if _, ok, err := disk2.FindDocID("shop.orders", core.Value{Kind: core.KindString, Str: "p2"}); err != nil || !ok {
		t.Fatalf("p2 should survive reopen ok=%v err=%v", ok, err)
	}
	// Reopened index manager re-derives clean entries from the manifest/snapshot.
	mgr2, err := index.OpenManager("shop.orders", env.collDir, disk2)
	if err != nil {
		t.Fatal(err)
	}
	idx, ok := mgr2.GetIndex("by_status")
	if !ok {
		t.Fatal("by_status index missing after reopen")
	}
	closedKey, _ := index.EncodeKey([]core.Value{{Kind: core.KindString, Str: "closed"}})
	if refs, err := idx.LookupEq(closedKey); err != nil || len(refs) != 0 {
		t.Fatalf("reopened index still references purged doc: %+v err=%v", refs, err)
	}
	openKey, _ := index.EncodeKey([]core.Value{{Kind: core.KindString, Str: "open"}})
	refs, err := idx.LookupEq(openKey)
	if err != nil || len(refs) != 1 {
		t.Fatalf("reopened open index = %+v err=%v", refs, err)
	}
	found, where := purgeDirContainsMarker(t, env.collDir, []byte(marker))
	if found {
		t.Fatalf("purged marker reappeared after reopen in %s", where)
	}
}

func TestPurgeSyncScopeExitAndOfflineResync(t *testing.T) {
	env := newPurgeEnv(t, nil)
	ctx := context.Background()
	env.insert(t, purgeTestDoc("p1", "open", core.Field{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: 1}}))

	scope := edge.Scope{ID: "s1", Collections: map[string]edge.ScopeCollection{
		"shop.orders": {Filter: `{"status":"open"}`},
	}}
	docJSON := []byte(`{"_id":"p1","status":"open","n":1}`)
	pushRes, err := env.syncSrv.Push(ctx, "client1", scope, edge.PushRequest{Ops: []edge.PushOp{{
		OpID: "op1", Op: edge.OpInsert, Namespace: "shop.orders", ID: "p1", Doc: docJSON,
	}}})
	if err != nil {
		t.Fatalf("sync push: %v", err)
	}
	if len(pushRes.Results) != 1 || pushRes.Results[0].Status != edge.StatusApplied {
		t.Fatalf("push results = %+v", pushRes)
	}
	// Client has applied the insert and holds a checkpoint before the purge.
	base, err := env.syncSrv.Pull(ctx, "client1", scope, "", 100, 0)
	if err != nil || base.ResyncRequired {
		t.Fatalf("baseline pull = %+v err=%v", base, err)
	}
	if len(base.Changes) != 1 || base.Changes[0].Op != edge.OpInsert {
		t.Fatalf("baseline changes = %+v", base.Changes)
	}
	oldCP := base.Checkpoint
	if oldCP == "" {
		t.Fatal("baseline checkpoint is empty")
	}

	res, err := env.svc.Purge(ctx, PurgeRequest{
		Database: "shop", Collection: "orders", IDs: []string{"p1"}, Reason: "gdpr", RequestedBy: "alice",
	})
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if len(res.Purged) != 1 || !res.Purged[0].SyncEventSent {
		t.Fatalf("purge sync event result = %+v", res.Purged)
	}

	// Online client receives a scope_exit tombstone on the next pull.
	batch, err := env.syncSrv.Pull(ctx, "client1", scope, oldCP, 100, 0)
	if err != nil {
		t.Fatalf("pull after purge: %v", err)
	}
	if batch.ResyncRequired {
		t.Fatalf("online client should receive scope_exit, got resync %q", batch.ResyncReason)
	}
	if len(batch.Changes) != 1 {
		t.Fatalf("pull after purge changes = %+v", batch.Changes)
	}
	ch := batch.Changes[0]
	if ch.Op != edge.OpScopeExit || !ch.Tombstone || ch.ID != "p1" || ch.Namespace != "shop.orders" {
		t.Fatalf("purge change event = %+v", ch)
	}
	// Bootstrap from a new client does not contain the purged document.
	bp, err := env.syncSrv.Bootstrap(ctx, "client2", scope, "", 100)
	if err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	if len(bp.Docs) != 0 {
		t.Fatalf("bootstrap returned purged docs: %d", len(bp.Docs))
	}

	// Retention: purge log retained >= backup/PITR retention; not trimmed early.
	if removed, err := env.svc.TrimPurgeLog(env.clock.NowTime().Add(29 * 24 * time.Hour)); err != nil || removed != 0 {
		t.Fatalf("early purge log trim removed=%d err=%v", removed, err)
	}
	if recs, err := env.svc.PurgeLogRecords(); err != nil || len(recs) != 1 {
		t.Fatalf("purge log early state = %v err=%v", recs, err)
	}

	// Advance beyond the 30-day retention matrix and run the retention job.
	env.clock.Advance(31 * 24 * time.Hour)
	if err := ValidateRetentionMatrix(env.cfg.Sync); err != nil {
		t.Fatalf("retention matrix invalid: %v", err)
	}
	job := &PurgeRetentionJob{Service: env.svc, Now: env.clock.NowTime}
	if err := job.RunOnce(ctx, FenceToken{}); !IsStaleLeader(err) {
		t.Fatalf("retention job without leader fence err = %v", err)
	}
	if err := job.RunOnce(ctx, FenceToken{NodeID: 1, Term: 1, Valid: true}); err != nil {
		t.Fatalf("retention job: %v", err)
	}
	if recs, err := env.svc.PurgeLogRecords(); err != nil || len(recs) != 0 {
		t.Fatalf("purge log after retention = %v err=%v", recs, err)
	}
	// An offline client whose checkpoint is older than the tombstone/oplog
	// window gets resyncRequired(tombstone_gap).
	offline, err := env.syncSrv.Pull(ctx, "client1", scope, oldCP, 100, 0)
	if err != nil {
		t.Fatalf("offline pull: %v", err)
	}
	if !offline.ResyncRequired || offline.ResyncReason != "tombstone_gap" {
		t.Fatalf("offline pull = %+v, want resync tombstone_gap", offline)
	}
}

func TestPurgeLegalHoldBlocksAndRecordsPolicy(t *testing.T) {
	env := newPurgeEnv(t, nil)
	ctx := context.Background()
	env.insert(t, purgeTestDoc("p1", "open"))
	env.insert(t, purgeTestDoc("p2", "open"))
	env.insert(t, purgeTestDoc("p3", "open"))

	if err := env.svc.SetLegalHold("shop.orders", "p1", "litigation", "alice", true); err != nil {
		t.Fatalf("set legal hold: %v", err)
	}
	if active, hold := env.svc.IsLegalHoldActive("shop.orders", "p1"); !active || hold.Reason != "litigation" || hold.SetBy != "alice" {
		t.Fatalf("legal hold lookup active=%v hold=%+v", active, hold)
	}
	if _, err := os.Stat(filepath.Join(env.dir, legalHoldFileName)); err != nil {
		t.Fatalf("legal hold policy file missing: %v", err)
	}
	_, err := env.svc.Purge(ctx, PurgeRequest{Database: "shop", Collection: "orders", IDs: []string{"p1"}, Reason: "gdpr", RequestedBy: "bob"})
	if err == nil || !core.IsKind(err, core.KindConflict) {
		t.Fatalf("legal hold purge err = %v", err)
	}
	ce, _ := core.AsError(err)
	if ce == nil || ce.Details["reason"] != "legal_hold" || ce.Details["legal_hold_reason"] != "litigation" {
		t.Fatalf("legal hold error details = %+v", ce)
	}
	if _, ok, gerr := env.disk.GetDoc("shop.orders", env.docID(t, "p1"), storage.SnapshotTS(math.MaxUint64)); gerr != nil || !ok {
		t.Fatalf("p1 purged despite legal hold: ok=%v err=%v", ok, gerr)
	}
	if recs, _ := env.svc.PurgeLogRecords(); len(recs) != 0 {
		t.Fatalf("legal hold purge wrote purge log: %v", recs)
	}
	auditEntries, _ := env.audit.Search(security.AuditFilter{Action: "admin.purge"})
	if len(auditEntries) == 0 || auditEntries[len(auditEntries)-1].Outcome != "blocked" {
		t.Fatalf("legal hold block not audited: %+v", auditEntries)
	}

	// Collection-level hold blocks another document; clearing the doc hold
	// allows p1 while p2 stays blocked.
	if err := env.svc.SetLegalHold("shop.orders", "", "collection hold", "alice", true); err != nil {
		t.Fatal(err)
	}
	if _, err := env.svc.Purge(ctx, PurgeRequest{Database: "shop", Collection: "orders", IDs: []string{"p2"}, Reason: "gdpr"}); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("collection hold purge err = %v", err)
	}
	if err := env.svc.ClearLegalHold("shop.orders", "p1", "alice"); err != nil {
		t.Fatal(err)
	}
	// Collection hold still blocks p1 until it is cleared too.
	if _, err := env.svc.Purge(ctx, PurgeRequest{Database: "shop", Collection: "orders", IDs: []string{"p1"}, Reason: "gdpr"}); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("collection hold did not continue blocking p1: %v", err)
	}
	if err := env.svc.ClearLegalHold("shop.orders", "", "alice"); err != nil {
		t.Fatal(err)
	}
	if _, err := env.svc.Purge(ctx, PurgeRequest{Database: "shop", Collection: "orders", IDs: []string{"p1"}, Reason: "gdpr", RequestedBy: "bob"}); err != nil {
		t.Fatalf("purge after clearing doc+collection holds: %v", err)
	}

	// Global hold blocks everything and is persisted; entries reflect it.
	if err := env.svc.SetLegalHold("", "", "global freeze", "carol", true); err != nil {
		t.Fatal(err)
	}
	if _, err := env.svc.Purge(ctx, PurgeRequest{Database: "shop", Collection: "orders", IDs: []string{"p3"}, Reason: "gdpr"}); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("global hold purge err = %v", err)
	}
	entries := env.svc.LegalHoldEntries()
	if len(entries) != 1 || entries[0].Collection != "" || entries[0].ID != "" || entries[0].Reason != "global freeze" || entries[0].SetBy != "carol" {
		t.Fatalf("legal hold entries = %+v", entries)
	}
	// Reopen a fresh service against the same data dir: policy persists.
	svc2, err := NewPurgeService(PurgeServiceConfig{Config: env.cfg, DataDir: env.dir, Disk: env.disk, Catalog: env.catalog, Audit: security.NewMemoryAuditLog(), Now: env.clock.NowTime, IndexManagers: map[string]*index.Manager{"shop.orders": env.manager}})
	if err != nil {
		t.Fatal(err)
	}
	if active, _ := svc2.IsLegalHoldActive("shop.orders", "p3"); !active {
		t.Fatal("legal hold policy did not persist across service restart")
	}
	if err := svc2.ClearLegalHold("", "", "carol"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc2.Purge(ctx, PurgeRequest{Database: "shop", Collection: "orders", IDs: []string{"p3"}, Reason: "gdpr"}); err != nil {
		t.Fatalf("purge after clearing global hold: %v", err)
	}
}

func TestPurgeRestoreCannotResurrectAndBackupRotation(t *testing.T) {
	const backupRet = time.Hour
	env := newPurgeEnv(t, func(cfg *PurgeServiceConfig) {
		cfg.BackupRetention = backupRet
		cfg.PurgeRetention = backupRet
	})
	ctx := context.Background()
	marker := "RESTORE_RESURRECT_SECRET_MARKER"
	if err := env.manager.CreateIndex(index.SimpleIndexSpec("by_status", "status")); err != nil {
		t.Fatal(err)
	}
	p1ID := env.insert(t, purgeTestDoc("p1", "open", core.Field{Key: "secret", Value: core.Value{Kind: core.KindString, Str: marker}}))
	env.updateSet(t, "p1", `{"status":"closed"}`)
	p2ID := env.insert(t, purgeTestDoc("p2", "open"))
	if err := env.disk.Flush(); err != nil {
		t.Fatal(err)
	}

	backupDir := filepath.Join(t.TempDir(), "backup1")
	m, err := backup.Create(env.dir, backupDir, false, false)
	if err != nil {
		t.Fatalf("backup create: %v", err)
	}
	if m == nil {
		t.Fatal("nil backup manifest")
	}
	env.svc.AddBackupDir(backupDir)

	res, err := env.svc.Purge(ctx, PurgeRequest{Database: "shop", Collection: "orders", IDs: []string{"p1"}, Reason: "gdpr", RequestedBy: "alice"})
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if len(res.Purged) != 1 || res.Purged[0].DocID != p1ID {
		t.Fatalf("purge result = %+v", res)
	}
	// The purge record is durable in the data dir and propagated into the
	// registered backup directory.
	if recs, err := ReadPurgeLogRecords(backupDir); err != nil || len(recs) != 1 || recs[0].DocID != p1ID || recs[0].Collection != "shop.orders" {
		t.Fatalf("backup purge log = %+v err=%v", recs, err)
	}
	if err := backup.Verify(backupDir); err != nil {
		t.Fatalf("backup verify after purge log propagation: %v", err)
	}

	// Restore with the PurgeReplay hook: the purged document cannot resurrect.
	restoredDir := filepath.Join(t.TempDir(), "restored")
	hook := env.svc.PurgeReplayHook()
	if err := backup.RestoreWithOptions(backupDir, restoredDir, backup.RestoreOptions{Force: true, PurgeReplay: hook}); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if env.svc.ReplayedCount() != 1 {
		t.Fatalf("replayed purge count = %d, want 1", env.svc.ReplayedCount())
	}
	cfgOut := env.cfg
	cfgOut.DataDir = restoredDir
	outDisk, err := storage.OpenDiskEngine(cfgOut)
	if err != nil {
		t.Fatalf("open restored disk: %v", err)
	}
	defer outDisk.Close()
	if rec, ok, gerr := outDisk.GetDoc("shop.orders", p1ID, storage.SnapshotTS(math.MaxUint64)); gerr != nil {
		t.Fatal(gerr)
	} else if ok && !rec.Deleted {
		t.Fatalf("purged doc resurrected live after restore: %+v", rec)
	}
	liveOut := []string{}
	if err := outDisk.ScanDocs("shop.orders", storage.SnapshotTS(math.MaxUint64), func(rec storage.DocRecord) error {
		d, derr := codec.DecodeBSON(rec.Bytes)
		if derr != nil {
			return derr
		}
		if v, ok := codec.Get(d, "_id"); ok {
			liveOut = append(liveOut, v.Str)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(liveOut) != 1 || liveOut[0] != "p2" {
		t.Fatalf("restored live docs = %v, want [p2]", liveOut)
	}

	// Re-applying the restored purge log hard-purges residual tombstone,
	// history pre-images and index entries.
	outAudit := security.NewMemoryAuditLog()
	outSvc, err := NewPurgeService(PurgeServiceConfig{
		Config: cfgOut, DataDir: restoredDir, Disk: outDisk, Audit: outAudit, Now: env.clock.NowTime,
	})
	if err != nil {
		t.Fatal(err)
	}
	applied, err := outSvc.ReapplyAllPurges(ctx)
	if err != nil {
		t.Fatalf("reapply purges: %v", err)
	}
	if applied != 1 {
		t.Fatalf("reapplied purges = %d, want 1", applied)
	}
	for _, snap := range []storage.SnapshotTS{storage.SnapshotTS(math.MaxUint64), storage.SnapshotTS(1)} {
		if rec, ok, gerr := outDisk.GetDoc("shop.orders", p1ID, snap); gerr != nil || ok {
			t.Fatalf("restored purge residue at snapshot %d: ok=%v rec=%+v err=%v", snap, ok, rec, gerr)
		}
	}
	if found, where := purgeDirContainsMarker(t, restoredDir, []byte(marker)); found {
		t.Fatalf("restored dir retained purged pre-image in %s", where)
	}
	outCollDir, err := outDisk.CollectionDir("shop.orders")
	if err != nil {
		t.Fatal(err)
	}
	outMgr, err := index.OpenManager("shop.orders", outCollDir, outDisk)
	if err != nil {
		t.Fatal(err)
	}
	if idx, ok := outMgr.GetIndex("by_status"); !ok {
		t.Fatal("restored by_status index missing")
	} else {
		closedKey, _ := index.EncodeKey([]core.Value{{Kind: core.KindString, Str: "closed"}})
		if refs, lerr := idx.LookupEq(closedKey); lerr != nil || len(refs) != 0 {
			t.Fatalf("restored index references purged doc: %+v err=%v", refs, lerr)
		}
		openKey, _ := index.EncodeKey([]core.Value{{Kind: core.KindString, Str: "open"}})
		refs, lerr := idx.LookupEq(openKey)
		if lerr != nil || len(refs) != 1 || refs[0].DocID != uint64(p2ID) {
			t.Fatalf("restored open index = %+v err=%v want p2", refs, lerr)
		}
	}

	// Backup rotation drops a backup that still carries the purged data once
	// the purge log entry is older than retention, but honors legal hold.
	backupLegal := filepath.Join(t.TempDir(), "backupLegal")
	if _, err := backup.Create(env.dir, backupLegal, false, false); err != nil {
		t.Fatalf("backup legal create: %v", err)
	}
	if err := backup.SetLegalHold(backupLegal, true, "litigation"); err != nil {
		t.Fatalf("set backup legal hold: %v", err)
	}
	if recs, err := ReadPurgeLogRecords(backupLegal); err != nil || len(recs) != 1 {
		t.Fatalf("backupLegal purge log = %v err=%v", recs, err)
	}
	nowMS := env.clock.NowTime().Add(2 * backupRet).UnixMilli()
	dropped, err := env.svc.RotateBackups([]string{backupDir, backupLegal}, backup.RotationPolicy{
		NowMS:            nowMS,
		PurgeRetentionMS: env.svc.PurgeRetention().Milliseconds(),
	})
	if err != nil {
		t.Fatalf("rotate backups: %v", err)
	}
	if len(dropped) != 1 || dropped[0] != backupDir {
		t.Fatalf("dropped backups = %v, want [%s]", dropped, backupDir)
	}
	if _, err := os.Stat(backupDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expired backup with purged data still exists: %v", err)
	}
	if _, err := os.Stat(backupLegal); err != nil {
		t.Fatalf("legal-held backup was dropped: %v", err)
	}
}

func TestPurgeDeviceRevocationLogoutAndWipe(t *testing.T) {
	dir := t.TempDir()
	store, err := security.OpenUserStore(filepath.Join(dir, "users.json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateUserWithPassword("alice", "admin", "secret-pw", []string{"root"}); err != nil {
		t.Fatal(err)
	}
	cred := security.Credential{Username: "alice", Source: "admin"}
	wipeCalls := 0
	var wipedDevice string
	auth := security.NewAuthService(store, security.AuthOptions{
		WipeDevice: func(c security.Credential, device string) error {
			wipeCalls++
			wipedDevice = device
			return nil
		},
	})
	apiToken, _, err := auth.IssueAPIKey(cred, "dev1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := auth.AuthenticateAPIKey(apiToken, "127.0.0.1"); err != nil {
		t.Fatalf("api key should authenticate before revoke: %v", err)
	}
	regPath := filepath.Join(dir, "devices.json")
	reg, err := NewDeviceRegistry(regPath)
	if err != nil {
		t.Fatal(err)
	}
	tok1, err := reg.Register(DeviceRegistration{DeviceID: "dev1", ClientID: "client1", Username: "alice", Source: "admin", Roles: []string{"root"}, Token: "tok-dev1"})
	if err != nil || tok1 != "tok-dev1" {
		t.Fatalf("register dev1 = %q err=%v", tok1, err)
	}
	tok2, err := reg.Register(DeviceRegistration{DeviceID: "dev2", ClientID: "client2", Username: "alice", Source: "admin", Roles: []string{"root"}})
	if err != nil || tok2 == "" {
		t.Fatalf("register dev2 = %q err=%v", tok2, err)
	}

	env := newPurgeEnv(t, func(cfg *PurgeServiceConfig) {
		cfg.Auth = auth
		cfg.Store = store
		cfg.Devices = reg
	})

	// Sync HTTP server wired to the device registry authenticator.
	syncSrv := env.syncSrv
	syncHTTP, err := NewSyncHTTPServer(SyncHTTPServerConfig{
		Server:                   syncSrv,
		Auth:                     NewBearerSyncAuthenticator(reg.LookupToken),
		AllowInsecureNonLoopback: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	callScopes := func(token string) (int, string) {
		req := httptest.NewRequest(http.MethodGet, "/sync/v1/scopes", nil)
		req.RemoteAddr = "127.0.0.1:1234"
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		syncHTTP.Handler().ServeHTTP(rec, req)
		var envelope struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &envelope)
		return rec.Code, envelope.Error.Code
	}
	if code, _ := callScopes("tok-dev1"); code != http.StatusOK {
		t.Fatalf("sync scopes before revoke status = %d", code)
	}

	res, err := env.svc.RevokeDevice(context.Background(), cred, "dev1", "lost device")
	if err != nil {
		t.Fatalf("revoke device: %v", err)
	}
	if !res.Revoked || !res.WipeRequired || res.ErrorCode != edge.ErrDeviceRevoked || res.DeviceID != "dev1" {
		t.Fatalf("revocation result = %+v", res)
	}
	if wipeCalls != 1 || wipedDevice != "dev1" {
		t.Fatalf("WipeDevice hook calls=%d device=%q", wipeCalls, wipedDevice)
	}
	if !env.svc.WipeSignal("dev1") {
		t.Fatal("wipe signal not set for revoked device")
	}
	if _, err := auth.AuthenticateAPIKey(apiToken, "127.0.0.1"); err == nil {
		t.Fatal("revoked API key still authenticates")
	}
	if sd, ok, lerr := reg.LookupToken("tok-dev1"); lerr != nil || !ok || !sd.Revoked {
		t.Fatalf("registry lookup revoked device = %+v ok=%v err=%v", sd, ok, lerr)
	}
	if code, codeName := callScopes("tok-dev1"); code != http.StatusUnauthorized || codeName != "device_revoked" {
		t.Fatalf("sync after revoke status=%d code=%q", code, codeName)
	}
	st, ok := reg.DeviceStatus("dev1")
	if !ok || !st.Revoked || !st.WipeRequired || st.RevokeReason != "lost device" {
		t.Fatalf("device status = %+v ok=%v", st, ok)
	}

	// Logout wipe: device revoked + wipe signal + device_revoked error.
	lres, err := env.svc.LogoutWipe(context.Background(), cred, "dev2")
	if err != nil {
		t.Fatalf("logout wipe: %v", err)
	}
	if !lres.WipeRequired || lres.ErrorCode != edge.ErrDeviceRevoked {
		t.Fatalf("logout result = %+v", lres)
	}
	if !env.svc.WipeSignal("dev2") {
		t.Fatal("logout wipe signal not set")
	}
	if code, codeName := callScopes(tok2); code != http.StatusUnauthorized || codeName != "device_revoked" {
		t.Fatalf("sync after logout wipe status=%d code=%q", code, codeName)
	}
	st2, _ := reg.DeviceStatus("dev2")
	if st2.RevokeReason != "logout" || !st2.WipeRequired {
		t.Fatalf("logout device status = %+v", st2)
	}
	// Acknowledging the wipe clears only the wipe flag, keeping revocation.
	if err := reg.ClearWipe("dev2"); err != nil {
		t.Fatal(err)
	}
	if env.svc.WipeSignal("dev2") {
		t.Fatal("wipe signal not cleared after acknowledgement")
	}
	reg2, err := NewDeviceRegistry(regPath)
	if err != nil {
		t.Fatal(err)
	}
	st2b, ok := reg2.DeviceStatus("dev2")
	if !ok || !st2b.Revoked || st2b.WipeRequired || st2b.RevokeReason != "logout" {
		t.Fatalf("persisted device status = %+v ok=%v", st2b, ok)
	}
	if st1b, ok := reg2.DeviceStatus("dev1"); !ok || !st1b.Revoked || !st1b.WipeRequired {
		t.Fatalf("persisted dev1 status = %+v ok=%v", st1b, ok)
	}
}

func TestPurgeRetentionMatrixStartupValidation(t *testing.T) {
	base := core.DefaultConfig()
	dir := t.TempDir()
	base.DataDir = dir
	base.ReservedDiskBytes = 0
	base.BackgroundMaintenance = false

	// Invalid retention matrix rejected at startup.
	bad := base
	bad.Sync.TombstoneRetentionSecs = 24 * 3600
	if _, err := NewPurgeService(PurgeServiceConfig{Config: bad, DataDir: dir}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid tombstone retention err = %v", err)
	}
	bad = base
	bad.Sync.OplogRetentionSecs = bad.Sync.TombstoneRetentionSecs - 1
	if _, err := NewPurgeService(PurgeServiceConfig{Config: bad, DataDir: dir}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid oplog retention err = %v", err)
	}
	bad = base
	bad.Sync.IdempotencyRetentionSecs = 1
	if _, err := NewPurgeService(PurgeServiceConfig{Config: bad, DataDir: dir}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid idempotency retention err = %v", err)
	}
	bad = base
	bad.Sync.MaxPushOps = 0
	if _, err := NewPurgeService(PurgeServiceConfig{Config: bad, DataDir: dir}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid sync cap err = %v", err)
	}
	if _, err := NewPurgeService(PurgeServiceConfig{Config: base, DataDir: dir, BackupRetention: 2 * time.Hour, PurgeRetention: time.Hour}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("purge retention below backup retention err = %v", err)
	}
	// Direct matrix validation table.
	cases := []struct {
		name   string
		mutate func(*core.SyncConfig)
	}{
		{"oplog<tombstone", func(s *core.SyncConfig) { s.OplogRetentionSecs = s.TombstoneRetentionSecs - 1 }},
		{"tombstone<offline", func(s *core.SyncConfig) { s.TombstoneRetentionSecs = core.MaxOfflineWindowSecs - 1 }},
		{"idempotency<retry", func(s *core.SyncConfig) { s.IdempotencyRetentionSecs = core.MinRetryWindowSecs - 1 }},
		{"conflict<0", func(s *core.SyncConfig) { s.ConflictSiblingRetentionSecs = -1 }},
	}
	for _, tc := range cases {
		sc := core.DefaultSyncConfig()
		tc.mutate(&sc)
		if err := ValidateRetentionMatrix(sc); !core.IsKind(err, core.KindValidation) {
			t.Fatalf("%s: err=%v", tc.name, err)
		}
	}
	if err := ValidateRetentionMatrix(core.DefaultSyncConfig()); err != nil {
		t.Fatalf("default matrix rejected: %v", err)
	}
	ret := SyncRetentionFromConfig(core.DefaultSyncConfig())
	if ret.OplogMS != int64(core.DefaultSyncConfig().OplogRetentionSecs)*1000 || ret.TombstoneMS != ret.OplogMS || ret.IdempotencyMS != ret.OplogMS {
		t.Fatalf("SyncRetentionFromConfig = %+v", ret)
	}

	// Owning-service path opens storage itself and rejects missing collections.
	svc, err := NewPurgeService(PurgeServiceConfig{Config: base, DataDir: dir})
	if err != nil {
		t.Fatalf("owning service: %v", err)
	}
	defer svc.Close()
	if _, err := svc.Purge(context.Background(), PurgeRequest{Database: "shop", Collection: "orders", IDs: []string{"x"}}); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("missing collection purge err = %v", err)
	}
	if _, err := svc.Purge(context.Background(), PurgeRequest{Database: "shop", Collection: "orders"}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty ids purge err = %v", err)
	}
}
