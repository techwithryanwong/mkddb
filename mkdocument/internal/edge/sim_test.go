package edge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/shard"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/txn"
)

func simTestDoc(t *testing.T, s string) core.Document {
	t.Helper()
	d, err := codec.FromJSON(s)
	if err != nil {
		t.Fatalf("parse test doc: %v", err)
	}
	return d
}

func simTestWorld(t *testing.T, seed int64, server SyncServerConfig) *SimWorld {
	t.Helper()
	w, err := NewSimWorld(SimWorldConfig{
		Seed:   seed,
		Faults: SimFaults{Seed: seed},
		Server: server,
	})
	if err != nil {
		t.Fatalf("NewSimWorld: %v", err)
	}
	return w
}

func simTestClient(t *testing.T, w *SimWorld, id string, mutate func(*SimClientConfig)) *SimClient {
	t.Helper()
	cfg := SimClientConfig{ID: id, Scope: Scope{ID: "scope1", Hash: "h1"}, StoreDir: t.TempDir()}
	if mutate != nil {
		mutate(&cfg)
	}
	c, err := w.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient %s: %v", id, err)
	}
	return c
}

func simTestSync(t *testing.T, c *SimClient) {
	t.Helper()
	if err := c.Sync(context.Background()); err != nil {
		t.Fatalf("Sync %s: %v", c.ID, err)
	}
}

func simTestServerDoc(t *testing.T, w *SimWorld, ns, id string) core.Document {
	t.Helper()
	doc, _, deleted, ok := w.ServerDoc(ns, id)
	if !ok || deleted {
		t.Fatalf("server doc %s/%s missing or deleted (ok=%v deleted=%v)", ns, id, ok, deleted)
	}
	return doc
}

func simTestDocEqual(a, b core.Document) bool {
	return codec.Equal(a, b)
}

type simHookTransport struct {
	inner SyncClientTransport
	mu    sync.Mutex
	once  func()
}

func (h *simHookTransport) takeHook() func() {
	h.mu.Lock()
	defer h.mu.Unlock()
	fn := h.once
	h.once = nil
	return fn
}

func (h *simHookTransport) setHook(fn func()) {
	h.mu.Lock()
	h.once = fn
	h.mu.Unlock()
}

func (h *simHookTransport) Handshake(ctx context.Context, clientID string, req HandshakeRequest) (HandshakeResponse, error) {
	return h.inner.Handshake(ctx, clientID, req)
}

func (h *simHookTransport) Bootstrap(ctx context.Context, clientID string, scope Scope, pageToken string, pageSize int) (BootstrapPage, error) {
	return h.inner.Bootstrap(ctx, clientID, scope, pageToken, pageSize)
}

func (h *simHookTransport) Pull(ctx context.Context, clientID string, scope Scope, checkpoint string, limit, maxBytes int) (ChangeBatch, error) {
	return h.inner.Pull(ctx, clientID, scope, checkpoint, limit, maxBytes)
}

func (h *simHookTransport) Push(ctx context.Context, clientID string, scope Scope, req PushRequest) (PushResult, error) {
	if fn := h.takeHook(); fn != nil {
		fn()
	}
	return h.inner.Push(ctx, clientID, scope, req)
}

func (h *simHookTransport) Stream(ctx context.Context, clientID string, scope Scope, checkpoint string) (<-chan ChangeBatch, error) {
	return h.inner.Stream(ctx, clientID, scope, checkpoint)
}

type simDropBootstrapTransport struct {
	inner  SyncClientTransport
	mu     sync.Mutex
	calls  int
	dropAt int
}

func (d *simDropBootstrapTransport) Handshake(ctx context.Context, clientID string, req HandshakeRequest) (HandshakeResponse, error) {
	return d.inner.Handshake(ctx, clientID, req)
}

func (d *simDropBootstrapTransport) Bootstrap(ctx context.Context, clientID string, scope Scope, pageToken string, pageSize int) (BootstrapPage, error) {
	d.mu.Lock()
	d.calls++
	n := d.calls
	d.mu.Unlock()
	if n == d.dropAt {
		return BootstrapPage{}, simTransient("simulated bootstrap disconnect")
	}
	return d.inner.Bootstrap(ctx, clientID, scope, pageToken, pageSize)
}

func (d *simDropBootstrapTransport) Pull(ctx context.Context, clientID string, scope Scope, checkpoint string, limit, maxBytes int) (ChangeBatch, error) {
	return d.inner.Pull(ctx, clientID, scope, checkpoint, limit, maxBytes)
}

func (d *simDropBootstrapTransport) Push(ctx context.Context, clientID string, scope Scope, req PushRequest) (PushResult, error) {
	return d.inner.Push(ctx, clientID, scope, req)
}

func (d *simDropBootstrapTransport) Stream(ctx context.Context, clientID string, scope Scope, checkpoint string) (<-chan ChangeBatch, error) {
	return d.inner.Stream(ctx, clientID, scope, checkpoint)
}

func TestSyncSimChainedEditsAtomicGroupsLostPushRetriedOnce(t *testing.T) {
	ctx := context.Background()
	w := simTestWorld(t, 7, SyncServerConfig{})
	scope := Scope{ID: "scope1", Hash: "h1"}
	if err := w.Seed(ctx, "seed", scope, "shop.docs", "d1", simTestDoc(t, `{"_id":"d1","a":"0","b":"0","c":"0"}`)); err != nil {
		t.Fatal(err)
	}
	if err := w.Seed(ctx, "seed", scope, "shop.docs", "g3", simTestDoc(t, `{"_id":"g3","x":"0"}`)); err != nil {
		t.Fatal(err)
	}
	c1 := simTestClient(t, w, "c1", nil)
	simTestSync(t, c1)
	if _, ok := c1.LocalDoc("shop.docs", "d1"); !ok {
		t.Fatal("seed doc not pulled")
	}
	if _, v, _, _ := w.ServerDoc("shop.docs", "d1"); v != 1 {
		t.Fatalf("seed version = %d", v)
	}

	// Chained offline edits on one document: every op links prevOpID and keeps
	// the root baseVersion.
	if err := c1.Update("shop.docs", "d1", simTestDoc(t, `{"a":"1"}`)); err != nil {
		t.Fatal(err)
	}
	if err := c1.Update("shop.docs", "d1", simTestDoc(t, `{"b":"2"}`)); err != nil {
		t.Fatal(err)
	}
	if err := c1.Update("shop.docs", "d1", simTestDoc(t, `{"c":"3"}`)); err != nil {
		t.Fatal(err)
	}
	ops := c1.Outbox()
	if len(ops) != 3 {
		t.Fatalf("outbox len = %d", len(ops))
	}
	if ops[1].PrevOpID != ops[0].OpID || ops[2].PrevOpID != ops[1].OpID {
		t.Fatalf("chain links = %q -> %q -> %q", ops[0].OpID, ops[1].PrevOpID, ops[2].PrevOpID)
	}
	for i, op := range ops {
		if op.BaseVersion != "v1" {
			t.Fatalf("chain op %d base = %q want v1", i, op.BaseVersion)
		}
	}
	simTestSync(t, c1)
	doc := simTestServerDoc(t, w, "shop.docs", "d1")
	for k, want := range map[string]string{"a": "1", "b": "2", "c": "3"} {
		v, _ := codec.Get(doc, k)
		if v.Str != want {
			t.Fatalf("chained doc %s = %q want %q", k, v.Str, want)
		}
	}
	if len(c1.Outbox()) != 0 {
		t.Fatalf("chained outbox not trimmed: %+v", c1.Outbox())
	}

	// Atomic group success: both ops share TxnID in the server log.
	if err := c1.QueueGroup("tg-ok",
		SimOp{Op: OpInsert, Namespace: "shop.docs", ID: "g1", Doc: simTestDoc(t, `{"_id":"g1","v":"1"}`)},
		SimOp{Op: OpInsert, Namespace: "shop.docs", ID: "g2", Doc: simTestDoc(t, `{"_id":"g2","v":"2"}`)},
	); err != nil {
		t.Fatal(err)
	}
	simTestSync(t, c1)
	simTestServerDoc(t, w, "shop.docs", "g1")
	simTestServerDoc(t, w, "shop.docs", "g2")
	_, _ = c1.LocalDoc("shop.docs", "g1")
	w.Server.mu.Lock()
	groupLogs := 0
	for _, e := range w.Server.log {
		if e.TxnID == "tg-ok" && e.Namespace == "shop.docs" {
			groupLogs++
		}
	}
	w.Server.mu.Unlock()
	if groupLogs != 2 {
		t.Fatalf("atomic group log entries = %d want 2", groupLogs)
	}

	// Atomic group conflict + rebase as a unit: c2 updates g3 between c1's
	// pull and push, so the group conflicts on g3; the whole group rebases.
	c2 := simTestClient(t, w, "c2", nil)
	simTestSync(t, c2)
	hook := &simHookTransport{inner: w.Network.Transport("c1hook")}
	// Rebind c1's transport? Use a dedicated client c1b with hook transport.
	c1b := simTestClient(t, w, "c1b", func(cfg *SimClientConfig) {
		cfg.Transport = hook
	})
	simTestSync(t, c1b)
	if err := c1b.QueueGroup("tg-conflict",
		SimOp{Op: OpUpdate, Namespace: "shop.docs", ID: "g3", Fields: simTestDoc(t, `{"x":"client"}`)},
		SimOp{Op: OpInsert, Namespace: "shop.docs", ID: "g4", Doc: simTestDoc(t, `{"_id":"g4","v":"4"}`)},
	); err != nil {
		t.Fatal(err)
	}
	if err := c2.QueueGroup("", SimOp{Op: OpUpdate, Namespace: "shop.docs", ID: "g3", Fields: simTestDoc(t, `{"y":"other"}`)}); err != nil {
		t.Fatal(err)
	}
	hook.setHook(func() { simTestSync(t, c2) })
	simTestSync(t, c1b)
	g3 := simTestServerDoc(t, w, "shop.docs", "g3")
	if xv, _ := codec.Get(g3, "x"); xv.Str != "client" {
		t.Fatalf("group rebase x = %q", xv.Str)
	}
	if yv, _ := codec.Get(g3, "y"); yv.Str != "other" {
		t.Fatalf("group rebase y = %q", yv.Str)
	}
	simTestServerDoc(t, w, "shop.docs", "g4")
	if len(c1b.Outbox()) != 0 {
		t.Fatalf("group outbox not trimmed: %+v", c1b.Outbox())
	}
	stB := c1b.Status()
	if stB.Conflicts == 0 || stB.Rebased < 2 {
		t.Fatalf("group conflict status = %+v", stB)
	}

	// Lost push response: server applies once, client retries same opId and the
	// effect stays exactly once.
	c3 := simTestClient(t, w, "c3", nil)
	_, entriesBefore := w.ServerSeq()
	w.Network.InjectFault(SimFaultRule{ClientID: "c3", Op: "push", Action: SimLoseResponse, Count: 1})
	if err := c3.Insert("shop.docs", "lost1", simTestDoc(t, `{"_id":"lost1","v":"lost"}`)); err != nil {
		t.Fatal(err)
	}
	err := c3.RunOnce(ctx)
	if err == nil || !IsTransientSyncError(err) {
		t.Fatalf("lost response RunOnce err = %v", err)
	}
	if len(c3.Outbox()) != 1 || c3.Outbox()[0].State != OutboxPending {
		t.Fatalf("outbox after lost response = %+v", c3.Outbox())
	}
	_, entriesAfterLost := w.ServerSeq()
	if entriesAfterLost != entriesBefore+1 {
		t.Fatalf("server applied %d entries, want 1", entriesAfterLost-entriesBefore)
	}
	simTestSync(t, c3)
	_, v, _, ok := w.ServerDoc("shop.docs", "lost1")
	if !ok || v != 1 {
		t.Fatalf("lost1 server doc version = %d ok=%v", v, ok)
	}
	_, entriesAfterRetry := w.ServerSeq()
	if entriesAfterRetry != entriesAfterLost {
		t.Fatalf("retry re-applied op: log %d -> %d", entriesAfterLost, entriesAfterRetry)
	}
	if len(c3.Outbox()) != 0 {
		t.Fatalf("lost push outbox not trimmed: %+v", c3.Outbox())
	}
	if st := c3.Status(); st.PushedOps != 1 || st.Retries == 0 {
		t.Fatalf("lost push status = %+v", st)
	}
	if w.Network.Stats().LostResponses != 1 {
		t.Fatalf("lost responses stat = %d", w.Network.Stats().LostResponses)
	}
}

func TestSyncSimIdempotencyAfterLongOfflineAndBootstrapMidPageResume(t *testing.T) {
	ctx := context.Background()
	w := simTestWorld(t, 11, SyncServerConfig{})
	scope := Scope{ID: "scope1", Hash: "h1"}
	c1 := simTestClient(t, w, "c1", func(cfg *SimClientConfig) { cfg.Scope = scope })
	w.Network.InjectFault(SimFaultRule{ClientID: "c1", Op: "push", Action: SimLoseResponse, Count: 1})
	if err := c1.Insert("shop.docs", "off1", simTestDoc(t, `{"_id":"off1","v":"1"}`)); err != nil {
		t.Fatal(err)
	}
	if err := c1.RunOnce(ctx); err == nil || !IsTransientSyncError(err) {
		t.Fatalf("lost ack err = %v", err)
	}
	_, entriesAfterApply := w.ServerSeq()
	// Long offline period (20 days, inside the 30-day idempotency window).
	w.Clock.Advance(20 * 24 * 3600 * 1000)
	simTestSync(t, c1)
	_, v, _, ok := w.ServerDoc("shop.docs", "off1")
	if !ok || v != 1 {
		t.Fatalf("offline replay doc version = %d ok=%v", v, ok)
	}
	_, entriesAfterReplay := w.ServerSeq()
	if entriesAfterReplay != entriesAfterApply {
		t.Fatalf("long-offline replay applied twice: log %d -> %d", entriesAfterApply, entriesAfterReplay)
	}
	if len(c1.Outbox()) != 0 {
		t.Fatalf("outbox after long offline retry = %+v", c1.Outbox())
	}

	// Bootstrap mid-page resume across a simulated disconnect and client restart.
	w2 := simTestWorld(t, 12, SyncServerConfig{})
	bootScope := Scope{ID: "bootscope", Hash: "bh", Collections: map[string]ScopeCollection{"shop.boot": {}}}
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("b%d", i)
		if err := w2.Seed(ctx, "seed", bootScope, "shop.boot", id, simTestDoc(t, fmt.Sprintf(`{"_id":%q,"n":%d}`, id, i))); err != nil {
			t.Fatal(err)
		}
	}
	inner := w2.Network.Transport("cBoot")
	drop := &simDropBootstrapTransport{inner: inner, dropAt: 2}
	bootDir := t.TempDir()
	cb, err := w2.NewClient(SimClientConfig{ID: "cBoot", Scope: bootScope, StoreDir: bootDir, Transport: drop})
	if err != nil {
		t.Fatal(err)
	}
	if err := cb.Bootstrap(ctx, 2); err == nil || !IsTransientSyncError(err) {
		t.Fatalf("bootstrap mid-page disconnect err = %v", err)
	}
	if cb.LocalCacheSize() != 2 {
		t.Fatalf("local docs after failed page = %d, want 2", cb.LocalCacheSize())
	}
	if cb.bootstrapToken == "" {
		t.Fatal("bootstrap page token was not persisted")
	}
	// Restart the client from its persistent store and resume mid-page.
	cb2, err := cb.Restart()
	if err != nil {
		t.Fatalf("restart client: %v", err)
	}
	if err := cb2.Bootstrap(ctx, 2); err != nil {
		t.Fatalf("resume bootstrap: %v", err)
	}
	if cb2.LocalCacheSize() != 5 {
		t.Fatalf("local docs after resumed bootstrap = %d, want 5", cb2.LocalCacheSize())
	}
	if cb2.bootstrapToken != "" || cb2.Loop.Session.Checkpoint() == "" {
		t.Fatalf("bootstrap not completed: token=%q cp=%q", cb2.bootstrapToken, cb2.Loop.Session.Checkpoint())
	}
	drop.mu.Lock()
	bootCalls := drop.calls
	drop.mu.Unlock()
	// call 1 page1, call 2 dropped page2, call 3 page2, call 4 page3.
	if bootCalls != 4 {
		t.Fatalf("bootstrap transport calls = %d want 4 (resume must not restart from page 1)", bootCalls)
	}
	if len(cb2.LocalDocs("shop.boot")) != 5 {
		t.Fatalf("resumed local docs = %d", len(cb2.LocalDocs("shop.boot")))
	}
}

func TestSyncSimAuthzRestoreIncarnationAndPurgeResync(t *testing.T) {
	ctx := context.Background()
	w := simTestWorld(t, 21, SyncServerConfig{})
	scope := Scope{ID: "s1", Hash: "sh1", Collections: map[string]ScopeCollection{"shop.orders": {}}}
	for _, id := range []string{"o1", "o2"} {
		if err := w.Seed(ctx, "seed", scope, "shop.orders", id, simTestDoc(t, fmt.Sprintf(`{"_id":%q,"v":"seed"}`, id))); err != nil {
			t.Fatal(err)
		}
	}
	c1 := simTestClient(t, w, "c1", func(cfg *SimClientConfig) { cfg.Scope = scope })
	c1.Loop.BootstrapPageSize = 1
	simTestSync(t, c1)
	if c1.LocalCacheSize() != 2 {
		t.Fatalf("initial local docs = %d", c1.LocalCacheSize())
	}

	// Authorization change forces authz_changed resync + re-bootstrap.
	w.BumpAuthzEpoch()
	simTestSync(t, c1)
	if len(c1.ResyncReasons()) == 0 || c1.ResyncReasons()[len(c1.ResyncReasons())-1] != "authz_changed" {
		t.Fatalf("resync reasons after authz bump = %v", c1.ResyncReasons())
	}
	if c1.LocalCacheSize() != 2 {
		t.Fatalf("local docs after authz resync = %d", c1.LocalCacheSize())
	}
	if st := c1.Status(); st.Resyncs != 1 || st.ResyncReason != "authz_changed" {
		t.Fatalf("status after authz resync = %+v", st)
	}

	// Server restore/PITR bumps incarnation: client with newer checkpoint gets
	// server_restored and re-bootstraps to the restored snapshot.
	restorePoint := w.SaveRestorePoint()
	if err := w.Seed(ctx, "seed", scope, "shop.orders", "o3", simTestDoc(t, `{"_id":"o3","v":"later"}`)); err != nil {
		t.Fatal(err)
	}
	simTestSync(t, c1)
	if _, ok := c1.LocalDoc("shop.orders", "o3"); !ok {
		t.Fatal("o3 not pulled before restore")
	}
	if err := w.RestoreTo(restorePoint); err != nil {
		t.Fatalf("RestoreTo: %v", err)
	}
	simTestSync(t, c1)
	if _, ok := c1.LocalDoc("shop.orders", "o3"); ok {
		t.Fatal("o3 survived server restore resync")
	}
	if c1.LocalCacheSize() != 2 {
		t.Fatalf("local docs after restore resync = %d", c1.LocalCacheSize())
	}
	reasons := c1.ResyncReasons()
	if reasons[len(reasons)-1] != "server_restored" {
		t.Fatalf("resync reasons after restore = %v", reasons)
	}
	if st := c1.Status(); st.ResyncReason != "server_restored" || st.Resyncs != 2 {
		t.Fatalf("status after restore resync = %+v", st)
	}

	// Purge reaches an offline client on reconnect via scope_exit and removes
	// the cached copy.
	if err := w.Seed(ctx, "seed", scope, "shop.orders", "p1", simTestDoc(t, `{"_id":"p1","v":"purge-me"}`)); err != nil {
		t.Fatal(err)
	}
	cOffline := simTestClient(t, w, "cOffline", func(cfg *SimClientConfig) { cfg.Scope = scope })
	cOld := simTestClient(t, w, "cOld", func(cfg *SimClientConfig) { cfg.Scope = scope })
	simTestSync(t, cOffline)
	simTestSync(t, cOld)
	if _, ok := cOffline.LocalDoc("shop.orders", "p1"); !ok {
		t.Fatal("offline client did not cache p1")
	}
	oldCheckpoint := cOld.Loop.Session.Checkpoint()
	if oldCheckpoint == "" {
		t.Fatal("cOld missing checkpoint")
	}
	w.Network.Partition("cOffline", true)
	w.Network.Partition("cOld", true)
	if err := w.Purge("shop.orders", "p1"); err != nil {
		t.Fatalf("Purge: %v", err)
	}
	if _, deleted, _, ok := func() (core.Document, bool, uint64, bool) {
		d, v, del, ok := w.ServerDoc("shop.orders", "p1")
		return d, del, v, ok
	}(); !ok || !deleted {
		t.Fatal("purged doc still live on server")
	}
	// Reconnect the near client: it receives scope_exit and drops its cache.
	w.Network.Partition("cOffline", false)
	simTestSync(t, cOffline)
	if _, ok := cOffline.LocalDoc("shop.orders", "p1"); ok {
		t.Fatal("purged doc still cached on offline client after reconnect")
	}
	if cOffline.LocalCacheSize() != 2 {
		t.Fatalf("cOffline local docs after purge = %d", cOffline.LocalCacheSize())
	}
	if st := cOffline.Status(); st.Resyncs != 0 {
		t.Fatalf("online purge reconnect should not resync: %+v", st)
	}

	// Client offline past the tombstone/purge retention window gets
	// tombstone_gap resync and the bootstrap snapshot does not resurrect p1.
	w.Clock.Advance(31 * 24 * 3600 * 1000)
	if err := w.Seed(ctx, "seed", scope, "shop.orders", "n1", simTestDoc(t, `{"_id":"n1","v":"new"}`)); err != nil {
		t.Fatal(err)
	}
	w.Network.Partition("cOld", false)
	simTestSync(t, cOld)
	if _, ok := cOld.LocalDoc("shop.orders", "p1"); ok {
		t.Fatal("purged doc resurrected on long-offline client")
	}
	if _, ok := cOld.LocalDoc("shop.orders", "n1"); !ok {
		t.Fatal("new doc missing after tombstone_gap bootstrap")
	}
	reasonsOld := cOld.ResyncReasons()
	if len(reasonsOld) == 0 || reasonsOld[len(reasonsOld)-1] != "tombstone_gap" {
		t.Fatalf("long-offline resync reasons = %v", reasonsOld)
	}
	if cOld.LocalCacheSize() != 3 {
		t.Fatalf("cOld local docs after tombstone_gap = %d want 3", cOld.LocalCacheSize())
	}
	_ = oldCheckpoint
}

func TestSyncSimLocalEncryptionRemoteWipeAndDeviceRevoked(t *testing.T) {
	ctx := context.Background()
	w := simTestWorld(t, 31, SyncServerConfig{})
	scope := Scope{ID: "s1", Hash: "sh1"}
	if err := w.Seed(ctx, "seed", scope, "shop.docs", "s1", simTestDoc(t, `{"_id":"s1","private":"s1-secret-value"}`)); err != nil {
		t.Fatal(err)
	}
	cipher, err := NewSimAESCipher([]byte("local-at-rest-key"))
	if err != nil {
		t.Fatal(err)
	}
	storeDir := t.TempDir()
	c1 := simTestClient(t, w, "c1", func(cfg *SimClientConfig) {
		cfg.Scope = scope
		cfg.StoreDir = storeDir
		cfg.Cipher = cipher
	})
	simTestSync(t, c1)
	if err := c1.Insert("shop.docs", "local1", simTestDoc(t, `{"_id":"local1","private":"plaintext-local-secret"}`)); err != nil {
		t.Fatal(err)
	}
	// Nothing secret may appear in plaintext in the local store.
	entries, err := os.ReadDir(storeDir)
	if err != nil || len(entries) < 2 {
		t.Fatalf("client store entries = %v err=%v", entries, err)
	}
	for _, e := range entries {
		raw, rerr := os.ReadFile(filepath.Join(storeDir, e.Name()))
		if rerr != nil {
			t.Fatal(rerr)
		}
		for _, secret := range []string{"s1-secret-value", "plaintext-local-secret", "local1"} {
			if strings.Contains(string(raw), secret) {
				t.Fatalf("local store file %s leaked plaintext %q", e.Name(), secret)
			}
		}
	}

	// Restart with the same key restores local cache + encrypted outbox.
	restarted, err := c1.Restart()
	if err != nil {
		t.Fatalf("Restart with key: %v", err)
	}
	if _, ok := restarted.LocalDoc("shop.docs", "s1"); !ok {
		t.Fatal("restarted client lost cached doc")
	}
	if len(restarted.Outbox()) != 1 {
		t.Fatalf("restarted outbox = %+v", restarted.Outbox())
	}
	// Wrong key cannot read the local store.
	if _, err := w.NewClient(SimClientConfig{ID: "wrong", Scope: scope, StoreDir: storeDir, Cipher: mustCipher(t, "wrong-key")}); err == nil {
		t.Fatal("wrong client key opened encrypted store")
	} else if !core.IsKind(err, core.KindValidation) {
		t.Fatalf("wrong key error kind = %v", err)
	}
	if err := restarted.Sync(ctx); err != nil {
		t.Fatalf("restarted sync: %v", err)
	}
	simTestServerDoc(t, w, "shop.docs", "local1")

	// Device revocation: client gets device_revoked and wipes local cache +
	// outbox; further sync attempts stay rejected and the store files are gone.
	w.RevokeDevice("c1")
	if err := restarted.Sync(ctx); err == nil {
		t.Fatal("revoked device sync succeeded")
	} else {
		var se *SyncError
		if !errors.As(err, &se) || se.Code != ErrDeviceRevoked {
			t.Fatalf("revoked device err = %v", err)
		}
	}
	if !restarted.Wiped() {
		t.Fatal("client not marked wiped after device_revoked")
	}
	if restarted.LocalCacheSize() != 0 || len(restarted.Outbox()) != 0 {
		t.Fatalf("local data not cleared after wipe: docs=%d outbox=%d", restarted.LocalCacheSize(), len(restarted.Outbox()))
	}
	if entries, _ := os.ReadDir(storeDir); len(entries) != 0 {
		t.Fatalf("store files remain after wipe: %v", entries)
	}
	if err := restarted.RunOnce(ctx); err == nil {
		t.Fatal("wiped client accepted further sync")
	}
}

func mustCipher(t *testing.T, key string) OutboxCipher {
	t.Helper()
	c, err := NewSimAESCipher([]byte(key))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestSyncSimShardedScopeStrictOrderAtomicCrossShardGroups(t *testing.T) {
	ctx := context.Background()
	w := simTestWorld(t, 51, SyncServerConfig{})
	docJSON := func(t *testing.T, id, val string) []byte {
		t.Helper()
		doc := core.Document{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: id}},
			{Key: "v", Value: core.Value{Kind: core.KindString, Str: val}}}
		raw, err := codec.ToExtendedJSON(doc)
		if err != nil {
			t.Fatal(err)
		}
		return []byte(raw)
	}
	ct := func(wall uint64, inc uint32) txn.ClusterTime { return txn.ClusterTime{Time: wall, Inc: inc} }
	feeds := []SimShardFeed{
		{ShardID: "s1", Entries: []shard.SyncEntry{
			SimShardEntry("s1", 1, ct(100, 0), 0, "", SimShardChange{Namespace: "shop.d", ID: "a1", Op: OpInsert, Version: "v1", Doc: docJSON(t, "a1", "1")}),
			SimShardEntry("s1", 2, ct(110, 2), 0, "tx-cross", SimShardChange{Namespace: "shop.d", ID: "a2", Op: OpInsert, Version: "v1", Doc: docJSON(t, "a2", "2")}),
			SimShardEntry("s1", 3, ct(120, 0), 0, "", SimShardChange{Namespace: "shop.d", ID: "a3", Op: OpInsert, Version: "v1", Doc: docJSON(t, "a3", "3")}),
		}},
		{ShardID: "s2", Entries: []shard.SyncEntry{
			SimShardEntry("s2", 1, ct(105, 0), 0, "", SimShardChange{Namespace: "shop.d", ID: "b1", Op: OpInsert, Version: "v1", Doc: docJSON(t, "b1", "1")}),
			SimShardEntry("s2", 2, ct(110, 2), 1, "tx-cross", SimShardChange{Namespace: "shop.d", ID: "b2", Op: OpInsert, Version: "v1", Doc: docJSON(t, "b2", "2")}),
			SimShardEntry("s2", 2, ct(110, 2), 1, "tx-cross", SimShardChange{Namespace: "shop.d", ID: "b2", Op: OpInsert, Version: "v1", Doc: docJSON(t, "b2", "2")}), // duplicate delivery
			SimShardEntry("s2", 3, ct(115, 0), 0, "", SimShardChange{Namespace: "shop.d", ID: "b3", Op: OpInsert, Version: "v1", Doc: docJSON(t, "b3", "3")}),
		}},
		{ShardID: "s3", Entries: []shard.SyncEntry{
			SimShardEntry("s3", 1, ct(110, 2), 2, "tx-cross", SimShardChange{Namespace: "shop.d", ID: "c1", Op: OpInsert, Version: "v1", Doc: docJSON(t, "c1", "1")}),
			SimShardEntry("s3", 2, ct(125, 0), 0, "", SimShardChange{Namespace: "shop.d", ID: "c2", Op: OpInsert, Version: "v1", Doc: docJSON(t, "c2", "2")}),
		}},
	}
	tr := NewSimShardedTransport(feeds)
	scope := Scope{ID: "sharded-scope", Hash: "shh"}
	client, err := NewSimTransportClient(SimClientConfig{ID: "sharded", Scope: scope, StoreDir: t.TempDir()}, tr, w.Clock)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Sync(ctx); err != nil {
		t.Fatalf("sharded sync: %v", err)
	}

	// Oracle: expected global order by CompareSyncEntries, dedup by (shard,seq).
	var expected []string
	seen := map[string]bool{}
	var all []shard.SyncEntry
	for _, f := range feeds {
		for _, e := range f.Entries {
			key := fmt.Sprintf("%s:%d", e.ShardID, e.Seq)
			if seen[key] {
				continue
			}
			seen[key] = true
			all = append(all, e)
		}
	}
	sortEntries := func(a, b shard.SyncEntry) bool { return shard.CompareSyncEntries(a, b) < 0 }
	// small insertion sort to avoid importing sort in this file's helpers
	for i := 1; i < len(all); i++ {
		for j := i; j > 0 && sortEntries(all[j], all[j-1]); j-- {
			all[j], all[j-1] = all[j-1], all[j]
		}
	}
	for _, e := range all {
		var ch SimShardChange
		if err := json.Unmarshal(e.Data, &ch); err != nil {
			t.Fatal(err)
		}
		expected = append(expected, ch.ID)
	}
	changes := tr.Changes()
	if len(changes) != len(expected) {
		t.Fatalf("sharded changes = %d want %d", len(changes), len(expected))
	}
	var prevSeq uint64
	for i, ch := range changes {
		seq, err := strconv.ParseUint(ch.Seq, 10, 64)
		if err != nil {
			t.Fatalf("change seq %q invalid: %v", ch.Seq, err)
		}
		if seq <= prevSeq {
			t.Fatalf("per-scope seq not strictly increasing: %d after %d", seq, prevSeq)
		}
		prevSeq = seq
		if ch.ID != expected[i] {
			t.Fatalf("order mismatch at %d: got %s want %s", i, ch.ID, expected[i])
		}
	}
	// Cross-shard transaction changes share TxnID and are delivered contiguously.
	txnIdx := []int{}
	for i, ch := range changes {
		if ch.TxnID == "tx-cross" {
			txnIdx = append(txnIdx, i)
		}
	}
	if len(txnIdx) != 3 {
		t.Fatalf("tx-cross entries = %d", len(txnIdx))
	}
	for i := 1; i < len(txnIdx); i++ {
		if txnIdx[i] != txnIdx[i-1]+1 {
			t.Fatalf("cross-shard txn entries not contiguous: %v", txnIdx)
		}
	}
	// Local cache contains every emitted document.
	for _, id := range []string{"a1", "a2", "a3", "b1", "b2", "b3", "c1", "c2"} {
		if _, ok := client.LocalDoc("shop.d", id); !ok {
			t.Fatalf("client local cache missing %s", id)
		}
	}

	// Incremental pull resumes from the persisted checkpoint and continues the
	// strictly increasing sequence without re-emitting old changes.
	oldLast := prevSeq
	feeds[2].Entries = append(feeds[2].Entries, SimShardEntry("s3", 3, ct(130, 0), 0, "", SimShardChange{Namespace: "shop.d", ID: "c3", Op: OpInsert, Version: "v1", Doc: docJSON(t, "c3", "3")}))
	tr.SetFeeds(feeds)
	restarted, err := client.Restart()
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.Sync(ctx); err != nil {
		t.Fatalf("incremental sharded sync: %v", err)
	}
	allChanges := tr.Changes()
	if len(allChanges) != len(changes)+1 {
		t.Fatalf("incremental changes = %d want %d", len(allChanges), len(changes)+1)
	}
	newCh := allChanges[len(allChanges)-1]
	newSeq, _ := strconv.ParseUint(newCh.Seq, 10, 64)
	if newSeq != oldLast+1 || newCh.ID != "c3" {
		t.Fatalf("incremental change = %+v seq=%d want %d", newCh, newSeq, oldLast+1)
	}
	if _, ok := restarted.LocalDoc("shop.d", "c3"); !ok {
		t.Fatal("incremental doc c3 not cached")
	}

	// Atomic group apply: a failing member rolls back the whole group.
	before, _ := restarted.LocalDoc("shop.d", "a1")
	batch := ChangeBatch{
		Changes: []Change{
			{Seq: "100", Op: OpUpdate, Namespace: "shop.d", ID: "a1", Version: "v2", TxnID: "tx-bad", Doc: docJSON(t, "a1", "changed")},
			{Seq: "101", Op: OpUpdate, Namespace: "shop.d", ID: "a2", Version: "v2", TxnID: "tx-bad", Doc: []byte("{not-json")},
		},
		Checkpoint: restarted.Loop.Session.Checkpoint(),
	}
	if err := restarted.applyChanges(batch); err == nil {
		t.Fatal("invalid atomic group accepted")
	}
	after, _ := restarted.LocalDoc("shop.d", "a1")
	if !simTestDocEqual(before, after) {
		t.Fatalf("atomic group partially applied: before=%v after=%v", before, after)
	}

	// Tombstone gap (compaction advanced past checkpoint) forces resync.
	cpBefore := restarted.Loop.Session.Checkpoint()
	compacted := []SimShardFeed{
		{ShardID: "s1", RetainedFrom: 50, Entries: feeds[0].Entries},
		{ShardID: "s2", RetainedFrom: 50, Entries: feeds[1].Entries},
		{ShardID: "s3", RetainedFrom: 50, Entries: feeds[2].Entries},
	}
	tr.SetFeeds(compacted)
	res, err := tr.Pull(ctx, "sharded", scope, cpBefore, 1000, 1<<20)
	if err != nil {
		t.Fatalf("compacted pull: %v", err)
	}
	if !res.ResyncRequired || res.ResyncReason != "tombstone_gap" {
		t.Fatalf("compacted pull = %+v", res)
	}
}

func TestSyncSimTwoClientsConvergeFaultScheduleAndConflict(t *testing.T) {
	ctx := context.Background()
	for _, seed := range []int64{91, 92} {
		w, err := NewSimWorld(SimWorldConfig{
			Seed: seed,
			Faults: SimFaults{
				Seed:             seed,
				DropRate:         0.08,
				LoseResponseRate: 0.08,
				DuplicateRate:    0.15,
				ReorderRate:      0.4,
				MaxLatencyMS:     3,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		scope := Scope{ID: "scope1", Hash: "h1"}
		if err := w.Seed(ctx, "seed", scope, "shop.docs", "shared", simTestDoc(t, `{"_id":"shared","a":"0","b":"0"}`)); err != nil {
			t.Fatal(err)
		}
		cA := simTestClient(t, w, "cA", func(cfg *SimClientConfig) { cfg.Scope = scope })
		cB := simTestClient(t, w, "cB", func(cfg *SimClientConfig) { cfg.Scope = scope })
		simTestSync(t, cA)
		simTestSync(t, cB)

		w.Network.PartitionAll(true)
		if err := cA.Update("shop.docs", "shared", simTestDoc(t, `{"a":"fromA"}`)); err != nil {
			t.Fatal(err)
		}
		if err := cA.Insert("shop.docs", "a-doc", simTestDoc(t, `{"_id":"a-doc","v":"a"}`)); err != nil {
			t.Fatal(err)
		}
		if err := cA.Update("shop.docs", "a-doc", simTestDoc(t, `{"n":"1"}`)); err != nil {
			t.Fatal(err)
		}
		if err := cB.Update("shop.docs", "shared", simTestDoc(t, `{"b":"fromB"}`)); err != nil {
			t.Fatal(err)
		}
		if err := cB.Insert("shop.docs", "b-doc", simTestDoc(t, `{"_id":"b-doc","v":"b"}`)); err != nil {
			t.Fatal(err)
		}
		if err := cB.Update("shop.docs", "b-doc", simTestDoc(t, `{"n":"2"}`)); err != nil {
			t.Fatal(err)
		}
		w.Network.PartitionAll(false)
		if err := w.SyncAll(ctx, 120); err != nil {
			t.Fatalf("seed %d SyncAll: %v", seed, err)
		}
		shared := simTestServerDoc(t, w, "shop.docs", "shared")
		if av, _ := codec.Get(shared, "a"); av.Str != "fromA" {
			t.Fatalf("seed %d shared.a = %q", seed, av.Str)
		}
		if bv, _ := codec.Get(shared, "b"); bv.Str != "fromB" {
			t.Fatalf("seed %d shared.b = %q", seed, bv.Str)
		}
		for _, id := range []string{"shared", "a-doc", "b-doc"} {
			sdoc := simTestServerDoc(t, w, "shop.docs", id)
			for _, c := range []*SimClient{cA, cB} {
				ldoc, ok := c.LocalDoc("shop.docs", id)
				if !ok {
					t.Fatalf("seed %d client %s missing local %s", seed, c.ID, id)
				}
				if !simTestDocEqual(sdoc, ldoc) {
					t.Fatalf("seed %d client %s local doc %s = %v want %v", seed, c.ID, id, ldoc, sdoc)
				}
			}
			if len(cA.Outbox()) != 0 || len(cB.Outbox()) != 0 {
				t.Fatalf("seed %d outboxes not empty A=%d B=%d", seed, len(cA.Outbox()), len(cB.Outbox()))
			}
		}
		if w.Network.Stats().Reordered == 0 || w.Network.Stats().Duplicated == 0 {
			t.Logf("seed %d network stats = %+v", seed, w.Network.Stats())
		}
	}

	// Forced conflict between two clients produces an explicit conflict outcome
	// (reject + rebase) with zero data loss.
	w2 := simTestWorld(t, 93, SyncServerConfig{})
	scope := Scope{ID: "scope1", Hash: "h1"}
	if err := w2.Seed(ctx, "seed", scope, "shop.docs", "doc", simTestDoc(t, `{"_id":"doc","a":"0","b":"0"}`)); err != nil {
		t.Fatal(err)
	}
	hook := &simHookTransport{inner: w2.Network.Transport("cRebase")}
	cRebase := simTestClient(t, w2, "cRebase", func(cfg *SimClientConfig) { cfg.Scope = scope; cfg.Transport = hook })
	cOther := simTestClient(t, w2, "cOther", func(cfg *SimClientConfig) { cfg.Scope = scope })
	simTestSync(t, cRebase)
	simTestSync(t, cOther)
	if err := cRebase.Update("shop.docs", "doc", simTestDoc(t, `{"a":"ra"}`)); err != nil {
		t.Fatal(err)
	}
	if err := cOther.Update("shop.docs", "doc", simTestDoc(t, `{"b":"rb"}`)); err != nil {
		t.Fatal(err)
	}
	hook.setHook(func() { simTestSync(t, cOther) })
	simTestSync(t, cRebase)
	if st := cRebase.Status(); st.Conflicts == 0 || st.Rebased == 0 {
		t.Fatalf("forced conflict not explicit/rebuilt: %+v", st)
	}
	simTestSync(t, cOther)
	simTestSync(t, cRebase)
	doc := simTestServerDoc(t, w2, "shop.docs", "doc")
	for k, want := range map[string]string{"a": "ra", "b": "rb"} {
		v, _ := codec.Get(doc, k)
		if v.Str != want {
			t.Fatalf("conflict doc %s = %q want %q", k, v.Str, want)
		}
	}
	for _, c := range []*SimClient{cRebase, cOther} {
		ldoc, _ := c.LocalDoc("shop.docs", "doc")
		if !simTestDocEqual(doc, ldoc) {
			t.Fatalf("client %s did not converge after conflict: %v want %v", c.ID, ldoc, doc)
		}
	}
}

func TestSyncSimUniqueConflictAndCRDTConvergence(t *testing.T) {
	ctx := context.Background()
	// Unique constraint conflict: server rejects with duplicate_key, client
	// surfaces OutboxConflict and keeps the pending op (no silent loss).
	w := simTestWorld(t, 61, SyncServerConfig{
		UniqueConstraints: map[string][]UniqueConstraint{
			"shop.orders": {{Name: "email_unique", Fields: []string{"email"}}},
		},
	})
	scope := Scope{ID: "scope1", Hash: "h1"}
	if err := w.Seed(ctx, "seed", scope, "shop.orders", "u1", simTestDoc(t, `{"_id":"u1","email":"x@example.com"}`)); err != nil {
		t.Fatal(err)
	}
	cu := simTestClient(t, w, "cu", func(cfg *SimClientConfig) { cfg.Scope = scope })
	simTestSync(t, cu)
	if err := cu.Insert("shop.orders", "u2", simTestDoc(t, `{"_id":"u2","email":"x@example.com"}`)); err != nil {
		t.Fatal(err)
	}
	err := cu.Sync(ctx)
	if err == nil {
		t.Fatal("unique conflict not surfaced")
	}
	var se *SyncError
	if !errors.As(err, &se) || se.Code != ErrConflict {
		t.Fatalf("unique conflict error = %v", err)
	}
	ob := cu.Outbox()
	if len(ob) != 1 || ob[0].State != OutboxConflict {
		t.Fatalf("unique conflict outbox = %+v", ob)
	}
	if _, _, _, ok := w.ServerDoc("shop.orders", "u2"); ok {
		t.Fatal("duplicate unique insert was applied")
	}
	audit := w.Server.ConflictAudit()
	sawDup := false
	for _, rec := range audit {
		if rec.Type == "duplicate_key" && rec.ClientID == "cu" {
			sawDup = true
		}
	}
	if !sawDup {
		t.Fatalf("duplicate_key not in conflict audit: %+v", audit)
	}

	// CRDT convergence: concurrent PN-counter replacements converge to the
	// merged counter value (sum of both increments).
	wc := simTestWorld(t, 62, SyncServerConfig{
		ConflictPolicy: ConflictCRDT,
		CRDTSchema:     CRDTSchema{"counter": CRDTPNCounter},
	})
	counter := PNCounter{}
	counter.Increment(1)
	counterVal, err := EncodeCRDTField(counter)
	if err != nil {
		t.Fatal(err)
	}
	baseDoc := core.Document{
		{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "c1"}},
		{Key: "counter", Value: counterVal},
	}
	if err := wc.Seed(ctx, "seed", scope, "shop.crdt", "c1", baseDoc); err != nil {
		t.Fatal(err)
	}
	cA := simTestClient(t, wc, "cA", func(cfg *SimClientConfig) { cfg.Scope = scope })
	cB := simTestClient(t, wc, "cB", func(cfg *SimClientConfig) { cfg.Scope = scope })
	simTestSync(t, cA)
	simTestSync(t, cB)
	makeCounterDoc := func(node uint64) core.Document {
		pn := PNCounter{}
		pn.Increment(node)
		val, eerr := EncodeCRDTField(pn)
		if eerr != nil {
			t.Fatal(eerr)
		}
		return core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindString, Str: "c1"}},
			{Key: "counter", Value: val},
		}
	}
	if err := cA.QueueGroup("", SimOp{Op: OpReplace, Namespace: "shop.crdt", ID: "c1", Doc: makeCounterDoc(1)}); err != nil {
		t.Fatal(err)
	}
	if err := cB.QueueGroup("", SimOp{Op: OpReplace, Namespace: "shop.crdt", ID: "c1", Doc: makeCounterDoc(2)}); err != nil {
		t.Fatal(err)
	}
	// Apply A's replace after B's pull but before B's push so B conflicts and
	// the server merges via the CRDT policy.
	hook := &simHookTransport{inner: wc.Network.Transport("cB")}
	// cB was created with network transport; swap its transport and Loop session.
	cB.Transport = hook
	cB.Loop.Session.Transport = hook
	hook.setHook(func() { simTestSync(t, cA) })
	simTestSync(t, cB)
	// Both observe the merged document after pulling the final log entries.
	simTestSync(t, cA)
	simTestSync(t, cB)
	serverDoc := simTestServerDoc(t, wc, "shop.crdt", "c1")
	counterValue := func(doc core.Document) int64 {
		v, ok := codec.Get(doc, "counter")
		if !ok || v.Kind != core.KindBinary {
			t.Fatalf("counter field missing/not binary: %+v", v)
		}
		var pn PNCounter
		if err := pn.UnmarshalBinary(v.Bytes); err != nil {
			t.Fatalf("decode PN counter: %v", err)
		}
		return pn.Value()
	}
	if got := counterValue(serverDoc); got != 2 {
		// base seed node1=1 merged with branch A (node1=1 max) and branch B
		// (node2=1) = node1:1 + node2:1 = 2
		t.Fatalf("server CRDT counter = %d want 2", got)
	}
	for _, c := range []*SimClient{cA, cB} {
		ldoc, ok := c.LocalDoc("shop.crdt", "c1")
		if !ok {
			t.Fatalf("client %s missing merged doc", c.ID)
		}
		if got := counterValue(ldoc); got != 2 {
			t.Fatalf("client %s CRDT counter = %d want 2", c.ID, got)
		}
	}
}

func TestSyncSimulationTargetsReported(t *testing.T) {
	w := simTestWorld(t, 101, SyncServerConfig{})
	c := simTestClient(t, w, "perf-client", func(cfg *SimClientConfig) {
		cfg.Scope = Scope{ID: "scope1", Hash: "h1", Collections: map[string]ScopeCollection{"shop.perf": {}}}
	})
	report, err := MeasureSyncTargets(context.Background(), w, c)
	if err != nil {
		t.Fatalf("MeasureSyncTargets: %v", err)
	}
	targets := DefaultSyncTargets()
	if report.Targets != targets || len(report.Results) == 0 || len(report.Notes) == 0 {
		t.Fatalf("target report incomplete: %+v", report)
	}
	wantMetrics := map[string]bool{
		"pull_1000_changes_p95_ms": true, "push_256_ops_p95_ms": true, "bootstrap_docs_per_sec": true,
	}
	for _, res := range report.Results {
		if wantMetrics[res.Metric] {
			delete(wantMetrics, res.Metric)
			t.Logf("%s: observed=%s target=%s within=%v note=%s", res.Metric, res.Observed, res.Target, res.Within, res.Note)
		} else {
			t.Logf("%s: observed=%s target=%s within=%v note=%s", res.Metric, res.Observed, res.Target, res.Within, res.Note)
		}
	}
	if len(wantMetrics) != 0 {
		t.Fatalf("missing target metrics: %v", wantMetrics)
	}
	for _, note := range report.Notes {
		t.Logf("note: %s", note)
	}
	// The generated report carries the BENCHMARKS §2.1 numbers for evidence.
	if report.Targets.Pull1000P95MS != 300 || report.Targets.Push256P95MS != 400 || report.Targets.BootstrapDocsPerSec != 2000 {
		t.Fatalf("target constants drift: %+v", report.Targets)
	}
}
