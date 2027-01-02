package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/backup"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/edge"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/observe"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/protocol"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/txn"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

// NodeMode is the server's cluster role.
type NodeMode uint8

const (
	ModeStandalone NodeMode = iota
	ModeReplicaSet
	ModeShard
	ModeRouter
)

// Node is a running mkdocumentd daemon.
type Node struct {
	Mode             NodeMode
	Config           core.Config
	Options          Options
	Disk             *storage.DiskEngine
	Catalog          *doc.Catalog
	WAL              *wal.WAL
	Users            *security.UserStore
	Audit            *security.AuditLog
	AuthState        security.BootstrapState
	Runtime          *Runtime
	Listeners        []*protocol.Listener
	Warnings         []string
	MemoryLimitBytes int64
	StartedAt        time.Time
	// Replica is non-nil in mode replset (M8-08).
	Replica *ReplicaWiring
	// Shard is non-nil in mode shard (M9-06).
	Shard *ShardNodeWiring
	// Router is non-nil in mode router (M9-06).
	Router *RouterWiring
	// Purges is the admin purge/revocation service (M11-09).
	Purges *PurgeService
	// Metrics is the node's Prometheus/OTel-compatible metrics registry; it is
	// wired into storage, WAL, query execution and the command runtime (M12-09).
	Metrics *observe.MetricsRegistry
	// Sync is the server-side offline sync service (M11-07/M11-08).
	Sync *edge.SyncServer
	// Scopes stores per-client sync scope definitions (M11-06).
	Scopes *edge.ScopeEngine
	// Devices stores per-device sync credentials used by the HTTP authenticator.
	Devices *DeviceRegistry
	// SyncHTTP is the /sync/v1 HTTP/SSE server (M11-08).
	SyncHTTP *SyncHTTPServer

	oplogHook     doc.OplogHook
	lock          *dataDirLock
	reloader      *security.CertReloader
	service       *docService
	tlsConfig     *tls.Config
	syncLn        net.Listener
	ctx           context.Context
	cancel        context.CancelFunc
	workersCtx    context.Context
	workersCancel context.CancelFunc
	workersWG     sync.WaitGroup
	acceptWG      sync.WaitGroup
	acceptErr     chan error
	warnMu        sync.Mutex

	walGroup *walCommitGroup
	walErr   error
	lastLSN  atomic.Uint64
	// ddlMu serializes catalog DDL (which opens its own short-lived WAL handle)
	// against server WAL appends and reopen.
	ddlMu sync.RWMutex
	// writeBarrier excludes write commands during periodic checkpoints so the
	// checkpoint LSN never advances past an applied mutation.
	writeBarrier sync.RWMutex

	shutdownOnce sync.Once
	shutdownErr  error
	stoppedCh    chan struct{}
}

// StartNode validates options, acquires the data-dir flock, opens storage with
// WAL recovery, starts background workers and listeners, and returns the
// running node. Call Shutdown to drain, checkpoint and release the lock.
func StartNode(opts Options) (*Node, error) {
	if !opts.validated {
		if err := opts.Validate(); err != nil {
			return nil, err
		}
	}
	if opts.Mode != ModeStandalone && opts.Mode != ModeReplicaSet &&
		opts.Mode != ModeShard && opts.Mode != ModeRouter {
		return nil, core.Newf(core.KindUnsupported, "unknown server mode %q", opts.Mode)
	}
	cfg := opts.Config
	dataDir := cfg.DataDir
	if strings.TrimSpace(dataDir) == "" {
		return nil, core.Newf(core.KindValidation, "data_dir must not be empty")
	}
	cfg.DataDir = dataDir
	lock, err := acquireDataDirLock(dataDir)
	if err != nil {
		return nil, err
	}
	n := &Node{
		Mode:      opts.Mode,
		Config:    cfg,
		Options:   opts,
		lock:      lock,
		StartedAt: time.Now(),
		stoppedCh: make(chan struct{}),
	}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	success := false
	defer func() {
		if !success {
			_ = n.abortStart()
		}
	}()

	// Credential store + secure-default policy evaluation (docs/SECURITY.md §1).
	users, err := security.OpenUserStore(filepath.Join(dataDir, "users.json"))
	if err != nil {
		return nil, err
	}
	n.Users = users
	loopback := AllLoopback(cfg.Listen)
	tlsEnabled := opts.TLSCert != "" && opts.TLSKey != ""
	policy := security.BootstrapPolicy{
		Loopback:            loopback,
		TLSEnabled:          tlsEnabled,
		AuthDisabled:        opts.AuthMode == AuthDisabled,
		InsecureAllowRemote: opts.InsecureAllowRemote,
	}
	authBoot, err := security.NewAuthBootstrap(users, policy)
	if err != nil {
		return nil, err
	}
	state := authBoot.State()
	authRequired := state.AuthRequired
	switch opts.AuthMode {
	case AuthRequired:
		authRequired = true
	case AuthDisabled:
		authRequired = false
	}
	n.AuthState = state
	if state.InsecureOverride {
		n.addWarning("non-loopback listener started without auth+TLS via --insecure-allow-remote")
	}

	// TLS config with hot-reload support.
	if tlsEnabled {
		tlsCfg, reloader, terr := security.BuildServerConfigWithReloader(security.TLSConfig{
			CertPath:          opts.TLSCert,
			KeyPath:           opts.TLSKey,
			ClientCAPath:      opts.TLSCA,
			RequireClientCert: opts.TLSRequireClientCert,
		})
		if terr != nil {
			return nil, terr
		}
		n.tlsConfig = tlsCfg
		n.reloader = reloader
	}

	// Tamper-evident audit log; insecure override is recorded on every start.
	audit, err := security.NewAuditLog(security.AuditConfig{Path: filepath.Join(dataDir, "audit.log")})
	if err != nil {
		return nil, err
	}
	n.Audit = audit
	if state.InsecureOverride {
		if err := audit.EmitConfig("mkdocumentd", "", "startup", "listener", "insecure_remote_allowed", map[string]any{
			"mode":   opts.Mode.String(),
			"listen": cfg.Listen,
		}); err != nil {
			return nil, err
		}
	}

	// Memory limit: ~85% of the cgroup/container cap, else MemoryBudgetBytes +
	// overhead, so GC keeps heap under the container limit before budgets trip.
	cgroupLimit := ReadCgroupMemoryLimit()
	memLimit := ComputeGOMEMLIMIT(cgroupLimit, cfg.MemoryBudgetBytes)
	n.MemoryLimitBytes = memLimit
	if memLimit > 0 && os.Getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(memLimit)
	}

	// Open catalog (DDL crash reconcile) then DiskEngine (WAL recovery first).
	metrics := observe.NewMetricsRegistry()
	n.Metrics = metrics
	catalog, err := doc.OpenCatalog(dataDir)
	if err != nil {
		return nil, err
	}
	n.Catalog = catalog
	disk, err := storage.OpenDiskEngineWithOptions(cfg, storage.DiskEngineOptions{
		Metrics: metrics,
		WALRecovery: storage.WALRecoveryFunc(func(engine *storage.DiskEngine) error {
			_, rerr := restoreWAL(engine, catalog, dataDir)
			return rerr
		}),
	})
	if err != nil {
		return nil, err
	}
	if cfg.Durability == core.DurabilityFast || cfg.Durability == core.DurabilityEphemeral {
		disk.SetFastDurability(true)
	}
	n.Disk = disk
	w, err := wal.Open(dataDir, wal.Options{SegmentBytes: cfg.WALSegmentBytes, Metrics: metrics})
	if err != nil {
		return nil, err
	}
	n.WAL = w
	n.walGroup = newWalCommitGroup(w, isFastDurability(cfg.Durability), cfg.Durability == core.DurabilityStrict)
	n.lastLSN.Store(uint64(max(disk.LastCheckpoint(), w.LastLSN())))

	// Document engine behind the protocol seam.
	n.service = newDocService(n)
	var engine protocol.Engine = n.service
	var replica *ReplicaWiring
	if opts.Mode == ModeReplicaSet {
		replica, err = newReplicaWiring(n, opts)
		if err != nil {
			return nil, err
		}
		n.Replica = replica
		engine = replica.Engine()
	}
	if opts.Mode == ModeShard {
		shardWiring, serr := newShardNodeWiring(n, opts)
		if serr != nil {
			return nil, serr
		}
		n.Shard = shardWiring
		engine = shardWiring.Engine()
	}
	if opts.Mode == ModeRouter {
		routerWiring, rerr := newRouterWiring(n, opts)
		if rerr != nil {
			return nil, rerr
		}
		n.Router = routerWiring
		engine = routerWiring.Engine()
	}
	if err := n.initSyncServices(); err != nil {
		return nil, err
	}
	purgeService, err := NewPurgeService(PurgeServiceConfig{
		Config:  n.Config,
		DataDir: dataDir,
		Disk:    n.Disk,
		Catalog: n.Catalog,
		Audit:   n.Audit,
		Sync:    n.Sync,
		Store:   n.Users,
		Devices: n.Devices,
		Node:    n,
	})
	if err != nil {
		return nil, err
	}
	n.Purges = purgeService
	rtCfg := RuntimeConfig{
		Workers:        opts.Workers,
		MaxConnections: cfg.MaxConnections,
		CommandPool: CommandPoolConfig{
			MaxActive: opts.CommandPoolSize,
			MaxWait:   opts.CommandPoolTimeout,
		},
		ShardCount: 1,
		Metrics:    metrics,
	}
	rt := NewRuntime(rtCfg)
	rt.Engine = engine
	helloCfg := &protocol.HelloConfig{
		Version:           "8.0.0-mkdocument",
		GitVersion:        "mkdocument",
		MaxBsonObjectSize: cfg.DocMaxBytes,
	}
	if replica != nil {
		helloCfg.Dynamic = replica.HelloDynamic()
	}
	rt.Mongo = protocol.MongoConfig{
		Auth: &protocol.AuthConfig{
			Required: authRequired,
			Lookup:   scramLookup(users),
		},
		Hello: helloCfg,
	}
	if err := rt.Start(); err != nil {
		return nil, err
	}
	n.Runtime = rt

	// Listeners (loopback default; TLS when configured).
	for _, addr := range cfg.Listen {
		ln, lerr := protocol.Listen(protocol.ListenerConfig{
			Bind:           addr,
			Workers:        opts.Workers,
			MaxConnections: cfg.MaxConnections,
			TLS:            tlsEnabled,
			TLSConfig:      n.tlsConfig,
		})
		if lerr != nil {
			return nil, lerr
		}
		n.Listeners = append(n.Listeners, ln)
	}
	n.acceptErr = make(chan error, len(n.Listeners)+2)
	for _, ln := range n.Listeners {
		n.acceptWG.Add(1)
		go func(l *protocol.Listener) {
			defer n.acceptWG.Done()
			if aerr := n.Runtime.ServeListener(n.ctx, l); aerr != nil {
				select {
				case n.acceptErr <- aerr:
				default:
				}
			}
		}(ln)
		n.logf("mkdocumentd: waiting for connections on %s", ln.Addr())
	}
	if err := n.listenSyncHTTP(); err != nil {
		return nil, err
	}

	workerCtx, workerCancel := context.WithCancel(n.ctx)
	n.workersCancel = workerCancel
	n.workersCtx = workerCtx
	n.startWALCheckpointWorker(workerCtx)
	if cfg.BackgroundMaintenance {
		n.startBackgroundWorkers(workerCtx)
	}
	success = true
	return n, nil
}

// Bootstrap wires and starts a node and blocks until graceful shutdown. It is
// kept for callers that start a node directly with a core.Config.
func Bootstrap(mode NodeMode, cfg core.Config) error {
	opts := DefaultOptions()
	opts.Config = cfg
	opts.Mode = mode
	n, err := StartNode(opts)
	if err != nil {
		return err
	}
	<-n.stoppedCh
	return n.ShutdownError()
}

// ShutdownError returns the combined error from the last Shutdown.
func (n *Node) ShutdownError() error { return n.shutdownErr }

func (n *Node) logf(format string, args ...any) {
	log.Printf(format, args...)
}

func (n *Node) addWarning(msg string) {
	n.warnMu.Lock()
	n.Warnings = append(n.Warnings, msg)
	n.warnMu.Unlock()
	log.Printf("mkdocumentd: WARNING: %s", msg)
}

func scramLookup(users *security.UserStore) protocol.SCRAMLookup {
	return func(username, source string) (protocol.SCRAMCredential, bool, error) {
		if source == "" {
			source = "admin"
		}
		cred, ok, err := users.GetSCRAM(username, source)
		if err != nil || !ok {
			return protocol.SCRAMCredential{}, ok, err
		}
		return protocol.SCRAMCredential{
			Salt:       append([]byte(nil), cred.Salt...),
			Iterations: cred.Iterations,
			StoredKey:  append([]byte(nil), cred.StoredKey...),
			ServerKey:  append([]byte(nil), cred.ServerKey...),
		}, true, nil
	}
}

// Addrs returns the bound listener addresses.
func (n *Node) Addrs() []net.Addr {
	out := make([]net.Addr, 0, len(n.Listeners))
	for _, ln := range n.Listeners {
		if a := ln.Addr(); a != nil {
			out = append(out, a)
		}
	}
	return out
}

// Addr returns the first bound listener address.
func (n *Node) Addr() net.Addr {
	if len(n.Listeners) == 0 {
		return nil
	}
	return n.Listeners[0].Addr()
}

// SyncAddr returns the bound /sync/v1 HTTP listener address.
func (n *Node) SyncAddr() net.Addr {
	if n == nil || n.syncLn == nil {
		return nil
	}
	return n.syncLn.Addr()
}

func closeSyncListener(ln net.Listener) error {
	if ln == nil {
		return nil
	}
	err := ln.Close()
	if err == nil || errors.Is(err, net.ErrClosed) {
		return nil
	}
	if strings.Contains(err.Error(), "use of closed network connection") {
		return nil
	}
	return err
}

const (
	syncScopeDB            = "local"
	syncScopeCollection    = core.SystemCollScope
	syncStateFileName      = "sync-state.json"
	deviceRegistryFileName = "devices.json"
)

func (n *Node) initSyncServices() error {
	devices, err := NewDeviceRegistry(filepath.Join(n.Config.DataDir, deviceRegistryFileName))
	if err != nil {
		return err
	}
	n.Devices = devices

	scopeHandle, err := n.openSyncScopeStore()
	if err != nil {
		return err
	}
	scopes, err := edge.OpenScopeEngine(n.ctx, scopeHandle, nil)
	if err != nil {
		return err
	}
	n.Scopes = scopes

	syncCfg := n.Config.Sync
	clusterID := strings.TrimSpace(n.Options.ClusterID)
	if clusterID == "" {
		clusterID = "mkdocument-cluster"
	}
	incarnation := backup.ReadIncarnation(n.Config.DataDir)
	// Keep a dedicated sync authz epoch. Catalog DDL bumps GlobalEpoch and
	// must not force every client to resync with authz_changed.
	authzEpoch := uint64(1)
	limits := edge.HandshakeResponse{
		ProtocolVersion:            SyncProtocolVersion,
		MinSupportedClientProtocol: 1,
		ClusterID:                  clusterID,
		Incarnation:                incarnation,
		AuthzEpoch:                 authzEpoch,
		MaxPushOps:                 syncCfg.MaxPushOps,
		MaxPushBytes:               syncCfg.MaxPushBytes,
		MaxPullChanges:             syncCfg.MaxPullChanges,
		MaxPullBytes:               syncCfg.MaxPullBytes,
		MaxScopesPerClient:         syncCfg.MaxScopesPerClient,
		MaxTxnGroupOps:             syncCfg.MaxTxnGroupOps,
		TombstoneRetentionSecs:     syncCfg.TombstoneRetentionSecs,
		OplogRetentionSecs:         syncCfg.OplogRetentionSecs,
		IdempotencyRetentionSecs:   syncCfg.IdempotencyRetentionSecs,
	}
	syncServer, err := edge.NewSyncServer(edge.SyncServerConfig{
		ClusterID:        clusterID,
		Incarnation:      incarnation,
		AuthzEpoch:       authzEpoch,
		ProtocolVersion:  SyncProtocolVersion,
		Limits:           limits,
		Scopes:           scopes,
		Retention:        SyncRetentionFromConfig(syncCfg),
		MaxPullBytes:     syncCfg.MaxPullBytes,
		MaxPullChanges:   syncCfg.MaxPullChanges,
		MaxBootstrapDocs: syncCfg.MaxPullChanges,
		StatePath:        filepath.Join(n.Config.DataDir, syncStateFileName),
	})
	if err != nil {
		return err
	}
	if syncServer.Incarnation() < incarnation {
		syncServer.SetIncarnation(incarnation)
	}
	n.Sync = syncServer

	maxBody := int64(syncCfg.MaxPushBytes)
	if n.Config.DocMaxBytes > 0 && int64(n.Config.DocMaxBytes) > maxBody {
		maxBody = int64(n.Config.DocMaxBytes)
	}
	if maxBody < 8<<20 {
		maxBody = 8 << 20
	}
	httpSrv, err := NewSyncHTTPServer(SyncHTTPServerConfig{
		Server:                       syncServer,
		Scopes:                       scopes,
		Auth:                         NewBearerSyncAuthenticator(devices.LookupToken),
		Audit:                        n.Audit,
		Metrics:                      n.Metrics,
		RateLimit:                    &security.RateLimit{OpsPerSec: 200, Burst: 400, BytesPerSec: 8 << 20, BytesBurst: 16 << 20},
		MaxBodyBytes:                 maxBody,
		MaxTotalStreams:              n.Config.MaxConnections,
		ConflictSiblingRetentionSecs: syncCfg.ConflictSiblingRetentionSecs,
		AllowInsecureNonLoopback:     n.Options.InsecureAllowRemote,
	})
	if err != nil {
		return err
	}
	n.SyncHTTP = httpSrv
	return nil
}

func (n *Node) openSyncScopeStore() (*doc.CollectionHandle, error) {
	opts := doc.DefaultCollectionOptions(syncScopeCollection)
	opts.HotMaxBytes = n.Config.HotMaxBytes
	opts.DocMaxBytes = n.Config.DocMaxBytes
	opts.Durability = n.Config.Durability
	opts.AllowWarmTier = true
	if _, err := n.Catalog.GetCollection(syncScopeDB, syncScopeCollection); err != nil {
		if !core.IsKind(err, core.KindNotFound) {
			return nil, err
		}
		if err := n.runCatalogDDL(func() error {
			_, cerr := n.Catalog.CreateSystemCollection(syncScopeDB, syncScopeCollection, opts)
			return cerr
		}); err != nil {
			return nil, err
		}
	}
	qualified := syncScopeDB + "." + syncScopeCollection
	if err := n.Disk.AttachCollection(qualified); err != nil {
		return nil, err
	}
	entry, err := n.Catalog.GetCollection(syncScopeDB, syncScopeCollection)
	if err != nil {
		return nil, err
	}
	handle := doc.NewCollectionHandle(qualified, n.Disk, doc.Hooks{})
	if n.service != nil && entry != nil {
		collectionID := entry.ID
		handle.Commit = func(change doc.DocumentChange, data []byte) error {
			return n.service.appendWAL(context.Background(), collectionID, change, data)
		}
	}
	return handle, nil
}

func (n *Node) listenSyncHTTP() error {
	if n.SyncHTTP == nil {
		return core.Newf(core.KindInternal, "sync HTTP server is not initialized")
	}
	if len(n.Config.Listen) == 0 {
		return core.Newf(core.KindValidation, "listen list must not be empty")
	}
	bind, err := DeriveSyncListenAddr(n.Config.Listen[0])
	if err != nil {
		return err
	}
	ln, err := ListenSyncHTTP(bind)
	if err != nil {
		return err
	}
	n.syncLn = ln
	n.acceptWG.Add(1)
	go func() {
		defer n.acceptWG.Done()
		if aerr := n.Runtime.ServeHTTP(n.ctx, ln, n.SyncHTTP.Handler(), n.tlsConfig); aerr != nil {
			select {
			case n.acceptErr <- aerr:
			default:
			}
		}
	}()
	scheme := "http"
	if n.tlsConfig != nil {
		scheme = "https"
	}
	n.logf("mkdocumentd: sync HTTP (%s) waiting for connections on %s", scheme, ln.Addr())
	return nil
}

// Engine returns the protocol engine (runtime admission + doc service).
func (n *Node) Engine() protocol.Engine { return n.Runtime }

// Execute encodes a command document and runs it through the runtime.
func (n *Node) Execute(ctx context.Context, db, cmd string, args core.Document) (core.Document, error) {
	raw, err := encodeBSONDoc(args)
	if err != nil {
		return nil, err
	}
	reply, err := n.Runtime.RunCommand(ctx, nil, db, cmd, protocol.WireDoc(raw))
	if err != nil {
		return nil, err
	}
	return decodeBSONDoc(reply)
}

// Reload reloads TLS certificates (SIGHUP).
func (n *Node) Reload() error {
	if n.reloader == nil {
		return nil
	}
	return n.reloader.Reload()
}

// Wait blocks until Shutdown completes.
func (n *Node) Wait() { <-n.stoppedCh }

// AcceptErrors returns errors from listener accept loops.
func (n *Node) AcceptErrors() <-chan error { return n.acceptErr }

func isFastDurability(level core.DurabilityLevel) bool {
	return level == core.DurabilityFast || level == core.DurabilityEphemeral
}

// openWALHandlesLocked opens the node WAL and its group committer. The caller
// must hold ddlMu.
func (n *Node) openWALHandlesLocked() error {
	w, err := wal.Open(n.Config.DataDir, wal.Options{SegmentBytes: n.Config.WALSegmentBytes, Metrics: n.Metrics})
	if err != nil {
		n.walErr = err
		return err
	}
	n.WAL = w
	n.walGroup = newWalCommitGroup(w, isFastDurability(n.Config.Durability), n.Config.Durability == core.DurabilityStrict)
	if lsn := w.LastLSN(); uint64(lsn) > n.lastLSN.Load() {
		n.lastLSN.Store(uint64(lsn))
	}
	return nil
}

// closeWALHandlesLocked drains the group committer and closes the WAL. The
// caller must hold ddlMu.
func (n *Node) closeWALHandlesLocked() error {
	var errs []error
	if n.walGroup != nil {
		errs = append(errs, n.walGroup.close())
		n.walGroup = nil
	}
	if n.WAL != nil {
		errs = append(errs, n.WAL.Close())
		n.WAL = nil
	}
	return errors.Join(errs...)
}

// runCatalogDDL performs a catalog mutation that appends a DDL record through
// its own short-lived WAL handle, then reopens the node WAL at the new tail.
// The node WAL is closed first so no data append can race the DDL writer.
func (n *Node) runCatalogDDL(fn func() error) error {
	n.ddlMu.Lock()
	defer n.ddlMu.Unlock()
	closeErr := n.closeWALHandlesLocked()
	ddlErr := fn()
	openErr := n.openWALHandlesLocked()
	return errors.Join(closeErr, ddlErr, openErr)
}

// reopenWAL reloads the node WAL after an out-of-band writer (catalog DDL
// append) has advanced the shared segment files, so this handle resumes at the
// current segment tail instead of overwriting the DDL frame.
func (n *Node) reopenWAL() error {
	n.ddlMu.Lock()
	defer n.ddlMu.Unlock()
	closeErr := n.closeWALHandlesLocked()
	openErr := n.openWALHandlesLocked()
	return errors.Join(closeErr, openErr)
}

func (n *Node) abortStart() error {
	var errs []error
	if n.cancel != nil {
		n.cancel()
	}
	if n.workersCancel != nil {
		n.workersCancel()
		n.workersWG.Wait()
		n.workersCancel = nil
	}
	for _, ln := range n.Listeners {
		errs = append(errs, ln.Close())
	}
	if err := closeSyncListener(n.syncLn); err != nil {
		errs = append(errs, err)
	}
	if n.Runtime != nil {
		errs = append(errs, n.Runtime.Shutdown(context.Background()))
	}
	if n.Replica != nil {
		errs = append(errs, n.Replica.Close(context.Background()))
	}
	if n.Shard != nil {
		errs = append(errs, n.Shard.Close(context.Background()))
	}
	if n.Router != nil {
		errs = append(errs, n.Router.Close())
	}
	if n.Purges != nil {
		errs = append(errs, n.Purges.Close())
	}
	if n.service != nil {
		errs = append(errs, n.service.Close())
	}
	n.ddlMu.Lock()
	errs = append(errs, n.closeWALHandlesLocked())
	n.ddlMu.Unlock()
	if n.Disk != nil {
		errs = append(errs, n.Disk.Close())
	}
	if n.Audit != nil {
		errs = append(errs, n.Audit.Close())
	}
	if n.lock != nil {
		errs = append(errs, n.lock.Release())
	}
	return errors.Join(errs...)
}

// Shutdown stops accepting, drains in-flight requests and workers, checkpoints
// storage, closes the WAL/disk/audit log and releases the data-dir lock.
func (n *Node) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	n.shutdownOnce.Do(func() {
		var errs []error
		if n.cancel != nil {
			n.cancel()
		}
		if n.workersCancel != nil {
			n.workersCancel()
			n.workersWG.Wait()
		}
		for _, ln := range n.Listeners {
			if err := ln.Shutdown(ctx); err != nil {
				errs = append(errs, err)
			}
		}
		if err := closeSyncListener(n.syncLn); err != nil {
			errs = append(errs, err)
		}
		done := make(chan struct{})
		go func() {
			n.acceptWG.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-ctx.Done():
			errs = append(errs, ctx.Err())
		}
		// Graceful replica stepdown: relinquish Raft leadership before storage and
		// transport close so remaining voters fail over promptly.
		if n.Replica != nil {
			if err := n.Replica.Close(ctx); err != nil {
				errs = append(errs, err)
			}
		}
		if n.Shard != nil {
			if err := n.Shard.Close(ctx); err != nil {
				errs = append(errs, err)
			}
		}
		if n.Router != nil {
			if err := n.Router.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if n.Purges != nil {
			if err := n.Purges.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if n.Runtime != nil {
			if err := n.Runtime.Shutdown(ctx); err != nil {
				errs = append(errs, err)
			}
		}
		if n.service != nil {
			if err := n.service.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		// Graceful checkpoint: flush storage through the last committed LSN
		// and drop sealed WAL segments before closing the WAL so recovery
		// starts from a clean checkpoint.
		n.runCheckpointOnce()
		n.ddlMu.Lock()
		if err := n.closeWALHandlesLocked(); err != nil {
			errs = append(errs, err)
		}
		n.ddlMu.Unlock()
		if n.Disk != nil {
			if err := n.Disk.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if n.Audit != nil {
			if err := n.Audit.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if n.lock != nil {
			if err := n.lock.Release(); err != nil {
				errs = append(errs, err)
			}
		}
		n.shutdownErr = errors.Join(errs...)
		close(n.stoppedCh)
	})
	return n.shutdownErr
}

// --- GOMEMLIMIT computation (task M5-13) ---

const (
	gomemlimitPercent          = 85
	minFallbackOverheadBytes   = int64(64 << 20)
	cgroupV1UnlimitedThreshold = int64(1) << 62
)

// ComputeGOMEMLIMIT returns the Go runtime memory limit (GOMEMLIMIT) in bytes.
// Prefer ~85% of the cgroup/container memory limit; when no cgroup limit is
// detectable fall back to MemoryBudgetBytes + overhead (max(64 MiB, budget/4)).
// Returns 0 when neither is available (leave runtime default).
func ComputeGOMEMLIMIT(cgroupMemoryLimit, budgetBytes int64) int64 {
	if cgroupMemoryLimit > 0 {
		q := cgroupMemoryLimit / 100
		r := cgroupMemoryLimit % 100
		return q*gomemlimitPercent + r*gomemlimitPercent/100
	}
	if budgetBytes > 0 {
		overhead := budgetBytes / 4
		if overhead < minFallbackOverheadBytes {
			overhead = minFallbackOverheadBytes
		}
		if budgetBytes > math.MaxInt64-overhead {
			return math.MaxInt64
		}
		return budgetBytes + overhead
	}
	return 0
}

func readLimitFile(path string) (int64, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	text := strings.TrimSpace(string(data))
	if text == "" {
		return 0, false
	}
	if text == "max" {
		return 0, true
	}
	n, err := parseInt64(text)
	if err != nil {
		return 0, false
	}
	if n <= 0 || n > cgroupV1UnlimitedThreshold {
		return 0, true
	}
	return n, true
}

func parseInt64(s string) (int64, error) {
	var n int64
	var err error
	for _, r := range s {
		if r < '0' || r > '9' {
			return 0, fmt.Errorf("invalid integer %q", s)
		}
		if n > (math.MaxInt64-int64(r-'0'))/10 {
			return 0, fmt.Errorf("integer overflow %q", s)
		}
		n = n*10 + int64(r-'0')
	}
	if s == "" {
		return 0, fmt.Errorf("empty integer")
	}
	return n, err
}

// ReadCgroupMemoryLimitFrom reads a cgroup v2 (memory.max) or v1
// (memory/memory.limit_in_bytes) limit under root. Returns 0 for unlimited or
// when no limit file exists.
func ReadCgroupMemoryLimitFrom(root string) int64 {
	if lim, ok := readLimitFile(filepath.Join(root, "memory.max")); ok {
		return lim
	}
	if lim, ok := readLimitFile(filepath.Join(root, "memory", "memory.limit_in_bytes")); ok {
		return lim
	}
	return 0
}

// ReadCgroupMemoryLimit discovers the process cgroup memory limit from v2/v1
// filesystem paths. Returns 0 when unlimited or undetectable.
func ReadCgroupMemoryLimit() int64 {
	if data, err := os.ReadFile("/proc/self/cgroup"); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			parts := strings.Split(strings.TrimSpace(line), ":")
			if len(parts) == 3 && parts[0] == "0" {
				rel := strings.TrimPrefix(parts[2], "/")
				if rel != "" {
					if lim, ok := readLimitFile(filepath.Join("/sys/fs/cgroup", rel, "memory.max")); ok {
						return lim
					}
				}
			}
		}
	}
	if lim, ok := readLimitFile("/sys/fs/cgroup/memory.max"); ok {
		return lim
	}
	if lim, ok := readLimitFile("/sys/fs/cgroup/memory/memory.limit_in_bytes"); ok {
		return lim
	}
	return 0
}

// --- background workers (checkpoint, GC, vacuum/compaction, TTL, tiering) ---

type checkpointStorageAdapter struct {
	disk *storage.DiskEngine
}

func (a checkpointStorageAdapter) FlushUpTo(lsn core.LSN) error {
	return a.disk.FlushUpTo(lsn)
}

func (a checkpointStorageAdapter) LastCheckpoint() wal.Checkpoint {
	return wal.Checkpoint{LSN: a.disk.LastCheckpoint()}
}

// startWALCheckpointWorker runs periodic checkpoints in every durability mode
// (including fast) so restarts do not replay a large WAL.
func (n *Node) startWALCheckpointWorker(ctx context.Context) {
	n.workersWG.Add(1)
	go func() {
		defer n.workersWG.Done()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		last := time.Now()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				walSize := int64(0)
				n.ddlMu.RLock()
				if n.WAL != nil {
					walSize = n.WAL.SizeBytes()
				}
				n.ddlMu.RUnlock()
				if now.Sub(last) >= 30*time.Second || walSize >= 64*1024*1024 {
					n.runCheckpointOnce()
					last = time.Now()
				}
			}
		}
	}()
}

func (n *Node) startBackgroundWorkers(ctx context.Context) {

	// MVCC snapshot registry GC sweeper.
	snaps := txn.NewSnapshotRegistry()
	n.workersWG.Add(1)
	go func() {
		defer n.workersWG.Done()
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				snaps.Sweep()
			}
		}
	}()

	// Vacuum/compaction worker (warm block reclamation).
	n.workersWG.Add(1)
	go func() {
		defer n.workersWG.Done()
		ticker := time.NewTicker(45 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if names, err := n.Disk.ListCollections(); err == nil {
					for _, name := range names {
						_, _ = n.Disk.CompactWarm(name)
					}
				}
			}
		}
	}()

	// TTL sweeper across collections with TTL indexes.
	n.workersWG.Add(1)
	go func() {
		defer n.workersWG.Done()
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_, _ = n.service.ttlSweepOnce(ctx, time.Now().UnixMilli())
			}
		}
	}()

	// Tiering lifecycle worker.
	heat := storage.NewHeatTracker(60)
	n.workersWG.Add(1)
	go func() {
		defer n.workersWG.Done()
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				names, err := n.Disk.ListCollections()
				if err != nil {
					continue
				}
				for _, name := range names {
					job := &storage.TieringJob{
						Policy:     storage.DefaultTierPolicy(),
						Collection: name,
						Store:      n.Disk,
						Heat:       heat,
						BatchSize:  64,
					}
					_ = job.RunBatch()
				}
			}
		}
	}()
}

func (n *Node) runCheckpointOnce() {
	n.writeBarrier.Lock()
	if n.WAL == nil || n.Disk == nil {
		n.writeBarrier.Unlock()
		return
	}
	n.ddlMu.RLock()
	w := n.WAL
	if err := w.Sync(); err != nil {
		n.ddlMu.RUnlock()
		n.writeBarrier.Unlock()
		log.Printf("mkdocumentd: checkpoint wal sync failed: %v", err)
		return
	}
	target := w.LastLSN()
	if last := core.LSN(n.lastLSN.Load()); last > target {
		target = last
	}
	n.writeBarrier.Unlock()
	defer n.ddlMu.RUnlock()
	if target <= 0 {
		return
	}
	// Storage flushing may proceed while new writes continue; every mutation
	// with LSN <= target was fully applied before the barrier was released.
	if n.WAL != w {
		return // DDL reopened the WAL while we waited; next tick will checkpoint
	}
	adapter := checkpointStorageAdapter{disk: n.Disk}
	coord := wal.NewCoordinator(wal.DefaultCheckpointConfig(), adapter, w)
	if _, err := coord.RunOnce(adapter, target); err != nil {
		log.Printf("mkdocumentd: checkpoint failed: %v", err)
	}
}
