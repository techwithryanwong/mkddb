package shard

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/txn"
)

const (
	defaultRouterRetries     = 5
	defaultRouterBackoff     = 2 * time.Millisecond
	defaultRouterMaxBackoff  = 40 * time.Millisecond
	defaultRouterWatchPeriod = 50 * time.Millisecond
	defaultRouterCursorTTL   = 10 * time.Minute
	defaultRouterBatchSize   = 101
)

// RouteKind describes whether a request was pruned to specific shards.
type RouteKind string

const (
	RouteTargeted RouteKind = "targeted"
	RouteScatter  RouteKind = "scatter"
)

// WriteError is one per-document or per-shard write failure merged by the router.
type WriteError struct {
	Index int
	Code  string
	Msg   string
}

// ChangeEvent is one sharded change-stream event.
type ChangeEvent struct {
	ClusterTime txn.ClusterTime
	ShardID     core.ShardID
	Seq         uint64
	OpIndex     uint32
	TxnID       string
	Namespace   string
	Operation   string
	Document    core.Document
}

// ShardOp is a command forwarded to one shard.
type ShardOp struct {
	Command   string
	Namespace string
	Filter    core.Document
	Documents []core.Document
	Update    core.Document
	Upsert    bool
	Multi     bool
	Sort      core.Document
	Skip      int64
	Limit     int64
	Pipeline  []core.Document
	CursorID  int64
	BatchSize int
	TxnID     core.TxnID
	Version   uint64
	Epoch     uint64
}

// ShardResult is one shard's reply.
type ShardResult struct {
	Documents   []core.Document
	N           int64
	NModified   int64
	Upserted    int64
	CursorID    int64
	WriteErrors []WriteError
	Events      []ChangeEvent
}

// ChangeCursor yields ordered change events from one shard.
type ChangeCursor interface {
	Next(ctx context.Context) (ChangeEvent, error)
	Close() error
}

// ShardTransport is the router-to-shard RPC seam. Tests inject a fake cluster.
type ShardTransport interface {
	Execute(ctx context.Context, shard core.ShardID, op ShardOp) (ShardResult, error)
	Prepare(ctx context.Context, shard core.ShardID, id core.TxnID) (txn.Vote, error)
	CommitTxn(ctx context.Context, shard core.ShardID, id core.TxnID) error
	AbortTxn(ctx context.Context, shard core.ShardID, id core.TxnID) error
	CloseCursor(ctx context.Context, shard core.ShardID, cursorID int64) error
	Watch(ctx context.Context, shard core.ShardID, namespace string, after txn.ClusterTime) (ChangeCursor, error)
}

// RouterExplain is the shard-routing section of an explain reply.
type RouterExplain struct {
	Namespace string
	Kind      RouteKind
	Shards    []core.ShardID
	Version   uint64
	Epoch     uint64
	ShardKey  ShardKeySpec
}

// RouterRequest is a client command routed by the mongos-like Router.
type RouterRequest struct {
	Namespace string
	Command   string
	Filter    core.Document
	Documents []core.Document
	Updates   []RouterUpdate
	Deletes   []RouterDelete
	Sort      core.Document
	Skip      int64
	Limit     int64
	Pipeline  []core.Document
	CursorID  int64
	BatchSize int
	TxnID     core.TxnID
}

// RouterUpdate is one update statement.
type RouterUpdate struct {
	Filter core.Document
	Update core.Document
	Upsert bool
	Multi  bool
}

// RouterDelete is one delete statement.
type RouterDelete struct {
	Filter core.Document
	Limit  int64
}

// RouterReply is the merged client reply.
type RouterReply struct {
	OK          bool
	N           int64
	NModified   int64
	Upserted    int64
	Documents   []core.Document
	CursorID    int64
	TxnID       core.TxnID
	WriteErrors []WriteError
	Explain     *RouterExplain
	Kind        RouteKind
	Shards      []core.ShardID
}

// RouterOptions configures a Router.
type RouterOptions struct {
	Config      ConfigStore
	Transport   ShardTransport
	Coordinator *txn.Coordinator
	MaxRetries  int
	Backoff     time.Duration
	WatchPeriod time.Duration
	CursorTTL   time.Duration
	Now         func() time.Time
}

// Router is the client-facing sharded-cluster entry point (mongos-like).
//
// It caches config metadata, watches version/epoch, extracts shard keys, prunes
// shards, scatter-gathers when needed, merges replies/cursors/aggregates, runs
// cross-shard 2PC from an anchor shard, retries StaleConfig/ChunkNotFound, and
// merges per-shard change streams by cluster time.
type Router struct {
	store       ConfigStore
	transport   ShardTransport
	coordinator *txn.Coordinator
	maxRetries  int
	backoff     time.Duration
	watchPeriod time.Duration
	cursorTTL   time.Duration
	now         func() time.Time

	mu       sync.RWMutex
	cfg      ClusterConfig
	hasMeta  bool
	cursors  map[int64]*routerCursor
	txns     map[core.TxnID]*routerTxn
	nextCur  atomic.Int64
	nextTxn  atomic.Uint64
	watchers atomic.Int64

	watchCancel context.CancelFunc
	watchWG     sync.WaitGroup
	closed      atomic.Bool
}

type shardCursorState struct {
	shard     core.ShardID
	cursorID  int64
	buf       []core.Document
	pos       int
	exhausted bool
}

type routerCursor struct {
	id        int64
	namespace string
	shards    []core.ShardID
	subs      map[core.ShardID]int64
	streams   []*shardCursorState
	sortDoc   core.Document
	skipLeft  int64
	limitLeft int64
	limited   bool
	peeked    *core.Document
	batchSize int
	txnID     core.TxnID
	version   uint64
	epoch     uint64
	created   time.Time
	mu        sync.Mutex
}

type routerTxn struct {
	id           core.TxnID
	anchor       core.ShardID
	participants map[core.ShardID]struct{}
	started      bool
}

type memoryPrepareLog struct {
	mu        sync.Mutex
	prepares  map[core.TxnID][]string
	decisions map[core.TxnID]bool
}

func newMemoryPrepareLog() *memoryPrepareLog {
	return &memoryPrepareLog{
		prepares:  map[core.TxnID][]string{},
		decisions: map[core.TxnID]bool{},
	}
}

func (l *memoryPrepareLog) ProposePrepare(id core.TxnID, ids []string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if old, ok := l.prepares[id]; ok {
		if len(old) != len(ids) {
			return core.Newf(core.KindConflict, "changed 2PC participants")
		}
		for i := range old {
			if old[i] != ids[i] {
				return core.Newf(core.KindConflict, "changed 2PC participants")
			}
		}
		return nil
	}
	l.prepares[id] = append([]string(nil), ids...)
	return nil
}

func (l *memoryPrepareLog) PreparedTransactions() ([]txn.PreparedTransaction, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]txn.PreparedTransaction, 0, len(l.prepares))
	for id, participants := range l.prepares {
		out = append(out, txn.PreparedTransaction{ID: id, Participants: append([]string(nil), participants...)})
	}
	return out, nil
}

func (l *memoryPrepareLog) ProposeDecision(id core.TxnID, commit bool) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if previous, ok := l.decisions[id]; ok && previous != commit {
		return core.Newf(core.KindConflict, "conflicting 2PC decision")
	}
	l.decisions[id] = commit
	return nil
}

func (l *memoryPrepareLog) LookupDecision(id core.TxnID) (bool, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	commit, ok := l.decisions[id]
	return ok, commit, nil
}

// NewRouter constructs a sharded router over a config store and shard transport.
func NewRouter(opts RouterOptions) (*Router, error) {
	if opts.Config == nil {
		return nil, core.Newf(core.KindValidation, "router requires a config store")
	}
	if opts.Transport == nil {
		return nil, core.Newf(core.KindValidation, "router requires a shard transport")
	}
	r := &Router{
		store:       opts.Config,
		transport:   opts.Transport,
		coordinator: opts.Coordinator,
		maxRetries:  opts.MaxRetries,
		backoff:     opts.Backoff,
		watchPeriod: opts.WatchPeriod,
		cursorTTL:   opts.CursorTTL,
		now:         opts.Now,
		cursors:     map[int64]*routerCursor{},
		txns:        map[core.TxnID]*routerTxn{},
	}
	if r.maxRetries <= 0 {
		r.maxRetries = defaultRouterRetries
	}
	if r.backoff <= 0 {
		r.backoff = defaultRouterBackoff
	}
	if r.watchPeriod <= 0 {
		r.watchPeriod = defaultRouterWatchPeriod
	}
	if r.cursorTTL <= 0 {
		r.cursorTTL = defaultRouterCursorTTL
	}
	if r.now == nil {
		r.now = time.Now
	}
	if r.coordinator == nil {
		r.coordinator = &txn.Coordinator{Log: newMemoryPrepareLog()}
	}
	r.nextCur.Store(0)
	r.nextTxn.Store(0)
	return r, nil
}

// Start launches the metadata epoch watcher.
func (r *Router) Start(ctx context.Context) {
	if r == nil || r.closed.Load() {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	watchCtx, cancel := context.WithCancel(ctx)
	r.mu.Lock()
	if r.watchCancel != nil {
		r.mu.Unlock()
		cancel()
		return
	}
	r.watchCancel = cancel
	r.mu.Unlock()
	r.watchWG.Add(1)
	go r.watchLoop(watchCtx)
}

func (r *Router) watchLoop(ctx context.Context) {
	defer r.watchWG.Done()
	ticker := time.NewTicker(r.watchPeriod)
	defer ticker.Stop()
	_ = r.Refresh(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = r.Refresh(ctx)
			r.expireCursors(ctx)
		}
	}
}

// Close stops the watcher and releases open cursors.
func (r *Router) Close() error {
	if r == nil {
		return nil
	}
	if !r.closed.CompareAndSwap(false, true) {
		return nil
	}
	r.mu.Lock()
	cancel := r.watchCancel
	r.watchCancel = nil
	ids := make([]int64, 0, len(r.cursors))
	for id := range r.cursors {
		ids = append(ids, id)
	}
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	r.watchWG.Wait()
	ctx := context.Background()
	for _, id := range ids {
		_ = r.KillCursors(ctx, []int64{id})
	}
	return nil
}

// Refresh reloads cluster metadata from the config store.
func (r *Router) Refresh(ctx context.Context) error {
	if r == nil {
		return core.Newf(core.KindValidation, "router is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return core.Wrap(core.KindTimeout, err, "refresh metadata")
	}
	cfg, err := r.store.Load()
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.cfg = cloneClusterConfig(cfg)
	r.hasMeta = cfg.Version > 0 || len(cfg.Shards) > 0
	r.mu.Unlock()
	return nil
}

// ConfigSnapshot returns a copy of the cached metadata.
func (r *Router) ConfigSnapshot() ClusterConfig {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return cloneClusterConfig(r.cfg)
}

// ConfigVersion returns the cached metadata version.
func (r *Router) ConfigVersion() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.cfg.Version
}

// ConfigEpoch returns the cached metadata epoch.
func (r *Router) ConfigEpoch() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.cfg.Epoch
}

// OpenCursorCount reports live router cursors.
func (r *Router) OpenCursorCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.cursors)
}

// Dispatch routes a command to the relevant shard(s) and merges replies.
// command may be a command name or a JSON command document.
func (r *Router) Dispatch(namespace, command string) ([]byte, error) {
	if r == nil || r.store == nil || r.transport == nil {
		return nil, core.Newf(core.KindValidation, "router is not initialized")
	}
	req, err := parseDispatchRequest(namespace, command)
	if err != nil {
		return nil, err
	}
	reply, err := r.Run(context.Background(), req)
	if err != nil {
		return nil, err
	}
	doc := replyDocument(reply)
	raw, err := codec.ToRelaxedJSON(doc)
	if err != nil {
		return nil, err
	}
	return []byte(raw), nil
}

func parseDispatchRequest(namespace, command string) (RouterRequest, error) {
	req := RouterRequest{Namespace: namespace, Command: strings.TrimSpace(command)}
	if req.Command == "" {
		return req, core.Newf(core.KindValidation, "command is required")
	}
	if strings.HasPrefix(req.Command, "{") {
		doc, err := codec.FromJSON(req.Command)
		if err != nil {
			return req, err
		}
		if len(doc) == 0 {
			return req, core.Newf(core.KindValidation, "empty command document")
		}
		req.Command = doc[0].Key
		if doc[0].Value.Kind == core.KindString && req.Namespace == "" {
			req.Namespace = doc[0].Value.Str
		}
		if v, ok := codec.Get(doc, "filter"); ok && v.Kind == core.KindDocument {
			req.Filter = v.Doc
		}
		if v, ok := codec.Get(doc, "query"); ok && v.Kind == core.KindDocument {
			req.Filter = v.Doc
		}
		if v, ok := codec.Get(doc, "documents"); ok && v.Kind == core.KindArray {
			for _, item := range v.Array {
				if item.Kind == core.KindDocument {
					req.Documents = append(req.Documents, item.Doc)
				}
			}
		}
		if v, ok := codec.Get(doc, "sort"); ok && v.Kind == core.KindDocument {
			req.Sort = v.Doc
		}
		if v, ok := codec.Get(doc, "pipeline"); ok && v.Kind == core.KindArray {
			for _, item := range v.Array {
				if item.Kind == core.KindDocument {
					req.Pipeline = append(req.Pipeline, item.Doc)
				}
			}
		}
		req.Skip = docInt(doc, "skip")
		req.Limit = docInt(doc, "limit")
		req.CursorID = docInt(doc, "cursorId")
		if req.CursorID == 0 {
			req.CursorID = docInt(doc, "id")
		}
		req.BatchSize = int(docInt(doc, "batchSize"))
		req.TxnID = core.TxnID(docInt(doc, "txnId"))
	}
	return req, nil
}

func replyDocument(reply RouterReply) core.Document {
	doc := core.Document{
		{Key: "ok", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "n", Value: core.Value{Kind: core.KindInt64, Int64: reply.N}},
	}
	if reply.NModified != 0 {
		doc = append(doc, core.Field{Key: "nModified", Value: core.Value{Kind: core.KindInt64, Int64: reply.NModified}})
	}
	if reply.CursorID != 0 {
		doc = append(doc, core.Field{Key: "cursorId", Value: core.Value{Kind: core.KindInt64, Int64: reply.CursorID}})
	}
	if reply.TxnID != 0 {
		doc = append(doc, core.Field{Key: "txnId", Value: core.Value{Kind: core.KindInt64, Int64: int64(reply.TxnID)}})
	}
	if len(reply.Documents) > 0 {
		arr := make([]core.Value, len(reply.Documents))
		for i, d := range reply.Documents {
			arr[i] = core.Value{Kind: core.KindDocument, Doc: d}
		}
		doc = append(doc, core.Field{Key: "documents", Value: core.Value{Kind: core.KindArray, Array: arr}})
	}
	if reply.Explain != nil {
		shards := make([]core.Value, len(reply.Explain.Shards))
		for i, id := range reply.Explain.Shards {
			shards[i] = core.Value{Kind: core.KindInt32, Int32: int32(id)}
		}
		doc = append(doc, core.Field{Key: "explain", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "kind", Value: core.Value{Kind: core.KindString, Str: string(reply.Explain.Kind)}},
			{Key: "shards", Value: core.Value{Kind: core.KindArray, Array: shards}},
			{Key: "version", Value: core.Value{Kind: core.KindInt64, Int64: int64(reply.Explain.Version)}},
			{Key: "epoch", Value: core.Value{Kind: core.KindInt64, Int64: int64(reply.Explain.Epoch)}},
		}}})
	}
	return doc
}

// Run executes one routed command.
func (r *Router) Run(ctx context.Context, req RouterRequest) (RouterReply, error) {
	if r == nil || r.closed.Load() {
		return RouterReply{}, core.Newf(core.KindValidation, "router is closed")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cmd := strings.ToLower(strings.TrimSpace(req.Command))
	switch cmd {
	case "starttransaction":
		return r.startTransaction()
	case "committransaction":
		return r.commitTransaction(ctx, req.TxnID)
	case "aborttransaction":
		return r.abortTransaction(ctx, req.TxnID)
	case "getmore":
		return r.getMore(ctx, req)
	case "killcursors":
		ids := []int64{req.CursorID}
		if req.CursorID == 0 && len(req.Documents) > 0 {
			ids = ids[:0]
			for _, d := range req.Documents {
				if v, ok := codec.Get(d, "id"); ok {
					ids = append(ids, valueInt(v))
				}
			}
		}
		if err := r.KillCursors(ctx, ids); err != nil {
			return RouterReply{}, err
		}
		return RouterReply{OK: true}, nil
	}

	var reply RouterReply
	err := r.withRetry(ctx, func() error {
		var inner error
		switch cmd {
		case "insert":
			reply, inner = r.insert(ctx, req)
		case "find":
			reply, inner = r.find(ctx, req)
		case "count":
			reply, inner = r.count(ctx, req)
		case "update":
			reply, inner = r.update(ctx, req)
		case "delete":
			reply, inner = r.deleteDocs(ctx, req)
		case "aggregate":
			reply, inner = r.aggregate(ctx, req)
		case "explain":
			reply, inner = r.explain(ctx, req)
		default:
			inner = core.Newf(core.KindUnsupported, "command %q is not supported by the router", req.Command)
		}
		return inner
	})
	return reply, err
}

func (r *Router) withRetry(ctx context.Context, fn func() error) error {
	backoff := r.backoff
	var last error
	for attempt := 0; attempt < r.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return core.Wrap(core.KindTimeout, err, "router retry canceled")
		}
		err := fn()
		if err == nil {
			return nil
		}
		last = err
		if !IsStaleConfig(err) && !IsChunkNotFound(err) {
			return err
		}
		if refreshErr := r.Refresh(ctx); refreshErr != nil {
			last = refreshErr
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return core.Wrap(core.KindTimeout, ctx.Err(), "router retry canceled")
		case <-timer.C:
		}
		if backoff < defaultRouterMaxBackoff {
			backoff *= 2
			if backoff > defaultRouterMaxBackoff {
				backoff = defaultRouterMaxBackoff
			}
		}
	}
	if last == nil {
		last = StaleConfigError(0, 0)
	}
	return last
}

func (r *Router) metadata(ctx context.Context) (ClusterConfig, error) {
	r.mu.RLock()
	if r.hasMeta {
		cfg := cloneClusterConfig(r.cfg)
		r.mu.RUnlock()
		return cfg, nil
	}
	r.mu.RUnlock()
	if err := r.Refresh(ctx); err != nil {
		return ClusterConfig{}, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if !r.hasMeta {
		return ClusterConfig{}, core.Newf(core.KindOverloaded, "cluster metadata unavailable")
	}
	return cloneClusterConfig(r.cfg), nil
}

func normalizeShardKey(spec ShardKeySpec) ShardKeySpec {
	if len(spec.Fields) == 0 {
		spec = DefaultShardKey()
	}
	if spec.Strategy != ShardHashed && spec.Strategy != ShardRange {
		spec.Strategy = ShardHashed
	}
	return spec
}

// RouteKey returns the chunk-space key for an encoded shard key.
func RouteKey(spec ShardKeySpec, encoded []byte) []byte {
	spec = normalizeShardKey(spec)
	if spec.Strategy == ShardHashed {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], spec.HashKey(encoded))
		return b[:]
	}
	out := make([]byte, len(encoded))
	copy(out, encoded)
	return out
}

func collectionShardKey(coll CollectionConfig) ShardKeySpec {
	return normalizeShardKey(coll.ShardKey)
}

func sortedShardIDs(shards map[core.ShardID]ShardInfo) []core.ShardID {
	out := make([]core.ShardID, 0, len(shards))
	for id := range shards {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func collectionShardIDs(coll CollectionConfig) []core.ShardID {
	seen := map[core.ShardID]bool{}
	out := make([]core.ShardID, 0)
	for _, ch := range coll.Chunks {
		if !seen[ch.Shard] {
			seen[ch.Shard] = true
			out = append(out, ch.Shard)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func firstShardID(cfg ClusterConfig) (core.ShardID, bool) {
	ids := sortedShardIDs(cfg.Shards)
	if len(ids) == 0 {
		return 0, false
	}
	return ids[0], true
}

func chunkForRouteKey(coll CollectionConfig, key []byte) (Chunk, bool) {
	for _, ch := range coll.Chunks {
		if ch.Contains(key) {
			return ch, true
		}
	}
	return Chunk{}, false
}

func chunkOverlapsBounds(ch Chunk, bounds ShardKeyBounds) bool {
	if bounds.HasMin && len(bounds.Min) > 0 && ch.Max != nil {
		cmp := bytes.Compare(ch.Max, bounds.Min)
		if cmp < 0 || (cmp == 0 && !bounds.MinExclusive) {
			return false
		}
	}
	if bounds.HasMax && len(bounds.Max) > 0 && ch.Min != nil {
		cmp := bytes.Compare(ch.Min, bounds.Max)
		if cmp > 0 {
			return false
		}
		if cmp == 0 && bounds.MaxExclusive {
			return false
		}
	}
	return true
}

func hashedBoundsCanPrune(spec ShardKeySpec, bounds ShardKeyBounds) bool {
	if spec.Strategy != ShardHashed {
		return true
	}
	if bounds.Exact {
		return true
	}
	if len(bounds.Alternatives) == 0 {
		return false
	}
	for _, alt := range bounds.Alternatives {
		if !hashedBoundsCanPrune(spec, alt) {
			return false
		}
	}
	return true
}

func shardsForBounds(spec ShardKeySpec, coll CollectionConfig, bounds ShardKeyBounds) []core.ShardID {
	if bounds.Empty {
		return nil
	}
	if len(bounds.Alternatives) > 0 {
		seen := map[core.ShardID]bool{}
		var out []core.ShardID
		for _, alt := range bounds.Alternatives {
			for _, id := range shardsForBounds(spec, coll, alt) {
				if !seen[id] {
					seen[id] = true
					out = append(out, id)
				}
			}
		}
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out
	}
	if bounds.Exact && bounds.HasMin && len(bounds.Min) > 0 {
		if ch, ok := chunkForRouteKey(coll, RouteKey(spec, bounds.Min)); ok {
			return []core.ShardID{ch.Shard}
		}
	}
	if spec.Strategy == ShardHashed {
		return collectionShardIDs(coll)
	}
	seen := map[core.ShardID]bool{}
	var out []core.ShardID
	for _, ch := range coll.Chunks {
		if chunkOverlapsBounds(ch, bounds) && !seen[ch.Shard] {
			seen[ch.Shard] = true
			out = append(out, ch.Shard)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func pruneFilterShards(cfg ClusterConfig, ns string, filter core.Document) ([]core.ShardID, RouteKind, error) {
	coll, ok := cfg.Collections[ns]
	if !ok {
		id, has := firstShardID(cfg)
		if !has {
			return nil, RouteScatter, core.Newf(core.KindOverloaded, "no shards registered in cluster config")
		}
		return []core.ShardID{id}, RouteTargeted, nil
	}
	spec := collectionShardKey(coll)
	if len(filter) > 0 {
		if encoded, err := spec.Extract(filter); err == nil {
			if ch, ok := chunkForRouteKey(coll, RouteKey(spec, encoded)); ok {
				return []core.ShardID{ch.Shard}, RouteTargeted, nil
			}
			return nil, RouteTargeted, ChunkNotFoundError(ns, "shard key has no owning chunk")
		}
		if bounds, err := spec.ExtractBoundsFromDocument(filter); err == nil {
			if bounds.Empty {
				return nil, RouteTargeted, nil
			}
			if hashedBoundsCanPrune(spec, bounds) || spec.Strategy != ShardHashed {
				shards := shardsForBounds(spec, coll, bounds)
				if len(shards) == 1 {
					return shards, RouteTargeted, nil
				}
				if len(shards) > 1 {
					return shards, RouteScatter, nil
				}
			}
		}
	}
	out := collectionShardIDs(coll)
	if len(out) == 0 {
		out = sortedShardIDs(cfg.Shards)
	}
	kind := RouteScatter
	if len(out) == 1 {
		kind = RouteTargeted
	}
	return out, kind, nil
}

func routeDocumentShard(cfg ClusterConfig, ns string, doc core.Document) (core.ShardID, Chunk, error) {
	coll, ok := cfg.Collections[ns]
	if !ok {
		id, has := firstShardID(cfg)
		if !has {
			return 0, Chunk{}, core.Newf(core.KindOverloaded, "no shards registered in cluster config")
		}
		return id, Chunk{Shard: id}, nil
	}
	spec := collectionShardKey(coll)
	encoded, err := spec.Extract(doc)
	if err != nil {
		return 0, Chunk{}, core.Wrap(core.KindValidation, err, "document missing shard key")
	}
	ch, ok := chunkForRouteKey(coll, RouteKey(spec, encoded))
	if !ok {
		return 0, Chunk{}, ChunkNotFoundError(ns, "document shard key does not map to any chunk")
	}
	return ch.Shard, ch, nil
}

func (r *Router) noteTxnShard(txnID core.TxnID, shard core.ShardID) {
	if txnID == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	tx, ok := r.txns[txnID]
	if !ok {
		tx = &routerTxn{id: txnID, participants: map[core.ShardID]struct{}{}}
		r.txns[txnID] = tx
	}
	if !tx.started {
		tx.anchor = shard
		tx.started = true
	}
	tx.participants[shard] = struct{}{}
}

func (r *Router) collectionEpoch(cfg ClusterConfig, ns string) uint64 {
	if coll, ok := cfg.Collections[ns]; ok {
		return coll.Epoch
	}
	return cfg.Epoch
}

func (r *Router) insert(ctx context.Context, req RouterRequest) (RouterReply, error) {
	if len(req.Documents) == 0 {
		return RouterReply{}, core.Newf(core.KindValidation, "insert requires documents")
	}
	cfg, err := r.metadata(ctx)
	if err != nil {
		return RouterReply{}, err
	}
	groups := map[core.ShardID][]core.Document{}
	var shards []core.ShardID
	for _, doc := range req.Documents {
		sid, _, rerr := routeDocumentShard(cfg, req.Namespace, doc)
		if rerr != nil {
			return RouterReply{}, rerr
		}
		if _, exists := groups[sid]; !exists {
			shards = append(shards, sid)
		}
		groups[sid] = append(groups[sid], doc.Clone())
		r.noteTxnShard(req.TxnID, sid)
	}
	sort.Slice(shards, func(i, j int) bool { return shards[i] < shards[j] })
	reply := RouterReply{OK: true, Kind: RouteTargeted, Shards: shards}
	if len(shards) > 1 {
		reply.Kind = RouteScatter
	}
	epoch := r.collectionEpoch(cfg, req.Namespace)
	for _, sid := range shards {
		res, err := r.transport.Execute(ctx, sid, ShardOp{
			Command:   "insert",
			Namespace: req.Namespace,
			Documents: groups[sid],
			TxnID:     req.TxnID,
			Version:   cfg.Version,
			Epoch:     epoch,
		})
		if err != nil {
			return RouterReply{}, err
		}
		reply.N += res.N
		reply.WriteErrors = append(reply.WriteErrors, res.WriteErrors...)
	}
	return reply, nil
}

func (r *Router) find(ctx context.Context, req RouterRequest) (RouterReply, error) {
	cfg, err := r.metadata(ctx)
	if err != nil {
		return RouterReply{}, err
	}
	shards, kind, err := pruneFilterShards(cfg, req.Namespace, req.Filter)
	if err != nil {
		return RouterReply{}, err
	}
	for _, sid := range shards {
		r.noteTxnShard(req.TxnID, sid)
	}
	epoch := r.collectionEpoch(cfg, req.Namespace)
	batch := req.BatchSize
	openCursor := batch > 0
	if batch <= 0 {
		batch = defaultRouterBatchSize
	}

	type shardBatch struct {
		id   core.ShardID
		docs []core.Document
		cur  int64
	}
	parts := make([]shardBatch, 0, len(shards))
	subs := map[core.ShardID]int64{}
	forwardSkip, forwardLimit := int64(0), int64(0)
	if len(shards) == 1 && !openCursor {
		forwardSkip, forwardLimit = req.Skip, req.Limit
	} else if len(shards) == 1 && openCursor {
		forwardSkip = req.Skip
	}
	shardLimit := int64(0)
	if !openCursor && len(shards) > 1 && req.Limit > 0 {
		shardLimit = req.Skip + req.Limit
	}
	shardBatchSize := 0
	if openCursor {
		shardBatchSize = batch
	}
	streams := make([]*shardCursorState, 0, len(shards))
	for _, sid := range shards {
		res, err := r.transport.Execute(ctx, sid, ShardOp{
			Command:   "find",
			Namespace: req.Namespace,
			Filter:    req.Filter,
			Sort:      req.Sort,
			Skip:      forwardSkip,
			Limit:     firstPositive(forwardLimit, shardLimit),
			BatchSize: shardBatchSize,
			TxnID:     req.TxnID,
			Version:   cfg.Version,
			Epoch:     epoch,
		})
		if err != nil {
			r.closeSubs(ctx, subs)
			return RouterReply{}, err
		}
		if openCursor {
			st := &shardCursorState{
				shard:    sid,
				cursorID: res.CursorID,
				buf:      cloneDocs(res.Documents),
			}
			if res.CursorID == 0 {
				st.exhausted = true
			} else {
				subs[sid] = res.CursorID
			}
			streams = append(streams, st)
			continue
		}
		docs := cloneDocs(res.Documents)
		if res.CursorID != 0 {
			subs[sid] = res.CursorID
			more, derr := r.drainShardCursor(ctx, sid, req.Namespace, res.CursorID, req.TxnID, cfg.Version, epoch)
			if derr != nil {
				r.closeSubs(ctx, subs)
				return RouterReply{}, derr
			}
			docs = append(docs, more...)
		}
		parts = append(parts, shardBatch{id: sid, docs: docs, cur: res.CursorID})
	}

	if openCursor {
		cur := r.registerCursor(req, shards, subs, streams, batch, cfg.Version, epoch)
		docs, done, err := r.nextCursorBatch(ctx, cur, batch)
		if err != nil {
			_ = r.KillCursors(ctx, []int64{cur.id})
			return RouterReply{}, err
		}
		reply := RouterReply{OK: true, Kind: kind, Shards: shards, Documents: docs, N: int64(len(docs)), CursorID: cur.id}
		if done {
			_ = r.KillCursors(ctx, []int64{cur.id})
			reply.CursorID = 0
		}
		return reply, nil
	}

	partDocs := make([][]core.Document, len(parts))
	for i, p := range parts {
		partDocs[i] = p.docs
	}
	merged := mergeFindResults(partDocs, req.Sort)
	if len(shards) > 1 {
		merged = applySkipLimit(merged, req.Skip, req.Limit)
	}
	r.closeSubs(ctx, subs)
	return RouterReply{OK: true, Kind: kind, Shards: shards, Documents: merged, N: int64(len(merged))}, nil
}

func firstPositive(a, b int64) int64 {
	if a > 0 {
		return a
	}
	return b
}

func mergeFindResults(parts [][]core.Document, sortDoc core.Document) []core.Document {
	if len(sortDoc) == 0 {
		var out []core.Document
		for _, docs := range parts {
			out = append(out, cloneDocs(docs)...)
		}
		return out
	}
	h := &docHeap{sort: sortDoc}
	heap.Init(h)
	heads := make([]int, len(parts))
	for i, docs := range parts {
		if len(docs) == 0 {
			continue
		}
		heap.Push(h, docHead{doc: docs[0], part: i})
		heads[i] = 1
	}
	var out []core.Document
	for h.Len() > 0 {
		item := heap.Pop(h).(docHead)
		out = append(out, item.doc.Clone())
		if heads[item.part] < len(parts[item.part]) {
			next := parts[item.part][heads[item.part]]
			heads[item.part]++
			heap.Push(h, docHead{doc: next, part: item.part})
		}
	}
	return out
}

type docHead struct {
	doc  core.Document
	part int
}

type docHeap struct {
	items []docHead
	sort  core.Document
}

func (h docHeap) Len() int { return len(h.items) }
func (h docHeap) Less(i, j int) bool {
	return compareDocsBySort(h.items[i].doc, h.items[j].doc, h.sort) < 0
}
func (h docHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *docHeap) Push(v any)   { h.items = append(h.items, v.(docHead)) }
func (h *docHeap) Pop() any {
	i := len(h.items) - 1
	v := h.items[i]
	h.items[i] = docHead{}
	h.items = h.items[:i]
	return v
}

func compareDocsBySort(a, b core.Document, sortDoc core.Document) int {
	for _, f := range sortDoc {
		dir := 1
		switch f.Value.Kind {
		case core.KindInt32:
			if f.Value.Int32 < 0 {
				dir = -1
			}
		case core.KindInt64:
			if f.Value.Int64 < 0 {
				dir = -1
			}
		case core.KindDouble:
			if f.Value.Double < 0 {
				dir = -1
			}
		}
		av, aok := lookupPath(a, f.Key)
		bv, bok := lookupPath(b, f.Key)
		if !aok {
			av = core.Value{Kind: core.KindNull}
		}
		if !bok {
			bv = core.Value{Kind: core.KindNull}
		}
		cmp := core.CompareBSON(av, bv)
		if cmp != 0 {
			return cmp * dir
		}
	}
	return 0
}

func lookupPath(doc core.Document, path string) (core.Value, bool) {
	p, err := codec.ParsePath(path)
	if err != nil {
		return codec.Get(doc, path)
	}
	return codec.GetPath(doc, p)
}

func applySkipLimit(docs []core.Document, skip, limit int64) []core.Document {
	if skip > 0 {
		if int(skip) >= len(docs) {
			return nil
		}
		docs = docs[skip:]
	}
	if limit > 0 && int64(len(docs)) > limit {
		docs = docs[:limit]
	}
	return docs
}

func cloneDocs(docs []core.Document) []core.Document {
	out := make([]core.Document, len(docs))
	for i, d := range docs {
		out[i] = d.Clone()
	}
	return out
}

func (r *Router) registerCursor(req RouterRequest, shards []core.ShardID, subs map[core.ShardID]int64, streams []*shardCursorState, batch int, version, epoch uint64) *routerCursor {
	id := r.nextCur.Add(1)
	cur := &routerCursor{
		id:        id,
		namespace: req.Namespace,
		shards:    append([]core.ShardID(nil), shards...),
		subs:      subs,
		streams:   streams,
		sortDoc:   req.Sort.Clone(),
		skipLeft:  req.Skip,
		limitLeft: req.Limit,
		limited:   req.Limit > 0,
		batchSize: batch,
		txnID:     req.TxnID,
		version:   version,
		epoch:     epoch,
		created:   r.now(),
	}
	if len(shards) == 1 {
		// Targeted skip is applied on the shard.
		cur.skipLeft = 0
	}
	r.mu.Lock()
	r.cursors[id] = cur
	r.mu.Unlock()
	return cur
}

func (r *Router) nextCursorBatch(ctx context.Context, cur *routerCursor, batch int) ([]core.Document, bool, error) {
	cur.mu.Lock()
	defer cur.mu.Unlock()
	if batch <= 0 {
		batch = cur.batchSize
	}
	if batch <= 0 {
		batch = defaultRouterBatchSize
	}
	for cur.skipLeft > 0 {
		_, ok, err := r.nextMergedDoc(ctx, cur)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			return nil, true, nil
		}
		cur.skipLeft--
	}
	var docs []core.Document
	for len(docs) < batch {
		if cur.limited && cur.limitLeft <= 0 {
			return docs, true, nil
		}
		doc, ok, err := r.nextMergedDoc(ctx, cur)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			return docs, true, nil
		}
		docs = append(docs, doc)
		if cur.limited {
			cur.limitLeft--
		}
	}
	if cur.limited && cur.limitLeft <= 0 {
		return docs, true, nil
	}
	_, more, err := r.peekMergedDoc(ctx, cur)
	if err != nil {
		return nil, false, err
	}
	return docs, !more, nil
}

func (r *Router) peekMergedDoc(ctx context.Context, cur *routerCursor) (core.Document, bool, error) {
	if cur.peeked != nil {
		return cur.peeked.Clone(), true, nil
	}
	doc, ok, err := r.nextMergedDoc(ctx, cur)
	if err != nil || !ok {
		return doc, ok, err
	}
	cloned := doc.Clone()
	cur.peeked = &cloned
	return cloned, true, nil
}

func (r *Router) nextMergedDoc(ctx context.Context, cur *routerCursor) (core.Document, bool, error) {
	if cur.peeked != nil {
		doc := cur.peeked.Clone()
		cur.peeked = nil
		return doc, true, nil
	}
	if len(cur.sortDoc) == 0 {
		for _, st := range cur.streams {
			if err := r.fillStream(ctx, cur, st); err != nil {
				return nil, false, err
			}
			if st.pos < len(st.buf) {
				doc := st.buf[st.pos].Clone()
				st.pos++
				return doc, true, nil
			}
		}
		return nil, false, nil
	}
	best := -1
	for i, st := range cur.streams {
		if err := r.fillStream(ctx, cur, st); err != nil {
			return nil, false, err
		}
		if st.pos >= len(st.buf) {
			continue
		}
		if best < 0 || compareDocsBySort(st.buf[st.pos], cur.streams[best].buf[cur.streams[best].pos], cur.sortDoc) < 0 {
			best = i
		}
	}
	if best < 0 {
		return nil, false, nil
	}
	st := cur.streams[best]
	doc := st.buf[st.pos].Clone()
	st.pos++
	return doc, true, nil
}

func (r *Router) fillStream(ctx context.Context, cur *routerCursor, st *shardCursorState) error {
	if st.pos < len(st.buf) || st.exhausted {
		return nil
	}
	if st.cursorID == 0 {
		st.exhausted = true
		return nil
	}
	res, err := r.transport.Execute(ctx, st.shard, ShardOp{
		Command:   "getMore",
		Namespace: cur.namespace,
		CursorID:  st.cursorID,
		BatchSize: cur.batchSize,
		TxnID:     cur.txnID,
		Version:   cur.version,
		Epoch:     cur.epoch,
	})
	if err != nil {
		return err
	}
	st.buf = cloneDocs(res.Documents)
	st.pos = 0
	if res.CursorID == 0 || len(res.Documents) == 0 {
		st.exhausted = true
		st.cursorID = 0
		delete(cur.subs, st.shard)
	}
	return nil
}

func (r *Router) drainShardCursor(ctx context.Context, sid core.ShardID, ns string, cursorID int64, txnID core.TxnID, version, epoch uint64) ([]core.Document, error) {
	var docs []core.Document
	for i := 0; i < 10000; i++ {
		res, err := r.transport.Execute(ctx, sid, ShardOp{
			Command:   "getMore",
			Namespace: ns,
			CursorID:  cursorID,
			BatchSize: defaultRouterBatchSize,
			TxnID:     txnID,
			Version:   version,
			Epoch:     epoch,
		})
		if err != nil {
			return nil, err
		}
		docs = append(docs, cloneDocs(res.Documents)...)
		if res.CursorID == 0 || len(res.Documents) == 0 {
			return docs, nil
		}
	}
	return nil, core.Newf(core.KindOverloaded, "shard cursor %d exceeded drain limit", cursorID)
}

func (r *Router) getMore(ctx context.Context, req RouterRequest) (RouterReply, error) {
	r.mu.Lock()
	cur, ok := r.cursors[req.CursorID]
	r.mu.Unlock()
	if !ok {
		return RouterReply{}, core.Newf(core.KindNotFound, "cursor %d not found", req.CursorID)
	}
	docs, done, err := r.nextCursorBatch(ctx, cur, req.BatchSize)
	if err != nil {
		return RouterReply{}, err
	}
	reply := RouterReply{OK: true, Documents: docs, N: int64(len(docs)), CursorID: cur.id}
	if done {
		_ = r.KillCursors(ctx, []int64{cur.id})
		reply.CursorID = 0
	}
	return reply, nil
}

// KillCursors closes router cursors and their per-shard sub-cursors.
func (r *Router) KillCursors(ctx context.Context, ids []int64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var first error
	for _, id := range ids {
		if id == 0 {
			continue
		}
		r.mu.Lock()
		cur, ok := r.cursors[id]
		if ok {
			delete(r.cursors, id)
		}
		r.mu.Unlock()
		if !ok {
			continue
		}
		for sid, sub := range cur.subs {
			if err := r.transport.CloseCursor(ctx, sid, sub); err != nil && first == nil {
				first = err
			}
		}
	}
	return first
}

func (r *Router) closeSubs(ctx context.Context, subs map[core.ShardID]int64) {
	for sid, sub := range subs {
		_ = r.transport.CloseCursor(ctx, sid, sub)
	}
}

func (r *Router) expireCursors(ctx context.Context) {
	now := r.now()
	r.mu.RLock()
	var expired []int64
	for id, cur := range r.cursors {
		if now.Sub(cur.created) > r.cursorTTL {
			expired = append(expired, id)
		}
	}
	r.mu.RUnlock()
	_ = r.KillCursors(ctx, expired)
}

func (r *Router) count(ctx context.Context, req RouterRequest) (RouterReply, error) {
	cfg, err := r.metadata(ctx)
	if err != nil {
		return RouterReply{}, err
	}
	shards, kind, err := pruneFilterShards(cfg, req.Namespace, req.Filter)
	if err != nil {
		return RouterReply{}, err
	}
	epoch := r.collectionEpoch(cfg, req.Namespace)
	reply := RouterReply{OK: true, Kind: kind, Shards: shards}
	for _, sid := range shards {
		r.noteTxnShard(req.TxnID, sid)
		res, err := r.transport.Execute(ctx, sid, ShardOp{
			Command:   "count",
			Namespace: req.Namespace,
			Filter:    req.Filter,
			TxnID:     req.TxnID,
			Version:   cfg.Version,
			Epoch:     epoch,
		})
		if err != nil {
			return RouterReply{}, err
		}
		reply.N += res.N
	}
	return reply, nil
}

func (r *Router) update(ctx context.Context, req RouterRequest) (RouterReply, error) {
	if len(req.Updates) == 0 {
		return RouterReply{}, core.Newf(core.KindValidation, "update requires updates")
	}
	cfg, err := r.metadata(ctx)
	if err != nil {
		return RouterReply{}, err
	}
	epoch := r.collectionEpoch(cfg, req.Namespace)
	reply := RouterReply{OK: true, Kind: RouteTargeted}
	seen := map[core.ShardID]bool{}
	for _, upd := range req.Updates {
		shards, kind, err := pruneFilterShards(cfg, req.Namespace, upd.Filter)
		if err != nil {
			return RouterReply{}, err
		}
		if kind == RouteScatter {
			reply.Kind = RouteScatter
		}
		if upd.Upsert && len(shards) != 1 {
			candidate := upsertCandidate(upd)
			sid, _, rerr := routeDocumentShard(cfg, req.Namespace, candidate)
			if rerr != nil {
				return RouterReply{}, rerr
			}
			// Scatter to find an existing match, then write the owner.
			matched := false
			for _, probe := range shards {
				res, err := r.transport.Execute(ctx, probe, ShardOp{
					Command:   "find",
					Namespace: req.Namespace,
					Filter:    upd.Filter,
					Limit:     1,
					TxnID:     req.TxnID,
					Version:   cfg.Version,
					Epoch:     epoch,
				})
				if err != nil {
					return RouterReply{}, err
				}
				if len(res.Documents) > 0 {
					owner, _, oerr := routeDocumentShard(cfg, req.Namespace, res.Documents[0])
					if oerr != nil {
						return RouterReply{}, oerr
					}
					sid = owner
					matched = true
					break
				}
			}
			_ = matched
			shards = []core.ShardID{sid}
			reply.Kind = RouteTargeted
		}
		for _, sid := range shards {
			if !seen[sid] {
				seen[sid] = true
				reply.Shards = append(reply.Shards, sid)
			}
			r.noteTxnShard(req.TxnID, sid)
			res, err := r.transport.Execute(ctx, sid, ShardOp{
				Command:   "update",
				Namespace: req.Namespace,
				Filter:    upd.Filter,
				Update:    upd.Update,
				Upsert:    upd.Upsert,
				Multi:     upd.Multi,
				TxnID:     req.TxnID,
				Version:   cfg.Version,
				Epoch:     epoch,
			})
			if err != nil {
				return RouterReply{}, err
			}
			reply.N += res.N
			reply.NModified += res.NModified
			reply.Upserted += res.Upserted
			reply.WriteErrors = append(reply.WriteErrors, res.WriteErrors...)
		}
	}
	sort.Slice(reply.Shards, func(i, j int) bool { return reply.Shards[i] < reply.Shards[j] })
	return reply, nil
}

func upsertCandidate(upd RouterUpdate) core.Document {
	out := upd.Filter.Clone()
	if v, ok := codec.Get(upd.Update, "$set"); ok && v.Kind == core.KindDocument {
		for _, f := range v.Doc {
			codec.Set(&out, f.Key, f.Value.Clone())
		}
	}
	if v, ok := codec.Get(upd.Update, "$setOnInsert"); ok && v.Kind == core.KindDocument {
		for _, f := range v.Doc {
			if _, exists := codec.Get(out, f.Key); !exists {
				codec.Set(&out, f.Key, f.Value.Clone())
			}
		}
	}
	return out
}

func (r *Router) deleteDocs(ctx context.Context, req RouterRequest) (RouterReply, error) {
	if len(req.Deletes) == 0 {
		return RouterReply{}, core.Newf(core.KindValidation, "delete requires deletes")
	}
	cfg, err := r.metadata(ctx)
	if err != nil {
		return RouterReply{}, err
	}
	epoch := r.collectionEpoch(cfg, req.Namespace)
	reply := RouterReply{OK: true, Kind: RouteTargeted}
	seen := map[core.ShardID]bool{}
	for _, del := range req.Deletes {
		shards, kind, err := pruneFilterShards(cfg, req.Namespace, del.Filter)
		if err != nil {
			return RouterReply{}, err
		}
		if kind == RouteScatter {
			reply.Kind = RouteScatter
		}
		limit := del.Limit
		for _, sid := range shards {
			if !seen[sid] {
				seen[sid] = true
				reply.Shards = append(reply.Shards, sid)
			}
			r.noteTxnShard(req.TxnID, sid)
			res, err := r.transport.Execute(ctx, sid, ShardOp{
				Command:   "delete",
				Namespace: req.Namespace,
				Filter:    del.Filter,
				Limit:     limit,
				TxnID:     req.TxnID,
				Version:   cfg.Version,
				Epoch:     epoch,
			})
			if err != nil {
				return RouterReply{}, err
			}
			reply.N += res.N
			if limit == 1 && res.N > 0 {
				break
			}
		}
	}
	sort.Slice(reply.Shards, func(i, j int) bool { return reply.Shards[i] < reply.Shards[j] })
	return reply, nil
}

func extractMatchFilter(pipeline []core.Document) core.Document {
	if len(pipeline) == 0 {
		return nil
	}
	if v, ok := codec.Get(pipeline[0], "$match"); ok && v.Kind == core.KindDocument {
		return v.Doc
	}
	return nil
}

func (r *Router) aggregate(ctx context.Context, req RouterRequest) (RouterReply, error) {
	cfg, err := r.metadata(ctx)
	if err != nil {
		return RouterReply{}, err
	}
	filter := extractMatchFilter(req.Pipeline)
	shards, kind, err := pruneFilterShards(cfg, req.Namespace, filter)
	if err != nil {
		return RouterReply{}, err
	}
	epoch := r.collectionEpoch(cfg, req.Namespace)
	if combinable, merge := combinableAggregate(req.Pipeline); combinable {
		var partials [][]core.Document
		for _, sid := range shards {
			r.noteTxnShard(req.TxnID, sid)
			res, err := r.transport.Execute(ctx, sid, ShardOp{
				Command:   "aggregate",
				Namespace: req.Namespace,
				Pipeline:  req.Pipeline,
				TxnID:     req.TxnID,
				Version:   cfg.Version,
				Epoch:     epoch,
			})
			if err != nil {
				return RouterReply{}, err
			}
			partials = append(partials, res.Documents)
		}
		docs := merge(partials)
		return RouterReply{OK: true, Documents: docs, N: int64(len(docs)), Kind: kind, Shards: shards}, nil
	}

	var docs []core.Document
	for _, sid := range shards {
		r.noteTxnShard(req.TxnID, sid)
		res, err := r.transport.Execute(ctx, sid, ShardOp{
			Command:   "find",
			Namespace: req.Namespace,
			Filter:    filter,
			TxnID:     req.TxnID,
			Version:   cfg.Version,
			Epoch:     epoch,
		})
		if err != nil {
			return RouterReply{}, err
		}
		docs = append(docs, res.Documents...)
	}
	out, err := applyPipeline(docs, req.Pipeline)
	if err != nil {
		return RouterReply{}, err
	}
	return RouterReply{OK: true, Documents: out, N: int64(len(out)), Kind: kind, Shards: shards}, nil
}

func combinableAggregate(pipeline []core.Document) (bool, func([][]core.Document) []core.Document) {
	stages := pipeline
	if len(stages) > 0 {
		if _, ok := codec.Get(stages[0], "$match"); ok {
			stages = stages[1:]
		}
	}
	if len(stages) == 0 {
		return false, nil
	}
	if v, ok := codec.Get(stages[0], "$count"); ok && v.Kind == core.KindString && len(stages) == 1 {
		field := v.Str
		return true, func(partials [][]core.Document) []core.Document {
			var total int64
			for _, docs := range partials {
				for _, d := range docs {
					if n, ok := codec.Get(d, field); ok {
						total += valueInt(n)
					} else {
						total += 1
					}
				}
			}
			return []core.Document{{{Key: field, Value: core.Value{Kind: core.KindInt64, Int64: total}}}}
		}
	}
	if v, ok := codec.Get(stages[0], "$group"); ok && v.Kind == core.KindDocument && len(stages) == 1 && combinableGroup(v.Doc) {
		return true, func(partials [][]core.Document) []core.Document {
			return mergeGroupResults(v.Doc, partials)
		}
	}
	return false, nil
}

func combinableGroup(group core.Document) bool {
	for _, f := range group {
		if f.Key == "_id" {
			continue
		}
		switch accumulatorOp(f.Value) {
		case "$sum", "$count", "$min", "$max":
		default:
			return false
		}
	}
	return true
}

func mergeGroupResults(group core.Document, partials [][]core.Document) []core.Document {
	type acc struct {
		id     core.Value
		fields map[string]core.Value
		sums   map[string]float64
		counts map[string]int64
	}
	order := []string{}
	byKey := map[string]*acc{}
	idExpr, _ := codec.Get(group, "_id")
	for _, docs := range partials {
		for _, d := range docs {
			idVal, _ := codec.Get(d, "_id")
			key := groupKey(idVal)
			a, ok := byKey[key]
			if !ok {
				a = &acc{id: idVal.Clone(), fields: map[string]core.Value{}, sums: map[string]float64{}, counts: map[string]int64{}}
				byKey[key] = a
				order = append(order, key)
			}
			for _, f := range group {
				if f.Key == "_id" {
					continue
				}
				cur, _ := codec.Get(d, f.Key)
				prev, has := a.fields[f.Key]
				op := accumulatorOp(f.Value)
				switch op {
				case "$sum", "$count":
					sum := valueFloat(prev) + valueFloat(cur)
					if op == "$count" && cur.Kind == core.KindNull {
						sum = valueFloat(prev) + 1
					}
					a.fields[f.Key] = numericValue(sum, prev, cur)
				case "$min":
					if !has || core.CompareBSON(cur, prev) < 0 {
						a.fields[f.Key] = cur.Clone()
					}
				case "$max":
					if !has || core.CompareBSON(cur, prev) > 0 {
						a.fields[f.Key] = cur.Clone()
					}
				case "$avg":
					a.sums[f.Key] += valueFloat(cur)
					a.counts[f.Key]++
				default:
					if !has {
						a.fields[f.Key] = cur.Clone()
					}
				}
			}
		}
	}
	_ = idExpr
	out := make([]core.Document, 0, len(order))
	for _, key := range order {
		a := byKey[key]
		doc := core.Document{{Key: "_id", Value: a.id}}
		for _, f := range group {
			if f.Key == "_id" {
				continue
			}
			val := a.fields[f.Key]
			if accumulatorOp(f.Value) == "$avg" && a.counts[f.Key] > 0 {
				val = core.Value{Kind: core.KindDouble, Double: a.sums[f.Key] / float64(a.counts[f.Key])}
			}
			doc = append(doc, core.Field{Key: f.Key, Value: val})
		}
		out = append(out, doc)
	}
	return out
}

func accumulatorOp(v core.Value) string {
	if v.Kind != core.KindDocument || len(v.Doc) == 0 {
		return ""
	}
	return v.Doc[0].Key
}

func groupKey(v core.Value) string {
	raw, err := codec.ToExtendedJSON(core.Document{{Key: "v", Value: v}})
	if err != nil {
		return fmt.Sprintf("%v", v)
	}
	return raw
}

func applyPipeline(docs []core.Document, pipeline []core.Document) ([]core.Document, error) {
	cur := cloneDocs(docs)
	for _, stage := range pipeline {
		if len(stage) == 0 {
			continue
		}
		switch stage[0].Key {
		case "$match":
			if stage[0].Value.Kind != core.KindDocument {
				return nil, core.Newf(core.KindValidation, "$match requires a document")
			}
			var next []core.Document
			for _, d := range cur {
				if matchFilter(d, stage[0].Value.Doc) {
					next = append(next, d)
				}
			}
			cur = next
		case "$sort":
			if stage[0].Value.Kind != core.KindDocument {
				return nil, core.Newf(core.KindValidation, "$sort requires a document")
			}
			sort.SliceStable(cur, func(i, j int) bool {
				return compareDocsBySort(cur[i], cur[j], stage[0].Value.Doc) < 0
			})
		case "$skip":
			cur = applySkipLimit(cur, valueInt(stage[0].Value), 0)
		case "$limit":
			cur = applySkipLimit(cur, 0, valueInt(stage[0].Value))
		case "$count":
			field := "count"
			if stage[0].Value.Kind == core.KindString && stage[0].Value.Str != "" {
				field = stage[0].Value.Str
			}
			cur = []core.Document{{{Key: field, Value: core.Value{Kind: core.KindInt64, Int64: int64(len(cur))}}}}
		case "$group":
			if stage[0].Value.Kind != core.KindDocument {
				return nil, core.Newf(core.KindValidation, "$group requires a document")
			}
			cur = groupDocuments(stage[0].Value.Doc, cur)
		default:
			return nil, core.Newf(core.KindUnsupported, "router aggregate stage %q", stage[0].Key)
		}
	}
	return cur, nil
}

func groupDocuments(group core.Document, docs []core.Document) []core.Document {
	partials := [][]core.Document{make([]core.Document, 0, len(docs))}
	for _, d := range docs {
		id := evalGroupID(group, d)
		row := core.Document{{Key: "_id", Value: id}}
		for _, f := range group {
			if f.Key == "_id" {
				continue
			}
			row = append(row, core.Field{Key: f.Key, Value: evalAccumulator(f.Value, d, true)})
		}
		partials[0] = append(partials[0], row)
	}
	return mergeGroupResults(group, partials)
}

func evalGroupID(group core.Document, doc core.Document) core.Value {
	v, ok := codec.Get(group, "_id")
	if !ok || v.Kind == core.KindNull {
		return core.Value{Kind: core.KindNull}
	}
	if v.Kind == core.KindString && strings.HasPrefix(v.Str, "$") {
		got, found := lookupPath(doc, strings.TrimPrefix(v.Str, "$"))
		if !found {
			return core.Value{Kind: core.KindNull}
		}
		return got.Clone()
	}
	return v.Clone()
}

func evalAccumulator(spec core.Value, doc core.Document, first bool) core.Value {
	if spec.Kind != core.KindDocument || len(spec.Doc) == 0 {
		return core.Value{Kind: core.KindNull}
	}
	op := spec.Doc[0].Key
	arg := spec.Doc[0].Value
	switch op {
	case "$count":
		return core.Value{Kind: core.KindInt64, Int64: 1}
	case "$sum":
		if arg.Kind == core.KindInt32 && arg.Int32 == 1 || arg.Kind == core.KindInt64 && arg.Int64 == 1 {
			return core.Value{Kind: core.KindInt64, Int64: 1}
		}
		if arg.Kind == core.KindString && strings.HasPrefix(arg.Str, "$") {
			v, ok := lookupPath(doc, strings.TrimPrefix(arg.Str, "$"))
			if !ok {
				return core.Value{Kind: core.KindInt64, Int64: 0}
			}
			return v.Clone()
		}
		return arg.Clone()
	case "$min", "$max", "$avg":
		if arg.Kind == core.KindString && strings.HasPrefix(arg.Str, "$") {
			v, ok := lookupPath(doc, strings.TrimPrefix(arg.Str, "$"))
			if !ok {
				return core.Value{Kind: core.KindNull}
			}
			return v.Clone()
		}
		return arg.Clone()
	default:
		_ = first
		return core.Value{Kind: core.KindNull}
	}
}

func matchFilter(doc core.Document, filter core.Document) bool {
	for _, f := range filter {
		if f.Key == "$and" && f.Value.Kind == core.KindArray {
			for _, item := range f.Value.Array {
				if item.Kind != core.KindDocument || !matchFilter(doc, item.Doc) {
					return false
				}
			}
			continue
		}
		if f.Key == "$or" && f.Value.Kind == core.KindArray {
			ok := false
			for _, item := range f.Value.Array {
				if item.Kind == core.KindDocument && matchFilter(doc, item.Doc) {
					ok = true
					break
				}
			}
			if !ok {
				return false
			}
			continue
		}
		if strings.HasPrefix(f.Key, "$") {
			continue
		}
		got, found := lookupPath(doc, f.Key)
		if f.Value.Kind == core.KindDocument && len(f.Value.Doc) > 0 && strings.HasPrefix(f.Value.Doc[0].Key, "$") {
			if !matchOperators(got, found, f.Value.Doc) {
				return false
			}
			continue
		}
		if !found || core.CompareBSON(got, f.Value) != 0 {
			return false
		}
	}
	return true
}

func matchOperators(got core.Value, found bool, ops core.Document) bool {
	for _, op := range ops {
		switch op.Key {
		case "$eq":
			if !found || core.CompareBSON(got, op.Value) != 0 {
				return false
			}
		case "$ne":
			if found && core.CompareBSON(got, op.Value) == 0 {
				return false
			}
		case "$gt":
			if !found || core.CompareBSON(got, op.Value) <= 0 {
				return false
			}
		case "$gte":
			if !found || core.CompareBSON(got, op.Value) < 0 {
				return false
			}
		case "$lt":
			if !found || core.CompareBSON(got, op.Value) >= 0 {
				return false
			}
		case "$lte":
			if !found || core.CompareBSON(got, op.Value) > 0 {
				return false
			}
		case "$in":
			if op.Value.Kind != core.KindArray || !found {
				return false
			}
			ok := false
			for _, item := range op.Value.Array {
				if core.CompareBSON(got, item) == 0 {
					ok = true
					break
				}
			}
			if !ok {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (r *Router) explain(ctx context.Context, req RouterRequest) (RouterReply, error) {
	cfg, err := r.metadata(ctx)
	if err != nil {
		return RouterReply{}, err
	}
	filter := req.Filter
	if len(req.Pipeline) > 0 {
		if m := extractMatchFilter(req.Pipeline); m != nil {
			filter = m
		}
	}
	var shards []core.ShardID
	var kind RouteKind
	if len(req.Documents) == 1 {
		sid, _, rerr := routeDocumentShard(cfg, req.Namespace, req.Documents[0])
		if rerr != nil {
			return RouterReply{}, rerr
		}
		shards = []core.ShardID{sid}
		kind = RouteTargeted
	} else {
		shards, kind, err = pruneFilterShards(cfg, req.Namespace, filter)
		if err != nil {
			return RouterReply{}, err
		}
	}
	spec := DefaultShardKey()
	if coll, ok := cfg.Collections[req.Namespace]; ok {
		spec = collectionShardKey(coll)
	}
	ex := &RouterExplain{
		Namespace: req.Namespace,
		Kind:      kind,
		Shards:    shards,
		Version:   cfg.Version,
		Epoch:     cfg.Epoch,
		ShardKey:  spec,
	}
	return RouterReply{OK: true, Explain: ex, Kind: kind, Shards: shards}, nil
}

func (r *Router) startTransaction() (RouterReply, error) {
	id := core.TxnID(r.nextTxn.Add(1))
	r.mu.Lock()
	r.txns[id] = &routerTxn{id: id, participants: map[core.ShardID]struct{}{}}
	r.mu.Unlock()
	return RouterReply{OK: true, TxnID: id}, nil
}

func (r *Router) commitTransaction(ctx context.Context, id core.TxnID) (RouterReply, error) {
	if id == 0 {
		return RouterReply{}, core.Newf(core.KindValidation, "commitTransaction requires txnId")
	}
	r.mu.Lock()
	tx, ok := r.txns[id]
	if !ok {
		r.mu.Unlock()
		return RouterReply{}, core.Newf(core.KindNotFound, "transaction %d not found", id)
	}
	participants := make([]core.ShardID, 0, len(tx.participants))
	for sid := range tx.participants {
		participants = append(participants, sid)
	}
	r.mu.Unlock()
	sort.Slice(participants, func(i, j int) bool { return participants[i] < participants[j] })
	if len(participants) == 0 {
		r.mu.Lock()
		delete(r.txns, id)
		r.mu.Unlock()
		return RouterReply{OK: true, TxnID: id}, nil
	}
	if len(participants) == 1 {
		if err := r.transport.CommitTxn(ctx, participants[0], id); err != nil {
			_ = r.transport.AbortTxn(ctx, participants[0], id)
			return RouterReply{}, err
		}
		r.mu.Lock()
		delete(r.txns, id)
		r.mu.Unlock()
		return RouterReply{OK: true, TxnID: id, Shards: participants, Kind: RouteTargeted}, nil
	}
	named := make([]txn.NamedParticipant, 0, len(participants))
	for _, sid := range participants {
		named = append(named, txn.NamedParticipant{
			ID:          fmt.Sprintf("%d", sid),
			Participant: shardParticipant{router: r, shard: sid},
		})
	}
	if err := r.coordinator.CommitContext(ctx, id, named); err != nil {
		r.mu.Lock()
		delete(r.txns, id)
		r.mu.Unlock()
		return RouterReply{}, err
	}
	r.mu.Lock()
	delete(r.txns, id)
	r.mu.Unlock()
	return RouterReply{OK: true, TxnID: id, Shards: participants, Kind: RouteScatter}, nil
}

func (r *Router) abortTransaction(ctx context.Context, id core.TxnID) (RouterReply, error) {
	if id == 0 {
		return RouterReply{}, core.Newf(core.KindValidation, "abortTransaction requires txnId")
	}
	r.mu.Lock()
	tx, ok := r.txns[id]
	if !ok {
		r.mu.Unlock()
		return RouterReply{}, core.Newf(core.KindNotFound, "transaction %d not found", id)
	}
	participants := make([]core.ShardID, 0, len(tx.participants))
	for sid := range tx.participants {
		participants = append(participants, sid)
	}
	delete(r.txns, id)
	r.mu.Unlock()
	var first error
	for _, sid := range participants {
		if err := r.transport.AbortTxn(ctx, sid, id); err != nil && first == nil {
			first = err
		}
	}
	if first != nil {
		return RouterReply{}, first
	}
	return RouterReply{OK: true, TxnID: id, Shards: participants}, nil
}

type shardParticipant struct {
	router *Router
	shard  core.ShardID
}

func (p shardParticipant) Prepare(id core.TxnID) (txn.Vote, error) {
	return p.PrepareContext(context.Background(), id)
}
func (p shardParticipant) Commit(id core.TxnID) error {
	return p.DecideContext(context.Background(), id, true)
}
func (p shardParticipant) Abort(id core.TxnID) error {
	return p.DecideContext(context.Background(), id, false)
}
func (p shardParticipant) PrepareContext(ctx context.Context, id core.TxnID) (txn.Vote, error) {
	return p.router.transport.Prepare(ctx, p.shard, id)
}
func (p shardParticipant) DecideContext(ctx context.Context, id core.TxnID, commit bool) error {
	if commit {
		return p.router.transport.CommitTxn(ctx, p.shard, id)
	}
	return p.router.transport.AbortTxn(ctx, p.shard, id)
}

// RouterChangeStream is a merged cluster-time ordered change stream.
type RouterChangeStream struct {
	router  *Router
	sources []ChangeCursor
	heads   []changeHead
	done    []bool
	pending []ChangeEvent
	closed  bool
	mu      sync.Mutex
}

type changeHead struct {
	event ChangeEvent
	ok    bool
}

// Watch opens a merged change stream across shards that own namespace.
func (r *Router) Watch(ctx context.Context, namespace string, after txn.ClusterTime) (*RouterChangeStream, error) {
	cfg, err := r.metadata(ctx)
	if err != nil {
		return nil, err
	}
	shards := sortedShardIDs(cfg.Shards)
	if coll, ok := cfg.Collections[namespace]; ok {
		shards = collectionShardIDs(coll)
	}
	stream := &RouterChangeStream{router: r}
	for _, sid := range shards {
		cur, err := r.transport.Watch(ctx, sid, namespace, after)
		if err != nil {
			_ = stream.Close()
			return nil, err
		}
		stream.sources = append(stream.sources, cur)
		stream.heads = append(stream.heads, changeHead{})
		stream.done = append(stream.done, false)
	}
	r.watchers.Add(1)
	return stream, nil
}

// Next returns the next merged change event.
func (s *RouterChangeStream) Next(ctx context.Context) (ChangeEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ChangeEvent{}, core.Newf(core.KindNotFound, "change stream closed")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if len(s.pending) > 0 {
		ev := s.pending[0]
		s.pending = s.pending[1:]
		return ev, nil
	}
	for i := range s.sources {
		if s.heads[i].ok || s.done[i] {
			continue
		}
		ev, err := s.sources[i].Next(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) || core.IsKind(err, core.KindNotFound) {
				s.done[i] = true
				continue
			}
			return ChangeEvent{}, err
		}
		s.heads[i] = changeHead{event: ev, ok: true}
	}
	best := -1
	for i, h := range s.heads {
		if !h.ok {
			continue
		}
		if best < 0 || compareChangeEvents(h.event, s.heads[best].event) < 0 {
			best = i
		}
	}
	if best < 0 {
		return ChangeEvent{}, core.Newf(core.KindNotFound, "change stream exhausted")
	}
	ev := s.heads[best].event
	s.heads[best] = changeHead{}
	// Keep transaction entries contiguous when they share cluster time.
	if ev.TxnID != "" {
		group := []ChangeEvent{ev}
		for {
			next := -1
			for i, h := range s.heads {
				if h.ok && h.event.TxnID == ev.TxnID && h.event.ClusterTime == ev.ClusterTime {
					if next < 0 || compareChangeEvents(h.event, s.heads[next].event) < 0 {
						next = i
					}
				}
			}
			if next < 0 {
				// Pull more in case a sibling is still queued on another shard.
				progressed := false
				for i := range s.sources {
					if s.heads[i].ok || s.done[i] {
						continue
					}
					got, err := s.sources[i].Next(ctx)
					if err != nil {
						if errors.Is(err, io.EOF) || core.IsKind(err, core.KindNotFound) {
							s.done[i] = true
						}
						continue
					}
					s.heads[i] = changeHead{event: got, ok: true}
					progressed = true
				}
				if !progressed {
					break
				}
				continue
			}
			group = append(group, s.heads[next].event)
			s.heads[next] = changeHead{}
		}
		if len(group) > 1 {
			s.pending = append(s.pending, group[1:]...)
			return group[0], nil
		}
	}
	return ev, nil
}

func compareChangeEvents(a, b ChangeEvent) int {
	return CompareSyncEntries(
		SyncEntry{ClusterTime: a.ClusterTime, ShardID: fmt.Sprintf("%d", a.ShardID), Seq: a.Seq, OpIndex: a.OpIndex, TxnID: a.TxnID},
		SyncEntry{ClusterTime: b.ClusterTime, ShardID: fmt.Sprintf("%d", b.ShardID), Seq: b.Seq, OpIndex: b.OpIndex, TxnID: b.TxnID},
	)
}

// Close releases per-shard change cursors.
func (s *RouterChangeStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var first error
	for _, src := range s.sources {
		if src == nil {
			continue
		}
		if err := src.Close(); err != nil && first == nil {
			first = err
		}
	}
	if s.router != nil {
		s.router.watchers.Add(-1)
	}
	return first
}

func docInt(doc core.Document, key string) int64 {
	v, ok := codec.Get(doc, key)
	if !ok {
		return 0
	}
	return valueInt(v)
}

func valueInt(v core.Value) int64 {
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32)
	case core.KindInt64:
		return v.Int64
	case core.KindDouble:
		return int64(v.Double)
	default:
		return 0
	}
}

func valueFloat(v core.Value) float64 {
	switch v.Kind {
	case core.KindInt32:
		return float64(v.Int32)
	case core.KindInt64:
		return float64(v.Int64)
	case core.KindDouble:
		return v.Double
	default:
		return 0
	}
}

func numericValue(sum float64, samples ...core.Value) core.Value {
	intish := true
	for _, s := range samples {
		if s.Kind == core.KindDouble {
			intish = false
		}
	}
	if intish && sum == float64(int64(sum)) {
		return core.Value{Kind: core.KindInt64, Int64: int64(sum)}
	}
	return core.Value{Kind: core.KindDouble, Double: sum}
}
