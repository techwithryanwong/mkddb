package shard

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/txn"
)

func rtStr(v string) core.Value { return core.Value{Kind: core.KindString, Str: v} }
func rtInt(v int32) core.Value  { return core.Value{Kind: core.KindInt32, Int32: v} }

func rtDoc(id string, k, n int32, g string) core.Document {
	return core.Document{
		{Key: "_id", Value: rtStr(id)},
		{Key: "k", Value: rtInt(k)},
		{Key: "n", Value: rtInt(n)},
		{Key: "g", Value: rtStr(g)},
	}
}

func rtID(doc core.Document) string {
	if v, ok := codec.Get(doc, "_id"); ok && v.Kind == core.KindString {
		return v.Str
	}
	return ""
}

func rtRangeKey(k int32) []byte {
	spec := ShardKeySpec{Fields: []string{"k"}, Strategy: ShardRange}
	key, err := spec.Extract(core.Document{{Key: "k", Value: rtInt(k)}})
	if err != nil {
		panic(err)
	}
	return key
}

type fakeCursor struct {
	docs []core.Document
	pos  int
}

type fakeWatch struct {
	events []ChangeEvent
	pos    int
}

func (w *fakeWatch) Next(context.Context) (ChangeEvent, error) {
	if w.pos >= len(w.events) {
		return ChangeEvent{}, io.EOF
	}
	ev := w.events[w.pos]
	w.pos++
	return ev, nil
}
func (w *fakeWatch) Close() error { return nil }

type fakeShard struct {
	id      core.ShardID
	docs    map[string]core.Document
	pending map[core.TxnID]map[string]core.Document
	deleted map[core.TxnID]map[string]bool
	cursors map[int64]*fakeCursor
	events  []ChangeEvent
	nextCur int64
	voteNo  bool
	epoch   uint64
	version uint64
	closed  []int64
	ops     []string
}

type fakeCluster struct {
	mu     sync.Mutex
	store  *MemoryConfigStore
	shards map[core.ShardID]*fakeShard
	clock  uint64
	staleN int
	ns     string
}

func newFakeCluster(t *testing.T) *fakeCluster {
	t.Helper()
	ns := "db.items"
	spec := ShardKeySpec{Fields: []string{"k"}, Strategy: ShardRange}
	cfg := ClusterConfig{
		Version: 1,
		Epoch:   1,
		Shards: map[core.ShardID]ShardInfo{
			1: {ID: 1, Host: "s1"},
			2: {ID: 2, Host: "s2"},
			3: {ID: 3, Host: "s3"},
		},
		Collections: map[string]CollectionConfig{
			ns: {
				Namespace: ns,
				Epoch:     1,
				ShardKey:  spec,
				Chunks: []Chunk{
					{Namespace: ns, Min: nil, Max: rtRangeKey(10), Shard: 1, Epoch: 1},
					{Namespace: ns, Min: rtRangeKey(10), Max: rtRangeKey(20), Shard: 2, Epoch: 1},
					{Namespace: ns, Min: rtRangeKey(20), Max: nil, Shard: 3, Epoch: 1},
				},
			},
		},
		Migrations: map[string]*MigrationState{},
	}
	c := &fakeCluster{
		store:  NewMemoryConfigStore(cfg),
		shards: map[core.ShardID]*fakeShard{},
		ns:     ns,
	}
	for _, id := range []core.ShardID{1, 2, 3} {
		c.shards[id] = &fakeShard{
			id:      id,
			docs:    map[string]core.Document{},
			pending: map[core.TxnID]map[string]core.Document{},
			deleted: map[core.TxnID]map[string]bool{},
			cursors: map[int64]*fakeCursor{},
			epoch:   1,
			version: 1,
		}
	}
	return c
}

func (c *fakeCluster) shard(id core.ShardID) *fakeShard {
	return c.shards[id]
}

func (c *fakeCluster) bumpEpoch() {
	c.mu.Lock()
	defer c.mu.Unlock()
	cfg, _ := c.store.Load()
	cfg.Version++
	cfg.Epoch++
	coll := cfg.Collections[c.ns]
	coll.Epoch++
	for i := range coll.Chunks {
		coll.Chunks[i].Epoch = coll.Epoch
	}
	cfg.Collections[c.ns] = coll
	_ = c.store.CompareAndSwap(cfg.Version-1, cfg)
	for _, sh := range c.shards {
		sh.epoch = coll.Epoch
		sh.version = cfg.Version
	}
}

func (c *fakeCluster) Execute(_ context.Context, id core.ShardID, op ShardOp) (ShardResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.staleN > 0 {
		c.staleN--
		return ShardResult{}, StaleConfigError(op.Version, op.Version+1)
	}
	sh := c.shards[id]
	if sh == nil {
		return ShardResult{}, core.Newf(core.KindNotFound, "unknown shard %d", id)
	}
	sh.ops = append(sh.ops, op.Command)
	if op.Epoch != 0 && op.Epoch != sh.epoch {
		return ShardResult{}, staleChunkEpochError(op.Namespace, op.Epoch, sh.epoch, Chunk{Namespace: op.Namespace, Epoch: sh.epoch, Shard: id})
	}
	switch op.Command {
	case "insert":
		return c.insertLocked(sh, op)
	case "find":
		return c.findLocked(sh, op)
	case "getMore":
		return c.getMoreLocked(sh, op)
	case "count":
		docs := c.visibleLocked(sh, op.TxnID, op.Filter)
		return ShardResult{N: int64(len(docs))}, nil
	case "update":
		return c.updateLocked(sh, op)
	case "delete":
		return c.deleteLocked(sh, op)
	case "aggregate":
		docs := c.visibleLocked(sh, op.TxnID, extractMatchFilter(op.Pipeline))
		out, err := applyPipeline(docs, op.Pipeline)
		return ShardResult{Documents: out, N: int64(len(out))}, err
	default:
		return ShardResult{}, core.Newf(core.KindUnsupported, "fake shard command %s", op.Command)
	}
}

func (c *fakeCluster) insertLocked(sh *fakeShard, op ShardOp) (ShardResult, error) {
	var n int64
	for _, doc := range op.Documents {
		id := rtID(doc)
		if id == "" {
			return ShardResult{}, core.Newf(core.KindValidation, "missing _id")
		}
		if _, exists := c.lookupLocked(sh, op.TxnID, id); exists {
			return ShardResult{}, core.Newf(core.KindDuplicateKey, "duplicate _id %s", id)
		}
		c.writeLocked(sh, op.TxnID, id, doc.Clone(), false)
		c.appendEventLocked(sh, op.Namespace, "insert", doc, op.TxnID)
		n++
	}
	return ShardResult{N: n}, nil
}

func (c *fakeCluster) findLocked(sh *fakeShard, op ShardOp) (ShardResult, error) {
	docs := c.visibleLocked(sh, op.TxnID, op.Filter)
	if len(op.Sort) > 0 {
		sort.SliceStable(docs, func(i, j int) bool {
			return compareDocsBySort(docs[i], docs[j], op.Sort) < 0
		})
	} else {
		sort.SliceStable(docs, func(i, j int) bool { return rtID(docs[i]) < rtID(docs[j]) })
	}
	docs = applySkipLimit(docs, op.Skip, op.Limit)
	res := ShardResult{Documents: cloneDocs(docs), N: int64(len(docs))}
	if op.BatchSize > 0 {
		sh.nextCur++
		cur := &fakeCursor{docs: cloneDocs(docs)}
		sh.cursors[sh.nextCur] = cur
		res.CursorID = sh.nextCur
		if len(docs) > op.BatchSize {
			res.Documents = cloneDocs(docs[:op.BatchSize])
			cur.pos = op.BatchSize
		} else {
			res.Documents = cloneDocs(docs)
			cur.pos = len(docs)
			res.CursorID = 0
			delete(sh.cursors, sh.nextCur)
		}
	}
	return res, nil
}

func (c *fakeCluster) getMoreLocked(sh *fakeShard, op ShardOp) (ShardResult, error) {
	cur, ok := sh.cursors[op.CursorID]
	if !ok {
		return ShardResult{}, core.Newf(core.KindNotFound, "cursor %d not found", op.CursorID)
	}
	batch := op.BatchSize
	if batch <= 0 {
		batch = defaultRouterBatchSize
	}
	end := cur.pos + batch
	if end > len(cur.docs) {
		end = len(cur.docs)
	}
	docs := cloneDocs(cur.docs[cur.pos:end])
	cur.pos = end
	res := ShardResult{Documents: docs, N: int64(len(docs)), CursorID: op.CursorID}
	if cur.pos >= len(cur.docs) {
		res.CursorID = 0
		delete(sh.cursors, op.CursorID)
	}
	return res, nil
}

func (c *fakeCluster) updateLocked(sh *fakeShard, op ShardOp) (ShardResult, error) {
	docs := c.visibleLocked(sh, op.TxnID, op.Filter)
	if !op.Multi && len(docs) > 1 {
		docs = docs[:1]
	}
	var matched, modified int64
	for _, doc := range docs {
		matched++
		next := applyUpdate(doc, op.Update)
		if !docsEqual(doc, next) {
			modified++
		}
		c.writeLocked(sh, op.TxnID, rtID(doc), next, false)
		c.appendEventLocked(sh, op.Namespace, "update", next, op.TxnID)
	}
	var upserted int64
	if matched == 0 && op.Upsert {
		cand := op.Filter.Clone()
		if v, ok := codec.Get(op.Update, "$set"); ok && v.Kind == core.KindDocument {
			for _, f := range v.Doc {
				codec.Set(&cand, f.Key, f.Value.Clone())
			}
		}
		if rtID(cand) == "" {
			if v, ok := codec.Get(op.Filter, "_id"); ok {
				codec.Set(&cand, "_id", v)
			}
		}
		c.writeLocked(sh, op.TxnID, rtID(cand), cand, false)
		c.appendEventLocked(sh, op.Namespace, "insert", cand, op.TxnID)
		upserted = 1
		matched = 0
	}
	return ShardResult{N: matched, NModified: modified, Upserted: upserted}, nil
}

func (c *fakeCluster) deleteLocked(sh *fakeShard, op ShardOp) (ShardResult, error) {
	docs := c.visibleLocked(sh, op.TxnID, op.Filter)
	if op.Limit == 1 && len(docs) > 1 {
		docs = docs[:1]
	}
	var n int64
	for _, doc := range docs {
		c.writeLocked(sh, op.TxnID, rtID(doc), nil, true)
		c.appendEventLocked(sh, op.Namespace, "delete", doc, op.TxnID)
		n++
	}
	return ShardResult{N: n}, nil
}

func (c *fakeCluster) lookupLocked(sh *fakeShard, txnID core.TxnID, id string) (core.Document, bool) {
	if txnID != 0 {
		if sh.deleted[txnID][id] {
			return nil, false
		}
		if doc, ok := sh.pending[txnID][id]; ok {
			return doc.Clone(), true
		}
	}
	doc, ok := sh.docs[id]
	if !ok {
		return nil, false
	}
	return doc.Clone(), true
}

func (c *fakeCluster) visibleLocked(sh *fakeShard, txnID core.TxnID, filter core.Document) []core.Document {
	seen := map[string]core.Document{}
	for id, doc := range sh.docs {
		seen[id] = doc.Clone()
	}
	if txnID != 0 {
		for id := range sh.deleted[txnID] {
			delete(seen, id)
		}
		for id, doc := range sh.pending[txnID] {
			seen[id] = doc.Clone()
		}
	}
	var out []core.Document
	for _, doc := range seen {
		if matchFilter(doc, filter) {
			out = append(out, doc)
		}
	}
	return out
}

func (c *fakeCluster) writeLocked(sh *fakeShard, txnID core.TxnID, id string, doc core.Document, deleted bool) {
	if txnID == 0 {
		if deleted {
			delete(sh.docs, id)
			return
		}
		sh.docs[id] = doc.Clone()
		return
	}
	if sh.pending[txnID] == nil {
		sh.pending[txnID] = map[string]core.Document{}
	}
	if sh.deleted[txnID] == nil {
		sh.deleted[txnID] = map[string]bool{}
	}
	if deleted {
		sh.deleted[txnID][id] = true
		delete(sh.pending[txnID], id)
		return
	}
	sh.pending[txnID][id] = doc.Clone()
	delete(sh.deleted[txnID], id)
}

func (c *fakeCluster) appendEventLocked(sh *fakeShard, ns, op string, doc core.Document, txnID core.TxnID) {
	c.clock++
	ev := ChangeEvent{
		ClusterTime: txn.ClusterTime{Time: c.clock, Inc: 1},
		ShardID:     sh.id,
		Seq:         uint64(len(sh.events) + 1),
		OpIndex:     0,
		Namespace:   ns,
		Operation:   op,
		Document:    doc.Clone(),
	}
	if txnID != 0 {
		ev.TxnID = fmt.Sprintf("%d", txnID)
	}
	sh.events = append(sh.events, ev)
}

func (c *fakeCluster) Prepare(_ context.Context, id core.ShardID, txnID core.TxnID) (txn.Vote, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	sh := c.shards[id]
	if sh.voteNo {
		return txn.VoteNo, nil
	}
	if _, ok := sh.pending[txnID]; !ok && len(sh.deleted[txnID]) == 0 {
		return txn.VoteYes, nil
	}
	return txn.VoteYes, nil
}

func (c *fakeCluster) CommitTxn(_ context.Context, id core.ShardID, txnID core.TxnID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	sh := c.shards[id]
	for delID := range sh.deleted[txnID] {
		delete(sh.docs, delID)
	}
	for docID, doc := range sh.pending[txnID] {
		sh.docs[docID] = doc.Clone()
	}
	delete(sh.pending, txnID)
	delete(sh.deleted, txnID)
	return nil
}

func (c *fakeCluster) AbortTxn(_ context.Context, id core.ShardID, txnID core.TxnID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	sh := c.shards[id]
	delete(sh.pending, txnID)
	delete(sh.deleted, txnID)
	return nil
}

func (c *fakeCluster) CloseCursor(_ context.Context, id core.ShardID, cursorID int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	sh := c.shards[id]
	if _, ok := sh.cursors[cursorID]; ok {
		delete(sh.cursors, cursorID)
		sh.closed = append(sh.closed, cursorID)
	}
	return nil
}

func (c *fakeCluster) Watch(_ context.Context, id core.ShardID, namespace string, after txn.ClusterTime) (ChangeCursor, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	sh := c.shards[id]
	var events []ChangeEvent
	for _, ev := range sh.events {
		if ev.Namespace != namespace {
			continue
		}
		if txn.CompareClusterTime(ev.ClusterTime, after) <= 0 {
			continue
		}
		events = append(events, ev)
	}
	return &fakeWatch{events: events}, nil
}

func (c *fakeCluster) openSubcursors() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, sh := range c.shards {
		n += len(sh.cursors)
	}
	return n
}

func (c *fakeCluster) committedCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, sh := range c.shards {
		n += len(sh.docs)
	}
	return n
}

func (c *fakeCluster) docsOn(id core.ShardID) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.shards[id].docs)
}

func applyUpdate(doc core.Document, update core.Document) core.Document {
	out := doc.Clone()
	if v, ok := codec.Get(update, "$set"); ok && v.Kind == core.KindDocument {
		for _, f := range v.Doc {
			codec.Set(&out, f.Key, f.Value.Clone())
		}
	}
	if v, ok := codec.Get(update, "$inc"); ok && v.Kind == core.KindDocument {
		for _, f := range v.Doc {
			cur, _ := codec.Get(out, f.Key)
			codec.Set(&out, f.Key, core.Value{Kind: core.KindInt64, Int64: valueInt(cur) + valueInt(f.Value)})
		}
	}
	return out
}

func docsEqual(a, b core.Document) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Key != b[i].Key || core.CompareBSON(a[i].Value, b[i].Value) != 0 {
			return false
		}
	}
	return true
}

func newTestRouter(t *testing.T, cluster *fakeCluster) *Router {
	t.Helper()
	r, err := NewRouter(RouterOptions{
		Config:      cluster.store,
		Transport:   cluster,
		MaxRetries:  4,
		Backoff:     time.Millisecond,
		WatchPeriod: 15 * time.Millisecond,
		CursorTTL:   time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func TestRouterTargetedInsertAndFind(t *testing.T) {
	cluster := newFakeCluster(t)
	r := newTestRouter(t, cluster)
	ctx := context.Background()

	ins, err := r.Run(ctx, RouterRequest{
		Namespace: cluster.ns,
		Command:   "insert",
		Documents: []core.Document{rtDoc("a", 3, 1, "x"), rtDoc("b", 12, 1, "x"), rtDoc("c", 25, 1, "y")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if ins.N != 3 {
		t.Fatalf("inserted %d", ins.N)
	}
	if cluster.docsOn(1) != 1 || cluster.docsOn(2) != 1 || cluster.docsOn(3) != 1 {
		t.Fatalf("placement s1=%d s2=%d s3=%d", cluster.docsOn(1), cluster.docsOn(2), cluster.docsOn(3))
	}

	ex, err := r.Run(ctx, RouterRequest{Namespace: cluster.ns, Command: "explain", Filter: core.Document{{Key: "k", Value: rtInt(12)}}})
	if err != nil {
		t.Fatal(err)
	}
	if ex.Explain == nil || ex.Explain.Kind != RouteTargeted || len(ex.Explain.Shards) != 1 || ex.Explain.Shards[0] != 2 {
		t.Fatalf("explain = %+v", ex.Explain)
	}

	found, err := r.Run(ctx, RouterRequest{Namespace: cluster.ns, Command: "find", Filter: core.Document{{Key: "k", Value: rtInt(12)}}})
	if err != nil {
		t.Fatal(err)
	}
	if found.Kind != RouteTargeted || len(found.Shards) != 1 || found.Shards[0] != 2 || len(found.Documents) != 1 || rtID(found.Documents[0]) != "b" {
		t.Fatalf("targeted find = %+v docs=%v", found, found.Documents)
	}
}

func TestRouterScatterMergeSortSkipLimit(t *testing.T) {
	cluster := newFakeCluster(t)
	r := newTestRouter(t, cluster)
	ctx := context.Background()
	docs := []core.Document{
		rtDoc("a", 1, 30, "x"),
		rtDoc("b", 11, 10, "x"),
		rtDoc("c", 21, 20, "x"),
		rtDoc("d", 2, 40, "x"),
		rtDoc("e", 12, 50, "x"),
	}
	if _, err := r.Run(ctx, RouterRequest{Namespace: cluster.ns, Command: "insert", Documents: docs}); err != nil {
		t.Fatal(err)
	}
	got, err := r.Run(ctx, RouterRequest{
		Namespace: cluster.ns,
		Command:   "find",
		Sort:      core.Document{{Key: "n", Value: rtInt(1)}},
		Skip:      1,
		Limit:     2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Kind != RouteScatter || len(got.Shards) != 3 {
		t.Fatalf("expected scatter, got kind=%s shards=%v", got.Kind, got.Shards)
	}
	if len(got.Documents) != 2 || rtID(got.Documents[0]) != "c" || rtID(got.Documents[1]) != "a" {
		t.Fatalf("sorted skip/limit docs = %v", idsOf(got.Documents))
	}
}

func TestRouterCountAndAggregateMerge(t *testing.T) {
	cluster := newFakeCluster(t)
	r := newTestRouter(t, cluster)
	ctx := context.Background()
	docs := []core.Document{
		rtDoc("a", 1, 2, "red"),
		rtDoc("b", 11, 3, "red"),
		rtDoc("c", 21, 4, "blue"),
		rtDoc("d", 4, 5, "blue"),
	}
	if _, err := r.Run(ctx, RouterRequest{Namespace: cluster.ns, Command: "insert", Documents: docs}); err != nil {
		t.Fatal(err)
	}
	cnt, err := r.Run(ctx, RouterRequest{Namespace: cluster.ns, Command: "count"})
	if err != nil {
		t.Fatal(err)
	}
	if cnt.N != 4 || cnt.Kind != RouteScatter {
		t.Fatalf("count = %+v", cnt)
	}
	agg, err := r.Run(ctx, RouterRequest{
		Namespace: cluster.ns,
		Command:   "aggregate",
		Pipeline: []core.Document{
			{{Key: "$group", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
				{Key: "_id", Value: rtStr("$g")},
				{Key: "total", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "$sum", Value: rtStr("$n")}}}},
				{Key: "n", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "$count", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{}}}}}},
			}}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, d := range agg.Documents {
		id, _ := codec.Get(d, "_id")
		total, _ := codec.Get(d, "total")
		got[id.Str] = valueInt(total)
	}
	if got["red"] != 5 || got["blue"] != 9 {
		t.Fatalf("group merge = %+v docs=%v", got, agg.Documents)
	}
	countAgg, err := r.Run(ctx, RouterRequest{
		Namespace: cluster.ns,
		Command:   "aggregate",
		Pipeline:  []core.Document{{{Key: "$count", Value: rtStr("n")}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(countAgg.Documents) != 1 {
		t.Fatalf("count agg docs = %v", countAgg.Documents)
	}
	n, _ := codec.Get(countAgg.Documents[0], "n")
	if valueInt(n) != 4 {
		t.Fatalf("count agg n = %v", n)
	}
}

func TestRouterCrossShardTransactionCommitAndAbort(t *testing.T) {
	cluster := newFakeCluster(t)
	r := newTestRouter(t, cluster)
	ctx := context.Background()

	start, err := r.Run(ctx, RouterRequest{Command: "startTransaction"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Run(ctx, RouterRequest{
		Namespace: cluster.ns,
		Command:   "insert",
		TxnID:     start.TxnID,
		Documents: []core.Document{rtDoc("t1", 2, 1, "x"), rtDoc("t2", 22, 1, "x")},
	}); err != nil {
		t.Fatal(err)
	}
	if cluster.committedCount() != 0 {
		t.Fatalf("uncommitted writes visible: %d", cluster.committedCount())
	}
	if _, err := r.Run(ctx, RouterRequest{Command: "commitTransaction", TxnID: start.TxnID}); err != nil {
		t.Fatal(err)
	}
	if cluster.committedCount() != 2 {
		t.Fatalf("commit count = %d", cluster.committedCount())
	}

	start, err = r.Run(ctx, RouterRequest{Command: "startTransaction"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Run(ctx, RouterRequest{
		Namespace: cluster.ns,
		Command:   "insert",
		TxnID:     start.TxnID,
		Documents: []core.Document{rtDoc("t3", 3, 1, "x"), rtDoc("t4", 23, 1, "x")},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Run(ctx, RouterRequest{Command: "abortTransaction", TxnID: start.TxnID}); err != nil {
		t.Fatal(err)
	}
	if cluster.committedCount() != 2 {
		t.Fatalf("abort leaked writes: %d", cluster.committedCount())
	}

	start, err = r.Run(ctx, RouterRequest{Command: "startTransaction"})
	if err != nil {
		t.Fatal(err)
	}
	cluster.mu.Lock()
	cluster.shards[3].voteNo = true
	cluster.mu.Unlock()
	if _, err := r.Run(ctx, RouterRequest{
		Namespace: cluster.ns,
		Command:   "insert",
		TxnID:     start.TxnID,
		Documents: []core.Document{rtDoc("t5", 4, 1, "x"), rtDoc("t6", 24, 1, "x")},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Run(ctx, RouterRequest{Command: "commitTransaction", TxnID: start.TxnID}); err == nil {
		t.Fatal("expected 2PC abort when a participant votes no")
	}
	if cluster.committedCount() != 2 {
		t.Fatalf("vote-no commit applied writes: %d", cluster.committedCount())
	}
}

func TestRouterStaleConfigRetry(t *testing.T) {
	cluster := newFakeCluster(t)
	r := newTestRouter(t, cluster)
	ctx := context.Background()
	cluster.mu.Lock()
	cluster.staleN = 1
	cluster.mu.Unlock()
	if _, err := r.Run(ctx, RouterRequest{
		Namespace: cluster.ns,
		Command:   "insert",
		Documents: []core.Document{rtDoc("s", 7, 1, "x")},
	}); err != nil {
		t.Fatal(err)
	}
	if cluster.docsOn(1) != 1 {
		t.Fatalf("stale retry did not insert, docs=%d", cluster.docsOn(1))
	}

	if _, err := r.Run(ctx, RouterRequest{
		Namespace: cluster.ns,
		Command:   "insert",
		Documents: []core.Document{rtDoc("s2", 8, 1, "x")},
	}); err != nil {
		t.Fatal(err)
	}
	cluster.bumpEpoch()
	found, err := r.Run(ctx, RouterRequest{Namespace: cluster.ns, Command: "find", Filter: core.Document{{Key: "k", Value: rtInt(8)}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(found.Documents) != 1 {
		t.Fatalf("find after epoch bump = %v", found.Documents)
	}
	if r.ConfigEpoch() < 2 {
		t.Fatalf("router epoch = %d", r.ConfigEpoch())
	}
}

func TestRouterScatterCursorKWayMerge(t *testing.T) {
	cluster := newFakeCluster(t)
	r := newTestRouter(t, cluster)
	ctx := context.Background()
	docs := []core.Document{
		rtDoc("a", 1, 30, "x"),
		rtDoc("b", 11, 10, "x"),
		rtDoc("c", 21, 20, "x"),
		rtDoc("d", 2, 40, "x"),
		rtDoc("e", 12, 50, "x"),
		rtDoc("f", 22, 60, "x"),
	}
	if _, err := r.Run(ctx, RouterRequest{Namespace: cluster.ns, Command: "insert", Documents: docs}); err != nil {
		t.Fatal(err)
	}
	got, err := r.Run(ctx, RouterRequest{
		Namespace: cluster.ns,
		Command:   "find",
		Sort:      core.Document{{Key: "n", Value: rtInt(1)}},
		BatchSize: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Kind != RouteScatter || got.CursorID == 0 {
		t.Fatalf("scatter cursor = %+v", got)
	}
	if ids := idsOf(got.Documents); len(ids) != 2 || ids[0] != "b" || ids[1] != "c" {
		t.Fatalf("first merged batch = %v", idsOf(got.Documents))
	}
	more, err := r.Run(ctx, RouterRequest{Command: "getMore", CursorID: got.CursorID, BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	if ids := idsOf(more.Documents); len(ids) != 2 || ids[0] != "a" || ids[1] != "d" {
		t.Fatalf("second merged batch = %v", ids)
	}
	last, err := r.Run(ctx, RouterRequest{Command: "getMore", CursorID: got.CursorID, BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	if ids := idsOf(last.Documents); len(ids) != 2 || ids[0] != "e" || ids[1] != "f" {
		t.Fatalf("final merged batch = %v", ids)
	}
	if last.CursorID != 0 || r.OpenCursorCount() != 0 || cluster.openSubcursors() != 0 {
		t.Fatalf("cursor not cleaned up: reply=%d open=%d subs=%d", last.CursorID, r.OpenCursorCount(), cluster.openSubcursors())
	}
}

func TestRouterCursorCleanup(t *testing.T) {
	cluster := newFakeCluster(t)
	r := newTestRouter(t, cluster)
	ctx := context.Background()
	var docs []core.Document
	for i := int32(0); i < 6; i++ {
		docs = append(docs, rtDoc(fmt.Sprintf("c%d", i), i+1, i, "x"))
	}
	if _, err := r.Run(ctx, RouterRequest{Namespace: cluster.ns, Command: "insert", Documents: docs}); err != nil {
		t.Fatal(err)
	}
	got, err := r.Run(ctx, RouterRequest{
		Namespace: cluster.ns,
		Command:   "find",
		Sort:      core.Document{{Key: "n", Value: rtInt(1)}},
		BatchSize: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.CursorID == 0 || len(got.Documents) != 2 {
		t.Fatalf("cursor first batch = %+v", got)
	}
	if r.OpenCursorCount() != 1 {
		t.Fatalf("open cursors = %d", r.OpenCursorCount())
	}
	more, err := r.Run(ctx, RouterRequest{Command: "getMore", CursorID: got.CursorID, BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(more.Documents) != 2 {
		t.Fatalf("getMore = %v", idsOf(more.Documents))
	}
	if err := r.KillCursors(ctx, []int64{got.CursorID}); err != nil {
		t.Fatal(err)
	}
	if r.OpenCursorCount() != 0 {
		t.Fatalf("cursor leaked: %d", r.OpenCursorCount())
	}
	if cluster.openSubcursors() != 0 {
		t.Fatalf("sub-cursors leaked: %d", cluster.openSubcursors())
	}
}

func TestRouterMetadataWatchAndDispatch(t *testing.T) {
	cluster := newFakeCluster(t)
	r := newTestRouter(t, cluster)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.Start(ctx)
	before := r.ConfigVersion()
	cluster.bumpEpoch()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && r.ConfigVersion() <= before {
		time.Sleep(10 * time.Millisecond)
	}
	if r.ConfigVersion() <= before {
		t.Fatalf("watcher did not observe version bump %d -> %d", before, r.ConfigVersion())
	}

	raw, err := r.Dispatch(cluster.ns, `{"insert":"items","documents":[{"_id":"z","k":15,"n":1,"g":"x"}]}`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"ok"`) {
		t.Fatalf("dispatch reply = %s", raw)
	}
	if cluster.docsOn(2) != 1 {
		t.Fatalf("dispatch insert routed to shard 2? count=%d", cluster.docsOn(2))
	}
}

func TestRouterChangeStreamMerge(t *testing.T) {
	cluster := newFakeCluster(t)
	r := newTestRouter(t, cluster)
	ctx := context.Background()
	if _, err := r.Run(ctx, RouterRequest{
		Namespace: cluster.ns,
		Command:   "insert",
		Documents: []core.Document{rtDoc("a", 1, 1, "x"), rtDoc("b", 11, 1, "x"), rtDoc("c", 21, 1, "x")},
	}); err != nil {
		t.Fatal(err)
	}
	stream, err := r.Watch(ctx, cluster.ns, txn.ClusterTime{})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var ids []string
	var last txn.ClusterTime
	for i := 0; i < 3; i++ {
		ev, err := stream.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if i > 0 && txn.CompareClusterTime(ev.ClusterTime, last) < 0 {
			t.Fatalf("change stream out of order: %+v after %+v", ev.ClusterTime, last)
		}
		last = ev.ClusterTime
		ids = append(ids, rtID(ev.Document))
	}
	if len(ids) != 3 {
		t.Fatalf("events = %v", ids)
	}
}

func TestRouterUninitializedDispatch(t *testing.T) {
	var r Router
	if _, err := r.Dispatch("db.items", "find"); err == nil {
		t.Fatal("expected uninitialized router error")
	}
}

func idsOf(docs []core.Document) []string {
	out := make([]string, len(docs))
	for i, d := range docs {
		out[i] = rtID(d)
	}
	return out
}
