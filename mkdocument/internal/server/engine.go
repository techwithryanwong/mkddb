package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/protocol"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/query"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

// docService is the server-side document engine over the disk catalog and
// node-level WAL. It backs protocol.Engine for the Mongo wire frontend and
// reuses the doc.CollectionHandle/index.Manager stack (storage recovery,
// policy hooks, validators, and secondary indexes).
type docService struct {
	node *Node

	mu       sync.Mutex
	handles  map[string]*doc.CollectionHandle
	managers map[string]*index.Manager
	ids      map[string]uint64

	walBatchMu sync.Mutex
	txns       *txnBuffer
}

func newDocService(node *Node) *docService {
	return &docService{
		node:     node,
		handles:  make(map[string]*doc.CollectionHandle),
		managers: make(map[string]*index.Manager),
		ids:      make(map[string]uint64),
		txns:     newTxnBuffer(),
	}
}

func (s *docService) handle(ctx context.Context, db, coll string) (*doc.CollectionHandle, error) {
	if err := core.ValidateNamespace(db, coll); err != nil {
		return nil, err
	}
	key := db + "." + coll
	s.mu.Lock()
	defer s.mu.Unlock()
	if h := s.handles[key]; h != nil {
		return h, nil
	}
	entry, err := s.node.Catalog.GetCollection(db, coll)
	if errors.Is(err, nil) && entry == nil {
		err = core.Newf(core.KindNotFound, "collection %s.%s not found", db, coll)
	}
	if err != nil {
		if !core.IsKind(err, core.KindNotFound) {
			return nil, err
		}
		opts := doc.DefaultCollectionOptions(coll)
		opts.HotMaxBytes = s.node.Config.HotMaxBytes
		opts.DocMaxBytes = s.node.Config.DocMaxBytes
		opts.Durability = s.node.Config.Durability
		opts.AllowWarmTier = true
		if err := s.node.runCatalogDDL(func() error {
			var cerr error
			entry, cerr = s.node.Catalog.CreateCollection(db, coll, opts)
			if cerr != nil && core.IsKind(cerr, core.KindDuplicateKey) {
				entry, cerr = s.node.Catalog.GetCollection(db, coll)
			}
			return cerr
		}); err != nil {
			return nil, err
		}
	}
	if err := s.node.Disk.AttachCollection(key); err != nil {
		return nil, err
	}
	dir, err := s.node.Disk.CollectionDir(key)
	if err != nil {
		return nil, err
	}
	manager, err := index.OpenManager(key, dir, s.node.Disk)
	if err != nil {
		return nil, err
	}
	if s.node.Config.BackgroundMaintenance {
		// Keep index metadata durable alongside checkpoints.
	}
	var validator *doc.Validator
	if entry.Options.Validator != "" {
		validator, err = doc.CompileValidator(entry.Options.Validator)
		if err != nil {
			return nil, err
		}
	}
	collectionID := entry.ID
	h := doc.NewCollectionHandle(key, s.node.Disk, doc.Hooks{
		Index:     manager,
		IndexRead: &indexQueryAdapter{manager: manager},
		Validator: validator,
		Schema:    doc.NewSchemaRegistry(entry.Options.SchemaVersion),
		Oplog:     s.node.oplogHook,
	})
	h.CommitCtx = func(ctx context.Context, change doc.DocumentChange, data []byte) error {
		return s.appendWAL(ctx, collectionID, change, data)
	}
	s.handles[key] = h
	s.managers[key] = manager
	s.ids[key] = collectionID
	return h, nil
}

func (s *docService) managerFor(db, coll string) (*index.Manager, error) {
	if _, err := s.handle(context.Background(), db, coll); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.managers[db+"."+coll], nil
}

func isDocWriteCommand(lower string) bool {
	switch lower {
	case "insert", "update", "delete", "findandmodify":
		return true
	}
	return false
}

// runWriteCommand executes a document mutation inside a single write-batch
// window so hot-tier undo journaling happens once per command rather than once
// per document. Write commands are excluded from periodic checkpoints via the
// node write barrier; independent documents proceed concurrently.
func (s *docService) runWriteCommand(ctx context.Context, db, cmd string, docArgs core.Document, lower string) (protocol.WireDoc, error) {
	s.node.writeBarrier.RLock()
	defer s.node.writeBarrier.RUnlock()
	coll, _ := docArgString(docArgs, cmd)
	key := db + "." + coll
	return s.runWriteCommandLocked(ctx, db, cmd, docArgs, lower, key)
}

func (s *docService) runWriteCommandLocked(ctx context.Context, db, cmd string, docArgs core.Document, lower, key string) (out protocol.WireDoc, outErr error) {
	if s.node.Disk != nil {
		s.node.Disk.BeginWriteBatchFor(key)
	}
	batchCtx, batch := withWalWriteBatch(ctx, s.node)
	defer func() {
		ferr := batch.waitDurable(batchCtx)
		if s.node.Disk != nil {
			// WAL durability is awaited above (one group-commit fsync for
			// balanced); data/tier/history files are flushed by periodic
			// checkpoints, and crash state is rebuilt from the WAL on startup.
			eerr := s.node.Disk.EndWriteBatchFor(key, true)
			if eerr != nil && ferr == nil {
				ferr = eerr
			}
		}
		if ferr != nil && outErr == nil {
			outErr = ferr
			out = nil
		}
	}()
	reply, err := s.executeWriteCommand(batchCtx, db, cmd, docArgs, lower)
	if err != nil {
		return nil, err
	}
	raw, err := codec.EncodeBSON(reply)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "encode command reply")
	}
	return raw, nil
}

func (s *docService) executeWriteCommand(ctx context.Context, db, cmd string, docArgs core.Document, lower string) (core.Document, error) {
	switch lower {
	case "insert":
		return s.cmdInsert(ctx, db, cmd, docArgs)
	case "update":
		return s.cmdUpdate(ctx, db, cmd, docArgs)
	case "delete":
		return s.cmdDelete(ctx, db, cmd, docArgs)
	case "findandmodify":
		return s.cmdFindAndModify(ctx, db, cmd, docArgs)
	}
	return nil, core.Newf(core.KindUnsupported, "command %q is not supported", cmd)
}
func (n *Node) fastDurability() bool {
	return isFastDurability(n.Config.Durability)
}

func (s *docService) fastDurability() bool {
	return s.node.fastDurability()
}

func (s *docService) appendWAL(ctx context.Context, collectionID uint64, change doc.DocumentChange, data []byte) error {
	n := s.node
	var payload wal.Payload
	switch {
	case change.Before == nil:
		payload = wal.InsertPayload{DocID: change.DocID, Version: change.Version, Data: data}
	case change.After == nil:
		payload = wal.DeletePayload{DocID: change.DocID, Version: change.Version}
	default:
		payload = wal.UpdatePayload{DocID: change.DocID, Version: change.Version, PostImage: data}
	}
	record := &wal.Record{
		CollectionID: core.CollectionID(collectionID),
		Type:         payload.RecordType(),
		Payload:      payload.EncodePayload(),
	}
	if batch := walBatchFromContext(ctx); batch != nil {
		batch.add(record)
		return nil
	}
	n.ddlMu.RLock()
	g := n.walGroup
	if g == nil {
		n.ddlMu.RUnlock()
		if n.walErr != nil {
			return n.walErr
		}
		return core.Newf(core.KindInternal, "node WAL is not open")
	}
	p, err := g.submit(record)
	n.ddlMu.RUnlock()
	if err != nil {
		return err
	}
	lsn, err := p.wait(ctx)
	if err != nil {
		return err
	}
	if lsn > 0 {
		for {
			cur := n.lastLSN.Load()
			if uint64(lsn) <= cur || n.lastLSN.CompareAndSwap(cur, uint64(lsn)) {
				break
			}
		}
	}
	return nil
}

// Close checkpoints index managers before storage closes.
func (s *docService) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var errs []error
	for _, m := range s.managers {
		if err := m.Checkpoint(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ttlSweepOnce runs due TTL index sweeps across open collection handles.
func (s *docService) ttlSweepOnce(ctx context.Context, nowMS int64) (uint64, error) {
	s.mu.Lock()
	type pair struct {
		manager *index.Manager
		handle  *doc.CollectionHandle
	}
	var pairs []pair
	for key, h := range s.handles {
		pairs = append(pairs, pair{manager: s.managers[key], handle: h})
	}
	s.mu.Unlock()
	var total uint64
	var errs []error
	for _, p := range pairs {
		if p.manager == nil || p.handle == nil {
			continue
		}
		for _, spec := range p.manager.ListIndexes() {
			if spec.ExpireAfterSecs == nil {
				continue
			}
			sweeper := index.NewTTLSweeper(p.manager, p.handle)
			n, err := sweeper.SweepContext(ctx, nowMS)
			total += n
			if err != nil {
				errs = append(errs, err)
			}
		}
	}
	return total, errors.Join(errs...)
}

func (s *docService) listOpenCollections() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.handles))
	for key := range s.handles {
		out = append(out, key)
	}
	return out
}

func encodeBSONDoc(d core.Document) ([]byte, error) {
	return codec.EncodeBSON(d)
}

func decodeBSONDoc(raw []byte) (core.Document, error) {
	return codec.DecodeBSON(raw)
}

func docArgValue(docArgs core.Document, name string) (core.Value, bool) {
	for _, f := range docArgs {
		if f.Key == name || strings.EqualFold(f.Key, name) {
			return f.Value, true
		}
	}
	return core.Value{}, false
}

func docArgString(docArgs core.Document, name string) (string, bool) {
	v, ok := docArgValue(docArgs, name)
	if !ok || v.Kind != core.KindString {
		return "", false
	}
	return v.Str, true
}

func docArgFilter(docArgs core.Document, name string) (*doc.Filter, error) {
	v, ok := docArgValue(docArgs, name)
	if !ok {
		return doc.ParseFilter("")
	}
	switch v.Kind {
	case core.KindDocument:
		return doc.CompileFilterDocument(v.Doc)
	case core.KindNull:
		return doc.ParseFilter("")
	default:
		return nil, core.Newf(core.KindValidation, "%s must be a document", name)
	}
}

func docArgInt64(docArgs core.Document, name string) (int64, bool) {
	v, ok := docArgValue(docArgs, name)
	if !ok {
		return 0, false
	}
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32), true
	case core.KindInt64:
		return v.Int64, true
	case core.KindDouble:
		return int64(v.Double), true
	default:
		return 0, false
	}
}

func docArgExtendedJSON(docArgs core.Document, name string) string {
	v, ok := docArgValue(docArgs, name)
	if !ok || v.Kind != core.KindDocument {
		return ""
	}
	raw, err := codec.ToExtendedJSON(v.Doc)
	if err != nil {
		return ""
	}
	return raw
}

func toDocArray(docs []core.Document) core.Value {
	vals := make([]core.Value, len(docs))
	for i, d := range docs {
		vals[i] = core.Value{Kind: core.KindDocument, Doc: d}
	}
	return core.Value{Kind: core.KindArray, Array: vals}
}

func okReply(extra ...core.Field) core.Document {
	reply := core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}
	return append(reply, extra...)
}

func cursorReply(db, coll string, docs []core.Document) core.Document {
	cursorDoc := core.Document{
		{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: 0}},
		{Key: "ns", Value: core.Value{Kind: core.KindString, Str: db + "." + coll}},
		{Key: "firstBatch", Value: toDocArray(docs)},
	}
	return okReply(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: cursorDoc}})
}

// RunCommand implements protocol.Engine for the basic CRUD/admin command subset
// supported in standalone mode.
func (s *docService) RunCommand(ctx context.Context, sess *protocol.Session, db, cmd string, args protocol.WireDoc) (protocol.WireDoc, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	docArgs, err := codec.DecodeBSON(args)
	if err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "decode command arguments")
	}
	lower := strings.ToLower(cmd)
	var sid protocol.SessionID
	if sess != nil {
		sid = sess.ID
	}
	switch lower {
	case "starttransaction":
		s.txns.start(sid, db)
		return encodeOK()
	case "aborttransaction":
		s.txns.abort(sid)
		return encodeOK()
	case "committransaction":
		return s.commitTransaction(ctx, sid)
	}
	if isDocWriteCommand(lower) {
		if v, ok := docArgValue(docArgs, "startTransaction"); ok && v.Kind == core.KindBool && v.Bool && sid != (protocol.SessionID{}) {
			s.txns.start(sid, db)
		}
		if sid != (protocol.SessionID{}) && s.txns.active(sid) {
			s.txns.append(sid, db, cmd, docArgs)
			return encodeOK(core.Field{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: 0}})
		}
		return s.runWriteCommand(ctx, db, cmd, docArgs, lower)
	}
	return s.executeCommand(ctx, sess, db, cmd, docArgs, lower)
}

func encodeOK(fields ...core.Field) (protocol.WireDoc, error) {
	reply := okReply(fields...)
	raw, err := codec.EncodeBSON(reply)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "encode command reply")
	}
	return protocol.WireDoc(raw), nil
}

func (s *docService) commitTransaction(ctx context.Context, sid protocol.SessionID) (protocol.WireDoc, error) {
	t := s.txns.take(sid)
	if t == nil {
		return nil, core.Newf(core.KindNotFound, "no such transaction for session")
	}
	var applyErr, endErr, submitErr error
	var pending []*walCommitPending
	s.node.writeBarrier.RLock()
	func() {
		s.walBatchMu.Lock()
		defer s.walBatchMu.Unlock()
		var keys []string
		seen := map[string]bool{}
		if s.node.Disk != nil {
			for _, c := range t.Cmds {
				lower := strings.ToLower(c.Cmd)
				if !isDocWriteCommand(lower) {
					continue
				}
				coll, _ := docArgString(c.Args, c.Cmd)
				key := c.DB + "." + coll
				if !seen[key] {
					seen[key] = true
					keys = append(keys, key)
				}
			}
			for _, key := range keys {
				s.node.Disk.BeginWriteBatchFor(key)
			}
		}
		batchCtx, batch := withWalWriteBatch(ctx, s.node)
		for _, c := range t.Cmds {
			lower := strings.ToLower(c.Cmd)
			if !isDocWriteCommand(lower) {
				if _, err := s.executeCommand(ctx, nil, c.DB, c.Cmd, c.Args, lower); err != nil {
					applyErr = err
					break
				}
				continue
			}
			if _, err := s.executeWriteCommand(batchCtx, c.DB, c.Cmd, c.Args, lower); err != nil {
				applyErr = err
				break
			}
		}
		// Flush hot-tier batch staging and close the batch window before
		// enqueueing the WAL records; enqueue order matches apply order.
		if s.node.Disk != nil {
			for _, key := range keys {
				if eerr := s.node.Disk.EndWriteBatchFor(key, true); eerr != nil {
					endErr = errors.Join(endErr, eerr)
				}
			}
		}
		pending, submitErr = batch.submit(ctx)
	}()
	var waitErr error
	if submitErr == nil {
		waitErr = waitWalPending(ctx, s.node, pending)
	}
	s.node.writeBarrier.RUnlock()
	for _, e := range []error{applyErr, endErr, submitErr, waitErr} {
		if e != nil {
			return nil, e
		}
	}
	return encodeOK()
}

func (s *docService) executeCommand(ctx context.Context, sess *protocol.Session, db, cmd string, docArgs core.Document, lower string) (protocol.WireDoc, error) {
	var reply core.Document
	var err error
	switch lower {
	case "insert":
		reply, err = s.cmdInsert(ctx, db, cmd, docArgs)
	case "find":
		reply, err = s.cmdFind(ctx, db, cmd, docArgs, sess)
	case "aggregate":
		reply, err = s.cmdAggregate(ctx, db, cmd, docArgs, sess)
	case "count":
		reply, err = s.cmdCount(ctx, db, cmd, docArgs)
	case "distinct":
		reply, err = s.cmdDistinct(ctx, db, cmd, docArgs)
	case "collstats":
		reply, err = s.cmdCollStats(ctx, db, cmd, docArgs)
	case "delete":
		reply, err = s.cmdDelete(ctx, db, cmd, docArgs)
	case "update":
		reply, err = s.cmdUpdate(ctx, db, cmd, docArgs)
	case "create":
		coll, _ := docArgString(docArgs, cmd)
		_, err = s.handle(ctx, db, coll)
		reply = okReply()
	case "drop":
		reply, err = s.cmdDrop(ctx, db, cmd, docArgs)
	case "dropdatabase":
		reply, err = s.cmdDropDatabase(ctx, db)
	case "listcollections":
		reply = s.cmdListCollections(db)
	case "listdatabases":
		reply = s.cmdListDatabases()
	case "createindexes":
		reply, err = s.cmdCreateIndexes(ctx, db, cmd, docArgs)
	case "dropindexes":
		reply, err = s.cmdDropIndexes(ctx, db, cmd, docArgs)
	case "listindexes":
		reply, err = s.cmdListIndexes(ctx, db, cmd, docArgs)
	default:
		return nil, core.Newf(core.KindUnsupported, "command %q is not supported by the standalone server engine", cmd)
	}
	if err != nil {
		return nil, err
	}
	raw, err := codec.EncodeBSON(reply)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "encode command reply")
	}
	return protocol.WireDoc(raw), nil
}

func (s *docService) cmdFindAndModify(ctx context.Context, db, cmd string, docArgs core.Document) (core.Document, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "%s requires collection name", cmd)
	}
	h, err := s.handle(ctx, db, coll)
	if err != nil {
		return nil, err
	}
	filter, err := docArgFilter(docArgs, "query")
	if err != nil {
		return nil, err
	}
	uVal, ok := docArgValue(docArgs, "update")
	if !ok || uVal.Kind != core.KindDocument {
		return nil, core.Newf(core.KindValidation, "findAndModify requires update document")
	}
	raw, err := codec.ToExtendedJSON(uVal.Doc)
	if err != nil {
		return nil, err
	}
	spec, err := doc.ParseUpdate(raw, core.SystemClock{})
	if err != nil {
		return nil, err
	}
	returnAfter := false
	if v, ok := docArgValue(docArgs, "new"); ok && v.Kind == core.KindBool {
		returnAfter = v.Bool
	}
	result, err := h.FindOneAndUpdate(ctx, filter, spec, returnAfter)
	if err != nil {
		return nil, err
	}
	reply := core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}
	if result != nil {
		reply = append(reply, core.Field{Key: "value", Value: core.Value{Kind: core.KindDocument, Doc: result}})
		lastErr := core.Document{
			{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
			{Key: "nModified", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		}
		reply = append(reply, core.Field{Key: "lastErrorObject", Value: core.Value{Kind: core.KindDocument, Doc: lastErr}})
	} else {
		reply = append(reply, core.Field{Key: "value", Value: core.Value{Kind: core.KindNull}})
		lastErr := core.Document{{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: 0}}}
		reply = append(reply, core.Field{Key: "lastErrorObject", Value: core.Value{Kind: core.KindDocument, Doc: lastErr}})
	}
	return reply, nil
}

func (s *docService) cmdInsert(ctx context.Context, db, cmd string, docArgs core.Document) (core.Document, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "insert requires collection name")
	}
	h, err := s.handle(ctx, db, coll)
	if err != nil {
		return nil, err
	}
	v, ok := docArgValue(docArgs, "documents")
	if !ok || v.Kind != core.KindArray {
		return nil, core.Newf(core.KindValidation, "insert requires documents array")
	}
	if len(v.Array) > 1 {
		return s.insertBatch(ctx, h, v.Array)
	}
	ids := make([]core.Value, 0, len(v.Array))
	for _, item := range v.Array {
		if item.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "documents entries must be documents")
		}
		id, ierr := h.InsertOwned(ctx, item.Doc)
		if ierr != nil {
			return nil, ierr
		}
		ids = append(ids, id)
	}
	return okReply(
		core.Field{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: int32(len(ids))}},
		core.Field{Key: "insertedIds", Value: core.Value{Kind: core.KindArray, Array: ids}},
	), nil
}

func (s *docService) insertBatch(ctx context.Context, h *doc.CollectionHandle, items []core.Value) (reply core.Document, err error) {
	ids := make([]core.Value, 0, len(items))
	for _, item := range items {
		if item.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "documents entries must be documents")
		}
		id, ierr := h.InsertOwned(ctx, item.Doc)
		if ierr != nil {
			return nil, ierr
		}
		ids = append(ids, id)
	}
	return okReply(
		core.Field{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: int32(len(ids))}},
		core.Field{Key: "insertedIds", Value: core.Value{Kind: core.KindArray, Array: ids}},
	), nil
}

func hasTopLevelText(d core.Document) bool {
	for _, f := range d {
		if f.Key == "$text" {
			return true
		}
	}
	return false
}

func (s *docService) cmdFind(ctx context.Context, db, cmd string, docArgs core.Document, sess *protocol.Session) (core.Document, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "find requires collection name")
	}
	h, err := s.handle(ctx, db, coll)
	if err != nil {
		return nil, err
	}
	filter, err := docArgFilter(docArgs, "filter")
	if err != nil {
		return nil, err
	}
	opts := doc.FindOptions{
		Projection: docArgExtendedJSON(docArgs, "projection"),
		Sort:       docArgExtendedJSON(docArgs, "sort"),
	}
	if fv, ok := docArgValue(docArgs, "filter"); ok && fv.Kind == core.KindDocument {
		opts.FilterDoc = &fv.Doc
		// When a text index answers $text, strip $text from the residual
		// filter so findCursor does not re-tokenize every candidate body.
		if hasTopLevelText(fv.Doc) {
			stripped := make(core.Document, 0, len(fv.Doc))
			for _, f := range fv.Doc {
				if f.Key != "$text" {
					stripped = append(stripped, f)
				}
			}
			if sf, serr := doc.CompileFilterDocument(stripped); serr == nil {
				filter = sf
				filter.FilterDoc = &fv.Doc
			}
		}
	}
	if skip, ok := docArgInt64(docArgs, "skip"); ok && skip > 0 {
		opts.Skip = uint64(skip)
	}
	if limit, ok := docArgInt64(docArgs, "limit"); ok && limit > 0 {
		opts.Limit = uint64(limit)
	}
	cur, err := h.Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	batchSize := int64(101)
	if n, ok := docArgInt64(docArgs, "batchSize"); ok && n > 0 {
		batchSize = n
	}
	single := false
	if v, ok := docArgValue(docArgs, "singleBatch"); ok && v.Kind == core.KindBool {
		single = v.Bool
	}
	return s.streamingCursorReply(ctx, sess, db, coll, cur, batchSize, single)
}

// docCursorSource adapts a doc.Cursor into a protocol.CursorSource so find
// results stream one document at a time instead of materializing the full
// result set in memory.
type docCursorSource struct {
	cur    doc.Cursor
	closed bool
	done   bool
}

func (s *docCursorSource) Next(ctx context.Context) ([]byte, bool, error) {
	if s.closed || s.done {
		return nil, false, nil
	}
	d, ok, err := s.cur.Next(ctx)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		s.done = true
		return nil, false, nil
	}
	raw, err := codec.EncodeBSON(d)
	if err != nil {
		return nil, false, err
	}
	return raw, true, nil
}

func (s *docCursorSource) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	if s.cur != nil {
		return s.cur.Close()
	}
	return nil
}

// streamingCursorReply builds the first batch by pulling at most batchSize
// documents from cur and keeps cur open behind a protocol cursor for getMore.
func (s *docService) streamingCursorReply(ctx context.Context, sess *protocol.Session, db, coll string, cur doc.Cursor, batchSize int64, single bool) (core.Document, error) {
	if batchSize <= 0 {
		batchSize = 101
	}
	first := make([]core.Document, 0, min(batchSize, 1024))
	exhausted := false
	for int64(len(first)) < batchSize {
		d, ok, err := cur.Next(ctx)
		if err != nil {
			_ = cur.Close()
			return nil, err
		}
		if !ok {
			exhausted = true
			break
		}
		first = append(first, d)
	}
	drain := func() error {
		for {
			d, ok, err := cur.Next(ctx)
			if err != nil {
				_ = cur.Close()
				return err
			}
			if !ok {
				return nil
			}
			first = append(first, d)
		}
	}
	var cursorID int64
	switch {
	case exhausted:
		_ = cur.Close()
	case single:
		_ = cur.Close()
	case sess != nil && sess.Cursors != nil:
		if id, err := sess.Cursors.Open(&docCursorSource{cur: cur}); err == nil {
			cursorID = int64(id)
		} else if derr := drain(); derr != nil {
			return nil, derr
		} else {
			_ = cur.Close()
		}
	default:
		if err := drain(); err != nil {
			return nil, err
		}
		_ = cur.Close()
	}
	cursorDoc := core.Document{
		{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: cursorID}},
		{Key: "ns", Value: core.Value{Kind: core.KindString, Str: db + "." + coll}},
		{Key: "firstBatch", Value: toDocArray(first)},
	}
	return okReply(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: cursorDoc}}), nil
}

// cursorReply returns a Mongo cursor response, retaining remaining documents in
// the per-connection cursor registry when the Session exposes one.
func (s *docService) cursorReply(ctx context.Context, sess *protocol.Session, db, coll string, docs []core.Document, batchSize int64, single bool) core.Document {
	if batchSize <= 0 {
		batchSize = 101
	}
	first := docs
	remaining := []core.Document(nil)
	if int64(len(docs)) > batchSize {
		first = docs[:batchSize]
		remaining = docs[batchSize:]
	}
	var cursorID int64
	if !single && len(remaining) > 0 && sess != nil && sess.Cursors != nil {
		items := make([][]byte, 0, len(remaining))
		okEncode := true
		for _, d := range remaining {
			raw, err := codec.EncodeBSON(d)
			if err != nil {
				okEncode = false
				break
			}
			items = append(items, raw)
		}
		if okEncode {
			if id, err := sess.Cursors.Open(protocol.NewSliceSource(items)); err == nil {
				cursorID = int64(id)
			}
		}
		if cursorID == 0 {
			// No cursor registry or open failure: fall back to returning all
			// documents in a single batch.
			first = docs
		}
	} else if single || len(remaining) == 0 {
		first = docs
		if single && int64(len(docs)) > batchSize {
			first = docs[:batchSize]
		}
	}
	cursorDoc := core.Document{
		{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: cursorID}},
		{Key: "ns", Value: core.Value{Kind: core.KindString, Str: db + "." + coll}},
		{Key: "firstBatch", Value: toDocArray(first)},
	}
	return okReply(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: cursorDoc}})
}

func (s *docService) cmdDistinct(ctx context.Context, db, cmd string, docArgs core.Document) (core.Document, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "distinct requires collection name")
	}
	key, ok := docArgString(docArgs, "key")
	if !ok || key == "" {
		return nil, core.Newf(core.KindValidation, "distinct requires key")
	}
	filter, err := docArgFilter(docArgs, "query")
	if err != nil {
		return nil, err
	}
	h, err := s.handle(ctx, db, coll)
	if err != nil {
		return nil, err
	}
	values, err := h.Distinct(ctx, key, filter)
	if err != nil {
		return nil, err
	}
	return okReply(core.Field{Key: "values", Value: core.Value{Kind: core.KindArray, Array: values}}), nil
}

func (s *docService) cmdAggregate(ctx context.Context, db, cmd string, docArgs core.Document, sess *protocol.Session) (core.Document, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "aggregate requires collection name")
	}
	h, err := s.handle(ctx, db, coll)
	if err != nil {
		return nil, err
	}
	pipelineVal, ok := docArgValue(docArgs, "pipeline")
	if !ok {
		return nil, core.Newf(core.KindValidation, "aggregate requires pipeline array")
	}
	stages, err := query.StagesFromValue(pipelineVal)
	if err != nil {
		return nil, err
	}
	emptyFilter, err := doc.ParseFilter("{}")
	if err != nil {
		return nil, err
	}
	scanFilter := emptyFilter
	var scanOpts doc.FindOptions
	pushedMatch := false
	var pushedMatchDoc core.Document
	stageStart := 0
	// Push a leading $match into the collection scan so secondary indexes can
	// satisfy it instead of materializing the entire collection.
	if len(pipelineVal.Array) > 0 && pipelineVal.Array[0].Kind == core.KindDocument {
		if mv, ok := docArgValue(pipelineVal.Array[0].Doc, "$match"); ok && mv.Kind == core.KindDocument {
			fdoc := mv.Doc
			if len(pipelineVal.Array) >= 3 && pipelineVal.Array[1].Kind == core.KindDocument &&
				pipelineVal.Array[2].Kind == core.KindDocument {
				if gv, ok := docArgValue(pipelineVal.Array[1].Doc, "$group"); ok && gv.Kind == core.KindDocument {
					if pm, ok := docArgValue(pipelineVal.Array[2].Doc, "$match"); ok && pm.Kind == core.KindDocument {
						if extra := pushdownPostGroupMatch(pm.Doc, gv.Doc); len(extra) > 0 {
							combined := make(core.Document, 0, len(fdoc)+len(extra))
							combined = append(combined, fdoc...)
							combined = append(combined, extra...)
							fdoc = combined
						}
					}
				}
			}
			if f, ferr := doc.CompileFilterDocument(fdoc); ferr == nil {
				scanFilter = f
				scanOpts.FilterDoc = &fdoc
				stages = stages[1:]
				pushedMatch = true
				pushedMatchDoc = fdoc
				stageStart = 1
			}
		}
	}
	if fields := aggregateSelectFields(scanFilter, pipelineVal.Array, stageStart); fields != nil {
		scanOpts.SelectFields = fields
	}
	// A leading $match followed directly by $group consumes each row before
	// requesting the next one, so the cursor can reuse its document buffer.
	if len(stages) > 0 && stages[0].Kind == query.StageGroup {
		scanOpts.ReuseDoc = true
	}
	opts := query.PipelineOptions{
		Collection: coll,
		Collections: func(ctx context.Context, name string) ([]core.Document, error) {
			targetDB, targetColl := db, name
			if d, c, ok := strings.Cut(name, "."); ok {
				targetDB, targetColl = d, c
			}
			ch, herr := s.handle(ctx, targetDB, targetColl)
			if herr != nil {
				return nil, herr
			}
			return ch.FindAll(ctx, emptyFilter, doc.FindOptions{})
		},
		QueryID: "agg-" + coll,
		NowMS:   time.Now().UnixMilli(),
	}
	var out []core.Document
	usedIndexOnly := false
	if pushedMatch && len(pipelineVal.Array) >= 2 && len(stages) >= 1 && stages[0].Name == "$group" {
		if gv, ok := docArgValue(pipelineVal.Array[1].Doc, "$group"); ok && gv.Kind == core.KindDocument {
			grouped, covered, gerr := s.tryIndexOnlyGroupStream(ctx, h, pushedMatchDoc, gv.Doc, stages[1:], opts)
			if gerr != nil {
				return nil, gerr
			}
			if !covered {
				grouped, covered, gerr = s.tryIndexOnlyGroup(ctx, h, pushedMatchDoc, gv.Doc, stages[1:], opts)
				if gerr != nil {
					return nil, gerr
				}
			}
			if covered {
				out = grouped
				usedIndexOnly = true
			}
		}
	}
	if !usedIndexOnly {
		cur, cerr := h.Find(ctx, scanFilter, scanOpts)
		if cerr != nil {
			return nil, cerr
		}
		defer cur.Close()
		out, err = query.ExecutePipelineStream(ctx, stages, func() (core.Document, bool, error) {
			return cur.Next(ctx)
		}, opts)
		if err != nil {
			return nil, err
		}
	}
	batchSize := int64(101)
	if cv, ok := docArgValue(docArgs, "cursor"); ok && cv.Kind == core.KindDocument {
		if n, ok := docArgInt64(cv.Doc, "batchSize"); ok && n > 0 {
			batchSize = n
		}
	}
	return s.cursorReply(ctx, sess, db, coll, out, batchSize, false), nil
}

// aggregateSelectFields derives the set of top-level document fields needed
// by the leading match and remaining pipeline stages so scans can skip
// decoding large unprojected fields (for example 6 KiB content bodies). It
// returns nil when a stage needs the whole document ($$ROOT, lookups, etc.).
func aggregateSelectFields(filter *doc.Filter, pipeline []core.Value, start int) map[string]bool {
	fields := map[string]bool{"_id": true}
	add := func(path string) {
		if path == "" || strings.HasPrefix(path, "$") {
			return
		}
		if i := strings.IndexByte(path, '.'); i >= 0 {
			path = path[:i]
		}
		if path != "" {
			fields[path] = true
		}
	}
	if filter != nil {
		for _, f := range filter.Fields() {
			add(f)
		}
	}
	var walk func(v core.Value) bool
	walk = func(v core.Value) bool {
		switch v.Kind {
		case core.KindString:
			s := v.Str
			if strings.HasPrefix(s, "$$") {
				return false
			}
			if strings.HasPrefix(s, "$") {
				add(strings.TrimPrefix(s, "$"))
			}
			return true
		case core.KindArray:
			for _, el := range v.Array {
				if !walk(el) {
					return false
				}
			}
		case core.KindDocument:
			for _, f := range v.Doc {
				if !walk(f.Value) {
					return false
				}
			}
		}
		return true
	}
	for i := start; i < len(pipeline); i++ {
		sv := pipeline[i]
		if sv.Kind != core.KindDocument {
			return nil
		}
		for _, f := range sv.Doc {
			switch f.Key {
			case "$lookup", "$graphLookup", "$facet", "$out", "$merge", "$unionWith", "$bucket", "$bucketAuto":
				return nil
			case "$sort":
				if f.Value.Kind == core.KindDocument {
					for _, sf := range f.Value.Doc {
						add(sf.Key)
					}
				}
			}
			if !walk(f.Value) {
				return nil
			}
		}
	}
	return fields
}

// tryIndexOnlyGroup answers a leading-$match + $group (count/group-by-field)
// aggregate directly from decoded index keys without fetching documents. It
// returns covered=false whenever the pipeline or available indexes do not
// satisfy the strict covering conditions, falling back to the streaming path.
func (s *docService) tryIndexOnlyGroup(ctx context.Context, h *doc.CollectionHandle, matchDoc core.Document, groupDoc core.Document, rest []query.PipelineStage, opts query.PipelineOptions) ([]core.Document, bool, error) {
	idVal, ok := docArgValue(groupDoc, "_id")
	if !ok {
		return nil, false, nil
	}
	type keyPart struct {
		name     string
		field    string
		isDate   bool
		datePath string
		unit     string
		binSize  int64
	}
	var parts []keyPart
	singleField := ""
	constGroup := false
	var groupConst core.Value
	if idVal.Kind == core.KindString && len(idVal.Str) >= 2 && idVal.Str[0] == '$' {
		groupPath := strings.TrimPrefix(idVal.Str, "$")
		if groupPath == "" || strings.HasPrefix(groupPath, "$") {
			return nil, false, nil
		}
		singleField = groupPath
		parts = append(parts, keyPart{field: groupPath})
	} else if idVal.Kind != core.KindDocument || len(idVal.Doc) == 0 {
		// Constant group key such as {$group: {_id: 1, n: {$sum: 1}}} used by
		// MongoDB drivers to implement CountDocuments as an aggregation.
		constGroup = true
		groupConst = idVal
	} else if idVal.Kind == core.KindDocument && len(idVal.Doc) > 0 {
		for _, f := range idVal.Doc {
			if f.Value.Kind == core.KindString && len(f.Value.Str) >= 2 && f.Value.Str[0] == '$' {
				path := strings.TrimPrefix(f.Value.Str, "$")
				if path == "" || strings.HasPrefix(path, "$") {
					return nil, false, nil
				}
				parts = append(parts, keyPart{name: f.Key, field: path})
				continue
			}
			if f.Value.Kind == core.KindDocument && len(f.Value.Doc) == 1 && strings.EqualFold(f.Value.Doc[0].Key, "$dateTrunc") {
				arg := f.Value.Doc[0].Value
				if arg.Kind != core.KindDocument {
					return nil, false, nil
				}
				dv, ok := docArgValue(arg.Doc, "date")
				if !ok || dv.Kind != core.KindString || len(dv.Str) < 2 || dv.Str[0] != '$' {
					return nil, false, nil
				}
				uv, ok := docArgValue(arg.Doc, "unit")
				if !ok || uv.Kind != core.KindString {
					return nil, false, nil
				}
				bin := int64(1)
				if bv, ok := docArgValue(arg.Doc, "binSize"); ok {
					n, nok := numericFloatValue(bv)
					if !nok || n < 1 {
						return nil, false, nil
					}
					bin = int64(n)
				}
				unit := strings.ToLower(uv.Str)
				switch unit {
				case "second", "minute", "hour", "day":
				default:
					return nil, false, nil
				}
				parts = append(parts, keyPart{
					name: f.Key, isDate: true, datePath: strings.TrimPrefix(dv.Str, "$"),
					unit: unit, binSize: bin,
				})
				continue
			}
			return nil, false, nil
		}
	} else {
		return nil, false, nil
	}
	type accOut struct {
		name     string
		constant bool
	}
	var accs []accOut
	for _, f := range groupDoc {
		if f.Key == "_id" {
			continue
		}
		if f.Value.Kind != core.KindDocument || len(f.Value.Doc) != 1 {
			return nil, false, nil
		}
		op := f.Value.Doc[0].Key
		arg := f.Value.Doc[0].Value
		switch strings.ToLower(op) {
		case "$sum":
			if arg.IsNumber() {
				fv, _ := numericFloatValue(arg)
				if fv != 1 {
					return nil, false, nil
				}
				accs = append(accs, accOut{name: f.Key, constant: true})
			} else {
				return nil, false, nil
			}
		case "$count":
			if arg.Kind == core.KindDocument && len(arg.Doc) == 0 {
				accs = append(accs, accOut{name: f.Key, constant: true})
			} else {
				return nil, false, nil
			}
		default:
			return nil, false, nil
		}
	}
	if constGroup {
		n, covered, err := h.CountCoveredIndex(ctx, matchDoc)
		if err != nil {
			return nil, false, err
		}
		if !covered {
			return nil, false, nil
		}
		count := int64(n)
		doc := core.Document{{Key: "_id", Value: groupConst}}
		for _, a := range accs {
			v := core.Value{Kind: core.KindInt32, Int32: int32(count)}
			if count > math.MaxInt32 {
				v = core.Value{Kind: core.KindInt64, Int64: count}
			}
			doc = append(doc, core.Field{Key: a.name, Value: v})
		}
		out := []core.Document{doc}
		if len(rest) > 0 {
			rest = append([]query.PipelineStage(nil), rest...)
			out, err = query.ExecutePipeline(ctx, rest, out, opts)
			if err != nil {
				return nil, false, err
			}
		}
		return out, true, nil
	}
	var required []string
	for _, part := range parts {
		if part.isDate {
			required = append(required, part.datePath)
		} else {
			required = append(required, part.field)
		}
	}
	info, rows, covered, err := h.ScanCoveredIndex(ctx, matchDoc, required)
	if err != nil || !covered {
		return nil, false, err
	}
	keyPos := make(map[string]int, len(info.Keys))
	for i, k := range info.Keys {
		keyPos[k.Path] = i
	}
	for _, part := range parts {
		path := part.field
		if part.isDate {
			path = part.datePath
		}
		if _, ok := keyPos[path]; !ok {
			return nil, false, nil
		}
	}
	truncateTS := func(v core.Value, unit string, bin int64) (core.Value, bool) {
		if v.Kind != core.KindDateTime {
			return core.Value{}, false
		}
		step := int64(60000)
		switch unit {
		case "second":
			step = 1000
		case "minute":
			step = 60000
		case "hour":
			step = 3600000
		case "day":
			step = 86400000
		}
		step *= bin
		if step <= 0 {
			return core.Value{}, false
		}
		ms := v.TimeMs
		rem := ms % step
		if rem < 0 {
			rem += step
		}
		return core.Value{Kind: core.KindDateTime, TimeMs: ms - rem}, true
	}
	type grp struct {
		key   core.Value
		count int64
	}
	var groups []*grp
	buckets := make(map[uint64][]*grp)
	scratchDoc := make(core.Document, len(parts))
	for i := range parts {
		scratchDoc[i].Key = parts[i].name
	}
	for _, row := range rows {
		var kv core.Value
		if singleField != "" {
			kv = row[keyPos[singleField]]
			if kv.Kind == core.KindArray {
				return nil, false, nil
			}
		} else {
			for pi, part := range parts {
				if part.isDate {
					ts := row[keyPos[part.datePath]]
					bucket, ok := truncateTS(ts, part.unit, part.binSize)
					if !ok {
						return nil, false, nil
					}
					scratchDoc[pi].Value = bucket
				} else {
					v := row[keyPos[part.field]]
					if v.Kind == core.KindArray {
						return nil, false, nil
					}
					scratchDoc[pi].Value = v
				}
			}
			kv = core.Value{Kind: core.KindDocument, Doc: scratchDoc}
		}
		hsh := core.HashValue(kv)
		var found *grp
		for _, g := range buckets[hsh] {
			if core.EqualBSON(g.key, kv) {
				found = g
				break
			}
		}
		if found == nil {
			keyCopy := kv.Clone()
			if singleField == "" {
				// scratchDoc is reused; clone produces an owned copy already.
			}
			found = &grp{key: keyCopy}
			buckets[hsh] = append(buckets[hsh], found)
			groups = append(groups, found)
		}
		found.count++
	}
	sort.Slice(groups, func(i, j int) bool { return core.CompareBSON(groups[i].key, groups[j].key) < 0 })
	out := make([]core.Document, 0, len(groups))
	for _, g := range groups {
		doc := core.Document{{Key: "_id", Value: g.key}}
		for _, a := range accs {
			var v core.Value
			if g.count >= math.MinInt32 && g.count <= math.MaxInt32 {
				v = core.Value{Kind: core.KindInt32, Int32: int32(g.count)}
			} else {
				v = core.Value{Kind: core.KindInt64, Int64: g.count}
			}
			doc = append(doc, core.Field{Key: a.name, Value: v})
		}
		out = append(out, doc)
	}
	if len(rest) > 0 {
		rest = append([]query.PipelineStage(nil), rest...)
		out, err = query.ExecutePipeline(ctx, rest, out, opts)
		if err != nil {
			return nil, false, err
		}
	}
	return out, true, nil
}

// pushdownPostGroupMatch folds a post-group $match on literal group-key fields
// into the leading scan $match. Only a $match consisting entirely of _id or
// _id.<field> predicates mapped to literal "$path" group keys, with $eq/$in or
// scalar equality values, is eligible. This lets the index bound the scan
// before grouping without changing the aggregate result.
func pushdownPostGroupMatch(matchDoc, groupDoc core.Document) core.Document {
	idVal, ok := docArgValue(groupDoc, "_id")
	if !ok {
		return nil
	}
	fields := map[string]string{}
	if idVal.Kind == core.KindString && len(idVal.Str) >= 2 && idVal.Str[0] == '$' {
		fields["_id"] = idVal.Str[1:]
	} else if idVal.Kind == core.KindDocument {
		for _, f := range idVal.Doc {
			if f.Value.Kind == core.KindString && len(f.Value.Str) >= 2 && f.Value.Str[0] == '$' {
				fields["_id."+f.Key] = f.Value.Str[1:]
			}
		}
	}
	if len(fields) == 0 || len(matchDoc) == 0 {
		return nil
	}
	var out core.Document
	for _, f := range matchDoc {
		path, ok := fields[f.Key]
		if !ok {
			return nil
		}
		switch f.Value.Kind {
		case core.KindDocument:
			for _, op := range f.Value.Doc {
				if op.Key != "$eq" && op.Key != "$in" {
					return nil
				}
			}
		case core.KindArray, core.KindRegex:
			return nil
		}
		out = append(out, core.Field{Key: path, Value: f.Value})
	}
	return out
}

type streamEntryReader interface {
	StreamCoveredIndexEntries(name string, lo, hi []core.Value, snapshot uint64,
		constraints []doc.SecondaryKeyConstraint,
		visit func(segments [][]byte, docID uint64) (bool, error)) error
}

type streamGroupKey struct {
	bucket int64
	level  string
}

// tryIndexOnlyGroupStream handles the common 24h error-rate shape:
// $match + $group{_id:{$dateTrunc, $literalField}, count:{$sum:1}} + rest.
// It streams raw index key segments and accumulates a compact
// map[streamGroupKey]int64 without materializing per-row core.Value tuples,
// group documents, hashes or clones. Unsupported shapes return covered=false.
func (s *docService) tryIndexOnlyGroupStream(ctx context.Context, h *doc.CollectionHandle, matchDoc core.Document, groupDoc core.Document, rest []query.PipelineStage, opts query.PipelineOptions) ([]core.Document, bool, error) {
	idVal, ok := docArgValue(groupDoc, "_id")
	if !ok || idVal.Kind != core.KindDocument || len(idVal.Doc) != 2 {
		return nil, false, nil
	}
	var datePart, litPart core.Field
	hasDate, hasLit := false, false
	for _, f := range idVal.Doc {
		if f.Value.Kind == core.KindDocument && len(f.Value.Doc) == 1 &&
			strings.EqualFold(f.Value.Doc[0].Key, "$dateTrunc") {
			if hasDate {
				return nil, false, nil
			}
			datePart, hasDate = f, true
			continue
		}
		if f.Value.Kind == core.KindString && len(f.Value.Str) >= 2 && f.Value.Str[0] == '$' {
			if hasLit {
				return nil, false, nil
			}
			litPart, hasLit = f, true
			continue
		}
		return nil, false, nil
	}
	if !hasDate || !hasLit {
		return nil, false, nil
	}
	dtArg := datePart.Value.Doc[0].Value
	if dtArg.Kind != core.KindDocument {
		return nil, false, nil
	}
	dv, ok := docArgValue(dtArg.Doc, "date")
	if !ok || dv.Kind != core.KindString || len(dv.Str) < 2 || dv.Str[0] != '$' {
		return nil, false, nil
	}
	uv, ok := docArgValue(dtArg.Doc, "unit")
	if !ok || uv.Kind != core.KindString {
		return nil, false, nil
	}
	step := int64(60000)
	switch strings.ToLower(uv.Str) {
	case "second":
		step = 1000
	case "minute":
		step = 60000
	case "hour":
		step = 3600000
	case "day":
		step = 86400000
	default:
		return nil, false, nil
	}
	if bv, ok := docArgValue(dtArg.Doc, "binSize"); ok {
		n, nok := numericFloatValue(bv)
		if !nok || n < 1 {
			return nil, false, nil
		}
		step *= int64(n)
	}
	datePath, litPath := dv.Str[1:], litPart.Value.Str[1:]
	accName := ""
	for _, f := range groupDoc {
		if f.Key == "_id" {
			continue
		}
		if accName != "" {
			return nil, false, nil
		}
		n, isConst := constantCountAccumulator(f.Value)
		if !isConst {
			return nil, false, nil
		}
		accName = f.Key
		_ = n
	}
	if accName == "" {
		return nil, false, nil
	}
	reader := h.Hooks.IndexRead
	sreader, ok := reader.(streamEntryReader)
	if !ok {
		return nil, false, nil
	}
	name, lo, hi, constraints, keys, snapshot, covered, err := h.CoveringIndexPlan(ctx, matchDoc, []string{datePath, litPath})
	if err != nil || !covered {
		return nil, false, err
	}
	datePos, litPos := -1, -1
	for i, k := range keys {
		if k.Path == datePath {
			datePos = i
		}
		if k.Path == litPath {
			litPos = i
		}
	}
	if datePos < 0 || litPos < 0 {
		return nil, false, nil
	}
	dateMask := byte(0)
	if keys[datePos].Desc {
		dateMask = 0xff
	}
	litMask := byte(0)
	if keys[litPos].Desc {
		litMask = 0xff
	}
	groups := make(map[streamGroupKey]int64, 256)
	seen := make(map[uint64]struct{}, 1024)
	intern := make(map[string]string, 16)
	var litBuf []byte
	err = sreader.StreamCoveredIndexEntries(name, lo, hi, snapshot, constraints, func(segs [][]byte, docID uint64) (bool, error) {
		if len(segs) > 1 {
			if _, dup := seen[docID]; dup {
				return true, nil
			}
			seen[docID] = struct{}{}
		}
		ds, ls := segs[datePos], segs[litPos]
		if len(ds) < 10 || ds[0] != byte(10)^dateMask {
			return true, nil
		}
		var raw [8]byte
		for i := range raw {
			raw[i] = ds[1+i] ^ dateMask
		}
		ms := int64(binary.BigEndian.Uint64(raw[:]) ^ (uint64(1) << 63))
		bucket := (ms / step) * step
		if len(ls) < 3 || ls[0] != byte(4)^litMask {
			return true, nil
		}
		body := ls[1 : len(ls)-1]
		var rawBody []byte
		if litMask == 0 {
			rawBody = body
		} else {
			if cap(litBuf) < len(body) {
				litBuf = make([]byte, len(body))
			}
			rawBody = litBuf[:len(body)]
			for i, b := range body {
				rawBody[i] = b ^ litMask
			}
		}
		var level string
		if bytes.Contains(rawBody, []byte{0, 0xff}) {
			decodeDir := index.Asc
			if litMask != 0 {
				decodeDir = index.Desc
			}
			vals, derr := (index.IndexKey{Bytes: ls}).Decode([]index.SortDir{decodeDir})
			if derr != nil || len(vals) != 1 || vals[0].Kind != core.KindString {
				return true, nil
			}
			level = vals[0].Str
		} else {
			lookup := unsafe.String(unsafe.SliceData(rawBody), len(rawBody))
			if existing, ok := intern[lookup]; ok {
				level = existing
			} else {
				level = string(rawBody)
				intern[level] = level
			}
		}
		groups[streamGroupKey{bucket: bucket, level: level}]++
		return true, nil
	})
	if err != nil {
		return nil, false, err
	}
	out := make([]core.Document, 0, len(groups))
	for k, count := range groups {
		idDoc := make(core.Document, 0, 2)
		for _, f := range idVal.Doc {
			if f.Key == datePart.Key {
				idDoc = append(idDoc, core.Field{Key: f.Key, Value: core.Value{Kind: core.KindDateTime, TimeMs: k.bucket}})
			} else {
				idDoc = append(idDoc, core.Field{Key: f.Key, Value: core.Value{Kind: core.KindString, Str: k.level}})
			}
		}
		out = append(out, core.Document{
			{Key: "_id", Value: core.Value{Kind: core.KindDocument, Doc: idDoc}},
			{Key: accName, Value: core.Value{Kind: core.KindInt64, Int64: count}},
		})
	}
	sort.Slice(out, func(i, j int) bool { return core.CompareBSON(out[i][0].Value, out[j][0].Value) < 0 })
	if len(rest) > 0 {
		out, err = query.ExecutePipeline(ctx, rest, out, opts)
		if err != nil {
			return nil, false, err
		}
	}
	return out, true, nil
}

func constantCountAccumulator(v core.Value) (string, bool) {
	if v.Kind != core.KindDocument || len(v.Doc) != 1 {
		return "", false
	}
	op := strings.ToLower(v.Doc[0].Key)
	arg := v.Doc[0].Value
	switch op {
	case "$sum":
		if arg.IsNumber() {
			f, _ := numericFloatValue(arg)
			if f == 1 {
				return op, true
			}
		}
	case "$count":
		if arg.Kind == core.KindDocument && len(arg.Doc) == 0 {
			return op, true
		}
	}
	return "", false
}

func numericFloatValue(v core.Value) (float64, bool) {
	switch v.Kind {
	case core.KindInt32:
		return float64(v.Int32), true
	case core.KindInt64:
		return float64(v.Int64), true
	case core.KindDouble:
		return v.Double, true
	}
	return 0, false
}

func (s *docService) cmdCount(ctx context.Context, db, cmd string, docArgs core.Document) (core.Document, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "count requires collection name")
	}
	h, err := s.handle(ctx, db, coll)
	if err != nil {
		return nil, err
	}
	filter, err := docArgFilter(docArgs, "query")
	if err != nil {
		return nil, err
	}
	n, err := h.CountDocuments(ctx, filter)
	if err != nil {
		return nil, err
	}
	return okReply(core.Field{Key: "n", Value: core.Value{Kind: core.KindInt64, Int64: int64(n)}}), nil
}

func (s *docService) cmdDelete(ctx context.Context, db, cmd string, docArgs core.Document) (core.Document, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "delete requires collection name")
	}
	h, err := s.handle(ctx, db, coll)
	if err != nil {
		return nil, err
	}
	v, ok := docArgValue(docArgs, "deletes")
	if !ok || v.Kind != core.KindArray {
		return nil, core.Newf(core.KindValidation, "delete requires deletes array")
	}
	var total uint64
	for _, item := range v.Array {
		if item.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "deletes entries must be documents")
		}
		filter, ferr := docArgFilter(item.Doc, "q")
		if ferr != nil {
			return nil, ferr
		}
		limit, _ := docArgInt64(item.Doc, "limit")
		if limit == 0 || limit > 1 {
			for {
				res, derr := h.DeleteOne(ctx, filter)
				if derr != nil {
					return nil, derr
				}
				total += res.DeletedCount
				if res.DeletedCount == 0 || (limit > 1 && total >= uint64(limit)) {
					break
				}
			}
		} else {
			res, derr := h.DeleteOne(ctx, filter)
			if derr != nil {
				return nil, derr
			}
			total += res.DeletedCount
		}
	}
	return okReply(core.Field{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: int32(total)}}), nil
}

func (s *docService) cmdUpdate(ctx context.Context, db, cmd string, docArgs core.Document) (core.Document, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "update requires collection name")
	}
	h, err := s.handle(ctx, db, coll)
	if err != nil {
		return nil, err
	}
	v, ok := docArgValue(docArgs, "updates")
	if !ok || v.Kind != core.KindArray {
		return nil, core.Newf(core.KindValidation, "update requires updates array")
	}
	var matched, modified, upserted uint64
	for _, item := range v.Array {
		if item.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "updates entries must be documents")
		}
		filter, ferr := docArgFilter(item.Doc, "q")
		if ferr != nil {
			return nil, ferr
		}
		uVal, ok := docArgValue(item.Doc, "u")
		if !ok || uVal.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "update u must be an update document")
		}
		raw, eerr := codec.ToExtendedJSON(uVal.Doc)
		if eerr != nil {
			return nil, eerr
		}
		spec, uerr := doc.ParseUpdate(raw, core.SystemClock{})
		if uerr != nil {
			return nil, uerr
		}
		upsertVal, _ := docArgValue(item.Doc, "upsert")
		upsert := upsertVal.Kind == core.KindBool && upsertVal.Bool
		res, uerr := h.UpdateOneWithOptions(ctx, filter, spec, upsert, nil)
		if uerr != nil {
			return nil, uerr
		}
		matched += res.MatchedCount
		modified += res.ModifiedCount
		if res.UpsertedID != nil {
			upserted++
		}
	}
	fields := []core.Field{
		{Key: "n", Value: core.Value{Kind: core.KindInt32, Int32: int32(matched)}},
		{Key: "nModified", Value: core.Value{Kind: core.KindInt32, Int32: int32(modified)}},
	}
	if upserted > 0 {
		fields = append(fields, core.Field{Key: "upserted", Value: core.Value{Kind: core.KindInt32, Int32: int32(upserted)}})
	}
	return okReply(fields...), nil
}

func (s *docService) cmdCollStats(ctx context.Context, db, cmd string, docArgs core.Document) (core.Document, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		coll, ok = docArgString(docArgs, "collStats")
	}
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "collStats requires collection name")
	}
	h, err := s.handle(ctx, db, coll)
	if err != nil {
		return nil, err
	}
	count, _ := h.EstimatedDocumentCount(ctx)
	var disk int64
	if dir, derr := s.node.Disk.CollectionDir(db + "." + coll); derr == nil {
		disk = dirBytes(dir)
	}
	return okReply(
		core.Field{Key: "ns", Value: core.Value{Kind: core.KindString, Str: db + "." + coll}},
		core.Field{Key: "count", Value: core.Value{Kind: core.KindInt64, Int64: int64(count)}},
		core.Field{Key: "size", Value: core.Value{Kind: core.KindInt64, Int64: disk}},
		core.Field{Key: "storageSize", Value: core.Value{Kind: core.KindInt64, Int64: disk}},
		core.Field{Key: "totalIndexSize", Value: core.Value{Kind: core.KindInt64, Int64: 0}},
	), nil
}

func dirBytes(dir string) int64 {
	var total int64
	_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, ierr := d.Info(); ierr == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}

func (s *docService) cmdDrop(ctx context.Context, db, cmd string, docArgs core.Document) (core.Document, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "drop requires collection name")
	}
	key := db + "." + coll
	s.mu.Lock()
	delete(s.handles, key)
	delete(s.managers, key)
	delete(s.ids, key)
	s.mu.Unlock()
	if err := s.node.runCatalogDDL(func() error {
		err := s.node.Catalog.DropCollection(db, coll)
		if core.IsKind(err, core.KindNotFound) {
			return nil
		}
		return err
	}); err != nil {
		return nil, err
	}
	if err := s.node.Disk.DropCollection(key); err != nil && !core.IsKind(err, core.KindNotFound) {
		return nil, err
	}
	return okReply(core.Field{Key: "ns", Value: core.Value{Kind: core.KindString, Str: key}}), nil
}

func (s *docService) cmdDropDatabase(ctx context.Context, db string) (core.Document, error) {
	names := s.node.Catalog.ListCollections(db)
	for _, coll := range names {
		args := core.Document{{Key: "drop", Value: core.Value{Kind: core.KindString, Str: coll}}}
		if _, err := s.cmdDrop(ctx, db, "drop", args); err != nil && !core.IsKind(err, core.KindNotFound) {
			return nil, err
		}
	}
	return okReply(), nil
}

func (s *docService) cmdListCollections(db string) core.Document {
	names := s.node.Catalog.ListCollections(db)
	docs := make([]core.Document, 0, len(names))
	for _, name := range names {
		docs = append(docs, core.Document{
			{Key: "name", Value: core.Value{Kind: core.KindString, Str: name}},
			{Key: "type", Value: core.Value{Kind: core.KindString, Str: "collection"}},
		})
	}
	cursorDoc := core.Document{
		{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: 0}},
		{Key: "ns", Value: core.Value{Kind: core.KindString, Str: db + ".$cmd.listCollections"}},
		{Key: "firstBatch", Value: toDocArray(docs)},
	}
	return okReply(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: cursorDoc}})
}

func (s *docService) cmdListDatabases() core.Document {
	dbs := s.node.Catalog.ListDatabases()
	docs := make([]core.Document, 0, len(dbs))
	for _, name := range dbs {
		docs = append(docs, core.Document{
			{Key: "name", Value: core.Value{Kind: core.KindString, Str: name}},
		})
	}
	return okReply(core.Field{Key: "databases", Value: toDocArray(docs)})
}

func (s *docService) cmdCreateIndexes(ctx context.Context, db, cmd string, docArgs core.Document) (core.Document, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "createIndexes requires collection name")
	}
	mgr, err := s.managerFor(db, coll)
	if err != nil {
		return nil, err
	}
	v, ok := docArgValue(docArgs, "indexes")
	if !ok || v.Kind != core.KindArray {
		return nil, core.Newf(core.KindValidation, "createIndexes requires indexes array")
	}
	for _, item := range v.Array {
		if item.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "index spec must be a document")
		}
		spec, serr := indexSpecFromDocument(item.Doc)
		if serr != nil {
			return nil, serr
		}
		if err := mgr.CreateIndex(spec); err != nil && !core.IsKind(err, core.KindDuplicateKey) {
			return nil, err
		}
	}
	return okReply(core.Field{Key: "numIndexesBefore", Value: core.Value{Kind: core.KindInt32, Int32: 0}}, core.Field{Key: "numIndexesAfter", Value: core.Value{Kind: core.KindInt32, Int32: int32(len(mgr.ListIndexes()))}}), nil
}

func weightInt(v core.Value) int64 {
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32)
	case core.KindInt64:
		return v.Int64
	case core.KindDouble:
		return int64(v.Double)
	}
	return 1
}

func indexSpecFromDocument(d core.Document) (index.IndexSpec, error) {
	name, _ := docArgString(d, "name")
	keyVal, ok := docArgValue(d, "key")
	if !ok || keyVal.Kind != core.KindDocument {
		return index.IndexSpec{}, core.Newf(core.KindValidation, "index spec requires key document")
	}
	spec := index.IndexSpec{Name: name}
	hasText := false
	for _, f := range keyVal.Doc {
		dir := index.Asc
		switch f.Value.Kind {
		case core.KindString:
			if f.Value.Str == "text" {
				hasText = true
			}
		case core.KindInt32:
			if f.Value.Int32 < 0 {
				dir = index.Desc
			}
		case core.KindInt64:
			if f.Value.Int64 < 0 {
				dir = index.Desc
			}
		case core.KindDouble:
			if f.Value.Double < 0 {
				dir = index.Desc
			}
		}
		spec.Keys = append(spec.Keys, index.IndexField{Path: f.Key, Dir: dir})
	}
	if hasText {
		spec.Kind = index.KindText
		if v, ok := docArgValue(d, "weights"); ok && v.Kind == core.KindDocument {
			for _, wf := range v.Doc {
				weight := min(uint32(1<<30), uint32(max(1, int(weightInt(wf.Value)))))
				spec.Weights = append(spec.Weights, index.FieldWeight{Path: wf.Key, Weight: weight})
			}
		}
		if lang, ok := docArgString(d, "default_language"); ok {
			spec.DefaultLanguage = lang
		}
	}
	if v, ok := docArgValue(d, "unique"); ok && v.Kind == core.KindBool {
		spec.Unique = v.Bool
	}
	if v, ok := docArgValue(d, "sparse"); ok && v.Kind == core.KindBool {
		spec.Sparse = v.Bool
	}
	if v, ok := docArgValue(d, "hidden"); ok && v.Kind == core.KindBool {
		spec.Hidden = v.Bool
	}
	if v, ok := docArgValue(d, "partialFilterExpression"); ok {
		if v.Kind != core.KindDocument {
			return index.IndexSpec{}, core.Newf(core.KindValidation, "partialFilterExpression must be a document")
		}
		raw, perr := codec.ToExtendedJSON(v.Doc)
		if perr != nil {
			return index.IndexSpec{}, core.Wrap(core.KindValidation, perr, "encode partialFilterExpression")
		}
		spec.PartialFilter = raw
	}
	if secs, ok := docArgInt64(d, "expireAfterSeconds"); ok {
		spec.ExpireAfterSecs = &secs
	}
	if name == "" && len(spec.Keys) > 0 {
		var parts []string
		for _, k := range spec.Keys {
			dir := "1"
			if k.Dir == index.Desc {
				dir = "-1"
			}
			parts = append(parts, k.Path+"_"+dir)
		}
		spec.Name = strings.Join(parts, "_")
	}
	if err := spec.Validate(); err != nil {
		return index.IndexSpec{}, err
	}
	return spec, nil
}

func (s *docService) cmdDropIndexes(ctx context.Context, db, cmd string, docArgs core.Document) (core.Document, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "dropIndexes requires collection name")
	}
	mgr, err := s.managerFor(db, coll)
	if err != nil {
		return nil, err
	}
	v, ok := docArgValue(docArgs, "index")
	if !ok {
		return nil, core.Newf(core.KindValidation, "dropIndexes requires index")
	}
	switch v.Kind {
	case core.KindString:
		if v.Str == "*" {
			for _, spec := range mgr.ListIndexes() {
				_ = mgr.DropIndex(spec.Name)
			}
		} else if err := mgr.DropIndex(v.Str); err != nil && !core.IsKind(err, core.KindNotFound) {
			return nil, err
		}
	case core.KindArray:
		for _, item := range v.Array {
			if item.Kind == core.KindString {
				if err := mgr.DropIndex(item.Str); err != nil && !core.IsKind(err, core.KindNotFound) {
					return nil, err
				}
			}
		}
	}
	return okReply(), nil
}

func (s *docService) cmdListIndexes(ctx context.Context, db, cmd string, docArgs core.Document) (core.Document, error) {
	coll, ok := docArgString(docArgs, cmd)
	if !ok || coll == "" {
		return nil, core.Newf(core.KindValidation, "listIndexes requires collection name")
	}
	mgr, err := s.managerFor(db, coll)
	if err != nil {
		return nil, err
	}
	specs := mgr.ListIndexes()
	docs := make([]core.Document, 0, len(specs))
	for _, spec := range specs {
		keyDoc := core.Document{}
		for _, k := range spec.Keys {
			v := int32(1)
			if k.Dir == index.Desc {
				v = int32(-1)
			}
			keyDoc = append(keyDoc, core.Field{Key: k.Path, Value: core.Value{Kind: core.KindInt32, Int32: v}})
		}
		d := core.Document{
			{Key: "name", Value: core.Value{Kind: core.KindString, Str: spec.Name}},
			{Key: "key", Value: core.Value{Kind: core.KindDocument, Doc: keyDoc}},
		}
		if spec.Unique {
			d = append(d, core.Field{Key: "unique", Value: core.Value{Kind: core.KindBool, Bool: true}})
		}
		docs = append(docs, d)
	}
	cursorDoc := core.Document{
		{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: 0}},
		{Key: "ns", Value: core.Value{Kind: core.KindString, Str: db + "." + coll + ".$cmd.listIndexes"}},
		{Key: "firstBatch", Value: toDocArray(docs)},
	}
	return okReply(core.Field{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: cursorDoc}}), nil
}

// restoreWAL replays committed node-level WAL records into the freshly opened
// disk engine before any handles are served.
func restoreWAL(disk *storage.DiskEngine, catalog *doc.Catalog, dataDir string) (wal.RecoveryReport, error) {
	names := make(map[uint64]string)
	for _, entry := range catalog.Collections() {
		names[entry.ID] = entry.Database + "." + entry.Name
	}
	walDir := dataDir + "/" + storage.WALDirName
	report, err := wal.Recover(walDir, disk.LastCheckpoint(), func(record *wal.Record) error {
		name, ok := names[uint64(record.CollectionID)]
		if !ok {
			return nil
		}
		var id core.DocID
		var version uint64
		var data []byte
		deleted := false
		switch record.Type {
		case wal.RecInsert:
			p, derr := wal.DecodeInsertPayload(record.Payload)
			if derr != nil {
				return derr
			}
			id, version, data = p.DocID, p.Version, p.Data
		case wal.RecUpdate:
			p, derr := wal.DecodeUpdatePayload(record.Payload)
			if derr != nil {
				return derr
			}
			id, version, data = p.DocID, p.Version, p.PostImage
		case wal.RecDelete:
			p, derr := wal.DecodeDeletePayload(record.Payload)
			if derr != nil {
				return derr
			}
			id, version, deleted = p.DocID, p.Version, true
		default:
			return nil
		}
		old, found, gerr := disk.GetDoc(name, id, storage.SnapshotTS(math.MaxUint64))
		if gerr != nil {
			return gerr
		}
		if found && old.Version >= version {
			return nil
		}
		if deleted {
			_, derr := disk.DeleteDoc(name, id, version)
			return derr
		}
		_, perr := disk.PutDoc(name, &id, data, version)
		return perr
	})
	return report, err
}
