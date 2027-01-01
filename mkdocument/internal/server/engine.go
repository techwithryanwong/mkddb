package server

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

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

	// walBatchDepth suppresses per-document WAL fsyncs during one batched insert
	// command; a single Sync flushes the whole batch (and any interleaved write).
	walBatchMu    sync.Mutex
	walBatchDepth atomic.Int32
	writeMu       sync.Mutex
	writeLocks    map[string]*sync.Mutex
	txns          *txnBuffer
}

func newDocService(node *Node) *docService {
	return &docService{
		node:     node,
		handles:  make(map[string]*doc.CollectionHandle),
		managers: make(map[string]*index.Manager),
		ids:       make(map[string]uint64),
		writeLocks: make(map[string]*sync.Mutex),
		txns:      newTxnBuffer(),
	}
}

func (s *docService) collectionWriteLock(key string) *sync.Mutex {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	m := s.writeLocks[key]
	if m == nil {
		m = &sync.Mutex{}
		s.writeLocks[key] = m
	}
	return m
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
		entry, err = s.node.Catalog.CreateCollection(db, coll, opts)
		if err != nil && core.IsKind(err, core.KindDuplicateKey) {
			entry, err = s.node.Catalog.GetCollection(db, coll)
		} else if err == nil {
			// Catalog DDL appends to the node WAL through its own short-lived
			// handle; reload ours so it resumes at the advanced tail.
			if rerr := s.node.reopenWAL(); rerr != nil {
				return nil, rerr
			}
		}
		if err != nil {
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
	h.Commit = func(change doc.DocumentChange, data []byte) error {
		return s.appendWAL(collectionID, change, data)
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
// per document (avoiding per-write fsync storms).
func (s *docService) runWriteCommand(ctx context.Context, db, cmd string, docArgs core.Document, lower string) (protocol.WireDoc, error) {
	coll, _ := docArgString(docArgs, cmd)
	key := db + "." + coll
	mu := s.collectionWriteLock(key)
	mu.Lock()
	defer mu.Unlock()
	return s.runWriteCommandLocked(ctx, db, cmd, docArgs, lower, key)
}

func (s *docService) runWriteCommandLocked(ctx context.Context, db, cmd string, docArgs core.Document, lower, key string) (protocol.WireDoc, error) {
	if s.node.Disk != nil {
		s.node.Disk.BeginWriteBatchFor(key)
	}
	s.walBatchDepth.Add(1)
	var reply core.Document
	var err error
	defer func() {
		s.walBatchDepth.Add(-1)
		ferr := s.flushWALBatch()
		if s.node.Disk != nil {
			eerr := s.node.Disk.EndWriteBatchFor(key, s.fastDurability())
			if eerr != nil && ferr == nil {
				ferr = eerr
			}
		}
		if ferr != nil && err == nil {
			err = ferr
			reply = nil
		}
	}()
	switch lower {
	case "insert":
		reply, err = s.cmdInsert(ctx, db, cmd, docArgs)
	case "update":
		reply, err = s.cmdUpdate(ctx, db, cmd, docArgs)
	case "delete":
		reply, err = s.cmdDelete(ctx, db, cmd, docArgs)
	case "findandmodify":
		reply, err = s.cmdFindAndModify(ctx, db, cmd, docArgs)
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

func (s *docService) fastDurability() bool {
	d := s.node.Config.Durability
	return d == core.DurabilityFast || d == core.DurabilityEphemeral
}

func (s *docService) appendWAL(collectionID uint64, change doc.DocumentChange, data []byte) error {
	n := s.node
	n.walMu.Lock()
	defer n.walMu.Unlock()
	if n.walErr != nil {
		return n.walErr
	}
	if n.WAL == nil {
		return core.Newf(core.KindInternal, "node WAL is not open")
	}
	var payload wal.Payload
	switch {
	case change.Before == nil:
		payload = wal.InsertPayload{DocID: change.DocID, Version: change.Version, Data: data}
	case change.After == nil:
		payload = wal.DeletePayload{DocID: change.DocID, Version: change.Version}
	default:
		payload = wal.UpdatePayload{DocID: change.DocID, Version: change.Version, PostImage: data}
	}
	lsn, err := n.WAL.Append(&wal.Record{
		CollectionID: core.CollectionID(collectionID),
		Type:         payload.RecordType(),
		Payload:      payload.EncodePayload(),
	})
	if err == nil && s.walBatchDepth.Load() <= 0 && !s.fastDurability() {
		err = n.WAL.Sync()
	}
	if err != nil {
		n.walErr = err
		return err
	}
	n.lastLSN = lsn
	return nil
}

func (s *docService) flushWALBatch() error {
	n := s.node
	n.walMu.Lock()
	defer n.walMu.Unlock()
	if n.walErr != nil {
		return n.walErr
	}
	if n.WAL == nil {
		return core.Newf(core.KindInternal, "node WAL is not open")
	}
	if s.fastDurability() {
		return nil
	}
	if err := n.WAL.Sync(); err != nil {
		n.walErr = err
		return err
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
	s.walBatchMu.Lock()
	defer s.walBatchMu.Unlock()
	for _, c := range t.Cmds {
		lower := strings.ToLower(c.Cmd)
		if !isDocWriteCommand(lower) {
			if _, err := s.executeCommand(ctx, nil, c.DB, c.Cmd, c.Args, lower); err != nil {
				return nil, err
			}
			continue
		}
		coll, _ := docArgString(c.Args, c.Cmd)
		if _, err := s.runWriteCommandLocked(ctx, c.DB, c.Cmd, c.Args, lower, c.DB+"."+coll); err != nil {
			return nil, err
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
	ids := make([]core.Value, 0, len(v.Array))
	if len(v.Array) > 1 {
		return s.insertBatch(ctx, h, v.Array)
	}
	for _, item := range v.Array {
		if item.Kind != core.KindDocument {
			return nil, core.Newf(core.KindValidation, "documents entries must be documents")
		}
		id, ierr := h.InsertOne(ctx, item.Doc)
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
		id, ierr := h.InsertOne(ctx, item.Doc)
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
	// Push a leading $match into the collection scan so secondary indexes can
	// satisfy it instead of materializing the entire collection.
	if len(pipelineVal.Array) > 0 && pipelineVal.Array[0].Kind == core.KindDocument {
		if mv, ok := docArgValue(pipelineVal.Array[0].Doc, "$match"); ok && mv.Kind == core.KindDocument {
			fdoc := mv.Doc
			if f, ferr := doc.CompileFilterDocument(fdoc); ferr == nil {
				scanFilter = f
				scanOpts.FilterDoc = &fdoc
				stages = stages[1:]
			}
		}
	}
	input, err := h.FindAll(ctx, scanFilter, scanOpts)
	if err != nil {
		return nil, err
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
		QueryID:      "agg-" + coll,
		NowMS:        time.Now().UnixMilli(),
		NoCloneInput: true,
	}
	out, err := query.ExecutePipeline(ctx, stages, input, opts)
	if err != nil {
		return nil, err
	}
	batchSize := int64(101)
	if cv, ok := docArgValue(docArgs, "cursor"); ok && cv.Kind == core.KindDocument {
		if n, ok := docArgInt64(cv.Doc, "batchSize"); ok && n > 0 {
			batchSize = n
		}
	}
	return s.cursorReply(ctx, sess, db, coll, out, batchSize, false), nil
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
	if err := s.node.Catalog.DropCollection(db, coll); err != nil && !core.IsKind(err, core.KindNotFound) {
		return nil, err
	} else if err == nil {
		if rerr := s.node.reopenWAL(); rerr != nil {
			return nil, rerr
		}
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
