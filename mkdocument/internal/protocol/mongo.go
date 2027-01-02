package protocol

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// MongoDB wire protocol frontend connection loop (task M5-10).
//
// Framing is in wire.go, strict command parsing/dispatch in dispatch.go and
// handlers_*.go, SCRAM in auth.go, compression in compression.go, cursors in
// cursor.go and error mapping in errorcodes.go. This file owns the connection
// lifecycle: handshake/auth gating, legacy OP_QUERY handshake support, SCRAM
// state transitions, compression negotiation and OP_COMPRESSED replies,
// batched buffered writes, per-connection sessions/cursors, transaction command
// interception (M7-03), panic isolation and graceful cursor cleanup.

// OpCode is a Mongo wire opcode.
type OpCode int32

const (
	OpReply      OpCode = 1
	OpQuery      OpCode = 2004
	OpCompressed OpCode = 2012
	OpMsg        OpCode = 2013
)

// Wire protocol versions advertised in hello. Target: MongoDB 8.0 wire surface
// (maxWireVersion 25) for the command subset documented in docs/COMPATIBILITY.md.
const (
	MinWireVersion int32 = 0
	MaxWireVersion int32 = 25
)

// Engine is the frozen protocol-to-server seam (IMPLEMENTATION_PLAN §0):
// command handlers depend on Engine rather than storage/txn directly.
type Engine interface {
	RunCommand(ctx context.Context, session *Session, db, cmd string, args wireDoc) (wireDoc, error)
}

// Session is the per-connection command state visible to Engine and protocol
// handlers. It is a copyable value (no embedded lock) so REST contexts and
// transaction bookkeeping can carry it by value; SessionManager owns the
// concurrency-safe LogicalSession records separately.
type Session struct {
	ID        SessionID
	TxnNumber uint64
	Cache     map[uint64]CachedReply
	// Cursors is the per-connection cursor registry so blocking Engines can
	// register server-side cursors whose ids are served by local getMore.
	Cursors *CursorRegistry
}

// AuthConfig configures Mongo wire authentication gating.
type AuthConfig struct {
	// Required rejects non-handshake commands until SASL succeeds.
	Required bool
	// Lookup resolves SCRAM-SHA-256 credentials.
	Lookup SCRAMLookup
	// BeginAttempt optionally reserves a throttled attempt.
	BeginAttempt func(username, source string) (func(bool), error)
	// PlainVerify enables PLAIN authentication (when used via direct SASL handling).
	PlainVerify func(username, password string) (bool, error)
	// X509Mapper enables X.509 certificate mapping hooks.
	X509Mapper X509Mapper
	// Transport describes the connection security for PLAIN admission.
	Transport AuthTransport
}

// MongoConfig configures a Mongo wire server/connection loop.
type MongoConfig struct {
	Engine     Engine
	Dispatcher *Dispatcher
	Auth       *AuthConfig
	Sessions   *SessionManager
	Cursors    *CursorRegistry
	// Compressors overrides the advertised server compression algorithms.
	Compressors []Compressor
	// Hello configures advertised topology/build fields on a lazily-created
	// Dispatcher (ignored when Dispatcher or Hello explicitly provided).
	Hello *HelloConfig
	// Now overrides the clock used for hello/status timestamps.
	Now func() time.Time
	// DisableCompressReplies negotiates compression but sends plain replies.
	DisableCompressReplies bool
	// Transactions optionally configures the transaction command handler. When
	// nil the server creates an independent handler.
	Transactions *TransactionHandler
	// OnSession is called once per connection with the session and its cursor
	// registry (useful for tests and graceful shutdown hooks).
	OnSession func(sess *Session, cursors *CursorRegistry)
}

// MongoServer serves Mongo wire connections.
type MongoServer struct {
	Config MongoConfig
	mu     sync.Mutex
	txn    *TransactionHandler
}

// NewMongoServer creates a server with config.
func NewMongoServer(cfg MongoConfig) *MongoServer { return &MongoServer{Config: cfg} }

func (s *MongoServer) now() time.Time {
	if s.Config.Now != nil {
		return s.Config.Now()
	}
	return time.Now()
}

func (s *MongoServer) transactionHandler() *TransactionHandler {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.txn == nil {
		if s.Config.Transactions != nil {
			s.txn = s.Config.Transactions
		} else {
			s.txn = NewTransactionHandler(TransactionConfig{})
		}
	}
	return s.txn
}

// SetTransactions attaches a transaction handler (used by tests/callers that
// inject commit/abort hooks).
func (s *MongoServer) SetTransactions(h *TransactionHandler) {
	s.mu.Lock()
	s.txn = h
	s.mu.Unlock()
}

func (s *MongoServer) advertisedCompressors() []Compressor {
	if len(s.Config.Compressors) > 0 {
		return append([]Compressor(nil), s.Config.Compressors...)
	}
	return SupportedCompressorIDs()
}

func (s *MongoServer) advertisedCompressorNames() []string {
	cs := s.advertisedCompressors()
	out := make([]string, 0, len(cs))
	for _, c := range cs {
		if isSupportedCompressor(c) {
			out = append(out, c.String())
		}
	}
	return out
}

func (s *MongoServer) newDispatcher(cursors *CursorRegistry) *Dispatcher {
	if s.Config.Dispatcher != nil {
		return s.Config.Dispatcher
	}
	var opts []DispatcherOption
	if cursors != nil {
		opts = append(opts, WithCursors(cursors))
	}
	if s.Config.Sessions != nil {
		opts = append(opts, WithSessions(s.Config.Sessions))
	}
	if s.Config.Auth != nil && s.Config.Auth.Lookup != nil {
		opts = append(opts, WithSCRAMLookup(s.Config.Auth.Lookup))
	}
	hello := HelloConfig{}
	if s.Config.Hello != nil {
		hello = *s.Config.Hello
	}
	if len(hello.Compression) == 0 {
		hello.Compression = s.advertisedCompressorNames()
	}
	opts = append(opts, WithHello(&hello))
	return NewDispatcher(s.Config.Engine, opts...)
}

// ServeConnection handles one Mongo-wire connection with default config.
func ServeConnection(stream Stream) error {
	return ServeMongoConnection(context.Background(), stream, MongoConfig{})
}

// ServeMongoConnection serves one Mongo wire connection on stream.
func ServeMongoConnection(ctx context.Context, stream Stream, cfg MongoConfig) error {
	return NewMongoServer(cfg).ServeConnectionContext(ctx, stream)
}

// ServeConnection handles one connection using the server config.
func (s *MongoServer) ServeConnection(stream Stream) error {
	return s.ServeConnectionContext(context.Background(), stream)
}

// ServeConnectionContext handles one connection until EOF, cancellation, or a
// fatal protocol error.
func (s *MongoServer) ServeConnectionContext(ctx context.Context, stream Stream) error {
	if s == nil {
		return core.Newf(core.KindValidation, "nil Mongo server")
	}
	if stream == nil {
		return core.Newf(core.KindValidation, "nil connection stream")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	baseCursors := s.Config.Cursors
	ownsCursors := false
	if baseCursors == nil {
		baseCursors = NewCursorRegistry(DefaultCursorConfig())
		ownsCursors = true
	}
	// Cursors live in a server-wide table so getMore can be served on any
	// connection from the client pool; each connection gets a view that owns
	// only the cursors it opened.
	cursors := baseCursors.view()
	session := &Session{Cache: make(map[uint64]CachedReply), Cursors: cursors}
	c := &mongoConn{
		srv:         s,
		ctx:         ctx,
		stream:      stream,
		writer:      bufio.NewWriterSize(stream, 32*1024),
		session:     session,
		cursors:     cursors,
		ownsCursors: ownsCursors,
		dispatcher:  s.newDispatcher(cursors),
		compressor:  CompNoop,
	}
	if s.Config.OnSession != nil {
		s.Config.OnSession(session, cursors)
	}
	return c.serve()
}

type mongoConn struct {
	srv        *MongoServer
	ctx        context.Context
	stream     Stream
	writer     *bufio.Writer
	dispatcher *Dispatcher

	requestID   int32
	session     *Session
	sessions    *SessionManager
	cursors     *CursorRegistry
	ownsCursors bool
	txn         *TransactionHandler

	authenticated         bool
	compressor            Compressor
	compressionNegotiated bool

	closeOnce sync.Once
}

func (c *mongoConn) serve() (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = core.Newf(core.KindInternal, "mongo connection panic: %v", r)
		}
		c.shutdown()
	}()
	for {
		if err := c.ctx.Err(); err != nil {
			return nil
		}
		msg, rerr := ReadWire(c.stream)
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return nil
			}
			return rerr
		}
		if perr := c.handleMessage(msg); perr != nil {
			return perr
		}
	}
}

func (c *mongoConn) shutdown() {
	c.closeOnce.Do(func() {
		c.transactionHandlerMutex()
		if c.txn != nil {
			c.txn.releaseSession(c.session)
		}
		if c.cursors != nil {
			c.cursors.KillAll()
		}
	})
}

func (c *mongoConn) txnHandler() *TransactionHandler {
	c.transactionHandlerMutex()
	return c.txn
}

func (c *mongoConn) transactionHandlerMutex() {
	if c.txn == nil {
		c.txn = c.srv.transactionHandler()
	}
}

func (c *mongoConn) nextRequestID() int32 {
	c.requestID++
	if c.requestID == 0 {
		c.requestID = 1
	}
	return c.requestID
}

// handleMessage decodes OP_COMPRESSED wrappers and routes OP_MSG / OP_QUERY.
func (c *mongoConn) handleMessage(msg WireMessage) error {
	if msg.Header.OpCode == OpCompressed {
		inner, err := c.unwrapCompressed(msg)
		if err != nil {
			return err
		}
		inner.Header.RequestID = msg.Header.RequestID
		inner.Header.ResponseTo = msg.Header.ResponseTo
		return c.handleMessage(inner)
	}
	switch msg.Header.OpCode {
	case OpMsg:
		return c.handleOpMsg(msg)
	case OpQuery:
		return c.handleOpQuery(msg)
	default:
		return core.Newf(core.KindUnsupported, "unexpected client opcode %d", msg.Header.OpCode)
	}
}

func (c *mongoConn) unwrapCompressed(msg WireMessage) (WireMessage, error) {
	comp := msg.Compressed
	if comp == nil {
		return WireMessage{}, wireInvalid("missing OP_COMPRESSED payload")
	}
	algo, err := CompressorFromID(comp.CompressorID)
	if err != nil {
		return WireMessage{}, err
	}
	maxOut := int(comp.UncompressedSize)
	if maxOut <= 0 || maxOut > core.MaxMessageSizeBytes-WireHeaderSize {
		return WireMessage{}, wireInvalid("invalid OP_COMPRESSED uncompressed size")
	}
	body, err := Decompress(algo, comp.Body, maxOut)
	if err != nil {
		return WireMessage{}, err
	}
	if len(body) != maxOut {
		return WireMessage{}, wireInvalid("OP_COMPRESSED size mismatch")
	}
	raw := make([]byte, WireHeaderSize+len(body))
	binary.LittleEndian.PutUint32(raw[0:], uint32(len(raw)))
	binary.LittleEndian.PutUint32(raw[4:], uint32(msg.Header.RequestID))
	binary.LittleEndian.PutUint32(raw[8:], uint32(msg.Header.ResponseTo))
	binary.LittleEndian.PutUint32(raw[12:], uint32(comp.OriginalOpcode))
	copy(raw[WireHeaderSize:], body)
	return DecodeWire(raw)
}

func (c *mongoConn) handleOpMsg(msg WireMessage) error {
	if msg.Msg == nil || msg.Msg.Body == nil {
		return wireInvalid("missing OP_MSG body")
	}
	doc, err := codec.DecodeBSON(msg.Msg.Body)
	if err != nil {
		return core.Wrap(core.KindCorrupt, err, "OP_MSG body is malformed")
	}
	for _, seq := range msg.Msg.Sequences {
		if seq.Identifier == "" || strings.HasPrefix(seq.Identifier, "$") {
			return wireInvalid("invalid document sequence identifier")
		}
		if _, exists := codec.Get(doc, seq.Identifier); exists {
			return wireInvalid("document sequence duplicates body field " + seq.Identifier)
		}
		vals := make([]core.Value, 0, len(seq.Documents))
		for _, raw := range seq.Documents {
			d, err := codec.DecodeBSON(raw)
			if err != nil {
				return core.Wrap(core.KindCorrupt, err, "malformed document sequence entry")
			}
			vals = append(vals, core.Value{Kind: core.KindDocument, Doc: d})
		}
		doc = append(doc, core.Field{Key: seq.Identifier, Value: core.Value{Kind: core.KindArray, Array: vals}})
	}
	reply, rerr := c.dispatchDoc(doc)
	if rerr != nil {
		return rerr
	}
	// A request with moreToCome set is fire-and-forget: no reply is sent.
	if msg.Msg.Flags&MsgMoreToCome != 0 {
		return nil
	}
	if msg.Msg.Flags&MsgExhaustAllowed != 0 && reply != nil {
		handled, err := c.streamExhaust(msg.Header.RequestID, reply, commandBatchSize(doc))
		if handled || err != nil {
			return err
		}
	}
	return c.sendOpMsg(msg.Header.RequestID, reply)
}

// numericInt64 extracts an integer from a BSON numeric value.
func numericInt64(v core.Value) (int64, bool) {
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

func commandBatchSize(doc core.Document) uint32 {
	if v, ok := codec.Get(doc, "batchSize"); ok {
		if n, ok := numericInt64(v); ok && n > 0 {
			if n > int64(^uint32(0)) {
				n = int64(^uint32(0))
			}
			return uint32(n)
		}
	}
	if v, ok := codec.Get(doc, "cursor"); ok && v.Kind == core.KindDocument {
		if bv, ok := codec.Get(v.Doc, "batchSize"); ok {
			if n, ok := numericInt64(bv); ok && n > 0 {
				if n > int64(^uint32(0)) {
					n = int64(^uint32(0))
				}
				return uint32(n)
			}
		}
	}
	return 0
}

// streamExhaust drives the server side of exhaust cursors: when a client sends
// OP_MSG with exhaustAllowed and the command produced a live cursor, the
// initial reply and all subsequent batches are streamed with the
// moreToCome flag until the cursor is exhausted (final reply without the flag).
func (c *mongoConn) streamExhaust(responseTo int32, firstReply WireDoc, batchSize uint32) (bool, error) {
	if c.cursors == nil || c.dispatcher == nil {
		return false, nil
	}
	replyDoc, err := codec.DecodeBSON(firstReply)
	if err != nil {
		return false, nil
	}
	cv, ok := codec.Get(replyDoc, "cursor")
	if !ok || cv.Kind != core.KindDocument {
		return false, nil
	}
	idv, ok := codec.Get(cv.Doc, "id")
	if !ok {
		return false, nil
	}
	curID, ok := numericInt64(idv)
	if !ok || curID == 0 || !c.cursors.Contains(CursorID(curID)) {
		return false, nil
	}
	ns := ""
	if nsv, ok := codec.Get(cv.Doc, "ns"); ok && nsv.Kind == core.KindString {
		ns = nsv.Str
	}
	if err := c.sendOpMsgFlags(responseTo, firstReply, MsgMoreToCome); err != nil {
		return true, err
	}
	for {
		if err := c.ctx.Err(); err != nil {
			return true, nil
		}
		docs, gerr := c.cursors.GetMoreContext(c.ctx, CursorID(curID), batchSize)
		if gerr != nil {
			return true, c.sendOpMsg(responseTo, errorReplyDoc(garrayCursorError(gerr)))
		}
		active := c.cursors.Contains(CursorID(curID))
		next := make([]core.Value, 0, len(docs))
		for _, raw := range docs {
			sub, derr := codec.DecodeBSON(raw)
			if derr != nil {
				return true, core.Wrap(core.KindCorrupt, derr, "exhaust cursor batch document is malformed")
			}
			next = append(next, core.Value{Kind: core.KindDocument, Doc: sub})
		}
		var id int64
		var flags uint32
		if active {
			id = curID
			flags = MsgMoreToCome
		}
		cursorDoc := core.Document{
			{Key: "id", Value: core.Value{Kind: core.KindInt64, Int64: id}},
			{Key: "ns", Value: core.Value{Kind: core.KindString, Str: ns}},
			{Key: "nextBatch", Value: core.Value{Kind: core.KindArray, Array: next}},
		}
		body := core.Document{
			{Key: "cursor", Value: core.Value{Kind: core.KindDocument, Doc: cursorDoc}},
			{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
		}
		encoded, encErr := codec.EncodeBSON(body)
		if encErr != nil {
			return true, encErr
		}
		if err := c.sendOpMsgFlags(responseTo, WireDoc(encoded), flags); err != nil {
			return true, err
		}
		if !active {
			return true, nil
		}
		if len(docs) == 0 {
			timer := time.NewTimer(5 * time.Millisecond)
			select {
			case <-c.ctx.Done():
				timer.Stop()
				return true, nil
			case <-timer.C:
			}
		}
	}
}

func garrayCursorError(err error) error {
	if core.IsKind(err, core.KindNotFound) || core.IsKind(err, core.KindTimeout) {
		return NewCodeError(CodeCursorNotFound, err.Error())
	}
	return err
}

func (c *mongoConn) handleOpQuery(msg WireMessage) error {
	if msg.Query == nil {
		return wireInvalid("missing OP_QUERY")
	}
	doc, err := codec.DecodeBSON(msg.Query.Query)
	if err != nil {
		return core.Wrap(core.KindCorrupt, err, "OP_QUERY document is malformed")
	}
	cmd := ""
	if len(doc) > 0 {
		cmd = doc[0].Key
	}
	lower := strings.ToLower(cmd)
	if !isPreAuthCommand(lower) && lower != "saslsupportedmechs" && lower != "endsessions" && lower != "refreshsessions" {
		reply := errorReplyDoc(NewCodeError(CodeUnsupportedOpQueryCommand, "OP_QUERY command "+cmd+" is not supported; use OP_MSG"))
		return c.sendOpReply(msg.Header.RequestID, reply)
	}
	reply, rerr := c.dispatchDoc(doc)
	if rerr != nil {
		return rerr
	}
	return c.sendOpReply(msg.Header.RequestID, reply)
}

// dispatchDoc handles one command document and returns an encoded BSON reply.
// Command errors become Mongo error replies; a returned error is a fatal
// protocol/frame error that closes the connection.
func (c *mongoConn) dispatchDoc(doc core.Document) (WireDoc, error) {
	if len(doc) == 0 {
		return nil, wireInvalid("empty command document")
	}
	cmd := doc[0].Key
	lower := strings.ToLower(cmd)
	db := "admin"
	if v, ok := codec.Get(doc, "$db"); ok && v.Kind == core.KindString && v.Str != "" {
		db = v.Str
	}
	// Auth gate: only handshake/ping/SASL commands are allowed pre-auth.
	if c.srv.Config.Auth != nil && c.srv.Config.Auth.Required && !c.authenticated && !isPreAuthCommand(lower) {
		return errorReplyDoc(NewCodeError(CodeUnauthorized, "command "+cmd+" requires authentication")), nil
	}
	// Transaction lifecycle interception (M7-03).
	if c.dispatcher != nil {
		c.transactionHandlerMutex()
	}
	if c.txn != nil {
		handled, reply, err := c.handleTransactionCommand(cmd, lower, db, doc)
		if handled {
			if err != nil {
				return errorReplyDoc(c.decorateError(cmd, doc, err)), nil
			}
			return reply, nil
		}
	}
	if lower == "getmore" {
		if reply, handled, gerr := c.tryFastGetMore(db, doc); handled {
			if gerr != nil {
				return errorReplyDoc(c.decorateError(cmd, doc, gerr)), nil
			}
			return reply, nil
		}
	}
	var replyDoc core.Document
	var err error
	if docIsTransactional(doc) {
		replyDoc, err = c.callTransactionalEngine(db, cmd, doc)
	} else {
		replyDoc, err = c.callDispatcher(db, cmd, doc)
	}
	if err != nil {
		if isSASLCommand(lower) {
			err = NewCodeError(18, "Authentication failed")
		} else {
			err = c.decorateError(cmd, doc, err)
		}
		return errorReplyDoc(err), nil
	}
	if lower == "saslcontinue" || lower == "saslstart" {
		if done, ok := codec.Get(replyDoc, "done"); ok && done.Kind == core.KindBool && done.Bool {
			if lower == "saslcontinue" || !c.authRequired() || true {
				c.authenticated = true
			}
		}
	}
	if lower == "hello" || lower == "ismaster" {
		if comp, ok := codec.Get(replyDoc, "compression"); ok {
			c.applyNegotiatedCompression(comp)
		}
	}
	if lower == "endsessions" {
		// endSessions may remove the connection's session; keep handler state.
	}
	if len(replyDoc) == 0 {
		replyDoc = core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}
	}
	if _, hasOK := codec.Get(replyDoc, "ok"); !hasOK {
		replyDoc = append(core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}, replyDoc...)
	}
	return encodeDoc(replyDoc)
}

// docIsTransactional reports whether doc carries transaction envelope fields
// (autocommit:false or startTransaction). Transactional writes bypass the
// retryable-write dedup path so multiple commands share one txnNumber.
func docIsTransactional(doc core.Document) bool {
	if v, ok := codec.Get(doc, "autocommit"); ok && v.Kind == core.KindBool && !v.Bool {
		return true
	}
	if v, ok := codec.Get(doc, "startTransaction"); ok {
		if v.Kind == core.KindBool && v.Bool {
			return true
		}
		if v.Kind == core.KindDocument {
			return true
		}
	}
	return false
}

// callTransactionalEngine validates a transaction command through the
// Dispatcher parser and forwards it directly to the Engine. This preserves
// strict command validation while avoiding retryable-write reply caching for
// commands inside an open multi-document transaction.
func (c *mongoConn) callTransactionalEngine(db, cmd string, doc core.Document) (replyDoc core.Document, err error) {
	defer func() {
		if r := recover(); r != nil {
			replyDoc = nil
			err = core.Newf(core.KindInternal, "command %q panicked: %v", cmd, r)
		}
	}()
	if c.dispatcher == nil {
		return nil, core.Newf(core.KindInternal, "command dispatcher is not configured")
	}
	req, err := c.dispatcher.Parse(db, doc)
	if err != nil {
		return nil, err
	}
	if c.dispatcher.Engine == nil {
		return nil, core.Newf(core.KindInternal, "command engine is not configured")
	}
	wireArgs, err := encodeWireDoc(req.Args)
	if err != nil {
		return nil, err
	}
	replyBytes, err := c.dispatcher.Engine.RunCommand(c.ctx, c.session, req.DB, req.Command, wireArgs)
	if err != nil {
		return nil, err
	}
	reply, err := codec.DecodeBSON(replyBytes)
	if err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "engine returned malformed BSON reply")
	}
	if _, ok := codec.Get(reply, "ok"); !ok {
		reply = append(core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}, reply...)
	}
	return reply, nil
}

func (c *mongoConn) callDispatcher(db, cmd string, doc core.Document) (replyDoc core.Document, err error) {
	defer func() {
		if r := recover(); r != nil {
			replyDoc = nil
			err = core.Newf(core.KindInternal, "command %q panicked: %v", cmd, r)
		}
	}()
	return c.dispatcher.HandleCommand(c.ctx, c.session, db, cmd, doc)
}

func (c *mongoConn) authRequired() bool {
	return c.srv.Config.Auth != nil && c.srv.Config.Auth.Required
}

func isSASLCommand(lower string) bool { return strings.HasPrefix(lower, "sasl") }

func isPreAuthCommand(lower string) bool {
	switch lower {
	case "hello", "ismaster", "buildinfo", "getparameter", "ping",
		"saslstart", "saslcontinue", "saslsupportedmechs", "logout":
		return true
	}
	return strings.HasPrefix(lower, "sasl")
}

func (c *mongoConn) applyNegotiatedCompression(v core.Value) {
	if v.Kind != core.KindArray || len(v.Array) == 0 {
		return
	}
	first := v.Array[0]
	if first.Kind != core.KindString {
		return
	}
	comp, err := ParseCompressor(first.Str)
	if err != nil || comp == CompNoop {
		return
	}
	// Ensure the negotiated compressor is in the server's advertised set.
	for _, allowed := range c.srv.advertisedCompressors() {
		if allowed == comp {
			c.compressor = comp
			c.compressionNegotiated = true
			return
		}
	}
}

func (c *mongoConn) decorateError(cmd string, doc core.Document, err error) error {
	if c.txn != nil {
		return c.txn.DecorateError(cmd, doc, err)
	}
	return err
}

func (c *mongoConn) writeFrame(frame []byte) error {
	for len(frame) > 0 {
		n, err := c.stream.Write(frame)
		if n > 0 {
			frame = frame[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return core.Newf(core.KindIO, "short write on connection stream")
		}
	}
	return nil
}

func (c *mongoConn) sendOpMsg(responseTo int32, body WireDoc) error {
	return c.sendOpMsgFlags(responseTo, body, 0)
}

func (c *mongoConn) sendOpMsgFlags(responseTo int32, body WireDoc, flags uint32) error {
	reqID := c.nextRequestID()
	raw, err := EncodeWire(WireMessage{
		Header: WireHeader{RequestID: reqID, ResponseTo: responseTo, OpCode: OpMsg},
		Msg:    &WireMsg{Flags: flags, Body: body},
	})
	if err != nil {
		return err
	}
	if err := c.writeReply(OpMsg, raw, reqID, responseTo); err != nil {
		return err
	}
	return c.writer.Flush()
}

func (c *mongoConn) sendOpReply(responseTo int32, body WireDoc) error {
	reqID := c.nextRequestID()
	raw, err := EncodeWire(WireMessage{
		Header: WireHeader{RequestID: reqID, ResponseTo: responseTo, OpCode: OpReply},
		Reply:  &WireReply{Flags: 0, CursorID: 0, StartingFrom: 0, Documents: []WireDoc{body}},
	})
	if err != nil {
		return err
	}
	if err := c.writeReply(OpReply, raw, reqID, responseTo); err != nil {
		return err
	}
	return c.writer.Flush()
}

// writeReply optionally wraps an encoded reply in OP_COMPRESSED and writes it
// through the buffered writer.
func (c *mongoConn) writeReply(opcode OpCode, raw []byte, reqID, responseTo int32) error {
	if c.compressionNegotiated && c.compressor != CompNoop && !c.srv.Config.DisableCompressReplies {
		// Compress the opcode-specific body (everything after the 16-byte header)
		// if it fits the wire message limit.
		body := raw[WireHeaderSize:]
		compressed, err := Compress(c.compressor, body)
		if err == nil {
			raw, err = EncodeWire(WireMessage{
				Header: WireHeader{RequestID: reqID, ResponseTo: responseTo, OpCode: OpCompressed},
				Compressed: &WireCompressed{
					OriginalOpcode:   opcode,
					UncompressedSize: int32(len(body)),
					CompressorID:     c.compressor.ID(),
					Body:             compressed,
				},
			})
			if err != nil {
				return err
			}
		}
	}
	_, err := c.writer.Write(raw)
	return err
}

func encodeDoc(doc core.Document) (WireDoc, error) {
	b, err := codec.EncodeBSON(doc)
	if err != nil {
		return nil, err
	}
	return WireDoc(b), nil
}

// errorReplyDoc maps any error to a BSON Mongo command error reply, preserving
// error labels attached by the transaction handler and normalizing code 18.
func errorReplyDoc(err error) WireDoc {
	reply := NewErrorReply(err)
	if reply.Code == 18 {
		reply.CodeName = "AuthenticationFailed"
	}
	var ce *core.Error
	if errors.As(err, &ce) && ce.Details != nil {
		if raw := ce.Details["error_labels"]; raw != "" {
			for _, label := range strings.Split(raw, ",") {
				label = strings.TrimSpace(label)
				if label != "" {
					reply = reply.WithLabel(label)
				}
			}
		}
	}
	b, encErr := encodeDoc(reply.Document())
	if encErr != nil {
		b, _ = encodeDoc(core.Document{
			{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 0}},
			{Key: "errmsg", Value: core.Value{Kind: core.KindString, Str: "internal error encoding reply"}},
			{Key: "code", Value: core.Value{Kind: core.KindInt32, Int32: CodeLocation1105}},
			{Key: "codeName", Value: core.Value{Kind: core.KindString, Str: "Location1105"}},
		})
	}
	return b
}

// Shared document helpers used by dispatch and transaction handlers.
func docGet(doc core.Document, key string) (core.Value, bool) {
	for i := range doc {
		if doc[i].Key == key {
			return doc[i].Value, true
		}
	}
	return core.Value{}, false
}

func stringArrayValue(vals []string) core.Value {
	arr := make([]core.Value, len(vals))
	for i, s := range vals {
		arr[i] = core.Value{Kind: core.KindString, Str: s}
	}
	return core.Value{Kind: core.KindArray, Array: arr}
}
