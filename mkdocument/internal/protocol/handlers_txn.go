package protocol

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Protocol transaction command handling (task M7-03).
//
// MongoDB multi-document transactions are tied to a logical session (lsid) and
// a monotonically increasing txnNumber. The first command carries
// startTransaction:true with autocommit:false; subsequent commands carry
// autocommit:false with the same lsid/txnNumber; commitTransaction and
// abortTransaction end the transaction. This handler owns the per-session
// transaction lifecycle and maps transaction failures to the driver error
// labels TransientTransactionError and UnknownTransactionCommitResult.
//
// The heavy lifting (snapshot/OCC/2PC/replica set commit) lives behind the
// Engine seam. TransactionHandler forwards commands with their original
// arguments, caches the terminal commit/abort reply so retries are idempotent,
// and exposes hooks used by tests to inject conflicts or crashes.

// TransactionState is the lifecycle state of a protocol transaction.
type TransactionState string

const (
	TxnStateInProgress TransactionState = "in_progress"
	TxnStateCommitted  TransactionState = "committed"
	TxnStateAborted    TransactionState = "aborted"
)

// TxnReadConcern is the parsed readConcern of a transaction.
type TxnReadConcern struct {
	Level            string
	AfterClusterTime *uint64
	AtClusterTime    *uint64
}

// TxnWriteConcern is the parsed writeConcern of commitTransaction.
type TxnWriteConcern struct {
	W          int64
	WMajority  bool
	Journal    bool
	WTimeoutMS uint64
}

// TransactionRecord tracks one logical-session transaction.
type TransactionRecord struct {
	ID              SessionID
	TxnNumber       uint64
	DB              string
	State           TransactionState
	FirstCommand    string
	Commands        int
	StartedAt       time.Time
	UpdatedAt       time.Time
	ReadConcern     TxnReadConcern
	HasReadConcern  bool
	WriteConcern    TxnWriteConcern
	HasWriteConcern bool
	CommitReply     []byte
	AbortReply      []byte
	CommitAttempts  int
	UnknownCommit   bool
}

// TransactionConfig configures transaction hooks and expiry.
type TransactionConfig struct {
	// StartHook runs when a transaction is started (after validation, before
	// the first command reaches the Engine).
	StartHook func(ctx context.Context, rec *TransactionRecord) error
	// CommitHook runs before commitTransaction reaches the Engine. Tests use
	// it to inject a crash or conflict; a non-nil error aborts the commit
	// attempt and is mapped to the appropriate retry label.
	CommitHook func(ctx context.Context, rec *TransactionRecord) error
	// AbortHook runs before abortTransaction reaches the Engine.
	AbortHook func(ctx context.Context, rec *TransactionRecord) error
	// MaxDuration aborts transactions that stay open longer than this. Zero
	// uses core.DefaultTxnMaxTime (60s).
	MaxDuration time.Duration
	// Now overrides the clock.
	Now func() time.Time
}

// TransactionHandler tracks protocol transaction state. It is safe for
// concurrent use across connections.
type TransactionHandler struct {
	cfg TransactionConfig

	mu   sync.Mutex
	txs  map[txnKey]*TransactionRecord
	nowF func() time.Time
}

type txnKey struct {
	id  SessionID
	txn uint64
}

// NewTransactionHandler creates a transaction handler.
func NewTransactionHandler(cfg TransactionConfig) *TransactionHandler {
	h := &TransactionHandler{cfg: cfg, txs: make(map[txnKey]*TransactionRecord)}
	if cfg.MaxDuration <= 0 {
		h.cfg.MaxDuration = core.DefaultTxnMaxTime
	}
	if cfg.Now != nil {
		h.nowF = cfg.Now
	}
	return h
}

func (h *TransactionHandler) now() time.Time {
	if h.nowF != nil {
		return h.nowF()
	}
	return time.Now()
}

// SetClock overrides the handler clock (tests).
func (h *TransactionHandler) SetClock(fn func() time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.nowF = fn
}

// Lookup returns a copy of the transaction record, if known.
func (h *TransactionHandler) Lookup(id SessionID, txnNumber uint64) (TransactionRecord, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	rec, ok := h.txs[txnKey{id, txnNumber}]
	if !ok {
		return TransactionRecord{}, false
	}
	return copyTxnRecord(rec), true
}

// ActiveCount returns the number of in-progress transactions.
func (h *TransactionHandler) ActiveCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, rec := range h.txs {
		if rec.State == TxnStateInProgress {
			n++
		}
	}
	return n
}

func copyTxnRecord(rec *TransactionRecord) TransactionRecord {
	cp := *rec
	cp.CommitReply = append([]byte(nil), rec.CommitReply...)
	cp.AbortReply = append([]byte(nil), rec.AbortReply...)
	if rec.ReadConcern.AfterClusterTime != nil {
		v := *rec.ReadConcern.AfterClusterTime
		cp.ReadConcern.AfterClusterTime = &v
	}
	if rec.ReadConcern.AtClusterTime != nil {
		v := *rec.ReadConcern.AtClusterTime
		cp.ReadConcern.AtClusterTime = &v
	}
	return cp
}

type parsedTxn struct {
	id            SessionID
	hasLsid       bool
	txnNumber     uint64
	hasTxnNumber  bool
	autocommit    bool
	hasAutocommit bool
	startTxn      bool
	readConcern   TxnReadConcern
	hasRC         bool
	writeConcern  TxnWriteConcern
	hasWC         bool
}

func txnValueInt64(v core.Value) (int64, error) {
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32), nil
	case core.KindInt64:
		return v.Int64, nil
	case core.KindDouble:
		if float64(int64(v.Double)) == v.Double {
			return int64(v.Double), nil
		}
	case core.KindTimestamp:
		return int64(v.Timestamp), nil
	}
	return 0, core.Newf(core.KindValidation, "expected an integer")
}

func parseSessionIDDoc(doc core.Document) (SessionID, error) {
	v, ok := docGet(doc, "id")
	if !ok {
		return SessionID{}, core.Newf(core.KindValidation, "lsid missing id")
	}
	if v.Kind != core.KindBinary || len(v.Bytes) != 16 {
		return SessionID{}, core.Newf(core.KindValidation, "lsid.id must be a 16-byte UUID binary")
	}
	var id SessionID
	copy(id[:], v.Bytes)
	if err := ValidateSessionID(id); err != nil {
		return SessionID{}, err
	}
	return id, nil
}

func parseTxnFields(doc core.Document) (parsedTxn, error) {
	var p parsedTxn
	if v, ok := docGet(doc, "lsid"); ok {
		if v.Kind != core.KindDocument {
			return p, core.Newf(core.KindValidation, "lsid must be a document").WithDetail("code_scope", "mongo").WithDetail("mongo_code", "2")
		}
		id, err := parseSessionIDDoc(v.Doc)
		if err != nil {
			return p, err
		}
		p.id = id
		p.hasLsid = true
	}
	if v, ok := docGet(doc, "txnNumber"); ok {
		n, err := txnValueInt64(v)
		if err != nil || n < 0 {
			return p, core.Newf(core.KindValidation, "txnNumber must be a non-negative integer")
		}
		p.txnNumber = uint64(n)
		p.hasTxnNumber = true
	}
	if v, ok := docGet(doc, "autocommit"); ok {
		if v.Kind != core.KindBool {
			return p, core.Newf(core.KindValidation, "autocommit must be a boolean")
		}
		p.autocommit = v.Bool
		p.hasAutocommit = true
	}
	if v, ok := docGet(doc, "startTransaction"); ok {
		switch v.Kind {
		case core.KindBool:
			p.startTxn = v.Bool
		case core.KindDocument:
			p.startTxn = true
		default:
			return p, core.Newf(core.KindValidation, "startTransaction must be a boolean")
		}
	}
	if v, ok := docGet(doc, "readConcern"); ok {
		rc, err := parseTxnReadConcern(v)
		if err != nil {
			return p, err
		}
		p.readConcern = rc
		p.hasRC = true
	}
	if v, ok := docGet(doc, "writeConcern"); ok {
		wc, err := parseTxnWriteConcern(v)
		if err != nil {
			return p, err
		}
		p.writeConcern = wc
		p.hasWC = true
	}
	return p, nil
}

func parseTxnReadConcern(v core.Value) (TxnReadConcern, error) {
	if v.Kind != core.KindDocument {
		return TxnReadConcern{}, core.Newf(core.KindValidation, "readConcern must be a document")
	}
	var rc TxnReadConcern
	if lv, ok := docGet(v.Doc, "level"); ok {
		if lv.Kind != core.KindString {
			return rc, core.Newf(core.KindValidation, "readConcern.level must be a string")
		}
		switch lv.Str {
		case "local", "majority", "snapshot", "linearizable", "available":
			rc.Level = lv.Str
		default:
			return rc, core.Newf(core.KindValidation, "unsupported readConcern level %q", lv.Str)
		}
	}
	if tv, ok := docGet(v.Doc, "afterClusterTime"); ok {
		n, err := txnValueInt64(tv)
		if err != nil || n < 0 {
			return rc, core.Newf(core.KindValidation, "readConcern.afterClusterTime must be a non-negative timestamp")
		}
		u := uint64(n)
		rc.AfterClusterTime = &u
	}
	if tv, ok := docGet(v.Doc, "atClusterTime"); ok {
		n, err := txnValueInt64(tv)
		if err != nil || n < 0 {
			return rc, core.Newf(core.KindValidation, "readConcern.atClusterTime must be a non-negative timestamp")
		}
		u := uint64(n)
		rc.AtClusterTime = &u
	}
	for _, f := range v.Doc {
		switch f.Key {
		case "level", "afterClusterTime", "atClusterTime":
		default:
			return rc, core.Newf(core.KindValidation, "unknown readConcern field %q", f.Key)
		}
	}
	return rc, nil
}

func parseTxnWriteConcern(v core.Value) (TxnWriteConcern, error) {
	if v.Kind != core.KindDocument {
		return TxnWriteConcern{}, core.Newf(core.KindValidation, "writeConcern must be a document")
	}
	wc := TxnWriteConcern{WMajority: false, Journal: false}
	for _, f := range v.Doc {
		switch f.Key {
		case "w":
			switch f.Value.Kind {
			case core.KindInt32:
				if f.Value.Int32 < 0 {
					return wc, core.Newf(core.KindValidation, "writeConcern.w must be non-negative")
				}
				wc.W = int64(f.Value.Int32)
			case core.KindInt64:
				if f.Value.Int64 < 0 {
					return wc, core.Newf(core.KindValidation, "writeConcern.w must be non-negative")
				}
				wc.W = f.Value.Int64
			case core.KindDouble:
				n := int64(f.Value.Double)
				if f.Value.Double < 0 || float64(n) != f.Value.Double {
					return wc, core.Newf(core.KindValidation, "writeConcern.w must be a non-negative integer")
				}
				wc.W = n
			case core.KindString:
				if f.Value.Str == "majority" {
					wc.WMajority = true
				} else {
					return wc, core.Newf(core.KindValidation, "unsupported writeConcern w %q", f.Value.Str)
				}
			default:
				return wc, core.Newf(core.KindValidation, "writeConcern.w must be a number or \"majority\"")
			}
		case "j":
			if f.Value.Kind != core.KindBool {
				return wc, core.Newf(core.KindValidation, "writeConcern.j must be a boolean")
			}
			wc.Journal = f.Value.Bool
		case "wtimeout":
			n, err := txnValueInt64(f.Value)
			if err != nil || n < 0 {
				return wc, core.Newf(core.KindValidation, "writeConcern.wtimeout must be a non-negative integer")
			}
			wc.WTimeoutMS = uint64(n)
		default:
			return wc, core.Newf(core.KindValidation, "unknown writeConcern field %q", f.Key)
		}
	}
	return wc, nil
}

func noSuchTransaction(msg string) error {
	return &core.Error{
		Kind: core.KindNotFound,
		Msg:  msg,
		Details: map[string]string{
			"resource":   "transaction",
			"mongo_code": "251",
		},
	}
}

func transactionTooOld(msg string) error {
	return &core.Error{
		Kind:    core.KindTimeout,
		Msg:     msg,
		Details: map[string]string{"mongo_code": "244"},
	}
}

// handleTransactionCommand participates in command dispatch. It returns
// handled=false when the command should proceed unchanged to the Engine.
func (c *mongoConn) handleTransactionCommand(cmd, lower, db string, doc core.Document) (handled bool, reply WireDoc, err error) {
	h := c.txnHandler()
	if h == nil {
		return false, nil, nil
	}
	info, perr := parseTxnFields(doc)
	isCommit := lower == "committransaction"
	isAbort := lower == "aborttransaction"
	if perr != nil {
		if isCommit || isAbort || info.hasLsid || info.hasTxnNumber || info.hasAutocommit || info.startTxn {
			return true, nil, perr
		}
		return false, nil, nil
	}
	if isCommit {
		return h.commitTransaction(c, db, doc, info)
	}
	if isAbort {
		return h.abortTransaction(c, db, doc, info)
	}
	// Determine whether this command participates in a transaction.
	inTxn := info.startTxn || (info.hasAutocommit && !info.autocommit)
	if info.startTxn {
		if !info.hasLsid || !info.hasTxnNumber {
			return true, nil, core.Newf(core.KindValidation, "startTransaction requires lsid and txnNumber")
		}
		if !info.hasAutocommit || info.autocommit {
			return true, nil, core.Newf(core.KindValidation, "startTransaction requires autocommit:false")
		}
		handledErr := h.beginTransaction(c, db, cmd, info)
		if handledErr != nil {
			return true, nil, handledErr
		}
		return false, nil, nil
	}
	if inTxn {
		if !info.hasLsid || !info.hasTxnNumber {
			return true, nil, core.Newf(core.KindValidation, "transaction commands require lsid and txnNumber")
		}
		if err := h.continueTransaction(c, db, info); err != nil {
			return true, nil, err
		}
		return false, nil, nil
	}
	// Non-transaction command that carries an lsid/txnNumber (retryable write
	// or session metadata). Validate session ids and preserve fields for Engine.
	if info.hasLsid && c.sessions != nil {
		if _, err := c.sessions.GetOrCreate(info.id); err != nil {
			return true, nil, err
		}
	}
	if info.hasLsid {
		c.session.ID = info.id
	}
	return false, nil, nil
}

func (c *mongoConn) bindSession(id SessionID) error {
	if c.sessions != nil {
		if _, err := c.sessions.GetOrCreate(id); err != nil {
			return err
		}
		c.sessions.Touch(id)
	}
	c.session.ID = id
	return nil
}

func (h *TransactionHandler) beginTransaction(c *mongoConn, db, cmd string, info parsedTxn) error {
	if err := c.bindSession(info.id); err != nil {
		return err
	}
	now := h.now()
	h.mu.Lock()
	defer h.mu.Unlock()
	key := txnKey{info.id, info.txnNumber}
	if existing, ok := h.txs[key]; ok {
		if existing.State == TxnStateInProgress {
			return &core.Error{Kind: core.KindConflict, Msg: "transaction already in progress", Details: map[string]string{"mongo_code": "117"}}
		}
		return noSuchTransaction("transaction already completed for this txnNumber")
	}
	rec := &TransactionRecord{
		ID:              info.id,
		TxnNumber:       info.txnNumber,
		DB:              db,
		State:           TxnStateInProgress,
		FirstCommand:    cmd,
		Commands:        1,
		StartedAt:       now,
		UpdatedAt:       now,
		ReadConcern:     info.readConcern,
		HasReadConcern:  info.hasRC,
		WriteConcern:    info.writeConcern,
		HasWriteConcern: info.hasWC,
	}
	cp := copyTxnRecord(rec)
	if h.cfg.StartHook != nil {
		if err := h.cfg.StartHook(context.Background(), &cp); err != nil {
			return err
		}
	}
	h.txs[key] = rec
	if c.session != nil {
		c.session.TxnNumber = info.txnNumber
	}
	return nil
}

func (h *TransactionHandler) continueTransaction(c *mongoConn, db string, info parsedTxn) error {
	if err := c.bindSession(info.id); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	rec, ok := h.txs[txnKey{info.id, info.txnNumber}]
	if !ok || rec.State != TxnStateInProgress {
		return noSuchTransaction("transaction not found for session/txnNumber")
	}
	if rec.DB != db && db != "admin" {
		return core.Newf(core.KindValidation, "transaction database %q does not match command database %q", rec.DB, db)
	}
	if h.expired(rec, h.now()) {
		rec.State = TxnStateAborted
		rec.UpdatedAt = h.now()
		rec.AbortReply = nil
		return transactionTooOld("transaction has been aborted due to timeout")
	}
	rec.Commands++
	rec.UpdatedAt = h.now()
	if c.session != nil {
		c.session.TxnNumber = info.txnNumber
	}
	return nil
}

func (h *TransactionHandler) expired(rec *TransactionRecord, now time.Time) bool {
	return h.cfg.MaxDuration > 0 && now.Sub(rec.StartedAt) > h.cfg.MaxDuration
}

func (h *TransactionHandler) commitTransaction(c *mongoConn, db string, doc core.Document, info parsedTxn) (bool, WireDoc, error) {
	if !info.hasLsid || !info.hasTxnNumber {
		return true, nil, noSuchTransaction("commitTransaction requires lsid and txnNumber")
	}
	if err := c.bindSession(info.id); err != nil {
		return true, nil, err
	}
	h.mu.Lock()
	rec, ok := h.txs[txnKey{info.id, info.txnNumber}]
	if !ok {
		h.mu.Unlock()
		return true, nil, noSuchTransaction("no such transaction")
	}
	if rec.State == TxnStateCommitted {
		reply := append([]byte(nil), rec.CommitReply...)
		h.mu.Unlock()
		if len(reply) == 0 {
			reply, _ = encodeDoc(core.Document{{Key: "ok", Value: txnDoubleValue(1)}})
		}
		return true, reply, nil
	}
	if rec.State == TxnStateAborted {
		h.mu.Unlock()
		return true, nil, noSuchTransaction("transaction was aborted")
	}
	if rec.DB != db && db != "admin" {
		h.mu.Unlock()
		return true, nil, core.Newf(core.KindValidation, "transaction database %q does not match commit database %q", rec.DB, db)
	}
	now := h.now()
	if h.expired(rec, now) {
		rec.State = TxnStateAborted
		rec.UpdatedAt = now
		h.mu.Unlock()
		return true, nil, transactionTooOld("transaction has been aborted due to timeout")
	}
	if info.hasWC {
		rec.WriteConcern = info.writeConcern
		rec.HasWriteConcern = true
	}
	rec.CommitAttempts++
	rec.UpdatedAt = now
	cp := copyTxnRecord(rec)
	h.mu.Unlock()

	if h.cfg.CommitHook != nil {
		if err := h.cfg.CommitHook(context.Background(), &cp); err != nil {
			h.mu.Lock()
			if cur := h.txs[txnKey{info.id, info.txnNumber}]; cur != nil {
				cur.UnknownCommit = true
				cur.UpdatedAt = h.now()
			}
			h.mu.Unlock()
			return true, nil, addCommitErrorLabels(err)
		}
	}

	reply, err := c.runTxnEngine("commitTransaction", db, doc)
	if err != nil {
		h.mu.Lock()
		if cur := h.txs[txnKey{info.id, info.txnNumber}]; cur != nil && cur.State == TxnStateInProgress {
			cur.UnknownCommit = true
			cur.UpdatedAt = h.now()
		}
		h.mu.Unlock()
		return true, nil, addCommitErrorLabels(err)
	}
	if len(reply) == 0 {
		reply, _ = encodeDoc(core.Document{{Key: "ok", Value: txnDoubleValue(1)}})
	}
	h.mu.Lock()
	if cur := h.txs[txnKey{info.id, info.txnNumber}]; cur != nil {
		cur.State = TxnStateCommitted
		cur.UnknownCommit = false
		cur.CommitReply = append([]byte(nil), reply...)
		cur.UpdatedAt = h.now()
	}
	h.mu.Unlock()
	return true, reply, nil
}

func (h *TransactionHandler) abortTransaction(c *mongoConn, db string, doc core.Document, info parsedTxn) (bool, WireDoc, error) {
	if !info.hasLsid || !info.hasTxnNumber {
		return true, nil, noSuchTransaction("abortTransaction requires lsid and txnNumber")
	}
	if err := c.bindSession(info.id); err != nil {
		return true, nil, err
	}
	h.mu.Lock()
	rec, ok := h.txs[txnKey{info.id, info.txnNumber}]
	if !ok {
		h.mu.Unlock()
		return true, nil, noSuchTransaction("no such transaction")
	}
	if rec.State == TxnStateAborted {
		reply := append([]byte(nil), rec.AbortReply...)
		h.mu.Unlock()
		if len(reply) == 0 {
			reply, _ = encodeDoc(core.Document{{Key: "ok", Value: txnDoubleValue(1)}})
		}
		return true, reply, nil
	}
	if rec.State == TxnStateCommitted {
		h.mu.Unlock()
		return true, nil, noSuchTransaction("transaction already committed")
	}
	if rec.DB != db && db != "admin" {
		h.mu.Unlock()
		return true, nil, core.Newf(core.KindValidation, "transaction database %q does not match abort database %q", rec.DB, db)
	}
	cp := copyTxnRecord(rec)
	rec.UpdatedAt = h.now()
	h.mu.Unlock()

	if h.cfg.AbortHook != nil {
		if err := h.cfg.AbortHook(context.Background(), &cp); err != nil {
			return true, nil, err
		}
	}
	reply, err := c.runTxnEngine("abortTransaction", db, doc)
	if err != nil {
		return true, nil, err
	}
	if len(reply) == 0 {
		reply, _ = encodeDoc(core.Document{{Key: "ok", Value: txnDoubleValue(1)}})
	}
	h.mu.Lock()
	if cur := h.txs[txnKey{info.id, info.txnNumber}]; cur != nil {
		cur.State = TxnStateAborted
		cur.AbortReply = append([]byte(nil), reply...)
		cur.UpdatedAt = h.now()
	}
	h.mu.Unlock()
	return true, reply, nil
}

// releaseSession aborts in-progress transactions belonging to a connection's
// logical session when the connection closes.
func (h *TransactionHandler) releaseSession(sess *Session) {
	if h == nil || sess == nil || sess.ID.IsZero() {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for key, rec := range h.txs {
		if key.id == sess.ID && rec.State == TxnStateInProgress {
			rec.State = TxnStateAborted
			rec.UpdatedAt = h.now()
		}
	}
}

// runTxnEngine forwards a terminal transaction command through the Dispatcher
// so command validation and Engine call shapes match normal commands.
func (c *mongoConn) runTxnEngine(cmd, db string, doc core.Document) (reply WireDoc, err error) {
	defer func() {
		if r := recover(); r != nil {
			reply = nil
			err = core.Newf(core.KindInternal, "command %q panicked: %v", cmd, r)
		}
	}()
	if c.dispatcher == nil {
		return nil, core.Newf(core.KindInternal, "command dispatcher is not configured")
	}
	replyDoc, err := c.dispatcher.HandleCommand(c.ctx, c.session, db, cmd, doc)
	if err != nil {
		return nil, err
	}
	if len(replyDoc) == 0 {
		return encodeDoc(core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}})
	}
	return encodeDoc(replyDoc)
}

// DecorateError attaches Mongo transaction error labels based on the command
// and error classification. Existing labels are preserved.
func (h *TransactionHandler) DecorateError(cmd string, doc core.Document, err error) error {
	if err == nil || h == nil {
		return err
	}
	lower := strings.ToLower(cmd)
	info, perr := parseTxnFields(doc)
	if perr != nil && !strings.HasPrefix(lower, "commit") && !strings.HasPrefix(lower, "abort") &&
		!info.startTxn && (!info.hasAutocommit || info.autocommit) {
		return err
	}
	code, _, labels := MapError(err)
	labels = append([]string(nil), labels...)
	ce, _ := core.AsError(err)
	kind := core.KindInternal
	if ce != nil {
		kind = ce.Kind
	}
	isCommit := lower == "committransaction"
	isAbort := lower == "aborttransaction"
	txnCommand := isCommit || isAbort || info.startTxn || (info.hasAutocommit && !info.autocommit)
	if txnCommand {
		if isCommit || isAbort {
			if isUnknownCommitError(kind, code) {
				if isCommit {
					labels = AddLabel(labels, LabelUnknownTransactionCommitResult)
				} else {
					labels = AddLabel(labels, LabelRetryableWriteError)
				}
			}
		} else if kind == core.KindConflict || kind == core.KindDeadlock || kind == core.KindLockTimeout || kind == core.KindTimeout || kind == core.KindOverloaded {
			labels = AddLabel(labels, LabelTransientTransactionError)
		}
	}
	return attachErrorLabels(err, labels)
}

func isUnknownCommitError(kind core.Kind, code int) bool {
	switch kind {
	case core.KindIO, core.KindTimeout, core.KindOverloaded, core.KindInternal:
		return true
	}
	switch code {
	case CodeNetworkTimeout, CodeHostUnreachable, CodeShutdownInProgress, CodeLocation1105:
		return true
	}
	return false
}

func addCommitErrorLabels(err error) error {
	if err == nil {
		return nil
	}
	code, _, labels := MapError(err)
	ce, _ := core.AsError(err)
	kind := core.KindInternal
	if ce != nil {
		kind = ce.Kind
	}
	if isUnknownCommitError(kind, code) {
		labels = AddLabel(labels, LabelUnknownTransactionCommitResult)
	}
	return attachErrorLabels(err, labels)
}

func attachErrorLabels(err error, labels []string) error {
	if err == nil || len(labels) == 0 {
		return err
	}
	ce, ok := core.AsError(err)
	if !ok {
		return &labeledError{err: err, labels: labels}
	}
	clone := *ce
	clone.Details = make(map[string]string, len(ce.Details)+1)
	for k, v := range ce.Details {
		clone.Details[k] = v
	}
	existing := clone.Details["error_labels"]
	set := map[string]bool{}
	var ordered []string
	for _, part := range strings.Split(existing, ",") {
		part = strings.TrimSpace(part)
		if part != "" && !set[part] {
			set[part] = true
			ordered = append(ordered, part)
		}
	}
	for _, l := range labels {
		if !set[l] {
			set[l] = true
			ordered = append(ordered, l)
		}
	}
	clone.Details["error_labels"] = strings.Join(ordered, ",")
	return &clone
}

type labeledError struct {
	err    error
	labels []string
}

func (e *labeledError) Error() string { return e.err.Error() }
func (e *labeledError) Unwrap() error { return e.err }

// Error labels for tests and handlers.
func errorLabelsOf(err error) []string {
	if err == nil {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	if ce, ok := core.AsError(err); ok && ce.Details != nil {
		for _, l := range strings.Split(ce.Details["error_labels"], ",") {
			l = strings.TrimSpace(l)
			if l != "" && !seen[l] {
				seen[l] = true
				out = append(out, l)
			}
		}
	}
	var le *labeledError
	if errors.As(err, &le) {
		for _, l := range le.labels {
			if !seen[l] {
				seen[l] = true
				out = append(out, l)
			}
		}
	}
	_, _, mapped := MapError(err)
	for _, l := range mapped {
		if !seen[l] {
			seen[l] = true
			out = append(out, l)
		}
	}
	return out
}

func txnDoubleValue(v float64) core.Value {
	return core.Value{Kind: core.KindDouble, Double: v}
}
