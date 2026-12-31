package repl

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Change streams: tailable cursors over the oplog with optional pipeline.
//
// Event shape: {_id: resumeToken, operationType: "insert"|"update"|"delete"|
// "replace"|"invalidate"|"command"|"noop", clusterTime, ns: {db, coll},
// documentKey, fullDocument, fullDocumentBeforeChange, updateDescription:
// {updatedFields, removedFields, truncatedArrays}}. NextEvent blocks in
// awaitData style up to MaxAwaitTimeMS (default 1s) and returns ok=false on
// await timeout. Resume semantics: ResumeAfter is exclusive, StartAfter is
// inclusive, StartAtOperationTime filters by cluster time (inclusive). A resume
// token older than the retained oplog returns a resync-required error.

// ChangeStreamOptions configures a change stream.
type ChangeStreamOptions struct {
	ResumeAfter              []byte
	StartAfter               []byte
	StartAtOperationTime     *uint64
	FullDocument             string
	FullDocumentBeforeChange string
	MaxAwaitTimeMS           uint64
	// Oplog selects the change log (defaults to the package default oplog).
	Oplog *Oplog
}

// ChangeStream is an open change stream cursor.
type ChangeStream struct {
	Options ChangeStreamOptions

	oplog     *Oplog
	cursor    uint64 // last delivered sequence
	minWallMs uint64
	closed    bool
	mu        sync.Mutex
}

var (
	defaultOplogMu sync.RWMutex
	defaultOplog   *Oplog
)

// SetDefaultOplog installs the oplog used by OpenChangeStream when
// Options.Oplog is nil.
func SetDefaultOplog(o *Oplog) {
	defaultOplogMu.Lock()
	defaultOplog = o
	defaultOplogMu.Unlock()
}

// DefaultOplog returns the package default oplog, if any.
func DefaultOplog() *Oplog {
	defaultOplogMu.RLock()
	defer defaultOplogMu.RUnlock()
	return defaultOplog
}

// OpenChangeStream opens a change stream at a resume point.
func OpenChangeStream(opts ChangeStreamOptions) (*ChangeStream, error) {
	o := opts.Oplog
	if o == nil {
		o = DefaultOplog()
	}
	if o == nil {
		return nil, core.Newf(core.KindValidation, "change stream requires an oplog")
	}
	sources := 0
	if len(opts.ResumeAfter) > 0 {
		sources++
	}
	if len(opts.StartAfter) > 0 {
		sources++
	}
	if opts.StartAtOperationTime != nil {
		sources++
	}
	if sources > 1 {
		return nil, core.Newf(core.KindValidation, "change stream accepts at most one resume point option")
	}
	cs := &ChangeStream{Options: opts, oplog: o}
	switch {
	case len(opts.ResumeAfter) > 0:
		tok, err := resumeTokenFromBytes(opts.ResumeAfter)
		if err != nil {
			return nil, err
		}
		seq, err := o.ResolveToken(tok)
		if err != nil {
			return nil, err
		}
		cs.cursor = seq
	case len(opts.StartAfter) > 0:
		tok, err := resumeTokenFromBytes(opts.StartAfter)
		if err != nil {
			return nil, err
		}
		seq, err := o.ResolveToken(tok)
		if err != nil {
			return nil, err
		}
		if seq == 0 {
			cs.cursor = 0
		} else {
			cs.cursor = seq - 1
		}
	case opts.StartAtOperationTime != nil:
		cs.cursor = o.FloorSeq()
		cs.minWallMs = *opts.StartAtOperationTime
	default:
		// No resume point tails from the current head (new events only).
		cs.cursor = o.Head()
	}
	return cs, nil
}

func resumeTokenFromBytes(b []byte) (ResumeToken, error) {
	if len(b) == resumeTokenLen && b[0] == 1 {
		return ResumeToken{Bytes: append([]byte(nil), b...)}, nil
	}
	trimmed := strings.TrimSpace(string(b))
	if strings.HasPrefix(trimmed, "{") {
		var doc struct {
			Data string `json:"_data"`
		}
		if err := json.Unmarshal(b, &doc); err == nil && doc.Data != "" {
			if raw, err := base64.RawURLEncoding.DecodeString(doc.Data); err == nil {
				if _, derr := DecodeResumeToken(ResumeToken{Bytes: raw}); derr == nil {
					return ResumeToken{Bytes: raw}, nil
				}
			}
			if raw, err := base64.StdEncoding.DecodeString(doc.Data); err == nil {
				if _, derr := DecodeResumeToken(ResumeToken{Bytes: raw}); derr == nil {
					return ResumeToken{Bytes: raw}, nil
				}
			}
		}
	}
	return ResumeToken{}, core.Newf(core.KindValidation, "invalid resume token encoding").WithDetail("reason", "resume_token_invalid")
}

func (c *ChangeStream) resyncErr(msg string) error {
	return core.Newf(core.KindConflict, "%s; resync required", msg).
		WithDetail("reason", "tombstone_gap").
		WithDetail("resync_required", "true")
}

// NextEvent returns the next event (blocking up to MaxAwaitTimeMS); ok=false
// when the await timed out without an event.
func (c *ChangeStream) NextEvent() (event []byte, ok bool, err error) {
	if c == nil || c.oplog == nil {
		return nil, false, core.Newf(core.KindValidation, "nil change stream")
	}
	timeout := time.Duration(c.Options.MaxAwaitTimeMS) * time.Millisecond
	if timeout <= 0 {
		timeout = time.Second
	}
	deadline := time.Now().Add(timeout)
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, false, core.Newf(core.KindIO, "change stream is closed")
		}
		o := c.oplog
		o.mu.Lock()
		if o.closed {
			o.mu.Unlock()
			c.mu.Unlock()
			return nil, false, core.Newf(core.KindIO, "oplog is closed")
		}
		if c.cursor < o.floorSeq {
			o.mu.Unlock()
			c.mu.Unlock()
			return nil, false, c.resyncErr("change stream position was pruned by oplog retention")
		}
		// Find the first retained entry after the cursor passing the time filter.
		entries, _ := o.entriesSinceLocked(c.cursor, 0)
		var chosen *OplogEntry
		var skippedHead uint64
		for i := range entries {
			e := entries[i]
			if c.minWallMs != 0 && e.ClusterTime.WallMs < c.minWallMs {
				if e.Seq > skippedHead {
					skippedHead = e.Seq
				}
				continue
			}
			cp := cloneOplogEntry(e)
			chosen = &cp
			break
		}
		if chosen == nil {
			// Skip entries before the operation-time threshold so we do not
			// re-scan them forever.
			head := o.headLocked()
			if skippedHead > c.cursor {
				c.cursor = skippedHead
			} else if head > c.cursor && len(entries) == 0 {
				c.cursor = head
			}
			waitCh := o.waitCh
			o.mu.Unlock()
			remaining := time.Until(deadline)
			if remaining <= 0 {
				c.mu.Unlock()
				return nil, false, nil
			}
			c.mu.Unlock()
			timer := time.NewTimer(remaining)
			select {
			case <-waitCh:
				timer.Stop()
				continue
			case <-timer.C:
				return nil, false, nil
			}
		}
		c.cursor = chosen.Seq
		entry := *chosen
		token := EncodeResumeToken(entry.Seq)
		o.mu.Unlock()
		c.mu.Unlock()
		payload, berr := buildChangeEvent(entry, token, c.Options)
		if berr != nil {
			return nil, false, berr
		}
		return payload, true, nil
	}
}

// Close closes the change stream cursor.
func (c *ChangeStream) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return nil
}

func changeEventOp(op OplogOp) string {
	switch op {
	case OplogInsert:
		return "insert"
	case OplogUpdate:
		return "update"
	case OplogDelete:
		return "delete"
	case OplogCommand:
		return "command"
	default:
		return "noop"
	}
}

func decodeEventDoc(raw []byte) (core.Document, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	d, err := codec.DecodeBSON(raw)
	if err != nil {
		return nil, false
	}
	return d, true
}

func eventDocumentKey(raw []byte) core.Document {
	if len(raw) > 0 {
		if d, ok := decodeEventDoc(raw); ok {
			if id, ok := codec.Get(d, "_id"); ok {
				return core.Document{{Key: "_id", Value: id.Clone()}}
			}
			if len(d) > 0 {
				return core.Document{{Key: "_id", Value: core.Value{Kind: core.KindDocument, Doc: d}}}
			}
		}
		if utf8.Valid(raw) {
			return core.Document{{Key: "_id", Value: core.Value{Kind: core.KindString, Str: string(raw)}}}
		}
		return core.Document{{Key: "_id", Value: core.Value{Kind: core.KindBinary, Bytes: append([]byte(nil), raw...)}}}
	}
	return core.Document{}
}

func buildChangeEvent(entry OplogEntry, token ResumeToken, opts ChangeStreamOptions) ([]byte, error) {
	doc := core.Document{}
	tokenDoc := core.Document{{Key: "_data", Value: core.Value{Kind: core.KindString, Str: base64.RawURLEncoding.EncodeToString(token.Bytes)}}}
	doc = append(doc, core.Field{Key: "_id", Value: core.Value{Kind: core.KindDocument, Doc: tokenDoc}})
	doc = append(doc, core.Field{Key: "operationType", Value: core.Value{Kind: core.KindString, Str: changeEventOp(entry.Op)}})
	clusterTS := (entry.ClusterTime.WallMs << 32) | uint64(entry.ClusterTime.Logical)
	doc = append(doc, core.Field{Key: "clusterTime", Value: core.Value{Kind: core.KindTimestamp, Timestamp: clusterTS}})
	db, coll := "", entry.Namespace
	if left, right, ok := strings.Cut(entry.Namespace, "."); ok {
		db, coll = left, right
	}
	doc = append(doc, core.Field{Key: "ns", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
		{Key: "db", Value: core.Value{Kind: core.KindString, Str: db}},
		{Key: "coll", Value: core.Value{Kind: core.KindString, Str: coll}},
	}}})
	doc = append(doc, core.Field{Key: "documentKey", Value: core.Value{Kind: core.KindDocument, Doc: eventDocumentKey(entry.DocumentKey)}})
	if entry.HasTxn {
		doc = append(doc, core.Field{Key: "txnNumber", Value: core.Value{Kind: core.KindInt64, Int64: int64(entry.TxnID)}})
	}
	if post, ok := decodeEventDoc(entry.PostImage); ok {
		fullDoc := core.Value{Kind: core.KindDocument, Doc: post}
		doc = append(doc, core.Field{Key: "fullDocument", Value: fullDoc})
	} else if entry.Op == OplogUpdate && opts.FullDocument == "" && entry.PostImage == nil {
		// no full document available
	}
	if pre, ok := decodeEventDoc(entry.PreImage); ok {
		doc = append(doc, core.Field{Key: "fullDocumentBeforeChange", Value: core.Value{Kind: core.KindDocument, Doc: pre}})
	} else if opts.FullDocumentBeforeChange == "required" {
		// Superset behavior: required but missing is a stream error.
		return nil, core.Newf(core.KindNotFound, "fullDocumentBeforeChange is not available for this change event")
	}
	if entry.Op == OplogUpdate || len(entry.UpdatedFields) > 0 || len(entry.RemovedFields) > 0 {
		updated := core.Document{}
		if d, ok := decodeEventDoc(entry.UpdatedFields); ok {
			updated = d
		} else if len(entry.UpdatedFields) > 0 {
			updated = core.Document{{Key: "_raw", Value: core.Value{Kind: core.KindBinary, Bytes: append([]byte(nil), entry.UpdatedFields...)}}}
		}
		removed := make([]core.Value, len(entry.RemovedFields))
		for i, f := range entry.RemovedFields {
			removed[i] = core.Value{Kind: core.KindString, Str: f}
		}
		desc := core.Document{
			{Key: "updatedFields", Value: core.Value{Kind: core.KindDocument, Doc: updated}},
			{Key: "removedFields", Value: core.Value{Kind: core.KindArray, Array: removed}},
			{Key: "truncatedArrays", Value: core.Value{Kind: core.KindArray, Array: []core.Value{}}},
		}
		doc = append(doc, core.Field{Key: "updateDescription", Value: core.Value{Kind: core.KindDocument, Doc: desc}})
	}
	if entry.Tombstone {
		doc = append(doc, core.Field{Key: "tombstone", Value: core.Value{Kind: core.KindBool, Bool: true}})
	}
	if opts.FullDocument == "updateLookup" && entry.Op == OplogUpdate {
		// We only have the oplog images; PostImage above already carries the
		// document when the writer supplied one.
	}
	js, err := codec.ToRelaxedJSON(doc)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "encode change event")
	}
	return []byte(js), nil
}
