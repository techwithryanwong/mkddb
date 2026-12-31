package repl

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// OplogOp is an oplog operation kind.
type OplogOp uint8

const (
	OplogInsert OplogOp = iota
	OplogUpdate
	OplogDelete
	OplogCommand
	OplogNoop
)

// OplogEntry is one structured change-log entry.
//
// The same log feeds change streams, replica apply, CDC, and offline sync
// (docs/OFFLINE_SYNC.md): sync pulls project these entries for a scope and
// derive scope-exit events when a document stops matching a scope predicate
// (scope exit is a derived event, not a separate oplog op).
//
// Ordering: Seq is globally ordered in a replica set (cluster time + op index).
// In a sharded cluster each shard writes its log, and the sync/repl layer orders
// entries across shards by (ClusterTime.WallMs, ClusterTime.Logical, ShardID,
// op index) — see OFFLINE_SYNC.md §9.4.
//
// Retention: the oplog is retained for at least Sync.OplogRetentionSecs (default
// 30 days) and at least Sync.TombstoneRetentionSecs; compaction prunes entries
// below the minimum checkpoint watermark only after tombstone/idempotency windows
// hold (docs/OFFLINE_SYNC.md §9.1, D26). It must be written in the SAME
// transaction/WAL batch as the data mutation (transactional outbox guarantee).
type OplogEntry struct {
	// Seq is a monotonic sequence number within the log (cluster time; low bits = op index).
	Seq         uint64
	ClusterTime core.HLC // cluster timestamp; global ordering component
	ShardID     core.ShardID
	TxnID       core.TxnID
	HasTxn      bool
	Op          OplogOp
	Namespace   string
	DocID       uint64 // stable logical id (internal)
	DocumentKey []byte // user-facing _id encoding
	Version     uint64 // new document version (opaque to clients, monotonic per doc)
	BaseVersion uint64 // previous version for update/replace/delete
	PostImage   []byte // full doc (insert/replace) or encoded fields
	PreImage    []byte // pre-image for fullDocumentBeforeChange / conflict recovery
	// Delta fields for updates (mirrors OFFLINE_SYNC Change; PostImage may also be set).
	UpdatedFields []byte
	RemovedFields []string
	Tombstone     bool
	SchemaVersion uint32
	// AtMS is the wall-clock insertion timestamp used for retention pruning.
	AtMS int64
}

// ResumeToken is an opaque change-stream resume token.
type ResumeToken struct {
	Bytes []byte
}

const resumeTokenLen = 1 + 8 + 4

var resumeTokenCRC = crc32.MakeTable(crc32.Castagnoli)

// EncodeResumeToken encodes a sequence number as a resume token:
// version(1) | seq(8 BE) | crc32c(4 BE) over version+seq.
func EncodeResumeToken(seq uint64) ResumeToken {
	b := make([]byte, resumeTokenLen)
	b[0] = 1
	binary.BigEndian.PutUint64(b[1:9], seq)
	sum := crc32.Checksum(b[:9], resumeTokenCRC)
	binary.BigEndian.PutUint32(b[9:13], sum)
	return ResumeToken{Bytes: b}
}

// DecodeResumeToken validates the format/checksum and returns the sequence number.
func DecodeResumeToken(token ResumeToken) (uint64, error) {
	if len(token.Bytes) != resumeTokenLen {
		return 0, core.Newf(core.KindValidation, "invalid resume token length %d", len(token.Bytes)).WithDetail("reason", "resume_token_invalid")
	}
	if token.Bytes[0] != 1 {
		return 0, core.Newf(core.KindValidation, "unsupported resume token version %d", token.Bytes[0]).WithDetail("reason", "resume_token_invalid")
	}
	want := binary.BigEndian.Uint32(token.Bytes[9:13])
	if crc32.Checksum(token.Bytes[:9], resumeTokenCRC) != want {
		return 0, core.Newf(core.KindValidation, "resume token checksum mismatch").WithDetail("reason", "resume_token_invalid")
	}
	return binary.BigEndian.Uint64(token.Bytes[1:9]), nil
}

// OplogConfig configures an Oplog.
type OplogConfig struct {
	// Path persists entries as a JSONL file (optional; empty is in-memory).
	Path string
	// Retention bounds entry age; zero disables time-based pruning.
	Retention time.Duration
	// MaxEntries / MaxBytes cap retained history; zero disables the cap.
	MaxEntries int
	MaxBytes   int
	Now        func() time.Time
}

// Oplog is a durable, monotonically sequenced change log supporting resume
// tokens, retention pruning, and blocking tailing readers.
type Oplog struct {
	mu       sync.Mutex
	cfg      OplogConfig
	entries  []OplogEntry
	nextSeq  uint64
	floorSeq uint64 // highest pruned sequence; tokens < floorSeq need resync
	nbytes   int64
	file     *os.File
	waitCh   chan struct{}
	closed   bool
}

type oplogMetaRecord struct {
	Meta *oplogMeta `json:"meta,omitempty"`
}

type oplogMeta struct {
	NextSeq  uint64 `json:"next_seq"`
	FloorSeq uint64 `json:"floor_seq"`
}

// OpenOplog opens or creates an oplog (loading Path when non-empty).
func OpenOplog(cfg OplogConfig) (*Oplog, error) {
	o := &Oplog{cfg: cfg, nextSeq: 1, waitCh: make(chan struct{})}
	if cfg.Path == "" {
		return o, nil
	}
	if err := os.MkdirAll(filepath.Dir(cfg.Path), 0o700); err != nil {
		return nil, core.Wrap(core.KindIO, err, "create oplog directory")
	}
	if err := o.load(); err != nil {
		return nil, err
	}
	// A crash can leave a torn trailing line without a terminating newline.
	// Isolate it before appending so subsequent records stay readable.
	if err := ensureOplogTrailingNewline(cfg.Path); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(cfg.Path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "open oplog")
	}
	o.file = f
	return o, nil
}

// NewOplog creates an in-memory oplog without persistence.
func NewOplog(cfg OplogConfig) *Oplog {
	cfg.Path = ""
	return &Oplog{cfg: cfg, nextSeq: 1, waitCh: make(chan struct{})}
}

func ensureOplogTrailingNewline(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return core.Wrap(core.KindIO, err, "open oplog for repair")
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return core.Wrap(core.KindIO, err, "stat oplog")
	}
	if info.Size() == 0 {
		return nil
	}
	var last [1]byte
	if _, err := f.ReadAt(last[:], info.Size()-1); err != nil {
		return core.Wrap(core.KindIO, err, "read oplog tail")
	}
	if last[0] == '\n' {
		return nil
	}
	if _, err := f.WriteAt([]byte{'\n'}, info.Size()); err != nil {
		return core.Wrap(core.KindIO, err, "repair oplog tail")
	}
	if err := f.Sync(); err != nil {
		return core.Wrap(core.KindIO, err, "sync repaired oplog")
	}
	return nil
}

func (o *Oplog) now() time.Time {
	if o.cfg.Now != nil {
		return o.cfg.Now()
	}
	return time.Now()
}

func (o *Oplog) load() error {
	f, err := os.Open(o.cfg.Path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return core.Wrap(core.KindIO, err, "read oplog")
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 16<<20)
	var entries []OplogEntry
	var meta *oplogMeta
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var env struct {
			Meta *oplogMeta `json:"meta,omitempty"`
		}
		if err := json.Unmarshal(line, &env); err != nil {
			// A torn trailing line is ignored (crash while appending).
			if sc.Err() != nil {
				break
			}
			continue
		}
		if env.Meta != nil {
			meta = env.Meta
			continue
		}
		var e OplogEntry
		if err := json.Unmarshal(line, &e); err != nil {
			continue
		}
		entries = append(entries, e)
	}
	if err := sc.Err(); err != nil {
		return core.Wrap(core.KindIO, err, "scan oplog")
	}
	sort.SliceStable(entries, func(i, j int) bool { return entries[i].Seq < entries[j].Seq })
	o.entries = entries
	o.nbytes = 0
	for i := range entries {
		o.nbytes += int64(entries[i].encodedSize())
		if entries[i].Seq >= o.nextSeq {
			o.nextSeq = entries[i].Seq + 1
		}
	}
	if meta != nil {
		if meta.NextSeq > o.nextSeq {
			o.nextSeq = meta.NextSeq
		}
		o.floorSeq = meta.FloorSeq
	} else if len(entries) > 0 && entries[0].Seq > 1 {
		o.floorSeq = entries[0].Seq - 1
	}
	if head := o.headLocked(); o.nextSeq < head+1 {
		o.nextSeq = head + 1
	}
	return nil
}

func cloneOplogEntry(e OplogEntry) OplogEntry {
	out := e
	if e.DocumentKey != nil {
		out.DocumentKey = append([]byte(nil), e.DocumentKey...)
	}
	if e.PostImage != nil {
		out.PostImage = append([]byte(nil), e.PostImage...)
	}
	if e.PreImage != nil {
		out.PreImage = append([]byte(nil), e.PreImage...)
	}
	if e.UpdatedFields != nil {
		out.UpdatedFields = append([]byte(nil), e.UpdatedFields...)
	}
	out.RemovedFields = append([]string(nil), e.RemovedFields...)
	return out
}

func (e OplogEntry) encodedSize() int {
	return len(e.DocumentKey) + len(e.PostImage) + len(e.PreImage) + len(e.UpdatedFields) + len(e.Namespace) + 64
}

func (o *Oplog) broadcastLocked() {
	close(o.waitCh)
	o.waitCh = make(chan struct{})
}

func (o *Oplog) headLocked() uint64 {
	if o.nextSeq == 0 {
		return 0
	}
	return o.nextSeq - 1
}

// HeadSeq returns the latest assigned sequence number (0 when empty).
func (o *Oplog) HeadSeq() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.headLocked()
}

// Head is an alias for HeadSeq.
func (o *Oplog) Head() uint64 { return o.HeadSeq() }

// FloorSeq returns the highest pruned sequence number. Resume tokens with a
// sequence below FloorSeq are too old and require a resync.
func (o *Oplog) FloorSeq() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.floorSeq
}

// Len returns the number of retained entries.
func (o *Oplog) Len() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.entries)
}

// Append adds an entry, assigning Seq when zero and filling ClusterTime/AtMS
// when unset. It is durable (fsynced) when a Path is configured.
func (o *Oplog) Append(entry OplogEntry) (ResumeToken, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return ResumeToken{}, core.Newf(core.KindIO, "oplog is closed")
	}
	if entry.Seq == 0 {
		entry.Seq = o.nextSeq
	} else if entry.Seq < o.nextSeq {
		return ResumeToken{}, core.Newf(core.KindConflict, "oplog sequence %d is not greater than head %d", entry.Seq, o.nextSeq-1).WithDetail("reason", "out_of_order")
	}
	now := o.now()
	if entry.AtMS == 0 {
		if entry.ClusterTime.WallMs > 0 {
			entry.AtMS = int64(entry.ClusterTime.WallMs)
		} else {
			entry.AtMS = now.UnixMilli()
		}
	}
	if entry.ClusterTime.WallMs == 0 {
		entry.ClusterTime.WallMs = uint64(entry.AtMS)
	}
	if o.file != nil {
		line, err := json.Marshal(entry)
		if err != nil {
			return ResumeToken{}, err
		}
		line = append(line, '\n')
		if _, err := o.file.Write(line); err != nil {
			return ResumeToken{}, core.Wrap(core.KindIO, err, "append oplog")
		}
		if err := o.file.Sync(); err != nil {
			return ResumeToken{}, core.Wrap(core.KindIO, err, "sync oplog")
		}
	}
	o.entries = append(o.entries, cloneOplogEntry(entry))
	o.nbytes += int64(entry.encodedSize())
	o.nextSeq = entry.Seq + 1
	o.trimLocked(now)
	o.broadcastLocked()
	return EncodeResumeToken(entry.Seq), nil
}

// AppendMany appends entries atomically in order.
func (o *Oplog) AppendMany(entries []OplogEntry) ([]ResumeToken, error) {
	out := make([]ResumeToken, 0, len(entries))
	for _, e := range entries {
		tok, err := o.Append(e)
		if err != nil {
			return out, err
		}
		out = append(out, tok)
	}
	return out, nil
}

// Entry returns the retained entry at seq.
func (o *Oplog) Entry(seq uint64) (OplogEntry, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	i := sort.Search(len(o.entries), func(i int) bool { return o.entries[i].Seq >= seq })
	if i >= len(o.entries) || o.entries[i].Seq != seq {
		return OplogEntry{}, false
	}
	return cloneOplogEntry(o.entries[i]), true
}

// EntriesSince returns retained entries with Seq > afterSeq (up to limit) and
// whether more entries exist beyond the returned batch.
func (o *Oplog) EntriesSince(afterSeq uint64, limit int) ([]OplogEntry, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.entriesSinceLocked(afterSeq, limit)
}

func (o *Oplog) entriesSinceLocked(afterSeq uint64, limit int) ([]OplogEntry, bool) {
	i := sort.Search(len(o.entries), func(i int) bool { return o.entries[i].Seq > afterSeq })
	if i >= len(o.entries) {
		return nil, false
	}
	end := len(o.entries)
	if limit > 0 && i+limit < end {
		end = i + limit
	}
	out := make([]OplogEntry, 0, end-i)
	for _, e := range o.entries[i:end] {
		out = append(out, cloneOplogEntry(e))
	}
	return out, end < len(o.entries)
}

// Trim removes entries older than the retention window and beyond the optional
// count/byte caps. It returns the number of removed entries.
func (o *Oplog) Trim(now time.Time) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.trimLocked(now)
}

func (o *Oplog) trimLocked(now time.Time) int {
	if len(o.entries) == 0 {
		return 0
	}
	cutAt := 0
	if o.cfg.Retention > 0 {
		cutoff := now.Add(-o.cfg.Retention).UnixMilli()
		for cutAt < len(o.entries) {
			e := o.entries[cutAt]
			if e.AtMS != 0 && e.AtMS < cutoff {
				cutAt++
				continue
			}
			break
		}
	}
	if o.cfg.MaxEntries > 0 && len(o.entries)-cutAt > o.cfg.MaxEntries {
		cutAt = len(o.entries) - o.cfg.MaxEntries
	}
	if o.cfg.MaxBytes > 0 {
		remaining := o.nbytes
		for i := 0; i < cutAt; i++ {
			remaining -= int64(o.entries[i].encodedSize())
		}
		for cutAt < len(o.entries) && remaining > int64(o.cfg.MaxBytes) {
			remaining -= int64(o.entries[cutAt].encodedSize())
			cutAt++
		}
	}
	if cutAt <= 0 {
		return 0
	}
	removed := 0
	for i := 0; i < cutAt; i++ {
		if o.entries[i].Seq > o.floorSeq {
			o.floorSeq = o.entries[i].Seq
		}
		o.nbytes -= int64(o.entries[i].encodedSize())
		removed++
	}
	o.entries = append([]OplogEntry(nil), o.entries[cutAt:]...)
	if o.nbytes < 0 {
		o.nbytes = 0
	}
	if removed > 0 && o.file != nil {
		if err := o.rewriteLocked(); err != nil {
			// Rewrite failures leave stale entries on disk; the in-memory state
			// remains authoritative until the next successful rewrite.
		}
	}
	return removed
}

func (o *Oplog) rewriteLocked() error {
	if o.cfg.Path == "" {
		return nil
	}
	tmp := o.cfg.Path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return core.Wrap(core.KindIO, err, "create oplog rewrite")
	}
	writeLine := func(v any) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		_, err = f.Write(append(b, '\n'))
		return err
	}
	if err := writeLine(oplogMetaRecord{Meta: &oplogMeta{NextSeq: o.nextSeq, FloorSeq: o.floorSeq}}); err != nil {
		_ = f.Close()
		return core.Wrap(core.KindIO, err, "write oplog meta")
	}
	for _, e := range o.entries {
		if err := writeLine(e); err != nil {
			_ = f.Close()
			return core.Wrap(core.KindIO, err, "write oplog entry")
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return core.Wrap(core.KindIO, err, "sync oplog rewrite")
	}
	if err := f.Close(); err != nil {
		return core.Wrap(core.KindIO, err, "close oplog rewrite")
	}
	if err := os.Rename(tmp, o.cfg.Path); err != nil {
		return core.Wrap(core.KindIO, err, "rename oplog rewrite")
	}
	if o.file != nil {
		_ = o.file.Close()
	}
	nf, err := os.OpenFile(o.cfg.Path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return core.Wrap(core.KindIO, err, "reopen oplog")
	}
	o.file = nf
	return nil
}

// ResolveToken validates a resume token against the retained range and returns
// its sequence number. A token older than the retained oplog or ahead of the
// head returns a clear error with resync_required details.
func (o *Oplog) ResolveToken(tok ResumeToken) (uint64, error) {
	seq, err := DecodeResumeToken(tok)
	if err != nil {
		return 0, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if seq < o.floorSeq {
		return 0, core.Newf(core.KindConflict, "resume token seq %d is older than oplog floor %d; resync required", seq, o.floorSeq).
			WithDetail("reason", "tombstone_gap").
			WithDetail("resume_token_expired", "true").
			WithDetail("resync_required", "true")
	}
	if seq > o.headLocked() {
		return 0, core.Newf(core.KindValidation, "resume token seq %d is ahead of oplog head %d", seq, o.headLocked()).
			WithDetail("reason", "resume_token_invalid")
	}
	return seq, nil
}

// WaitFor waits until the oplog head is greater than afterSeq or timeout
// elapses. A timeout <= 0 waits until an event arrives or the log closes.
func (o *Oplog) WaitFor(afterSeq uint64, timeout time.Duration) bool {
	var timer *time.Timer
	var timerC <-chan time.Time
	if timeout > 0 {
		timer = time.NewTimer(timeout)
		defer timer.Stop()
		timerC = timer.C
	}
	for {
		o.mu.Lock()
		if o.headLocked() > afterSeq {
			o.mu.Unlock()
			return true
		}
		if o.closed {
			o.mu.Unlock()
			return false
		}
		ch := o.waitCh
		o.mu.Unlock()
		select {
		case <-ch:
		case <-timerC:
			return false
		}
	}
}

// Close flushes and closes the backing file, waking blocked readers.
func (o *Oplog) Close() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return nil
	}
	o.closed = true
	o.broadcastLocked()
	if o.file != nil {
		err := o.file.Close()
		o.file = nil
		return err
	}
	return nil
}

// retentionFloorAt reports the highest sequence that would be pruned at now for
// the configured retention window (used by tests and resync checks).
func (o *Oplog) retentionFloorAt(now time.Time) uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.cfg.Retention <= 0 {
		return o.floorSeq
	}
	cutoff := now.Add(-o.cfg.Retention).UnixMilli()
	var floor uint64 = o.floorSeq
	for _, e := range o.entries {
		if e.AtMS != 0 && e.AtMS < cutoff && e.Seq > floor {
			floor = e.Seq
		}
	}
	return floor
}
