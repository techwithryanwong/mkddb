package edge

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	mrand "math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Offline mutation queue and reconnect logic for edge clients.
// Best practices implemented here (see docs/OFFLINE_SYNC.md §8):
//
//   - durable append-only local outbox persisted atomically with the local
//     apply (same local transaction/WAL batch via embedded DB); the client only
//     trims an op after a durable server ack (at-least-once + idempotency)
//   - chained local edits: every op after the first pending op on the same doc
//     carries PrevOpID (the previous pending op's OpID) and keeps the original
//     baseVersion; the server chains it on the previous op's result
//   - offline multi-doc transactions: ops in one txn group (TxnGroupID, Atomic)
//     stay contiguous and are trimmed only when the whole group is acked
//   - per-document FIFO ordering; safe coalescing of consecutive $set updates
//     on the same field of the same document (never counters/array ops/chains)
//   - exponential backoff with jitter (1s -> 5min cap, ±20%); pause on permanent
//     errors (device_revoked/forbidden/schema_outdated)
//   - bounded queue + bounded local cache (never evict pending ops)
//   - read-your-writes overlay over the local outbox
//   - multi-tab/instance single-writer lock (file lock + Web Locks adapter)
//   - local cache/outbox encryption hook (at-rest key adapter)

// OutboxState is the lifecycle of a pending op in the client outbox.
type OutboxState string

const (
	OutboxPending  OutboxState = "pending"
	OutboxInflight OutboxState = "inflight"
	OutboxDone     OutboxState = "done"
	OutboxConflict OutboxState = "conflict"
	OutboxFailed   OutboxState = "failed"
)

// PendingOp is one queued offline mutation (durable outbox entry).
type PendingOp struct {
	ClientID      string // stable per-install UUID
	OpID          string // UUID idempotency key: (ClientID, OpID)
	ScopeID       string
	Namespace     string
	ID            string // user-facing _id
	Op            ChangeOp
	BaseVersion   string // server version before the first pending op on this doc
	PrevOpID      string // previous pending op on the same doc (chain), if any
	HLC           uint64 // hybrid logical clock (advisory; server clamps skew)
	Payload       []byte // full doc for insert/replace
	UpdatedFields []byte // delta for update ($set fields as JSON document)
	RemovedFields []string
	TxnGroupID    string // set for an offline atomic multi-doc txn group
	Retries       uint32
	State         OutboxState
	CreatedAtMS   int64
	NextAttemptMS int64 // earliest retry time after backoff (0 = now)
	LastError     string
}

// --- persistence seam ---

// OutboxStore is the durable append-only outbox seam. The embedded DB adapter
// implements OutboxAtomicStore to append the op in the same local WAL
// transaction as the local apply.
type OutboxStore interface {
	// Append durably appends one outbox record before returning.
	Append(op PendingOp) error
	// Rewrite atomically replaces the durable queue (trim/coalesce/state
	// updates, and rollback on failed atomic apply).
	Rewrite(ops []PendingOp) error
	// Load restores durable outbox records in queue order (torn tails ignored).
	Load() ([]PendingOp, error)
}

// OutboxAtomicStore is implemented by embedded stores that can persist the
// local apply and the outbox append in one atomic durable batch.
type OutboxAtomicStore interface {
	OutboxStore
	AppendAndApply(op PendingOp, apply func() error) error
}

// MemoryOutboxStore is an in-memory OutboxStore (tests/ephemeral clients).
type MemoryOutboxStore struct {
	mu   sync.Mutex
	ops  []PendingOp
	fail error
}

// NewMemoryOutboxStore creates an empty in-memory store.
func NewMemoryOutboxStore() *MemoryOutboxStore { return &MemoryOutboxStore{} }

func (s *MemoryOutboxStore) Append(op PendingOp) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		return s.fail
	}
	s.ops = append(s.ops, clonePendingOp(op))
	return nil
}

func (s *MemoryOutboxStore) Rewrite(ops []PendingOp) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		return s.fail
	}
	out := make([]PendingOp, len(ops))
	for i := range ops {
		out[i] = clonePendingOp(ops[i])
	}
	s.ops = out
	return nil
}

func (s *MemoryOutboxStore) Load() ([]PendingOp, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]PendingOp, len(s.ops))
	for i := range s.ops {
		out[i] = clonePendingOp(s.ops[i])
	}
	return out, nil
}

// OutboxCipher is the at-rest encryption hook for the local outbox/cache.
type OutboxCipher interface {
	Encrypt(plaintext []byte) ([]byte, error)
	Decrypt(ciphertext []byte) ([]byte, error)
}

// FileOutboxStore is a durable append-only outbox file with CRC framing and an
// optional at-rest encryption hook. Each frame:
//
//	magic "MKO1" | payloadLen u32 | payload | crc32c u32
//
// payload is JSON (encrypted via Cipher when configured).
type FileOutboxStore struct {
	Path   string
	Cipher OutboxCipher
	mu     sync.Mutex
}

const outboxMagic = "MKO1"

func (s *FileOutboxStore) encodeRecord(op PendingOp) ([]byte, error) {
	data, err := json.Marshal(op)
	if err != nil {
		return nil, core.Wrap(core.KindInternal, err, "encode pending op")
	}
	if s.Cipher != nil {
		enc, err := s.Cipher.Encrypt(data)
		if err != nil {
			return nil, err
		}
		data = enc
	}
	frame := make([]byte, 0, 8+len(data)+4)
	frame = append(frame, outboxMagic...)
	frame = binary.LittleEndian.AppendUint32(frame, uint32(len(data)))
	frame = append(frame, data...)
	frame = binary.LittleEndian.AppendUint32(frame, crc32.ChecksumIEEE(frame))
	return frame, nil
}

func (s *FileOutboxStore) Append(op PendingOp) error {
	if s.Path == "" {
		return core.Newf(core.KindValidation, "file outbox store requires a path")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(s.Path), 0o700); err != nil {
		return core.Wrap(core.KindIO, err, "create outbox dir")
	}
	frame, err := s.encodeRecord(op)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(s.Path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return core.Wrap(core.KindIO, err, "open outbox file")
	}
	_, werr := f.Write(frame)
	if werr == nil {
		werr = f.Sync()
	}
	cerr := f.Close()
	if werr != nil {
		return core.Wrap(core.KindIO, werr, "append outbox record")
	}
	if cerr != nil {
		return core.Wrap(core.KindIO, cerr, "close outbox file")
	}
	return nil
}

func (s *FileOutboxStore) Rewrite(ops []PendingOp) error {
	if s.Path == "" {
		return core.Newf(core.KindValidation, "file outbox store requires a path")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(s.Path), 0o700); err != nil {
		return core.Wrap(core.KindIO, err, "create outbox dir")
	}
	var buf bytes.Buffer
	for _, op := range ops {
		frame, err := s.encodeRecord(op)
		if err != nil {
			return err
		}
		buf.Write(frame)
	}
	tmp := s.Path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return core.Wrap(core.KindIO, err, "create outbox temp")
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return core.Wrap(core.KindIO, err, "write outbox temp")
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return core.Wrap(core.KindIO, err, "sync outbox temp")
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, s.Path); err != nil {
		return core.Wrap(core.KindIO, err, "rename outbox file")
	}
	return nil
}

func (s *FileOutboxStore) Load() ([]PendingOp, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := os.ReadFile(s.Path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, core.Wrap(core.KindIO, err, "read outbox file")
	}
	var out []PendingOp
	off := 0
	for off+8 <= len(data) {
		if string(data[off:off+4]) != outboxMagic {
			// Torn/corrupt tail at offset: treat remaining bytes as torn tail
			// when they are the suffix of the log.
			break
		}
		n := int(binary.LittleEndian.Uint32(data[off+4 : off+8]))
		if n < 0 || off+8+n+4 > len(data) {
			break // torn tail record
		}
		body := data[off+8 : off+8+n]
		want := binary.LittleEndian.Uint32(data[off+8+n : off+12+n])
		got := crc32.ChecksumIEEE(data[off : off+8+n])
		if want != got {
			if off+8+n+4 == len(data) {
				break // torn/corrupt final frame
			}
			return nil, core.Newf(core.KindCorrupt, "outbox record checksum mismatch at offset %d", off)
		}
		plain := body
		if s.Cipher != nil {
			plain, err = s.Cipher.Decrypt(body)
			if err != nil {
				return nil, core.Wrap(core.KindCorrupt, err, "decrypt outbox record")
			}
		}
		var op PendingOp
		if err := json.Unmarshal(plain, &op); err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "decode outbox record")
		}
		out = append(out, op)
		off += 8 + n + 4
	}
	if off < len(data) {
		// Truncate a torn tail so subsequent appends remain readable.
		if f, ferr := os.OpenFile(s.Path, os.O_WRONLY, 0o600); ferr == nil {
			_ = f.Truncate(int64(off))
			_ = f.Sync()
			_ = f.Close()
		}
	}
	return out, nil
}

// AppendAndApply persists the op then applies the local mutation; if apply
// fails the durable append is rolled back so the queue/local state stay
// atomic. Embedded DB adapters should implement a true single-WAL-batch hook.
func (s *FileOutboxStore) AppendAndApply(op PendingOp, apply func() error) error {
	if err := s.Append(op); err != nil {
		return err
	}
	if apply == nil {
		return nil
	}
	if err := apply(); err != nil {
		ops, lerr := s.Load()
		if lerr == nil {
			for i := len(ops) - 1; i >= 0; i-- {
				if ops[i].OpID == op.OpID && ops[i].ClientID == op.ClientID {
					ops = append(ops[:i], ops[i+1:]...)
					break
				}
			}
			_ = s.Rewrite(ops)
		}
		return err
	}
	return nil
}

func clonePendingOp(op PendingOp) PendingOp {
	cp := op
	if op.Payload != nil {
		cp.Payload = append([]byte(nil), op.Payload...)
	}
	if op.UpdatedFields != nil {
		cp.UpdatedFields = append([]byte(nil), op.UpdatedFields...)
	}
	if op.RemovedFields != nil {
		cp.RemovedFields = append([]string(nil), op.RemovedFields...)
	}
	return cp
}

// --- single-writer lock ---

// SingleWriterLock prevents concurrent writers (multiple tabs/instances)
// mutating the same local outbox/cache.
type SingleWriterLock interface {
	// Acquire blocks until the lock is held; the returned func releases it.
	Acquire() (release func() error, err error)
	// TryAcquire acquires without blocking; ok is false when another writer
	// holds the lock.
	TryAcquire() (release func() error, ok bool, err error)
}

// FileSingleWriterLock uses an exclusive lock file (O_CREATE|O_EXCL) so
// multiple processes/instances cannot write the same outbox.
type FileSingleWriterLock struct {
	Path string
}

func (l *FileSingleWriterLock) TryAcquire() (func() error, bool, error) {
	if l.Path == "" {
		return nil, false, core.Newf(core.KindValidation, "lock path required")
	}
	if err := os.MkdirAll(filepath.Dir(l.Path), 0o700); err != nil {
		return nil, false, core.Wrap(core.KindIO, err, "create lock dir")
	}
	f, err := os.OpenFile(l.Path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		if os.IsExist(err) {
			return nil, false, nil
		}
		return nil, false, core.Wrap(core.KindIO, err, "acquire writer lock")
	}
	_, _ = f.WriteString("locked\n")
	_ = f.Close()
	var once sync.Once
	release := func() error {
		var rerr error
		once.Do(func() { rerr = os.Remove(l.Path) })
		return rerr
	}
	return release, true, nil
}

func (l *FileSingleWriterLock) Acquire() (func() error, error) {
	release, ok, err := l.TryAcquire()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, core.Newf(core.KindConflict, "outbox writer lock is held by another instance")
	}
	return release, nil
}

// WebLocksAdapter is the browser Web Locks API (navigator.locks) adapter seam.
type WebLocksAdapter interface {
	// Request acquires a named lock without blocking; ok=false if held.
	Request(name string) (release func() error, ok bool, err error)
}

// WebLocksWriterLock adapts a WebLocksAdapter to SingleWriterLock.
type WebLocksWriterLock struct {
	Name    string
	Adapter WebLocksAdapter
}

func (w *WebLocksWriterLock) TryAcquire() (func() error, bool, error) {
	if w.Adapter == nil {
		return nil, false, core.Newf(core.KindUnsupported, "Web Locks adapter is not configured")
	}
	return w.Adapter.Request(w.Name)
}

func (w *WebLocksWriterLock) Acquire() (func() error, error) {
	release, ok, err := w.TryAcquire()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, core.Newf(core.KindConflict, "web lock %q is held", w.Name)
	}
	return release, nil
}

// --- queue ---

// OfflineQueueOptions configures an offline outbox.
type OfflineQueueOptions struct {
	Store    OutboxStore
	MaxBytes int64 // <=0 unlimited pending op bytes
	MaxOps   int   // <=0 unlimited pending op count
	Lock     SingleWriterLock
	Now      func() int64
}

// OfflineQueue is the client-side durable pending-op queue/outbox.
type OfflineQueue struct {
	Ops []PendingOp

	Store    OutboxStore
	MaxBytes int64
	MaxOps   int
	Lock     SingleWriterLock
	Now      func() int64

	mu          sync.Mutex
	paused      bool
	pauseReason string
	seq         uint64
	lockRelease func() error

	// metrics
	TotalEnqueued  uint64
	TotalTrimmed   uint64
	TotalCoalesced uint64
	TotalRetries   uint64
	PausedCount    uint64
}

// OpenOfflineQueue opens a queue over store and restores durable pending ops.
// Ops left Inflight by a crash are reset to Pending (at-least-once retry).
func OpenOfflineQueue(store OutboxStore) (*OfflineQueue, error) {
	q := &OfflineQueue{}
	if err := q.Open(OfflineQueueOptions{Store: store}); err != nil {
		return nil, err
	}
	return q, nil
}

// NewOfflineQueue is an alias for OpenOfflineQueue.
func NewOfflineQueue(store OutboxStore) (*OfflineQueue, error) { return OpenOfflineQueue(store) }

// Open initializes the queue from opts (loading and resetting inflight ops).
func (q *OfflineQueue) Open(opts OfflineQueueOptions) error {
	if q == nil {
		return core.Newf(core.KindValidation, "nil offline queue")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.Store = opts.Store
	q.MaxBytes = opts.MaxBytes
	q.MaxOps = opts.MaxOps
	q.Lock = opts.Lock
	q.Now = opts.Now
	q.Ops = nil
	if q.Store != nil {
		ops, err := q.Store.Load()
		if err != nil {
			return err
		}
		changed := false
		for i := range ops {
			if ops[i].State == "" {
				ops[i].State = OutboxPending
			}
			if ops[i].State == OutboxInflight {
				ops[i].State = OutboxPending
				changed = true
			}
			if ops[i].ClientID == "" || ops[i].OpID == "" {
				return core.Newf(core.KindCorrupt, "persisted outbox op missing identity")
			}
		}
		q.Ops = ops
		if changed {
			if err := q.Store.Rewrite(q.Ops); err != nil {
				return err
			}
		}
	}
	for i := range q.Ops {
		if q.Ops[i].OpID > "" && q.seq == 0 {
			// sequence is only used for generated OpIDs; restart at 1
			q.seq = uint64(i)
		}
	}
	q.paused = false
	q.pauseReason = ""
	q.lockRelease = nil
	return nil
}

func (q *OfflineQueue) nowMS() int64 {
	if q.Now != nil {
		return q.Now()
	}
	return time.Now().UnixMilli()
}

// AcquireWriterLock acquires the single-writer lock if configured.
func (q *OfflineQueue) AcquireWriterLock() (func() error, error) {
	if q.Lock == nil {
		return func() error { return nil }, nil
	}
	release, err := q.Lock.Acquire()
	if err != nil {
		return nil, err
	}
	var once sync.Once
	wrapped := func() error {
		var rerr error
		once.Do(func() {
			rerr = release()
			q.mu.Lock()
			if q.lockRelease != nil {
				q.lockRelease = nil
			}
			q.mu.Unlock()
		})
		return rerr
	}
	q.mu.Lock()
	q.lockRelease = wrapped
	q.mu.Unlock()
	return wrapped, nil
}

func outboxOpBytes(op PendingOp) int64 {
	n := int64(len(op.OpID) + len(op.Namespace) + len(op.ID) + len(op.BaseVersion) + len(op.PrevOpID) + len(op.Payload) + len(op.UpdatedFields) + len(op.TxnGroupID) + len(op.ScopeID) + len(op.ClientID))
	for _, f := range op.RemovedFields {
		n += int64(len(f))
	}
	return n
}

func (q *OfflineQueue) totalBytesLocked() int64 {
	var n int64
	for i := range q.Ops {
		if q.Ops[i].State == OutboxDone {
			continue
		}
		n += outboxOpBytes(q.Ops[i])
	}
	return n
}

func (q *OfflineQueue) activeCountLocked() int {
	n := 0
	for i := range q.Ops {
		if q.Ops[i].State != OutboxDone {
			n++
		}
	}
	return n
}

func findOpLocked(q *OfflineQueue, opID string) int {
	for i := range q.Ops {
		if q.Ops[i].OpID == opID {
			return i
		}
	}
	return -1
}

func (q *OfflineQueue) activeForDocLocked(namespace, id, clientID string) []int {
	var out []int
	for i := range q.Ops {
		op := &q.Ops[i]
		if op.Namespace == namespace && op.ID == id && (clientID == "" || op.ClientID == clientID) &&
			op.State != OutboxDone && op.State != OutboxFailed {
			out = append(out, i)
		}
	}
	return out
}

func (q *OfflineQueue) rootBaseVersionLocked(op *PendingOp) string {
	base := op.BaseVersion
	seen := map[string]bool{op.OpID: true}
	cur := op
	for cur != nil && cur.PrevOpID != "" {
		if seen[cur.PrevOpID] {
			break
		}
		seen[cur.PrevOpID] = true
		idx := findOpLocked(q, cur.PrevOpID)
		if idx < 0 {
			break
		}
		cur = &q.Ops[idx]
		if cur.BaseVersion != "" {
			base = cur.BaseVersion
		}
	}
	return base
}

// prepareOpLocked validates an op, fills defaults/chaining/group ordering and
// returns the (possibly updated) op without mutating q.Ops yet.
func (q *OfflineQueue) prepareOpLocked(op PendingOp) (PendingOp, int, error) {
	if op.Namespace == "" || op.ID == "" {
		return op, -1, core.Newf(core.KindValidation, "pending op requires namespace and id")
	}
	switch op.Op {
	case OpInsert, OpUpdate, OpReplace, OpDelete, OpScopeExit:
	default:
		return op, -1, core.Newf(core.KindValidation, "invalid pending op %q", op.Op)
	}
	if op.OpID == "" {
		q.seq++
		op.OpID = "local-op-" + itoa64(q.nowMS()) + "-" + itoa64(int64(q.seq))
	}
	if findOpLocked(q, op.OpID) >= 0 {
		return op, -1, core.Newf(core.KindDuplicateKey, "duplicate outbox opId %q", op.OpID)
	}
	if op.State == "" {
		op.State = OutboxPending
	}
	if op.CreatedAtMS == 0 {
		op.CreatedAtMS = q.nowMS()
	}
	if op.HLC == 0 {
		op.HLC = uint64(op.CreatedAtMS)
	}
	// Chain rule: ops for the same document chain onto the previous active op
	// and keep the original baseVersion.
	active := q.activeForDocLocked(op.Namespace, op.ID, op.ClientID)
	var prev *PendingOp
	if len(active) > 0 {
		prev = &q.Ops[active[len(active)-1]]
	}
	if op.PrevOpID == "" && prev != nil {
		op.PrevOpID = prev.OpID
	}
	if op.PrevOpID != "" {
		pidx := findOpLocked(q, op.PrevOpID)
		if pidx < 0 {
			return op, -1, core.Newf(core.KindValidation, "pending op prevOpId %q not found", op.PrevOpID)
		}
		parent := &q.Ops[pidx]
		if parent.Namespace != op.Namespace || parent.ID != op.ID {
			return op, -1, core.Newf(core.KindValidation, "pending op chain crosses documents")
		}
		if parent.ClientID != op.ClientID && op.ClientID != "" && parent.ClientID != "" {
			return op, -1, core.Newf(core.KindValidation, "pending op chain crosses clients")
		}
		if parent.State == OutboxFailed {
			return op, -1, core.Newf(core.KindConflict, "pending op chain parent failed")
		}
		// Chain ops share the original baseVersion of the chain head.
		rootBase := q.rootBaseVersionLocked(&op)
		if rootBase != "" {
			op.BaseVersion = rootBase
		} else if op.BaseVersion == "" {
			op.BaseVersion = parent.BaseVersion
		}
	}
	// Quota accounting (all non-done pending ops, never evicting).
	if q.MaxOps > 0 && q.activeCountLocked()+1 > q.MaxOps {
		return op, -1, core.Newf(core.KindStorageFull, "offline outbox op quota %d exceeded", q.MaxOps)
	}
	if q.MaxBytes > 0 && q.totalBytesLocked()+outboxOpBytes(op) > q.MaxBytes {
		return op, -1, core.Newf(core.KindStorageFull, "offline outbox byte quota %d exceeded", q.MaxBytes)
	}
	insertAt := len(q.Ops)
	if op.TxnGroupID != "" {
		// Atomic group queueing: group members stay contiguous. Insert right
		// after the last existing op of the group (or at the end).
		last := -1
		groupCount := 0
		for i := range q.Ops {
			if q.Ops[i].TxnGroupID == op.TxnGroupID {
				last = i
				groupCount++
			}
		}
		if groupCount >= MaxTxnGroupOps {
			return op, -1, core.Newf(core.KindValidation, "txn group %q exceeds max ops %d", op.TxnGroupID, MaxTxnGroupOps)
		}
		if last >= 0 {
			insertAt = last + 1
		}
	}
	return op, insertAt, nil
}

// MaxTxnGroupOps matches the sync config limit for atomic offline txn groups.
const MaxTxnGroupOps = 100

// Enqueue appends and persists an op.
func (q *OfflineQueue) Enqueue(op PendingOp) error {
	if q == nil {
		return core.Newf(core.KindValidation, "nil offline queue")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	op, insertAt, err := q.prepareOpLocked(op)
	if err != nil {
		return err
	}
	op = clonePendingOp(op)
	// Restore the exact member order before persisting: insert at position.
	var newOps []PendingOp
	if insertAt >= len(q.Ops) {
		// fast durable append
		if q.Store != nil {
			if err := q.Store.Append(op); err != nil {
				return err
			}
		}
		newOps = append(q.Ops, op)
	} else {
		newOps = make([]PendingOp, 0, len(q.Ops)+1)
		newOps = append(newOps, q.Ops[:insertAt]...)
		newOps = append(newOps, op)
		newOps = append(newOps, q.Ops[insertAt:]...)
		if q.Store != nil {
			if err := q.Store.Rewrite(newOps); err != nil {
				return err
			}
		}
	}
	q.Ops = newOps
	q.TotalEnqueued++
	return nil
}

// EnqueueGroup queues all ops atomically as one txn group batch (persisted in
// one Rewrite; either every op is queued or none).
func (q *OfflineQueue) EnqueueGroup(groupID string, ops []PendingOp) error {
	if q == nil {
		return core.Newf(core.KindValidation, "nil offline queue")
	}
	if groupID == "" {
		return core.Newf(core.KindValidation, "txn group id required")
	}
	if len(ops) == 0 || len(ops) > MaxTxnGroupOps {
		return core.Newf(core.KindValidation, "txn group requires 1..%d ops", MaxTxnGroupOps)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	trial := make([]PendingOp, len(q.Ops))
	copy(trial, q.Ops)
	// Use a temporary queue view to validate/prepare each op with chaining.
	tmp := &OfflineQueue{Ops: trial, MaxBytes: q.MaxBytes, MaxOps: q.MaxOps, Now: q.Now, seq: q.seq}
	prepared := make([]PendingOp, 0, len(ops))
	totalBytes := q.totalBytesLocked()
	count := q.activeCountLocked()
	// Existing group ops count toward the max group size.
	for i := range q.Ops {
		if q.Ops[i].TxnGroupID == groupID {
			count += 0
		}
	}
	groupExisting := 0
	for i := range q.Ops {
		if q.Ops[i].TxnGroupID == groupID {
			groupExisting++
		}
	}
	if groupExisting+len(ops) > MaxTxnGroupOps {
		return core.Newf(core.KindValidation, "txn group %q exceeds max ops %d", groupID, MaxTxnGroupOps)
	}
	for _, raw := range ops {
		op := raw
		if op.OpID == "" {
			tmp.seq++
			op.OpID = "local-op-" + itoa64(q.nowMS()) + "-" + itoa64(int64(tmp.seq))
		}
		op.TxnGroupID = groupID
		if op.Namespace == "" || op.ID == "" {
			return core.Newf(core.KindValidation, "pending op requires namespace and id")
		}
		switch op.Op {
		case OpInsert, OpUpdate, OpReplace, OpDelete:
		default:
			return core.Newf(core.KindValidation, "invalid pending op %q", op.Op)
		}
		if op.State == "" {
			op.State = OutboxPending
		}
		if op.CreatedAtMS == 0 {
			op.CreatedAtMS = q.nowMS()
		}
		if op.HLC == 0 {
			op.HLC = uint64(op.CreatedAtMS)
		}
		if findOpLocked(tmp, op.OpID) >= 0 {
			return core.Newf(core.KindDuplicateKey, "duplicate outbox opId %q", op.OpID)
		}
		if q.MaxOps > 0 && count+1 > q.MaxOps {
			return core.Newf(core.KindStorageFull, "offline outbox op quota %d exceeded", q.MaxOps)
		}
		totalBytes += outboxOpBytes(op)
		if q.MaxBytes > 0 && totalBytes > q.MaxBytes {
			return core.Newf(core.KindStorageFull, "offline outbox byte quota %d exceeded", q.MaxBytes)
		}
		count++
		op = clonePendingOp(op)
		tmp.Ops = append(tmp.Ops, op)
		prepared = append(prepared, op)
	}
	finalOps := make([]PendingOp, 0, len(q.Ops)+len(prepared))
	if groupExisting > 0 {
		last := -1
		for i := range q.Ops {
			if q.Ops[i].TxnGroupID == groupID {
				last = i
			}
		}
		finalOps = append(finalOps, q.Ops[:last+1]...)
		finalOps = append(finalOps, prepared...)
		finalOps = append(finalOps, q.Ops[last+1:]...)
	} else {
		finalOps = append(finalOps, q.Ops...)
		finalOps = append(finalOps, prepared...)
	}
	if q.Store != nil {
		if err := q.Store.Rewrite(finalOps); err != nil {
			return err
		}
	}
	q.Ops = finalOps
	q.seq = tmp.seq
	q.TotalEnqueued += uint64(len(prepared))
	return nil
}

// EnqueueAtomic atomically persists the local apply and outbox append. If the
// embedded store implements OutboxAtomicStore it is used directly; otherwise
// the append is durable before apply, and a failed apply rolls the record back.
func (q *OfflineQueue) EnqueueAtomic(apply func() error, op PendingOp) error {
	if q == nil {
		return core.Newf(core.KindValidation, "nil offline queue")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	op, insertAt, err := q.prepareOpLocked(op)
	if err != nil {
		return err
	}
	op = clonePendingOp(op)
	persist := func() error {
		if q.Store == nil {
			return nil
		}
		if insertAt >= len(q.Ops) {
			return q.Store.Append(op)
		}
		newOps := make([]PendingOp, 0, len(q.Ops)+1)
		newOps = append(newOps, q.Ops[:insertAt]...)
		newOps = append(newOps, op)
		newOps = append(newOps, q.Ops[insertAt:]...)
		return q.Store.Rewrite(newOps)
	}
	if atomicStore, ok := q.Store.(OutboxAtomicStore); ok {
		if err := atomicStore.AppendAndApply(op, apply); err != nil {
			return err
		}
	} else {
		if err := persist(); err != nil {
			return err
		}
		if apply != nil {
			if err := apply(); err != nil {
				// Roll back durable + in-memory state.
				rollback := make([]PendingOp, 0, len(q.Ops))
				rollback = append(rollback, q.Ops...)
				// The durable store has the new op at insertAt; rewrite without it.
				durable := make([]PendingOp, 0, len(rollback)+1)
				durable = append(durable, rollback[:insertAt]...)
				durable = append(durable, op)
				durable = append(durable, rollback[insertAt:]...)
				clean := durable[:0]
				for i := range durable {
					if durable[i].OpID == op.OpID && durable[i].ClientID == op.ClientID {
						continue
					}
					clean = append(clean, durable[i])
				}
				if q.Store != nil {
					_ = q.Store.Rewrite(clean)
				}
				return err
			}
		}
	}
	if insertAt >= len(q.Ops) {
		q.Ops = append(q.Ops, op)
	} else {
		newOps := make([]PendingOp, 0, len(q.Ops)+1)
		newOps = append(newOps, q.Ops[:insertAt]...)
		newOps = append(newOps, op)
		newOps = append(newOps, q.Ops[insertAt:]...)
		q.Ops = newOps
	}
	q.TotalEnqueued++
	return nil
}

func (q *OfflineQueue) rewriteLocked() error {
	if q.Store == nil {
		return nil
	}
	cp := make([]PendingOp, len(q.Ops))
	for i := range q.Ops {
		cp[i] = clonePendingOp(q.Ops[i])
	}
	return q.Store.Rewrite(cp)
}

// MarkInflight moves an op to inflight before a push attempt.
func (q *OfflineQueue) MarkInflight(opID string) error {
	if q == nil {
		return core.Newf(core.KindValidation, "nil offline queue")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	idx := findOpLocked(q, opID)
	if idx < 0 {
		return core.Newf(core.KindNotFound, "pending op %q not found", opID)
	}
	if q.paused {
		return core.Newf(core.KindConflict, "offline outbox is paused: %s", q.pauseReason)
	}
	if q.Ops[idx].State == OutboxPending || q.Ops[idx].State == "" {
		q.Ops[idx].State = OutboxInflight
		return q.rewriteLocked()
	}
	return nil
}

// TrimAcked removes ops whose server ack has been durably applied. Ops in an
// atomic txn group are only trimmed once every op in that group is acked (or
// marked done); partially acked groups keep their acked members queued until
// the group resolves as a unit.
func (q *OfflineQueue) TrimAcked(ackedOpIDs []string) error {
	if q == nil {
		return core.Newf(core.KindValidation, "nil offline queue")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	acked := make(map[string]bool, len(ackedOpIDs))
	for _, id := range ackedOpIDs {
		acked[id] = true
	}
	groupResolved := map[string]bool{}
	for i := range q.Ops {
		if g := q.Ops[i].TxnGroupID; g != "" {
			groupResolved[g] = true
		}
	}
	// Determine which groups are fully acked/done.
	groupComplete := map[string]bool{}
	for g := range groupResolved {
		complete := true
		for i := range q.Ops {
			op := &q.Ops[i]
			if op.TxnGroupID != g {
				continue
			}
			if !acked[op.OpID] && op.State != OutboxDone {
				complete = false
				break
			}
		}
		groupComplete[g] = complete
	}
	out := q.Ops[:0]
	removed := 0
	for i := range q.Ops {
		op := q.Ops[i]
		remove := false
		if op.TxnGroupID == "" {
			remove = acked[op.OpID] || op.State == OutboxDone
		} else if groupComplete[op.TxnGroupID] {
			remove = acked[op.OpID] || op.State == OutboxDone
		}
		if remove {
			removed++
			continue
		}
		out = append(out, op)
	}
	for i := len(out); i < len(q.Ops); i++ {
		q.Ops[i] = PendingOp{}
	}
	q.Ops = out
	if removed > 0 {
		q.TotalTrimmed += uint64(removed)
		return q.rewriteLocked()
	}
	return nil
}

// --- safe coalescing of $set deltas ---

// EncodeUpdateDelta encodes a $set delta (field path -> value) for
// PendingOp.UpdatedFields.
func EncodeUpdateDelta(fields map[string]core.Value) ([]byte, error) {
	doc := make(core.Document, 0, len(fields))
	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		doc = append(doc, core.Field{Key: k, Value: fields[k].Clone()})
	}
	s, err := codec.ToExtendedJSON(doc)
	if err != nil {
		return nil, err
	}
	return []byte(s), nil
}

func decodeSetDelta(raw []byte) (map[string]core.Value, error) {
	if len(raw) == 0 {
		return nil, core.Newf(core.KindValidation, "empty update delta")
	}
	doc, err := codec.FromJSON(string(raw))
	if err != nil {
		return nil, err
	}
	// Accept both a plain field map and a {"$set": {...}} wrapper.
	if len(doc) == 1 && doc[0].Key == "$set" && doc[0].Value.Kind == core.KindDocument {
		doc = doc[0].Value.Doc
	}
	out := make(map[string]core.Value, len(doc))
	for _, f := range doc {
		if len(f.Key) == 0 || f.Key[0] == '$' {
			return nil, core.Newf(core.KindValidation, "update delta field %q is not a plain $set", f.Key)
		}
		out[f.Key] = f.Value.Clone()
	}
	return out, nil
}

func encodeDeltaMap(fields map[string]core.Value) ([]byte, error) {
	return EncodeUpdateDelta(fields)
}

// Coalesce safely merges consecutive pure-$set update ops on the same document
// when they touch the same field(s). Never coalesces counters/array operators
// ($inc/$push/...), dependency chains (PrevOpID), or atomic txn group members.
func (q *OfflineQueue) Coalesce() error {
	if q == nil {
		return core.Newf(core.KindValidation, "nil offline queue")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.Ops) < 2 {
		return nil
	}
	removed := 0
	out := make([]PendingOp, 0, len(q.Ops))
	for i := 0; i < len(q.Ops); i++ {
		op := q.Ops[i]
		if len(out) == 0 {
			out = append(out, op)
			continue
		}
		prev := &out[len(out)-1]
		if merged, ok := coalescePair(prev, op); ok {
			*prev = merged
			removed++
			continue
		}
		out = append(out, op)
	}
	if removed == 0 {
		return nil
	}
	for i := len(out); i < len(q.Ops); i++ {
		q.Ops[i] = PendingOp{}
	}
	q.Ops = out
	q.TotalCoalesced += uint64(removed)
	return q.rewriteLocked()
}

func coalescePair(a *PendingOp, b PendingOp) (PendingOp, bool) {
	if a.Op != OpUpdate || b.Op != OpUpdate {
		return PendingOp{}, false
	}
	if a.ClientID != b.ClientID || a.ScopeID != b.ScopeID || a.Namespace != b.Namespace || a.ID != b.ID {
		return PendingOp{}, false
	}
	if a.PrevOpID != "" || b.PrevOpID != "" {
		// Never coalesce dependency-chain members.
		return PendingOp{}, false
	}
	if a.TxnGroupID != "" || b.TxnGroupID != "" {
		return PendingOp{}, false
	}
	if len(a.RemovedFields) > 0 || len(b.RemovedFields) > 0 {
		return PendingOp{}, false
	}
	if len(a.Payload) > 0 || len(b.Payload) > 0 {
		return PendingOp{}, false
	}
	if a.BaseVersion != b.BaseVersion {
		return PendingOp{}, false
	}
	if (a.State != OutboxPending && a.State != "") || (b.State != OutboxPending && b.State != "") {
		return PendingOp{}, false
	}
	da, err := decodeSetDelta(a.UpdatedFields)
	if err != nil || len(da) == 0 {
		return PendingOp{}, false
	}
	db, err := decodeSetDelta(b.UpdatedFields)
	if err != nil || len(db) == 0 {
		return PendingOp{}, false
	}
	// Same-field-only rule: every field set by b must already be set by a.
	for k := range db {
		if _, ok := da[k]; !ok {
			return PendingOp{}, false
		}
	}
	for k, v := range db {
		da[k] = v.Clone()
	}
	mergedRaw, err := encodeDeltaMap(da)
	if err != nil {
		return PendingOp{}, false
	}
	a.UpdatedFields = mergedRaw
	return *a, true
}

// --- retry/backoff and permanent error pause ---

// OutboxBackoffDelay computes the exponential backoff delay with ±20% jitter:
// 1s after the first retry, doubling up to a 5min cap; retryAfterSec overrides
// as a lower bound when non-zero.
func OutboxBackoffDelay(retries uint32, retryAfterSec int, rng *mrand.Rand) time.Duration {
	n := int(retries)
	if n < 1 {
		n = 1
	}
	base := time.Second
	for i := 1; i < n; i++ {
		base *= 2
		if base >= 5*time.Minute {
			base = 5 * time.Minute
			break
		}
	}
	if base > 5*time.Minute {
		base = 5 * time.Minute
	}
	var r float64
	if rng != nil {
		r = rng.Float64()
	} else {
		var b [8]byte
		_, _ = rand.Read(b[:])
		v := binary.LittleEndian.Uint64(b[:]) >> 11
		r = float64(v) / float64(uint64(1)<<53)
	}
	mult := 0.8 + 0.4*r // ±20% jitter
	d := time.Duration(float64(base) * mult)
	if retryAfterSec > 0 && time.Duration(retryAfterSec)*time.Second > d {
		d = time.Duration(retryAfterSec) * time.Second
	}
	return d
}

// RecordRetry increments the retry counter and schedules the next attempt with
// exponential backoff. A permanent error marks the op Failed and pauses the
// queue (permanent errors stop pushing until Resume).
func (q *OfflineQueue) RecordRetry(opID string, nowMS int64, retryAfterSec int, rng *mrand.Rand, permanent error) (time.Duration, error) {
	if q == nil {
		return 0, core.Newf(core.KindValidation, "nil offline queue")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	idx := findOpLocked(q, opID)
	if idx < 0 {
		return 0, core.Newf(core.KindNotFound, "pending op %q not found", opID)
	}
	op := &q.Ops[idx]
	if permanent != nil {
		op.State = OutboxFailed
		op.LastError = permanent.Error()
		q.paused = true
		q.pauseReason = permanent.Error()
		q.PausedCount++
		q.TotalRetries++
		if err := q.rewriteLocked(); err != nil {
			return 0, err
		}
		return 0, permanent
	}
	op.Retries++
	delay := OutboxBackoffDelay(op.Retries, retryAfterSec, rng)
	op.NextAttemptMS = nowMS + delay.Milliseconds()
	op.State = OutboxPending
	q.TotalRetries++
	if err := q.rewriteLocked(); err != nil {
		return delay, err
	}
	return delay, nil
}

// Pause pauses pushing (permanent error / auth failure).
func (q *OfflineQueue) Pause(reason string) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.paused = true
	q.pauseReason = reason
	q.PausedCount++
}

// Resume clears a pause.
func (q *OfflineQueue) Resume() {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.paused = false
	q.pauseReason = ""
}

// IsPaused reports whether pushing is paused.
func (q *OfflineQueue) IsPaused() bool {
	if q == nil {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.paused
}

// PauseReason returns the pause reason string.
func (q *OfflineQueue) PauseReason() string {
	if q == nil {
		return ""
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.pauseReason
}

// RetryEligible reports whether an op may be pushed at nowMS (pending &&
// backoff elapsed).
func (q *OfflineQueue) RetryEligible(op *PendingOp, nowMS int64) bool {
	if q.IsPaused() || op == nil {
		return false
	}
	if op.State != OutboxPending && op.State != "" {
		return false
	}
	return op.NextAttemptMS == 0 || nowMS >= op.NextAttemptMS
}

// --- bounded local cache eviction (never evict pending ops) ---

// CacheEntry is one cached local document candidate for eviction.
type CacheEntry struct {
	Namespace string
	ID        string
	Bytes     int64
}

// PlanCacheEviction returns the subset of entries safe to evict (never a
// document with pending outbox ops) needed to bring memory under budgetBytes.
// Entries are considered in the provided order (caller passes LRU-first).
// Pending docs stay counted in the remaining footprint and are never evicted.
func (q *OfflineQueue) PlanCacheEviction(entries []CacheEntry, budgetBytes int64) []CacheEntry {
	if q == nil {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	pending := map[string]bool{}
	for i := range q.Ops {
		if q.Ops[i].State == OutboxDone {
			continue
		}
		pending[q.Ops[i].Namespace+"\x00"+q.Ops[i].ID] = true
	}
	var total int64
	for _, e := range entries {
		total += e.Bytes
	}
	if total <= budgetBytes {
		return nil
	}
	var evict []CacheEntry
	for _, e := range entries {
		if total <= budgetBytes {
			break
		}
		if pending[e.Namespace+"\x00"+e.ID] {
			continue
		}
		evict = append(evict, e)
		total -= e.Bytes
	}
	return evict
}

// --- read-your-writes overlay ---

// OverlayRead applies pending local outbox ops for (namespace,id) on top of a
// server document (or its absence) so the client sees its own writes before
// sync. Returns the resulting document and whether it exists.
func (q *OfflineQueue) OverlayRead(namespace, id string, server core.Document, exists bool) (core.Document, bool) {
	if q == nil {
		return server.Clone(), exists
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	var doc core.Document
	curExists := exists
	if server != nil {
		doc = server.Clone()
	}
	for i := range q.Ops {
		op := &q.Ops[i]
		if op.Namespace != namespace || op.ID != id {
			continue
		}
		if op.State == OutboxDone {
			continue
		}
		switch op.Op {
		case OpInsert, OpReplace:
			if len(op.Payload) > 0 {
				decoded, err := codec.DecodeBSON(op.Payload)
				if err == nil {
					doc = decoded
					curExists = true
				}
			}
		case OpUpdate:
			if !curExists {
				doc = core.Document{}
				curExists = true
			}
			if len(op.UpdatedFields) > 0 {
				delta, err := decodeSetDelta(op.UpdatedFields)
				if err == nil {
					for path, v := range delta {
						p, perr := codec.ParsePath(path)
						if perr != nil {
							continue
						}
						_ = codec.SetPath(&doc, p, v.Clone())
					}
				}
			}
			for _, path := range op.RemovedFields {
				if p, perr := codec.ParsePath(path); perr == nil {
					codec.UnsetPath(&doc, p)
				}
			}
		case OpDelete, OpScopeExit:
			doc = nil
			curExists = false
		}
	}
	if !curExists {
		return nil, false
	}
	return doc, true
}

// PendingForDocument returns cloned pending ops for a document in queue order.
func (q *OfflineQueue) PendingForDocument(namespace, id string) []PendingOp {
	if q == nil {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	var out []PendingOp
	for i := range q.Ops {
		op := q.Ops[i]
		if op.Namespace == namespace && op.ID == id && op.State != OutboxDone {
			out = append(out, clonePendingOp(op))
		}
	}
	return out
}

// Depth returns the number of non-done queued ops.
func (q *OfflineQueue) Depth() int {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.activeCountLocked()
}

// Bytes returns the queued bytes (excluding done ops).
func (q *OfflineQueue) Bytes() int64 {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.totalBytesLocked()
}

func itoa64(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [24]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
