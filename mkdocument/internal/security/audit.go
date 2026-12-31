package security

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Tamper-evident audit log: append-only, hash-chained entries (task M12-07).
//
// Entry: {seq, ts, principal, source_ip, action, resource, outcome, details,
// prev_hash, hash} where hash = SHA-256(prev_hash || canonical(entry)).
// prev_hash and hash are lowercase hex in the on-disk JSONL format.

// AuditEntry is one hash-chained audit entry.
type AuditEntry struct {
	Seq       uint64
	TSMs      int64
	Principal string
	SourceIP  string
	Action    string
	Resource  string
	Outcome   string
	Details   any
	PrevHash  [32]byte
	Hash      [32]byte
}

// AuditConfig configures an AuditLog.
type AuditConfig struct {
	// Path is the active JSONL file. Empty selects an in-memory-only log.
	Path string
	// Fsync makes Append fsync each entry before returning.
	Fsync bool
	// AnchorPath stores the external head checkpoint {seq, hash} used to detect
	// truncation (updated on every Append when non-empty).
	AnchorPath string
	// ArchivePath receives entries pruned by RetentionEntries (defaults to
	// Path+".archive").
	ArchivePath string
	// RetentionEntries, when > 0, keeps at most this many entries in the active
	// file and archives older ones (preserving the hash chain).
	RetentionEntries int
	// Now optionally overrides the wall clock (milliseconds) for tests.
	Now func() int64
}

type auditWire struct {
	Seq       uint64          `json:"seq"`
	TSMs      int64           `json:"ts"`
	Principal string          `json:"principal"`
	SourceIP  string          `json:"source_ip"`
	Action    string          `json:"action"`
	Resource  string          `json:"resource"`
	Outcome   string          `json:"outcome"`
	Details   json.RawMessage `json:"details"`
	PrevHash  string          `json:"prev_hash"`
	Hash      string          `json:"hash"`
}

type auditCanonical struct {
	Seq       uint64          `json:"seq"`
	TSMs      int64           `json:"ts"`
	Principal string          `json:"principal"`
	SourceIP  string          `json:"source_ip"`
	Action    string          `json:"action"`
	Resource  string          `json:"resource"`
	Outcome   string          `json:"outcome"`
	Details   json.RawMessage `json:"details"`
}

type auditRecord struct {
	entry      AuditEntry
	detailsRaw json.RawMessage
}

type auditAnchorFile struct {
	Seq  uint64 `json:"seq"`
	Hash string `json:"hash"`
}

type auditBaseFile struct {
	Seq  uint64 `json:"seq"`
	Hash string `json:"hash"`
}

// AuditLog appends and verifies audit entries.
type AuditLog struct {
	mu  sync.Mutex
	cfg AuditConfig

	entries  []auditRecord
	head     [32]byte
	nextSeq  uint64
	file     *os.File
	fileSize int64

	hasBase  bool
	baseSeq  uint64
	baseHash [32]byte

	initialized bool
}

// OpenAuditLog opens or creates a file-backed audit log.
func OpenAuditLog(path string, fsync bool) (*AuditLog, error) {
	return NewAuditLog(AuditConfig{Path: path, Fsync: fsync})
}

// NewAuditLog opens or creates an audit log according to cfg. An empty Path
// creates an in-memory log.
func NewAuditLog(cfg AuditConfig) (*AuditLog, error) {
	a := &AuditLog{cfg: cfg}
	if err := a.init(); err != nil {
		return nil, err
	}
	return a, nil
}

// NewMemoryAuditLog creates an in-memory audit log.
func NewMemoryAuditLog() *AuditLog {
	a := &AuditLog{}
	_ = a.init()
	return a
}

func (a *AuditLog) nowMs() int64 {
	if a.cfg.Now != nil {
		return a.cfg.Now()
	}
	return time.Now().UnixMilli()
}

func canonicalDetails(details any) (json.RawMessage, error) {
	if details == nil {
		return json.RawMessage("null"), nil
	}
	if raw, ok := details.(json.RawMessage); ok {
		if !json.Valid(raw) {
			return nil, core.Newf(core.KindValidation, "audit details contain invalid JSON")
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, raw); err != nil {
			return nil, core.Wrap(core.KindValidation, err, "compact audit details")
		}
		return json.RawMessage(compact.Bytes()), nil
	}
	b, err := json.Marshal(details)
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "encode audit details")
	}
	return json.RawMessage(b), nil
}

func canonicalBytes(seq uint64, ts int64, principal, sourceIP, action, resource, outcome string, details json.RawMessage) []byte {
	c := auditCanonical{
		Seq: seq, TSMs: ts, Principal: principal, SourceIP: sourceIP,
		Action: action, Resource: resource, Outcome: outcome, Details: details,
	}
	b, _ := json.Marshal(c)
	return b
}

func hashEntry(prev [32]byte, canonical []byte) [32]byte {
	h := sha256.New()
	h.Write(prev[:])
	h.Write(canonical)
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func wireFromRecord(rec auditRecord) auditWire {
	e := rec.entry
	return auditWire{
		Seq: e.Seq, TSMs: e.TSMs, Principal: e.Principal, SourceIP: e.SourceIP,
		Action: e.Action, Resource: e.Resource, Outcome: e.Outcome,
		Details:  rec.detailsRaw,
		PrevHash: hex.EncodeToString(e.PrevHash[:]),
		Hash:     hex.EncodeToString(e.Hash[:]),
	}
}

func recordFromWire(w auditWire) (auditRecord, error) {
	prevB, err := hex.DecodeString(w.PrevHash)
	if err != nil || len(prevB) != 32 {
		return auditRecord{}, core.Newf(core.KindCorrupt, "invalid audit prev_hash")
	}
	hashB, err := hex.DecodeString(w.Hash)
	if err != nil || len(hashB) != 32 {
		return auditRecord{}, core.Newf(core.KindCorrupt, "invalid audit hash")
	}
	details := w.Details
	if len(details) == 0 {
		details = json.RawMessage("null")
	}
	if !json.Valid(details) {
		return auditRecord{}, core.Newf(core.KindCorrupt, "invalid audit details JSON")
	}
	var e AuditEntry
	e.Seq = w.Seq
	e.TSMs = w.TSMs
	e.Principal = w.Principal
	e.SourceIP = w.SourceIP
	e.Action = w.Action
	e.Resource = w.Resource
	e.Outcome = w.Outcome
	copy(e.PrevHash[:], prevB)
	copy(e.Hash[:], hashB)
	if w.Details != nil && string(w.Details) != "null" {
		var d any
		if err := json.Unmarshal(w.Details, &d); err == nil {
			e.Details = d
		}
	}
	return auditRecord{entry: e, detailsRaw: append(json.RawMessage(nil), details...)}, nil
}

func parseAuditLines(data []byte) ([]auditRecord, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var recs []auditRecord
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var w auditWire
		if err := json.Unmarshal(line, &w); err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "parse audit entry")
		}
		rec, err := recordFromWire(w)
		if err != nil {
			return nil, err
		}
		recs = append(recs, rec)
	}
	if err := sc.Err(); err != nil {
		return nil, core.Wrap(core.KindIO, err, "scan audit log")
	}
	return recs, nil
}

func readAuditFile(path string) ([]auditRecord, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, core.Wrap(core.KindIO, err, "read audit log")
	}
	return parseAuditLines(data)
}

func (a *AuditLog) basePath() string { return a.cfg.Path + ".base" }
func (a *AuditLog) archivePath() string {
	if a.cfg.ArchivePath != "" {
		return a.cfg.ArchivePath
	}
	return a.cfg.Path + ".archive"
}

func (a *AuditLog) init() error {
	if a.initialized {
		return nil
	}
	a.initialized = true
	if a.cfg.Path == "" {
		return nil
	}
	dir := filepath.Dir(a.cfg.Path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return core.Wrap(core.KindIO, err, "create audit directory")
		}
	}
	if data, err := os.ReadFile(a.basePath()); err == nil {
		var bf auditBaseFile
		if err := json.Unmarshal(data, &bf); err != nil {
			return core.Wrap(core.KindCorrupt, err, "parse audit baseline")
		}
		hb, err := hex.DecodeString(bf.Hash)
		if err != nil || len(hb) != 32 {
			return core.Newf(core.KindCorrupt, "invalid audit baseline hash")
		}
		a.hasBase = true
		a.baseSeq = bf.Seq
		copy(a.baseHash[:], hb)
	} else if !os.IsNotExist(err) {
		return core.Wrap(core.KindIO, err, "read audit baseline")
	}
	recs, err := readAuditFile(a.cfg.Path)
	if err != nil {
		return err
	}
	a.entries = recs
	if len(recs) > 0 {
		last := recs[len(recs)-1]
		a.head = last.entry.Hash
		a.nextSeq = last.entry.Seq + 1
	} else if a.hasBase {
		a.head = a.baseHash
		a.nextSeq = a.baseSeq + 1
	}
	f, err := os.OpenFile(a.cfg.Path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return core.Wrap(core.KindIO, err, "open audit log")
	}
	_ = f.Chmod(0o600)
	if fi, err := f.Stat(); err == nil {
		a.fileSize = fi.Size()
	}
	a.file = f
	return nil
}

// Append appends an entry with a hash chain; fsync policy per config. It fills
// Seq, PrevHash, Hash and (when zero) TSMs on entry.
func (a *AuditLog) Append(entry *AuditEntry) error {
	if a == nil {
		return core.Newf(core.KindValidation, "nil audit log")
	}
	if entry == nil {
		return core.Newf(core.KindValidation, "nil audit entry")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.init(); err != nil {
		return err
	}
	if entry.TSMs == 0 {
		entry.TSMs = a.nowMs()
	}
	detailsRaw, err := canonicalDetails(entry.Details)
	if err != nil {
		return err
	}
	seq := a.nextSeq
	prev := a.head
	h := hashEntry(prev, canonicalBytes(seq, entry.TSMs, entry.Principal, entry.SourceIP, entry.Action, entry.Resource, entry.Outcome, detailsRaw))
	recEntry := *entry
	recEntry.Seq = seq
	recEntry.PrevHash = prev
	recEntry.Hash = h
	rec := auditRecord{entry: recEntry, detailsRaw: detailsRaw}
	line, err := json.Marshal(wireFromRecord(rec))
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode audit entry")
	}
	line = append(line, '\n')
	if a.file != nil {
		if _, err := a.file.Write(line); err != nil {
			_ = a.file.Truncate(a.fileSize)
			return core.Wrap(core.KindIO, err, "append audit entry")
		}
		a.fileSize += int64(len(line))
		if a.cfg.Fsync {
			if err := a.file.Sync(); err != nil {
				_ = a.file.Truncate(a.fileSize)
				return core.Wrap(core.KindIO, err, "fsync audit log")
			}
		}
	}
	a.entries = append(a.entries, rec)
	a.head = h
	a.nextSeq = seq + 1
	entry.Seq = seq
	entry.PrevHash = prev
	entry.Hash = h
	if a.cfg.RetentionEntries > 0 && len(a.entries) > a.cfg.RetentionEntries && a.cfg.Path != "" {
		if err := a.pruneLocked(len(a.entries) - a.cfg.RetentionEntries); err != nil {
			return err
		}
	}
	if a.cfg.AnchorPath != "" {
		if err := a.writeAnchorLocked(a.cfg.AnchorPath); err != nil {
			return err
		}
	}
	return nil
}

func atomicWriteFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return core.Wrap(core.KindIO, err, "create directory")
		}
	}
	tmp, err := os.CreateTemp(dir, ".audit-*.tmp")
	if err != nil {
		return core.Wrap(core.KindIO, err, "create temp file")
	}
	name := tmp.Name()
	fail := func(e error) error {
		_ = tmp.Close()
		_ = os.Remove(name)
		return core.Wrap(core.KindIO, e, "write file")
	}
	if err := tmp.Chmod(0o600); err != nil {
		return fail(err)
	}
	if _, err := tmp.Write(data); err != nil {
		return fail(err)
	}
	if err := tmp.Sync(); err != nil {
		return fail(err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(name)
		return core.Wrap(core.KindIO, err, "close temp file")
	}
	if err := os.Rename(name, path); err != nil {
		_ = os.Remove(name)
		return core.Wrap(core.KindIO, err, "rename temp file")
	}
	_ = os.Chmod(path, 0o600)
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func (a *AuditLog) pruneLocked(n int) error {
	if n <= 0 || n > len(a.entries) {
		return nil
	}
	removed := a.entries[:n]
	remaining := a.entries[n:]
	// Append pruned entries to the archive.
	var archive bytes.Buffer
	for _, rec := range removed {
		line, err := json.Marshal(wireFromRecord(rec))
		if err != nil {
			return core.Wrap(core.KindInternal, err, "encode archived audit entry")
		}
		archive.Write(line)
		archive.WriteByte('\n')
	}
	archivePath := a.archivePath()
	if existing, err := os.ReadFile(archivePath); err == nil {
		_ = existing // append is handled below with O_APPEND
	} else if !os.IsNotExist(err) {
		return core.Wrap(core.KindIO, err, "read audit archive")
	}
	af, err := os.OpenFile(archivePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return core.Wrap(core.KindIO, err, "open audit archive")
	}
	if _, err := af.Write(archive.Bytes()); err != nil {
		_ = af.Close()
		return core.Wrap(core.KindIO, err, "write audit archive")
	}
	if err := af.Sync(); err != nil {
		_ = af.Close()
		return core.Wrap(core.KindIO, err, "sync audit archive")
	}
	if err := af.Close(); err != nil {
		return core.Wrap(core.KindIO, err, "close audit archive")
	}
	// Rewrite active file atomically.
	var active bytes.Buffer
	for _, rec := range remaining {
		line, err := json.Marshal(wireFromRecord(rec))
		if err != nil {
			return core.Wrap(core.KindInternal, err, "encode audit entry")
		}
		active.Write(line)
		active.WriteByte('\n')
	}
	if err := atomicWriteFile(a.cfg.Path, active.Bytes()); err != nil {
		return err
	}
	if a.file != nil {
		_ = a.file.Close()
	}
	f, err := os.OpenFile(a.cfg.Path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return core.Wrap(core.KindIO, err, "reopen audit log")
	}
	a.file = f
	a.fileSize = int64(active.Len())
	// Persist baseline = last pruned entry.
	last := removed[len(removed)-1].entry
	bf := auditBaseFile{Seq: last.Seq, Hash: hex.EncodeToString(last.Hash[:])}
	bfData, err := json.Marshal(bf)
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode audit baseline")
	}
	if err := atomicWriteFile(a.basePath(), append(bfData, '\n')); err != nil {
		return err
	}
	a.hasBase = true
	a.baseSeq = last.Seq
	a.baseHash = last.Hash
	a.entries = append([]auditRecord(nil), remaining...)
	return nil
}

// PruneOldest archives and removes the oldest n active entries while
// preserving the hash chain baseline. It returns how many entries were pruned.
func (a *AuditLog) PruneOldest(n int) (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.init(); err != nil {
		return 0, err
	}
	if a.cfg.Path == "" {
		return 0, core.Newf(core.KindValidation, "in-memory audit log cannot prune to disk archive")
	}
	if n > len(a.entries) {
		n = len(a.entries)
	}
	if n <= 0 {
		return 0, nil
	}
	if err := a.pruneLocked(n); err != nil {
		return 0, err
	}
	if a.cfg.AnchorPath != "" {
		_ = a.writeAnchorLocked(a.cfg.AnchorPath)
	}
	return n, nil
}

func (a *AuditLog) writeAnchorLocked(path string) error {
	anchor := auditAnchorFile{Seq: a.headSeqLocked(), Hash: hex.EncodeToString(a.head[:])}
	data, err := json.Marshal(anchor)
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode audit anchor")
	}
	return atomicWriteFile(path, append(data, '\n'))
}

func (a *AuditLog) headSeqLocked() uint64 {
	if len(a.entries) > 0 {
		return a.entries[len(a.entries)-1].entry.Seq
	}
	if a.hasBase {
		return a.baseSeq
	}
	return 0
}

// Anchor writes the current head hash checkpoint to cfg.AnchorPath.
func (a *AuditLog) Anchor() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cfg.AnchorPath == "" {
		return core.Newf(core.KindValidation, "audit AnchorPath is not configured")
	}
	if err := a.init(); err != nil {
		return err
	}
	return a.writeAnchorLocked(a.cfg.AnchorPath)
}

// WriteAnchor writes the current head hash checkpoint to path.
func (a *AuditLog) WriteAnchor(path string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.init(); err != nil {
		return err
	}
	return a.writeAnchorLocked(path)
}

func parseAnchor(path string) (auditAnchorFile, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return auditAnchorFile{}, false, nil
		}
		return auditAnchorFile{}, false, core.Wrap(core.KindIO, err, "read audit anchor")
	}
	var af auditAnchorFile
	if err := json.Unmarshal(data, &af); err != nil {
		return auditAnchorFile{}, false, core.Wrap(core.KindCorrupt, err, "parse audit anchor")
	}
	if _, err := hex.DecodeString(af.Hash); err != nil {
		return auditAnchorFile{}, false, core.Newf(core.KindCorrupt, "invalid audit anchor hash")
	}
	return af, true, nil
}

// Verify verifies the chain from genesis (or the persisted archive baseline)
// and checks the configured anchor, if present. It returns (false, nil) when
// tampering/truncation/reordering is detected and an error only for I/O or
// internal failures.
func (a *AuditLog) Verify() (bool, error) {
	if a == nil {
		return false, core.Newf(core.KindValidation, "nil audit log")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.verifyLocked(a.cfg.AnchorPath)
}

// VerifyFromAnchor verifies the chain against a specific anchor file without
// requiring cfg.AnchorPath to be set.
func (a *AuditLog) VerifyFromAnchor(anchorPath string) (bool, error) {
	if a == nil {
		return false, core.Newf(core.KindValidation, "nil audit log")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.verifyLocked(anchorPath)
}

func (a *AuditLog) verifyLocked(anchorPath string) (bool, error) {
	if err := a.init(); err != nil {
		return false, err
	}
	var recs []auditRecord
	if a.cfg.Path != "" {
		// Always verify the on-disk state so out-of-band edits are detected.
		data, err := os.ReadFile(a.cfg.Path)
		if err != nil {
			return false, core.Wrap(core.KindIO, err, "read audit log")
		}
		recs, err = parseAuditLines(data)
		if err != nil {
			return false, nil
		}
	} else {
		recs = a.entries
	}
	expectedSeq := uint64(0)
	var prev [32]byte
	if a.cfg.Path != "" {
		if data, err := os.ReadFile(a.basePath()); err == nil {
			var bf auditBaseFile
			if err := json.Unmarshal(data, &bf); err != nil {
				return false, nil
			}
			hb, err := hex.DecodeString(bf.Hash)
			if err != nil || len(hb) != 32 {
				return false, nil
			}
			expectedSeq = bf.Seq + 1
			copy(prev[:], hb)
		} else if !os.IsNotExist(err) {
			return false, core.Wrap(core.KindIO, err, "read audit baseline")
		}
		if a.hasBase {
			// Pruned archives form the chain prefix [0..baseSeq]; verify it too.
			if _, statErr := os.Stat(a.archivePath()); statErr != nil {
				if os.IsNotExist(statErr) {
					return false, nil
				}
				return false, core.Wrap(core.KindIO, statErr, "stat audit archive")
			}
			archRecs, err := readAuditFile(a.archivePath())
			if err != nil {
				return false, nil
			}
			var archPrev [32]byte
			archSeq := uint64(0)
			for _, rec := range archRecs {
				e := rec.entry
				if e.Seq != archSeq || e.PrevHash != archPrev {
					return false, nil
				}
				expected := hashEntry(archPrev, canonicalBytes(e.Seq, e.TSMs, e.Principal, e.SourceIP, e.Action, e.Resource, e.Outcome, rec.detailsRaw))
				if expected != e.Hash {
					return false, nil
				}
				archPrev = e.Hash
				archSeq++
			}
			if archSeq == 0 || archSeq-1 != a.baseSeq || archPrev != a.baseHash {
				return false, nil
			}
			expectedSeq = a.baseSeq + 1
			prev = a.baseHash
		}
	}
	var lastSeq uint64
	lastHash := prev
	for _, rec := range recs {
		e := rec.entry
		if e.Seq != expectedSeq || e.PrevHash != prev {
			return false, nil
		}
		expected := hashEntry(prev, canonicalBytes(e.Seq, e.TSMs, e.Principal, e.SourceIP, e.Action, e.Resource, e.Outcome, rec.detailsRaw))
		if expected != e.Hash {
			return false, nil
		}
		prev = e.Hash
		lastHash = e.Hash
		lastSeq = e.Seq
		expectedSeq++
	}
	if anchorPath != "" {
		af, ok, err := parseAnchor(anchorPath)
		if err != nil {
			return false, err
		}
		if ok {
			if !a.verifyAnchorLocked(af, recs, lastSeq, lastHash) {
				return false, nil
			}
		}
	}
	return true, nil
}

func (a *AuditLog) verifyAnchorLocked(af auditAnchorFile, recs []auditRecord, lastSeq uint64, lastHash [32]byte) bool {
	anchorHash, err := hex.DecodeString(af.Hash)
	if err != nil || len(anchorHash) != 32 {
		return false
	}
	// Find anchor seq in active records.
	for _, rec := range recs {
		if rec.entry.Seq == af.Seq {
			return bytes.Equal(rec.entry.Hash[:], anchorHash)
		}
	}
	// Anchor may be older than active records (pruned): check archive.
	if a.cfg.Path != "" {
		if arch, err := readAuditFile(a.archivePath()); err == nil {
			for _, rec := range arch {
				if rec.entry.Seq == af.Seq {
					return bytes.Equal(rec.entry.Hash[:], anchorHash)
				}
			}
		}
	}
	// Anchor seq beyond current head -> truncation detected.
	if len(recs) == 0 {
		if a.hasBase && af.Seq == a.baseSeq {
			return bytes.Equal(a.baseHash[:], anchorHash)
		}
		return af.Seq == 0 && bytes.Equal(anchorHash, make([]byte, 32))
	}
	return false
}

// AuditFilter selects entries for Search (all non-zero fields are conjunctive
// filters).
type AuditFilter struct {
	Principal string
	SourceIP  string
	Action    string
	Resource  string
	Outcome   string
	FromSeq   uint64
	ToSeq     uint64
	HasRange  bool
	FromTS    int64
	ToTS      int64
	Limit     int
}

// Search returns active entries matching the filter in sequence order.
func (a *AuditLog) Search(f AuditFilter) ([]AuditEntry, error) {
	if a == nil {
		return nil, core.Newf(core.KindValidation, "nil audit log")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.init(); err != nil {
		return nil, err
	}
	var recs []auditRecord
	if a.cfg.Path != "" {
		r, err := readAuditFile(a.cfg.Path)
		if err != nil {
			return nil, err
		}
		recs = r
	} else {
		recs = append([]auditRecord(nil), a.entries...)
	}
	out := make([]AuditEntry, 0)
	for _, rec := range recs {
		e := rec.entry
		if f.Principal != "" && e.Principal != f.Principal {
			continue
		}
		if f.SourceIP != "" && e.SourceIP != f.SourceIP {
			continue
		}
		if f.Action != "" && e.Action != f.Action {
			continue
		}
		if f.Resource != "" && e.Resource != f.Resource {
			continue
		}
		if f.Outcome != "" && e.Outcome != f.Outcome {
			continue
		}
		if f.HasRange && (e.Seq < f.FromSeq || (f.ToSeq != 0 && e.Seq > f.ToSeq)) {
			continue
		}
		if f.FromTS != 0 && e.TSMs < f.FromTS {
			continue
		}
		if f.ToTS != 0 && e.TSMs > f.ToTS {
			continue
		}
		if w, ok := e.Details.(map[string]any); ok {
			_ = w
		} else if rec.detailsRaw != nil {
			var d any
			if err := json.Unmarshal(rec.detailsRaw, &d); err == nil {
				e.Details = d
			}
		}
		out = append(out, e)
		if f.Limit > 0 && len(out) >= f.Limit {
			break
		}
	}
	return out, nil
}

// AuditSearch is an alias for Search.
func (a *AuditLog) AuditSearch(f AuditFilter) ([]AuditEntry, error) { return a.Search(f) }

// Emit appends a generic audit event.
func (a *AuditLog) Emit(principal, sourceIP, action, resource, outcome string, details any) error {
	return a.Append(&AuditEntry{
		Principal: principal, SourceIP: sourceIP, Action: action,
		Resource: resource, Outcome: outcome, Details: details,
	})
}

// EmitAuth records an authentication event.
func (a *AuditLog) EmitAuth(principal, sourceIP, outcome string, details any) error {
	return a.Emit(principal, sourceIP, "auth", "auth", outcome, details)
}

// EmitDDL records a DDL event.
func (a *AuditLog) EmitDDL(principal, sourceIP, action, resource, outcome string, details any) error {
	return a.Emit(principal, sourceIP, action, resource, outcome, details)
}

// EmitDCL records a user/role management (DCL) event.
func (a *AuditLog) EmitDCL(principal, sourceIP, action, resource, outcome string, details any) error {
	return a.Emit(principal, sourceIP, action, resource, outcome, details)
}

// EmitAdmin records an administrative event.
func (a *AuditLog) EmitAdmin(principal, sourceIP, action, resource, outcome string, details any) error {
	return a.Emit(principal, sourceIP, action, resource, outcome, details)
}

// EmitBackup records a backup/restore event.
func (a *AuditLog) EmitBackup(principal, sourceIP, action, resource, outcome string, details any) error {
	return a.Emit(principal, sourceIP, action, resource, outcome, details)
}

// EmitConfig records a configuration change event.
func (a *AuditLog) EmitConfig(principal, sourceIP, action, resource, outcome string, details any) error {
	return a.Emit(principal, sourceIP, action, resource, outcome, details)
}

// Close closes the backing file.
func (a *AuditLog) Close() error {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.file != nil {
		err := a.file.Close()
		a.file = nil
		if err != nil {
			return core.Wrap(core.KindIO, err, "close audit log")
		}
	}
	return nil
}

// Entries returns a copy of the active in-memory/most-recently-loaded entries.
func (a *AuditLog) Entries() []AuditEntry {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]AuditEntry, len(a.entries))
	for i, rec := range a.entries {
		out[i] = rec.entry
	}
	return out
}

// Len returns the number of active entries.
func (a *AuditLog) Len() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.entries)
}

var _ = strings.TrimSpace
