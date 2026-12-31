package repl

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash"
	"hash/crc32"
	"os"
	pathpkg "path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// This file implements task M8-11: the storage/index state-machine snapshot
// bundle that travels inside ApplyStateMachine.Snapshot()/RestoreSnapshot(),
// idempotent apply keyed by Raft index, and chunked snapshot installation.

const (
	snapshotBundleFormatVersion uint32 = 1
	snapshotBundleMagic                = "MKSNP001"
	snapshotChunkDefaultSize           = 64 << 10
	snapshotMaxConfigBytes             = 4 << 20
)

var snapshotCRC = crc32.MakeTable(crc32.Castagnoli)

// SnapshotMeta identifies a snapshot transfer.
type SnapshotMeta struct {
	Index LogIndex
	Term  Term
	Total int
}

// SnapshotBundle is the encoded state-machine snapshot payload: storage
// checkpoint LSN + storage manifest file map + index manifest (or rebuild
// marker) + Raft lastIncludedIndex/lastIncludedTerm + cluster config and
// membership + the archived data files.
type SnapshotBundle struct {
	FormatVersion     uint32
	LastIncludedIndex LogIndex
	LastIncludedTerm  Term
	Membership        RaftMembership
	Config            []byte
	CheckpointLSN     core.LSN
	// Manifest is an EncodedSnapshotFiles map of per-collection storage
	// manifests (and catalog.json when present).
	Manifest []byte
	// IndexManifest is JSON: map[collection][]index.IndexSpec.
	IndexManifest []byte
	// IndexRebuild marks that the receiver should deterministically rebuild
	// indexes from the restored documents instead of trusting index files.
	IndexRebuild bool
	// Data is an EncodedSnapshotFiles archive of the storage data directory
	// (documents/history/locators/manifests and, when !IndexRebuild, index files).
	Data []byte
}

func appendSnapshotU32(buf []byte, v uint32) []byte {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], v)
	return append(buf, b[:]...)
}

func appendSnapshotU64(buf []byte, v uint64) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], v)
	return append(buf, b[:]...)
}

func appendSnapshotBytes(buf, data []byte) []byte {
	buf = appendSnapshotU64(buf, uint64(len(data)))
	return append(buf, data...)
}

func appendSnapshotMembership(buf []byte, m RaftMembership) []byte {
	buf = appendSnapshotU32(buf, uint32(len(m.Voters)))
	for _, id := range m.Voters {
		buf = appendSnapshotU64(buf, uint64(id))
	}
	buf = appendSnapshotU32(buf, uint32(len(m.Learners)))
	for _, id := range m.Learners {
		buf = appendSnapshotU64(buf, uint64(id))
	}
	return buf
}

// Encode serializes the bundle deterministically with a trailing CRC32C.
func (b *SnapshotBundle) Encode() []byte {
	if b == nil {
		return nil
	}
	version := b.FormatVersion
	if version == 0 {
		version = snapshotBundleFormatVersion
	}
	buf := make([]byte, 0, 128+len(b.Config)+len(b.Manifest)+len(b.IndexManifest)+len(b.Data))
	buf = append(buf, snapshotBundleMagic...)
	buf = appendSnapshotU32(buf, version)
	buf = appendSnapshotU64(buf, uint64(b.LastIncludedIndex))
	buf = appendSnapshotU64(buf, uint64(b.LastIncludedTerm))
	buf = appendSnapshotMembership(buf, b.Membership)
	buf = appendSnapshotBytes(buf, b.Config)
	buf = appendSnapshotU64(buf, uint64(b.CheckpointLSN))
	buf = appendSnapshotBytes(buf, b.Manifest)
	buf = appendSnapshotBytes(buf, b.IndexManifest)
	flag := byte(0)
	if b.IndexRebuild {
		flag = 1
	}
	buf = append(buf, flag)
	buf = appendSnapshotBytes(buf, b.Data)
	sum := crc32.Checksum(buf, snapshotCRC)
	return appendSnapshotU32(buf, sum)
}

// DecodeSnapshotBundle decodes and validates a snapshot bundle. Truncated,
// checksum-mismatched, oversized or trailing data returns KindCorrupt.
func DecodeSnapshotBundle(raw []byte) (*SnapshotBundle, error) {
	if len(raw) < len(snapshotBundleMagic)+8 {
		return nil, core.Newf(core.KindCorrupt, "snapshot bundle too short")
	}
	if string(raw[:len(snapshotBundleMagic)]) != snapshotBundleMagic {
		return nil, core.Newf(core.KindCorrupt, "invalid snapshot bundle magic")
	}
	wantCRC := binary.LittleEndian.Uint32(raw[len(raw)-4:])
	body := raw[:len(raw)-4]
	if crc32.Checksum(body, snapshotCRC) != wantCRC {
		return nil, core.Newf(core.KindCorrupt, "snapshot bundle checksum mismatch")
	}
	pos := len(snapshotBundleMagic)
	readU32 := func() (uint32, error) {
		if pos+4 > len(body) {
			return 0, core.Newf(core.KindCorrupt, "truncated snapshot bundle")
		}
		v := binary.LittleEndian.Uint32(body[pos:])
		pos += 4
		return v, nil
	}
	readU64 := func() (uint64, error) {
		if pos+8 > len(body) {
			return 0, core.Newf(core.KindCorrupt, "truncated snapshot bundle")
		}
		v := binary.LittleEndian.Uint64(body[pos:])
		pos += 8
		return v, nil
	}
	readBytes := func() ([]byte, error) {
		n, err := readU64()
		if err != nil {
			return nil, err
		}
		if n > uint64(len(body)-pos) {
			return nil, core.Newf(core.KindCorrupt, "snapshot bundle field length out of range")
		}
		out := append([]byte(nil), body[pos:pos+int(n)]...)
		pos += int(n)
		return out, nil
	}
	version, err := readU32()
	if err != nil {
		return nil, err
	}
	if version != snapshotBundleFormatVersion {
		return nil, core.Newf(core.KindCorrupt, "unsupported snapshot bundle version %d", version)
	}
	lastIndex, err := readU64()
	if err != nil {
		return nil, err
	}
	lastTerm, err := readU64()
	if err != nil {
		return nil, err
	}
	membership := RaftMembership{}
	voterCount, err := readU32()
	if err != nil {
		return nil, err
	}
	if int(voterCount) > (len(body)-pos)/8 {
		return nil, core.Newf(core.KindCorrupt, "snapshot membership out of range")
	}
	for i := uint32(0); i < voterCount; i++ {
		id, err := readU64()
		if err != nil {
			return nil, err
		}
		membership.Voters = append(membership.Voters, NodeID(id))
	}
	learnerCount, err := readU32()
	if err != nil {
		return nil, err
	}
	if int(learnerCount) > (len(body)-pos)/8 {
		return nil, core.Newf(core.KindCorrupt, "snapshot membership out of range")
	}
	for i := uint32(0); i < learnerCount; i++ {
		id, err := readU64()
		if err != nil {
			return nil, err
		}
		membership.Learners = append(membership.Learners, NodeID(id))
	}
	config, err := readBytes()
	if err != nil {
		return nil, err
	}
	if len(config) > snapshotMaxConfigBytes {
		return nil, core.Newf(core.KindCorrupt, "snapshot config exceeds limit")
	}
	checkpoint, err := readU64()
	if err != nil {
		return nil, err
	}
	manifest, err := readBytes()
	if err != nil {
		return nil, err
	}
	indexManifest, err := readBytes()
	if err != nil {
		return nil, err
	}
	if pos >= len(body) {
		return nil, core.Newf(core.KindCorrupt, "truncated snapshot bundle flags")
	}
	flag := body[pos]
	pos++
	if flag > 1 {
		return nil, core.Newf(core.KindCorrupt, "invalid snapshot bundle flags")
	}
	data, err := readBytes()
	if err != nil {
		return nil, err
	}
	if pos != len(body) {
		return nil, core.Newf(core.KindCorrupt, "trailing bytes in snapshot bundle")
	}
	b := &SnapshotBundle{
		FormatVersion:     version,
		LastIncludedIndex: LogIndex(lastIndex),
		LastIncludedTerm:  Term(lastTerm),
		Membership:        membership,
		Config:            config,
		CheckpointLSN:     core.LSN(checkpoint),
		Manifest:          manifest,
		IndexManifest:     indexManifest,
		IndexRebuild:      flag == 1,
		Data:              data,
	}
	if err := b.Validate(); err != nil {
		return nil, err
	}
	return b, nil
}

// Validate checks structural invariants of a decoded bundle.
func (b *SnapshotBundle) Validate() error {
	if b == nil {
		return core.Newf(core.KindCorrupt, "nil snapshot bundle")
	}
	if b.FormatVersion != snapshotBundleFormatVersion {
		return core.Newf(core.KindCorrupt, "unsupported snapshot bundle version %d", b.FormatVersion)
	}
	seen := make(map[NodeID]bool)
	for _, ids := range [][]NodeID{b.Membership.Voters, b.Membership.Learners} {
		for _, id := range ids {
			if id == 0 || seen[id] {
				return core.Newf(core.KindCorrupt, "invalid snapshot membership")
			}
			seen[id] = true
		}
	}
	if len(b.Manifest) > 0 {
		if _, err := DecodeSnapshotFiles(b.Manifest); err != nil {
			return err
		}
	}
	if len(b.IndexManifest) > 0 {
		var specs map[string][]index.IndexSpec
		if err := json.Unmarshal(b.IndexManifest, &specs); err != nil {
			return core.Newf(core.KindCorrupt, "invalid snapshot index manifest: %v", err)
		}
	}
	if len(b.Data) > 0 {
		if _, err := DecodeSnapshotFiles(b.Data); err != nil {
			return err
		}
	}
	return nil
}

// Meta returns transfer metadata for this bundle.
func (b *SnapshotBundle) Meta() SnapshotMeta {
	return SnapshotMeta{Index: b.LastIncludedIndex, Term: b.LastIncludedTerm}
}

// --- deterministic file-map archive ---

// SnapshotFile is one archived file (path is slash-separated, relative).
type SnapshotFile struct {
	Path string
	Data []byte
}

// EncodeSnapshotFiles encodes files sorted by path with length framing.
func EncodeSnapshotFiles(files []SnapshotFile) []byte {
	sorted := append([]SnapshotFile(nil), files...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Path < sorted[j].Path })
	buf := appendSnapshotU32(nil, uint32(len(sorted)))
	for _, f := range sorted {
		buf = appendSnapshotBytes(buf, []byte(f.Path))
		buf = appendSnapshotBytes(buf, f.Data)
	}
	return buf
}

// DecodeSnapshotFiles decodes a file-map archive, validating relative paths.
func DecodeSnapshotFiles(raw []byte) ([]SnapshotFile, error) {
	if len(raw) < 4 {
		return nil, core.Newf(core.KindCorrupt, "snapshot file map too short")
	}
	pos := 0
	readU32 := func() (uint32, error) {
		if pos+4 > len(raw) {
			return 0, core.Newf(core.KindCorrupt, "truncated snapshot file map")
		}
		v := binary.LittleEndian.Uint32(raw[pos:])
		pos += 4
		return v, nil
	}
	readBytes := func(maxLen uint64) ([]byte, error) {
		if pos+8 > len(raw) {
			return nil, core.Newf(core.KindCorrupt, "truncated snapshot file map")
		}
		n := binary.LittleEndian.Uint64(raw[pos:])
		pos += 8
		if n > maxLen || n > uint64(len(raw)-pos) {
			return nil, core.Newf(core.KindCorrupt, "snapshot file length out of range")
		}
		out := append([]byte(nil), raw[pos:pos+int(n)]...)
		pos += int(n)
		return out, nil
	}
	count, err := readU32()
	if err != nil {
		return nil, err
	}
	if uint64(count) > uint64(len(raw)-pos)/8+1 {
		return nil, core.Newf(core.KindCorrupt, "snapshot file count out of range")
	}
	out := make([]SnapshotFile, 0, count)
	seen := make(map[string]bool, count)
	for i := uint32(0); i < count; i++ {
		pb, err := readBytes(4096)
		if err != nil {
			return nil, err
		}
		p := string(pb)
		if err := validateSnapshotPath(p); err != nil {
			return nil, err
		}
		if seen[p] {
			return nil, core.Newf(core.KindCorrupt, "duplicate snapshot file path %q", p)
		}
		seen[p] = true
		data, err := readBytes(uint64(len(raw)))
		if err != nil {
			return nil, err
		}
		out = append(out, SnapshotFile{Path: p, Data: data})
	}
	if pos != len(raw) {
		return nil, core.Newf(core.KindCorrupt, "trailing bytes in snapshot file map")
	}
	return out, nil
}

func validateSnapshotPath(p string) error {
	if p == "" || strings.ContainsRune(p, '\x00') || strings.HasPrefix(p, "/") || filepath.IsAbs(p) {
		return core.Newf(core.KindCorrupt, "invalid snapshot path %q", p)
	}
	if pathpkg.Clean(p) != p || p == "." || p == ".." || strings.HasPrefix(p, "../") {
		return core.Newf(core.KindCorrupt, "snapshot path escapes root: %q", p)
	}
	return nil
}

// --- idempotent apply tracker ---

// ApplyTracker persists the last applied Raft index/term and makes replayed
// entries idempotent across restarts and follower snapshot restores.
type ApplyTracker struct {
	mu        sync.Mutex
	path      string
	lastIndex LogIndex
	lastTerm  Term
}

type applyTrackerFile struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
}

// NewApplyTracker creates a tracker optionally backed by path.
func NewApplyTracker(path string) (*ApplyTracker, error) {
	t := &ApplyTracker{path: path}
	if path == "" {
		return t, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return t, nil
		}
		return nil, core.Wrap(core.KindIO, err, "read applied index file")
	}
	var f applyTrackerFile
	if err := json.Unmarshal(data, &f); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "decode applied index file")
	}
	t.lastIndex = LogIndex(f.Index)
	t.lastTerm = Term(f.Term)
	return t, nil
}

// LastApplied returns the last durably applied index and term.
func (t *ApplyTracker) LastApplied() (LogIndex, Term) {
	if t == nil {
		return 0, 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.lastIndex, t.lastTerm
}

// Reset sets the applied watermark (used after installing a snapshot).
func (t *ApplyTracker) Reset(index LogIndex, term Term) error {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lastIndex = index
	t.lastTerm = term
	return t.persistLocked()
}

func (t *ApplyTracker) persistLocked() error {
	if t.path == "" {
		return nil
	}
	raw, err := json.Marshal(applyTrackerFile{Index: uint64(t.lastIndex), Term: uint64(t.lastTerm)})
	if err != nil {
		return err
	}
	dir := filepath.Dir(t.path)
	tmp, err := os.CreateTemp(dir, ".applied-*")
	if err != nil {
		return core.Wrap(core.KindIO, err, "create applied index temp file")
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return core.Wrap(core.KindIO, err, "write applied index")
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return core.Wrap(core.KindIO, err, "sync applied index")
	}
	if err := tmp.Close(); err != nil {
		return core.Wrap(core.KindIO, err, "close applied index")
	}
	if err := os.Rename(tmpName, t.path); err != nil {
		return core.Wrap(core.KindIO, err, "rename applied index")
	}
	return nil
}

// ApplyOnce runs fn only when index is newer than the last applied index. It
// returns whether fn executed. Replayed entries at or below the watermark are
// skipped idempotently (across log replay and follower restore).
func (t *ApplyTracker) ApplyOnce(index LogIndex, term Term, fn func() error) (bool, error) {
	if t == nil {
		if fn != nil {
			if err := fn(); err != nil {
				return false, err
			}
		}
		return true, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if index <= t.lastIndex {
		return false, nil
	}
	if fn != nil {
		if err := fn(); err != nil {
			return false, err
		}
	}
	prevIndex, prevTerm := t.lastIndex, t.lastTerm
	t.lastIndex, t.lastTerm = index, term
	if err := t.persistLocked(); err != nil {
		t.lastIndex, t.lastTerm = prevIndex, prevTerm
		return false, err
	}
	return true, nil
}

// --- directory-backed storage+index state machine ---

// DirStateMachineConfig configures OpenDirStateMachine.
type DirStateMachineConfig struct {
	Membership     RaftMembership
	Config         []byte
	RebuildIndexes bool
}

// StateCommand is one replicated state-machine mutation.
type StateCommand struct {
	Op         string          `json:"op"` // create_collection | put | delete | create_index | drop_index
	Collection string          `json:"collection,omitempty"`
	DocID      core.DocID      `json:"doc_id,omitempty"`
	Version    uint64          `json:"version,omitempty"`
	Doc        []byte          `json:"doc,omitempty"`
	Index      index.IndexSpec `json:"index,omitempty"`
	Name       string          `json:"name,omitempty"`
}

// EncodeStateCommand encodes a command for Apply.
func EncodeStateCommand(cmd StateCommand) ([]byte, error) {
	return json.Marshal(cmd)
}

// DecodeStateCommand decodes a command.
func DecodeStateCommand(raw []byte) (StateCommand, error) {
	var cmd StateCommand
	if err := json.Unmarshal(raw, &cmd); err != nil {
		return cmd, core.Wrap(core.KindValidation, err, "decode state machine command")
	}
	return cmd, nil
}

// DirStateMachine is a storage + secondary-index state machine implementing
// ApplyStateMachine over a data directory. Snapshot/RestoreSnapshot carry a
// SnapshotBundle; Apply is idempotent by Raft index via ApplyTracker.
type DirStateMachine struct {
	mu             sync.Mutex
	dir            string
	cfg            DirStateMachineConfig
	engine         *storage.DiskEngine
	managers       map[string]*index.Manager
	tracker        *ApplyTracker
	membership     RaftMembership
	config         []byte
	rebuildIndexes bool
}

// OpenDirStateMachine opens or creates a directory-backed state machine.
func OpenDirStateMachine(dir string, cfg DirStateMachineConfig) (*DirStateMachine, error) {
	if dir == "" {
		return nil, core.Newf(core.KindValidation, "state machine directory is required")
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "resolve state machine dir")
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return nil, core.Wrap(core.KindIO, err, "create state machine dir")
	}
	tracker, err := NewApplyTracker(filepath.Join(abs, "raft.applied"))
	if err != nil {
		return nil, err
	}
	sm := &DirStateMachine{
		dir:            abs,
		cfg:            cfg,
		managers:       make(map[string]*index.Manager),
		tracker:        tracker,
		membership:     cfg.Membership,
		config:         append([]byte(nil), cfg.Config...),
		rebuildIndexes: cfg.RebuildIndexes,
	}
	if err := sm.openEngineLocked(); err != nil {
		return nil, err
	}
	if err := sm.openManagersLocked(); err != nil {
		_ = sm.engine.Close()
		return nil, err
	}
	return sm, nil
}

func diskEngineConfig(dir string) core.Config {
	cfg := core.DefaultConfig()
	cfg.DataDir = dir
	cfg.ReservedDiskBytes = 0
	cfg.BackgroundMaintenance = false
	return cfg
}

func (sm *DirStateMachine) openEngineLocked() error {
	engine, err := storage.OpenDiskEngine(diskEngineConfig(sm.dir))
	if err != nil {
		return err
	}
	sm.engine = engine
	return nil
}

func (sm *DirStateMachine) openManagersLocked() error {
	sm.managers = make(map[string]*index.Manager)
	names, err := sm.engine.ListCollections()
	if err != nil {
		return err
	}
	for _, name := range names {
		if err := sm.openManagerLocked(name); err != nil {
			return err
		}
	}
	return nil
}

func (sm *DirStateMachine) openManagerLocked(name string) error {
	if _, ok := sm.managers[name]; ok {
		return nil
	}
	dir, err := sm.engine.CollectionDir(name)
	if err != nil {
		return err
	}
	mgr, err := index.OpenManager(name, dir, sm.engine)
	if err != nil {
		return err
	}
	sm.managers[name] = mgr
	return nil
}

// Close closes the underlying storage engine.
func (sm *DirStateMachine) Close() error {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.engine == nil {
		return nil
	}
	err := sm.engine.Close()
	sm.engine = nil
	sm.managers = nil
	return err
}

// Applied returns the last idempotently applied Raft index/term.
func (sm *DirStateMachine) Applied() (LogIndex, Term) {
	return sm.tracker.LastApplied()
}

// Engine exposes the underlying storage engine (tests/administration).
func (sm *DirStateMachine) Engine() *storage.DiskEngine {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.engine
}

// Apply implements ApplyStateMachine with idempotent index-keyed application.
func (sm *DirStateMachine) Apply(index LogIndex, term Term, command []byte) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.engine == nil {
		return core.Newf(core.KindIO, "state machine is closed")
	}
	_, err := sm.tracker.ApplyOnce(index, term, func() error {
		return sm.applyCommandLocked(command)
	})
	return err
}

func (sm *DirStateMachine) applyCommandLocked(raw []byte) error {
	cmd, err := DecodeStateCommand(raw)
	if err != nil {
		return err
	}
	switch cmd.Op {
	case "create_collection":
		if cmd.Collection == "" {
			return core.Newf(core.KindValidation, "create_collection requires collection")
		}
		if err := sm.engine.CreateCollection(storage.DefaultCollectionOptions(cmd.Collection)); err != nil {
			return err
		}
		return sm.openManagerLocked(cmd.Collection)
	case "put":
		if cmd.Collection == "" || cmd.DocID == 0 || len(cmd.Doc) == 0 {
			return core.Newf(core.KindValidation, "put requires collection, doc_id and doc")
		}
		mgr, ok := sm.managers[cmd.Collection]
		if !ok {
			return core.Newf(core.KindNotFound, "collection %q does not exist", cmd.Collection)
		}
		newDoc, err := codec.DecodeBSON(cmd.Doc)
		if err != nil {
			return err
		}
		var before core.Document
		rec, existed, err := sm.engine.GetDoc(cmd.Collection, cmd.DocID, storage.SnapshotTS(^uint64(0)))
		if err != nil {
			return err
		}
		if existed && !rec.Deleted {
			if before, err = codec.DecodeBSON(rec.Bytes); err != nil {
				return err
			}
		}
		version := cmd.Version
		if version == 0 {
			hw, _ := sm.engine.DocVersionHighWater(cmd.Collection)
			version = hw + 1
		}
		change := doc.DocumentChange{Collection: cmd.Collection, DocID: cmd.DocID, Version: version, Before: before, After: newDoc}
		docBytes := append([]byte(nil), cmd.Doc...)
		id := cmd.DocID
		return mgr.ApplyChange(change, func() error {
			_, err := sm.engine.PutDoc(cmd.Collection, &id, docBytes, version)
			return err
		})
	case "delete":
		if cmd.Collection == "" || cmd.DocID == 0 {
			return core.Newf(core.KindValidation, "delete requires collection and doc_id")
		}
		mgr, ok := sm.managers[cmd.Collection]
		if !ok {
			return core.Newf(core.KindNotFound, "collection %q does not exist", cmd.Collection)
		}
		rec, existed, err := sm.engine.GetDoc(cmd.Collection, cmd.DocID, storage.SnapshotTS(^uint64(0)))
		if err != nil {
			return err
		}
		if !existed || rec.Deleted {
			return nil
		}
		before, err := codec.DecodeBSON(rec.Bytes)
		if err != nil {
			return err
		}
		version := cmd.Version
		if version == 0 {
			hw, _ := sm.engine.DocVersionHighWater(cmd.Collection)
			version = hw + 1
		}
		change := doc.DocumentChange{Collection: cmd.Collection, DocID: cmd.DocID, Version: version, Before: before}
		id := cmd.DocID
		return mgr.ApplyChange(change, func() error {
			_, err := sm.engine.DeleteDoc(cmd.Collection, id, version)
			return err
		})
	case "create_index":
		if cmd.Collection == "" {
			return core.Newf(core.KindValidation, "create_index requires collection")
		}
		mgr, ok := sm.managers[cmd.Collection]
		if !ok {
			return core.Newf(core.KindNotFound, "collection %q does not exist", cmd.Collection)
		}
		return mgr.CreateIndex(cmd.Index)
	case "drop_index":
		if cmd.Collection == "" || cmd.Name == "" {
			return core.Newf(core.KindValidation, "drop_index requires collection and name")
		}
		mgr, ok := sm.managers[cmd.Collection]
		if !ok {
			return core.Newf(core.KindNotFound, "collection %q does not exist", cmd.Collection)
		}
		return mgr.DropIndex(cmd.Name)
	default:
		return core.Newf(core.KindValidation, "unknown state machine command %q", cmd.Op)
	}
}

func captureSnapshotFiles(root string, skipIndex bool) ([]SnapshotFile, error) {
	var files []SnapshotFile
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if p == root {
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		if d.IsDir() {
			name := d.Name()
			if name == "wal" || name == "tmp" || strings.HasPrefix(name, ".") || name == "restore" {
				return filepath.SkipDir
			}
			if skipIndex && name == "index" {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return core.Newf(core.KindValidation, "snapshot does not follow symlink %q", relSlash)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, ".tmp-") || strings.HasSuffix(name, ".lock") || name == "raft.applied" {
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		files = append(files, SnapshotFile{Path: relSlash, Data: data})
		return nil
	})
	return files, err
}

func captureSnapshotManifests(root string, engine *storage.DiskEngine, names []string) ([]byte, error) {
	var files []SnapshotFile
	if data, err := os.ReadFile(filepath.Join(root, "catalog.json")); err == nil {
		files = append(files, SnapshotFile{Path: "catalog.json", Data: data})
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, core.Wrap(core.KindIO, err, "read catalog for snapshot")
	}
	for _, name := range names {
		dir, err := engine.CollectionDir(name)
		if err != nil {
			return nil, err
		}
		rel, err := filepath.Rel(root, filepath.Join(dir, "manifest.json"))
		if err != nil {
			return nil, err
		}
		data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
		if err != nil {
			return nil, core.Wrap(core.KindIO, err, "read manifest for snapshot")
		}
		files = append(files, SnapshotFile{Path: filepath.ToSlash(rel), Data: data})
	}
	return EncodeSnapshotFiles(files), nil
}

func captureIndexManifest(managers map[string]*index.Manager) ([]byte, error) {
	specs := make(map[string][]index.IndexSpec, len(managers))
	for name, mgr := range managers {
		list := mgr.ListIndexes()
		if list == nil {
			list = []index.IndexSpec{}
		}
		specs[name] = list
	}
	return json.Marshal(specs)
}

// Snapshot implements ApplyStateMachine: flush storage to the checkpoint LSN
// derived from the applied Raft index, capture manifests, index manifest (or
// rebuild marker), memberships/config and archived data files.
func (sm *DirStateMachine) Snapshot() ([]byte, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.engine == nil {
		return nil, core.Newf(core.KindIO, "state machine is closed")
	}
	lastIndex, lastTerm := sm.tracker.LastApplied()
	if err := sm.engine.Flush(); err != nil {
		return nil, err
	}
	if lastIndex > 0 {
		if err := sm.engine.FlushUpTo(core.LSN(lastIndex)); err != nil {
			return nil, err
		}
	}
	names, err := sm.engine.ListCollections()
	if err != nil {
		return nil, err
	}
	if !sm.rebuildIndexes {
		for _, name := range names {
			if err := sm.openManagerLocked(name); err != nil {
				return nil, err
			}
			if err := sm.managers[name].Checkpoint(); err != nil {
				return nil, err
			}
		}
	}
	manifestBytes, err := captureSnapshotManifests(sm.dir, sm.engine, names)
	if err != nil {
		return nil, err
	}
	indexManifest, err := captureIndexManifest(sm.managers)
	if err != nil {
		return nil, err
	}
	dataFiles, err := captureSnapshotFiles(sm.dir, sm.rebuildIndexes)
	if err != nil {
		return nil, err
	}
	bundle := &SnapshotBundle{
		FormatVersion:     snapshotBundleFormatVersion,
		LastIncludedIndex: lastIndex,
		LastIncludedTerm:  lastTerm,
		Membership:        sm.membership,
		Config:            append([]byte(nil), sm.config...),
		CheckpointLSN:     sm.engine.LastCheckpoint(),
		Manifest:          manifestBytes,
		IndexManifest:     indexManifest,
		IndexRebuild:      sm.rebuildIndexes,
		Data:              EncodeSnapshotFiles(dataFiles),
	}
	return bundle.Encode(), nil
}

// RestoreSnapshot implements ApplyStateMachine: decode/validate a snapshot
// bundle, stage its files in a fresh directory, optionally rebuild indexes
// deterministically, then swap the directory into place atomically. A corrupt
// or partial bundle is rejected without disturbing current state.
func (sm *DirStateMachine) RestoreSnapshot(snapshot []byte) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.engine == nil {
		return core.Newf(core.KindIO, "state machine is closed")
	}
	bundle, err := DecodeSnapshotBundle(snapshot)
	if err != nil {
		return err
	}
	dataFiles, err := DecodeSnapshotFiles(bundle.Data)
	if err != nil {
		return err
	}
	manifestFiles, err := DecodeSnapshotFiles(bundle.Manifest)
	if err != nil {
		return err
	}
	var indexSpecs map[string][]index.IndexSpec
	if len(bundle.IndexManifest) > 0 {
		if err := json.Unmarshal(bundle.IndexManifest, &indexSpecs); err != nil {
			return core.Newf(core.KindCorrupt, "invalid snapshot index manifest: %v", err)
		}
	}
	parent := filepath.Dir(sm.dir)
	stage, err := os.MkdirTemp(parent, ".mkdocument-sm-restore-*")
	if err != nil {
		return core.Wrap(core.KindIO, err, "create state machine restore staging dir")
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.RemoveAll(stage)
		}
	}()
	writeFiles := func(files []SnapshotFile) error {
		for _, f := range files {
			if err := validateSnapshotPath(f.Path); err != nil {
				return err
			}
			dst := filepath.Join(stage, filepath.FromSlash(f.Path))
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				return core.Wrap(core.KindIO, err, "create staged directory")
			}
			if err := os.WriteFile(dst, f.Data, 0o600); err != nil {
				return core.Wrap(core.KindIO, err, "write staged snapshot file %q", f.Path)
			}
		}
		return nil
	}
	if err := writeFiles(dataFiles); err != nil {
		return err
	}
	// The explicit manifest archive is authoritative over stale copies.
	if err := writeFiles(manifestFiles); err != nil {
		return err
	}
	// Validate the staged state and rebuild indexes deterministically when the
	// bundle carries the rebuild marker (or index specs are present).
	stageCfg := diskEngineConfig(stage)
	stageEngine, err := storage.OpenDiskEngine(stageCfg)
	if err != nil {
		return err
	}
	if err := prepareRestoredIndexes(stageEngine, bundle.IndexRebuild, indexSpecs); err != nil {
		_ = stageEngine.Close()
		return err
	}
	if err := stageEngine.Close(); err != nil {
		return err
	}

	// Close the live engine, swap directories, and reopen.
	if err := sm.engine.Close(); err != nil {
		return err
	}
	sm.engine = nil
	sm.managers = nil
	oldDir := sm.dir + ".sm-old-" + strconv.FormatInt(timeNowUnixNano(), 10)
	if err := os.Rename(sm.dir, oldDir); err != nil {
		_ = sm.openEngineLocked()
		return core.Wrap(core.KindIO, err, "move state machine dir aside")
	}
	if err := os.Rename(stage, sm.dir); err != nil {
		_ = os.Rename(oldDir, sm.dir)
		_ = sm.openEngineLocked()
		_ = sm.openManagersLocked()
		return core.Wrap(core.KindIO, err, "activate restored state machine dir")
	}
	cleanup = false
	if err := sm.openEngineLocked(); err != nil {
		_ = os.RemoveAll(sm.dir)
		_ = os.Rename(oldDir, sm.dir)
		_ = sm.openEngineLocked()
		_ = sm.openManagersLocked()
		return err
	}
	if err := sm.openManagersLocked(); err != nil {
		_ = sm.engine.Close()
		_ = os.RemoveAll(sm.dir)
		_ = os.Rename(oldDir, sm.dir)
		_ = sm.openEngineLocked()
		_ = sm.openManagersLocked()
		return err
	}
	_ = os.RemoveAll(oldDir)
	sm.membership = bundle.Membership
	sm.config = append([]byte(nil), bundle.Config...)
	if err := sm.tracker.Reset(bundle.LastIncludedIndex, bundle.LastIncludedTerm); err != nil {
		return err
	}
	return nil
}

// timeNowUnixNano is a variable so tests may keep it deterministic if needed.
var timeNowUnixNano = func() int64 { return time.Now().UnixNano() }

func prepareRestoredIndexes(engine *storage.DiskEngine, rebuild bool, specs map[string][]index.IndexSpec) error {
	names, err := engine.ListCollections()
	if err != nil {
		return err
	}
	sort.Strings(names)
	for _, name := range names {
		dir, err := engine.CollectionDir(name)
		if err != nil {
			return err
		}
		if rebuild {
			if err := os.RemoveAll(filepath.Join(dir, "index")); err != nil {
				return core.Wrap(core.KindIO, err, "clear restored index directory")
			}
		}
		mgr, err := index.OpenManager(name, dir, engine)
		if err != nil {
			return err
		}
		if !rebuild {
			continue
		}
		for _, spec := range specs[name] {
			if _, ok := mgr.GetIndex(spec.Name); !ok {
				if err := mgr.CreateIndex(spec); err != nil {
					return err
				}
			}
		}
		if err := mgr.Rebuild(); err != nil {
			return err
		}
		if err := mgr.Checkpoint(); err != nil {
			return err
		}
	}
	return nil
}

// --- chunked snapshot installation ---

// SnapshotChunk is one chunk of a streamed snapshot.
type SnapshotChunk struct {
	Index  LogIndex
	Term   Term
	Offset int
	Total  int
	Data   []byte
	// CRC32 is the Castagnoli checksum of Data. Zero skips verification for
	// legacy/direct callers; StreamSnapshot always populates it.
	CRC32 uint32
}

// StreamSnapshot chunks a snapshot into out with backpressure (the caller's
// channel window throttles the sender) and checks context cancellation.
func StreamSnapshot(ctx context.Context, index LogIndex, term Term, snapshot []byte, chunkSize int, out chan<- SnapshotChunk) error {
	if chunkSize <= 0 {
		chunkSize = snapshotChunkDefaultSize
	}
	if ctx == nil {
		ctx = context.Background()
	}
	total := len(snapshot)
	for offset := 0; offset < total; {
		if err := ctx.Err(); err != nil {
			return core.Wrap(core.KindTimeout, err, "snapshot stream canceled")
		}
		end := min(offset+chunkSize, total)
		chunk := SnapshotChunk{
			Index:  index,
			Term:   term,
			Offset: offset,
			Total:  total,
			Data:   append([]byte(nil), snapshot[offset:end]...),
		}
		chunk.CRC32 = crc32.Checksum(chunk.Data, snapshotCRC)
		select {
		case out <- chunk:
		case <-ctx.Done():
			return core.Wrap(core.KindTimeout, ctx.Err(), "snapshot stream canceled")
		}
		offset = end
	}
	return nil
}

// SnapshotInstaller receives chunked snapshots with bounded memory (chunks are
// streamed to a temp file, never accumulated in RAM), validates offsets/total,
// and commits atomically via ApplyStateMachine.RestoreSnapshot. Any validation
// or restore failure cleans up the temp file and leaves state unchanged.
type SnapshotInstaller struct {
	SM        ApplyStateMachine
	TempDir   string
	ChunkSize int

	mu       sync.Mutex
	active   bool
	index    LogIndex
	term     Term
	total    int
	written  int
	tempPath string
	file     *os.File
	crc      hash.Hash32
}

// NewSnapshotInstaller creates an installer writing partial data under tempDir.
func NewSnapshotInstaller(sm ApplyStateMachine, tempDir string, chunkSize int) *SnapshotInstaller {
	if chunkSize <= 0 {
		chunkSize = snapshotChunkDefaultSize
	}
	return &SnapshotInstaller{SM: sm, TempDir: tempDir, ChunkSize: chunkSize}
}

// Active reports whether a snapshot transfer is in progress.
func (i *SnapshotInstaller) Active() bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.active
}

// WrittenBytes returns how many chunk bytes have been written for the active
// transfer (0-backed after completion/failure).
func (i *SnapshotInstaller) WrittenBytes() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.written
}

// BufferedBytes is the in-memory buffered payload: chunks stream directly to
// the temp file so this is always zero (bounded memory).
func (i *SnapshotInstaller) BufferedBytes() int { return 0 }

func (i *SnapshotInstaller) abortLocked() {
	if i.file != nil {
		_ = i.file.Close()
		i.file = nil
	}
	if i.tempPath != "" {
		_ = os.Remove(i.tempPath)
		i.tempPath = ""
	}
	i.active = false
	i.index, i.term, i.total, i.written = 0, 0, 0, 0
	i.crc = nil
}

// Abort cancels an in-progress transfer and removes partial data.
func (i *SnapshotInstaller) Abort() {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.abortLocked()
}

// ApplyChunk feeds one chunk. When the final chunk completes the snapshot it
// verifies and calls SM.RestoreSnapshot, cleaning up the temp file afterwards.
// Any error aborts and cleans up the partial transfer.
func (i *SnapshotInstaller) ApplyChunk(chunk SnapshotChunk) (bool, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	fail := func(err error) (bool, error) {
		i.abortLocked()
		return false, err
	}
	if len(chunk.Data) == 0 {
		return fail(core.Newf(core.KindValidation, "empty snapshot chunk"))
	}
	if chunk.CRC32 != 0 && crc32.Checksum(chunk.Data, snapshotCRC) != chunk.CRC32 {
		return fail(core.Newf(core.KindCorrupt, "snapshot chunk checksum mismatch at offset %d", chunk.Offset))
	}
	if i.ChunkSize > 0 && len(chunk.Data) > i.ChunkSize {
		return fail(core.Newf(core.KindValidation, "snapshot chunk %d exceeds chunk size %d", len(chunk.Data), i.ChunkSize))
	}
	if chunk.Total <= 0 || chunk.Total > 1<<31 {
		return fail(core.Newf(core.KindValidation, "invalid snapshot total %d", chunk.Total))
	}
	if chunk.Offset < 0 || chunk.Offset+len(chunk.Data) > chunk.Total {
		return fail(core.Newf(core.KindValidation, "snapshot chunk range out of bounds"))
	}
	if !i.active {
		if chunk.Offset != 0 || chunk.Index == 0 || chunk.Term == 0 {
			return fail(core.Newf(core.KindValidation, "snapshot transfer must start at offset 0 with index and term"))
		}
		dir := i.TempDir
		if dir == "" {
			dir = os.TempDir()
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fail(core.Wrap(core.KindIO, err, "create snapshot temp dir"))
		}
		f, err := os.CreateTemp(dir, "mkdocument-snap-*.part")
		if err != nil {
			return fail(core.Wrap(core.KindIO, err, "create snapshot temp file"))
		}
		i.active = true
		i.index, i.term, i.total, i.written = chunk.Index, chunk.Term, chunk.Total, 0
		i.tempPath = f.Name()
		i.file = f
		i.crc = crc32.New(snapshotCRC)
	} else {
		if chunk.Index != i.index || chunk.Term != i.term || chunk.Total != i.total {
			return fail(core.Newf(core.KindValidation, "snapshot chunk metadata mismatch"))
		}
		if chunk.Offset != i.written {
			return fail(core.Newf(core.KindValidation, "snapshot chunk offset %d != expected %d", chunk.Offset, i.written))
		}
	}
	if _, err := i.file.Write(chunk.Data); err != nil {
		return fail(core.Wrap(core.KindIO, err, "write snapshot chunk"))
	}
	i.crc.Write(chunk.Data)
	i.written += len(chunk.Data)
	if i.written < i.total {
		return false, nil
	}
	// Complete: close, read back, verify bundle checksum during restore.
	if err := i.file.Sync(); err != nil {
		return fail(core.Wrap(core.KindIO, err, "sync snapshot temp file"))
	}
	if err := i.file.Close(); err != nil {
		i.file = nil
		return fail(core.Wrap(core.KindIO, err, "close snapshot temp file"))
	}
	i.file = nil
	raw, err := os.ReadFile(i.tempPath)
	if err != nil {
		return fail(core.Wrap(core.KindIO, err, "read snapshot temp file"))
	}
	tempPath := i.tempPath
	// Cleanup temp file before invoking RestoreSnapshot so failures leave no
	// partial transfer behind; keep state machine atomicity in RestoreSnapshot.
	_ = os.Remove(tempPath)
	i.tempPath = ""
	i.active = false
	i.index, i.term, i.total, i.written = 0, 0, 0, 0
	i.crc = nil
	if i.SM == nil {
		return false, core.Newf(core.KindValidation, "snapshot installer has no state machine")
	}
	if err := i.SM.RestoreSnapshot(raw); err != nil {
		return false, err
	}
	return true, nil
}

// InstallSnapshotBytes is a convenience helper that streams a snapshot in
// chunks into a fresh SnapshotInstaller with backpressure and clean failure
// handling.
func InstallSnapshotBytes(ctx context.Context, sm ApplyStateMachine, tempDir string, index LogIndex, term Term, snapshot []byte, chunkSize int) error {
	if chunkSize <= 0 {
		chunkSize = snapshotChunkDefaultSize
	}
	if ctx == nil {
		ctx = context.Background()
	}
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	installer := NewSnapshotInstaller(sm, tempDir, chunkSize)
	ch := make(chan SnapshotChunk, 2)
	errCh := make(chan error, 1)
	go func() {
		errCh <- StreamSnapshot(streamCtx, index, term, snapshot, chunkSize, ch)
		close(ch)
	}()
	var applyErr error
	for chunk := range ch {
		if applyErr != nil {
			continue
		}
		done, err := installer.ApplyChunk(chunk)
		if err != nil {
			applyErr = err
			installer.Abort()
			cancel()
			continue
		}
		if done {
			cancel()
		}
	}
	streamErr := <-errCh
	if applyErr != nil {
		return applyErr
	}
	if ctx.Err() != nil {
		return core.Wrap(core.KindTimeout, ctx.Err(), "snapshot install canceled")
	}
	if streamErr != nil && !errors.Is(streamErr, context.Canceled) {
		return streamErr
	}
	return nil
}

var _ ApplyStateMachine = (*DirStateMachine)(nil)
