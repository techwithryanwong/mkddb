package index

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	docfilter "github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
)

// Build phase names used in BuildState.State.
const (
	BuildIdle       = "idle"
	BuildScanning   = "scanning"
	BuildCatchingUp = "catching_up"
	BuildReady      = "ready"
	BuildFailed     = "failed"
	BuildCancelled  = "cancelled"
)

// BuildState describes an online index build's progress.
type BuildState struct {
	// State is one of "idle", "scanning", "catching_up", "ready", "failed",
	// "cancelled".
	State          string
	DoneDocs       uint64
	Err            string
	AppliedChanges uint64
	Epoch          uint64
}

// BuildDoc is one document yielded by a snapshot scan.
type BuildDoc struct {
	Ref DocRef
	Doc core.Document
}

// BuildChange is one committed document mutation observed after the build
// snapshot. Seq is a monotonic commit sequence strictly greater than the
// snapshot sequence.
type BuildChange struct {
	Seq     uint64
	Ref     DocRef
	Deleted bool
	Doc     core.Document
}

// BuildSource is the injected collection data/change source for an online
// build. Implementations may wrap a DocStore snapshot scan plus a WAL/change
// tail reader.
type BuildSource interface {
	// Snapshot returns the consistent read timestamp T of the build.
	Snapshot() (uint64, error)
	// ScanSnapshot scans documents visible at T in DocID order, starting after
	// afterDocID, calling fn for at most limit documents. nextCursor is the last
	// DocID visited; done reports that the scan reached the end.
	ScanSnapshot(snapshotTS uint64, afterDocID core.DocID, limit int, fn func(BuildDoc) error) (nextCursor core.DocID, done bool, err error)
	// ChangesSince returns committed document mutations with Seq > cursor in
	// commit order, at most limit.
	ChangesSince(cursor uint64, limit int) ([]BuildChange, error)
	// Latest returns the latest committed change sequence.
	Latest() (uint64, error)
}

// BuildCoordinator is the injection seam for quiescing writes at the commit
// point, atomically registering the completed index (manifest + collection
// epoch bump), and waiting for replication commit quorum.
type BuildCoordinator interface {
	// Quiesce prevents writes to the collection from committing until release.
	Quiesce(collection string) (release func(), err error)
	// Register atomically publishes the finished index and returns the new
	// collection epoch. Either the complete index is registered or nothing.
	Register(collection string, spec IndexSpec, entries []IndexEntry) (epoch uint64, err error)
	// CommitQuorum blocks until the replica quorum acknowledges the epoch; a
	// single-node coordinator is a no-op.
	CommitQuorum(epoch uint64) error
}

// RegisteredIndex is an index published by SingleNodeCoordinator.
type RegisteredIndex struct {
	Collection string
	Spec       IndexSpec
	Entries    []IndexEntry
	Epoch      uint64
}

// SingleNodeCoordinator is a simple BuildCoordinator for single-node and
// embedded deployments. Register is atomic under its mutex; Quiesce uses a
// separate lock so callers can pause writers during the final catch-up.
type SingleNodeCoordinator struct {
	quiesce sync.RWMutex
	mu      sync.Mutex
	epochs  map[string]uint64
	indexes map[string]map[string]*RegisteredIndex
	quorums []uint64
}

// NewSingleNodeCoordinator creates a empty single-node coordinator.
func NewSingleNodeCoordinator() *SingleNodeCoordinator {
	return &SingleNodeCoordinator{
		epochs:  make(map[string]uint64),
		indexes: make(map[string]map[string]*RegisteredIndex),
	}
}

func (c *SingleNodeCoordinator) Quiesce(collection string) (func(), error) {
	c.quiesce.Lock()
	var once sync.Once
	return func() { once.Do(c.quiesce.Unlock) }, nil
}

func (c *SingleNodeCoordinator) Register(collection string, spec IndexSpec, entries []IndexEntry) (uint64, error) {
	if spec.Name == "" {
		return 0, core.Newf(core.KindValidation, "index spec requires a name")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.indexes[collection] == nil {
		c.indexes[collection] = make(map[string]*RegisteredIndex)
	}
	if _, exists := c.indexes[collection][spec.Name]; exists {
		return 0, core.Newf(core.KindDuplicateKey, "index %q already exists on %s", spec.Name, collection)
	}
	c.epochs[collection]++
	epoch := c.epochs[collection]
	cp := append([]IndexEntry(nil), entries...)
	c.indexes[collection][spec.Name] = &RegisteredIndex{
		Collection: collection,
		Spec:       spec,
		Entries:    cp,
		Epoch:      epoch,
	}
	return epoch, nil
}

func (c *SingleNodeCoordinator) CommitQuorum(epoch uint64) error {
	c.mu.Lock()
	c.quorums = append(c.quorums, epoch)
	c.mu.Unlock()
	return nil
}

// QuorumCalls returns the epochs passed to CommitQuorum (test helper).
func (c *SingleNodeCoordinator) QuorumCalls() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]uint64(nil), c.quorums...)
}

// GetIndex returns a registered index by collection and name.
func (c *SingleNodeCoordinator) GetIndex(collection, name string) (*RegisteredIndex, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx := c.indexes[collection][name]
	if idx == nil {
		return nil, false
	}
	cp := *idx
	cp.Entries = append([]IndexEntry(nil), idx.Entries...)
	return &cp, true
}

// ListIndexes returns registered indexes for a collection.
func (c *SingleNodeCoordinator) ListIndexes(collection string) []*RegisteredIndex {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*RegisteredIndex, 0, len(c.indexes[collection]))
	for _, idx := range c.indexes[collection] {
		cp := *idx
		cp.Entries = append([]IndexEntry(nil), idx.Entries...)
		out = append(out, &cp)
	}
	return out
}

// Epoch returns the collection's current epoch (0 when none registered).
func (c *SingleNodeCoordinator) Epoch(collection string) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.epochs[collection]
}

// DropIndex removes a registered index and bumps the collection epoch.
func (c *SingleNodeCoordinator) DropIndex(collection, name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.indexes[collection] == nil {
		return false
	}
	if _, ok := c.indexes[collection][name]; !ok {
		return false
	}
	delete(c.indexes[collection], name)
	c.epochs[collection]++
	return true
}

// BuildCheckpoint is the resumable build progress persisted in a
// BuildStateStore between steps.
type BuildCheckpoint struct {
	Collection     string          `json:"collection"`
	IndexName      string          `json:"index_name"`
	SpecHash       string          `json:"spec_hash"`
	SnapshotTS     uint64          `json:"snapshot_ts"`
	ScanCursor     uint64          `json:"scan_cursor"`
	ScanDone       bool            `json:"scan_done"`
	ChangeCursor   uint64          `json:"change_cursor"`
	DoneDocs       uint64          `json:"done_docs"`
	AppliedChanges uint64          `json:"applied_changes"`
	Docs           []CheckpointDoc `json:"docs"`
}

// CheckpointDoc is one document's partial index state in a checkpoint.
type CheckpointDoc struct {
	DocID   uint64   `json:"doc_id"`
	Version uint64   `json:"version"`
	Keys    [][]byte `json:"keys"`
}

// BuildStateStore persists build checkpoints for restart recovery.
type BuildStateStore interface {
	Save(cp BuildCheckpoint) error
	Load() (*BuildCheckpoint, error)
	Clear() error
}

// MemoryBuildStateStore is an in-process BuildStateStore.
type MemoryBuildStateStore struct {
	mu sync.Mutex
	cp *BuildCheckpoint
}

// NewMemoryBuildStateStore creates an empty checkpoint store.
func NewMemoryBuildStateStore() *MemoryBuildStateStore { return &MemoryBuildStateStore{} }

func (s *MemoryBuildStateStore) Save(cp BuildCheckpoint) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	clone := cloneCheckpoint(cp)
	s.cp = &clone
	return nil
}

func (s *MemoryBuildStateStore) Load() (*BuildCheckpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cp == nil {
		return nil, nil
	}
	clone := cloneCheckpoint(*s.cp)
	return &clone, nil
}

func (s *MemoryBuildStateStore) Clear() error {
	s.mu.Lock()
	s.cp = nil
	s.mu.Unlock()
	return nil
}

func cloneCheckpoint(cp BuildCheckpoint) BuildCheckpoint {
	out := cp
	out.Docs = make([]CheckpointDoc, len(cp.Docs))
	for i, d := range cp.Docs {
		cd := d
		cd.Keys = make([][]byte, len(d.Keys))
		for j, k := range d.Keys {
			cd.Keys[j] = append([]byte(nil), k...)
		}
		out.Docs[i] = cd
	}
	return out
}

// FileBuildStateStore persists checkpoints as a JSON file written atomically.
type FileBuildStateStore struct {
	Path string
}

// NewFileBuildStateStore returns a file-backed checkpoint store.
func NewFileBuildStateStore(path string) *FileBuildStateStore {
	return &FileBuildStateStore{Path: path}
}

func (s *FileBuildStateStore) Save(cp BuildCheckpoint) error {
	if s.Path == "" {
		return core.Newf(core.KindValidation, "empty checkpoint path")
	}
	if err := os.MkdirAll(filepath.Dir(s.Path), 0o755); err != nil {
		return core.Wrap(core.KindIO, err, "mkdir checkpoint dir")
	}
	data, err := json.Marshal(cp)
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode checkpoint")
	}
	return writeFileAtomic(s.Path, data, 0o600)
}

func (s *FileBuildStateStore) Load() (*BuildCheckpoint, error) {
	data, err := os.ReadFile(s.Path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, core.Wrap(core.KindIO, err, "read checkpoint")
	}
	var cp BuildCheckpoint
	if err := json.Unmarshal(data, &cp); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "decode checkpoint")
	}
	return &cp, nil
}

func (s *FileBuildStateStore) Clear() error {
	if s.Path == "" {
		return nil
	}
	if err := os.Remove(s.Path); err != nil && !os.IsNotExist(err) {
		return core.Wrap(core.KindIO, err, "remove checkpoint")
	}
	return nil
}

// BuildConfig configures an IndexBuilder.
type BuildConfig struct {
	Collection      string
	Spec            IndexSpec
	Source          BuildSource
	Coordinator     BuildCoordinator
	Store           BuildStateStore
	ChunkSize       int
	ResumeOnRestart bool
	Progress        func(BuildState)
}

type buildDocEntry struct {
	ref  DocRef
	keys []IndexKey
}

// IndexBuilder performs an online, resumable index build with concurrent write
// capture and atomic registration.
type IndexBuilder struct {
	Spec  IndexSpec
	State BuildState

	collection      string
	source          BuildSource
	coordinator     BuildCoordinator
	store           BuildStateStore
	chunkSize       int
	resumeOnRestart bool
	progress        func(BuildState)

	mu             sync.Mutex
	started        bool
	cancelled      bool
	snapshotTS     uint64
	scanCursor     core.DocID
	changeCursor   uint64
	scanDone       bool
	doneDocs       uint64
	appliedChanges uint64
	catchUpChunks  int
	docs           map[uint64]*buildDocEntry
	finalEntries   []IndexEntry
}

// maxCatchUpChunks bounds how many change-capture chunks are applied before
// taking the brief commit-point quiesce. This guarantees progress under a
// continuous write workload (writers are paused only for the final drain).
const maxCatchUpChunks = 4

// NewIndexBuilder validates cfg and constructs an IndexBuilder.
func NewIndexBuilder(cfg BuildConfig) (*IndexBuilder, error) {
	if cfg.Collection == "" {
		return nil, core.Newf(core.KindValidation, "build requires a collection name")
	}
	if cfg.Spec.Name == "" {
		return nil, core.Newf(core.KindValidation, "build requires an index spec name")
	}
	if cfg.Source == nil {
		return nil, core.Newf(core.KindValidation, "build requires a source")
	}
	if cfg.Coordinator == nil {
		return nil, core.Newf(core.KindValidation, "build requires a coordinator")
	}
	chunk := cfg.ChunkSize
	if chunk <= 0 {
		chunk = 256
	}
	return &IndexBuilder{
		Spec:            cfg.Spec,
		State:           BuildState{State: BuildIdle},
		collection:      cfg.Collection,
		source:          cfg.Source,
		coordinator:     cfg.Coordinator,
		store:           cfg.Store,
		chunkSize:       chunk,
		resumeOnRestart: cfg.ResumeOnRestart,
		progress:        cfg.Progress,
		docs:            make(map[uint64]*buildDocEntry),
	}, nil
}

// Status returns a snapshot of the current build state.
func (b *IndexBuilder) Status() BuildState {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.State
}

// SnapshotTS returns the captured build snapshot timestamp (0 before prepare).
func (b *IndexBuilder) SnapshotTS() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.snapshotTS
}

// Entries returns the built entries (populated once the build is ready).
func (b *IndexBuilder) Entries() []IndexEntry {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.finalEntries != nil {
		return append([]IndexEntry(nil), b.finalEntries...)
	}
	return b.sortedEntriesLocked()
}

func (b *IndexBuilder) notify(st BuildState) {
	if b.progress != nil {
		b.progress(st)
	}
}

func (b *IndexBuilder) specHash() string {
	data, _ := json.Marshal(b.Spec)
	sum := sha256.Sum256(data)
	return fmt.Sprintf("%x", sum)
}

func (b *IndexBuilder) prepareLocked() error {
	if b.store != nil {
		cp, err := b.store.Load()
		if err != nil {
			return err
		}
		if cp != nil {
			compatible := cp.Collection == b.collection && cp.IndexName == b.Spec.Name && cp.SpecHash == b.specHash()
			if b.resumeOnRestart && compatible {
				b.restoreCheckpointLocked(cp)
				b.started = true
				return nil
			}
			// Discard incompatible or unwanted partial build.
			if err := b.store.Clear(); err != nil {
				return err
			}
		}
	}
	snap, err := b.source.Snapshot()
	if err != nil {
		return err
	}
	b.snapshotTS = snap
	b.scanCursor = 0
	b.changeCursor = snap
	b.scanDone = false
	b.doneDocs = 0
	b.appliedChanges = 0
	b.docs = make(map[uint64]*buildDocEntry)
	b.finalEntries = nil
	b.State = BuildState{State: BuildScanning}
	b.started = true
	return b.saveCheckpointLocked()
}

func (b *IndexBuilder) restoreCheckpointLocked(cp *BuildCheckpoint) {
	b.snapshotTS = cp.SnapshotTS
	b.scanCursor = core.DocID(cp.ScanCursor)
	b.scanDone = cp.ScanDone
	b.changeCursor = cp.ChangeCursor
	b.doneDocs = cp.DoneDocs
	b.appliedChanges = cp.AppliedChanges
	b.docs = make(map[uint64]*buildDocEntry, len(cp.Docs))
	for _, d := range cp.Docs {
		keys := make([]IndexKey, len(d.Keys))
		for i, k := range d.Keys {
			keys[i] = IndexKey{Bytes: append([]byte(nil), k...)}
		}
		b.docs[d.DocID] = &buildDocEntry{ref: DocRef{DocID: d.DocID, Version: d.Version}, keys: keys}
	}
	b.State = BuildState{State: BuildScanning, DoneDocs: b.doneDocs, AppliedChanges: b.appliedChanges}
	if b.scanDone {
		b.State.State = BuildCatchingUp
	}
}

func (b *IndexBuilder) saveCheckpointLocked() error {
	if b.store == nil {
		return nil
	}
	cp := BuildCheckpoint{
		Collection:     b.collection,
		IndexName:      b.Spec.Name,
		SpecHash:       b.specHash(),
		SnapshotTS:     b.snapshotTS,
		ScanCursor:     uint64(b.scanCursor),
		ScanDone:       b.scanDone,
		ChangeCursor:   b.changeCursor,
		DoneDocs:       b.doneDocs,
		AppliedChanges: b.appliedChanges,
		Docs:           make([]CheckpointDoc, 0, len(b.docs)),
	}
	for docID, d := range b.docs {
		keys := make([][]byte, len(d.keys))
		for i, k := range d.keys {
			keys[i] = append([]byte(nil), k.Bytes...)
		}
		cp.Docs = append(cp.Docs, CheckpointDoc{DocID: docID, Version: d.ref.Version, Keys: keys})
	}
	sort.Slice(cp.Docs, func(i, j int) bool { return cp.Docs[i].DocID < cp.Docs[j].DocID })
	return b.store.Save(cp)
}

func (b *IndexBuilder) sortedEntriesLocked() []IndexEntry {
	total := 0
	for _, d := range b.docs {
		total += len(d.keys)
	}
	out := make([]IndexEntry, 0, total)
	for docID, d := range b.docs {
		for _, k := range d.keys {
			out = append(out, IndexEntry{Key: IndexKey{Bytes: append([]byte(nil), k.Bytes...)}, DocID: docID, Version: d.ref.Version})
		}
	}
	sortIndexEntries(out)
	return out
}

func sortIndexEntries(entries []IndexEntry) {
	sort.Slice(entries, func(i, j int) bool {
		if c := Compare(entries[i].Key, entries[j].Key); c != 0 {
			return c < 0
		}
		if entries[i].DocID != entries[j].DocID {
			return entries[i].DocID < entries[j].DocID
		}
		return entries[i].Version < entries[j].Version
	})
}

func (b *IndexBuilder) putDocLocked(ref DocRef, keys []IndexKey) {
	cp := make([]IndexKey, len(keys))
	for i, k := range keys {
		cp[i] = IndexKey{Bytes: append([]byte(nil), k.Bytes...)}
	}
	b.docs[uint64(ref.DocID)] = &buildDocEntry{ref: ref, keys: cp}
}

func (b *IndexBuilder) failLocked(err error) {
	b.State.State = BuildFailed
	b.State.Err = err.Error()
	b.State.DoneDocs = b.doneDocs
	b.State.AppliedChanges = b.appliedChanges
}

func (b *IndexBuilder) stepScanLocked() error {
	var applyErr error
	next, done, err := b.source.ScanSnapshot(b.snapshotTS, b.scanCursor, b.chunkSize, func(doc BuildDoc) error {
		keys, err := ComputeDocKeys(b.Spec, doc.Doc)
		if err != nil {
			applyErr = err
			return err
		}
		b.putDocLocked(doc.Ref, keys)
		b.doneDocs++
		return nil
	})
	if err != nil {
		if applyErr != nil {
			return applyErr
		}
		return err
	}
	b.scanCursor = next
	if done {
		b.scanDone = true
		b.State.State = BuildCatchingUp
	} else {
		b.State.State = BuildScanning
	}
	b.State.DoneDocs = b.doneDocs
	b.State.AppliedChanges = b.appliedChanges
	return b.saveCheckpointLocked()
}

func (b *IndexBuilder) applyChangeLocked(c BuildChange) error {
	if c.Seq <= b.changeCursor {
		return nil
	}
	if existing, ok := b.docs[uint64(c.Ref.DocID)]; ok && existing.ref.Version > c.Ref.Version {
		// Idempotent replay of an already-applied mutation.
		b.changeCursor = c.Seq
		return nil
	}
	if c.Deleted {
		delete(b.docs, uint64(c.Ref.DocID))
	} else {
		keys, err := ComputeDocKeys(b.Spec, c.Doc)
		if err != nil {
			return err
		}
		b.putDocLocked(c.Ref, keys)
	}
	b.changeCursor = c.Seq
	b.appliedChanges++
	return nil
}

func (b *IndexBuilder) stepCatchUpLocked() error {
	changes, err := b.source.ChangesSince(b.changeCursor, b.chunkSize)
	if err != nil {
		return err
	}
	for _, c := range changes {
		if err := b.applyChangeLocked(c); err != nil {
			return err
		}
	}
	b.State.State = BuildCatchingUp
	b.State.DoneDocs = b.doneDocs
	b.State.AppliedChanges = b.appliedChanges
	b.catchUpChunks++

	if len(changes) == b.chunkSize && b.catchUpChunks < maxCatchUpChunks {
		// Possibly more changes pending; persist progress and continue next step
		// without blocking writers.
		return b.saveCheckpointLocked()
	}
	// Caught up (or bounded catch-up budget reached): enter the commit point
	// under quiesce so writers pause while the final tail is drained and the
	// index is registered atomically.
	release, err := b.coordinator.Quiesce(b.collection)
	if err != nil {
		return err
	}
	defer release()

	const maxDrainRounds = 1024
	for round := 0; round < maxDrainRounds; round++ {
		more, err := b.source.ChangesSince(b.changeCursor, b.chunkSize)
		if err != nil {
			return err
		}
		if len(more) == 0 {
			break
		}
		for _, c := range more {
			if err := b.applyChangeLocked(c); err != nil {
				return err
			}
		}
		b.State.DoneDocs = b.doneDocs
		b.State.AppliedChanges = b.appliedChanges
		if round == maxDrainRounds-1 {
			return core.Newf(core.KindConflict, "writes continued during build quiesce")
		}
	}
	latest, err := b.source.Latest()
	if err != nil {
		return err
	}
	if latest > b.changeCursor {
		return core.Newf(core.KindConflict, "writes continued during build quiesce (latest=%d cursor=%d)", latest, b.changeCursor)
	}
	entries := b.sortedEntriesLocked()
	epoch, err := b.coordinator.Register(b.collection, b.Spec, entries)
	if err != nil {
		return err
	}
	if err = b.coordinator.CommitQuorum(epoch); err != nil {
		return err
	}
	b.finalEntries = entries
	b.State = BuildState{
		State:          BuildReady,
		DoneDocs:       b.doneDocs,
		AppliedChanges: b.appliedChanges,
		Epoch:          epoch,
	}
	if b.store != nil {
		if err := b.store.Clear(); err != nil {
			return err
		}
	}
	return nil
}

// Step advances the build one bounded step and returns the resulting state.
func (b *IndexBuilder) Step() (BuildState, error) {
	b.mu.Lock()
	if b.cancelled {
		st := BuildState{State: BuildCancelled, DoneDocs: b.doneDocs, AppliedChanges: b.appliedChanges}
		b.State = st
		b.mu.Unlock()
		return st, core.Newf(core.KindConflict, "index build cancelled")
	}
	if b.State.State == BuildReady {
		st := b.State
		b.mu.Unlock()
		return st, nil
	}
	if b.State.State == BuildFailed {
		st := b.State
		b.mu.Unlock()
		return st, core.Newf(core.KindConflict, "index build failed: %s", st.Err)
	}
	if !b.started {
		if err := b.prepareLocked(); err != nil {
			b.failLocked(err)
			st := b.State
			b.mu.Unlock()
			b.notify(st)
			return st, err
		}
	}
	var err error
	if !b.scanDone {
		err = b.stepScanLocked()
	} else {
		err = b.stepCatchUpLocked()
	}
	if err != nil {
		if !b.cancelled {
			b.failLocked(err)
		}
		st := b.State
		b.mu.Unlock()
		b.notify(st)
		return st, err
	}
	st := b.State
	b.mu.Unlock()
	b.notify(st)
	return st, nil
}

// Run drives Step until the build is ready, fails, or is cancelled.
func (b *IndexBuilder) Run() (BuildState, error) {
	for {
		st, err := b.Step()
		if err != nil {
			return st, err
		}
		if st.State == BuildReady {
			return st, nil
		}
	}
}

// Cancel aborts the build and clears persisted partial state. It is safe to
// call asynchronously while Run is executing.
func (b *IndexBuilder) Cancel() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cancelled = true
	b.docs = make(map[uint64]*buildDocEntry)
	b.finalEntries = nil
	var err error
	if b.store != nil {
		err = b.store.Clear()
	}
	b.State = BuildState{State: BuildCancelled, DoneDocs: b.doneDocs, AppliedChanges: b.appliedChanges}
	return err
}

var partialFilterCache sync.Map // raw filter -> *docfilter.Filter

// ComputeDocKeys computes the distinct encoded index keys for one document
// according to spec (sparse, partial filter, multikey fan-out, sort dirs).
func ComputeDocKeys(spec IndexSpec, doc core.Document) ([]IndexKey, error) {
	if len(spec.Keys) == 0 {
		return nil, core.Newf(core.KindValidation, "index spec has no keys")
	}
	if spec.Sparse {
		for _, kf := range spec.Keys {
			p, err := codec.ParsePath(kf.Path)
			if err != nil {
				return nil, err
			}
			if len(codec.GetPathAll(doc, p)) == 0 {
				return nil, nil
			}
		}
	}
	if spec.PartialFilter != "" {
		var f *docfilter.Filter
		if cached, ok := partialFilterCache.Load(spec.PartialFilter); ok {
			f = cached.(*docfilter.Filter)
		} else {
			parsed, err := docfilter.ParseFilter(spec.PartialFilter)
			if err != nil {
				return nil, err
			}
			partialFilterCache.Store(spec.PartialFilter, parsed)
			f = parsed
		}
		match, err := f.Match(doc)
		if err != nil {
			return nil, err
		}
		if !match {
			return nil, nil
		}
	}
	dirs := make([]SortDir, len(spec.Keys))
	for i, kf := range spec.Keys {
		dirs[i] = kf.Dir
	}
	tuples := ExtractMultiKeys(spec, doc)
	seen := make(map[string]struct{}, len(tuples))
	out := make([]IndexKey, 0, len(tuples))
	for _, tuple := range tuples {
		key, err := EncodeTuple(tuple, dirs)
		if err != nil {
			return nil, err
		}
		s := string(key.Bytes)
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, key)
	}
	sort.Slice(out, func(i, j int) bool { return Compare(out[i], out[j]) < 0 })
	return out, nil
}

// BuildDocKeys computes keys for a single document (helper for tests and
// reference full-scan checks).
func BuildDocKeys(spec IndexSpec, ref DocRef, doc core.Document) ([]IndexEntry, error) {
	keys, err := ComputeDocKeys(spec, doc)
	if err != nil {
		return nil, err
	}
	out := make([]IndexEntry, len(keys))
	for i, k := range keys {
		out[i] = IndexEntry{Key: k, DocID: uint64(ref.DocID), Version: ref.Version}
	}
	return out, nil
}

// NormalizeIndexEntries sorts and deduplicates entries for deterministic
// comparison between an online build and a full-scan reference.
func NormalizeIndexEntries(entries []IndexEntry) []IndexEntry {
	cp := make([]IndexEntry, len(entries))
	for i, e := range entries {
		cp[i] = IndexEntry{Key: IndexKey{Bytes: append([]byte(nil), e.Key.Bytes...)}, DocID: e.DocID, Version: e.Version}
	}
	sortIndexEntries(cp)
	out := cp[:0]
	for _, e := range cp {
		if n := len(out); n > 0 && Compare(out[n-1].Key, e.Key) == 0 && out[n-1].DocID == e.DocID && out[n-1].Version == e.Version {
			continue
		}
		out = append(out, e)
	}
	return out
}

// IndexEntriesEqual compares two entry sets for exact equality.
func IndexEntriesEqual(a, b []IndexEntry) bool {
	na, nb := NormalizeIndexEntries(a), NormalizeIndexEntries(b)
	if len(na) != len(nb) {
		return false
	}
	for i := range na {
		if Compare(na[i].Key, nb[i].Key) != 0 || na[i].DocID != nb[i].DocID || na[i].Version != nb[i].Version {
			return false
		}
	}
	return true
}
