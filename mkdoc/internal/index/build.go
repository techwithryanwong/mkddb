package index

// BuildState describes an online index build's progress.
type BuildState struct {
	// State is one of "scanning", "catching_up", "ready", "failed".
	State    string
	DoneDocs uint64
	Err      string
}

// IndexBuilder performs an online, resumable index build.
//
// Algorithm (M3):
//  1. Capture a consistent snapshot ts T for the collection.
//  2. Scan docs at T, extract keys, bulk-load (sorted) into a new index file.
//  3. Concurrently capture writes since T (from WAL/change capture) and apply
//     them to the building index (idempotent, keyed by doc version).
//  4. When scan + catch-up finish, take a brief commit point (quiesce index
//     registration), verify catch-up, atomically register the index in the
//     manifest and advance the collection epoch.
//  5. On restart mid-build: resume from saved progress (snapshot ts + scan cursor)
//     or discard and restart (configurable); never leave a half-registered index.
//  6. Replication (M8): commit quorum — the index is ready after acks.
//
// TODO(M3): implement with progress reporting, cancellation, resumable state
// file, memory bounds (bulk-load in chunks).
type IndexBuilder struct {
	Spec  IndexSpec
	State BuildState
}

// Step advances the build one step, returning progress.
func (b *IndexBuilder) Step() (BuildState, error) { panic("TODO(M3): index build step") }
