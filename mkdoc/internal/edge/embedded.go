package edge

// EmbeddedDB is the database as a library (SQLite-style).
//
// TODO(M11):
//   - OpenEmbedded(path): opens a data dir in-process with the same engine
//   - OpenInMemory(): ephemeral in-memory database (tests)
//   - single-file snapshot format: a `.mkdoc` file = manifest + hot/warm data +
//     indexes (checkpointed) for easy copy/backup; runtime still uses a sidecar WAL
//   - build tags: tiny footprint build (exclude server/protocol/tls packages)
//   - storage/WAL use the storage.VFS abstraction (M1-28) so GOOS=js WASM can
//     persist via OPFS/IndexedDB and the in-memory adapter backs tests
//   - graceful Close: checkpoint + release data dir lock
//
// Public API sketch (Go):
//
//	db, err := edge.OpenEmbedded("./app.mkdoc")
//	users := db.Collection("users")
//	_, err = users.InsertOne(ctx, core.Document{{Key: "name", Value: core.Value{Kind: core.KindString, Str: "ada"}}})
//	cursor, err := users.Find(ctx, `{"age":{"$gt":30}}`)
type EmbeddedDB struct {
	Path string
}

// OpenEmbedded opens or creates a local database (in-process, no network).
func OpenEmbedded(path string) (*EmbeddedDB, error) { panic("TODO(M11): OpenEmbedded") }

// OpenInMemory opens an ephemeral in-memory database.
func OpenInMemory() (*EmbeddedDB, error) { panic("TODO(M11): OpenInMemory") }

// Close checkpoints and closes the database.
func (db *EmbeddedDB) Close() error { panic("TODO(M11): Close") }
