package protocol

// Optional CouchDB Replication Protocol compatibility frontend (M11b, optional).
//
// Why: reusing PouchDB (and other CouchDB-compatible clients) gives mkdoc a
// battle-tested offline-first JS/React Native client without writing a new sync
// SDK. The CouchDB Replication Protocol is a documented algorithm over the public
// CouchDB HTTP API (docs/OFFLINE_SYNC.md §14;
// https://docs.couchdb.org/en/stable/replication/protocol.html).
//
// Endpoints required (subset used by PouchDB replication + auth):
//   GET  /                                               server welcome/version (clients probe it)
//   GET  /_session, POST /_session, DELETE /_session     cookie auth for CouchDB clients
//   (HTTP Basic auth must also be accepted on every endpoint; CouchDB-compatible
//    error JSON {"error":"unauthorized","reason":"..."} with 401)
//   HEAD/GET/PUT /{db}                                   database info / create
//   GET  /{db}/_changes?since=&limit=&feed=normal|longpoll|continuous
//   POST /{db}/_revs_diff                                missing revisions
//   GET  /{db}/{docid}?revs=true&open_revs=[...]         fetch leaf revisions
//   POST /{db}/_bulk_docs   {"docs":[...],"new_edits":false}
//   PUT  /{db}/{docid}?new_edits=false                   single-doc upload (attachments inline)
//   POST /{db}/_ensure_full_commit                       durability barrier
//   GET/PUT /{db}/_local/{id}                            replication checkpoints
//   POST /{db}/_bulk_get   (optional; implement if the pinned PouchDB version
//                           uses it for batches — verify with integration tests)
//
// Revision mapping (to be fixed in M11b design + tests):
//   _rev = "<gen>-<hash>" where gen is the document version counter (monotonic
//   lineage generation) and hash = lower-hex first 32 chars of SHA-256 over
//   canonical encoded doc bytes + parent rev hash (deterministic, opaque to
//   clients). Ancestry is retained up to a configurable depth (default 1000) so
//   _revisions/revs_diff/open_revs work; conflicting leaf revisions are stored
//   as bounded sibling records (CouchDB/PouchDB conflict semantics) retained for
//   Sync.ConflictSiblingRetentionSecs (default 30 days) and capped per document
//   (default 10) — exceeding caps returns a clear conflict error, never silent
//   loss. _id maps to the primary index; deletes replicate as _deleted: true
//   tombstones retained for the sync window. Attachments: inline base64 first
//   (PouchDB default), multipart/related later.
//
// TODO(M11b): implement the HTTP handlers, cookie/Basic auth + _session,
// revision mapping/ancestry/conflict siblings, _changes backed by the
// oplog/scope sequence, _local checkpoint storage (server-side per replication
// ID), and PouchDB end-to-end tests (bidirectional sync, new_edits=false,
// 409 conflicts, checkpoint resume, revocation/wipe).

// ServeCouchDBConnection handles one CouchDB-compatible HTTP connection.
func ServeCouchDBConnection(stream Stream) error {
	panic("TODO(M11b): CouchDB replication protocol compatibility frontend")
}
