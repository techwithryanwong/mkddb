# Optional PouchDB end-to-end check (M11-11)

The CouchDB-compatible frontend in `internal/protocol/couchdb.go` can be synced
with PouchDB using the standard replication protocol (`new_edits=false`,
`_local` checkpoints, `_session`/Basic auth, `_changes`, `_revs_diff`,
`open_revs`, `_bulk_get`).

Start a server exposing the CouchDB handler, for example in a small Go test or
program:

```go
srv := protocol.NewCouchDBServer(protocol.CouchDBConfig{
    Engine: engine,
    Auth:   &protocol.SecurityCouchAuth{Auth: authService},
})
http.ListenAndServe("127.0.0.1:5984", srv.Handler())
```

Then run a PouchDB replication smoke script (not required by CI; gate it behind
an env var if wired into scripts):

```js
// npm i pouchdb
const PouchDB = require('pouchdb');
const remote = new PouchDB('http://alice:secret@127.0.0.1:5984/shop');
const local = new PouchDB('local-cache');

(async () => {
  await remote.info();
  await local.put({ _id: 'order:1', status: 'open', total: 42 });
  await local.replicate.to(remote);            // push (new_edits=false, _bulk_get/_revs_diff)
  await remote.put({ _id: 'order:2', status: 'new', total: 7 });
  await local.replicate.from(remote);          // pull via _changes + _bulk_get
  await local.replicate.to(remote);            // resume from _local checkpoint
  const all = await local.allDocs({ include_docs: true });
  console.log(all.rows.map(r => r.id));
})();
```

Expected: both documents exist in `local` and `remote`, `_local/<replication-id>`
checkpoints are stored server-side (`GET /shop/_local/<id>`), a conflicting
edit produces `_conflicts` / `open_revs` siblings, and restarting the
replication resumes from the stored checkpoint instead of re-sending history.
