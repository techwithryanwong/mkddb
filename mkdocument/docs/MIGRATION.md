# mkdocument — MongoDB migration guide

This guide covers moving a MongoDB deployment onto mkdocument with `mongodump` /
BSON import, index and schema mapping, and post-cutover checks. CLI commands
match `mkdocument --help`. Operations and restore live in [OPERATIONS.md](OPERATIONS.md).
Compatibility limits live in [COMPATIBILITY.md](COMPATIBILITY.md).

---

## 1. Before you start

1. Inventory databases, collections, indexes, validators, and time-series
   collections.
2. Confirm document size ≤ 16 MiB (`doc_max_bytes`) and BSON nesting depth ≤ 100.
3. Note unsupported dump features: the proprietary `.archive` format, capped
   collections, encrypted fields, non-`$jsonSchema` validators, and unknown
   index key types. These return a clear error.
4. Take a fresh `mongodump` after writes pause, or accept that the dump is a
   point-in-time copy.
5. Create the target directory: `mkdocument init --data-dir /var/lib/mkdocument`.

---

## 2. Dump from MongoDB

Directory dump (preferred):

```bash
mongodump --uri "$MONGO_URI" --out /var/tmp/mongo-dump
```

The dump layout is:

```
/var/tmp/mongo-dump/<db>/<collection>.bson
/var/tmp/mongo-dump/<db>/<collection>.metadata.json
```

`metadata.json` carries collection options, the validator, and index specs.
Gzip-compressed `.bson.gz` / `.metadata.json.gz` files are accepted.

Single-collection BSON (for example `mongoexport` is not this path; use a
`.bson` file produced by `mongodump` or `bsondump` reverse tools):

```bash
mkdocument migrate --from /var/tmp/orders.bson --to /var/lib/mkdocument --type bson --db shop --collection orders
```

JSON / CSV from `mongoexport`:

```bash
mkdocument import --file /var/tmp/orders.json --collection orders --db shop --type json --data-dir /var/lib/mkdocument
mkdocument import --file /var/tmp/orders.csv --collection orders --db shop --type csv --data-dir /var/lib/mkdocument
```

Canonical / extended JSON preserves BSON types on round-trip.

---

## 3. Import into mkdocument

Full dump directory:

```bash
mkdocument migrate --from-mongodump /var/tmp/mongo-dump --to /var/lib/mkdocument
```

`--to` defaults to `--data-dir` when omitted. `--drop` replaces an existing
collection. `--db` and `--collection` apply to single-file sources.

`mkdocument import --file PATH` uses the same migration loader when the target
collection does not already exist. An existing collection appends documents
unless `--drop` is set.

The command prints a fidelity report: document counts, BSON type counts,
created indexes, skipped indexes, validator presence, and time-series options.
`--format json` emits the same report as JSON.

Verify:

```bash
mkdocument stats --data-dir /var/lib/mkdocument
mkdocument doctor --data-dir /var/lib/mkdocument
mkdocument exec --data-dir /var/lib/mkdocument '{"count":"orders"}'
```

Then take a backup: `mkdocument backup --out /var/backups/mkdocument/post-migrate --include-indexes --data-dir /var/lib/mkdocument`.

---

## 4. Index mapping

| MongoDB index | mkdocument mapping |
|---|---|
| `{ field: 1 }` / `{ field: -1 }` | B+tree, ascending or descending |
| Compound `{ a: 1, b: -1 }` | Compound B+tree (≤ 32 fields) |
| `{ field: "hashed" }` | Hash index (single field only) |
| `{ field: "text", ... }` | Full-text index; `weights` and `default_language` copied |
| `{ "$**": 1 }` | Wildcard; `wildcardProjection` copied |
| `{ loc: "2d" }` / `{ loc: "2dsphere" }` | Geo 2d / 2dsphere |
| `unique: true` | Unique secondary index |
| `sparse: true` | Sparse |
| `hidden: true` | Hidden |
| `expireAfterSeconds` | TTL (single-field date index) |
| `partialFilterExpression` | Partial filter (extended JSON) |
| `collation` | Collation document (supported subset) |
| `_id_` | Implicit primary key; not recreated as a secondary index |

Unsupported or mixed key types (compound hashed, mixed text+geo, unknown string
key types) fail with `KindUnsupported` and appear in the skipped/error path.
Rebuild indexes after restore with `mkdocument restore --rebuild-indexes` if a backup
omitted index files.

---

## 5. Schema and collection options

| MongoDB metadata | mkdocument mapping |
|---|---|
| `$jsonSchema` validator | Stored as the collection validator |
| Other validator forms | Rejected (`KindUnsupported`) |
| `timeseries.timeField` / `metaField` / `granularity` | Time-series collection options |
| `expireAfterSeconds` on time-series | Retention |
| Capped collections | Rejected |
| Encrypted fields | Rejected |
| Collection / database names | Same names; default database is `default` when `--db` is omitted on single-file import |

`_id` stays immutable. Documents without `_id` receive an ObjectID on insert
through the engine; dump documents keep their original `_id`.

---

## 6. Cutover and rollback

1. Stop application writes to MongoDB (or accept a final dump lag).
2. `mongodump` → `mkdocument migrate --from-mongodump`.
3. `mkdocument doctor` and application smoke queries through the MongoDB wire
   protocol or `mkdocument exec`.
4. Point drivers at mkdocument (`mongodb://` URI, same as MongoDB clients).
5. Keep the MongoDB deployment read-only until the rollback window closes.
6. Rollback: point drivers back at MongoDB. mkdocument data stays in its directory
   and can be exported with `mkdocument export` if needed.

If migrate fails mid-way, fix the reported collection and rerun with `--drop`
on that collection, or restore a pre-migrate mkdocument backup
([OPERATIONS.md](OPERATIONS.md) §11.5).

---

## 7. Related docs

- [OPERATIONS.md](OPERATIONS.md) — backup, restore, PITR, doctor, retention
- [COMPATIBILITY.md](COMPATIBILITY.md) — wire commands and query subset
- [OFFLINE_SYNC.md](OFFLINE_SYNC.md) — mobile/offline clients after cutover
- [README.md](README.md) — documentation index
