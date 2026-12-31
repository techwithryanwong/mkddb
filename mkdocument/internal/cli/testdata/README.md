# CLI migration fixtures (M2-19)

These fixtures model MongoDB 7/8 `mongodump` and `mongoexport` output for the
migration fidelity tests in `migrate_test.go`.

- `mongodump/shop/orders.{bson,metadata.json}`: BSON dump directory layout for
  a regular collection with mixed BSON types (ObjectID, DateTime, double, int32,
  int64, binary, array, subdocument, bool, null), a `$jsonSchema` validator and
  index metadata covering partial unique + collation, TTL, sparse, hidden,
  hashed, text weights, and wildcard projection indexes.
- `mongodump/analytics/events.{bson,metadata.json}`: time-series collection
  options (`timeField`, `metaField`, `granularity`, `bucketMaxSpanSeconds`).
- `mongodump/unsupported.archive`: placeholder archive file used to verify the
  clear `KindUnsupported` error for the proprietary `.archive` format.
- `mongodump/capped.metadata.json`: capped-collection metadata snippet used to
  verify clear rejection of unsupported capped collections.
- `mongoexport/orders.json`: canonical/extended JSON export (one document per
  line) of the same orders documents, used for JSON ↔ BSON type fidelity.
- `mongoexport/orders.csv`: CSV export with a header row for CSV import tests.

The binary `.bson` files are valid concatenated BSON documents (length-prefixed)
with the same layout produced by `mongodump --out`; regenerate them from the
fixture documents in `migrate_test.go` if the schema changes.
