// Package doc is the document layer sitting on storage + txn + index:
//
//   - collections: catalog entry + options + indexes; create/drop/rename/collMod
//   - CRUD: insert/find/update/delete, upsert, findAndModify, bulkWrite, count,
//     distinct; `_id` generation; retry handling for OCC conflicts
//   - update operators: $set,$unset,$inc,$mul,$min,$max,$rename,$push($each,$slice,
//     $sort,$position),$pop,$pull,$pullAll,$addToSet,$currentDate,$bit
//   - filters: MQL predicate evaluation (compiled) — reference evaluator +
//     raw-BSON fast path
//   - projection, sort (collation-aware), JSON-Schema validation, schema evolution
//     (version + read-time upcast + background backfill)
//   - index maintenance hook: per-statement batched delta overlay
//
// Planned deps: encoding/json (filter/spec parsing), maybe regexp (RE2).
package doc
