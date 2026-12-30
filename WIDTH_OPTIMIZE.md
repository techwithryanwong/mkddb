# Table Width Optimization (`mkddb optimize`)

`mkddb` stores every column inline in a fixed-width row slot. An oversized declaration
(`VARCHAR(255)` or default-width `TEXT` = 65,535 bytes) inflates every row and slows
scans. `mkddb optimize` scans the live rows of one table and shrinks width-bearing
columns to the bytes actually used.

## Usage

```bash
# dry run: show the plan, no files changed
mkddb --db DIR optimize --table users

# choose interactively on a terminal (lists tables and prompts)
mkddb --db DIR optimize

# machine-readable report
mkddb --db DIR optimize --table users --json

# rebuild the table with the shrunk schema
mkddb --db DIR optimize --table users --apply

# reserve N extra bytes for future values
mkddb --db DIR optimize --table users --apply --slack 8
```

The table can also be passed positionally: `mkddb --db DIR optimize users`.
The data directory must not be held by another process (`mkddb serve`); stop the
server or run against an offline copy.

## Rules

- **Length-bearing columns** (`CHAR`, `VARCHAR`, `BINARY`, `VARBINARY`, `TEXT`, `BLOB`,
  `JSON`, `GEOMETRY`): new width = largest observed/default byte length + `--slack`
  (minimum 1), applied only when strictly smaller than the current width. The type
  spelling becomes explicit, e.g. `TEXT(5)` or `JSON(17)`.
- **Integer columns** (`TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`, `BIGINT`): downcast to
  the smallest type covering the observed/default range, preserving `UNSIGNED`/`ZEROFILL`.
  (`MEDIUMINT` is stored in 4 bytes, same as `INT`.)
- **Skipped** (reported with a reason): `ENUM`/`SET`, `BOOL`/`YEAR`, fixed-width
  numerics/temporals (`FLOAT`, `DOUBLE`, `DECIMAL`, `DATE`, `DATETIME`, `TIME`),
  `AUTO_INCREMENT` columns, generated columns, `ON UPDATE` expression columns, columns
  whose default expression cannot be evaluated, and empty tables.
- All other schema metadata (PK/unique keys, indexes, FKs, checks, partitions, charset,
  collation, engine options, defaults) and all row values are preserved via the same
  table-rebuild path as `ALTER TABLE`.

Dry-run and `--json` reports include `old_row_width`/`new_row_width`,
`bytes_saved_per_row`, `estimated_bytes_saved`, `estimated_data_bytes_after`
(`4096 + live_rows * new_row_width`) and `estimated_file_bytes_saved`
(declared file size minus estimated after size), plus actual before/after
bytes after `--apply`. Rebuilds preserve row values/PK IDs, composite
PK/unique metadata, foreign keys, checks, indexes and triggers; stale derived
`.btree`/`.cidx` sidecars are removed and composite hash/ordered sidecars are
rebuilt lazily from the rebuilt table.

## Trade-off

Optimization sizes slots to current data. Fixed-width slots reject (or truncate in
non-strict SQL mode) later writes that exceed the new width. Use `--slack N` to reserve
headroom if data keeps growing. Always dry-run first; `--apply` rebuilds the table in place.

## Binary columns

`BINARY`/`VARBINARY` slots are zero-padded and decoded at full width. Used length is
computed up to the last non-zero byte; applying trims trailing NUL padding so values fit
the narrower slot (the same zero-padding convention as other fixed text-family slots).

## Related: `backfill_row` and `TRUNCATEROW` (slot gaps, not widths)

`optimize` reduces `row_width`; it does not change `slot_count`. Deleted rows
(`StatusDeleted`) and sparse-ID holes (`StatusEmpty`) are still full-width slots, so `.fdb`
stays `4096 + slot_count * row_width`.

- **`backfill_row`** (global boolean server variable, default OFF:
  `SET GLOBAL backfill_row = 1`, `SET PERSIST backfill_row = 1`, CLI
  `--backfill-row [on|off]`, admin **Settings**) makes INSERT/REPLACE/LOAD DATA/CSV import
  reuse the lowest deleted/empty slot from the persisted cursor (`.fdb` header bytes
  `88..95`) before appending. Rowid auto-increment IDs become `slot + 1`, so IDs can be
  reused after deletes; explicit integer IDs still map to `slot = id - 1`. Declared foreign
  keys stay consistent because `DELETE` actions run before slot reuse; non-FK references are
  not tracked. Per-table
  override: `CREATE TABLE ... BACKFILL_ROW=1|0`, `ALTER TABLE ... BACKFILL_ROW=1|0|DEFAULT`
  (`SHOW CREATE TABLE` emits it when set), or the admin Structure → **Table settings** card.
  Deletes and rollbacks reset the cursor to the freed slot.
- **`TRUNCATEROW`** (`TRUNCATEROW TABLE t`, `TRUNCATEROW t`, `TRUNCATEROW(t)`,
  `TRUNCATEROW('t')`; CLI `mkddb --db DIR truncaterow [--table TABLE] [--json]`; admin
  Structure → **TRUNCATEROW** / `POST /api/v1/tables/{name}/truncaterow`) compacts live rows
  in slot order into slots `0..N-1`, renumbers rowid primary keys to `1..N` (remapping
  referencing/self FK columns), rebuilds indexes/caches, and truncates `.fdb` to exactly
  `4096 + N * row_width`. The renumbered rowid PKs and every declared `FOREIGN KEY` column
  referencing them (direct, transitive, self-referencing, and child PKs used as FKs) are
  updated, and affected child tables' indexes are rebuilt; non-rowid PK values stay unchanged,
  while literal IDs in views/routines/triggers/application code or references without a
  declared FK are not rewritten. It is implicit-commit DDL-like (DROP privilege), rejects temp
  tables/active transactions/read-only handles, and is a no-op for already-dense tables.
- **`truncaterow_on_compact`** (global boolean server variable, default OFF; CLI
  `--truncaterow-on-compact [on|off]` or `mkddb compact --truncaterow`) makes `COMPACT`
  run `TRUNCATEROW` on every non-temp table before checkpointing.

Because fixed-width slots reject later values wider than their declared width, combine
`optimize --apply --slack N` (width headroom) with `backfill_row`/`TRUNCATEROW` (slot
reclamation) as needed; neither option adds variable-length rows or row overflow.
Derived fixed-width sidecars (`.used` bitmap, `.idx`/`.cidx` hashes, `.btree`
ordered/covering indexes, `.hist`, `.wal`) remain separate from `.fdb` row
slots and are rebuilt/invalidated on table rebuild.
