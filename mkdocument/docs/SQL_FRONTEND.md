# mkdocument — SQL-for-Documents Frontend (planned)

A secondary query language over the same collections and query engine, lowering
to the shared `internal/query` logical IR (`frontendsql.go`). Primary query
language is MQL; SQL lets analysts/BI tools use familiar `SELECT ... WHERE ...`
syntax without a separate warehouse. Status: parser + IR lowering in M4; optional
pgwire (`internal/protocol/sql.go`) in M12.

Why: one engine, two syntaxes. Both share the same optimizer, statistics,
secondary indexes, transactions, security policies, and streaming executor — so
results and performance semantics stay identical.

## 1. Data model in SQL terms

- A **database** is a namespace; a **collection** is referenced as
  `collection` or `db.collection` (backtick/double-quote identifiers supported).
- There are no fixed table columns. A row is a document; `doc` is the implicit
  row value. `alias.doc` is the document of a table alias (`FROM orders o` →
  `o.doc`).
- Path access:
  - `doc->>'name'` — JSON path text extraction (returns SQL text; `NULL` when the
    path is missing or JSON `null`); nested: `doc->>'customer.address.city'`.
  - `doc->'tags'` — JSON value (object/array/scalar) as JSON; use JSON functions
    on it.
  - `doc.age` — shorthand for `(doc->>'age')` in expression contexts where a
    scalar is expected (SQL text; cast for numeric use).
  - `json_exists(doc, 'field')` distinguishes missing from JSON `null`.
- Typed extraction helpers: `json_text`, `json_int`, `json_double`, `json_bool`,
  `json_array`, `json_object` (explicit types); casts via `CAST(expr AS type)` or
  `expr::type` (`INTEGER/BIGINT/DOUBLE/DECIMAL/BOOLEAN/TEXT/DATE/TIMESTAMP`).
- Dates are stored as BSON DateTime (ms UTC); `CAST(... AS TIMESTAMP)` and
  `DATE_TRUNC`/`EXTRACT` operate in UTC unless `AT TIME ZONE` is given.

## 2. Supported grammar (v1 subset)

```ebnf
query      := select_stmt [';']
select_stmt:= WITH [RECURSIVE] cte_list?
              SELECT [DISTINCT] select_list
              FROM table_ref (join_clause)*
              [WHERE expr] [GROUP BY expr_list] [HAVING expr]
              [ORDER BY order_list] [LIMIT int] [OFFSET int]
table_ref  := (collection [AS alias]) | '(' select_stmt ')' [AS alias]
join_clause:= [INNER|LEFT [OUTER]|CROSS] JOIN table_ref ON expr
or (v1)    := ... [UNION [ALL] select_stmt]
dml        := INSERT INTO collection [(doc)] VALUES (expr),...
            | INSERT INTO collection SELECT ...
            | UPDATE collection [AS alias] SET doc = expr [, ...] [WHERE expr]
            | DELETE FROM collection [AS alias] [WHERE expr]
            | ... [RETURNING expr_list]
```

**Expressions:** `= <> < <= > >=`, `IS [NOT] NULL`, `AND/OR/NOT`, `IN (...)`,
`BETWEEN`, `LIKE/ILIKE`, `||` (string concat), `+ - * / %`, `CASE WHEN ... THEN
... ELSE ... END`, `COALESCE`, `NULLIF`, `CAST`, `OVER` window functions
(`ROW_NUMBER/RANK/DENSE_RANK/SUM/AVG/COUNT/MIN/MAX OVER (PARTITION BY ... ORDER
BY ...)`), `FILTER (WHERE ...)` on aggregates.

**JSON/array functions:** `json_get`, `json_text`, `json_int`, `json_double`,
`json_bool`, `json_exists`, `json_type`, `json_length`, `json_keys`,
`json_array_length`, `json_set`, `json_remove`, `json_merge`, `array_contains`,
`array_length`, `unnest` (table function).

**Aggregates:** `COUNT(*)`, `COUNT(expr)`, `SUM`, `AVG`, `MIN`, `MAX`,
`STRING_AGG`/`ARRAY_AGG` (basic), `STDDEV_POP`, `PERCENTILE_CONT` (subset).

## 3. DML & JSON mutation

```sql
INSERT INTO shop.orders (doc)
VALUES ('{"_id":"ord-1","status":"new","total":1500}');

UPDATE shop.orders
SET doc = json_set(doc, '$.status', 'paid', '$.paidAt', CAST(now() AS TIMESTAMP))
WHERE doc->>'_id' = 'ord-1'
RETURNING doc;

DELETE FROM shop.orders WHERE doc->>'status' = 'cancelled';
```

- `INSERT` accepts a JSON literal or object expression and an optional column
  list that maps only to fields inside `doc` (e.g. `(doc)`); `_id` is generated if
  absent (same rules as MQL).
- `UPDATE`/`DELETE` use the same DML pushdown/index selection as MQL; `RETURNING`
  yields the affected documents. Writes hold the same transactions/locks/OCC and
  trigger the same schema validation/unique-index rules; SQL is not a back door.
- Multi-statement scripts: each statement runs in its own transaction unless
  wrapped in `BEGIN; ... COMMIT;` (M7) over a session.

## 4. Lowering to the shared IR

| SQL construct | LogicalPlan |
|---|---|
| `FROM c` | `Scan{collection}` or `IndexScan` after optimizer pushdown |
| `WHERE p` | `Filter`; optimizer pushes predicates into index bounds, join build side, and derived leaves |
| `SELECT expr ...` | `Project` (column pruning pushes only needed JSON paths) |
| `GROUP BY`/aggregates | `Aggregate` (streaming hash group; spill over memory budget) |
| `JOIN ... ON` | `Join`/`Lookup` (hash join vs index nested-loop chosen by cost) |
| `ORDER BY ... LIMIT` | `TopK` (index-provided order when possible) |
| `UNION [ALL]`, `DISTINCT` | `Union`, `Distinct` |
| Window functions | `Window` (fast ROW_NUMBER/RANK path when applicable) |
| `unnest(doc->'items')` | `Unwind` |
| `INSERT/UPDATE/DELETE` | DML plans reusing doc-layer operators and index maintenance |
| `RETURNING` | `Project` over the DML result |

The optimizer, statistics (`ANALYZE`), result/plan caches, query timeout/memory
budgets, EXPLAIN, and row-level security apply identically to both frontends.
Prepared statements use the same parse/plan cache. Errors are surfaced as
`bad_request`/validation with line/column and a keyword/operator name (never a
silent no-op).

## 5. Semantics & edge cases

- **Schemaless:** missing fields behave as SQL `NULL` for `->>` and typed
  extractors; use `json_exists` to distinguish missing vs JSON `null`. No implicit
  table schema; type coercion follows the cast/function rules above.
- **Equality & comparison:** text comparisons default to binary (UTF-8)
  collation; `COLLATE` support mirrors collection/index collations (documented
  subset of ICU-style levels). Numeric comparisons on typed extractions use typed
  semantics; comparing raw JSON text is lexical.
- **Arrays:** array-valued paths are matched element-wise by MQL-style predicates
  (`array_contains`, `doc->>'tags'` returns JSON text; use `unnest` for
  set-style queries). `UNWIND`/`unnest` preserves NULLs when specified.
- **No `SELECT` without `FROM`** except constant expressions (`SELECT 1`) for
  tool compatibility.
- **Security:** row/document-level policies compile to the same filter applied to
  every table reference, including subqueries, joins, aggregated views, CTEs,
  `RETURNING`, and `unnest` inputs; SQL cannot bypass them.

## 6. Wire frontends

- **M12 (planned): pgwire (PostgreSQL protocol v3 subset)** — startup, simple
  query, extended query (Parse/Bind/Describe/Execute), parameter types, text/
  binary result formats for common scalar/JSON types, auth SCRAM-SHA-256 or
  cleartext over TLS (secure defaults: TLS required for non-loopback), SQLSTATE
  mapping from `core.Kind`, `COPY` not supported. `psql` must connect and run
  basic queries; catalog queries (`information_schema`/`pg_catalog`) are a small
  compatibility subset listing databases/collections/virtual columns (`_id`,
  `doc`).
- MySQL wire frontend is not planned (Mongo wire is the primary protocol).

## 7. Non-goals (v1)

`CREATE TABLE`/schema DDL, stored procedures/triggers in SQL (use MQL/admin
features), `COPY`, foreign keys, server-side cursors via `DECLARE`, full
PostgreSQL catalog compatibility. These are documented limitations; unsupported
statements return a clear parse/unsupported error naming the feature.

## 8. Milestones & acceptance

- **M4:** parser + lowering (`internal/query/frontendsql.go`), CLI `mkdocument exec
  --sql "..."` path, differential correctness tests vs MQL on randomized docs
  (SQL results equal the equivalent MQL query), index pushdown via EXPLAIN.
- **M12:** pgwire server (`internal/protocol/sql.go`) with auth/TLS, `psql`
  smoke tests, SQLSTATE mapping, query attributes/params.
