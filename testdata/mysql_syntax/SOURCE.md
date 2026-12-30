# MySQL syntax corpus — source and provenance

## Primary source

- **Repository:** `vitessio/vitess`
- **File:** `go/vt/sqlparser/parse_test.go`
- **Pinned commit:** `f86cb7d25683c9b94b185552301cd03fee6dc5c1`
- **Commit date:** 2026-12-24
- **Source URL:** https://github.com/vitessio/vitess/blob/f86cb7d25683c9b94b185552301cd03fee6dc5c1/go/vt/sqlparser/parse_test.go
- **Raw URL:** https://raw.githubusercontent.com/vitessio/vitess/f86cb7d25683c9b94b185552301cd03fee6dc5c1/go/vt/sqlparser/parse_test.go
- **License:** Apache License 2.0 (see `LICENSE` in this directory; copied from the same repository/commit)
- **Retrieved:** 2026-12-26
- **Vendored file SHA-256:** `fbb25641cd8774eb68eae61b9f974644d5446e838be7dc88c9d6b562f0b06425`

`parse_test.go` is Vitess's unit test suite for its MySQL SQL parser. Its `validSQL` table contains 1,614 MySQL statements that must parse; its `invalidSQL` table contains 65 statements that must be rejected.

## What is recorded here

- `vitess/parse_test.go` — verbatim upstream test file (the "MySQL unit testing" corpus).
- `vitess/LICENSE` — upstream Apache-2.0 license.
- `vitess_valid_sql.json` — 1,614 `validSQL` inputs (plus Vitess expected normalized output where present) extracted by `cmd/mysqlsyntax --extract`.
- `vitess_invalid_sql.json` — 65 `invalidSQL` inputs (plus Vitess expected parse error where present) extracted by the same command.
- `results.json` — parse and execution-smoke results against the current `mkddb` build (refreshed 2026-12-28).

## Extraction method

`cmd/mysqlsyntax/main.go` parses the vendored Go file with Go's `go/parser` AST, reads the top-level `validSQL` and `invalidSQL` composite literals, and unquotes each `input` / `output` / `err` string field into deterministic JSON arrays with IDs (`V0001...V1614`, `I0001...I0065`). The extraction is reproducible with:

From the repository root:

```bash
go run ./cmd/mysqlsyntax --extract
```

## License note

The vendored Vitess file and its license remain under Apache-2.0. The extracted JSON files are derived data from that file. `mkddb` source code itself does not incorporate Vitess code.
