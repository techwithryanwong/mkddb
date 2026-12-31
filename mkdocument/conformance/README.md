# mkdocument Conformance & Driver Smoke Harness (M5-14)

This directory contains the protocol fuzz targets, the live-server Go driver
smoke test, the Node/Python/mongosh driver scripts and the 1M-row cursor
constant-RSS measurement helper required by `IMPLEMENTATION_PLAN.md` M5-14.

## Quick start

```bash
# Full local harness: builds mkdocumentd, starts an ephemeral loopback server,
# runs Go smoke (with SCRAM auth), fuzz seeds + modern handshake checks, and
# any installed mongosh/Node/Python drivers.
./conformance/scripts/run.sh

# Include the 1M-row cursor RSS measurement (slow; ~200 MB seeded data):
./conformance/scripts/run.sh --million
# or directly:
./conformance/scripts/cursor_rss.sh
```

The Go smoke test is gated by `MKDOCUMENT_CONFORMANCE=1`:

```bash
MKDOCUMENT_CONFORMANCE=1 go test ./conformance -run TestGoDriverSmoke -v
```

It builds `./cmd/mkdocumentd`, seeds a SCRAM-SHA-256 user in a temp data directory,
starts `mkdocumentd` on an ephemeral loopback port (`--mode standalone`) and
exercises: connect/SCRAM auth, `hello`/`buildInfo`/`getParameter`/`serverStatus`,
CRUD (`insert`/`find`/`findOne`/`update`/`delete`/`count`), batched cursor
(`getMore`), aggregation (`$group`/`$sum`/`$sort`), indexes
(create/list/drop + unique-key rejection). To run against an already-running
server instead:

```bash
MKDOCUMENT_CONFORMANCE=1 \
MKDOCUMENT_CONFORMANCE_URI=mongodb://127.0.0.1:27017/ \
MKDOCUMENT_CONFORMANCE_USERNAME=smoke MKDOCUMENT_CONFORMANCE_PASSWORD=secret \
  go test ./conformance -run TestGoDriverSmoke -v
```

(Without credentials the auth assertion is skipped for an external server.)

## Driver scripts

All scripts accept `MONGODB_URI` (default `mongodb://127.0.0.1:27017/`) and
`MONGODB_DB` and cover connect/handshake, CRUD, cursor pagination, aggregation
and indexes.

| Driver | Setup | Run |
|---|---|---|
| `mongosh` | install MongoDB Shell on `PATH` | `mongosh "$MONGODB_URI" --quiet --file conformance/mongosh/smoke.js` |
| Node `mongodb` v6+ | `cd conformance/js && npm i mongodb` | `MONGODB_URI=... node conformance/js/smoke.js` |
| PyMongo v4+ | `pip install -r conformance/python/requirements.txt` | `MONGODB_URI=... python3 conformance/python/smoke.py` |

`conformance/scripts/run.sh` starts `mkdocumentd --data-dir <tmp> --bind
127.0.0.1:<ephemeral> --mode standalone --auth disabled` for the Node/Python/
mongosh scripts (they do not ship credential bootstrap) and skips any driver
whose binary/module is not installed, printing the setup command instead.

## Protocol fuzz targets

`internal/protocol/fuzz_m5_test.go` defines:

- `FuzzWireDecoder` — decodes arbitrary wire frames through `DecodeWire`,
  round-trips successful decodes through `EncodeWire` and feeds OP_MSG/OP_QUERY
  bodies to the strict BSON decoder. Seeds cover valid OP_MSG (including
  `exhaustAllowed`/checksum), OP_QUERY, OP_COMPRESSED, truncated/length-mismatched
  frames, invalid opcodes, trailing bytes and missing checksums.
- `FuzzCommandDecoder` — decodes arbitrary BSON documents and runs the strict
  command parser (`Dispatcher.Parse`), local dispatch (`HandleCommand`) and wire
  dispatch (`Dispatch`) against a no-op engine. Seeds cover hello (including
  `topologyVersion`/`maxAwaitTimeMS`/`speculativeAuthenticate`), admin/SASL/
  session commands, CRUD, aggregate, index, cursor and transaction commands plus
  malformed BSON.

Seed corpora run as part of `go test ./internal/protocol` (no panic/regression
guarantee); longer fuzzing:

```bash
go test ./internal/protocol -run '^$' -fuzz '^FuzzWireDecoder$' -fuzztime 60s
go test ./internal/protocol -run '^$' -fuzz '^FuzzCommandDecoder$' -fuzztime 60s
```

## Modern-driver handshake checks (audit G15)

Implemented in `internal/protocol` and verified by seeds/tests:

- **Awaitable `hello`**: every `hello` reply includes `topologyVersion`
  (`processId` ObjectId + monotonic `counter`). A `hello` carrying
  `topologyVersion` equal to the server's current version and a positive
  `maxAwaitTimeMS` blocks until `Dispatcher.NotifyTopologyChanged` /
  `SetTopologyVersion` (leader election, stepdown, member change) or the
  bounded wait expires; mismatched versions/cancelled contexts return
  immediately. The replica-set runtime bumps the topology version through
  `HelloConfig` hooks.
- **Exhaust cursors / `moreToCome`**: `OP_MSG` with `exhaustAllowed` streams the
  initial cursor reply and subsequent batches with `moreToCome` set until the
  cursor is exhausted (final reply clears the flag); requests carrying
  `moreToCome` are fire-and-forget and receive no reply.
- **Speculative SASL in `hello`**: `speculativeAuthenticate` starts the
  SCRAM-SHA-256 conversation and embeds the `saslStart` reply so drivers can
  continue directly with `saslContinue` on the same connection; failures omit
  the field so drivers fall back cleanly.
- **`getParameter` keys**: `featureCompatibilityVersion`,
  `authenticationMechanisms`, `maxTransactionLockRequestTimeoutMillis`,
  `logicalSessionRefreshMillis`, `maxSessions`,
  `localLogicalSessionTimeoutMinutes`, `readConcernMajorityJournalDefault`,
  `enableTestCommands`, `disableLogicalSessionCacheRefresh`,
  `transactionLifetimeLimitSeconds`, `cursorTimeoutMillis`, `maxCursors`,
  `quiet`, `replSetName`, `clusterAuthMode`, `journalCommitInterval`,
  `enableFlowControl`, `flowControlTargetLagSeconds`,
  `flowControlWarnThresholdSeconds`, `oplogSize`, `wireObjectCheck` and
  `maxWireVersion` are accepted (named or `*`) with typed values; unknown names
  return `BadValue`.

## 1M-row cursor constant-RSS measurement

`TestCursor1MConstantRSS` (`conformance/cursor_rss_test.go`) is gated by
`MKDOCUMENT_CONFORMANCE_RSS=1`. It seeds `MKDOCUMENT_CONFORMANCE_ROWS` (default
1,000,000) documents in 5,000-doc batches, opens a cursor with `batchSize=1000`
and streams every row while sampling the `mkdocumentd` process RSS via `ps`. It
reports start/after-seed/max/post-warmup-min RSS and fails if growth after
seeding exceeds `MKDOCUMENT_CONFORMANCE_MAX_GROWTH_MB` (default 128 MiB), proving the
server streams cursor batches without materializing the collection in memory.

## COMPATIBILITY §7 status notes

| Driver / area | Status | Notes |
|---|---|---|
| `mongosh` | smoke implemented (`mongosh/smoke.js`) | connect, handshake (`hello`/`buildInfo`/`getParameter`/`serverStatus`), CRUD, batched cursor, aggregation, indexes + unique rejection |
| Go `mongo-driver/v2` (pinned `v2.11.0`) | smoke implemented (`smoke_test.go`) | full connect + SCRAM auth, CRUD, indexes, aggregation, batched cursor; runs against live `mkdocumentd` when `MKDOCUMENT_CONFORMANCE=1` |
| Node `mongodb` v6+ | smoke implemented (`js/smoke.js`) | requires `cd conformance/js && npm i mongodb` |
| PyMongo v4+ | smoke implemented (`python/smoke.py`) | requires `pip install -r conformance/python/requirements.txt` |
| PouchDB / CouchDB replication | optional M11b (M11-11) | not covered by this harness yet |
| Transactions / sessions | parser/session tests in `internal/protocol` | driver smoke does not yet exercise multi-document transactions |
| Change streams | unit tests in `internal/repl`/`protocol` | not yet in driver smoke |
| Wire compression | unit tests in `internal/protocol` | Go smoke exercises plain OP_MSG; compression is covered by protocol tests |
| Awaitable `hello`, exhaust/`moreToCome`, speculative SASL, `getParameter` | implemented + unit tests | `internal/protocol/fuzz_m5_test.go`, audit G15 |
| Fuzz seeds | passing | `FuzzWireDecoder`, `FuzzCommandDecoder` run with `go test ./internal/protocol` |
