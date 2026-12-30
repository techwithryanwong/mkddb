# Group Replication network transport & external MySQL certification

Snapshot: **2026-12-27** historical certification record; **updated 2026-12-28** with
consensus-log persistence, multi-source channels, and Router/fencing certification
support. The external `127.0.0.1:33064` GTID oracle used for the 3/3 record remains
stopped; that 3/3 record is historical and was not re-run on 2026-12-28. See
[HANDOFF.md](HANDOFF.md) for the current build/status.

## 1. Network-transport Group Replication

Implemented in `internal/mkddb/group_network.go`, `group_registry.go`,
`group_replication.go`, plus `group_replication_multi_test.go`/`group_network_test.go`:

- **Transport:** per-member TCP listener bound to `group_replication_local_address`
  with framed JSON RPC messages (`MKGR` magic, message type byte, length, JSON body).
  Every member runs its own node regardless of process boundaries, so same-process
  and cross-process members use the same network protocol.
- **Membership / consensus:** term + view based replicated log with a single
  consensus sequencer. Leader assigns sequence numbers, replicates append records to
  a majority (`len(members)/2+1`), commits on majority ACK, and followers apply in
  sequence. Membership join adds the member `RECOVERING`, sends a full log snapshot,
  replays committed records, then transitions `ONLINE` via a view change.
- **Failure detection / election:** heartbeats every 70 ms, election timeout 450 ms
  with jitter, vote RPCs with log up-to-date checks, majority election, log
  reconciliation (`INSTALL_LOG`), and a no-op record in the new term to commit prior
  entries. Unreachable ONLINE members are marked `UNREACHABLE` after
  `group_replication_member_expel_timeout` seconds. Graceful `STOP GROUP_REPLICATION`
  broadcasts a leave so remaining members can elect a new leader immediately.
  Restarted members are detected via `group_replication.state` and rejoin/recover
  instead of bootstrapping a solo group.
- **Quorum gating:** writes are rejected with ERR 1290 when this member has no
  majority of ONLINE members (single-primary secondaries and non-ONLINE states are
  rejected the same way).
- **Multi-primary ordering / conflict certification:** the leader grants a
  per-member write permit (with lease expiry) that serializes write statements across
  members; acquisition waits until the member's applier has caught up to the leader's
  commit watermark. On the leader, write-set keys derived from row-change primary
  keys (stored in the binlog TableMap metadata) are checked for in-flight conflicts
  and rejected with ERR 3101 / rollback + `COUNT_CONFLICTS_DETECTED` increment.
- **Flow control:** bounded apply queues plus leader-side pause when a member's
  applied lag or queued backlog exceeds `groupFlowHighWater`; heartbeat responses
  refresh peer applied/queue stats during pause.
- **InnoDB Cluster metadata:** `mysql_innodb_cluster_metadata.*` rows are derived
  from the live replicated membership and update after promotion/failover.

Cross-process Go tests (`internal/mkddb/mysqlwire/group_network_test.go`, each test
spawns separate helper processes and drives them through the MySQL wire protocol):

- `TestGroupReplicationCrossProcessFailoverAndRecovery` — 3-process single-primary
  group: join, DDL/DML replication, secondary write rejection (1290), UDF promotion,
  abrupt primary kill, survivor election/failover, UNREACHABLE marking, InnoDB
  Cluster metadata checks, killed-member restart/recovery, post-rejoin replication.
- `TestGroupReplicationCrossProcessMultiPrimaryConflict` — 3-process multi-primary:
  concurrent conflicting inserts serialize to exactly one winner, concurrent
  non-conflicting writes all succeed, metadata reports `multi-primary` / 3 instances.
- `TestGroupReplicationCrossProcessQuorumLoss` — kill 2/3 members: lone survivor
  rejects writes; restart one member: quorum returns, leader is elected, writes
  replicate again.

In-process tests:

- `TestGroupNetworkConflictCertificationAndFlowControl` — write-set conflict
  rejection/counter, primary-key write-key extraction, deterministic flow-control
  pause/resume using the apply hook.
- Existing `TestGroupReplicationMultiMemberReplicationAndFailover`,
  `TestGroupReplicationRecoveryOnJoinAndMultiPrimary`, and
  `TestGroupReplicationAndInnoDBClusterSurface` now exercise the TCP transport.

## 2. External MySQL 8.4 certification

Harness: `cmd/mysqlreplcert` (also runnable as a gated test:
`MKDD_EXTERNAL_MYSQL_CERT=1 go test ./cmd/mysqlreplcert -v`).

Cases:

1. **`mysql-replica-of-mkddb`** — starts an in-process mkddb wire source (fresh
   database directory, source server_id 3001) and configures a real MySQL 8.4 replica
   against it with GTID auto-position. Verifies DDL/DML and a broad type matrix:
   INT/BIGINT/DECIMAL, DATETIME/TIMESTAMP/DATE, CHAR/VARCHAR, TEXT/BLOB, JSON,
   ENUM/SET, GEOMETRY (WKB + SRID). Requires external MySQL `gtid_mode=ON` (source
   mkddb advertises GTID ON); with `gtid_mode=OFF` the case is reported as `skipped`.
2. **`mkddb-replica-of-mysql`** — configures a real external MySQL 8.4 server as the
   source (file/position binlog) and an mkddb instance as replica (caching_sha2 /
   mysql_native / clear auth in `repl_client.go`, MariaDB-free stdlib only). Verifies
   DDL/DML and broad types through the MySQL row-event decoder and applier.
3. **`mkddb-network-group-metadata-failover`** — 3-member TCP Group Replication group
   driven in-process: join, replication, UDF primary promotion, InnoDB Cluster
   metadata checks, graceful primary stop/failover, post-failover metadata update and
   writes.
4. **`local-router-fencing-model`** — 3-member group without external MySQL Router:
   verifies metadata primary discovery (`mysql_innodb_cluster_metadata.replicasets`),
   router metadata tables (`routers`, `v2_router_instances`), controlled promotion,
   old-primary fencing (write rejected with 1290/1792), and new-primary writes.
   Runnable unconditionally via `go test ./cmd/mysqlreplcert -run TestLocalRouterFencingModel`.
5. **`external-innodb-router-fencing`** — gated on `MKDD_EXTERNAL_MYSQL_ROUTER_ADDR`
   (plus optional `MKDD_EXTERNAL_MYSQL_OLD_PRIMARY_ADDR` for direct old-primary write
   fencing): connects through a real MySQL Router MySQL-protocol port, verifies routing
   to the PRIMARY instance from metadata, requests switchover via
   `group_replication_set_as_primary`, waits for Router rerouting, and probes old-primary
   fencing. Not run in this environment (no MySQL Router binary/oracle configured).

## Consensus-log persistence and multi-source channels (2026-12-28)

- Group consensus state (`term`, `view_id`, `commit_seq`, `applied_seq`, replicated log)
  is persisted atomically to `group_replication.log` on state changes and reloaded on
  restart; a single-node/seedless restart restores the log/watermarks instead of
  starting empty (`TestGroupConsensusLogPersistence`).
- Multi-source channels preserve original `Channel_name` casing, expose
  `SHOW REPLICATION CHANNELS`, `performance_schema.replication_applier_status` and
  per-channel `Source_Server_Id` (`TestMultiSourceReplicationChannels`).
- The previously-recorded external certification (`testdata/mysql_repl_cert/results.json`,
  MySQL 8.4.13 GTID oracle at `127.0.0.1:33064`) remains **3/3 historical** from
  2026-12-27. The local Router/fencing protocol model passes in `go test`; a real
  external InnoDB Cluster/MySQL Router deployment certificate is still gated on an
  external Router/oracle.

Result recorded at `testdata/mysql_repl_cert/results.json` (MySQL 8.4.13,
`gtid_mode=ON`, disposable instance `127.0.0.1:33064`): **3/3 cases passed**
(historical 2026-12-27 record; oracle stopped).

```bash
go run ./cmd/mysqlreplcert \
  -mysql-addr 127.0.0.1:33064 -mysql-user root -mysql-password mkddb \
  -mysql-repl-host host.docker.internal -timeout 25s \
  -out testdata/mysql_repl_cert/results.json
```

On the shared oracle `127.0.0.1:33062` (`gtid_mode=OFF`, `server_id=1`), the
`mkddb-replica-of-mysql` and cluster-metadata-failover cases pass; the
MySQL-replica-of-mkddb case skips because enabling GTID on the shared oracle is not
reversible without resetting GTID state. Run case 1 on a disposable MySQL 8.4
instance with `gtid_mode=ON` (e.g. `docker run ... -e MYSQL_ROOT_PASSWORD=mkddb mysql:8.4`
then `SET GLOBAL enforce_gtid_consistency=ON; SET GLOBAL gtid_mode=OFF_PERMISSIVE;
SET GLOBAL gtid_mode=ON_PERMISSIVE; SET GLOBAL gtid_mode=ON;`).

## 3. MySQL replication fidelity changes made this pass

- Server system variables exposed over the wire now resolve engine globals:
  `@@global.server_uuid`, `@@global.gtid_mode`, `@@global.server_id` (previously
  `server_uuid` returned NULL and `gtid_mode` was hardcoded OFF, which crashed the
  MySQL replica client); `SHOW VARIABLES` merges engine vars.
- `SET @a = ..., @b = ...` multi-assignment user variables fixed (previously only the
  first assignment was stored, breaking replica checksum setup).
- Binlog TableMap fixes: VARCHAR/CHAR max length in bytes using column charset
  (utf8mb4 ×4), ROW length prefixes based on byte length; native ENUM/SET metadata
  (`[ENUM/SET, pack_len]` + enum/set label optional metadata) with index/bitmask row
  values; native JSON binary encoding/decoding (`json_binary_encode.go`,
  `json_binary_decode.go`, all JSON scalar/array/object types); TIMESTAMP logged as
  `MYSQL_TYPE_TIMESTAMP2` (UTC epoch seconds + fractional bytes) and preserved
  through `ColumnType.IsTimestamp`; GEOMETRY logged as `MYSQL_TYPE_GEOMETRY` with
  MySQL internal blob format (4-byte SRID + WKB) and WKT conversion
  (`geometry_wkb.go`); DDL QueryEvents no longer append a spurious XID event.
- Snapshot query locking: snapshot views now use an independent `sync.RWMutex`
  (`snapshot.go`) instead of sharing `db.mu`, fixing a recursive `RLock` deadlock
  between MySQL wire snapshot reads and concurrent apply writers.
