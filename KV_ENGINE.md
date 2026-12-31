# mkddb Redis-Compatible Key-Value Engine

**Status:** implemented, drop-in compatible with standard `redis-cli` and Redis clients, and measured against Redis 7 on 1 CPU / 1 GiB.  
**Raw benchmark data:** [`bench/kv_benchmark_1cpu_1gb.json`](bench/kv_benchmark_1cpu_1gb.json)  ·  **Wire server:** [`internal/mkddb/rediswire`](internal/mkddb/rediswire)  ·  **Store:** [`internal/mkddb/kv`](internal/mkddb/kv)

## 1. Engine switching

`mkddb serve` can run the SQL/MySQL engine, the key-value engine, or both from the same binary and data directory:

```bash
# MySQL wire-protocol SQL engine (default)
mkddb --db ./data/demo serve --listen 127.0.0.1:3306

# Redis-compatible key-value engine only (RESP2 on --listen)
mkddb --db ./data/demo serve --engine redis --listen 127.0.0.1:6379

# Both engines in one process: MySQL on --listen, Redis on --redis-listen
mkddb --db ./data/demo serve --engine both \
  --listen 127.0.0.1:3306 --redis-listen 127.0.0.1:6379
```

| Flag | Meaning |
|---|---|
| `--engine mysql` \| `sql` | MySQL wire-protocol SQL engine (default) |
| `--engine redis` \| `kv` \| `keyvalue` | Redis RESP2 key-value engine; `--db` names its directory |
| `--engine both` | Run both listeners in one process; separate engine state in the same directory (`kv.snap`/`kv.lock` + SQL catalog/table files) |
| `--listen HOST:PORT` | MySQL listener, or the Redis listener when `--engine redis` |
| `--redis-listen HOST:PORT` | Redis listener in `both` mode (default `127.0.0.1:6379`) |
| `--kv-key-width N` | Fixed key slot width in bytes (default `128`) |
| `--kv-value-width N` | Fixed string value slot width in bytes (default `1024`; collections are chunked across slots) |
| `--kv-save-interval D` | Optional periodic snapshot interval (`0s` = snapshot on clean shutdown/`SAVE` only) |
| `--kv-active-expire D` | Background active-expiry sweep interval (default `1s`; `0s` disables active sweep, lazy expiry remains) |
| `--kv-max-memory BYTES` | Logical-memory limit in bytes (`0` = unlimited) using deterministic entry+payload accounting |
| `--kv-max-memory-policy lru\|lfu` | Eviction policy: exact LRU by last access (default) or LFU by access frequency with LRU tie-break; protected just-written key |
| `--kv-aof` | Enable the fixed-width append-only log (`kv.aof`); replayed after the snapshot on open |
| `--kv-aof-sync full\|everysec\|no` | AOF fsync policy: `full` fsyncs every command/EXEC batch (default), `everysec` batches appends into one background fsync per second, `no` leaves syncing to checkpoints/close |
| `--kv-aof-rewrite-bytes N` | Automatic AOF compaction threshold (`67108864` default; `0` disables auto-rewrite); `BGREWRITEAOF` forces a rewrite |

Example with real `redis-cli` (tested with the `redis:7-alpine` client):

```bash
redis-cli -h 127.0.0.1 -p 6379 PING            # PONG
redis-cli -h 127.0.0.1 -p 6379 SET hello world # OK
redis-cli -h 127.0.0.1 -p 6379 GET hello       # "world"
redis-cli -h 127.0.0.1 -p 6379 HSET user:1 name alice age 30
redis-cli -h 127.0.0.1 -p 6379 HGETALL user:1
redis-cli -h 127.0.0.1 -p 6379 SET tmp val EX 10
redis-cli -h 127.0.0.1 -p 6379 TTL tmp
```

## 2. Fixed-width storage model for KV

The fixed-width-only storage rule is preserved:

- Every snapshot slot has fixed size `24 + --kv-key-width + --kv-value-width` bytes: a 24-byte header (status, value type, expiry, key/value length, next-chunk pointer) followed by zero-padded key and value fields. There are no variable-length records or overflow pages.
- **Keys** are binary-safe and must fit `--kv-key-width` (default 128 bytes). Longer keys return a fixed-width error.
- **String values** are binary-safe and must fit `--kv-value-width` (default 1024 bytes; raise the flag for larger strings). Longer values are rejected rather than spilled.
- **Collections** (hash/list/set) live in memory with unbounded member counts up to a 64 MiB serialized limit; on disk their serialized payload is **split across a chain of fixed-width slots** using the `nextSlot` header field (`TypeChunk` continuation slots). A large list therefore remains fixed-slot aligned rather than becoming a variable-length row.
- The snapshot header records the slot widths; reopening with different `--kv-key-width`/`--kv-value-width` is rejected with a width-mismatch error.
- TTL/expiry metadata is stored per slot. Expiry is lazy (checked on access and during `DBSIZE`/`KEYS`/`SAVE`) plus an optional background active sweep (`--kv-active-expire`, default 1s).
- `--kv-max-memory BYTES` enables eviction using **deterministic logical byte accounting** (`MemoryUsedBytes`: base key overhead + payload bytes + fixed per-member metadata overheads; this is exact for the logical model, not Go allocator RSS). `--kv-max-memory-policy lru` evicts the least-recently accessed key; `lfu` evicts the lowest access-frequency key (ties by least recent access).

### Persistence semantics

- In-memory state is saved as a point-in-time atomic snapshot (`kv.snap.tmp` → fsync → rename → directory sync) on clean shutdown (SIGINT/SIGTERM), explicit `SAVE`/`BGSAVE`, or every `--kv-save-interval` when configured.
- **Fixed-width AOF (`--kv-aof`)** appends slot-aligned after-image records for each mutated key (including tombstones for deletes/renames and chained `TypeChunk` slots for collections). Replay runs after the snapshot on `Open`; a torn/corrupt tail is truncated back to the last complete slot-record. `--kv-aof-sync full` fsyncs each command or `MULTI/EXEC` batch; `everysec` appends records and lets a background ticker group-commit one fsync for all appends in the interval; `no` relies on `SyncAOF`/checkpoints. `SAVE`/`BGSAVE`/clean `Close` checkpoint the snapshot and reset `kv.aof` to its header. AOF is opt-in (default off) to preserve raw Redis-class write latency. **AOF compaction:** `RewriteAOF`/`BGREWRITEAOF` writes one record per live key to `kv.aof.tmp`, fsyncs, and renames; the same rewrite runs automatically when the log exceeds `--kv-aof-rewrite-bytes` (default 64 MiB; `0` disables).
- `kv.lock` uses a non-blocking exclusive flock so two processes cannot open the same KV directory.
- `BGSAVE` currently performs the snapshot synchronously and replies `+Background saving started`; `SAVE` waits for the snapshot.

## 3. Implemented Redis commands

- **Connection/admin:** `PING`, `ECHO`, `QUIT`, `AUTH` (accepts any), `SELECT 0`, `HELLO 2`/`HELLO 3` (basic RESP3), `CLIENT` (`SETINFO`, `SETNAME`, `GETNAME`, `GETID`, `ID`, `LIST`), `COMMAND` (minimal), `CONFIG GET/SET/RESETSTAT/REWRITE`, `ACL`, `INFO`, `TIME`, `DBSIZE`, `FLUSHDB`/`FLUSHALL`, `SAVE`, `BGSAVE`, `BGREWRITEAOF`, `LASTSAVE`, `RESET`, `READONLY`/`READWRITE`, `SLOWLOG GET/LEN/RESET`, `MONITOR`, `OBJECT`, `PUBSUB`, `SHUTDOWN`, `WAIT`.
- **Pub/Sub:** `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH` with exact-channel and glob-pattern delivery (`message`/`pmessage` push arrays), per-connection subscription sets, lock-protected subscriber writes, and disconnect cleanup.
- **Strings/keys:** `GET`, `SET` (`NX`, `XX`, `GET`, `EX`, `PX`, `EXAT`, `PXAT`, `KEEPTTL`), `GETDEL`, `GETSET`, `GETEX`, `SETNX`, `SETEX`, `PSETEX`, `APPEND`, `SETRANGE`, `STRLEN`, `INCR`, `DECR`, `INCRBY`, `DECRBY`, `INCRBYFLOAT`, `MGET`, `MSET` (single-lock atomic), `MSETNX`, `DEL`, `UNLINK`, `EXISTS`, `TYPE`, `RENAME`, `RENAMENX`, `COPY`, `KEYS` glob, `SCAN` (single-pass cursor 0), `RANDOMKEY`, `EXPIRE`/`PEXPIRE`/`EXPIREAT`/`PEXPIREAT` (`NX`/`XX`/`GT`/`LT`), `TTL`, `PTTL`, `PERSIST`, `SORT`.
- **Hashes:** `HSET`, `HMSET`, `HSETNX`, `HGET`, `HMGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HINCRBY`, `HINCRBYFLOAT`, `HSTRLEN`.
- **Lists:** `LPUSH`, `RPUSH`, `LPUSHX`, `RPUSHX`, `LPOP`/`RPOP` (optional count), `LSET`, `LREM`, `LTRIM`, `LINSERT`, `RPOPLPUSH`, `LMOVE`, `LMPOP`, `LLEN`, `LRANGE` - backed by an O(1) ring deque at both ends; blocking `BLPOP`/`BRPOP`/`BLMOVE`/`BRPOPLPUSH`/`BLMPOP`.
- **Sets:** `SADD`, `SREM`, `SMEMBERS`, `SCARD`, `SISMEMBER`, `SMOVE`, `SPOP` (optional count), `SUNIONSTORE`/`SINTERSTORE`/`SDIFFSTORE`/`SINTERCARD`.
- **Bitmaps:** `SETBIT`, `GETBIT`, `BITCOUNT`, `BITOP`, `BITPOS`, `BITFIELD`.
- **HyperLogLog / Geo:** `PFADD`, `PFCOUNT`, `PFMERGE`; `GEOADD`, `GEOPOS`, `GEODIST`, `GEOHASH`, `GEOSEARCH`, `GEOSEARCHSTORE`, `GEORADIUS`, `GEORADIUSBYMEMBER`.
- **Sorted sets:** `ZADD` (`NX`/`XX`/`GT`/`LT`/`CH`), `ZREM`, `ZSCORE`, `ZCARD`, `ZINCRBY`, `ZRANGE`/`ZREVRANGE` (`WITHSCORES`), `ZRANGEBYSCORE`/`ZREVRANGEBYSCORE`/`ZRANGEBYLEX`/`ZREVRANGEBYLEX`, `ZRANGE` `LIMIT`/store variants, `ZRANGESTORE`, `ZRANK`/`ZREVRANK`, `ZCOUNT`, `ZLEXCOUNT`, `ZREMRANGEBYSCORE/RANK/LEX`, `ZPOPMIN/MAX`, `ZUNIONSTORE`/`ZINTERSTORE`/`ZDIFFSTORE`, `ZMPOP`, blocking `BZPOPMIN/MAX`/`BZMPOP`.
- **Streams:** `XADD` (`*`, `ms-*`, explicit `ms-seq`, `NOMKSTREAM`), `XLEN`, `XRANGE`/`XREVRANGE` (`COUNT`), `XDEL`, `XTRIM` (`MAXLEN`/`MINID`), `XREAD` (`COUNT`, blocking `BLOCK`, `$`), `XINFO STREAM`, consumer groups `XGROUP CREATE/SETID/DESTROY/CREATECONSUMER/DELCONSUMER`, `XREADGROUP` (blocking + `NOACK`), `XACK`, `XCLAIM`, `XPENDING`; persisted in snapshots/AOF via compact stream encoding.
- **Lua scripting:** `EVAL`, `EVALSHA`, `SCRIPT LOAD/EXISTS/FLUSH` with a built-in Lua 5.1-compatible subset interpreter: local/global vars, functions/closures, metatables/`setmetatable`/`rawget`/`rawset`, coroutines (`create`/`resume`/`yield`/`status`), `if/elseif/else`, `while`, numeric/generic `for`, `repeat`, tables/`#`, string/number/boolean ops, `KEYS`/`ARGV`, `redis.call`/`redis.pcall`/`redis.status_reply`/`redis.error_reply`/`redis.sha1hex`, standard `string.*`/`table.*`/`math.*` libraries, `cjson.encode/decode`, `tonumber`/`tostring`/`type`/`error`/`assert`/`select`/`unpack`/`pcall`. `redis.call` runs through a captured RESP bridge and persists mutated keys through AOF; restricted admin/blocking/scripting commands are rejected.
- **Cluster/replication:** `CLUSTER KEYSLOT` (CRC16/XMODEM with hash-tag `{...}` support), `CLUSTER INFO/MYID/SLOTS/NODES/ADDSLOTS/DELSLOTS/COUNTKEYSINSLOT/GETKEYSINSLOT/MEET/REPLICATE/RESET/SAVECONFIG/FAILOVER`, `MOVED`/`ASK`/`READONLY`/`READWRITE` redirect handling; master/replica via `REPLICAOF`/`SLAVEOF` (`PSYNC` full snapshot resync + live RESP command propagation), `ROLE`, `REPLCONF`, `WAIT`, replica reconnect loop and snapshot import. Keyspace notifications (`CONFIG SET notify-keyspace-events`, keyspace/keyevent pub/sub) and command stats are implemented.
- **Compact encodings:** collection snapshots/AOF use a listpack-style compact encoding (0xF7 marker, uvarint counts, integer-or-string tagged elements, 8-byte float scores) and decode legacy fixed-length encodings for compatibility; small integer members/fields occupy one varint rather than length+bytes.
- **Sharded command locks:** the RESP server stripes command execution over 64 key-hash shard locks (multi-key/global commands lock all shards in fixed order) instead of one global execution mutex.

**Protocol:** RESP2 arrays/bulk/simple/integer/error/null plus RESP3 basics (`HELLO 3` map reply, RESP3 null `_`, `HGETALL` map, push messages), inline commands, binary-safe bulk strings, pipelined command batches (responses buffered and flushed when the read buffer drains). `MULTI`/`EXEC`/`DISCARD` and `WATCH`/`UNWATCH`, pub/sub + keyspace notifications, blocking list/zset/stream commands, client list/tracking admin surfaces, `SLOWLOG`, `MONITOR`, `CLUSTER` redirect handling and `FAILOVER` command helpers are implemented. Remaining limitations: the 64-way key-hash sharding is fixed at startup (per-shard maps/mutexes exist, but thread-per-core ownership and per-connection limits are future work); Lua is a compatible subset rather than full Lua 5.1; cluster mode lacks cross-process consensus and automatic failure detection across real nodes (manual topology/resharding/FAILOVER helpers exist); some RESP3 attribute/verbatim types and exotic ACL/admin variants remain. Compact in-memory listpacks and per-shard data maps with incremental rehashing are implemented. Limitations are reported as RESP errors and do not crash the server.

## 4. Redis-benchmark comparison (1 CPU / 1 GiB containers)

Environment: `mkddb` static Linux binary in `alpine:3.22` with `GOMAXPROCS=1`, `--engine redis --kv-key-width 128 --kv-value-width 1024`; Redis `redis:7-alpine` defaults. Both containers: `--cpus=1 --memory=1g --memory-swap=1g`; `redis-benchmark` runs in a `redis:7-alpine` container sharing the target network namespace.

Single-request benchmark (`-n 100000 -c 50 -q`):

| Command | mkddb KV req/s | mkddb p50 ms | Redis 7 req/s | Redis p50 ms | mkddb/Redis |
|---|---:|---:|---:|---:|---:|
| SET | 30,912 | 0.823 | 32,744 | 1.127 | 94% |
| GET | 32,852 | 0.815 | 33,102 | 1.087 | 99% |
| INCR | 32,216 | 0.823 | 33,212 | 1.095 | 97% |
| LPUSH | 32,206 | 0.823 | 32,541 | 1.159 | 99% |
| RPUSH | 32,248 | 0.831 | 32,949 | 1.119 | 98% |
| LPOP | 31,686 | 0.823 | 32,573 | 1.143 | 97% |
| RPOP | 31,696 | 0.831 | 33,014 | 1.119 | 96% |
| SADD | 31,377 | 0.855 | 33,168 | 1.103 | 95% |
| HSET | 31,847 | 0.839 | 30,637 | 1.119 | 104% |
| SPOP | 30,003 | 0.823 | 33,146 | 1.079 | 91% |
| LPUSH (needed to benchmark LRANGE) | 32,595 | 0.823 | 32,478 | 1.151 | 100% |
| LRANGE_100 (first 100 elements) | 16,708 | 1.479 | 18,515 | 1.431 | 90% |
| LRANGE_300 (first 300 elements) | 10,723 | 2.383 | 11,326 | 2.207 | 95% |
| LRANGE_500 (first 500 elements) | 7,312 | 3.335 | 7,968 | 3.127 | 92% |
| LRANGE_600 (first 600 elements) | 6,713 | 3.695 | 7,157 | 3.487 | 94% |
| MSET (10 keys) | 27,579 | 0.839 | 31,776 | 1.175 | 87% |

Pipelined benchmark (`-P 16`, `-n 200000 -c 50 -q`):

| Command | mkddb KV req/s | mkddb p50 ms | Redis 7 req/s | Redis p50 ms | mkddb/Redis |
|---|---:|---:|---:|---:|---:|
| SET (P=16) | 92,937 | 8.519 | 93,153 | 8.783 | 100% |
| GET (P=16) | 95,877 | 8.287 | 97,276 | 8.439 | 99% |

- **Result:** mkddb KV is **87–104% of Redis throughput** on this 1-CPU comparison across SET/GET/INCR/LPUSH/RPUSH/LPOP/RPOP/SADD/HSET/SPOP/LRANGE/MSET, and within ~1–3% under 16-command pipelining (SET 92.9k vs 93.2k; GET 95.9k vs 97.3k). The slowest relative cases are `MSET (10 keys)` (~87%) and `SPOP`/`LRANGE_100` (~90–91%); most single-key commands are 94–104%.
- After the runs, the container memory snapshot was ~40 MiB for mkddb (Go runtime + benchmark data) vs ~5.5 MiB for Redis. KV `maxmemory` uses deterministic logical byte accounting with exact allkeys LRU/LFU policies (`--kv-max-memory`, `--kv-max-memory-policy`).
- `Redis 7` numbers vary a few percent run-to-run; raw parsed results are in [`bench/kv_benchmark_1cpu_1gb.json`](bench/kv_benchmark_1cpu_1gb.json).

## 5. Known limitations / next steps

1. **Persistence:** fixed-width AOF (`--kv-aof`, full/everysec/no fsync) with automatic rewrite compaction, stream/collection persistence, and checkpoint-on-save/close are implemented; further work is checkpoint coordination under concurrent writes.
2. **RESP3 and Redis clients:** RESP3 basics (maps/nulls/pushes), `HELLO 2/3`, `MULTI/EXEC/DISCARD`, `WATCH/UNWATCH`, `CLIENT SETINFO`, pipelining and blocking commands are implemented; full RESP3 attributes/verbatim types and exact client-quirk parity remain future work.
3. **Data structures:** skiplist sorted sets, sets, lists, bitmaps, HyperLogLog, geo, streams incl. consumer groups/blocking reads/claim/trim, hashes and compact collection encodings are implemented.
4. **Memory management:** active expiry, deterministic logical byte accounting, and exact allkeys LRU/LFU policies (`--kv-max-memory-policy`) are implemented, along with compact in-memory listpack ownership (small lists/hashes/sets promote to full maps above thresholds).
5. **Concurrency:** the keyspace is split into 64 key-hash shards with per-shard maps (incremental rehashing), version maps, and mutexes; multi-key commands lock shards in ascending order. Thread-per-core ownership, Go GC tuning, and per-connection limits remain future work.
6. **Ops:** master/replica full resync + live propagation, cluster slot helpers/MOVED-ASK redirects/FAILOVER command surface, keyspace notifications, SLOWLOG, MONITOR, command stats and CONFIG GET/SET are implemented; cluster-wide consensus/failover, full ACL semantics, and cross-process durability coordination remain.

See [`OPTIMIZATION_TECHNIQUES.md`](OPTIMIZATION_TECHNIQUES.md) for the broader catalog of techniques used by other databases and how they map onto mkddb's SQL and KV engines.
