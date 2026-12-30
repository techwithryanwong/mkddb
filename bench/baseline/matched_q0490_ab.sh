#!/usr/bin/env bash
# Matched-environment Q0490 A/B: old join order u->ph->p->h (forced with the
# engine's JOIN_ORDER optimizer hint on the same binary, isolating plan order)
# vs the current planner's ph->p->u->h, plus MySQL in the same environment.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
OUT_DIR="${AB_OUT_DIR:-$ROOT/bench/baseline/matched_q0490}"
DATA_ROOT="${AB_DATA_ROOT:-/tmp/q0490-ab}"
: "${HEAVY_SEED_DIR:?HEAVY_SEED_DIR required (contains schema.sql and seed.sql)}"
MYSQL_IMAGE="${AB_MYSQL_IMAGE:-mysql:8.4}"
REPS="${AB_REPS:-10}"
WARMUP="${AB_WARMUP:-2}"

mkdir -p "$OUT_DIR" "$DATA_ROOT"/{bin,bench,results,mysql-data,mkddb-data}
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o "$DATA_ROOT/bin/mkddb" ./cmd/mkddb
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o "$DATA_ROOT/bin/heavywrite" ./cmd/heavywrite

cat > "$DATA_ROOT/bench/q0490_current.md" <<'MD'
## Query corpus

```sql
-- Q0490 | read | hashtags: tags used by verified accounts last 7 days (current planner)
SELECT h.id, h.tag, COUNT(*) AS uses
FROM post_hashtags ph
JOIN posts p ON p.id = ph.post_id
JOIN users u ON u.id = p.user_id
JOIN hashtags h ON h.id = ph.hashtag_id
WHERE u.is_verified = 1 AND ph.created_at >= '2026-12-13 00:00:00'
GROUP BY h.id, h.tag ORDER BY uses DESC, h.id LIMIT 20;
```
MD

cat > "$DATA_ROOT/bench/q0490_old_order.md" <<'MD'
## Query corpus

```sql
-- Q0490 | read | hashtags: tags used by verified accounts last 7 days (old u->ph->p->h order)
SELECT /*+ JOIN_ORDER(u, ph, p, h) */ h.id, h.tag, COUNT(*) AS uses
FROM post_hashtags ph
JOIN posts p ON p.id = ph.post_id
JOIN users u ON u.id = p.user_id
JOIN hashtags h ON h.id = ph.hashtag_id
WHERE u.is_verified = 1 AND ph.created_at >= '2026-12-13 00:00:00'
GROUP BY h.id, h.tag ORDER BY uses DESC, h.id LIMIT 20;
```
MD

sed '/^CREATE DATABASE /d; /^USE /d' "$HEAVY_SEED_DIR/schema.sql" > "$DATA_ROOT/bench/schema.sql"

cleanup() {
  docker rm -f ab-q0490-mysql ab-q0490-mkddb >/dev/null 2>&1 || true
  docker network rm ab-q0490-net >/dev/null 2>&1 || true
  docker volume rm ab-q0490-mysql ab-q0490-mkddb >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup
docker network create ab-q0490-net >/dev/null
docker volume create ab-q0490-mysql >/dev/null
docker volume create ab-q0490-mkddb >/dev/null
docker run -d --name ab-q0490-mysql --network ab-q0490-net --cpus=1 --memory=1g --memory-swap=1g \
  -e MYSQL_ROOT_PASSWORD=mkddb -e MYSQL_ROOT_HOST=% -e MYSQL_DATABASE=social_heavy_bench \
  -v ab-q0490-mysql:/var/lib/mysql "$MYSQL_IMAGE" \
  --innodb-buffer-pool-size=256M --innodb-flush-log-at-trx-commit=1 --sync-binlog=1 \
  --disable-log-bin --default-time-zone=+00:00 >/dev/null
docker run -d --name ab-q0490-mkddb --network ab-q0490-net --cpus=1 --memory=1g --memory-swap=1g \
  -v ab-q0490-mkddb:/data -v "$DATA_ROOT/bin/mkddb:/mkddb:ro" -v "$DATA_ROOT/bin/heavywrite:/heavywrite:ro" \
  -v "$OUT_DIR:/out" \
  --entrypoint /mkddb "$MYSQL_IMAGE" --db /data serve --listen 0.0.0.0:3306 \
  --query-cache 0 --disable-binlog --wal-sync full --backfill-row off --allow-insecure-remote >/dev/null

for _ in $(seq 1 180); do
  if docker exec -e MYSQL_PWD=mkddb ab-q0490-mysql mysql -h127.0.0.1 -uroot -e 'SELECT 1' >/dev/null 2>&1; then break; fi
  sleep 1
done
for _ in $(seq 1 180); do
  if docker exec ab-q0490-mkddb mysql -h127.0.0.1 -P3306 -uroot --protocol=tcp -N -e 'SELECT 1' >/dev/null 2>&1; then break; fi
  sleep 1
done

docker cp "$DATA_ROOT/bench/schema.sql" ab-q0490-mysql:/tmp/schema.sql
docker cp "$HEAVY_SEED_DIR/seed.sql" ab-q0490-mysql:/tmp/seed.sql
docker cp "$DATA_ROOT/bench/schema.sql" ab-q0490-mkddb:/tmp/schema.sql
docker cp "$HEAVY_SEED_DIR/seed.sql" ab-q0490-mkddb:/tmp/seed.sql
docker cp "$DATA_ROOT/bench/q0490_current.md" ab-q0490-mkddb:/tmp/q0490_current.md
docker cp "$DATA_ROOT/bench/q0490_old_order.md" ab-q0490-mkddb:/tmp/q0490_old_order.md

docker exec -i -e MYSQL_PWD=mkddb ab-q0490-mysql mysql -h127.0.0.1 -uroot social_heavy_bench < "$DATA_ROOT/bench/schema.sql"
{ printf 'START TRANSACTION;\n'; cat "$HEAVY_SEED_DIR/seed.sql"; printf '\nCOMMIT;\n'; } | docker exec -i -e MYSQL_PWD=mkddb ab-q0490-mysql mysql -h127.0.0.1 -uroot social_heavy_bench
docker exec -i ab-q0490-mkddb mysql -h127.0.0.1 -uroot --protocol=tcp -D social_heavy_bench < "$DATA_ROOT/bench/schema.sql"
{ printf 'START TRANSACTION;\n'; cat "$HEAVY_SEED_DIR/seed.sql"; printf '\nCOMMIT;\n'; } | docker exec -i ab-q0490-mkddb mysql -h127.0.0.1 -uroot --protocol=tcp -D social_heavy_bench

docker exec -e MYSQL_PWD=mkddb ab-q0490-mysql mysql -h127.0.0.1 -uroot social_heavy_bench -e 'ANALYZE TABLE users, posts, post_hashtags, hashtags' >/dev/null
docker exec ab-q0490-mkddb mysql -h127.0.0.1 -uroot --protocol=tcp -D social_heavy_bench -e 'ANALYZE TABLE users, posts, post_hashtags, hashtags' >/dev/null

run_bench() { # name container addr pass md label
  local name="$1" container="$2" addr="$3" pass="$4" md="$5" label="$6"
  docker exec "$container" /heavywrite -md "/tmp/$md" -addr "$addr" -user root -password "$pass" \
    -db social_heavy_bench -workload read -query-regex '^Q0490$' -reps "$REPS" -warmup "$WARMUP" \
    -profile-counters -label "$label" -json-out "/out/${name}.json"
}
run_bench mysql_current ab-q0490-mkddb ab-q0490-mysql:3306 mkddb q0490_current.md mysql-current
run_bench mkddb_old ab-q0490-mkddb 127.0.0.1:3306 "" q0490_old_order.md mkddb-old-u-ph-p-h
run_bench mkddb_current ab-q0490-mkddb 127.0.0.1:3306 "" q0490_current.md mkddb-current-ph-p-u-h

python3 - "$OUT_DIR" <<'PY'
import json, os, sys
out = sys.argv[1]
summary = {}
for name in ["mysql_current", "mkddb_old", "mkddb_current"]:
    d = json.load(open(os.path.join(out, name + ".json")))
    r = d["results"][0]
    durs = sorted(float(x) for x in (r.get("durations_ms") or [r.get("duration_ms", 0)]))
    def med(xs):
        n = len(xs)
        return xs[n//2] if n % 2 else (xs[n//2 - 1] + xs[n//2]) / 2.0
    summary[name] = {
        "label": d.get("label"),
        "median_ms": med(durs),
        "p95_ms": durs[min(len(durs)-1, int((len(durs)-1)*0.95))],
        "duration_ms": r.get("duration_ms"),
        "durations_ms": r.get("durations_ms"),
        "explain": r.get("plan") or r.get("explain"),
        "join_candidates": ((r.get("counters") or {}).get("join_candidates", 0) if r.get("counters") is not None else None),
        "counters": r.get("counters"),
    }
with open(os.path.join(out, "summary.json"), "w") as f:
    json.dump(summary, f, indent=2, sort_keys=True); f.write("\n")
print(json.dumps(summary, indent=2, sort_keys=True))
old_plan = summary["mkddb_old"]["explain"] or ""
cur_plan = summary["mkddb_current"]["explain"] or ""
if "order=u->ph->p->h" not in old_plan:
    print("WARNING: old-order plan did not report u->ph->p->h: " + old_plan, file=sys.stderr)
if "order=ph->p->u->h" not in cur_plan:
    print("WARNING: current plan did not report ph->p->u->h: " + cur_plan, file=sys.stderr)
PY
