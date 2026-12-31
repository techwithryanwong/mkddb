#!/usr/bin/env bash
# mkdocument conformance/driver smoke harness (task M5-14).
#
# Starts mkdocumentd on an ephemeral loopback port and temp data dir, then runs:
#   - the Go driver smoke test (self-contained server with SCRAM auth)
#   - protocol fuzz seed corpus + modern handshake tests
#   - mongosh / Node / Python driver smoke scripts (when installed)
#
# Usage: ./conformance/scripts/run.sh [--million]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

RUN_MILLION=0
if [ "${1:-}" = "--million" ] || [ "${MKDOCUMENT_CONFORMANCE_MILLION:-0}" = "1" ]; then
  RUN_MILLION=1
fi

TMP="$(mktemp -d "${TMPDIR:-/tmp}/mkdocument-conformance.XXXXXX")"
PID=""
cleanup() {
  if [ -n "$PID" ]; then
    kill -TERM "$PID" 2>/dev/null || true
    wait "$PID" 2>/dev/null || true
  fi
  rm -rf "$TMP"
}
trap cleanup EXIT

pick_port() {
  if command -v python3 >/dev/null 2>&1; then
    python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
  else
    echo "${MKDOCUMENT_CONFORMANCE_PORT:-37017}"
  fi
}
PORT="${MKDOCUMENT_CONFORMANCE_PORT:-$(pick_port)}"
URI="mongodb://127.0.0.1:${PORT}/"

if [ -n "${MKDOCUMENT_BIN:-}" ]; then
  BIN="$MKDOCUMENT_BIN"
else
  BIN="$TMP/mkdocumentd"
  echo "=== building mkdocumentd ==="
  go build -o "$BIN" ./cmd/mkdocumentd
fi

mkdir -p "$TMP/data"
echo "=== starting mkdocumentd on 127.0.0.1:$PORT (data: $TMP/data) ==="
"$BIN" --data-dir "$TMP/data" --bind "127.0.0.1:$PORT" --mode standalone --auth disabled \
  >"$TMP/mkdocumentd.log" 2>&1 &
PID=$!

ready=0
for _ in $(seq 1 150); do
  if ! kill -0 "$PID" 2>/dev/null; then
    echo "mkdocumentd exited early:" >&2
    cat "$TMP/mkdocumentd.log" >&2
    exit 1
  fi
  if command -v python3 >/dev/null 2>&1; then
    if python3 - "$PORT" <<'PY' 2>/dev/null
import socket, sys
s = socket.socket()
s.settimeout(0.2)
s.connect(("127.0.0.1", int(sys.argv[1])))
s.close()
PY
    then
      ready=1
      break
    fi
  else
    if (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; then
      exec 3>&- 3<&-
      ready=1
      break
    fi
  fi
  sleep 0.1
done
if [ "$ready" != "1" ]; then
  echo "mkdocumentd did not become ready:" >&2
  cat "$TMP/mkdocumentd.log" >&2
  exit 1
fi
echo "mkdocumentd ready: $URI"

echo "=== Go driver smoke test (self-contained auth-enabled mkdocumentd) ==="
MKDOCUMENT_CONFORMANCE=1 MKDOCUMENT_BIN="$BIN" go test ./conformance -run '^TestGoDriverSmoke$' -count=1 -v

echo "=== protocol fuzz seeds + modern-driver handshake tests ==="
go test ./internal/protocol -run '^(FuzzWireDecoder|FuzzCommandDecoder|TestModernHandshake|TestTrace)' -count=1

export MONGODB_URI="$URI"
export MONGODB_DB="${MONGODB_DB:-conformance}"

if command -v mongosh >/dev/null 2>&1; then
  echo "=== mongosh smoke ==="
  mongosh "$URI" --quiet --file conformance/mongosh/smoke.js
else
  echo "=== mongosh smoke: skipped (mongosh not installed) ==="
fi

if command -v node >/dev/null 2>&1; then
  if node -e "require('mongodb')" >/dev/null 2>&1; then
    echo "=== Node driver smoke ==="
    node conformance/js/smoke.js
  else
    echo "=== Node driver smoke: skipped (run: cd conformance/js && npm i mongodb) ==="
  fi
else
  echo "=== Node driver smoke: skipped (node not installed) ==="
fi

if command -v python3 >/dev/null 2>&1; then
  if python3 -c "import pymongo" >/dev/null 2>&1; then
    echo "=== Python driver smoke ==="
    python3 conformance/python/smoke.py
  else
    echo "=== Python driver smoke: skipped (run: pip install -r conformance/python/requirements.txt) ==="
  fi
else
  echo "=== Python driver smoke: skipped (python3 not installed) ==="
fi

if [ "$RUN_MILLION" = "1" ]; then
  echo "=== 1M-row cursor constant-RSS measurement ==="
  MKDOCUMENT_CONFORMANCE=1 MKDOCUMENT_CONFORMANCE_RSS=1 MKDOCUMENT_BIN="$BIN" \
    go test ./conformance -run '^TestCursor1MConstantRSS$' -count=1 -v -timeout 30m
fi

echo "=== conformance harness complete ==="
