#!/usr/bin/env bash
# Reference helper for the benchmark baseline. `cmd/mkbench` provisions this
# automatically: Docker mysql:8.4 when the daemon is reachable, else local
# MariaDB 11.7.2 with a temporary datadir. This script is informational.
set -euo pipefail

if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  echo "Docker is available; mkbench will run a temporary mysql:8.4 container."
  echo "Manual reference:"
  echo '  docker run -d --rm --name mkbench-mysql -e MYSQL_ROOT_PASSWORD=mkbench -e MYSQL_DATABASE=mkbench -p 127.0.0.1:3306:3306 mysql:8.4'
else
  echo "Docker unavailable; mkbench falls back to local MariaDB 11.7.2 (temporary datadir, cleaned up after run)."
fi
