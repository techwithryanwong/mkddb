#!/usr/bin/env bash
# Convenience wrapper: assumes `mkddb serve` is already running on 127.0.0.1:3306.
set -euo pipefail
mysql --protocol=tcp -h 127.0.0.1 -P 3306 -u root --skip-ssl < "$(dirname "$0")/demo.sql"
