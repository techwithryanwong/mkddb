#!/usr/bin/env bash
# CI-equivalent local checks for the mkdoc Go module (run from anywhere).
set -euo pipefail
cd "$(dirname "$0")/.."

unformatted="$(gofmt -l ./cmd ./internal)"
if [ -n "$unformatted" ]; then
  echo "gofmt needed for:"
  echo "$unformatted"
  exit 1
fi
go vet ./...
go build ./...
go test ./... -race -count=1
echo "mkdoc checks passed"
