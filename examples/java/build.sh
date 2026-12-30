#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p out lib
CP="out"
for j in lib/*.jar; do [ -e "$j" ] && CP="$CP:$j"; done
javac -cp "$CP" -d out Main.java
echo "compiled -> out/"
echo "run: java -cp '$CP' Main"
