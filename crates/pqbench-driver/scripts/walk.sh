#!/usr/bin/env bash
# Walk the metastore (or the Table records in a file) into one NDJSON stream of
# Partition records, compressed as a standard Zstandard frame.
#
# Usage: walk.sh [STORE] [WALK_PERIOD_SECONDS] [TABLES_FILE]
#
# It is standalone: run it by hand to refresh the listing, or let
# `pqbench-driver run` write and run it. A positive walk period skips the walk
# while `_last_walk_time` is fresh, so a driver run with nothing due is cheap.
set -euo pipefail

STORE="${1:-$(cd "$(dirname "$0")" && pwd)}"
WALK_PERIOD="${2:-0}"
TABLES_FILE="${3:-}"
PQB_BIN="${PQB_BIN:-pqbench}"

OUT="$STORE/partitions.ndjson.zst"
STAMP="$STORE/_last_walk_time"
NOW="$(date +%s)"

if [ "$WALK_PERIOD" -gt 0 ] && [ -f "$OUT" ] && [ -f "$STAMP" ]; then
  LAST="$(cat "$STAMP" 2>/dev/null || echo 0)"
  if [ $((NOW - LAST)) -lt "$WALK_PERIOD" ]; then
    exit 0
  fi
fi

TMP="$OUT.tmp.$$"
trap 'rm -f "$TMP"' EXIT
if [ -n "$TABLES_FILE" ]; then
  [ -r "$TABLES_FILE" ] || { echo "cannot read walk tables: $TABLES_FILE" >&2; exit 1; }
  "$PQB_BIN" list partitions < "$TABLES_FILE" | zstd -q -f -o "$TMP"
else
  "$PQB_BIN" list catalogs \
    | "$PQB_BIN" list schemas \
    | "$PQB_BIN" list tables \
    | "$PQB_BIN" get table \
    | "$PQB_BIN" list partitions \
    | zstd -q -f -o "$TMP"
fi
mv -f "$TMP" "$OUT"
printf '%s\n' "$NOW" > "$STAMP.tmp.$$"
mv -f "$STAMP.tmp.$$" "$STAMP"
