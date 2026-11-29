#!/usr/bin/env bash
# Process one partition at one etag: price it, measure its sample file, and
# write its results beside its listing.
#
# Usage: process-partition.sh DIR PARTITION_JSON SAMPLE_JSON_OR_EMPTY ETAG
#
# It is standalone: a failed run leaves DIR.failed/, and running this script by
# hand with its files populates DIR so the next driver run is a no-op.
#
# Environment:
#   PQB_BIN          the pqbench binary (default: pqbench on PATH)
#   PQB_LOW_NETWORK  1 to read only the sample file's footer, copying nothing
#   PQB_FILE_COUNT   the partition's file count, from its listing
#   PQB_NOW_MS       the processed time, in milliseconds since the Unix epoch
set -euo pipefail

DIR="$1"
PART_JSON="$2"
SAMPLE_JSON="${3:-}"
ETAG="$4"
PQB_BIN="${PQB_BIN:-pqbench}"
LOW_NETWORK="${PQB_LOW_NETWORK:-0}"
FILE_COUNT="${PQB_FILE_COUNT:-0}"

if [ -f "$DIR/_last_processed_time" ] && [ "$(cat "$DIR/_etag" 2>/dev/null || true)" = "$ETAG" ]; then
  exit 0
fi

STAGE="$DIR.stage.$$"
rm -rf "$STAGE"
mkdir -p "$STAGE"
trap 'rm -rf "$STAGE"' EXIT

cp "$PART_JSON" "$STAGE/list-partitions.ndjson"
"$PQB_BIN" get partition-price < "$PART_JSON" > "$STAGE/price.ndjson"
"$PQB_BIN" list partition-suggestions < "$PART_JSON" > "$STAGE/suggestions.ndjson"

if [ "$FILE_COUNT" -gt 0 ] || [ -n "$SAMPLE_JSON" ]; then
  if [ -z "$SAMPLE_JSON" ] || [ ! -s "$SAMPLE_JSON" ]; then
    echo "partition has files without sample_file" >&2
    exit 1
  fi
  if ! grep -Eq '"restore_required":[[:space:]]*true' "$STAGE/price.ndjson"; then
    if [ "$LOW_NETWORK" = "1" ]; then
      "$PQB_BIN" bytemass < "$SAMPLE_JSON" > "$STAGE/bytemass.ndjson"
    else
      "$PQB_BIN" download --output "$STAGE/sample.parquet" < "$SAMPLE_JSON"
      "$PQB_BIN" bytemass --local "$STAGE/sample.parquet" < "$SAMPLE_JSON" > "$STAGE/bytemass.ndjson"
      SAMPLE_BLOB=$(sed -n 's/.*"blob"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "$SAMPLE_JSON")
      "$PQB_BIN" list suggestions "$STAGE/sample.parquet" ${SAMPLE_BLOB:+--blob "$SAMPLE_BLOB"} \
        | "$PQB_BIN" get suggestion "$STAGE/sample.parquet" >> "$STAGE/suggestions.ndjson"
      rm -f "$STAGE/sample.parquet"
    fi
  fi
fi

NOW_MS="${PQB_NOW_MS:-$(( $(date +%s) * 1000 ))}"
printf '%s\n' "$ETAG" > "$STAGE/_etag"
printf '%s\n' "$NOW_MS" > "$STAGE/_last_processed_time"
rm -rf "$DIR" "$DIR.failed"
mv "$STAGE" "$DIR"
