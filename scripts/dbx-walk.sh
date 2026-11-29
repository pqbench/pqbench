#!/usr/bin/env bash
#
# Walk the metadata walk against the live endpoint, in both catalog dialects.
#
# The walk is the issue-#58 pipeline, one process per level:
#
#   list catalogs | list schemas | list tables | get table | list files
#     | list columns | format
#
# The catalog levels fan out — one Unity Catalog request per record — and
# Databricks rate-limits REST calls. A level does not pace itself: `pqbench` is
# a plain HTTP client, and pacing and caching belong to `pqbench proxy` — one
# pacer and one cache for every stage of the walk (15/s by default, the
# catalog's per-endpoint ceiling). Each storage level resolves the vended lease
# it reads under, and the proxy caches it for the next one. The last stage
# renders the measured columns as a table; a second pass draws one file's
# `bytemass` stream as the treemap page.
#
# The walk runs twice. The Unity pass spans the whole Unity Catalog and
# descends the one catalog this principal may read outside compute
# (PQB_WALK_CATALOG, default `pqbench_ext`, the external fixture — see
# scripts/dbx-ext/ and experiments/exp33_databricks_credential_vending.md).
# Unity refuses `EXTERNAL USE SCHEMA` on the sample and managed-default
# catalogs (`samples` is owned by `System user`; `dbx_samples` tables are
# `TABLE_DB_STORAGE`), so the walk narrows to the readable catalog before the
# table levels and drops `information_schema` (it lists internal views).
# The Iceberg pass reads that catalog's namespaces and tables through Iceberg
# REST (`{unity endpoint}/iceberg-rest/v1/catalogs/{catalog}`); a table the
# catalog declines as not Iceberg compatible is read through its own format, so
# the same Delta tables walk under either dialect. Both passes must emit the
# same measured columns, and `main` compares the two sorted streams and fails
# when they differ.
#
# A live run shares the endpoint and can hit a transient transport error, so
# `retry` runs a pass again before it fails.
#
# One pass, with `tee` after each level, so every level's record count is
# visible (the "jobs are limited by the number of tables" claim). Profile it
# with `perf` by hand — `docs/guides/performance.md` has the recipe.
#
# Auth: either PQB_ENDPOINT (the Unity REST root) / PQB_TOKEN, or DBX_HOST plus
# a bearer source — the GitHub Actions OIDC token (`id-token: write`; set
# DATABRICKS_CLIENT_ID and DATABRICKS_ACCOUNT_ID, and the service principal
# needs a GitHub federation policy), or the e2e service principal's client
# secret (DBX_SAMPLES_SP_CLIENT_ID / DBX_SAMPLES_SP_CLIENT_SECRET). Run by the
# `dbx-walk` CI job; the same script runs locally.
#
# Usage:
#
#   scripts/dbx-walk.sh
#   PQB_WALK_DIALECT=iceberg scripts/dbx-walk.sh
#
# The table stages keep a small fan-out: a run that puts `pqbench proxy` in
# front of the endpoint queues behind its one pacer, so more refs in flight
# only wait.
#
# Tunables (environment): PQB, PQB_WALK_RETRIES, PQB_WALK_CATALOG,
# PQB_WALK_DIALECT, PQB_WALK_FAN_OUT, PQB_WALK_PAGE, PQB_WALK_ICEBERG_PAGE,
# PQB_ENDPOINT, PQB_TOKEN, AWS_REGION.

set -euo pipefail

PQB="${PQB:-target/debug/pqbench}"
RETRIES="${PQB_WALK_RETRIES:-3}"
CATALOG="${PQB_WALK_CATALOG:-pqbench_ext}"
DIALECT="${PQB_WALK_DIALECT:-both}"
FAN_OUT="${PQB_WALK_FAN_OUT:-8}"
REGION="${AWS_REGION:-us-east-2}"

WORK="$(mktemp -d)"
PROXY_PID=""

# Stop the proxy and drop the working tree.
cleanup() {
    if [ -n "$PROXY_PID" ]; then
        kill "$PROXY_PID" 2>/dev/null || true
        wait "$PROXY_PID" 2>/dev/null || true
    fi
    rm -rf "$WORK"
}
trap cleanup EXIT

# Keep only the table-refs of the catalog the principal may read outside
# compute. The levels above still listed the whole Unity Catalog; this narrows
# the descent so the table stages do not ask for the rest.
keep_readable_catalog() {
    jq -c --arg catalog "$CATALOG" \
        'select((.name | startswith("catalogs/\($catalog)/")) and (.name | contains("/tables/")) and (.name | contains("/information_schema/") | not))'
}

# Print each level's record count and keep the page when asked.
report() {
    local dir="$1" levels="$2" dest="$3" name
    [ -s "$dir/tables.txt" ] || {
        echo "the walk wrote no column table" >&2
        return 1
    }
    grep -q '^<!DOCTYPE html>' "$dir/page.html" || {
        echo "the walk wrote no HTML page" >&2
        return 1
    }
    for name in $levels; do
        printf '  %-12s %8s records\n' "$name" "$(wc -l <"$dir/$name")"
    done
    printf '  %-12s %8s bytes\n' page "$(wc -c <"$dir/page.html")"
    if [ -n "$dest" ]; then
        cp "$dir/page.html" "$dest"
        echo "page: $dest"
    fi
}

# The Unity pass, as `docs/guides/performance.md` writes it: one pipeline, every
# level streaming refs to the next, `tee`d so each level's records can be
# counted.
walk_unity() {
    local dir="$WORK/unity" status
    mkdir -p "$dir"
    "$PQB" list catalogs | tee "$dir/catalogs" |
        "$PQB" list schemas | tee "$dir/schemas" |
        "$PQB" list tables | tee "$dir/refs" |
        keep_readable_catalog | tee "$dir/readable" |
        "$PQB" get table --fan-out "$FAN_OUT" | tee "$dir/tables" |
        "$PQB" list files | tee "$dir/files" |
        "$PQB" list columns | tee "$dir/columns" |
        "$PQB" format >"$dir/tables.txt"
    # `walk_unity` runs in a condition, where the shell ignores `set -e`;
    # return the walk's status so the retry in `main` sees a failed walk.
    status=$?
    [ "$status" -eq 0 ] || return "$status"
    head -n 1 "$dir/files" |
        "$PQB" list columns |
        "$PQB" format --html >"$dir/page.html"
    status=$?
    [ "$status" -eq 0 ] || return "$status"
    report "$dir" "catalogs schemas refs readable tables files columns" "${PQB_WALK_PAGE:-}"
}

# The Iceberg pass: the same catalog through Iceberg REST. The catalog levels
# read `{unity root}/iceberg-rest/v1/catalogs/{catalog}`; the table levels read
# the same files as the Unity pass, because a table the catalog declines as not
# Iceberg compatible falls back to its own format.
walk_iceberg() {
    local dir="$WORK/iceberg" status
    local iceberg=(--table-format iceberg --endpoint "$ICEBERG_ENDPOINT")
    mkdir -p "$dir"
    printf '{"name":"catalogs/%s"}\n' "$CATALOG" | tee "$dir/catalog" |
        "$PQB" list schemas "${iceberg[@]}" | tee "$dir/schemas" |
        "$PQB" list tables "${iceberg[@]}" | tee "$dir/refs" |
        "$PQB" get table "${iceberg[@]}" --fan-out "$FAN_OUT" | tee "$dir/tables" |
        "$PQB" list files "${iceberg[@]}" | tee "$dir/files" |
        "$PQB" list columns "${iceberg[@]}" | tee "$dir/columns" |
        "$PQB" format >"$dir/tables.txt"
    status=$?
    [ "$status" -eq 0 ] || return "$status"
    head -n 1 "$dir/files" |
        "$PQB" list columns "${iceberg[@]}" |
        "$PQB" format --html >"$dir/page.html"
    status=$?
    [ "$status" -eq 0 ] || return "$status"
    report "$dir" "catalog schemas refs tables files columns" "${PQB_WALK_ICEBERG_PAGE:-}"
}

# Sort a pass's measured columns by name, keeping the name and the mass.
sort_columns() {
    local dir="$1"
    jq -S -c 'select(.name | contains("/columns/")) | {name, mass}' "$dir/columns" |
        LC_ALL=C sort >"$dir/sorted"
}

# One pass again on a transient failure.
retry() {
    local walk="$1" attempt=1
    until "$walk"; do
        if [ "$attempt" -ge "$RETRIES" ]; then
            echo "$walk failed after $attempt attempt(s)" >&2
            return 1
        fi
        attempt=$((attempt + 1))
        echo "retrying $walk (attempt $attempt)" >&2
    done
}

require() {
    [ -n "${!1:-}" ] || {
        echo "$1 is not set" >&2
        exit 1
    }
}

# Mint the walk's bearer. On GitHub Actions with `id-token: write` and the
# service principal's application ID (DATABRICKS_CLIENT_ID) and the OIDC
# audience (DATABRICKS_ACCOUNT_ID), exchange the runner's OIDC token for a
# Databricks OAuth token (workload identity federation — no stored secret; the
# SP needs a GitHub federation policy). Fall back to the service principal's
# client secret otherwise, then report.
mint_token() {
    if [ -n "${ACTIONS_ID_TOKEN_REQUEST_URL:-}" ] &&
        [ -n "${DATABRICKS_CLIENT_ID:-}" ] &&
        [ -n "${DATABRICKS_ACCOUNT_ID:-}" ]; then
        local id_token token
        id_token="$(curl -fsS \
            -H "Authorization: bearer ${ACTIONS_ID_TOKEN_REQUEST_TOKEN:?}" \
            "${ACTIONS_ID_TOKEN_REQUEST_URL}&audience=${DATABRICKS_ACCOUNT_ID}" |
            jq -r .value)" || id_token=""
        if [ -n "$id_token" ]; then
            token="$(curl -fsS -X POST "$DBX_HOST/oidc/v1/token" \
                --data-urlencode "client_id=$DATABRICKS_CLIENT_ID" \
                --data-urlencode "subject_token=$id_token" \
                --data-urlencode "subject_token_type=urn:ietf:params:oauth:token-type:jwt" \
                --data-urlencode "grant_type=urn:ietf:params:oauth:grant-type:token-exchange" \
                --data-urlencode 'scope=all-apis' |
                jq -r .access_token)" || token=""
            if [ -n "$token" ] && [ "$token" != "null" ]; then
                printf '%s\n' "$token"
                return
            fi
            echo "the OIDC token exchange failed; falling back to the client secret" >&2
        else
            echo "the OIDC token request failed; falling back to the client secret" >&2
        fi
    fi
    require DBX_SAMPLES_SP_CLIENT_ID
    require DBX_SAMPLES_SP_CLIENT_SECRET
    curl -fsS -u "$DBX_SAMPLES_SP_CLIENT_ID:$DBX_SAMPLES_SP_CLIENT_SECRET" \
        -X POST "$DBX_HOST/oidc/v1/token" \
        --data 'grant_type=client_credentials&scope=all-apis' |
        jq -r .access_token
}

main() {
    case "$DIALECT" in
        unity | iceberg | both) ;;
        *)
            echo "PQB_WALK_DIALECT expects unity, iceberg, or both, got $DIALECT" >&2
            return 2
            ;;
    esac
    if [ -n "${PQB_ENDPOINT:-}" ] && [ -n "${PQB_TOKEN:-}" ]; then
        :
    else
        require DBX_HOST
        PQB_ENDPOINT="$DBX_HOST/api/2.1/unity-catalog"
        PQB_TOKEN="$(mint_token)"
    fi
    export PQB_ENDPOINT PQB_TOKEN AWS_REGION="$REGION" PQB_TABLE_FORMAT=unity
    unset PQB_PROFILE PQB_CONFIG_FILE
    exec 3< <("$PQB" proxy --endpoint "$PQB_ENDPOINT")
    PROXY_PID=$!
    IFS= read -r PQB_ENDPOINT <&3
    exec 3<&-
    [ -n "$PQB_ENDPOINT" ] || {
        echo "pqbench proxy printed no endpoint" >&2
        return 1
    }
    export PQB_ENDPOINT
    ICEBERG_ENDPOINT="${PQB_ENDPOINT%/}/iceberg-rest/v1/catalogs/$CATALOG"

    case "$DIALECT" in
        unity) retry walk_unity ;;
        iceberg) retry walk_iceberg ;;
        both)
            retry walk_unity
            retry walk_iceberg
            sort_columns "$WORK/unity"
            sort_columns "$WORK/iceberg"
            if ! cmp -s "$WORK/unity/sorted" "$WORK/iceberg/sorted"; then
                echo "the two dialects disagree on the measured columns" >&2
                return 1
            fi
            printf 'both dialects agree: %s columns\n' "$(wc -l <"$WORK/unity/sorted")"
            ;;
    esac
}

main "$@"
