# Performance

How to measure the metadata walk — the process-partitioned structure where the
shell is the scheduler and each command resolves one level. This page is the
recipe; the numbers belong in the pull request (see the Perf box in the
template).

## The structure

Each command resolves one level and streams its children to the next stage:

```console no-run
$ pqb ls catalogs \
    | pqb ls schemas \
    | pqb ls tables \
    | pqb get table \
    | pqb ls files \
    | pqb list columns \
    | pqb summarize columns \
    | pqb format --html > page.html
```

The walk narrows to a catalog whose tables are externally readable. A ref the
catalog will not vend for — a `system` catalog table, a view, a table on managed
default storage — is dropped at the storage-reading stage with the cause, and
that level exits non-zero; `scripts/dbx-walk.sh` filters the listing to
`pqbench_ext` and skips `information_schema` for exactly this reason. Measure a
catalog with many tables, not one big table — the design target is "jobs are
limited not by big tables, but by the number of tables in a catalog".

Each stage caches the leases it resolves, and one `pqbench proxy` in front of
the endpoint paces them together at 15/s (`--rps`), so a wide fan-out queues
instead of tripping the endpoint's rate limit; a stage never asks the catalog
for the same table twice, and the proxy never forwards the same request twice.

## Point it at a target

`pqb setup` prints the walk's environment for the shell to evaluate
(`PQB_ENDPOINT` / `PQB_TOKEN`, and `AWS_REGION` for external storage):

```console no-run
$ eval "$(pqb setup --endpoint <url> --token <token> --region us-east-2)"
```

`make dbx-walk` drives the live Databricks workspace and its external
fixture: `pqbench_ext`, whose external Delta tables on customer S3 are the
synthetic `events`/`sales`/`reference` plus real sample data copied server-side
from `dbx_samples` (`scripts/dbx-ext/`). `scripts/dbx-walk.sh` runs the whole
walk through Unity Catalog and again through Iceberg REST, prints each level's
record count, checks that both summaries agree, and ends with the treemap page
(the `dbx-walk` CI job); `make dbx-e2e`
runs the live correctness e2e from Python (`scripts/dbx_e2e.py`), and
`make lakehouse` drives the compose stand for the file-level commands.

The walk's catalog levels span the whole Unity Catalog; the table levels
descend the one catalog this principal may read outside compute
(`PQB_WALK_CATALOG`, default `pqbench_ext`). Unity refuses
`EXTERNAL USE SCHEMA` on the sample and managed-default catalogs, and a live run
shares the endpoint and is rate-limited, so the walk reads through one
`pqbench proxy` paced at 15/s and the script retries the walk on a transient
failure.

## Run perf

`scripts/dbx-walk.sh` runs both dialects and prints each level's record count;
it profiles nothing, and `make dbx-walk` builds it debug. To measure, build an
optimized binary and put the walk under `perf` by hand — `perf stat` for the
cost of a run, `perf record` for the hot symbols. Use the events the issue
names — `task-clock` and `context-switches` are not valid event names in this
perf build:

```console no-run
$ cargo build --release -p pqbench-cli --features delta-s3,iceberg-s3
$ export PQB=target/release/pqbench
$ perf stat -e cycles,instructions,duration_time -r 3 scripts/dbx-walk.sh
$ perf record -g -o /tmp/perf.data -- scripts/dbx-walk.sh
$ perf report --stdio -i /tmp/perf.data --no-children | head
```

`-r 3` repeats the run and reports the spread. Profile the cold and the warm
path (the first run pays a fresh TLS handshake). For a remote read, record wall
time and bytes read as well.

## Read it

- Compare `cycles` and `instructions` across the levels. A level that costs far
  more than one HTTPS round trip plus process startup is the one to look at.
- Expect the walk to be **startup-bound, not data-bound**. One process per
  table multiplies the fixed startup — dynamic linking plus the shared HTTP
  client's certificate-bundle decode — by the number of tables. That is the
  price of process partitioning, and the numbers should show it.
- Flag obvious latency (retries, serial round trips beyond one per command,
  whole-object reads) and fix the obvious cause. No micro-optimization.

## Lease cache, proxy, and pacing

Every process resolves the leases it reads under and keeps them for the
command: a stage asks the catalog once per table, not once per file, and
refreshes a lease five minutes before its expiry. The cache is bounded and
remembers a failure briefly, so one broken table's thousand files cost one
call rather than a thousand. It is process-local by design: a stage owns what
it asks for, which keeps every stage a plain process that can be run, timed,
and profiled on its own.

What a single process cannot do is share. Catalog requests are paced by
`pqbench proxy` (`--rps`, 15/s by default under Unity, the catalog's
per-endpoint ceiling), which every process the run starts points
`PQB_ENDPOINT` at: one cache, one pacer, one strict interval, so a wide
`--fan-out` queues instead of answering `429`, and a `429` that arrives holds
the slot for its `Retry-After`. The proxy is also the cross-process cache — a
second process's read of the same catalog page costs no upstream call — and it
is opt-in: without it each command is a plain HTTP client. A `catalogs/local/…`
read never vends and never asks the catalog.

Measure the walk on your own catalog: the lease cache turns a per-file question
into a per-table one, and the proxy turns a burst into a rate the endpoint
allows.
