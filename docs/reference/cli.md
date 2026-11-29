# CLI reference

This document contains the help content for the `pqbench` command-line program.

**Command Overview:**

* [`pqbench`↴](#pqbench)
* [`pqbench diff`↴](#pqbench-diff)
* [`pqbench lz`↴](#pqbench-lz)
* [`pqbench compression`↴](#pqbench-compression)
* [`pqbench bytemass`↴](#pqbench-bytemass)
* [`pqbench get`↴](#pqbench-get)
* [`pqbench get metastore`↴](#pqbench-get-metastore)
* [`pqbench get catalog`↴](#pqbench-get-catalog)
* [`pqbench get schema`↴](#pqbench-get-schema)
* [`pqbench get table`↴](#pqbench-get-table)
* [`pqbench get partition-version`↴](#pqbench-get-partition-version)
* [`pqbench get partition-price`↴](#pqbench-get-partition-price)
* [`pqbench get suggestion`↴](#pqbench-get-suggestion)
* [`pqbench format`↴](#pqbench-format)
* [`pqbench table-file`↴](#pqbench-table-file)
* [`pqbench download`↴](#pqbench-download)
* [`pqbench list`↴](#pqbench-list)
* [`pqbench list catalogs`↴](#pqbench-list-catalogs)
* [`pqbench list schemas`↴](#pqbench-list-schemas)
* [`pqbench list tables`↴](#pqbench-list-tables)
* [`pqbench list files`↴](#pqbench-list-files)
* [`pqbench list partitions`↴](#pqbench-list-partitions)
* [`pqbench list partition-versions`↴](#pqbench-list-partition-versions)
* [`pqbench list columns`↴](#pqbench-list-columns)
* [`pqbench list suggestions`↴](#pqbench-list-suggestions)
* [`pqbench list partition-suggestions`↴](#pqbench-list-partition-suggestions)
* [`pqbench sample`↴](#pqbench-sample)
* [`pqbench sample files`↴](#pqbench-sample-files)
* [`pqbench profile`↴](#pqbench-profile)
* [`pqbench summarize`↴](#pqbench-summarize)
* [`pqbench summarize columns`↴](#pqbench-summarize-columns)
* [`pqbench summarize partition-versions`↴](#pqbench-summarize-partition-versions)
* [`pqbench skill`↴](#pqbench-skill)
* [`pqbench setup`↴](#pqbench-setup)
* [`pqbench proxy`↴](#pqbench-proxy)

## `pqbench`

pqbench measures how Parquet files spend bytes (bytemass), how well codecs
compress them (lz, compression), what a Delta or Iceberg table's files hold
(list files), and what a decoded row sample holds (profile).
Commands compose on pipes: each writes a resource the next command reads.

```text
  get           → Metastore / Catalog / Schema / Table / PartitionPrice
                  one resource of the walk
  list          → Catalog / Schema / Table / TableFile / Column
                  a collection of the walk
  sample        → TableFile           keep a rate of them, by size
  bytemass      → Blob + Column        footer byte masses (alias for list columns)
  summarize     → ColumnMass           estimate each column's mass (summarize columns)
  skill         → markdown             bundled agent recipes (write / DDL / codec)
  format        → tables / HTML        render a stream (--html for the treemap)
  proxy         → URL                  cache and pace a catalog for many processes
```

The walk reads with two verbs: `get` reads one resource, `list` lists a
collection; `sample` and `summarize` reduce one.

Standard output is NDJSON; `pqbench format` renders it as tables.
Subcommand help is local (`pqbench get --help`).
Auth, documents, and format skills are here.

Guide: docs/reference/cli.md

**Usage:** `pqbench [OPTIONS] <COMMAND>`

```console no-run
Examples:
  pqbench table-file data.parquet | pqbench bytemass
  cat docker/e2e-lakehouse/table.ndjson | pqbench list files | pqbench bytemass
  pqbench list catalogs | pqbench list schemas | pqbench list tables
  pqbench list catalogs | pqbench list schemas | pqbench list tables \
    | pqbench get table | pqbench list files | pqbench bytemass
  pqbench list tables | pqbench get table
  pqbench lz file.bin -c zstd@3 --samples 10
  pqbench compression data.parquet --per-column
  pqbench profile data.parquet --columns 'text' --top 5
  pqbench list suggestions data.parquet | pqbench get suggestion data.parquet
  pqbench skill parquet-advisor
  pqbench list catalogs | pqbench format

Documents:
  Metastore              the endpoint's metastore record (get metastore)
  Catalog                the endpoint's catalogs (list catalogs) / one record (get catalog)
  Schema                 a catalog's schemas (list schemas) / one record (get schema)
  Table                  a schema's tables (list tables) / one record (get table)
  TableFile              one table file (list files, sample files, table-file)
  Partition              one partition of a table's snapshot (list partitions)
  PartitionPrice         a partition's storage classes and cost (get partition-price)
  PartitionVersion       a partition at one etag in the driver (list partition-versions,
                         get partition-version for its results)
  PartitionStats         a catalog's, schema's or table's partition totals (summarize partition-versions)
  Blob                   one file's storage facts (list columns)
  Column                 one file column and its byte mass (list columns)
  ColumnMass             one table column's estimated mass (summarize columns)
  ColumnProfile          one column's profile (profile | format)
  Suggestion             one storage suggestion (list suggestions / list partition-suggestions / get suggestion)
  pqbench.skill          name + description (pqbench skill with no args)
```

Features: delta / iceberg to load those logs; aws / delta-s3 / iceberg-s3
for s3://. A missing feature fails at runtime and names itself.

```console no-run
Auth (how to reach data):
  Local paths need no credentials.

  s3://  (needs --features aws / delta-s3 / iceberg-s3)
    Default AWS provider chain (process env, shared config, instance role,
    AWS_PROFILE). A table's vended lease overrides that chain for its reads;
    it is held in memory and never exported or written to a document.

    AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
    AWS_SESSION_TOKEN     STS or catalog-vended temp keys
    AWS_REGION
    AWS_ENDPOINT          S3-compatible host (also set AWS_ENDPOINT_URL)
    AWS_ALLOW_HTTP        true for http://
    AWS_VIRTUAL_HOSTED_STYLE_REQUEST   false for path-style (MinIO, rustfs)
    AWS_SKIP_SIGNATURE    true for a public bucket

  Catalog config  (PQB_ENDPOINT / PQB_TOKEN)
    endpoint + token   a Databricks workspace URL + PAT (dapi-…), or a
    Unity OSS / Iceberg REST URL. The token is a Bearer for catalog reads and
    for storage-lease vending; a PAT is not an S3 key.

    Service-principal OAuth (PQB_CLIENT_ID / PQB_CLIENT_SECRET) mints a
    bearer for each request: a command is a stateless HTTP client and keeps no
    cache. `pqbench proxy` owns caching (OAuth tokens, vended credentials,
    catalog GETs) and paces a catalog for every process in a walk (15/s under
    Unity, unpaced under Iceberg).

  Databricks-governed tables
    Each storage-reading stage resolves the table's vended lease itself — a
    direct call to the catalog, with no in-process cache — and reads under it.
    The keys stay in memory; a table the catalog will not vend for is dropped
    with the cause. Behind `pqbench proxy` the vended credentials are cached
    once for the whole walk.
    https://docs.databricks.com/api/workspace/temporarytablecredentials/generatetemporarytablecredentials

  Producer pipe
    pqbench table-file s3://bucket/table/part-0.parquet | pqbench bytemass
    (the table-file record names the blob; AWS_* in the environment or a
     vended lease supplies storage access)

Format skills (read these when the input is Parquet or a table):
  Parquet file format      https://parquet.apache.org/docs/file-format/
  Parquet thrift spec      https://github.com/apache/parquet-format
  Delta transaction log    https://github.com/delta-io/delta/blob/master/PROTOCOL.md
  Iceberg table spec       https://iceberg.apache.org/spec/
  Iceberg REST catalog     https://iceberg.apache.org/docs/latest/rest-catalog-spec/
  Unity / Databricks list  https://docs.databricks.com/api/workspace/tables/list
  AWS default credentials  https://docs.aws.amazon.com/sdkref/latest/guide/standardized-credentials.html
  pqbench command guide    docs/reference/cli.md
  pqbench table docs       docs/guides/delta.md  docs/guides/iceberg.md  docs/reference/format.md
```

###### **Subcommands:**

* `diff` — Compare compressed column bytes from Parquet files or bytemass streams
* `lz` — Codec sweep over raw file bytes (lzbench-style)
* `compression` — Codec sweep over encoded Parquet pages (NONE-compressed input only)
* `bytemass` — Per-column on-disk bytes from Parquet footers (alias for `list columns`)
* `get` — Read one resource of the walk
* `format` — Render a stream as tables, or a summarize columns stream as HTML
* `table-file` — Name storage paths as table-file records
* `download` — Copy a table file's bytes to a local path
* `list` — List a collection of the walk
* `sample` — Keep a rate of a table's files, by size
* `profile` — Per-column facts from a decoded row sample (nulls, NDV, entropy, runs)
* `summarize` — Fold a stream into totals: column masses, or partition stats
* `skill` — Print a bundled agent skill (write / DDL / compression recipes)
* `setup` — Print the walk's environment as shell exports to eval
* `proxy` — Serve a catalog through a local cache and pacer

###### **Options:**

* `--profile <NAME>` — the `~/.pqbenchrc` profile to run under [env: PQB_PROFILE]
* `--endpoint <URL>` — workspace URL; overrides the profile [env: PQB_ENDPOINT]
* `--token <TOKEN>` — bearer token; overrides the profile [env: PQB_TOKEN]
* `--client-id <ID>` — service-principal OAuth client id; mints the bearer when no token is set [env: PQB_CLIENT_ID]
* `--client-secret <SECRET>` — service-principal OAuth client secret [env: PQB_CLIENT_SECRET]
* `--table-format <FORMAT>` — catalog dialect: unity (the default) or iceberg [env: PQB_TABLE_FORMAT]



## `pqbench diff`

Compare compressed column bytes from Parquet files or bytemass streams

**Usage:** `pqbench diff [OPTIONS] <LEFT> <RIGHT>`


###### **Arguments:**

* `<LEFT>`
* `<RIGHT>`

###### **Options:**

* `--depth <DEPTH>` — Roll up dotted physical column paths to N components (positive)



## `pqbench lz`

Compress the whole file as opaque bytes. -c codec@level is repeatable;
omitting -c sweeps every wired codec (zstd, lz4, gzip, snappy). --samples
timed passes after --warmup-iterations. --mode fastest keeps the best pass;
mean averages all. The report is composable NDJSON; `pqbench format`
renders it as a table.

**Usage:** `pqbench lz [OPTIONS] <FILE>`

```console no-run
Examples:
  pqbench lz file.bin -c zstd@3 --samples 10
  pqbench lz file.bin | pqbench format

See also:
  pqbench compression --help  same sweep over Parquet pages (NONE input)
  pqbench --help
  docs/reference/cli.md
```

###### **Arguments:**

* `<FILE>` — input file

###### **Options:**

* `-c <codec@level>` — codec@level, repeatable; default: all wired codecs
* `--samples <SAMPLES>` — timed passes to collect per sweep (after warmup)

  Default value: `10`
* `--warmup-iterations <WARMUP_ITERATIONS>` — timed passes to discard before sampling (cold-start effects)

  Default value: `3`
* `--mode <MODE>` — how to reduce the samples: fastest = mean over the best pass, mean = mean over all

  Default value: `fastest`

  Possible values: `fastest`, `mean`




## `pqbench compression`

Same sweep as lz, but over each column chunk's encoded pages. The file must
be NONE-compressed; a compressed file is rejected. --per-column adds one
report row per column chunk. The report is composable NDJSON (report rows,
then per-column rows); `pqbench format` renders it as a table.

**Usage:** `pqbench compression [OPTIONS] <FILE>`

```console no-run
Examples:
  pqbench compression data.parquet
  pqbench compression data.parquet --per-column
  pqbench compression data.parquet -c zstd@3 | pqbench format

See also:
  pqbench lz --help        raw-byte sweep (any file)
  pqbench bytemass --help  on-disk bytes without a codec sweep
  pqbench --help
  docs/reference/cli.md
```

###### **Arguments:**

* `<FILE>` — input file

###### **Options:**

* `-c <codec@level>` — codec@level, repeatable; default: all wired codecs
* `--samples <SAMPLES>` — timed passes to collect per sweep (after warmup)

  Default value: `10`
* `--warmup-iterations <WARMUP_ITERATIONS>` — timed passes to discard before sampling (cold-start effects)

  Default value: `3`
* `--mode <MODE>` — how to reduce the samples: fastest = mean over the best pass, mean = mean over all

  Default value: `fastest`

  Possible values: `fastest`, `mean`

* `--per-column` — report per-column breakdown



## `pqbench bytemass`

Read Parquet footers only and report the on-disk bytes of each column, its
chunks folded over the file's row groups. Works on compressed files
(HEAD + ranged GETs on a URI).

Inputs: a stream of table-file records on standard input. `list files`
names a table's files; `table-file PATH` names one path. A glob is a shell
job on that list, not a bytemass feature. A table-file record carries the
file's blob and, when vended, its lease.

One `Blob` per file and one `Column` per column, with its byte mass nested,
as NDJSON. `pqbench format` renders the columns as a table; `pqbench summarize
columns` folds the stream into one estimate per table column, and `pqbench
format --html` draws those rows. `pqbench bytemass` is an alias for `pqbench
list columns`.

**Usage:** `pqbench bytemass [OPTIONS]`

```console no-run
Examples:
  pqbench table-file data.parquet | pqbench bytemass
  cat docker/e2e-lakehouse/table.ndjson | pqbench list files | pqbench bytemass
  cat docker/e2e-lakehouse/table.ndjson | pqbench list files | pqbench bytemass | pqbench summarize columns | pqbench format --html > report.html

See also:
  pqbench list --help               list the files this command measures
  pqbench summarize columns --help  fold the stream into per-column estimates
  pqbench format --help             draw those rows as a treemap
  pqbench --help           auth, documents, format skills
  docs/reference/cli.md
```

###### **Options:**

* `--fan-out <FAN_OUT>` — files in flight at once

  Default value: `128`
* `--local <PATH>` — read each footer from this file instead of the blob, keeping the record's name



## `pqbench get`

Read one resource of the walk, by type:

```text
  metastore  the endpoint's record (name, uid, cloud, region), one line
  catalog    one catalog's record (name, catalog_type, comment, owner)
  schema     one schema's record (name, uid, display_name, comment, uri,
             properties), from a Schema ref
  table      one table's record (format, snapshot_version, declared_columns,
             partition_columns, properties), from a Table ref
  partition-price
             one partition's price, its singleton child: the storage classes
             of its oldest, sample and newest files, and its bytes and removed
             bytes at each class's S3 list price (us-east-1), from a Partition
             record (from `list partitions`; no endpoint)
  suggestion one potential suggestion measured against its control on PATH,
             from a Suggestion ref (a local file, no endpoint)
```

The endpoint, bearer, and dialect come from PQB_ENDPOINT / PQB_TOKEN /
PQB_TABLE_FORMAT; the catalog resources need an endpoint, while `get
suggestion` measures a local file and `get partition-price` HEADs the files a
Partition record names. `get` reads the matching resource records
on standard input — one per line — so it enriches a listing: `pqbench list
catalogs | pqbench get catalog`. A JSON record names the resource: `echo
'"dbx_samples.nyctaxi"' | pqbench get schema`.

Unity REST serves /schemas/{full_name} and /tables/{full_name}; the catalog's
declared columns and properties are merged over the Delta log, which is read
with without_files() — O(1) in files — so the table read needs a readable
storage location: the ref's uri or the process environment. Under Iceberg REST
(PQB_TABLE_FORMAT=iceberg) the schema level reads loadNamespace and the table
level reads loadTable, whose metadata is inline, so no storage read runs. A
table loadTable refuses as not Iceberg compatible falls back to the Unity
record and its own log (Delta wins UniForm), as the Unity dialect reads it.

The emitted record carries no credentials. Each catalog-backed stage resolves
the table's vended lease itself — directly from the catalog, with no
in-process cache — so a table the catalog will not vend for is dropped there
with the cause, and the level exits non-zero. Behind `pqbench proxy` vended
credentials and catalog GETs are cached once for the whole walk.

The stream is NDJSON.

**Usage:** `pqbench get <COMMAND>`

```console no-run
Examples:
  pqbench get metastore
  pqbench list catalogs | pqbench get catalog
  echo '"dbx_samples.nyctaxi"' | pqbench list tables | pqbench get table
  pqbench list schemas | pqbench get schema
  pqbench list tables | pqbench get table
  cat table.ndjson | pqbench list partitions | pqbench get partition-price
  pqbench list suggestions data.parquet | pqbench get suggestion data.parquet

See also:
  pqbench list --help      the walk's collections
  pqbench bytemass --help  measure the files the walk names
  pqbench --help           auth (AWS_*, catalog token), documents, format skills
  docs/reference/cli.md  docs/guides/delta.md  docs/guides/iceberg.md
```

###### **Subcommands:**

* `metastore` — Read the endpoint's metastore record
* `catalog` — Read one catalog's record
* `schema` — Read one schema's record (`CATALOG.SCHEMA`)
* `table` — Read one table's record (`CATALOG.SCHEMA.TABLE`)
* `partition-version` — Read one version's stored results (`name`, or a partition for its newest live version)
* `partition-price` — Read each partition's storage classes and cost (Partition records on stdin)
* `suggestion` — Verify potential suggestions against one local Parquet file (Suggestion refs on stdin)



## `pqbench get metastore`

Read the endpoint's metastore record

**Usage:** `pqbench get metastore`


## `pqbench get catalog`

Read one catalog's record

**Usage:** `pqbench get catalog [OPTIONS]`


###### **Options:**

* `--fan-out <FAN_OUT>` — requests in flight at once

  Default value: `64`



## `pqbench get schema`

Read one schema's record (`CATALOG.SCHEMA`)

**Usage:** `pqbench get schema [OPTIONS]`


###### **Options:**

* `--fan-out <FAN_OUT>` — requests in flight at once

  Default value: `64`



## `pqbench get table`

Read one table's record (`CATALOG.SCHEMA.TABLE`)

**Usage:** `pqbench get table [OPTIONS]`


###### **Options:**

* `--fan-out <FAN_OUT>` — tables in flight at once (default: 8) [env: PQB_TABLE_FAN_OUT]

  Default value: `8`



## `pqbench get partition-version`

Read one version's stored results (`name`, or a partition for its newest live version)

**Usage:** `pqbench get partition-version <NAME>`


###### **Arguments:**

* `<NAME>` — a version (`catalogs/…/partitions/…/versions/{etag}`), or a partition for its newest live version



## `pqbench get partition-price`

Read each partition's price: read Partition records on standard input (from
`list partitions`) and write one PartitionPrice per partition, the partition's
singleton child (`…/partitions/{partition}/price`): the storage classes of its
oldest, sample and newest files, and its bytes and removed bytes at each
class's S3 list price (us-east-1).

Each partition costs up to three HEADs under its table's lease, nothing is read
from the files, and a HEAD does not count as Intelligent-Tiering access. S3
omits the class for STANDARD. Lifecycle moves objects by age, so one class
covers the partition and two bound a transition inside it; a class that prices
by access (INTELLIGENT_TIERING) lists each access sub-tier. A file that is not
an S3 object has no class, and a partition with none has no cost.

**Usage:** `pqbench get partition-price [OPTIONS]`


###### **Options:**

* `--fan-out <FAN_OUT>` — partitions in flight at once

  Default value: `16`



## `pqbench get suggestion`

Verify potential suggestions against one local Parquet file (Suggestion refs on stdin)

**Usage:** `pqbench get suggestion <PATH>`


###### **Arguments:**

* `<PATH>` — local Parquet file to verify against



## `pqbench format`

Read NDJSON on standard input. Tables are the default, one table per record
kind; a record the curated type cannot hold still renders from its keys, and a
`summarize columns` row renders as a column-mass table. `--html` reads that
same stream and writes the static treemap page to standard output. No other
input is supported for `--html`.

**Usage:** `pqbench format [OPTIONS]`

**Command Alias:** `fmt`

```console no-run
Examples:
  pqbench list catalogs | pqbench format
  pqbench list files | pqbench list columns | pqbench summarize columns | pqbench format
  cat docker/e2e-lakehouse/table.ndjson | pqbench list files | pqbench list columns | pqbench summarize columns | pqbench format --html > report.html

See also:
  pqbench summarize columns --help  produce the stream --html draws
  docs/reference/format.md  docs/reference/cli.md
```

###### **Options:**

* `--html` — write an HTML treemap for a summarize columns stream



## `pqbench table-file`

Name storage paths as table-file records

**Usage:** `pqbench table-file <PATHS>...`


###### **Arguments:**

* `<PATHS>` — Parquet paths or storage URIs



## `pqbench download`

Read one TableFile record on standard input (`list files` names them) and copy
its blob to --output, in pieces, so a large file costs bounded memory and the
blob is read once. `bytemass` reads such a copy with --local, and `list
suggestions` takes --blob so its records name the remote object rather than the
copy.

**Usage:** `pqbench download --output <PATH>`

```console no-run
Examples:
  pqbench table-file data.parquet | pqbench download --output copy.parquet
  pqbench list suggestions copy.parquet --blob blobs/s3/bucket%2Fdata.parquet | pqbench get suggestion copy.parquet

See also:
  pqbench table-file --help        name a path as a table-file record
  pqbench list suggestions --help  name the remote blob with --blob
```

###### **Options:**

* `--output <PATH>` — the file to write



## `pqbench list`

List a collection of the walk, by name:

```text
  catalogs    the catalogs at the endpoint, one Catalog line each
  schemas     the schemas in a catalog (Catalog refs on standard input), one
              Schema line each
  tables      the tables in a schema (Schema refs on standard input), one Table
              line each — the record `get table` enriches
  files       a table's active files (Table refs on standard input), one
              TableFile line each
  partitions  a table's partitions (Table records from `get table` on standard
              input), one Partition line each: file count, bytes, records,
              removed bytes, etag, and the oldest, newest and sample file
  columns     a file's columns and their byte masses (TableFile refs on
              standard input), one Column line each
  suggestions the storage one local Parquet file's values may not need (PATH),
              one Suggestion line each; `get suggestion PATH` measures them
  partition-suggestions
              the storage suggestions a partition's metadata alone supports
              (Partition records on standard input), one Suggestion line each
```

Unity REST serves /catalogs, /schemas, and /tables. Under
PQB_TABLE_FORMAT=iceberg the schema and table levels speak Iceberg REST
instead: the endpoint then names the catalog base ({root}/v1 or
{root}/v1/{prefix}) and they read /namespaces under it. No config probe runs.
Unity fills a table's storage location in the listing; Iceberg leaves it to
`get table`, and a table the Iceberg catalog will not serve (a Delta table:
'is not an Iceberg compatible table') falls back to the Unity record and its
own storage format, so Delta and UniForm tables walk under either dialect.

`list files` resolves a snapshot and writes its active files, one TableFile per
line, each with the table's lease — that stream is what `list columns` measures;
`bytemass` is an alias for that level. The files are the snapshot's own set, so
a file a later commit removed is absent;
nothing is collected, so a table of any size costs one log batch plus one file.
--last/--partition keep
only the files the log dates in a window (e.g. 1m, 1h, 1d, 1w, or one UTC day), so a
daily run reads the day's writes without walking what the table already held.

`list partitions` reads each table's snapshot once, without per-column
statistics, and writes one Partition per partition, sorted by name, once the
table is read. It holds one running total per partition, never the files, and
a table that fails writes nothing. Removed files (Delta tombstones a vacuum
has not deleted, Iceberg entries a snapshot deleted or superseded) are read
first, a path hash and a size each, and counted in their partition unless an
active file still holds the path. Iceberg's merge-on-read delete files are
counted in the partition they narrow, and only when the partition holds one.
A partition's name follows the table's partition column order, so the input is
`get table` output, which names the columns; a `list tables` ref is refused.

`list partition-versions [PARENT]` reads no catalog and no storage: it prints
pqbench-driver's rows, one PartitionVersion per line in name order, all of
them or those under a catalog, schema, table or partition name. `get
partition-version NAME` reads one version's stored results. Both read the
result directories of the store `PQB_DRIVER_STORE` names, which
`pqbench-driver run --store DIR` fills with its two standalone scripts.

Every level reads its parent's refs on standard input and writes one resource
per line, so the walk is a pipe:

```console no-run
  pqbench list catalogs | pqbench list schemas | pqbench list tables |
  pqbench get table | pqbench list files | pqbench list columns
```

Detection: _delta_log is Delta (wins UniForm). Iceberg is
metadata/version-hint.text, metadata/*.metadata.json, or a .metadata.json path.
Needs --features delta and/or iceberg (delta-s3 / iceberg-s3 for s3://).

The stream is NDJSON.

**Usage:** `pqbench list <COMMAND>`

**Command Alias:** `ls`

```console no-run
Examples:
  pqbench list catalogs
  pqbench list catalogs | pqbench list schemas | pqbench list tables
  echo '"dbx_samples"' | pqbench list schemas
  echo '"dbx_samples.nyctaxi"' | pqbench list tables
  cat docker/e2e-lakehouse/table.ndjson | pqbench list files | pqbench list columns
  cat docker/e2e-lakehouse/table.ndjson | pqbench list files --last 1d | pqbench list columns
  pqbench list suggestions data.parquet | pqbench get suggestion data.parquet | pqbench format
  cat table.ndjson | pqbench list partitions | pqbench list partition-suggestions
  pqbench list partition-versions | pqbench summarize partition-versions

See also:
  pqbench get --help          read one resource
  pqbench bytemass --help     alias for `list columns`
  pqbench --help           catalog auth, PQB_* config
  docs/reference/cli.md
```

###### **Subcommands:**

* `catalogs` — List the catalogs at the endpoint
* `schemas` — List the schemas in a catalog (`CATALOG`)
* `tables` — List the tables in a schema (`CATALOG.SCHEMA`)
* `files` — List a table's active files (Table refs on stdin)
* `partitions` — List a table's partitions (Table refs on stdin)
* `partition-versions` — List the driver's partition versions (`PARENT`, or all)
* `columns` — List a file's columns and their byte masses (Table-file refs on stdin)
* `suggestions` — List potential storage suggestions for one local Parquet file
* `partition-suggestions` — List storage suggestions from each partition's metadata (Partition records on stdin)



## `pqbench list catalogs`

List the catalogs at the endpoint

**Usage:** `pqbench list catalogs`


## `pqbench list schemas`

List the schemas in a catalog (`CATALOG`)

**Usage:** `pqbench list schemas [OPTIONS]`


###### **Options:**

* `--fan-out <FAN_OUT>` — catalogs in flight at once

  Default value: `64`



## `pqbench list tables`

List the tables in a schema (`CATALOG.SCHEMA`)

**Usage:** `pqbench list tables [OPTIONS]`


###### **Options:**

* `--fan-out <FAN_OUT>` — schemas in flight at once

  Default value: `64`



## `pqbench list files`

List a table's active files (Table refs on stdin)

**Usage:** `pqbench list files [OPTIONS]`


###### **Options:**

* `--fan-out <FAN_OUT>` — tables in flight at once

  Default value: `64`
* `--partition <DATE>` — read only files the log dates in one UTC day: an ISO date, YYYY-MM-DD; e.g. 2026-10-28
* `--last <WINDOW>` — read only files the log dates in the last WINDOW, ending now: e.g. 1m, 1h, 1d, 1w



## `pqbench list partitions`

List a table's partitions (Table refs on stdin)

**Usage:** `pqbench list partitions [OPTIONS]`


###### **Options:**

* `--fan-out <FAN_OUT>` — tables in flight at once

  Default value: `4`



## `pqbench list partition-versions`

List the driver's partition versions (`PARENT`, or all)

**Usage:** `pqbench list partition-versions [PARENT]`


###### **Arguments:**

* `<PARENT>` — only the versions under this catalog, schema, table or partition (`catalogs/…`); every version without it



## `pqbench list columns`

List a file's columns and their byte masses (Table-file refs on stdin)

**Usage:** `pqbench list columns [OPTIONS]`


###### **Options:**

* `--fan-out <FAN_OUT>` — files in flight at once

  Default value: `128`
* `--local <PATH>` — read each footer from this file instead of the blob, keeping the record's name



## `pqbench list suggestions`

List potential storage suggestions for one local Parquet file

**Usage:** `pqbench list suggestions [OPTIONS] <PATH>`


###### **Arguments:**

* `<PATH>` — local Parquet file to lint

###### **Options:**

* `--blob <BLOB>` — blob name the emitted suggestions carry instead of the local path



## `pqbench list partition-suggestions`

List storage suggestions from each partition's metadata (Partition records on stdin)

**Usage:** `pqbench list partition-suggestions`


## `pqbench sample`

Keep a sample of a table's files: read table-file records on standard input and
write the kept ones, each with `sample_rate` set to the probability it was kept
with.

A file is kept with probability rate x size / 256 MiB, capped at one, drawn
from a hash of its name, so the same record always makes the same decision. A
256 MiB file is kept at --rate (1/100 keeps about one in a hundred), a 1 GiB
file four times as often while below the cap, and --rate 1 keeps every file
that has a size. The probability sets the record's weight, its inverse: a sum
over kept records divides each term by `sample_rate`. A record that already
carries a `sample_rate` composes with the smaller of the two probabilities,
because both threshold the same hash.

No storage object is read: `list files` already carries the log's sizes, so the
stage streams and never holds the table. A record with no positive size is an
error, not a silent drop. The coverage line (files and bytes kept) prints on
standard error.

**Usage:** `pqbench sample <COMMAND>`

```console no-run
Examples:
  cat table.ndjson | pqbench list files | pqbench sample files --rate 1/100 | pqbench bytemass
  cat table.ndjson | pqbench list files | pqbench sample files --rate 1/10 | pqbench bytemass

See also:
  pqbench list files --help  the stream this command samples
  pqbench bytemass --help    measure the kept files
  pqbench --help             catalog auth, PQB_* config
  docs/reference/cli.md
```

###### **Subcommands:**

* `files` — Keep a rate of a table's files, by size



## `pqbench sample files`

Keep a rate of a table's files, by size

**Usage:** `pqbench sample files [OPTIONS]`


###### **Options:**

* `--rate <RATE>` — keep probability at 256 MiB; 1 keeps every file

  Default value: `1/100`



## `pqbench profile`

Read up to --rows leading rows and decode every value, then report one
column's nulls, distinct values, entropy, top values, min/max, string
lengths, runs, and monotonicity. Unlike bytemass (footer only), this
decodes data and reads row values; integer and number columns compare
numerically.

--columns GLOB is repeatable and matches whole column names; the default
keeps every column, and a glob matching nothing is an error. --rows is
`all` or `first:N` (default first:8192). --top bounds top_values per
column (default 8).

One record per column, as NDJSON.

**Usage:** `pqbench profile [OPTIONS] [INPUTS]...`

```console no-run
Examples:
  pqbench profile data.parquet
  pqbench profile data.parquet --columns 'text' --top 5
  pqbench profile data.parquet --rows all | pqbench format

See also:
  pqbench bytemass --help  footer byte masses without decoding rows
  pqbench compression --help  codec sweep over encoded pages
  pqbench --help
  docs/reference/profile.md  docs/reference/cli.md
```

###### **Arguments:**

* `<INPUTS>` — parquet paths to sample

###### **Options:**

* `--columns <GLOB>` — column name glob, repeatable; default: every column
* `--rows <METHOD>` — how many leading rows to read: `all` or `first:N`

  Default value: `first:8192`
* `--top <TOP>` — number of top values per column

  Default value: `8`



## `pqbench summarize`

Read a `list columns` stream and write one `ColumnMass` row per table column: the
weighted bytes, values, and bytes per value over the files that measured it,
the distinct file count and storage classes, and the monthly S3 storage cost
(one candidate per class, and one per access sub-tier for Intelligent-Tiering).

Each additive field is divided by the record's `sample_rate`, so a
`sample files` stream estimates the table, not the sample. A row has no name:
it is a command document, not a resource. `pqbench format --html` draws the
rows as a static HTML treemap.

`summarize partition-versions` reads PartitionVersion records (`list
partition-versions`) and writes one PartitionStats per catalog, schema and
table, in name order, once the input ends: partitions, files, bytes, removed
bytes, the summed cost bounds of the priced partitions, the newest file time,
and the partitions whose `process-partition.sh` finished at their etag. It
holds one total per catalog, schema and table, never the versions.

**Usage:** `pqbench summarize <COMMAND>`

```console no-run
Examples:
  pqbench table-file data.parquet | pqbench list columns | pqbench summarize columns
  cat docker/e2e-lakehouse/table.ndjson | pqbench list files | pqbench list columns | pqbench summarize columns
  pqbench list files | pqbench list columns | pqbench summarize columns | pqbench format --html > report.html
  pqbench list partition-versions | pqbench summarize partition-versions

See also:
  pqbench list columns --help     produce the stream this command reduces
  pqbench format --help           draw them as a treemap
  docs/reference/cli.md
```

###### **Subcommands:**

* `columns` — Estimate each table column's mass from a bytemass stream
* `partition-versions` — Total the partition versions per catalog, schema and table



## `pqbench summarize columns`

Estimate each table column's mass from a bytemass stream

**Usage:** `pqbench summarize columns [INPUT]`


###### **Arguments:**

* `<INPUT>` — bytemass NDJSON stream, or `-` for standard input



## `pqbench summarize partition-versions`

Total the partition versions per catalog, schema and table

**Usage:** `pqbench summarize partition-versions`


## `pqbench skill`

Print an agent skill that is compiled into this binary: this is a
document, like `--help`.

```console no-run
  pqbench skill                       list skills as pqbench.skill lines
  pqbench skill parquet-advisor       the advisor workflow
  pqbench skill parquet-advisor recipes
                                      write-path, table DDL, codec levels
```

The advisor turns bytemass / profile facts into recipes
(ingest settings, Iceberg/Delta/Spark/DuckDB DDL, compression level
with pros and cons). It does not measure files.

**Usage:** `pqbench skill [NAMES]...`

```console no-run
Examples:
  pqbench skill
  pqbench skill parquet-advisor
  pqbench list catalogs | pqbench format
  pqbench skill parquet-advisor recipes
  pqbench table-file data.parquet | pqbench bytemass
  pqbench profile data.parquet --rows first:8192

See also:
  pqbench profile --help     cheap column facts
  pqbench --help             documents
  docs/reference/skill.md  docs/reference/cli.md
```

###### **Arguments:**

* `<NAMES>` — skill name, or `name document` (`parquet-advisor recipes`)



## `pqbench setup`

Print the environment the metadata walk needs, as shell `export` lines, for
the caller to evaluate:

```text
  eval "$(pqbench setup)"
```

The endpoint and token resolve the way the Databricks SDKs do: the flag, then
PQB_ENDPOINT / PQB_TOKEN, then DATABRICKS_HOST / DATABRICKS_TOKEN. A workspace
with a service principal's client id and secret and no token exports a bearer
minted for this run; the secret itself is never printed, so a later command
reads the credentials from the configuration and mints its own bearer. A notebook
kernel's dbutils context is not visible to a subprocess, so a notebook sets
DATABRICKS_* from it first. AWS_REGION comes from the flag or AWS_REGION (a
vended lease carries no region); AWS_EC2_METADATA_DISABLED=true keeps the AWS
SDK from probing EC2 metadata, which hangs where that endpoint is blackholed.

```text
  endpoint  --endpoint | PQB_ENDPOINT | DATABRICKS_HOST
  token     --token    | PQB_TOKEN    | DATABRICKS_TOKEN
  client    --client-id / --client-secret | PQB_CLIENT_ID / PQB_CLIENT_SECRET
  format    --table-format | PQB_TABLE_FORMAT (unity default)
  region    --region   | AWS_REGION
```

With --check, setup prints no exports: it reports the resolved configuration,
the credential (minting a service principal's token), and the endpoint's answer
to the walk's first listing level, one line each, and exits non-zero when any
check failed.

**Usage:** `pqbench setup [OPTIONS]`

```console no-run
Examples:
  eval "$(pqbench setup --endpoint https://… --token dapi-… --region us-east-1)"
  DATABRICKS_HOST=https://… DATABRICKS_TOKEN=dapi-… eval "$(pqbench setup)"
  pqbench setup --check
  pqbench setup --table-format iceberg --region us-west-2

See also:
  pqbench get --help          read a listed table's record
  pqbench --help              auth, PQB_* config
  docs/reference/cli.md
```

###### **Options:**

* `--region <REGION>` — bucket region [env: AWS_REGION]
* `--check` — check the configuration, the credentials, and the endpoint instead of printing exports



## `pqbench proxy`

Serve the configured endpoint through a local HTTP cache and pacer, and print
the proxy's URL as one line on standard output:

```console no-run
  pqbench proxy                          # 127.0.0.1:port, cached, 15/s under unity
  pqbench proxy --bind 127.0.0.1:8181    # a fixed address
  pqbench proxy --rps 0                  # caching only, no pacing
```

A `pqbench` command is a stateless HTTP client; this proxy is the only cache
and pacer. Point the processes that share the catalog at its URL:

```console no-run
  PQB_ENDPOINT="$(pqbench proxy)" pqbench-driver run --store DIR
```

The proxy holds the one 200 answer for OAuth tokens (POST /oidc/v1/token),
vended credentials, and read-only catalog GETs, keyed by method, path, the
Authorization header, and the body, so one caller's bearer never answers
another's request. Concurrent misses for one key coalesce onto one upstream
call. Cached entries are refreshed before the lifetime the upstream reported.
A credential-vending route also holds an ambient 400/403/404/501 — a catalog
that does not vend — for a cached GET's TTL, so a walk does not re-ask per
file; a 401 or a 5xx is never cached.

Updates pass through one pacer: --rps requests a second (default 15 under
unity, unpaced under iceberg), and a 429 holds the next slot for its
Retry-After (1s when it names none, at most 60s). Nothing is written to disk.

The process runs single-threaded until SIGINT or SIGTERM.

**Usage:** `pqbench proxy [OPTIONS]`

```console no-run
Examples:
  pqbench proxy --endpoint https://… --token dapi-…
  PQB_ENDPOINT="$(pqbench proxy --rps 30)" pqbench list catalogs
  pqbench proxy --table-format iceberg --endpoint https://…/v1
  pqbench proxy --ttl 0                  # cache tokens and credentials only

See also:
  pqbench setup --help        the endpoint and token the proxy forwards to
  pqbench --help              auth, PQB_* config
  docs/reference/configuration.md  docs/reference/authentication.md
```

###### **Options:**

* `--bind <ADDR>` — Local address to listen on (port 0 chooses an ephemeral port)

  Default value: `127.0.0.1:0`
* `--rps <RPS>` — Upstream catalog requests per second; 0 is unpaced (default: 15 under unity, unpaced under iceberg) [env: PQB_PROXY_RPS]
* `--ttl <SECS>` — Cache TTL in seconds for read-only catalog GET responses; 0 disables GET caching while keeping OAuth and credential caches active

  Default value: `60`



<hr/>

<small><i>
    This document was generated automatically by
    <a href="https://crates.io/crates/clap-markdown"><code>clap-markdown</code></a>.
</i></small>
