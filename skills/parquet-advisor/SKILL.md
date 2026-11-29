---
name: parquet-advisor
description: >-
  Turns pqbench facts into write-path, table DDL, and compression-level
  recipes (with pros and cons). Use after bytemass or a measured suggestion when suggesting
  Parquet layout, sort keys, Iceberg/Delta DDL, ingest settings, codecs, or
  bytes-per-value improvements.
---

# Parquet advisor

Facts come from the CLI. This skill proposes recipes from them. Load the full
text anytime with:

```console run json
$ pqb skill
{"kind":"pqbench.skill","version":1,"name":"parquet-advisor","description":"Turns pqbench facts into write-path, table DDL, and compression-level recipes","documents":["parquet-advisor","recipes"]}
```

```console run
$ pqb skill parquet-advisor | head -1
---
$ pqb skill parquet-advisor recipes | head -1
# Recipes: write path, DDL, compression levels
```

## Tools (what exists)

| Layer | Command | Returns | Cost |
| --- | --- | --- | --- |
| L0 footer | `pqb table-file FILE | pqb bytemass` | per column: compressed/uncompressed bytes, codec, data encoding, dictionary bytes, value count, null fraction, first/last value, bytes per value, bytes per row, compression ratio | cheap (footer only) |
| Table files | `cat TABLE.ndjson \| pqb ls files` | the table's active files (path, blob, size) | cheap (log only) |
| L1 suggestions | `pqb list suggestions FILE \| pqb get suggestion FILE` | per column: rule, message, remedy, verified, savings_bytes — a potential rewrite, then its controlled estimate (a dictionary, a Delta encoding, zstd, a narrower type) on one representative row group | decode |

Not in the CLI (do not invent measurements): ALP encoding, page/min/max
overlap, JSON-explode rewrites, pairwise/locality measures, and pattern
detection beyond the UUID and timestamp rules (`json`, …).

Keep these separate: **fact** (measured) → **hypothesis** → **recipe** (only
once the change is measured in the target writer, or clearly labeled
unverified).

## Workflow

1. **Where are the bytes?** `pqb table-file FILE | pqb bytemass`. Rank columns by
   `compressed_bytes`. Do not tune a 0.2% column before the 70% column.
2. **Measured suggestions.** `pqb list suggestions data.parquet | pqb get
   suggestion data.parquet` detects rewrites on that sample (binary
   UUIDs, dictionary off) and measures each against a control written by the
   same writer at the same codec and level; `verified` says whether the
   control confirms, and only then is `savings_bytes` present.
3. **Hypotheses** from the facts (see the table below).
4. **Recipes** from the hypotheses: write/ingest settings, table DDL,
   compression level. See [recipes.md](recipes.md) (`pqb skill
   parquet-advisor recipes`).

Bound the search: at most four sort columns.

## Fact → hypothesis → recipe

Prioritize `optimization_value ~= byte_mass * expected_improvement`.

| Finding | Hypothesis | Change to try |
| --- | --- | --- |
| `get suggestion` `rule=uuid-text` verified | 36-byte UUID text | binary 16 / UUID logical type at ingest; the estimate is measured |
| `get suggestion` `rule=dictionary-unique` verified | a dictionary page on nearly-unique values | disable the dictionary for that column; the suggestion's `remedy` names the setting for the file's `writer` (Photon forwarding is unverified); the estimate is measured |
| `dictionary: false` on a low-cardinality column in bytemass | dictionary was off at write | enable the dictionary |
| two numeric filter columns | Z-order / Hilbert | Z-order / Hilbert sort keys |
| `compression_ratio` near 1 in bytemass | codec or representation is ineffective | cast, dict, or `zstd@3` |
| payload dominates byte mass | do not sort by a tiny enum first | sort keys that prefix the heavy column's locality |

## Recipe output (required shape)

Write recipes — not a codec name alone.

```markdown
## Recipe: <short name>
- Aim: storage | skipping | both
- Evidence: <command + metric + value> (source: footer | sample N)
- Write / ingest: <writer props or job change>
- Table DDL: <Iceberg/Delta/Spark/DuckDB statement or "no DDL change">
- Compression: <codec@level> — why this level (pros / cons)
- Risk: <reader compatibility, CPU, worse skip, …>
- Unverified: <what was not measured>
```

Label a recipe **unverified** until the target writer confirms the change on
production-shaped data.

## Compression levels (short)

Default: `zstd@3`. Then compare `zstd@1`, `zstd@7`, `snappy` if write CPU
matters. Full pros/cons: `pqb skill parquet-advisor recipes`.

| Choice | Use when | Cost |
| --- | --- | --- |
| `zstd@1` | ingest is CPU-bound, ratio still needed | worse ratio than 3 |
| `zstd@3` | default lake write | small extra CPU vs 1 |
| `zstd@7`–`@9` | cold/archive, write budget allows | slower writes, more RAM |
| `zstd@15+` | rarely | diminishing BPV, high CPU |
| `snappy` / `lz4` | latency-sensitive ingest | weaker ratio |
| `gzip` | old readers | slow write/read |
| `uncompressed` | values already compressed (zstd JSON, images) | no gain, more IO |

Do not raise the zstd level to "fix" a UUID-as-string or unsorted
payload. Fix representation and order first; then pick a level.

## What not to do

- Recommend a layout from a single number.
- Pairwise-scan every column (`O(columns²)`); the CLI has no pairwise measurement.
- Treat sample facts as file-wide without saying `source: sample`.
- Promise production bytes-per-value from an 8k-row sample. The sample ranks
  ideas; the production write confirms them.
