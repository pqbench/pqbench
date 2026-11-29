#!/usr/bin/env python3
"""Live Databricks metastore e2e, as Python tests.

    python scripts/dbx_e2e.py
    PQB=target/debug/pqbench python scripts/dbx_e2e.py
    python scripts/dbx_e2e.py -k schema_get

Each test runs ``pqbench`` against the live workspace and checks the NDJSON it
emits; plumbum composes the multi-stage pipes, so every level of a walk starts
before the previous one finishes. The test cases run concurrently, as
`cargo test` ran the Rust suite. The suite is the live half of
``scripts/dbx-walk.sh``: `get metastore`, the catalog levels through both
dialects, the external S3 fixture, lease-backed table reads, and the walk from
`list tables` to a treemap page. The whole metastore walk itself lives in
``scripts/walk_metastore.py`` and is run from here.

The workspace URL comes from ``DBX_HOST`` (a repository secret in CI); the
service principal's credentials come from ``DBX_SAMPLES_SP_CLIENT_ID`` /
``DBX_SAMPLES_SP_CLIENT_SECRET``, or a ready ``DBX_TOKEN`` is used instead.
Without ``DBX_HOST`` or credentials every test skips, so a leg without secrets
stays green.

With ``DBX_HOST`` set, ``main`` starts one ``pqbench proxy`` in front of the
Unity Catalog root and every Unity and Iceberg REST test reads through it, so
the suite exercises the cache and the pacer the driver and the docs put in a
walk's path. The proxy is terminated when the run ends, whatever the result.

Run with ``make dbx-e2e``; ``-k`` filters to the tests whose name contains it.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from time import perf_counter

from plumbum import local

# PQBench under test: `make dbx-e2e` points this at the built binary.
PQ_BENCH = os.environ.get("PQB", "target/debug/pqbench")

# Variables the tests own: a developer's shell must not leak a profile, a
# token, or an S3 identity into the child.
SCRUBBED = [
    "DBX_TOKEN",
    "DBX_HOST",
    "DBX_SAMPLES_SP_CLIENT_ID",
    "DBX_SAMPLES_SP_CLIENT_SECRET",
    "PQB_ENDPOINT",
    "PQB_TOKEN",
    "PQB_PROFILE",
    "PQB_CONFIG_FILE",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_PROFILE",
    "AWS_ENDPOINT",
    "AWS_ENDPOINT_URL",
    "AWS_REGION",
    "AWS_ALLOW_HTTP",
    "AWS_VIRTUAL_HOSTED_STYLE_REQUEST",
]

_WORK = tempfile.TemporaryDirectory(prefix="pqbench-e2e-")

# The schemas `dbx_samples` answers with over Iceberg REST.
DBX_SAMPLES_SCHEMAS = [
    "bakehouse",
    "information_schema",
    "nyctaxi",
    "tpch_sf1",
    "wanderbricks",
]

# The same, as the Unity dialect lists them: `list schemas` drops the schemas
# the catalog keeps for itself, like `information_schema`.
UNITY_DBX_SAMPLES_SCHEMAS = [
    name for name in DBX_SAMPLES_SCHEMAS if name != "information_schema"
]

# The catalogs `list catalogs` answers with: the ones a reader outside the
# workspace's compute can open. `dbx_samples`, `samples` and `workspace` are on
# Databricks default storage, and `system` is the system catalog.
EXTERNAL_CATALOGS = ["pqbench_ext"]

# The `pqbench_ext` schemas the e2e service principal can see, sorted: the
# synthetic `events`/`sales`/`reference` plus the real sample data copied
# server-side from `dbx_samples` (see scripts/dbx-ext/).
EXTERNAL_FIXTURE_SCHEMAS = [
    "accuweather",
    "bakehouse",
    "clickbench",
    "events",
    "healthverity",
    "nyctaxi",
    "reference",
    "sales",
    "tpcds_sf1",
    "tpch_sf1",
    "tpch_sf10",
]

_TOKEN: str | None = None


def environment(name: str) -> str | None:
    """A non-empty environment variable, or None."""
    value = os.environ.get(name)
    return value or None


def unity_endpoint(host: str) -> str:
    return f"{host.rstrip('/')}/api/2.1/unity-catalog"


def iceberg_endpoint(host: str, catalog: str = "dbx_samples") -> str:
    return f"{catalog_endpoint(host)}/iceberg-rest/v1/catalogs/{catalog}"


def catalog_endpoint(host: str) -> str:
    """The endpoint the Unity dialect reads through.

    One `pqbench proxy` serves the whole run, so every test shares its cache
    and its one pacer; `main` names its URL in `PQB_E2E_PROXY`. Without a
    proxy the tests read the workspace directly.
    """
    return environment("PQB_E2E_PROXY") or unity_endpoint(host)


def start_proxy(host: str) -> tuple[subprocess.Popen, str]:
    """Serve the live Unity endpoint through one `pqbench proxy`.

    The process prints the proxy's URL as its one line on standard output when
    it is ready. It runs under the tests' scrubbed environment, so no
    developer's `PQB_*` or bearer reaches it; `main` terminates it.
    """
    process = subprocess.Popen(
        [PQ_BENCH, "proxy", "--endpoint", unity_endpoint(host)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        env=local.env.getdict(),
        text=True,
    )
    endpoint = process.stdout.readline().strip()
    if not endpoint:
        terminate_proxy(process)
        raise SystemExit("pqbench proxy printed no endpoint")
    print(f"proxy: {endpoint}")
    return process, endpoint


def terminate_proxy(process: subprocess.Popen) -> None:
    """Stop the proxy on SIGTERM and reap it."""
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def scrub_environment() -> None:
    """Give every child the tests' environment, not the caller's.

    Each `run`/`pipeline` adds its own context on top; the base stays
    read-only, so test cases can run concurrently.
    """
    for name in SCRUBBED:
        local.env.pop(name, None)
    # There is no instance metadata service here; point the AWS credential
    # chain at a closed local port so a credential-less read fails at once
    # instead of waiting out the link-local address. Vended leases bring their
    # own keys, so this only affects the negative tests.
    local.env["AWS_METADATA_ENDPOINT"] = "http://127.0.0.1:1"


scrub_environment()


def run(args: list[str], stdin: str | None = None, env: dict[str, str] | None = None):
    """Run pqbench and return `(status, stdout, stderr)`."""
    command = local[PQ_BENCH][args]
    if stdin is not None:
        command = command << stdin
    return command.run(retcode=None, env=env)


def pipeline(
    stages: list[list[str]],
    env: dict[str, str] | None = None,
    tees: list[str | None] | None = None,
    stdin: str | None = None,
):
    """Compose pqbench stages into one pipe and return `(status, stdout, stderr)`.

    The stages start together and stream through kernel pipes, as the Python
    guide builds them; nothing waits for one level before starting the next.
    A non-empty `tees` entry after stage `i` runs `tee` on that level, so a test
    can inspect an intermediate stream of a walk that continues past it.
    `stdin` feeds the first stage only.
    """
    tees = tees or []
    commands = []
    for index, args in enumerate(stages):
        command = local[PQ_BENCH][args]
        if index == 0 and stdin is not None:
            command = command << stdin
        commands.append(command)
        if index < len(tees) and tees[index]:
            commands.append(local["tee"][tees[index]])
    combined = commands[0]
    for command in commands[1:]:
        combined = combined | command
    return combined.run(retcode=None, env=env)


def ndjson(text: str) -> list[dict]:
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def read_records(path: str) -> list[dict]:
    """Read one tee'd NDJSON level."""
    with open(path, encoding="utf-8") as file:
        return ndjson(file.read())


def resource(record: dict) -> str:
    """The record's resource type: the collection before its id."""
    segments = record.get("name", "").split("/")
    return segments[-2] if len(segments) >= 2 else ""


def resource_id(record: dict) -> str:
    """The record's id: the last segment of its resource name."""
    return record.get("name", "").rsplit("/", 1)[-1]


def fqn(record: dict) -> str:
    """The dotted `catalog.schema[.table]` a record's name names."""
    segments = record.get("name", "").split("/")
    return ".".join(segments[1::2])


def find(records: list[dict], name: str) -> dict | None:
    """The record whose name is `name`, or None."""
    return next((record for record in records if fqn(record) == name), None)


def is_blob(record: dict) -> bool:
    parts = record.get("name", "").split("/")
    return len(parts) == 3 and parts[0] == "blobs"


def is_column(record: dict) -> bool:
    parts = record.get("name", "").split("/")
    return len(parts) == 5 and parts[0] == "blobs" and parts[3] == "columns"


def is_table(record: dict) -> bool:
    parts = record.get("name", "").split("/")
    return (
        len(parts) == 6
        and parts[0] == "catalogs"
        and parts[2] == "schemas"
        and parts[4] == "tables"
    )


def catalog_ref(name: str) -> str:
    return json.dumps({"name": f"catalogs/{name}"}) + "\n"


def schema_ref(name: str) -> str:
    catalog, schema = name.split(".")
    return json.dumps({"name": f"catalogs/{catalog}/schemas/{schema}"}) + "\n"


def table_ref(name: str) -> str:
    catalog, schema, table = name.split(".")
    return json.dumps({"name": f"catalogs/{catalog}/schemas/{schema}/tables/{table}"}) + "\n"


def mint_token(host: str) -> str | None:
    """`POST /oidc/v1/token` with HTTP Basic `client_id:client_secret`."""
    client_id = environment("DBX_SAMPLES_SP_CLIENT_ID")
    client_secret = environment("DBX_SAMPLES_SP_CLIENT_SECRET")
    if not client_id or not client_secret:
        return None
    credentials = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
    body = urllib.parse.urlencode(
        {"grant_type": "client_credentials", "scope": "all-apis"}
    ).encode()
    request = urllib.request.Request(
        f"{host}/oidc/v1/token",
        data=body,
        headers={"Authorization": f"Basic {credentials}"},
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return json.load(response).get("access_token")
    except (urllib.error.URLError, OSError) as error:
        print(f"OAuth M2M mint failed: {error}", file=sys.stderr)
        return None


def any_token(host: str) -> str | None:
    """A ready bearer from the environment, or the SP's minted one."""
    global _TOKEN
    if _TOKEN is None:
        _TOKEN = environment("DBX_TOKEN") or mint_token(host)
    return _TOKEN


def source(host: str, token: str | None) -> dict[str, str]:
    """The walk's config: `PQB_ENDPOINT` / `PQB_TOKEN` for the live endpoint."""
    env = {"PQB_ENDPOINT": catalog_endpoint(host)}
    if token:
        env["PQB_TOKEN"] = token
    return env


class LiveE2E(unittest.TestCase):
    def require_host(self) -> str:
        host = environment("DBX_HOST")
        if not host:
            self.skipTest("DBX_HOST is not set")
        return host

    def require_token(self, host: str) -> str:
        token = any_token(host)
        if not token:
            self.skipTest("DBX_TOKEN and DBX_SAMPLES_SP_CLIENT_ID/SECRET are not set")
        return token

    def assert_ok(self, args: list[str], *, stdin=None, env=None, label=None) -> str:
        status, out, err = run(args, stdin=stdin, env=env)
        self.assertEqual(status, 0, f"{label or ' '.join(args)} stderr: {err}")
        return out

    def assert_fails(self, args: list[str], *, stdin=None, env=None) -> str:
        status, _, err = run(args, stdin=stdin, env=env)
        self.assertNotEqual(status, 0, f"{' '.join(args)} unexpectedly succeeded")
        return err

    # `get metastore` reads the live metastore record.
    def test_metastore_get_reads_the_live_metastore(self):
        host = self.require_host()
        token = self.require_token(host)
        records = ndjson(self.assert_ok(["get", "metastore"], env=source(host, token)))
        self.assertEqual(len(records), 1)
        self.assertEqual(resource(records[0]), "metastores")
        self.assertTrue(records[0]["name"])
        self.assertTrue(records[0]["cloud_provider"])
        self.assertTrue(records[0]["region"])

    # `list catalogs` lists the catalogs a reader outside compute can open,
    # sorted by name.
    def test_catalog_ls_lists_the_live_catalogs(self):
        host = self.require_host()
        token = self.require_token(host)
        env = source(host, token)
        records = ndjson(self.assert_ok(["list", "catalogs"], env=env))
        for record in records:
            self.assertEqual(resource(record), "catalogs")
        self.assertEqual(
            [resource_id(record) for record in records],
            EXTERNAL_CATALOGS,
        )
        self.assertEqual(
            len(ndjson(self.assert_ok(["list", "catalogs"], env=env))),
            len(EXTERNAL_CATALOGS),
        )

    # The live metastore walk is a streaming shell pipeline driven from Python
    # (`scripts/walk_metastore.py`): `list catalogs | list schemas | list tables`
    # fans each level out instead of walking one schema at a time.
    def test_metastore_walk_streams_the_whole_catalog(self):
        host = self.require_host()
        token = self.require_token(host)
        script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "walk_metastore.py")
        env = source(host, token)
        env.update({"PQB_CONFIG_FILE": "/dev/null"})
        status, out, err = (
            local[sys.executable][script, "--pqbench", PQ_BENCH, "--fan-out", "64"]
        ).run(retcode=None, env=env)
        self.assertEqual(status, 0, f"walk stderr: {err}")
        self.assertIn("walk: 1 catalog,", out, "the walk did not finish")
        print(out, end="")

    # `get catalog` reads the live catalog.
    def test_catalog_get_reads_the_live_catalog(self):
        host = self.require_host()
        token = self.require_token(host)
        out = self.assert_ok(
            ["get", "catalog"],
            stdin=catalog_ref("dbx_samples"),
            env=source(host, token),
        )
        records = ndjson(out)
        self.assertEqual(len(records), 1)
        self.assertEqual(resource(records[0]), "catalogs")
        self.assertEqual(records[0]["name"], "catalogs/dbx_samples")
        self.assertEqual(records[0]["catalog_type"], "CATALOG_TYPE_MANAGED")

    # `list schemas` reads the schemas `dbx_samples` answers with.
    def test_schema_ls_lists_the_live_schemas(self):
        host = self.require_host()
        token = self.require_token(host)
        records = ndjson(
            self.assert_ok(
                ["list", "schemas"],
                stdin=catalog_ref("dbx_samples"),
                env=source(host, token),
            )
        )
        names = []
        for record in records:
            self.assertEqual(resource(record), "schemas")
            self.assertEqual(fqn(record), f"dbx_samples.{resource_id(record)}")
            names.append(resource_id(record))
        self.assertEqual(names, UNITY_DBX_SAMPLES_SCHEMAS)

    # `list schemas` and `list tables` on the external-location fixture: the
    # synthetic `events`/`sales`/`reference` (ten two-column tables each) and the
    # real sample data copied from `dbx_samples`, all external Delta on customer
    # S3 through the `pqbench_uc_e2e` external location. One pipe lists every
    # schema's tables; `tee` keeps the schema level.
    def test_schema_ls_lists_the_external_fixture(self):
        host = self.require_host()
        token = self.require_token(host)
        env = source(host, token)
        with tempfile.TemporaryDirectory(prefix="pqbench-e2e-") as work:
            schemas_path = os.path.join(work, "schemas.ndjson")
            status, out, err = pipeline(
                [["list", "schemas"], ["list", "tables"]],
                env,
                tees=[schemas_path],
                stdin=catalog_ref("pqbench_ext"),
            )
            self.assertEqual(status, 0, f"list schemas | list tables stderr: {err}")
            schemas = [resource_id(record) for record in read_records(schemas_path)]
            tables_by_schema = defaultdict(list)
            for record in ndjson(out):
                self.assertEqual(resource(record), "tables")
                catalog, schema, _ = fqn(record).split(".")
                self.assertEqual(catalog, "pqbench_ext")
                tables_by_schema[schema].append(fqn(record))
        self.assertEqual(schemas, EXTERNAL_FIXTURE_SCHEMAS)

        # The synthetic tables name t01..t10.
        synthetic = 0
        for schema in ["events", "sales", "reference"]:
            ids = tables_by_schema[schema]
            self.assertEqual(ids, [f"pqbench_ext.{schema}.t{i:02}" for i in range(1, 11)])
            synthetic += len(ids)
        self.assertEqual(synthetic, 30)

        # The copied sample tables. The counts pin the copy set; the singletons
        # pin the names the walk tests read.
        copies = {
            "bakehouse": 6,
            "accuweather": 12,
            "healthverity": 1,
            "tpcds_sf1": 24,
            "tpch_sf1": 8,
            "tpch_sf10": 8,
            "nyctaxi": 1,
            "clickbench": 1,
        }
        for schema, count in copies.items():
            ids = tables_by_schema[schema]
            self.assertEqual(len(ids), count, f"{schema}: {ids}")
        self.assertEqual(tables_by_schema["nyctaxi"], ["pqbench_ext.nyctaxi.trips"])
        self.assertEqual(tables_by_schema["clickbench"], ["pqbench_ext.clickbench.hits"])
        self.assertEqual(
            tables_by_schema["healthverity"],
            ["pqbench_ext.healthverity.claims_sample_synthetic"],
        )

    # `get schema` reads `dbx_samples.nyctaxi` from both dialects.
    def test_schema_get_reads_the_live_schema(self):
        host = self.require_host()
        token = self.require_token(host)
        for endpoint, iceberg in [
            (catalog_endpoint(host), False),
            (iceberg_endpoint(host), True),
        ]:
            env = {"PQB_ENDPOINT": endpoint, "PQB_TOKEN": token}
            if iceberg:
                env["PQB_TABLE_FORMAT"] = "iceberg"
            records = ndjson(
                self.assert_ok(
                    ["get", "schema"], stdin=schema_ref("dbx_samples.nyctaxi"), env=env
                )
            )
            self.assertEqual(len(records), 1)
            self.assertEqual(resource(records[0]), "schemas")
            self.assertEqual(records[0]["name"], "catalogs/dbx_samples/schemas/nyctaxi")

    # `list tables` lists `dbx_samples.nyctaxi` from both dialects: Unity fills
    # the storage path in the listing, Iceberg REST leaves it to `get table`.
    def test_table_ls_lists_the_live_tables(self):
        host = self.require_host()
        token = self.require_token(host)
        records = ndjson(
            self.assert_ok(
                ["list", "tables"],
                stdin=schema_ref("dbx_samples.nyctaxi"),
                env=source(host, token),
            )
        )
        self.assertTrue(records)
        for record in records:
            self.assertEqual(resource(record), "tables")
            self.assertIn("/tables/", record["name"])
            self.assertIsNotNone(record.get("uri"), f"Unity fills the storage URI: {record}")
        names = [fqn(record) for record in records]
        self.assertIn("dbx_samples.nyctaxi.trips", names)

        endpoint = iceberg_endpoint(host)
        env = {
            "PQB_ENDPOINT": endpoint,
            "PQB_TOKEN": token,
            "PQB_TABLE_FORMAT": "iceberg",
        }
        with tempfile.TemporaryDirectory(prefix="pqbench-e2e-") as work:
            listing_path = os.path.join(work, "listing.ndjson")
            status, enriched, err = pipeline(
                [["list", "tables"], ["get", "table"]],
                env,
                tees=[listing_path],
                stdin=schema_ref("dbx_samples.nyctaxi"),
            )
            self.assertEqual(status, 0, f"iceberg listing/get table stderr: {err}")
            with open(listing_path, encoding="utf-8") as listing_file:
                listing = listing_file.read()

        trips = find(ndjson(listing), "dbx_samples.nyctaxi.trips")
        self.assertIsNotNone(trips, listing)
        self.assertEqual(trips["name"], "catalogs/dbx_samples/schemas/nyctaxi/tables/trips")
        self.assertIsNone(trips.get("uri"), trips)

        # The new tree enriches its own v2 refs: `get table` reads the
        # `loadTable` metadata inline, so no storage read runs.
        info = ndjson(enriched)
        trips = find(info, "dbx_samples.nyctaxi.trips")
        self.assertIsNotNone(trips, info)
        self.assertEqual(resource(trips), "tables")
        self.assertEqual(trips["format"], "TABLE_FORMAT_ICEBERG")
        self.assertTrue(trips["declared_columns"])
        self.assertGreater(trips["snapshot_version"], 0)
        self.assertTrue(trips["uri"])

    # `get table` reads the live Iceberg REST table: the `loadTable` response
    # carries the metadata inline, so the record is complete without any storage
    # read (the default-storage Delta path cannot read its log).
    def test_table_get_reads_the_live_iceberg_table(self):
        host = self.require_host()
        token = self.require_token(host)
        env = {
            "PQB_ENDPOINT": iceberg_endpoint(host),
            "PQB_TOKEN": token,
            "PQB_TABLE_FORMAT": "iceberg",
        }
        records = ndjson(
            self.assert_ok(
                ["get", "table"],
                stdin=table_ref("dbx_samples.nyctaxi.trips"),
                env=env,
            )
        )
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(resource(record), "tables")
        self.assertEqual(fqn(record), "dbx_samples.nyctaxi.trips")
        self.assertEqual(record["format"], "TABLE_FORMAT_ICEBERG")
        self.assertGreater(record["snapshot_version"], 0)
        self.assertGreaterEqual(len(record["declared_columns"]), 6)
        self.assertIsInstance(record["properties"], dict)

    # `get table` on the live Unity catalog: the table read runs with the env it
    # is given — here none — so the `without_files()` Delta log read of the
    # managed default-storage table fails outside compute and the error names the
    # table and its location.
    def test_table_get_names_the_location_when_the_metadata_cannot_be_read(self):
        host = self.require_host()
        token = self.require_token(host)
        stderr = self.assert_fails(
            ["get", "table"],
            stdin=table_ref("dbx_samples.nyctaxi.trips"),
            env=source(host, token),
        )
        self.assertIn("dbx_samples.nyctaxi.trips", stderr)
        self.assertIn("s3://", stderr)

    # `get table` on the live Unity catalog: the UniForm Delta fixture
    # (`pqbench_delta_test`) is on default storage, so it gets no lease and its
    # storage read fails with the table named.
    def test_get_table_refuses_default_storage(self):
        host = self.require_host()
        token = self.require_token(host)
        env = source(host, token)
        env["AWS_REGION"] = aws_region()
        stderr = self.assert_fails(
            ["get", "table"],
            stdin=table_ref("dbx_samples.nyctaxi.pqbench_delta_test"),
            env=env,
        )
        self.assertIn(
            "catalogs/dbx_samples/schemas/nyctaxi/tables/pqbench_delta_test", stderr
        )

    # `get table` on the external fixture: every table in the synthetic schemas
    # and in a copied schema is eligible, so each read resolves its own lease and
    # the emitted records carry no credentials.
    def test_get_table_reads_the_external_fixture(self):
        host = self.require_host()
        token = self.require_token(host)
        env = source(host, token)
        env["AWS_REGION"] = aws_region()

        schemas = {"events", "sales", "reference", "tpch_sf1", "clickbench"}
        status, listing, err = pipeline(
            [["list", "schemas"], ["list", "tables"]],
            env,
            stdin=catalog_ref("pqbench_ext"),
        )
        self.assertEqual(status, 0, f"list schemas | list tables stderr: {err}")
        refs = "".join(
            json.dumps({"name": record["name"]}) + "\n"
            for record in ndjson(listing)
            if fqn(record).split(".")[1] in schemas
        )
        out = self.assert_ok(["get", "table"], stdin=refs, env=env)
        tables = 0
        for record in ndjson(out):
            self.assertNotIn("credentials", record, f"the lease rode on the record: {record}")
            tables += 1
        self.assertEqual(tables, 39)

    # The whole issue-#58 walk on a copied schema, all the way to a treemap:
    # `list tables | get table | list files | list columns | summarize columns
    # | format --html`, one pipe with every stage feeding the next. `tee` keeps
    # the intermediate levels so the narrowing can be checked. Set
    # `DBX_WALK_SCHEMA` to walk another schema (default `pqbench_ext.tpch_sf1`).
    def test_external_fixture_walks_to_a_treemap(self):
        host = self.require_host()
        token = self.require_token(host)
        schema = environment("DBX_WALK_SCHEMA") or "pqbench_ext.tpch_sf1"
        env = source(host, token)
        env["AWS_REGION"] = aws_region()

        with tempfile.TemporaryDirectory(prefix="pqbench-e2e-") as work:
            levels = {
                name: os.path.join(work, f"{name}.ndjson")
                for name in ["tables", "files", "columns", "summary"]
            }
            status, rendered, err = pipeline(
                [
                    ["list", "tables"],
                    ["get", "table"],
                    ["list", "files"],
                    ["list", "columns"],
                    ["summarize", "columns"],
                    ["format", "--html"],
                ],
                env,
                tees=[
                    None,
                    levels["tables"],
                    levels["files"],
                    levels["columns"],
                    levels["summary"],
                ],
                stdin=schema_ref(schema),
            )
            self.assertEqual(status, 0, f"{schema}: {err}")
            info = read_records(levels["tables"])
            files = read_records(levels["files"])
            records = read_records(levels["columns"])
            rows = read_records(levels["summary"])

        # The walk narrows: tables → files → columns.
        tables = len(info)
        file_count = len(files)
        self.assertGreater(tables, 0, f"{schema}: no tables")
        self.assertGreaterEqual(
            file_count, tables, f"{schema}: {file_count} files < {tables} tables"
        )
        self.assertTrue(any(is_blob(record) for record in records), f"{schema}: no Blob record")
        self.assertTrue(any(is_column(record) for record in records), f"{schema}: no Column record")

        self.assertTrue(rows, f"{schema}: no ColumnMass row")
        self.assertTrue(
            all(is_table({"name": row.get("table", "")}) for row in rows),
            f"{schema}: a ColumnMass row names no table",
        )
        self.assertTrue(
            any((row.get("compressed_bytes") or 0) > 0 for row in rows),
            f"{schema}: no measured bytes",
        )

        self.assertTrue(rendered.startswith("<!DOCTYPE html>"), f"{schema}: no page")
        self.assertIn("d3-hierarchy@3", rendered, f"{schema}: no treemap")
        schema_id = schema.rsplit(".", 1)[-1]
        self.assertIn(
            f'"display_name":"{schema_id}"',
            rendered,
            f"{schema}: the page names no schema",
        )

        print(
            f"walk {schema}: {tables} tables, {file_count} files, "
            f"{len(records)} column records, {len(rows)} rows"
        )

    # `get table` on a table in customer storage: the stage resolves the table's
    # vended lease itself, reads the Delta log under it, and emits a record with
    # no credentials. The fixture lives in `us-east-2`; set `DBX_AWS_TABLE` /
    # `DBX_AWS_REGION` to read another one.
    def test_table_get_reads_the_external_aws_table(self):
        host = self.require_host()
        token = self.require_token(host)
        table = environment("DBX_AWS_TABLE") or "pqbench_ext.events.t01"
        env = source(host, token)
        env["AWS_REGION"] = aws_region()
        records = ndjson(
            self.assert_ok(["get", "table"], stdin=table_ref(table), env=env)
        )
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(fqn(record), table)
        self.assertEqual(record["format"], "TABLE_FORMAT_DELTA")
        self.assertTrue(record.get("uri", "").startswith("s3://"), record)
        self.assertTrue(record["declared_columns"])
        self.assertNotIn("credentials", record, f"the lease rode on the record: {record}")

    # `get table` with `PQB_TABLE_FORMAT=iceberg` on the live catalog: loadTable
    # returns the metadata inline, and the emitted records carry no credentials.
    def test_get_table_reads_the_live_iceberg_tables(self):
        host = self.require_host()
        token = self.require_token(host)
        env = {
            "PQB_ENDPOINT": iceberg_endpoint(host),
            "PQB_TOKEN": token,
            "PQB_TABLE_FORMAT": "iceberg",
        }
        for table in [
            "dbx_samples.nyctaxi.trips",
            "dbx_samples.nyctaxi.pqbench_iceberg_test",
        ]:
            records = ndjson(
                self.assert_ok(["get", "table"], stdin=table_ref(table), env=env, label=table)
            )
            self.assertEqual(len(records), 1, table)
            self.assertNotIn("credentials", records[0], f"{table}: the lease rode on the record")

    # The walk as a pipe, context in `PQB_ENDPOINT` / `PQB_TOKEN`:
    # `list catalogs | get catalog | list schemas` (decision 0004).
    def test_catalog_ls_pipes_into_catalog_get_and_ls(self):
        host = self.require_host()
        token = self.require_token(host)
        env = source(host, token)

        catalogs = self.assert_ok(["list", "catalogs"], env=env)
        names = [resource_id(record) for record in ndjson(catalogs)]
        self.assertEqual(names, EXTERNAL_CATALOGS)

        status, info, err = pipeline([["list", "catalogs"], ["get", "catalog"]], env)
        self.assertEqual(status, 0, f"get catalog stderr: {err}")
        records = ndjson(info)
        self.assertEqual(len(records), len(EXTERNAL_CATALOGS))
        for record in records:
            self.assertEqual(resource(record), "catalogs")
            self.assertIn(resource_id(record), names)

        status, schemas, err = pipeline([["list", "catalogs"], ["list", "schemas"]], env)
        self.assertEqual(status, 0, f"list schemas stderr: {err}")
        records = ndjson(schemas)
        self.assertTrue(records)
        for record in records:
            self.assertEqual(resource(record), "schemas")
            self.assertIn(fqn(record).split(".")[0], names)
        self.assertEqual(
            [
                resource_id(record)
                for record in records
                if fqn(record).startswith("pqbench_ext.")
            ],
            EXTERNAL_FIXTURE_SCHEMAS,
        )

    # `list schemas` reads the live catalog's namespaces through Iceberg REST.
    def test_schema_ls_lists_the_live_iceberg_rest_namespaces(self):
        host = self.require_host()
        token = self.require_token(host)
        env = {
            "PQB_ENDPOINT": iceberg_endpoint(host),
            "PQB_TOKEN": token,
            "PQB_TABLE_FORMAT": "iceberg",
        }
        records = ndjson(
            self.assert_ok(
                ["list", "schemas"], stdin=catalog_ref("dbx_samples"), env=env
            )
        )
        names = []
        for record in records:
            self.assertEqual(resource(record), "schemas")
            self.assertEqual(fqn(record), f"dbx_samples.{resource_id(record)}")
            names.append(resource_id(record))
        self.assertEqual(names, DBX_SAMPLES_SCHEMAS)

    # A missing bearer is rejected by Unity with 401, through the proxy: no
    # cached entry answers a request that carries no other caller's token.
    def test_metastore_get_rejects_a_missing_token(self):
        host = self.require_host()
        stderr = self.assert_fails(
            ["get", "metastore"], env={"PQB_ENDPOINT": catalog_endpoint(host)}
        )
        self.assertIn("401", stderr)

    # An invalid bearer is rejected by Unity with 401, through the proxy.
    def test_metastore_get_rejects_an_invalid_token(self):
        host = self.require_host()
        stderr = self.assert_fails(
            ["get", "metastore"],
            env={
                "PQB_ENDPOINT": catalog_endpoint(host),
                "PQB_TOKEN": "not-a-real-token",
            },
        )
        self.assertIn("401", stderr)


def aws_region() -> str:
    return environment("DBX_AWS_REGION") or "us-east-2"


def run_one(name: str):
    """Run one test method in a worker; return only picklable results."""
    output = io.StringIO()
    result = unittest.TestResult()
    started = perf_counter()
    with contextlib.redirect_stdout(output):
        LiveE2E(name).run(result)
    problems = [
        (test.id(), traceback) for test, traceback in result.failures + result.errors
    ]
    skipped = [reason for _, reason in result.skipped]
    return name, perf_counter() - started, output.getvalue(), problems, skipped


def run_parallel(names: list[str]) -> bool:
    started = perf_counter()
    with ProcessPoolExecutor() as pool:
        results = list(pool.map(run_one, names))
    elapsed = perf_counter() - started
    failed = False
    for name, seconds, output, problems, skipped in sorted(results):
        print(output, end="")
        if problems:
            failed = True
            print(f"{name}: FAIL ({seconds:.1f}s)")
            for test_id, traceback in problems:
                print(f"\n{test_id}\n{traceback}")
        elif skipped:
            print(f"{name}: skipped ({skipped[0]})")
        else:
            print(f"{name}: ok ({seconds:.1f}s)")
    plural = "" if len(names) == 1 else "s"
    print(f"\nRan {len(names)} test{plural} in parallel in {elapsed:.1f}s")
    return not failed


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "-k", dest="pattern", default="", help="only tests whose name contains PATTERN"
    )
    args = parser.parse_args()
    names = [
        name
        for name in unittest.defaultTestLoader.getTestCaseNames(LiveE2E)
        if args.pattern in name
    ]
    if not names:
        print(f"no test matches {args.pattern!r}", file=sys.stderr)
        return 1
    host = environment("DBX_HOST")
    if not host:
        return 0 if run_parallel(names) else 1
    # Mint once; the forked workers inherit the bearer.
    any_token(host)
    # One proxy for the whole run: the tests share its cache and its one pacer.
    proxy, endpoint = start_proxy(host)
    try:
        os.environ["PQB_E2E_PROXY"] = endpoint
        return 0 if run_parallel(names) else 1
    finally:
        terminate_proxy(proxy)


if __name__ == "__main__":
    raise SystemExit(main())
