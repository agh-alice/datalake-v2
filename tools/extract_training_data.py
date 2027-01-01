#!/usr/bin/env python3
"""Bulk-extract ALICE datalake tables to Parquet for offline ML training.

Replaces `alice_data_downloader.py` (the ML consumer's current script --
see research/2026-07-12_ml-consumer-data-contract.md in the redesign repo):
no Apache Arrow Flight, no Dremio, no `job_id`-percentile shard/bisection
retry dance, no hardcoded admin credentials. This script attaches
Lakekeeper's Iceberg REST catalog directly with DuckDB and does one
`COPY (SELECT ...) TO ... (FORMAT parquet)` per table.

Which jobs
----------
`--from-day` / `--to-day` (UTC, both included) and `--job-ids FIRST:LAST` pick
jobs from `job_info`: by the day of its `last_update`, the job's last event, and
by number. The same jobs are then taken from every table that has a row or rows
a job; `job_counts` has no jobs and goes by the days of its own times. Without
them every row is taken. `TABLES` below is the one list of what there is.

Standalone, stdlib + duckdb ONLY -- deliberately NOT part of the `alice-
ingest` package or its container image (Plan 3 Task 4 brief): consumers
`pip install duckdb` and run this file, nothing else. See
`docs/runbooks/ml-extraction.md` for the PhD-student quickstart, the
Athena/SLURM 1:1 mapping from the old `sbatch` pattern, and the interim
(kind/MinIO) vs. cyfronet-cutover story.

--------------------------------------------------------------------------
ATTACH incantation (verified live 2026-07-13, duckdb 1.5.4 / duckdb-iceberg
75726455 extension, against this repo's kind cluster: Lakekeeper 0.12.2,
Trino 476, MinIO -- both port-forwarded to localhost from OUTSIDE the
cluster, matching how a real consumer reaches cyfronet)
--------------------------------------------------------------------------

    INSTALL iceberg; LOAD iceberg;
    INSTALL httpfs; LOAD httpfs;

    CREATE SECRET lakekeeper_secret (
        TYPE iceberg,
        TOKEN '<token>'                   -- Bearer token; this kind cluster's
    );                                    -- Lakekeeper accepts any non-empty
                                           -- string ("Bearer-anything").

    -- Only when a manual S3 endpoint override is supplied (--s3-endpoint;
    -- see "S3 endpoint discovery" below) -- omitted entirely otherwise:
    CREATE SECRET minio_s3 (
        TYPE S3,
        KEY_ID '<access key>',
        SECRET '<secret key>',
        ENDPOINT '<host:port>',           -- e.g. 127.0.0.1:19000 for a
        URL_STYLE 'path',                 -- port-forwarded MinIO
        USE_SSL false,
        REGION '<region>'
    );

    ATTACH '<warehouse>' AS lake (
        TYPE iceberg,
        ENDPOINT '<catalog-uri>',         -- e.g. http://127.0.0.1:18181/catalog
        SECRET lakekeeper_secret,
        ACCESS_DELEGATION_MODE '<none|vended_credentials>'
        -- 'vended_credentials' (DuckDB's own default) when no --s3-endpoint
        -- override is given; 'none' when it is (see below).
    );

    SELECT * FROM lake.alice.job_info;    -- or lake.contract.job_info, see
                                           -- "contract vs alice" below.

S3 endpoint discovery (the recipe's cyfronet-relevant core)
--------------------------------------------------------------------------
Lakekeeper's per-table "vended credentials" (`GET .../tables/{table}/
credentials`, fetched automatically by duckdb-iceberg under the default
`ACCESS_DELEGATION_MODE 'vended_credentials'`) carry whatever `s3.endpoint`
the server's OWN storage profile is configured with. On this kind cluster
that is `http://minio.minio.svc:9000/` -- Kubernetes-internal DNS,
unreachable from a laptop/Athena node outside the cluster even when the
catalog itself is reachable via `kubectl port-forward`. Verified live: with
vended credentials, `SELECT * FROM lake.alice.job_info` failed with
`IOException: Could not resolve hostname error for HTTP GET to
'http://minio.minio.svc:9000/warehouse/...'`.

Fix (this script's `--s3-endpoint` with an S3 key of its own):
create your OWN `TYPE S3` secret pointed at a reachable endpoint (a
port-forwarded MinIO, or cyfronet's real object-storage endpoint if it
differs from what vended credentials would report) and set
`ACCESS_DELEGATION_MODE 'none'` on ATTACH, so DuckDB never asks the catalog
for storage credentials at all and instead uses the client-supplied S3
secret unconditionally. There is no ATTACH-level "s3 endpoint override"
option that coexists with vended credentials (checked: DuckDB's Iceberg
REST catalog ATTACH options -- ENDPOINT_TYPE, ENDPOINT, SECRET, CLIENT_ID,
CLIENT_SECRET, DEFAULT_REGION, OAUTH2_SERVER_URI, AUTHORIZATION_TYPE,
ACCESS_DELEGATION_MODE, EXTRA_HTTP_HEADERS, SUPPORT_NESTED_NAMESPACES,
STAGE_CREATE_TABLES, DISABLE_MULTI_TABLE_COMMIT,
SKIP_CREATE_TABLE_METADATA_UPDATES, REMOVE_FILES_ON_DELETE,
MAX_TABLE_STALENESS, PURGE_REQUESTED, DEFAULT_SCHEMA,
ENCODE_ENTIRE_PREFIX -- none of these override just the endpoint while
keeping delegation on; `ACCESS_DELEGATION_MODE 'none'` + a manual S3 secret
is the only working combination found). Verified live end to end this way:
`SELECT job_id, status, site FROM lake.alice.job_info LIMIT 3` returned
real rows, and `SELECT count(*)` returned 1000, matching the fixture.

At cyfronet cutover (Plan 4), if the storage endpoint vended credentials
report is externally routable (a real object-storage URL, not a
Kubernetes-internal one), `--s3-endpoint` should simply be omitted --
`ACCESS_DELEGATION_MODE 'vended_credentials'` (DuckDB's own default) is the
right and simpler path once nothing is hiding behind in-cluster DNS. This
kind-only workaround is expected to become unnecessary then, not to be the
long-term recipe.

The contract's column names: the views' own SQL
--------------------------------------------------------------------------
`lake.contract.*` are Iceberg views with the column names the training library
uses (`LPMPassName`, `TTL`), written by `alice-ingest apply-views` through
Trino (ingest/src/alice_ingest/views.py). DuckDB cannot run them as views: 1.5
reads none (`Table with name job_info does not exist!`), 2.x only one with a
representation in its own dialect. A second representation beside Trino's would
not help 1.5, and by their sources would break `apply-views`: Trino's `CREATE OR
REPLACE VIEW` writes its own alone, and Iceberg refuses a replace that drops a
dialect (`replace.drop-dialect.allowed`, false by default; not tried here).

So the view's SQL is read from the catalogue (the current version's `trino`
representation) and run by DuckDB. It is a plain `SELECT "a" "b", ... FROM
lake.alice.x`; the one thing DuckDB names otherwise are the types in
`CAST(null AS ...)` (`in_duckdbs_words`). A table without a view, or a view that
cannot be had this way, is taken from `lake.alice` under its own column names:
one line says which tables, and `manifest.json` says why (`fallback_reason`).

Snapshot IDs (manifest provenance)
--------------------------------------------------------------------------
Asked of the REST catalog, before and after a table is read: the nightly may
commit in between, and the manifest has to name the snapshot that is in the
file (when it has moved, the table is read again; DuckDB sees a new snapshot
in the same connection, tried 2026-12-29). Always that of the physical
`lake.alice.<table>`, never of the `contract` view: a view has no snapshot of
its own, and views.py's contract views SELECT FROM the `alice` table anyway.

--------------------------------------------------------------------------
Who has downloaded what
--------------------------------------------------------------------------
Our S3 keeps no log of its readers. Each run has a number, `run` in the
manifest, and tells it to the catalogue as its user agent: Lakekeeper's log
has it with every table that was opened, and the manifest has the rows, the
bytes and the checksum of each file. Keep the manifest beside a model that was
trained on the files.
"""

from __future__ import annotations

import argparse
import configparser
import hashlib
import json
import os
import re
import secrets
import sys
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence



@dataclass(frozen=True)
class Table:
    """What the tool knows of a table of the lake."""

    what: str
    #: it has a `job_id`, so the jobs asked for can be picked from it
    by_job: bool = True
    #: for a table without jobs: the column that `--from-day` and `--to-day` are about
    day: str | None = None
    #: taken when `--tables` is not given: the tables with one row a job
    default: bool = False
    #: the lake can be without it, and it is then left out
    optional: bool = False


# Every table of the lake that is for training. A test of the ingest fails when a table with a view in
# lake.contract is missing here (ingest/tests/test_views.py).
TABLES: dict[str, Table] = {
    "job_info": Table("every job: status, site, times", default=True),
    "trace": Table("what a job used in its last run: time, CPU, memory", default=True),
    "mon_jdls_parsed": Table("what a job asked for: its description (JDL), a column a field", default=True),
    "trace_usage": Table("how CPU, memory and disk went over the last run", default=True, optional=True),
    "trace_text": Table("the text of each job's trace, without what is kept elsewhere; large", optional=True),
    "job_status_changes": Table("every change of status of every job, many rows a job", optional=True),
    "job_counts": Table("CERN's counts of jobs by site and minute", by_job=False, day="at", optional=True),
    "site_names": Table("which site a name in a trace stands for", by_job=False, optional=True),
    "site_sonar": Table("Site Sonar's measurements of worker nodes, a row a host and time", by_job=False, optional=True),
}
DEFAULT_TABLES = tuple(name for name, table in TABLES.items() if table.default)
# The names the AWS tools give an S3 key. For the catalogue's token there is no usual one.
ACCESS_KEY_ENV, SECRET_KEY_ENV, TOKEN_ENV = "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "ALICE_CATALOG_TOKEN"
CATALOG_NAME = "lake"
CONTRACT_SCHEMA = "contract"
SOURCE_SCHEMA = "alice"
DLT_COLUMNS = ("_dlt_load_id", "_dlt_id")  # which load wrote a row, and dlt's key of it: not training data
IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
REST_TIMEOUT_SECONDS = 10.0

# This run's number: in the manifest, and in the catalogue's log.
RUN = secrets.token_hex(6)

# How often a table is read when the lake is written to meanwhile.
READS_AT_MOST = 3


# --------------------------------------------------------------------------
# Pure logic: arg parsing / validation, table-fallback decision shape, and
# manifest assembly. Unit-tested WITHOUT a cluster (tools/tests/).
# --------------------------------------------------------------------------


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="extract_training_data.py",
        allow_abbrev=False,  # or a shortened option is printed back with its value
        description=(
            "Extract ALICE datalake tables to Parquet via DuckDB's Iceberg "
            "REST-catalog reader (replacement for alice_data_downloader.py's "
            "Dremio Arrow Flight path)."
        ),
    )
    parser.add_argument(
        "--tables",
        default=",".join(DEFAULT_TABLES),
        help=f"Comma-separated table names, or `all` (default: {','.join(DEFAULT_TABLES)}). There are: "
        + "; ".join(f"{name}: {table.what}" for name, table in TABLES.items()),
    )
    parser.add_argument("--from-day", type=date.fromisoformat, help="only jobs whose last event is on this day (UTC) or later")
    parser.add_argument("--to-day", type=date.fromisoformat, help="... and on this day or earlier")
    parser.add_argument("--job-ids", type=parse_job_ids, metavar="FIRST:LAST", help="only jobs with these numbers, both included")
    parser.add_argument(
        "--output-dir",
        required=True,
        help="Directory to write <table>.parquet files + manifest.json into (created if missing)",
    )
    parser.add_argument(
        "--catalog-uri",
        required=True,
        help=(
            "Lakekeeper REST catalog URL, e.g. http://127.0.0.1:18181/catalog "
            "(kind: kubectl -n lakekeeper port-forward svc/lakekeeper 18181:8181)"
        ),
    )
    parser.add_argument(
        "--token",
        help=f"the catalogue's Bearer token. Taken from {TOKEN_ENV}; on the command line only for kind, "
        "whose Lakekeeper accepts any text",
    )
    parser.add_argument(
        "--warehouse",
        default="default",
        help="Lakekeeper warehouse name (default: default)",
    )
    parser.add_argument(
        "--s3-endpoint",
        default=None,
        help=(
            "Override S3 endpoint (host:port, or scheme://host:port). Required on kind: "
            "vended credentials carry the in-cluster DNS name (e.g. minio.minio.svc:9000), "
            "unreachable from outside the cluster. Omit once the storage endpoint vended "
            "credentials report is externally routable (the cyfronet-cutover expectation) "
            "-- vended credentials (DuckDB's own default) are then correct on their own."
        ),
    )
    parser.add_argument(
        "--s3-key-file",
        help="the S3 key for --s3-endpoint in an AWS credentials file ([default] aws_access_key_id, "
        f"aws_secret_access_key) that you alone can read. Without it: {ACCESS_KEY_ENV} and {SECRET_KEY_ENV}",
    )
    parser.add_argument("--s3-access-key", help=f"only for kind: others can read it there. Else {ACCESS_KEY_ENV}")
    parser.add_argument("--s3-secret-key", help=f"only for kind: others can read it there. Else {SECRET_KEY_ENV}")
    parser.add_argument(
        "--s3-region",
        default="us-east-1",
        help="S3 region for the --s3-endpoint override (default: us-east-1; kind/MinIO uses local-01)",
    )
    parser.add_argument(
        "--s3-url-style",
        default="path",
        choices=["path", "vhost"],
        help="S3 URL style for the --s3-endpoint override (default: path; MinIO requires path)",
    )
    return parser


def parse_tables(raw: str) -> list[str]:
    if raw.strip() == "all":
        return list(TABLES)
    return [t.strip() for t in raw.split(",") if t.strip()]


def parse_job_ids(raw: str) -> tuple[int, int]:
    try:
        first, last = (int(part) for part in raw.split(":"))
    except ValueError:
        first, last = 1, 0
    if first > last:
        raise argparse.ArgumentTypeError(f"FIRST:LAST, two whole numbers, the smaller first; got {raw!r}")
    return first, last


def validate_args(args: argparse.Namespace) -> list[str]:
    """Pure validation returning a list of error strings (empty = valid).
    Kept separate from `build_arg_parser()`/argparse's own required-arg
    checks so table-fallback-adjacent cross-field rules (S3 override
    completeness) are unit-testable directly against a Namespace, without
    invoking argparse's SystemExit-on-error machinery."""
    errors: list[str] = []

    tables = parse_tables(args.tables)
    if not tables:
        errors.append("--tables must name at least one table")
    for t in tables:
        if not IDENTIFIER_RE.match(t):
            errors.append(f"--tables: {t!r} is not a valid SQL identifier")

    from_day, to_day = getattr(args, "from_day", None), getattr(args, "to_day", None)
    if from_day and to_day and from_day > to_day:
        errors.append(f"--from-day {from_day} is after --to-day {to_day}")

    if args.s3_endpoint and not (args.s3_access_key and args.s3_secret_key):
        errors.append(f"no S3 key for --s3-endpoint: set {ACCESS_KEY_ENV} and {SECRET_KEY_ENV}, or give --s3-key-file")
    if not args.s3_endpoint and (args.s3_access_key or args.s3_secret_key):
        errors.append(
            "--s3-access-key/--s3-secret-key have no effect without --s3-endpoint "
            "(vended credentials would be used instead); pass --s3-endpoint too, or drop these flags"
        )

    return errors


def read_key_file(path: str) -> tuple[str, str]:
    """The key of an AWS credentials file's [default] section. Refused when others may read the file, as
    ssh refuses such a key. None of its lines goes into an error: configparser's own errors quote them."""
    if os.stat(path).st_mode & 0o077:
        raise ValueError(f"{path}: others may read it; chmod 600 it")
    found = configparser.ConfigParser(interpolation=None)  # a % in a key is a %
    try:
        with open(path, encoding="utf-8") as lines:
            found.read_file(lines)
        return found["default"]["aws_access_key_id"], found["default"]["aws_secret_access_key"]
    except (configparser.Error, KeyError, UnicodeDecodeError):
        raise ValueError(
            f"{path}: not an AWS credentials file: [default] with aws_access_key_id and aws_secret_access_key"
        ) from None


def take_credentials(args: argparse.Namespace, environ: Mapping[str, str]) -> list[str]:
    """Fills in the token and, where there is an endpoint, the S3 key: from the command line, else the key
    file, else the environment. Returns what is wrong, never with a value in it."""
    errors = []
    args.token = args.token or environ.get(TOKEN_ENV)
    if not args.token:
        errors.append(f"no catalogue token: set {TOKEN_ENV}")
    if not args.s3_endpoint:  # a key in the environment is then somebody else's business
        if args.s3_key_file:
            errors.append("--s3-key-file has no effect without --s3-endpoint")
        return errors
    access, secret = environ.get(ACCESS_KEY_ENV), environ.get(SECRET_KEY_ENV)
    if args.s3_key_file:
        try:
            access, secret = read_key_file(args.s3_key_file)
        except (OSError, ValueError) as exc:
            return [*errors, f"--s3-key-file: {exc}"]
    args.s3_access_key = args.s3_access_key or access
    args.s3_secret_key = args.s3_secret_key or secret
    return errors


def parse_args(argv: Sequence[str] | None = None, environ: Mapping[str, str] | None = None) -> argparse.Namespace:
    parser = build_arg_parser()
    args, unknown = parser.parse_known_args(argv)
    if unknown:
        # argparse would print what it does not know, and a misspelt option can carry a key with it.
        named = [part.split("=", 1)[0] for part in unknown if part.startswith("--")]
        parser.error("unrecognized arguments " + " ".join(named) + " (values are not shown)")
    on_the_line = [
        flag for flag, value in (("--token", args.token), ("--s3-access-key", args.s3_access_key),
                                 ("--s3-secret-key", args.s3_secret_key)) if value is not None
    ]
    errors = take_credentials(args, os.environ if environ is None else environ) + validate_args(args)
    if errors:
        parser.error("; ".join(errors))
    if on_the_line:
        print(
            f"WARNING: {', '.join(on_the_line)} on the command line is read by others on this machine (ps) and "
            "stays in the shell's history: use the environment or --s3-key-file; the options are for kind",
            file=sys.stderr,
        )
    return args


def split_s3_endpoint(raw: str) -> tuple[str, bool]:
    """Returns (host_port, use_ssl). DuckDB's S3 secret ENDPOINT wants a
    bare host:port, not a URL scheme -- this accepts either form so
    `--s3-endpoint http://127.0.0.1:19000` and `--s3-endpoint 127.0.0.1:19000`
    both work (the former inferring USE_SSL false from the http:// scheme,
    the latter defaulting to true, matching DuckDB's own s3_use_ssl default)."""
    if raw.startswith("https://"):
        return raw[len("https://") :], True
    if raw.startswith("http://"):
        return raw[len("http://") :], False
    return raw, True


def escape_sql_literal(value: str) -> str:
    """DuckDB's ATTACH statement does not accept `?` parameter placeholders
    in its option list (verified: `ParserException: syntax error at or near
    "?"`), unlike CREATE SECRET (which does, and is used for every
    credential value below). ATTACH's own literals -- warehouse name and
    catalog URI -- are escaped by hand instead."""
    return value.replace("'", "''")


@dataclass
class TableResult:
    table: str
    source: str  # "lake.alice.<table>" or "lake.contract.<table>"
    source_schema: str  # "alice" or "contract"
    row_count: int
    snapshot_id: int
    output_file: str
    fallback_reason: str | None = None
    committed_at: datetime | None = None
    size: int = 0
    sha256: str = ""


def _midnight(day: date) -> str:
    return f"{day:%Y-%m-%d} 00:00:00"


def job_conditions(from_day: date | None, to_day: date | None, job_ids: tuple[int, int] | None) -> list[str]:
    """SQL on job_info's columns for the jobs asked for; none when every job is. Only dates and whole
    numbers that have been parsed go into it."""
    conditions = []
    if job_ids:
        conditions.append(f"job_id BETWEEN {job_ids[0]:d} AND {job_ids[1]:d}")
    if from_day:
        conditions.append(f"last_update >= TIMESTAMP '{_midnight(from_day)}'")
    if to_day:
        conditions.append(f"last_update < TIMESTAMP '{_midnight(to_day + timedelta(days=1))}'")
    return conditions


def where_clause(name: str, from_day: date | None, to_day: date | None, jobs: tuple | None) -> str:
    """What of a table is taken: `jobs` is (how many, the smallest job_id, the largest) of the jobs
    picked, None when every job is."""
    table = TABLES.get(name)
    if table is None:  # not known: nothing can be said about its columns
        return ""
    if table.by_job:
        if jobs is None:
            return ""
        count, first, last = jobs
        if not count:
            return " WHERE false"
        # The bounds are in the query itself for the reader to skip files by; the list makes it exact.
        return f" WHERE job_id BETWEEN {first:d} AND {last:d} AND job_id IN (SELECT job_id FROM selected_jobs)"
    if table.day and (from_day or to_day):
        bounds = []
        if from_day:
            bounds.append(f'"{table.day}" >= TIMESTAMPTZ \'{_midnight(from_day)}+00\'')
        if to_day:
            bounds.append(f'"{table.day}" < TIMESTAMPTZ \'{_midnight(to_day + timedelta(days=1))}+00\'')
        return " WHERE " + " AND ".join(bounds)
    return ""


def _iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def file_sha256(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


# Which program made a dataset: the tool is copied around as a single file, without its repository.
TOOL_SHA256 = file_sha256(Path(__file__))


def user_agent(run: str) -> str:
    """How a run names itself to the catalogue, whose log keeps it with each table that is opened. S3 has
    no log of who reads: this and the manifest are all that says that a download was made."""
    return f"alice-extract/{TOOL_SHA256[:8]} (run={run})"


def build_manifest(
    results: list[TableResult],
    *,
    extracted_at: datetime,
    catalog_uri: str,
    warehouse: str,
    selection: dict[str, Any] | None = None,
    left_out: dict[str, int] | None = None,
    run: str | None = None,
) -> dict[str, Any]:
    """Provenance the old Dremio script never had (brief): per-table row
    count, Iceberg snapshot ID, and one shared extraction timestamp. `run` is
    also in the catalogue's log of who opened which table (`user_agent`)."""
    return {
        **({"run": run, "tool_sha256": TOOL_SHA256} if run else {}),
        "extracted_at": _iso(extracted_at),
        "catalog_uri": catalog_uri,
        "warehouse": warehouse,
        **({"selection": selection} if selection else {}),
        **({"left_out": left_out} if left_out else {}),
        "tables": {
            r.table: {
                "source": r.source,
                "source_schema": r.source_schema,
                "row_count": r.row_count,
                "snapshot_id": r.snapshot_id,
                **({"snapshot_committed_at": _iso(r.committed_at)} if r.committed_at else {}),
                "output_file": r.output_file,
                **({"bytes": r.size, "sha256": r.sha256} if r.sha256 else {}),
                **({"fallback_reason": r.fallback_reason} if r.fallback_reason else {}),
            }
            for r in results
        },
    }


# --------------------------------------------------------------------------
# DuckDB-touching functions. Integration-only -- exercised by the live kind
# run (Step 3 of the brief), not by unit tests; see
# tools/tests/test_extract_training_data.py's module docstring for why.
# --------------------------------------------------------------------------


def connect_catalog(args: argparse.Namespace):
    import duckdb  # imported lazily: --help / arg validation work without duckdb installed

    con = duckdb.connect()
    con.execute("INSTALL iceberg")
    con.execute("LOAD iceberg")
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")
    con.execute("CREATE SECRET lakekeeper_secret (TYPE iceberg, TOKEN ?)", [args.token])

    delegation_mode = "vended_credentials"
    if args.s3_endpoint:
        host_port, use_ssl = split_s3_endpoint(args.s3_endpoint)
        con.execute(
            "CREATE SECRET minio_s3 (TYPE S3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE ?, USE_SSL ?, REGION ?)",
            [args.s3_access_key, args.s3_secret_key, host_port, args.s3_url_style, use_ssl, args.s3_region],
        )
        delegation_mode = "none"

    warehouse = escape_sql_literal(args.warehouse)
    endpoint = escape_sql_literal(args.catalog_uri)
    con.execute(
        f"ATTACH '{warehouse}' AS {CATALOG_NAME} (TYPE iceberg, ENDPOINT '{endpoint}', "
        f"SECRET lakekeeper_secret, ACCESS_DELEGATION_MODE '{delegation_mode}')"
    )
    return con


def _rest_get_json(url: str, token: str, *, timeout: float = REST_TIMEOUT_SECONDS) -> dict[str, Any]:
    """Stdlib-only GET-JSON helper (`urllib.request`) -- the single network
    transport function used by the fallback-cause REST check below.
    Isolated as its own module-level function so unit tests can monkeypatch
    just this network boundary (a fake REST responder keyed by URL) without
    a real HTTP server or touching `urllib` itself. Raises
    `urllib.error.HTTPError` / `urllib.error.URLError` / `json.JSONDecodeError`
    on failure -- callers decide what each means."""
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}", "User-Agent": user_agent(RUN)})
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 -- fixed http(s) catalog-uri, not user-controlled
        return json.loads(resp.read().decode("utf-8"))


def rest_catalog_prefix(catalog_uri: str, warehouse: str, token: str) -> str:
    """Mirrors the discovery DuckDB's own Iceberg REST-catalog client
    already performs at ATTACH time: `GET /v1/config?warehouse=<warehouse>`,
    to resolve Lakekeeper's real per-warehouse REST prefix -- NOT the
    `--warehouse` name itself. Verified live 2026-07-13 against this repo's
    kind cluster: `/v1/config?warehouse=default` returned `overrides.prefix`
    as a warehouse UUID (`2b6351e0-7e14-...`), distinct from the literal
    `"default"` ATTACH's own `warehouse` argument uses (module docstring's
    "fallback_reason disambiguation" section). `overrides` wins over
    `defaults` per the Iceberg REST OpenAPI spec (server-supplied canonical
    values override client-requested ones)."""
    url = f"{catalog_uri.rstrip('/')}/v1/config?warehouse={urllib.parse.quote(warehouse, safe='')}"
    config = _rest_get_json(url, token)
    overrides = config.get("overrides") or {}
    defaults = config.get("defaults") or {}
    prefix = overrides.get("prefix") or defaults.get("prefix")
    if not prefix:
        raise RuntimeError(f"/v1/config response has no usable 'prefix' (overrides or defaults): {config!r}")
    return prefix


def view_sql(catalog_uri: str, warehouse: str, token: str, table: str) -> str | None:
    """The SQL of `lake.contract.<table>` as Trino wrote it into the catalogue: the current version's,
    which is not always the last. None where there is no such view."""
    prefix = rest_catalog_prefix(catalog_uri, warehouse, token)
    url = f"{catalog_uri.rstrip('/')}/v1/{urllib.parse.quote(prefix, safe='')}/namespaces/{CONTRACT_SCHEMA}/views/{table}"
    try:
        metadata = _rest_get_json(url, token)["metadata"]
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None
        raise
    (current,) = [v for v in metadata["versions"] if v["version-id"] == metadata["current-version-id"]]
    (sql,) = [r["sql"] for r in current["representations"] if r.get("dialect", "").lower() == "trino"]
    return sql


def in_duckdbs_words(sql: str) -> str:
    """The types of `CAST(null AS ...)` as DuckDB names them: the one place where the views name types."""

    def renamed(match: re.Match) -> str:
        kind = re.sub(r"(?i)^array\s*\(\s*(\w+)\s*\)$", r"\1[]", match[2])
        return match[1] + re.sub(r"(?i)^timestamp\s*\(\d+\)", "timestamp", kind) + match[3]

    cast = r"(?i)(cast\s*\(\s*null\s+as\s+)(array\s*\(\s*\w+\s*\)|timestamp\s*\(\d+\)(?:\s+with\s+time\s+zone)?)(\s*\))"
    return re.sub(cast, renamed, sql)


def lake_tables(catalog_uri: str, warehouse: str, token: str) -> set[str]:
    """The names of the lake's tables, from the catalogue itself: "not there" and "cannot be read" are
    two things."""
    prefix = rest_catalog_prefix(catalog_uri, warehouse, token)
    url = f"{catalog_uri.rstrip('/')}/v1/{urllib.parse.quote(prefix, safe='')}/namespaces/{SOURCE_SCHEMA}/tables"
    names: set[str] = set()
    page = None
    while True:
        payload = _rest_get_json(url + (f"?pageToken={urllib.parse.quote(page, safe='')}" if page else ""), token)
        names |= {entry["name"] for entry in payload.get("identifiers") or []}
        if not (page := payload.get("next-page-token")):
            return names


def resolve_source(
    con: Any,
    table: str,
    *,
    catalog_uri: str,
    warehouse: str,
    token: str,
) -> tuple[str, str, str | None]:
    """(schema, what to put after FROM, why the contract's names are not to be had).

    The view as DuckDB may read it one day; else the view's SQL from the catalogue; else the table
    in `alice` with its own names. That the table can be read is asked before the catalogue is: with
    neither there is nothing to fall back to, and that is an error."""
    contract_ref = f"{CATALOG_NAME}.{CONTRACT_SCHEMA}.{table}"
    try:
        con.execute(f"SELECT 1 FROM {contract_ref} LIMIT 0")
        return CONTRACT_SCHEMA, contract_ref, None
    except Exception as exc:  # noqa: BLE001 -- any failure means "not readable this way"
        contract_exc = exc

    alice_ref = f"{CATALOG_NAME}.{SOURCE_SCHEMA}.{table}"
    try:
        con.execute(f"SELECT 1 FROM {alice_ref} LIMIT 0")
    except Exception as alice_exc:  # noqa: BLE001 -- neither source is readable: hard error, no fallback possible
        raise RuntimeError(
            f"Both {contract_ref} and {alice_ref} are unreadable via DuckDB's Iceberg "
            f"REST-catalog client -- no usable source for table {table!r}. "
            f"contract error: {contract_exc}. alice error: {alice_exc}."
        ) from alice_exc

    try:
        sql = view_sql(catalog_uri, warehouse, token, table)
        if sql is None:
            reason = (
                "contract view NOT FOUND server-side -- was apply-views run? (docs/runbooks/ingestion-pipeline.md)"
                " Not every table has one."
            )
        else:
            source = f"(\n{in_duckdbs_words(sql)}\n) AS contract_view"
            con.execute(f"SELECT 1 FROM {source} LIMIT 0")
            return CONTRACT_SCHEMA, source, None
    except Exception as exc:  # noqa: BLE001 -- the catalogue or DuckDB: the reason is recorded as it is
        reason = f"the view's SQL could not be had or run: {exc}"
    return SOURCE_SCHEMA, alice_ref, f"{alice_ref}, not {contract_ref}: {reason}"


def current_snapshot(catalog_uri: str, warehouse: str, token: str, table: str) -> tuple[int, datetime]:
    """(id, when it was committed) of the current snapshot of `alice.<table>`: always the SOURCE table
    (module docstring, "Snapshot IDs"). Asked of the catalogue, whose log then has this run and the table."""
    prefix = rest_catalog_prefix(catalog_uri, warehouse, token)
    url = f"{catalog_uri.rstrip('/')}/v1/{urllib.parse.quote(prefix, safe='')}/namespaces/{SOURCE_SCHEMA}/tables/{table}"
    metadata = _rest_get_json(url, token)["metadata"]
    current = metadata.get("current-snapshot-id")
    for snapshot in metadata.get("snapshots") or []:
        if snapshot["snapshot-id"] == current:
            return current, datetime.fromtimestamp(snapshot["timestamp-ms"] / 1000, timezone.utc)
    raise RuntimeError(f"{CATALOG_NAME}.{SOURCE_SCHEMA}.{table} has no snapshots")


def extract_table(
    con: Any,
    table: str,
    output_dir: Path,
    *,
    catalog_uri: str,
    warehouse: str,
    token: str,
    where: str = "",
) -> TableResult:
    schema, source_ref, fallback_reason = resolve_source(
        con, table, catalog_uri=catalog_uri, warehouse=warehouse, token=token
    )

    columns = "*"
    if schema == SOURCE_SCHEMA:  # the lake's own table, without dlt's columns where it has them
        there = {row[0] for row in con.execute(f"DESCRIBE SELECT * FROM {source_ref}").fetchall()}
        if left_out := [name for name in DLT_COLUMNS if name in there]:
            columns = f"* EXCLUDE ({', '.join(left_out)})"  # DuckDB refuses a name the table lacks

    output_file = f"{table}.parquet"
    output_path = output_dir / output_file
    # The nightly may commit while this reads. The manifest has to name the snapshot that is in the file, so
    # it is asked before and after, and the table is read again when it has moved.
    snapshot = current_snapshot(catalog_uri, warehouse, token, table)
    for _ in range(READS_AT_MOST):
        copy_result = con.execute(
            f"COPY (SELECT {columns} FROM {source_ref}{where}) TO '{escape_sql_literal(str(output_path))}' (FORMAT parquet)"
        ).fetchone()
        before, snapshot = snapshot, current_snapshot(catalog_uri, warehouse, token, table)
        if snapshot == before:
            break
        print(f"{table}: the lake was written to meanwhile, reading it again")
    else:
        raise RuntimeError(f"{table} has changed {READS_AT_MOST} times while it was read: try again after the nightly")
    row_count = copy_result[0] if copy_result else 0

    return TableResult(
        table=table,
        source=f"{CATALOG_NAME}.{schema}.{table}",
        source_schema=schema,
        row_count=row_count,
        snapshot_id=snapshot[0],
        output_file=output_file,
        fallback_reason=fallback_reason,
        committed_at=snapshot[1],
        size=output_path.stat().st_size,
        sha256=file_sha256(output_path),
    )


def run(args: argparse.Namespace) -> int:
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    con = connect_catalog(args)
    there = lake_tables(args.catalog_uri, args.warehouse, args.token)
    by_default = args.tables.strip() in ("all", ",".join(DEFAULT_TABLES))
    tables = []
    for name in parse_tables(args.tables):
        if name not in there and by_default and TABLES[name].optional:
            print(f"{name}: not in the lake (yet), left out")
        else:  # asked for by name, or one that every lake has: it is an error if it cannot be read
            tables.append(name)

    jobs, selection = None, None
    conditions = job_conditions(args.from_day, args.to_day, args.job_ids)
    if conditions:
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE selected_jobs AS SELECT job_id FROM {CATALOG_NAME}.{SOURCE_SCHEMA}.job_info "
            f"WHERE {' AND '.join(conditions)}"
        )
        jobs = con.execute("SELECT count(*), min(job_id), max(job_id) FROM selected_jobs").fetchone()
        print(f"{jobs[0]} jobs" + (f", job ids {jobs[1]} to {jobs[2]}" if jobs[0] else ""))
        selection = {
            "from_day": args.from_day and args.from_day.isoformat(),
            "to_day": args.to_day and args.to_day.isoformat(),
            "job_ids": args.job_ids and list(args.job_ids),
            "jobs": jobs[0],
        }

    results = [
        extract_table(
            con,
            t,
            output_dir,
            catalog_uri=args.catalog_uri,
            warehouse=args.warehouse,
            token=args.token,
            where=where_clause(t, args.from_day, args.to_day, jobs),
        )
        for t in tables
    ]

    left_out = {
        name: con.execute(f"SELECT count(*) FROM {CATALOG_NAME}.{SOURCE_SCHEMA}.{name}").fetchone()[0]
        for name in TABLES
        if name in there and name not in tables
    }
    manifest = build_manifest(
        results,
        extracted_at=datetime.now(timezone.utc),
        catalog_uri=args.catalog_uri,
        warehouse=args.warehouse,
        selection=selection,
        left_out=left_out,
        run=RUN,
    )
    manifest_path = output_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")

    for r in results:
        print(f"{r.table}: {r.row_count} rows from {r.source} (snapshot {r.snapshot_id}) -> {r.output_file}")
    for name, rows in left_out.items():
        print(f"left out: {name}, {rows} rows in all ({TABLES[name].what}); add it with --tables")
    print(f"manifest: {manifest_path} (run {RUN})")
    if own := [r.table for r in results if r.fallback_reason]:
        print(
            f"WARNING: the columns have the lake's own names, not the contract's, in: {', '.join(own)} "
            "(why: fallback_reason in manifest.json)",
            file=sys.stderr,
        )
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    return run(args)


if __name__ == "__main__":
    raise SystemExit(main())
