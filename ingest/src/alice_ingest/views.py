"""alice-ingest apply-views: idempotent `CREATE OR REPLACE VIEW` DDL that
restores the ML consumer's dtypes-contract column spellings over the
dlt-normalized `alice.*` Iceberg tables (Plan 3 Task 2, design D-served-
contract).

View-storage decision (Step 1, decided by evidence -- brief: "Determine the
view-storage path... RECORD the evidence and chosen path")
--------------------------------------------------------------------------
CHOSEN: Iceberg REST-catalog views, stored in a dedicated schema
`lake.contract`, applied by this idempotent CLI subcommand. NO fallback
(nightly-CronWorkflow-step re-apply) is needed.

Evidence (verified live against this kind cluster, Lakekeeper 0.12.2 +
Trino 476, 2026-07-12, via a throwaway in-cluster probe pod using this same
image + the REST protocol this module implements):

  1. `CREATE SCHEMA IF NOT EXISTS lake.contract` succeeded.
  2. `CREATE OR REPLACE VIEW lake.contract.probe AS SELECT 1 AS x` succeeded.
  3. `SELECT * FROM lake.contract.probe` (same pod, same session) returned
     `[[1]]`.
  4. Persistence proof (the actual bar the brief sets: "create + select-back
     AFTER Trino restart"): `kubectl -n trino rollout restart
     deploy/trino-coordinator` (full pod replacement, fresh JVM, no
     in-memory session cache), THEN a BRAND NEW probe pod ran
     `SELECT * FROM lake.contract.probe` and again got `[[1]]`; `SHOW
     SCHEMAS FROM lake` listed `contract` alongside `alice`. This proves the
     view definition is held server-side by Lakekeeper's REST catalog (the
     only thing that survived the restart), not by anything cached in the
     old coordinator process.
  5. The probe schema/view were dropped afterward (`DROP VIEW IF EXISTS
     lake.contract.probe`) -- `apply_views()` below creates the real
     contract views fresh.

Conclusion: Lakekeeper 0.12.2 DOES implement the Iceberg REST view
endpoints Trino's Iceberg connector needs, contrary to the plan's stated
risk ("Lakekeeper 0.12.2 view support unknown"). The Global Constraints
fallback path (views applied as a nightly CronWorkflow step) is documented
here as NOT taken, and is not implemented.

Trino REST client (Step 3)
--------------------------------------------------------------------------
Minimal statement-polling client: `POST /v1/statement`, then follow
`nextUri` (GET) until the response has no `nextUri` left, collecting `data`
along the way; an `error` field at any point raises `TrinoQueryError`. Same
protocol shape already proven working by hack/kind-verify.sh's existing
Trino probes (https://trino.io/docs/current/develop/client-protocol.html).
No `trino-python-client` dependency -- `requests` is already pinned
(ingest/pyproject.toml), keeping the image's dependency surface unchanged.
This client is built once here and is the seam Task 3's `run_trino_
maintenance()` reuses (plan's Self-Review: "Trino client built once (T2)
reused (T3)").

DDL builder (Step 3)
--------------------------------------------------------------------------
`build_view_ddl()` renders one `CREATE OR REPLACE VIEW` from a
`{contract_name: dlt_name_or_None}` mapping (`alice_ingest.contract_columns`
-- see that module's docstring for how the mapping itself was derived and
verified). EVERY identifier is double-quoted, including already-lowercase
ones (job_info/trace's identity columns): contract names are mixed-case
(brief: "Mixed-case contract identifiers need double-quoting in DDL") and
quoting the lowercase ones too keeps the builder's logic uniform rather than
branching on "does this one actually need it". A `None` mapping value
renders as `CAST(NULL AS <null_type>) AS "<ContractName>"` with an inline
`--` comment (no live dlt counterpart); trailing `passthrough` columns are
appended, unaliased, under their own (already-valid) dlt names.

Drift detection (review fix -- "the silent-NULL trap")
--------------------------------------------------------------------------
`contract_columns.py` is a STATIC mapping, generated once against the kind
fixture's live schema (2026-07-12): only 12 of `mon_jdls_parsed`'s 66 JDL
contract fields have a live `jdl__*` counterpart today, so 54 render as
typed NULLs. At Plan-4 cutover, dlt's `schema_contract={"columns": "evolve",
...}` (pipeline.py) will let production JDLs grow NEW `jdl__*` columns that
this static mapping has never seen. Without detection, `lake.contract.
mon_jdls_parsed` would keep silently serving a typed NULL for a field whose
real, live data has started arriving on `lake.alice.mon_jdls_parsed` right
next to it -- wrong, and silent.

`check_table_drift()`/`check_drift()` run `SHOW COLUMNS FROM lake.alice.
<table>` (the SOURCE table apply_views() selects FROM, not the contract
VIEW -- the view's own column set is fixed by construction and would never
show drift against itself) and diff the live column names against
everything this module already accounts for: every mapped `dlt_name` in
`TABLE_SPECS[table].columns`, that table's `passthrough` tuple,
`DLT_METADATA_COLUMNS` (`_dlt_load_id`/`_dlt_id` -- checked independently of
any one table's passthrough tuple, so tables with an empty passthrough
today, like job_info/trace, still get a correct baseline), and
`KNOWN_NON_CONTRACT_HELPERS` (`jdl_parse_ok`/`full_jdl_raw`/`full_jdl` --
`parse_jdl`/pipeline bookkeeping columns, same reasoning). Anything left
over is classified by name: a live `jdl__*` column is ACTIONABLE drift
(contract_columns.py needs regenerating -- real base data exists with no
contract mapping to surface it); any other column somebody has to decide
about, too (the fetcher and the collector add some), but it never makes
`--strict` fail.

A column of `_TableSpec.later` that the lake does not have yet is neither: the
view serves it as a NULL of its type until the lake has it. One that the view in
place already reads from the table, and that is gone, is a broken contract.

`run()` calls `check_drift()` once, after `apply_views()` has applied all
the views, and prints one line per table with actionable drift:
`WARNING: unmapped jdl__ columns present live in lake.alice.<table>
(contract regeneration needed): [name:type, ...]` to stderr -- INCLUDING
each column's live TYPE (so a future non-varchar arrival, e.g. `bigint`
where every column mapped today is `varchar`, is visible without a second
query). Other columns have a WARNING of their own, which asks for a decision, and
never affect the exit code. On kind today this prints nothing: the fixture's 12
live `jdl__*` columns are all mapped, so `check_drift()` finds zero
actionable drift on any table -- the warning path only fires
on real drift (verified live, this task).

`--strict` (CLI: `alice-ingest apply-views --strict`, wired through
pipeline.py's argparse, `run(env, strict=True)` here): identical detection,
but any actionable jdl__ drift makes `run()` return exit code 2 instead of
0. Plan 4's cutover will run `apply-views --strict` as its gate -- a fresh
production JDL vocabulary silently NULL-ing a real field must block the
cutover, not just log a warning nobody reads. Non-strict `apply-views` (the
default, and everything before Plan 4) never fails the process over drift;
it only reports it.

Type variants
--------------------------------------------------------------------------
When a value does not fit a column's type, dlt can put it into a second column,
`<column>__v_<type>`. The view would go on serving the first one, with NULL for
every row whose value went to the second. So a variant of a column the views use
is a broken contract in every mode: no view is touched, exit code 2.

A table that may not be there
--------------------------------------------------------------------------
The lake has `trace_usage` and `trace_text` once `landing` does, and `landing` can be without them.
Where the lake does not have it there is no view for it, in either mode, and
nothing is wrong.

First use: columns nobody has seen yet
--------------------------------------------------------------------------
dlt creates a `jdl__*` column when the first JDL with that field arrives, so
after the first nightly the rare fields of the mapping are not there, and by
default this command then creates no view at all. For these first nights there is
`APPLY_VIEWS_ALLOW_UNSEEN=true` (`ingest.allowUnseenFields` in the orchestration
chart). It works table by table (`plan_table()`):

- A contract field whose `jdl__*` column does not exist yet is served as a typed
  NULL, like the fields the mapping already marks as never seen, and is named in a
  WARNING. An unseen `jdl__*` column outside the contract is left out and named.
- "Not seen yet" is checked against the view that is in place: a column that view
  already serves has been seen. It must not turn into NULL (or disappear), however
  that came about, so the contract is then broken.
- Also broken: the table is missing; a column is missing that is not `jdl__*` (the
  pipeline creates those for every table); one of `UNIVERSAL_JDL_COLUMNS` is
  missing (in every production JDL: without them parsing is broken, which happened
  in the dress rehearsal); a column is there under a slightly different spelling.
- A broken contract leaves the view in place alone and exits 2. The other tables'
  views are still applied.

A NULL goes stale the day the field first arrives, so while this mode is on the
command has to run after every nightly: the mapping still names the column, and
the next run picks it up. `--strict` exits 2 while anything is unseen.
"""

from __future__ import annotations

import re
import sys
import time
from dataclasses import dataclass, field, replace
from typing import Any, Mapping, Sequence

import requests

from alice_ingest import runs, tracing
from alice_ingest.contract_columns import (
    JOB_INFO_COLUMNS,
    JOB_INFO_LATER,
    JOB_INFO_PASSTHROUGH,
    JOB_STATUS_CHANGES_COLUMNS,
    MON_JDLS_PARSED_COLUMNS,
    MON_JDLS_PARSED_NULL_TYPE,
    MON_JDLS_PARSED_PASSTHROUGH,
    TRACE_COLUMNS,
    TRACE_PASSTHROUGH,
    TRACE_TEXT_COLUMNS,
    TRACE_USAGE_COLUMNS,
    TRACE_USAGE_LATER,
)

CATALOG = "lake"
SOURCE_SCHEMA = "alice"
CONTRACT_SCHEMA = "contract"
DEFAULT_NULL_TYPE = "VARCHAR"

# External review (v0.4.1 low-severity fix): every identifier build_view_ddl
# interpolates into DDL text (table name, contract names, dlt names -- mapped
# and passthrough, null_type) is double-quoted but not escaped. Today they
# all come from contract_columns.py (repo-controlled), so this isn't an
# external-input vulnerability -- but that mapping is REGENERATED from
# production data at cutover (has already happened once), and a future
# regeneration could hand back a name containing a quote, producing
# malformed or injected DDL. Validated, not escaped: fails loudly at
# DDL-build time (naming the offending value) rather than silently in the
# database. ASCII letters/digits/underscore only, must not start with a
# digit -- matches every identifier this repo's real, production-derived
# mapping contains (verified: contract_columns.py's 92 mapped/passthrough
# names, longest 32 chars). A future non-bare null_type (e.g. `VARCHAR(255)`)
# would need this pattern widened deliberately; that's a real tradeoff of
# validating over escaping, not an oversight.
_SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
# A type such as INTEGER, ARRAY(REAL) or TIMESTAMP(6) WITH TIME ZONE.
_SAFE_TYPE = re.compile(r"^(ARRAY\([A-Z]+\)|[A-Z]+(\([0-9]+\))?( WITH TIME ZONE)?)$")
_MAX_IDENTIFIER_LENGTH = 128


def _check_ident(kind: str, name: str) -> str:
    """Return `name` unchanged if it is a safe SQL identifier; raise
    `ValueError` naming both the offending value and which role it was
    playing (`kind`, e.g. "contract_name", "dlt_name", "table"), otherwise."""
    if not isinstance(name, str) or not _SAFE_IDENTIFIER.match(name) or len(name) > _MAX_IDENTIFIER_LENGTH:
        raise ValueError(f"unsafe SQL identifier for {kind}: {name!r}")
    return name


# --------------------------------------------------------------------------
# Minimal Trino REST statement-polling client.
# --------------------------------------------------------------------------


class TrinoQueryError(RuntimeError):
    """Raised when a Trino statement's JSON response carries an `error`
    field, at any point in the POST/GET(nextUri) chain."""


def _operation(sql: str) -> str:
    """What a statement does, the name of its span: its first word, where it is one of those that are sent. Never
    anything else of it."""
    word = (sql.split(None, 1) or [""])[0].upper()
    word = {"WITH": "SELECT"}.get(word, word)
    return word if word in ("SELECT", "SHOW", "ALTER", "CREATE", "DROP", "DESCRIBE") else "QUERY"



def _query_id(result: dict) -> str | None:
    """Trino's number of a query, out of its first answer
    (https://trino.io/docs/current/develop/client-protocol.html); None for what does not look like one."""
    found = result.get("id")
    return found if isinstance(found, str) and re.fullmatch(r"[0-9a-z_]{1,64}", found) else None


@dataclass(frozen=True)
class TrinoClient:
    """`base_uri` e.g. `http://trino.trino.svc:8080` (no trailing
    `/v1/statement` -- appended here), matching TRINO_URI's env-var
    contract (module docstring / pipeline.py's env-var table)."""

    base_uri: str
    user: str = "alice-ingest"
    timeout: float = 30.0

    def run(self, sql: str, poll_interval: float = 1.0, missing_ok: bool = False) -> list[list[Any]]:
        """`missing_ok`: the table may be missing, and then the question has not failed, for its span. The caller
        hears of it all the same."""
        headers = {"X-Trino-User": self.user, "Content-Type": "text/plain"}
        # For Trino's list of queries: which step asks, of which run (https://trino.io/docs/current/develop/
        # client-protocol.html#client-request-headers). The names are from the chart and the CLI.
        if asking := runs.who():
            step, run = asking
            headers |= {"X-Trino-Source": f"{self.user}/{step}", "X-Trino-Client-Tags": f"run={run}"}
        # A span of the question, the service graph's edge to Trino. Trino's own spans of it are a trace of their own,
        # found by `trino.query_id`, which both have: no `traceparent` goes along. Under ours they made the trace of a
        # night 8,637 spans long, 7,830 of them Trino's: nobody could open it, and Tempo died of trying (1 January 2027).
        with tracing.span(_operation(sql), peer=tracing.TRINO) as question:
            try:
                return self._ask(sql, headers, poll_interval, question)
            except TrinoQueryError as exc:
                if not (missing_ok and _is_missing_table(exc)):
                    raise
                missing = exc
        raise missing  # outside the span, which has not failed

    def _ask(self, sql: str, headers: dict, poll_interval: float, question) -> list[list[Any]]:
        resp = requests.post(
            f"{self.base_uri}/v1/statement", data=sql, headers=headers, timeout=self.timeout
        )
        resp.raise_for_status()
        result = resp.json()
        tracing.note(question, query_id=_query_id(result))
        rows: list[list[Any]] = []
        while True:
            if "error" in result:
                raise TrinoQueryError(str(result["error"]))
            rows.extend(result.get("data") or [])
            next_uri = result.get("nextUri")
            if not next_uri:
                return rows
            time.sleep(poll_interval)
            resp = requests.get(next_uri, timeout=self.timeout)
            resp.raise_for_status()
            result = resp.json()


# --------------------------------------------------------------------------
# DDL builder.
# --------------------------------------------------------------------------


def build_view_ddl(
    table: str,
    columns: Mapping[str, str | None],
    *,
    null_type: str = DEFAULT_NULL_TYPE,
    passthrough: tuple[str, ...] = (),
    null_types: Mapping[str, str] | None = None,
) -> str:
    """`CREATE OR REPLACE VIEW lake.contract.<table>` selecting from
    `lake.alice.<table>`, per this module's docstring. Raises `ValueError`
    if there is nothing to select at all (an empty mapping AND no
    passthrough columns -- a real view can't have zero columns), or if any
    identifier (`table`, a `columns` key/value, a `passthrough` entry, or
    `null_type`) fails `_check_ident`'s safe-identifier check (see that
    function's module-level comment) -- validated up front, in its own
    pass, before any DDL text is built, so a rejection never hands back a
    half-built statement.

    Comma placement is load-bearing here, not cosmetic: a trailing SQL `--`
    comment runs to end-of-line, so a comma placed AFTER the comment (e.g.
    joining lines with `",\\n"` when the expression itself already ends in
    a comment) is silently swallowed INTO the comment and never reaches the
    parser -- verified live against this cluster's Trino 476 (SYNTAX_ERROR:
    "mismatched input 'CAST'", the next line's leading token, because the
    previous line's separating comma had vanished). Every expression here is
    therefore built comma-first, comment-last, and lines are joined with a
    plain newline (no comma injected by the join itself).
    """
    _check_ident("table", table)
    _check_ident("null_type", null_type)
    null_types = null_types or {}
    if unsafe := [kind for kind in null_types.values() if not _SAFE_TYPE.match(kind)]:
        raise ValueError(f"unsafe SQL type for a NULL column: {unsafe[0]!r}")
    for contract_name, dlt_name in columns.items():
        _check_ident("contract_name", contract_name)
        if dlt_name is not None:
            _check_ident("dlt_name", dlt_name)
    for dlt_name in passthrough:
        _check_ident("passthrough dlt_name", dlt_name)

    exprs: list[str] = []
    for contract_name, dlt_name in columns.items():
        if dlt_name is None:
            kind = null_types.get(contract_name, null_type)
            exprs.append((f'CAST(NULL AS {kind}) AS "{contract_name}"', "no dlt counterpart in the live schema"))
        else:
            exprs.append((f'"{dlt_name}" AS "{contract_name}"', None))
    for dlt_name in passthrough:
        exprs.append((f'"{dlt_name}"', None))

    if not exprs:
        raise ValueError(f"{table}: no columns to select (empty mapping and no passthrough)")

    select_lines = []
    last = len(exprs) - 1
    for i, (expr, comment) in enumerate(exprs):
        line = f"    {expr}{',' if i != last else ''}"
        if comment:
            line += f" -- {comment}"
        select_lines.append(line)

    select_clause = "\n".join(select_lines)
    return (
        f"CREATE OR REPLACE VIEW {CATALOG}.{CONTRACT_SCHEMA}.{table} AS\n"
        f"SELECT\n{select_clause}\n"
        f"FROM {CATALOG}.{SOURCE_SCHEMA}.{table}"
    )


@dataclass(frozen=True)
class _TableSpec:
    columns: Mapping[str, str | None]
    passthrough: tuple[str, ...] = ()
    null_type: str = DEFAULT_NULL_TYPE
    #: the lake may be without the table: then there is no view, and nothing is wrong
    optional: bool = False
    #: {contract field: Trino type} for columns that the lake may not have yet: NULL until then
    later: Mapping[str, str] = field(default_factory=dict)


# Declaration order drives apply_views()'s CREATE VIEW order (and therefore
# run()'s per-table print order) -- job_info, trace, mon_jdls_parsed, matching
# the brief's Interfaces line and pipeline.py's run_nightly() table order.
TABLE_SPECS: dict[str, _TableSpec] = {
    "job_info": _TableSpec(columns=JOB_INFO_COLUMNS, passthrough=JOB_INFO_PASSTHROUGH, later=JOB_INFO_LATER),
    "trace": _TableSpec(columns=TRACE_COLUMNS, passthrough=TRACE_PASSTHROUGH),
    "mon_jdls_parsed": _TableSpec(
        columns=MON_JDLS_PARSED_COLUMNS,
        passthrough=MON_JDLS_PARSED_PASSTHROUGH,
        null_type=MON_JDLS_PARSED_NULL_TYPE,
    ),
    # The lake has them once `landing` does (pipeline.py, OPTIONAL_TABLES).
    "trace_usage": _TableSpec(columns=TRACE_USAGE_COLUMNS, optional=True, later=TRACE_USAGE_LATER),
    "trace_text": _TableSpec(columns=TRACE_TEXT_COLUMNS, optional=True),
    # And job_status_changes likewise (events.py).
    "job_status_changes": _TableSpec(columns=JOB_STATUS_CHANGES_COLUMNS, optional=True),
}


def _view_ddl(table: str, spec: _TableSpec) -> str:
    return build_view_ddl(
        table, spec.columns, null_type=spec.null_type, passthrough=spec.passthrough, null_types=spec.later
    )


def _as_far_as_there(table: str, not_yet: tuple[str, ...]) -> _TableSpec:
    """The table's spec with the columns that the lake does not have yet as NULL; says so."""
    spec = TABLE_SPECS[table]
    if not not_yet:
        return spec
    print(f"{CATALOG}.{CONTRACT_SCHEMA}.{table} serves NULL for column(s) the lake does not have yet: [{', '.join(not_yet)}]")
    return replace(spec, columns={name: None if column in not_yet else column for name, column in spec.columns.items()})


def apply_views(client: TrinoClient, specs: Mapping[str, _TableSpec] | None = None) -> list[str]:
    """Idempotently (CREATE OR REPLACE) apply every contract view, after
    ensuring the `lake.contract` schema exists. Returns the list of
    CREATE-VIEW DDL statements executed, for `specs` (`TABLE_SPECS`
    without it), in that order (`client`
    is any object exposing `.run(sql)` -- a `TrinoClient` in production, a
    fake in tests, matching this repo's established Protocol-fake seam
    pattern, e.g. retention.py's `IcebergPresenceCatalog`)."""
    client.run(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{CONTRACT_SCHEMA}")
    executed: list[str] = []
    for table, spec in (TABLE_SPECS if specs is None else specs).items():
        ddl = _view_ddl(table, spec)
        client.run(ddl)
        executed.append(ddl)
        runs.put("", "views", len(executed))  # counted as they are applied
    return executed


# --------------------------------------------------------------------------
# First use (module docstring, "First use: columns nobody has seen yet").
# --------------------------------------------------------------------------

ALLOW_UNSEEN_ENV = "APPLY_VIEWS_ALLOW_UNSEEN"

# Four of the 12 fields that were in all 146,896 production JDLs of the
# 2026-07-13 sample (the four that note names).
UNIVERSAL_JDL_COLUMNS: tuple[str, ...] = ("jdl__cpu_cores", "jdl__executable", "jdl__ttl", "jdl__user")


@dataclass(frozen=True)
class TablePlan:
    """What to do with one contract view: `spec` is the mapping reduced to the
    columns that exist, `unseen` the contract fields it serves as NULL, `left_out`
    the other columns it does without. With `broken` (the reasons) set, the view
    must not be touched."""

    table: str
    spec: _TableSpec
    unseen: tuple[str, ...] = ()
    left_out: tuple[str, ...] = ()
    broken: tuple[str, ...] = ()


def _spelling(name: str) -> str:
    return name.replace("_", "").lower()


def _type_variants(spec: _TableSpec, drift: "DriftResult") -> list[str]:
    """Live columns that hold a part of the values of a column the view uses."""
    used = [column for column in spec.columns.values() if column is not None] + list(spec.passthrough)
    live = [name for name, _type in drift.unmapped_jdl_columns + drift.other_unmapped_columns]
    return [name for name in live if any(name.startswith(f"{column}__v_") for column in used)]


def existing_views(client: Any) -> dict[str, str]:
    """{view: its SQL} of the contract schema, which has to exist."""
    return {
        name: definition
        for name, definition in client.run(
            f"SELECT table_name, view_definition FROM {CATALOG}.information_schema.views "
            f"WHERE table_schema = '{CONTRACT_SCHEMA}'"
        )
    }


def _serves(view_definition: str, column: str) -> bool:
    # A column that was unseen is not in the SQL at all, only its contract name is.
    return re.search(rf"(?<!\w){re.escape(column)}(?!\w)", view_definition) is not None


def _served_and_gone(view_definition: str, spec: _TableSpec, not_yet: tuple[str, ...]) -> list[str]:
    """Columns of `later` that the view in place reads from the table, which has them no more:
    not "not yet", but gone."""
    fields = {column: field_ for field_, column in spec.columns.items()}

    def stands_in(name: str) -> bool:  # a NULL under the column's own name, as we write it or Trino gives it back
        return re.search(rf'cast\s*\(\s*null\s+as\s[^,]*?\)\s*(as\s+)?"?{re.escape(name)}(?!\w)',
                         view_definition, re.IGNORECASE) is not None

    return [name for name in not_yet if _serves(view_definition, name) and not stands_in(fields[name])]


def plan_table(
    spec: _TableSpec, drift: "DriftResult", view_definition: str = "", whole: _TableSpec | None = None
) -> TablePlan:
    """`whole`: the spec with every column it has, where `spec` is already without some."""
    unmapped = {_spelling(name): name for name, _type in drift.unmapped_jdl_columns}
    whole = whole or spec
    broken = [f"{name} holds values of another type" for name in _type_variants(whole, drift)]
    broken += [
        f"{name} is missing, and the view in place serves it"
        for name in _served_and_gone(view_definition, whole, drift.not_yet)
    ]
    for name in drift.missing_mapped_columns:
        if not name.startswith("jdl__"):
            broken.append(f"{name} is missing")
        elif name in UNIVERSAL_JDL_COLUMNS:
            broken.append(f"{name} is missing, and every JDL has it")
        elif _serves(view_definition, name):
            broken.append(f"{name} is missing, and the view in place serves it")
        elif _spelling(name) in unmapped:
            broken.append(f"{name} is missing, but {unmapped[_spelling(name)]} exists")
    missing = set(drift.missing_mapped_columns)
    return TablePlan(
        table=drift.table,
        spec=_TableSpec(
            columns={field: None if column in missing else column for field, column in spec.columns.items()},
            passthrough=tuple(column for column in spec.passthrough if column not in missing),
            null_type=spec.null_type,
            later=spec.later,
        ),
        unseen=tuple(field for field, column in spec.columns.items() if column in missing),
        left_out=tuple(column for column in spec.passthrough if column in missing),
        broken=tuple(broken),
    )


def _is_missing_table(error: TrinoQueryError) -> bool:
    return any(name in str(error) for name in ("TABLE_NOT_FOUND", "SCHEMA_NOT_FOUND"))


def _not_there_yet(table: str, error: TrinoQueryError) -> bool:
    """An optional table that the lake does not have; says so."""
    if not (TABLE_SPECS[table].optional and _is_missing_table(error)):
        return False
    print(f"no view {CATALOG}.{CONTRACT_SCHEMA}.{table}: {CATALOG}.{SOURCE_SCHEMA}.{table} does not exist (yet)")
    return True


def apply_seen_columns(client: Any, strict: bool = False) -> int:
    """`run()` with APPLY_VIEWS_ALLOW_UNSEEN=true; returns the exit code."""
    plans: list[TablePlan] = []
    drift_results: list[DriftResult] = []
    # First, also if no view can be applied: Trino answers the question for the
    # views of a schema that does not exist with an internal error.
    client.run(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{CONTRACT_SCHEMA}")
    in_place = existing_views(client)
    for table, spec in TABLE_SPECS.items():
        try:
            drift = check_table_drift(client, table, spec)
        except TrinoQueryError as exc:
            if not _is_missing_table(exc):
                raise
            # With a view in place it is not "yet": the table is gone from under it.
            if table in in_place or not _not_there_yet(table, exc):
                plans.append(TablePlan(table, spec, broken=(f"{CATALOG}.{SOURCE_SCHEMA}.{table} does not exist",)))
            continue
        plans.append(plan_table(_as_far_as_there(table, drift.not_yet), drift, in_place.get(table, ""), whole=spec))
        # The missing columns are reported below, by what they mean here.
        drift_results.append(replace(drift, missing_mapped_columns=()))
    any_jdl_drift = _report_drift(drift_results)

    sound = [plan for plan in plans if not plan.broken]
    applied = 0
    runs.put("", "views", applied)  # those that were, one by one
    for plan in plans:
        runs.put(plan.table, "unseen", len(plan.unseen) + len(plan.left_out))  # contract fields, and beside it
        view = f"{CATALOG}.{CONTRACT_SCHEMA}.{plan.table}"
        if plan.broken:
            print(f"ERROR: {view} NOT applied, contract broken: {'; '.join(plan.broken)}", file=sys.stderr)
            continue
        client.run(_view_ddl(plan.table, plan.spec))
        applied += 1
        runs.put("", "views", applied)
        print(f"CONTRACT VIEW applied: {view}")
        if plan.unseen:
            print(
                f"WARNING: {view} serves NULL for {len(plan.unseen)} contract field(s) no job has had yet: "
                f"[{', '.join(plan.unseen)}]",
                file=sys.stderr,
            )
        if plan.left_out:
            print(
                f"WARNING: {view} is without {len(plan.left_out)} column(s) outside the contract that no job has "
                f"had yet: [{', '.join(plan.left_out)}]",
                file=sys.stderr,
            )
    print(f"apply-views: {len(sound)} of {len(plans)} view(s) applied")

    if len(sound) < len(plans):
        return 2
    return 2 if strict and (any_jdl_drift or any(plan.unseen or plan.left_out for plan in plans)) else 0


# --------------------------------------------------------------------------
# Drift detection (module docstring, "Drift detection -- the silent-NULL
# trap"). Diffs `SHOW COLUMNS FROM lake.alice.<table>` against everything
# TABLE_SPECS already accounts for; a live `jdl__*` column left over is
# actionable drift, anything else waits for somebody to decide.
# --------------------------------------------------------------------------

# dlt's own per-load metadata columns -- checked independently of any one
# table's `passthrough` tuple so job_info/trace (empty passthrough today)
# still get a correct baseline if either ever grows these.
DLT_METADATA_COLUMNS: tuple[str, ...] = ("_dlt_load_id", "_dlt_id")

# Non-contract pipeline/parser bookkeeping columns that legitimately live on
# `lake.alice.*` tables without ever belonging in the ML consumer's dtypes
# contract (contract_columns.py's MON_JDLS_PARSED_PASSTHROUGH comment).
# Listed again here, independent of any one table's passthrough tuple, for
# the same reason as DLT_METADATA_COLUMNS above. `lpmjobtypeid` and `priority` are left
# out of the views on purpose (contract_columns.py).
KNOWN_NON_CONTRACT_HELPERS: tuple[str, ...] = ("jdl_parse_ok", "full_jdl_raw", "full_jdl", "lpmjobtypeid", "priority")


@dataclass(frozen=True)
class DriftResult:
    """One table's `SHOW COLUMNS FROM lake.alice.<table>` diffed against
    everything this module currently accounts for. `unmapped_jdl_columns`
    and `missing_mapped_columns` are the actionable ones (contract_columns.py
    needs regenerating); `other_unmapped_columns` wait for a decision, and never
    cause `--strict` to fail (module docstring).

    `missing_mapped_columns` is the SUBTRACTIVE direction, added after the
    2026-07-13 production-data dress rehearsal: a mapped or passthrough
    column that does NOT exist on the live table (fixture-era mapping vs a
    freshly-reset, production-fed schema). Unlike additive drift, this one
    makes the view DDL un-appliable outright -- Trino rejects the CREATE
    with COLUMN_NOT_FOUND -- which previously surfaced as a raw traceback
    from `apply_views()` before drift detection ever ran (research/
    2026-07-13_production-data-dress-rehearsal.md)."""

    table: str
    unmapped_jdl_columns: tuple[tuple[str, str], ...] = ()
    other_unmapped_columns: tuple[tuple[str, str], ...] = ()
    missing_mapped_columns: tuple[str, ...] = ()
    #: of `_TableSpec.later`: not in the lake yet, which is nothing wrong
    not_yet: tuple[str, ...] = ()

    @property
    def has_jdl_drift(self) -> bool:
        return bool(self.unmapped_jdl_columns)

    @property
    def has_missing_mapped(self) -> bool:
        return bool(self.missing_mapped_columns)


def _known_live_columns(spec: _TableSpec) -> set[str]:
    mapped = {dlt_name for dlt_name in spec.columns.values() if dlt_name is not None}
    return mapped | set(spec.passthrough) | set(DLT_METADATA_COLUMNS) | set(KNOWN_NON_CONTRACT_HELPERS)


def check_table_drift(client: Any, table: str, spec: _TableSpec) -> DriftResult:
    """Runs `SHOW COLUMNS FROM lake.alice.<table>` (the SOURCE table, not
    the contract view -- module docstring) and classifies BOTH drift
    directions: every live column not already accounted for by `spec`
    (a `jdl__*` name is actionable drift, anything else informational),
    and every `spec`-referenced column the live table lacks (actionable:
    the view DDL would select a nonexistent column)."""
    rows = client.run(f"SHOW COLUMNS FROM {CATALOG}.{SOURCE_SCHEMA}.{table}", missing_ok=spec.optional)
    known = _known_live_columns(spec)
    live_names = {row[0] for row in rows}
    unmapped_jdl: list[tuple[str, str]] = []
    other_unmapped: list[tuple[str, str]] = []
    for row in rows:
        name, col_type = row[0], row[1]
        if name in known:
            continue
        (unmapped_jdl if name.startswith("jdl__") else other_unmapped).append((name, col_type))
    # Subtractive direction: only columns the view DDL actually SELECTs
    # (mapped targets + passthrough) can break it -- DLT_METADATA_COLUMNS /
    # KNOWN_NON_CONTRACT_HELPERS entries outside `spec.passthrough` are
    # never referenced by build_view_ddl and so never belong here.
    ddl_referenced = [v for v in spec.columns.values() if v is not None] + list(spec.passthrough)
    missing = tuple(name for name in ddl_referenced if name not in live_names)
    later = {spec.columns[name] for name in spec.later}
    return DriftResult(
        table=table,
        unmapped_jdl_columns=tuple(unmapped_jdl),
        other_unmapped_columns=tuple(other_unmapped),
        missing_mapped_columns=tuple(name for name in missing if name not in later),
        not_yet=tuple(name for name in missing if name in later),
    )


def check_drift(client: Any) -> list[DriftResult]:
    """One `DriftResult` per `TABLE_SPECS` entry, in declaration order; none for
    an optional table that is not there."""
    results = []
    for table, spec in TABLE_SPECS.items():
        try:
            results.append(check_table_drift(client, table, spec))
        except TrinoQueryError as exc:
            if not _not_there_yet(table, exc):
                raise
    return results


def _report_drift(results: list[DriftResult]) -> bool:
    """Prints a `WARNING` line per table with unmapped live columns
    (module docstring's exact message shape) to stderr. Returns True iff any
    table has actionable jdl__ drift -- the only condition `--strict` acts
    on."""
    any_jdl_drift = False
    for result in results:
        runs.put(result.table, "unmapped", len(result.unmapped_jdl_columns) + len(result.other_unmapped_columns))
        if result.unmapped_jdl_columns:
            any_jdl_drift = True
            cols = ", ".join(f"{name}:{col_type}" for name, col_type in result.unmapped_jdl_columns)
            print(
                f"WARNING: unmapped jdl__ columns present live in "
                f"{CATALOG}.{SOURCE_SCHEMA}.{result.table} (contract regeneration "
                f"needed): [{cols}]",
                file=sys.stderr,
            )
        if result.missing_mapped_columns:
            cols = ", ".join(result.missing_mapped_columns)
            print(
                f"WARNING: mapped columns missing from live schema in "
                f"{CATALOG}.{SOURCE_SCHEMA}.{result.table} (contract regeneration "
                f"needed; view DDL cannot be applied): [{cols}]",
                file=sys.stderr,
            )
        if result.other_unmapped_columns:
            cols = ", ".join(f"{name}:{col_type}" for name, col_type in result.other_unmapped_columns)
            print(
                f"WARNING: {CATALOG}.{CONTRACT_SCHEMA}.{result.table} does not serve column(s) that "
                f"{CATALOG}.{SOURCE_SCHEMA}.{result.table} has: [{cols}]. Not drift, but somebody has to decide "
                f"whether it should (contract_columns.py)",
                file=sys.stderr,
            )
    return any_jdl_drift


def run(env: Mapping[str, str], strict: bool = False) -> int:
    """Entry point wired from pipeline.py's `apply-views` CLI command
    (env-var contract: TRINO_URI, e.g. `http://trino.trino.svc:8080`,
    added to `ingest-env` by hack/kind-up.sh).

    `strict=True` (CLI: `apply-views --strict`) turns actionable jdl__
    drift (module docstring, "Drift detection") into exit code 2 instead of
    a warning -- the Plan 4 cutover gate.

    Drift is checked BEFORE the DDL is applied (order flipped by the
    2026-07-13 dress-rehearsal fix): subtractive drift (mapped columns
    missing live -- DriftResult.missing_mapped_columns) makes the CREATE
    VIEW statements themselves un-appliable, so attempting them first
    could only ever produce a raw Trino COLUMN_NOT_FOUND traceback. When
    any table has missing mapped columns, this reports the drift and exits
    2 in BOTH modes without touching any DDL -- a non-strict exit 0 would
    misreport 'views applied' for views that were never applied. Additive
    drift keeps its existing semantics (warn + exit 0 non-strict, exit 2
    strict) and never blocks the DDL.

    `APPLY_VIEWS_ALLOW_UNSEEN=true` in `env` replaces all of this with the
    per-table behaviour of `apply_seen_columns()` (module docstring, "First
    use")."""
    trino_uri = env.get("TRINO_URI")
    if not trino_uri:
        raise SystemExit("alice-ingest: required env var TRINO_URI is not set")

    client = TrinoClient(base_uri=trino_uri.rstrip("/"))
    if env.get(ALLOW_UNSEEN_ENV) == "true":
        return apply_seen_columns(client, strict=strict)
    runs.put("", "views", 0)  # until they are applied
    drift_results = check_drift(client)
    for result in drift_results:
        runs.put(result.table, "unseen", len(result.missing_mapped_columns))
    any_missing_mapped = any(r.has_missing_mapped for r in drift_results)
    any_jdl_drift = _report_drift(drift_results)
    if any_missing_mapped:
        print(
            "apply-views: ABORTED before DDL -- mapped columns missing from the "
            "live schema (see WARNING above); regenerate contract_columns.py "
            f"per its module docstring, or set {ALLOW_UNSEEN_ENV}=true if these "
            "are JDL fields no job has had yet",
            file=sys.stderr,
        )
        return 2
    variants = [
        f"{CATALOG}.{SOURCE_SCHEMA}.{r.table}.{name}"
        for r in drift_results
        for name in _type_variants(TABLE_SPECS[r.table], r)
    ]
    if variants:
        print(
            f"apply-views: ABORTED before DDL -- contract broken: {', '.join(variants)} hold(s) values that did "
            "not fit the column the view serves; they would silently be NULL",
            file=sys.stderr,
        )
        return 2

    if any(result.not_yet for result in drift_results):
        client.run(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{CONTRACT_SCHEMA}")  # or Trino cannot say what is in it
        in_place = existing_views(client)
        gone = [
            f"{CATALOG}.{SOURCE_SCHEMA}.{r.table}.{name}"
            for r in drift_results
            for name in _served_and_gone(in_place.get(r.table, ""), TABLE_SPECS[r.table], r.not_yet)
        ]
        if gone:
            print(
                f"apply-views: ABORTED before DDL -- contract broken: {', '.join(gone)} is missing, and the view "
                "in place serves it",
                file=sys.stderr,
            )
            return 2

    served = {result.table: _as_far_as_there(result.table, result.not_yet) for result in drift_results}
    executed = apply_views(client, served)
    for table in served:
        print(f"CONTRACT VIEW applied: {CATALOG}.{CONTRACT_SCHEMA}.{table}")
    print(f"apply-views: {len(executed)} view(s) applied")

    if strict and any_jdl_drift:
        return 2
    return 0
