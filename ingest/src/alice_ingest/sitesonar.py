"""`run-sitesonar`: CERN's measurements of the worker nodes (Site Sonar) into `lake.alice.site_sonar`.

CERN makes a file a day, at 21:59 UTC: one JSON line a host, with that host's newest result of the last seven days.
The directory page lists the files, and which of them the lake has is asked of the lake (`source_file`). Those from
SITESONAR_SINCE on that it lacks are read, the oldest first. Of each line only what sitesonar_fields.py names is
taken, and only the rows whose (host_id, last_updated) the lake lacks are written, a commit a file.

A file goes in whole or not at all. One that cannot be fetched or unpacked is said, the later ones are read all the
same, and the step ends with 1; the next run tries it again. One that stays broken is left out for good by its epoch in
SITESONAR_SKIP. A file that adds no row leaves no trace in the lake and is read again every time. Neither counts against
the limit.

Nothing of a file is printed, logged, put on a span or left in an exception: the environment of a host can hold
credentials and names of users. Only counts, and the names of columns and of new fields. The message of an exception
that was raised while a file was read can quote the file, so only its class and our own line are kept (`_Unread`).

pyiceberg, no dlt and no state beside the data, as events.py.
"""

from __future__ import annotations

import functools
import io
import itertools
import json
import lzma
import math
import os
import re
import time
import traceback
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from datetime import time as clock
from typing import Callable, Iterable, Mapping
from urllib.parse import urljoin

import pyarrow as pa
import pyarrow.compute as pc
import requests
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual

from alice_ingest import lake, retention, runs, tracing
from alice_ingest.pipeline import DATASET_NAME
from alice_ingest.sitesonar_fields import (
    DECIMAL,
    FIELDS,
    LEFT_OUT_FIELDS,
    LEFT_OUT_PREFIXES,
    LEFT_OUT_TESTS,
    LEFT_OUT_TOP,
    TEXT,
    TOP,
    WHOLE,
    YES_NO,
    ListOf,
)

DEFAULT_SITESONAR_URL = "http://alimonitor.cern.ch/download/kalana/"
#: the first file holds the newest measurement of each host before the day the jobs of the lake begin
DEFAULT_SITESONAR_SINCE = "2026-12-24"
TABLE = "site_sonar"
NAME = f"{DATASET_NAME}.{TABLE}"
KEY = ("host_id", "last_updated")

#: {column: type}, in the table's order
COLUMNS: dict = {
    **TOP,
    "last_updated_ms": WHOLE,  # as the times of a trace
    "source_file": WHOLE,  # the epoch in the name of the file that brought the row: from then on it could be known
    **{f"{test}__{name}": kind for test, fields in FIELDS.items() for name, kind in fields.items()},
}

# Seconds to connect, and between two pieces of an answer.
TIMEOUT = (10, 60)
RETRY_PAUSE_SECONDS = 5
# A file is made at 21:59 UTC: from then on that day's is due.
DUE = clock(23, 0)
# So many names are said in a line. A new name of CERN's longer than SAID_LENGTH is only counted: it can be a line of a
# host's text, which a probe has taken for the name of a field.
SAID_NAMES, SAID_LENGTH = 20, 40

# Apache's page of a directory: a link a file.
_FILE_LINK_RE = re.compile(r'href="([^"]*?site-sonar-(\d+)\.out\.xz)"')
_WHOLE_TEXT = re.compile(r"\s*[+-]?[0-9]{1,19}\s*")
_DECIMAL_TEXT = re.compile(r"\s*[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]{1,3})?\s*")
_WORDS = {"true": True, "yes": True, "false": False, "no": False}
#: a value that is there and is not of the column's type
_MISFIT = object()


@functools.lru_cache(maxsize=4096)  # the same few hundred names in every line: a third of the reading without
def column_name(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "_", name.lower())


def list_source_files(page: str, base_url: str) -> list[tuple[int, str]]:
    """(epoch, address) of every file the directory page links to, the oldest first."""
    base = base_url.rstrip("/") + "/"
    return sorted({(int(epoch), urljoin(base, href)) for href, epoch in _FILE_LINK_RE.findall(page)})


# --------------------------------------------------------------------------
# A value
# --------------------------------------------------------------------------


def _writable(text: str) -> str:
    """JSON can hold half of a pair of surrogates, which no UTF-8 can: one host's would stop a file for good."""
    return text.encode("utf-8", "replace").decode("utf-8")


def _is_plain(value) -> bool:
    return type(value) in (str, bool, int) or (type(value) is float and math.isfinite(value))


def _taken(value, kind):
    """The value as a column of this type takes it; None: there is none; _MISFIT: it does not fit. By the value's own
    JSON type and never by trying: what Python or Arrow make of a value by themselves is more than is meant here, and
    what they raise quotes it."""
    if value is None or (kind != TEXT and isinstance(value, str) and not value.strip()):
        return None
    if kind == TEXT:
        if type(value) is str:
            return _writable(value)
        return json.dumps(value) if _is_plain(value) else _MISFIT
    if kind == WHOLE:
        if type(value) is int or (type(value) is float and value.is_integer()) or (
            type(value) is str and _WHOLE_TEXT.fullmatch(value)
        ):
            number = int(value)
            return number if -(2**63) <= number < 2**63 else _MISFIT
        return _MISFIT
    if kind == DECIMAL:
        if type(value) in (int, float) or (type(value) is str and _DECIMAL_TEXT.fullmatch(value)):
            try:
                number = float(value)
            except OverflowError:
                return _MISFIT
            return number if math.isfinite(number) else _MISFIT
        return _MISFIT
    if kind == YES_NO:
        if type(value) is bool:
            return value
        return _WORDS.get(value.strip().lower(), _MISFIT) if type(value) is str else _MISFIT
    return _json_list(value, kind.keys)


def _json_list(value, keys: tuple[str, ...]):
    """A list as JSON text: of plain values, or of objects of which `keys` are kept."""
    if type(value) is not list:
        return _MISFIT
    if keys:
        if not all(type(item) is dict for item in value):
            return _MISFIT
        value = [{column_name(k): v for k, v in item.items() if column_name(k) in keys} for item in value]
    values = [v for item in value for v in item.values()] if keys else value
    if not all(v is None or _is_plain(v) for v in values):
        return _MISFIT
    return _writable(json.dumps(value, ensure_ascii=False, separators=(",", ":")))


def _chosen(given: list[tuple[str, object]], kind):
    """The value of one column, from the (name, value) that fall on it: more than one where names differ only in
    capitals. A number before a text that reads as one, and either before none."""
    if len(given) == 1:
        return _taken(given[0][1], kind)
    own = {WHOLE: (int, float), DECIMAL: (int, float), YES_NO: (bool,), TEXT: (str,)}.get(kind, (list,))
    ordered = sorted(given, key=lambda pair: (type(pair[1]) not in own, pair[0]))
    taken = [_taken(value, kind) for _, value in ordered]
    for value in taken:
        if value is not None and value is not _MISFIT:
            return value
    return _MISFIT if _MISFIT in taken else None


# --------------------------------------------------------------------------
# A file
# --------------------------------------------------------------------------


@dataclass
class _Read:
    """What one file holds of what is on the list, and what was counted on the way."""

    values: dict[str, list] = field(default_factory=lambda: {name: [] for name in COLUMNS})
    keys: set = field(default_factory=set)
    twice: int = 0  # lines with a key that an earlier line of the file had
    lines_broken: int = 0
    misfits: Counter = field(default_factory=Counter)  # {column: values}
    new_tests: dict[str, set] = field(default_factory=dict)  # {test that is not known: its fields}
    new_fields: set = field(default_factory=set)  # (where, name): of a known test, of an object in a list, of the host


def _row(line: bytes, found: _Read) -> dict | None:
    """{column: value} of one line; None when the line cannot be read. Only what is on the list is looked into."""
    try:
        of_host = json.loads(line.decode("utf-8", "replace"))
        tests = of_host["test_results_json"]
        if type(tests) is str:
            tests = json.loads(tests)
    except (ValueError, TypeError, KeyError, RecursionError):
        return None
    if type(tests) is not dict:
        return None
    host_id, measured = (_taken(of_host.get(name), WHOLE) for name in KEY)
    if type(host_id) is not int or type(measured) is not int or not 0 <= measured < 10**12:
        return None

    given: dict[str, list] = {}  # {column: [(name, value)]}
    for name, value in of_host.items():
        column = column_name(name)
        if column in TOP:
            if column not in KEY:
                given.setdefault(column, []).append((name, value))
        elif column != "test_results_json" and column not in LEFT_OUT_TOP:
            found.new_fields.add(("", column))
    for name, result in tests.items():
        test = column_name(name)
        if test in LEFT_OUT_TESTS:
            continue
        if (fields := FIELDS.get(test)) is None:
            if result != {}:  # a test with nothing in it has nothing to add to the list
                of_test = found.new_tests.setdefault(test, set())
                of_test.update(map(column_name, result) if type(result) is dict else [""])
            continue
        if type(result) is not dict:
            found.misfits[test] += 1
            continue
        for name, value in result.items():
            of_test = column_name(name)
            if of_test in fields:
                given.setdefault(f"{test}__{of_test}", []).append((name, value))
            elif not (of_test in LEFT_OUT_FIELDS.get(test, ()) or of_test.startswith(LEFT_OUT_PREFIXES.get(test, ()))):
                found.new_fields.add((f"{test}__", of_test))

    row = {"host_id": host_id, "last_updated": measured, "last_updated_ms": measured * 1000}
    for column, pairs in given.items():
        kind = COLUMNS[column]
        value = _chosen(pairs, kind)
        if value is _MISFIT:
            found.misfits[column] += 1
        elif value is not None:
            row[column] = value
            if isinstance(kind, ListOf) and kind.keys:  # the keys of the objects that are not kept
                items = (item for _, list_ in pairs if type(list_) is list for item in list_)
                found.new_fields.update(
                    (f"{column}.", k) for item in items for k in map(column_name, item) if k not in kind.keys
                )
    return row


def _parse(packed: bytes) -> _Read:
    """The file, unpacked and read line by line: it is twenty times as large unpacked. An EOFError when it is cut off."""
    found = _Read()
    with lzma.open(io.BytesIO(packed)) as lines:
        for line in lines:
            if not line.strip():
                continue
            if (row := _row(line, found)) is None:
                found.lines_broken += 1
                continue
            if (key := (row["host_id"], row["last_updated"])) in found.keys:
                found.twice += 1
                continue
            found.keys.add(key)
            for name, values in found.values.items():
                values.append(row.get(name))
    return found


def _rows(found: _Read, source: int) -> pa.Table:
    """The rows of a file in Arrow, with the table's types. Empties `found.values`."""
    types = {WHOLE: pa.int64(), DECIMAL: pa.float64(), YES_NO: pa.bool_()}  # texts, and lists as JSON text: a string
    found.values["source_file"] = [source] * len(found.values["host_id"])
    schema = pa.schema([(name, types.get(kind, pa.string())) for name, kind in COLUMNS.items()])
    return pa.Table.from_arrays([pa.array(found.values.pop(f.name), f.type) for f in schema], schema=schema)


# --------------------------------------------------------------------------
# CERN
# --------------------------------------------------------------------------


class _Unread(Exception):
    """Something of CERN's that could not be had or read. It says a class and our line, nothing of what was read."""

    def __init__(self, kind: str, said: str):
        super().__init__(said)
        self.kind = kind


class NoFileListed(Exception):
    """The directory has some two thousand files: a page with none is not the directory."""


def _session() -> requests.Session:
    return requests.Session()


def _get(session, url: str, span: str) -> requests.Response:
    with tracing.span(span):
        response = session.get(url, timeout=TIMEOUT)
        response.raise_for_status()
        return response


def _listed(session, base_url: str) -> list[tuple[int, str]]:
    files = list_source_files(_get(session, base_url, "list files").text, base_url)
    if not files:
        raise NoFileListed
    return files


def _twice(what: str, read: Callable):
    """`read()`, and once more if it fails; then _Unread."""
    for attempt in (1, 2):
        try:
            return read()
        except Exception as exc:  # whatever it is, its message is not ours to repeat
            kind = type(exc).__name__
            status = getattr(getattr(exc, "response", None), "status_code", None)
            here = [frame.lineno for frame in traceback.extract_tb(exc.__traceback__) if frame.filename == __file__]
            said = kind + (f" {status}" if status else "") + (f" at line {here[-1]}" if here else "")
        if attempt == 1:
            print(f"SITESONAR {what} failed: {said}, trying once more")
            time.sleep(RETRY_PAUSE_SECONDS)
    raise _Unread(kind, said)  # outside the `except`: nothing of the first exception goes with it


def _read_file(session, url: str, epoch: int) -> tuple[_Read, pa.Table]:
    def read():
        packed = _get(session, url, "fetch file").content
        with tracing.span("parse file"):
            found = _parse(packed)
            return found, _rows(found, epoch)

    return _twice(f"file={epoch}", read)


# --------------------------------------------------------------------------
# The lake
# --------------------------------------------------------------------------


def _files_in(table) -> set[int]:
    """The files the lake has rows of."""
    if table is None:
        return set()
    return set(pc.unique(table.scan(selected_fields=("source_file",)).to_arrow()["source_file"]).to_pylist())


def _lacking(table, rows: pa.Table) -> pa.Table:
    """The rows whose key the lake lacks. Only its rows of the same stretch of time are read."""
    if table is None or not rows.num_rows:
        return rows
    of_rows = pc.min_max(rows["last_updated"])
    first, last = of_rows["min"].as_py(), of_rows["max"].as_py()
    within = And(GreaterThanOrEqual("last_updated", first), LessThanOrEqual("last_updated", last))
    there = table.scan(row_filter=within, selected_fields=KEY).to_arrow()
    if not there.num_rows:
        return rows
    numbered = rows.select(KEY).append_column("row", pa.array(range(rows.num_rows), pa.int64()))
    return rows.take(numbered.join(there, keys=list(KEY), join_type="left anti").sort_by("row")["row"])


def _snapshot_id(table) -> int | None:
    snapshot = table.current_snapshot() if table is not None else None
    return snapshot.snapshot_id if snapshot else None


def _append(catalog, table, rows: pa.Table):
    """One commit, which fails when somebody else has committed since the lake was read (lake.swap_files): the rows
    were chosen by what it held then. Returns the table."""
    planned = _snapshot_id(table)
    if table is None:
        catalog.create_namespace_if_not_exists(DATASET_NAME)
        table = catalog.create_table(NAME, schema=rows.schema, properties={"commit.manifest-merge.enabled": "true"})
    elif set(rows.schema.names) - set(table.schema().column_names):  # the list has grown
        with table.update_schema() as update:
            update.union_by_name(rows.schema)
        if _snapshot_id(table) != planned:  # a schema update reads the table anew (events.py)
            raise CommitFailedException("somebody else has changed the table since it was read")
    with tracing.span("write files", table=TABLE):
        files = lake._write_files(table, None, rows, uuid.uuid4(), itertools.count())
    lake.swap_files(table, [], files)
    return table


def _load_file(session, catalog, table, epoch: int, url: str) -> tuple:
    """One file into the lake: (the table, what was read of the file, rows added, rows the lake had). Its rows are let
    go on the way out, before the next file is read. _Unread when it cannot be had or read."""
    found, rows = _read_file(session, url, epoch)
    runs.add(TABLE, "lines_broken", found.lines_broken)
    if found.lines_broken and not rows.num_rows:  # as when CERN changes what a line looks like
        raise _Unread("_OTHER", f"none of its {found.lines_broken} lines can be read")
    with tracing.span("read lake", table=TABLE):
        new = _lacking(table, rows)
    if new.num_rows:
        table = _append(catalog, table, new)
    there_already = rows.num_rows - new.num_rows + found.twice
    tracing.wrote(rows=new.num_rows, there_already=there_already)
    return table, found, new.num_rows, there_already


# --------------------------------------------------------------------------
# The step
# --------------------------------------------------------------------------


def _resolve_limit(limit: int | None, env: Mapping[str, str]) -> int | None:
    """`--limit`, else SITESONAR_LIMIT, else none."""
    if limit is not None:
        return limit
    raw = env.get("SITESONAR_LIMIT")
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError as exc:
        raise SystemExit(f"alice-ingest: invalid SITESONAR_LIMIT={raw!r}: must be an integer") from exc


def _since(env: Mapping[str, str]) -> date:
    raw = env.get("SITESONAR_SINCE") or DEFAULT_SITESONAR_SINCE
    try:
        return date.fromisoformat(raw)
    except ValueError as exc:
        raise SystemExit(f"alice-ingest: invalid SITESONAR_SINCE={raw!r}: must be a date, as 2026-12-24") from exc


def _skipped(env: Mapping[str, str]) -> set[int]:
    """SITESONAR_SKIP: the epochs of files that are left out."""
    raw = env.get("SITESONAR_SKIP") or ""
    try:
        return {int(part) for part in raw.split(",") if part.strip()}
    except ValueError as exc:
        raise SystemExit(f"alice-ingest: invalid SITESONAR_SKIP={raw!r}: epochs of files, separated by commas") from exc


def _now() -> datetime:
    """Seam for tests to move the clock."""
    return datetime.now(timezone.utc)


def _day_of(epoch: int) -> date:
    return datetime.fromtimestamp(epoch, timezone.utc).date()


def _days_missing(since: date, now: datetime, files: Iterable[int]) -> list[date]:
    """The days from `since` to the last one whose file is due of which no file is there."""
    last = now.date() if now.time() >= DUE else now.date() - timedelta(days=1)
    there = {_day_of(epoch) for epoch in files}
    return [day for n in range((last - since).days + 1) if (day := since + timedelta(days=n)) not in there]


def _named(names: Iterable[str]) -> str:
    names = sorted(names)
    more = len(names) - SAID_NAMES
    return ",".join(names[:SAID_NAMES]) + (f" and {more} more" if more > 0 else "")


def _named_new(names: Iterable[tuple[str, str]]) -> str:
    """What is new at CERN's, from (where it was found, its name); a name that is too long is only counted."""
    names = list(names)
    short = [where + name for where, name in names if len(name) <= SAID_LENGTH]
    parts = [_named(short)] if short else []
    if too_long := len(names) - len(short):
        parts.append(f"{'and ' if short else ''}{too_long} too long to say")
    return " ".join(parts)


def run(env: Mapping[str, str] | None = None, limit: int | None = None) -> int:
    """Wired from pipeline.py's `run_sitesonar`. `limit`: at most so many files that add rows, the oldest first."""
    env = env if env is not None else os.environ
    limit, since, skip = _resolve_limit(limit, env), _since(env), _skipped(env)
    base_url = env.get("SITESONAR_URL") or DEFAULT_SITESONAR_URL
    catalog = retention.load_iceberg_catalog(env)
    table = lake.open_table(catalog, NAME)
    in_lake = _files_in(table)
    for name in ("files", "rows", "there_already", "lines_broken", "values_not_fitting"):
        runs.add(TABLE, name, 0)  # a night with nothing new says so

    session, failed, read, added = _session(), False, set(), 0
    new_tests: dict[str, set] = {}
    new_fields: set = set()
    try:
        listed = _twice("the list of files", lambda: _listed(session, base_url))
    except _Unread as exc:
        print(f"SITESONAR the list of files NOT READ: {exc}")
        tracing.failed(exc.kind)
        listed, failed = [], True

    first = datetime.combine(since, clock(), timezone.utc).timestamp()
    lacking = [(epoch, url) for epoch, url in listed if epoch >= first and epoch not in in_lake]
    to_fetch = [(epoch, url) for epoch, url in lacking if epoch not in skip]
    skipped = [str(epoch) for epoch, _ in lacking if epoch in skip]
    runs.put(TABLE, "files_skipped", len(skipped))
    print(
        f"SITESONAR files_listed={len(listed)} since={since} files_in_lake={len(in_lake)} "
        f"files_to_fetch={len(to_fetch)} files_skipped={len(skipped)}"
        + (f" skipped={_named(skipped)}" if skipped else "")
    )
    for epoch, url in to_fetch:
        if limit is not None and added >= limit:
            break
        with tracing.portion("file", table=TABLE, day=str(_day_of(epoch))):
            try:
                table, found, new, there_already = _load_file(session, catalog, table, epoch, url)
            except _Unread as exc:
                print(f"SITESONAR file={epoch} NOT LOADED: {exc}. Tried again next time (or see SITESONAR_SKIP)")
                tracing.failed(exc.kind)
                failed = True
                continue

        read.add(epoch)
        added += new > 0
        misfits = sum(found.misfits.values())
        for name, number in (("files", 1), ("rows", new), ("there_already", there_already), ("values_not_fitting", misfits)):
            runs.add(TABLE, name, number)
        for test, names in found.new_tests.items():
            new_tests.setdefault(test, set()).update(names)
        new_fields |= found.new_fields
        print(
            f"SITESONAR file={epoch} rows={new} there_already={there_already} "
            f"lines_broken={found.lines_broken} values_not_fitting={misfits}"
        )
        if found.misfits:
            counted = _named(f"{column}:{number}" for column, number in found.misfits.items())
            print(f"SITESONAR file={epoch} values_not_fitting_in={counted}")
        if not new:
            print(f"SITESONAR file={epoch} adds no row the lake lacks: it is read again next time, outside the limit")

    runs.put(TABLE, "fields_unknown", len(new_fields) + sum(map(len, new_tests.values())))
    if new_tests:
        print(f"SITESONAR unknown_tests={_named_new(('', test) for test in new_tests)}")
    if new_fields:
        print(f"SITESONAR unknown_fields={_named_new(new_fields)}")
    missing = _days_missing(since, _now(), in_lake | read)
    runs.put(TABLE, "days_missing", len(missing))
    print(f"SITESONAR days_missing={len(missing)}" + (f" days={_named(map(str, missing))}" if missing else ""))
    return 1 if failed else 0
