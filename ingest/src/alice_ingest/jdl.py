import functools
import json
from decimal import Decimal

_LPM_CANONICAL_KEY = "LPMPassName"


@functools.lru_cache(maxsize=4096)
def column_name(key: str) -> str:
    """The `mon_jdls_parsed` column that serves JDL field `key`: dlt's own
    naming (as its normalizer applies it to a nested key), after the
    LPMPassName spellings have been merged."""
    from dlt.common.normalizers.naming.snake_case import NamingConvention

    naming = NamingConvention()
    if key.casefold() == _LPM_CANONICAL_KEY.casefold():
        key = _LPM_CANONICAL_KEY
    # As dlt's relational normalizer: a key is a path (`a__b` stays two parts),
    # and "_empty" its EMPTY_KEY_IDENTIFIER for a blank one.
    normalized = naming.normalize_path(key) if key.strip() else "_empty"
    return naming.shorten_fragments("jdl", normalized)


def values_by_column(document: dict) -> dict[str, list[str | None]]:
    """The distinct values each column would have to serve, as the text it would
    serve them in (so `true` and `1` are different values). More than one means
    that fields which differ only in spelling (`CPUCores`, `cpuCores`) share a
    column, and one row cannot serve them all. A null counts: it can take the
    place of the other field's value."""
    columns: dict[str, list[str | None]] = {}
    for key, value in document.items():
        if value is not None and not isinstance(value, str):
            value = json.dumps(value, separators=(",", ":"), ensure_ascii=False)
        values = columns.setdefault(column_name(key), [])
        if value not in values:
            values.append(value)
    return columns


def needs_text(columns: dict[str, list[str | None]], complete: bool) -> bool:
    """Whether the columns (`values_by_column`) cannot hold all of a JDL that parses."""
    return not complete or any(len(values) > 1 for values in columns.values())


def _loads(text: str) -> tuple[object, bool]:
    """json.loads, and whether the result holds everything the text says. Two
    things it drops without a word: digits that a float has no room for, and all
    but the last of several fields with the same name."""
    complete = True

    def number(digits: str) -> float:
        nonlocal complete
        value = float(digits)
        try:
            complete = complete and Decimal(digits) == Decimal(repr(value))
        except ArithmeticError:  # an exponent that even Decimal has no room for
            complete = False
        return value

    def fields(pairs: list) -> dict:
        nonlocal complete
        document = dict(pairs)
        complete = complete and len(document) == len(pairs)
        return document

    return json.loads(text, parse_float=number, object_pairs_hook=fields), complete


def _merge_lpm_casing(jdl: dict) -> None:
    """Coalesce case-variant duplicate keys of LPMPassName into the
    canonical key `LPMPassName`, in place.

    Design spec section 4 (deliverables/2026-07-12-datalake-v2-design.md,
    "Served data contract"): "Fixed at ingestion rather than in the
    consumer: ... LPMPassName/LPMPASSNAME casing." gen-1 merged the two
    casings; the ML consumer's dtypes contract (research/2026-07-12_ml-
    consumer-data-contract.md) expects one field, not a case-split pair.

    If multiple casing variants are present, or the sole variant present is
    not already the canonical spelling, the first non-null value among the
    variants wins (falling back to null only if every variant is null); all
    non-canonical variant keys are removed.
    """
    variant_keys = [k for k in jdl if k.casefold() == _LPM_CANONICAL_KEY.casefold()]
    if variant_keys == [_LPM_CANONICAL_KEY]:
        return  # already canonical, nothing else to coalesce
    if not variant_keys:
        return
    values = [jdl[k] for k in variant_keys]
    value = next((v for v in values if v is not None), values[0])
    for key in variant_keys:
        del jdl[key]
    jdl[_LPM_CANONICAL_KEY] = value


#: What decode_jdl raises for a text that is no JDL: not JSON, not an object, no
#: text at all, or nested more deeply than Python's parser goes.
UNPARSEABLE = (ValueError, TypeError, RecursionError)


def decode_jdl(raw: str) -> tuple[dict, bool]:
    """Decode `full_jdl` text to its JDL dict, or raise UNPARSEABLE. The second
    value says whether the dict holds everything the text does (`_loads`).

    Two encodings exist in the wild:

    1. Plain JSON (the kind fixture's shape): `json.loads` directly.

    2. ESCAPED JSON -- the body of a JSON string literal: literal `\\n`,
       `\\"`, `\\/` two-character sequences, no real newlines. This is how
       REAL production `mon_jdls.full_jdl` values are stored: the
       2026-07-13 production-data dress rehearsal found 146,896/146,896
       real JDLs in this encoding (`jdl_parse_ok` was False for the ENTIRE
       sample -- research/2026-07-13_production-data-dress-rehearsal.md),
       and gen-1's own ETL corroborates it (agh-alice/datalake
       src/spark/postgres_dump.py applies an `unescape_json_udf` before
       schema inference, with a "may be double-escaped" fallback). The
       fixture simply never modeled the escaping, which is why this went
       unseen until real data hit the pipeline.

       Decode: re-wrap in quotes and let json itself undo the string-body
       escaping (`json.loads('"' + raw + '"')`), then parse the decoded
       text as JSON. This is the exact inverse of the serializer that
       produced the value (handles `\\/` correctly, which gen-1's
       unicode-escape approach does not) and fails loudly on anything
       that isn't a well-formed escaped JSON string body -- no heuristic
       sniffing. A value that decodes but still isn't a JSON object is a
       parse failure like any other.
    """
    try:
        parsed, complete = _loads(raw)
    except (ValueError, json.JSONDecodeError):
        # Fallback: production's escaped-JSON encoding (see docstring).
        text = json.loads(f'"{raw}"')  # may itself raise -> caller's except
        parsed, complete = _loads(text)
    if not isinstance(parsed, dict):
        raise ValueError("JDL root is not an object")
    # Half of a surrogate pair is legal in a JSON escape and impossible in UTF-8:
    # it cannot be written to the lake, and trying aborts the load.
    # (UnicodeEncodeError is a ValueError.)
    json.dumps(parsed, ensure_ascii=False).encode()
    return parsed, complete


def _canonicalize_values(jdl: dict) -> dict:
    """Serve every top-level JDL value as a string (or None), in place.

    Real production JDLs mix JSON types for the SAME field across rows
    (dress-rehearsal run 2: `WorkDirectorySize` = `["50000MB"]` in most
    rows, a plain scalar in others -- research/2026-07-13_production-data-
    dress-rehearsal.md). Left alone, dlt answers mixed types with variant
    columns (`jdl__work_directory_size__v_text`), which pipeline.py's
    deliberate `data_type: freeze` schema contract rejects TERMINALLY --
    and relaxing the freeze would make the evolved column set depend on
    which row's type happened to arrive first (non-deterministic schema
    across backfill orderings; a per-window trap at Plan-4 cutover).

    Canonical rule instead: `str` passes through unchanged, `None` stays
    None (SQL NULL), everything else (numbers, bools, lists, dicts)
    becomes its compact JSON text (`json.dumps`, no spaces,
    ensure_ascii=False). Every `jdl__*` column is therefore varchar BY
    CONSTRUCTION -- variants impossible, freeze contract intact as the
    guardrail it was meant to be, lossless (the JSON text preserves the
    exact structure). The ML consumer's dtypes contract types every JDL
    field as object/float64 and its `data_loader` owns all casting
    (research/2026-07-12_ml-consumer-data-contract.md), so string serving
    is contract-compatible; gen-1 served Spark PERMISSIVE-mode inference
    here, which silently NULLed type mismatches -- this rule preserves
    the value instead."""
    for key, value in jdl.items():
        if value is None or isinstance(value, str):
            continue
        jdl[key] = json.dumps(value, separators=(",", ":"), ensure_ascii=False)
    return jdl


def parse_jdl(record: dict) -> dict:
    """Parse the JDL JSON text column into a dict for dlt's normalizer.

    Requires the sqlalchemy backend (row dicts): arrow backends yield
    pyarrow.Table items and silently skip per-row maps (verified 2026-07-12).
    Unparseable JDLs are preserved raw + flagged, never dropped. A JDL that
    parses, but whose columns cannot hold all of it, keeps its original text as
    well (`full_jdl_raw`, with `jdl_parse_ok` true): two fields with different
    values for one column, a field given twice, a number with more digits than
    a float. `needs_text` is the rule. Handles
    both plain-JSON and production's escaped-JSON encodings (see
    `decode_jdl`); on failure, `full_jdl_raw` always preserves the
    ORIGINAL landing value, never a half-decoded intermediate. Parsed
    values are canonicalized to strings (see `_canonicalize_values`) after
    the LPM-casing merge.

    External review (v0.4.1 low-severity fix): `full_jdl` is popped from a
    driver-supplied row with no type contract enforced upstream. `json.loads`
    raises `TypeError` (not `ValueError`/`JSONDecodeError`) for anything
    that isn't str/bytes/bytearray -- an already-decoded dict/list/int/bool,
    say, if the driver ever hands one back. This `except` deliberately
    catches `TypeError` too so that case takes the same preserve-and-flag
    path as any other unparseable input, rather than raising and aborting
    the whole extraction chunk. Caught HERE, at the outer boundary, and
    deliberately NOT inside `decode_jdl`'s own try/except: catching
    it there would let a non-string `raw` fall through into the
    escaped-JSON fallback (`f'"{raw}"'`), which stringifies the object's
    `repr` and could accidentally parse into something plausible-looking
    but wrong. Catching only here means a `TypeError` skips the fallback
    entirely and lands straight in preserve-and-flag -- don't move this
    catch inward.
    """
    raw = record.pop("full_jdl", None)
    if raw is None:
        record["jdl_parse_ok"] = False
        return record
    try:
        parsed, complete = decode_jdl(raw)
        if needs_text(values_by_column(parsed), complete):
            record["full_jdl_raw"] = raw
        _merge_lpm_casing(parsed)
        record["jdl"] = _canonicalize_values(parsed)
        record["jdl_parse_ok"] = True
    except UNPARSEABLE:
        # str(): the column is text, and anything else in it aborts the load.
        record["full_jdl_raw"] = raw if isinstance(raw, str) else str(raw)
        record["jdl_parse_ok"] = False
    return record
