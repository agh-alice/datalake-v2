"""Unit tests for pipeline.py's pieces that need neither a database nor a lake.
What the nightly does to real tables is in test_ingest.py."""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from alice_ingest import pipeline as pipeline_module
from alice_ingest.pipeline import (
    _check_required_env,
    _job_active_since,
    _reread_since,
    _rows_to_read,
    _written_since,
)


class TestRereadSince:
    """INGEST_REREAD_SINCE: naive, because job_info.last_update is."""

    @pytest.mark.parametrize("env", [{}, {"INGEST_REREAD_SINCE": ""}])
    def test_absent_or_empty_is_none(self, env):
        assert _reread_since(env) is None

    @pytest.mark.parametrize(
        "raw, expected",
        [("2026-03-01", datetime(2026, 3, 1)), ("2026-03-01T12:30:45", datetime(2026, 3, 1, 12, 30, 45))],
    )
    def test_parses_date_and_date_time(self, raw, expected):
        assert _reread_since({"INGEST_REREAD_SINCE": raw}) == expected

    @pytest.mark.parametrize("raw", ["2026-03-01T00:00:00+02:00", "2026-03-01T00:00:00Z", "not-a-date"])
    def test_rejects_offsets_and_nonsense(self, raw):
        with pytest.raises(SystemExit, match="INGEST_REREAD_SINCE"):
            _reread_since({"INGEST_REREAD_SINCE": raw})

    @pytest.mark.parametrize("name", ["INGEST_INITIAL_JOB_INFO", "INGEST_INITIAL_TRACE", "INGEST_INITIAL_MON_JDLS"])
    def test_the_variables_it_replaces_are_refused_not_ignored(self, name):
        env = dict.fromkeys(pipeline_module._REQUIRED_ENV_VARS, "x")
        _check_required_env(env)  # must not raise
        with pytest.raises(SystemExit, match=f"{name}.*INGEST_REREAD_SINCE"):
            _check_required_env({**env, name: "0"})


class TestRowsToRead:
    """Which rows a nightly reads (None: all), and which of them are certainly
    newer than the last load."""

    HERE = SimpleNamespace(system="7", timeline="00000001", next=5_000_000_000)
    THEN = {"system": "7", "timeline": "00000001", "xid": 4_990_000_000, "at": "2026-11-19T02:00:00"}
    EVERYTHING = (None, "FALSE")

    @pytest.fixture(autouse=True)
    def clock(self, monkeypatch):
        now = datetime(2026, 11, 20, 2, 0, tzinfo=timezone.utc)
        monkeypatch.setattr(pipeline_module, "_now", lambda: now)

    def rows(self, env={}, **then):
        return _rows_to_read("trace", {**self.THEN, **then}, self.HERE, env)

    def test_first_run_reads_everything(self):
        assert _rows_to_read("trace", None, self.HERE, {}) == self.EVERYTHING

    def test_another_database_reads_everything(self):
        assert self.rows(system="8") == self.EVERYTHING

    def test_reads_from_the_position_minus_the_margin(self):
        wanted, newer = self.rows()
        assert _written_since("trace", 4_990_000_000 - pipeline_module.XID_SAFETY_MARGIN) in wanted
        assert newer == _written_since("trace", 4_990_000_000)
        assert "2026-11-17" not in wanted

    @pytest.mark.parametrize(
        "then, by_id_too",
        [
            ({"timeline": "00000002"}, True),  # failed over, and the count has passed the position again
            ({"xid": 5_000_000_001}, False),  # not yet passed it
            ({"xid": 5_000_000_000 - 2**31}, False),  # 32 bits no longer tell how far back
        ],
    )
    def test_when_ids_do_not_tell_it_goes_by_time_from_two_days_before_the_load(self, then, by_id_too):
        wanted, newer = self.rows(**then)
        assert _job_active_since("trace", datetime(2026, 11, 17, 2, 0)) in wanted
        assert ("age(trace.xmin)" in wanted) is by_id_too
        assert newer == "FALSE"

    def test_rows_retention_has_refused_for_two_days(self):
        assert f"NOT {_job_active_since('trace', datetime(2026, 11, 4, 2, 0))}" in self.rows()[0]
        assert f"NOT {_job_active_since('trace', datetime(2026, 11, 14, 2, 0))}" in self.rows({"RETENTION_DAYS": "4"})[0]

    def test_rows_an_operator_asks_for(self):
        assert self.rows({"INGEST_REREAD_SINCE": "2026-11-10"})[0].endswith(
            " OR " + _job_active_since("trace", datetime(2026, 11, 10))
        )


# ---------------------------------------------------------------------------
# N3 (final-review, controller decision): mon_jdls's JDL list fields (e.g.
# `Packages`) must land as VALUE columns on `mon_jdls_parsed`, not spin off
# child tables (`mon_jdls_parsed__jdl__packages`) -- the ML consumer's data
# contract expects Packages as a column, not a separate table.
# ---------------------------------------------------------------------------


class FakeSqlTableResource:
    """Stands in for the object `dlt.sources.sql_database.sql_table(...)`
    returns, recording exactly what `build_mon_jdls_resource()` does to it
    -- without needing a live PostgreSQL connection for schema reflection
    (`sql_table()` reflects EAGERLY at construction time)."""

    def __init__(self):
        self.mapped: list = []
        self.hints: dict | None = None
        self._max_table_nesting: int | None = None

    def add_map(self, fn):
        self.mapped.append(fn)
        return self

    def apply_hints(self, **kwargs):
        self.hints = kwargs
        return self

    @property
    def max_table_nesting(self):
        return self._max_table_nesting

    @max_table_nesting.setter
    def max_table_nesting(self, value):
        self._max_table_nesting = value


class TestBuildMonJdlsResourceSetsMaxTableNesting:
    """Verified empirically against the pinned dlt 1.28.2 in this project's
    venv (see TestMaxTableNestingSuppressesChildTables below for the
    underlying mechanism): `resource.max_table_nesting = 1` is a settable
    PROPERTY on `DltResource` (`dlt/extract/resource.py`), NOT an
    `apply_hints()` kwarg -- `apply_hints()` has no `max_table_nesting`
    parameter at all in 1.28.2 (confirmed via `inspect.signature
    (DltResource.apply_hints)`)."""

    def test_sets_max_table_nesting_to_one(self, monkeypatch):
        from alice_ingest import pipeline as pipeline_module

        fake_resource = FakeSqlTableResource()
        monkeypatch.setattr(pipeline_module, "sql_table", lambda **kwargs: fake_resource)

        pipeline_module.build_mon_jdls_resource("postgresql://fake/db", env={})

        assert fake_resource.max_table_nesting == 1

    def test_still_applies_the_pre_existing_hints(self, monkeypatch):
        from alice_ingest import pipeline as pipeline_module

        fake_resource = FakeSqlTableResource()
        monkeypatch.setattr(pipeline_module, "sql_table", lambda **kwargs: fake_resource)

        pipeline_module.build_mon_jdls_resource("postgresql://fake/db", env={})

        assert fake_resource.hints["table_name"] == "mon_jdls_parsed"
        assert fake_resource.hints["table_format"] == "iceberg"
        assert fake_resource.mapped  # parse_jdl was add_map'd


class TestMaxTableNestingSuppressesChildTables:
    """The underlying dlt mechanism N3's fix relies on, proven directly
    against dlt's own extract+normalize pipeline steps (no destination I/O
    -- the `dummy` destination, `pipeline.extract()` + `pipeline.normalize()`
    only) using a resource shaped exactly like `parse_jdl`'s real output
    (`ingest/tests/fixtures/jdl_samples.json`'s `Packages` field: a JSON
    list of strings). Confirms both halves of N3's requirement: list fields
    stop spinning off child tables, AND scalar dict fields (`jdl__ttl` etc.)
    still flatten normally -- `max_table_nesting=0` would suppress BOTH
    (verified interactively; not what N3 wants), `max_table_nesting=1` is
    the value that keeps exactly the dict-flattening while demoting list
    fields to JSON-typed value columns."""

    _SAMPLE_JDL = {
        "TTL": "3600",
        "Packages": ["AliPhysics::vAN-20260101", "ROOT::v6-30"],
        "LPMPassName": "pass1",
    }

    def _normalize(self, tmp_path, pipeline_name: str, max_table_nesting: int | None):
        import dlt

        sample_jdl = self._SAMPLE_JDL

        @dlt.resource(name="mon_jdls_parsed", write_disposition="append")
        def mon_jdls():
            yield {"job_id": 1, "jdl_parse_ok": True, "jdl": sample_jdl}

        resource = mon_jdls()
        if max_table_nesting is not None:
            resource.max_table_nesting = max_table_nesting

        pipeline = dlt.pipeline(
            pipeline_name=pipeline_name,
            pipelines_dir=str(tmp_path),
            destination="dummy",
            dataset_name="alice",
        )
        pipeline.extract(resource)
        pipeline.normalize()
        return pipeline.default_schema.tables

    def test_default_nesting_spins_off_a_packages_child_table(self, tmp_path):
        # Baseline / regression documentation: this is the bug N3 fixes.
        tables = self._normalize(tmp_path, "p2_final_n3_default", None)

        assert "mon_jdls_parsed__jdl__packages" in tables
        assert "jdl__packages" not in tables["mon_jdls_parsed"]["columns"]

    def test_max_table_nesting_one_keeps_packages_as_a_value_column(self, tmp_path):
        tables = self._normalize(tmp_path, "p2_final_n3_nesting1", 1)

        assert "mon_jdls_parsed__jdl__packages" not in tables
        assert tables["mon_jdls_parsed"]["columns"]["jdl__packages"]["data_type"] == "json"

    def test_max_table_nesting_one_still_flattens_scalar_dict_fields(self, tmp_path):
        tables = self._normalize(tmp_path, "p2_final_n3_flatten", 1)

        cols = tables["mon_jdls_parsed"]["columns"]
        assert "jdl__ttl" in cols
        assert "jdl__lpm_pass_name" in cols


class TestApplyViewsStrictFlagWiring:
    """`alice-ingest apply-views --strict` (review fix, drift detection --
    views.py's module docstring): the CLI's `--strict` flag must reach
    `views.run(env, strict=True)`. `--strict` is a global optional flag
    (same shape as `--limit`, main()'s existing "ignored by other commands"
    pattern) so it parses regardless of which command precedes it; only
    `apply-views` reads it."""

    def test_strict_flag_reaches_run_apply_views(self, monkeypatch):
        from alice_ingest import pipeline as pipeline_module

        captured = {}

        def fake_run_apply_views(strict=False):
            captured["strict"] = strict
            return 0

        monkeypatch.setattr(pipeline_module, "run_apply_views", fake_run_apply_views)

        exit_code = pipeline_module.main(["apply-views", "--strict"])

        assert exit_code == 0
        assert captured["strict"] is True

    def test_strict_defaults_to_false_when_flag_omitted(self, monkeypatch):
        from alice_ingest import pipeline as pipeline_module

        captured = {}

        def fake_run_apply_views(strict=False):
            captured["strict"] = strict
            return 0

        monkeypatch.setattr(pipeline_module, "run_apply_views", fake_run_apply_views)

        exit_code = pipeline_module.main(["apply-views"])

        assert exit_code == 0
        assert captured["strict"] is False

    def test_run_apply_views_forwards_strict_to_views_run(self, monkeypatch):
        from alice_ingest import pipeline as pipeline_module

        captured = {}

        class FakeViewsModule:
            @staticmethod
            def run(env, strict=False):
                captured["strict"] = strict
                return 0

        monkeypatch.setitem(sys.modules, "alice_ingest.views", FakeViewsModule)

        exit_code = pipeline_module.run_apply_views(env={}, strict=True)

        assert exit_code == 0
        assert captured["strict"] is True


class TestTrinoMaintenanceAndFreshnessCommandsWiring:
    """Plan 3 Task 3: `run-trino-maintenance` (weekly ingest-maintenance
    CronWorkflow's second DAG step, after the existing pyiceberg
    `run-maintenance` step) and `check-freshness` (nightly ingest-nightly
    CronWorkflow's third DAG step, after `run-retention`) -- same
    `_COMMANDS` dispatch pattern as every other CLI command here."""

    def test_run_trino_maintenance_is_a_registered_command(self):
        from alice_ingest.pipeline import _COMMANDS

        assert "run-trino-maintenance" in _COMMANDS

    def test_check_freshness_is_a_registered_command(self):
        from alice_ingest.pipeline import _COMMANDS

        assert "check-freshness" in _COMMANDS

    def test_main_dispatches_run_trino_maintenance(self, monkeypatch):
        from alice_ingest import pipeline as pipeline_module

        calls = []
        monkeypatch.setitem(
            pipeline_module._COMMANDS, "run-trino-maintenance", lambda: calls.append("called") or 0
        )

        exit_code = pipeline_module.main(["run-trino-maintenance"])

        assert exit_code == 0
        assert calls == ["called"]

    def test_main_dispatches_check_freshness(self, monkeypatch):
        from alice_ingest import pipeline as pipeline_module

        calls = []
        monkeypatch.setitem(pipeline_module._COMMANDS, "check-freshness", lambda: calls.append("called") or 0)

        exit_code = pipeline_module.main(["check-freshness"])

        assert exit_code == 0
        assert calls == ["called"]

    def test_run_trino_maintenance_command_delegates_to_maintenance_run_trino(self, monkeypatch):
        from alice_ingest import pipeline as pipeline_module

        captured = {}

        class FakeMaintenanceModule:
            @staticmethod
            def run_trino(env):
                captured["env"] = env
                return 0

        monkeypatch.setitem(sys.modules, "alice_ingest.maintenance", FakeMaintenanceModule)

        exit_code = pipeline_module.run_trino_maintenance_command(env={"TRINO_URI": "x"})

        assert exit_code == 0
        assert captured["env"] == {"TRINO_URI": "x"}

    def test_check_freshness_command_delegates_to_maintenance_run_freshness_check(self, monkeypatch):
        from alice_ingest import pipeline as pipeline_module

        captured = {}

        class FakeMaintenanceModule:
            @staticmethod
            def run_freshness_check(env):
                captured["env"] = env
                return 0

        monkeypatch.setitem(sys.modules, "alice_ingest.maintenance", FakeMaintenanceModule)

        exit_code = pipeline_module.run_check_freshness(env={"TRINO_URI": "x"})

        assert exit_code == 0
        assert captured["env"] == {"TRINO_URI": "x"}


class TestBuildMonJdlsResourceDeclaresAuditColumns:
    """full_jdl_raw only materializes on rows whose JDL fails to parse --
    the dress-rehearsal's production window parsed 146,896/146,896, so the
    column never evolved and the contract view's DDL (which SELECTs the
    passthrough column) became un-appliable: subtractive drift, caught by
    the new gate (research/2026-07-13_production-data-dress-rehearsal.md).
    The audit column's EXISTENCE must not depend on whether a given window
    happened to contain a corrupt JDL: declare it as an explicit column
    hint so dlt creates it deterministically, corrupt rows or not -- the
    same deterministic-schema principle as jdl.py's value canonicalization.
    (jdl_parse_ok needs no hint: parse_jdl sets it on EVERY record.)"""

    def test_declares_full_jdl_raw_as_nullable_text(self, monkeypatch):
        from alice_ingest import pipeline as pipeline_module

        fake_resource = FakeSqlTableResource()
        monkeypatch.setattr(pipeline_module, "sql_table", lambda **kwargs: fake_resource)

        pipeline_module.build_mon_jdls_resource("postgresql://fake/db", env={})

        columns = fake_resource.hints["columns"]
        assert columns["full_jdl_raw"]["data_type"] == "text"
        assert columns["full_jdl_raw"]["nullable"] is True
