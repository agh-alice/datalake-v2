"""What `extract_training_data.py` takes from which table, run on real SQL: DuckDB with made-up tables
in memory where the lake is attached. Needs duckdb (the tool's one dependency); skipped without it.

Run with: python -m unittest discover -s tools/tests
CI sets REQUIRE_DUCKDB=1: a test that would be skipped there fails instead.
"""

from __future__ import annotations

import contextlib
import dataclasses
import io
import json
import os
import sys
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import extract_training_data as etd  # noqa: E402

try:
    import duckdb
except ImportError:
    duckdb = None
try:  # the ingest's own, for the SQL of its views; needs `requests`
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ingest/src"))
    from alice_ingest import views
except ImportError:
    views = None
if os.environ.get("REQUIRE_DUCKDB") and (duckdb is None or views is None):
    raise ImportError("REQUIRE_DUCKDB is set, and duckdb or the ingest's views cannot be imported")

# job_id: the job's last event (UTC). 2 is at the first moment of a day, 3 at its last.
JOBS = {
    1: "2027-01-01 10:00:00",
    2: "2027-01-02 00:00:00",
    3: "2027-01-02 23:59:59",
    4: "2027-01-03 00:00:00",
    5: "2027-01-09 12:00:00",
}
WAITING_ONLY = 100  # in the history, not in job_info


def lake_of(tables):
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS lake")
    con.execute("CREATE SCHEMA lake.alice")
    jobs = ", ".join(f"({job_id}, 'DONE', TIMESTAMP '{when}')" for job_id, when in JOBS.items())
    everything = {
        "job_info": f"SELECT * FROM (VALUES {jobs}) t(job_id, status, last_update)",
        "trace": "SELECT job_id, 100 AS walltime FROM range(1, 6) t(job_id)",
        "mon_jdls_parsed": "SELECT job_id, 'x' AS jdl__user FROM range(1, 6) t(job_id)",
        "trace_usage": "SELECT job_id, [1.0] AS rss_mb FROM range(1, 6) t(job_id) WHERE job_id <> 3",
        "job_status_changes": "SELECT job_id, status FROM range(1, 6) t(job_id), (VALUES ('STARTED'), ('DONE')) s(status) "
        f"UNION ALL SELECT {WAITING_ONLY}, 'WAITING'",
        "job_counts": "SELECT * FROM (VALUES (TIMESTAMPTZ '2027-01-01 23:59:00+00', 'A'), "
        "(TIMESTAMPTZ '2027-01-02 00:00:00+00', 'B'), (TIMESTAMPTZ '2027-01-03 00:00:00+00', 'C')) t(\"at\", site)",
        "site_names": "SELECT * FROM (VALUES ('x', 'CERN'), ('y', 'FZK')) t(trace_site, site)",
    }
    for name in tables:
        con.execute(f"CREATE TABLE lake.alice.{name} AS {everything[name]}")
    return con


ALL = ("job_info", "trace", "mon_jdls_parsed", "trace_usage", "job_status_changes", "job_counts", "site_names")


@unittest.skipIf(duckdb is None, "duckdb is not installed")
class TestExtraction(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)

    def run_tool(self, *argv, lake=ALL, view_of=None, token="t"):
        """(exit code, what was said, the manifest, {table: its rows as tuples})"""
        con = lake_of(lake)
        there = [{"name": name} for name in lake]

        def catalogue(url, token, **kwargs):
            if "/v1/config" in url:
                return {"overrides": {"prefix": "p"}}
            if url.endswith("/namespaces/alice/tables"):
                return {"identifiers": there}
            name = url.rsplit("/", 1)[1]
            if name not in (view_of or {}):
                raise urllib.error.HTTPError(url=url, code=404, msg="Not Found", hdrs=None, fp=None)
            representations = [{"type": "sql", "dialect": "trino", "sql": view_of[name]}]
            return {"metadata": {"current-version-id": 1, "versions": [
                {"version-id": 1, "representations": representations}]}}

        said, warned = io.StringIO(), io.StringIO()
        output = self.directory / str(len(list(self.directory.iterdir())))
        args = ["--output-dir", str(output), "--catalog-uri", "http://catalogue", *argv]
        with mock.patch.dict(os.environ, {"ALICE_CATALOG_TOKEN": token} if token else {}), \
                mock.patch.object(etd, "connect_catalog", lambda _args: con), \
                mock.patch.object(etd, "_rest_get_json", catalogue), \
                mock.patch.object(etd, "current_snapshot", lambda *_: (7, None)), \
                contextlib.redirect_stdout(said), contextlib.redirect_stderr(warned):
            code = etd.main(args)
        self.warned = warned.getvalue()
        manifest = json.loads((output / "manifest.json").read_text())
        rows = {
            name: duckdb.connect().execute(f"SELECT * FROM '{output / f'{name}.parquet'}' ORDER BY ALL").fetchall()
            for name in manifest["tables"]
        }
        return code, said.getvalue(), manifest, rows

    def jobs(self, rows, table):
        return sorted({row[0] for row in rows[table]})

    def test_a_day_takes_the_same_jobs_from_every_table(self):
        code, said, manifest, rows = self.run_tool("--tables", "all", "--from-day", "2027-01-02", "--to-day", "2027-01-02")
        self.assertEqual(code, 0)
        for table in ("job_info", "trace", "mon_jdls_parsed", "job_status_changes"):
            self.assertEqual(self.jobs(rows, table), [2, 3], table)
        self.assertEqual(self.jobs(rows, "trace_usage"), [2])  # job 3 has no row there
        self.assertEqual(len(rows["job_status_changes"]), 4)  # every change of the two
        self.assertEqual([row[1] for row in rows["job_counts"]], ["B"])  # counts have no jobs: by their own time
        self.assertEqual(len(rows["site_names"]), 2)
        self.assertEqual(manifest["selection"],
                         {"from_day": "2027-01-02", "to_day": "2027-01-02", "job_ids": None, "jobs": 2})
        self.assertIn("2 jobs", said)

    def test_a_range_of_job_ids(self):
        code, _said, manifest, rows = self.run_tool("--tables", "all", "--job-ids", "2:4")
        self.assertEqual(code, 0)
        for table in ("job_info", "trace", "mon_jdls_parsed", "job_status_changes"):
            self.assertEqual(self.jobs(rows, table), [2, 3, 4], table)
        self.assertEqual(len(rows["job_counts"]), 3)
        self.assertEqual(manifest["selection"]["job_ids"], [2, 4])

    def test_days_and_job_ids_together(self):
        _code, _said, manifest, rows = self.run_tool("--from-day", "2027-01-02", "--job-ids", "1:3")
        self.assertEqual(self.jobs(rows, "trace"), [2, 3])
        self.assertEqual(manifest["selection"]["jobs"], 2)

    def test_no_job_in_the_range_gives_empty_files(self):
        code, _said, manifest, rows = self.run_tool("--from-day", "2028-01-01")
        self.assertEqual(code, 0)
        self.assertEqual(manifest["selection"]["jobs"], 0)
        self.assertEqual([rows[table] for table in manifest["tables"]], [[], [], [], []])

    def test_without_a_selection_every_row_is_taken(self):
        _code, _said, manifest, rows = self.run_tool("--tables", "all")
        self.assertIn(WAITING_ONLY, self.jobs(rows, "job_status_changes"))
        self.assertEqual(self.jobs(rows, "trace"), [1, 2, 3, 4, 5])
        self.assertNotIn("selection", manifest)
        self.assertNotIn("left_out", manifest)

    def test_what_is_left_out_is_said_with_its_size(self):
        _code, said, manifest, _rows = self.run_tool()
        self.assertEqual(list(manifest["tables"]), ["job_info", "trace", "mon_jdls_parsed", "trace_usage"])
        self.assertEqual(manifest["left_out"], {"job_status_changes": 11, "job_counts": 3, "site_names": 2})
        self.assertIn("left out: job_status_changes, 11 rows", said)

    def test_a_table_the_lake_does_not_have_yet_is_left_out_of_the_usual_ones(self):
        code, said, manifest, _rows = self.run_tool(lake=("job_info", "trace", "mon_jdls_parsed"))
        self.assertEqual(code, 0)
        self.assertEqual(list(manifest["tables"]), ["job_info", "trace", "mon_jdls_parsed"])
        self.assertIn("trace_usage: not in the lake", said)

    def test_the_contracts_names_come_from_the_views_own_sql(self):
        view = 'SELECT\n  "job_id" "job_id"\n, "jdl__user" "User"\n, CAST(null AS array(real)) "Later"\nFROM\n  lake.alice.mon_jdls_parsed'
        code, _said, manifest, rows = self.run_tool("--tables", "mon_jdls_parsed", "--job-ids", "2:3",
                                                    view_of={"mon_jdls_parsed": view})
        self.assertEqual(code, 0)
        table = manifest["tables"]["mon_jdls_parsed"]
        self.assertEqual((table["source"], table["source_schema"]), ("lake.contract.mon_jdls_parsed", "contract"))
        self.assertEqual(rows["mon_jdls_parsed"], [(2, "x", None), (3, "x", None)])
        self.assertEqual(self.warned, "")

    def test_one_line_says_which_tables_have_the_lakes_own_names(self):
        code, _said, manifest, _rows = self.run_tool()
        self.assertEqual(code, 0)
        self.assertEqual(len(self.warned.strip().splitlines()), 1, self.warned)
        self.assertIn("job_info, trace, mon_jdls_parsed, trace_usage", self.warned)
        self.assertIn("apply-views", manifest["tables"]["trace"]["fallback_reason"])

    def test_neither_the_key_nor_the_token_is_in_the_manifest_or_the_output(self):
        secrets = {"AWS_ACCESS_KEY_ID": "Planted-id-4Kd", "AWS_SECRET_ACCESS_KEY": "Planted-secret-7x9Q",
                   "ALICE_CATALOG_TOKEN": "Planted-token-2Pm"}
        with mock.patch.dict(os.environ, secrets):
            code, said, manifest, _rows = self.run_tool("--s3-endpoint", "http://s3.example:9000", token=None)
        self.assertEqual(code, 0)
        everything = said + self.warned + json.dumps(manifest)
        for value in secrets.values():
            self.assertNotIn(value, everything)

    def test_dlts_own_columns_are_left_out_of_the_lakes_tables(self):
        """`_dlt_load_id` and `_dlt_id` say which load wrote a row, and no contract view of a job table serves them.
        A table without them is taken as it is."""

        def columns(manifest, table):
            path = self.directory / str(len(list(self.directory.iterdir())) - 1) / manifest["tables"][table]["output_file"]
            return [row[0] for row in duckdb.connect().execute(f"DESCRIBE SELECT * FROM '{path}'").fetchall()]

        plain = lake_of

        def with_them(tables):
            con = plain(tables)
            con.execute("ALTER TABLE lake.alice.trace ADD COLUMN _dlt_load_id VARCHAR")
            con.execute("ALTER TABLE lake.alice.mon_jdls_parsed ADD COLUMN _dlt_load_id VARCHAR")
            con.execute("ALTER TABLE lake.alice.mon_jdls_parsed ADD COLUMN _dlt_id VARCHAR")
            return con

        with mock.patch(f"{__name__}.lake_of", with_them):
            code, _said, manifest, rows = self.run_tool("--tables", "job_info,trace,mon_jdls_parsed", "--job-ids", "2:3")
        self.assertEqual(code, 0)
        self.assertEqual(columns(manifest, "trace"), ["job_id", "walltime"])
        self.assertEqual(columns(manifest, "mon_jdls_parsed"), ["job_id", "jdl__user"])
        self.assertEqual(columns(manifest, "job_info"), ["job_id", "status", "last_update"])
        self.assertEqual(self.jobs(rows, "trace"), [2, 3])

    def test_a_table_that_is_asked_for_by_name_has_to_be_there(self):
        with self.assertRaisesRegex(RuntimeError, "trace_usage"):
            self.run_tool("--tables", "job_info,trace_usage", lake=("job_info", "trace", "mon_jdls_parsed"))


@unittest.skipIf(duckdb is None or views is None, "duckdb or requests is not installed")
class TestEveryViewRunsInDuckDB(unittest.TestCase):
    """The SQL of the views is Trino's; the tool hands it to DuckDB."""

    def statements(self):
        """The views as `apply-views` itself would send them to Trino."""
        sent = []
        views.apply_views(mock.Mock(run=sent.append))
        return {s.split()[4].rsplit(".", 1)[1]: s.split(" AS\n", 1)[1]
                for s in sent if s.startswith("CREATE OR REPLACE VIEW")}

    def run_view(self, table, columns, spec, sql):
        con = duckdb.connect()
        con.execute("ATTACH ':memory:' AS lake")
        con.execute("CREATE SCHEMA lake.alice")
        real = {column for column in [*columns.values(), *spec.passthrough] if column} | {"job_id"}
        con.execute(f"CREATE TABLE lake.alice.{table} ({', '.join(f'{chr(34)}{c}{chr(34)} VARCHAR' for c in sorted(real))})")
        return [d[0] for d in con.execute(f"SELECT * FROM (\n{etd.in_duckdbs_words(sql)}\n) LIMIT 0").description]

    def test_each_view_and_each_with_nothing_but_nulls(self):
        nothing = {
            table: dataclasses.replace(spec, columns={
                name: column if name == "job_id" else None for name, column in spec.columns.items()})
            for table, spec in views.TABLE_SPECS.items()
        }
        for specs in (dict(views.TABLE_SPECS), nothing):
            with mock.patch.dict(views.TABLE_SPECS, specs):
                statements = self.statements()
            self.assertEqual(set(statements), set(specs))
            for table, spec in specs.items():
                with self.subTest(table=table, nulls=specs is nothing):
                    served = self.run_view(table, spec.columns, spec, statements[table])
                    self.assertGreaterEqual(len(served), len(spec.columns))

    def test_the_types_that_duckdb_names_otherwise(self):
        sql = ('SELECT CAST(null AS array(real)) "a", CAST(NULL AS ARRAY(INTEGER)) AS "b", '
               'CAST(null AS timestamp(6) with time zone) "c", CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE) AS "d", '
               'CAST(null AS integer) "e", \'CAST(null AS array(real))\' "text"')
        row = duckdb.connect().execute(f"DESCRIBE {etd.in_duckdbs_words(sql)}").fetchall()
        self.assertEqual([r[1] for r in row][:5], ["FLOAT[]", "INTEGER[]", "TIMESTAMP WITH TIME ZONE",
                                                   "TIMESTAMP WITH TIME ZONE", "INTEGER"])


class TestSelectionArguments(unittest.TestCase):
    def parse(self, *argv):
        with contextlib.redirect_stderr(io.StringIO()) as said:
            try:
                return etd.parse_args(["--output-dir", "o", "--catalog-uri", "u", "--token", "t", *argv])
            except SystemExit:
                return said.getvalue()

    def test_what_cannot_be_is_said(self):
        for argv, part in (
            (("--from-day", "2027-13-01"), "from-day"),
            (("--from-day", "2027-01-02", "--to-day", "2027-01-01"), "is after"),
            (("--job-ids", "5"), "FIRST:LAST"),
            (("--job-ids", "9:3"), "FIRST:LAST"),
            (("--job-ids", "1:2; DROP"), "FIRST:LAST"),
        ):
            with self.subTest(argv=argv):
                self.assertIn(part, self.parse(*argv))

    def test_the_default_is_every_table_with_a_row_a_job(self):
        self.assertEqual(etd.DEFAULT_TABLES, ("job_info", "trace", "mon_jdls_parsed", "trace_usage"))
        self.assertEqual(etd.parse_tables("all"), list(etd.TABLES))


if __name__ == "__main__":
    unittest.main()
