"""`apply-views` with APPLY_VIEWS_ALLOW_UNSEEN=true (ingest/src/alice_ingest/
views.py, "First use"): what the first nightly on an empty lake runs.

Here and not in ingest/tests because the nightly workflow that sets the variable
is a chart template: `Nightly` below ties the two together. The behaviour without
the variable is covered by ingest/tests/test_views.py; new there is only that type
variants are refused, tested here.
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import re
import sys
import types
import unittest

import _render as r

# views.py only needs `requests` to talk to Trino, which these tests replace.
if importlib.util.find_spec("requests") is None:
    sys.modules["requests"] = types.ModuleType("requests")
sys.path.insert(0, str(r.REPO_ROOT / "ingest" / "src"))
from alice_ingest import views  # noqa: E402

JDLS = "mon_jdls_parsed"


class FakeTrino:
    def __init__(self, tables, in_place=None):
        self.tables = tables
        self.in_place = in_place or {}
        self.created: dict[str, str] = {}
        self.schema = False
        self.asked: list[str] = []

    def run(self, sql, poll_interval=1.0, missing_ok=False):
        self.asked.append(sql)
        if sql == "CREATE SCHEMA IF NOT EXISTS lake.contract":
            self.schema = True
        if "information_schema.views" in sql:
            if not self.schema:
                raise views.TrinoQueryError("Namespace with name 'contract' does not exist")
            return [[name, stored(ddl)] for name, ddl in self.in_place.items()]
        if sql.startswith("SHOW COLUMNS FROM "):
            table = sql.rsplit(".", 1)[1]
            if table not in self.tables:
                raise views.TrinoQueryError(f"{{'errorName': 'TABLE_NOT_FOUND', 'message': 'Table {table}'}}")
            return [[column, "varchar", "", ""] for column in self.tables[table]]
        if sql.startswith("CREATE OR REPLACE VIEW "):
            self.created[sql.split(" AS\n", 1)[0].rsplit(".", 1)[1]] = sql
        return []


def stored(ddl):
    """What Trino 480 gives back of a view: its SELECT, reformatted, without
    comments (seen on a real one, 2026-12-22)."""
    select = re.sub(r" -- .*", "", ddl.split(" AS\n", 1)[1])
    return re.sub(r"(\"\S+\"|VARCHAR\)) AS (\"\S+\")", r"\1 \2", select)


def everything():
    return {
        table: [c for c in spec.columns.values() if c is not None] + list(spec.passthrough)
        for table, spec in views.TABLE_SPECS.items()
    }


class AllowUnseen(unittest.TestCase):
    def apply(self, tables, strict=False, value="true", in_place=None):
        trino = FakeTrino(tables, in_place)
        out = io.StringIO()
        original = views.TrinoClient
        views.TrinoClient = lambda base_uri: trino
        try:
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                code = views.run({"TRINO_URI": "http://trino", views.ALLOW_UNSEEN_ENV: value}, strict=strict)
        finally:
            views.TrinoClient = original
        return code, trino.created, out.getvalue()

    def without(self, *columns, plus=()):
        tables = everything()
        tables[JDLS] = [c for c in tables[JDLS] if c not in columns] + list(plus)
        return tables

    def test_unseen_contract_fields_are_null_and_named(self):
        code, created, out = self.apply(self.without("jdl__job_tag", "jdl__price"))
        self.assertEqual((code, set(created)), (0, set(views.TABLE_SPECS)))
        self.assertIn('CAST(NULL AS VARCHAR) AS "JobTag"', created[JDLS])
        self.assertNotIn("jdl__job_tag", created[JDLS])
        self.assertIn('"jdl__ttl" AS "TTL"', created[JDLS])
        self.assertIn("serves NULL for 2 contract field(s) no job has had yet: [JobTag, Price]", out)

    def test_every_contract_field_is_in_the_view(self):
        # The consumer selects by name: an unseen field may be NULL, not absent.
        seen = {"job_id", "lpmjobtypeid", "full_jdl", "jdl_parse_ok", "full_jdl_raw", "_dlt_load_id", "_dlt_id"}
        _, created, _ = self.apply({**everything(), JDLS: [*seen, *views.UNIVERSAL_JDL_COLUMNS]})
        for field in views.TABLE_SPECS[JDLS].columns:
            self.assertIn(f' AS "{field}"', created[JDLS])

    def test_an_unseen_column_outside_the_contract_is_left_out(self):
        code, created, out = self.apply(self.without("jdl__nkeep"))
        self.assertEqual(code, 0)
        self.assertNotIn("jdl__nkeep", created[JDLS])
        self.assertNotIn("serves NULL", out)
        self.assertIn("is without 1 column(s) outside the contract that no job has had yet: [jdl__nkeep]", out)
        self.assertEqual(self.apply(self.without("jdl__nkeep"), strict=True)[0], 2)

    def test_the_column_is_used_as_soon_as_it_exists(self):
        self.assertIn("NULL AS VARCHAR) AS \"JobTag\"", self.apply(self.without("jdl__job_tag"))[1][JDLS])
        self.assertIn('"jdl__job_tag" AS "JobTag"', self.apply(everything())[1][JDLS])

    def test_strict_still_fails_on_an_unseen_field(self):
        code, created, _ = self.apply(self.without("jdl__job_tag"), strict=True)
        self.assertEqual((code, len(created)), (2, len(views.TABLE_SPECS)))

    def test_without_unseen_fields_strict_passes(self):
        self.assertEqual(self.apply(everything(), strict=True)[0], 0)

    def test_what_the_view_serves_never_becomes_null_or_disappears(self):
        _, first_night, _ = self.apply(self.without("jdl__job_tag", "jdl__price", "jdl__nkeep"))
        # The second night: a tag has come, a price still not. Nothing is broken.
        code, second_night, out = self.apply(self.without("jdl__price", "jdl__nkeep"), in_place=first_night)
        self.assertEqual(code, 0, out)
        self.assertIn('"jdl__job_tag" AS "JobTag"', second_night[JDLS])
        # The third: the parser loses the tag again. "Not seen yet" is not true.
        self.assert_broken(
            self.without("jdl__job_tag", "jdl__price"), JDLS, "jdl__job_tag is missing, and the view in place serves it",
            in_place=second_night,
        )
        # The same for a column outside the contract.
        _, complete, _ = self.apply(everything())
        self.assert_broken(self.without("jdl__nkeep"), JDLS, "jdl__nkeep is missing, and the view in place", complete)

    def test_a_similar_name_in_the_view_is_not_the_column(self):
        # jdl__lpm_pass and jdl__lpm_pass_name are both real.
        _, in_place, _ = self.apply(self.without("jdl__lpm_pass"))
        self.assertIn("jdl__lpm_pass_name", in_place[JDLS])
        self.assertEqual(self.apply(self.without("jdl__lpm_pass"), in_place=in_place)[0], 0)

    def test_a_type_variant_is_broken_in_every_mode(self):
        for table, column in ((JDLS, "jdl__ttl__v_bigint"), (JDLS, "jdl__nkeep__v_text"), ("trace", "walltime__v_double")):
            tables = everything()
            tables[table].append(column)
            self.assert_broken(tables, table, f"{column} holds values of another type")
            code, created, out = self.apply(tables, value="")
            self.assertEqual((code, created), (2, {}), "without the variable no view is touched at all")
            self.assertIn(f"contract broken: lake.alice.{table}.{column}", out)

    def assert_broken(self, tables, table, reason, in_place=None):
        code, created, out = self.apply(tables, in_place=in_place)
        self.assertEqual(code, 2)
        self.assertEqual(set(created), set(views.TABLE_SPECS) - {table}, "the other views must still be applied")
        self.assertIn(f"lake.contract.{table} NOT applied, contract broken: ", out)
        self.assertIn(reason, out)

    def test_a_missing_column_that_is_not_a_jdl_field_is_broken(self):
        for table, column in (("trace", "walltime"), ("job_info", "status"), (JDLS, "job_id"), (JDLS, "full_jdl")):
            tables = everything()
            tables[table].remove(column)
            self.assert_broken(tables, table, f"{column} is missing")

    def test_a_field_every_jdl_has_cannot_be_unseen(self):
        # What a parser that understands no JDL looks like: no jdl__ column.
        nothing_parsed = [c for c in everything()[JDLS] if not c.startswith("jdl__")]
        self.assert_broken({**everything(), JDLS: nothing_parsed}, JDLS, "jdl__ttl is missing, and every JDL has it")

    def test_a_column_under_another_spelling_is_broken(self):
        self.assert_broken(
            self.without("jdl__job_tag", plus=["jdl__jobtag"]), JDLS, "jdl__job_tag is missing, but jdl__jobtag exists"
        )

    def test_a_missing_table_is_broken(self):
        tables = everything()
        del tables["trace"]
        self.assert_broken(tables, "trace", "lake.alice.trace does not exist")

    def test_other_trino_errors_are_not_taken_for_a_missing_table(self):
        class Down(FakeTrino):
            def run(self, sql, poll_interval=1.0, missing_ok=False):
                raise views.TrinoQueryError("{'errorName': 'GENERIC_INTERNAL_ERROR'}")

        with self.assertRaises(views.TrinoQueryError):
            views.apply_seen_columns(Down({}))

    def test_only_the_word_true_switches_it_on(self):
        for value in ("", "false", "1"):
            code, created, _ = self.apply(self.without("jdl__job_tag"), value=value)
            self.assertEqual((code, created), (2, {}), value)

    def test_the_universal_columns_are_mapped(self):
        self.assertLessEqual(set(views.UNIVERSAL_JDL_COLUMNS), set(views.TABLE_SPECS[JDLS].columns.values()))


class AViewOfSomebodyElse(unittest.TestCase):
    def test_apply_views_leaves_it_alone_and_stays_green(self):
        # lake.contract.days_ready is made by hand (docs/data/days_ready.sql), beside the views of the contract.
        foreign = "CREATE OR REPLACE VIEW lake.contract.days_ready AS\nSELECT 1 AS day"
        for value in ("true", "false"):
            trino = FakeTrino(everything(), {"days_ready": foreign})
            original = views.TrinoClient
            views.TrinoClient = lambda base_uri: trino
            try:
                with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                    code = views.run({"TRINO_URI": "http://trino", views.ALLOW_UNSEEN_ENV: value}, strict=False)
            finally:
                views.TrinoClient = original
            self.assertEqual(code, 0, value)
            self.assertEqual(sorted(trino.created), sorted(views.TABLE_SPECS), value)
            self.assertEqual([sql for sql in trino.asked if "days_ready" in sql], [], value)


class Nightly(unittest.TestCase):
    def test_the_nightly_applies_the_views(self):
        container = self.container()
        self.assertEqual(container["args"], ["apply-views"])

    def test_unseen_fields_are_tolerated_only_when_said(self):
        # On in production for the first weeks (values.yaml says until when).
        self.assertIs(r.values_of("orchestration", ["values.yaml"])["ingest"]["allowUnseenFields"], True)
        # Not on kind: its fixture has every field, so a missing one is a fault.
        self.assertNotIn(views.ALLOW_UNSEEN_ENV, self.env())
        self.assertEqual(self.env("ingest.allowUnseenFields=true")[views.ALLOW_UNSEEN_ENV], "true")

    def env(self, *sets):
        return {e["name"]: e["value"] for e in self.container(*sets)["env"]}

    def container(self, *sets):
        docs = r.render("orchestration", tuple(r.ENVIRONMENTS["kind"]["orchestration"]), sets)
        (nightly,) = [d for d in r.of_kind(docs, "CronWorkflow") if d["metadata"]["name"] == "ingest-nightly"]
        templates = {t["name"]: t for t in nightly["spec"]["workflowSpec"]["templates"]}
        tasks = templates["main"]["dag"]["tasks"]
        self.assertEqual(tasks[-1], {"name": "apply-views", "template": "apply-views", "depends": "run-nightly"})
        self.assertFalse([t["name"] for t in tasks if "apply-views" in t.get("depends", "")])
        return templates["apply-views"]["container"]


if __name__ == "__main__":
    unittest.main()
