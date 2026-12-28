"""Drift guard for the collector's table definitions.

The pipeline was once built and tested against a hand-made fixture whose
columns were more forgiving than the collector's, and it could not load a
single real row. `ingest/tests/fixtures/collector_schema.sql` is now the one
copy in this repo of what the collector creates; everything that needs those
tables uses it, and this test fails when something drifts away:

  - the seed script growing table definitions of its own again;
  - the chart's CREATE TABLE statements (the fetcher's first step makes the
    tables where MLClient, the collector these are read from, has not, and
    MLClient's own init container mon_jdls, where it runs) differing from the
    collector's, or their definition of `seq`, the column we add, from the one
    the tests run with;
  - the collector image being bumped without anybody reading the statements out
    of the new one.

Whether the seeded database really ends up with these tables is checked against
a real PostgreSQL by ingest/tests/test_fixture.py.
"""

from __future__ import annotations

import re
import unittest
from pathlib import Path

import _render as r

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
SCHEMA_SQL = REPO_ROOT / "ingest" / "tests" / "fixtures" / "collector_schema.sql"
SEED_SCRIPT = REPO_ROOT / "hack" / "seed-fixture.sh"


def create_statements(text: str) -> dict[str, str]:
    """{table: its CREATE TABLE statement, spacing and case normalized}."""
    found = {}
    for match in re.finditer(r"create\s+table\s+(?:if\s+not\s+exists\s+)?(\w+)\s*\(", text, re.IGNORECASE):
        depth, end = 1, match.end()
        while depth:
            depth += {"(": 1, ")": -1}.get(text[end], 0)
            end += 1
        columns = re.sub(r"\s*([(),])\s*", r"\1", text[match.end() : end - 1])
        found[match.group(1).lower()] = re.sub(r"\s+", " ", columns).strip().lower()
    return found


def statements_of_the_fetcher() -> str:
    """What the chart cern-jobs-collector does to the tables before the fetcher starts: what production has."""
    (config,) = [d for d in r.of_kind(r.render_env("prod", "orchestration"), "ConfigMap") if d["metadata"]["name"] == "job-details-fetcher"]
    return config["data"]["tables.sql"]


def columns_of_the_fetcher() -> str:
    """What it adds to job_info, in the step after that one."""
    (config,) = [d for d in r.of_kind(r.render_env("prod", "orchestration"), "ConfigMap") if d["metadata"]["name"] == "job-details-fetcher"]
    return config["data"]["indexes.sql"]


def statements_of_mlclient() -> str:
    """What it does before MLClient starts, where that runs."""
    (deployment,) = [d for d in r.of_kind(r.render_env("prod+mlclient", "orchestration"), "Deployment") if d["metadata"]["name"] == "mlclient"]
    (schema,) = deployment["spec"]["template"]["spec"]["initContainers"]
    return "\n".join(schema["args"])


def without_comments(text: str, marker: str) -> str:
    return "\n".join(line for line in text.splitlines() if not line.lstrip().startswith(marker))


class TestCollectorSchema(unittest.TestCase):
    def setUp(self):
        self.schema_text = SCHEMA_SQL.read_text()
        self.schema = create_statements(without_comments(self.schema_text, "--"))

    def test_the_three_tables_are_there(self):
        self.assertEqual(set(self.schema), {"job_info", "mon_jdls", "trace"})

    def test_seed_script_uses_them_and_has_no_definitions_of_its_own(self):
        script = without_comments(SEED_SCRIPT.read_text(), "#")
        self.assertIn("COLLECTOR_SCHEMA=$(cat ingest/tests/fixtures/collector_schema.sql)", script)
        self.assertRegex(script, r"(?m)^\$COLLECTOR_SCHEMA$")
        self.assertEqual(create_statements(script), {})
        self.assertNotRegex(script, r"(?i)alter\s+table\s+\w+\s+(add|drop|alter)\b")

    def test_chart_creates_mon_jdls_as_the_collector_would(self):
        self.assertEqual(create_statements(statements_of_mlclient()), {"mon_jdls": self.schema["mon_jdls"]})

    def test_the_fetchers_step_creates_the_tables_as_the_collector_would(self):
        made = create_statements(without_comments(statements_of_the_fetcher(), "--"))
        for table in ("mon_jdls", "trace"):
            self.assertEqual(made[table], self.schema[table], table)
        # One difference, on purpose: a job has its row before anything says where it runs (the chart's decision 10).
        self.assertIn("site varchar(255)not null", self.schema["job_info"])
        self.assertEqual(made["job_info"], self.schema["job_info"].replace("site varchar(255)not null", "site varchar(255)"))

    def added_columns(self, text):
        """(table, definition) of each column that an ALTER TABLE adds."""
        found = re.findall(r"alter\s+table\s+(\w+)\s+(add\s+column\s+[^;]+);", text, re.I)
        return [
            (table, " ".join(definition.lower().split()).rstrip(","))
            for table, clauses in found
            for definition in re.split(r"add\s+column\s+(?:if\s+not\s+exists\s+)?", re.sub(r",\s*alter\s+column.*", "", clauses, flags=re.I | re.S), flags=re.I)[1:]
        ]

    def test_chart_adds_the_seq_that_the_pipeline_was_tested_with(self):
        # ingest orders the JDLs of a job by it and refuses to run without it
        ours = self.added_columns(without_comments(self.schema_text, "--"))
        self.assertEqual(ours, [("mon_jdls", "seq bigint generated always as identity")])
        self.assertEqual(self.added_columns(statements_of_mlclient()), ours)
        added = self.added_columns(without_comments(statements_of_the_fetcher(), "--"))
        self.assertEqual([c for c in added if c[0] in self.schema], ours)

    def test_columns_that_the_fetcher_adds_allow_null_and_have_no_default(self):
        """The load does not see a default in rows from before, and retention would hold their jobs back (2026-12-27)."""
        added = [c for c in self.added_columns(without_comments(statements_of_the_fetcher(), "--")) if c[0] not in self.schema]
        self.assertEqual(added, [("trace_usage", c) for c in ("rss_max_mb real[]", "virtual_max_mb real[]", "disk_max_mb integer[]")])
        to_job_info = self.added_columns(without_comments(columns_of_the_fetcher(), "--"))
        self.assertEqual({table for table, _ in to_job_info}, {"job_info"})
        self.assertEqual(
            [definition for _, definition in to_job_info],
            ["status_read_at timestamptz", "trace_read_at timestamptz", "resubmissions integer", "error_code integer", "priority integer", "price real"],
        )
        for table, definition in added + to_job_info:
            self.assertNotRegex(definition, r"not null|default", table)

    def test_definitions_were_read_from_the_pinned_collector_image(self):
        read_from = re.search(r"^-- collector-image: (\S+)$", self.schema_text, re.MULTILINE).group(1)
        image = r.values_of("orchestration", ["values-mlclient.yaml"])["cern-jobs-collector"]["mlclient"]["image"]
        pinned = f"{image['repository']}@{image['digest']}"
        self.assertEqual(
            read_from,
            pinned,
            "the collector image changed: read its CREATE TABLE statements again, update "
            "ingest/tests/fixtures/collector_schema.sql, then the digest in that file",
        )


if __name__ == "__main__":
    unittest.main()
