"""`docs/data/faults.yaml`, what is wrong with the lake's data: its form, that nothing is ever taken off it, and that
this public repository gets no job number with it. A training notes the commit of the list it read, so an id that went
or changed would take the ground from under it.
"""

from __future__ import annotations

import datetime
import os
import re
import subprocess
import sys
import unittest

import yaml

import _render as r

sys.path.insert(0, str(r.REPO_ROOT / "ingest" / "src"))
from alice_ingest import contract_columns as contract  # noqa: E402  (data only)

FILE = "docs/data/faults.yaml"
FIELDS = ["id", "first_day", "last_day", "tables", "columns", "what", "notice", "found", "mended"]
# The lake's names (lake.alice). `_dlt_load_id` is dlt's, on the job tables.
COLUMNS = {
    "job_info": contract.JOB_INFO_COLUMNS,
    "trace": contract.TRACE_COLUMNS,
    "mon_jdls_parsed": contract.MON_JDLS_PARSED_COLUMNS,
    "trace_usage": contract.TRACE_USAGE_COLUMNS,
    "trace_text": contract.TRACE_TEXT_COLUMNS,
    "job_status_changes": contract.JOB_STATUS_CHANGES_COLUMNS,
}
# Tables without a view: no list of their columns to check against, so an entry names none.
PLAIN = {"job_counts": "events.py", "site_names": "events.py", "pipeline_runs": "events.py", "site_sonar": "sitesonar.py"}


def columns_of(table: str) -> set:
    if table not in COLUMNS:
        return set()
    return {column for column in COLUMNS[table].values() if column} | {"_dlt_load_id"}


def git(*words) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(r.REPO_ROOT), *words], capture_output=True, text=True, timeout=60)


class Faults(unittest.TestCase):
    def setUp(self):
        self.faults = yaml.safe_load((r.REPO_ROOT / FILE).read_text())["faults"]

    def test_each_entry_has_all_fields(self):
        self.assertGreater(len(self.faults), 0)
        for fault in self.faults:
            self.assertEqual(list(fault), FIELDS, fault.get("id"))
            for name in ("what", "notice"):
                self.assertTrue(str(fault[name] or "").strip(), f"{fault['id']}: {name}")

    def test_the_ids_are_names_and_none_twice(self):
        ids = [fault["id"] for fault in self.faults]
        for one in ids:
            self.assertRegex(one, r"^[a-z0-9]+(-[a-z0-9]+)*$")
        self.assertEqual(len(ids), len(set(ids)))

    def test_the_dates_are_in_order(self):
        for fault in self.faults:
            first, last, found, mended = (fault[name] for name in ("first_day", "last_day", "found", "mended"))
            for day in (first, found, *(d for d in (last, mended) if d is not None)):
                self.assertIs(type(day), datetime.date, fault["id"])
            self.assertLessEqual(first, last or first, fault["id"])
            self.assertLessEqual(first, found, fault["id"])
            self.assertLessEqual(found, mended or found, fault["id"])

    def test_the_tables_and_columns_exist(self):
        for table, source in PLAIN.items():
            self.assertIn(f'"{table}"', (r.REPO_ROOT / "ingest/src/alice_ingest" / source).read_text())
        for fault in self.faults:
            self.assertTrue(fault["tables"], fault["id"])
            self.assertEqual(set(fault["tables"]) - set(COLUMNS) - set(PLAIN), set(), fault["id"])
            there = set().union(*(columns_of(table) for table in fault["tables"]))
            self.assertEqual(set(fault["columns"]) - there, set(), fault["id"])

    def test_no_job_number(self):
        text = re.sub(r"(?<=\d),(?=\d{3})", "", (r.REPO_ROOT / FILE).read_text())
        self.assertEqual(re.findall(r"\d{9,}", text), [])

    def test_no_entry_is_taken_away(self):
        """Against the list as main had it: where this branch left main, and on main itself the commit before."""
        head, base = git("rev-parse", "HEAD").stdout, git("merge-base", "origin/main", "HEAD")
        if base.returncode:
            if os.environ.get("CI"):
                self.fail(f"origin/main cannot be compared with: {base.stderr}")
            self.skipTest("no origin/main here")
        base = "HEAD^1" if base.stdout == head else base.stdout.strip()
        before = git("show", f"{base}:{FILE}")
        if before.returncode:
            return  # the list is newer than that commit
        gone = {f["id"] for f in yaml.safe_load(before.stdout)["faults"]} - {f["id"] for f in self.faults}
        self.assertEqual(gone, set(), "a line is never removed, and an id never changes")


if __name__ == "__main__":
    unittest.main()
