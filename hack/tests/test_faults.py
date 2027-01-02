"""`docs/data/faults.yaml`, what is wrong with the lake's data: its form, that nothing is ever taken off it or changed,
and that this public repository gets no job number with it. A training notes the commit of the list it read, and a
program acts on it, so an entry that went or changed would take the ground from under both. The conditions it holds are
run in tools/tests.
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
FIELDS = ["id", "replaces", "first_day", "last_day", "ended", "tables", "columns", "effect", "rows", "cure", "what",
          "notice", "found", "mended", "notes"]  # fmt: skip
EFFECTS = ("leave_out_days", "leave_out_columns", "leave_out_rows", "to_know")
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
PLAIN = dict.fromkeys(("job_counts", "site_names", "pipeline_runs"), "events.py") | {"site_sonar": "sitesonar.py"}


def columns_of(table: str) -> set:
    if table not in COLUMNS:
        return set()
    return {column for column in COLUMNS[table].values() if column} | {"_dlt_load_id"}


def changed_in_place(before: list, after: list) -> list[str]:
    """What an entry of `before` may not have done in `after`: go, or change, but for `mended` and `ended`, which get a
    date once, and `notes`, which grows. A field that an entry of `before` has not got came later, and is null in it.
    An entry without `effect` is of the form before 2 January 2027, which changed as a whole then: of such a one only
    the id has to stay."""
    now = {fault["id"]: fault for fault in after}
    found = []
    for old in before:
        new = now.get(old["id"])
        if new is None:
            found.append(f"{old['id']}: gone")
        elif "effect" in old:
            for name in FIELDS:
                was, now_is = old.get(name), new.get(name)
                if name == "notes":
                    kept = now_is[: len(was)] == was
                elif name in ("mended", "ended"):
                    kept = was is None or now_is == was
                else:
                    kept = now_is == was
                if not kept:
                    found.append(f"{old['id']}: {name} changed")
    return found


def wrong_in_the_later_fields(faults: list) -> list[str]:
    """What is wrong with `replaces` and `ended`. An entry takes over from one above it, which makes that the older one,
    and each is taken over once. A cause has `ended` only where no `last_day` says when."""
    found, above, taken = [], set(), set()
    for fault in faults:
        older, ended = fault["replaces"], fault["ended"]
        if older is not None:
            if older not in above:
                found.append(f"{fault['id']}: replaces no entry above it")
            if older in taken:
                found.append(f"{fault['id']}: {older} is replaced already")
            taken.add(older)
        if ended is not None:
            if type(ended) is not datetime.date:
                found.append(f"{fault['id']}: ended is no day")
            elif fault["last_day"] is not None:
                found.append(f"{fault['id']}: ended beside a last_day")
            elif ended < fault["first_day"]:
                found.append(f"{fault['id']}: ended before its first day")
        above.add(fault["id"])
    return found


def git(*words) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(r.REPO_ROOT), *words], capture_output=True, text=True, timeout=60)


class Faults(unittest.TestCase):
    def setUp(self):
        self.faults = yaml.safe_load((r.REPO_ROOT / FILE).read_text())["faults"]

    def test_each_entry_has_all_fields(self):
        self.assertGreater(len(self.faults), 0)
        for fault in self.faults:
            self.assertEqual(list(fault), FIELDS, fault.get("id"))
            for note in fault["notes"]:
                self.assertEqual(list(note), ["date", "text"], fault["id"])
                self.assertIs(type(note["date"]), datetime.date, fault["id"])
                self.assertTrue(note["text"].strip(), fault["id"])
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
            dates = [found, *(note["date"] for note in fault["notes"])]
            self.assertEqual(dates, sorted(dates), f"{fault['id']}: notes in the order of their dates, none before it")

    def test_what_takes_over_and_what_ended(self):
        self.assertEqual(wrong_in_the_later_fields(self.faults), [])

    def test_the_tables_and_columns_exist(self):
        for table, source in PLAIN.items():
            self.assertIn(f'"{table}"', (r.REPO_ROOT / "ingest/src/alice_ingest" / source).read_text())
        for fault in self.faults:
            self.assertTrue(fault["tables"], fault["id"])
            self.assertEqual(set(fault["tables"]) - set(COLUMNS) - set(PLAIN), set(), fault["id"])
            for name in ("columns", "rows", "cure"):
                self.assertEqual(set(fault[name]) - set(fault["tables"]), set(), f"{fault['id']}: {name}")
            for table, columns in [*fault["columns"].items(), *fault["cure"].items()]:
                self.assertTrue(columns, fault["id"])
                self.assertEqual(set(columns) - columns_of(table), set(), fault["id"])

    def test_each_table_has_an_effect_and_what_it_needs(self):
        for fault in self.faults:
            self.assertEqual(list(fault["effect"]), fault["tables"], fault["id"])
            for table, effect in fault["effect"].items():
                self.assertIn(effect, EFFECTS, fault["id"])
                if effect == "leave_out_rows":
                    self.assertIn(table, fault["rows"], f"{fault['id']}: which rows of {table}")
                if effect == "leave_out_columns":
                    self.assertIn(table, fault["columns"], f"{fault['id']}: which columns of {table}")

    def test_no_job_number(self):
        text = re.sub(r"(?<=\d),(?=\d{3})", "", (r.REPO_ROOT / FILE).read_text())
        self.assertEqual(re.findall(r"\d{9,}", text), [])

    def test_no_entry_is_taken_away_or_changed(self):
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
        self.assertEqual(changed_in_place(yaml.safe_load(before.stdout)["faults"], self.faults), [],
                         "an entry stays as it is: only mended and ended get a date, and notes grow")


class LaterFields(unittest.TestCase):
    """What `replaces` and `ended` may say."""

    DAY = datetime.date(2026, 12, 27)

    def entry(self, name, replaces=None, ended=None, last_day=None):
        return {"id": name, "replaces": replaces, "ended": ended, "first_day": self.DAY, "last_day": last_day}

    def test_a_chain_of_entries_and_a_cause_that_ended(self):
        faults = [self.entry("a"), self.entry("b", "a"), self.entry("c", "b", ended=self.DAY)]
        self.assertEqual(wrong_in_the_later_fields(faults), [])

    def test_what_is_refused(self):
        a, later = self.entry("a"), self.DAY + datetime.timedelta(days=1)
        cases = (
            ([a, self.entry("b", "a"), self.entry("c", "a")], "c: a is replaced already"),
            ([self.entry("b", "a"), a], "b: replaces no entry above it"),
            ([a, self.entry("b", "x")], "b: replaces no entry above it"),
            ([self.entry("b", "b")], "b: replaces no entry above it"),
            ([self.entry("a", ended=later, last_day=later)], "a: ended beside a last_day"),
            ([self.entry("a", ended=self.DAY - datetime.timedelta(days=1))], "a: ended before its first day"),
            ([self.entry("a", ended="27 December")], "a: ended is no day"),
        )
        for faults, said in cases:
            self.assertEqual(wrong_in_the_later_fields(faults), [said])


class Unchanged(unittest.TestCase):
    """What the comparison with main lets through."""

    OLD = {"id": "a", "first_day": 1, "last_day": None, "tables": ["trace"], "columns": {},
           "effect": {"trace": "to_know"}, "rows": {}, "cure": {}, "what": "w", "notice": "n", "found": 1,
           "mended": None, "notes": [{"date": 2, "text": "t"}]}  # fmt: skip

    def test_mended_gets_a_date_once_and_notes_grow(self):
        new = self.OLD | {"mended": 3, "notes": [*self.OLD["notes"], {"date": 3, "text": "u"}]}
        self.assertEqual(changed_in_place([self.OLD], [new, self.OLD | {"id": "b"}]), [])
        self.assertEqual(changed_in_place([new], [new | {"mended": 4}]), ["a: mended changed"])
        self.assertEqual(changed_in_place([new], [new | {"mended": None}]), ["a: mended changed"])

    def test_everything_else_of_an_entry_stays(self):
        changes = {"what": "x", "last_day": 5, "effect": {"trace": "leave_out_rows"}, "rows": {"a": "b"}}
        for name, value in changes.items():
            self.assertEqual(changed_in_place([self.OLD], [self.OLD | {name: value}]), [f"a: {name} changed"])
        self.assertEqual(changed_in_place([self.OLD], [self.OLD | {"notes": []}]), ["a: notes changed"])
        self.assertEqual(changed_in_place([self.OLD], [self.OLD | {"notes": [{"date": 2, "text": "v"}]}]),
                         ["a: notes changed"])
        self.assertEqual(changed_in_place([self.OLD], []), ["a: gone"])

    def test_the_fields_that_came_later(self):
        # OLD is as main had it before `replaces` and `ended`.
        new = self.OLD | {"replaces": None, "ended": None}
        self.assertEqual(changed_in_place([self.OLD], [new]), [])
        self.assertEqual(changed_in_place([self.OLD], [new | {"replaces": "b"}]), ["a: replaces changed"])
        self.assertEqual(changed_in_place([new], [new | {"ended": 7}]), [])
        self.assertEqual(changed_in_place([new | {"ended": 7}], [new | {"ended": 8}]), ["a: ended changed"])
        self.assertEqual(changed_in_place([new | {"ended": 7}], [new]), ["a: ended changed"])

    def test_the_form_before_this_one_could_still_become_it(self):
        old = {"id": "a", "what": "w", "columns": ["host"]}
        self.assertEqual(changed_in_place([old], [self.OLD]), [])
        self.assertEqual(changed_in_place([old], []), ["a: gone"])


if __name__ == "__main__":
    unittest.main()
