"""docs/data/columns.yaml, the meaning of every column of the lake, held to the code.

Here and not in ingest/tests: those do not run on a pull request that changes only docs/, and a change of the list is
just that. `faults` is the whole check; the tests below it plant one fault each.

What the code does not know is in SEEN: columns that come from CERN's descriptions by themselves, and those of tables
that are taken over as they are. That is what the lake had on 1 January 2027. A column that came later is not noticed here;
`alice-ingest apply-views` names a new field of the descriptions after each nightly.
"""

from __future__ import annotations

import ast
import copy
import functools
import importlib.machinery
import importlib.util
import re
import sys
import types
import unittest
from fnmatch import fnmatchcase

import _render as r
import yaml

SRC = r.REPO_ROOT / "ingest" / "src"
# views.py only needs `requests` to talk to Trino, which nothing here does. With a spec: test_contract_views.py looks for the
# module after this one, and importlib refuses to look for one that is loaded and has none.
if "requests" not in sys.modules and importlib.util.find_spec("requests") is None:
    sys.modules["requests"] = types.ModuleType("requests")
    sys.modules["requests"].__spec__ = importlib.machinery.ModuleSpec("requests", None)
sys.path.insert(0, str(SRC))
from alice_ingest import sitesonar_fields, views  # noqa: E402

LIST = r.REPO_ROOT / "docs" / "data" / "columns.yaml"

#: Columns whose meaning nobody has established. Lower it when one is found out; it is never raised: a new column
#: comes with its meaning, or with a word from whoever reviews that it may come without.
UNKNOWN = 38

KNOWN_FROM = {"submission", "start", "running", "end", "always", "unknown"}
CHANGES = {"never", "until the end", "when run again", "when written again"}
NEEDED = {"meaning", "unit", "known_from", "changes", "source"}
MAY_HAVE = NEEDED | {"contract", "trap", "looked_at"}

SEEN = {
    "job_info": {"priority", "_dlt_load_id"},
    "trace": {"_dlt_load_id"},
    "trace_usage": {"_dlt_load_id"},
    "trace_text": {"_dlt_load_id"},
    "mon_jdls_parsed": {"lpmjobtypeid"} | {f"jdl__{field}" for field in (
        "can_span_multiple_runs", "ccdb_condition_not_after", "config2_aodmeta", "cosmicsconfig", "debug_tag",
        "dotpcresidualsextraction", "dotpctimegaincalib", "email", "extractcosmics", "fault_tolerance_success_rate",
        "gp_us", "lego_data_set_type", "lego_run_path_sub_selection", "max_init_failed", "mc_orbits_per_tf",
        "mshapecorrection", "mvbias", "output_archive", "prod_split", "qcoff", "remappings", "required_memory",
        "run_list", "run_on_ao_ds", "run_sublist", "samplingfactortimeseries", "secondary_packages", "shmsize",
        "sitearch", "tpcchicutopt", "tpcclusedgeredef", "tpcclusterfilter", "tpcdedxclmask", "tpcresidual_extraconfig",
        "tpctimeseriesmaxtgl", "tpctimeseriesmincluster", "tpctimeseriesminmomentum", "tpctimeseriesmultmax",
        "usederivativesforscaling", "usegpus", "workflowdetectors", "writetree",
    )},
    "job_counts": {"at", "site", "written_at", "entered_any_error"}
    | {f"{state}_jobs" for state in ("running", "waiting", "assigned", "started", "saving")}
    | {f"entered_{state}" for state in (
        "started", "done", "done_warn", "expired", "failed", "killed", "zombie", "lost", "error_a", "error_e",
        "error_ew", "error_i", "error_ib", "error_m", "error_r", "error_re", "error_s", "error_splt", "error_sv",
        "error_v", "error_vn", "error_vt", "error_w",
    )},
    "site_names": {"trace_site", "site"},
}  # fmt: skip


#: What the first users read of site_sonar, the standard inputs of their training library, as of 1 January 2027: 64 columns.
#: They need an entry; the rest of that table may be left out. {test: its fields}, "" for the host itself.
FIRST_USERS_READ = {
    "": "ce_name host_id last_updated",
    "cgroups2_checking": "execution_time",
    "connectivity": "execution_time ipv6_icmp_status",
    "container_enabled": "execution_time",
    "cpu_info": (
        "cpu_apicid cpu_bogomips cpu_cache_size cpu_core_id cpu_cpu_cores cpu_cpu_family cpu_cpu_mhz "
        "cpu_processor_count cpu_siblings cpu_stepping execution_time"
    ),
    "cpulimit_checking": "execution_time",
    "cpuset_checking": "cpuset_prefix execution_time",
    "cvmfs_cache_size": "cvmfs_cache_size",
    "gcc_version": "execution_time",
    "lhcbmarks": "execution_time lhcbmarks",
    "max_namespaces": "max_namespaces",
    "os": "execution_time",
    "processes_visibility": "users_count",
    "ram_info": (
        "execution_time ram_kb_active_file_ ram_kb_anonhugepages ram_kb_buffers ram_kb_commitlimit "
        "ram_kb_directmap1g ram_kb_directmap2m ram_kb_directmap4k ram_kb_dirty ram_kb_inactive "
        "ram_kb_inactive_anon_ ram_kb_kernelstack ram_kb_memfree ram_kb_memtotal ram_kb_mlocked ram_kb_percpu "
        "ram_kb_shmem ram_kb_slab ram_kb_sunreclaim ram_kb_swapcached ram_kb_swapfree ram_kb_swaptotal "
        "ram_kb_vmallocchunk"
    ),
    "running_container": "execution_time",
    "singularity_debug": "execution_time",
    "taskset_other_processes": "execution_time",
    "taskset_own_process": "percentage_pinned",
    "ulimit": (
        "execution_time ulimit_current_max_user_processes ulimit_current_open_files ulimit_current_stack_size "
        "ulimit_filemax ulimit_hard_open_files ulimit_hard_pending_signals"
    ),
    "uname": "execution_time",
    "vulnerabilities": "execution_time",
}
FIRST_USERS = {f"{test}__{field}" if test else field for test, fields in FIRST_USERS_READ.items() for field in fields.split()}


def module(name: str) -> ast.Module:
    """A module of the ingest that is only read: it imports what is not installed here."""
    return ast.parse((SRC / "alice_ingest" / f"{name}.py").read_text())


def assigned(tree: ast.Module, name: str) -> ast.expr:
    for node in tree.body:
        targets = node.targets if isinstance(node, ast.Assign) else [node.target] if isinstance(node, ast.AnnAssign) else []
        if any(isinstance(target, ast.Name) and target.id == name for target in targets):
            return node.value
    raise AssertionError(f"nothing is called {name} any more")


@functools.cache
def tables_of_the_code() -> set[str]:
    events = module("events")
    return (
        set(views.TABLE_SPECS)
        | {table.args[0].value for table in assigned(events, "TABLES").elts}
        | set(ast.literal_eval(assigned(events, "WHOLE")))
        | {ast.literal_eval(assigned(module("sitesonar"), "TABLE"))}
    )


@functools.cache
def columns_of_the_code() -> dict[str, dict[str, str]]:
    """{table: {column of the lake: its name in the view}}; the second is the first where there is no view. A field of
    the contract that the lake does not have stands under its name in the view."""
    found = {
        table: {lake or name: name for name, lake in spec.columns.items()} | {name: name for name in spec.passthrough}
        for table, spec in views.TABLE_SPECS.items()
    }
    own = [key.value for key in assigned(module("sitesonar"), "COLUMNS").keys if isinstance(key, ast.Constant)]
    fields = [f"{test}__{name}" for test, names in sitesonar_fields.FIELDS.items() for name in names]
    found["site_sonar"] = {name: name for name in [*sitesonar_fields.TOP, *own, *fields]}
    return found


class NoKeyTwice(yaml.SafeLoader):
    """YAML's own reader takes the last of two entries with one name, and says nothing."""

    def construct_mapping(self, node, deep=False):
        keys = [self.construct_object(key, deep=deep) for key, _ in node.value]
        if twice := {key for key in keys if keys.count(key) > 1}:
            raise yaml.YAMLError(f"twice, line {node.start_mark.line + 1}: {sorted(twice)}")
        return super().construct_mapping(node, deep)


def read(text: str) -> dict:
    return yaml.load(text, Loader=NoKeyTwice)  # noqa: S506: a SafeLoader


@functools.cache
def the_list() -> dict:
    return read(LIST.read_text())


def covers(names, column: str) -> list[str]:
    """The entry that speaks of a column: its own, else every pattern that fits."""
    return [column] if column in names else [name for name in names if "*" in name and fnmatchcase(column, name)]


def faults_of_an_entry(entry: dict, sources: set[str]) -> list[str]:
    found = [f"without {key}" for key in sorted(NEEDED - set(entry)) + [k for k in entry if not entry[k]]]
    found += [f"does not know the word {key}" for key in sorted(set(entry) - MAY_HAVE)]
    if entry.get("known_from") not in KNOWN_FROM:
        found.append(f"known_from: {entry.get('known_from')}")
    if entry.get("changes") not in CHANGES:
        found.append(f"changes: {entry.get('changes')}")
    found += [f"a source that the list does not have: {name}" for name in entry.get("source") or [] if name not in sources]
    if (entry.get("meaning") == "unknown") != ("looked_at" in entry):
        found.append("looked_at belongs to an unknown meaning, and to no other")
    return found


def faults(document: dict) -> list[str]:
    found = []
    tables, sources = document["tables"], set(document["sources"])
    both = [*tables, *document["left_out_tables"]]
    if sorted(both) != sorted(tables_of_the_code()):
        found.append(f"tables: {sorted(set(both) ^ tables_of_the_code()) or 'one is listed and left out'}")
    code = columns_of_the_code()
    for table, says in tables.items():
        listed, left_out = says["columns"], says.get("left_out", {})
        views_names = code.get(table, {})
        columns = set(views_names) | SEEN.get(table, set())
        spoken_of = set()
        for column in sorted(columns):
            entries = covers(listed, column)
            if len(entries) > 1:
                found.append(f"{table}.{column}: {len(entries)} patterns fit")
            if not entries and not (entries := covers(left_out, column)):
                found.append(f"{table}.{column}: neither listed nor left out")
            elif column in listed and column in left_out:
                found.append(f"{table}.{column}: listed and left out")
            spoken_of |= set(entries)
        if table == "site_sonar":
            found += [f"{table}.{name}: the first users read it" for name in sorted(FIRST_USERS) if not covers(listed, name)]
        found += [f"{table}.{name}: no such column" for name in {**listed, **left_out} if name not in spoken_of]
        for name, entry in listed.items():
            found += [f"{table}.{name}: {fault}" for fault in faults_of_an_entry(entry, sources)]
            in_the_view = views_names.get(name, name)
            if entry.get("contract", name) != in_the_view:
                found.append(f"{table}.{name}: the view calls it {in_the_view}")
        found += [f"{table}: SEEN has {name}, which the code knows" for name in sorted(set(views_names) & SEEN.get(table, set()))]
    used = {name for says in tables.values() for entry in says["columns"].values() for name in entry.get("source") or []}
    found += [f"a source that nothing names: {name}" for name in sorted(sources - used)]
    for word, allowed in (("known_from", KNOWN_FROM), ("changes", CHANGES)):
        if set(document["words"][word]) != allowed:
            found.append(f"the words of {word} are not explained as they are allowed")
    return found


def unknown(document: dict) -> int:
    return sum(entry.get("meaning") == "unknown" for says in document["tables"].values() for entry in says["columns"].values())


class TheList(unittest.TestCase):
    def test_every_column_is_there_or_left_out_and_none_is_made_up(self):
        self.assertEqual(faults(the_list()), [])

    def test_fewer_are_unknown_never_more(self):
        self.assertEqual(unknown(the_list()), UNKNOWN, "fewer: lower UNKNOWN. More: find out what the column means")

    def test_no_number_of_a_job_stands_in_it(self):
        self.assertIsNone(re.search(r"\b[3-9]\d{9}\b", LIST.read_text()))


class WhatItWouldFind(unittest.TestCase):
    def after(self, change) -> list[str]:
        document = copy.deepcopy(the_list())
        change(document["tables"], document)
        return faults(document)

    def test_a_column_that_is_missing(self):
        for table, column in (("trace", "walltime"), ("mon_jdls_parsed", "jdl__ttl"), ("job_info", "priority"), ("site_names", "site")):
            found = self.after(lambda tables, _: tables[table]["columns"].pop(column))
            self.assertIn(f"{table}.{column}: neither listed nor left out", found)

    def test_a_column_of_site_sonar_that_the_first_users_read(self):
        self.assertEqual(len(FIRST_USERS), 64)
        for column, says in (("ram_info__ram_kb_memtotal", "ram_info__ram_kb_memtotal"), ("os__execution_time", "*__execution_time")):
            found = self.after(lambda tables, _: tables["site_sonar"]["columns"].pop(says))
            self.assertIn(f"site_sonar.{column}: the first users read it", found)

    def test_a_column_or_a_pattern_that_is_made_up(self):
        for table, name in (("trace", "wall_time"), ("site_sonar", "*__duration"), ("job_counts", "entered_split")):
            entry = {"meaning": "x", "unit": "none", "known_from": "end", "changes": "never", "source": ["measured"]}
            self.assertEqual(self.after(lambda tables, _: tables[table]["columns"].update({name: entry})), [f"{table}.{name}: no such column"])

    def test_an_entry_without_one_of_the_four_or_with_another_word(self):
        for key in sorted(NEEDED):
            self.assertIn(f"trace.host: without {key}", self.after(lambda tables, _: tables["trace"]["columns"]["host"].pop(key)))
        for key, word in (("known_from", "later"), ("changes", "sometimes")):
            self.assertEqual(self.after(lambda tables, _: tables["trace"]["columns"]["host"].update({key: word})), [f"trace.host: {key}: {word}"])

    def test_another_name_than_the_views(self):
        found = self.after(lambda tables, _: tables["mon_jdls_parsed"]["columns"]["jdl__ttl"].pop("contract"))
        self.assertEqual(found, ["mon_jdls_parsed.jdl__ttl: the view calls it TTL"])

    def test_an_unknown_meaning_that_does_not_say_what_was_looked_at(self):
        found = self.after(lambda tables, _: tables["trace"]["columns"]["host"].update(meaning="unknown"))
        self.assertEqual(found, ["trace.host: looked_at belongs to an unknown meaning, and to no other"])

    def test_a_table_that_nobody_speaks_of(self):
        self.assertEqual(self.after(lambda _, document: document["left_out_tables"].clear()), ["tables: ['pipeline_runs']"])

    def test_a_source_that_is_not_there(self):
        found = self.after(lambda _, document: document["sources"].pop("overwaiting"))
        self.assertIn("job_info.status: a source that the list does not have: overwaiting", found)

    def test_a_column_that_is_there_twice(self):
        with self.assertRaises(yaml.YAMLError):
            read("host: {unit: none}\nhost: {unit: seconds}\n")


if __name__ == "__main__":
    unittest.main()
