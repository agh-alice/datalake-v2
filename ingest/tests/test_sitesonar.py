"""`run-sitesonar` (alice_ingest.sitesonar), against a lake on disk and a CERN of our own. Every host, site and value
here is made up."""

from __future__ import annotations

import json
import logging
import lzma
import re
import socket
import threading
import time
from datetime import datetime, timezone

import pyarrow as pa
import pytest
import requests
from pyiceberg.exceptions import CommitFailedException
from test_tracing import ON, attributes_are_of_the_list, exported, traced  # noqa: F401  (exported: a fixture)

from alice_ingest import lake as lake_writes
from alice_ingest import maintenance, runs, sitesonar
from alice_ingest.sitesonar_fields import DECIMAL, FIELDS, FLAGS, TEXT, WHOLE, YES_NO, ListOf, OneOf

BASE_URL = "http://sitesonar.invalid/download/"
ENV = {"SITESONAR_URL": BASE_URL}
MEASURED = int(datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc).timestamp())
#: planted where nothing may be read
SECRET = "PLANTED-VALUE-must-not-show"


def epoch(day: int) -> int:
    """The name of the file that is made on this day of December 2026."""
    return int(datetime(2026, 12, day, 21, 59, tzinfo=timezone.utc).timestamp())


def host(host_id: int = 1, last_updated: int = MEASURED, tests: dict | None = None, **top) -> dict:
    if tests is None:
        tests = {"max_namespaces": {"EXITCODE": 0, "EXECUTION_TIME": 1, "MAX_NAMESPACES": 100 + host_id}}
    line = {"host_id": host_id, "hostname": f"node-{host_id}", "ce_name": "ALICE::Nowhere::CE", "addr": "somewhere",
            "last_updated": last_updated, "test_results_json": tests}  # fmt: skip
    return {**line, **top}


def packed(*lines) -> bytes:
    """A file: a line a host; a line that is text is taken as it is."""
    text = "".join((line if isinstance(line, str) else json.dumps(line)) + "\n" for line in lines)
    return lzma.compress(text.encode())


class Response:
    def __init__(self, url: str, body):
        self.url, self.status_code = url, 200 if body is not None else 404
        self.content = body if isinstance(body, bytes) else (body or "").encode()

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} for {self.url}", response=self)

    def iter_content(self, size):
        for start in range(0, len(self.content), size):
            yield self.content[start : start + size]

    def close(self):
        pass


class Cern:
    """The directory and its files. `files`: {epoch: bytes}; `failing`: {url or epoch: [exceptions, one a request]}."""

    def __init__(self):
        self.files: dict[int, bytes] = {}
        self.failing: dict = {}
        self.asked: list = []
        self.listing: str | None = None

    def page(self) -> str:
        if self.listing is not None:
            return self.listing
        links = (f'<a href="/download/site-sonar-{e}.out.xz">x</a>' for e in sorted(self.files, reverse=True))
        return "<html>" + "".join(links) + "</html>"

    def get(self, url, timeout=None, allow_redirects=True, stream=False):
        assert timeout, "a request without a timeout can hang for ever"
        assert stream and not allow_redirects, "the answer is read as it comes, and from nowhere else"
        found = re.search(r"site-sonar-(\d+)\.out\.xz$", url)
        what = int(found[1]) if found else url
        self.asked.append(what)
        if self.failing.get(what):
            raise self.failing[what].pop(0)
        return Response(url, self.files.get(what) if found else self.page())

    def fetched(self) -> list[int]:
        return [what for what in self.asked if isinstance(what, int)]


def today(monkeypatch, day: int, hour: int = 23) -> None:
    monkeypatch.setattr(sitesonar, "_now", lambda: datetime(2026, 12, day, hour, 30, tzinfo=timezone.utc))


@pytest.fixture
def cern(monkeypatch):
    server = Cern()
    monkeypatch.setattr(sitesonar, "_session", lambda: server)
    monkeypatch.setattr(sitesonar, "RETRY_PAUSE_SECONDS", 0)
    today(monkeypatch, 24)
    return server


def step(env=ENV, limit=None) -> tuple[int, dict]:
    """(exit code, the step's numbers of the table)."""
    with runs.book("run-sitesonar", {}) as book:
        code = sitesonar.run(env, limit=limit)
    return code, book.numbers.get("site_sonar", {})


def rows(lake) -> list[dict]:
    return sorted(lake.rows("site_sonar"), key=lambda row: (row["host_id"], row["last_updated"]))


def keys(lake) -> list[tuple[int, int]]:
    return [(row["host_id"], row["last_updated"]) for row in rows(lake)]


# --------------------------------------------------------------------------
# The list
# --------------------------------------------------------------------------

#: what the first users of the table asked for (1 January 2027), in small letters as CERN names them
ASKED_FOR = {
    "cpuset_checking": ["cpuset_prefix", "execution_time"],
    "cpu_info": [
        "cpu_cache_size", "cpu_cpu_mhz", "cpu_core_id", "cpu_siblings", "cpu_cpu_cores", "cpu_stepping",
        "cpu_processor_count", "cpu_apicid", "cpu_bogomips", "cpu_cpu_family", "execution_time",
    ],  # fmt: skip
    "lhcbmarks": ["lhcbmarks", "execution_time"],
    "ulimit": [
        "ulimit_hard_pending_signals", "ulimit_current_stack_size", "ulimit_filemax", "ulimit_current_open_files",
        "ulimit_current_max_user_processes", "ulimit_hard_open_files", "execution_time",
    ],  # fmt: skip
    "ram_info": ["execution_time"] + [
        f"ram_kb_{name}"
        for name in (
            "directmap1g", "slab", "sunreclaim", "vmallocchunk", "memtotal", "swaptotal", "commitlimit",
            "directmap2m", "swapcached", "buffers", "inactive(anon)", "dirty", "shmem", "inactive", "memfree",
            "percpu", "directmap4k", "mlocked", "anonhugepages", "kernelstack", "active(file)", "swapfree",
        )
    ],  # fmt: skip
    "cvmfs_cache_size": ["cvmfs_cache_size"],
    "max_namespaces": ["max_namespaces"],
    "connectivity": ["ipv6_icmp_status", "execution_time"],
    "processes_visibility": ["users_count"],
    "taskset_own_process": ["percentage_pinned"],
    **{
        test: ["execution_time"]
        for test in (
            "cpulimit_checking", "vulnerabilities", "taskset_other_processes", "singularity_debug", "uname",
            "running_container", "gcc_version", "os", "container_enabled", "cgroups2_checking",
        )
    },  # fmt: skip
}


class TestTheList:
    def test_has_what_the_first_users_asked_for(self):
        asked = {f"{test}__{sitesonar.column_name(name)}" for test, names in ASKED_FOR.items() for name in names}
        assert asked <= set(sitesonar.COLUMNS), sorted(asked - set(sitesonar.COLUMNS))
        assert {"host_id", "ce_name", "last_updated", "hostname"} <= set(sitesonar.COLUMNS)
        assert "ram_info__ram_kb_inactive_anon_" in sitesonar.COLUMNS

    def test_names_are_columns_and_types_are_known(self):
        for test, fields in FIELDS.items():
            assert test == sitesonar.column_name(test)
            for name, kind in fields.items():
                assert name == sitesonar.column_name(name), (test, name)
                known = kind in (WHOLE, DECIMAL, YES_NO, TEXT, FLAGS) or isinstance(kind, (ListOf, OneOf))
                assert known, (test, name, kind)
        named = sum(len(fields) for fields in FIELDS.values())
        assert len(sitesonar.COLUMNS) == named + 7  # no two fall on one: 4 of the host, and the three we add

    def test_what_the_plan_leaves_out_is_not_on_it(self):
        for test in ("env", "ipv6counters", "longlived_procs", "home", "tmp", "dmi"):
            assert test not in FIELDS
        for column in (
            "memorylimit_checking__condor_job_classad_contents", "memorylimit_checking__condor_machine_classad_contents",
            "memorylimit_checking__cgroup", "memorylimit_checking__accounting", "cpulimit_checking__cgroup",
            "cpulimit_checking__accounting", "cpuset_checking__cpuset_cgroup", "disk_size__all_filesystems",
            "disk_size__our_filesystem", "taskset_other_processes__entries", "generic__security_deleted_executable",
            "uname__uname", "jalien_version__compilinghostname", "addr", "vulnerabilities__kernel_flags",
            "jalien_version__tagfromenv",
        ):  # fmt: skip
            assert column not in sitesonar.COLUMNS, column
        assert not [column for column in sitesonar.COLUMNS if column.startswith("container_enabled__singularity")]


# --------------------------------------------------------------------------
# A row
# --------------------------------------------------------------------------


class TestARow:
    def test_plain_typed_columns(self, lake, cern):
        tests = {
            "CPU_Info": {"CPU_cpu_MHz": 2000, "CPU_core_id": "3", "CPU_fpu": True, "CPU_model_name": "A Processor",
                         "CPU_flags": ["fpu", "vme"]},
            "gpu": {"GPUs": [{"Count": 2, "Model": "An Accelerator", "Vendor": "A Maker", "Architecture": "x"}]},
            "ram_info": {"RAM_KB_Inactive(anon)": 5},
        }  # fmt: skip
        cern.files[epoch(24)] = packed(host(tests=tests))
        assert step()[0] == 0
        (row,) = rows(lake)
        assert row["cpu_info__cpu_cpu_mhz"] == 2000.0 and row["cpu_info__cpu_core_id"] == 3
        assert row["cpu_info__cpu_fpu"] is True and row["cpu_info__cpu_model_name"] == "A Processor"
        assert json.loads(row["cpu_info__cpu_flags"]) == ["fpu", "vme"]
        gpu = {"count": 2, "model": "An Accelerator", "vendor": "A Maker", "architecture": "x"}
        assert json.loads(row["gpu__gpus"]) == [gpu]
        assert row["ram_info__ram_kb_inactive_anon_"] == 5
        assert row["os__os_id"] is None  # a test this host did not run
        assert (row["host_id"], row["hostname"], row["ce_name"]) == (1, "node-1", "ALICE::Nowhere::CE")
        assert (row["last_updated"], row["last_updated_ms"]) == (MEASURED, MEASURED * 1000)
        assert row["source_file"] == epoch(24)
        schema = lake.catalog().load_table("alice.site_sonar").schema().as_arrow()
        assert schema.names == list(sitesonar.COLUMNS)
        kinds = [schema.field(name).type for name in ("host_id", "cpu_info__cpu_cpu_mhz", "cpu_info__cpu_fpu")]
        assert kinds == [pa.int64(), pa.float64(), pa.bool_()]

    def test_the_result_of_the_tests_can_be_a_text(self, lake, cern):
        tests = {"max_namespaces": {"MAX_NAMESPACES": 7}}
        cern.files[epoch(24)] = packed(host(1, tests=tests), host(2, tests=json.dumps(tests)))
        assert step()[0] == 0
        assert [row["max_namespaces__max_namespaces"] for row in rows(lake)] == [7, 7]

    def test_fields_of_mixed_kind(self, lake, cern):
        """What stopped the import before: whole numbers without ".0", numbers beside empty texts, and one name in two
        spellings of which one sends text."""
        first = {
            "taskset_other_processes": {"PERCENTAGE_PINNED_CPUS": 50},
            "lhcbmarks": {"LHCbMarks": 12},
            "cpuset_checking": {"CPU_AMOUNT": ""},
            "loop_devices": {"max_loop_devices": ""},
            "cpu_info": {"CPU_BogoMIPS": "50.00"},
            "cvmfs_version": {"CVMFS_CACHE_REFCOUNT": "yes"},
        }
        second = {
            "taskset_other_processes": {"PERCENTAGE_PINNED_CPUS": 12.5},
            "lhcbmarks": {"LHCbMarks": 12.5},
            "cpuset_checking": {"CPU_AMOUNT": 4},
            "loop_devices": {"max_loop_devices": 256},
            "cpu_info": {"CPU_bogomips": 4000.5},
            "cvmfs_version": {"CVMFS_CACHE_REFCOUNT": 3},
        }
        cern.files[epoch(24)] = packed(host(1, tests=first), host(2, tests=second))
        code, numbers = step()
        assert code == 0 and numbers["values_not_fitting"] == 0
        columns = (
            "taskset_other_processes__percentage_pinned_cpus", "lhcbmarks__lhcbmarks", "cpuset_checking__cpu_amount",
            "loop_devices__max_loop_devices", "cpu_info__cpu_bogomips", "cvmfs_version__cvmfs_cache_refcount",
        )  # fmt: skip
        found = [[row[column] for column in columns] for row in rows(lake)]
        assert found == [[50.0, 12.0, None, None, 50.0, "yes"], [12.5, 12.5, 4, 256, 4000.5, "3"]]

    @pytest.mark.parametrize("order", [("CPU_BogoMIPS", "CPU_bogomips"), ("CPU_bogomips", "CPU_BogoMIPS")])
    def test_two_fields_of_one_name_take_the_number(self, lake, cern, order):
        values = {"CPU_bogomips": 4000.0, "CPU_BogoMIPS": "50.00"}
        cern.files[epoch(24)] = packed(host(tests={"cpu_info": {name: values[name] for name in order}}))
        code, numbers = step()
        assert code == 0 and numbers["values_not_fitting"] == 0
        assert rows(lake)[0]["cpu_info__cpu_bogomips"] == 4000.0

    def test_two_fields_of_one_name_take_a_text_that_reads_as_one(self, lake, cern):
        cern.files[epoch(24)] = packed(
            host(1, tests={"cpu_info": {"CPU_bogomips": "", "CPU_BogoMIPS": "50.00"}}),
            host(2, tests={"cpu_info": {"CPU_bogomips": "unknown", "CPU_BogoMIPS": "50.00"}}),
        )
        code, numbers = step()
        assert code == 0 and numbers["values_not_fitting"] == 0
        assert [row["cpu_info__cpu_bogomips"] for row in rows(lake)] == [50.0, 50.0]

    @pytest.mark.parametrize(
        "test, field, value",
        [
            ("max_namespaces", "MAX_NAMESPACES", "many"),
            ("max_namespaces", "MAX_NAMESPACES", True),
            ("max_namespaces", "MAX_NAMESPACES", 1.5),
            ("max_namespaces", "MAX_NAMESPACES", 2**70),
            ("max_namespaces", "MAX_NAMESPACES", "1_000"),
            ("max_namespaces", "MAX_NAMESPACES", [1]),
            ("cpu_info", "CPU_cpu_MHz", "nan"),
            ("cpu_info", "CPU_cpu_MHz", float("inf")),
            ("cpu_info", "CPU_cpu_MHz", "1e999"),
            ("cpu_info", "CPU_fpu", 1),
            ("cpu_info", "CPU_fpu", "perhaps"),
            ("cpu_info", "CPU_model_name", {"a": "b"}),
            ("cpu_info", "CPU_model_name", ["a"]),
            ("cpu_info", "CPU_flags", "fpu"),
            ("cpu_info", "CPU_flags", [{"a": "b"}]),
            ("gpu", "GPUs", ["a"]),
            ("gpu", "GPUs", [{"Model": {"a": "b"}}]),
        ],
    )
    def test_a_value_that_does_not_fit_is_null_and_counted(self, lake, cern, capsys, test, field, value):
        cern.files[epoch(24)] = packed(host(tests={test: {field: value, "EXITCODE": 0}}))
        code, numbers = step()
        column = f"{test}__{field.lower()}"
        assert code == 0 and (numbers["values_not_fitting"], numbers["rows"]) == (1, 1)
        (row,) = rows(lake)
        assert row[column] is None and row[f"{test}__exitcode"] == 0
        assert f"values_not_fitting_in={column}:1\n" in capsys.readouterr().out

    def test_no_value_is_not_counted(self, lake, cern):
        tests = {"max_namespaces": {"MAX_NAMESPACES": ""}, "cpu_info": {"CPU_fpu": None, "CPU_model_name": ""}}
        cern.files[epoch(24)] = packed(host(tests=tests))
        code, numbers = step()
        assert code == 0 and numbers["values_not_fitting"] == 0
        (row,) = rows(lake)
        assert row["max_namespaces__max_namespaces"] is None and row["cpu_info__cpu_fpu"] is None
        assert row["cpu_info__cpu_model_name"] == ""  # a text is what the host said

    def test_a_text_that_cannot_be_written_as_it_is(self, lake, cern):
        """Half of a pair of surrogates: JSON takes it, a file of the lake does not."""
        tests = {"cpu_info": {"CPU_model_name": "a\ud800b", "CPU_flags": ["\udc00"]}}
        cern.files[epoch(24)] = packed(host(tests=tests))
        assert step()[0] == 0
        assert rows(lake)[0]["cpu_info__cpu_model_name"] == "a?b"

    @pytest.mark.parametrize(
        "test, field, value, taken",
        [
            ("cpu_info", "CPU_model_name", "a" * 256, True),
            ("cpu_info", "CPU_model_name", "a" * 257, False),
            ("cpu_info", "CPU_model_name", "one\nand two", False),
            ("cpu_info", "CPU_model_name", "one\rand two", False),
            ("cpu_info", "CPU_model_name", "one\u2028and two", False),
            ("cpu_info", "CPU_flags", ["f" * 19] * 180, True),
            ("cpu_info", "CPU_flags", ["f" * 19] * 200, False),  # more than 4,096 in all
            ("cpu_info", "CPU_flags", ["f" * 257], False),
            ("cpu_info", "CPU_flags", ["one\nand two"], False),
            ("cpu_info", "CPU_features", "feature " * 511, True),
            ("cpu_info", "CPU_features", "feature " * 513, False),
            ("cpu_info", "CPU_vmx_flags", "f" * 257, False),  # one word
            ("cpu_info", "CPU_bugs", "bug " * 1000, True),
            ("vulnerabilities", "KERNEL_VULNERABILITIES", [{"name": "n", "output": "o " * 100}] * 10, True),
            ("vulnerabilities", "KERNEL_VULNERABILITIES", [{"name": "n", "output": "o" * 257}], False),
            ("vulnerabilities", "KERNEL_VULNERABILITIES", [{"name": "n", "output": "o " * 100}] * 30, False),
            ("cpu_info", "CPU_power_management", ["ts"] * 100, False),  # not one of the long lists
            ("linger", "LINGERING", "ENABLED", True),
            ("linger", "LINGERING", "DISABLED", True),
            ("linger", "LINGERING", "UNKNOWN", True),
            ("linger", "LINGERING", "somebody", False),
        ],
    )
    def test_a_text_is_one_short_line(self, lake, cern, test, field, value, taken):
        cern.files[epoch(24)] = packed(host(tests={test: {field: value}}))
        code, numbers = step()
        assert code == 0 and (numbers["rows"], numbers["values_not_fitting"]) == (1, 0 if taken else 1)
        assert (rows(lake)[0][f"{test}__{field.lower()}"] is not None) == taken

    def test_the_names_of_a_host_and_its_site_are_texts_too(self, lake, cern):
        cern.files[epoch(24)] = packed(host(hostname="a\nb", ce_name="c" * 300))
        assert step()[1]["values_not_fitting"] == 2
        assert (rows(lake)[0]["hostname"], rows(lake)[0]["ce_name"]) == (None, None)

    def test_a_test_that_is_no_object_is_said_as_a_test(self, lake, cern, capsys):
        cern.files[epoch(24)] = packed(host(tests={"uname": "nothing", "max_namespaces": {"MAX_NAMESPACES": "x"}}))
        assert step()[1]["values_not_fitting"] == 2
        out = capsys.readouterr().out
        assert "tests_not_objects=uname:1\n" in out
        assert "values_not_fitting_in=max_namespaces__max_namespaces:1\n" in out

    @pytest.mark.parametrize(
        "measured, taken",
        [(0, False), (1577836799, False), (1577836800, True), (epoch(24) + 3600, True), (epoch(24) + 3601, False)],
        ids=["1970", "before 2020", "2020", "an hour after the file", "later"],
    )
    def test_a_host_whose_clock_is_wrong(self, lake, cern, measured, taken):
        cern.files[epoch(24)] = packed(host(1), host(2, last_updated=measured))
        code, numbers = step()
        assert code == 0 and numbers["lines_broken"] == (0 if taken else 1)
        assert len(rows(lake)) == (2 if taken else 1)

    def test_hosts_of_the_same_name(self, lake, cern):
        cern.files[epoch(24)] = packed(host(1, hostname="node-a"), host(2, hostname="node-a"))
        assert step()[0] == 0
        assert keys(lake) == [(1, MEASURED), (2, MEASURED)]


# --------------------------------------------------------------------------
# What is not on the list
# --------------------------------------------------------------------------


class TestWhatIsNotRead:
    def planted(self) -> dict:
        tests = {
            "env": {"SOME_CREDENTIAL": SECRET, f"A_NAME_{SECRET}": 1},
            "ipv6counters": {f"COUNTER_{SECRET}": SECRET},
            "a_new_test": {"SOME_CREDENTIAL": SECRET},
            "max_namespaces": {"MAX_NAMESPACES": 5, "SOMETHING_NEW": SECRET},
            "memorylimit_checking": {"CONDOR_JOB_CLASSAD_CONTENTS": SECRET, "CONDOR_MACHINE_CLASSAD_CONTENTS": SECRET},
            "container_enabled": {"SINGULARITY_SOMETHING": SECRET},
            "gpu": {"GPUs": [{"Model": "An Accelerator", "Serial": SECRET}]},
            # on the list, with a value that does not fit
            "cvmfs_cache_size": {"CVMFS_CACHE_SIZE": SECRET},
            "cpu_info": {"CPU_fpu": SECRET, "CPU_model_name": {"k": SECRET}},
        }
        return host(tests=tests, addr=SECRET, something_new=SECRET)

    def everything(self, lake, capsys, caplog, spans) -> str:
        said = capsys.readouterr()
        of_spans = [
            (s.name, dict(s.attributes), s.status.description, [(e.name, dict(e.attributes)) for e in s.events])
            for s in spans
        ]
        return "\n".join([said.out, said.err, caplog.text, repr(of_spans), repr(rows(lake))])

    def test_appears_nowhere(self, lake, cern, capsys, caplog, exported):
        caplog.set_level(logging.DEBUG)
        cern.files[epoch(24)] = packed(self.planted(), f'{{"host_id": 2, "env": "{SECRET}', SECRET)
        (code, numbers), spans = traced(exported, "run-sitesonar", step, {**ON, **ENV})
        assert code == 0 and len(rows(lake)) == 1 and numbers["lines_broken"] == 2
        assert SECRET not in self.everything(lake, capsys, caplog, spans)
        assert rows(lake)[0]["max_namespaces__max_namespaces"] == 5

    def test_names_of_what_is_new_are_said_but_none_of_the_environment(self, lake, cern, capsys, monkeypatch):
        monkeypatch.setattr(sitesonar, "SAID_HOSTS", 1)
        cern.files[epoch(24)] = packed(self.planted())
        code, numbers = step()
        out = capsys.readouterr().out
        assert code == 0
        assert "unknown_tests=a_new_test\n" in out
        assert "unknown_fields=gpu__gpus.serial,max_namespaces__something_new,something_new\n" in out
        assert numbers["fields_unknown"] == 4  # the three above and the new test's one field
        for name in ("some_credential", "a_name_", "counter_", "classad", "singularity_something", "addr"):
            assert name not in out.lower(), name

    def test_what_is_known_and_left_out_is_not_called_unknown(self, lake, cern):
        tests = {
            "env": {"A": 1}, "ipv6counters": {"B": 2}, "dmi": {"DMI": []}, "home": {"HOME": "x"},
            "uname": {"UNAME": "x", "EXITCODE": 0}, "container_enabled": {"SINGULARITY_BIND": "x"},
            "generic": {"SECURITY_ANYTHING": "x"},
        }  # fmt: skip
        cern.files[epoch(24)] = packed(host(tests=tests))
        assert step()[1]["fields_unknown"] == 0

    def test_a_test_with_nothing_in_it_is_not_called_new(self, lake, cern, capsys):
        cern.files[epoch(24)] = packed(host(tests={"a_new_test": {}}))
        assert step()[1]["fields_unknown"] == 0
        assert "unknown" not in capsys.readouterr().out

    def hosts(self, tests: dict, count: int, first: int = 1, **top) -> list[dict]:
        return [host(n, tests=tests, **top) for n in range(first, first + count)]

    @pytest.mark.parametrize("count, said", [(99, False), (100, True)])
    def test_a_name_is_said_where_a_hundred_hosts_of_a_file_have_it(self, lake, cern, capsys, count, said):
        """A name can be a value: what a probe takes for a field can be a line of one host's file."""
        tests = {"a_new_test": {"A": 1}, "os": {"OS_NEW": 1}, "gpu": {"GPUs": [{"serial": 1}]}}
        others = self.hosts({}, 100, first=1000)
        cern.files[epoch(24)] = packed(*self.hosts(tests, count, top_new=1), *others)
        assert step()[1]["fields_unknown"] == 4
        out = capsys.readouterr().out
        if said:
            assert "unknown_tests=a_new_test\n" in out
            assert "unknown_fields=gpu__gpus.serial,os__os_new,top_new\n" in out
        else:
            assert "unknown_tests=1 not said\n" in out and "unknown_fields=3 not said\n" in out
            assert not [name for name in ("a_new_test", "os_new", "serial", "top_new") if name in out]

    def test_hosts_are_counted_within_one_file_and_each_once(self, lake, cern, capsys, monkeypatch):
        today(monkeypatch, 25)
        tests = {"os": {"OS_NEW": 1}}
        cern.files[epoch(24)] = packed(*self.hosts(tests, 60))
        again = [host(1, MEASURED + n, tests) for n in range(100)]  # one host, a hundred lines
        cern.files[epoch(25)] = packed(*self.hosts(tests, 60, first=100), *again)
        monkeypatch.setattr(sitesonar, "SAID_HOSTS", 100)
        assert step()[0] == 0
        assert "unknown_fields=1 not said\n" in capsys.readouterr().out

    def test_a_name_longer_than_forty_signs_is_counted_and_not_said(self, lake, cern, capsys):
        forty, longer = "f" * 40, "g" * 41
        tests = {
            # with its test in front a name of forty is longer: the test's name is ours, and does not count
            "memorylimit_checking": {forty: 1, longer: 1},
            "gpu": {"GPUs": [{"h" * 41: 1}]},
            "t" * 40: {"A": 1},
            "u" * 41: {"A": 1},
        }
        cern.files[epoch(24)] = packed(*self.hosts(tests, 100, **{"v" * 41: 1}))
        code, numbers = step()
        out = capsys.readouterr().out
        assert code == 0 and numbers["fields_unknown"] == 6
        assert f"unknown_tests={'t' * 40} and 1 not said\n" in out
        assert f"unknown_fields=memorylimit_checking__{forty} and 3 not said\n" in out
        assert not [letter for letter in "ghuv" if letter * 20 in out]

    def test_many_unknown_names_are_counted_and_not_all_said(self, lake, cern, capsys):
        cern.files[epoch(24)] = packed(*self.hosts({"os": {f"OS_NEW_{n:03}": 1 for n in range(100)}}, 100))
        assert step()[1]["fields_unknown"] == 100
        out = capsys.readouterr().out
        assert "unknown_fields=os__os_new_000," in out and ",os__os_new_019 and 80 more\n" in out

    @pytest.mark.parametrize("rejected", [[["PLANTED-VALUE-must-not-show"]], [None], [[123]], ["a word"]])
    def test_keys_are_looked_at_only_of_the_list_that_was_taken(
        self, lake, cern, capsys, monkeypatch, rejected
    ):
        """Two spellings of one name, one of them no list of objects: what is in it is no key."""
        monkeypatch.setattr(sitesonar, "SAID_HOSTS", 1)
        tests = {"gpu": {"GPUs": [{"Model": "A"}], "gpus": rejected}}
        cern.files[epoch(24)] = packed(host(tests=tests))
        code, numbers = step()
        assert code == 0 and (numbers["rows"], numbers["fields_unknown"]) == (1, 0)
        assert json.loads(rows(lake)[0]["gpu__gpus"]) == [{"model": "A"}]
        assert "planted" not in capsys.readouterr().out.lower()

    def test_an_error_in_reading_says_its_class_and_nothing_of_the_file(
        self, lake, cern, capsys, caplog, monkeypatch, exported
    ):
        """An exception's message can quote what it was about: int() does, Arrow does."""

        def quoting(value, kind):
            raise ValueError(f"cannot take {SECRET}")

        monkeypatch.setattr(sitesonar, "_taken", quoting)
        cern.files[epoch(24)] = packed(self.planted())
        (code, _), spans = traced(exported, "run-sitesonar", step, {**ON, **ENV})
        assert code == 1 and rows(lake) == []
        said = self.everything(lake, capsys, caplog, spans)
        assert SECRET not in said and "ValueError" in said


# --------------------------------------------------------------------------
# Which files, and which rows
# --------------------------------------------------------------------------


class TestFiles:
    def test_from_the_first_day_on_oldest_first(self, lake, cern, monkeypatch, capsys):
        today(monkeypatch, 26)
        for day in (22, 23, 24, 25, 26):
            cern.files[epoch(day)] = packed(host(1, MEASURED + day))
        assert step()[0] == 0
        assert cern.fetched() == [epoch(24), epoch(25), epoch(26)]
        assert "files_listed=5 since=2026-12-24 files_in_lake=0 files_to_fetch=3" in capsys.readouterr().out

    def test_the_first_day_is_a_setting(self, lake, cern, monkeypatch):
        today(monkeypatch, 25)
        for day in (24, 25):
            cern.files[epoch(day)] = packed(host(1, MEASURED + day))
        assert step({**ENV, "SITESONAR_SINCE": "2026-12-25"})[0] == 0
        assert cern.fetched() == [epoch(25)]

    def test_a_first_day_that_is_no_date(self, lake, cern):
        with pytest.raises(SystemExit, match="SITESONAR_SINCE"):
            sitesonar.run({**ENV, "SITESONAR_SINCE": "yesterday"})

    @pytest.mark.parametrize("how", ["option", "setting"])
    def test_at_most_so_many_files(self, lake, cern, monkeypatch, how):
        today(monkeypatch, 26)
        for day in (24, 25, 26):
            cern.files[epoch(day)] = packed(host(1, MEASURED + day))
        if how == "option":
            assert step({**ENV, "SITESONAR_LIMIT": "9"}, limit=2)[0] == 0
        else:
            assert step({**ENV, "SITESONAR_LIMIT": "2"})[0] == 0
        assert cern.fetched() == [epoch(24), epoch(25)]
        assert step(limit=2)[0] == 0
        assert cern.fetched() == [epoch(24), epoch(25), epoch(26)]

    def test_a_limit_that_is_no_number(self, lake, cern):
        with pytest.raises(SystemExit, match="SITESONAR_LIMIT"):
            sitesonar.run({**ENV, "SITESONAR_LIMIT": "all"})

    def test_the_same_file_twice_adds_nothing(self, lake, cern):
        cern.files[epoch(24)] = packed(host(1), host(2))
        assert step()[1]["rows"] == 2
        code, numbers = step()
        assert code == 0 and (numbers["files"], numbers["rows"]) == (0, 0)
        assert cern.fetched() == [epoch(24)] and len(rows(lake)) == 2

    def test_only_what_the_lake_lacks_is_written(self, lake, cern, monkeypatch):
        """A file has each host's newest result of the last seven days: much of it was in the one before."""
        today(monkeypatch, 25)
        cern.files[epoch(24)] = packed(host(1, MEASURED), host(2, MEASURED))
        cern.files[epoch(25)] = packed(host(1, MEASURED), host(2, MEASURED + 60), host(3, MEASURED - 60))
        code, numbers = step()
        assert code == 0 and (numbers["rows"], numbers["there_already"]) == (4, 1)
        assert keys(lake) == [(1, MEASURED), (2, MEASURED), (2, MEASURED + 60), (3, MEASURED - 60)]
        assert [row["source_file"] for row in rows(lake)] == [epoch(24), epoch(24), epoch(25), epoch(25)]

    def test_when_our_load_wrote_the_row(self, lake, cern, monkeypatch):
        """`source_file` is CERN's time. A day that is made up later is known to us only from when we write it."""
        today(monkeypatch, 24)
        cern.files[epoch(24)] = packed(host(1, MEASURED), host(2, MEASURED))
        assert step()[0] == 0
        today(monkeypatch, 26)
        cern.files[epoch(25)] = packed(host(1, MEASURED), host(3, MEASURED))
        assert step()[0] == 0
        written = [int(datetime(2026, 12, day, 23, 30, tzinfo=timezone.utc).timestamp() * 1000) for day in (24, 26)]
        assert [(row["host_id"], row["loaded_at_ms"]) for row in rows(lake)] == [
            (1, written[0]), (2, written[0]), (3, written[1])
        ]
        schema = lake.catalog().load_table("alice.site_sonar").schema()
        assert str(schema.find_field("loaded_at_ms").field_type) == "long"

    def test_a_table_from_before_grows_by_it_and_keeps_what_it_has(self, lake, cern, monkeypatch):
        today(monkeypatch, 25)
        with monkeypatch.context() as before:  # as the import wrote it
            before.setattr(sitesonar, "COLUMNS", {n: k for n, k in sitesonar.COLUMNS.items() if n != "loaded_at_ms"})
            before.setattr(sitesonar, "_stamped", lambda rows: rows)
            cern.files[epoch(24)] = packed(host(1))
            assert step()[0] == 0
        cern.files[epoch(25)] = packed(host(2))
        assert step()[0] == 0
        assert [row["loaded_at_ms"] is None for row in rows(lake)] == [True, False]
        assert [row["source_file"] for row in rows(lake)] == [epoch(24), epoch(25)]

    def test_one_commit_a_file(self, lake, cern, monkeypatch):
        today(monkeypatch, 25)
        for day in (24, 25):
            cern.files[epoch(day)] = packed(host(1, MEASURED + day))
        assert step()[0] == 0
        assert len(lake.catalog().load_table("alice.site_sonar").snapshots()) == 2

    def test_a_file_that_adds_nothing_does_not_count_against_the_limit(self, lake, cern, monkeypatch, capsys):
        """It leaves no trace in the lake and is read again: were it counted, enough of them would fill the limit."""
        today(monkeypatch, 26)
        cern.files[epoch(24)] = packed(host(1, MEASURED))
        cern.files[epoch(25)] = packed(host(1, MEASURED))
        cern.files[epoch(26)] = packed(host(2, MEASURED))
        assert step(limit=1)[1]["rows"] == 1
        code, numbers = step(limit=1)
        assert code == 0 and (numbers["rows"], numbers["days_missing"]) == (1, 0)
        assert keys(lake) == [(1, MEASURED), (2, MEASURED)]
        assert cern.fetched() == [epoch(24), epoch(25), epoch(26)]
        assert f"file={epoch(25)} adds no row" in capsys.readouterr().out

    def test_a_day_left_out_is_named_and_made_up_for(self, lake, cern, monkeypatch, capsys):
        today(monkeypatch, 26)
        cern.files[epoch(24)] = packed(host(1, MEASURED))
        cern.files[epoch(26)] = packed(host(1, MEASURED + 2))
        code, numbers = step()
        assert code == 0 and numbers["days_missing"] == 1
        assert "SITESONAR days_missing=1 days=2026-12-25\n" in capsys.readouterr().out
        cern.files[epoch(25)] = packed(host(1, MEASURED + 1))
        code, numbers = step()
        assert code == 0 and numbers["days_missing"] == 0 and cern.fetched()[-1] == epoch(25)
        assert [row["last_updated"] for row in rows(lake)] == [MEASURED, MEASURED + 1, MEASURED + 2]

    @pytest.mark.parametrize("hour, missing", [(21, 0), (23, 1)], ids=["before tonight's file is due", "after"])
    def test_tonights_file_is_missing_only_once_it_is_due(self, lake, cern, monkeypatch, hour, missing):
        cern.files[epoch(24)] = packed(host(1))
        today(monkeypatch, 25, hour)
        assert step()[1]["days_missing"] == missing

    def test_no_new_file_for_days_is_no_failure(self, lake, cern, monkeypatch):
        cern.files[epoch(24)] = packed(host(1))
        assert step()[0] == 0
        today(monkeypatch, 27)
        code, numbers = step()
        assert code == 0 and numbers["days_missing"] == 3

    def test_the_address_of_a_file_is_not_taken_from_the_page(self, lake, cern):
        cern.files[epoch(24)] = packed(host(1))
        cern.listing = (
            f'<a href="http://elsewhere.invalid/x/site-sonar-{epoch(24)}.out.xz">x</a>'
            f'<a href="site-sonar-{epoch(25)}9.out.xz">eleven digits</a><a href="site-sonar-999999999.out.xz">nine</a>'
        )
        assert sitesonar.list_source_files(cern.listing, BASE_URL) == [
            (epoch(24), f"{BASE_URL}site-sonar-{epoch(24)}.out.xz")
        ]
        assert step()[0] == 0 and cern.fetched() == [epoch(24)]

    @pytest.mark.parametrize(
        "limit, value, line",
        [
            ("LINE_BYTES", 1000, host(2, hostname="h" * 2000)),
            ("FILE_BYTES", 1000, host(2, hostname="h" * 2000)),
            ("FILE_LINES", 2, host(3)),
            ("NEW_NAMES", 5, host(3, tests={"os": {f"OS_NEW_{n}": 1 for n in range(6)}})),
            ("NEW_NAMES", 5, host(3, tests={"a_new_test": {f"A_{n}": 1 for n in range(6)}})),
        ],
        ids=["a line", "unpacked", "lines", "new names", "new names of a new test"],
    )
    def test_a_file_over_a_limit_is_not_read(self, lake, cern, monkeypatch, capsys, limit, value, line):
        today(monkeypatch, 25)
        cern.files[epoch(24)] = packed(host(1), host(2), line)
        cern.files[epoch(25)] = packed(host(9))
        monkeypatch.setattr(sitesonar, limit, value)
        code, numbers = step()
        assert code == 1 and numbers["rows"] == 1
        assert [row["host_id"] for row in rows(lake)] == [9]
        assert f"file={epoch(24)} NOT LOADED: Refused: " in capsys.readouterr().out

    def test_many_rows_are_put_together_a_part_at_a_time(self, lake, cern, monkeypatch):
        """Held as Python's objects, 100,000 rows would not fit the pod."""
        monkeypatch.setattr(sitesonar, "BATCH_ROWS", 2)
        cern.files[epoch(24)] = packed(*(host(n) for n in range(1, 8)))
        assert step()[1]["rows"] == 7
        assert [row["max_namespaces__max_namespaces"] for row in rows(lake)] == [101, 102, 103, 104, 105, 106, 107]
        assert {row["source_file"] for row in rows(lake)} == {epoch(24)}

    def test_a_list_without_any_file_is_a_failure(self, lake, cern):
        cern.listing = "<html>down for maintenance</html>"
        assert step()[0] == 1

    def test_a_list_that_cannot_be_had(self, lake, cern, capsys):
        cern.failing[BASE_URL] = [requests.ConnectionError("no route")] * 2
        assert step()[0] == 1
        assert "SITESONAR the list of files NOT READ: ConnectionError" in capsys.readouterr().out


class TestBreaks:
    def three_days(self, cern, monkeypatch):
        today(monkeypatch, 26)
        for day in (24, 25, 26):
            cern.files[epoch(day)] = packed(host(1, MEASURED + day))

    def test_a_fetch_that_fails_once_is_tried_again(self, lake, cern):
        cern.files[epoch(24)] = packed(host(1))
        cern.failing[epoch(24)] = [requests.Timeout("slow")]
        assert step()[0] == 0
        assert cern.fetched() == [epoch(24)] * 2 and len(rows(lake)) == 1

    def test_a_file_that_cannot_be_fetched_is_said_and_the_later_ones_go_in(
        self, lake, cern, monkeypatch, capsys
    ):
        self.three_days(cern, monkeypatch)
        cern.failing[epoch(25)] = [requests.ConnectionError("x")] * 2
        code, numbers = step()
        assert code == 1 and (numbers["files"], numbers["rows"], numbers["days_missing"]) == (2, 2, 1)
        assert cern.fetched() == [epoch(24), epoch(25), epoch(25), epoch(26)]
        out = capsys.readouterr().out
        assert f"file={epoch(25)} NOT LOADED: ConnectionError" in out and "days=2026-12-25\n" in out
        assert step()[0] == 0
        assert cern.fetched()[-1] == epoch(25)
        assert [row["source_file"] for row in rows(lake)] == [epoch(24), epoch(25), epoch(26)]

    def test_what_a_broken_file_had_is_known_from_the_next_that_has_it(self, lake, cern, monkeypatch):
        today(monkeypatch, 25)
        cern.files[epoch(24)] = b"<html>no</html>"
        cern.files[epoch(25)] = packed(host(1, MEASURED))
        assert step()[0] == 1
        cern.files[epoch(24)] = packed(host(1, MEASURED), host(2, MEASURED))
        assert step()[0] == 0
        assert [(row["host_id"], row["source_file"]) for row in rows(lake)] == [(1, epoch(25)), (2, epoch(24))]

    def test_a_file_that_fails_does_not_count_against_the_limit(self, lake, cern, monkeypatch):
        self.three_days(cern, monkeypatch)
        cern.files[epoch(24)] = b"<html>no</html>"
        code, numbers = step(limit=1)
        assert code == 1 and numbers["rows"] == 1
        assert [row["source_file"] for row in rows(lake)] == [epoch(25)]

    def test_a_file_can_be_left_out_for_good(self, lake, cern, monkeypatch, capsys):
        """The way past a file that stays broken: the step is green again, and what was left out is said and counted."""
        self.three_days(cern, monkeypatch)
        cern.files[epoch(25)] = b"<html>no</html>"
        assert step()[0] == 1
        capsys.readouterr()
        # one that is left out, one that the lake has already, one that CERN does not list
        skip = f"{epoch(25)}, {epoch(24)},12345,"
        code, numbers = step({**ENV, "SITESONAR_SKIP": skip})
        assert code == 0 and (numbers["files_skipped"], numbers["days_missing"]) == (1, 1)
        assert cern.fetched() == [epoch(24), epoch(25), epoch(25), epoch(26)]  # nothing since the red run
        out = capsys.readouterr().out
        assert f"files_to_fetch=0 files_skipped=1 skipped={epoch(25)}\n" in out and "days=2026-12-25\n" in out

    def test_a_day_of_a_file_left_out_is_not_missing_where_another_file_is_of_that_day(self, lake, cern, monkeypatch):
        today(monkeypatch, 25)
        cern.files[epoch(24)] = packed(host(1, MEASURED))
        cern.files[epoch(25) - 3600] = packed(host(1, MEASURED + 1))
        cern.files[epoch(25)] = b"<html>no</html>"
        code, numbers = step({**ENV, "SITESONAR_SKIP": str(epoch(25))})
        assert code == 0 and (numbers["files_skipped"], numbers["days_missing"]) == (1, 0)

    def test_what_to_leave_out_has_to_be_numbers(self, lake, cern):
        with pytest.raises(SystemExit, match="SITESONAR_SKIP"):
            sitesonar.run({**ENV, "SITESONAR_SKIP": "yesterday"})

    def test_a_file_that_is_not_there(self, lake, cern, capsys):
        cern.listing = f'<a href="/download/site-sonar-{epoch(24)}.out.xz">x</a>'
        assert step()[0] == 1
        assert "NOT LOADED: HTTPError 404" in capsys.readouterr().out

    @pytest.mark.parametrize(
        "spoil",
        [lambda whole: whole[: len(whole) // 2], lambda whole: whole[:-4], lambda whole: b"<html>no</html>", lambda _: b""],
        ids=["cut off", "cut off at the very end", "no xz", "empty"],
    )
    def test_a_file_that_cannot_be_unpacked_leaves_nothing_of_itself(self, lake, cern, monkeypatch, spoil):
        self.three_days(cern, monkeypatch)
        cern.files[epoch(25)] = spoil(packed(*(host(n, MEASURED + 25) for n in range(1, 400))))
        code, numbers = step()
        assert code == 1 and numbers["rows"] == 2
        assert sorted(row["source_file"] for row in rows(lake)) == [epoch(24), epoch(26)]
        cern.files[epoch(25)] = packed(host(1, MEASURED + 25))
        assert step()[0] == 0 and len(rows(lake)) == 3

    def test_a_broken_line_is_counted_and_skipped(self, lake, cern):
        cern.files[epoch(24)] = packed(
            host(1), '{"host_id": 2, ', "[1, 2]", "", {"hostname": "no-key"}, host(3, last_updated="soon"),
            host(4, tests="{not json"), {**host(5), "test_results_json": None}, "[" * 100_000, host(6),
        )  # fmt: skip
        code, numbers = step()
        assert code == 0 and numbers["lines_broken"] == 7
        assert [host_id for host_id, _ in keys(lake)] == [1, 6]

    @pytest.mark.parametrize("empty", [packed(), packed("", "  ")], ids=["an empty archive", "empty lines"])
    def test_a_file_without_a_row_is_not_read(self, lake, cern, monkeypatch, capsys, empty):
        cern.files[epoch(24)] = empty
        code, numbers = step()
        assert code == 1 and (numbers["files"], numbers["days_missing"]) == (0, 1)
        assert f"file={epoch(24)} NOT LOADED: no row of it can be read" in capsys.readouterr().out

    def test_a_file_of_which_no_line_can_be_read_is_a_failure(self, lake, cern, monkeypatch):
        today(monkeypatch, 25)
        cern.files[epoch(24)] = packed({"hostId": 1}, {"hostId": 2})
        cern.files[epoch(25)] = packed(host(1))
        code, numbers = step()
        assert code == 1 and (numbers["lines_broken"], numbers["rows"]) == (2, 1)

    def test_a_run_that_breaks_off_between_two_files_goes_on(self, lake, cern, monkeypatch):
        self.three_days(cern, monkeypatch)
        swap, commits = lake_writes.swap_files, []

        def die_at_the_second(table, old, new):
            commits.append(1)
            if len(commits) == 2:
                raise ConnectionResetError("the catalogue is gone")
            swap(table, old, new)

        with monkeypatch.context() as patched:
            patched.setattr(lake_writes, "swap_files", die_at_the_second)
            with pytest.raises(ConnectionResetError):
                step()
        assert keys(lake) == [(1, MEASURED + 24)]
        assert step()[0] == 0
        assert keys(lake) == [(1, MEASURED + 24), (1, MEASURED + 25), (1, MEASURED + 26)]
        assert cern.fetched() == [epoch(24), epoch(25), epoch(25), epoch(26)]

    def test_two_runs_do_not_both_write(self, lake, cern, monkeypatch):
        """What the lake lacks was read before the write: a commit on top of somebody else's fails."""
        self.three_days(cern, monkeypatch)
        assert step(limit=1)[0] == 0
        write = lake_writes._write_files

        def meanwhile(table, part, data, commit, numbers):
            other = lake.catalog().load_table("alice.site_sonar")
            other.append(other.scan().to_arrow())
            return write(table, part, data, commit, numbers)

        monkeypatch.setattr(lake_writes, "_write_files", meanwhile)
        with pytest.raises(CommitFailedException):
            step()

    def test_the_list_can_grow(self, lake, cern, monkeypatch):
        today(monkeypatch, 25)
        with monkeypatch.context() as patched:
            patched.setattr(sitesonar, "COLUMNS", {n: k for n, k in sitesonar.COLUMNS.items() if n != "uname__exitcode"})
            cern.files[epoch(24)] = packed(host(1))
            assert step()[0] == 0
        cern.files[epoch(25)] = packed(host(2, tests={"uname": {"EXITCODE": 3}}))
        assert step()[0] == 0
        assert [row["uname__exitcode"] for row in rows(lake)] == [None, 3]


# --------------------------------------------------------------------------
# What requests does with a server that answers otherwise
# --------------------------------------------------------------------------


class Server:
    """A server on this machine that says what `answer(path)` gives, a piece at a time, with a pause before each."""

    def __init__(self, answer, pause: float = 0.0):
        self.answer, self.pause, self.asked = answer, pause, []
        self.socket = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self.socket.getsockname()[1]}/"
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            try:
                connection, _ = self.socket.accept()
            except OSError:
                return
            with connection:
                path = connection.recv(4096).split()[1].decode()
                self.asked.append(path)
                try:
                    for piece in self.answer(path):
                        time.sleep(self.pause)
                        connection.sendall(piece)
                except OSError:
                    pass


@pytest.fixture
def server():
    made = []

    def make(answer, pause=0.0):
        made.append(Server(answer, pause))
        return made[-1]

    yield make
    for one in made:
        one.socket.close()


def real_session() -> requests.Session:
    session = requests.Session()
    session.trust_env = False  # no proxy on the way to this machine
    return session


OK = b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\nConnection: close\r\n\r\n"


class TestAnswers:
    def test_a_redirect_is_not_followed(self, server):
        there = server(lambda path: [OK + b"x" * 1000])
        moved = f"HTTP/1.1 302 Found\r\nLocation: {there.url}\r\nContent-Length: 0\r\n\r\n".encode()
        here = server(lambda path: [moved])
        with pytest.raises(sitesonar.Refused, match="302"):
            sitesonar._get(real_session(), here.url, "fetch file")
        assert there.asked == []

    def test_an_answer_that_trickles_has_an_end(self, server, monkeypatch):
        monkeypatch.setattr(sitesonar, "ANSWER_SECONDS", 0.5)
        slow = server(lambda path: [OK] + [b"x"] * 1000, pause=0.05)
        began = time.monotonic()
        with pytest.raises(sitesonar.Refused, match="no whole answer"):
            sitesonar._get(real_session(), slow.url, "fetch file")
        assert time.monotonic() - began < 5

    def test_an_answer_that_is_too_large(self, server, monkeypatch):
        monkeypatch.setattr(sitesonar, "ANSWER_BYTES", 999)
        with pytest.raises(sitesonar.Refused, match="more than 999 bytes"):
            sitesonar._get(real_session(), server(lambda path: [OK + b"x" * 1000]).url, "fetch file")

    def test_an_answer_within_the_limits(self, server):
        assert sitesonar._get(real_session(), server(lambda path: [OK, b"x" * 1000]).url, "fetch file") == b"x" * 1000


# --------------------------------------------------------------------------
# Beside the rest of the pipeline
# --------------------------------------------------------------------------


def test_the_span_that_talks_to_cern(lake, cern, exported):
    cern.files[epoch(24)] = packed(host(1))
    (code, _), spans = traced(exported, "run-sitesonar", step, {**ON, **ENV})
    assert code == 0
    attributes_are_of_the_list(spans)
    of_cern = [s for s in spans if s.attributes.get("peer.service") == "cern-alimonitor"]
    assert [(s.name, s.kind.name) for s in of_cern] == [("list files", "CLIENT"), ("fetch file", "CLIENT")]
    assert {s.attributes["server.address"] for s in of_cern} == {"sitesonar.invalid"}
    assert {"file", "parse file", "read lake", "write files", "commit"} <= {s.name for s in spans}


def test_the_weekly_maintenance_takes_the_table(lake, cern, capsys, monkeypatch):
    cern.files[epoch(24)] = packed(host(1))
    assert step()[0] == 0
    monkeypatch.setattr(maintenance, "load_iceberg_catalog", lambda env: lake.catalog())
    assert maintenance.run({}) == 0
    assert "MAINTENANCE table=alice.site_sonar" in capsys.readouterr().out


def test_the_directory_page():
    first, second, third = epoch(24), epoch(25), epoch(26)
    page = (
        f'<a href="/download/site-sonar-{first}.out.xz">x</a> <a href="site-sonar-{third}.out.xz">x</a>'
        f'<a href="{BASE_URL}site-sonar-{second}.out.xz">x</a> <a href="other.txt">x</a>'
        f'<a href="/download/site-sonar-{first}.out.xz">again</a>'
    )
    assert sitesonar.list_source_files(page, BASE_URL) == [
        (e, f"{BASE_URL}site-sonar-{e}.out.xz") for e in (first, second, third)
    ]
