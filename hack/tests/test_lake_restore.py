"""hack/lake_restore.py against a made-up versioned bucket and catalog; the Job hack/lake-restore.sh prints; and
hack/try-ingest.sh, whose detached run must outlive the script."""

from __future__ import annotations

import datetime as dt
import gzip
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import yaml

import _render as r

sys.path.insert(0, str(r.REPO_ROOT / "hack"))

import lake_restore as lr  # noqa: E402

HOUR = dt.timedelta(hours=1)
START = dt.datetime(2027, 1, 3, 2, 0, tzinfo=dt.timezone.utc)
JOBS = "warehouse/alice/job_info"


class Bucket:
    """A versioned bucket, as far as the program uses it. `clock` is the time of the next write."""

    def __init__(self):
        self.names: dict[str, list[dict]] = {}  # newest first, as S3 lists them
        self.clock, self.count, self.copies = START, 0, 0

    def _add(self, key, **entry):
        self.count += 1
        self.names.setdefault(key, []).insert(0, {"Key": key, "VersionId": f"v{self.count}", "LastModified": self.clock, **entry})

    def write(self, key, body: bytes):
        self._add(key, body=body, Size=len(body), ETag=f'"{hash(body)}"')

    def delete(self, key):
        self._add(key, marker=True)

    def read(self, key):
        newest = self.names.get(key, [{"marker": True}])[0]
        return None if newest.get("marker") else newest["body"]

    def get_paginator(self, name):
        def versions(Bucket, Prefix):
            entries = [{**e, "IsLatest": i == 0} for key, all_ in sorted(self.names.items()) if key.startswith(Prefix)
                       for i, e in enumerate(all_)]
            # In pages of three, so that a name's versions are cut apart by a page.
            for at in range(0, len(entries) or 1, 3):
                page = entries[at:at + 3]
                yield {"Versions": [e for e in page if not e.get("marker")], "DeleteMarkers": [e for e in page if e.get("marker")]}

        def current(Bucket, Prefix):
            yield {"Contents": [{"Key": key} for key in sorted(self.names) if key.startswith(Prefix) and self.read(key) is not None]}

        return mock.Mock(paginate={"list_object_versions": versions, "list_objects_v2": current}[name])

    def copy_object(self, Bucket, Key, CopySource):
        self.copies += 1
        self.write(Key, next(e["body"] for e in self.names[CopySource["Key"]] if e["VersionId"] == CopySource["VersionId"]))

    def delete_object(self, Bucket, Key, VersionId):
        entry = next(e for e in self.names[Key] if e["VersionId"] == VersionId)
        assert entry.get("marker"), "a version would be destroyed"
        self.names[Key].remove(entry)

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.read(Key))}


def said(function, *arguments, **named):
    out = io.StringIO()
    with mock.patch("sys.stdout", out):
        function(*arguments, **named)
    return out.getvalue()


class Files(unittest.TestCase):
    def setUp(self):
        self.s3 = Bucket()
        for name in "abcdef":
            self.s3.write(f"{JOBS}/data/{name}", name.encode())
        self.s3.clock = START + 1 * HOUR
        self.s3.delete(f"{JOBS}/data/f")  # the ordinary maintenance
        self.s3.clock = self.damage = START + 5 * HOUR
        self.s3.delete(f"{JOBS}/data/a")
        self.s3.write(f"{JOBS}/data/b", b"ransom")
        self.s3.write(f"{JOBS}/data/c", b"ransom")
        self.s3.delete(f"{JOBS}/data/c")
        self.s3.delete(f"{JOBS}/data/d")
        self.s3.delete(f"{JOBS}/data/d")
        self.s3.clock = START + 6 * HOUR

    def test_everything_touched_since_comes_back_and_nothing_else(self):
        out = said(lr.bring_back, self.s3, "lake", "warehouse/", self.damage)
        self.assertEqual([self.s3.read(f"{JOBS}/data/{n}") for n in "abcdef"], [b"a", b"b", b"c", b"d", b"e", None])
        self.assertIn("brought back: 4 files", out)
        self.assertIn("2 of them had been written over", out)
        self.assertEqual(self.s3.copies, 2, "what was only deleted needs no copy")

    def test_a_second_run_has_nothing_to_do(self):
        said(lr.bring_back, self.s3, "lake", "warehouse/", self.damage)
        self.assertIn("brought back: 0 files", said(lr.bring_back, self.s3, "lake", "warehouse/", self.damage))
        self.assertEqual(self.s3.copies, 2)

    def test_a_second_accident_after_a_repair_is_repaired_too(self):
        # Seen in the rehearsal: written over, repaired, then purged with its table. Only the last damage counts.
        said(lr.bring_back, self.s3, "lake", "warehouse/", self.damage)
        self.s3.clock = second = START + 8 * HOUR
        self.s3.delete(f"{JOBS}/data/b")
        self.s3.write(f"{JOBS}/data/c", b"ransom again")
        self.s3.delete(f"{JOBS}/data/e")
        self.s3.clock = START + 9 * HOUR
        self.assertIn("brought back: 3 files", said(lr.bring_back, self.s3, "lake", "warehouse/", second))
        self.assertEqual([self.s3.read(f"{JOBS}/data/{n}") for n in "abcdef"], [b"a", b"b", b"c", b"d", b"e", None])
        self.assertIn("brought back: 0 files", said(lr.bring_back, self.s3, "lake", "warehouse/", self.damage))

    def test_what_was_gone_before_stays_gone_although_somebody_wrote_there_since(self):
        self.s3.write(f"{JOBS}/data/f", b"ransom")  # f had been removed by the maintenance
        said(lr.bring_back, self.s3, "lake", "warehouse/", self.damage)
        self.assertEqual(self.s3.read(f"{JOBS}/data/f"), b"ransom")

    def test_looking_changes_nothing(self):
        before = self.s3.count
        self.assertIn("would be brought back: 4 files", said(lr.bring_back, self.s3, "lake", "warehouse/", self.damage, really=False))
        out = said(lr.look, self.s3, "lake", "warehouse/")
        self.assertRegex(out, r"2027-01-03T03:00 to 03:00 +1 deleted +warehouse/alice/job_info")
        self.assertRegex(out, r"2027-01-03T07:00 to 07:00 +2 written over +warehouse/alice/job_info")
        self.assertEqual((self.s3.count, self.s3.copies), (before, 0))

    def test_a_moved_time_of_the_first_version_changes_nothing(self):
        # On this S3 a lock extended by a second gives a version a new time, later than the damage.
        self.s3.names[f"{JOBS}/data/b"][-1]["LastModified"] = START + 9 * HOUR
        said(lr.bring_back, self.s3, "lake", "warehouse/", self.damage)
        self.assertEqual(self.s3.read(f"{JOBS}/data/b"), b"b")

    def test_a_name_whose_versions_have_run_out_is_left(self):
        self.s3.names["warehouse/alice/trace/data/gone"] = [{"Key": "warehouse/alice/trace/data/gone", "VersionId": "m", "marker": True, "LastModified": self.damage}]
        self.assertIn("brought back: 4 files", said(lr.bring_back, self.s3, "lake", "warehouse/", self.damage))

    def test_a_copy_that_fails_does_not_look_done(self):
        self.s3.copy_object = mock.Mock(side_effect=RuntimeError("503"))
        with self.assertRaises(RuntimeError):
            said(lr.bring_back, self.s3, "lake", "warehouse/", self.damage)

    def test_times(self):
        self.assertEqual(lr.moment("2027-01-03T07:00"), self.damage)
        self.assertEqual(lr.moment("2027-01-03T07:00:00Z"), self.damage)
        for text in ("2027-01-03", "yesterday", "2027-01-03T07:00+01:00", "2027-01-03 07:00"):
            with self.assertRaises(lr.Failure):
                lr.moment(text)


class Catalog:
    """What `restore_table` asks of lake_warehouse.Warehouse."""

    def __init__(self, tables):
        self.s = mock.Mock(bucket="lake", location="s3://lake/warehouse")
        self.tables, self.registered, self.answer = tables, [], 200

    def catalog_url(self):
        return "catalog"

    def http(self, method, url, body=None):
        if method == "GET":
            at = self.tables.get(url.rsplit("/", 1)[1])
            return (200, {"metadata-location": at, "metadata": {"location": at.split("/metadata/")[0]}}) if at else (404, {})
        if url.endswith("/register"):
            if self.answer == 200:
                self.registered.append(body)
                self.tables[body["name"]] = body["metadata-location"]
            return self.answer, {"error": "said so"}
        return 409, {}


class Table(unittest.TestCase):
    def setUp(self):
        self.s3 = Bucket()
        for hours, name in ((0, "00001-a"), (2, "00002-b"), (5, "00003-c")):
            self.s3.clock = START + hours * HOUR
            text = json.dumps({"last-updated-ms": int(self.s3.clock.timestamp() * 1000)}).encode()
            self.s3.write(f"{JOBS}/metadata/{name}.metadata.json" if hours else f"{JOBS}/metadata/{name}.gz.metadata.json",
                          text if hours else gzip.compress(text))
        self.s3.clock = START + 6 * HOUR
        self.s3.delete(f"{JOBS}/metadata/00002-b.metadata.json")
        self.at = lambda name: f"s3://lake/{JOBS}/metadata/{name}.metadata.json"
        self.catalog = Catalog({"job_info": self.at("00003-c"), "trace": "s3://lake/warehouse/alice/trace/metadata/1.metadata.json"})

    def restore(self, hours, name="alice.job_info"):
        return said(lr.restore_table, self.s3, self.catalog, name, START + hours * HOUR)

    def test_the_metadata_file_of_that_time_even_if_it_was_deleted_since(self):
        out = self.restore(3)
        # 2027-01-03T05:00, less a day: what closes the hole in the table, ready to be copied.
        self.assertIn("\n  hack/try-ingest.sh -e INGEST_REREAD_SINCE=2027-01-02T05:00 run-nightly\n", out)
        self.assertEqual(self.catalog.registered, [{"name": "job_info", "metadata-location": self.at("00002-b"), "overwrite": True}])
        self.assertEqual(self.catalog.tables["trace"], "s3://lake/warehouse/alice/trace/metadata/1.metadata.json")

    def test_a_packed_metadata_file_is_read(self):
        self.restore(1)
        self.assertEqual(self.catalog.tables["job_info"], self.at("00001-a.gz"))

    def test_a_purged_table_is_registered_anew(self):
        del self.catalog.tables["job_info"]
        self.assertIn("cannot show alice.job_info", self.restore(5.5))
        self.assertEqual(self.catalog.tables["job_info"], self.at("00003-c"))

    def test_the_same_metadata_file_is_left(self):
        self.assertIn("nothing to change there", self.restore(5.5))
        self.assertEqual(self.catalog.registered, [])

    def test_refusals(self):
        with self.assertRaisesRegex(lr.Failure, "the table is younger"):
            self.restore(-1)
        with self.assertRaisesRegex(lr.Failure, "not a table"):
            self.restore(3, "job_info")
        self.catalog.answer = 409
        with self.assertRaisesRegex(lr.Failure, "undrop"):
            self.restore(3)
        self.catalog.tables["job_info"] = "s3://elsewhere/x/metadata/1.metadata.json"
        with self.assertRaisesRegex(lr.Failure, "outside"):
            self.restore(3)


class Usage(unittest.TestCase):
    def test_wrong_words_do_nothing(self):
        for argv in ([], ["files"], ["table", "alice.job_info"], ["look", "a", "b"], ["purge"]):
            with mock.patch("sys.stderr", io.StringIO()):
                self.assertEqual(lr.main(argv, {}), 2, argv)

    def test_the_job(self):
        script = str(r.REPO_ROOT / "hack/lake-restore.sh")
        run = subprocess.run([script, "table", "alice.job_info", "2027-01-03T11:00", "--print"], capture_output=True, text=True, check=True)
        job, external, files = yaml.safe_load_all(run.stdout)
        (container,) = job["spec"]["template"]["spec"]["containers"]
        self.assertEqual(container["command"][2:], ["table", "alice.job_info", "2027-01-03T11:00"])
        self.assertEqual(set(files["data"]), {"lake_restore.py", "lake_warehouse.py", "s3_keys.py"})
        lake = r.values_of("compute", ["values.yaml"])["global"]["lake"]
        given = {e["name"]: e["value"] for e in container["env"]}
        self.assertEqual((given["LAKE_BUCKET"], given["LAKE_WAREHOUSE"]), (lake["bucket"], lake["warehouse"]))
        self.assertEqual([v for v in given.values() if not isinstance(v, str)], [])
        for words in ([], ["files"], ["files", "x y"], ["table", "alice.job_info"], ["files", '2027"']):
            self.assertEqual(subprocess.run([script, *words, "--print"], capture_output=True).returncode, 2, words)


KUBECTL = r"""#!/bin/bash
# Stand-in for kubectl: writes down its arguments; the pod runs until the file `ended` says how it ended.
echo "$*" >> "$STUB/calls"
case "$*" in
  *"create configmap"*) echo "{}" ;;
  *"label --local"*) cat ;;
  *"create -f -"*) cat > "$STUB/made" ;;
  *status.phase*) cat "$STUB/ended" 2>/dev/null || echo Running ;;
  *" logs "*) echo "from the pod"; [ -e "$STUB/ended" ] || /bin/sleep 0.2 ;;
  *metadata.name*) echo try-ingest-101112 ;;
esac
"""


class Detached(unittest.TestCase):
    def setUp(self):
        self.stub = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.stub)
        (self.stub / "kubectl").write_text(KUBECTL)
        (self.stub / "kubectl").chmod(0o755)

    def start(self, *words):
        return subprocess.Popen([str(r.REPO_ROOT / "hack/try-ingest.sh"), *words], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                env={**os.environ, "PATH": f"{self.stub}:{os.environ['PATH']}", "STUB": str(self.stub)})

    def deleted(self):
        return [c for c in (self.stub / "calls").read_text().splitlines() if " delete " in c]

    def test_a_detached_run_is_left_alone_by_the_script_that_started_it(self):
        run = self.start("--detach", "run-nightly")
        out, _ = run.communicate(timeout=30)
        self.assertEqual(run.returncode, 0, out)
        self.assertEqual(self.deleted(), [])
        pod = yaml.safe_load((self.stub / "made").read_text())
        self.assertIn(f"follow {pod['metadata']['name']}", out)

    def test_a_follower_that_is_killed_leaves_the_run_and_another_one_sees_the_end(self):
        first = self.start("follow", "try-ingest-101112")
        with self.assertRaises(subprocess.TimeoutExpired):
            first.wait(timeout=1)
        first.terminate()
        first.communicate(timeout=30)
        self.assertEqual(self.deleted(), [])
        for ended, code in (("Succeeded", 0), ("Failed", 1)):
            (self.stub / "ended").write_text(ended)
            second = self.start("follow", "try-ingest-101112")
            out, _ = second.communicate(timeout=30)
            self.assertEqual(second.returncode, code, out)
            self.assertIn("from the pod", out)

    def test_without_detach_nothing_is_left(self):
        (self.stub / "ended").write_text("Succeeded")
        run = self.start("run-nightly")
        run.communicate(timeout=30)
        self.assertEqual((run.returncode, len(self.deleted())), (0, 1))

    def test_only_names_of_its_own_are_removed(self):
        for words in (["remove"], ["remove", "ingest-nightly"], ["follow", "x"], ["status", "x"]):
            run = self.start(*words)
            run.communicate(timeout=30)
            self.assertEqual(run.returncode, 2, words)
        self.assertFalse((self.stub / "calls").exists())


if __name__ == "__main__":
    unittest.main()
