"""hack/lake_restore.py against a made-up versioned bucket and catalog; the Job hack/lake-restore.sh prints; hack/try-ingest.sh,
whose detached run must outlive the script; and which lake the scripts work on that take it from the cluster."""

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

    def write(self, key, body: bytes, parts="", **metadata):
        self._add(key, body=body, Size=len(body), ETag=f'"{hash(body)}{parts}"', Metadata=metadata)

    def delete(self, key):
        self._add(key, marker=True)

    def expire(self, key, count=1):
        """The rule `old-versions`: what is no longer current goes, the first one first."""
        del self.names[key][-count:]

    def read(self, key):
        newest = self.names.get(key, [{"marker": True}])[0]
        return None if newest.get("marker") else newest["body"]

    def _version(self, key, version_id):
        return next(e for e in self.names[key] if e["VersionId"] == version_id)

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

    def head_object(self, Bucket, Key, VersionId):
        return {"Metadata": self._version(Key, VersionId)["Metadata"]}

    def copy_object(self, Bucket, Key, CopySource, MetadataDirective, Metadata):
        assert MetadataDirective == "REPLACE", "S3 would keep the metadata of the source, without the mark"
        self.copies += 1
        # Another ETag than a many-part source has, as S3 gives a copy in one piece.
        self.write(Key, self._version(Key, CopySource["VersionId"])["body"], **Metadata)

    def delete_object(self, Bucket, Key, VersionId):
        entry = self._version(Key, VersionId)
        assert entry.get("marker"), "a version would be destroyed"
        self.names[Key].remove(entry)

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.read(Key))}


def said(function, *arguments, **named):
    out = io.StringIO()
    with mock.patch("sys.stdout", out):
        function(*arguments, **named)
    return out.getvalue()


def name(letter):
    return f"{JOBS}/data/{letter}"


class Files(unittest.TestCase):
    def setUp(self):
        self.s3 = Bucket()
        for letter in "abcdef":
            self.s3.write(name(letter), letter.encode(), parts="-2" if letter == "b" else "")
        self.s3.clock = START + 1 * HOUR
        self.s3.delete(name("f"))  # the ordinary maintenance
        self.s3.clock = self.damage = START + 5 * HOUR

    def deleted(self, letters):
        for letter in letters:
            self.s3.delete(name(letter))

    def back(self, since=None, **named):
        """What it said, and the failure it ended with, if any."""
        out = io.StringIO()
        with mock.patch("sys.stdout", out):
            try:
                lr.bring_back(self.s3, "lake", "warehouse/", since or self.damage, **named)
            except lr.Failure as exc:
                return out.getvalue(), str(exc)
        return out.getvalue(), ""

    def content(self):
        return [self.s3.read(name(letter)) for letter in "abcdef"]

    def test_what_was_only_deleted_comes_back_without_a_copy(self):
        self.deleted("aabd")
        out, failure = self.back()
        self.assertEqual((self.content(), failure, self.s3.copies), ([b"a", b"b", b"c", b"d", b"e", None], "", 0))
        self.assertIn("brought back: 3 files", out)
        self.assertIn("brought back: 0 files", self.back()[0])

    def test_what_was_written_over_is_named_and_left_until_somebody_says_so(self):
        self.deleted("a")
        self.s3.write(name("b"), b"ransom")
        self.s3.write(name("c"), b"ransom")
        self.deleted("c")
        before = self.s3.count
        out, failure = self.back()
        self.assertEqual(self.content()[:3], [b"a", b"ransom", None])
        self.assertEqual((self.s3.count, self.s3.copies), (before, 0), "not touched")
        self.assertRegex(out, rf"LEFT ALONE +{name('b')} +written over 2027-01-03T07:00, the oldest version is of 2027-01-03T02:00")
        self.assertIn("2 files were written over", failure)
        out, failure = self.back(written_over=True)
        self.assertEqual((self.content(), failure), ([b"a", b"b", b"c", b"d", b"e", None], ""))
        self.assertIn("brought back: 0 files", self.back()[0])

    def test_after_a_repair_the_next_accident_is_certain(self):
        # b was sent in many parts: a copy has another ETag, only the mark says that it is right.
        self.s3.write(name("b"), b"ransom")
        self.back(written_over=True)
        for again in (self.s3.delete, lambda key: self.s3.write(key, b"ransom again")):
            self.s3.clock = since = self.s3.clock + HOUR
            again(name("b"))
            out, failure = self.back(since)
            self.assertEqual((self.s3.read(name("b")), failure), (b"b", ""))
            self.assertIn("brought back: 1 files", out)

    def test_when_the_right_version_has_run_out_the_repair_is_not_undone(self):
        self.s3.write(name("b"), b"ransom")
        self.back(written_over=True)
        self.s3.expire(name("b"))  # now the oldest version is the bad one
        for ways in ({}, {"written_over": True}):
            self.assertIn("brought back: 0 files", self.back(**ways)[0])
        self.assertEqual(self.s3.read(name("b")), b"b")
        self.deleted("b")
        self.back()
        self.assertEqual(self.s3.read(name("b")), b"b")

    def test_a_repair_by_other_means_is_not_taken_for_damage(self):
        # rclone or a person: no mark. Once the right version has run out this looks like a file that was written over.
        self.s3.write(name("b"), b"ransom")
        self.s3.write(name("b"), b"b")
        self.s3.expire(name("b"))
        self.assertIn("which content is right is not certain", self.back()[1])
        self.assertEqual(self.s3.read(name("b")), b"b")

    def test_a_deletion_before_the_file_was_written(self):
        key = name("g")
        self.s3.write(key, b"earlier")
        self.s3.delete(key)
        self.s3.names[key].pop()  # the earlier one has run out, its deletion is still there
        self.s3.write(key, b"g")
        self.assertIn("nothing was deleted or written over", said(lr.look, self.s3, "lake", key))
        self.s3.clock += HOUR
        self.s3.delete(key)
        out, failure = self.back(self.s3.clock)  # a time after that first deletion
        self.assertEqual((self.s3.read(key), failure), (b"g", ""))

    def test_everything_within_one_second_and_with_moved_times(self):
        self.s3.write(name("b"), b"ransom")
        self.back(written_over=True)
        self.deleted("bb")
        for entry in self.s3.names[name("b")][2:]:  # on this S3 a lock that is extended gives a version a later time
            entry["LastModified"] = self.damage + 9 * HOUR
        self.back()
        self.assertEqual(self.s3.read(name("b")), b"b")

    def test_only_what_was_touched_since(self):
        self.deleted("a")
        self.s3.clock = since = self.damage + HOUR
        self.deleted("d")
        self.back(since)
        self.assertEqual(self.content(), [None, b"b", b"c", b"d", b"e", None])

    def test_looking_changes_nothing(self):
        self.deleted("ab")
        self.s3.write(name("c"), b"ransom")
        before = self.s3.count
        out, failure = self.back(really=False)
        self.assertIn("would be brought back: 2 files", out)
        self.assertIn("LEFT ALONE", out)
        out = said(lr.look, self.s3, "lake", "warehouse/")
        self.assertRegex(out, r"2027-01-03T03:00 to 03:00 +1 deleted +warehouse/alice/job_info")
        self.assertRegex(out, r"2027-01-03T07:00 to 07:00 +2 deleted +warehouse/alice/job_info")
        self.assertRegex(out, r"2027-01-03T07:00 to 07:00 +1 written over +warehouse/alice/job_info")
        self.assertEqual((self.s3.count, self.s3.copies), (before, 0))

    def test_a_name_whose_versions_have_run_out_is_left(self):
        self.s3.delete("warehouse/alice/trace/data/gone")
        self.assertEqual(self.back(), ("brought back: 0 files\n", ""))

    def test_a_copy_that_fails_does_not_look_done(self):
        self.s3.write(name("b"), b"ransom")
        self.s3.copy_object = mock.Mock(side_effect=RuntimeError("503"))
        with self.assertRaises(RuntimeError):
            self.back(written_over=True)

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
            return (200, {"metadata-location": at, "metadata": {"location": at.split("/metadata/")[0], "table-uuid": "t1"}}) if at else (404, {})
        if url.endswith("/register"):
            if self.answer == 200:
                self.registered.append(body)
                self.tables[body["name"]] = body["metadata-location"]
            return self.answer, {"error": "said so"}
        return 409, {}


class Table(unittest.TestCase):
    def setUp(self):
        self.s3 = Bucket()
        for hours, file in ((0, "00001-a"), (2, "00002-b"), (5, "00003-c")):
            self.s3.clock = START + hours * HOUR
            text = json.dumps({"last-updated-ms": int(self.s3.clock.timestamp() * 1000), "table-uuid": "t1"}).encode()
            self.s3.write(f"{JOBS}/metadata/{file}.metadata.json" if hours else f"{JOBS}/metadata/{file}.gz.metadata.json",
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

    def test_the_texts_are_loaded_again_by_their_own_step(self):
        was = "warehouse/alice/trace_text/metadata"
        text = json.dumps({"last-updated-ms": int(START.timestamp() * 1000), "table-uuid": "t1"}).encode()
        self.s3.write(f"{was}/00001-a.metadata.json", text)
        self.catalog.tables["trace_text"] = f"s3://lake/{was}/00009-z.metadata.json"
        out = self.restore(8, "alice.trace_text")
        self.assertIn(" run-texts\n", out)
        self.assertNotIn("run-nightly", out)

    def test_a_packed_metadata_file_is_read(self):
        self.restore(1)
        self.assertEqual(self.catalog.tables["job_info"], self.at("00001-a.gz"))

    def test_a_purged_table_is_registered_anew(self):
        del self.catalog.tables["job_info"]
        self.assertIn("cannot show alice.job_info", self.restore(5.5))
        self.assertEqual(self.catalog.tables["job_info"], self.at("00003-c"))

    def earlier_table(self, hours):
        self.s3.clock = START + hours * HOUR
        self.s3.write(f"{JOBS}/metadata/00009-z.metadata.json", json.dumps({"last-updated-ms": int(self.s3.clock.timestamp() * 1000), "table-uuid": "t0"}).encode())

    def test_the_files_of_an_earlier_table_in_the_same_place_are_not_taken(self):
        self.earlier_table(2.5)
        self.restore(3)
        self.assertEqual(self.catalog.tables["job_info"], self.at("00002-b"))

    def test_without_the_catalog_two_tables_in_one_place_are_not_guessed_at(self):
        self.earlier_table(2.5)
        del self.catalog.tables["job_info"]
        with self.assertRaisesRegex(lr.Failure, "more than one table"):
            self.restore(3)

    def test_a_metadata_file_that_is_none_is_left_out(self):
        self.s3.write(f"{JOBS}/metadata/00010-y.metadata.json", b"PAR1 or whatever")
        self.assertIn("cannot be read", self.restore(3))
        self.assertEqual(self.catalog.tables["job_info"], self.at("00002-b"))

    def test_a_file_that_is_left_alone_stops_it_before_the_catalog_is_touched(self):
        self.s3.write(f"{JOBS}/data/x", b"x")
        self.s3.write(f"{JOBS}/data/x", b"ransom")
        with self.assertRaisesRegex(lr.Failure, "left alone"):
            self.restore(3)
        self.assertEqual(self.catalog.registered, [])

    def test_the_same_metadata_file_is_left(self):
        self.assertIn("nothing to change there", self.restore(5.5))
        self.assertEqual(self.catalog.registered, [])

    def test_refusals(self):
        with self.assertRaisesRegex(lr.Failure, "it is younger"):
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
        for argv in ([], ["files"], ["files", "--written-over"], ["table", "alice.job_info"], ["look", "a", "b"], ["look", "a", "--written-over"], ["purge"]):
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
        run = subprocess.run([script, "files", "2027-01-03T11:00", "--written-over", "--print"], capture_output=True, text=True, check=True)
        self.assertIn('"files", "2027-01-03T11:00", "--written-over"]', run.stdout)
        for words in ([], ["files"], ["files", "x y"], ["files", "--written-over"], ["look", "2027-01-03T11:00", "--written-over"],
                      ["table", "alice.job_info"], ["files", '2027"']):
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
        self.assertEqual(pod["spec"]["nodeSelector"], {"pool": "workers"})  # as the nightly's (values.yaml)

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


GUARDED = r"""#!/bin/bash
# Stand-in for kubectl: the cluster's lake is $CLUSTER, Trino serves $TRINO, and $RUNNING is running ("?": no answer).
echo "$*" >> "$STUB/calls"
case "$*" in
  *current-context*) echo "${CONTEXT:-default}" ;;
  *"SHOW CREATE TABLE"*) [ -z "$TRINO" ] || printf 'CREATE TABLE lake.alice.job_info (...) WITH (location = '"'s3://%s/alice/job_info'"')\n' "$TRINO" ;;
  *"get workflows"*) [ "$RUNNING" != "?" ] || exit 1; echo "ingest-nightly-1 Succeeded" ;;
  *"-l app.kubernetes.io/name=try-ingest"*) echo "$RUNNING" ;;
  *"get cronworkflows"*) printf '[{"name":"S3_REGION","value":"x"},{"name":"S3_BUCKET","value":"%s"}]' "$CLUSTER" ;;
  *"create configmap"*) echo "{}" ;;
  *"label --local"*) cat ;;
  *" -f -"*) cat > /dev/null ;;
  *status.phase*) echo Succeeded ;;
  *" logs "*) echo "reset-pipeline: OK" ;;
esac
"""


class WhichLake(unittest.TestCase):
    """What takes the lake from the cluster stops when the checkout names another one, or while somebody writes."""

    def setUp(self):
        self.stub = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.stub)
        (self.stub / "kubectl").write_text(GUARDED)
        (self.stub / "kubectl").chmod(0o755)
        self.ours = r.values_of("orchestration", ["values.yaml"])["ingest"]["settings"]["S3_BUCKET"]
        self.kind = r.values_of("orchestration", ["values-kind-s3.yaml"])["ingest"]["settings"]["S3_BUCKET"]

    def run_it(self, *words, cluster=None, trino="", running="", context="default"):
        (self.stub / "calls").write_text("")
        run = subprocess.run([str(r.REPO_ROOT / "hack" / words[0]), *words[1:]], capture_output=True, text=True, timeout=60,
                             env={**os.environ, "PATH": f"{self.stub}:{os.environ['PATH']}", "STUB": str(self.stub), "RUNNING": running,
                                  "CLUSTER": cluster or self.ours, "TRINO": trino, "CONTEXT": context})
        calls = (self.stub / "calls").read_text()
        return run.returncode, run.stdout + run.stderr, any(f" {verb} " in f" {calls} " for verb in ("create", "apply", "delete"))

    def test_scripts_that_follow_the_cluster_refuse_another_lake_and_name_both(self):
        for words, context, ours in (
            (("reset-pipeline.sh", "--yes"), "kind-datalake-v2", self.kind),
            (("run-ingest-once.sh",), "default", self.ours),
        ):
            code, said_, touched = self.run_it(*words, cluster="old-lake/warehouse", context=context)
            self.assertEqual((code, touched), (1, False), said_)
            self.assertIn("s3://old-lake/warehouse", said_)
            self.assertIn(f"s3://{ours}", said_)

    def test_the_reset_is_for_kind_only(self):
        # From 6 January 2027 the production lake has the only copy of old jobs: no flag opens it to the reset.
        for context in ("default", "kind-other"):
            for words in (["--yes"], ["--yes", "--force-context"], []):
                code, said_, touched = self.run_it("reset-pipeline.sh", *words, context=context)
                self.assertEqual((code, touched), (1, False), said_)
                self.assertIn("only copy", said_)
        # Nor does a context that is called as kind's and reaches the production lake: its bucket is not kind's.
        code, said_, touched = self.run_it("reset-pipeline.sh", "--yes", context="kind-datalake-v2", cluster=self.ours)
        self.assertEqual((code, touched), (1, False), said_)
        # On kind it asks for --yes, as before.
        code, said_, touched = self.run_it("reset-pipeline.sh", context="kind-datalake-v2", cluster=self.kind)
        self.assertEqual((code, touched), (1, False), said_)
        self.assertIn("--yes", said_)

    def test_the_reset_waits_for_nobody_to_write(self):
        def reset(running):
            kind = {"context": "kind-datalake-v2", "cluster": self.kind}
            return self.run_it("reset-pipeline.sh", "--yes", running=running, **kind)

        for running in ("try-ingest-101112 Running", "try-ingest-101112 Pending", "?"):
            code, said_, touched = reset(running)
            self.assertEqual((code, touched), (1, False), said_)
        code, said_, touched = reset("try-ingest-101112 Succeeded")
        self.assertEqual((code, touched), (0, True), said_)
        self.assertIn(f"the lake: s3://{self.kind}", said_)

    def test_a_restore_waits_for_nobody_to_write(self):
        code, said_, touched = self.run_it("lake-restore.sh", "files", "2027-01-03T11:00", running="try-ingest-101112 Running")
        self.assertEqual((code, touched), (1, False), said_)
        self.assertIn("try-ingest-101112", said_)

    def test_what_works_through_trino_asks_trino(self):
        for command in ("apply-views", "check-freshness", "run-trino-maintenance"):
            for trino in ("old-lake/warehouse", ""):
                code, said_, touched = self.run_it("try-ingest.sh", command, trino=trino)
                self.assertEqual((code, touched), (1, False), said_)
                self.assertNotIn("into s3://", said_)
            code, said_, touched = self.run_it("try-ingest.sh", command, trino=self.ours)
            self.assertEqual((code, touched), (0, True), said_)
            self.assertIn(f"through Trino, which serves s3://{self.ours}", said_)
        self.assertEqual(self.run_it("try-ingest.sh", "run-nightly", trino="old-lake/warehouse")[0], 0, "it does not go through Trino")

    def test_the_commands_that_need_trino_are_these(self):
        # A new one has to be added to the list in hack/try-ingest.sh.
        source = (r.REPO_ROOT / "ingest/src/alice_ingest")
        self.assertEqual({f.name for f in source.glob("*.py") if 'env.get("TRINO_URI")' in f.read_text()}, {"views.py", "maintenance.py"})
        self.assertEqual((source / "maintenance.py").read_text().count('env.get("TRINO_URI")'), 2)


if __name__ == "__main__":
    unittest.main()
