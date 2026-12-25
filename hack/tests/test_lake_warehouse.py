"""hack/lake_warehouse.py (what runs in the pod) against a stand-in for
Lakekeeper's management API, and the shell scripts around it (hack/lake-warehouse.sh,
hack/db-backups.sh, hack/s3-key.sh) with a stand-in for kubectl.

The stand-in's answers were copied from a real Lakekeeper 0.12.2 (2026-12-22),
which the script was also run against, with SeaweedFS as the S3 server, once behind
a proxy that refuses multi-object deletes without Content-MD5. Of `verify` only the
error handling is tested here: the rest needs pyiceberg and a real S3 server.
"""

from __future__ import annotations

import contextlib
import io
import json
import logging
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import yaml

import _render as r

sys.path.insert(0, str(r.REPO_ROOT / "hack"))
import lake_warehouse as lw  # noqa: E402

ACCESS, SECRET = "plgs3p-group-user", 'se/cr+et="quoted"'


class FakeLakekeeper(BaseHTTPRequestHandler):
    state: dict

    def log_message(self, *args):
        pass

    def answer(self, status, body=None):
        self.send_response(status)
        self.end_headers()
        if body is not None:
            self.wfile.write(json.dumps(body).encode())

    def do_GET(self):
        if self.path == "/management/v1/info":
            return self.answer(200, {"bootstrapped": self.state["bootstrapped"], "lakekeeper-version": "0.12.2"})
        if self.path == "/management/v1/warehouse":
            return self.answer(200, {"warehouses": self.state["warehouses"]})
        if self.path == "/management/v1/warehouse/w1/deleted-tabulars":
            return self.answer(200, {"tabulars": self.state["dropped"]})
        self.answer(404, {})

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.state["posts"].append((self.path, body))
        if self.path == "/management/v1/bootstrap":
            self.state["bootstrapped"] = True
            return self.answer(204)
        if self.state.get("s3_error"):
            # Quotes the key to prove that it is hidden; the real one does not.
            return self.answer(400, {"error": {"message": f"S3 write failed for {ACCESS} {SECRET}", "code": 400}})
        if self.path == "/management/v1/warehouse":
            profile = {**body["storage-profile"], "sts-endpoint": None, "push-s3-delete-disabled": True}
            profile["endpoint"] += "/"
            self.state["warehouses"].append(
                {
                    "id": "w1",
                    "name": body["warehouse-name"],
                    "status": "active",
                    "storage-profile": profile,
                    "delete-profile": body["delete-profile"],
                }
            )
            return self.answer(201, {"id": "w1"})
        if self.path == "/management/v1/warehouse/w1/storage":
            self.state["warehouses"][0]["storage-profile"] = body["storage-profile"]
            return self.answer(200, {"id": "w1"})
        if self.path == "/management/v1/warehouse/w1/delete-profile":
            self.state["warehouses"][0]["delete-profile"] = body["delete-profile"]
            return self.answer(200, {"id": "w1"})
        if self.path == "/management/v1/warehouse/w1/deleted-tabulars/undrop":
            if body["targets"][0]["id"] in self.state["in_use"]:
                return self.answer(409, {"error": {"message": "name in use", "code": 409}})
            return self.answer(204)
        if self.path == "/management/v1/warehouse/w1/storage-credential":
            return self.answer(200, {"id": "w1"})
        self.answer(404, {})


class Script(unittest.TestCase):
    def setUp(self):
        self.state = {"bootstrapped": False, "warehouses": [], "posts": [], "dropped": [], "in_use": []}
        handler = type("Handler", (FakeLakekeeper,), {"state": self.state})
        self.server = HTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.keys = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.keys)
        (self.keys / "access-key-id").write_text(ACCESS)
        (self.keys / "secret-access-key").write_text(SECRET)
        self.env = {
            "LAKEKEEPER_URI": f"http://127.0.0.1:{self.server.server_port}",
            "LAKE_ENDPOINT": "https://s3.example",
            "LAKE_REGION": "us-east-1",
            "LAKE_BUCKET": "bucket",
            "LAKE_KEY_PREFIX": "warehouse",
            "LAKE_WAREHOUSE": "default",
            "LAKE_SOFT_DELETE_DAYS": "30",
            "LAKE_KEYS_DIR": str(self.keys),
            "WAIT_SECONDS": "0",
        }

    def run_script(self, command, **env):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            code = lw.main([command], {**self.env, **env})
        for form in (ACCESS, SECRET, json.dumps(SECRET)[1:-1], urllib.parse.quote(SECRET, safe="")):
            self.assertNotIn(form, out.getvalue(), "a key was printed")
        return code, out.getvalue()

    def test_first_run_bootstraps_and_creates(self):
        code, _ = self.run_script("ensure")
        self.assertEqual(code, 0)
        (_, _), (path, body) = self.state["posts"]
        self.assertEqual(path, "/management/v1/warehouse")
        self.assertEqual(
            body["storage-credential"],
            {"type": "s3", "credential-type": "access-key", "access-key-id": ACCESS, "secret-access-key": SECRET},
        )
        # Both said explicitly: remote signing is ON by default, and then every
        # client is handed a signer that replaces its own keys.
        self.assertIs(body["storage-profile"]["sts-enabled"], False)
        self.assertIs(body["storage-profile"]["remote-signing-enabled"], False)
        self.assertIs(body["storage-profile"]["legacy-md5-behavior"], False)
        self.assertEqual(body["delete-profile"], {"type": "soft", "expiration-seconds": 30 * 86400})

    def test_legacy_md5_can_be_switched_on(self):
        self.assertEqual(self.run_script("ensure", LAKE_LEGACY_MD5="true")[0], 0)
        self.assertIs(self.state["warehouses"][0]["storage-profile"]["legacy-md5-behavior"], True)

    def test_a_setting_that_was_never_made_is_no_difference(self):
        self.run_script("ensure")
        self.state["warehouses"][0]["storage-profile"]["legacy-md5-behavior"] = None
        self.assertEqual(self.run_script("ensure")[0], 0)

    def test_second_run_changes_nothing(self):
        self.run_script("ensure")
        before = len(self.state["posts"])
        code, out = self.run_script("ensure")
        self.assertEqual((code, len(self.state["posts"])), (0, before))
        self.assertIn("unchanged", out)

    def test_another_place_is_refused(self):
        self.run_script("ensure")
        before = len(self.state["posts"])
        for command in ("ensure", "rotate-keys", "verify"):
            code, out = self.run_script(command, LAKE_BUCKET="other", LAKE_LEGACY_MD5="true")
            self.assertEqual((code, len(self.state["posts"])), (1, before), command)
            self.assertIn("bucket is 'bucket', configured 'other'", out)
            self.assertIn("can never be changed", out)

    def test_ensure_brings_the_other_settings_to_gits(self):
        self.run_script("ensure")
        # The way out when the server turns out to want Content-MD5, with a table
        # of a failed check still in the warehouse.
        code, out = self.run_script("ensure", LAKE_LEGACY_MD5="true")
        self.assertEqual(code, 0, out)
        self.assertIn("changed: legacy-md5-behavior is False, configured True", out)
        path, body = self.state["posts"][-1]
        self.assertEqual(path, "/management/v1/warehouse/w1/storage")
        self.assertEqual(body["storage-credential"]["secret-access-key"], SECRET, "without it the key would be removed")
        code, out = self.run_script("ensure", LAKE_LEGACY_MD5="true", LAKE_SOFT_DELETE_DAYS="7")
        self.assertEqual(self.state["posts"][-1][0], "/management/v1/warehouse/w1/delete-profile")
        self.assertEqual(self.state["warehouses"][0]["delete-profile"]["expiration-seconds"], 7 * 86400)

    def test_signing_and_vending_are_switched_off_again(self):
        self.run_script("ensure")
        for setting in ("sts-enabled", "remote-signing-enabled"):
            self.state["warehouses"][0]["storage-profile"][setting] = True
            self.assertIn(f"{setting} is True, configured False", self.run_script("rotate-keys")[1])
            self.assertEqual(self.run_script("ensure")[0], 0)
            self.assertIs(self.state["warehouses"][0]["storage-profile"][setting], False)

    def test_rotation_sends_the_new_key_and_nothing_else(self):
        self.run_script("ensure")
        (self.keys / "secret-access-key").write_text("newsecret")
        code, _ = self.run_script("rotate-keys")
        self.assertEqual(code, 0)
        path, body = self.state["posts"][-1]
        self.assertEqual(path, "/management/v1/warehouse/w1/storage-credential")
        self.assertEqual(body["new-storage-credential"]["secret-access-key"], "newsecret")

    def test_undrop_brings_back_all_it_can(self):
        self.run_script("ensure")
        self.assertIn("nothing to bring back", self.run_script("undrop")[1])
        # The fields as Lakekeeper 0.12.2 really sends them (`typ`, not `type`).
        self.state["dropped"] = [
            {"typ": "table", "id": "t1", "namespace": ["alice"], "name": "job_info", "deleted-at": "2026-12-22T19:02:20Z"},
            {"typ": "table", "id": "t2", "namespace": ["alice"], "name": "trace", "deleted-at": "2026-12-22T19:02:20Z"},
            {"typ": "view", "id": "v1", "namespace": ["contract"], "name": "trace", "deleted-at": "2026-12-22T19:02:20Z"},
        ]
        self.state["in_use"] = ["t2"]
        code, out = self.run_script("undrop")
        self.assertEqual(code, 1)
        self.assertIn("table alice.job_info is back", out)
        self.assertIn("view contract.trace is back", out)
        self.assertIn("not brought back: table alice.trace", out)

    def test_rotation_without_a_warehouse_fails(self):
        code, out = self.run_script("rotate-keys")
        self.assertEqual(code, 1)
        self.assertIn("run `ensure` first", out)

    def test_an_s3_error_is_shown_without_the_keys(self):
        self.state["s3_error"] = True
        code, out = self.run_script("ensure")
        self.assertEqual(code, 1)
        self.assertIn("S3 write failed for <hidden> <hidden>", out)

    def test_missing_input_is_named(self):
        self.assertIn("LAKE_BUCKET is not set", self.run_script("ensure", LAKE_BUCKET="")[1])
        (self.keys / "access-key-id").write_text("\n")
        self.assertIn("access-key-id is empty", self.run_script("ensure")[1])
        # Trino and Barman read the same Secret and would not forgive it.
        for value in (ACCESS + "\n", " " + ACCESS):
            (self.keys / "access-key-id").write_text(value)
            code, out = self.run_script("ensure")
            self.assertEqual(code, 1)
            self.assertIn("space or newline around it", out)
        (self.keys / "access-key-id").unlink()
        self.assertIn("cannot read", self.run_script("ensure")[1])

    def test_what_libraries_print_is_hidden_too(self):
        def chatty(warehouse):
            logging.getLogger("botocore").error("signing with %s", SECRET)
            sys.stderr.write("half a line with " + SECRET[:5])
            sys.stderr.write(SECRET[5:] + " and /?key=" + urllib.parse.quote(SECRET, safe=""))
            raise RuntimeError(f"bad request: {ACCESS}")

        original = lw.COMMANDS["ensure"]
        lw.COMMANDS["ensure"] = chatty
        try:
            code, out = self.run_script("ensure")
        finally:
            lw.COMMANDS["ensure"] = original
        self.assertEqual(code, 1)
        self.assertIn("signing with <hidden>", out)
        self.assertIn("half a line with <hidden> and /?key=<hidden>", out)
        self.assertIn("FAIL: RuntimeError: bad request: <hidden>", out)

    def check(self, write, clean_up):
        warehouse = lw.Warehouse(lw.Settings.from_env(self.env), self.said.append)
        warehouse.pyiceberg_catalog = lambda: SimpleNamespace(create_namespace=lambda name: None)
        warehouse.write_and_read, warehouse.clean_up = write, clean_up
        warehouse.check_table_config = lambda *a: None
        warehouse.verify()

    def test_a_failed_clean_up_does_not_hide_what_went_wrong_first(self):
        def fails(message):
            def call(*args):
                raise lw.Failure(message)

            return call

        self.run_script("ensure")
        self.said = []
        with self.assertRaisesRegex(lw.Failure, "^the real one$"):
            self.check(fails("the real one"), fails("the second one"))
        self.assertRegex(self.said[-1], "in addition, the test namespace smoke_.* was not removed: the second one")
        # Alone, a failed clean-up is a failure: Lakekeeper cannot delete.
        with self.assertRaisesRegex(lw.Failure, "^the second one$"):
            self.check(lambda *a: "s3://bucket/warehouse/x", fails("the second one"))

    def test_the_secret_is_not_in_the_printed_form_of_the_settings(self):
        self.assertNotIn(SECRET, repr(lw.Settings.from_env(self.env)))


KUBECTL = r"""#!/bin/bash
# Stand-in for kubectl: writes down its arguments, answers from files in $STUB.
echo "$*" >> "$STUB/calls"
case "$*" in
  *current-context*) echo test ;;
  *" -f -"*) cat >> "$STUB/stdin"; echo --- >> "$STUB/stdin"; [[ "$*" != *metadata.uid* ]] || echo uid-of-the-job ;;
  *"wait --for"*) exit "$(cat "$STUB/wait" 2>/dev/null || echo 0)" ;;
  *"get pod"*status.phase*) if [ -s "$STUB/hang" ]; then /bin/sleep 1; echo Pending; else cat "$STUB/phase"; fi ;;
  *"get pod"*waiting*) cat "$STUB/waiting" 2>/dev/null ;;
  *" logs "*) echo "from the pod" ;;
  *"get events"*) cat "$STUB/calls" | grep -o "lake-warehouse-[0-9a-f]*\|db-backups-[0-9a-f]*" | tail -1 | sed "s/$/ the events/" ;;
  *"get secret lake-s3"*|*"get secret db-backup-s3"*|*"get secret landing-ro-and-lake"*)
    # The refreshed Secret: other than the store until the third look.
    if [[ "$*" == *eso-secret-source-datalake* ]]; then cat "$STUB/store" 2>/dev/null || exit 1
    else echo x >> "$STUB/looks"; [ "$(wc -l < "$STUB/looks")" -lt 3 ] && echo "b2xk b2xk" || cat "$STUB/store"; fi ;;
  *"get externalsecret ingest-env"*) exit 1 ;;
esac
"""


# As pyiceberg wrote it for the ingest's table, cut down: an earlier schema and an earlier spec are still in it.
METADATA = {
    "location": "s3://lake/warehouse/alice/mon_jdls_parsed", "current-schema-id": 1, "default-spec-id": 1, "current-snapshot-id": 7,
    "schemas": [{"schema-id": 0, "fields": [{"id": 1, "name": "old"}]}, {"schema-id": 1, "fields": [{"id": 1, "name": "job_id"}, {"id": 2, "name": "day"}]}],
    "partition-specs": [{"spec-id": 0, "fields": []}, {"spec-id": 1, "fields": [{"source-id": 1, "transform": "truncate[200000]", "name": "p"}]}],
    "snapshots": [{"snapshot-id": 6, "summary": {"total-records": "1"}}, {"snapshot-id": 7, "summary": {"total-records": "50000", "total-data-files": "3"}}],
}


class Tables(unittest.TestCase):
    def test_a_table_in_one_line(self):
        self.assertEqual(lw.described(METADATA), "partitions truncate(job_id, 200000); 50000 rows in 3 files; s3://lake/warehouse/alice/mon_jdls_parsed")
        self.assertIn("identity(day)", lw.described({**METADATA, "partition-specs": [{"spec-id": 1, "fields": [{"source-id": 2, "transform": "identity"}]}]}))
        empty = lw.described({**METADATA, "default-spec-id": 0, "current-snapshot-id": None, "snapshots": None})
        self.assertIn("partitions none; 0 rows in 0 files", empty)

    def tables(self, answers):
        lines = []
        warehouse = lw.Warehouse(SimpleNamespace(warehouse="lake-b"), lines.append, http=lambda method, url: answers[url])
        with mock.patch.object(lw.Warehouse, "wait"), mock.patch.object(lw.Warehouse, "existing"), mock.patch.object(lw.Warehouse, "catalog_url", return_value="c"):
            warehouse.tables()
        return lines

    def test_each_table_of_the_ingest_or_that_there_is_none(self):
        listed = {"identifiers": [{"namespace": ["alice"], "name": "mon_jdls_parsed"}]}
        self.assertEqual(len(self.tables({"c/namespaces/alice/tables": (200, listed), "c/namespaces/alice/tables/mon_jdls_parsed": (200, {"metadata": METADATA})})), 1)
        self.assertIn("no table of the ingest yet", self.tables({"c/namespaces/alice/tables": (404, {})})[0])
        with self.assertRaises(lw.Failure):
            self.tables({"c/namespaces/alice/tables": (500, {})})


class Compare(unittest.TestCase):
    """`compare` with two made-up catalogs; pyiceberg itself is not here."""

    def compare(self, old, new):
        lines = []
        settings = SimpleNamespace(warehouse="lake-b")
        warehouse = lw.Warehouse(settings, lines.append)
        catalog = lambda tables: SimpleNamespace(list_tables=lambda namespace: [(namespace, name) for name in tables], tables=tables)  # noqa: E731
        patches = (
            mock.patch.object(lw.Warehouse, "wait"),
            mock.patch.object(lw.Warehouse, "find", return_value={"id": "w0"}),
            mock.patch.object(lw.dataclasses, "replace", side_effect=lambda s, warehouse: SimpleNamespace(warehouse=warehouse)),
            mock.patch.object(lw.Warehouse, "pyiceberg_catalog", autospec=True, side_effect=lambda w: catalog(old if w.s.warehouse == "default" else new)),
            mock.patch.object(lw, "job_ids", side_effect=lambda c, name: c.tables[name]),
        )
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            warehouse.compare("default")
        return lines

    def test_a_lake_that_has_everything_and_more(self):
        (line, other) = self.compare({"job_info": [3, 1, 2], "note": None}, {"job_info": [1, 2, 3, 4]})
        self.assertRegex(line, r"job_info: rows 3 -> 4, jobs only here 1, missing 0, twice 0, .*checksum .* (\w{16}) -> \1$")
        self.assertIn("not compared", other)

    def test_what_is_missing_or_twice_or_a_whole_table_fails(self):
        for old, new, said in (
            ({"trace": [1, 2, 3]}, {"trace": [1, 3]}, "trace: 1 jobs are missing, like 2"),
            ({"trace": [1, 2]}, {"trace": [1, 2, 2]}, "1 rows too many"),
            ({"trace": [1]}, {}, "trace is not in 'lake-b'"),
        ):
            with self.assertRaisesRegex(lw.Failure, said):
                self.compare(old, new)

    def test_the_same_warehouse_is_no_comparison(self):
        with mock.patch.object(lw.Warehouse, "wait"), self.assertRaises(lw.Failure):
            lw.Warehouse(SimpleNamespace(warehouse="default"), print).compare("default")


class Scripts(unittest.TestCase):
    """The shell scripts, in a copy of the tree whose values have the buckets."""

    def setUp(self):
        self.tree = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tree)
        shutil.copytree(r.REPO_ROOT / "hack" / "lib", self.tree / "hack" / "lib")
        for name in ("lake-warehouse.sh", "lake_warehouse.py", "s3_keys.py", "s3-key.sh", "db-backups.sh", "db_backups.py"):
            shutil.copy(r.REPO_ROOT / "hack" / name, self.tree / "hack" / name)
        for chart in ("storage", "compute", "orchestration"):
            (self.tree / "envs/prod" / chart).mkdir(parents=True)
            shutil.copy(r.chart_dir(chart) / "values.yaml", self.tree / "envs/prod" / chart / "values.yaml")
        self.stub = self.tree / "stub"
        self.stub.mkdir()
        (self.stub / "kubectl").write_text(KUBECTL)
        (self.stub / "kubectl").chmod(0o755)
        # Nothing here waits for something real.
        (self.stub / "sleep").write_text("#!/bin/bash\nexec /bin/sleep 0.0$(( ${1%.*} > 0 ))\n")
        (self.stub / "sleep").chmod(0o755)
        self.set_buckets("bucket", "backups")

    def set_buckets(self, lake, backups):
        for chart, path, value in (("compute", ("global", "lake"), lake), ("storage", ("backups",), backups)):
            file = self.tree / "envs/prod" / chart / "values.yaml"
            values = block = yaml.safe_load(file.read_text())
            for key in path:
                block = block[key]
            block["bucket"] = value
            if chart == "storage":
                block["landing"]["directory"] = block["catalog"]["directory"] = ""
            file.write_text(yaml.safe_dump(values))

    def command(self, name, *args):
        return [str(self.tree / "hack" / name), *args]

    def environment(self):
        return {**os.environ, "PATH": f"{self.stub}:{os.environ['PATH']}", "STUB": str(self.stub)}

    def run_it(self, name, *args, stdin=""):
        return subprocess.run(self.command(name, *args), capture_output=True, text=True, input=stdin, env=self.environment())

    def answer(self, **files):
        for name, text in files.items():
            (self.stub / name).write_text(text)

    def calls(self):
        return (self.stub / "calls").read_text().splitlines()

    def assert_everything_removed(self, title):
        (name,) = {w for call in self.calls() for w in call.split() if w.startswith(title + "-")}
        deletes = [c for c in self.calls() if " delete " in c]
        self.assertIn(f"delete externalsecret {name} ", deletes[-2])
        self.assertIn(f"delete secret,job,configmap {name} ", deletes[-1])
        return name

    def test_refuses_an_unset_or_strange_bucket(self):
        for lake, backups in (("", ""), ('x", evil: "', 'x", evil: "')):
            self.set_buckets(lake, backups)
            for name, args in (("lake-warehouse.sh", ("ensure", "--print")), ("db-backups.sh", ("try", "--print"))):
                run = self.run_it(name, *args)
                self.assertNotEqual(run.returncode, 0)
                self.assertRegex(run.stderr, "bucket.*(not set|unset or strange|unexpected characters)")

    def test_usage(self):
        for name, args in (
            ("lake-warehouse.sh", ()),
            ("lake-warehouse.sh", ("delete",)),
            ("lake-warehouse.sh", ("ensure", "--trino")),
            ("lake-warehouse.sh", ("compare",)),
            ("lake-warehouse.sh", ("compare", "--print")),
            ("lake-warehouse.sh", ("compare", 'x"')),
            ("s3-key.sh", ("put",)),
            ("s3-key.sh", ("put", "ingest-env")),
            ("s3-key.sh", ("delete", "lake-s3")),
            ("db-backups.sh", ()),
            ("db-backups.sh", ("try", "--force")),
            ("db-backups.sh", ("verify",)),
            ("db-backups.sh", ("verify", "other")),
            ("db-backups.sh", ("stop", "catalog")),
        ):
            self.assertEqual(self.run_it(name, *args).returncode, 2, (name, args))

    def test_manifests(self):
        for name, args, key, file in (
            ("lake-warehouse.sh", ("verify", "--trino", "--print"), "lake-s3", "lake_warehouse.py"),
            ("db-backups.sh", ("try", "--print"), "db-backup-s3", "db_backups.py"),
        ):
            run = self.run_it(name, *args)
            self.assertEqual(run.returncode, 0, run.stderr)
            job, external, script = yaml.safe_load_all(run.stdout)
            pod = job["spec"]["template"]
            # Allowed through the network policies: right namespace, right label.
            policy = [
                p for p in r.of_kind(r.render_env("prod", "storage"), "NetworkPolicy") if p["metadata"]["name"] == "lakekeeper"
            ][0]
            label = {"datalake.agh.edu.pl/lake-client": "true"}
            self.assertIn(label, [f["podSelector"].get("matchLabels") for i in policy["spec"]["ingress"] for f in i["from"]])
            self.assertLessEqual(label.items(), pod["metadata"]["labels"].items())
            self.assertEqual({d["metadata"]["namespace"] for d in (external, script, job)}, {"datalake-storage"})
            self.assertEqual(len({d["metadata"]["name"] for d in (external, script, job)}), 1)
            # Kubernetes removes the key if this machine cannot: the Job goes by
            # itself and takes along what it owns.
            self.assertLessEqual(job["spec"]["activeDeadlineSeconds"] + job["spec"]["ttlSecondsAfterFinished"], 1200)
            for owned in (external, script):
                (owner,) = owned["metadata"]["ownerReferences"]
                self.assertEqual((owner["kind"], owner["name"]), ("Job", job["metadata"]["name"]))
            # The pod runs the files these tests test.
            for each in (file, "s3_keys.py"):
                self.assertEqual(script["data"][each], (r.REPO_ROOT / "hack" / each).read_text())
            (container,) = pod["spec"]["containers"]
            self.assertIn(f"/script/{file}", container["command"])
            self.assertIn("@sha256:", container["image"])
            # The key arrives as files and in no other way.
            for entry in container["env"]:
                self.assertEqual(set(entry), {"name", "value"})
            self.assertNotIn("envFrom", container)
            volumes = {v["name"]: v for v in pod["spec"]["volumes"]}
            self.assertEqual(volumes["keys"]["secret"]["secretName"], external["spec"]["target"]["name"])
            self.assertEqual({d["remoteRef"]["key"] for d in external["spec"]["data"]}, {key})

    def test_the_check_uses_the_sidecars_settings(self):
        job, *_ = yaml.safe_load_all(self.run_it("db-backups.sh", "try", "--print").stdout)
        given = {e["name"]: e["value"] for e in job["spec"]["template"]["spec"]["containers"][0]["env"]}
        for store in r.of_kind(r.render_env("prod+backups", "storage"), "ObjectStore"):
            for entry in store["spec"]["instanceSidecarConfiguration"]["env"]:
                self.assertEqual(given[entry["name"]], entry["value"])

    def test_two_runs_have_two_names(self):
        names = {next(yaml.safe_load_all(self.run_it("lake-warehouse.sh", "ensure", "--print").stdout))["metadata"]["name"] for _ in range(3)}
        self.assertEqual(len(names), 3)

    def test_a_run_and_a_failed_one_leave_nothing(self):
        for phase, code in (("Succeeded", 0), ("Failed", 1)):
            self.answer(phase=phase, calls="")
            run = self.run_it("lake-warehouse.sh", "ensure")
            self.assertEqual(run.returncode, code, run.stdout + run.stderr)
            self.assertIn("from the pod", run.stdout)
            self.assert_everything_removed("lake-warehouse")
            # What Kubernetes needs to do the same if this machine cannot.
            job, external, script, *_ = yaml.safe_load_all((self.stub / "stdin").read_text())
            self.assertEqual(external["metadata"]["ownerReferences"][0]["uid"], "uid-of-the-job")
            self.answer(stdin="")

    def test_a_missing_key_is_said_and_no_pod_is_waited_for(self):
        self.answer(wait="1", phase="Pending")
        run = self.run_it("lake-warehouse.sh", "ensure")
        self.assertEqual(run.returncode, 1)
        self.assertIn("the store has no usable `lake-s3`", run.stderr)
        self.assertNotIn("status.phase", "".join(self.calls()))
        self.assert_everything_removed("lake-warehouse")

    def test_a_pod_that_cannot_start_says_why(self):
        self.answer(phase="Pending", waiting="ImagePullBackOff Back-off pulling image")
        run = self.run_it("db-backups.sh", "try")
        self.assertEqual(run.returncode, 1)
        self.assertIn("waiting: ImagePullBackOff Back-off pulling image", run.stdout)
        self.assertIn("the events", run.stderr)
        self.assertLess(sum("status.phase" in c for c in self.calls()), 5, "waited although it cannot get better")
        self.assert_everything_removed("db-backups")

    def test_a_signal_leaves_nothing(self):
        for number in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
            self.answer(hang="yes", calls="")
            process = subprocess.Popen(
                self.command("lake-warehouse.sh", "ensure"),
                env=self.environment(),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                # Not ignored, as it would be for a child of a background job.
                preexec_fn=lambda: signal.signal(signal.SIGINT, signal.default_int_handler),
            )
            for _ in range(200):
                if any("status.phase" in c for c in self.calls()):
                    break
                time.sleep(0.05)
            process.send_signal(number)
            self.assertEqual(process.wait(timeout=20), 128 + number)
            self.assert_everything_removed("lake-warehouse")

    # -- hack/s3-key.sh ------------------------------------------------------

    def test_put_hands_the_key_to_kubectl_and_to_nobody_else(self):
        for store, verb in ((None, "create"), ("eA== eA==", "replace")):
            self.answer(calls="", stdin="", **({"store": store} if store else {}))
            run = self.run_it("s3-key.sh", "put", "lake-s3", stdin="my-id\nse/cr+et==\n")
            self.assertEqual(run.returncode, 0, run.stderr)
            self.assertIn(f"{verb} -f -", self.calls()[-1])
            for text in (run.stdout, run.stderr, "\n".join(self.calls())):
                self.assertNotIn("se/cr+et==", text)
            secret = json.loads((self.stub / "stdin").read_text().split("---")[0])
            self.assertEqual(secret["stringData"], {"access-key-id": "my-id", "secret-access-key": "se/cr+et=="})
            self.assertEqual(secret["metadata"], {"name": "lake-s3", "namespace": "eso-secret-source-datalake"})

    def test_put_refuses_what_is_not_a_key(self):
        for typed in ("my-id\n\n", "my id\nsecret\n", 'my-id\nsec"ret\n', "my-id\nsecret \u00a0\n"):
            run = self.run_it("s3-key.sh", "put", "lake-s3", stdin=typed)
            self.assertEqual(run.returncode, 1, typed)
            self.assertIn("Nothing was stored", run.stderr)
            self.assertFalse((self.stub / "stdin").exists())

    def test_trino_is_restarted_only_after_its_secret_has_the_new_key(self):
        self.answer(store="bmV3 bmV3")
        run = self.run_it("s3-key.sh", "sync", "lake-s3")
        self.assertEqual(run.returncode, 0, run.stderr)
        calls = self.calls()
        restart = next(i for i, c in enumerate(calls) if "rollout restart" in c)
        looks = [i for i, c in enumerate(calls) if "get secret landing-ro-and-lake" in c]
        self.assertEqual(len(looks), 3, "the old key twice, then the new one")
        self.assertLess(looks[-1], restart)
        self.assertIn("rollout status", calls[restart + 1])
        self.assertIn("ingest-env: not there, its gate is off", run.stdout)
        self.assertIn("rotate-keys", run.stdout)

    def test_a_backup_key_is_proven_by_db_backups(self):
        self.answer(store="bmV3 bmV3")
        run = self.run_it("s3-key.sh", "sync", "db-backup-s3")
        self.assertEqual(run.returncode, 0, "no database has a directory yet: nothing to prove")
        file = self.tree / "envs/prod/storage/values.yaml"
        values = yaml.safe_load(file.read_text())
        values["backups"]["catalog"]["directory"] = "catalog"
        file.write_text(yaml.safe_dump(values))
        verify = self.tree / "hack/db-backups.sh"
        verify.write_text('#!/bin/bash\necho "verify: $*"; grep -c "get secret db-backup-s3" "$STUB/calls"; exit 3\n')
        run = self.run_it("s3-key.sh", "sync", "db-backup-s3")
        self.assertEqual(run.returncode, 3, "what verify says counts")
        self.assertIn("verify: verify catalog", run.stdout)
        self.assertNotIn("verify landing", run.stdout)


if __name__ == "__main__":
    unittest.main()
