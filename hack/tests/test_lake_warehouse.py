"""hack/lake_warehouse.py (what runs in the pod) against a stand-in for
Lakekeeper's management API, and hack/lake-warehouse.sh (what starts the pod)
through `--print` and a stand-in for kubectl.

The stand-in's answers were copied from a real Lakekeeper 0.12.2 (2026-12-22),
which the script was also run against, with SeaweedFS as the S3 server.
`verify` needs pyiceberg and a real S3 server and is not covered here.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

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
                {"id": "w1", "name": body["warehouse-name"], "status": "active", "storage-profile": profile}
            )
            return self.answer(201, {"id": "w1"})
        if self.path == "/management/v1/warehouse/w1/storage-credential":
            return self.answer(200, {"id": "w1"})
        self.answer(404, {})


class Script(unittest.TestCase):
    def setUp(self):
        self.state = {"bootstrapped": False, "warehouses": [], "posts": []}
        handler = type("Handler", (FakeLakekeeper,), {"state": self.state})
        self.server = HTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.keys = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.keys)
        # `kubectl create secret --from-file` keeps a trailing newline.
        (self.keys / "access-key-id").write_text(ACCESS + "\n")
        (self.keys / "secret-access-key").write_text(SECRET + "\n")
        self.env = {
            "LAKEKEEPER_URI": f"http://127.0.0.1:{self.server.server_port}",
            "LAKE_ENDPOINT": "https://s3.example",
            "LAKE_REGION": "us-east-1",
            "LAKE_BUCKET": "bucket",
            "LAKE_KEY_PREFIX": "warehouse",
            "LAKE_WAREHOUSE": "default",
            "LAKE_KEYS_DIR": str(self.keys),
            "WAIT_SECONDS": "0",
        }

    def run_script(self, command, **env):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            code = lw.main([command], {**self.env, **env})
        for form in (ACCESS, SECRET, json.dumps(SECRET)[1:-1]):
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
        self.assertEqual(body["delete-profile"], {"type": "hard"})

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

    def test_other_settings_are_refused_not_changed(self):
        self.run_script("ensure")
        before = len(self.state["posts"])
        for command in ("ensure", "rotate-keys"):
            code, out = self.run_script(command, LAKE_BUCKET="other")
            self.assertEqual((code, len(self.state["posts"])), (1, before), command)
            self.assertIn("bucket is 'bucket', configured 'other'", out)
            self.assertIn("can never be changed", out)

    def test_a_warehouse_that_signs_or_vends_is_refused(self):
        self.run_script("ensure")
        for setting in ("sts-enabled", "remote-signing-enabled"):
            self.state["warehouses"][0]["storage-profile"][setting] = True
            code, out = self.run_script("ensure")
            self.assertEqual(code, 1)
            self.assertIn(f"{setting} is True, configured False", out)
            self.state["warehouses"][0]["storage-profile"][setting] = False

    def test_rotation_sends_the_new_key_and_nothing_else(self):
        self.run_script("ensure")
        (self.keys / "secret-access-key").write_text("newsecret")
        code, _ = self.run_script("rotate-keys")
        self.assertEqual(code, 0)
        path, body = self.state["posts"][-1]
        self.assertEqual(path, "/management/v1/warehouse/w1/storage-credential")
        self.assertEqual(body["new-storage-credential"]["secret-access-key"], "newsecret")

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
        (self.keys / "access-key-id").unlink()
        self.assertIn("cannot read", self.run_script("ensure")[1])

    def test_the_secret_is_not_in_the_printed_form_of_the_settings(self):
        self.assertNotIn(SECRET, repr(lw.Settings.from_env(self.env)))


class Wrapper(unittest.TestCase):
    """Runs a copy of the script in a tree whose values.yaml has a bucket."""

    def setUp(self):
        self.tree = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tree)
        (self.tree / "hack").mkdir()
        for name in ("lake-warehouse.sh", "lake_warehouse.py"):
            shutil.copy(r.REPO_ROOT / "hack" / name, self.tree / "hack" / name)
        for chart in ("compute", "orchestration"):
            (self.tree / "envs/prod" / chart).mkdir(parents=True)
            shutil.copy(r.chart_dir(chart) / "values.yaml", self.tree / "envs/prod" / chart / "values.yaml")
        self.values = self.tree / "envs/prod/compute/values.yaml"

    def set_bucket(self, value):
        values = yaml.safe_load(self.values.read_text())
        values["global"]["lake"]["bucket"] = value
        self.values.write_text(yaml.safe_dump(values))

    def wrapper(self, *args, **env):
        return subprocess.run(
            [str(self.tree / "hack/lake-warehouse.sh"), *args], capture_output=True, text=True, env={**os.environ, **env}
        )

    def test_refuses_without_a_bucket_or_with_a_strange_one(self):
        self.assertIn("global.lake.bucket is not set", self.wrapper("ensure", "--print").stderr)
        self.set_bucket('x", evil: "')
        self.assertIn("unexpected characters", self.wrapper("ensure", "--print").stderr)

    def test_usage(self):
        for args in ((), ("delete",), ("ensure", "--trino"), ("verify", "--force")):
            self.assertEqual(self.wrapper(*args).returncode, 2, args)

    def test_manifests(self):
        self.set_bucket("bucket")
        run = self.wrapper("verify", "--trino", "--print")
        self.assertEqual(run.returncode, 0, run.stderr)
        external, script, pod = yaml.safe_load_all(run.stdout)
        # Allowed through the network policies: right namespace, right label.
        policy = [
            p for p in r.of_kind(r.render_env("prod", "storage"), "NetworkPolicy") if p["metadata"]["name"] == "lakekeeper"
        ][0]
        label = {"datalake.agh.edu.pl/lake-client": "true"}
        self.assertIn(label, [f["podSelector"].get("matchLabels") for i in policy["spec"]["ingress"] for f in i["from"]])
        self.assertLessEqual(label.items(), pod["metadata"]["labels"].items())
        self.assertEqual({d["metadata"]["namespace"] for d in (external, script, pod)}, {"datalake-storage"})
        # The pod runs the file these tests test.
        self.assertEqual(script["data"]["lake_warehouse.py"], (r.REPO_ROOT / "hack/lake_warehouse.py").read_text())
        (container,) = pod["spec"]["containers"]
        self.assertEqual(container["command"], ["python3", "/script/lake_warehouse.py", "verify"])
        self.assertIn("@sha256:", container["image"])
        # The key arrives as files and in no other way.
        for entry in container["env"]:
            self.assertEqual(set(entry), {"name", "value"})
        self.assertNotIn("envFrom", container)
        volumes = {v["name"]: v for v in pod["spec"]["volumes"]}
        self.assertEqual(volumes["keys"]["secret"]["secretName"], external["spec"]["target"]["name"])
        self.assertEqual({d["remoteRef"]["key"] for d in external["spec"]["data"]}, {"lake-s3"})
        environment = {e["name"]: e["value"] for e in container["env"]}
        self.assertEqual(environment["TRINO_URI"], "http://trino.datalake-compute.svc:8080")
        self.assertEqual(environment["TRINO_READ_ONLY"], "false")

    def test_cleans_up_and_reports_failure(self):
        self.set_bucket("bucket")
        stub = self.tree / "bin"
        stub.mkdir()
        (stub / "kubectl").write_text(
            '#!/bin/sh\necho "$*" >> "$KUBECTL_CALLS"\n'
            'case "$*" in\n'
            '  *current-context*) echo test ;;\n'
            '  *"apply -f -"*) cat > /dev/null ;;\n'
            '  *"wait --for"*) exit "${WAIT_EXIT:-0}" ;;\n'
            '  *status.phase*) printf %s "$PHASE" ;;\n'
            '  *" logs "*) echo "from the pod" ;;\n'
            "esac\n"
        )
        (stub / "kubectl").chmod(0o755)
        for phase, wait, code, applied in (("Succeeded", "0", 0, 3), ("Failed", "0", 1, 3), ("", "1", 1, 1)):
            calls = self.tree / f"calls-{phase}-{wait}"
            run = self.wrapper(
                "ensure", PATH=f"{stub}:{os.environ['PATH']}", KUBECTL_CALLS=str(calls), PHASE=phase, WAIT_EXIT=wait
            )
            self.assertEqual(run.returncode, code, run.stdout + run.stderr)
            lines = calls.read_text().splitlines()
            self.assertEqual(sum("apply -f -" in line for line in lines), applied)
            self.assertIn("delete pod,configmap,externalsecret lake-warehouse", lines[-1])


if __name__ == "__main__":
    unittest.main()
