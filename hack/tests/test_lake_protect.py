"""hack/lake-protect.sh against a stand-in for Lakekeeper: what it changes, and above all when it changes nothing.
Run here with a kubectl of our own, whose port-forward names the stand-in's port, and with no cluster in reach.

The paths and the fields are those of Lakekeeper 0.15.3 (docs/docs/api/ at its tag)."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import threading
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import _render as r

SCRIPT = r.REPO_ROOT / "hack" / "lake-protect.sh"
FOUR = ["job_info", "job_status_changes", "mon_jdls_parsed", "trace"]

KUBECTL = """#!/usr/bin/env bash
echo "$*" >> "$STUB/calls"
case "$*" in
  "config current-context") echo a-test ;;
  "-n datalake-storage port-forward service/lakekeeper :8181")
    [ -z "${FORWARD_FAILS:-}" ] || { echo 'Error from server (NotFound): services "lakekeeper" not found' >&2; exit 1; }
    echo $$ > "$STUB/pid"
    echo "Forwarding from 127.0.0.1:$PORT -> 8181"
    exec sleep 600 ;;
  *) echo "a call this test does not know: $*" >&2; exit 1 ;;
esac
"""


class Lakekeeper(BaseHTTPRequestHandler):
    state: dict

    def log_message(self, *args):
        pass

    def answer(self, status, body):
        self.send_response(status)
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def do_GET(self):
        path, query = urllib.parse.urlsplit(self.path)[2:4]
        asked = dict(urllib.parse.parse_qsl(query))
        if path == "/management/v1/warehouse":
            return self.answer(200, {"warehouses": [{"id": "w1", "name": "default"}]})
        if path == "/catalog/v1/config" and asked == {"warehouse": "default"}:
            return self.answer(200, {"defaults": {}, "overrides": {"prefix": "p1"}})
        parts = path.split("/")
        if parts[:5] == ["", "catalog", "v1", "p1", "namespaces"] and parts[6:] == ["tables"]:
            tables = self.state["namespaces"].get(parts[5])
            if tables is None:
                return self.answer(404, {"error": {"message": "no such namespace", "code": 404}})
            assert asked["returnUuids"] == asked["returnProtectionStatus"] == "true", asked
            start = int(asked.get("pageToken", "token-0").removeprefix("token-"))
            names = list(tables)[start : start + self.state["page"]]
            body = {
                "identifiers": [{"namespace": [parts[5]], "name": name} for name in names],
                "table-uuids": [f"id-{parts[5]}-{name}" for name in names],
                "protection-status": [tables[name] for name in names],
            }
            if start + self.state["page"] < len(tables):
                body["next-page-token"] = f"token-{start + self.state['page']}"
            return self.answer(200, body)
        self.answer(404, {})

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.state["posts"].append((self.path, body))
        if self.state["refuses"]:
            return self.answer(403, {"error": {"message": "not allowed", "code": 403}})
        parts = self.path.split("/")
        assert parts[:6] == ["", "management", "v1", "warehouse", "w1", "table"] and parts[7:] == ["protection"], self.path
        _, namespace, name = parts[6].split("-", 2)
        if not self.state["forgets"]:
            self.state["namespaces"][namespace][name] = body["protected"]
        self.answer(200, {"protected": body["protected"], "updated_at": None})


def post(table: str, protected: bool, namespace: str = "alice") -> tuple[str, dict]:
    return f"/management/v1/warehouse/w1/table/id-{namespace}-{table}/protection", {"protected": protected}


class Protect(unittest.TestCase):
    def setUp(self):
        alice = dict.fromkeys(["job_counts", *FOUR, "trace_usage"], False)
        self.state = {
            "namespaces": {"alice": alice, "trial": {"mine": False}},
            "posts": [], "page": 100, "refuses": False, "forgets": False,
        }  # fmt: skip
        handler = type("Handler", (Lakekeeper,), {"state": self.state})
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.stub = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.stub)
        (self.stub / "kubectl").write_text(KUBECTL)
        (self.stub / "kubectl").chmod(0o755)
        self.env = {
            **os.environ, "PATH": f"{self.stub}{os.pathsep}{os.environ['PATH']}", "STUB": str(self.stub),
            "PORT": str(server.server_port), "KUBECONFIG": os.devnull,
        }  # fmt: skip

    def run_it(self, *words, **env) -> tuple[int, str]:
        done = subprocess.run([str(SCRIPT), *words], env={**self.env, **env}, capture_output=True, text=True, timeout=60)
        self.assertNotIn("Traceback", done.stderr)
        if (pid := self.stub / "pid").exists():  # the forward is gone, however it ended
            with self.assertRaises(ProcessLookupError):
                os.kill(int(pid.read_text()), 0)
        return done.returncode, done.stdout + done.stderr

    def protected(self, namespace: str = "alice") -> list[str]:
        return sorted(name for name, protected in self.state["namespaces"][namespace].items() if protected)

    def test_alone_it_only_shows(self):
        self.state["namespaces"]["alice"]["trace"] = True
        code, out = self.run_it()
        self.assertEqual(code, 0, out)
        self.assertIn("lake.alice: 1 of 6 tables protected", out)
        self.assertRegex(out, r"\n  trace +protected\n")
        self.assertRegex(out, r"\n  job_info +-\n")
        self.assertEqual(self.state["posts"], [])

    def test_yes_protects_the_four_and_no_other(self):
        code, out = self.run_it("--yes")
        self.assertEqual(code, 0, out)
        self.assertEqual(self.protected(), FOUR)
        self.assertCountEqual(self.state["posts"], [post(name, True) for name in FOUR])
        self.assertIn("lake.alice: 4 of 6 tables protected", out)

    def test_yes_with_names_protects_those(self):
        self.assertEqual(self.run_it("trace_usage", "--yes", "job_counts")[0], 0)
        self.assertEqual(self.protected(), ["job_counts", "trace_usage"])

    def test_what_is_protected_already_is_left_alone(self):
        self.state["namespaces"]["alice"]["trace"] = True
        code, out = self.run_it("--yes", "trace")
        self.assertEqual((code, self.state["posts"]), (0, []), out)
        self.assertIn("trace: was protected already", out)

    def test_without_yes_nothing_is_changed(self):
        self.state["namespaces"]["alice"]["trace"] = True
        for words, would in (
            (["job_info", "trace"], "would protect: job_info, trace"),
            (["--off", "trace"], "would take the protection off: trace"),
            (["--namespace", "trial", "mine"], "would protect: mine"),
        ):
            code, out = self.run_it(*words)
            self.assertEqual((code, self.state["posts"]), (1, []), out)
            self.assertIn(f"Nothing was changed. With --yes this {would}\n", out)

    def test_off_takes_it_from_one_table(self):
        self.run_it("--yes")
        self.state["posts"].clear()
        code, out = self.run_it("--off", "job_info", "--yes")
        self.assertEqual((code, self.state["posts"]), (0, [post("job_info", False)]), out)
        self.assertEqual(self.protected(), [name for name in FOUR if name != "job_info"])

    def test_words_that_are_not_understood_reach_nobody(self):
        for words in (
            ["--off"],
            ["--off", "trace", "--off", "job_info", "--yes"],
            ["--off", "trace", "job_info", "--yes"],
            ["--namespace", "trial", "--yes"],  # the four are alice's: another namespace needs names
            ["alice.job_info", "--yes"],
            ["--namespace", "a/b", "t", "--yes"],
            ["--y"],
            ["--force", "--yes"],
        ):
            code, out = self.run_it(*words)
            self.assertEqual(code, 2, f"{words}: {out}")
        self.assertNotIn("port-forward", (self.stub / "calls").read_text())
        self.assertEqual(self.state["posts"], [])

    def test_one_table_that_is_not_there_changes_nothing(self):
        code, out = self.run_it("--yes", "job_info", "nothing")
        self.assertEqual((code, self.state["posts"]), (1, []), out)
        self.assertIn("FAIL: no table nothing in alice: nothing was changed", out)

    def test_one_of_the_four_that_is_not_there_changes_nothing(self):
        del self.state["namespaces"]["alice"]["trace"]
        code, out = self.run_it("--yes")
        self.assertEqual((code, self.state["posts"]), (1, []), out)

    def test_another_namespace(self):
        code, out = self.run_it("--namespace", "trial", "--yes", "mine")
        self.assertEqual((code, self.state["posts"]), (0, [post("mine", True, "trial")]), out)
        self.assertEqual(self.protected(), [])
        code, out = self.run_it("--namespace", "nothing")
        self.assertEqual(code, 1, out)
        self.assertIn("answered 404", out)

    def test_a_long_list_comes_in_pages(self):
        self.state["page"] = 2
        code, out = self.run_it("--yes")
        self.assertEqual((code, self.protected()), (0, FOUR), out)
        self.assertIn("lake.alice: 4 of 6 tables protected", out)

    def test_a_refusal_is_said(self):
        self.state["refuses"] = True
        code, out = self.run_it("--yes")
        self.assertEqual(code, 1, out)
        self.assertIn("answered 403", out)
        self.assertEqual(len(self.state["posts"]), 1)

    def test_what_is_answered_but_not_kept_is_a_failure(self):
        self.state["forgets"] = True
        code, out = self.run_it("--yes", "trace")
        self.assertEqual(code, 1, out)
        self.assertIn("FAIL: read back otherwise than set: trace", out)

    def test_without_a_port_forward(self):
        code, out = self.run_it("--yes", FORWARD_FAILS="1")
        self.assertEqual((code, self.state["posts"]), (1, []), out)
        self.assertIn("FAIL: no port-forward to Lakekeeper", out)


if __name__ == "__main__":
    unittest.main()
