"""hack/trino.sh asks the cluster's Trino from the caller's machine through `kubectl port-forward`. Run here with a
kubectl of our own, whose port-forward is a Trino of our own on a free port, and with no cluster in reach: what it
prints and how it ends, and that the forward is gone however it ends. Needs uv, which runs the script's client."""

from __future__ import annotations

import getpass
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

import _render as r

SCRIPT = r.REPO_ROOT / "hack" / "trino.sh"

KUBECTL = r'''#!PYTHON
"""Stand-in for kubectl. What is asked of its Trino says how it answers."""
import json, os, sys, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

stub = Path(os.environ["STUB"])
(stub / "calls").write_text(json.dumps(sys.argv[1:]))
(stub / "pid").write_text(str(os.getpid()))
if os.environ.get("FORWARD") == "fails":
    sys.exit('Error from server (NotFound): services "trino" not found')
if os.environ.get("FORWARD") == "silent":
    time.sleep(600)


def columns(*pairs):
    # As Trino says it: the client reads the length of a varchar out of its arguments.
    length = {"varchar": [{"kind": "LONG", "value": 2147483647}]}
    return [{"name": name, "type": kind, "typeSignature": {"rawType": kind, "arguments": length.get(kind, [])}}
            for name, kind in pairs]


MANY = columns(("n", "bigint"), ("s", "varchar"))
WRONG = {"errorName": "TABLE_NOT_FOUND", "errorType": "USER_ERROR", "errorCode": 46,
         "message": "line 1:15: Table 'lake.alice.nothing' does not exist"}


def rows(page, count=2000):
    return [[(page - 1) * count + i, "x" * 20] for i in range(count)]


def result(query, page):
    """(what this page holds, whether another follows)"""
    if query == "values":
        return {"columns": columns(("n", "bigint"), ("s", "varchar"), ("b", "boolean"), ("a", "array"), ("e", "varchar")),
                "data": [[1, "a,b", True, [1, 2], None], [2, "tab\there\nnew \\ line", False, [], ""]]}, False
    if query == "plan":
        return {"columns": columns(("Query Plan", "varchar")), "data": [["Fragment 0\n    Output"]]}, False
    if query == "none":
        return {"columns": columns(("n", "bigint"))}, False
    if query == "wrong":
        return {"error": WRONG}, False
    if query in ("pages", "halfway", "dies"):
        if page < 3:
            return {"columns": MANY, "data": rows(page)}, True
        if query == "halfway":
            return {"error": WRONG}, False
        if query == "dies":
            print("error: lost connection to pod", file=sys.stderr, flush=True)
            os._exit(1)
        # The last page waits until the reader has seen the first row.
        for _ in range(200):
            if (stub / "go").exists():
                return {"columns": MANY, "data": [[4000, "last"]]}, False
            time.sleep(0.1)
        return {"error": {**WRONG, "message": "nothing was read before the last page"}}, False
    if query == "forever":
        time.sleep(0.02)
        return {"columns": MANY, "data": rows(page, 1000)}, True
    if query == "slow":
        (stub / "running").touch()
        time.sleep(0.1)
        return {}, True
    return {"columns": columns(("n", "bigint")), "data": [[1]]}, False


class Trino(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def send(self, body, status=200):
        data = b"" if body is None else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def page(self, query, number, holds, more):
        base = f"http://{self.headers['Host']}"
        body = {"id": f"q_{query}", "infoUri": f"{base}/ui", "stats": {"state": "RUNNING"}, **holds}
        if more:
            body["nextUri"] = f"{base}/v1/statement/{query}/{number + 1}"
        self.send(body)

    def do_GET(self):
        if self.path == "/v1/info":
            return self.send({"starting": False})
        query, number = self.path.split("/")[-2:]
        self.page(query, int(number), *result(query, int(number)))

    def do_POST(self):
        sql = self.rfile.read(int(self.headers["Content-Length"])).decode()
        with (stub / "asked").open("a") as asked:
            asked.write(json.dumps({"sql": sql, "user": self.headers["X-Trino-User"], "source": self.headers["X-Trino-Source"]}) + "\n")
        words = sql.split()
        query = words[1] if words[:1] == ["SELECT"] and words[1] in (
            "values", "plan", "none", "wrong", "pages", "halfway", "dies", "forever", "slow") else "one"
        self.page(query, 0, {}, True)

    def do_DELETE(self):
        (stub / "cancelled").touch()
        self.send(None, 204)


server = ThreadingHTTPServer(("127.0.0.1", 0), Trino)
print(f"Forwarding from 127.0.0.1:{server.server_address[1]} -> 8080", flush=True)
server.serve_forever()
'''


def default_signals() -> None:
    """A run of the tests in the background ignores Ctrl-C and hands that on; a person's terminal does not."""
    for number in (signal.SIGINT, signal.SIGHUP, signal.SIGTERM):
        signal.signal(number, signal.SIG_DFL)


class Asking(unittest.TestCase):
    def setUp(self):
        self.stub = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.stub)
        (self.stub / "kubectl").write_text(KUBECTL.replace("PYTHON", sys.executable, 1))
        (self.stub / "kubectl").chmod(0o755)
        self.addCleanup(self.end_a_forward_that_was_left)

    def end_a_forward_that_was_left(self):
        try:
            os.kill(int((self.stub / "pid").read_text()), signal.SIGKILL)
        except (FileNotFoundError, ProcessLookupError):
            pass

    def start(self, *words, stdin=subprocess.DEVNULL, stderr=subprocess.PIPE, **env) -> subprocess.Popen:
        run = subprocess.Popen(
            [str(SCRIPT), *words], stdin=stdin, stdout=subprocess.PIPE, stderr=stderr, text=True,
            start_new_session=True, preexec_fn=default_signals,
            env={**os.environ, "PATH": f"{self.stub}{os.pathsep}{os.environ['PATH']}", "STUB": str(self.stub),
                 "KUBECONFIG": os.devnull, **env},
        )  # fmt: skip
        self.addCleanup(self.end, run)
        return run

    @staticmethod
    def end(run: subprocess.Popen):
        if run.poll() is None:
            os.killpg(run.pid, signal.SIGKILL)
        run.wait()
        for pipe in (run.stdin, run.stdout, run.stderr):
            if pipe:
                pipe.close()

    def run_it(self, *words, text=None, **env) -> tuple[int, str, str]:
        run = self.start(*words, stdin=subprocess.DEVNULL if text is None else subprocess.PIPE, **env)
        out, err = run.communicate(text, timeout=120)
        self.assertNotIn("Traceback", err)
        return run.returncode, out, err

    def asked(self) -> list[dict]:
        return [json.loads(line) for line in (self.stub / "asked").read_text().splitlines()]

    def assert_forward_closed(self):
        with self.assertRaises(ProcessLookupError):
            os.kill(int((self.stub / "pid").read_text()), 0)


class Answers(Asking):
    def test_a_question_goes_through_a_forward_that_is_closed_after(self):
        self.assertEqual(self.run_it("SELECT 1"), (0, "n\n1\n", ""))
        self.assertEqual(json.loads((self.stub / "calls").read_text()),
                         ["-n", "datalake-compute", "port-forward", "service/trino", ":8080"])  # fmt: skip
        me = getpass.getuser()
        self.assertEqual(self.asked(), [{"sql": "SELECT 1", "user": me, "source": me}])
        self.assert_forward_closed()

    def test_the_list_of_queries_shows_the_name_that_is_given(self):
        self.assertEqual(self.run_it("--source", "a-study", "SELECT 1")[0], 0)
        self.assertEqual((self.asked()[0]["source"], self.asked()[0]["user"]), ("a-study", getpass.getuser()))

    def test_output_formats(self):
        wide = r"tab\there\nnew \\ line"
        expected = {
            # not a terminal here: csv is the default
            None: 'n,s,b,a,e\n1,"a,b",true,"[1, 2]",\n2,"tab\there\nnew \\ line",false,[],\n',
            "tsv": f"n\ts\tb\ta\te\n1\ta,b\ttrue\t[1, 2]\t\n2\t{wide}\tfalse\t[]\t\n",
            "JSON": '{"n":1,"s":"a,b","b":true,"a":[1, 2],"e":null}\n'
                    '{"n":2,"s":"tab\\there\\nnew \\\\ line","b":false,"a":[],"e":""}\n',
            "aligned": f"n | {'s':<{len(wide)}} | b     | a      | e\n"
                       f"--+-{'-' * len(wide)}-+-------+--------+-----\n"
                       f"1 | {'a,b':<{len(wide)}} | true  | [1, 2] | NULL\n"
                       f"2 | {wide} | false | []     |\n",
        }  # fmt: skip
        for form, printed in expected.items():
            words = ["--output-format", form] if form else []
            self.assertEqual(self.run_it(*words, "SELECT values"), (0, printed, ""), form)

    def test_one_column_keeps_its_lines_when_aligned(self):
        self.assertEqual(self.run_it("--output-format=aligned", "SELECT plan"),
                         (0, "Query Plan\n----------\nFragment 0\n    Output\n", ""))  # fmt: skip

    def test_an_answer_without_rows_has_the_names_of_its_columns(self):
        for form, printed in (("csv", "n\n"), ("tsv", "n\n"), ("aligned", "n\n-\n"), ("json", "")):
            self.assertEqual(self.run_it("--output-format", form, "SELECT none"), (0, printed, ""), form)

    def test_a_large_answer_is_written_as_it_comes(self):
        run = self.start("SELECT pages")
        self.assertEqual(run.stdout.readline(), "n,s\n")
        self.assertEqual(run.stdout.readline(), f"0,{'x' * 20}\n")
        (self.stub / "go").touch()  # only now does the last page come
        rest = run.stdout.read().splitlines()
        self.assertEqual((run.wait(60), len(rest), rest[-1]), (0, 4000, "4000,last"))
        self.assert_forward_closed()


class Questions(Asking):
    SEVERAL = "-- it's a comment; with a semicolon\nSELECT 1; -- done\nSELECT 'a;b' AS x;\n/* the end; */\n"

    def test_from_a_file_and_from_standard_input_one_statement_at_a_time(self):
        file = self.stub / "question.sql"
        file.write_text(self.SEVERAL)
        for words, text in ((["--file", str(file)], None), ([], self.SEVERAL), (["-f", "-"], self.SEVERAL)):
            (self.stub / "asked").unlink(missing_ok=True)
            self.assertEqual(self.run_it(*words, text=text), (0, "n\n1\nn\n1\n", ""), words)
            self.assertEqual([q["sql"] for q in self.asked()],
                             ["-- it's a comment; with a semicolon\nSELECT 1", "SELECT 'a;b' AS x"])  # fmt: skip

    def test_the_runbooks_questions_are_three(self):
        runbook = (r.REPO_ROOT / "docs/runbooks/bootstrap-cyfronet.md").read_text()
        (block,) = [b for b in re.findall(r"^```sql\n(.*?)^```$", runbook, re.MULTILINE | re.DOTALL) if "-- Q1 " in b]
        self.assertEqual(self.run_it(text=block)[0], 0)
        self.assertEqual(len(self.asked()), 3)
        self.assertFalse([q for q in self.asked() if q["sql"].endswith(";")])

    def test_what_is_no_question_opens_nothing(self):
        for words, text, said in (
            ([], None, "no question"),
            ([], "-- only a comment\n;\n", "no question"),
            (["SELECT 1", "--file", "x"], None, "not both"),
            (["--file", str(self.stub / "missing.sql")], None, "--file"),
            (["--output-format", "xml", "SELECT 1"], None, "invalid choice"),
        ):
            code, out, err = self.run_it(*words, text=text)
            self.assertEqual((code, out), (2, ""), err)
            self.assertIn(said, err)
        self.assertFalse((self.stub / "calls").exists())


class Failures(Asking):
    MESSAGE = "TABLE_NOT_FOUND: line 1:15: Table 'lake.alice.nothing' does not exist (query q_wrong)"

    def test_a_failing_question_says_why_and_ends_the_forward(self):
        self.assertEqual(self.run_it("SELECT wrong"), (1, "", f"FAIL: {self.MESSAGE}\n"))
        self.assert_forward_closed()

    def test_after_a_failing_statement_no_other_is_asked(self):
        code, out, err = self.run_it("SELECT 1; SELECT wrong; SELECT 3")
        self.assertEqual((code, out), (1, "n\n1\n"))
        self.assertEqual(err, f"FAIL: statement 2 of 3: {self.MESSAGE}\n")
        self.assertEqual([q["sql"] for q in self.asked()], ["SELECT 1", "SELECT wrong"])

    def test_a_failure_after_rows_were_printed_is_still_a_failure(self):
        code, out, err = self.run_it("SELECT halfway")
        self.assertEqual(code, 1)
        self.assertEqual(out.splitlines()[:2], ["n,s", f"0,{'x' * 20}"])
        self.assertIn("TABLE_NOT_FOUND", err)
        self.assert_forward_closed()
        both = self.start("SELECT halfway", stderr=subprocess.STDOUT)
        self.assertTrue(both.communicate(timeout=120)[0].splitlines()[-1].startswith("FAIL: "))

    def test_kubectl_that_cannot_forward(self):
        code, out, err = self.run_it("SELECT 1", FORWARD="fails")
        self.assertEqual((code, out), (1, ""))
        self.assertIn('services "trino" not found', err)

    def test_a_forward_that_never_answers_is_given_up_and_ended(self):
        code, out, err = self.run_it("--wait", "1", "SELECT 1", FORWARD="silent")
        self.assertEqual((code, out), (1, ""))
        self.assertIn("did not answer within 1 s", err)
        self.assert_forward_closed()

    def test_a_forward_that_is_lost_while_rows_come(self):
        code, _, err = self.run_it("SELECT dies")
        self.assertEqual(code, 1)
        self.assertIn("FAIL: TrinoConnectionError", err)
        self.assertIn("lost connection to pod", err)


class Interrupted(Asking):
    def interrupted(self, send) -> int:
        """The exit code of a run that is stopped while its question runs; it is called off and the forward ended."""
        run = self.start("SELECT slow")
        deadline = time.monotonic() + 60
        while not (self.stub / "running").exists():
            self.assertLess(time.monotonic(), deadline, "the question never ran")
            self.assertIsNone(run.poll())
            time.sleep(0.05)
        send(run)
        _, err = run.communicate(timeout=60)
        self.assertNotIn("Traceback", err)
        self.assertTrue((self.stub / "cancelled").exists(), err)
        self.assert_forward_closed()
        return run.returncode

    def test_ctrl_c(self):
        # A terminal signals the whole group of the program in front.
        self.assertEqual(self.interrupted(lambda run: os.killpg(run.pid, signal.SIGINT)), 130)

    def test_a_signal_to_the_script_alone(self):
        self.assertEqual(self.interrupted(lambda run: run.send_signal(signal.SIGTERM)), 143)

    def test_the_group_is_ended_or_its_terminal_closed(self):
        for number in (signal.SIGTERM, signal.SIGHUP):
            for mark in ("running", "cancelled"):
                (self.stub / mark).unlink(missing_ok=True)
            self.assertEqual(self.interrupted(lambda run: os.killpg(run.pid, number)), 128 + number)

    def test_a_reader_that_has_enough(self):
        run = self.start("SELECT forever")  # as `| head -1`
        self.assertEqual(run.stdout.readline(), "n,s\n")
        run.stdout.close()
        self.assertEqual(run.wait(60), 128 + signal.SIGPIPE)
        self.assertEqual(run.stderr.read(), "")
        self.assertTrue((self.stub / "cancelled").exists())
        self.assert_forward_closed()


if __name__ == "__main__":
    unittest.main()
