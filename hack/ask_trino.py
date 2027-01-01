# /// script
# requires-python = ">=3.11,<3.15"  # 3.15: lz4, which trino needs, has no ready-built package for it
# dependencies = ["trino==0.341.0", "sqlparse==0.6.1"]
#
# [tool.uv]
# exclude-newer = "2027-01-01T00:00:00Z"
# ///
"""Asks the cluster's Trino with a client on this machine, through `kubectl port-forward`. Run it as hack/trino.sh.

Why from outside: `kubectl exec <Trino's pod> -- trino` starts a Java program in the server's own container, and its
heap comes on top of the server's. On 1 January 2027 Trino was killed for memory twice that way, beside large questions.

Why Trino's official Python client (https://github.com/trinodb/trino-python-client): it asks the least of a caller's
machine, which is uv; uv fetches Python and the packages above. The official CLI
(https://trino.io/docs/current/client/cli.html) needs Java and should be as new as the cluster's Trino. Plain HTTP
(https://trino.io/docs/current/develop/client-protocol.html, as in ingest/src/alice_ingest/views.py) would be a client
of our own, with its retries and its calling off.

sqlparse (https://github.com/andialbrecht/sqlparse) cuts a text at its ';': Trino takes one statement at a time.
"""

import argparse
import contextlib
import csv
import getpass
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from itertools import chain, islice

import requests
import trino
from sqlparse import lexer, split, tokens

# envs/prod/compute: the chart's names
NAMESPACE, SERVICE, PORT = "datalake-compute", "trino", 8080
FORMATS = ("csv", "tsv", "aligned", "json")
# `aligned` measures its columns on this many rows. Those after them are written as they come, not held back.
MEASURED = 1000
SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP, signal.SIGQUIT)
ADVICE = """\
One large question at a time, and a day or a range of job_id at a time. Nothing large from 02:00 to 03:30 UTC
(the nightly load and its check), nor on Sundays from 12:00 UTC until the maintenance has ended."""


class Stopped(BaseException):
    """A signal. Not an Exception: nothing on the way may take it for a fault and try again."""

    def __init__(self, number: int):
        super().__init__(number)
        self.number = number


def hold_signals() -> None:
    """From here on the ending is not interrupted. `uv run` may pass a signal on a second time."""
    for number in SIGNALS:
        signal.signal(number, signal.SIG_IGN)


def stopped(number, _frame) -> None:
    hold_signals()
    raise Stopped(number)


def statements(text: str) -> list[str]:
    """The statements of a text, each without its ';' and what follows it, which Trino refuses."""
    found = []
    for part in split(text):
        words = list(lexer.tokenize(part))
        while words and (words[-1][0] in tokens.Whitespace or words[-1][0] in tokens.Comment or words[-1][1] == ";"):
            words.pop()
        if words:
            found.append("".join(value for _, value in words))
    return found


def kubectl_said(log) -> str:
    """The last of what kubectl printed, without its line for each connection. pread: kubectl goes on writing at the
    offset that it shares with us."""
    end = os.fstat(log.fileno()).st_size
    text = os.pread(log.fileno(), 2000, max(0, end - 2000)).decode(errors="replace")
    return "\n".join(line for line in text.splitlines() if not line.startswith(("Forwarding from", "Handling connection")))


def waited_for(kubectl: subprocess.Popen, log, seconds: float, session: requests.Session) -> int:
    """The local port, once Trino answers through it."""
    deadline = time.monotonic() + seconds
    port = None
    while True:
        ended = kubectl.poll() is not None
        if port is None:
            first = os.pread(log.fileno(), 4096, 0).decode(errors="replace")
            if found := re.search(r"^Forwarding from 127\.0\.0\.1:(\d+) ->", first, re.MULTILINE):
                port = int(found[1])
        if ended:
            raise RuntimeError(f"kubectl port-forward ended: {kubectl_said(log)}")
        if port is not None:
            with contextlib.suppress(requests.RequestException, ValueError, KeyError):
                if session.get(f"http://127.0.0.1:{port}/v1/info", timeout=5).json()["starting"] is False:
                    return port
        if time.monotonic() > deadline:
            raise RuntimeError(f"Trino did not answer within {seconds:g} s through kubectl port-forward. {kubectl_said(log)}")
        time.sleep(0.2)


@contextlib.contextmanager
def forwarded(seconds: float, session: requests.Session):
    """A `kubectl port-forward` to Trino's service on a free local port that kubectl picks: gives the port and what
    kubectl said. It is gone afterwards, however this ends."""
    # A file, not a pipe: kubectl writes a line for each connection, and a pipe that nobody reads fills and stops it.
    with tempfile.TemporaryFile() as log:
        kubectl = None
        try:
            # A session of its own: Ctrl-C at a terminal would end kubectl at once, and the question that is running
            # could no longer be called off.
            kubectl = subprocess.Popen(
                ["kubectl", "-n", NAMESPACE, "port-forward", f"service/{SERVICE}", f":{PORT}"],
                stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True,
            )  # fmt: skip
            yield waited_for(kubectl, log, seconds, session), lambda: kubectl_said(log)
        finally:
            hold_signals()
            if kubectl:
                kubectl.terminate()
                try:
                    kubectl.wait(5)
                except subprocess.TimeoutExpired:
                    kubectl.kill()
                    kubectl.wait()


def shown(value, null: str = "") -> str:
    if value is None:
        return null
    return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)


def one_line(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r")


def write(cursor, form: str, out) -> None:
    """The answer, row by row: the client holds a page of it, not all."""
    names = [column[0] for column in cursor.description or []]
    rows = iter(cursor.fetchone, None)
    if form == "csv":
        table = csv.writer(out, lineterminator="\n")
        table.writerow(names)
        table.writerows([shown(value) for value in row] for row in rows)
    elif form == "tsv":
        for row in chain([names], rows):
            out.write("\t".join(one_line(shown(value)) for value in row) + "\n")
    elif form == "json":
        keys = [json.dumps(name, ensure_ascii=False) for name in names]  # by hand: two columns may have one name
        for row in rows:
            fields = (f"{key}:{json.dumps(value, ensure_ascii=False)}" for key, value in zip(keys, row))
            out.write("{" + ",".join(fields) + "}\n")
    else:
        # One column, as of EXPLAIN or SHOW CREATE TABLE, keeps its lines: there is nothing beside it to push.
        cell = str if len(names) == 1 else one_line

        def cells(row):
            return [cell(shown(value, "NULL")) for value in row]

        first = [cells(row) for row in islice(rows, MEASURED)]
        widths = [
            max(len(line) for text in (name, *(row[i] for row in first)) for line in text.split("\n"))
            for i, name in enumerate(names)
        ]

        def line(row):
            out.write(" | ".join(text.ljust(width) for text, width in zip(row, widths)).rstrip() + "\n")

        line(names)
        out.write("-+-".join("-" * width for width in widths) + "\n")
        for row in chain(first, map(cells, rows)):
            line(row)


def call_off(cursor) -> None:
    """Trino would go on with the question until it notices that nobody asks for its rows."""
    hold_signals()
    try:
        cursor.cancel()
    except Exception as error:  # what ends the run is said by the caller
        print(f"the question could not be called off, Trino gives it up by itself: {error}", file=sys.stderr)


def asked_for(argv: list[str]) -> tuple[argparse.Namespace, list[str]]:
    parser = argparse.ArgumentParser(
        prog="hack/trino.sh", allow_abbrev=False, formatter_class=argparse.RawDescriptionHelpFormatter,
        description="Asks the cluster's Trino from this machine, through kubectl port-forward (current context).",
        epilog=ADVICE,
    )  # fmt: skip
    parser.add_argument("question", nargs="?", help="SQL, several statements with ';' between; without it, standard input")
    parser.add_argument("-f", "--file", help="read the SQL from this file ('-': standard input)")
    parser.add_argument("--source", metavar="NAME", help="who asks, in Trino's list of queries (default: your user name)")
    parser.add_argument("--output-format", type=str.lower, choices=FORMATS, help="default: aligned on a terminal, else csv. "
                        "All but json begin with the names of the columns")  # fmt: skip
    parser.add_argument("--wait", type=float, default=30, metavar="SECONDS", help="for Trino to answer through the forward")
    args = parser.parse_args(argv)
    if args.question is not None and args.file is not None:
        parser.error("a question or --file, not both")
    text = args.question
    if args.file not in (None, "-"):
        try:
            with open(args.file, encoding="utf-8") as file:
                text = file.read()
        except (OSError, UnicodeError) as error:
            parser.error(f"--file: {error}")
    elif text is None:
        if args.file is None and sys.stdin.isatty():
            parser.error("no question: give it as an argument, with --file or on standard input")
        text = sys.stdin.read()
    asked = statements(text)
    if not asked:
        parser.error("no question")
    return args, asked


def ask(argv: list[str]) -> int:
    args, asked = asked_for(argv)
    form = args.output_format or ("aligned" if sys.stdout.isatty() else "csv")
    user = getpass.getuser()
    session = requests.Session()
    session.trust_env = False  # no proxy of the environment between this and 127.0.0.1
    with forwarded(args.wait, session) as (port, said):
        connection = trino.dbapi.connect(
            host="127.0.0.1", port=port, user=user, source=args.source or user, http_session=session,
            legacy_primitive_types=True,  # values as Trino writes them: nothing is turned into Python's types and back
            encoding=None,  # rows in the answers themselves: never as files on S3, which only the cluster reaches
        )  # fmt: skip
        for number, statement in enumerate(asked, 1):
            where = f"statement {number} of {len(asked)}: " if len(asked) > 1 else ""
            cursor = connection.cursor()
            try:
                if number > 1 and form == "aligned":
                    print()
                cursor.execute(statement)
                write(cursor, form, sys.stdout)
                sys.stdout.flush()
            except trino.exceptions.TrinoQueryError as error:
                sys.stdout.flush()  # the rows that came are before the message, also where both go to one file
                print(f"FAIL: {where}{error.error_name}: {error.message} (query {error.query_id})", file=sys.stderr)
                return 1
            except BrokenPipeError:  # `| head` has what it wants
                call_off(cursor)
                raise
            except Exception as error:
                call_off(cursor)
                sys.stdout.flush()
                print(f"FAIL: {where}{type(error).__name__}: {error}\n{said()}".rstrip(), file=sys.stderr)
                return 1
            except BaseException:
                call_off(cursor)
                raise
    return 0


def drop_output() -> None:
    """What is still buffered goes nowhere: nobody reads it, and writing it at the end would block or complain."""
    os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())


def main() -> int:
    for number in SIGNALS:
        if signal.getsignal(number) != signal.SIG_IGN:  # nohup's choice stays
            signal.signal(number, stopped)
    try:
        return ask(sys.argv[1:])
    except Stopped as stop:
        drop_output()
        return 128 + stop.number
    except BrokenPipeError:
        drop_output()
        return 128 + signal.SIGPIPE
    except Exception as error:
        print(f"FAIL: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
