"""An S3 key in a mounted Secret, and programs that use it without ever showing it.
Goes into the pod together with lake_warehouse.py or db_backups.py."""

from __future__ import annotations

import contextlib
import io
import json
import sys
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable


class Failure(Exception):
    """An expected failure: printed as one line, without a traceback."""


@dataclass(frozen=True)
class Keys:
    access_key_id: str
    # repr=False: a key must not reach a log through a printed object.
    secret_access_key: str = field(repr=False)

    @classmethod
    def read(cls, directory: str) -> "Keys":
        values = []
        for name in ("access-key-id", "secret-access-key"):
            path = Path(directory) / name
            try:
                value = path.read_text()
            except OSError as exc:
                raise Failure(f"cannot read {path}: {exc.strerror}") from None
            if not value.strip():
                raise Failure(f"{name} is empty")
            if value != value.strip():
                # Not repaired here: Trino and Barman get the same Secret as it is.
                raise Failure(f"{name} has a space or newline around it; store it again with hack/s3-key.sh")
            values.append(value)
        return cls(*values)

    def hide(self, text: str) -> str:
        for value in (self.secret_access_key, self.access_key_id):
            for form in (value, json.dumps(value)[1:-1], urllib.parse.quote(value, safe=""), urllib.parse.quote(value)):
                text = text.replace(form, "<hidden>")
        return text

    def guard(self, program: Callable[[], None], title: str) -> int:
        """Run it with everything it prints filtered, what libraries print or log
        included; return the exit code. An error is one line, without a traceback:
        that would show values the filter does not know."""
        out, err = HidingStream(sys.stdout, self.hide), HidingStream(sys.stderr, self.hide)
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                program()
                print(f"{title}: OK")
                code = 0
            except Failure as exc:
                print(f"FAIL: {exc}", file=sys.stderr)
                code = 1
            except Exception as exc:  # noqa: BLE001
                print(f"FAIL: {type(exc).__name__}: {exc}", file=sys.stderr)
                code = 1
        out.finish()
        err.finish()
        return code


class HidingStream(io.TextIOBase):
    """Stands in for stdout and stderr: hides the keys, a whole line at a time so
    that a key cannot slip through in two halves."""

    def __init__(self, stream, hide: Callable[[str], str]):
        self.stream, self.hide, self.pending = stream, hide, ""

    def writable(self) -> bool:
        return True

    def write(self, text: str) -> int:
        *lines, self.pending = (self.pending + text).split("\n")
        for line in lines:
            self.stream.write(self.hide(line) + "\n")
        self.stream.flush()
        return len(text)

    def finish(self) -> None:
        self.stream.write(self.hide(self.pending))
        self.stream.flush()
        self.pending = ""
