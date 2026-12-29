"""That a dataset can be traced: the manifest names the snapshot that is in the file, and the catalogue's log has
the run. DuckDB and the catalogue are faked, as in test_extract_training_data.py."""

from __future__ import annotations

import hashlib
import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import extract_training_data as etd

AT = datetime(2026, 12, 29, 2, 9, tzinfo=timezone.utc)


class Lake:
    """Answers as DuckDB does to COPY, writing what it was told to; its snapshot moves when `moves` says so."""

    def __init__(self, moves=()):
        self.snapshot, self.moves, self.copies = 1, list(moves), 0

    def execute(self, sql, *_):
        if sql.startswith("COPY"):
            self.copies += 1
            self.rows = 10 * self.snapshot
            Path(sql.split("TO '")[1].split("'")[0]).write_text(f"rows of snapshot {self.snapshot}")
            if self.moves and self.moves.pop(0):
                self.snapshot += 1  # a nightly commits while the table is read
        return self

    def fetchone(self):
        return (self.rows,)


class WhatTheManifestSays(unittest.TestCase):
    def extract(self, lake: Lake, folder: str):
        now = lambda *_: (lake.snapshot, AT)
        with (
            mock.patch.object(etd, "current_snapshot", now),
            mock.patch.object(etd, "resolve_source", lambda *a, **k: ("contract", "lake.contract.trace", None)),
            redirect_stdout(io.StringIO()),
        ):
            return etd.extract_table(lake, "trace", Path(folder), catalog_uri="u", warehouse="w", token="t")

    def test_of_a_quiet_lake(self):
        with tempfile.TemporaryDirectory() as folder:
            lake = Lake()
            result = self.extract(lake, folder)
            written = (Path(folder) / "trace.parquet").read_bytes()
            self.assertEqual((lake.copies, result.snapshot_id, result.committed_at), (1, 1, AT))
            self.assertEqual((result.size, result.sha256), (len(written), hashlib.sha256(written).hexdigest()))

    def test_a_commit_while_a_table_is_read(self):
        with tempfile.TemporaryDirectory() as folder:
            lake = Lake(moves=[True, False])
            result = self.extract(lake, folder)
            self.assertEqual((lake.copies, result.snapshot_id, result.row_count), (2, 2, 20))
            self.assertEqual((Path(folder) / "trace.parquet").read_text(), "rows of snapshot 2")

    def test_a_lake_that_never_rests(self):
        with tempfile.TemporaryDirectory() as folder, self.assertRaisesRegex(RuntimeError, "changed 3 times"):
            self.extract(Lake(moves=[True] * 9), folder)

    def test_it_is_all_in_the_manifest(self):
        result = etd.TableResult("trace", "lake.contract.trace", "contract", 7, 5, "trace.parquet", None, AT, 11, "ab")
        manifest = json.loads(json.dumps(etd.build_manifest([result], extracted_at=AT, catalog_uri="u", warehouse="w", run="r1")))
        self.assertEqual((manifest["run"], manifest["tool_sha256"]), ("r1", etd.TOOL_SHA256))
        table = manifest["tables"]["trace"]
        self.assertEqual(
            (table["snapshot_id"], table["snapshot_committed_at"], table["bytes"], table["sha256"]), (5, "2026-12-29T02:09:00Z", 11, "ab")
        )


class WhatTheCatalogueHears(unittest.TestCase):
    def test_every_request_names_the_run_and_the_program(self):
        asked = []

        def urlopen(request, timeout):
            asked.append(request)
            body = {"overrides": {"prefix": "p"}} if "/v1/config" in request.full_url else {
                "metadata": {"current-snapshot-id": 5, "snapshots": [
                    {"snapshot-id": 4, "timestamp-ms": 0}, {"snapshot-id": 5, "timestamp-ms": int(AT.timestamp() * 1000)}]}}
            return io.BytesIO(json.dumps(body).encode())

        with mock.patch.object(etd.urllib.request, "urlopen", urlopen):
            self.assertEqual(etd.current_snapshot("http://c/catalog", "default", "t", "trace"), (5, AT))
        self.assertTrue(asked[-1].full_url.endswith("/v1/p/namespaces/alice/tables/trace"))
        for request in asked:
            self.assertEqual(request.get_header("User-agent"), f"alice-extract/{etd.TOOL_SHA256[:8]} (run={etd.RUN})")

    def test_a_table_without_a_snapshot(self):
        with mock.patch.object(etd, "_rest_get_json", lambda url, token: {"overrides": {"prefix": "p"}, "metadata": {}}):
            with self.assertRaisesRegex(RuntimeError, "no snapshots"):
                etd.current_snapshot("http://c", "default", "t", "trace")


if __name__ == "__main__":
    unittest.main()
