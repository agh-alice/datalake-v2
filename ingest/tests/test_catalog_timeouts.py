"""Requests to the catalogue give up. One that takes a request and says nothing
held a step until its deadline: pyiceberg sends without a timeout."""

from __future__ import annotations

import http.server
import threading

import pytest
import requests

from alice_ingest import pipeline, retention


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.server.answers_config and self.path.startswith("/catalog/v1/config"):
            body = b'{"defaults": {}, "overrides": {}}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.server.release.wait(60)

    do_HEAD = do_POST = do_GET

    def log_message(self, *args):
        pass


@pytest.fixture
def silent():
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads, server.answers_config, server.release = True, False, threading.Event()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.release.set()
    server.shutdown()
    server.server_close()


def settings(server) -> dict[str, str]:
    return {
        "S3_ENDPOINT": "http://unused",
        "S3_ACCESS_KEY": "unused",
        "S3_SECRET_KEY": "unused",
        "LAKEKEEPER_URI": f"http://127.0.0.1:{server.server_port}",
        "LAKEKEEPER_WAREHOUSE": "default",
    }


def ours(env):
    return retention.load_iceberg_catalog(env)


def dlts(env):
    """As dlt's load job makes its own, from the same properties."""
    from dlt.common.libs.pyiceberg import get_catalog

    return get_catalog("default", iceberg_catalog_type="rest", iceberg_catalog_config=pipeline.iceberg_catalog_properties(env))


def gives_up(call) -> None:
    ended: list = []

    def run():
        try:
            call()
        except Exception as error:
            ended.append(error)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(10)
    assert ended, "still waiting after 10 seconds: sent without a timeout"
    assert isinstance(ended[0], requests.exceptions.ReadTimeout), ended[0]


@pytest.fixture(autouse=True)
def short(monkeypatch):
    monkeypatch.setattr(pipeline, "CATALOG_TIMEOUT", (1, 1), raising=False)


@pytest.mark.parametrize("make", [ours, dlts])
def test_the_first_request(silent, make):
    gives_up(lambda: make(settings(silent)))


@pytest.mark.parametrize("make", [ours, dlts])
def test_a_later_request(silent, make):
    silent.answers_config = True
    catalog = make(settings(silent))
    gives_up(lambda: catalog.load_table("alice.job_info"))


def test_the_timeouts_of_production(monkeypatch):
    monkeypatch.undo()
    assert pipeline.CATALOG_TIMEOUT == (10, 60)
