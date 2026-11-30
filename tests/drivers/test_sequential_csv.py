import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
import requests
from urllib3.util.retry import Retry

from dlme_airflow.drivers import sequential_csv
from dlme_airflow.drivers.sequential_csv import SequentialCsvSource


def test_one():
    src = SequentialCsvSource(urlpath="tests/data/csv/example1.csv")
    df = src.read()
    assert len(df) == 4


def test_multi():
    files = [
        "tests/data/csv/example1.csv",
        "tests/data/csv/example2.csv",
        "tests/data/csv/example3.csv",
        "tests/data/csv/example4.csv",
        "tests/data/csv/example5.csv",
    ]
    src = SequentialCsvSource(urlpath=files)
    df = src.read()
    assert len(df) == 20


def test_tsv():
    src = SequentialCsvSource(urlpath="tests/data/csv/example1.tsv")
    df = src.read()
    assert len(df) == 4


@pytest.fixture
def flaky_server(monkeypatch):
    """A local web server that fails the first request for each page, then serves it."""
    monkeypatch.setattr(
        sequential_csv,
        "RETRY",
        Retry(
            total=3, backoff_factor=0, status_forcelist=[500], allowed_methods=["GET"]
        ),
    )
    requests_seen = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests_seen.append(self.path)
            if requests_seen.count(self.path) == 1:
                self.send_response(500)
                self.end_headers()
                return
            body = Path("tests/data/csv" + self.path).read_bytes()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}", requests_seen
    server.shutdown()


def test_retries_server_errors(flaky_server):
    base, requests_seen = flaky_server
    src = SequentialCsvSource(urlpath=[f"{base}/example1.csv", f"{base}/example1.tsv"])
    df = src.read()
    assert len(df) == 8
    assert requests_seen == [
        "/example1.csv",
        "/example1.csv",
        "/example1.tsv",
        "/example1.tsv",
    ]


def test_gives_up_after_retries(monkeypatch):
    monkeypatch.setattr(
        sequential_csv,
        "RETRY",
        Retry(
            total=1, backoff_factor=0, status_forcelist=[500], allowed_methods=["GET"]
        ),
    )

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(500)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        src = SequentialCsvSource(
            urlpath=f"http://127.0.0.1:{server.server_port}/example1.csv"
        )
        with pytest.raises(requests.RequestException):
            src.read()
    finally:
        server.shutdown()
