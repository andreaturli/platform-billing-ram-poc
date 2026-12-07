"""HTTP test double for usage-api `POST /api/v1/usage` and its client.

Duplicate-id semantics are configurable because that is exactly where late
corrections live or die:

- ``first_write_wins``: what billing-on-arrival effectively does (POC
  ``pricing.price_pending`` only prices ids not yet in the ledger). A re-post
  with the same id and a different count is acknowledged but ignored.
- ``overwrite``: last write wins (ES ``_id`` index semantics, before billing).
- ``reject``: 409 on any re-post of an existing id.
"""

from __future__ import annotations

import http.client
import json
import threading
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

DUP_MODES = ("first_write_wins", "overwrite", "reject")
MAX_BODY_BYTES = 64 * 1024
EPS = 1e-9


class UsageApiDouble:
    def __init__(self, dup_mode: str = "first_write_wins") -> None:
        if dup_mode not in DUP_MODES:
            raise ValueError(f"dup_mode must be one of {DUP_MODES}")
        self.dup_mode = dup_mode
        self.down = False
        self._lock = threading.Lock()
        self._store: dict[str, dict[str, Any]] = {}
        self.stats: Counter[str] = Counter()
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    # -- lifecycle -----------------------------------------------------------
    def start(self) -> str:
        double = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def _reply(self, status: int, body: Any) -> None:
                raw = json.dumps(body, default=str).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:  # noqa: N802
                if self.path == "/api/v1/usage":
                    self._reply(200, double.records())
                elif self.path == "/stats":
                    self._reply(200, dict(double.stats))
                else:
                    self._reply(404, {"error": "not found"})

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length") or 0)
                if length <= 0 or length > MAX_BODY_BYTES:
                    self._reply(400, {"error": "bad length"})
                    return
                raw = self.rfile.read(length)
                if self.path != "/api/v1/usage":
                    self._reply(404, {"error": "not found"})
                    return
                try:
                    record = json.loads(raw)
                except json.JSONDecodeError:
                    self._reply(400, {"error": "invalid json"})
                    return
                status, body = double.ingest(record)
                self._reply(status, body)

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None

    def reset(self, dup_mode: str | None = None) -> None:
        with self._lock:
            self._store.clear()
            self.stats.clear()
            self.down = False
            if dup_mode is not None:
                self.dup_mode = dup_mode

    # -- semantics -----------------------------------------------------------
    def ingest(self, record: Any) -> tuple[int, dict[str, Any]]:
        if self.down:
            self.stats["unavailable"] += 1
            return 503, {"error": "unavailable"}
        if (
            not isinstance(record, dict)
            or not isinstance(record.get("id"), str)
            or not isinstance(record.get("usage_count"), (int, float))
        ):
            self.stats["invalid"] += 1
            return 400, {"error": "id and usage_count required"}
        rid = record["id"]
        with self._lock:
            existing = self._store.get(rid)
            if existing is None:
                self._store[rid] = record
                self.stats["created"] += 1
                return 201, {"result": "created"}
            stored = float(existing["usage_count"])
            if abs(stored - float(record["usage_count"])) <= EPS:
                self.stats["duplicate"] += 1
                return 200, {"result": "duplicate", "stored_count": stored}
            if self.dup_mode == "overwrite":
                self._store[rid] = record
                self.stats["overwritten"] += 1
                return 200, {"result": "overwritten", "stored_count": stored}
            if self.dup_mode == "reject":
                self.stats["conflict"] += 1
                return 409, {"result": "conflict", "stored_count": stored}
            self.stats["ignored_correction"] += 1
            return 200, {"result": "ignored_correction", "stored_count": stored}

    def records(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in self._store.values()]


class UsageApiUnavailable(Exception):
    pass


class HttpUsageSink:
    """Minimal keep-alive client for the double (production: mTLS to usage-api)."""

    def __init__(self, base_url: str, timeout: float = 5.0) -> None:
        if not base_url.startswith("http://"):
            raise ValueError("double only speaks plain http on localhost")
        hostport = base_url[len("http://") :].rstrip("/")
        host, _, port = hostport.partition(":")
        self._host = host
        self._port = int(port) if port else 80
        self._timeout = timeout
        self._conn: http.client.HTTPConnection | None = None

    def _connection(self) -> http.client.HTTPConnection:
        if self._conn is None:
            self._conn = http.client.HTTPConnection(self._host, self._port, timeout=self._timeout)
        return self._conn

    def post(self, record: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        body = json.dumps(record, default=str).encode()
        for attempt in (1, 2):
            conn = self._connection()
            try:
                conn.request(
                    "POST",
                    "/api/v1/usage",
                    body=body,
                    headers={"Content-Type": "application/json"},
                )
                resp = conn.getresponse()
                payload = json.loads(resp.read() or b"{}")
                return resp.status, payload
            except (http.client.HTTPException, OSError) as exc:
                self.close()
                if attempt == 2:
                    raise UsageApiUnavailable(str(exc)) from exc
        raise AssertionError("unreachable")

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None
