"""Offline simulated central collector.

Accepts strictly ordered batches per machine.  Its contract:

* A machine's batches start at seq 1 and the center accepts only the next
  expected seq; anything else is rejected with ``409`` and the expected seq.
* Re-sending an already-accepted batch is idempotent: ``200`` with
  ``status="duplicate"`` and the unchanged expected seq.  Exactly-once is
  therefore the center's guarantee, not just the gateway's.
* Admin endpoints let you pause ingestion entirely, or persistently reject a
  named machine, so failure modes can be exercised without touching the
  gateway.

State is kept in SQLite so the simulator itself can be restarted without
forgetting the ledger.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from common.protocol import ProtocolError, center_reply, parse_batch

log = logging.getLogger("center")

SCHEMA = """
CREATE TABLE IF NOT EXISTS accepted (
    machine_id  TEXT    NOT NULL,
    seq         INTEGER NOT NULL,
    received_at REAL    NOT NULL,
    body_size   INTEGER NOT NULL,
    PRIMARY KEY (machine_id, seq)
);
CREATE TABLE IF NOT EXISTS settings (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


class Center:
    def __init__(self, data_dir: str, capacity_bytes: int | None = None):
        self.data_dir = os.path.abspath(data_dir)
        self.capacity_bytes = capacity_bytes
        os.makedirs(self.data_dir, exist_ok=True)
        self.db_path = os.path.join(self.data_dir, "center.db")
        self._local = threading.local()
        self._lock = threading.Lock()
        self._paused = False
        self._rejected: set[str] = set()

    def _conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self.db_path, timeout=60, isolation_level=None)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("PRAGMA busy_timeout=60000")
            self._local.conn = conn
            with self._lock:
                conn.executescript(SCHEMA)
        return conn

    # -- admin state --------------------------------------------------------
    @property
    def paused(self) -> bool:
        return self._paused

    def set_paused(self, paused: bool) -> None:
        self._paused = paused

    def reject_machine(self, machine_id: str, reject: bool) -> None:
        with self._lock:
            if reject:
                self._rejected.add(machine_id)
            else:
                self._rejected.discard(machine_id)

    def rejected_machines(self) -> list[str]:
        with self._lock:
            return sorted(self._rejected)

    # -- ledger -------------------------------------------------------------
    def expected_seq(self, machine_id: str) -> int:
        conn = self._conn()
        row = conn.execute(
            "SELECT COALESCE(MAX(seq), 0) + 1 AS n FROM accepted WHERE machine_id=?",
            (machine_id,),
        ).fetchone()
        return int(row["n"])

    def accept(self, machine_id: str, seq: int, size: int) -> str:
        """Record a batch; returns ``"accepted"`` or raises ValueError.

        The caller has already checked pause/reject/order under its lock.
        """
        conn = self._conn()
        with self._lock:
            expected = self.expected_seq(machine_id)
            if seq < expected:
                return "duplicate"
            if seq > expected:
                raise _OutOfOrder(expected)
            if self.capacity_bytes is not None:
                row = conn.execute(
                    "SELECT COUNT(*) AS n FROM accepted"
                ).fetchone()
                if int(row["n"]) + 1 > self.capacity_bytes:
                    raise _Full()
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    "INSERT INTO accepted(machine_id, seq, received_at, body_size) "
                    "VALUES(?,?,?,?)",
                    (machine_id, seq, time.time(), size),
                )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        return "accepted"

    def has(self, machine_id: str, seq: int) -> bool:
        conn = self._conn()
        row = conn.execute(
            "SELECT 1 FROM accepted WHERE machine_id=? AND seq=?",
            (machine_id, seq),
        ).fetchone()
        return row is not None

    def summary(self) -> dict:
        conn = self._conn()
        machines = {}
        for r in conn.execute(
            "SELECT machine_id, COUNT(*) AS n, COALESCE(MAX(seq),0) AS max_seq "
            "FROM accepted GROUP BY machine_id ORDER BY machine_id"
        ).fetchall():
            machines[r["machine_id"]] = {
                "accepted_batches": r["n"],
                "max_seq": r["max_seq"],
                "expected_seq": r["max_seq"] + 1,
            }
        return {
            "paused": self._paused,
            "rejected_machines": self.rejected_machines(),
            "machines": machines,
        }

    def ledger(self, machine_id: str) -> list[dict]:
        conn = self._conn()
        rows = conn.execute(
            "SELECT seq, received_at, body_size FROM accepted "
            "WHERE machine_id=? ORDER BY seq",
            (machine_id,),
        ).fetchall()
        return [dict(r) for r in rows]


class _OutOfOrder(Exception):
    def __init__(self, expected: int):
        super().__init__(f"expected seq {expected}")
        self.expected = expected


class _Full(Exception):
    pass


def make_handler(center: Center):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "wind-center-sim/1.0"

        def log_message(self, fmt, *args):
            log.debug("%s - %s", self.address_string(), fmt % args)

        def _send_json(self, code: int, body: dict, close: bool = True) -> None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            if close:
                self.send_header("Connection", "close")
                self.close_connection = True
            self.end_headers()
            self.wfile.write(data)

        def _read_json(self) -> object:
            length = self.headers.get("Content-Length")
            if length is None:
                return {}
            raw = self.rfile.read(int(length))
            if not raw:
                return {}
            return json.loads(raw)

        def do_GET(self):  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/healthz":
                self._send_json(200, {"status": "ok", "paused": center.paused})
            elif path == "/admin/state":
                self._send_json(200, center.summary())
            elif path.startswith("/ledger/"):
                machine_id = path[len("/ledger/"):]
                self._send_json(
                    200,
                    {
                        "machine_id": machine_id,
                        "batches": center.ledger(machine_id),
                    },
                )
            else:
                self._send_json(404, {"error": "not found"})

        def do_POST(self):  # noqa: N802
            path = self.path.split("?", 1)[0]
            try:
                body = self._read_json()
            except ValueError:
                self._send_json(400, {"error": "body is not valid JSON"})
                return
            if path == "/ingest":
                self._ingest(body)
            elif path == "/admin/pause":
                paused = bool((body or {}).get("paused", True))
                center.set_paused(paused)
                self._send_json(200, {"paused": center.paused})
            elif path == "/admin/reject":
                payload = body or {}
                machine_id = payload.get("machine_id")
                if not isinstance(machine_id, str) or not machine_id:
                    self._send_json(400, {"error": "machine_id is required"})
                    return
                reject = bool(payload.get("reject", True))
                center.reject_machine(machine_id, reject)
                self._send_json(
                    200,
                    {
                        "machine_id": machine_id,
                        "rejected": reject,
                        "rejected_machines": center.rejected_machines(),
                    },
                )
            else:
                self._send_json(404, {"error": "not found"})

        def _ingest(self, body):
            try:
                machine_id, seq, _samples = parse_batch(body)
            except ProtocolError as exc:
                self._send_json(400, {"error": str(exc)})
                return

            if center.paused:
                self._send_json(
                    503,
                    center_reply(
                        machine_id,
                        center.expected_seq(machine_id),
                        error="center is paused",
                        reason="paused",
                    ),
                )
                return
            if machine_id in center.rejected_machines():
                self._send_json(
                    422,
                    center_reply(
                        machine_id,
                        center.expected_seq(machine_id),
                        error="machine is being rejected by the center",
                        reason="machine_rejected",
                    ),
                )
                return
            try:
                status = center.accept(machine_id, seq, len(json.dumps(body)))
            except _OutOfOrder as exc:
                self._send_json(
                    409,
                    center_reply(
                        machine_id,
                        exc.expected,
                        error=f"out of order: expected seq {exc.expected}",
                        reason="out_of_order",
                    ),
                )
                return
            except _Full:
                self._send_json(
                    507,
                    center_reply(
                        machine_id,
                        center.expected_seq(machine_id),
                        error="center storage full",
                        reason="center_full",
                    ),
                )
                return
            self._send_json(
                200,
                center_reply(
                    machine_id,
                    center.expected_seq(machine_id),
                    status=status,
                ),
            )

    return Handler


def main() -> int:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )
    data_dir = os.environ.get("CENTER_DATA_DIR", "/data")
    host = os.environ.get("CENTER_HOST", "0.0.0.0")
    port = int(os.environ.get("CENTER_PORT", "8090"))
    cap = os.environ.get("CENTER_CAPACITY_BATCHES")
    center = Center(data_dir, int(cap) if cap else None)
    server = ThreadingHTTPServer((host, port), make_handler(center))
    server.daemon_threads = True
    stop = threading.Event()

    def _handle(signum, _frame):
        log.info("received signal %s, shutting down", signum)
        stop.set()

    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)
    threading.Thread(target=server.serve_forever, name="http", daemon=True).start()
    log.info("center simulator listening on %s:%d, data=%s", host, port, data_dir)
    stop.wait()
    server.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
