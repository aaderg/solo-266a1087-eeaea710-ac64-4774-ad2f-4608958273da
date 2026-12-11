"""Wind-farm edge gateway.

Accepts batches from turbines over HTTP, durably stores them on local disk,
and *only then* acknowledges the upload.  A background forwarder pushes each
machine's batches to the central collector strictly in seq order.  Once the
center has confirmed a batch, its disk space is reclaimed.

Durability / exactly-once guarantees
------------------------------------
* Every accepted batch is fsync'ed to a per-batch file and its metadata row
  is committed to SQLite (WAL, synchronous=FULL) before the HTTP 202 goes
  out.  A hard kill after the ack can never lose that batch.
* Forwarding state lives in the SQLite row.  A batch is marked "pending"
  (durably) before its request leaves, so after a crash every in-flight
  batch is retried.  Re-sending is safe: the center deduplicates on
  ``(machine_id, seq)`` and answers with its expected next seq.
* Only one batch per machine is in flight, and always the lowest
  unacknowledged seq.  The next batch is sent only after the previous one is
  acknowledged, so the center sees a contiguous, in-order stream.
* The cache's unacknowledged portion never exceeds ``CACHE_LIMIT_BYTES``
  (minus a reserved slice for SQLite metadata).  When it is full, new
  batches get 507 with a machine-readable reason; confirmed data is deleted
  immediately so it never occupies space.
* Forwarding is per machine with independent exponential backoff, so a
  machine the center rejects cannot stall any other machine, and a paused or
  restarted center is picked up again without a gateway restart.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from common.protocol import ProtocolError, parse_batch

log = logging.getLogger("gateway")

STATUS_NEW = "new"          # stored, never sent
STATUS_PENDING = "pending"  # sent at least once, awaiting confirmation
STATUS_ACKED = "acked"      # confirmed by the center, may be deleted

# Below this the SQLite ledger + WAL alone would exceed the cap, so the
# limit would be meaningless.  The gateway refuses to start instead of
# silently accepting nothing.
MIN_CACHE_LIMIT_BYTES = 1024 * 1024

SCHEMA = """
CREATE TABLE IF NOT EXISTS batches (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    machine_id      TEXT    NOT NULL,
    seq             INTEGER NOT NULL,
    payload_path    TEXT    NOT NULL,
    payload_size    INTEGER NOT NULL,
    received_at     REAL    NOT NULL,
    status          TEXT    NOT NULL,
    upload_attempts INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT,
    acked_at        REAL,
    UNIQUE(machine_id, seq)
);
CREATE INDEX IF NOT EXISTS batches_machine_seq ON batches(machine_id, seq);
CREATE INDEX IF NOT EXISTS batches_status ON batches(status);

CREATE TABLE IF NOT EXISTS machines (
    machine_id        TEXT PRIMARY KEY,
    contiguous_acked  INTEGER NOT NULL DEFAULT 0,
    next_expected_msg INTEGER,
    forward_disabled  INTEGER NOT NULL DEFAULT 0,
    last_error        TEXT,
    updated_at        REAL
);
"""


class CacheFull(Exception):
    """Raised when storing a new batch would exceed the configured limit.

    ``reason`` distinguishes the global hard cap (``cache_full``) from a
    single machine hitting its fair-share quota
    (``machine_quota_exceeded``); both are reported as HTTP 507 with a
    human-readable explanation.
    """

    def __init__(
        self,
        reason: str,
        used_bytes: int,
        capacity_bytes: int,
        limit_bytes: int,
        machine_used_bytes: int,
        machine_quota_bytes: int,
    ):
        super().__init__(reason)
        self.reason = reason
        self.used_bytes = used_bytes
        self.capacity_bytes = capacity_bytes
        self.limit_bytes = limit_bytes
        self.machine_used_bytes = machine_used_bytes
        self.machine_quota_bytes = machine_quota_bytes

    def describe(self) -> str:
        if self.reason == "machine_quota_exceeded":
            return (
                "this machine's unconfirmed batches fill its fair share of "
                "the local cache"
            )
        return "local batch cache is full"


class Store:
    """Durable batch ledger on local disk.

    A single connection guarded by a re-entrant lock serves every thread.
    SQLite itself handles concurrency, but serialising access here keeps
    capacity checks atomic with respect to inserts and makes the ingestion
    path easy to reason about: check capacity, write payload, fsync, commit,
    then ack the client.
    """

    def __init__(self, data_dir: str, limit_bytes: int,
                 machine_share: float = 0.5):
        self.data_dir = os.path.abspath(data_dir)
        self.payload_dir = os.path.join(self.data_dir, "payloads")
        self.limit_bytes = int(limit_bytes)
        self.machine_share = float(machine_share)
        self.db_path = os.path.join(self.data_dir, "gateway.db")
        self._lock = threading.RLock()

        if self.limit_bytes < MIN_CACHE_LIMIT_BYTES:
            raise ValueError(
                f"CACHE_LIMIT_BYTES must be at least {MIN_CACHE_LIMIT_BYTES} "
                "(the SQLite ledger and WAL need a few tens of KiB)"
            )
        os.makedirs(self.payload_dir, exist_ok=True)

        conn = sqlite3.connect(
            self.db_path, timeout=60, isolation_level=None, check_same_thread=False
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA busy_timeout=60000")
        # Keep the WAL bounded (16 pages, 64 KiB at the default page size) so
        # the cache limit stays meaningful when batches are acknowledged
        # continuously for hours; the reserve below covers that growth.
        conn.execute("PRAGMA wal_autocheckpoint=16")
        conn.executescript(SCHEMA)
        self._conn = conn

    # -- capacity -----------------------------------------------------------
    def capacity(self) -> int:
        """How many bytes of unacknowledged payloads we may hold.

        ``limit_bytes`` is a hard cap for the whole cache directory: payload
        files, the SQLite database and its WAL.  The database footprint is
        capped by an automatic WAL checkpoint and, on top of that, measured
        on every admission — so the reservation below plus a measured
        footprint keeps the directory under ``limit_bytes`` with room for the
        one payload currently being written.
        """
        return max(0, self.limit_bytes - self._reserve() - self._sqlite_footprint())

    def _reserve(self) -> int:
        """Headroom for the WAL segment plus in-flight write slack."""
        return max(4 * 1024, min(256 * 1024, self.limit_bytes // 16))

    def _sqlite_footprint(self) -> int:
        total = 0
        for suffix in ("", "-wal", "-shm"):
            try:
                total += os.path.getsize(self.db_path + suffix)
            except OSError:
                pass
        return total

    def _payload_footprint(self) -> int:
        total = 0
        with os.scandir(self.payload_dir) as entries:
            for entry in entries:
                try:
                    if entry.is_file(follow_symlinks=False):
                        total += entry.stat(follow_symlinks=False).st_size
                except OSError:
                    pass
        return total

    def used_bytes(self) -> int:
        """Bytes occupied by unacknowledged payloads (from the ledger).

        Orphan/temporary files are not included: ``sweep`` removes orphans
        at startup, and a payload being written right now is accounted for
        explicitly by the size check in :meth:`put`.
        """
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(SUM(payload_size),0) AS n FROM batches "
                "WHERE status != ?",
                (STATUS_ACKED,),
            ).fetchone()
        return int(row["n"])

    def _machine_used(self, machine_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(SUM(payload_size),0) AS n FROM batches "
                "WHERE machine_id=? AND status!=?",
                (machine_id, STATUS_ACKED),
            ).fetchone()
        return int(row["n"])

    def machine_quota(self) -> int:
        """Per-machine fair share of the cache.

        Without a per-machine cap, a single machine whose center-side
        rejection means it can never drain would eventually fill the whole
        cache and cause *every other* machine to receive 507 — even though
        it is only one turbine misbehaving.  Capping each machine at a share
        of the capacity (``CACHE_MACHINE_SHARE``, default half) leaves room
        for the others.  Confirmed data frees space immediately, so this
        only ever bites when a machine genuinely has a large unconfirmed
        backlog.
        """
        share = min(max(self.machine_share, 0.05), 1.0)
        return max(1, int(self.capacity() * share))

    # -- ingestion ----------------------------------------------------------
    def put(self, machine_id: str, seq: int, samples: list) -> tuple[bool, dict]:
        """Store a batch if it is new.

        Returns ``(created, info)``.  ``created`` is False when this
        ``(machine_id, seq)`` is already known — that is how retransmissions
        stay idempotent.  Raises :class:`CacheFull` when a *new* batch cannot
        fit in the unacknowledged budget.
        """
        body = json.dumps(
            {"machine_id": machine_id, "seq": seq, "samples": samples},
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")
        size = len(body)

        with self._lock:
            row = self._conn.execute(
                "SELECT status FROM batches WHERE machine_id=? AND seq=?",
                (machine_id, seq),
            ).fetchone()
            if row is not None:
                return False, {"stored_before": True, "status": row["status"]}

            capacity = self.capacity()
            used = self.used_bytes()
            machine_used = self._machine_used(machine_id)
            quota = self.machine_quota()
            if machine_used + size > quota:
                raise CacheFull(
                    "machine_quota_exceeded", used, capacity,
                    self.limit_bytes, machine_used, quota,
                )
            if used + size > capacity:
                raise CacheFull(
                    "cache_full", used, capacity,
                    self.limit_bytes, machine_used, quota,
                )
            # Payload first: write to a temp name, fsync, atomically rename,
            # fsync the directory.  Then commit the row.  A crash can leave
            # an orphan file (swept at startup) but never a row that points
            # at a missing or torn payload.
            tmp_name = os.path.join(
                self.payload_dir, f".{machine_id}-{seq}-{uuid.uuid4().hex}.tmp"
            )
            final_name = os.path.join(self.payload_dir, f"{machine_id}-{seq}.batch")
            fd = os.open(tmp_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                with os.fdopen(fd, "wb") as fh:
                    fh.write(body)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp_name, final_name)
                _fsync_dir(self.payload_dir)
            except BaseException:
                _safe_unlink(tmp_name)
                raise

            try:
                with self._txn():
                    self._conn.execute(
                        "INSERT INTO batches(machine_id, seq, payload_path, "
                        "payload_size, received_at, status) VALUES(?,?,?,?,?,?)",
                        (machine_id, seq, final_name, size, time.time(), STATUS_NEW),
                    )
                    self._conn.execute(
                        "INSERT OR IGNORE INTO machines(machine_id, updated_at) "
                        "VALUES(?, ?)",
                        (machine_id, time.time()),
                    )
            except sqlite3.IntegrityError:
                _safe_unlink(final_name)  # a concurrent duplicate won the race
                return False, {"stored_before": True, "status": STATUS_NEW}
            except BaseException:
                _safe_unlink(final_name)
                raise
            return True, {"stored_before": False}

    # -- queries ------------------------------------------------------------
    def next_to_send(self, machine_id: str):
        """Lowest unacknowledged batch for a machine, or None.

        Sending the lowest one (not merely "the pending one") is what
        prevents a gap from wedging the machine forever: if an earlier seq
        was rejected and a later one had been marked pending, the earlier
        one still goes first.
        """
        with self._lock:
            return self._conn.execute(
                "SELECT * FROM batches WHERE machine_id=? AND status!=? "
                "ORDER BY seq LIMIT 1",
                (machine_id, STATUS_ACKED),
            ).fetchone()

    def pending_count(self, machine_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM batches WHERE machine_id=? AND status!=?",
                (machine_id, STATUS_ACKED),
            ).fetchone()
        return int(row["n"])

    def read_payload(self, batch_id: int) -> tuple[bytes, str, int]:
        with self._lock:
            row = self._conn.execute(
                "SELECT payload_path, machine_id, seq FROM batches WHERE id=?",
                (batch_id,),
            ).fetchone()
        if row is None:
            raise KeyError(batch_id)
        with open(row["payload_path"], "rb") as fh:
            return fh.read(), row["machine_id"], int(row["seq"])

    def machine_ids(self) -> list[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT DISTINCT machine_id FROM batches WHERE status!=? "
                "ORDER BY machine_id",
                (STATUS_ACKED,),
            ).fetchall()
        return [r["machine_id"] for r in rows]

    def machine_state(self, machine_id: str) -> dict:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM machines WHERE machine_id=?", (machine_id,)
            ).fetchone()
        if row is None:
            return {
                "machine_id": machine_id,
                "contiguous_acked": 0,
                "next_expected_msg": None,
                "forward_disabled": 0,
                "last_error": None,
            }
        return dict(row)

    # -- state transitions --------------------------------------------------
    def mark_pending(self, batch_id: int) -> None:
        """Durably record "about to send" before the request leaves."""
        with self._lock, self._txn():
            self._conn.execute(
                "UPDATE batches SET status=?, upload_attempts=upload_attempts+1 "
                "WHERE id=? AND status!=?",
                (STATUS_PENDING, batch_id, STATUS_ACKED),
            )

    def mark_ack(self, batch_id: int, machine_id: str, expected_seq: int) -> None:
        """Confirm a batch, advance the machine, and free its disk space.

        The row is flipped to acked in a transaction, then the payload is
        unlinked.  A crash between the two leaves an orphan file that
        ``sweep`` removes at startup; the center already has the data, so
        no information is lost.
        """
        with self._lock:
            with self._txn():
                self._conn.execute(
                    "UPDATE batches SET status=?, last_error=NULL, acked_at=?, "
                    "upload_attempts=upload_attempts+1 WHERE id=?",
                    (STATUS_ACKED, time.time(), batch_id),
                )
                self._conn.execute(
                    "INSERT INTO machines(machine_id, contiguous_acked, "
                    "next_expected_msg, forward_disabled, last_error, updated_at) "
                    "VALUES(?,?,?,0,NULL,?) "
                    "ON CONFLICT(machine_id) DO UPDATE SET "
                    "contiguous_acked=MAX(contiguous_acked, excluded.contiguous_acked), "
                    "next_expected_msg=excluded.next_expected_msg, "
                    "forward_disabled=0, last_error=NULL, "
                    "updated_at=excluded.updated_at",
                    (machine_id, expected_seq - 1, expected_seq, time.time()),
                )
                row = self._conn.execute(
                    "SELECT payload_path FROM batches WHERE id=?", (batch_id,)
                ).fetchone()
            if row is not None:
                _safe_unlink(row["payload_path"])

    def mark_failure(self, batch_id: int, machine_id: str, error: str,
                     disable: bool = False) -> None:
        with self._lock, self._txn():
            self._conn.execute(
                "UPDATE batches SET status=?, upload_attempts=upload_attempts+1, "
                "last_error=? WHERE id=? AND status!=?",
                (STATUS_PENDING, error[:500], batch_id, STATUS_ACKED),
            )
            self._conn.execute(
                "INSERT INTO machines(machine_id, last_error, forward_disabled, "
                "updated_at) VALUES(?,?,?,?) "
                "ON CONFLICT(machine_id) DO UPDATE SET "
                "last_error=excluded.last_error, updated_at=excluded.updated_at, "
                "forward_disabled=MAX(forward_disabled, excluded.forward_disabled)",
                (machine_id, error[:500], 1 if disable else 0, time.time()),
            )

    def clear_disable(self, machine_id: str) -> None:
        with self._lock, self._txn():
            self._conn.execute(
                "UPDATE machines SET forward_disabled=0, last_error=NULL, "
                "updated_at=? WHERE machine_id=?",
                (time.time(), machine_id),
            )

    def set_machine_error(self, machine_id: str, error: str | None) -> None:
        with self._lock, self._txn():
            self._conn.execute(
                "INSERT INTO machines(machine_id, last_error, updated_at) "
                "VALUES(?,?,?) ON CONFLICT(machine_id) DO UPDATE SET "
                "last_error=excluded.last_error, updated_at=excluded.updated_at",
                (machine_id, error[:500] if error else None, time.time()),
            )

    # -- maintenance --------------------------------------------------------
    def sweep(self) -> None:
        """Reconcile the payload directory with the ledger after a crash.

        * Remove payloads of acked batches whose unlink was interrupted.
        * Remove orphan files with no ledger row (a crash between fsync and
          commit, or a duplicate-insert race).
        """
        with self._lock:
            rows = self._conn.execute(
                "SELECT payload_path FROM batches"
            ).fetchall()
            known = {os.path.basename(r["payload_path"]) for r in rows}
            acked = self._conn.execute(
                "SELECT payload_path FROM batches WHERE status=?", (STATUS_ACKED,)
            ).fetchall()
        for r in acked:
            _safe_unlink(r["payload_path"])
        removed = 0
        for name in os.listdir(self.payload_dir):
            if name in known:
                continue
            _safe_unlink(os.path.join(self.payload_dir, name))
            removed += 1
        if removed:
            log.info("swept %d orphan payload files", removed)

    def stats(self) -> dict:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM batches WHERE status!=?",
                (STATUS_ACKED,),
            ).fetchone()
            per_machine = {
                r["machine_id"]: {"batches": r["n"], "bytes": r["b"]}
                for r in self._conn.execute(
                    "SELECT machine_id, COUNT(*) AS n, "
                    "COALESCE(SUM(payload_size),0) AS b FROM batches "
                    "WHERE status!=? GROUP BY machine_id",
                    (STATUS_ACKED,),
                ).fetchall()
            }
            used = self.used_bytes()
            capacity = self.capacity()
            footprint = self._payload_footprint() + self._sqlite_footprint()
        return {
            "unacked_batches": int(row["n"]),
            "unacked_bytes": used,
            "limit_bytes": self.limit_bytes,
            "capacity_bytes": capacity,
            "machine_quota_bytes": self.machine_quota(),
            "cached_dir_bytes": footprint,
            "per_machine": per_machine,
        }

    def _txn(self):
        return _Transaction(self._conn)


class _Transaction:
    def __init__(self, conn: sqlite3.Connection):
        self.conn = conn

    def __enter__(self):
        self.conn.execute("BEGIN IMMEDIATE")
        return self.conn

    def __exit__(self, exc_type, exc, tb):
        self.conn.execute("COMMIT" if exc_type is None else "ROLLBACK")
        return False


def _safe_unlink(path: str) -> None:
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
    except OSError as exc:
        log.warning("could not remove %s: %s", path, exc)


def _fsync_dir(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


# ---------------------------------------------------------------------------
# Forwarder
# ---------------------------------------------------------------------------

class Forwarder:
    """Background workers pushing stored batches to the center, in order.

    There is one worker thread per machine.  Each worker keeps at most one
    batch in flight and advances only after the center confirmed the
    previous one, so a machine's stream is contiguous and ordered.  Because
    workers are independent, a machine that is failing, rejected, or slow to
    time out never delays another machine's forwarding.
    """

    def __init__(
        self,
        store: Store,
        center_url: str,
        poll_interval: float = 0.25,
        request_timeout: float = 5.0,
        backoff_initial: float = 0.5,
        backoff_max: float = 10.0,
    ):
        self.store = store
        self.center_url = center_url.rstrip("/")
        self.poll_interval = poll_interval
        self.request_timeout = request_timeout
        self.backoff_initial = backoff_initial
        self.backoff_max = backoff_max
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._supervisor: threading.Thread | None = None
        self._workers: dict[str, threading.Thread] = {}
        self._workers_lock = threading.Lock()
        # Per-machine retry bookkeeping.  Deliberately not persisted: after a
        # restart every pending batch is simply retried immediately.
        self._retry_at: dict[str, float] = {}
        self._backoff: dict[str, float] = {}
        self._in_error: dict[str, str] = {}

    def start(self) -> None:
        self._supervisor = threading.Thread(
            target=self._supervise, name="forwarder", daemon=True
        )
        self._supervisor.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._supervisor:
            self._supervisor.join(timeout=10)
        with self._workers_lock:
            threads = list(self._workers.values())
        for thread in threads:
            thread.join(timeout=self.request_timeout + 2)

    def notify(self) -> None:
        self._wake.set()

    def _supervise(self) -> None:
        """Start one worker per machine that has unacknowledged batches."""
        while not self._stop.is_set():
            try:
                for machine_id in self.store.machine_ids():
                    with self._workers_lock:
                        thread = self._workers.get(machine_id)
                        if thread is not None and thread.is_alive():
                            continue
                        thread = threading.Thread(
                            target=self._machine_worker,
                            args=(machine_id,),
                            name=f"forward-{machine_id}",
                            daemon=True,
                        )
                        self._workers[machine_id] = thread
                        thread.start()
            except Exception:
                log.exception("forwarder supervisor failed")
            self._wake.wait(self.poll_interval)
            self._wake.clear()

    def _machine_worker(self, machine_id: str) -> None:
        idle = 0
        while not self._stop.is_set():
            due = self._retry_at.get(machine_id, 0.0)
            now = time.monotonic()
            if now < due:
                # Sleep until due, but stay responsive to new uploads and to
                # shutdown.
                self._wake.wait(min(due - now, self.poll_interval))
                self._wake.clear()
                continue
            try:
                if self._forward_one(machine_id):
                    idle = 0
                    continue
            except Exception:  # never let a worker die
                log.exception("forwarder worker %s failed", machine_id)
                self._retry_at[machine_id] = time.monotonic() + self.poll_interval
                continue
            if self._in_error.get(machine_id) is not None:
                # Nothing sendable right now (e.g. a gap upstream) but an
                # error is still outstanding; keep waiting for a new batch
                # rather than spinning or exiting early.
                self._wake.wait(self.poll_interval)
                self._wake.clear()
                continue
            # Nothing to send.  Exit after a few quiet polls; the supervisor
            # starts a fresh worker as soon as this machine has data again,
            # so idle machines do not each hold a thread forever.
            idle += 1
            if idle >= 3:
                return
            self._wake.wait(self.poll_interval)
            self._wake.clear()

    def _forward_one(self, machine_id: str) -> bool:
        batch = self.store.next_to_send(machine_id)
        if batch is None:
            self._retry_at.pop(machine_id, None)
            self._backoff.pop(machine_id, None)
            return False

        try:
            body, _machine, seq = self.store.read_payload(batch["id"])
            # Durable "about to send" mark: if we die after the request left
            # but before the ack is recorded, startup retries this batch and
            # the center dedups it.
            self.store.mark_pending(batch["id"])
            reply = self._post(body)
        except urllib.error.HTTPError as exc:
            self._fail_http(machine_id, batch["id"], exc)
            return True
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            self._fail(machine_id, batch["id"], f"center unreachable: {exc}")
            return True
        except Exception as exc:  # local storage error
            self._fail(machine_id, batch["id"], f"local error: {exc}")
            return True

        machine = reply.get("machine_id")
        expected = reply.get("expected_seq")
        status = reply.get("status")
        if machine != machine_id or not isinstance(expected, int) \
                or status not in ("accepted", "duplicate"):
            self._fail(machine_id, batch["id"], "unexpected center reply")
            return True
        if expected <= seq:
            self._fail(machine_id, batch["id"],
                       f"center expects seq {expected}, already past {seq}")
            return True
        if status == "duplicate" and expected > seq + 1:
            # The center has moved past this batch (it stored it before our
            # ack was recorded).  Accepting the confirmation and then moving
            # on is correct: subsequent batches are still ordered.
            log.warning(
                "machine %s seq %s already accepted by center (expects %s)",
                machine_id, seq, expected,
            )

        self.store.mark_ack(batch["id"], machine_id, expected)
        self._clear_error(machine_id)
        log.info("machine %s seq %s confirmed; center expects %s",
                 machine_id, seq, expected)
        return True

    def _post(self, body: bytes) -> dict:
        req = urllib.request.Request(
            self.center_url + "/ingest",
            data=body,
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=self.request_timeout) as res:
            raw = res.read()
        try:
            reply = json.loads(raw)
        except ValueError:
            # Ambiguous outcome: we cannot tell whether the center stored it.
            # Keep it pending and retry; dedup makes that safe.
            raise _AmbiguousReply("unreadable center reply")
        if not isinstance(reply, dict):
            raise _AmbiguousReply("center reply is not an object")
        return reply

    def _fail_http(self, machine_id: str, batch_id: int,
                   exc: urllib.error.HTTPError) -> None:
        """Classify a non-2xx response from the center.

        * 409 out-of-order: the center wants a different seq.  Retry with
          backoff — a batch sent after it was already accepted by the center
          will be rejected this way if ack recording was interrupted, and a
          genuine hole (missing upload) must not spin tightly either.
        * 503 paused / 507 full: transient, retry with backoff.
        * 4xx otherwise (e.g. 422 machine rejected): keep the data and retry
          with the long backoff, flagging the machine.  Other machines are
          unaffected because each has its own clock.
        """
        detail = _read_error(exc)
        reason = _error_reason(exc)
        if exc.code == 409:
            self._fail(machine_id, batch_id, f"out of order: {detail}")
        elif exc.code in (502, 503, 504, 507):
            self._fail(machine_id, batch_id, f"center unavailable ({exc.code}): {detail}")
        elif 400 <= exc.code < 500:
            self._fail(machine_id, batch_id,
                       f"center rejected ({exc.code}, {reason}): {detail}",
                       disable=reason == "machine_rejected")
        else:
            self._fail(machine_id, batch_id, f"center error ({exc.code}): {detail}")

    def _fail(self, machine_id: str, batch_id: int, error: str,
              disable: bool = False) -> None:
        log.warning("forward machine=%s batch=%s failed: %s",
                    machine_id, batch_id, error)
        try:
            self.store.mark_failure(batch_id, machine_id, error, disable=disable)
        except Exception:
            log.exception("could not record forwarding failure")
        if self._in_error.get(machine_id) != error:
            self._in_error[machine_id] = error
            try:
                self.store.set_machine_error(machine_id, error)
            except Exception:
                log.exception("could not record machine error")
        delay = self._backoff.get(machine_id, self.backoff_initial)
        if disable:
            # A machine the center persistently rejects is retried slowly so
            # it never consumes resources needed by healthy machines.
            delay = max(delay, self.backoff_max)
        self._retry_at[machine_id] = time.monotonic() + delay
        self._backoff[machine_id] = min(self.backoff_max, delay * 2)

    def _clear_error(self, machine_id: str) -> None:
        self._backoff.pop(machine_id, None)
        self._retry_at.pop(machine_id, None)
        if self._in_error.pop(machine_id, None) is not None:
            try:
                self.store.set_machine_error(machine_id, None)
            except Exception:
                log.exception("could not clear machine error")


class _AmbiguousReply(Exception):
    pass


def _read_error(exc: urllib.error.HTTPError) -> str:
    """Turn an error response into a short human-readable string."""
    try:
        raw = exc.read()
    except Exception:
        return str(exc)
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            detail = parsed.get("error") or parsed.get("reason")
            if detail:
                if parsed.get("expected_seq") is not None:
                    detail += f" (expected_seq={parsed['expected_seq']})"
                return str(detail)
            return json.dumps(parsed, ensure_ascii=False)[:300]
    except ValueError:
        pass
    return raw.decode("utf-8", "replace")[:300]


def _error_reason(exc: urllib.error.HTTPError) -> str:
    """Extract the machine-readable ``reason`` field from an error body."""
    try:
        raw = exc.read()
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            return str(parsed.get("reason") or "")
    except Exception:
        pass
    return ""


# ---------------------------------------------------------------------------
# HTTP API
# ---------------------------------------------------------------------------

def make_handler(store: Store, forwarder: Forwarder):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "wind-gateway/1.0"

        def log_message(self, fmt, *args):
            log.debug("%s - %s", self.address_string(), fmt % args)

        def _send_json(self, code: int, body: dict, close: bool = False) -> None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            if close:
                self.send_header("Connection", "close")
                self.close_connection = True
            self.end_headers()
            self.wfile.write(data)

        def _read_body(self) -> bytes:
            length = self.headers.get("Content-Length")
            if length is None:
                raise ProtocolError("missing Content-Length")
            try:
                n = int(length)
            except ValueError:
                raise ProtocolError("invalid Content-Length")
            if n < 0 or n > 64 * 1024 * 1024:
                raise ProtocolError("body too large")
            return self.rfile.read(n)

        # -- routes ---------------------------------------------------------
        def do_POST(self):  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/ingest":
                self._ingest()
            elif path == "/machines/resume":
                self._resume()
            else:
                self._send_json(404, {"error": "not found"}, close=True)

        def do_GET(self):  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/healthz":
                self._send_json(200, {"status": "ok"})
            elif path == "/stats":
                self._send_json(200, store.stats())
            elif path == "/machines":
                self._machines()
            else:
                self._send_json(404, {"error": "not found"}, close=True)

        def _ingest(self):
            try:
                raw = self._read_body()
                try:
                    payload = json.loads(raw)
                except ValueError:
                    raise ProtocolError("body is not valid JSON")
                machine_id, seq, samples = parse_batch(payload)
            except ProtocolError as exc:
                self._send_json(400, {"error": str(exc)}, close=True)
                return

            try:
                created, _info = store.put(machine_id, seq, samples)
            except CacheFull as exc:
                self._send_json(
                    507,
                    {
                        "error": exc.describe() + "; batch not stored",
                        "reason": exc.reason,
                        "machine_id": machine_id,
                        "seq": seq,
                        "used_bytes": exc.used_bytes,
                        "capacity_bytes": exc.capacity_bytes,
                        "limit_bytes": exc.limit_bytes,
                        "machine_used_bytes": exc.machine_used_bytes,
                        "machine_quota_bytes": exc.machine_quota_bytes,
                        "hint": "retry this batch; space is freed as soon as "
                                "the center confirms forwarded batches",
                    },
                    close=True,
                )
                return
            except Exception:
                log.exception("failed to store batch %s/%s", machine_id, seq)
                self._send_json(500, {"error": "storage failure"}, close=True)
                return

            if created:
                forwarder.notify()
            self._send_json(
                202 if created else 200,
                {
                    "status": "stored" if created else "duplicate",
                    "machine_id": machine_id,
                    "seq": seq,
                    "duplicate": not created,
                },
            )

        def _resume(self):
            """Clear a machine's "persistently rejected" flag.

            The forwarder also retries on its own with backoff, so this is
            only needed for an immediate retry after the upstream cause is
            fixed.  The center needs no gateway restart to recover.
            """
            try:
                raw = self._read_body()
                payload = json.loads(raw) if raw else {}
                machine_id = payload.get("machine_id") if isinstance(payload, dict) else None
                if not isinstance(machine_id, str) or not machine_id:
                    raise ProtocolError("machine_id is required")
            except (ProtocolError, ValueError) as exc:
                self._send_json(400, {"error": str(exc)}, close=True)
                return
            store.clear_disable(machine_id)
            forwarder.notify()
            self._send_json(200, {"status": "resumed", "machine_id": machine_id})

        def _machines(self):
            machines = []
            for machine_id in store.machine_ids():
                state = store.machine_state(machine_id)
                machines.append(
                    {
                        "machine_id": machine_id,
                        "pending_batches": store.pending_count(machine_id),
                        "contiguous_acked": state.get("contiguous_acked", 0),
                        "next_expected_msg": state.get("next_expected_msg"),
                        "forward_disabled": bool(state.get("forward_disabled")),
                        "last_error": state.get("last_error"),
                    }
                )
            self._send_json(200, {"machines": machines})

    return Handler


def serve(host: str, port: int, store: Store, forwarder: Forwarder) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((host, port), make_handler(store, forwarder))
    server.daemon_threads = True
    return server
