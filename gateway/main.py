"""Entry point for the wind-farm edge gateway service."""

from __future__ import annotations

import logging
import os
import signal
import sys
import threading

from gateway.app import Forwarder, Store, serve


def _atomic_write_status(path: str) -> None:
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write("ready\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except OSError:
        pass


def main() -> int:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )
    data_dir = os.environ.get("GATEWAY_DATA_DIR", "/data")
    limit = int(os.environ.get("CACHE_LIMIT_BYTES", str(50 * 1024 * 1024)))
    machine_share = float(os.environ.get("CACHE_MACHINE_SHARE", "0.5"))
    host = os.environ.get("GATEWAY_HOST", "0.0.0.0")
    port = int(os.environ.get("GATEWAY_PORT", "8080"))
    center_url = os.environ.get("CENTER_URL", "http://center:8090")
    poll = float(os.environ.get("FORWARD_POLL_SECONDS", "0.25"))
    timeout = float(os.environ.get("CENTER_TIMEOUT_SECONDS", "5"))
    status_file = os.environ.get("HEALTH_FILE", "")

    store = Store(data_dir, limit, machine_share=machine_share)
    store.sweep()
    forwarder = Forwarder(
        store,
        center_url,
        poll_interval=poll,
        request_timeout=timeout,
    )
    forwarder.start()
    server = serve(host, port, store, forwarder)
    if status_file:
        _atomic_write_status(status_file)

    stop = threading.Event()

    def _handle(signum, _frame):
        logging.info("received signal %s, shutting down", signum)
        stop.set()

    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)

    thread = threading.Thread(
        target=server.serve_forever, name="http", daemon=True
    )
    thread.start()
    logging.info(
        "gateway listening on %s:%d, data=%s, cache limit=%d bytes, center=%s",
        host, port, data_dir, limit, center_url,
    )
    stop.wait()
    server.shutdown()
    forwarder.stop()
    logging.info("gateway stopped")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
