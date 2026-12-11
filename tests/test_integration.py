"""End-to-end tests: real gateway and center processes over HTTP."""

from __future__ import annotations

import os
import shutil
import tempfile
import time
import unittest

from tests.harness import Proc, free_port, http_json


class Cluster:
    """A gateway + center pair, each restartable on the same data dir."""

    def __init__(self, tmp: str, cache_limit: int = 4 * 1024 * 1024):
        self.tmp = tmp
        self.center_dir = os.path.join(tmp, "center")
        self.gateway_dir = os.path.join(tmp, "gateway")
        os.makedirs(self.center_dir, exist_ok=True)
        os.makedirs(self.gateway_dir, exist_ok=True)
        self.center_port = free_port()
        self.gateway_port = free_port()
        self.cache_limit = cache_limit
        self.center: Proc | None = None
        self.gateway: Proc | None = None

    @property
    def center_url(self) -> str:
        return f"http://127.0.0.1:{self.center_port}"

    @property
    def gw_url(self) -> str:
        return f"http://127.0.0.1:{self.gateway_port}"

    def start_center(self) -> None:
        self.center = Proc(
            "center.app",
            {
                "CENTER_DATA_DIR": self.center_dir,
                "CENTER_PORT": str(self.center_port),
                "CENTER_HOST": "127.0.0.1",
                "LOG_LEVEL": "WARNING",
            },
            self.center_port,
        )
        self.center.wait_ready()

    def start_gateway(self) -> None:
        self.gateway = Proc(
            "gateway.main",
            {
                "GATEWAY_DATA_DIR": self.gateway_dir,
                "GATEWAY_PORT": str(self.gateway_port),
                "GATEWAY_HOST": "127.0.0.1",
                "CACHE_LIMIT_BYTES": str(self.cache_limit),
                "CENTER_URL": self.center_url,
                "FORWARD_POLL_SECONDS": "0.05",
                "CENTER_TIMEOUT_SECONDS": "2",
                "LOG_LEVEL": "WARNING",
            },
            self.gateway_port,
        )
        self.gateway.wait_ready()

    def start(self) -> None:
        self.start_center()
        self.start_gateway()

    def stop(self) -> None:
        if self.gateway:
            self.gateway.terminate()
            self.gateway = None
        if self.center:
            self.center.terminate()
            self.center = None

    # -- actions ------------------------------------------------------------
    def ingest(self, machine_id: str, seq: int, samples=None, timeout=5.0):
        return http_json(
            "POST",
            self.gw_url + "/ingest",
            {"machine_id": machine_id, "seq": seq,
             "samples": samples if samples is not None else [{"seq": seq}]},
            timeout=timeout,
        )

    def center_ledger(self, machine_id: str) -> list[int]:
        code, body = http_json("GET", f"{self.center_url}/ledger/{machine_id}")
        assert code == 200, body
        return [b["seq"] for b in body["batches"]]

    def center_state(self) -> dict:
        code, body = http_json("GET", self.center_url + "/admin/state")
        assert code == 200, body
        return body

    def gateway_stats(self) -> dict:
        code, body = http_json("GET", self.gw_url + "/stats")
        assert code == 200, body
        return body

    def gateway_machines(self) -> dict:
        code, body = http_json("GET", self.gw_url + "/machines")
        assert code == 200, body
        return {m["machine_id"]: m for m in body["machines"]}

    def admin(self, path: str, body: dict) -> dict:
        code, resp = http_json("POST", self.center_url + path, body)
        assert code == 200, resp
        return resp

    def wait_until(self, predicate, timeout: float = 20.0, message: str = ""):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            last = predicate()
            if last:
                return last
            time.sleep(0.05)
        raise AssertionError(f"condition not met within {timeout}s: {message} (last={last!r})")


class GatewayTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="windtest-")
        self.cluster = Cluster(self.tmp)
        self.cluster.start()

    def tearDown(self):
        try:
            self.cluster.stop()
        finally:
            shutil.rmtree(self.tmp, ignore_errors=True)


class TestIngestDurability(GatewayTestBase):
    def test_ack_means_stored_and_duplicates_are_idempotent(self):
        c = self.cluster
        # Pause the center so the batch must stay on local disk after the ack.
        c.admin("/admin/pause", {"paused": True})

        code, body = c.ingest("WT01", 1, samples=[{"power_kw": 100}])
        self.assertEqual(code, 202)
        self.assertEqual(body["status"], "stored")

        # Resend the same batch: idempotent, no second copy.
        code, body = c.ingest("WT01", 1, samples=[{"power_kw": 100}])
        self.assertEqual(code, 200)
        self.assertTrue(body["duplicate"])

        stats = c.gateway_stats()
        self.assertEqual(stats["unacked_batches"], 1)

        c.admin("/admin/pause", {"paused": False})
        c.wait_until(lambda: c.center_ledger("WT01") == [1], message="forwarded")
        c.wait_until(lambda: c.gateway_stats()["unacked_batches"] == 0,
                     message="confirmed data reclaimed")

    def test_invalid_requests_are_rejected_without_storage(self):
        c = self.cluster
        for payload, why in [
            ({"machine_id": "WT01", "seq": 0}, "seq zero"),
            ({"machine_id": "WT01", "seq": "1"}, "seq string"),
            ({"machine_id": "", "seq": 1}, "empty machine"),
            ({"machine_id": "WT01", "seq": 1, "samples": "x"}, "samples not list"),
        ]:
            code, _ = http_json("POST", c.gw_url + "/ingest", payload)
            self.assertEqual(code, 400, why)
        self.assertEqual(c.gateway_stats()["unacked_batches"], 0)

    def test_survives_sigkill_after_ack(self):
        c = self.cluster
        c.admin("/admin/pause", {"paused": True})
        for seq in (1, 2, 3):
            code, _ = c.ingest("WT01", seq)
            self.assertEqual(code, 202)

        c.gateway.kill9()
        c.gateway = None
        c.start_gateway()
        self.assertEqual(c.gateway_stats()["unacked_batches"], 3)

        c.admin("/admin/pause", {"paused": False})
        c.wait_until(lambda: c.center_ledger("WT01") == [1, 2, 3], message="all arrived")


class TestOrderingAndIsolation(GatewayTestBase):
    def test_forwarding_is_strictly_ordered_per_machine(self):
        c = self.cluster
        c.admin("/admin/pause", {"paused": True})
        for seq in range(1, 21):
            self.assertEqual(c.ingest("WT01", seq)[0], 202)
        c.admin("/admin/pause", {"paused": False})
        c.wait_until(lambda: c.center_ledger("WT01") == list(range(1, 21)))

    def test_rejected_machine_does_not_block_others(self):
        c = self.cluster
        c.admin("/admin/reject", {"machine_id": "WT02", "reject": True})

        for seq in range(1, 6):
            self.assertEqual(c.ingest("WT02", seq)[0], 202)
            self.assertEqual(c.ingest("WT01", seq)[0], 202)

        # WT01 drains fully while WT02 is stuck.
        c.wait_until(lambda: c.center_ledger("WT01") == [1, 2, 3, 4, 5],
                     message="WT01 unaffected by rejected WT02")
        self.assertEqual(c.center_ledger("WT02"), [])
        self.assertGreater(c.gateway_machines()["WT02"]["pending_batches"], 0)

        # Un-rejecting the machine lets it catch up — no gateway restart.
        c.admin("/admin/reject", {"machine_id": "WT02", "reject": False})
        c.wait_until(lambda: c.center_ledger("WT02") == [1, 2, 3, 4, 5],
                     message="WT02 recovers without restart")

    def test_center_recovers_without_gateway_restart(self):
        c = self.cluster
        c.admin("/admin/pause", {"paused": True})
        for seq in range(1, 4):
            self.assertEqual(c.ingest("WT07", seq)[0], 202)
        time.sleep(1.0)  # gateway sees a failing center and backs off
        c.admin("/admin/pause", {"paused": False})
        c.wait_until(lambda: c.center_ledger("WT07") == [1, 2, 3], timeout=30)


class TestCacheLimit(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="windtest-")
        self.cluster = Cluster(self.tmp, cache_limit=3 * 1024 * 1024)
        self.cluster.start()

    def tearDown(self):
        try:
            self.cluster.stop()
        finally:
            shutil.rmtree(self.tmp, ignore_errors=True)

    def _big(self, n=4000):
        return [{"i": i, "v": "x" * 20} for i in range(n)]

    def test_507_when_full_and_resumes_after_drain(self):
        c = self.cluster
        c.admin("/admin/pause", {"paused": True})
        accepted = 0
        full_body = None
        for seq in range(1, 200):
            code, body = c.ingest("WT01", seq, samples=self._big())
            if code == 202:
                accepted += 1
            elif code == 507:
                full_body = body
                break
            else:
                self.fail(f"unexpected {code}: {body}")
        self.assertGreater(accepted, 0)
        self.assertIsNotNone(full_body, "expected the cache to fill up")
        # A single machine filling the cache hits its own fair-share quota;
        # the global cap is exercised in the multi-machine test below.
        self.assertIn(full_body["reason"], ("cache_full", "machine_quota_exceeded"))
        self.assertIn("capacity_bytes", full_body)
        self.assertLessEqual(full_body["used_bytes"], full_body["capacity_bytes"])
        stats = c.gateway_stats()
        self.assertLessEqual(stats["unacked_bytes"], stats["capacity_bytes"])
        self.assertLessEqual(stats["cached_dir_bytes"], c.cache_limit)

        # Disk usage of the whole data directory stays under the hard limit.
        total = sum(
            os.path.getsize(os.path.join(dp, f))
            for dp, _dn, fn in os.walk(c.gateway_dir)
            for f in fn
        )
        self.assertLessEqual(total, c.cache_limit)

        # The 507'd batch is not stored; it can be retried after drain.
        rejected_seq = accepted + 1
        c.admin("/admin/pause", {"paused": False})
        c.wait_until(lambda: len(c.center_ledger("WT01")) == accepted,
                     message="accepted prefix drained")
        c.wait_until(lambda: c.gateway_stats()["unacked_batches"] == 0,
                     message="space reclaimed")

        code, body = c.ingest("WT01", rejected_seq, samples=self._big())
        self.assertEqual(code, 202, body)
        c.wait_until(lambda: c.center_ledger("WT01") == list(range(1, rejected_seq + 1)))

    def test_acked_data_does_not_count_against_limit(self):
        c = self.cluster
        # No pause: forwarding keeps the cache nearly empty even though many
        # batches pass through, so neither the global cap nor WT01's fair
        # share should ever trip on data that has already been confirmed.
        for seq in range(1, 200):
            code, body = c.ingest("WT01", seq, samples=self._big(500))
            self.assertIn(code, (200, 202), f"seq {seq}: {body}")
            c.wait_until(
                lambda: c.gateway_stats()["unacked_batches"] == 0, timeout=5,
                message="each batch drains promptly",
            )
        c.wait_until(lambda: c.center_ledger("WT01") == list(range(1, 200)))

    def test_one_stuck_machine_cannot_starve_others(self):
        c = self.cluster
        # WT02 is stuck (center rejects it); WT01 is healthy but the center
        # is paused, so both accumulate locally.
        c.admin("/admin/pause", {"paused": True})
        c.admin("/admin/reject", {"machine_id": "WT02", "reject": True})

        # Fill WT02 up to its fair-share quota.
        seq = 1
        while True:
            code, body = c.ingest("WT02", seq, samples=self._big())
            if code == 507:
                break
            self.assertEqual(code, 202, body)
            seq += 1
        self.assertEqual(body["reason"], "machine_quota_exceeded")
        self.assertEqual(body["machine_id"], "WT02")

        # WT01 is still accepted: one machine's backlog must not make the
        # others get 507.
        self.assertEqual(c.ingest("WT01", 1, samples=self._big())[0], 202)

        # And the global cap still protects the disk as more machines pile in.
        filled = 1
        while True:
            code, body = c.ingest(f"WX{filled:02d}", 1, samples=self._big())
            if code == 507:
                break
            self.assertEqual(code, 202, body)
            filled += 1
        self.assertEqual(body["reason"], "cache_full")
        stats = c.gateway_stats()
        self.assertLessEqual(stats["cached_dir_bytes"], c.cache_limit)

        # Every accepted batch drains once the center recovers.
        c.admin("/admin/pause", {"paused": False})
        c.admin("/admin/reject", {"machine_id": "WT02", "reject": False})
        c.wait_until(lambda: c.gateway_stats()["unacked_batches"] == 0, timeout=60)
        self.assertEqual(c.center_ledger("WT01"), [1])
        self.assertEqual(c.center_ledger("WT02"), list(range(1, seq)))
        for n in range(1, filled):
            self.assertEqual(c.center_ledger(f"WX{n:02d}"), [1])


class TestCrashConsistency(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="windtest-")
        self.cluster = Cluster(self.tmp, cache_limit=8 * 1024 * 1024)
        self.cluster.start()

    def tearDown(self):
        try:
            self.cluster.stop()
        finally:
            shutil.rmtree(self.tmp, ignore_errors=True)

    def test_kill9_under_load_then_restart_no_gaps_no_duplicates(self):
        c = self.cluster
        machines = ["WT01", "WT02", "WT03"]
        total = 40
        acked = {m: 0 for m in machines}

        # Upload concurrently-ish; stop partway and SIGKILL the gateway.
        for seq in range(1, total + 1):
            for m in machines:
                code, _ = c.ingest(m, seq)
                if code == 202:
                    acked[m] = seq
                elif code == 200:
                    acked[m] = seq
            if seq == 15:
                c.gateway.kill9()
                c.gateway = None
                c.start_gateway()
            if seq == 25:
                c.gateway.kill9()
                c.gateway = None
                c.start_gateway()

        c.wait_until(
            lambda: all(c.center_ledger(m) == list(range(1, total + 1)) for m in machines),
            timeout=60,
            message="all machines fully replicated in order without duplicates",
        )
        state = c.center_state()
        for m in machines:
            self.assertEqual(state["machines"][m]["accepted_batches"], total)
            self.assertEqual(state["machines"][m]["expected_seq"], total + 1)

    def test_kill9_with_center_paused_then_recover(self):
        c = self.cluster
        c.admin("/admin/pause", {"paused": True})
        for seq in range(1, 11):
            self.assertEqual(c.ingest("WT09", seq)[0], 202)
        c.gateway.kill9()
        c.gateway = None
        c.start_gateway()
        c.admin("/admin/pause", {"paused": False})
        c.wait_until(lambda: c.center_ledger("WT09") == list(range(1, 11)), timeout=30)

    def test_kill9_mid_request_does_not_double_count(self):
        """Kill the gateway while a request to the center is in flight.

        The batch may or may not have reached the center.  Either way, after
        restart the center's ledger must contain it exactly once and in
        order — this is the ambiguous-ack case dedup exists for.
        """
        c = self.cluster
        # Upload a backlog while the center is unreachable-ish (paused),
        # then unpause and kill the gateway immediately as it starts
        # forwarding, hitting the in-flight window.
        c.admin("/admin/pause", {"paused": True})
        for seq in range(1, 31):
            self.assertEqual(c.ingest("WT11", seq)[0], 202)
        c.admin("/admin/pause", {"paused": False})
        # Kill at several different points during draining.
        for delay in (0.0, 0.005, 0.02):
            time.sleep(delay)
            c.gateway.kill9()
            c.gateway = None
            c.start_gateway()
        c.wait_until(lambda: len(c.center_ledger("WT11")) == 30, timeout=60)
        ledger = c.center_ledger("WT11")
        self.assertEqual(ledger, list(range(1, 31)))
        self.assertEqual(len(set(ledger)), len(ledger))

    def test_center_restart_keeps_ledger_and_gateway_continues(self):
        c = self.cluster
        for seq in range(1, 6):
            self.assertEqual(c.ingest("WT05", seq)[0], 202)
        c.wait_until(lambda: c.center_ledger("WT05") == list(range(1, 6)))

        c.center.kill9()
        c.center = None
        c.start_center()
        # Gateway retries on its own; new batches continue from seq 6.
        for seq in range(6, 11):
            self.assertIn(c.ingest("WT05", seq)[0], (200, 202))
        c.wait_until(lambda: c.center_ledger("WT05") == list(range(1, 11)), timeout=30)


if __name__ == "__main__":
    unittest.main()
