"""Unit tests for the wire protocol validation shared by both services."""

from __future__ import annotations

import unittest

from common.protocol import ProtocolError, center_reply, parse_batch


class ParseBatchTest(unittest.TestCase):
    def test_valid_batch(self):
        machine, seq, samples = parse_batch(
            {"machine_id": "WT-01.a:b_c", "seq": 3, "samples": [{"p": 1}]}
        )
        self.assertEqual((machine, seq, samples), ("WT-01.a:b_c", 3, [{"p": 1}]))

    def test_samples_default_to_empty_list(self):
        self.assertEqual(parse_batch({"machine_id": "WT01", "seq": 1})[2], [])

    def test_rejects_malformed(self):
        bad = [
            None,
            [],
            {},
            {"seq": 1},
            {"machine_id": "WT01"},
            {"machine_id": "WT01", "seq": 0},
            {"machine_id": "WT01", "seq": -1},
            {"machine_id": "WT01", "seq": True},
            {"machine_id": "WT01", "seq": 1.5},
            {"machine_id": "WT01", "seq": "1"},
            {"machine_id": "", "seq": 1},
            {"machine_id": "bad machine", "seq": 1},
            {"machine_id": "x" * 65, "seq": 1},
            {"machine_id": "WT01", "seq": 1, "samples": {}},
            {"machine_id": "WT01", "seq": 1, "samples": "abc"},
        ]
        for payload in bad:
            with self.assertRaises(ProtocolError, msg=repr(payload)):
                parse_batch(payload)

    def test_reply_always_carries_expected_seq(self):
        self.assertEqual(
            center_reply("WT01", 4),
            {"machine_id": "WT01", "expected_seq": 4},
        )
        self.assertEqual(
            center_reply("WT01", 4, status="accepted")["status"], "accepted"
        )


if __name__ == "__main__":
    unittest.main()
