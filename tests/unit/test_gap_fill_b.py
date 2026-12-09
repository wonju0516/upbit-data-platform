"""gap_fill_b 순수 함수 시험 (11 M-022)."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipelines"))

import gap_fill_b as g  # noqa: E402


def rec(**kw):
    r = {
        "producer_id": "producer-a",
        "msg_type": "orderbook",
        "gap_start_ms": 1_000_000,
        "gap_end_ms": 1_011_000,
    }
    r.update(kw)
    return r


class GapFillTest(unittest.TestCase):
    def test_window_adds_margin_both_sides(self):
        win, why = g.fill_window(rec())
        assert why == "ok"
        assert win == ("orderbook", 1_000_000 - g.MARGIN_MS, 1_011_000 + g.MARGIN_MS)

    def test_only_primary_collector_gaps_are_filled(self):
        assert g.fill_window(rec(producer_id="producer-b")) == (None, "not_primary")
        assert g.fill_window(rec(producer_id=None)) == (None, "not_primary")

    def test_market_and_unknown_types_are_not_filled(self):
        assert g.fill_window(rec(msg_type="market")) == (None, "other_type")
        assert g.fill_window(rec(msg_type=None)) == (None, "other_type")

    def test_broken_records_are_reported_not_filled(self):
        assert g.fill_window(rec(gap_end_ms=999_999)) == (None, "bad_record")
        assert g.fill_window(rec(gap_start_ms="1")) == (None, "bad_record")
        no_times = {"producer_id": "producer-a", "msg_type": "trade"}
        assert g.fill_window(no_times) == (None, "bad_record")

    def test_too_long_gap_is_skipped(self):
        long_end = 1_000_000 + g.MAX_WINDOW_MS + 1
        assert g.fill_window(rec(gap_end_ms=long_end)) == (None, "too_long")
        ok_end = 1_000_000 + g.MAX_WINDOW_MS
        assert g.fill_window(rec(gap_end_ms=ok_end))[1] == "ok"

    def test_pick_keeps_window_edges_and_order(self):
        msgs = [(9, b"k", b"a"), (10, b"k", b"b"), (15, b"j", b"c")]
        msgs += [(20, b"k", b"d"), (21, b"k", b"e")]
        assert g.pick(msgs, 10, 20) == [(b"k", b"b"), (b"j", b"c"), (b"k", b"d")]
        assert g.pick(msgs, 30, 40) == []

    def test_ready_waits_for_every_partition_until_timeout(self):
        assert g.ready([5, 7, 9], waited_s=0)
        assert not g.ready([5, -1, 9], waited_s=10, wait_s=60)
        assert g.ready([5, -1, 9], waited_s=60, wait_s=60)


if __name__ == "__main__":
    unittest.main()
