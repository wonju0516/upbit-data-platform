"""tools/gap_overlap.py 순수 함수 시험(Kafka 없이)."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))

import gap_overlap as g  # noqa: E402


def row(kind, s, e):
    return {"msg_type": kind, "gap_start_ms": s, "gap_end_ms": e}


class MergeTest(unittest.TestCase):
    def test_merge_overlap_touch_and_drop_empty(self):
        self.assertEqual(
            g.merge([(5, 8), (0, 3), (3, 4), (7, 10), (11, 11), (12, 9)]), [(0, 4), (5, 10)]
        )

    def test_intersect(self):
        self.assertEqual(g.intersect([(0, 10), (20, 30)], [(5, 25)]), [(5, 10), (20, 25)])
        self.assertEqual(g.intersect([(0, 5)], [(5, 9)]), [])  # 맞닿기만 하면 함께 빈 시간 0
        self.assertEqual(g.intersect([], [(0, 1)]), [])


class CompareTest(unittest.TestCase):
    def test_b_fills_one_gap_and_shares_part_of_other(self):
        a = [row("orderbook", 100, 200), row("orderbook", 300, 400), row("trade", 0, 50)]
        b = [row("orderbook", 350, 450), row("ticker", 0, 1000)]
        r = g.compare(a, b, 0, 1000)
        self.assertEqual(
            r["orderbook"],
            {
                "a_gap_ms": 200,
                "b_gap_ms": 100,
                "both_gap_ms": 50,
                "a_gaps": 2,
                "a_gaps_filled_by_b": 1,
            },
        )
        self.assertEqual(r["trade"]["a_gaps_filled_by_b"], 1)
        self.assertEqual(
            r["ticker"],
            {
                "a_gap_ms": 0,
                "b_gap_ms": 1000,
                "both_gap_ms": 0,
                "a_gaps": 0,
                "a_gaps_filled_by_b": 0,
            },
        )

    def test_clip_to_window(self):
        # since 전에 시작한 공백은 since부터, 지금 뒤로 넘는 것은 지금까지만 센다
        r = g.compare([row("trade", -50, 30)], [row("trade", 20, 9999)], 0, 100)
        self.assertEqual(r["trade"]["a_gap_ms"], 30)
        self.assertEqual(r["trade"]["b_gap_ms"], 80)
        self.assertEqual(r["trade"]["both_gap_ms"], 10)

    def test_main_rejects_future_since(self):
        self.assertEqual(g.main(["--since", "2999-01-01T00:00:00"]), 2)


if __name__ == "__main__":
    unittest.main()
