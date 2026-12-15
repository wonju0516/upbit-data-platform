"""frag_guard: buddyinfo 칸 세기와 조치 판단(14 T-011)."""

import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "docker" / "monitor"))
import frag_guard as fg  # noqa: E402

# 12-15 실측 모양: Normal zone order 7 칸 12, order 9 칸 1
BUDDY = "\n".join(
    [
        "Node 0, zone      DMA  1 1 1 0 2 1 1 0 1 1 3",
        "Node 0, zone    DMA32  42992 9883 3912 1268 642 295 59 0 0 0 0",
        "Node 0, zone   Normal  24557 11504 6262 2801 525 158 41 12 0 1 0",
    ]
)


class FreeBlocksTest(unittest.TestCase):
    def test_counts_order7_and_bigger_in_order7_units(self):
        # DMA: order8 1(=2) + order9 1(=4) + order10 3(=24) = 30
        # DMA32: 0, Normal: 12 + order9 1(=4) = 16
        self.assertEqual(fg.free_blocks(BUDDY), 46)

    def test_fragmented_is_zero(self):
        text = "Node 0, zone   Normal  100 50 20 5 1 0 0 0 0 0 0\n"
        self.assertEqual(fg.free_blocks(text), 0)

    def test_ignores_other_lines(self):
        self.assertEqual(fg.free_blocks("garbage\n\n"), 0)


class DecideTest(unittest.TestCase):
    def test_enough_blocks_does_nothing(self):
        self.assertEqual(fg.decide(fg.LOW, 1000.0, None), "ok")

    def test_low_drops_when_never_dropped(self):
        self.assertEqual(fg.decide(0, 1000.0, None), "drop")

    def test_low_only_compacts_within_gap(self):
        self.assertEqual(fg.decide(0, 1000.0, 1000.0 - fg.DROP_GAP_S + 1), "compact")
        self.assertEqual(fg.decide(0, 1000.0, 1000.0 - fg.DROP_GAP_S), "drop")


class StepTest(unittest.TestCase):
    def run_step(self, reads, last_drop=None):
        writes = []
        with (
            mock.patch.object(fg, "read", side_effect=reads),
            mock.patch.object(fg, "write", side_effect=writes.append),
        ):
            rec, last = fg.step(1000.0, last_drop)
        return rec, last, writes

    def test_ok_writes_nothing(self):
        rec, last, writes = self.run_step([fg.LOW + 5])
        self.assertEqual((rec["action"], writes, last), ("ok", [], None))

    def test_compact_enough(self):
        rec, last, writes = self.run_step([0, fg.LOW])
        self.assertEqual((rec["action"], writes, last), ("compact", ["compact_memory"], None))

    def test_compact_not_enough_then_drop(self):
        rec, last, writes = self.run_step([0, 1, 40])
        self.assertEqual(rec["action"], "drop")
        self.assertEqual(writes, ["compact_memory", "drop_caches", "compact_memory"])
        self.assertEqual((rec["after"], last), (40, 1000.0))

    def test_recent_drop_is_not_repeated(self):
        rec, last, writes = self.run_step([0, 1], last_drop=900.0)
        self.assertEqual((rec["action"], writes, last), ("compact", ["compact_memory"], 900.0))


class ComposeTest(unittest.TestCase):
    def test_runs_as_root_and_privileged(self):
        # 12-15: 이미지 기본 사용자(비root)로 떠 /proc/sys/vm에 못 씀
        # → 한 번도 정리하지 못함(14 T-011)
        text = (Path(__file__).resolve().parents[2] / "docker/monitor/pc.yml").read_text()
        block = text.split("  frag-guard:\n", 1)[1].split("\n\n", 1)[0]
        self.assertIn('user: "0"', block)
        self.assertIn("privileged: true", block)


if __name__ == "__main__":
    unittest.main()
