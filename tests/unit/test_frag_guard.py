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
        # DMA32: 0, Normal: 12 + order9 1(=4) = 16. DMA(30칸)는 세지 않음
        self.assertEqual(fg.free_blocks(BUDDY), 16)

    def test_dma_only_free_is_not_enough(self):
        # 12-15 검토: DMA만 칸이 있고 일반 할당 zone이 0이면 연결이 실패하는데
        # 46칸으로 보여 조치 안 함
        text = "\n".join(
            [
                "Node 0, zone      DMA  1 1 1 0 2 1 1 0 1 1 3",
                "Node 0, zone    DMA32  42992 9883 3912 1268 642 295 59 0 0 0 0",
                "Node 0, zone   Normal  24557 11504 6262 2801 525 158 41 0 0 0 0",
            ]
        )
        self.assertEqual(fg.free_blocks(text), 0)
        self.assertEqual(fg.decide(fg.free_blocks(text), 1000.0, None), "drop")

    def test_fragmented_is_zero(self):
        text = "Node 0, zone   Normal  100 50 20 5 1 0 0 0 0 0 0\n"
        self.assertEqual(fg.free_blocks(text), 0)

    def test_no_zone_is_error_not_zero(self):
        # 0으로 보면 멀쩡한 커널에 30초마다 모으기·10분마다 캐시 비우기를 한다
        with self.assertRaises(ValueError):
            fg.free_blocks("garbage\n\n")
        with self.assertRaises(ValueError):
            fg.free_blocks("Node 0, zone      DMA  1 1 1 0 2 1 1 0 1 1 3\n")

    def test_without_normal_zone_is_error(self):
        with self.assertRaises(ValueError):
            fg.free_blocks("Node 0, zone    DMA32  42992 9883 3912 1268 642 295 59 9 9 9 9\n")

    def test_short_or_bad_line_is_error(self):
        with self.assertRaises(ValueError):
            fg.free_blocks("Node 0, zone   Normal  1 2 3\n")
        with self.assertRaises(ValueError):
            fg.free_blocks("Node 0, zone   Normal  1 2 3 4 5 6 7 x 0 0 0\n")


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
