import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "docker" / "monitor"))

import watcher as wt  # noqa: E402


class WatchTest(unittest.TestCase):
    def test_gap_is_counted_when_data_comes_back(self):
        w = wt.Watch("trade")
        w.message(100.0)
        w.lost(111.0, "SILENCE", "1.2.3.4")
        self.assertEqual(w.events, 0)  # 다시 받기 전에는 끝난 끊김이 아니다
        w.lost(112.0, "CONN_LOST", "x")  # 다시 붙는 도중 실패해도 처음 이유·시각을 지킨다
        w.message(113.5)
        self.assertEqual(w.events, 1)
        self.assertEqual(w.last_gap, (100.0, 13.5, "SILENCE", "1.2.3.4"))

    def test_metrics_lines(self):
        w = wt.Watch("ticker")
        self.assertEqual(w.lines(5.0), ['upbit_watch_gap_events_total{type="ticker"} 0'])
        w.message(0.0)
        w.lost(10.0, "SERVER_CLOSE", "9.9.9.9")
        w.message(12.0)
        lines = w.lines(14.0)
        self.assertIn('upbit_watch_silence_seconds{type="ticker"} 2.000', lines)
        info = [x for x in lines if x.startswith("upbit_watch_last_gap_info")][0]
        for part in (
            'gap_s="12.0"',
            'reason="SERVER_CLOSE"',
            'server="9.9.9.9"',
            'at="01-01 09:00:00"',
        ):
            self.assertIn(part, info)

    def test_frame_is_masked(self):
        f = wt.frame(1, b"PING")
        self.assertEqual(f[0], 0x81)
        self.assertEqual(f[1], 0x80 | 4)
        mask, body = f[2:6], f[6:]
        self.assertEqual(bytes(b ^ mask[i % 4] for i, b in enumerate(body)), b"PING")
        self.assertEqual(wt.frame(2, b"x" * 200)[1], 0x80 | 126)


if __name__ == "__main__":
    unittest.main()
