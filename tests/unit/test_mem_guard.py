import unittest

from tools.mem_guard import LIMIT, OK, UNREADABLE, judge, parse_available_mb, parse_commit_pct


class Parse(unittest.TestCase):
    def test_available(self):
        self.assertEqual(parse_available_mb("MemTotal: 1 kB\nMemAvailable:  2097152 kB\n"), 2048)

    def test_missing_or_empty_is_error(self):
        for bad in ("", "MemTotal: 1 kB\n", "MemAvailable: \\$2 kB\n"):
            with self.assertRaises(ValueError):
                parse_available_mb(bad)

    def test_commit(self):
        self.assertEqual(parse_commit_pct("84\r\n"), 84)
        for bad in ("", "abc", "0", "101"):
            with self.assertRaises(ValueError):
                parse_commit_pct(bad)


class Judge(unittest.TestCase):
    def test_limits(self):
        self.assertEqual(judge((89, 2048), 0, 90, 2048), OK)
        self.assertEqual(judge((90, 9000), 0, 90, 2048), LIMIT)
        self.assertEqual(judge((50, 2047), 0, 90, 2048), LIMIT)

    def test_unreadable_is_not_ok_forever(self):
        self.assertEqual(judge(None, 2, 90, 2048), OK)
        self.assertEqual(judge(None, 3, 90, 2048), UNREADABLE)


class SampleFileTest(unittest.TestCase):
    """Windows 쪽 샘플 파일(14 T-026): 새 값만 쓰고, 낡거나 깨진 값은 직접 읽기로 넘긴다."""

    def test_fresh_stale_and_broken(self):
        from tools import mem_guard as mg

        self.assertEqual(mg.parse_sample("1000 87", now=1010), 87)
        self.assertIsNone(mg.parse_sample("1000 87", now=1031))  # 30초 넘음
        self.assertIsNone(mg.parse_sample("1000 87", now=990))  # 미래(시계 어긋남)
        self.assertIsNone(mg.parse_sample("", now=1000))
        self.assertIsNone(mg.parse_sample("1000", now=1000))
        self.assertIsNone(mg.parse_sample("x 87", now=1000))
        self.assertIsNone(mg.parse_sample("1000 0", now=1000))  # 0%는 틀린 값 → 직접 읽기


if __name__ == "__main__":
    unittest.main()
