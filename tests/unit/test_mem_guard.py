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


if __name__ == "__main__":
    unittest.main()
