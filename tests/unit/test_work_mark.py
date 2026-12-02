import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))

import work_mark  # noqa: E402


class WorkMarkTest(unittest.TestCase):
    def test_start_show_stop(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "ops" / "work.json"
            self.assertEqual(work_mark.main(["start", "Claude: verify.sh", "--file", str(f)]), 0)
            self.assertEqual(json.loads(f.read_text())["what"], "Claude: verify.sh")
            self.assertEqual(work_mark.main(["stop", "--file", str(f)]), 0)
            self.assertFalse(f.exists())

    def test_empty_description_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "work.json"
            self.assertEqual(work_mark.main(["start", "  ", "--file", str(f)]), 2)
            self.assertFalse(f.exists())

    def test_stop_without_mark(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertFalse(work_mark.stop(Path(d) / "work.json"))


if __name__ == "__main__":
    unittest.main()
