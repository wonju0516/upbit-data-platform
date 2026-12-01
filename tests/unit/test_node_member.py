import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "docker" / "node-member.sh"


@unittest.skipIf(sys.platform == "win32", "bash가 필요함")
class NodeMemberTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.net = Path(self.dir.name) / "eth0"

    def start(self, *cmd):
        env = {**os.environ, "NODE_NET_DIR": str(self.net)}
        p = subprocess.Popen(["bash", str(SCRIPT), *cmd], env=env, stderr=subprocess.PIPE)
        self.addCleanup(p.stderr.close)
        return p

    def test_exits_when_network_is_gone_and_stops_child(self):
        self.net.touch()
        mark = Path(self.dir.name) / "mark"
        p = self.start(
            "bash", "-c", f"trap 'touch {mark}; exit 0' TERM; while :; do sleep 0.2; done"
        )
        time.sleep(1)
        self.net.unlink()
        self.assertEqual(p.wait(timeout=20), 70)
        self.assertTrue(mark.exists())

    def test_keeps_running_while_network_exists(self):
        self.net.touch()
        p = self.start("sleep", "60")
        time.sleep(8)
        self.assertIsNone(p.poll())
        p.send_signal(signal.SIGTERM)
        self.assertNotEqual(p.wait(timeout=10), 70)

    def test_short_loss_is_ignored(self):
        self.net.touch()
        p = self.start("sleep", "60")
        time.sleep(1)
        self.net.unlink()
        time.sleep(2)
        self.net.touch()
        time.sleep(8)
        self.assertIsNone(p.poll())
        p.send_signal(signal.SIGTERM)
        p.wait(timeout=10)

    def test_separate_short_losses_do_not_add_up(self):
        self.net.touch()
        p = self.start("sleep", "60")
        time.sleep(1)
        for _ in range(3):
            self.net.unlink()
            time.sleep(2.2)
            self.net.touch()
            time.sleep(2.2)
        time.sleep(3)
        self.assertIsNone(p.poll())
        p.send_signal(signal.SIGTERM)
        p.wait(timeout=10)

    def test_passes_child_exit_code(self):
        self.net.touch()
        self.assertEqual(self.start("bash", "-c", "exit 7").wait(timeout=10), 7)


if __name__ == "__main__":
    unittest.main()
