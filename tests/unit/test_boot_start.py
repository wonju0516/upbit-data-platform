"""tools/boot_start.py의 고르기 함수 시험. Docker를 쓰지 않는다."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import boot_start as bs  # noqa: E402


def c(name, status="exited", policy="unless-stopped", error=""):
    return {
        "Name": "/" + name,
        "State": {"Status": status, "Error": error},
        "HostConfig": {"RestartPolicy": {"Name": policy}},
    }


class PickTest(unittest.TestCase):
    def test_only_failed_to_start_with_restart_policy(self):
        got = bs.to_start(
            [
                c("upbit-datanode-1", error="error mounting ... not a directory"),
                c("upbit-spark-worker-1", policy="always", error="error mounting"),
                c("upbit-nightlog"),  # 사람이 멈춤: 오류 없음 → 그대로
                c("docker-hdfs-init-1", policy="no", error="x"),  # 한 번만 도는 것 → 그대로
                c("upbit-kafka-1", status="running", error="old"),  # 켜져 있음 → 그대로
            ]
        )
        self.assertEqual(got, ["upbit-datanode-1", "upbit-spark-worker-1"])

    def test_empty(self):
        self.assertEqual(bs.to_start([]), [])


if __name__ == "__main__":
    unittest.main()
