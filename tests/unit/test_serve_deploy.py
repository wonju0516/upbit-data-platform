"""노트북 화면 배포 파일 검사: 포트는 Tailscale 주소에만, 이미지·패키지는 고정."""

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LAPTOP = (ROOT / "docker/serve/laptop.yml").read_text(encoding="utf-8")
API_DF = (ROOT / "docker/serve/api.Dockerfile").read_text(encoding="utf-8")
API_REQ = (ROOT / "docker/serve/api-requirements.txt").read_text(encoding="utf-8")
COMPOSE = (ROOT / "docker/compose.yml").read_text(encoding="utf-8")


def ports(text: str) -> list[str]:
    return [p for line in re.findall(r"ports:\s*\[(.*?)\]", text) for p in line.split(",")]


class ServeDeployTest(unittest.TestCase):
    def test_ports_bind_only_to_tailscale_address(self):
        """Tailscale 주소(tailnet만) 또는 127.0.0.1(노트북 안 Prometheus만, 14 T-028)에만 연다."""
        found = ports(LAPTOP)
        self.assertEqual(len(found), 3)
        for p in found:
            self.assertRegex(p.strip(), r'^"(\$\{SERVE_BIND_IP[^}]*\}|127\.0\.0\.1):\d+:\d+"$')

    def test_all_interfaces_still_rejected(self):
        for bad in ('"8081:8000"', '"0.0.0.0:8081:8000"', '"192.168.0.5:8081:8000"'):
            self.assertNotRegex(bad, r'^"(\$\{SERVE_BIND_IP[^}]*\}|127\.0\.0\.1):\d+:\d+"$')

    def test_detects_open_port(self):
        self.assertEqual(ports('ports: ["5433:5432"]'), ['"5433:5432"'])
        self.assertNotRegex('"5433:5432"', r'^"\$\{SERVE_BIND_IP')

    def test_images_pinned_by_digest(self):
        self.assertRegex(LAPTOP, r"postgres:16\.16-bookworm@sha256:[0-9a-f]{64}")
        self.assertRegex(API_DF, r"FROM python:3\.14\.9-slim-bookworm@sha256:[0-9a-f]{64}")

    def test_every_api_package_pinned_with_hash(self):
        pkgs = [x for x in API_REQ.splitlines() if x and not x.startswith("#")]
        self.assertGreater(len(pkgs), 10)
        for line in pkgs:
            self.assertRegex(line, r"^[A-Za-z0-9_.-]+==[\w.]+ --hash=sha256:[0-9a-f]{64}$")

    def test_no_secret_values_in_files(self):
        for text in (LAPTOP, COMPOSE):
            self.assertNotRegex(text, r"postgresql://\w+:[^$@{]+@")
            self.assertNotRegex(text, r"\b100\.\d+\.\d+\.\d+\b")


if __name__ == "__main__":
    unittest.main()
