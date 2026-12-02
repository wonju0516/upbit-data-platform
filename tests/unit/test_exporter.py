import json
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "docker" / "monitor"))

try:
    import exporter as ex
except ModuleNotFoundError:
    ex = None  # confluent-kafka가 없는 환경


def values(out):
    return dict(line.rsplit(" ", 1) for line in out.lines if not line.startswith("#"))


@unittest.skipIf(ex is None, "confluent-kafka 없음")
class ExporterTest(unittest.TestCase):
    def test_labels_and_type_once(self):
        out = ex.Out()
        out.add("upbit_a", 1, topic="x")
        out.add("upbit_a", 2, topic="y")
        out.add("upbit_b_total", 3)
        self.assertEqual(
            out.lines,
            [
                "# TYPE upbit_a gauge",
                'upbit_a{topic="x"} 1',
                'upbit_a{topic="y"} 2',
                "# TYPE upbit_b_total counter",
                "upbit_b_total 3",
            ],
        )

    def test_one_broken_source_does_not_hide_others(self):
        e = ex.Exporter()
        for name in ex.SOURCES:
            setattr(e, name, lambda out, n=name: out.add(f"upbit_test_{n}", 1))

        def broken(out):
            out.add("upbit_half", 1)
            raise OSError("읽기 실패")

        e.kafka = broken
        with mock.patch("builtins.print"):
            body = e.collect()
        self.assertIn('upbit_scrape_ok{source="kafka"} 0', body)
        self.assertIn('upbit_scrape_ok{source="hdfs"} 1', body)
        self.assertIn("upbit_test_spark 1", body)
        self.assertNotIn("upbit_half", body)

    def test_delta_log_listing_follows_all_pages(self):
        pages = [(["1.json", "2.json"], 1), (["3.json"], 0)]
        asked = []

        def webhdfs(path, op, startAfter):
            asked.append(startAfter)
            names, left = pages[len(asked) - 1]
            files = [{"pathSuffix": n} for n in names]
            listing = {"partialListing": {"FileStatuses": {"FileStatus": files}}}
            return json.dumps({"DirectoryListing": {**listing, "remainingEntries": left}})

        with mock.patch.object(ex, "webhdfs", webhdfs):
            got = [f["pathSuffix"] for f in ex.ls_after("/log", "0")]
        self.assertEqual((got, asked), (["1.json", "2.json", "3.json"], ["0", "2.json"]))

    def test_lag_is_end_minus_checkpoint(self):
        offsets = b'v1\n{}\n{"t":{"0":90,"1":45}}'
        with (
            mock.patch.object(ex, "ls", lambda p: [{"pathSuffix": "q"}]),
            mock.patch.object(ex, "newest_number", lambda p: 7),
            mock.patch.object(ex, "webhdfs", lambda p, op: offsets),
        ):
            out = ex.Out()
            ex.Exporter().lag(out, {("t", 0): (0, 100), ("t", 1): (0, 50)})
        self.assertEqual(values(out), {'upbit_kafka_consumer_lag{topic="t"}': "15"})

    def test_ingest_lag_counts_realtime_only(self):
        def msg(source, stream_type, sent, got):
            p = {"timestamp": sent}
            if stream_type:
                p["stream_type"] = stream_type
            body = {"source": source, "received_at_ms": got, "payload": p}
            return mock.Mock(value=lambda: json.dumps(body))

        msgs = [
            msg("upbit_ws", "REALTIME", 1000, 1040),
            msg("upbit_ws", "REALTIME", 1000, 1060),
            msg("upbit_ws", "SNAPSHOT", 1000, 18_000_000),  # 재구독 직후 마지막 상태(몇 시간 전)
            msg("upbit_rest", None, 1000, 9_000_000),  # REST로 메운 체결
        ]
        e = ex.Exporter()
        e.ends = lambda: (None, {("upbit.trade.raw", 0): (0, 4), ("ops.ingest_gap", 0): (0, 0)})
        e.read = lambda parts, ends: msgs if parts and parts[0].topic == "upbit.trade.raw" else []
        out = ex.Out()
        e.stream(out)
        v = values(out)
        self.assertEqual(v['upbit_ingest_lag_ms{type="trade",quantile="p99"}'], "60")
        self.assertEqual(v['upbit_ingest_lag_ms{type="trade",quantile="p50"}'], "60")

    def recon(self, hours, **extra):
        day = {"date": "2026-11-30", "complete": True, "checked_at": 1, "market_hour_min": 0.5}
        zero = dict.fromkeys(("rounded", "diff", "missing", "gap_missing", "gap_minutes"), 0)
        day["hours"] = {h: {**zero, **v} for h, v in hours.items()}
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "2026-11-30.json").write_text(json.dumps({**day, **extra}))
            with mock.patch.object(ex, "RECON_DIR", d):
                out = ex.Out()
                ex.Exporter().recon(out)
        return values(out)

    def test_recon_ratio_excludes_gap_and_keeps_mismatch(self):
        v = self.recon({"0": {"official": 100, "match": 80, "gap_missing": 10, "missing": 10}})
        self.assertAlmostEqual(
            float(v['upbit_recon_ratio{date="2026-11-30",complete="예"}']), 80 / 90
        )
        self.assertEqual(v['upbit_recon_missing_minutes{date="2026-11-30",complete="예"}'], "10")

    def test_recon_mostly_gap_hour_is_gray(self):
        v = self.recon({"0": {"official": 100, "match": 10, "gap_missing": 90}})
        self.assertEqual(v['upbit_recon_hour_ratio{day="d0",slot="00"}'], "-1")


class NamesTest(unittest.TestCase):
    """대시보드와 경보가 실제로 내보내는 지표 이름만 쓰는지 본다."""

    def test_dashboard_and_alerts_use_existing_metrics(self):
        code = (ROOT / "docker/monitor/exporter.py").read_text(encoding="utf-8")
        made = set(re.findall(r'"(upbit_[a-z0-9_]+)"', code))
        for key in ex.RECON_KEYS if ex else ():
            made.add(f"upbit_recon_{key.removesuffix('_minutes')}_minutes")
        for name in ("live_datanodes", "under_replicated_blocks", "missing_blocks"):
            made.add(f"upbit_hdfs_{name}")
        for name in ("corrupt_blocks", "capacity_bytes", "used_bytes", "files"):
            made.add(f"upbit_hdfs_{name}")
        if not ex:
            self.skipTest("confluent-kafka 없음")
        for path in (
            "dashboards/pipeline.json",
            "docker/monitor/grafana/provisioning/alerting/rules.yml",
        ):
            text = (ROOT / path).read_text(encoding="utf-8")
            self.assertEqual(set(re.findall(r"upbit_[a-z0-9_]+", text)) - made, set(), path)

    def test_urgent_rules_repeat_general_expression(self):
        text = (ROOT / "docker/monitor/grafana/provisioning/alerting/rules.yml").read_text(
            encoding="utf-8"
        )
        rules = dict(re.findall(r'uid: (\S+)\n.*?expr: ("(?:[^"\\]|\\.)*")', text, re.S))
        urgent = [u for u in rules if u.endswith("-urgent")]
        self.assertEqual((len(rules), len(urgent)), (31, 12))
        for u in urgent:
            self.assertEqual(rules[u], rules[u.removesuffix("-urgent")], u)


if __name__ == "__main__":
    unittest.main()
