import sys
import unittest
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "pipelines"))
import compact as cp  # noqa: E402

GB = 1 << 30


class CompactSafetyTest(unittest.TestCase):
    """2026-12-04 snappy 재작성(docs/14 T-017)을 다시 막는 순수 함수 시험."""

    def test_codec_matches_streaming_app(self):
        compose = (ROOT / "docker/compose.yml").read_text(encoding="utf-8")
        self.assertIn(f"spark.sql.parquet.compression.codec={cp.CODEC}", compose)

    def test_date_range_one_day_or_catch_up(self):
        d = date(2026, 12, 4)
        self.assertEqual(cp.date_range("ingest_date", d, None), "ingest_date < DATE'2026-12-04'")
        self.assertEqual(
            cp.date_range("ingest_date", d, date(2026, 12, 3)),
            "ingest_date >= DATE'2026-12-03' AND ingest_date < DATE'2026-12-04'",
        )

    def test_stale_dates_finds_only_non_zstd_partitions(self):
        root = "hdfs://upbit/lake/delta/bronze/t"
        files = [
            f"{root}/ingest_date=2026-12-01/ingest_hour=0/part-0-a.c000.snappy.parquet",
            f"{root}/ingest_date=2026-12-01/ingest_hour=1/part-0-b.c000.zstd.parquet",
            f"{root}/ingest_date=2026-12-02/ingest_hour=0/part-0-c.c000.zstd.parquet",
            f"{root}/ingest_date=2026-11-30/ingest_hour=3/part-0-d.c000.parquet",  # 압축 없음
        ]
        self.assertEqual(cp.stale_dates(files, "ingest_date"), ["2026-11-30", "2026-12-01"])
        self.assertEqual(cp.stale_dates(files[1:3], "ingest_date"), [])

    def test_growth_after_rewrite_fails(self):
        self.assertTrue(cp.grew(int(16.7 * GB), int(96.9 * GB)))  # 실제 12-04 값
        self.assertFalse(cp.grew(100, 100))
        self.assertFalse(cp.grew(0, 10))  # 합친 것이 없으면 판정하지 않음

    def test_room_counts_shared_disk_once_and_replication(self):
        # 12-06 실측: DataNode 3개 남은 공간 합 259.5G = 한 디스크 86.5G를 세 번 셈
        remaining = int(259.5 * GB)
        ok, free = cp.room(remaining, 3, int(25 * GB), 3)
        self.assertEqual(free, remaining // 3)
        self.assertFalse(ok)  # 25G x 3 + 20G > 86.5G
        ok, _ = cp.room(remaining, 3, int(14 * GB), 3)
        self.assertTrue(ok)  # 42G + 20G <= 86.5G
        self.assertFalse(cp.room(0, 0, 1, 3)[0])  # 노드 수를 못 읽어도 0으로 나누지 않음

    def test_vacuum_targets_include_gold_without_partition(self):
        dic = {
            "bronze_trade_raw": [{"layer": "bronze", "column": "ingest_date", "key": "P"}],
            "fact_candle_1m": [{"layer": "gold", "column": "x", "key": "-"}],
            "serve_x": [{"layer": "serve", "column": "x", "key": "-"}],
        }
        self.assertEqual(
            cp.vacuum_targets(dic),
            [("bronze/bronze_trade_raw", None), ("gold/fact_candle_1m", None)],
        )
        self.assertEqual(cp.targets(dic), [("bronze/bronze_trade_raw", "ingest_date")])

    def test_dv_property(self):
        self.assertEqual(
            cp.dv_sql("hdfs://x/gold/fact_candle_1m"),
            "ALTER TABLE delta.`hdfs://x/gold/fact_candle_1m` "
            "SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')",
        )
        self.assertTrue(cp.dv_on({"delta.enableDeletionVectors": "TRUE"}))
        for props in (None, {}, {"delta.enableDeletionVectors": "false"}):
            self.assertFalse(cp.dv_on(props))

    def test_gold_targets_only_partitioned_gold(self):
        dic = {
            "silver_trade": [{"layer": "silver", "column": "event_date", "key": "P"}],
            "fact_candle_1m": [{"layer": "gold", "column": "event_date", "key": "P"}],
            "dim_market": [{"layer": "gold", "column": "market", "key": "K"}],
        }
        self.assertEqual(cp.targets(dic), [("silver/silver_trade", "event_date")])
        self.assertEqual(cp.targets(dic, gold=True), [("gold/fact_candle_1m", "event_date")])

    def test_verify_uses_own_commit_not_concurrent_stream(self):
        hist = [(10, "MERGE"), (11, "OPTIMIZE"), (12, "MERGE"), (9, "OPTIMIZE")]
        self.assertEqual(cp.own_versions(hist, 10, "OPTIMIZE"), [11])
        self.assertEqual(cp.own_versions(hist, 11, "OPTIMIZE"), [])

    def test_retention_property_decides_vacuum(self):
        prop = cp.RETENTION
        self.assertFalse(cp.retention_ok({}, 24))  # 기본 7일이면 RETAIN 24가 무시된다
        self.assertFalse(cp.retention_ok(None, 24))
        self.assertFalse(cp.retention_ok({prop: "interval 7 days"}, 24))
        self.assertTrue(cp.retention_ok({prop: "interval 24 hours"}, 24))
        self.assertTrue(cp.retention_ok({prop: "INTERVAL  24 HOURS"}, 24))
        self.assertTrue(cp.retention_ok({}, 0))  # RETAIN 0은 그대로 따름
        self.assertIn("'interval 24 hours'", cp.retention_sql("hdfs://x/t", 24))
        with self.assertRaises(ValueError):
            cp.retention_value(0)

    def test_vacuum_sql(self):
        self.assertEqual(
            cp.vacuum_sql("hdfs://x/t", 0, True), "VACUUM delta.`hdfs://x/t` RETAIN 0 HOURS DRY RUN"
        )
        with self.assertRaises(ValueError):
            cp.vacuum_sql("hdfs://x/t", -1, False)


if __name__ == "__main__":
    unittest.main()
