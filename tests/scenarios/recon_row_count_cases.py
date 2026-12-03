"""recon 저장·재실행·불일치·날짜 경계 시험. 입력과 결과 모두 임시 Delta 폴더."""

from __future__ import annotations

import argparse
import sys
import tempfile
from datetime import date, datetime, timezone
from decimal import Decimal

sys.path.insert(0, "/app/pipelines")
import gold_check as gc  # noqa: E402
import recon_row_count as rc  # noqa: E402
import silver_check as sc  # noqa: E402
import silver_transform as st  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--contracts", default="/contracts")
    a = ap.parse_args()
    spark = SparkSession.builder.appName("recon-row-count-cases").getOrCreate()
    day, prev = date(2026, 12, 2), date(2026, 12, 1)
    at = datetime(2026, 12, 3, tzinfo=timezone.utc)
    fails = []

    def say(ok, name):
        print("PASS" if ok else "FAIL", name, flush=True)
        if not ok:
            fails.append(name)

    with tempfile.TemporaryDirectory(prefix="recon-cases-") as lake:

        def save(layer, table, rows, schema):
            spark.createDataFrame(rows, schema).write.format("delta").save(
                f"{lake}/delta/{layer}/{table}"
            )

        trace = "src_topic string, src_partition int, src_offset bigint"
        bronze_schema = (
            "kafka_topic string, kafka_partition int, kafka_offset bigint, ingest_date date"
        )
        for table, (source, _) in st.TRANSFORMS.items():
            rows = (
                [("t", 0, i, prev if i == 0 else day) for i in range(4)]
                if table == "silver_trade"
                else []
            )
            save("bronze", source, rows, bronze_schema)
            if table == "silver_trade":
                # 수신일은 12-01인데 이벤트일은 12-02인 행 1개와 그 반대 2개.
                rows = [
                    ("t", 0, i, day if i == 0 else prev, Decimal("1"), Decimal("10"))
                    for i in range(3)
                ]
                save(
                    "silver",
                    table,
                    rows,
                    trace + ", event_date date, volume decimal(38,12), notional decimal(38,14)",
                )
            elif table == "silver_orderbook":
                save("silver", table, [], trace + ", event_date date")
            else:
                save("silver", table, [], trace)
        for side in ("silver_duplicate", "silver_quarantine", "silver_excluded"):
            rows = [("bronze_trade_raw", "t", 0, 3)] if side == "silver_duplicate" else []
            save("silver", side, rows, "source_table string, " + trace)
        save(
            "gold",
            "fact_candle_1m",
            [(day, 1, Decimal("1"), Decimal("10")), (prev, 2, Decimal("2"), Decimal("20"))],
            "event_date date, trade_count bigint, volume decimal(38,12), notional decimal(38,14)",
        )
        save("gold", "fact_orderbook_1m", [], "event_date date, snapshot_count bigint")

        def stored(d):
            return (
                spark.read.format("delta")
                .load(f"{lake}/delta/gold/recon_row_count")
                .where(f"recon_date = DATE'{d}'")
                .collect()
            )

        old, _ = rc.collect_rows(spark, lake, prev, at)
        rc.write_rows(spark, lake, prev, old, a.contracts)
        before = stored(prev)
        rows, _ = rc.collect_rows(spark, lake, day, at)
        c = {(r["table_name"], r["bucket"]): r["row_count"] for r in rows}
        say(
            c["silver_trade", "bronze"] == 3
            and c["silver_trade", "silver"] == 2
            and c["silver_trade", "duplicate"] == 1,
            "기존 Silver 수신일·원천 위치 범위 재사용",
        )
        say(
            c["fact_candle_1m", "silver"] == c["fact_candle_1m", "gold"] == 1,
            "Gold는 KST 수신일과 다른 UTC event_date 범위 유지",
        )
        say(
            gc.date_scope(day, day) == "event_date BETWEEN DATE'2026-12-02' AND DATE'2026-12-02'",
            "기존 Gold 날짜 조건",
        )
        rc.write_rows(spark, lake, day, rows, a.contracts)
        say(
            len(stored(day)) == 29 and all(r.is_balanced for r in stored(day)),
            "29행 저장·0건 행 보존",
        )
        say(
            all(r.row_count == 0 for r in stored(day) if r.table_name == "silver_orderbook"),
            "빈 표의 0건 저장",
        )
        later = at.replace(hour=1)
        replay, _ = rc.collect_rows(spark, lake, day, later)
        rc.write_rows(spark, lake, day, replay, a.contracts)
        say(
            len(stored(day)) == 29 and stored(prev) == before,
            "당일 재실행 중복 없음·다른 날짜 보존",
        )
        say(all(r.run_at.hour == 1 for r in stored(day)), "재실행 run_at 갱신")

        versions = {}
        path = f"{lake}/delta/gold/fact_candle_1m"
        pinned = sc.pinned(spark, path, versions)
        spark.sql(f"UPDATE delta.`{path}` SET trade_count = 2 WHERE event_date = DATE'{day}'")
        say(
            sc.pinned(spark, path, versions).collect() == pinned.collect(),
            "같은 실행의 입력 버전 고정",
        )
        bad, _ = rc.collect_rows(spark, lake, day, later)
        rc.write_rows(spark, lake, day, bad, a.contracts)
        say(
            all(not r.is_balanced for r in stored(day) if r.table_name == "fact_candle_1m"),
            "불일치 false도 실제 저장",
        )
        say(stored(prev) == before, "불일치 덮어써도 다른 날짜 보존")
        try:
            rc.write_rows(spark, lake, prev, bad, a.contracts)
        except ValueError:
            say(stored(prev) == before, "날짜가 섞인 쓰기 거절·원본 유지")
        else:
            say(False, "날짜가 섞인 쓰기를 잘못 허용")
        try:
            sc.pinned(spark, f"{lake}/delta/gold/no_such_table")
        except Exception:
            say(True, "표 읽기 실패를 0건으로 숨기지 않음")
        else:
            say(False, "없는 표를 0건으로 잘못 처리")
    spark.stop()
    return 1 if fails else 0


if __name__ == "__main__":
    raise SystemExit(main())
