"""계층별 건수 대사를 일별 Delta 표에 저장하는 독립 배치(G-010·011·012).

Bronze→Silver는 KST ingest_date, Silver→Gold는 기존 gold_check의 UTC event_date.
같은 날짜 인자라도 두 단계의 시간 범위는 다르며 운영 스트리밍 앱을 바꾸지 않는다.
"""

from __future__ import annotations

import argparse
import json
from datetime import date, datetime, timezone

import check_scope

SILVER = (
    "silver_trade",
    "silver_orderbook",
    "silver_ticker",
    "silver_market_status",
    "silver_ingest_gap",
)
GOLD = ("fact_candle_1m", "fact_orderbook_1m")
PARTS = ("bronze", "silver", "duplicate", "quarantine", "excluded")


def checked_count(value) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"건수는 0 이상의 정수여야 합니다: {value!r}")
    return value


def count_of(days: dict, day: date) -> int:
    # 표 읽기 실패는 여기로 오지 않는다. 정상적으로 읽은 빈 집계만 0이다.
    value = days.get(day)
    return 0 if value is None else checked_count(value[0])


def make_rows(day: date, run_at: datetime, silver: dict, gold: dict) -> list[dict]:
    rows = []

    def add(step, table, counts):
        counts = {k: checked_count(v) for k, v in counts.items()}
        ok = (
            counts["bronze"] == sum(v for k, v in counts.items() if k != "bronze")
            if step == "bronze_to_silver"
            else counts["silver"] == counts["gold"]
        )
        rows.extend(
            dict(
                step=step,
                table_name=table,
                bucket=k,
                row_count=v,
                is_balanced=ok,
                recon_date=day,
                run_at=run_at,
            )
            for k, v in counts.items()
        )

    for table in SILVER:
        add("bronze_to_silver", table, {k: silver[table][k] for k in PARTS})
    for table in GOLD:
        want, got = gold[table]
        add("silver_to_gold", table, {"silver": count_of(want, day), "gold": count_of(got, day)})
    return rows


def collect_rows(spark, lake: str, day: date, run_at: datetime):
    import gold_check as gc
    import silver_check as sc

    versions: dict = {}
    silver = {}
    for table in SILVER:
        _, _, _, n, n_b, _ = sc.count_scope(spark, lake, table, day, versions=versions)
        silver[table] = {"bronze": n_b, **n}
    days = gc.date_scope(day, day)

    def read(layer, table):
        return sc.pinned(spark, f"{lake}/delta/{layer}/{table}", versions).where(days)

    gold = gc.count_totals(
        read("silver", "silver_trade"),
        read("silver", "silver_orderbook"),
        read("gold", "fact_candle_1m"),
        read("gold", "fact_orderbook_1m"),
    )
    return make_rows(day, run_at, silver, gold), versions


def replace_predicate(day: date, rows: list[dict]) -> str:
    if not rows or any(r["recon_date"] != day for r in rows):
        raise ValueError("덮어쓸 날짜와 모든 결과 행의 recon_date가 같아야 합니다")
    return f"recon_date = DATE'{day.isoformat()}'"


def prepare_target(spark, lake: str, contracts: str):
    """집계 전 저장 대상 생성·권한 확인."""
    import silver_stream as ss

    cols = ss.read_dictionary(contracts)["recon_row_count"]
    path = f"{lake}/delta/gold/recon_row_count"
    target = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = target.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    # 기존 표가 있으면 CREATE IF NOT EXISTS만으로 쓰기 권한을 확인할 수 없다.
    parent = target
    while not fs.exists(parent):
        parent = parent.getParent()
    fs.access(parent, spark._jvm.org.apache.hadoop.fs.permission.FsAction.WRITE)
    spark.sql(ss.create_sql(path, cols))
    return cols, path


def write_rows(spark, lake: str, day: date, rows: list[dict], contracts: str):
    predicate = replace_predicate(day, rows)
    cols, path = prepare_target(spark, lake, contracts)
    names = [c["column"] for c in cols]
    schema = ", ".join(f"`{c['column']}` {c['type']}" for c in cols)
    df = spark.createDataFrame([tuple(r[n] for n in names) for r in rows], schema)
    df.coalesce(1).write.format("delta").mode("overwrite").option("replaceWhere", predicate).save(
        path
    )
    # 실제 저장된 0건·불일치 값까지 읽어 확인한다.
    got = spark.read.format("delta").load(path).where(predicate)
    fields = ["step", "table_name", "bucket", "row_count", "is_balanced"]
    want = sorted(tuple(r[n] for n in fields) for r in rows)
    if sorted(tuple(r[n] for n in fields) for r in got.select(*fields).collect()) != want:
        raise RuntimeError("저장 뒤 대사 행이 계산 결과와 다릅니다")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--lake", required=True)
    ap.add_argument("--contracts", default="/contracts")
    ap.add_argument("--date", required=True)
    a = ap.parse_args()
    try:
        day = check_scope.finished_day(a.date, check_scope.today_kst())
    except ValueError as e:
        print("범위 오류:", e, flush=True)
        return 2
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("upbit-recon-row-count").getOrCreate()
    prepare_target(spark, a.lake, a.contracts)
    rows, versions = collect_rows(spark, a.lake, day, datetime.now(timezone.utc))
    print("CALCULATED", json.dumps(rows, default=str, ensure_ascii=False), flush=True)
    print("입력 버전:", versions, flush=True)
    write_rows(spark, a.lake, day, rows, a.contracts)
    for row in rows:
        print(
            "PASS" if row["is_balanced"] else "FAIL",
            row["step"],
            row["table_name"],
            row["bucket"],
            row["row_count"],
            flush=True,
        )
    print("PASS", "recon_row_count 저장", len(rows), "행", flush=True)
    return 0 if all(r["is_balanced"] for r in rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
