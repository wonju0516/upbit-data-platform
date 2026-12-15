"""Gold 다시 계산 충돌 시험(14 T-039): 지난 날 다시 계산이 다른 날 칸의 실시간 MERGE와 부딪히는지.

운영 표는 속성만 읽는다. 시험 경로(hdfs /tmp)에 작은 표를 만들고, 한 스레드가 운영 스트림처럼
D2 칸에 계속 MERGE하는 동안 다른 스레드가 D1 칸을 날짜 단위로 다시 계산한다.
옛 방식(WHEN NOT MATCHED BY SOURCE)과 지금 gold_stream.merge를 같은 조건으로 돌려 충돌 수를 센다.
지금 방식은 충돌 0이어야 하고, 지우기·revision 결과가 옛 방식과 같아야 한다.
끝나면 시험 경로를 지운다.
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, "/app/pipelines")
import gold_stream as gs  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

UTC = timezone.utc
D1, D2 = date(2026, 1, 1), date(2026, 1, 3)
NAMES = ["market", "minute_start", "event_date", "v", "revision", "computed_by"]
KEYS = ["market", "minute_start"]
MARKETS = [f"KRW-T{i}" for i in range(4)]
SCHEMA = (
    "market STRING, minute_start TIMESTAMP, event_date DATE, v DOUBLE, "
    "revision INT, computed_by STRING"
)
KEEP_PROPS = ("delta.enableDeletionVectors", "delta.deletedFileRetentionDuration")


def span(day: date) -> str:
    lo = datetime(day.year, day.month, day.day, tzinfo=UTC)
    hi = lo + timedelta(days=1)
    return (
        f"t.event_date BETWEEN DATE'{day}' AND DATE'{day}' "
        f"AND t.minute_start >= timestamp_seconds({int(lo.timestamp())}) "
        f"AND t.minute_start < timestamp_seconds({int(hi.timestamp())})"
    )


def rows(day: date, minutes: range, v: float, by: str) -> list:
    base = datetime(day.year, day.month, day.day, tzinfo=UTC)
    return [(m, base + timedelta(minutes=i), day, v + i, 0, by) for m in MARKETS for i in minutes]


def setup(spark, path: str, props: str) -> None:
    data = rows(D1, range(0, 30), 1.0, "stream") + rows(D2, range(0, 5), 1.0, "stream")
    df = spark.createDataFrame(data, SCHEMA)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy(
        "event_date"
    ).save(path)
    if props:
        spark.sql(f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES ({props})")


def recompute_source(spark):
    # D1: 0~9분 그대로, 10~19분 값 바뀜, 20~29분은 원본에 없음(지울 것), 30~34분 새로 생김
    data = (
        rows(D1, range(0, 10), 1.0, "stream")
        + rows(D1, range(10, 20), 100.0, "daily_recompute")
        + rows(D1, range(30, 35), 1.0, "daily_recompute")
    )
    return spark.createDataFrame(data, SCHEMA)


def old_recompute(spark, df, path: str) -> None:
    """고치기 전 gold_stream.merge(replace=True)와 같은 문장: NOT MATCHED BY SOURCE로 지움."""
    df.select(*NAMES).createOrReplaceTempView("src_old")
    sql = gs.merge_sql(f"delta.`{path}`", "src_old", NAMES, KEYS, span(D1), False)
    spark.sql(sql + f" WHEN NOT MATCHED BY SOURCE AND {span(D1)} THEN DELETE")


def new_recompute(spark, df, path: str) -> None:
    """지금 gold_stream.merge(replace=True와 같은 인자)."""
    real = gs.gold_path
    gs.gold_path = lambda lake, table: path
    try:
        gs.merge(spark, df, "conflict", "", NAMES, KEYS, span(D1), span(D1))
    finally:
        gs.gold_path = real


def live_merge(spark, df, path: str) -> None:
    """운영 스트림과 같은 MERGE(지우기 없음)로 D2 칸에 쓴다."""
    df.select(*NAMES).createOrReplaceTempView("src_live")
    spark.sql(gs.merge_sql(f"delta.`{path}`", "src_live", NAMES, KEYS, span(D2), False))


def is_conflict(e: Exception) -> bool:
    s = str(e)
    return "ConcurrentAppend" in s or "DELTA_CONCURRENT" in s


def run_variant(spark, path: str, props: str, variant: str, tries: int) -> dict:
    setup(spark, path, props)
    stop = threading.Event()
    live = {"live_writes": 0, "live_errors": 0}

    def stream():
        k = 5
        while not stop.is_set():
            df = spark.createDataFrame(rows(D2, range(k - 2, k + 1), float(k), "stream"), SCHEMA)
            try:
                live_merge(spark, df, path)
                live["live_writes"] += 1
            except Exception:  # noqa: BLE001  스트림 쪽 실패도 센다
                live["live_errors"] += 1
            k += 1

    t = threading.Thread(target=stream, daemon=True)
    t.start()
    run = old_recompute if variant == "old" else new_recompute
    conflicts = done = 0
    for _ in range(tries):
        try:
            run(spark, recompute_source(spark), path)
            done += 1
        except Exception as e:  # noqa: BLE001
            if not is_conflict(e):
                stop.set()
                raise
            conflicts += 1
    stop.set()
    t.join()
    return {"variant": variant, "recompute_ok": done, "conflicts": conflicts, **live}


def d1_state(spark, path: str) -> list:
    q = (
        f"SELECT market, minute_start, v, revision FROM delta.`{path}` "
        f"WHERE event_date = DATE'{D1}'"
    )
    return sorted(tuple(r) for r in spark.sql(q).collect())


def semantics(spark, path: str, props: str) -> dict:
    """같은 다시 계산을 옛 방식·지금 방식으로 한 번씩(동시 쓰기 없이) 해 D1 결과를 비교."""
    out = {}
    for variant, run in (("old", old_recompute), ("new", new_recompute)):
        setup(spark, path, props)
        run(spark, recompute_source(spark), path)
        out[variant] = d1_state(spark, path)
    new = out["new"]
    minutes = [r[1].minute + 60 * r[1].hour for r in new]
    return {
        "same_as_old": out["old"] == new,
        "rows": len(new),
        "expected_rows": len(MARKETS) * 25,
        "deleted_gone": not any(20 <= m < 30 for m in minutes),
        "revision_changed": sorted({r[3] for r in new if r[2] >= 100}),
        "revision_same": sorted({r[3] for r in new if r[2] < 100}),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True, help="운영 Gold(표 속성만 읽음)")
    ap.add_argument("--tries", type=int, default=8)
    ap.add_argument("--out", default="hdfs://upbit/tmp/gold_conflict")
    a = ap.parse_args()
    spark = SparkSession.builder.appName("gold-conflict-cases").getOrCreate()
    got = spark.sql(f"SHOW TBLPROPERTIES delta.`{gs.gold_path(a.lake, 'fact_candle_1m')}`")
    props = ", ".join(f"'{p[0]}' = '{p[1]}'" for p in got.collect() if p[0] in KEEP_PROPS)
    path = f"{a.out}/t"
    try:
        sem = semantics(spark, path, props)
        old = run_variant(spark, path, props, "old", a.tries)
        new = run_variant(spark, path, props, "new", a.tries)
    finally:
        hp = spark._jvm.org.apache.hadoop.fs.Path(a.out)
        hp.getFileSystem(spark._jsc.hadoopConfiguration()).delete(hp, True)
    ok = (
        sem["same_as_old"]
        and sem["deleted_gone"]
        and sem["rows"] == sem["expected_rows"]
        and sem["revision_changed"] == [1]
        and sem["revision_same"] == [0]
        and new["conflicts"] == 0
        and new["recompute_ok"] == a.tries
        and new["live_writes"] > 0
        and new["live_errors"] == 0  # 스트림 쪽이 지면 운영에서는 저장 앱이 다시 시작한다
    )
    res = {"ok": ok, "props": props, "semantics": sem, "old": old, "new": new}
    print("RESULT " + json.dumps(res, default=str), flush=True)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
