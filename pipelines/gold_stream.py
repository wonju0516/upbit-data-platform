"""Gold 잡: Silver를 1분 캔들·호가 1분 요약·마켓 차원으로 만든다 (docs/11 G- 규칙).

스트리밍은 Silver에 새 커밋이 생길 때마다, 끝난 분까지 Silver에서 다시 읽어 MERGE한다.
배치에 든 행을 더하는 방식이 아니므로 같은 배치를 몇 번 실행해도 결과가 같다.
- 끝난 분: Kafka 칸마다 가장 늦은 시각을 구해, 그중 가장 이른 것에서 WATERMARK를 뺀 곳까지
- 이미 만든 분도 LOOKBACK만큼 다시 계산한다(REST로 늦게 온 체결). 값이 바뀌면 revision이 는다
- 그보다 늦은 것은 날짜 단위 다시 계산이 반영한다:
    spark-submit gold_stream.py --lake=... --from=2026-11-27 --to=2026-11-30
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import date, datetime, timedelta, timezone

import gold_transform as gt
import silver_stream as ss

UTC = timezone.utc
# 실시간 체결은 받는 데 최대 2.2초 걸렸다(540만 건, 09 M32)
WATERMARK = timedelta(seconds=10)
LOOKBACK = timedelta(minutes=10)
# 한 칸에 새 데이터가 없으면 이만큼 기다린 뒤 나머지 칸만 보고 나아간다
STALL = timedelta(minutes=30)
# 밀렸을 때 한 배치가 처리할 최대 시간 폭
MAX_SPAN = timedelta(hours=2)
FACTS = {"fact_candle_1m": "silver_trade", "fact_orderbook_1m": "silver_orderbook"}
DIMS = ["dim_market", "dim_date", "dim_time_minute"]
# 값이 바뀌었는지 볼 때 빼는 칸 (G-007)
META = {"revision", "computed_by"}
DATES = (date(2026, 11, 1), date(2027, 12, 31))


# Silver를 다른 곳에서 읽을 때만 채운다 (시험: --source)
SOURCE: dict[str, str] = {}
# 다시 계산 동안 Silver 표 버전을 고정한다: 계산·검사가 같은 시점을 본다(14 T-046). 스트림은 안 씀
PIN: dict[str, int] = {}
SILVER_INPUTS = ("silver_trade", "silver_orderbook", "silver_ingest_gap", "silver_market_status")


def silver_path(lake: str, table: str) -> str:
    return f"{SOURCE.get(lake, lake)}/delta/silver/{table}"


def silver(spark, lake: str, table: str):
    r = spark.read.format("delta")
    p = silver_path(lake, table)
    if p in PIN:
        r = r.option("versionAsOf", PIN[p])
    return r.load(p)


def gold_path(lake: str, table: str) -> str:
    return f"{lake}/delta/gold/{table}"


def gold(spark, lake: str, table: str):
    return spark.read.format("delta").load(gold_path(lake, table))


def floor_minute(t: datetime) -> datetime:
    return t.replace(second=0, microsecond=0)


def utc(t: datetime) -> datetime:
    """Spark가 돌려주는 시각(드라이버 시간대의 naive 값)을 UTC로."""
    return t.astimezone(UTC)


# 다시 계산에서 원본에 없는 대상 행을 지울 표시(소스에만 있는 칸)
GONE = "_gone"


def merge_sql(target: str, view: str, names, keys, near: str = "", delete: bool = False) -> str:
    """MERGE 문. delete면 소스의 GONE 표시 행을 지운다.

    WHEN NOT MATCHED BY SOURCE를 쓰면 Delta가 표 전체를 읽은 것으로 기록해, 다른 날짜 칸에
    쓰는 실시간 스트림과 충돌한다(14 T-039). 그래서 지울 행을 소스에 표시해 MATCHED로 지운다.
    """
    on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys) + (f" AND {near}" if near else "")
    vals = [c for c in names if c not in keys]
    diff = " OR ".join(f"NOT (t.`{c}` <=> s.`{c}`)" for c in vals if c not in META)
    sets = ", ".join(
        f"t.`{c}` = t.`{c}` + 1" if c == "revision" else f"t.`{c}` = s.`{c}`" for c in vals
    )
    if not delete:
        return (
            f"MERGE INTO {target} t USING {view} s ON {on} "
            f"WHEN MATCHED AND ({diff}) THEN UPDATE SET {sets} "
            "WHEN NOT MATCHED THEN INSERT *"
        )
    cols = ", ".join(f"`{c}`" for c in names)
    src = ", ".join(f"s.`{c}`" for c in names)
    return (
        f"MERGE INTO {target} t USING {view} s ON {on} "
        f"WHEN MATCHED AND s.`{GONE}` THEN DELETE "
        # 표시가 NULL이면 DELETE를 건너뛰고 NULL 값으로 덮어쓸 수 있어 막는다
        # (지금 merge는 참·거짓만 씀)
        f"WHEN MATCHED AND NOT s.`{GONE}` AND ({diff}) THEN UPDATE SET {sets} "
        f"WHEN NOT MATCHED AND NOT s.`{GONE}` THEN INSERT ({cols}) VALUES ({src})"
    )


def merge(spark, df, table: str, lake: str, names, keys, near: str = "", delete: str = "") -> None:
    """df를 Gold 표에 MERGE. delete(대상 조건)가 있으면 그 범위에서 df에 없는 행을 지운다."""
    view = f"src_{table}"
    path = gold_path(lake, table)
    src = df.select(*names)
    if delete:
        from pyspark.sql import functions as F

        old = spark.read.format("delta").load(path).alias("t").where(delete).select(*keys)
        gone = old.join(src.select(*keys), keys, "left_anti").withColumn(GONE, F.lit(True))
        src = src.withColumn(GONE, F.lit(False)).unionByName(gone, allowMissingColumns=True)
    src.createOrReplaceTempView(view)
    spark.sql(merge_sql(f"delta.`{path}`", view, names, keys, near, bool(delete)))


def cols(dic, table: str, key: str = "") -> list[str]:
    return [c["column"] for c in dic[table] if not key or c["key"] == key]


def update_dim_market(spark, lake: str, dic) -> None:
    df = gt.dim_market(silver(spark, lake, "silver_market_status"))
    merge(spark, df, "dim_market", lake, cols(dic, "dim_market"), ["market_sk"])


def create_tables(spark, lake: str, dic) -> None:
    for t in [*DIMS, *FACTS]:
        spark.sql(ss.create_sql(gold_path(lake, t), dic[t]))
    fixed = {"dim_date": gt.dim_date(spark, *DATES), "dim_time_minute": gt.dim_time_minute(spark)}
    for t, df in fixed.items():
        merge(spark, df.coalesce(1), t, lake, cols(dic, t), cols(dic, t, "K"))


_started: dict[str, datetime] = {}


def started_at(spark, lake: str) -> datetime:
    """수집을 시작한 시각. 그 앞 분은 접속할 때 받은 마지막 체결만 있어 공백으로 본다 (G-004)."""
    if lake in _started:
        return _started[lake]
    t = silver(spark, lake, "silver_trade")
    first = t.agg({"event_date": "min"}).first()[0]
    if first is None:
        return datetime(1970, 1, 1, tzinfo=UTC)
    got = t.where(f"event_date = DATE'{first}'").agg({"received_at": "min"}).first()[0]
    _started[lake] = utc(got)
    return _started[lake]


def write_range(
    spark, table: str, lake: str, dic, lo, hi, by: str, replace: bool, target: str = ""
) -> None:
    """[lo, hi)를 Silver에서 다시 만들어 MERGE. target이 있으면 그 lake의 표에 쓴다(WAP 임시 표).

    차원·직전 분은 늘 lake(운영)에서 읽는다. 실시간 스트림은 target 없이 부른다.
    """
    from pyspark.sql import functions as F

    last = (hi - timedelta(microseconds=1)).date()
    days = f"event_date BETWEEN DATE'{lo.date()}' AND DATE'{last}'"
    dim = gold(spark, lake, "dim_market")
    src = silver(spark, lake, FACTS[table]).where(days)
    if table == "fact_candle_1m":
        before = lo - timedelta(minutes=1)
        prev = gold(spark, lake, table).where(
            (F.col("event_date") == F.lit(before.date())) & (F.col("minute_start") == F.lit(before))
        )
        df = gt.candles(
            src,
            prev,
            silver(spark, lake, "silver_ingest_gap"),
            gt.last_listed(silver(spark, lake, "silver_market_status")),
            dim,
            lo,
            hi,
            started_at(spark, lake),
            by,
        )
    else:
        df = gt.orderbook_1m(src, dim, lo, hi)
    span = (
        f"t.{days} AND t.minute_start >= timestamp_seconds({int(lo.timestamp())}) "
        f"AND t.minute_start < timestamp_seconds({int(hi.timestamp())})"
    )
    names, keys = cols(dic, table), cols(dic, table, "K")
    merge(spark, df, table, target or lake, names, keys, span, span if replace else "")


# 다시 계산 WAP(notes/09 4절): 임시 표에 쓰고(Write) 검사하고(Audit)
# 통과하면 그날 칸만 바꾼다(Publish).
# 검사에 걸리면 운영 표는 그대로 두고 실패로 끝난다(일일 배치 실패 알림).
STAGING = "staging"


def staging_lake(lake: str, run: str) -> str:
    return f"{lake}/{STAGING}/recompute_{run}"


def decide(problems: list, same: bool) -> str:
    """refused: 검사에 걸림, same: 운영과 같아 바꿀 것 없음, publish: 그날 칸을 바꿈."""
    if problems:
        return "refused"
    return "same" if same else "publish"


def day_sum(df, day: date) -> tuple:
    """그날 칸의 (행 수, 모든 칸 xxhash64 합). compact.py --verify와 같은 방식."""
    from pyspark.sql import functions as F

    d = df.where(F.col("event_date") == F.lit(day))
    h = F.xxhash64(*sorted(d.columns)).cast("decimal(38,0)")
    return tuple(d.agg(F.count("*"), F.sum(h)).first())


# 임시 표에 있으면 안 되는 행(SQL 조건). 하나라도 있으면 거절한다(14 T-049).
# 빈 값은 임시 표도 데이터 사전의 NOT NULL로 만들므로(create_sql) 쓰는 단계에서 Delta가 막는다.
BAD_ROWS = {
    "fact_candle_1m": {
        "고가가 시가·종가보다 낮음(G-002)": "high < greatest(open, close)",
        "저가가 시가·종가보다 높음(G-002)": "low > least(open, close)",
        "매수+매도 수량이 거래량과 다름(M-009)": "buy_volume + sell_volume != volume",
        "음수 수량·대금·건수": "volume < 0 OR notional < 0 OR trade_count < 0",
        "채운 분 표시와 체결 수가 맞지 않음(G-003)": "is_filled != (trade_count = 0)",
    },
    "fact_orderbook_1m": {"호가 없는 분의 행(G-009)": "snapshot_count < 1"},
}


def bad_row_problems(counts: dict) -> list[str]:
    """{설명: 걸린 행 수} → 문제 목록(0이 아닌 것만)."""
    return [f"{what} {n}행" for what, n in counts.items() if n]


def date_range_error(first: date, last: date) -> str:
    """--from이 --to보다 뒤면 아무 날도 안 돌고 성공으로 끝나므로 막는다."""
    return f"--from {first}가 --to {last}보다 뒤" if first > last else ""


def audit(spark, lake: str, table: str, staged, day: date, dic) -> list[str]:
    """임시 표 검사. 걸린 것의 설명 목록(비면 통과)."""
    import gold_check as gc
    from pyspark.sql import functions as F

    problems = []
    if sorted(staged.columns) != sorted(cols(dic, table)):
        problems.append("칸이 데이터 사전과 다름")
    if staged.where(F.col("event_date") != F.lit(day)).limit(1).count():
        problems.append("그날 밖의 행이 있음")
    d = staged.where(F.col("event_date") == F.lit(day))
    if d.groupBy(*cols(dic, table, "K")).count().where("count > 1").limit(1).count():
        problems.append("키 중복")
    src = silver(spark, lake, FACTS[table]).where(F.col("event_date") == F.lit(day))
    if table == "fact_candle_1m":  # G-010: Silver 체결 수·수량·대금 = 캔들 합
        n, v, w = F.count("*"), F.sum("volume"), F.sum("notional")
        want = gc.by_day(src, n, v, w).get(day)
        got = gc.by_day(d.where("trade_count > 0"), F.sum("trade_count"), v, w).get(day)
    else:  # G-012: Silver 호가 수 = snapshot_count 합
        want = gc.by_day(src, F.count("*")).get(day)
        got = gc.by_day(d, F.sum("snapshot_count")).get(day)
    if want != got:
        problems.append(f"G-010/G-012 Silver {want} != Gold {got}")
    rules = BAD_ROWS[table]
    row = d.agg(*[F.sum(F.expr(f"int({c})")).alias(f"r{i}") for i, c in enumerate(rules.values())])
    got_bad = row.first()
    problems += bad_row_problems({w: got_bad[i] or 0 for i, w in enumerate(rules)})
    return problems


def recompute_wap(
    spark, table: str, lake: str, dic, day: date, run: str, before_audit=None
) -> dict:
    """그날을 임시 표에 다시 계산 → 검사 → 통과하고 달라졌으면 운영 표 그날 칸만 바꾼다.

    before_audit는 시험용(임시 표를 일부러 망가뜨림).
    """
    from pyspark.sql import functions as F

    lo = datetime(day.year, day.month, day.day, tzinfo=UTC)
    stage = staging_lake(lake, run)
    sp, prod = gold_path(stage, table), gold_path(lake, table)
    jvm = spark._jvm.org.apache.hadoop.fs.Path(stage)
    fs = jvm.getFileSystem(spark._jsc.hadoopConfiguration())
    try:
        for t in SILVER_INPUTS:
            p = silver_path(lake, t)
            PIN[p] = spark.sql(f"DESCRIBE HISTORY delta.`{p}` LIMIT 1").first()["version"]
        _started.pop(lake, None)
        spark.sql(ss.create_sql(sp, dic[table]))
        # 운영 그날 칸을 그대로 옮긴 뒤 같은 MERGE를 하므로 revision은 바뀐 행만 오른다(G-007)
        gold(spark, lake, table).where(F.col("event_date") == F.lit(day)).write.format(
            "delta"
        ).mode("append").save(sp)
        write_range(
            spark, table, lake, dic, lo, lo + timedelta(days=1), "daily_recompute", True, stage
        )
        if before_audit is not None:
            before_audit(sp)
        staged = spark.read.format("delta").load(sp)
        problems = audit(spark, lake, table, staged, day, dic)
        same = not problems and day_sum(staged, day) == day_sum(gold(spark, lake, table), day)
        what = decide(problems, same)
        if what == "publish":
            staged.where(F.col("event_date") == F.lit(day)).write.format("delta").mode(
                "overwrite"
            ).option("replaceWhere", f"event_date = DATE'{day}'").save(prod)
        pins = {t: PIN[silver_path(lake, t)] for t in SILVER_INPUTS}
        return {"wap": what, "problems": problems, "silver_versions": pins}
    finally:
        for t in SILVER_INPUTS:
            PIN.pop(silver_path(lake, t), None)
        fs.delete(jvm, True)


_parts: dict[tuple[str, str], set[int]] = {}


def next_range(spark, table: str, lake: str):
    """이번에 만들 [lo, hi). 새로 끝난 분이 없으면 None."""
    from pyspark.sql import functions as F

    src = silver(spark, lake, FACTS[table])
    g = gold(spark, lake, table)
    day = g.agg({"event_date": "max"}).first()[0]
    if day is None:
        day = src.agg({"event_date": "min"}).first()[0]
        if day is None:
            return None
        first = src.where(f"event_date = DATE'{day}'").agg({"event_at": "min"}).first()[0]
        done = floor_minute(utc(first))
    else:
        last = g.where(f"event_date = DATE'{day}'").agg({"minute_start": "max"}).first()[0]
        done = utc(last) + timedelta(minutes=1)
    tops = (
        src.where((F.col("event_date") >= F.lit(done.date())) & (F.col("event_at") >= F.lit(done)))
        .groupBy("src_partition")
        .agg(F.max("event_at").alias("top"), F.min("event_at").alias("low"))
        .collect()
    )
    if not tops:
        return None
    known = _parts.setdefault((lake, table), set())
    if not known:
        day = src.agg({"event_date": "max"}).first()[0]
        rows = src.where(f"event_date = DATE'{day}'").select("src_partition").distinct().collect()
        known.update(r.src_partition for r in rows)
    known.update(r.src_partition for r in tops)
    ends = [utc(r.top) for r in tops]
    late = len(known) > len(tops)
    if late:
        # 늦은 칸이 있는데 나머지 칸만 보고 닫으면, 뒤늦게 온 그 칸의 체결이 빠진다
        ends.append(max(ends) - STALL)
    elif table != "fact_candle_1m":
        # 빈 분을 채우지 않는 표는 만들 행이 없는 구간에서 멈추지 않게 다음 데이터로 건너뛴다
        done = max(done, floor_minute(utc(min(r.low for r in tops))))
    hi = min(floor_minute(min(ends) - WATERMARK), done + MAX_SPAN)
    if hi <= done:
        return None
    return done - LOOKBACK, done, hi


def write_batch(batch, batch_id: int, table: str, lake: str, dic) -> None:
    spark = batch.sparkSession
    t0 = time.time()
    if table == "dim_market":
        update_dim_market(spark, lake, dic)
        out = {}
    else:
        r = next_range(spark, table, lake)
        if r is None:
            return
        lo, done, hi = r
        write_range(spark, table, lake, dic, lo, hi, "stream", False)
        out = {"from": done.isoformat(), "to": hi.isoformat()}
    out = {"table": table, "batch": batch_id, "seconds": round(time.time() - t0, 1), **out}
    print(f"GOLD {json.dumps(out)}\n", end="", flush=True)


def start(spark, table: str, lake: str, dic, trigger: dict):
    src = FACTS.get(table, "silver_market_status")
    return (
        spark.readStream.format("delta")
        .option("skipChangeCommits", "true")
        .load(f"{lake}/delta/silver/{src}")
        # 배치에 든 행은 쓰지 않고 새 커밋이 왔다는 신호로만 쓴다
        .writeStream.foreachBatch(lambda b, i: write_batch(b, i, table, lake, dic))
        .option("checkpointLocation", f"{lake}/checkpoints/gold/{table}")
        .trigger(**trigger)
        .queryName(table)
        .start()
    )


def finished(d: date, now: datetime) -> bool:
    """UTC 날짜 d가 끝나고 1시간이 지났는가(run_checks finished_before와 같은 기준)."""
    end = datetime(d.year, d.month, d.day, tzinfo=UTC) + timedelta(days=1)
    return end <= now - timedelta(hours=1)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--lake", required=True)
    ap.add_argument("--source", default="", help="Silver를 읽을 곳 (기본: --lake)")
    ap.add_argument("--contracts", default="/app/contracts")
    ap.add_argument("--from", dest="first", type=date.fromisoformat, required=True, help="UTC 날짜")
    ap.add_argument("--to", dest="last", type=date.fromisoformat, required=True, help="이 날까지")
    ap.add_argument("--tables", default=",".join(FACTS))
    a = ap.parse_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("upbit-gold-recompute").getOrCreate()
    dic = ss.read_dictionary(a.contracts)
    SOURCE[a.lake] = a.source or a.lake
    create_tables(spark, a.lake, dic)
    # 스트리밍 앱이 채우는 표라, 처음 만들 때만 여기서 채운다
    if gold(spark, a.lake, "dim_market").isEmpty():
        update_dim_market(spark, a.lake, dic)
    if err := date_range_error(a.first, a.last):
        print(f"FAIL {err}", flush=True)
        return 1
    # 직접 실행해도 끝나지 않은 날은 다시 계산하지 않는다(스트림이 쓰는 중, 12-15 후속 검토)
    if not finished(a.last, datetime.now(UTC)):
        print(f"FAIL {a.last}는 UTC 날짜가 끝나고 1시간이 지나지 않음", flush=True)
        return 1
    for t in a.tables.split(","):
        d = a.first
        while d <= a.last:
            t0 = time.time()
            res = recompute_wap(spark, t, a.lake, dic, d, f"{t}_{d}_{int(t0)}")
            n = gold(spark, a.lake, t).where(f"event_date = DATE'{d}'").count()
            out = {"table": t, "date": str(d), "rows": n, "seconds": round(time.time() - t0, 1)}
            print(f"GOLD {json.dumps({**out, **res}, ensure_ascii=False)}\n", end="", flush=True)
            if res["wap"] == "refused":
                print(f"FAIL WAP 검사에 걸려 운영 표를 바꾸지 않음: {t} {d} {res['problems']}")
                return 1
            d += timedelta(days=1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
