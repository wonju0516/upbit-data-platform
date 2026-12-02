"""데이터 사전(contracts)과 실제 데이터 대조 (docs/11·12). 쓰기는 하지 않는다.

Bronze: 저장된 표의 칸·타입·빈 값. Silver: 변환을 Bronze에 돌려 본 결과의 칸·타입·빈 값·키,
건수 대사(M-003), 추적(M-002), 재현(M-019). Gold는 칸·타입만 보고(내용은 gold_check.py),
아직 없는 Gold·AI 표는 SKIP으로 찍는다.

    spark-submit /app/pipelines/contract_check.py --contracts /contracts [--date 2026-12-01]

--date를 주면 Bronze의 그 한국 날짜(ingest_date) 하나만 읽는다. 끝난 날만 받는다.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from decimal import Decimal

import check_scope
import silver_transform as st
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

FAILS: list[str] = []


def say(ok: bool, name: str, detail: str = "") -> None:
    print("PASS" if ok else "FAIL", name, detail, flush=True)
    if not ok:
        FAILS.append(name)


def norm(t: str) -> str:
    return t.upper()


def schema_check(df, table, cols) -> None:
    want = [(c["column"], norm(c["type"])) for c in cols]
    got = {f.name: norm(f.dataType.simpleString()) for f in df.schema.fields}
    bad = [f"{n}: 사전 {t} 실제 {got.get(n)}" for n, t in want if got.get(n) != t]
    say(not bad, f"{table} 칸·타입", f"{len(want)}칸 {bad[:5] if bad else ''}")


def null_check(df, table, cols) -> None:
    req = [c["column"] for c in cols if c["nullable"] == "N"]
    r = df.agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in req]).first().asDict()
    bad = {k: v for k, v in r.items() if v}
    say(not bad, f"{table} 빈 값", f"필수 {len(req)}칸 {bad if bad else ''}")


def snapshot(spark, path, day=None):
    """지금 버전으로 고정해 읽는다. 검사 도중 수집이 계속돼도 같은 데이터를 본다 (M-019).
    day가 있으면 그 ingest_date 파티션만 읽는다."""
    v = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()["version"]
    print("  버전", path.rsplit("/", 1)[-1], v, day or "전체", flush=True)
    df = spark.read.format("delta").option("versionAsOf", v).load(path)
    return (
        df if day is None else df.where(F.col("ingest_date") == F.lit(day.isoformat()).cast("date"))
    )


def fingerprint(df, names):
    """행 순서와 무관한 지문: 건수와 행 해시의 합."""
    h = F.xxhash64(*names).cast("decimal(38,0)")
    r = df.select(h.alias("h")).agg(F.count("*").alias("n"), F.sum("h").alias("s")).first()
    return r.n, r.s


def env(payload, **kw):
    e = {
        "source": "upbit_ws",
        "msg_type": "trade",
        "market": "KRW-BTC",
        "producer_id": "producer-a",
        "connection_id": "c",
        "received_at_ms": 1795800000100,
    }
    e.update(kw)
    return json.dumps(e)[:-1] + ', "payload": ' + payload + "}"


def good(**kw):
    p = {
        "code": '"KRW-BTC"',
        "sequential_id": "17958000000000000",
        "trade_timestamp": "1795800000000",
        "timestamp": "1795800000050",
        "trade_price": "84200000.0",
        "trade_volume": "1e-08",
        "ask_bid": '"BID"',
        "stream_type": '"REALTIME"',
    }
    p.update(kw)
    return "{" + ",".join(f'"{k}":{v}' for k, v in p.items() if v is not None) + "}"


def injected(spark) -> None:
    """일부러 망가뜨린 행이 정한 사유로 걸리는지 (품질 규칙이 실제로 동작하는지)."""
    cases = [
        ("ok", env(good())),
        ("SCHEMA_INVALID", "{깨진 json"),
        ("SCHEMA_INVALID", env(good(sequential_id=None))),
        ("SCHEMA_INVALID", env(good(trade_price='"abc"'))),
        ("UNKNOWN_MARKET", env(good(code='"KRW-ETH"'))),
        ("UNKNOWN_MARKET", env(good(code='"BTC-ETH"'), market="BTC-ETH")),
        ("TIMESTAMP_INVALID", env(good(trade_timestamp="1795800900000"))),
        ("PRICE_NON_POSITIVE", env(good(trade_price="0.0"))),
        ("VOLUME_NON_POSITIVE", env(good(trade_volume="-1.0"))),
        ("SIDE_INVALID", env(good(ask_bid='"X"'))),
        ("PRECISION_LOSS", env(good(trade_volume="0.1234567891"))),
        ("excluded", env(good(), producer_id="producer-t18")),
    ]
    rows = [(v, "upbit.trade.raw", 0, i) for i, (_, v) in enumerate(cases)]
    df = spark.createDataFrame(
        rows, "value_json string, kafka_topic string, kafka_partition int, kafka_offset bigint"
    )
    got = {r.src_offset: (r._reason or r._status, r.notional) for r in st.trade(df).collect()}
    bad = [(i, w, got[i][0]) for i, (w, _) in enumerate(cases) if got[i][0] != w]
    say(not bad, "불량 주입 12건", str(bad) if bad else "모두 정한 사유로 걸림")
    say(got[0][1] == Decimal("0.842"), "거래대금 정밀도", f"84200000 × 1e-08 = {got[0][1]}")
    lv = [
        {
            "ask_price": 100 + i,
            "bid_price": (99 - i) if i < 2 else 0.0,
            "ask_size": 1.0 + (i == 3),
            "bid_size": 2.0 if i < 2 else 0.0,
        }
        for i in range(30)
    ]

    def ob(units):
        return env(
            json.dumps(
                {
                    "code": "KRW-BTC",
                    "timestamp": 1795800000000,
                    "total_ask_size": 31.0,
                    "total_bid_size": 4.0,
                    "stream_type": "REALTIME",
                    "orderbook_units": units,
                }
            )
        )

    empty = [{**x, "bid_price": 0.0, "bid_size": 0.0} for x in lv]
    crossed = [{**x, "bid_price": 200.0} for x in lv]
    data = [
        (ob(u), "upbit.orderbook.raw", 0, i) for i, u in enumerate((lv, empty, lv[:29], crossed))
    ]
    o = {
        r.src_offset: r
        for r in st.orderbook(
            spark.createDataFrame(
                data,
                "value_json string, kafka_topic string, kafka_partition int, kafka_offset bigint",
            )
        ).collect()
    }
    say(
        o[0].n_bid_levels == 2
        and o[0].bid_size_l1_5 == 4
        and o[0].ask_max_level == 4
        and o[0].bid_max_level == 1
        and o[1]._status == "ok"
        and o[1].best_bid_price is None
        and o[1].spread_bps is None
        and o[1].bid_max_level is None
        and o[2]._reason == "LEVELS_INVALID"
        and o[3]._reason == "CROSSED_BOOK",
        "호가 주입 4건",
        "빈 줄·한쪽 빈 호가·29줄·역전",
    )


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", default="/data")
    ap.add_argument("--contracts", default="/contracts")
    ap.add_argument("--date", default="", help="이 한국 날짜(ingest_date) 하루만, 끝난 날만")
    ap.add_argument("--orderbook-hours", default="", help="날짜/시,... 없으면 --date 하루 전체")
    ap.add_argument("--candles-out", default="")
    ap.add_argument("--tables", default="", help="이 Silver 표만 (쉼표로 구분)")
    a = ap.parse_args()
    try:
        day = check_scope.finished_day(a.date, check_scope.today_kst()) if a.date else None
        hours = check_scope.orderbook_hours(a.orderbook_hours, day)
    except ValueError as e:
        print("범위 오류:", e, flush=True)
        return 2
    print("범위:", day or "Bronze 전체", "호가", hours or "하루 전체", flush=True)
    spark = SparkSession.builder.appName("upbit-contract-check").getOrCreate()
    with open(f"{a.contracts}/columns.tsv", encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE))
    dic: dict[str, list] = {}
    for r in rows:
        dic.setdefault(r["table"], []).append(r)
    injected(spark)
    for table, cols in dic.items():
        if cols[0]["layer"] == "bronze" and not a.tables:
            df = snapshot(spark, f"{a.lake}/delta/bronze/{table}", day)
            schema_check(df, table, cols)
            extra = set(df.columns) - {c["column"] for c in cols}
            say(not extra, f"{table} 사전에 없는 칸", str(extra) if extra else "없음")
            null_check(df, table, cols)
    for table, (src, fn) in st.TRANSFORMS.items():
        if a.tables and table not in a.tables.split(","):
            print("SKIP", table, "--tables에 없음")
            continue
        cols = dic[table]
        names = [c["column"] for c in cols]
        bronze = snapshot(spark, f"{a.lake}/delta/bronze/{src}", day)
        if table == "silver_orderbook" and hours:
            cond = F.lit(False)
            for d, hh in hours:
                cond = cond | ((F.col("ingest_date") == d) & (F.col("ingest_hour") == hh))
            bronze = bronze.where(cond)
        n_bronze = bronze.count()
        done = st.mark_duplicates(fn(bronze), table)
        schema_check(done, table, cols)
        cnt = {r._status: r["count"] for r in done.groupBy("_status").count().collect()}
        why = {
            r._reason: r["count"]
            for r in done.where("_status='quarantine'").groupBy("_reason").count().collect()
        }
        say(
            sum(cnt.values()) == n_bronze,
            f"{table} 건수 대사",
            f"Bronze {n_bronze} = {cnt} 격리사유 {why}",
        )
        ok = done.where("_status='ok'").select(*names)
        # 빠진 행 표: 사전과 같은 모양이고, 개수를 더하면 Bronze와 같은지 (M-021, G-010)
        n_side = 0
        for side, sdf in st.side_tables(done, table, src).items():
            schema_check(sdf, side, dic[side])
            null_check(sdf, side, dic[side])
            n_side += sdf.count()
        say(
            cnt.get("ok", 0) + n_side == n_bronze,
            f"{table} 빠진 행 보관",
            f"Silver {cnt.get('ok', 0)} + 따로 둔 행 {n_side} = Bronze {n_bronze}",
        )
        null_check(ok, table, cols)
        keys = [c["column"] for c in cols if c["key"] == "K"]
        dup = ok.groupBy(*keys).count().where("count>1").count()
        say(dup == 0, f"{table} 키 유일", f"{keys} 중복 {dup}")
        # 추적: 남은 행마다 원천 위치가 하나뿐이고 실제 Bronze에 있음
        ref = bronze.select(
            F.col("kafka_topic").alias("src_topic"),
            F.col("kafka_partition").alias("src_partition"),
            F.col("kafka_offset").alias("src_offset"),
        )
        lost = ok.select(*st.TRACE).join(ref, st.TRACE, "left_anti").count()
        n_ref = ok.select(*st.TRACE).distinct().count()
        say(
            lost == 0 and n_ref == cnt.get("ok", 0),
            f"{table} 추적",
            f"원천 행 {n_ref}, 못 찾음 {lost}",
        )
        # 재현: 파티션 수와 순서를 바꿔 다시 계산해도 같은 결과
        one = fingerprint(ok, names)
        spark.conf.set("spark.sql.shuffle.partitions", "37")
        shuffled = bronze.repartition(13, F.rand(99))
        two = fingerprint(
            st.mark_duplicates(fn(shuffled), table).where("_status='ok'").select(*names), names
        )
        spark.conf.unset("spark.sql.shuffle.partitions")
        say(one == two, f"{table} 재현", f"지문 {one} / {two}")
        if table == "silver_trade" and a.candles_out:
            print("  REST가 남은 체결", ok.where("stream_type='REST'").count(), flush=True)
            pick = [
                r.market
                for r in ok.groupBy("market")
                .agg(F.sum("notional").alias("k"))
                .orderBy(F.desc("k"))
                .collect()
            ]
            t = ok.where(F.col("market").isin(pick[:10] + pick[-5:]))
            t = t.withColumn("m", (F.floor(F.unix_millis("event_at") / 60000) * 60000).cast("long"))
            k = F.struct("event_at", "sequential_id")
            t.groupBy("market", "m").agg(
                F.min_by("price", k).alias("o"),
                F.max("price").alias("h"),
                F.min("price").alias("l"),
                F.max_by("price", k).alias("c"),
                F.sum("volume").cast("string").alias("v"),
            ).coalesce(1).write.mode("overwrite").option("header", True).csv(a.candles_out)
    # Gold: 칸·타입만 본다. 내용(Silver와 건수, 키, 빈 칸, 차원, 값의 앞뒤)은 gold_check.py가 본다
    for table, cols in dic.items():
        layer = cols[0]["layer"]
        if layer not in ("gold", "ai_ready"):
            continue
        path = f"{a.lake}/delta/{layer}/{table}"
        try:
            df = spark.read.format("delta").load(path)
        except Exception as e:  # 표가 없을 때 Delta가 내는 오류 종류가 여럿이라 한꺼번에 받음
            if "not a Delta table" in str(e) or "PATH_NOT_FOUND" in str(e):
                print("SKIP", table, "아직 표가 없음 (사전만 검사)", flush=True)
                continue
            raise
        schema_check(df, table, cols)
        extra = set(df.columns) - {c["column"] for c in cols}
        say(not extra, f"{table} 사전에 없는 칸", str(extra) if extra else "없음")
    print("계약 검사:", "FAIL" if FAILS else "PASS", FAILS)
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())
