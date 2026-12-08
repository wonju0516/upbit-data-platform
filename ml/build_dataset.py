"""학습셋 만들기(PC Spark): dev Gold → features/v1·v2 피처·라벨·시간순 나누기 → train_dataset.

마켓은 앞 60% 시간(train 안쪽)의 거래대금으로만 고른다(시험 기간 정보가 선택에 안 섞이게).
결과는 Delta {lake}/delta/ai_ready/train_dataset(04 6.3절)와, 노트북 학습에 보낼 Parquet 한 파일
(/ml-out/<버전>/)으로 남긴다. 모델은 여기서 학습하지 않는다(학습은 노트북, 09 서버 배치).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sys
import time
from datetime import date, datetime, timezone

sys.path.insert(0, "/app/features")
sys.path.insert(0, "/app/ml")
import plan  # noqa: E402
import v1  # noqa: E402
import v2  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

UTC = timezone.utc


def pinned(spark, path):
    v = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()["version"]
    return spark.read.format("delta").option("versionAsOf", v).load(path), v


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    ap.add_argument("--to", dest="end", type=date.fromisoformat, required=True)
    ap.add_argument("--markets", type=int, default=15)
    ap.add_argument("--out", default="/ml-out")
    ap.add_argument("--feature-version", choices=("v1", "v2"), default="v1")
    ap.add_argument(
        "--select-until",
        type=date.fromisoformat,
        help="후보 마켓을 이 UTC 날짜 전 거래대금으로만 고름(첫 시험 날 이하)",
    )
    a = ap.parse_args()
    fv = v2 if a.feature_version == "v2" else v1
    t_all = time.time()
    version = f"ds-{datetime.now(UTC):%Y%m%d-%H%M}"
    spark = SparkSession.builder.appName("ml-build-dataset").getOrCreate()
    cpath, opath = (f"{a.lake}/delta/gold/{t}" for t in ("fact_candle_1m", "fact_orderbook_1m"))
    cand, cver = pinned(spark, cpath)
    ob, over = pinned(spark, opath)
    span = (F.col("event_date") >= F.lit(a.start)) & (F.col("event_date") <= F.lit(a.end))
    cand, ob = cand.where(span), ob.where(span)

    sel_end = plan.selection_end(a.start, a.end)
    if a.select_until:
        sel_end = min(sel_end, datetime(*a.select_until.timetuple()[:3], tzinfo=UTC))
    notional = {
        r.market: float(r.n or 0)
        for r in cand.where(F.col("minute_start") < F.lit(sel_end))
        .groupBy("market")
        .agg(F.sum("notional").alias("n"))
        .collect()
    }
    markets = plan.pick_markets(notional, a.markets, v1.BTC)
    print("markets", markets, "selection_until", sel_end.isoformat(), flush=True)

    t_read = time.time()

    def ts(c):
        return F.unix_timestamp(c).alias(c)

    num = ["high", "low", "close", "volume", "buy_volume", "notional"]
    crow = (
        cand.where(F.col("market").isin(markets))
        .select(
            "market",
            ts("minute_start"),
            *[F.col(c).cast("double").alias(c) for c in num],
            "trade_count",
            "has_gap",
        )  # fmt: skip
        .orderBy("market", "minute_start")
        .collect()
    )
    orow = (
        ob.where(F.col("market").isin(markets))
        .select(
            "market",
            ts("last_event_at"),
            "spread_bps_avg",
            "imbalance_close",
            *(
                [
                    F.col(c).cast("double").alias(c)
                    for c in (
                        "spread_bps_max",
                        "imbalance_avg",
                        "bid_size_l1_5_close",
                        "ask_size_l1_5_close",
                    )
                ]
                if fv is v2
                else []
            ),
        )  # fmt: skip
        .collect()
    )
    read_s = time.time() - t_read

    def at(x):
        return datetime.fromtimestamp(x, UTC)

    t_feat = time.time()
    candles, books = {}, {}
    for r in crow:
        d = r.asDict()
        d["minute_start"] = at(d["minute_start"])
        d["has_gap"] = bool(d["has_gap"])
        d["trade_count"] = int(d["trade_count"] or 0)
        candles.setdefault(d["market"], []).append(d)
    for r in orow:
        d = r.asDict()
        if d["last_event_at"] is None:
            continue
        d["last_event_at"] = at(d["last_event_at"])
        books.setdefault(d["market"], []).append(d)
    del crow, orow
    feats = {m: fv.market_features(candles[m], books.get(m)) for m in candles}
    fv.cross_market(feats)
    futures = [f for m in candles for f in fv.future_ranges(candles[m])]
    allf = [r for m in sorted(feats) for r in feats[m]]
    used, man = fv.build_dataset(allf, futures)
    cols = fv.check_inputs(fv.FEATURE_COLUMNS)
    probs = fv.check_dataset(used, man)  # RULES 6절: 하나라도 걸리면 쓰지 않음
    if probs:
        print("FAIL 학습셋 검사", json.dumps(probs, ensure_ascii=False, default=str), flush=True)
        return 1
    man["checks"] = "pass"
    plan.check_no_peek(sel_end, datetime.fromisoformat(man["split"]["val_start"]))
    feat_s = time.time() - t_feat

    def rate(rows, key):
        return round(sum(1 for r in rows if r[key] is None) / max(1, len(rows)), 4)

    by_split = {s: [r for r in used if r["split"] == s] for s in ("train", "val", "test")}
    th = sorted(man["thresholds"].values())
    blob = json.dumps(
        [[r["market"], r["minute_start"].isoformat(), r["label"], r["split"]] for r in used]
    )
    man.update(
        {
            "dataset_version": version,
            "period": [str(a.start), str(a.end)],
            "markets": markets,
            "market_selection": {"by": "notional", "until": sel_end.isoformat(), "top": a.markets},
            "feature_columns": cols,
            "source_versions": {"fact_candle_1m": cver, "fact_orderbook_1m": over},
            "positive_rate": {
                s: round(sum(r["label"] for r in rs) / len(rs), 4) if rs else None
                for s, rs in by_split.items()
            },
            "null_rate": {c: rate(used, c) for c in cols},
            "ob_missing_rate": round(sum(1 for r in used if r["ob_missing"]) / len(used), 4),
            "threshold_min_med_max": [th[0], th[len(th) // 2], th[-1]],
            "content_hash": "sha256:" + hashlib.sha256(blob.encode()).hexdigest(),
        }
    )

    t_write = time.time()
    schema = T.StructType(
        [
            T.StructField("market", T.StringType()),
            T.StructField("minute_start", T.TimestampType()),
            T.StructField("split", T.StringType()),
            T.StructField("label", T.IntegerType()),
            T.StructField("future_range", T.DoubleType()),
            T.StructField("dataset_version", T.StringType()),
            # 피처가 아닌 메타 칸: walk-forward가 회차마다 학습 기간 거래대금으로 마켓을 고를 때 씀
            T.StructField("notional_1m", T.DoubleType()),
            *[T.StructField(c, T.DoubleType()) for c in cols],
        ]
    )

    def num_of(v):
        return None if v is None else float(v)

    notional = {(m, c["minute_start"]): c["notional"] for m in candles for c in candles[m]}
    data = [
        (r["market"], r["minute_start"], r["split"], r["label"], r["future_range"], version,
         num_of(notional.get((r["market"], r["minute_start"]))), *[num_of(r[c]) for c in cols])
        for r in used
    ]  # fmt: skip
    df = spark.createDataFrame(data, schema).cache()
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        f"{a.lake}/delta/ai_ready/{plan.dataset_table(a.feature_version)}"
    )
    out = os.path.join(a.out, version)
    # WSL 안 docker로 Windows 폴더(/ml-out)를 붙이면 Spark(Hadoop)가 폴더 권한을 바꾸지 못해 쓰기가
    # 실패한다(chmod: Operation not permitted, 2026-12-08). 컨테이너 안에 쓰고 파이썬으로 복사한다.
    tmp = f"/tmp/{version}-parquet"
    df.coalesce(1).write.mode("overwrite").parquet(f"file://{tmp}")
    os.makedirs(f"{out}/parquet", exist_ok=True)
    for name in os.listdir(tmp):
        if name.endswith(".parquet"):
            shutil.copyfile(f"{tmp}/{name}", f"{out}/parquet/{name}")
    write_s = time.time() - t_write
    man["timing_s"] = {
        "read": round(read_s, 1),
        "features": round(feat_s, 1),
        "write": round(write_s, 1),
        "total": round(time.time() - t_all, 1),
    }
    files = [f for f in os.listdir(f"{out}/parquet") if f.endswith(".parquet")]
    man["parquet"] = {
        "file": files[0] if len(files) == 1 else files,
        "bytes": sum(os.path.getsize(f"{out}/parquet/{f}") for f in files),
        "rows": len(used),
    }
    with open(f"{out}/manifest.json", "w", encoding="utf-8") as f:
        json.dump(man, f, ensure_ascii=False, default=str, indent=1)
    print("MANIFEST", json.dumps(man, ensure_ascii=False, default=str), flush=True)
    print("PASS 학습셋 만들기 끝", version, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
