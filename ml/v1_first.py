"""첫 ML 확인(05 3절): dev Gold로 AI-ready 학습셋을 만들고 Spark MLlib으로 B0·B1·M1·M2를 잰다.

피처·라벨·나누기는 features/v1.py(순수 함수) 그대로 쓴다. 학습은 MLlib JVM 클래스를 py4j로
부른다(Spark 이미지에 numpy가 없어 pyspark.ml을 import할 수 없음). 결과는 RESULT 줄로 남기고
학습셋은 {lake}/delta/ai_ready/train_dataset에 덮어쓴다(04 6.3절, manifest는 로그).
마켓은 기간 거래대금 상위 N개 + KRW-BTC(제안: 첫 확인이라 드라이버 메모리 안에서).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import date, datetime, timezone

sys.path.insert(0, "/app/features")
sys.path.insert(0, "/app/ml")
import metrics as mt  # noqa: E402
import v1  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

UTC = timezone.utc
BOOL = ("ob_missing", "is_weekend")


def pinned(spark, path):
    v = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()["version"]
    return spark.read.format("delta").option("versionAsOf", v).load(path), v


def jarr(spark, xs):
    arr = spark.sparkContext._gateway.new_array(spark._jvm.java.lang.String, len(xs))
    for i, x in enumerate(xs):
        arr[i] = x
    return arr


def prob1(spark, jdf, col="probability"):
    """확률 벡터의 양성 쪽 값만 double 칸으로(파이썬 쪽에서 벡터를 읽지 않게)."""
    f = spark._jvm.org.apache.spark.ml.functions.vector_to_array(jdf.col(col), "float64")
    return DataFrame(jdf.withColumn("p", f.getItem(1)), spark)


def scores(df, col):
    rows = df.select("label", col).collect()
    return [int(r[0]) for r in rows], [float(r[1]) for r in rows]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    ap.add_argument("--to", dest="end", type=date.fromisoformat, required=True)
    ap.add_argument("--markets", type=int, default=15)
    a = ap.parse_args()
    spark = SparkSession.builder.appName("ml-v1-first").getOrCreate()
    cpath, opath = (f"{a.lake}/delta/gold/{t}" for t in ("fact_candle_1m", "fact_orderbook_1m"))
    cand, cver = pinned(spark, cpath)
    ob, over = pinned(spark, opath)
    span = (F.col("event_date") >= F.lit(a.start)) & (F.col("event_date") <= F.lit(a.end))
    cand, ob = cand.where(span), ob.where(span)
    top = [
        r.market
        for r in cand.groupBy("market")
        .agg(F.sum("notional").alias("n"))
        .orderBy(F.desc("n"))
        .limit(a.markets + 1)
        .collect()
    ]
    markets = sorted(set([v1.BTC] + [m for m in top if m != v1.BTC][: a.markets]))
    print("markets", markets, "versions", cver, over, flush=True)

    def ts(c):
        return F.unix_timestamp(c).alias(c)

    num = ["high", "low", "close", "volume", "buy_volume"]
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
        .select("market", ts("last_event_at"), "spread_bps_avg", "imbalance_close")
        .collect()
    )

    def at(x):
        return datetime.fromtimestamp(x, UTC)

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
    feats = {m: v1.market_features(candles[m], books.get(m)) for m in candles}
    v1.cross_market(feats)
    futures = [f for m in candles for f in v1.future_ranges(candles[m])]
    allf = [r for m in sorted(feats) for r in feats[m]]
    used, man = v1.build_dataset(allf, futures)
    cols = v1.check_inputs(v1.FEATURE_COLUMNS)

    # 데이터 점검: 칸별 빈 값 비율, 나눔별 양성 비율, 호가 빠짐 비율, 기준값 분포
    def rate(rows, key):
        return round(sum(1 for r in rows if r[key] is None) / max(1, len(rows)), 4)

    by_split = {s: [r for r in used if r["split"] == s] for s in ("train", "val", "test")}
    th = sorted(man["thresholds"].values())
    man.update(
        {
            "dataset_version": f"ds-{datetime.now(UTC):%Y%m%d}-01",
            "period": [str(a.start), str(a.end)],
            "markets": markets,
            "source_versions": {"fact_candle_1m": cver, "fact_orderbook_1m": over},
            "positive_rate": {
                s: round(sum(r["label"] for r in rs) / len(rs), 4) if rs else None
                for s, rs in by_split.items()
            },
            "null_rate": {c: rate(used, c) for c in cols},
            "ob_missing_rate": round(sum(1 for r in used if r["ob_missing"]) / len(used), 4),
            "threshold_min_med_max": [th[0], th[len(th) // 2], th[-1]],
        }
    )
    blob = json.dumps(
        [[r["market"], r["minute_start"].isoformat(), r["label"], r["split"]] for r in used]
    )
    man["content_hash"] = "sha256:" + hashlib.sha256(blob.encode()).hexdigest()
    print("MANIFEST", json.dumps(man, ensure_ascii=False, default=str), flush=True)

    w0, w1 = mt.balanced_weights([r["label"] for r in by_split["train"]])
    schema = T.StructType(
        [
            T.StructField("market", T.StringType()),
            T.StructField("minute_start", T.TimestampType()),
            T.StructField("split", T.StringType()),
            T.StructField("label", T.IntegerType()),
            T.StructField("future_range", T.DoubleType()),
            T.StructField("dataset_version", T.StringType()),
            T.StructField("w", T.DoubleType()),
            *[T.StructField(c, T.DoubleType()) for c in cols],
        ]
    )

    def num_of(v):
        return None if v is None else float(v)

    data = [
        (r["market"], r["minute_start"], r["split"], r["label"], r["future_range"],
         man["dataset_version"], w1 if r["label"] else w0, *[num_of(r[c]) for c in cols])
        for r in used
    ]  # fmt: skip
    df = spark.createDataFrame(data, schema).cache()
    df.drop("w").write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        f"{a.lake}/delta/ai_ready/train_dataset"
    )
    jvm = spark._jvm
    ml = jvm.org.apache.spark.ml
    imp = [f"{c}_i" for c in cols]
    train = df.where("split = 'train'")
    imputer = (
        ml.feature.Imputer().setInputCols(jarr(spark, cols)).setOutputCols(jarr(spark, imp))
        .setStrategy("median").fit(train._jdf)
    )  # fmt: skip
    asm = ml.feature.VectorAssembler().setInputCols(jarr(spark, imp)).setOutputCol("features")
    scaler = (
        ml.feature.StandardScaler().setInputCol("features").setOutputCol("scaled")
        .setWithMean(True).setWithStd(True)
    )  # fmt: skip

    def prep(d):
        return asm.transform(imputer.transform(d._jdf))

    jtrain = prep(train)
    smodel = scaler.fit(jtrain)
    lr = (
        ml.classification.LogisticRegression().setFeaturesCol("scaled").setLabelCol("label")
        .setWeightCol("w").setMaxIter(100).setRegParam(0.001).fit(smodel.transform(jtrain))
    )  # fmt: skip
    gbt = (
        ml.classification.GBTClassifier().setFeaturesCol("features").setLabelCol("label")
        .setMaxIter(60).setMaxDepth(5).setSeed(7).fit(jtrain)
    )  # fmt: skip
    res = {}
    base = man["positive_rate"]["train"]
    for split in ("val", "test"):
        part = df.where(f"split = '{split}'")
        jp = prep(part)
        y, s_b1 = scores(DataFrame(imputer.transform(part._jdf), spark), "vol_ratio_60_i")
        y_lr, p_lr = scores(prob1(spark, lr.transform(smodel.transform(jp))), "p")
        y_gb, p_gb = scores(prob1(spark, gbt.transform(jp)), "p")
        res[split] = {
            "rows": len(y),
            "positive_rate": round(sum(y) / len(y), 4),
            "pr_auc": {
                "B0": round(mt.average_precision(y, [base] * len(y)), 4),
                "B1_vol_ratio_60": round(mt.average_precision(y, s_b1), 4),
                "M1_logistic": round(mt.average_precision(y_lr, p_lr), 4),
                "M2_gbt": round(mt.average_precision(y_gb, p_gb), 4),
            },
            "brier": {
                "B0": round(mt.brier(y, [base] * len(y)), 4),
                "M1_logistic": round(mt.brier(y_lr, p_lr), 4),
                "M2_gbt": round(mt.brier(y_gb, p_gb), 4),
            },
        }
        if split == "test":
            res[split]["calibration_gbt"] = mt.calibration(y_gb, p_gb)
            res[split]["calibration_logistic"] = mt.calibration(y_lr, p_lr)
    imp_g = list(gbt.featureImportances().toArray())
    res["gbt_top_features"] = sorted(
        ((c, round(v, 4)) for c, v in zip(cols, imp_g)), key=lambda x: -x[1]
    )[:8]
    res["weights"] = [round(w0, 4), round(w1, 4)]
    print("RESULT", json.dumps(res, ensure_ascii=False), flush=True)
    print("PASS 학습셋·모델·평가 끝", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
