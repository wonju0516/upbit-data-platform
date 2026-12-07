"""비교용(PC Spark MLlib): 노트북과 같은 학습셋·나누기로 로지스틱·GBT를 재고 시간을 나눠 잰다.

MLlib JVM 클래스를 py4j로 부른다(Spark 이미지에 numpy가 없어 pyspark.ml을 import할 수 없음).
빈 값은 train 중앙값, GBT 회차는 고정(60번, 깊이 5) — LightGBM처럼 val로 멈추지 않는 점이 다르다.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time

sys.path.insert(0, "/app/ml")
import metrics as mt  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402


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
    ap.add_argument("--data", required=True, help="학습셋 폴더(manifest.json, parquet/)")
    a = ap.parse_args()
    t_all = time.time()
    man = json.load(open(os.path.join(a.data, "manifest.json"), encoding="utf-8"))
    cols = man["feature_columns"]
    spark = SparkSession.builder.appName("ml-spark-gbt").getOrCreate()

    t = time.time()
    df = spark.read.parquet(f"file://{a.data}/parquet").cache()
    n = df.count()
    read_s = time.time() - t
    train = df.where("split = 'train'")
    pos = train.agg(F.avg("label")).first()[0]
    w1, w0 = 0.5 / pos, 0.5 / (1 - pos)
    df = df.withColumn("w", F.when(F.col("label") == 1, w1).otherwise(w0))
    train = df.where("split = 'train'")

    ml = spark._jvm.org.apache.spark.ml
    imp = [f"{c}_i" for c in cols]
    t = time.time()
    imputer = (
        ml.feature.Imputer().setInputCols(jarr(spark, cols)).setOutputCols(jarr(spark, imp))
        .setStrategy("median").fit(train._jdf)
    )  # fmt: skip
    asm = ml.feature.VectorAssembler().setInputCols(jarr(spark, imp)).setOutputCol("features")

    def prep(d):
        return asm.transform(imputer.transform(d._jdf))

    jtrain = prep(train)
    smodel = (
        ml.feature.StandardScaler().setInputCol("features").setOutputCol("scaled")
        .setWithMean(True).setWithStd(True).fit(jtrain)
    )  # fmt: skip
    prep_s = time.time() - t
    t = time.time()
    lr = (
        ml.classification.LogisticRegression().setFeaturesCol("scaled").setLabelCol("label")
        .setWeightCol("w").setMaxIter(100).setRegParam(0.001).fit(smodel.transform(jtrain))
    )  # fmt: skip
    lr_s = time.time() - t
    t = time.time()
    gbt = (
        ml.classification.GBTClassifier().setFeaturesCol("features").setLabelCol("label")
        .setMaxIter(60).setMaxDepth(5).setSeed(7).fit(jtrain)
    )  # fmt: skip
    gbt_s = time.time() - t

    t = time.time()
    res: dict = {"dataset_version": man["dataset_version"], "rows": n}
    for split in ("val", "test"):
        jp = prep(df.where(f"split = '{split}'"))
        y_lr, p_lr = scores(prob1(spark, lr.transform(smodel.transform(jp))), "p")
        y_gb, p_gb = scores(prob1(spark, gbt.transform(jp)), "p")
        res[split] = {
            "positive_rate": round(sum(y_gb) / len(y_gb), 4),
            "pr_auc": {
                "M1_logistic": round(mt.average_precision(y_lr, p_lr), 4),
                "M2_spark_gbt": round(mt.average_precision(y_gb, p_gb), 4),
            },
            "brier": {
                "M1_logistic": round(mt.brier(y_lr, p_lr), 4),
                "M2_spark_gbt": round(mt.brier(y_gb, p_gb), 4),
            },
        }
    eval_s = time.time() - t
    res["timing_s"] = {
        "read": round(read_s, 2),
        "prep": round(prep_s, 2),
        "train_logistic": round(lr_s, 2),
        "train_gbt": round(gbt_s, 2),
        "predict_evaluate": round(eval_s, 2),
        "total": round(time.time() - t_all, 2),
    }
    with open(os.path.join(a.data, "spark_result.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print("RESULT", json.dumps(res, ensure_ascii=False), flush=True)
    print("PASS 스파크 비교 끝", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
