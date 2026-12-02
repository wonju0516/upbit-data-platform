"""silver_check.py --date가 하루치만 보고, 빠진 행을 그 날에서만 잡는지 본다 (#12, 임시 폴더).

spark-submit /tests/silver_check_day.py --pipelines /app/pipelines --contracts /contracts
"""

from __future__ import annotations

import argparse
import sys
import tempfile

ap = argparse.ArgumentParser()
ap.add_argument("--pipelines", default="/app/pipelines")
ap.add_argument("--contracts", default="/app/contracts")
a = ap.parse_args()
sys.path.insert(0, a.pipelines)

import contract_check as cc  # noqa: E402
import silver_check  # noqa: E402
import silver_stream as ss  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

spark = SparkSession.builder.appName("silver-check-day").getOrCreate()
dic = ss.read_dictionary(a.contracts)
SCHEMA = "value_json string, kafka_topic string, kafka_partition int, kafka_offset bigint"
FAILS = []


def say(ok, name, detail=""):
    print("PASS" if ok else "FAIL", name, detail, flush=True)
    if not ok:
        FAILS.append(name)


def msg(i):
    return cc.env(cc.good(sequential_id=str(17958000000000000 + i)))


# 11-20: 체결 0~3, 깨진 메시지 1
# 11-21: 체결 4~6, 11-20 체결 2의 중복(날을 넘는 중복), 깨진 메시지 1
DAY1 = [msg(0), msg(1), msg(2), msg(3), "{깨진 json"]
DAY2 = [msg(4), msg(5), msg(2), msg(6), "{깨진 json"]
lake = tempfile.mkdtemp()
rows = [(v, "upbit.trade.raw", 0, i, "2026-11-20") for i, v in enumerate(DAY1)]
rows += [(v, "upbit.trade.raw", 0, len(DAY1) + i, "2026-11-21") for i, v in enumerate(DAY2)]
bronze = spark.createDataFrame(rows, SCHEMA + ", ingest_date string").withColumn(
    "ingest_date", F.to_date("ingest_date")
)
bronze.write.format("delta").partitionBy("ingest_date").save(
    f"{lake}/delta/bronze/bronze_trade_raw"
)
ss.create_tables(spark, lake, dic, ["silver_trade"])
for i, day in enumerate(("2026-11-20", "2026-11-21")):
    batch = bronze.where(F.col("ingest_date") == day).drop("ingest_date")
    ss.write_batch(batch, i, "silver_trade", lake, dic)


def check(*extra):
    sys.argv = [
        "silver_check.py",
        f"--lake={lake}",
        f"--contracts={a.contracts}",
        "--tables=silver_trade",
        *extra,
    ]
    return silver_check.main()


say(check() == 0, "전체(--date 없음)")
say(check("--date=2026-11-20") == 0, "11-20 하루")
say(check("--date=2026-11-21") == 0, "11-21 하루 (날을 넘는 중복 포함)")
say(check("--date=2026-11-21", "--recompute") == 2, "--date와 --recompute는 거절")
say(check(f"--date={silver_check.check_scope.today_kst()}") == 2, "오늘 날짜는 거절")

# 11-21에서 온 Silver 행 하나를 지우면 그 날만 FAIL, 11-20은 그대로 PASS
spark.sql(f"DELETE FROM delta.`{lake}/delta/silver/silver_trade` WHERE src_offset = 6")
say(check("--date=2026-11-21") == 1, "11-21 행을 지우면 11-21 FAIL")
say(check("--date=2026-11-20") == 0, "11-21 행을 지워도 11-20은 PASS")
say(check() == 1, "전체도 FAIL")

print("silver_check 하루치 시험:", "FAIL" if FAILS else "PASS", FAILS)
sys.exit(1 if FAILS else 0)
