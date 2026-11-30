"""Silver 잡이 어디서 죽어도 같은 결과인지 본다 (T01·T03·T07, 실제 Delta, 로컬 임시 폴더).

spark-submit /tests/silver_replay.py --pipelines /app/pipelines --contracts /contracts
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile

ap = argparse.ArgumentParser()
ap.add_argument("--pipelines", default="/app/pipelines")
ap.add_argument("--contracts", default="/app/contracts")
a = ap.parse_args()
sys.path.insert(0, a.pipelines)

import contract_check as cc  # noqa: E402
import silver_stream as ss  # noqa: E402
import silver_transform as st  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.readwriter import DataFrameWriter  # noqa: E402

spark = SparkSession.builder.appName("silver-replay").getOrCreate()
dic = ss.read_dictionary(a.contracts)
SCHEMA = "value_json string, kafka_topic string, kafka_partition int, kafka_offset bigint"
FAILS = []


def say(ok, name, detail=""):
    print("PASS" if ok else "FAIL", name, detail, flush=True)
    if not ok:
        FAILS.append(name)


def seq(i):
    return str(17958000000000000 + i)


def msg(i, **kw):
    return cc.env(cc.good(sequential_id=seq(i)), **kw)


# 배치 0: 새 체결 0~9, 안에서 중복 1(체결 3), 불량 1, 시험 수집기 1
b0 = [msg(i) for i in range(10)] + [msg(3), "{깨진 json", msg(50, producer_id="producer-x")]
# 배치 1: 앞 배치와 겹침 2(체결 0·9), 새 체결 10~14, 새 체결 12의 중복
b1 = [msg(0), msg(9)] + [msg(i) for i in range(10, 15)] + [msg(12)]


def frame(rows, start):
    return spark.createDataFrame(
        [(v, "upbit.trade.raw", 0, start + i) for i, v in enumerate(rows)], SCHEMA
    )


B0, B1 = frame(b0, 0), frame(b1, len(b0))


def result(lake):
    out = {}
    for t in ["silver_trade", *ss.SIDE]:
        df = spark.read.format("delta").load(f"{lake}/delta/silver/{t}")
        out[t] = sorted(json.dumps(r.asDict(), default=str, sort_keys=True) for r in df.collect())
    return out


def fresh():
    lake = tempfile.mkdtemp()
    ss.create_tables(spark, lake, dic, ["silver_trade"])
    return lake


def run(lake, df, i):
    return ss.write_batch(df, i, "silver_trade", lake, dic)


lake = fresh()
n0, n1 = run(lake, B0, 0), run(lake, B1, 1)
base = result(lake)
cnt = {k: len(v) for k, v in base.items()}
want = {"silver_trade": 15, "silver_duplicate": 4, "silver_quarantine": 1, "silver_excluded": 1}
say(cnt == want, "건수", str(cnt))
say(sum(cnt.values()) == len(b0) + len(b1), "건수 대사", f"Bronze {len(b0) + len(b1)}")
say(n0["silver"] + n1["silver"] == 15, "배치 기록의 건수", f"{n0} {n1}")
kept = sorted(
    (r.key_text, r.kept_offset, r.src_offset)
    for r in spark.read.format("delta").load(f"{lake}/delta/silver/silver_duplicate").collect()
)
say([(k[1], k[2]) for k in kept] == [(0, 13), (3, 10), (9, 14), (17, 20)], "남긴 행", str(kept))

run(lake, B0, 0), run(lake, B1, 1)
say(result(lake) == base, "끝난 배치 다시 실행")


class Crash(Exception):
    pass


def crash_after(step, lake, df):
    """step번째 쓰기(MERGE·append)를 끝낸 직후 죽은 것처럼 만든다."""
    real_sql, real_save, n = type(spark).sql, DataFrameWriter.save, [0]

    def count():
        n[0] += 1
        if n[0] == step:
            raise Crash

    def sql(self, q, *x, **k):
        r = real_sql(self, q, *x, **k)
        if q.startswith("MERGE"):
            count()
        return r

    def save(self, *x, **k):
        real_save(self, *x, **k)
        count()

    type(spark).sql, DataFrameWriter.save = sql, save
    try:
        run(lake, df, 1)
    except Crash:
        return True
    finally:
        type(spark).sql, DataFrameWriter.save = real_sql, real_save
    return False


# 일부만 쓰고 죽은 뒤 다시 실행: 네 번의 쓰기마다 그 직후에서 멈춘다
B1X = frame(b1 + ["{깨진 json", msg(60, producer_id="producer-x")], len(b0))
ref = fresh()
run(ref, B0, 0), run(ref, B1X, 1)
for step in range(1, 5):
    lake = fresh()
    run(lake, B0, 0)
    crashed = crash_after(step, lake, B1X)
    run(lake, B1X, 1)
    say(crashed and result(lake) == result(ref), f"{step}번째 쓰기 뒤에 죽음 → 다시 실행")

# 한꺼번에 계산한 것과 같은지 (M-019)
every = st.mark_duplicates(st.trade(B0.unionByName(B1)), "silver_trade")
names = [c["column"] for c in dic["silver_trade"]]
a1 = sorted(
    json.dumps(r.asDict(), default=str, sort_keys=True)
    for r in every.where("_status='ok'").select(*names).collect()
)
say(a1 == base["silver_trade"], "나눠 처리 = 한꺼번에 처리")
comment = {
    f.name: f.metadata.get("comment")
    for f in spark.read.format("delta").load(f"{lake}/delta/silver/silver_trade").schema
}
say(
    all(comment[c["column"]] == c["meaning"] for c in dic["silver_trade"]),
    "칸 설명",
    f"{len(comment)}칸",
)
print("Silver 반복 실행 시험:", "FAIL" if FAILS else "PASS", FAILS)
sys.exit(1 if FAILS else 0)
