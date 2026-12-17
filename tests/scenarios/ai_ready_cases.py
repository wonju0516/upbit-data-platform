"""ai_ready 쓰기 전 검사 시험: 검사에 걸리면 운영 표에 쓰지 않는지(14 T-049·T-051).

운영 표는 읽기만 한다. 운영 Gold fact_candle_1m·fact_orderbook_1m의 D-1·D 칸을
시험 lake(hdfs /tmp)에 복사하고 그 lake로 pipelines/ai_ready.py main을 두 번 돌린다.
A 복사본 그대로 → 성공(0), 시험 lake에 feat_market_1m이 생기고 PASS 줄이 나옴
B 복사한 D 캔들 한 행을 한 번 더 넣음(키 중복) → 실패(1), 쓰기 전 검사의 '중복' 줄이 나오고
  feat_market_1m의 버전·행 해시가 A 뒤와 같음(쓰지 않음)
끝나면 시험 lake를 지운다.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import sys
import time
from datetime import date, timedelta

sys.path.insert(0, "/app/pipelines")

TABLES = ("fact_candle_1m", "fact_orderbook_1m")


def judge(r: dict) -> list:
    """(통과, 무엇). r은 시나리오가 모은 값. 순수 함수(단위 시험)."""
    a, b = r["A"], r["B"]
    return [
        (a["rc"] == 0 and a["pass_line"], "A 깨끗한 Gold면 성공하고 PASS"),
        (a["rows"] > 0, "A 시험 lake에 그날 행을 씀"),
        (b["rc"] == 1, "B 키 중복이면 실패(종료 코드 1)"),
        (b["prewrite_dup"], "B 쓰기 전 검사가 중복을 잡음"),
        (b["version_same"] and b["hash_same"], "B 실패 뒤 표 버전·행이 A 뒤와 같음(쓰지 않음)"),
        (r["cleaned"], "시험 lake를 지움"),
    ]


def main() -> int:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--lake", required=True, help="운영 lake(읽기만)")
    ap.add_argument("--date", type=date.fromisoformat, required=True)
    a = ap.parse_args()
    out = f"hdfs://upbit/tmp/ai_ready_cases_{int(time.time())}"
    day = a.date
    spark = SparkSession.builder.appName("ai-ready-cases").getOrCreate()
    # 같은 프로세스에서 ai_ready.main을 부르므로 Spark 작업자도 그 모듈을 읽게 넘긴다
    # (첫 실행이 작업자의 'No module named ai_ready'로 실패, 12-17)
    for f in ("/app/pipelines/ai_ready.py", "/app/features/v1.py", "/app/features/v2.py"):
        spark.sparkContext.addPyFile(f)
    hconf = spark._jsc.hadoopConfiguration()
    hpath = spark._jvm.org.apache.hadoop.fs.Path
    feat = f"{out}/delta/ai_ready/feat_market_1m"

    def state():
        df = spark.read.format("delta").load(feat)
        h = F.xxhash64(*sorted(df.columns)).cast("decimal(38,0)")
        rows, hs = df.agg(F.count("*"), F.sum(h)).first()
        v = spark.sql(f"DESCRIBE HISTORY delta.`{feat}` LIMIT 1").first()["version"]
        return int(rows), str(hs), int(v)

    def run_ai():
        import ai_ready

        buf = io.StringIO()
        argv = sys.argv
        sys.argv = ["ai_ready.py", f"--lake={out}", f"--date={day}"]
        try:
            with contextlib.redirect_stdout(buf):
                rc = ai_ready.main()
        except Exception as e:  # 예외로 끝나도 '쓰지 않음'은 따로 본다
            rc = f"error {type(e).__name__}: {e}"[:300]
        finally:
            sys.argv = argv
        text = buf.getvalue()
        # ai_ready의 PASS·FAIL 줄은 시험 결과가 아니라 앞에 표시를 붙여 run_checks가 안 세게 한다
        for ln in text.splitlines():
            print(f"  ai_ready> {ln}", flush=True)
        return rc, text

    r: dict = {"date": str(day), "out": out}
    try:
        for t in TABLES:
            src = spark.read.format("delta").load(f"{a.lake}/delta/gold/{t}")
            src = src.where(F.col("event_date").isin([str(day - timedelta(days=1)), str(day)]))
            src.write.format("delta").mode("overwrite").save(f"{out}/delta/gold/{t}")

        rc, text = run_ai()
        rows, h0, v0 = state()
        r["A"] = {"rc": rc, "pass_line": "PASS ai_ready" in text, "rows": rows}

        cpath = f"{out}/delta/gold/fact_candle_1m"
        one = (
            spark.read.format("delta").load(cpath)
            .where((F.col("event_date") == F.lit(str(day))) & (F.col("trade_count") > 0))
            .orderBy("market", "minute_start").limit(1)
        )  # fmt: skip
        r["dup_row"] = [str(x) for x in one.select("market", "minute_start").first()]
        one.write.format("delta").mode("append").save(cpath)

        rc, text = run_ai()
        rows1, h1, v1 = state()
        r["B"] = {
            "rc": rc,
            "prewrite_dup": "쓰기 전" in text and "중복" in text,
            "fail_lines": [ln for ln in text.splitlines() if ln.startswith("FAIL")][:5],
            "version_same": v1 == v0,
            "hash_same": (rows1, h1) == (rows, h0),
        }
    finally:
        p = hpath(out)
        fs = p.getFileSystem(hconf)
        fs.delete(p, True)
        r["cleaned"] = not fs.exists(p)
    checks = judge(r)
    for ok, what in checks:
        print(("PASS " if ok else "FAIL ") + what, flush=True)
    print("RESULT " + json.dumps(r, ensure_ascii=False, default=str), flush=True)
    return 0 if all(ok for ok, _ in checks) else 1


if __name__ == "__main__":
    sys.exit(main())
