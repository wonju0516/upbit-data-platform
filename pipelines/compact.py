"""작은 파일 합치기: 끝난 날짜의 Bronze·Silver 파일을 Delta OPTIMIZE로 합친다 (docs/08 ADR-3).

스트리밍이 아직 쓰는 날짜는 건드리지 않는다. Silver의 MERGE는 배치의 event_date 범위만 읽으므로
지난 날짜만 합치면 서로 부딪히지 않는다. 옛 파일은 지우지 않는다(VACUUM은 따로).
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import date, datetime, timedelta, timezone

import silver_stream as ss


def cutoff(now: datetime) -> date:
    """이 날짜보다 앞선 파티션만 합친다. UTC 날짜가 바뀌고 1시간 동안은 전날도 남겨 둔다."""
    return (now.astimezone(timezone.utc) - timedelta(hours=1)).date()


def targets(dic) -> list[tuple[str, str]]:
    """(표 경로, 날짜 파티션 칸). 날짜로 나뉜 Bronze·Silver 표만."""
    out = []
    for table, cols in dic.items():
        layer = cols[0]["layer"]
        parts = [c["column"] for c in cols if c["key"] == "P"]
        if layer in ("bronze", "silver") and parts:
            out.append((f"{layer}/{table}", parts[0]))
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--lake", required=True)
    ap.add_argument("--contracts", default="/app/contracts")
    ap.add_argument("--before", type=date.fromisoformat, default=cutoff(datetime.now(timezone.utc)))
    ap.add_argument("--tables", default="", help="쉼표로 나눈 표 이름 (기본: 전부)")
    ap.add_argument(
        "--verify", action="store_true", help="합치기 전후의 건수와 모든 칸 해시를 비교"
    )
    a = ap.parse_args()

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = SparkSession.builder.appName("upbit-compact").getOrCreate()
    # 한 파일 목표 128MB. 80MB보다 작은 파일만 다시 합친다. 한 번에 한 묶음씩 한다
    for k, v in {"maxFileSize": 128 << 20, "minFileSize": 80 << 20, "maxThreads": 1}.items():
        spark.conf.set(f"spark.databricks.delta.optimize.{k}", str(v))
    # 원문은 비슷한 JSON의 반복이라 압축 단위(페이지)를 1MB → 4MB로 키우면 작아진다
    spark.sparkContext._jsc.hadoopConfiguration().set("parquet.page.size", str(4 << 20))
    only = set(filter(None, a.tables.split(",")))
    bad = 0
    for name, part in targets(ss.read_dictionary(a.contracts)):
        if only and name.split("/")[1] not in only:
            continue
        path = f"{a.lake}/delta/{name}"
        where = f"{part} < DATE'{a.before}'"

        def total(version=None, path=path, where=where):
            r = spark.read.format("delta")
            r = r if version is None else r.option("versionAsOf", version)
            df = r.load(path).where(where)
            h = F.xxhash64(*sorted(df.columns)).cast("decimal(38,0)")
            return tuple(df.agg(F.count("*"), F.sum(h)).first())

        v0 = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()["version"]
        t = time.time()
        m = spark.sql(f"OPTIMIZE delta.`{path}` WHERE {where}").first()["metrics"]
        row = {
            "table": name,
            "before": str(a.before),
            "removed": m["numFilesRemoved"],
            "added": m["numFilesAdded"],
            "bytes_in": m["filesRemoved"]["totalSize"] if m["numFilesRemoved"] else 0,
            "bytes_out": m["filesAdded"]["totalSize"] if m["numFilesAdded"] else 0,
            "seconds": round(time.time() - t, 1),
        }
        if a.verify:
            x, y = total(v0), total()
            row["same"] = x == y
            row["rows"] = x[0]
            bad += x != y
        print(f"COMPACT {json.dumps(row)}", flush=True)
    print("합치기:", "FAIL" if bad else "PASS")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
