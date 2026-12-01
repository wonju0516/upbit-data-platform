"""스트리밍 앱: Bronze·Silver·Gold 쿼리를 한 Spark 앱에서 돌린다.

executor는 앱마다 따로 차지하므로 한 앱에 넣어 함께 쓴다. 쿼리마다 체크포인트가 따로라
죽었다 살아도 각자 하던 곳부터 이어 간다.
"""

from __future__ import annotations

import argparse

import bronze_stream as bs
import gold_stream as gs
import silver_stream as ss
import silver_transform as st


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--bootstrap", required=True)
    ap.add_argument("--lake", required=True)
    ap.add_argument("--contracts", default="/app/contracts")
    ap.add_argument("--trigger", default="1 minute")
    ap.add_argument("--max-offsets", type=int, default=100_000, help="Bronze 배치당 토픽 최대 건수")
    ap.add_argument("--max-files", type=int, default=1000, help="Silver 배치당 Bronze 파일 수")
    ap.add_argument("--max-bytes", default="16m", help="Silver 배치당 Bronze 파일 크기")
    a = ap.parse_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("upbit-stream").getOrCreate()
    dic = ss.read_dictionary(a.contracts)
    tables = [t for t, (bronze, _) in st.TRANSFORMS.items() if bronze in bs.TABLES.values()]
    # Silver는 Bronze 표가 있어야 읽기를 시작할 수 있다 (처음 띄울 때만 만들어짐)
    for bronze in bs.TABLES.values():
        spark.sql(ss.create_sql(f"{a.lake}/delta/bronze/{bronze}", dic[bronze]))
    ss.create_tables(spark, a.lake, dic, st.TRANSFORMS)
    gs.create_tables(spark, a.lake, dic)
    bs.start_all(spark, a.bootstrap, a.lake, a.trigger, a.max_offsets)
    for t in tables:
        ss.start(spark, t, a.lake, dic, {"processingTime": a.trigger}, a.max_files, a.max_bytes)
    for t in ["dim_market", *gs.FACTS]:
        gs.start(spark, t, a.lake, dic, {"processingTime": a.trigger})
    # 쿼리 하나라도 실패하면 예외로 끝나고 → 컨테이너 재시작 정책이 다시 띄운다
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
