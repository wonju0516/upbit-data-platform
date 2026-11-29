"""부하 시험용 Bronze 잡: 운영과 같은 pipelines/bronze_stream.py를 시험용 토픽(lt.*)에 돌린다.

spark-submit ... /exp/load_bronze.py --bootstrap=... --lake=hdfs://upbit/tmp/lt
"""

import sys

sys.path.insert(0, "/app/pipelines")
import bronze_stream  # noqa: E402

bronze_stream.TABLES = {
    "lt.trade.raw": "bronze_trade_raw",
    "lt.orderbook.raw": "bronze_orderbook_raw",
    "lt.ticker.raw": "bronze_ticker_raw",
}
bronze_stream.main()
