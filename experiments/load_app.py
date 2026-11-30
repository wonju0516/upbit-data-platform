"""부하 시험용 스트리밍 앱: 운영과 같은 pipelines/stream_app.py를 시험용 토픽(lt.*)에 돌린다.

spark-submit ... /exp/load_app.py --bootstrap=... --lake=hdfs://upbit/tmp/lt
"""

import sys

sys.path.insert(0, "/app/pipelines")
import bronze_stream  # noqa: E402
import stream_app  # noqa: E402

bronze_stream.TABLES = {
    "lt.trade.raw": "bronze_trade_raw",
    "lt.orderbook.raw": "bronze_orderbook_raw",
    "lt.ticker.raw": "bronze_ticker_raw",
}
stream_app.main()
