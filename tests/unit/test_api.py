import sys
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "api"))
import app as api  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

T = datetime(2026, 12, 6, 7, 0, tzinfo=timezone.utc)


class FakeDb:
    """SQL에 든 표 이름으로 미리 정한 행을 돌려주고, 받은 SQL·값을 남긴다."""

    def __init__(self, known=("KRW-BTC",)):
        self.known = set(known)
        self.calls = []

    def rows(self, sql, params=()):
        self.calls.append((sql, params))
        if sql.startswith("SELECT 1 FROM serve_market_current"):
            return [{"?": 1}] if params[0] in self.known else []
        if "date_bin(" in sql:
            return [
                {"minute_start": T, "open": Decimal("1"), "close": Decimal("2"), "is_filled": False}
            ]
        if "FROM serve_candle_1m WHERE market" in sql:
            return [{"minute_start": T, "close": Decimal("140000000.5"), "volume": Decimal("1.25")}]
        if "FROM serve_recon_daily" in sql:
            return [{"recon_date": T.date(), "official_minutes": 181072}]
        if "AS closes_60m" in sql:
            return [
                {
                    "market": "KRW-BTC",
                    "close": Decimal("2"),
                    "notional_60m": None,
                    "closes_60m": [Decimal("1.5"), Decimal("2")],
                    "spread_bps": 2.5,
                    "spread_bps_60m_ago": None,
                }
            ]
        if "EXTRACT(EPOCH FROM now()" in sql:
            return [] if "serve_prediction" in sql else [{"age": Decimal("12.34")}]
        if "max(minute_start) AS last_minute" in sql:
            return [{"last_minute": T, "last_synced_at": T}]
        return []


class ApiTest(unittest.TestCase):
    def setUp(self):
        self.db = FakeDb()
        api.app.dependency_overrides[api.get_db] = lambda: self.db
        self.c = TestClient(api.app)

    def tearDown(self):
        api.app.dependency_overrides.clear()

    def test_candles_turn_decimal_and_time_into_json(self):
        r = self.c.get("/api/markets/KRW-BTC/candles?minutes=30")
        self.assertEqual(r.status_code, 200)
        row = r.json()[0]
        self.assertEqual(row["close"], 140000000.5)
        self.assertEqual(row["minute_start"], "2026-12-06T07:00:00+00:00")
        sql, params = self.db.calls[-1]
        self.assertEqual(params, ("KRW-BTC", "KRW-BTC", 30))
        self.assertIn("ORDER BY minute_start", sql)

    def test_bigger_intervals_group_one_minute_candles(self):
        r = self.c.get("/api/markets/KRW-BTC/candles?interval=5&count=3")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()[0]["close"], 2.0)
        sql, params = self.db.calls[-1]
        self.assertEqual(params, {"m": "KRW-BTC", "i": 5, "back": 10})  # 봉 경계부터 3개
        self.assertIn("FILTER (WHERE NOT is_filled)", sql)  # 채운 분은 시가·고가·저가에서 뺌
        self.assertIn("GROUP BY b ORDER BY b", sql)
        r = self.c.get("/api/markets/KRW-BTC/candles?interval=30")
        self.assertEqual(self.db.calls[-1][1]["back"], 30 * 119)  # 기본 120개

    def test_interval_and_count_are_checked(self):
        for q in ("interval=2", "interval=60", "interval=0", "count=0", "count=241", "interval=x"):
            self.assertEqual(self.c.get(f"/api/markets/KRW-BTC/candles?{q}").status_code, 422, q)
        self.assertEqual(self.db.calls, [])
        self.assertEqual(self.c.get("/api/markets/KRW-NOPE/candles?interval=5").status_code, 404)

    def test_bad_market_is_rejected_before_db(self):
        for bad in ("BTC", "krw-btc", "KRW-BTC;DROP", "KRW-" + "A" * 30):
            r = self.c.get(f"/api/markets/{bad}/candles")
            self.assertEqual(r.status_code, 422, bad)
        self.assertEqual(self.db.calls, [])

    def test_unknown_market_is_404(self):
        r = self.c.get("/api/markets/KRW-NOPE/orderbook")
        self.assertEqual(r.status_code, 404)
        self.assertEqual(len(self.db.calls), 1)

    def test_minutes_and_days_have_limits(self):
        for q in ("minutes=0", "minutes=1441", "minutes=x"):
            self.assertEqual(self.c.get(f"/api/markets/KRW-BTC/candles?{q}").status_code, 422, q)
        self.assertEqual(self.c.get("/api/recon/daily?days=31").status_code, 422)
        self.assertEqual(self.c.get("/api/recon/daily?days=0").status_code, 422)
        self.assertEqual(self.db.calls, [])

    def test_recon_and_health(self):
        r = self.c.get("/api/recon/daily?days=3")
        self.assertEqual(r.json(), [{"recon_date": "2026-12-06", "official_minutes": 181072}])
        self.assertEqual(self.db.calls[-1][1], (3,))
        h = self.c.get("/api/health").json()
        self.assertEqual(h["db"], "ok")
        self.assertEqual(h["last_minute"], "2026-12-06T07:00:00+00:00")

    def test_markets_turn_close_list_into_floats(self):
        row = self.c.get("/api/markets").json()[0]
        self.assertEqual(row["closes_60m"], [1.5, 2.0])
        self.assertIsNone(row["notional_60m"])
        self.assertIn("interval '60 minutes'", self.db.calls[-1][0])

    def test_markets_carry_last_spread_and_hour_ago(self):
        row = self.c.get("/api/markets").json()[0]
        self.assertEqual((row["spread_bps"], row["spread_bps_60m_ago"]), (2.5, None))
        sql = self.db.calls[-1][0]
        self.assertIn("FROM serve_orderbook_1m o", sql)
        self.assertIn("o.minute_start - interval '60 minutes'", sql)

    def test_markets_prefer_live_price(self):
        """현재가는 실시간 표가 마지막 확정 분보다 새로울 때 그 값을 쓴다 (09 M90)."""
        self.c.get("/api/markets")
        sql = self.db.calls[-1][0]
        self.assertIn("LEFT JOIN serve_ticker_live t ON t.market = m.market", sql)
        self.assertIn("THEN t.trade_price ELSE c.close END AS close", sql)
        self.assertIn("AS price_at", sql)
        self.assertIn("c.close AS candle_close", sql)

    def test_markets_carry_recent_prediction_only(self):
        """위험도는 최근 10분 안의 마지막 예측만 붙인다(예측이 멈추면 비운다)."""
        self.c.get("/api/markets")
        sql = self.db.calls[-1][0]
        self.assertIn("FROM serve_prediction r", sql)
        self.assertIn("r.minute_start > now() - interval '10 minutes'", sql)
        self.assertIn("r.risk_prob, r.risk_minute", sql)

    def test_risk_history_uses_recent_rows(self):
        r = self.c.get("/api/markets/KRW-BTC/risk?minutes=60")
        self.assertEqual(r.status_code, 200)
        sql, params = self.db.calls[-1]
        self.assertIn("SELECT minute_start, prob FROM serve_prediction", sql)
        self.assertEqual(params, ("KRW-BTC", "KRW-BTC", 60))
        self.assertEqual(self.c.get("/api/markets/KRW-NOPE/risk").status_code, 404)
        self.assertEqual(self.c.get("/api/markets/KRW-BTC/risk?minutes=0").status_code, 422)

    def test_metrics_report_table_ages_and_skip_empty(self):
        r = self.c.get("/metrics")
        self.assertEqual(r.status_code, 200)
        self.assertIn('upbit_serve_age_seconds{table="serve_candle_1m"} 12.3', r.text)
        self.assertIn('table="serve_ticker_live"', r.text)
        self.assertNotIn('table="serve_prediction"', r.text)  # 빈 표는 줄을 뺌

    def test_no_dsn_is_503(self):
        api.app.dependency_overrides.clear()
        import os

        old = os.environ.pop("UPBIT_SERVE_DSN", None)
        try:
            self.assertEqual(self.c.get("/api/health").status_code, 503)
        finally:
            if old is not None:
                os.environ["UPBIT_SERVE_DSN"] = old

    def test_unreachable_db_is_503(self):
        api.app.dependency_overrides.clear()
        import os

        old = os.environ.get("UPBIT_SERVE_DSN")
        os.environ["UPBIT_SERVE_DSN"] = "postgresql://x@127.0.0.1:1/none"
        try:
            self.assertEqual(self.c.get("/api/markets").status_code, 503)
        finally:
            if old is None:
                os.environ.pop("UPBIT_SERVE_DSN")
            else:
                os.environ["UPBIT_SERVE_DSN"] = old


if __name__ == "__main__":
    unittest.main()


class WebFilesTest(unittest.TestCase):
    def test_index_is_revalidated_and_assets_are_long_lived(self):
        import tempfile

        from fastapi import FastAPI

        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "assets").mkdir()
            (Path(d) / "index.html").write_text("<html></html>", encoding="utf-8")
            (Path(d) / "assets" / "index-abc.js").write_text("x", encoding="utf-8")
            web = FastAPI()
            web.mount("/", api.WebFiles(directory=d, html=True), name="web")
            c = TestClient(web)
            self.assertEqual(c.get("/").headers["cache-control"], "no-cache")
            self.assertIn("immutable", c.get("/assets/index-abc.js").headers["cache-control"])
            self.assertEqual(c.get("/nope.js").status_code, 404)
