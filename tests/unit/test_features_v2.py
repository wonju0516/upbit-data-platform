"""features/v2.py 시험: 정의대로 계산하는지, 미래 값을 안 쓰는지, 빈 값·검사 경로."""

import math
import statistics
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "features"))
import v1  # noqa: E402
import v2  # noqa: E402

UTC = timezone.utc
T0 = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
M = timedelta(minutes=1)


def candles(n, close=lambda i: 100 + (i % 7)):
    return [
        {
            "market": "KRW-XRP", "minute_start": T0 + i * M, "high": close(i) * 1.01,
            "low": close(i) * 0.99, "close": close(i), "volume": 2.0 + i % 3, "buy_volume": 1.0,
            "trade_count": 3, "has_gap": False,
        }
        for i in range(n)
    ]  # fmt: skip


def book(cs, i, **kw):
    r = {
        "minute_start": cs[i]["minute_start"], "last_event_at": cs[i]["minute_start"] + 50 * M / 60,
        "spread_bps_avg": 3.0, "imbalance_close": 0.1, "spread_bps_max": 9.0, "imbalance_avg": 0.2,
        "bid_size_l1_5_close": 30.0, "ask_size_l1_5_close": 10.0,
    }  # fmt: skip
    r.update(kw)
    return r


class V2FeatureTest(unittest.TestCase):
    def test_extra_values_match_definitions(self):
        cs = candles(80)
        i = 70
        f = v2.market_features(cs, [book(cs, i)])[i]
        rets = [math.log(cs[j]["close"] / cs[j - 1]["close"]) for j in range(i - 4, i + 1)]
        self.assertAlmostEqual(f["rv_5m"], statistics.stdev(rets))
        rets60 = [math.log(cs[j]["close"] / cs[j - 1]["close"]) for j in range(i - 59, i + 1)]
        self.assertAlmostEqual(f["rv_60m"], statistics.stdev(rets60))
        self.assertAlmostEqual(f["rv_ratio_5_60"], f["rv_5m"] / f["rv_60m"])
        w = cs[i - 4 : i + 1]
        self.assertAlmostEqual(
            f["range_5m"], (max(c["high"] for c in w) - min(c["low"] for c in w)) / cs[i]["close"]
        )
        avg60 = sum(c["volume"] for c in cs[i - 60 : i]) / 60
        self.assertAlmostEqual(f["vol_ratio_5_60"], sum(c["volume"] for c in w) / 5 / avg60)
        self.assertAlmostEqual(
            f["notional_log_60"],
            math.log1p(sum(c["close"] * c["volume"] for c in cs[i - 59 : i + 1])),
        )
        self.assertEqual(f["spread_bps_max"], 9.0)
        self.assertAlmostEqual(f["depth_imbalance_l1_5"], 0.5)
        self.assertAlmostEqual(f["depth_notional_log"], math.log1p(40.0 * cs[i]["close"]))
        self.assertEqual(f["feature_version"], "v2")
        self.assertEqual(len(v2.market_features(cs)), len(cs))  # A-001

    def test_v1_columns_unchanged(self):
        cs = candles(80)
        a, b = v1.market_features(cs), v2.market_features(cs)
        for c in v1.FEATURE_COLUMNS:
            if c in a[70]:
                self.assertEqual(a[70][c], b[70][c], c)

    def test_future_change_does_not_change_features(self):
        cs = candles(80)
        before = v2.market_features(cs)[60]
        cs2 = candles(80)
        for c in cs2[61:]:
            c["close"] *= 3
            c["high"] *= 3
            c["volume"] *= 10
        after = v2.market_features(cs2)[60]
        for c in v2.EXTRA_COLUMNS:
            self.assertEqual(before[c], after[c], c)

    def test_short_history_and_stale_book_are_empty(self):
        cs = candles(80)
        f = v2.market_features(cs)
        self.assertIsNone(f[3]["rv_5m"])
        self.assertIsNone(f[10]["rv_60m"])
        self.assertIsNone(f[10]["vol_ratio_5_60"])
        stale = book(cs, 10, last_event_at=cs[10]["minute_start"] - 5 * M)  # 60초 넘음
        g = v2.market_features(cs, [stale])[11]
        self.assertTrue(g["ob_missing"])
        self.assertIsNone(g["depth_imbalance_l1_5"])

    def test_zero_depth_is_empty_not_error(self):
        cs = candles(80)
        f = v2.market_features(cs, [book(cs, 70, bid_size_l1_5_close=0, ask_size_l1_5_close=0)])[70]
        self.assertIsNone(f["depth_imbalance_l1_5"])
        self.assertIsNone(f["depth_notional_log"])

    def test_guards_use_v2_columns(self):
        self.assertEqual(v2.check_inputs(v2.FEATURE_COLUMNS), list(v2.FEATURE_COLUMNS))
        with self.assertRaises(ValueError):
            v1.check_inputs(v2.FEATURE_COLUMNS)  # v1은 v2 칸을 거절
        with self.assertRaises(ValueError):
            v2.check_inputs(["label"])

    def test_check_dataset_catches_inf_in_v2_column(self):
        base = []
        for m in ("KRW-BTC", "KRW-XRP"):
            cs = candles(400, close=lambda i: 100 + (i * 7919 % 13))
            for c in cs:
                c["market"] = m
            base.append(cs)
        feats = {m[0]["market"]: v2.market_features(m) for m in base}
        v2.cross_market(feats)
        fut = [f for m in base for f in v2.future_ranges(m)]
        used, man = v2.build_dataset([r for m in feats.values() for r in m], fut)
        self.assertEqual(man["feature_version"], "v2")
        self.assertEqual(v2.check_dataset(used, man), [])
        used[0]["rv_5m"] = float("inf")
        self.assertTrue(any("rv_5m" in p for p in v2.check_dataset(used, man)))


if __name__ == "__main__":
    unittest.main()
