import math
import statistics
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "features"))
import v1  # noqa: E402

UTC = timezone.utc
T0 = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
M = timedelta(minutes=1)


def candles(n, market="KRW-XRP", start=T0, close=lambda i: 100 + (i % 7), trades=3):
    out = []
    for i in range(n):
        c = close(i)
        out.append(
            {
                "market": market,
                "minute_start": start + i * M,
                "high": c * 1.01,
                "low": c * 0.99,
                "close": c,
                "volume": 2.0 + i % 3,
                "buy_volume": 1.0,
                "trade_count": trades,
                "has_gap": False,
            }
        )
    return out


class FeatureTest(unittest.TestCase):
    def test_values_match_definitions(self):
        cs = candles(80)
        f = v1.market_features(cs)[70]
        c = cs[70]
        self.assertAlmostEqual(f["ret_1m"], math.log(c["close"] / cs[69]["close"]))
        self.assertAlmostEqual(f["ret_5m"], math.log(c["close"] / cs[65]["close"]))
        self.assertAlmostEqual(f["ret_15m"], math.log(c["close"] / cs[55]["close"]))
        rets = [math.log(cs[j]["close"] / cs[j - 1]["close"]) for j in range(56, 71)]
        self.assertAlmostEqual(f["rv_15m"], statistics.stdev(rets))
        self.assertAlmostEqual(f["range_1m"], (c["high"] - c["low"]) / c["close"])
        avg = sum(x["volume"] for x in cs[10:70]) / 60
        self.assertAlmostEqual(f["vol_ratio_60"], c["volume"] / avg)
        self.assertAlmostEqual(f["trade_count_ratio_60"], 1.0)
        self.assertAlmostEqual(f["buy_ratio_5m"], 5 / sum(x["volume"] for x in cs[66:71]))
        self.assertEqual(f["active_minutes_60"], 60)
        self.assertTrue(f["is_valid"])
        self.assertEqual(f["feature_version"], "v1")

    def test_future_change_does_not_change_features(self):
        # 누수 검사(05 4절): t 뒤의 캔들을 바꿔도 t의 피처는 같아야 한다
        a = candles(90)
        b = [dict(x) for x in a]
        for x in b[71:]:
            x["close"] *= 3
            x["high"] *= 3
            x["volume"] *= 50
            x["trade_count"] = 99
        fa = v1.market_features(a)[70]
        fb = v1.market_features(b)[70]
        self.assertEqual(fa, fb)

    def test_not_valid_without_60_minutes_or_with_gap_or_hole(self):
        cs = candles(80)
        self.assertFalse(v1.market_features(cs)[59]["is_valid"])
        self.assertTrue(v1.market_features(cs)[60]["is_valid"])
        gap = [dict(x) for x in cs]
        gap[40]["has_gap"] = True
        f = v1.market_features(gap)
        self.assertFalse(f[70]["is_valid"])  # 40이 창(10..70) 안
        self.assertFalse(f[79]["is_valid"])  # 창 19..79도 40을 포함
        hole = cs[:50] + cs[51:]  # 한 분 빠짐
        self.assertFalse(v1.market_features(hole)[70]["is_valid"])

    def test_zero_denominators_are_empty_not_errors(self):
        cs = candles(70, trades=0)
        for x in cs:
            x["volume"] = 0.0
            x["buy_volume"] = 0.0
        f = v1.market_features(cs)[65]
        self.assertIsNone(f["vol_ratio_60"])
        self.assertIsNone(f["trade_count_ratio_60"])
        self.assertIsNone(f["buy_ratio_1m"])
        self.assertEqual(f["active_minutes_60"], 0)

    def test_orderbook_only_past_and_fresh(self):
        cs = candles(3)
        ob = [
            # 0분 끝(00:01) 전에 받음 → 0분에 붙음
            {
                "last_event_at": T0 + timedelta(seconds=50),
                "spread_bps_avg": 5,
                "imbalance_close": 0.1,
            },
            # 2분 안(00:02:30)에 받음 → 1분에는 붙으면 안 됨(미래)
            {
                "last_event_at": T0 + timedelta(seconds=150),
                "spread_bps_avg": 9,
                "imbalance_close": 0.9,
            },
        ]
        f = v1.market_features(cs, ob)
        self.assertEqual(f[0]["spread_bps_avg"], 5)
        self.assertEqual(f[0]["ob_age_sec"], 10)
        # 1분 끝(00:02)에서 마지막 호가는 00:00:50 → 70초 > 60초 → 비움
        self.assertTrue(f[1]["ob_missing"])
        self.assertIsNone(f[1]["spread_bps_avg"])
        self.assertEqual(f[2]["spread_bps_avg"], 9)
        self.assertTrue(v1.market_features(cs, [])[0]["ob_missing"])  # 호가 없음

    def test_kst_time_features(self):
        sat = datetime(2026, 12, 4, 15, 30, tzinfo=UTC)  # KST 12-05(토) 00:30
        f = v1.market_features(candles(1, start=sat))[0]
        self.assertEqual(f["hour_kst"], 0)
        self.assertTrue(f["is_weekend"])


class CrossMarketTest(unittest.TestCase):
    def test_btc_fields_and_correlation(self):
        btc = v1.market_features(candles(70, "KRW-BTC", close=lambda i: 100 + (i % 5)))
        alt = v1.market_features(candles(70, "KRW-XRP", close=lambda i: 50 + (i % 5) / 2))
        v1.cross_market({"KRW-BTC": btc, "KRW-XRP": alt})
        r = alt[65]
        self.assertEqual(r["btc_ret_1m"], btc[65]["ret_1m"])
        self.assertAlmostEqual(r["corr_btc_60"], 1.0, places=6)
        self.assertEqual(r["mkt_rv_15m"], statistics.median([btc[65]["rv_15m"], alt[65]["rv_15m"]]))

    def test_missing_btc_makes_minute_invalid(self):
        btc = v1.market_features(candles(65, "KRW-BTC"))
        alt = v1.market_features(candles(70, "KRW-XRP"))
        v1.cross_market({"KRW-BTC": btc, "KRW-XRP": alt})
        self.assertTrue(alt[64]["is_valid"])
        self.assertFalse(alt[66]["is_valid"])
        self.assertIsNone(alt[66]["btc_ret_1m"])


class LabelTest(unittest.TestCase):
    def test_future_range_and_reasons(self):
        cs = candles(10)
        fr = v1.future_ranges(cs)
        nxt = cs[1:6]
        want = (max(x["high"] for x in nxt) - min(x["low"] for x in nxt)) / cs[0]["close"]
        self.assertAlmostEqual(fr[0]["future_range"], want)
        self.assertEqual(fr[0]["label_ready_at"], cs[0]["minute_start"] + 6 * M)
        self.assertEqual(fr[5]["label_reason"], "future_gap")  # 다음 5분이 다 없음
        few = candles(10, trades=0)
        few[3]["trade_count"] = 4
        self.assertEqual(v1.future_ranges(few)[0]["label_reason"], "few_trades")
        gap = [dict(x) for x in cs]
        gap[3]["has_gap"] = True
        self.assertEqual(v1.future_ranges(gap)[0]["label_reason"], "future_gap")

    def test_zero_range_is_always_zero(self):
        self.assertEqual(v1.label_of(0.0, 0.0), 0)
        self.assertEqual(v1.label_of(0.01, 0.0), 1)
        self.assertEqual(v1.label_of(0.004, 0.005), 0)
        self.assertIsNone(v1.label_of(None, 0.005))

    def test_percentile_matches_linear_method(self):
        self.assertAlmostEqual(v1.percentile([1, 2, 3, 4, 5], 0.8), 4.2)
        with self.assertRaises(ValueError):
            v1.percentile([], 0.8)


class SplitTest(unittest.TestCase):
    def test_bounds_and_embargo(self):
        ms = [T0 + i * M for i in range(1000)]
        b = v1.split_bounds(ms)
        self.assertEqual(b, (ms[700], ms[850]))
        self.assertEqual(v1.split_of(ms[689], b), "train")
        self.assertIsNone(v1.split_of(ms[690], b))  # 경계 10분 앞
        self.assertIsNone(v1.split_of(ms[709], b))  # 경계 10분 뒤
        self.assertEqual(v1.split_of(ms[710], b), "val")
        self.assertEqual(v1.split_of(ms[999], b), "test")
        with self.assertRaises(ValueError):
            v1.split_bounds(ms[:2])

    def test_threshold_uses_train_only(self):
        rows = [
            {"market": "A", "split": "train", "is_valid": True, "future_range": x}
            for x in (0.1, 0.2, 0.3, 0.4, 0.5)
        ] + [{"market": "A", "split": "test", "is_valid": True, "future_range": 99.0}]
        self.assertAlmostEqual(v1.thresholds(rows)["A"], 0.42)

    def test_build_dataset_counts_balance(self):
        btc = candles(400, "KRW-BTC", close=lambda i: 100 + (i * 7) % 11)
        feats = v1.market_features(btc)
        v1.cross_market({"KRW-BTC": feats})
        used, man = v1.build_dataset(feats, v1.future_ranges(btc))
        self.assertEqual(len(used) + sum(man["dropped"].values()), 400)
        self.assertEqual(man["dropped"]["invalid_features"], 60)
        self.assertGreater(man["dropped"]["embargo"], 0)
        self.assertEqual({r["split"] for r in used}, {"train", "val", "test"})
        self.assertTrue(all(r["label"] in (0, 1) for r in used))
        self.assertIn("KRW-BTC", man["thresholds"])


class InputGuardTest(unittest.TestCase):
    def test_rejects_label_and_unknown_columns(self):
        self.assertEqual(v1.check_inputs(["ret_1m", "rv_15m"]), ["ret_1m", "rv_15m"])
        for bad in (["ret_1m", "future_range"], ["label"], ["minute_start"]):
            with self.assertRaises(ValueError):
                v1.check_inputs(bad)


class CheckDatasetTest(unittest.TestCase):
    def built(self):
        btc = candles(400, "KRW-BTC", close=lambda i: 100 + (i * 7) % 11)
        feats = v1.market_features(btc)
        v1.cross_market({"KRW-BTC": feats})
        return v1.build_dataset(feats, v1.future_ranges(btc))

    def test_clean_dataset_passes(self):
        used, man = self.built()
        self.assertEqual(v1.check_dataset(used, man), [])

    def test_catches_each_problem(self):
        cases = {
            "중복": lambda u, m: u.append(dict(u[0])),
            "나누기": lambda u, m: u[0].update(split="test"),
            "라벨": lambda u, m: u[1].update(label=1 - u[1]["label"]),
            "유한": lambda u, m: u[2].update(rv_15m=float("inf")),
            "개수": lambda u, m: m["row_counts"].update(train=m["row_counts"]["train"] + 1),
            "양성": lambda u, m: [
                r.update(label=0, future_range=0.0) for r in u if r["split"] == "val"
            ],
        }
        for word, broke in cases.items():
            with self.subTest(word=word):
                used, man = self.built()
                broke(used, man)
                probs = v1.check_dataset(used, man)
                self.assertTrue(any(word in p for p in probs), (word, probs[:3]))


if __name__ == "__main__":
    unittest.main()
