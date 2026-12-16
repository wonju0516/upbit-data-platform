"""pipelines/ai_ready.py 시험: 마켓별로 나눠 계산해도 v2 전체 계산(cross_market 포함)과 같은지,
BTC가 빈 분·공백·호가 없음, 사전 타입, 하루 자르기."""

import random
import sys
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "pipelines"))
sys.path.insert(0, str(ROOT / "features"))
import ai_ready as ar  # noqa: E402
import v2  # noqa: E402

UTC = timezone.utc
T0 = datetime(2026, 12, 9, 22, 0, tzinfo=UTC)
M = timedelta(minutes=1)


def make(market, n, seed, gap_at=(), skip=()):
    rnd = random.Random(seed)
    close, cs, bs = 100.0, [], []
    for i in range(n):
        if i in skip:
            continue
        close *= 1 + rnd.uniform(-0.01, 0.01)
        vol = rnd.uniform(0, 5)
        t = T0 + i * M
        cs.append(
            {
                "market": market,
                "minute_start": t,
                "high": close * (1 + rnd.uniform(0, 0.01)),
                "low": close * (1 - rnd.uniform(0, 0.01)),
                "close": close,
                "volume": vol,
                "buy_volume": vol * rnd.random(),
                "trade_count": rnd.randint(0, 9),
                "has_gap": i in gap_at,
            }
        )
        if rnd.random() < 0.8:
            bs.append(
                {
                    "minute_start": t,
                    "last_event_at": t + timedelta(seconds=rnd.uniform(0, 120)),
                    "spread_bps_avg": rnd.uniform(1, 20),
                    "imbalance_close": rnd.uniform(-1, 1),
                    "spread_bps_max": rnd.uniform(1, 40),
                    "imbalance_avg": rnd.uniform(-1, 1),
                    "bid_size_l1_5_close": rnd.uniform(0, 100),
                    "ask_size_l1_5_close": rnd.uniform(0, 100),
                }
            )
    return cs, bs


def same(a, b):
    if isinstance(a, float) and isinstance(b, float):
        return a == b or abs(a - b) <= 1e-12 * max(1.0, abs(a), abs(b))
    return a == b


class EquivalenceTest(unittest.TestCase):
    def setUp(self):
        n = 200
        self.data = {
            "KRW-BTC": make("KRW-BTC", n, 1, skip=(150,)),
            "KRW-XRP": make("KRW-XRP", n, 2, gap_at=(90,)),
            "KRW-ETH": make("KRW-ETH", n, 3),
            "KRW-DOGE": make("KRW-DOGE", n, 4, skip=(30, 31)),
        }

    def reference(self):
        feats = {m: v2.market_features(c, b) for m, (c, b) in self.data.items()}
        v2.cross_market(feats)
        return feats

    def ours(self):
        c, b = self.data["KRW-BTC"]
        btc = ar.btc_index(v2.market_features(c, b))
        rows = {m: ar.market_rows(c, b, btc) for m, (c, b) in self.data.items()}
        meds = ar.market_medians(r for rs in rows.values() for r in rs)
        for rs in rows.values():
            for r in rs:
                r["mkt_rv_15m"] = meds.get(r["minute_start"])
        return rows

    def test_same_as_whole_v2_with_cross_market(self):
        ref, got = self.reference(), self.ours()
        cols = [c for c, _ in ar.COLUMNS if c != "day_checked"]
        checked = 0
        for m in ref:
            self.assertEqual(len(ref[m]), len(got[m]))  # A-001·A-008
            for x, y in zip(ref[m], got[m], strict=True):
                for c in cols:
                    self.assertTrue(same(x[c], y[c]), f"{m} {x['minute_start']} {c}")
                    checked += 1
        self.assertGreater(checked, 20000)

    def test_btc_missing_minute_invalidates_all_markets(self):
        got = self.ours()
        t = T0 + 150 * M
        row = next(r for r in got["KRW-ETH"] if r["minute_start"] == t)
        self.assertFalse(row["is_valid"])
        self.assertIsNone(row["btc_ret_1m"])
        self.assertIsNone(row["corr_btc_60"])

    def test_some_rows_are_valid_and_have_cross_values(self):
        got = self.ours()
        ok = [r for r in got["KRW-ETH"] if r["is_valid"]]
        self.assertTrue(ok)
        self.assertTrue(all(r["mkt_rv_15m"] is not None for r in ok))
        self.assertTrue(any(r["corr_btc_60"] is not None for r in ok))


class MedianTest(unittest.TestCase):
    def test_uses_rows_valid_before_btc_filter_only(self):
        t = T0
        rows = [
            {"minute_start": t, "valid_pre": True, "rv_15m": 1.0},
            {"minute_start": t, "valid_pre": True, "rv_15m": 3.0},
            {"minute_start": t, "valid_pre": False, "rv_15m": 100.0},
            {"minute_start": t, "valid_pre": True, "rv_15m": None},
        ]
        self.assertEqual(ar.market_medians(rows), {t: 2.0})

    def test_no_values_gives_none(self):
        self.assertIsNone(ar.median_or_none([None]))


class RecordTest(unittest.TestCase):
    def test_types_follow_dictionary_and_order(self):
        names = [c for c, _ in ar.COLUMNS]
        self.assertEqual(names[:2], ["market", "minute_start"])
        self.assertEqual(names[-1], "day_checked")
        self.assertEqual(len(names), 36)
        r = {c: None for c in names}
        r.update(
            market="KRW-XRP",
            minute_start=T0,
            hour_kst=7.0,
            is_weekend=0,
            ob_missing=1,
            is_valid=True,
            active_minutes_60=59,
            ret_1m=1,
            feature_version="v2",
        )
        rec = dict(zip(names, ar.record(r, True), strict=True))
        self.assertEqual(rec["hour_kst"], 7)
        self.assertIs(rec["is_weekend"], False)
        self.assertIs(rec["ob_missing"], True)
        self.assertIsInstance(rec["ret_1m"], float)
        self.assertIsNone(rec["ret_5m"])
        self.assertIs(rec["day_checked"], True)

    def test_unchecked_day_is_false(self):
        names = [c for c, _ in ar.COLUMNS]
        rec = dict(zip(names, ar.record({}, False), strict=True))
        self.assertIs(rec["day_checked"], False)


class DayTest(unittest.TestCase):
    def test_in_day_is_utc_half_open(self):
        d = date(2026, 12, 10)
        lo, hi = ar.day_bounds(d)
        self.assertTrue(ar.in_day({"minute_start": lo}, d))
        self.assertFalse(ar.in_day({"minute_start": hi}, d))
        self.assertFalse(ar.in_day({"minute_start": lo - M}, d))

    def test_refuses_day_not_finished_for_an_hour(self):
        d = date(2026, 12, 10)
        end = ar.day_bounds(d)[1]
        self.assertFalse(ar.finished(d, end - M))  # 12-11 실측: 끝나기 1분 전에 돌려 개수가 어긋남
        self.assertFalse(ar.finished(d, end + timedelta(minutes=59)))
        self.assertTrue(ar.finished(d, end + timedelta(hours=1)))

    def test_warmup_covers_longest_lookback(self):
        self.assertGreaterEqual(ar.WARMUP, timedelta(minutes=2 * 61))


class ReplaceWhereTest(unittest.TestCase):
    def test_bounds_carry_utc_offset(self):
        lo, hi = ar.day_bounds(date(2026, 12, 14))
        self.assertEqual(
            ar.replace_where(lo, hi),
            "minute_start >= TIMESTAMP '2026-12-14 00:00:00+00:00' "
            "AND minute_start < TIMESTAMP '2026-12-15 00:00:00+00:00'",
        )


class RequiredTest(unittest.TestCase):
    def test_required_columns_from_dictionary(self):
        req = ar.required(
            str(Path(__file__).resolve().parents[2] / "contracts/columns.tsv"), ar.TABLE
        )
        self.assertIn("market", req)
        self.assertIn("day_checked", req)


class FrameProblemsTest(unittest.TestCase):
    """쓰기 전 검사(14 T-049): 행 수·중복·필수 빈 값·NaN."""

    def test_clean_passes(self):
        self.assertEqual(ar.frame_problems(5, 5, False, {"market": 0}, {"ret_1m": 0}), [])

    def test_each_problem_reported(self):
        got = ar.frame_problems(4, 5, True, {"market": 2}, {"ret_1m": 3, "rv_15m": 0})
        self.assertEqual(len(got), 4)
        self.assertTrue(any("NaN" in p and "ret_1m" in p and "rv_15m" not in p for p in got))
        self.assertTrue(any("빈 값" in p for p in got))

    def test_double_cols_cover_features(self):
        dbl = ar.double_cols()
        self.assertIn("ret_1m", dbl)
        self.assertNotIn("market", dbl)
        self.assertNotIn("is_valid", dbl)

    def test_check_runs_before_save(self):
        # 운영 표에 쓰기(w.save) 전에 검사가 있어야 한다. 순서가 바뀌면 실패
        src = Path(ar.__file__).read_text(encoding="utf-8")
        main = src[src.index("def main(") :]
        self.assertLess(main.index("pre = df_problems(df"), main.index("w.save(path)"))


if __name__ == "__main__":
    unittest.main()
