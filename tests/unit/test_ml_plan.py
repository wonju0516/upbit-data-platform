import sys
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ml"))
import plan  # noqa: E402

UTC = timezone.utc


class PlanTest(unittest.TestCase):
    def test_selection_window_is_inside_train(self):
        # 11-29~12-06(8일)의 60% = 4.8일 → 12-03 19:12
        self.assertEqual(
            plan.selection_end(date(2026, 11, 29), date(2026, 12, 6)),
            datetime(2026, 12, 3, 19, 12, tzinfo=UTC),
        )
        with self.assertRaises(ValueError):
            plan.selection_end(date(2026, 12, 6), date(2026, 11, 29))
        with self.assertRaises(ValueError):
            plan.selection_end(date(2026, 12, 1), date(2026, 12, 2), frac=1.0)

    def test_peek_is_refused(self):
        v = datetime(2026, 12, 4, 14, 24, tzinfo=UTC)
        plan.check_no_peek(datetime(2026, 12, 3, 19, 12, tzinfo=UTC), v)
        with self.assertRaises(ValueError):
            plan.check_no_peek(datetime(2026, 12, 5, tzinfo=UTC), v)

    def test_pick_keeps_btc_and_top_n(self):
        n = {"KRW-BTC": 1.0, "KRW-A": 9.0, "KRW-B": 5.0, "KRW-C": 7.0}
        self.assertEqual(plan.pick_markets(n, 2, "KRW-BTC"), ["KRW-A", "KRW-BTC", "KRW-C"])
        self.assertEqual(plan.pick_markets({"KRW-A": 1.0}, 3, "KRW-BTC"), ["KRW-A", "KRW-BTC"])


class WalkForwardTest(unittest.TestCase):
    def test_excluded_covers_lookback_and_horizon(self):
        s, e, _ = plan.EXCLUDE_WINDOWS[0]
        M = timedelta(minutes=1)
        self.assertTrue(plan.excluded(s))
        self.assertTrue(plan.excluded(s - 5 * M))  # 라벨 다음 5분이 구간에 닿음
        self.assertFalse(plan.excluded(s - 6 * M))
        self.assertTrue(plan.excluded(e + 59 * M))  # 피처 과거 60분이 구간에 닿음
        self.assertFalse(plan.excluded(e + 60 * M))

    def test_planned_stops_after_1205_are_excluded(self):
        for d, h in ((9, 12), (11, 12), (12, 12), (13, 12), (14, 12)):
            self.assertTrue(plan.excluded(datetime(2026, 12, d, h, tzinfo=UTC)), (d, h))
        for d, h in ((9, 6), (10, 12), (15, 0)):
            self.assertFalse(plan.excluded(datetime(2026, 12, d, h, tzinfo=UTC)), (d, h))

    def test_unlisted_gap_is_reported(self):
        t0, M = datetime(2026, 12, 20, tzinfo=UTC), timedelta(minutes=1)
        end = t0 + 200 * M
        mins = [t0 + i * M for i in range(200) if not 60 <= i < 120]
        gap = (t0 + 59 * M, t0 + 120 * M)
        self.assertEqual(plan.unlisted_gaps(mins, t0, end), [gap])
        self.assertEqual(plan.unlisted_gaps(mins, t0, end, [(*gap, "정지")]), [])
        part = [(gap[0], gap[0] + 5 * M, "앞 5분만 적힘")]
        self.assertEqual(plan.unlisted_gaps(mins, t0, end, part), [gap])
        cut = [(t0 - 900 * M, t0 + 60 * M, "읽는 범위 전에 시작한 정지")]
        self.assertEqual(plan.unlisted_gaps(mins[60:], t0, end, cut), [(t0, t0 + 120 * M)])
        cut = [(t0 - 900 * M, t0 + 120 * M, "읽는 범위 전에 시작한 정지")]
        self.assertEqual(plan.unlisted_gaps(mins[60:], t0, end, cut), [])
        short = [t0 + i * M for i in range(200) if not 60 <= i < 80]
        self.assertEqual(plan.unlisted_gaps(short, t0, end), [])
        self.assertEqual(plan.unlisted_gaps([], t0, end), [(t0, end)])  # 호가가 하나도 없음

    def test_folds_expand_and_respect_lockbox(self):
        days = [date(2026, 12, d) for d in range(1, 8)]
        f = plan.walk_forward_folds(days, min_train_days=3)
        self.assertEqual([t for _, t in f], days[3:])
        self.assertEqual(f[0][0], days[:3])
        self.assertEqual(f[-1][0], days[:6])
        lb = plan.walk_forward_folds(days, 3, lockbox_days=2)
        self.assertEqual([t for _, t in lb], days[3:5])
        self.assertEqual(plan.walk_forward_folds(days, 3, 2, final=True), f)
        self.assertEqual(plan.walk_forward_folds(days[:3], 3), [])
        with self.assertRaises(ValueError):
            plan.walk_forward_folds(days, 0)

    def test_in_train_leaves_embargo_before_test_day(self):
        d = date(2026, 12, 3)
        t0 = datetime(2026, 12, 3, tzinfo=UTC)
        self.assertTrue(plan.in_train(t0 - timedelta(minutes=11), d))
        self.assertFalse(plan.in_train(t0 - timedelta(minutes=10), d))
        self.assertFalse(plan.in_train(t0, d))

    def test_label_quantile(self):
        self.assertEqual(plan.label_quantile("future_range_5m >= p80(train, per market)"), 0.8)
        with self.assertRaises(ValueError):
            plan.label_quantile("top 20%")


class SearchGridTest(unittest.TestCase):
    def test_grid_within_budget(self):
        plan.check_grid(plan.SEARCH_GRID)
        self.assertEqual(plan.SEARCH_GRID[0], {})  # 0번은 기본값(비교 기준)

    def test_grid_rejects_over_budget_and_unknown_keys(self):
        with self.assertRaises(ValueError):
            plan.check_grid([{}] * 21)
        with self.assertRaises(ValueError):
            plan.check_grid([])
        with self.assertRaises(ValueError):
            plan.check_grid([{"max_depth": 3}])

    def test_stablecoins_are_krw_markets(self):
        self.assertTrue(all(m.startswith("KRW-") for m in plan.STABLECOINS))
        self.assertNotIn("KRW-BTC", plan.STABLECOINS)


class DatasetTableTest(unittest.TestCase):
    def test_table_per_feature_version(self):
        self.assertEqual(plan.dataset_table("v1"), "train_dataset")
        self.assertEqual(plan.dataset_table("v2"), "train_dataset_v2")
        with self.assertRaises(ValueError):
            plan.dataset_table("v9")


if __name__ == "__main__":
    unittest.main()
