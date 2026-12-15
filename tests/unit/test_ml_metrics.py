import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ml"))
import metrics as m  # noqa: E402


class MetricsTest(unittest.TestCase):
    def test_average_precision_known_values(self):
        # 완벽한 순서 → 1, 양성이 뒤로 밀리면 작아짐 (손계산)
        self.assertAlmostEqual(m.average_precision([1, 1, 0, 0], [0.9, 0.8, 0.2, 0.1]), 1.0)
        # 순서: 1(0.9) 0(0.8) 1(0.7) → (1/2)*1 + (1/2)*(2/3)
        self.assertAlmostEqual(m.average_precision([1, 0, 1], [0.9, 0.8, 0.7]), 0.5 + 1 / 3)

    def test_constant_score_equals_positive_rate(self):
        y = [1, 0, 0, 0, 1, 0, 0, 0, 0, 0]
        self.assertAlmostEqual(m.average_precision(y, [0.5] * 10), 0.2)

    def test_ties_are_one_threshold(self):
        # 동점 묶음(양 1, 음 1) 먼저: 정밀도 1/2에서 재현율 1/2, 그다음 양성: 2/3
        self.assertAlmostEqual(
            m.average_precision([1, 0, 1], [0.9, 0.9, 0.1]), 0.5 * 0.5 + 0.5 * 2 / 3
        )

    def test_bad_inputs(self):
        with self.assertRaises(ValueError):
            m.average_precision([0, 0], [0.1, 0.2])
        with self.assertRaises(ValueError):
            m.average_precision([1], [0.1, 0.2])
        with self.assertRaises(ValueError):
            m.brier([], [])
        with self.assertRaises(ValueError):
            m.balanced_weights([1, 1])

    def test_brier_and_weights(self):
        self.assertAlmostEqual(m.brier([1, 0], [0.8, 0.4]), (0.04 + 0.16) / 2)
        w0, w1 = m.balanced_weights([1, 0, 0, 0])
        self.assertAlmostEqual(w0 * 3, w1 * 1)  # 두 쪽 가중치 합이 같음
        self.assertAlmostEqual(w1, 2.0)

    def test_calibration_bins(self):
        c = m.calibration([0, 1, 1, 0], [0.05, 0.95, 1.0, 0.5], bins=10)
        self.assertEqual([x["bin"] for x in c], [[0.0, 0.1], [0.5, 0.6], [0.9, 1.0]])
        self.assertEqual(c[-1]["n"], 2)
        self.assertEqual(c[-1]["rate"], 1.0)
        self.assertEqual(sum(x["n"] for x in c), 4)

    def test_pr_lift_is_ap_over_base_rate(self):
        # 찍기(양성 비율)의 몇 배인지: 양성 비율이 날마다 달라도 비교할 수 있게(notes/10 E1)
        self.assertAlmostEqual(m.pr_lift(0.5, 0.1), 5.0)
        self.assertAlmostEqual(m.pr_lift(0.2, 0.2), 1.0)  # 찍기와 같음
        with self.assertRaises(ValueError):
            m.pr_lift(0.5, 0.0)

    def test_constant_score_lift_is_one(self):
        y = [1, 0, 0, 0, 1, 0, 0, 0, 0, 0]
        ap = m.average_precision(y, [0.5] * 10)
        self.assertAlmostEqual(m.pr_lift(ap, sum(y) / len(y)), 1.0)


if __name__ == "__main__":
    unittest.main()
