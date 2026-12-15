"""ML 평가 지표(05 3절): PR-AUC(평균 정밀도)·Brier·보정 구간. 표준 라이브러리만 쓴다."""

from __future__ import annotations


def average_precision(y: list[int], s: list[float]) -> float:
    """PR 곡선 아래 넓이(계단식 평균 정밀도). 같은 점수는 한 문턱으로 묶는다.

    점수가 모두 같으면 양성 비율과 같다(항상 같은 값을 내는 기준선 B0).
    """
    if len(y) != len(s):
        raise ValueError("길이가 다름")
    pos = sum(y)
    if pos == 0:
        raise ValueError("양성이 없음")
    order = sorted(range(len(y)), key=lambda i: -s[i])
    ap, tp, seen, k = 0.0, 0, 0, 0
    while k < len(order):
        j = k
        while j < len(order) and s[order[j]] == s[order[k]]:
            tp += y[order[j]]
            j += 1
        seen = j
        new_tp = sum(y[order[i]] for i in range(k, j))
        if new_tp:
            ap += (new_tp / pos) * (tp / seen)
        k = j
    return ap


def pr_lift(ap: float, base: float) -> float:
    """PR-AUC가 찍기(양성 비율)의 몇 배인가. PR-AUC는 양성 비율에 흔들려 날끼리 비교가 어렵다
    (notes/10 E1). 1이면 찍기와 같다."""
    if base <= 0:
        raise ValueError("양성 비율이 0")
    return ap / base


def brier(y: list[int], p: list[float]) -> float:
    if not y or len(y) != len(p):
        raise ValueError("길이가 다르거나 비어 있음")
    return sum((pi - yi) ** 2 for yi, pi in zip(y, p)) / len(y)


def calibration(y: list[int], p: list[float], bins: int = 10) -> list[dict]:
    """확률을 같은 폭 구간으로 나눠 평균 예측과 실제 비율. 빈 구간은 뺀다."""
    out = []
    for b in range(bins):
        lo, hi = b / bins, (b + 1) / bins
        idx = [i for i, x in enumerate(p) if lo <= x < hi or (b == bins - 1 and x == 1.0)]
        if idx:
            out.append(
                {
                    "bin": [round(lo, 2), round(hi, 2)],
                    "n": len(idx),
                    "mean_p": sum(p[i] for i in idx) / len(idx),
                    "rate": sum(y[i] for i in idx) / len(idx),
                }
            )
    return out


def balanced_weights(y: list[int]) -> tuple[float, float]:
    """(음성 가중치, 양성 가중치). 두 쪽 가중치 합이 같게(05 M1 balanced)."""
    n, pos = len(y), sum(y)
    if pos == 0 or pos == n:
        raise ValueError("한쪽 라벨만 있음")
    return n / (2 * (n - pos)), n / (2 * pos)
