"""학습셋 계획용 순수 함수(표준 라이브러리만). Spark·노트북 양쪽 스크립트가 같이 쓴다."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

UTC = timezone.utc
SELECT_FRAC = 0.6  # 마켓 고르기는 앞 60% 시간만(시간순 70%인 train 안쪽에 확실히 들어감)


def selection_end(start: date, end: date, frac: float = SELECT_FRAC) -> datetime:
    """마켓을 거래대금으로 고를 때 쓰는 구간의 끝. start 0시 ~ end 다음 날 0시(UTC)의 frac 지점."""
    if end < start or not 0 < frac < 1:
        raise ValueError("기간 또는 비율이 잘못됨")
    t0 = datetime(start.year, start.month, start.day, tzinfo=UTC)
    t1 = datetime(end.year, end.month, end.day, tzinfo=UTC) + timedelta(days=1)
    return t0 + (t1 - t0) * frac


def check_no_peek(selection_until: datetime, val_start: datetime) -> None:
    """마켓 고르기에 쓴 구간이 검증·시험 구간에 닿으면 멈춘다(시험 정보가 선택에 섞임)."""
    if selection_until > val_start:
        raise ValueError(f"마켓 선택 구간 끝 {selection_until}이 검증 시작 {val_start}보다 늦음")


def pick_markets(notional_by_market: dict[str, float], n: int, always: str) -> list[str]:
    """거래대금 상위 n개 + always(BTC는 시장 피처에 필요). 이름순으로 돌려준다."""
    top = sorted(notional_by_market, key=lambda m: (-notional_by_market[m], m))
    picked = [m for m in top if m != always][:n]
    return sorted({always, *picked})


# ── walk-forward 평가(05 5.1절, RULES 6절) ──
LOOKBACK_MIN = 60  # features/v1.py LOOKBACK
HORIZON_MIN = 5  # features/v1.py HORIZON
EMBARGO_MIN = 10  # features/v1.py EMBARGO
LOCKBOX_DAYS = 2  # 정식 2주 데이터에서 최종 평가 전까지 쓰지 않는 마지막 날 수

# 원천이 다른 구간: train·시험 모두에서 뺀다. (시작, 끝, 이유), UTC.
# 바꾸면 이전 결과와 비교하지 않는다(RULES 6절)
EXCLUDE_WINDOWS = (
    (
        datetime(2026, 12, 4, 22, 5, tzinfo=UTC),
        datetime(2026, 12, 6, 1, 30, tzinfo=UTC),
        "계획 정지(디스크): 호가 없음, 체결은 REST 보충(STATE 12-05 중단)",
    ),
    (
        datetime(2026, 12, 9, 7, 11, tzinfo=UTC),
        datetime(2026, 12, 10, 0, 14, tzinfo=UTC),
        "계획 정지(PC 사용): 호가 없음, 체결은 REST 보충(R20261210-003200-2f4394)",
    ),
    (
        datetime(2026, 12, 11, 0, 41, tzinfo=UTC),
        datetime(2026, 12, 14, 12, 24, tzinfo=UTC),
        "계획 정지: 호가 없음, 체결은 REST 보충(R20261214-122416-a26863)",
    ),
)
SILENT_MIN = 30  # 이만큼 이어서 모든 마켓의 호가가 없으면 정지·긴 공백으로 본다(제안)


def excluded(t: datetime, windows=EXCLUDE_WINDOWS) -> bool:
    """분 t의 피처(과거 60분)나 라벨(다음 5분)이 제외 구간에 닿으면 True."""
    for start, end, _ in windows:
        if start - timedelta(minutes=HORIZON_MIN) <= t < end + timedelta(minutes=LOOKBACK_MIN):
            return True
    return False


def unlisted_gaps(book_minutes, start: datetime, end: datetime, windows=EXCLUDE_WINDOWS) -> list:
    """[start, end)에서 모든 마켓의 호가가 SILENT_MIN분 넘게 없는데 제외 목록에 없는 구간.

    정지한 뒤 EXCLUDE_WINDOWS에 적는 것을 잊으면(12-09·12-11 정지) 학습 때 드러나게 한다.
    """
    slack = timedelta(minutes=SILENT_MIN)  # 정지 앞뒤로 호가가 몇 분 덜 온 것까지 같은 정지로 봄
    marks = [start, *sorted({t for t in book_minutes if start <= t < end}), end]
    out = []
    for a, b in zip(marks, marks[1:]):
        listed = any(  # 읽는 범위의 끝에 걸친 쪽은 정지가 밖으로 이어진 것일 수 있어 보지 않음
            (a == start or s - slack <= a) and (b == end or b <= e + slack) and s <= b and a <= e
            for s, e, _ in windows
        )
        if b - a > slack and not listed:
            out.append((a, b))
    return out


def walk_forward_folds(
    days: list[date], min_train_days: int = 3, lockbox_days: int = 0, final: bool = False
) -> list[tuple[list[date], date]]:
    """(train 날들, 시험 날) 목록. train은 시험 날 앞의 모든 날(늘어나는 창).

    lockbox_days가 있으면 마지막 그만큼의 날은 final=True일 때만 시험 날이 된다(RULES 6절).
    """
    ds = sorted(set(days))
    if min_train_days < 1 or lockbox_days < 0:
        raise ValueError("min_train_days ≥ 1, lockbox_days ≥ 0")
    end = len(ds) if final else len(ds) - lockbox_days
    return [(ds[:i], ds[i]) for i in range(min_train_days, end)]


def in_train(t: datetime, test_day: date) -> bool:
    """시험 날 시작 EMBARGO_MIN분 전보다 앞이면 train(라벨 5분이 시험 날로 넘지 않게)."""
    t0 = datetime(test_day.year, test_day.month, test_day.day, tzinfo=UTC)
    return t < t0 - timedelta(minutes=EMBARGO_MIN)


def label_quantile(label_rule: str) -> float:
    """manifest label_rule('future_range_5m >= p80(...)')에서 백분위(0.80)를 꺼낸다. 없으면 멈춤."""
    import re

    m = re.search(r">= p(\d{1,2})\b", label_rule)
    if not m:
        raise ValueError(f"label_rule에서 백분위를 찾지 못함: {label_rule}")
    return int(m.group(1)) / 100


# 원화 환율로만 움직이는 스테이블코인. 급변동의 뜻이 달라 학습·시험에서 뺄 수 있게 둠(09 M86).
STABLECOINS = ("KRW-USDT", "KRW-USDS", "KRW-USDC", "KRW-USDG", "KRW-EURC")

# 하이퍼파라미터 탐색 한 묶음(RULES 6절 5: 20개 이하, 이유는 원장 note). 0번이 지금 기본값.
# 나무 크기(num_leaves)·학습률과 횟수·잎 최소 행·열 표본·규제를 하나씩 또는 둘씩 바꿈.
SEARCH_GRID = (
    {},
    {"n_estimators": 200},
    {"n_estimators": 400},
    {"n_estimators": 200, "num_leaves": 15},
    {"n_estimators": 200, "num_leaves": 63},
    {"learning_rate": 0.1},
    {"n_estimators": 200, "learning_rate": 0.1},
    {"n_estimators": 200, "learning_rate": 0.1, "num_leaves": 15, "min_child_samples": 200},
    {"n_estimators": 300, "learning_rate": 0.05, "num_leaves": 63, "min_child_samples": 200},
    {"n_estimators": 200, "min_child_samples": 300},
    {"n_estimators": 200, "min_child_samples": 30},
    {"n_estimators": 300, "learning_rate": 0.05, "num_leaves": 7},
    {"n_estimators": 400, "colsample_bytree": 0.5},
    {"n_estimators": 200, "reg_lambda": 5.0},
    {"n_estimators": 200, "num_leaves": 127, "min_child_samples": 500},
    {"n_estimators": 600, "learning_rate": 0.02},
)
SEARCH_KEYS = {"n_estimators", "learning_rate", "num_leaves", "min_child_samples",
               "colsample_bytree", "reg_lambda"}  # fmt: skip


def check_grid(grid) -> None:
    """탐색 묶음이 예산(20개)과 허용 인자 안인지. 어기면 ValueError."""
    if not 1 <= len(grid) <= 20:
        raise ValueError(f"탐색은 한 묶음 1~20개(지금 {len(grid)})")
    for i, p in enumerate(grid):
        bad = set(p) - SEARCH_KEYS
        if bad:
            raise ValueError(f"{i}번에 허용하지 않는 인자 {sorted(bad)}")


def dataset_table(feature_version: str) -> str:
    """학습셋 Delta 표 이름. 피처 버전마다 칸이 달라 표를 나눈다(데이터 사전과 맞추려고, 12)."""
    if feature_version == "v1":
        return "train_dataset"
    if feature_version not in ("v2",):
        raise ValueError(f"모르는 피처 버전 {feature_version}")
    return f"train_dataset_{feature_version}"
