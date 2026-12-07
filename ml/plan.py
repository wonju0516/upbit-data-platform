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
