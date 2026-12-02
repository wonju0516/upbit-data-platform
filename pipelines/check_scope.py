"""contract_check.py·silver_check.py가 볼 범위(끝난 하루, 호가 시간)를 정한다.

Spark 없이 시험할 수 있게 따로 둔다.
"""

from __future__ import annotations

from datetime import date, datetime
from zoneinfo import ZoneInfo

KST = ZoneInfo("Asia/Seoul")
OLD_ORDERBOOK_HOURS = "2026-11-27/21"  # --date 없이 돌릴 때의 예전 기본값


def today_kst() -> date:
    return datetime.now(KST).date()


def finished_day(text: str, today: date) -> date:
    """Bronze 파티션(ingest_date, 한국 날짜) 하루.

    오늘이나 그 뒤는 아직 쌓이는 중이라 받지 않는다.
    """
    day = date.fromisoformat(text)
    if day >= today:
        raise ValueError(f"{day}는 끝나지 않은 날입니다 (오늘 {today}, 한국 시각)")
    return day


def orderbook_hours(spec: str | None, day: date | None) -> list[tuple[str, int]]:
    """호가를 볼 (날짜, 시) 목록. 빈 목록은 그 하루 전체.

    spec이 없으면: --date가 있으면 하루 전체, 없으면 예전 기본값 한 시간.
    --date와 함께 주면 그 날의 시간만 받는다.
    """
    if not spec:
        if day is not None:
            return []
        spec = OLD_ORDERBOOK_HOURS
    out = []
    for item in spec.split(","):
        d, _, h = item.strip().partition("/")
        hour = int(h)
        if not 0 <= hour <= 23:
            raise ValueError(f"시는 0~23: {item}")
        if day is not None and date.fromisoformat(d) != day:
            raise ValueError(f"--date {day} 밖의 시간: {item}")
        out.append((date.fromisoformat(d).isoformat(), hour))
    return out
