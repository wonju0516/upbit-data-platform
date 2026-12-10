"""화면용 복사: Gold 최근 분·마켓 현재 행·공식 캔들 대사 결과를 PostgreSQL serve_*에 upsert한다.

운영 스트리밍 앱과 따로 도는 작은 Spark 잡이다(화면용 DB 복사는 운영 앱과 나눔).
- 기본: 지금부터 --minutes 분 전까지. Gold는 늦은 체결로 지난 분을 다시 쓰므로(LOOKBACK) 겹쳐 읽는다
- --day: 그 UTC 날짜 전체(일일 배치의 gold_recompute 뒤)
- --every N: N초마다 되풀이(0이면 한 번)
기본 키 upsert라 같은 분을 여러 번 보내도 결과가 같다.
보관 기간이 지난 분은 지운다(04 7절, 30일 제안).
접속 정보는 환경 변수 UPBIT_SERVE_DSN에만 둔다(파일·로그에 쓰지 않음).
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import time
from datetime import date, datetime, timedelta, timezone

UTC = timezone.utc
KEEP_DAYS = 30
# 마켓 목록은 5분마다 받는다. 가장 최근 목록보다 15분(3번) 넘게 안 보인 마켓은
# 업비트 목록에서 빠진 것
# (상장폐지·이름 변경 전 옛 코드). 대사(recon_candles.REMOVED_AFTER)와 같은 값
REMOVED_AFTER = 900
CANDLE = (
    "market", "minute_start", "open", "high", "low", "close", "volume", "notional",
    "trade_count", "is_filled", "has_gap", "revision", "buy_volume",
)  # fmt: skip
ORDERBOOK = (
    "market", "minute_start", "spread_bps_avg", "imbalance_close",
    "bid_size_l1_5_close", "ask_size_l1_5_close", "snapshot_count", "last_event_at",
    "spread_bps_max", "imbalance_avg",
)  # fmt: skip
MARKET = ("market", "korean_name", "english_name", "is_warning", "caution_flags", "valid_from")
RECON = (
    "recon_date", "official_minutes", "match_minutes", "rounded_minutes", "diff_minutes",
    "missing_minutes", "gap_missing_minutes", "min_hour_ratio", "complete", "checked_at",
)  # fmt: skip
TABLES = {
    "serve_candle_1m": (CANDLE, ("market", "minute_start")),
    "serve_orderbook_1m": (ORDERBOOK, ("market", "minute_start")),
    "serve_market_current": (MARKET, ("market",)),
    "serve_recon_daily": (RECON, ("recon_date",)),
}


def upsert_sql(table: str) -> str:
    cols, keys = TABLES[table]
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c not in keys)
    marks = ", ".join(["%s"] * len(cols))
    return (
        f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({marks}) "
        f"ON CONFLICT ({', '.join(keys)}) DO UPDATE SET {sets}, synced_at = now()"
    )


def prune_sql(table: str) -> str:
    """보관 기간이 지난 분을 지운다. 마켓·대사 표는 지우지 않는다."""
    if table not in ("serve_candle_1m", "serve_orderbook_1m"):
        raise ValueError("분 단위 표만 지운다")
    return f"DELETE FROM {table} WHERE minute_start < %s"


def window(now: datetime, minutes: int, day: date | None) -> tuple[datetime, datetime]:
    """[lo, hi) UTC. 하루 모드는 그날 전체, 아니면 지금부터 minutes분 전까지."""
    if day is not None:
        lo = datetime(day.year, day.month, day.day, tzinfo=UTC)
        return lo, lo + timedelta(days=1)
    if minutes <= 0:
        raise ValueError("minutes는 1 이상")
    hi = now.astimezone(UTC).replace(second=0, microsecond=0) + timedelta(minutes=1)
    return hi - timedelta(minutes=minutes + 1), hi


def dates_between(lo: datetime, hi: datetime) -> list[str]:
    """파티션(event_date)을 고르기 위한 UTC 날짜들."""
    d, last = lo.date(), (hi - timedelta(microseconds=1)).date()
    out = []
    while d <= last:
        out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def recon_row(d: dict) -> tuple:
    """recon_candles.py가 남긴 하루 JSON → serve_recon_daily 한 행(시간 칸을 더함)."""
    hours = d.get("hours") or {}
    keys = ("official", "match", "rounded", "diff", "missing", "gap_missing")
    total = {k: sum(int(h.get(k, 0)) for h in hours.values()) for k in keys}
    checked = datetime.fromtimestamp(int(d["checked_at"]), UTC)
    return (date.fromisoformat(d["date"]), total["official"], total["match"], total["rounded"],
            total["diff"], total["missing"], total["gap_missing"], d.get("market_hour_min"),
            bool(d.get("complete")), checked)  # fmt: skip


def recon_rows(folder: str) -> list[tuple]:
    rows = []
    for path in sorted(glob.glob(f"{folder}/????-??-??.json")):
        with open(path, encoding="utf-8") as f:
            rows.append(recon_row(json.load(f)))
    return rows


def listed_markets(last: dict) -> set | None:
    """{마켓: 마지막으로 목록에서 본 epoch초}에서 지금 업비트 목록에 있는 마켓.

    기록이 없으면 None(모름).
    """
    if not last:
        return None
    latest = max(last.values())
    return {m for m, t in last.items() if latest - t < REMOVED_AFTER}


def keep_listed(rows: list, listed: set | None) -> list:
    """마켓 행(첫 칸 market)에서 목록에 있는 것만. 모르면(None) 그대로 둔다(전부 지우지 않게)."""
    return rows if listed is None else [r for r in rows if r[0] in listed]


def unlisted_delete_sql() -> str:
    return "DELETE FROM serve_market_current WHERE market <> ALL(%s)"


def as_utc(row) -> tuple:
    """Spark가 돌려준 시각(세션 UTC, 시간대 없음)에 UTC를 붙인다(안 붙이면 DB 시간대로 읽힘)."""
    return tuple(
        v.replace(tzinfo=UTC) if isinstance(v, datetime) and v.tzinfo is None else v for v in row
    )


def push(conn, table: str, rows: list) -> int:
    if rows:
        with conn.cursor() as cur:
            cur.executemany(upsert_sql(table), rows)
    return len(rows)


def sync_once(spark, conn, lake: str, lo: datetime, hi: datetime, recon: str) -> dict:
    from pyspark.sql import functions as F

    days = dates_between(lo, hi)

    def recent(table: str, cols):
        df = spark.read.format("delta").load(f"{lake}/delta/gold/{table}")
        df = df.where(F.col("event_date").isin(days))
        df = df.where((F.col("minute_start") >= F.lit(lo)) & (F.col("minute_start") < F.lit(hi)))
        return [as_utc(r) for r in df.select(*cols).collect()]

    m = spark.read.format("delta").load(f"{lake}/delta/gold/dim_market").where("is_current")
    # dim_market은 목록에서 빠진 마켓을 닫지 않아(11 G-005) Silver 최근 목록으로 거른다(14 T-035)
    today = datetime.now(UTC).date()
    st = (
        spark.read.format("delta")
        .load(f"{lake}/delta/silver/silver_market_status")
        .where(F.col("event_date") >= F.lit(today - timedelta(days=2)))
        .groupBy("market")
        .agg(F.unix_seconds(F.max("polled_at")).alias("last"))
        .collect()
    )
    listed = listed_markets({r["market"]: r["last"] for r in st})
    rows = {
        "serve_candle_1m": recent("fact_candle_1m", CANDLE),
        "serve_orderbook_1m": recent("fact_orderbook_1m", ORDERBOOK),
        "serve_market_current": keep_listed(
            [as_utc(r) for r in m.select(*MARKET).collect()], listed
        ),
        "serve_recon_daily": recon_rows(recon) if recon else [],
    }
    out = {t: push(conn, t, r) for t, r in rows.items()}
    cut = datetime.now(UTC) - timedelta(days=KEEP_DAYS)
    with conn.cursor() as cur:
        if listed:
            cur.execute(unlisted_delete_sql(), (sorted(listed),))
            out["unlisted_removed"] = cur.rowcount
        for t in ("serve_candle_1m", "serve_orderbook_1m"):
            cur.execute(prune_sql(t), (cut,))
            out[f"pruned_{t}"] = cur.rowcount
    conn.commit()
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--lake", required=True)
    ap.add_argument("--minutes", type=int, default=30, help="지금부터 몇 분 전까지 (기본 30)")
    ap.add_argument("--day", type=date.fromisoformat, help="이 UTC 날짜 전체")
    ap.add_argument("--recon", default="", help="recon_candles JSON 폴더(비우면 대사는 건너뜀)")
    ap.add_argument("--every", type=int, default=0, help="되풀이 간격(초), 0이면 한 번")
    ap.add_argument("--schema", default="", help="시작할 때 실행할 표 정의 SQL 파일")
    a = ap.parse_args()
    dsn = os.environ.get("UPBIT_SERVE_DSN")
    if not dsn:
        ap.error("UPBIT_SERVE_DSN 환경 변수가 필요합니다")

    import psycopg
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("upbit-serve-sync")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    with psycopg.connect(dsn) as conn:
        if a.schema:
            with open(a.schema, encoding="utf-8") as f:
                conn.execute(f.read())
            conn.commit()
        while True:
            t0 = time.time()
            lo, hi = window(datetime.now(UTC), a.minutes, a.day)
            out = sync_once(spark, conn, a.lake, lo, hi, a.recon)
            out |= {
                "from": lo.isoformat(),
                "to": hi.isoformat(),
                "seconds": round(time.time() - t0, 1),
            }
            print(f"SERVE {json.dumps(out)}", flush=True)
            if a.every <= 0 or a.day:
                return 0
            time.sleep(max(1.0, a.every - (time.time() - t0)))


if __name__ == "__main__":
    raise SystemExit(main())
