"""화면용 API: PostgreSQL serve_*만 읽어 코인 목록·1분 캔들·호가 요약·대사 결과를 준다 (07 5단계).

Gold를 직접 읽지 않는다. 쓰기는 없다. 접속 정보는 환경 변수 UPBIT_SERVE_DSN.
web/dist가 있으면 같은 서버가 화면 파일도 준다(별도 웹 서버 없음).
숫자는 화면 표시용으로 float로 바꿔 준다. 정확한 값은 Gold에 있다.
"""

from __future__ import annotations

import os
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi import Path as PathParam
from fastapi.responses import PlainTextResponse
from fastapi.staticfiles import StaticFiles

MARKET = r"^KRW-[A-Z0-9]+$"
MAX_MINUTES = 1440
MAX_DAYS = 30
DIST = Path(__file__).resolve().parents[1] / "web" / "dist"


class Db:
    """psycopg 연결을 감싼다. 테스트는 rows만 있는 가짜로 바꾼다."""

    def __init__(self, conn):
        self.conn = conn

    def rows(self, sql: str, params: tuple = ()) -> list[dict]:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            names = [d[0] for d in cur.description]
            return [dict(zip(names, r)) for r in cur.fetchall()]


def get_db():
    import psycopg

    dsn = os.environ.get("UPBIT_SERVE_DSN")
    if not dsn:
        raise HTTPException(503, "UPBIT_SERVE_DSN 없음")
    try:
        conn = psycopg.connect(dsn, connect_timeout=3)
    except psycopg.OperationalError as e:
        raise HTTPException(503, "DB에 접속할 수 없음") from e
    with conn:
        yield Db(conn)


def plain(v):
    if isinstance(v, list):
        return [plain(x) for x in v]
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    return v


def clean(rows: list[dict]) -> list[dict]:
    return [{k: plain(v) for k, v in r.items()} for r in rows]


app = FastAPI(title="upbit serve API", docs_url="/api/docs", openapi_url="/api/openapi.json")

MarketId = Annotated[str, PathParam(pattern=MARKET, max_length=20)]
DbDep = Annotated[Db, Depends(get_db)]


def known(db: Db, market: str) -> None:
    if not db.rows("SELECT 1 FROM serve_market_current WHERE market = %s", (market,)):
        raise HTTPException(404, f"모르는 마켓: {market}")


@app.get("/api/health")
def health(db: DbDep) -> dict:
    r = db.rows(
        "SELECT max(minute_start) AS last_minute, max(synced_at) AS last_synced_at"
        " FROM serve_candle_1m"
    )
    return {"db": "ok", **clean(r)[0]}


# 화면 표마다 가장 새 행의 나이(초). 노트북 Prometheus가 읽어 '화면 표 멈춤' 경보에 쓴다(14 T-028)
SERVE_AGES = (
    ("serve_candle_1m", "minute_start"),
    ("serve_ticker_live", "event_at"),
    ("serve_candle_1m_live", "minute_start"),
    ("serve_prediction", "minute_start"),
)


@app.get("/metrics", response_class=PlainTextResponse)
def metrics(db: DbDep) -> str:
    """Prometheus 형식. 표가 비어 있으면 그 줄을 빼서 값 없음으로 보이게 한다."""
    lines = ["# TYPE upbit_serve_age_seconds gauge"]
    for table, col in SERVE_AGES:
        r = db.rows(f"SELECT EXTRACT(EPOCH FROM now() - max({col})) AS age FROM {table}")
        age = r[0].get("age") if r else None
        if age is not None:
            lines.append(f'upbit_serve_age_seconds{{table="{table}"}} {float(age):.1f}')
    return "\n".join(lines) + "\n"


@app.get("/api/markets")
def markets(db: DbDep) -> list[dict]:
    """마켓 목록, 현재가(실시간 표가 마지막 확정 분보다 새로우면 그 값, 아니면 마지막 1분 종가)와
    그 시각(price_at), 마지막 확정 1분 캔들의 종가(candle_close)·그 분·동기화 시각,
    마지막 분까지 60분의 거래대금 합과 1분 종가 목록(화면의 변동률·추세선),
    마지막 호가 분의 스프레드와 그 60분 전 스프레드(화면의 스프레드 칸·낮은 마켓),
    최근 10분 안의 마지막 1분 예측(다음 5분 급변동 확률 risk_prob와 그 분 risk_minute, 09 M102)."""
    return clean(
        db.rows(
            "SELECT m.market, m.korean_name, m.english_name, m.is_warning, m.caution_flags,"
            " CASE WHEN t.event_at >= c.minute_start + interval '1 minute'"
            "  OR (c.minute_start IS NULL AND t.event_at IS NOT NULL)"
            "  THEN t.trade_price ELSE c.close END AS close, c.close AS candle_close,"
            " GREATEST(t.event_at, c.minute_start + interval '1 minute') AS price_at,"
            " c.minute_start AS last_minute, c.synced_at,"
            " w.notional_60m, w.closes_60m, o.spread_bps, p.spread_bps_60m_ago,"
            " r.risk_prob, r.risk_minute"
            " FROM serve_market_current m LEFT JOIN LATERAL ("
            "  SELECT close, minute_start, synced_at FROM serve_candle_1m c"
            "  WHERE c.market = m.market ORDER BY minute_start DESC LIMIT 1"
            " ) c ON true LEFT JOIN LATERAL ("
            "  SELECT sum(notional) AS notional_60m,"
            "   array_agg(close ORDER BY minute_start) AS closes_60m"
            "  FROM serve_candle_1m w WHERE w.market = m.market"
            "  AND w.minute_start > c.minute_start - interval '60 minutes'"
            " ) w ON true LEFT JOIN LATERAL ("
            "  SELECT spread_bps_avg AS spread_bps, minute_start FROM serve_orderbook_1m o"
            "  WHERE o.market = m.market ORDER BY minute_start DESC LIMIT 1"
            " ) o ON true LEFT JOIN LATERAL ("
            "  SELECT spread_bps_avg AS spread_bps_60m_ago FROM serve_orderbook_1m q"
            "  WHERE q.market = m.market"
            "  AND q.minute_start <= o.minute_start - interval '60 minutes'"
            "  ORDER BY minute_start DESC LIMIT 1"
            " ) p ON true LEFT JOIN LATERAL ("
            "  SELECT prob AS risk_prob, minute_start AS risk_minute FROM serve_prediction r"
            "  WHERE r.market = m.market AND r.minute_start > now() - interval '10 minutes'"
            "  ORDER BY minute_start DESC LIMIT 1"
            " ) r ON true LEFT JOIN serve_ticker_live t ON t.market = m.market"
            " ORDER BY m.market"
        )
    )


def recent(db: Db, table: str, cols: str, market: str, minutes: int) -> list[dict]:
    """그 마켓의 마지막 분부터 minutes분. 지금이 아니라 마지막 분 기준이라 멈춘 동안도 보인다."""
    known(db, market)
    return clean(
        db.rows(
            f"SELECT {cols} FROM {table} WHERE market = %s AND minute_start > ("
            f" SELECT max(minute_start) FROM {table} WHERE market = %s"
            ") - make_interval(mins => %s) ORDER BY minute_start",
            (market, market, minutes),
        )
    )


INTERVALS = (1, 5, 15, 30)  # 분봉 크기(분). 업비트 분봉과 같은 UTC 경계(한국 시각도 같음)
MAX_BARS = 240
# 1분 캔들을 n분 봉으로 묶는다. 체결 없이 앞 종가로 채운 분(is_filled)은 시가·고가·저가에서 빼고
# (업비트 분봉도 그 구간의 첫 체결이 시가), 봉 안이 모두 채운 분이면 그 종가 하나로 둔다.
# 종가는 마지막 분의 종가(채운 분이면 곧 마지막 체결가). 첫 봉이 잘리지 않게 봉 경계부터 읽는다.
BARS_SQL = (
    "WITH last AS (SELECT max(minute_start) AS t FROM serve_candle_1m WHERE market = %(m)s),"
    " m AS (SELECT date_bin(make_interval(mins => %(i)s), minute_start,"
    "  timestamptz '2000-01-01 00:00:00+00') AS b, c.* FROM serve_candle_1m c, last"
    "  WHERE c.market = %(m)s AND c.minute_start >= date_bin(make_interval(mins => %(i)s),"
    "  last.t, timestamptz '2000-01-01 00:00:00+00') - make_interval(mins => %(back)s))"
    " SELECT b AS minute_start,"
    " coalesce((array_agg(open ORDER BY minute_start) FILTER (WHERE NOT is_filled))[1],"
    "  (array_agg(close ORDER BY minute_start DESC))[1]) AS open,"
    " coalesce(max(high) FILTER (WHERE NOT is_filled),"
    "  (array_agg(close ORDER BY minute_start DESC))[1]) AS high,"
    " coalesce(min(low) FILTER (WHERE NOT is_filled),"
    "  (array_agg(close ORDER BY minute_start DESC))[1]) AS low,"
    " (array_agg(close ORDER BY minute_start DESC))[1] AS close,"
    " sum(volume) AS volume, sum(notional) AS notional, sum(trade_count) AS trade_count,"
    " bool_and(is_filled) AS is_filled, bool_or(has_gap) AS has_gap"
    " FROM m GROUP BY b ORDER BY b"
)


@app.get("/api/markets/{market}/candles")
def candles(
    market: MarketId,
    db: DbDep,
    minutes: Annotated[int, Query(ge=1, le=MAX_MINUTES)] = 120,
    interval: Annotated[int, Query(ge=1, le=30)] = 1,
    count: Annotated[int, Query(ge=1, le=MAX_BARS)] = 120,
) -> list[dict]:
    """1분 캔들(마지막 분부터 minutes분), interval이 5·15·30이면 그 분봉 count개."""
    if interval not in INTERVALS:
        raise HTTPException(422, f"interval은 {INTERVALS} 중 하나")
    if interval == 1:
        cols = (
            "minute_start, open, high, low, close, volume, notional,"
            " trade_count, is_filled, has_gap"
        )
        return recent(db, "serve_candle_1m", cols, market, minutes)
    known(db, market)
    return clean(db.rows(BARS_SQL, {"m": market, "i": interval, "back": interval * (count - 1)}))


@app.get("/api/markets/{market}/orderbook")
def orderbook(
    market: MarketId,
    db: DbDep,
    minutes: Annotated[int, Query(ge=1, le=MAX_MINUTES)] = 60,
) -> list[dict]:
    cols = (
        "minute_start, spread_bps_avg, imbalance_close, bid_size_l1_5_close,"
        " ask_size_l1_5_close, snapshot_count, last_event_at"
    )
    return recent(db, "serve_orderbook_1m", cols, market, minutes)


@app.get("/api/markets/{market}/risk")
def risk(
    market: MarketId,
    db: DbDep,
    minutes: Annotated[int, Query(ge=1, le=MAX_MINUTES)] = 120,
) -> list[dict]:
    """그 마켓의 1분 예측(다음 5분 급변동 확률) 최근 minutes분."""
    return recent(db, "serve_prediction", "minute_start, prob", market, minutes)


@app.get("/api/recon/daily")
def recon_daily(db: DbDep, days: Annotated[int, Query(ge=1, le=MAX_DAYS)] = 14) -> list[dict]:
    return clean(
        db.rows(
            "SELECT recon_date, official_minutes, match_minutes, rounded_minutes, diff_minutes,"
            " missing_minutes, gap_missing_minutes, min_hour_ratio, complete, checked_at"
            " FROM serve_recon_daily ORDER BY recon_date DESC LIMIT %s",
            (days,),
        )
    )


class WebFiles(StaticFiles):
    """화면 파일. index.html 등은 매번 서버에 확인(no-cache)해서 배포 직후 옛 화면이 남지 않게 하고,
    이름에 해시가 든 assets/는 오래 둔다(내용이 바뀌면 이름이 바뀜)."""

    async def get_response(self, path: str, scope):
        r = await super().get_response(path, scope)
        assets = path.replace("\\", "/").startswith("assets/")
        r.headers["Cache-Control"] = "public, max-age=31536000, immutable" if assets else "no-cache"
        return r


if DIST.is_dir():
    app.mount("/", WebFiles(directory=DIST, html=True), name="web")
