"""실시간 1분 집계: Kafka 체결·호가를 바로 1분 캔들·호가 요약으로 만들어 serve_*_1m_live에 넣는다.

확정 1분 캔들(Gold → serve_candle_1m)은 평소 4~5분 늦어(09 M72) 1분 예측도 그만큼 늦었다(10 한계).
이 잡은 Gold와 같은 규칙(11 G-003·G-009, pipelines/gold_transform.py)으로 분을 묶어 분이 끝나고
몇 초 뒤에 쓴다. 검증 전 값이고, 확정 캔들이 들어오면 그 값이 우선이다(ml/serve_data.py).
- 본 수집기 A와, A가 끊긴 구간을 채운 예비 수집기 B(11 M-003·M-022)의 메시지만 쓴다.
  호가는 (마켓, 업비트 시각)이 같으면 한 번만 센다(A·B가 겹치는 앞뒤 여유분, M-011과 같은 키).
- 체결은 (마켓, sequential_id)로 중복을 뺀다. 체결이 없던 분은 직전 종가로 채운다(is_filled).
  직전 종가는 시작 10분 전부터 읽은 체결, 없으면 확정 표의 마지막 종가.
- 체결 공백 기록(ops.ingest_gap)이 걸친 분은 has_gap(REST로 다 채운 공백은 뺌, G-004).
- 분이 끝나고 GRACE초 뒤에 쓰고, 그 뒤 늦게 온 체결·공백은 KEEP분 안이면 그 분을 다시 쓴다.
접속 정보는 환경 변수 UPBIT_SERVE_DSN에만 둔다(파일·로그에 쓰지 않음).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal

TRADE_TOPIC = "upbit.trade.raw"
BOOK_TOPIC = "upbit.orderbook.raw"
GAP_TOPIC = "ops.ingest_gap"
PRODUCER = "producer-a"  # 공백 기록은 A 것만 본다(G-004)
PRODUCERS = ("producer-a", "producer-b")  # 11 M-003
MIN = 60_000
LATE_BAD_MS = 600_000  # Silver TIMESTAMP_INVALID와 같음
ZERO = Decimal(0)

CANDLE_COLS = (
    "market",
    "minute_start",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "buy_volume",
    "trade_count",
    "is_filled",
    "has_gap",
)
BOOK_COLS = (
    "market",
    "minute_start",
    "spread_bps_avg",
    "spread_bps_max",
    "imbalance_close",
    "imbalance_avg",
    "bid_size_l1_5_close",
    "ask_size_l1_5_close",
    "snapshot_count",
    "last_event_at",
)


def _upsert(table: str, cols: tuple[str, ...]) -> str:
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols[2:])
    return (
        f"INSERT INTO {table} ({', '.join(cols)}, synced_at) VALUES "
        f"({', '.join(['%s'] * len(cols))}, now()) ON CONFLICT (market, minute_start) "
        f"DO UPDATE SET {sets}, synced_at = now()"
    )


CANDLE_UPSERT = _upsert("serve_candle_1m_live", CANDLE_COLS)
BOOK_UPSERT = _upsert("serve_orderbook_1m_live", BOOK_COLS)
SEED_SQL = (
    "SELECT DISTINCT ON (market) market, close FROM serve_candle_1m "
    "WHERE minute_start >= now() - interval '1 day' ORDER BY market, minute_start DESC"
)


def _env(value: bytes | None, parse_float=float) -> tuple[dict, dict] | None:
    try:
        d = json.loads(value, parse_float=parse_float)
    except (ValueError, TypeError):
        return None
    p = d.get("payload") if isinstance(d, dict) else None
    if d.get("producer_id") not in PRODUCERS or not isinstance(p, dict):
        return None
    return d, p


def parse_trade(value: bytes | None) -> dict | None:
    """체결 봉투 → {market, seq, ms, price, volume, side}. Silver 체결 격리 규칙을 따른다."""
    e = _env(value, Decimal)
    if e is None:
        return None
    d, p = e
    try:
        rest = d.get("source") == "upbit_rest"
        ms = p.get("timestamp") if rest else p.get("trade_timestamp")
        market = p.get("code") or p.get("market")
        price, vol = Decimal(p["trade_price"]), Decimal(p["trade_volume"])
        seq, side = p.get("sequential_id"), p.get("ask_bid")
        if not isinstance(ms, int) or not isinstance(seq, int) or not isinstance(market, str):
            return None
        if not market.startswith("KRW-") or side not in ("BID", "ASK"):
            return None
        if price <= 0 or vol <= 0:
            return None
        if ms > int(d.get("received_at_ms") or 0) + LATE_BAD_MS:
            return None
    except (KeyError, TypeError, ArithmeticError):
        return None
    return {"market": market, "seq": seq, "ms": ms, "price": price, "volume": vol, "side": side}


def _rng(units: list, side: str, a: int, b: int) -> float:
    return sum(float(u[f"{side}_size"]) for u in units[a - 1 : b] if u[f"{side}_price"] > 0)


def parse_book(value: bytes | None) -> dict | None:
    """호가 봉투 → {market, ms, spread_bps, imbalance_30, bid_size_l1_5, ask_size_l1_5}.

    Silver silver_orderbook과 같은 식이고, 30줄이 아니거나 엇갈린 호가는 버린다
    (LEVELS_INVALID·CROSSED_BOOK).
    수량은 float로 더해서 Decimal로 더하는 Gold와 아주 작은 차이가 날 수 있다.
    """
    e = _env(value)
    if e is None:
        return None
    d, p = e
    try:
        units, ms, market = p["orderbook_units"], p["timestamp"], p["code"]
        if not isinstance(units, list) or len(units) != 30 or not isinstance(ms, int):
            return None
        if not isinstance(market, str) or not market.startswith("KRW-"):
            return None
        if ms > int(d.get("received_at_ms") or 0) + LATE_BAD_MS:
            return None
        a1 = units[0]["ask_price"] if units[0]["ask_price"] > 0 else None
        b1 = units[0]["bid_price"] if units[0]["bid_price"] > 0 else None
        if a1 is not None and b1 is not None and a1 <= b1:
            return None
        sa = sum(_rng(units, "ask", a, b) for a, b in ((1, 5), (6, 10), (11, 20), (21, 30)))
        sb = sum(_rng(units, "bid", a, b) for a, b in ((1, 5), (6, 10), (11, 20), (21, 30)))
        spread = None
        if a1 is not None and b1 is not None:
            spread = (a1 - b1) / ((a1 + b1) / 2) * 10000
        return {
            "market": market,
            "ms": ms,
            "spread_bps": spread,
            "imbalance_30": (sb - sa) / (sb + sa) if sa + sb > 0 else None,
            "bid_size_l1_5": _rng(units, "bid", 1, 5),
            "ask_size_l1_5": _rng(units, "ask", 1, 5),
        }
    except (KeyError, TypeError, ZeroDivisionError):
        return None


def parse_gap(value: bytes | None) -> tuple[int, int] | None:
    """공백 기록 → 체결 공백 (시작 ms, 끝 ms). REST로 빠짐없이 채운 공백은 None(G-004)."""
    try:
        g = json.loads(value)
        if g.get("producer_id") != PRODUCER or g.get("msg_type") != "trade":
            return None
        if g.get("recoverable") and (g.get("backfill_failed_markets") or 0) == 0:
            return None
        return int(g["gap_start_ms"]), int(g["gap_end_ms"])
    except (ValueError, TypeError, KeyError, AttributeError):
        return None


def _ts(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, timezone.utc)


class Minutes:
    """분 묶음 상태. 시각은 모두 업비트 이벤트 시각(ms)."""

    def __init__(self, start_ms: int, last_close: dict[str, Decimal], keep_min: int = 15):
        self.next_ms = start_ms // MIN * MIN  # 아직 쓰지 않은 첫 분
        self.first_ms = self.next_ms  # 이보다 앞 분은 일부만 읽었으므로 쓰지 않음
        self.pre: dict[
            str, tuple
        ] = {}  # 시작 전 마지막 체결 ((ms, seq), 가격): 채운 분의 직전 종가
        self.last_close = dict(last_close)
        self.keep = keep_min * MIN
        self.trades: dict[tuple[str, int], dict] = {}
        self.books: dict[tuple[str, int], dict] = {}
        self.gaps: list[tuple[int, int]] = []
        self.rows: dict[tuple[str, int], dict] = {}  # 이미 쓴 캔들(늦은 고침용)
        self.dirty: set[tuple[str, int]] = set()

    def add_trade(self, t: dict) -> None:
        key = (t["market"], t["ms"] // MIN * MIN)
        if key[1] < self.first_ms:
            old = self.pre.get(t["market"])
            if old is None or (t["ms"], t["seq"]) > old[0]:
                self.pre[t["market"]] = ((t["ms"], t["seq"]), t["price"])
            return
        if key[1] < self.next_ms - self.keep:
            return
        b = self.trades.setdefault(key, {"seqs": set(), "volume": ZERO, "buy": ZERO, "n": 0})
        if t["seq"] in b["seqs"]:
            return
        b["seqs"].add(t["seq"])
        k = (t["ms"], t["seq"])
        if "open" not in b or k < b["open"][0]:
            b["open"] = (k, t["price"])
        if "close" not in b or k > b["close"][0]:
            b["close"] = (k, t["price"])
        b["high"] = max(b.get("high", t["price"]), t["price"])
        b["low"] = min(b.get("low", t["price"]), t["price"])
        b["volume"] += t["volume"]
        if t["side"] == "BID":
            b["buy"] += t["volume"]
        b["n"] += 1
        if key[1] < self.next_ms:
            self.dirty.add(key)

    def add_book(self, o: dict) -> None:
        key = (o["market"], o["ms"] // MIN * MIN)
        if key[1] < max(self.first_ms, self.next_ms - self.keep):
            return
        b = self.books.setdefault(
            key,
            {
                "n": 0,
                "sp_sum": 0.0,
                "sp_n": 0,
                "sp_max": None,
                "im_sum": 0.0,
                "im_n": 0,
                "ms": set(),
            },
        )
        if o["ms"] in b["ms"]:  # 같은 스냅샷이 두 수집기에서 옴
            return
        b["ms"].add(o["ms"])
        b["n"] += 1
        if o["spread_bps"] is not None:
            b["sp_sum"] += o["spread_bps"]
            b["sp_n"] += 1
            sp = o["spread_bps"]
            b["sp_max"] = sp if b["sp_max"] is None else max(b["sp_max"], sp)
        if o["imbalance_30"] is not None:
            b["im_sum"] += o["imbalance_30"]
            b["im_n"] += 1
        if "last" not in b or o["ms"] >= b["last"]["ms"]:
            b["last"] = o
        if key[1] < self.next_ms:
            self.dirty.add(("book",) + key)

    def add_gap(self, gap: tuple[int, int]) -> None:
        self.gaps.append(gap)
        lo, hi = gap[0] // MIN * MIN, gap[1] // MIN * MIN
        for key in self.rows:
            if lo <= key[1] <= hi:
                self.dirty.add(key)

    def _has_gap(self, m: int) -> bool:
        return any(lo // MIN * MIN <= m <= hi // MIN * MIN for lo, hi in self.gaps)

    def _candle(self, market: str, m: int) -> dict | None:
        b = self.trades.get((market, m))
        if b is None:
            prev = self.rows.get((market, m - MIN))
            pre = self.pre.get(market)
            close = prev["close"] if prev else pre[1] if pre else self.last_close.get(market)
            if close is None:
                return None
            o = h = lo = c = close
            vol, buy, n, filled = ZERO, ZERO, 0, True
        else:
            o, h, lo, c = b["open"][1], b["high"], b["low"], b["close"][1]
            vol, buy, n, filled = b["volume"], b["buy"], b["n"], False
        return {
            "market": market,
            "minute_start": m,
            "open": o,
            "high": h,
            "low": lo,
            "close": c,
            "volume": vol,
            "buy_volume": buy,
            "trade_count": n,
            "is_filled": filled,
            "has_gap": self._has_gap(m),
        }

    def _book(self, market: str, m: int) -> dict | None:
        b = self.books.get((market, m))
        if b is None:
            return None
        last = b["last"]
        return {
            "market": market,
            "minute_start": m,
            "spread_bps_avg": b["sp_sum"] / b["sp_n"] if b["sp_n"] else None,
            "spread_bps_max": b["sp_max"],
            "imbalance_close": last["imbalance_30"],
            "imbalance_avg": b["im_sum"] / b["im_n"] if b["im_n"] else None,
            "bid_size_l1_5_close": last["bid_size_l1_5"],
            "ask_size_l1_5_close": last["ask_size_l1_5"],
            "snapshot_count": b["n"],
            "last_event_at": last["ms"],
        }

    def close_until(self, now_ms: int, grace_ms: int) -> tuple[list[dict], list[dict]]:
        """now_ms − grace_ms까지 끝난 분과 늦게 고친 분의 (캔들 행, 호가 행)."""
        candles: list[dict] = []
        books: list[dict] = []
        while self.next_ms + MIN + grace_ms <= now_ms:
            m = self.next_ms
            markets = (
                {k[0] for k in self.trades if k[1] == m} | set(self.last_close) | set(self.pre)
            )
            markets |= {k[0] for k in self.rows if k[1] == m - MIN}
            for mk in sorted(markets):
                r = self._candle(mk, m)
                if r is not None:
                    self.rows[(mk, m)] = r
                    candles.append(r)
            books += [r for r in (self._book(k[0], m) for k in self.books if k[1] == m) if r]
            self.next_ms += MIN
        for key in sorted(self.dirty - {(r["market"], r["minute_start"]) for r in candles}):
            if key[0] == "book":
                r = self._book(key[1], key[2])
                if r:
                    books.append(r)
            elif key[1] < self.next_ms:
                candles += self._recompute(*key)
        self.dirty.clear()
        self._prune()
        return candles, books

    def _recompute(self, market: str, m: int) -> list[dict]:
        """그 분과, 그 뒤 직전 종가로 채운 분들을 다시 만든다(늦은 체결이 채움 값을 바꾸므로)."""
        out = []
        while m < self.next_ms:
            r = self._candle(market, m)
            if r is None:
                break
            self.rows[(market, m)] = r
            out.append(r)
            m += MIN
            nxt = self.rows.get((market, m))
            if nxt is None or not nxt["is_filled"]:
                break
        return out

    def _prune(self) -> None:
        cut = self.next_ms - self.keep
        for d in (self.trades, self.books, self.rows):
            for k in [k for k in d if k[1] < cut - MIN]:
                del d[k]
        self.gaps = [g for g in self.gaps if g[1] >= cut - MIN]


def ready_ms(seen: dict[tuple[str, int], int], want: set[str]) -> int | None:
    """칸(토픽, 파티션)마다 읽은 가장 늦은 시각 중 가장 이른 값. 이 시각까지는 다 읽었다고 본다.

    켠 직후 지난 메시지를 따라잡는 중에 분을 닫으면 직전 종가·호가가 빠지므로, 모든 칸이 그 분
    끝을 넘었을 때만 닫는다. 바라는 토픽 중 아직 읽은 칸이 없는 토픽이 있으면 None.
    """
    if not want <= {t for t, _ in seen}:
        return None
    return min(v for (t, _), v in seen.items() if t in want)


def candle_params(rows: list[dict]) -> list[tuple]:
    return [tuple(_ts(r[c]) if c == "minute_start" else r[c] for c in CANDLE_COLS) for r in rows]


def book_params(rows: list[dict]) -> list[tuple]:
    return [
        tuple(_ts(r[c]) if c in ("minute_start", "last_event_at") else r[c] for c in BOOK_COLS)
        for r in rows
    ]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--bootstrap", default="kafka-1:19092,kafka-2:19092,kafka-3:19092")
    ap.add_argument("--every", type=float, default=2.0, help="DB에 쓰는 간격(초)")
    ap.add_argument("--grace", type=float, default=5.0, help="분이 끝나고 기다리는 초")
    ap.add_argument("--keep-hours", type=float, default=3.0, help="live 표 보관 시간")
    ap.add_argument("--schema", default="", help="시작할 때 실행할 표 정의 SQL 파일")
    a = ap.parse_args()
    dsn = os.environ.get("UPBIT_SERVE_DSN")
    if not dsn:
        print("UPBIT_SERVE_DSN이 없습니다", file=sys.stderr)
        return 2

    import psycopg
    from confluent_kafka import Consumer, TopicPartition

    now_ms = int(time.time() * 1000)
    start_ms = now_ms // MIN * MIN - MIN  # 직전 분 처음부터 읽어 첫 분도 온전하게
    since = {
        TRADE_TOPIC: start_ms - 10 * MIN,  # 확정 종가(4~5분 늦음) 뒤의 직전 종가를 잡으려고
        BOOK_TOPIC: start_ms - 5000,
        GAP_TOPIC: now_ms - 3600_000,
    }

    def on_assign(c, parts):
        want = [TopicPartition(p.topic, p.partition, since[p.topic]) for p in parts]
        c.assign(c.offsets_for_times(want, timeout=10))

    consumer = Consumer(
        {
            "bootstrap.servers": a.bootstrap,
            "group.id": "serve-live-1m",
            # 읽은 위치를 커밋만 한다(밀림이 Kafka UI·그룹 조회에 보이게).
            # 시작 위치는 on_assign이 정하므로 커밋한 위치로 이어 읽지는 않는다(2026-12-08)
            "enable.auto.commit": True,
            "auto.commit.interval.ms": 5000,
            "auto.offset.reset": "latest",
        }
    )
    consumer.subscribe([TRADE_TOPIC, BOOK_TOPIC, GAP_TOPIC], on_assign=on_assign)
    with psycopg.connect(dsn, autocommit=True) as conn:
        if a.schema:
            with open(a.schema, encoding="utf-8") as f:
                conn.execute(f.read())
        seed = {m: Decimal(c) for m, c in conn.execute(SEED_SQL).fetchall()}
        mins = Minutes(start_ms, seed)
        print(f"START from={_ts(start_ms).isoformat()} seed_markets={len(seed)}", flush=True)
        last, last_prune = time.monotonic(), 0.0
        seen: dict[tuple[str, int], int] = {}  # (토픽, 파티션) → 읽은 메시지의 가장 늦은 Kafka 시각
        while True:
            for msg in consumer.consume(num_messages=5000, timeout=0.5):
                if msg.error() is not None:
                    continue
                topic = msg.topic()
                if topic == TRADE_TOPIC:
                    t = parse_trade(msg.value())
                    if t:
                        mins.add_trade(t)
                elif topic == BOOK_TOPIC:
                    o = parse_book(msg.value())
                    if o:
                        mins.add_book(o)
                if topic != GAP_TOPIC:
                    k = (topic, msg.partition())
                    seen[k] = max(seen.get(k, 0), msg.timestamp()[1])
                else:
                    g = parse_gap(msg.value())
                    if g:
                        mins.add_gap(g)
            if time.monotonic() - last < a.every:
                continue
            last = time.monotonic()
            ready = ready_ms(seen, {TRADE_TOPIC, BOOK_TOPIC})
            if ready is None:
                continue
            grace = int(a.grace * 1000)
            candles, books = mins.close_until(min(int(time.time() * 1000), ready + grace), grace)
            if candles or books:
                with conn.cursor() as cur:
                    if candles:
                        cur.executemany(CANDLE_UPSERT, candle_params(candles))
                    if books:
                        cur.executemany(BOOK_UPSERT, book_params(books))
                newest = max((r["minute_start"] for r in candles), default=None)
                if newest is not None:
                    print(
                        f"WROTE candles={len(candles)} books={len(books)} "
                        f"minute={_ts(newest).isoformat()}",
                        flush=True,
                    )
            if time.time() - last_prune > 600:
                for t in ("serve_candle_1m_live", "serve_orderbook_1m_live"):
                    conn.execute(
                        f"DELETE FROM {t} WHERE minute_start < now() - make_interval(secs => %s)",
                        (a.keep_hours * 3600,),
                    )
                last_prune = time.time()


if __name__ == "__main__":
    sys.exit(main())
