"""호가·현재가에 중복·불량 메시지를 넣어 Silver가 정한 대로 나누는지 본다.

T01·T03, 실제 Delta, 임시 폴더.

체결은 silver_replay.py가 본다. 여기서는 같은 쓰기 함수(write_batch)로 호가·현재가를 본다.

spark-submit /tests/silver_bad_cases.py --pipelines /app/pipelines --contracts /contracts
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile

ap = argparse.ArgumentParser()
ap.add_argument("--pipelines", default="/app/pipelines")
ap.add_argument("--contracts", default="/app/contracts")
a = ap.parse_args()
sys.path.insert(0, a.pipelines)

import contract_check as cc  # noqa: E402
import silver_stream as ss  # noqa: E402
import silver_transform as st  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.readwriter import DataFrameWriter  # noqa: E402

spark = SparkSession.builder.appName("silver-bad-cases").getOrCreate()
dic = ss.read_dictionary(a.contracts)
SCHEMA = "value_json string, kafka_topic string, kafka_partition int, kafka_offset bigint"
T0 = 1795800000000  # cc.env의 수신 시각(…100)보다 0.1초 앞
LATE = T0 + 900_000  # 수신보다 15분 뒤 → TIMESTAMP_INVALID
FAILS = []


def say(ok, name, detail=""):
    print("PASS" if ok else "FAIL", name, detail, flush=True)
    if not ok:
        FAILS.append(name)


# ---------- 호가 ----------
def units(n=30, cross=False, touch=False, empty_bid=False):
    out = []
    for i in range(n):
        bid = 0.0 if empty_bid else 99.0 - i
        out.append(
            {
                "ask_price": 100.0 + i,
                "bid_price": 200.0 if cross and i == 0 else 100.0 if touch and i == 0 else bid,
                "ask_size": 1.0,
                "bid_size": 0.0 if empty_bid else 2.0,
            }
        )
    return out


def ob(ts=T0, code="KRW-BTC", drop=None, **kw):
    p = {
        "code": code,
        "timestamp": ts,
        "total_ask_size": 30.0,
        "total_bid_size": 60.0,
        "stream_type": "REALTIME",
        "orderbook_units": units(**kw),
    }
    if drop:
        p.pop(drop)
    return p


def ob_msg(env_kw=None, **kw):
    return cc.env(json.dumps(ob(**kw)), msg_type="orderbook", **(env_kw or {}))


PB = {"producer_id": "producer-b"}  # 수집기 B
OB0 = [
    ("ok", ob_msg()),  # A
    ("ok", ob_msg(ts=T0 + 1000)),  # B
    ("duplicate", ob_msg()),  # A 다시 (같은 배치)
    ("SCHEMA_INVALID", "{깨진 json"),
    ("SCHEMA_INVALID", ob_msg(ts=T0 + 5000, drop="timestamp")),
    ("LEVELS_INVALID", ob_msg(ts=T0 + 6000, n=29)),
    ("CROSSED_BOOK", ob_msg(ts=T0 + 7000, cross=True)),
    ("CROSSED_BOOK", ob_msg(ts=T0 + 7500, touch=True)),  # 매도 1호가 = 매수 1호가도 역전(이하)
    ("UNKNOWN_MARKET", ob_msg(ts=T0 + 8000, code="KRW-ETH")),
    ("TIMESTAMP_INVALID", ob_msg(ts=LATE)),
    ("excluded", ob_msg(ts=T0 + 9000, env_kw={"producer_id": "producer-t"})),
    ("ok", ob_msg(ts=T0 + 2000, empty_bid=True)),  # C: 매수 쪽이 빈 호가는 정상
    # 수집기 2대(M-003·M-011·M-022): 같은 배치에서 B가 앞 오프셋이어도 A를 남긴다
    ("duplicate", ob_msg(ts=T0 + 4000, env_kw=PB)),  # E를 B가 먼저
    ("ok", ob_msg(ts=T0 + 4000)),  # E를 A가 나중에
    ("ok", ob_msg(ts=T0 + 4500, env_kw=PB)),  # F: A가 빈 구간을 B만 받음 → 정상
]
OB1 = [
    ("duplicate", ob_msg(ts=T0 + 1000)),  # B 다시 (다음 배치)
    ("ok", ob_msg(ts=T0 + 3000)),  # D
    ("duplicate", ob_msg(ts=T0 + 3000)),  # D 다시 (같은 배치)
    ("duplicate", ob_msg(ts=T0 + 1000, env_kw=PB)),  # B가 늦게 옮긴 앞뒤 여유분(다음 배치)
]


# ---------- 현재가 ----------
def tk(ts=T0, code="KRW-BTC", price=84200000.0, drop=None, pre_trade=False):
    p = {
        "code": code,
        "timestamp": ts,
        "trade_timestamp": ts - 50,
        "stream_type": "REALTIME",
        "trade_price": price,
        "opening_price": 84000000.0,
        "high_price": 84500000.0,
        "low_price": 83900000.0,
        "prev_closing_price": 84000000.0,
        "signed_change_rate": 0.0023809524,
        "acc_trade_volume": 12.5,
        "acc_trade_price": 1052500000.0,
        "acc_trade_volume_24h": 30.1,
        "acc_trade_price_24h": 2534000000.0,
        "market_state": "ACTIVE",
        "market_warning": "NONE",
        "is_trading_suspended": False,
    }
    if pre_trade:  # M-020: 첫 거래 전에는 가격이 비어 있음
        for k in st.PRE_TRADE_NULL:
            p[k] = None
    if drop:
        p.pop(drop)
    return p


def tk_msg(env_kw=None, **kw):
    return cc.env(json.dumps(tk(**kw)), msg_type="ticker", **(env_kw or {}))


TK0 = [
    ("ok", tk_msg()),  # P
    ("duplicate", tk_msg()),  # P와 내용까지 같음 (같은 배치)
    ("ok", tk_msg(price=84300000.0)),  # 같은 시각, 내용이 다름 → 다른 행
    ("ok", tk_msg(ts=T0 + 1000, code="KRW-NEW", pre_trade=True, env_kw={"market": "KRW-NEW"})),
    ("PRICE_NON_POSITIVE", tk_msg(ts=T0 + 2000, price=0.0)),
    ("UNKNOWN_MARKET", tk_msg(ts=T0 + 3000, code="KRW-ETH")),
    ("TIMESTAMP_INVALID", tk_msg(ts=LATE)),
    ("SCHEMA_INVALID", tk_msg(ts=T0 + 4000, drop="acc_trade_volume")),
    ("SCHEMA_INVALID", "{깨진 json"),
    ("excluded", tk_msg(ts=T0 + 5000, env_kw={"producer_id": "producer-t"})),
]
TK1 = [
    ("duplicate", tk_msg()),  # P 다시 (다음 배치)
    ("ok", tk_msg(ts=T0 + 6000)),
]

CASES = {
    "silver_orderbook": ("upbit.orderbook.raw", OB0, OB1),
    "silver_ticker": ("upbit.ticker.raw", TK0, TK1),
}


def frame(topic, rows, start):
    return spark.createDataFrame(
        [(v, topic, 0, start + i) for i, (_, v) in enumerate(rows)], SCHEMA
    )


def fresh(table):
    lake = tempfile.mkdtemp()
    ss.create_tables(spark, lake, dic, [table])
    return lake


def load(lake, t):
    return spark.read.format("delta").load(f"{lake}/delta/silver/{t}")


def result(lake, table):
    out = {}
    for t in [table, *ss.SIDE]:
        rows = load(lake, t).collect()
        out[t] = sorted(json.dumps(r.asDict(), default=str, sort_keys=True) for r in rows)
    return out


class Crash(Exception):
    pass


def crash_after(step, run):
    """step번째 쓰기(MERGE·append)를 끝낸 직후 죽은 것처럼 만든다."""
    real_sql, real_save, n = type(spark).sql, DataFrameWriter.save, [0]

    def count():
        n[0] += 1
        if n[0] == step:
            raise Crash

    def sql(self, q, *x, **k):
        r = real_sql(self, q, *x, **k)
        if q.startswith("MERGE"):
            count()
        return r

    def save(self, *x, **k):
        real_save(self, *x, **k)
        count()

    type(spark).sql, DataFrameWriter.save = sql, save
    try:
        run()
    except Crash:
        return True
    finally:
        type(spark).sql, DataFrameWriter.save = real_sql, real_save
    return False


for table, (topic, rows0, rows1) in CASES.items():
    print("==", table, flush=True)
    b0, b1 = frame(topic, rows0, 0), frame(topic, rows1, len(rows0))
    expect = [w for w, _ in rows0 + rows1]
    lake = fresh(table)
    n0 = ss.write_batch(b0, 0, table, lake, dic)
    n1 = ss.write_batch(b1, 1, table, lake, dic)
    base = result(lake, table)
    cnt = {k: len(v) for k, v in base.items()}
    want = {
        table: expect.count("ok"),
        "silver_duplicate": expect.count("duplicate"),
        "silver_quarantine": sum(w not in ("ok", "duplicate", "excluded") for w in expect),
        "silver_excluded": expect.count("excluded"),
    }
    say(cnt == want, f"{table} 건수", f"{cnt}")
    say(sum(cnt.values()) == len(expect), f"{table} 건수 대사", f"Bronze {len(expect)}")
    say(n0["silver"] + n1["silver"] == want[table], f"{table} 배치 기록의 건수", f"{n0} {n1}")
    # 격리는 정한 사유로, 중복·제외는 정한 위치의 행으로
    got = {r.src_offset: r.reason_code for r in load(lake, "silver_quarantine").collect()}
    exp = {i: w for i, w in enumerate(expect) if w not in ("ok", "duplicate", "excluded")}
    say(got == exp, f"{table} 격리 사유", str(sorted(got.items())))
    for side, w in (("silver_duplicate", "duplicate"), ("silver_excluded", "excluded")):
        got = sorted(r.src_offset for r in load(lake, side).collect())
        exp = [i for i, x in enumerate(expect) if x == w]
        say(got == exp, f"{table} {side} 위치", str(got))
    ok_rows = load(lake, table)
    if table == "silver_orderbook":
        c = ok_rows.where(f"event_at = timestamp_millis({T0 + 2000})").first()
        say(
            c is not None and c.best_bid_price is None and c.spread_bps is None,
            "한쪽이 빈 호가는 정상으로 남고 매수 1호가는 비어 있음",
        )
    else:
        new = ok_rows.where("market = 'KRW-NEW'").first()
        say(new is not None and new.trade_price is None, "첫 거래 전 현재가는 정상(M-020)")
        same = ok_rows.where(f"market='KRW-BTC' AND event_at = timestamp_millis({T0})").count()
        say(same == 2, "같은 시각이라도 내용이 다르면 두 행", f"{same}행")
    ss.write_batch(b0, 0, table, lake, dic), ss.write_batch(b1, 1, table, lake, dic)
    say(result(lake, table) == base, f"{table} 끝난 배치 다시 실행")
    every = st.mark_duplicates(st.TRANSFORMS[table][1](b0.unionByName(b1)), table)
    names = [c["column"] for c in dic[table]]
    whole = sorted(
        json.dumps(r.asDict(), default=str, sort_keys=True)
        for r in every.where("_status='ok'").select(*names).collect()
    )
    say(whole == base[table], f"{table} 나눠 처리 = 한꺼번에 처리")
    if table == "silver_orderbook":
        # 쓰기 4번(본 표·중복·격리·제외)이 모두 생기도록 다음 배치에 격리·제외 행을 더한다
        extra = [("x", "{깨진 json"), ("x", ob_msg(ts=T0 + 9500, env_kw={"producer_id": "p-t"}))]
        b1x = frame(topic, rows1 + extra, len(rows0))
        ref = fresh(table)
        ss.write_batch(b0, 0, table, ref, dic), ss.write_batch(b1x, 1, table, ref, dic)
        want_ref = result(ref, table)
        for step in range(1, 5):
            lk = fresh(table)
            ss.write_batch(b0, 0, table, lk, dic)
            crashed = crash_after(
                step, lambda b=b1x, t=table, k=lk: ss.write_batch(b, 1, t, k, dic)
            )
            ss.write_batch(b1x, 1, table, lk, dic)
            say(
                crashed and result(lk, table) == want_ref,
                f"{table} {step}번째 쓰기 뒤에 죽음 → 다시 실행",
            )

print("호가·현재가 이상 데이터 시험:", "FAIL" if FAILS else "PASS", FAILS)
sys.exit(1 if FAILS else 0)
