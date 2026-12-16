"""Gold 1분 캔들을 업비트 공식 1분 캔들과 시간별로 맞춰 본다 (운영 앱과 따로 도는 읽기 전용 배치).

하루는 UTC 날짜(한국 시각 오전 9시 시작)이고 결과는 --out/<날짜>.json 에 적는다.
판정(06 문서 1절): OHLC가 모두 같고 거래량 차이가 1e-8 미만. 공식에 없는 분은 우리도 없어야 한다.
rounded는 OHLC가 같고 거래량만 비율 1e-15 이하로 다른 분으로, 일치에 넣지 않고 원인 분류로만 센다.
그 마켓의 그 분에 공백(has_gap)이 기록돼 있으면 gap_missing으로 따로 센다.
일치율은 마켓 × 1시간 칸으로도 본다(09 9-2절 P2).
REST로 보충한 체결이 한 건이라도 섞인 분은 '실시간만' 일치율(ws_*)에서 뺀다: 계획 정지처럼
하루 전체가 REST 보충이면 전체 일치율은 REST 체결 합 = 공식 REST 캔들만 보여 주고 실시간 수집
경로의 정확도는 보여 주지 않는다(14 T-051).
코드 이름 변경(예: 12-09 KRW-CPOOL→KRW-CLEAR): 업비트는 새 코드로 그날 전체 캔들을 주고
우리는 같은 시간을 옛 코드로 가진다. 옛 코드(공식 조회 404)의 우리 캔들이 새 코드 공식 캔들과
겹치는 분에서 모두 일치하고, 그런 새 코드가 하나뿐이며, 겹침이 MIN_RENAME_OVERLAP분 이상일
때만 옛 코드 분을 새 코드로 이어 본다(14 T-033).
"""

import argparse
import json
import os
import time
import urllib.error
import urllib.request
from collections import defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal

URL = "https://api.upbit.com/v1/candles/minutes/1?market={}&to={}&count=200"
OFFICIAL = (
    "opening_price",
    "high_price",
    "low_price",
    "trade_price",
    "candle_acc_trade_volume",
)
TINY = Decimal("1e-8")
RELATIVE = Decimal("1e-15")
KEYS = ("official", "match", "rounded", "diff", "missing", "gap_missing", "only_ours")
# 실시간만: REST 보충 체결이 없는 공식 분. 판정한 분 = ws_official - ws_gap_missing
WS_KEYS = ("ws_official", "ws_match", "ws_gap_missing")
SETTLE = 900  # 오늘을 볼 때 최근 15분은 아직 만드는 중이라 뺀다
MIN_RENAME_OVERLAP = 10  # 이름 변경으로 볼 최소 겹침 분(우연히 같은 짧은 구간을 막음)
# 마켓 목록은 5분마다 받는다. 가장 최근 목록보다 이만큼 앞에서 끝난 마켓을 '목록에서 빠짐'으로 본다
REMOVED_AFTER = 900  # serve_sync·exporter와 같은 값(목록 3번)


def epoch(day):
    return int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp())


def official(market, t0, t1, pause):
    """공식 캔들 {분: (O,H,L,C,V)}. 상장 폐지로 조회할 수 없으면 None."""
    out, to = {}, t1
    while to > t0:
        iso = datetime.fromtimestamp(to, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for k in range(6):
            time.sleep(pause)
            try:
                req = urllib.request.Request(
                    URL.format(market, iso), headers={"Accept": "application/json"}
                )
                with urllib.request.urlopen(req, timeout=10) as r:
                    rows = json.load(r, parse_float=Decimal)
                break
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    return None
            except (OSError, ValueError):
                pass
            time.sleep(2 + k * 2)
        else:
            raise SystemExit(f"공식 캔들 조회 실패 {market}")
        if not rows:
            break
        for r in rows:
            t = int(
                datetime.strptime(r["candle_date_time_utc"], "%Y-%m-%dT%H:%M:%S")
                .replace(tzinfo=timezone.utc)
                .timestamp()
            )
            if t0 <= t < t1:
                out[t] = tuple(Decimal(r[c]) for c in OFFICIAL)
        to = t
    return out


def compare(a, b):
    """ "match", 거래량 반올림만큼만 다르면 "rounded", 그 밖은 "diff"."""
    if a[:4] != b[:4]:
        return "diff"
    gap = abs(a[4] - b[4])
    if gap < TINY:
        return "match"
    return "rounded" if gap <= b[4] * RELATIVE else "diff"


def judge(mine, off, gap_minutes, t0, rest_minutes=frozenset()):
    """한 마켓을 시간별로 센다. mine·off는 {분: (O,H,L,C,V)}, gap_minutes는 이 마켓의 공백 분,
    rest_minutes는 REST 보충 체결이 섞인 분(실시간만 일치율에서 뺌)."""
    hours = defaultdict(lambda: dict.fromkeys(KEYS + WS_KEYS, 0))
    bad = []
    for t in sorted(off.keys() | mine.keys()):
        h = hours[(t - t0) // 3600]
        if t not in off:
            h["only_ours"] += 1
            bad.append([t, "only_ours"])
            continue
        h["official"] += 1
        ws = t not in rest_minutes
        h["ws_official"] += ws
        verdict = compare(mine[t], off[t]) if t in mine else "missing"
        if verdict == "match":
            h["match"] += 1
            h["ws_match"] += ws
        elif verdict == "missing" and t in gap_minutes:
            h["gap_missing"] += 1
            h["ws_gap_missing"] += ws
        else:
            h[verdict] += 1
            bad.append([t, verdict])
    return hours, bad


def find_renames(ours, offs, skipped):
    """{옛 코드: (새 코드, 겹친 분)}. ours는 {마켓: {분: OHLCV}}, offs는 {마켓: 공식 또는 None}.

    옛 코드의 우리 분 중 새 코드 공식에 있고 새 코드로는 우리에게 없는 분을 겹침으로 본다.
    겹침이 MIN_RENAME_OVERLAP 미만, 한 분이라도 다름, 후보가 둘 이상이면 이름 변경으로 보지 않는다.
    """
    out = {}
    for old in skipped:
        mine = ours.get(old) or {}
        found = []
        for new, off in offs.items():
            if off is None or new == old:
                continue
            have = ours.get(new) or {}
            shared = [t for t in mine if t in off and t not in have]
            if len(shared) < MIN_RENAME_OVERLAP:
                continue
            if all(compare(mine[t], off[t]) == "match" for t in shared):
                found.append((new, len(shared)))
        if len(found) == 1:
            out[old] = found[0]
    return out


def apply_renames(ours, gap_of, renames, rest_of=None):
    """옛 코드 분을 새 코드로 옮긴다. 새 코드에 이미 있는 분은 그대로 둔다(새 코드 우선)."""
    for old, (new, _) in renames.items():
        merged = dict(ours.get(old, {}))
        merged.update(ours.get(new, {}))
        ours[new] = merged
        gap_of[new] = gap_of[new] | gap_of[old]
        if rest_of is not None:
            rest_of[new] = rest_of[new] | rest_of[old]


def classify_skipped(skipped, renames, ours, status):
    """공식 404로 건너뛴 마켓을 나눈다.

    status는 {마켓: (마지막으로 목록에서 본 시각, 그때 유의 표시)}.

    renamed: 이름 변경으로 이어 봄. delisted: 목록에서 빠졌고 빠지기 직전 유의 표시가 있었음(BLUR).
    listed_but_404: 아직 목록에 있는데 공식 캔들이 없음. unexplained: 그 밖.
    warn: 사람이 볼 것 — listed_but_404, 또는 unexplained인데 그날 우리 데이터가 있음.
    """
    latest = max((t for t, _ in status.values()), default=None)
    out = []
    for m in skipped:
        last, warning = status.get(m, (None, False))
        mine = len(ours.get(m) or {})
        if m in renames:
            kind = "renamed"
        elif last is not None and latest - last < REMOVED_AFTER:
            kind = "listed_but_404"
        elif last is not None and warning:
            kind = "delisted"
        else:
            kind = "unexplained"
        warn = kind == "listed_but_404" or (kind == "unexplained" and mine > 0)
        out.append(
            {"market": m, "kind": kind, "our_minutes": mine, "last_listed": last, "warn": warn}
        )
    return out


def skipped_warnings(details):
    return [d["market"] for d in details if d["warn"]]


def result_code(result):
    """기존 OHLCV 판정의 불일치를 실행 실패로 전달한다. 공백 누락은 별도 보고한다."""
    return 1 if result["mismatches"] else 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--date", type=date.fromisoformat, required=True)
    ap.add_argument("--pause", type=float, default=0.2, help="REST 호출 사이 초")
    a = ap.parse_args()
    t0 = epoch(a.date)
    t1 = min(t0 + 86400, int(time.time() - SETTLE) // 3600 * 3600)
    if t1 <= t0:
        raise SystemExit("아직 끝난 시간이 없음")

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = SparkSession.builder.getOrCreate()
    rows = (
        spark.read.format("delta")
        .load(f"{a.lake}/delta/gold/fact_candle_1m")
        .where((F.col("event_date") == F.lit(a.date)) & ~F.col("is_filled"))
        .select(
            "market",
            F.unix_seconds("minute_start").alias("m"),
            "open",
            "high",
            "low",
            "close",
            "volume",
        )
        .where(F.col("m") < t1)
        .collect()
    )
    gaps = (
        spark.read.format("delta")
        .load(f"{a.lake}/delta/gold/fact_candle_1m")
        .where((F.col("event_date") == F.lit(a.date)) & F.col("has_gap"))
        .select("market", F.unix_seconds("minute_start").alias("m"))
        .where(F.col("m") < t1)
        .collect()
    )
    # REST로 보충한 체결이 섞인 (마켓, 분). Gold 캔들에는 출처 칸이 없어 Silver에서 본다
    rest = (
        spark.read.format("delta")
        .load(f"{a.lake}/delta/silver/silver_trade")
        .where((F.col("event_date") == F.lit(a.date)) & (F.col("source") == "upbit_rest"))
        .select("market", F.unix_seconds(F.date_trunc("minute", "event_at")).alias("m"))
        .where(F.col("m") < t1)
        .distinct()
        .collect()
    )
    # 우리 데이터가 하나도 없는 마켓도 봐야 하므로 전체 마켓 목록을 쓴다
    listed = spark.read.format("delta").load(f"{a.lake}/delta/gold/dim_market")
    markets = {r["market"] for r in listed.select("market").distinct().collect()}
    # 폐지·이름 변경 구분용: 마켓마다 마지막으로 목록에서 본 시각과 그때 유의 표시
    st = (
        spark.read.format("delta")
        .load(f"{a.lake}/delta/silver/silver_market_status")
        .groupBy("market")
        .agg(
            F.unix_seconds(F.max("polled_at")).alias("last"),
            F.max_by("is_warning", "polled_at").alias("warning"),
        )
        .collect()
    )
    status = {r["market"]: (r["last"], bool(r["warning"])) for r in st}
    spark.stop()
    gap_of = defaultdict(set)
    for r in gaps:
        gap_of[r["market"]].add(r["m"])
    rest_of = defaultdict(set)
    for r in rest:
        rest_of[r["market"]].add(r["m"])
    ours = defaultdict(dict)
    for r in rows:
        ours[r["market"]][r["m"]] = tuple(r)[2:]

    hours = defaultdict(lambda: {**dict.fromkeys(KEYS + WS_KEYS, 0), "gap_minutes": 0})
    for m in {r["m"] for r in gaps}:
        hours[(m - t0) // 3600]["gap_minutes"] += 1
    cells = []  # 마켓 × 1시간: [마켓, 시간, 일치, 판정한 분]
    bad = []
    markets = sorted(m for m in markets | ours.keys() if m.startswith("KRW-"))
    offs = {}
    for i, market in enumerate(markets):
        offs[market] = official(market, t0, t1, a.pause)
        if i % 50 == 49:
            print(f"{a.date} 공식 조회 {i + 1}/{len(markets)}", flush=True)
    skipped = [m for m in markets if offs[m] is None]
    renames = find_renames(ours, offs, skipped)
    apply_renames(ours, gap_of, renames, rest_of)
    for old, (new, n) in renames.items():
        print(f"[recon] 이름 변경 {old} → {new}: 겹친 {n}분 모두 일치", flush=True)
    details = classify_skipped(skipped, renames, ours, status)
    for d in details:
        tag = "WARN" if d["warn"] else "[recon]"
        what = f"{d['market']}: {d['kind']}, 그날 우리 분 {d['our_minutes']}"
        print(f"{tag} 건너뜀 {what}", flush=True)
    for i, market in enumerate(markets):
        off = offs[market]
        if off is None:
            continue
        counts, wrong = judge(ours.get(market, {}), off, gap_of[market], t0, rest_of[market])
        for h, c in counts.items():
            for k, v in c.items():
                hours[h][k] += v
            judged = c["official"] - c["gap_missing"]
            if judged:
                cells.append([market, h, c["match"], judged])
        for t, why in wrong:
            mine = [str(x) for x in ours.get(market, {}).get(t, ())]
            bad.append([market, t, why, mine, [str(x) for x in off.get(t, ())]])
        if i % 50 == 49:
            print(f"{a.date} {i + 1}/{len(markets)} 불일치 {len(bad)}", flush=True)

    result = {
        "date": str(a.date),
        "until": t1,
        "complete": t1 == t0 + 86400,
        "checked_at": int(time.time()),
        "markets": len(markets) - len(skipped),
        "skipped": skipped,
        "renames": [[old, new, n] for old, (new, n) in sorted(renames.items())],
        "skipped_detail": details,
        "skipped_warn": skipped_warnings(details),
        "hours": {str(h): v for h, v in sorted(hours.items())},
        "mismatches": len(bad),
        "market_hours": len(cells),
        "market_hours_exact": sum(c[2] == c[3] for c in cells),
        "market_hour_min": min((c[2] / c[3] for c in cells), default=None),
        "market_hours_worst": sorted((c for c in cells if c[2] < c[3]), key=lambda c: c[2] / c[3])[
            :20
        ],
        "mismatch_sample": bad[:50],
    }
    os.makedirs(a.out, exist_ok=True)
    tmp = os.path.join(a.out, f".{a.date}.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False)
    os.replace(tmp, os.path.join(a.out, f"{a.date}.json"))
    total = {k: sum(h[k] for h in hours.values()) for k in KEYS + WS_KEYS}
    print(f"[recon] {a.date} 마켓 {result['markets']} {total}")
    print(f"[recon] 마켓×시간 {len(cells)}칸, 최소 {result['market_hour_min']}")
    code = result_code(result)
    print("FAIL" if code else "PASS", "공식 캔들 대사", flush=True)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
