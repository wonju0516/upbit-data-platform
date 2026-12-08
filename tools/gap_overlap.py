"""두 수집기 공백 비교: 1대(A)일 때 빈 시간과 2대(A·B)가 함께 빈 시간을 종류별로 잰다(09 11.1절 D7).

공백 기록 토픽(A: ops.ingest_gap, B: test-b.ops.ingest_gap)을
since부터 실행 시점의 끝 오프셋까지만 읽는다.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys

BOOTSTRAP = "localhost:29092,localhost:39092,localhost:49092"
KINDS = ("trade", "orderbook", "ticker")


def merge(iv: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """겹치거나 맞닿은 구간을 합친다. 길이 0 이하는 버린다."""
    out: list[list[int]] = []
    for s, e in sorted(x for x in iv if x[1] > x[0]):
        if out and s <= out[-1][1]:
            out[-1][1] = max(out[-1][1], e)
        else:
            out.append([s, e])
    return [(s, e) for s, e in out]


def total(iv: list[tuple[int, int]]) -> int:
    return sum(e - s for s, e in merge(iv))


def intersect(a: list[tuple[int, int]], b: list[tuple[int, int]]) -> list[tuple[int, int]]:
    a, b = merge(a), merge(b)
    out, i, j = [], 0, 0
    while i < len(a) and j < len(b):
        s, e = max(a[i][0], b[j][0]), min(a[i][1], b[j][1])
        if s < e:
            out.append((s, e))
        if a[i][1] < b[j][1]:
            i += 1
        else:
            j += 1
    return out


def clip(rows: list[dict], kind: str, since_ms: int, until_ms: int) -> list[tuple[int, int]]:
    """그 종류의 공백을 [since, until] 안으로 자른다."""
    return [
        (max(r["gap_start_ms"], since_ms), min(r["gap_end_ms"], until_ms))
        for r in rows
        if r.get("msg_type") == kind
    ]


def compare(a_rows: list[dict], b_rows: list[dict], since_ms: int, until_ms: int) -> dict:
    """종류마다 A 공백 ms, B 공백 ms, 함께 빈 ms, A 공백 수, 그중 B가 완전히 메운 수."""
    res = {}
    for k in KINDS:
        a, b = clip(a_rows, k, since_ms, until_ms), clip(b_rows, k, since_ms, until_ms)
        both = intersect(a, b)
        a_m = merge(a)
        res[k] = {
            "a_gap_ms": total(a),
            "b_gap_ms": total(b),
            "both_gap_ms": total(both),
            "a_gaps": len(a_m),
            "a_gaps_filled_by_b": sum(1 for g in a_m if not intersect([g], b)),
        }
    return res


def read_gaps(topic: str, since_ms: int, bootstrap: str) -> list[dict]:
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer(
        {"bootstrap.servers": bootstrap, "group.id": "gap-overlap", "enable.auto.commit": False}
    )
    try:
        md = c.list_topics(topic, timeout=10).topics[topic]
        if md.error:
            raise SystemExit(f"토픽을 읽지 못함: {topic}: {md.error}")
        parts = [TopicPartition(topic, p, since_ms) for p in md.partitions]
        starts = c.offsets_for_times(parts, timeout=10)
        rows = []
        for tp in starts:
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, tp.partition), timeout=10)
            start = tp.offset if tp.offset >= 0 else hi
            if start >= hi:
                continue
            c.assign([TopicPartition(topic, tp.partition, start)])
            pos = start
            while pos < hi:
                m = c.poll(5)
                if m is None:
                    raise SystemExit(f"읽기 시간 초과: {topic}[{tp.partition}] {pos}/{hi}")
                if m.error():
                    raise SystemExit(f"읽기 오류: {m.error()}")
                rows.append(json.loads(m.value()))
                pos = m.offset() + 1
        return rows
    finally:
        c.close()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--since", required=True, help="UTC ISO 시각(예: 2026-12-08T00:06:00)")
    ap.add_argument("--a-topic", default="ops.ingest_gap")
    ap.add_argument("--b-topic", default="test-b.ops.ingest_gap")
    ap.add_argument("--bootstrap", default=BOOTSTRAP)
    a = ap.parse_args(argv)
    since = dt.datetime.fromisoformat(a.since).replace(tzinfo=dt.timezone.utc)
    since_ms = int(since.timestamp() * 1000)
    until_ms = int(dt.datetime.now(dt.timezone.utc).timestamp() * 1000)
    if since_ms >= until_ms:
        print("since가 지금보다 늦습니다", file=sys.stderr)
        return 2
    ra, rb = (
        read_gaps(a.a_topic, since_ms, a.bootstrap),
        read_gaps(a.b_topic, since_ms, a.bootstrap),
    )
    out = {
        "since": a.since,
        "hours": round((until_ms - since_ms) / 3.6e6, 2),
        "a_rows": len(ra),
        "b_rows": len(rb),
        "kinds": compare(ra, rb, since_ms, until_ms),
    }
    print(json.dumps(out, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
