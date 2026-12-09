"""수집기 B 공백 채우기: A가 끊긴 구간에 B가 받은 원문을 운영 토픽으로 옮긴다 (11 M-022).

- A의 공백 기록(ops.ingest_gap, producer-a)이 오면, 그 구간 앞뒤 MARGIN_MS를 더한 창에서
  B 토픽(test-b.upbit.*.raw)의 메시지를 Kafka 시각으로 골라
  같은 키·같은 원문으로 운영 토픽에 넣는다.
- 원문은 고치지 않는다(producer_id=producer-b가 그대로 남음, M-001). Bronze는 늘 하던 대로 받고,
  A와 겹치는 앞뒤 여유분은 Silver가 중복으로 뺀다(같은 키면 A가 먼저, M-011).
- B 토픽은 보관을 짧게(12시간) 둔다. 그래서 Bronze에는 B 전체가 아니라 A가 빈 구간만 쌓인다.
- 공백 기록 오프셋은 옮기기를 마친 뒤에만 커밋한다. 중간에 죽어 같은 창을 다시 옮겨도
  같은 키라 Silver가 중복으로 뺀다.
"""

from __future__ import annotations

import argparse
import json
import sys
import time

MARGIN_MS = 2_000
MAX_WINDOW_MS = 30 * 60_000  # 이보다 긴 공백(긴 계획 정지 등)은 옮기지 않고 기록만
READY_WAIT_S = 60
PRIMARY = "producer-a"
GAP_TOPIC = "ops.ingest_gap"
TOPICS = {
    "trade": "upbit.trade.raw",
    "orderbook": "upbit.orderbook.raw",
    "ticker": "upbit.ticker.raw",
}


def fill_window(rec: dict, margin_ms: int = MARGIN_MS, max_ms: int = MAX_WINDOW_MS):
    """옮길 창 (msg_type, 시작 ms, 끝 ms)과 사유. 옮기지 않으면 창은 None."""
    if rec.get("producer_id") != PRIMARY:
        return None, "not_primary"
    kind = rec.get("msg_type")
    if kind not in TOPICS:
        return None, "other_type"
    s, e = rec.get("gap_start_ms"), rec.get("gap_end_ms")
    if not isinstance(s, int) or not isinstance(e, int) or e < s:
        return None, "bad_record"
    if e - s > max_ms:
        return None, "too_long"
    return (kind, s - margin_ms, e + margin_ms), "ok"


def in_window(ts_ms: int, start: int, end: int) -> bool:
    return start <= ts_ms <= end


def pick(messages, start: int, end: int):
    """(Kafka 시각, 키, 원문) 목록에서 창 안의 것만, 받은 순서 그대로."""
    return [(k, v) for ts, k, v in messages if in_window(ts, start, end)]


def ready(end_offsets: list[int], waited_s: float, wait_s: float = READY_WAIT_S) -> bool:
    """B가 창 끝을 지나 받았는지. 칸마다 창 끝 뒤 오프셋이 있으면(-1 아님) 준비됨.

    거래가 드문 칸은 창 끝 뒤 메시지가 한동안 없을 수 있어 wait_s가 지나면 있는 데까지 옮긴다.
    """
    return all(o >= 0 for o in end_offsets) or waited_s >= wait_s


def read_window(consumer, topic: str, start: int, end: int, wait_s: float = READY_WAIT_S):
    """B 토픽에서 창 안 메시지를 읽는다. (메시지 목록, 창 끝까지 기다렸는지)."""
    from confluent_kafka import TopicPartition

    parts = sorted(consumer.list_topics(topic, timeout=10).topics[topic].partitions)
    t0 = time.monotonic()
    while True:
        ends = consumer.offsets_for_times([TopicPartition(topic, p, end + 1) for p in parts], 10)
        waited = time.monotonic() - t0
        if ready([e.offset for e in ends], waited, wait_s):
            break
        time.sleep(2)
    complete = all(e.offset >= 0 for e in ends)
    starts = consumer.offsets_for_times([TopicPartition(topic, p, start) for p in parts], 10)
    stop = {}
    for e in ends:
        if e.offset >= 0:
            stop[e.partition] = e.offset
        else:
            tp = TopicPartition(topic, e.partition)
            stop[e.partition] = consumer.get_watermark_offsets(tp)[1]
    assign = [s for s in starts if s.offset >= 0 and s.offset < stop[s.partition]]
    out, left = [], {s.partition for s in assign}
    if not assign:
        return out, complete
    consumer.assign(assign)
    try:
        while left:
            msgs = consumer.consume(2000, timeout=5)
            if not msgs:
                break
            for m in msgs:
                if m.error() or m.partition() not in left:
                    continue
                if m.offset() >= stop[m.partition()]:
                    left.discard(m.partition())
                    continue
                out.append((m.timestamp()[1], m.key(), m.value()))
                if m.offset() + 1 >= stop[m.partition()]:
                    left.discard(m.partition())
    finally:
        consumer.unassign()
    return out, complete


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:29092,localhost:39092,localhost:49092")
    ap.add_argument("--b-prefix", default="test-b.")
    ap.add_argument("--group", default="gap-fill-b")
    a = ap.parse_args(argv)
    from confluent_kafka import Consumer, KafkaException, Producer

    gaps = Consumer(
        {
            "bootstrap.servers": a.bootstrap,
            "group.id": a.group,
            "enable.auto.commit": False,
            "auto.offset.reset": "latest",  # 처음 켤 때 지난 공백은 옮기지 않음
        }
    )
    reader = Consumer(
        {
            "bootstrap.servers": a.bootstrap,
            "group.id": a.group + "-read",
            "enable.auto.commit": False,
        }
    )
    out = Producer({"bootstrap.servers": a.bootstrap, "enable.idempotence": True, "acks": "all"})
    gaps.subscribe([GAP_TOPIC])
    print(json.dumps({"event": "start", "b_prefix": a.b_prefix}), flush=True)
    try:
        while True:
            m = gaps.poll(5)
            if m is None:
                continue
            if m.error():
                print(json.dumps({"event": "kafka_error", "error": str(m.error())}), flush=True)
                continue
            try:
                rec = json.loads(m.value())
            except ValueError:
                rec = {}
            win, why = fill_window(rec)
            if win is not None:
                kind, start, end = win
                msgs, complete = read_window(reader, a.b_prefix + TOPICS[kind], start, end)
                chosen = pick(msgs, start, end)
                for k, v in chosen:
                    out.produce(TOPICS[kind], key=k, value=v)
                    out.poll(0)
                if out.flush(30) > 0:
                    raise KafkaException("운영 토픽으로 옮기기를 끝내지 못함")
                print(
                    json.dumps(
                        {
                            "event": "filled",
                            "msg_type": kind,
                            "gap_start_ms": rec["gap_start_ms"],
                            "gap_end_ms": rec["gap_end_ms"],
                            "forwarded": len(chosen),
                            "complete": complete,
                        }
                    ),
                    flush=True,
                )
            elif why in ("too_long", "bad_record"):
                print(json.dumps({"event": "skipped", "why": why, "record": rec}), flush=True)
            gaps.commit(message=m, asynchronous=False)
    except KeyboardInterrupt:
        pass
    finally:
        gaps.close()
        reader.close()
        out.flush(30)
    return 0


if __name__ == "__main__":
    sys.exit(main())
