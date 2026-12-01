"""부하 시험: 실제 토픽의 메시지를 정한 속도로 시험용 토픽(lt.*)에 다시 넣는다 (이슈 #10).

    docker run --rm -i --network container:upbit-collector --entrypoint python \
      -v <repo>/experiments:/exp:ro upbit-collector:local /exp/load_gen.py --stage 5x ...

속도는 종류마다 초당 건수. 키와 값은 원본 그대로 쓰므로 칸별 치우침도 원본과 같다.
"""

from __future__ import annotations

import argparse
import json
import threading
import time

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

KINDS = ("trade", "orderbook", "ticker")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="kafka-1:19092,kafka-2:19092,kafka-3:19092")
    ap.add_argument("--stage", required=True)
    ap.add_argument("--seconds", type=int, required=True)
    ap.add_argument("--from-ms", type=int, required=True, help="원본을 읽기 시작할 Kafka 시각")
    for k in KINDS:
        ap.add_argument(f"--{k}", type=float, required=True, help="초당 건수")
    ap.add_argument(
        "--late-min", type=float, default=0, help="0번 칸을 다른 칸보다 이만큼(분) 늦게 보냄"
    )
    a = ap.parse_args()

    admin = AdminClient({"bootstrap.servers": a.bootstrap})
    have = admin.list_topics(timeout=10).topics
    new = [
        NewTopic(
            f"lt.{k}.raw",
            num_partitions=3,
            replication_factor=3,
            config={"retention.ms": "86400000", "compression.type": "zstd"},
        )
        for k in KINDS
        if f"lt.{k}.raw" not in have
    ]
    for f in admin.create_topics(new).values() if new else []:
        f.result()

    prod = Producer(
        {
            "bootstrap.servers": a.bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 20,
            "queue.buffering.max.kbytes": 262144,
        }
    )
    lock = threading.Lock()
    sent = dict.fromkeys(KINDS, 0)
    failed = dict.fromkeys(KINDS, 0)
    nbytes = dict.fromkeys(KINDS, 0)
    late = dict.fromkeys(KINDS, 0.0)
    lat: list[float] = []
    t0 = time.time()

    def cb(kind: str):
        def f(err, msg) -> None:
            with lock:
                if err is None:
                    sent[kind] += 1
                    lat.append(msg.latency())
                else:
                    failed[kind] += 1

        return f

    def run(kind: str, rate: float) -> None:
        topic, out, done = f"upbit.{kind}.raw", f"lt.{kind}.raw", 0
        c = Consumer(
            {
                "bootstrap.servers": a.bootstrap,
                "group.id": f"load-{a.stage}-{kind}",
                "enable.auto.commit": False,
                "queued.max.messages.kbytes": 16384,
            }
        )
        start = c.offsets_for_times([TopicPartition(topic, p, a.from_ms) for p in range(3)], 10)
        c.assign(start)
        # 칸마다 보내는 속도가 달라지면 시각이 크게 벌어지므로, 60초 넘게 앞선 칸은 잠시 멈춘다
        at = {p: a.from_ms for p in range(3)}
        held: set[int] = set()
        on_cb = cb(kind)
        while time.time() - t0 < a.seconds:
            due = int((time.time() - t0) * rate) - done
            if due <= 0:
                time.sleep(0.005)
                continue
            got = c.consume(min(due, 500), 1.0)
            for m in got:
                if m.error():
                    continue
                while True:
                    try:
                        prod.produce(
                            f"lt.{kind}.raw", value=m.value(), key=m.key(), on_delivery=on_cb
                        )
                        break
                    except BufferError:
                        time.sleep(0.01)
                at[m.partition()] = m.timestamp()[1]
                done += 1
                nbytes[kind] += len(m.value())
            lag = {p: t + (a.late_min * 60_000 if p == 0 else 0) for p, t in at.items()}
            now = {p for p, t in lag.items() if t > min(lag.values()) + 60_000}
            if now - held:
                c.pause([TopicPartition(topic, p) for p in now - held])
            if held - now:
                c.resume([TopicPartition(topic, p) for p in held - now])
            held = now
            late[kind] = max(late[kind], (int((time.time() - t0) * rate) - done) / rate)
        c.close()

    ts = [threading.Thread(target=run, args=(k, getattr(a, k))) for k in KINDS]
    for t in ts:
        t.start()
    while any(t.is_alive() for t in ts):
        prod.poll(0.1)
    prod.flush(60)
    el = time.time() - t0
    lat.sort()

    def q(x: float) -> float:
        return round(lat[min(len(lat) - 1, int(len(lat) * x))] * 1000, 1) if lat else 0.0

    print(
        "LOADGEN "
        + json.dumps(
            {
                "stage": a.stage,
                "start_ms": int(t0 * 1000),
                "end_ms": int((t0 + el) * 1000),
                "seconds": round(el, 1),
                "sent": sent,
                "failed": failed,
                "per_s": {k: round(sent[k] / el, 1) for k in KINDS},
                "bytes": nbytes,
                "behind_s_max": {k: round(v, 2) for k, v in late.items()},
                "kafka_ack_ms_p50_p95_p99": [q(0.5), q(0.95), q(0.99)],
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
