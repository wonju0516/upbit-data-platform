"""PC 쪽 지표 수집기. 운영 프로그램은 건드리지 않고 읽기만 해서 Prometheus 형식으로 내보낸다.

읽는 곳: 수집기 상태 파일, Kafka 오프셋, HDFS(체크포인트·Delta 로그), NameNode JMX, Spark 화면 API.
한 곳을 못 읽어도 나머지는 내보내고 upbit_scrape_ok{source}=0 으로 알린다.
"""

import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock

from confluent_kafka import Consumer, TopicPartition

BOOTSTRAP = os.environ.get("BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
NAMENODE = os.environ.get("NAMENODE", "http://namenode:9870")
# master 둘 중 일하는(ALIVE) 쪽을 읽는다. 대기(STANDBY) 쪽은 worker가 0으로 보인다 (09 M56)
SPARK_MASTER = os.environ.get("SPARK_MASTER", "http://spark-master:8080,http://spark-master-2:8080")
SPARK_DRIVER = os.environ.get("SPARK_DRIVER", "http://upbit-bronze:4040")
INGEST_DIR = os.environ.get("INGEST_DIR", "/app/data/ingest")
# 마지막으로 본 마켓 목록. 24시간 넘게 멈췄다 켜면 Kafka 창 안에 그 전 목록이 없어서(14 T-038)
# 이 파일과 다시 켠 뒤 목록을 비교해 멈춘 동안 바뀐 마켓을 찾는다
MARKET_STATE = os.environ.get("MARKET_STATE", "/app/data/monitor/markets.json")
PORT = int(os.environ.get("PORT", "9101"))
TIMEOUT = 5
CACHE_SECONDS = 10
TOPICS = [
    "upbit.trade.raw",
    "upbit.orderbook.raw",
    "upbit.ticker.raw",
    "upbit.market.raw",
    "ops.ingest_gap",
]
STREAMS = {
    "trade": "upbit.trade.raw",
    "orderbook": "upbit.orderbook.raw",
    "ticker": "upbit.ticker.raw",
}
# 예비 수집기 B의 공백 기록(11 M-022). A 공백 중 B도 비었던 시간만 "되살릴 수 없는 공백"이다
B_GAP_TOPIC = "test-b.ops.ingest_gap"
SETTLE_MS = 180_000  # B 공백 기록이 늦게 와도 반영되게 A 공백이 끝나고 기다리는 시간
B_KEEP_MS = 6 * 3_600_000  # 겹침 계산용으로 들고 있는 B 공백 기록 기간
BOTH_SINCE_MS = int(os.environ.get("BOTH_SINCE_MS", "1796688390000"))  # B 시작 12-08 09:06:30 KST
KST = timezone(timedelta(hours=9))  # 컨테이너 시간대는 UTC라 알림 시각을 한국 시각으로 고정
SAMPLE = 100  # 지연을 잴 때 칸마다 볼 최근 메시지 수
RECON_DIR = os.environ.get("RECON_DIR", "/app/data/recon")
# 운영 PC에서 조사·시험을 돌리는 동안의 표시 (tools/work_mark.py가 씀, 09 경보 운영 규칙)
WORK_FILE = os.environ.get("WORK_FILE", "/app/data/ops/work.json")
# PC 운영 장치가 남기는 파일(14 T-011 frag-guard 30초마다, T-040 메모리 기록 작업 5초마다).
# 멈추거나 실패해도 로그에만 남아 몰랐다(13 C-076) → 나이·오류를 경보로 낸다.
# 파일이 없으면 나이 OPS_MISSING_S
FRAG_FILE = os.environ.get("FRAG_FILE", "/app/data/ops/frag.json")
WIN_MEM_FILE = os.environ.get("WIN_MEM_FILE", "/app/data/ops/win_mem.txt")
OPS_MISSING_S = 10**9
RECON_DAYS = 7
# 일일 배치 결과(tools/run_checks.py 기본 이름 checks_<대상 날짜>_<시각>.json). 06 3절 14시 경보
PROBES_DIR = os.environ.get("PROBES_DIR", "/app/data/probes")
CHECK_FILE = re.compile(r"^checks_(\d{4}-\d\d-\d\d)_\d{6}\.json$")
# dags/daily_checks.py JOBS와 같음(시험이 비교). 모두 통과한 날이 '일일 배치 완료'
DAILY_JOBS = (
    "compact",
    "silver",
    "gold_recompute",
    "gold",
    "recon",
    "recon_candles",
    "contract",
    "ai_ready",
    "compact_gold",
    "vacuum_daily",
)
RECON_KEYS = ("official", "match", "rounded", "diff", "missing", "gap_missing", "gap_minutes")
WS_KEYS = ("ws_official", "ws_match", "ws_gap_missing")  # pipelines/recon_candles.py와 같음
LAYERS = ("bronze", "silver", "gold")
SOURCES = (
    "ingest",
    "ops",
    "host",
    "kafka",
    "stream",
    "tables",
    "files",
    "recon",
    "daily",
    "markets",
    "queries",
    "hdfs",
    "spark",
    "work",
)
RECON_FILE = re.compile(r"^\d{4}-\d\d-\d\d\.json$")
MARKET_TOPIC = "upbit.market.raw"
# 마켓 목록은 5분마다 온다. 가장 최근 목록보다 15분(3번) 넘게 안 보이면 목록에서 빠진 것
MARKET_GONE_MS = 900_000
MARKET_WINDOW_MS = 86_400_000  # 바뀐 마켓을 찾는 기간이자 처음 켤 때 거슬러 읽는 범위
# 경보로 띄워 두는 기간. Discord에는 처음 한 번 가므로,
# 길게 두면 다음 변화 알림에 지난 변화가 다시 섞인다. 재는 기준은 사건 시각이 아니라 exporter가
# 처음 알아챈 때다: 수집·폴링이 1시간 넘게 멈췄다 돌아오면 사건 시각은 이미 1시간 전이라
# 한 번도 안 갔다(12-15 검토, 14 T-043)
MARKET_ALERT_MS = 3_600_000
VERSION = re.compile(r"^(\d{20})\.json$")


def market_changes(seen, since_ms, now_ms):
    """마켓 목록 기록에서 바뀐 마켓을 찾는다.

    seen은 {마켓: [처음 본 ms, 마지막 본 ms, 마지막 유의 표시, 한글 이름]},
    돌려주는 것은 [(마켓, 종류, 설명, 시각 ms)].

    빠진 마켓은 같은 한글 이름의 새 마켓이 하나 생겼으면 이름 변경(CPOOL→CLEAR), 빠지기 직전 유의
    표시면 상장폐지(BLUR), 아니면 이유 모름. 처음 읽기 시작한 때부터 있던 마켓은 새 상장이 아니다.
    창 안의 첫 목록도 기준으로 본다: 24시간 넘게 멈췄다 켜면 창 안에 그 전 목록이 없어, 다시 켠 때
    처음 본 마켓이 모두 새 상장으로 보였다(2026-12-14 305개 거짓 경보, 14 T-038).
    """
    if not seen:
        return []
    latest = max(v[1] for v in seen.values())
    base = max(since_ms, min(v[0] for v in seen.values()))
    gone = {
        m: v
        for m, v in seen.items()
        if latest - v[1] >= MARKET_GONE_MS and now_ms - v[1] < MARKET_WINDOW_MS
    }
    new = {
        m: v
        for m, v in seen.items()
        if v[0] - base >= MARKET_GONE_MS and now_ms - v[0] < MARKET_WINDOW_MS
    }
    return classify_changes(gone, new)


def classify_changes(gone, new):
    """빠진 마켓·새 마켓 → [(마켓, 종류, 설명, 시각 ms)].

    시각은 빠진 것은 마지막 본 때, 새 것은 처음 본 때.
    """
    out, renamed = [], set()
    for m, v in sorted(gone.items()):
        # 자기 자신은 빼야 한다: 24시간 안에 상장했다 빠진 마켓은 gone·new 둘 다라 자기와 짝이 됐다
        twin = [n for n, w in new.items() if n != m and v[3] and w[3] == v[3]]
        if len(twin) == 1:
            # 시각은 새 코드가 처음 보인 때(옛 코드 마지막 때가 아니라): 그때서야 알 수 있다
            out.append((m, "renamed", f"이름 변경 → {twin[0]}", max(v[1], new[twin[0]][0])))
            renamed.add(twin[0])
        elif v[2]:
            out.append((m, "delisted", "상장폐지(유의 종목이었음)", v[1]))
        else:
            out.append((m, "removed", "목록에서 빠짐(이유 모름)", v[1]))
    for m, v in sorted(new.items()):
        if m not in renamed:
            out.append((m, "listed", "새로 상장", v[0]))
    return out


def present(seen):
    """마지막 목록에 있던 마켓(가장 최근 목록에서 15분 안에 본 마켓)."""
    if not seen:
        return {}
    latest = max(v[1] for v in seen.values())
    return {m: v for m, v in seen.items() if latest - v[1] < MARKET_GONE_MS}


def gap_changes(saved, current, at_ms):
    """저장해 둔 마지막 목록(saved)과 다시 켠 뒤 목록(current)을 비교한다.

    멈춘 동안 바뀐 마켓을 찾는다.

    돌려주는 것은 [(마켓, 종류, 설명, 알아챈 시각 ms, 한글 이름)]. 언제 바뀌었는지는 모르므로
    시각은 알아챈 때다. 둘 중 하나가 비면 비교하지 않는다.
    """
    if not saved or not current:
        return []
    gone = {m: v for m, v in saved.items() if m not in current}
    new = {m: v for m, v in current.items() if m not in saved}
    both = {**saved, **current}
    return [(m, kind, what, at_ms, both[m][3]) for m, kind, what, _ in classify_changes(gone, new)]


def load_market_state(path):
    """저장해 둔 목록 {saved_ms, markets, events}. 없거나 깨졌으면 None(비교하지 않음)."""
    try:
        d = json.loads(open(path, encoding="utf-8").read())
    except (OSError, ValueError):
        return None
    if not isinstance(d, dict) or not isinstance(d.get("markets"), dict):
        return None

    def num(x):
        return isinstance(x, (int, float)) and not isinstance(x, bool)

    # 항목 모양이 깨졌으면 그 항목만 버린다(읽다 예외로 첫 수집이 죽던 것, 12-15 후속 검토)
    ev = d.get("events")
    d["events"] = (
        [e for e in ev if isinstance(e, list) and len(e) == 5 and num(e[3])]
        if (isinstance(ev, list))
        else []
    )
    fi = d.get("first")
    if isinstance(fi, list):
        d["first"] = [
            f for f in fi
            if isinstance(f, list) and len(f) == 3 and all(isinstance(x, str) for x in f[:2])
            and num(f[2])
        ]  # fmt: skip
    else:
        d.pop("first", None)
    return d


def save_market_state(path, saved_ms, markets, events, first=None):
    tmp = path + ".tmp"
    d = {"saved_ms": saved_ms, "markets": markets, "events": events}
    if first is not None:
        d["first"] = [[m, k, ms] for (m, k), ms in sorted(first.items())]
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f)
    os.replace(tmp, path)


def file_age(name: str, path: str, now: float) -> float:
    """운영 파일 나이(초). win_mem.txt는 안의 시각("유닉스초 퍼센트")으로 잰다: 파일은 새로 써도
    내용이 깨지면 메모리 감시가 못 읽는다(12-15 후속 검토). 못 읽으면 OPS_MISSING_S."""
    try:
        if name != "win_mem":
            return now - os.path.getmtime(path)
        with open(path, encoding="utf-8") as f:
            t, pct = f.read().split()
        if not 0 < int(pct) <= 100:
            return OPS_MISSING_S
        age = now - float(t)
        # mem_guard와 같은 기준: 5초 넘게 미래면 못 읽은 것으로 본다(Gemini 검토 12-15)
        return OPS_MISSING_S if age < -5 else max(0.0, age)
    except (OSError, ValueError):
        return OPS_MISSING_S


def market_change_labels(seen, since_ms, now_ms, extra=(), first=None, seed=False):
    """경보 라벨(알아챈 뒤 MARKET_ALERT_MS 안의 변화만). 'name'은 Out.add 인자라 한글 이름은 korean.

    extra는 gap_changes가 찾은 멈춘 동안의 변화 [(마켓, 종류, 설명, 시각 ms, 한글 이름)].
    first는 {(마켓, 종류): 처음 알아챈 ms}로 이 함수가 고친다(창에서 빠진 변화는 지움). 없으면
    사건 시각으로 잰다. seed면 처음 보는 변화를 사건 시각으로 둔다: 저장된 first가 없는 첫 실행에
    지난 24시간 변화가 모두 새로 알림이 가지 않게.
    """
    rows = [
        (code, kind, what, at, seen[code][3])
        for code, kind, what, at in market_changes(seen, since_ms, now_ms)
    ]
    # 같은 마켓의 다른 변화(예: 상장 뒤 빠짐)는 따로 둔다. 마켓만으로 거르면 새 변화가 가려졌다
    done = {(r[0], r[1]) for r in rows}
    rows += [tuple(e) for e in extra if (e[0], e[1]) not in done]
    if first is None:
        start = {(r[0], r[1]): r[3] for r in rows}
    else:
        live = {(r[0], r[1]) for r in rows}
        for k in [k for k in first if k not in live]:
            del first[k]
        for r in rows:
            first.setdefault((r[0], r[1]), r[3] if seed else now_ms)
        start = first
    rows = [r for r in rows if now_ms - start[(r[0], r[1])] < MARKET_ALERT_MS]
    return [
        {
            "market": code,
            "kind": kind,
            "what": what,
            "korean": korean or "-",
            "at": datetime.fromtimestamp(at / 1000, KST).strftime("%m-%d %H:%M"),
        }
        for code, kind, what, at, korean in rows
    ]


def fetch(url):
    with urllib.request.urlopen(url, timeout=TIMEOUT) as r:
        return r.read()


def webhdfs(path, op, **params):
    query = urllib.parse.urlencode({"op": op, **params})
    return fetch(f"{NAMENODE}/webhdfs/v1{urllib.parse.quote(path)}?{query}")


def ls(path):
    return json.loads(webhdfs(path, "LISTSTATUS"))["FileStatuses"]["FileStatus"]


def ls_after(path, start):
    """start 이름 뒤의 파일만 이어서 읽는다 (Delta 로그는 수만 개라 매번 다 읽지 않는다)."""
    while True:
        body = json.loads(webhdfs(path, "LISTSTATUS_BATCH", startAfter=start))
        listing = body["DirectoryListing"]
        files = listing["partialListing"]["FileStatuses"]["FileStatus"]
        yield from files
        if not listing["remainingEntries"] or not files:
            return
        start = files[-1]["pathSuffix"]


def newest_number(path):
    names = [int(f["pathSuffix"]) for f in ls(path) if f["pathSuffix"].isdigit()]
    return max(names) if names else None


def commit_rows(text):
    """Delta 커밋 한 개에서 데이터를 바꾼 add의 행 수. VACUUM·OPTIMIZE 기록은 0."""
    rows = 0
    for line in text.splitlines():
        add = json.loads(line).get("add") if line.strip() else None
        if add and add.get("dataChange"):
            rows += json.loads(add["stats"])["numRecords"]
    return rows


def recent_rows(entries, now_ms, window_ms):
    """(행 수, 커밋 파일 시각 ms) 중 최근 window_ms에 쓰인 커밋의 행 수 합."""
    return sum(r for r, at in entries if at >= now_ms - window_ms)


def _merge(iv):
    """겹치거나 맞닿은 구간을 합친다(tools/gap_overlap.py와 같은 계산)."""
    out = []
    for s, e in sorted(x for x in iv if x[1] > x[0]):
        if out and s <= out[-1][1]:
            out[-1][1] = max(out[-1][1], e)
        else:
            out.append([s, e])
    return [(s, e) for s, e in out]


def both_gap_ms(kind, start, end, b_rows):
    """A 공백 [start, end] 중 같은 종류의 B 공백과 겹치는 ms."""
    b = _merge([(r["gap_start_ms"], r["gap_end_ms"]) for r in b_rows if r.get("msg_type") == kind])
    return sum(max(0, min(end, e) - max(start, s)) for s, e in b)


def settle(pending, b_rows, now_ms, settle_ms=SETTLE_MS):
    """끝난 지 settle_ms가 지난 A 공백의 (종류, 시작, 끝, 함께 빈 ms)와 아직 기다릴 A 공백."""
    done, wait = [], []
    for kind, s, e in pending:
        if now_ms - e >= settle_ms:
            done.append((kind, s, e, both_gap_ms(kind, s, e, b_rows)))
        else:
            wait.append((kind, s, e))
    return done, wait


def last_day(settled, now_ms, day_ms=86_400_000):
    """최근 24시간에 끝난 A 공백의 종류별 (A 초, 함께 빈 초, B가 다 메운 수)."""
    out = {}
    for kind, s, e, both in settled:
        if e >= now_ms - day_ms:
            a_s, b_s, n = out.get(kind, (0.0, 0.0, 0))
            out[kind] = (a_s + (e - s) / 1000, b_s + both / 1000, n + (both == 0))
    return out


def prune_b(b_rows, pending, now_ms, keep_ms=B_KEEP_MS):
    """겹침 계산이 끝난 뒤, 기다리는 A 공백보다 keep_ms 넘게 앞선 B 기록만 버린다."""
    since = min([s for _, s, _ in pending], default=now_ms) - keep_ms
    return [r for r in b_rows if r.get("gap_end_ms", 0) >= since]


class Out:
    def __init__(self):
        self.lines = []
        self.seen = set()

    def add(self, name, value, **labels):
        if name not in self.seen:
            self.seen.add(name)
            kind = "counter" if name.endswith("_total") else "gauge"
            self.lines.append(f"# TYPE {name} {kind}")
        text = ",".join(f'{k}="{v}"' for k, v in labels.items())
        self.lines.append(f"{name}{{{text}}} {value}" if text else f"{name} {value}")


class Exporter:
    def __init__(self):
        self.consumer = None
        self.reader = None
        self.gap_next = None
        self.gaps = {k: [0, 0] for k in STREAMS}  # 끊긴 횟수, 끊긴 ms
        self.last_gap = {}  # 종류 → 마지막 끊김 기록 (원인·판정을 경보에 붙임)
        self.b_next = None
        self.b_rows = []  # 최근 B 공백 기록
        self.a_pending = []  # B 기록을 기다리는 A 공백 (종류, 시작, 끝)
        self.settled = []  # 겹침 계산이 끝난 A 공백 (종류, 시작, 끝, 함께 빈 ms), 최근 24시간
        self.quarantine = {}  # 로그 파일 이름 → 늘어난 행 수
        self.last = {}  # 표 → (마지막 로그 파일 이름, 버전, 쓴 시각 ms)
        self.mk_next = None  # 마켓 목록 토픽에서 다음에 읽을 위치
        self.mk_since = 0  # 처음 읽기 시작한 시각(이때부터 있던 마켓은 새 상장이 아님)
        self.mk = {}  # 마켓 → [처음 본 ms, 마지막 본 ms, 유의 표시, 한글 이름]
        self.mk_gap = []  # 멈춘 동안 바뀐 마켓(gap_changes), 24시간 알린다
        self.mk_loaded = False  # 저장해 둔 목록과 한 번 비교했는지
        self.mk_first = {}  # (마켓, 종류) → 처음 알아챈 ms. 경보 1시간을 여기서 잰다(14 T-043)
        self.mk_seed = True  # 저장된 mk_first가 없으면 첫 계산은 사건 시각으로 둔다

    def ingest(self, out):
        state_path = os.path.join(INGEST_DIR, "producer-a-state.json")
        now = time.time()
        with open(state_path, encoding="utf-8") as f:
            state = json.load(f)
        out.add("upbit_collector_state_age_seconds", now - os.path.getmtime(state_path))
        for kind, ms in state["last_ms"].items():
            if ms:
                out.add("upbit_ingest_silence_seconds", now - ms / 1000, type=kind)
        out.add("upbit_collector_planned_stop", int(bool(state["planned"])))
        files = size = 0
        for base, _, names in os.walk(os.path.join(INGEST_DIR, "spool")):
            for n in names:
                files += 1
                size += os.path.getsize(os.path.join(base, n))
        out.add("upbit_ingest_spool_files", files)
        out.add("upbit_ingest_spool_bytes", size)

    def host(self, out):
        with open("/proc/meminfo", encoding="ascii") as f:
            mem = {k: int(v.split()[0]) * 1024 for k, v in (x.split(":") for x in f if "kB" in x)}
        out.add("upbit_wsl_memory_total_bytes", mem["MemTotal"])
        out.add("upbit_wsl_memory_available_bytes", mem["MemAvailable"])
        st = os.statvfs(INGEST_DIR)
        out.add("upbit_disk_total_bytes", st.f_blocks * st.f_frsize)
        out.add("upbit_disk_free_bytes", st.f_bavail * st.f_frsize)
        out.add("upbit_cpu_load1", os.getloadavg()[0])

    def ends(self):
        if self.consumer is None:
            self.consumer = Consumer(
                {
                    "bootstrap.servers": BOOTSTRAP,
                    "group.id": "upbit-exporter",
                    "enable.auto.commit": False,
                    "log_level": 2,
                }
            )
        meta = self.consumer.list_topics(timeout=TIMEOUT)
        ends = {}
        for t in TOPICS:
            for p in meta.topics[t].partitions:
                low, high = self.consumer.get_watermark_offsets(
                    TopicPartition(t, p), timeout=TIMEOUT
                )
                ends[t, p] = (low, high)
        return meta, ends

    def kafka(self, out):
        meta, ends = self.ends()
        out.add("upbit_kafka_brokers", len(meta.brokers))
        under = sum(
            len(p.isrs) < len(p.replicas)
            for t in meta.topics.values()
            for p in t.partitions.values()
        )
        out.add("upbit_kafka_under_replicated_partitions", under)
        for t in TOPICS:
            total = sum(h for (x, _), (_, h) in ends.items() if x == t)
            out.add("upbit_kafka_messages_total", total, topic=t)
        self.lag(out, ends)

    def read(self, parts, ends):
        """정한 위치부터 끝까지 읽는다 (그룹에 들어가지 않고 커밋도 하지 않는다)."""
        if self.reader is None:
            self.reader = Consumer(
                {
                    "bootstrap.servers": BOOTSTRAP,
                    "group.id": "upbit-exporter",
                    "enable.auto.commit": False,
                    "log_level": 2,
                }
            )
        need = sum(ends[p.topic, p.partition][1] - p.offset for p in parts)
        self.reader.assign(parts)
        got, until = [], time.time() + TIMEOUT
        while len(got) < need and time.time() < until:
            got += [m for m in self.reader.consume(min(500, need), timeout=1) if not m.error()]
        self.reader.unassign()
        return got

    def stream(self, out):
        """수집 지연(업비트 전송 시각 → 수신 시각)과 끊김 기록.

        지연은 WebSocket 실시간(REALTIME) 메시지만 센다. 구독 직후 종목마다 오는 SNAPSHOT은
        마지막 상태를 다시 보내는 것이라 시각이 몇 시간 전일 수 있다(09 M47).
        """
        _, ends = self.ends()
        for kind, topic in STREAMS.items():
            parts = [
                TopicPartition(t, p, max(low, high - SAMPLE))
                for (t, p), (low, high) in ends.items()
                if t == topic and high > low
            ]
            lags = []
            for m in self.read(parts, ends):
                v = json.loads(m.value())
                if v["source"] == "upbit_ws" and v["payload"].get("stream_type") == "REALTIME":
                    lags.append(v["received_at_ms"] - v["payload"]["timestamp"])
            lags.sort()
            for q in (50, 99):
                if lags:
                    at = min(len(lags) - 1, len(lags) * q // 100)
                    out.add("upbit_ingest_lag_ms", lags[at], type=kind, quantile=f"p{q}")
        low, high = ends["ops.ingest_gap", 0]
        start = low if self.gap_next is None else self.gap_next
        if high > start:
            for m in self.read([TopicPartition("ops.ingest_gap", 0, start)], ends):
                v = json.loads(m.value())
                if v["msg_type"] in self.gaps:
                    self.gaps[v["msg_type"]][0] += 1
                    self.gaps[v["msg_type"]][1] += v["gap_ms"]
                    self.last_gap[v["msg_type"]] = v
                    if v["gap_start_ms"] >= BOTH_SINCE_MS:
                        self.a_pending.append((v["msg_type"], v["gap_start_ms"], v["gap_end_ms"]))
                self.gap_next = m.offset() + 1
        for kind, (n, ms) in self.gaps.items():
            out.add("upbit_ingest_gap_events_total", n, type=kind)
            out.add("upbit_ingest_gap_ms_total", ms, type=kind)
        self.both_gaps(out)
        for kind, g in self.last_gap.items():
            # 값은 늘 1이고 내용은 라벨에 둔다.
            # 경보가 종류(type)로 이어 붙여 알림에 원인·판정을 쓴다
            out.add(
                "upbit_ingest_last_gap_info",
                1,
                type=kind,
                at=datetime.fromtimestamp(g["gap_start_ms"] / 1000, KST).strftime("%m-%d %H:%M:%S"),
                gap_s=f"{g['gap_ms'] / 1000:.1f}",
                reason=g.get("reason") or "-",
                side=g.get("fault_side") or "-",
                backfilled="-" if g.get("backfilled_trades") is None else g["backfilled_trades"],
                failed="-"
                if g.get("backfill_failed_markets") is None
                else g["backfill_failed_markets"],
            )

    def both_gaps(self, out):
        """A 공백 중 B도 비었던 시간(두 수집기 함께 빈 시간)과 B가 다 메운 A 공백 수."""
        tp = TopicPartition(B_GAP_TOPIC, 0)
        try:
            low, high = self.consumer.get_watermark_offsets(tp, timeout=TIMEOUT)
        except Exception:  # B 토픽이 없으면 함께 빈 시간을 내지 않는다
            return
        start = low if self.b_next is None else max(low, self.b_next)
        if high > start:
            for m in self.read(
                [TopicPartition(B_GAP_TOPIC, 0, start)], {(B_GAP_TOPIC, 0): (low, high)}
            ):
                self.b_rows.append(json.loads(m.value()))
                self.b_next = m.offset() + 1
        now_ms = int(time.time() * 1000)
        done, self.a_pending = settle(self.a_pending, self.b_rows, now_ms)
        self.b_rows = prune_b(self.b_rows, self.a_pending, now_ms)
        self.settled = [x for x in self.settled + done if x[2] >= now_ms - 86_400_000]
        # 24시간 합은 exporter가 직접 낸다. 켤 때마다 Kafka에 남은 기록을 다시 세므로
        # Prometheus increase()로 구하면 재시작 뒤 지난 공백이 다시 더해진다
        day = last_day(self.settled, now_ms)
        for kind in STREAMS:
            a_s, both_s, covered = day.get(kind, (0.0, 0.0, 0))
            out.add("upbit_ingest_gap_24h_seconds", round(a_s, 3), type=kind, who="a")
            out.add("upbit_ingest_gap_24h_seconds", round(both_s, 3), type=kind, who="both")
            out.add("upbit_ingest_b_covered_24h", covered, type=kind)

    def work(self, out):
        """운영 PC에서 돌던 조사·시험. 표시가 없으면 "없음".

        경보가 이 값을 붙여 누구 때문인지 가리게 한다.
        """
        try:
            with open(WORK_FILE, encoding="utf-8") as f:
                w = json.load(f)
        except FileNotFoundError:
            out.add("upbit_work_info", 1, work="없음")
            return
        what = re.sub(r'["\\\n]', " ", str(w["what"]))[:120]
        since = datetime.fromtimestamp(w["since"], KST).strftime("%H:%M")
        out.add("upbit_work_info", 1, work=f"{what} ({since}부터)")

    def lag(self, out, ends):
        """Bronze가 다음에 읽을 위치(체크포인트)와 Kafka 끝의 차이. 토픽 합계와 파티션별 둘 다.

        합계만 보면 1만·1만·1만과 2.8만·1천·1천이 같아 보여, 한 파티션만 밀리는지 가리려고
        파티션별 값(upbit_kafka_consumer_lag_partition)도 낸다.
        """
        for d in ls("/lake/checkpoints/bronze"):
            query = d["pathSuffix"]
            base = f"/lake/checkpoints/bronze/{query}/offsets"
            newest = newest_number(base)
            if newest is None:
                continue
            body = webhdfs(f"{base}/{newest}", "OPEN").decode().strip().split("\n")[-1]
            for topic, parts in json.loads(body).items():
                each = {
                    int(p): max(0, ends[topic, int(p)][1] - int(o))
                    for p, o in parts.items()
                    if (topic, int(p)) in ends
                }
                for p in sorted(each):
                    out.add(
                        "upbit_kafka_consumer_lag_partition", each[p], topic=topic, partition=str(p)
                    )
                out.add("upbit_kafka_consumer_lag", sum(each.values()), topic=topic)

    def tables(self, out):
        now = time.time()
        for layer in LAYERS:
            for d in ls(f"/lake/delta/{layer}"):
                table = d["pathSuffix"]
                log = f"/lake/delta/{layer}/{table}/_delta_log"
                if table not in self.last:
                    start = "0"
                    try:
                        cp = json.loads(webhdfs(f"{log}/_last_checkpoint", "OPEN"))
                        start = f"{max(0, cp['version'] - 1):020d}.json"
                    except urllib.error.HTTPError:
                        pass
                    self.last[table] = (start, 0, 0)
                for f in ls_after(log, self.last[table][0]):
                    m = VERSION.match(f["pathSuffix"])
                    if m:
                        self.last[table] = (f["pathSuffix"], int(m[1]), f["modificationTime"])
                _, version, ms = self.last[table]
                if ms:
                    out.add("upbit_table_age_seconds", now - ms / 1000, layer=layer, table=table)
                    out.add("upbit_table_version", version, layer=layer, table=table)

    def files(self, out):
        """표별 파일 수 (가장 최근 Delta 체크포인트 기준)와 격리 행 수."""
        for layer in LAYERS:
            for d in ls(f"/lake/delta/{layer}"):
                table = d["pathSuffix"]
                path = f"/lake/delta/{layer}/{table}/_delta_log/_last_checkpoint"
                try:
                    cp = json.loads(webhdfs(path, "OPEN"))
                except urllib.error.HTTPError:
                    continue
                out.add("upbit_table_files", cp["numOfAddFiles"], layer=layer, table=table)
                out.add("upbit_table_bytes", cp["sizeInBytes"], layer=layer, table=table)
        log = "/lake/delta/silver/silver_quarantine/_delta_log"
        for f in ls_after(log, "0"):
            name = f["pathSuffix"]
            if VERSION.match(name) and name not in self.quarantine:
                text = webhdfs(f"{log}/{name}", "OPEN").decode()
                self.quarantine[name] = (commit_rows(text), f.get("modificationTime", 0))
        out.add("upbit_quarantine_rows_total", sum(r for r, _ in self.quarantine.values()))
        # 경보용: 최근 15분에 새로 들어온 격리 행. 표 버전으로 보면 vacuum 기록(행 0)에도
        # 울렸다(14 T-030)
        out.add(
            "upbit_quarantine_rows_15m",
            recent_rows(self.quarantine.values(), int(time.time() * 1000), 15 * 60_000),
        )

    def recon(self, out):
        """pipelines/recon_candles.py 가 적은 공식 캔들 대사 결과 (최근 7일, d0이 가장 최근)."""
        names = sorted(n for n in os.listdir(RECON_DIR) if RECON_FILE.match(n))
        for i in range(min(len(names), RECON_DAYS), RECON_DAYS):
            out.add("upbit_recon_day", 0, day=f"d{i}")  # 아직 대사한 날이 없음
        for i, name in enumerate(reversed(names[-RECON_DAYS:])):
            with open(os.path.join(RECON_DIR, name), encoding="utf-8") as f:
                r = json.load(f)
            ratios = []
            for h, v in r["hours"].items():
                # 공백으로 기록돼 빠진 분은 빼고 본다. 절반 넘게 공백인 시간은 -1(회색)
                judged = v["official"] - v["gap_missing"]
                if not v["official"]:
                    continue
                ratio = v["match"] / judged if judged * 2 > v["official"] else -1
                if ratio >= 0:
                    ratios.append(ratio)
                out.add("upbit_recon_hour_ratio", ratio, day=f"d{i}", slot=f"{int(h):02d}")
            total = {k: sum(v[k] for v in r["hours"].values()) for k in RECON_KEYS}
            label = {"date": r["date"], "complete": "예" if r["complete"] else "진행 중"}
            for key, value in total.items():
                out.add(f"upbit_recon_{key.removesuffix('_minutes')}_minutes", value, **label)
            judged = total["official"] - total["gap_missing"]
            # 하루도 시간 칸과 같은 기준: 판정한 분이 공식 분의 절반 이하면 일치율을 내지 않는다
            # (거의 공백인 날 4/4=100%로 보이던 것, 14 T-051). 표에서는 '-'
            day_ok = judged * 2 > total["official"]
            if ratios and day_ok:
                out.add("upbit_recon_ratio", total["match"] / judged, **label)
                # 마켓 × 1시간 칸의 최소 일치율 (09 9-2절 P2)
                out.add("upbit_recon_min_hour_ratio", r["market_hour_min"], **label)
                if i == 0:  # 대표 카드: 7일 합이 아니라 가장 최근 하루
                    out.add("upbit_recon_last_ratio", total["match"] / judged, date=r["date"])
            # 실시간만(REST 보충이 섞인 분 제외). 이 칸이 없는 옛 결과는 내지 않는다
            ws = {k: sum(v.get(k, 0) for v in r["hours"].values()) for k in WS_KEYS}
            ws_judged = ws["ws_official"] - ws["ws_gap_missing"]
            if any(k in v for v in r["hours"].values() for k in WS_KEYS):
                out.add("upbit_recon_ws_judged_minutes", ws_judged, **label)
                if ws_judged * 2 > ws["ws_official"]:
                    out.add("upbit_recon_ws_ratio", ws["ws_match"] / ws_judged, **label)
            _, m, d = r["date"].split("-")
            out.add("upbit_recon_day", int(m) + int(d) / 100, day=f"d{i}")
            if i == 0:
                out.add("upbit_recon_checked_at_seconds", r["checked_at"])
                # 공식 404로 건너뛴 마켓 중 사람이 볼 것(폐지·이름 변경이 아닌 것, recon_candles)
                warn = r.get("skipped_warn") or []
                out.add(
                    "upbit_recon_skipped_warn",
                    len(warn),
                    date=r["date"],
                    markets=",".join(warn) or "-",
                )

    def daily(self, out):
        """일일 배치가 작업마다 마지막으로 통과한 대상 날짜와, 모든 작업이 통과한 마지막 날짜.

        Airflow가 부른 실행(source=airflow, 이 칸이 생기기 전 결과는 칸 없음)만 센다:
        손으로 다시 돌린 검사는 배치 완료로 치지 않는다(06 3절).
        같은 날 같은 작업은 가장 늦게 쓴 결과만 본다. 값은 대상 날짜(UTC 날짜, 일일 배치의 전날)의
        UTC 자정 epoch 초이고, 경보가 지금 시각과 빼서 본다.
        """
        latest = {}
        for name in os.listdir(PROBES_DIR):
            m = CHECK_FILE.match(name)
            if not m:
                continue
            path = os.path.join(PROBES_DIR, name)
            try:
                at = os.stat(path).st_mtime
                with open(path, encoding="utf-8") as f:
                    d = json.load(f)
            except (OSError, ValueError):
                continue
            if (
                not isinstance(d, dict)
                or d.get("date") != m[1]
                or d.get("source", "airflow") != "airflow"
                or not isinstance(d.get("jobs"), dict)
            ):
                continue
            clean = d.get("code") == 0
            for job, r in d["jobs"].items():
                if job not in DAILY_JOBS:
                    continue
                ok = (
                    clean
                    and isinstance(r, dict)
                    and r.get("rc") == 0
                    and not r.get("FAIL")
                    and not r.get("errors")
                )
                key = (m[1], job)
                if key not in latest or (at, name) > latest[key][:2]:
                    latest[key] = (at, name, ok)
        done = {}
        for (day, job), (_, _, ok) in latest.items():
            if ok:
                done.setdefault(job, set()).add(day)

        def sec(day):
            return int(datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())

        for job in DAILY_JOBS:
            if done.get(job):
                # 라벨을 job으로 하면 Prometheus의 job과 겹쳐 exported_job이 된다(14 T-051)
                out.add("upbit_daily_job_done_date_seconds", sec(max(done[job])), step=job)
        days = set.intersection(*(done.get(j, set()) for j in DAILY_JOBS))
        if days:
            out.add("upbit_daily_batch_completed_date_seconds", sec(max(days)))

    def markets(self, out):
        """업비트 마켓 목록(수집기가 5분마다 Kafka에 씀)에서 상장폐지·이름 변경·새 상장을 찾는다."""
        _, ends = self.ends()
        now = int(time.time() * 1000)
        low, high = ends[MARKET_TOPIC, 0]
        if self.mk_next is None:
            self.mk_since = now - MARKET_WINDOW_MS
            tp = TopicPartition(MARKET_TOPIC, 0, self.mk_since)
            at = self.consumer.offsets_for_times([tp], timeout=TIMEOUT)[0].offset
            self.mk_next = at if at >= 0 else high
        start = max(self.mk_next, low)
        if high > start:
            for m in self.read([TopicPartition(MARKET_TOPIC, 0, start)], ends):
                v = json.loads(m.value())
                p, code, t = v.get("payload") or {}, v.get("market"), v["received_at_ms"]
                if code:
                    old = self.mk.get(code)
                    warning = bool((p.get("market_event") or {}).get("warning"))
                    name = p.get("korean_name") or (old[3] if old else "")
                    if old is None:
                        self.mk[code] = [t, t, warning, name]
                    elif t >= old[1]:
                        self.mk[code] = [old[0], t, warning, name]
                self.mk_next = m.offset() + 1
        self.mk = {k: v for k, v in self.mk.items() if now - v[1] < 2 * MARKET_WINDOW_MS}
        self.market_state(now)
        if self.mk:
            latest = max(v[1] for v in self.mk.values())
            out.add(
                "upbit_market_listed",
                sum(latest - v[1] < MARKET_GONE_MS for v in self.mk.values()),
            )
        # 마켓 목록(5분마다)이 멈추면 상장·폐지 감지가 조용히 멈춘다(12-15 후속 검토) → 나이로 경보
        age = (now - max(v[1] for v in self.mk.values())) / 1000 if self.mk else OPS_MISSING_S
        out.add("upbit_market_list_age_seconds", round(age))
        before = dict(self.mk_first)
        for labels in market_change_labels(
            self.mk, self.mk_since, now, self.mk_gap, self.mk_first, self.mk_seed
        ):
            out.add("upbit_market_change_info", 1, **labels)
        # 목록을 아직 못 읽은 첫 수집에서 내리면, 저장 기록이 없을 때 다음 수집에 지난 24시간
        # 변화가 모두 새 알림으로 갔다(12-15 후속 검토)
        if self.mk:
            self.mk_seed = False
        if self.mk_first != before:
            self.save_market(now)  # 다시 켜도 같은 변화를 또 알리지 않게 바로 남긴다

    def market_state(self, now):
        """처음 목록을 읽으면 저장해 둔 목록과 한 번 비교하고, 그 뒤로는 지금 목록을 저장한다."""
        if not self.mk:
            return
        if not self.mk_loaded:
            self.mk_loaded = True
            st = load_market_state(MARKET_STATE)
            if st and st.get("saved_ms", 0) < self.mk_since:
                # 저장한 때가 Kafka 창보다 앞: 창만으로는 멈춘 동안의 변화를 모름
                self.mk_gap = gap_changes(present(st["markets"]), present(self.mk), now)
            elif st:
                self.mk_gap = [tuple(e) for e in st.get("events") or []]
            if st and isinstance(st.get("first"), list):
                self.mk_first = {(m, k): ms for m, k, ms in st["first"]}
                self.mk_seed = False
        self.mk_gap = [e for e in self.mk_gap if now - e[3] < MARKET_WINDOW_MS]
        self.save_market(now)

    def save_market(self, now):
        try:
            save_market_state(MARKET_STATE, now, present(self.mk), self.mk_gap, self.mk_first)
        except OSError:
            pass  # 저장 못 해도 지금 경보는 낸다(다음에 다시 켤 때만 비교 못 함)

    def ops(self, out):
        """PC 운영 장치 파일의 나이와 frag-guard 오류(14 T-011·T-040, 13 C-076)."""
        now = time.time()
        for name, path in (("frag", FRAG_FILE), ("win_mem", WIN_MEM_FILE)):
            age = file_age(name, path, now)
            out.add("upbit_ops_file_age_seconds", round(age), file=name)
        try:
            with open(FRAG_FILE, encoding="utf-8") as f:
                rec = json.load(f)
        except (OSError, ValueError):
            rec = {"error": "frag.json을 못 읽음"}
        out.add("upbit_frag_guard_error", int("error" in rec), file="frag")
        if "after" in rec:
            out.add("upbit_frag_free_blocks", rec["after"])

    def queries(self, out):
        """쿼리별로 시작한 배치와 끝낸 배치 번호. 끝낸 시각이 오래되면 멈춘 것이다."""
        now = time.time()
        for layer in LAYERS:
            for d in ls(f"/lake/checkpoints/{layer}"):
                q = d["pathSuffix"]
                commits = [
                    f
                    for f in ls(f"/lake/checkpoints/{layer}/{q}/commits")
                    if f["pathSuffix"].isdigit()
                ]
                if commits:
                    last = max(commits, key=lambda f: int(f["pathSuffix"]))
                    offset = f"/lake/checkpoints/{layer}/{q}/offsets/{last['pathSuffix']}"
                    began = json.loads(webhdfs(offset, "GETFILESTATUS"))["FileStatus"]
                    took = (last["modificationTime"] - began["modificationTime"]) / 1000
                    out.add("upbit_query_batch_seconds", took, layer=layer, query=q)
                    out.add(
                        "upbit_query_batch_total", int(last["pathSuffix"]), layer=layer, query=q
                    )
                    out.add(
                        "upbit_query_commit_age_seconds",
                        now - last["modificationTime"] / 1000,
                        layer=layer,
                        query=q,
                    )

    def hdfs(self, out):
        url = f"{NAMENODE}/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem"
        b = json.loads(fetch(url))["beans"][0]
        for key, name in [
            ("NumLiveDataNodes", "live_datanodes"),
            ("UnderReplicatedBlocks", "under_replicated_blocks"),
            ("MissingBlocks", "missing_blocks"),
            ("CorruptBlocks", "corrupt_blocks"),
            ("CapacityTotal", "capacity_bytes"),
            ("CapacityUsed", "used_bytes"),
            ("CapacityRemaining", "remaining_bytes"),  # 합/전체 비율은 한 디스크여도 맞음
            ("FilesTotal", "files"),
        ]:
            out.add(f"upbit_hdfs_{name}", b[key])

    def alive_master(self):
        seen = []
        for url in SPARK_MASTER.split(","):
            try:
                m = json.loads(fetch(f"{url}/json/"))
            except (OSError, ValueError) as err:
                seen.append(f"{url} {type(err).__name__}")
                continue
            if m.get("status") == "ALIVE":
                return m
            seen.append(f"{url} {m.get('status')}")
        raise RuntimeError("일하는 Spark master 없음: " + ", ".join(seen))

    def spark(self, out):
        m = self.alive_master()
        out.add("upbit_spark_workers_alive", sum(w["state"] == "ALIVE" for w in m["workers"]))
        out.add("upbit_spark_apps_running", len(m["activeapps"]))
        apps = json.loads(fetch(f"{SPARK_DRIVER}/api/v1/applications"))
        app = apps[0]["id"]
        start = apps[0]["attempts"][-1]["startTimeEpoch"] / 1000
        out.add("upbit_spark_app_uptime_seconds", time.time() - start)
        ex = json.loads(fetch(f"{SPARK_DRIVER}/api/v1/applications/{app}/executors"))
        live = [e for e in ex if e["id"] != "driver" and e["isActive"]]
        out.add("upbit_spark_executors", len(live))
        out.add("upbit_spark_active_tasks", sum(e["activeTasks"] for e in live))
        out.add("upbit_spark_failed_tasks_total", sum(e["failedTasks"] for e in ex))

    def collect(self):
        out = Out()
        for source in SOURCES:
            part = Out()
            part.seen = out.seen
            t0 = time.time()
            try:
                getattr(self, source)(part)
                out.lines += part.lines
                ok = 1
            except Exception as e:  # 한 곳이 죽어도 나머지 지표는 계속 내보낸다
                print(f"{source}: {type(e).__name__}: {e}", flush=True)
                ok = 0
            out.add("upbit_scrape_ok", ok, source=source)
            out.add("upbit_scrape_seconds", round(time.time() - t0, 3), source=source)
        # 같은 이름의 값은 한곳에 모아야 하므로 이름순으로 다시 묶는다
        groups = {}
        for line in out.lines:
            name = line.split()[2] if line.startswith("#") else re.split(r"[{ ]", line)[0]
            groups.setdefault(name, []).append(line)
        for lines in groups.values():
            lines.sort(key=lambda x: not x.startswith("#"))
        return "\n".join(x for g in groups.values() for x in g) + "\n"


exporter = Exporter()
lock = Lock()
cache = (0.0, "")


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        global cache
        if self.path != "/metrics":
            self.send_error(404)
            return
        with lock:
            if time.time() - cache[0] > CACHE_SECONDS:
                cache = (time.time(), exporter.collect())
            body = cache[1].encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
