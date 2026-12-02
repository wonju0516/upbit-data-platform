"""PC 밖(노트북) 업비트 감시기: 같은 순간 밖에서도 끊겼는지 본다 (09 M52·M54).

표준 라이브러리만 쓴다.

PC 수집기와 같은 방식(종류마다 연결 하나, KRW 전체, 10초 침묵이면 끊김)으로 업비트를 받되
시세는 저장하지 않고 끊긴 시각만 센다. 노트북 Prometheus가 읽어 PC 끊김 알림에
"노트북도 끊김 / 노트북 정상"을 붙인다.

    python3 docker/monitor/watcher.py            # 127.0.0.1:9103/metrics
"""

from __future__ import annotations

import base64
import json
import os
import socket
import ssl
import struct
import threading
import time
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOST = "api.upbit.com"
KINDS = ("trade", "orderbook", "ticker")
SILENCE_SEC = 10  # PC 수집기와 같은 기준 (09 2절)
PORT = int(os.environ.get("PORT", "9103"))
KST = timezone(timedelta(hours=9))


class Watch:
    """종류 하나의 수신·끊김 상태. 네트워크와 떼어 테스트한다."""

    def __init__(self, kind: str):
        self.kind = kind
        self.last = None  # 마지막으로 받은 시각(초)
        self.down = None  # 끊긴 시각과 이유: (시작, 이유, 서버)
        self.events = 0
        self.last_gap = None  # (시작, 길이 초, 이유, 서버)
        self.lock = threading.Lock()

    def message(self, now: float) -> None:
        with self.lock:
            if self.down:
                start, reason, server = self.down
                self.events += 1
                self.last_gap = (start, now - start, reason, server)
                print(
                    f"[{fmt(start)}] {self.kind} 끊김 {now - start:.1f}초 {reason} {server}",
                    flush=True,
                )
                self.down = None
            self.last = now

    def lost(self, now: float, reason: str, server: str | None) -> None:
        with self.lock:
            if not self.down:
                start = self.last if self.last is not None else now
                self.down = (start, reason, server or "-")

    def lines(self, now: float) -> list[str]:
        with self.lock:
            out = [f'upbit_watch_gap_events_total{{type="{self.kind}"}} {self.events}']
            if self.last is not None:
                out.append(
                    f'upbit_watch_silence_seconds{{type="{self.kind}"}} {now - self.last:.3f}'
                )
            if self.last_gap:
                s, g, r, ip = self.last_gap
                out.append(
                    f'upbit_watch_last_gap_info{{type="{self.kind}",at="{fmt(s)}",'
                    f'gap_s="{g:.1f}",reason="{r}",server="{ip}"}} 1'
                )
            return out


def fmt(t: float) -> str:
    return datetime.fromtimestamp(t, KST).strftime("%m-%d %H:%M:%S")


def frame(op: int, data: bytes) -> bytes:
    """클라이언트 프레임(마스크 필수)."""
    mask = os.urandom(4)
    n = len(data)
    if n < 126:
        head = bytes([0x80 | op, 0x80 | n])
    elif n < 65536:
        head = bytes([0x80 | op, 0x80 | 126]) + struct.pack(">H", n)
    else:
        head = bytes([0x80 | op, 0x80 | 127]) + struct.pack(">Q", n)
    return head + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(data))


class Conn:
    def __init__(self, kind: str, codes: list[str]):
        raw = socket.create_connection((HOST, 443), timeout=10)
        self.server = raw.getpeername()[0]
        self.s = ssl.create_default_context().wrap_socket(raw, server_hostname=HOST)
        key = base64.b64encode(os.urandom(16)).decode()
        self.s.sendall(
            (
                f"GET /websocket/v1 HTTP/1.1\r\nHost: {HOST}\r\nUpgrade: websocket\r\n"
                f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
                "Sec-WebSocket-Version: 13\r\n\r\n"
            ).encode()
        )
        self.buf = b""
        while b"\r\n\r\n" not in self.buf:
            self.buf += self._recv()
        head, self.buf = self.buf.split(b"\r\n\r\n", 1)
        if b" 101 " not in head.split(b"\r\n")[0]:
            raise ConnectionError("업그레이드 거절")
        sub = [
            {"ticket": str(uuid.uuid4())},
            {"type": kind, "codes": codes, "is_only_realtime": True},
        ]
        self.s.sendall(frame(1, json.dumps(sub + [{"format": "SIMPLE"}]).encode()))
        self.s.settimeout(1.0)

    def _recv(self) -> bytes:
        d = self.s.recv(65536)
        if not d:
            raise ConnectionError("CONN_LOST")
        return d

    def _need(self, n: int) -> bytes:
        while len(self.buf) < n:
            self.buf += self._recv()
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def next(self) -> int | None:
        """프레임 하나를 읽어 opcode를 돌려준다. 1초 안에 없으면 None."""
        try:
            b0, b1 = self._need(2)
        except (socket.timeout, TimeoutError):
            return None
        self.s.settimeout(10)  # 프레임 중간에서는 끝까지 읽는다
        n = b1 & 0x7F
        if n == 126:
            n = struct.unpack(">H", self._need(2))[0]
        elif n == 127:
            n = struct.unpack(">Q", self._need(8))[0]
        data = self._need(n)
        self.s.settimeout(1.0)
        op = b0 & 0x0F
        if op == 9:
            self.s.sendall(frame(10, data))
        if op == 8:
            raise ConnectionError("SERVER_CLOSE")
        return op

    def close(self) -> None:
        try:
            self.s.close()
        except OSError:
            pass


def codes() -> list[str]:
    with urllib.request.urlopen(f"https://{HOST}/v1/market/all", timeout=10) as r:
        return [m["market"] for m in json.load(r) if m["market"].startswith("KRW-")]


def run(w: Watch) -> None:
    backoff = 1.0
    while True:
        server = None
        try:
            c = Conn(w.kind, codes())
            server = c.server
            mark = time.time()
            try:
                while True:
                    op = c.next()
                    now = time.time()
                    if op in (1, 2, 0):
                        w.message(now)
                        mark = now
                        backoff = 1.0
                    elif now - mark > SILENCE_SEC:
                        w.lost(now, "SILENCE", server)
                        break
            finally:
                c.close()
        except ConnectionError as e:
            w.lost(time.time(), str(e) if str(e) == "SERVER_CLOSE" else "CONN_LOST", server)
        except (OSError, ValueError) as e:
            w.lost(time.time(), "CONN_LOST", server)
            print(f"{w.kind} 연결 오류: {type(e).__name__}: {e}"[:200], flush=True)
        time.sleep(backoff)
        backoff = min(backoff * 2, 30.0)


WATCHES = {k: Watch(k) for k in KINDS}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/metrics":
            self.send_error(404)
            return
        now = time.time()
        body = ["# TYPE upbit_watch_gap_events_total counter"]
        for w in WATCHES.values():
            body += w.lines(now)
        data = ("\n".join(body) + "\n").encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    for w in WATCHES.values():
        threading.Thread(target=run, args=(w,), daemon=True).start()
    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
