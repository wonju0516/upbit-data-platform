"""WSL 메모리 조각 감시(14 T-011): 512KB(order 7) 연속 칸이 모자라면 모으고, 캐시도 비운다.

Windows가 WSL에 새 연결(원격 명령·Windows 프로그램 호출)을 열 때마다 WSL 커널은 512KB 연속 메모리를
하나 구해야 한다. 메모리가 잘게 쪼개져 그런 칸이 없으면 연결이 30초 뒤
0x8007274c·accept4 110으로 실패한다.
WSL 커널은 Docker VM과 같으므로 특권 컨테이너에서 /proc/sys/vm을 건드리면 커널 전체에 듣는다.
- 칸 수: /proc/buddyinfo의 DMA32·Normal zone에서 order 7 이상 칸을 order 7 단위로 센다
  (order 9 하나 = 4칸).
  DMA(16MB)는 커널이 일반 할당에 쓰지 않으므로(lowmem_reserve) 세지 않는다. 세면 DMA만으로 30칸이라
  Normal·DMA32가 0이어도 넉넉해 보여 조치를 안 한다(12-15 검토에서 찾음, 14 T-042)
- buddyinfo를 못 읽거나 형식이 다르면 0으로 보고 조치하지 않고 오류로 남긴다(exporter가 경보)
- LOW 아래면 compact_memory(데이터를 버리지 않음), 그래도 LOW 아래면 drop_caches=1(다시 읽으면 되는
  디스크 캐시만) 뒤 다시 모음. 캐시 비우기는 DROP_GAP마다 한 번까지(디스크 읽기가 잠깐 늘어남)
- 결과는 data/ops/frag.json에 남기고, 조치했을 때만 로그 한 줄
숫자(LOW·CHECK·DROP_GAP)는 제안이다(09 디스크·메모리 결정).
"""

from __future__ import annotations

import json
import os
import time

ORDER = 7
LOW = 16
CHECK_S = 30
DROP_GAP_S = 600
ZONES = ("DMA32", "Normal")
BUDDY = "/proc/buddyinfo"
VM = "/proc/sys/vm"
OUT = os.environ.get("FRAG_OUT", "/app/data/ops/frag.json")


def free_blocks(text: str, order: int = ORDER) -> int:
    """buddyinfo의 ZONES에서 order 이상 빈 칸을 order 단위로 센다.

    셀 zone이 없거나 열이 모자라면 ValueError.
    """
    total, zones = 0, 0
    for line in text.splitlines():
        parts = line.split()
        if "zone" not in parts:
            continue
        i = parts.index("zone")
        if i + 1 >= len(parts) or parts[i + 1] not in ZONES:
            continue
        counts = parts[i + 2 :]
        if len(counts) <= order:
            raise ValueError(f"buddyinfo {parts[i + 1]} 열이 {len(counts)}개")
        zones += 1
        for k, n in enumerate(counts):
            if k >= order:
                total += int(n) << (k - order)
    if not zones or not any(" Normal " in f" {ln} " for ln in text.splitlines() if "zone" in ln):
        # Normal이 없으면 일반 할당 칸을 못 본 것(12-15 후속 검토)
        raise ValueError("buddyinfo에 Normal zone이 없음")
    return total


def decide(blocks: int, now: float, last_drop: float | None) -> str:
    """ok: 둠, compact: 모으기만, drop: 캐시 비우고 모으기(DROP_GAP 안에 비웠으면 compact)."""
    if blocks >= LOW:
        return "ok"
    if last_drop is None or now - last_drop >= DROP_GAP_S:
        return "drop"
    return "compact"


def read() -> int:
    with open(BUDDY) as f:
        return free_blocks(f.read())


def write(name: str) -> None:
    with open(f"{VM}/{name}", "w") as f:
        f.write("1")


def step(now: float, last_drop: float | None) -> tuple[dict, float | None]:
    # order 7 = 512KB는 4KB 페이지일 때만 맞다(12-15 후속 검토)
    if os.sysconf("SC_PAGE_SIZE") != 4096:
        raise ValueError(f"페이지 크기 {os.sysconf('SC_PAGE_SIZE')}: order 7이 512KB가 아님")
    before = read()
    action = "ok"
    after = before
    if before < LOW:
        write("compact_memory")
        after = read()
        action = "compact"
        if after < LOW and decide(after, now, last_drop) == "drop":
            write("drop_caches")
            write("compact_memory")
            after = read()
            action = "drop"
            last_drop = now
    rec = {"ts": int(time.time()), "before": before, "after": after, "action": action}
    return rec, last_drop


def main() -> None:
    last_drop = None
    while True:
        now = time.monotonic()  # 캐시 비우기 간격은 시계 보정에 흔들리지 않게
        try:
            rec, last_drop = step(now, last_drop)
        except (OSError, ValueError) as e:  # 권한·파일·형식 문제는 남기고 계속(exporter가 경보)
            rec = {"ts": int(time.time()), "error": str(e)}
        if rec.get("action") != "ok":
            print(json.dumps(rec), flush=True)
        try:
            with open(OUT + ".tmp", "w") as f:
                json.dump({**rec, "low": LOW}, f)
            os.replace(OUT + ".tmp", OUT)
        except OSError as e:  # 기록을 못 쓰면 exporter가 '낡음'으로 경보한다. 원인은 로그에
            print(json.dumps({"ts": int(time.time()), "write_error": str(e)}), flush=True)
        time.sleep(CHECK_S)


if __name__ == "__main__":
    main()
