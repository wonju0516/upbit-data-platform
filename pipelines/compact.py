"""작은 파일 합치기: 끝난 날짜의 Bronze·Silver 파일을 Delta OPTIMIZE로 합친다 (docs/08 ADR-3).

스트리밍이 아직 쓰는 날짜는 건드리지 않는다. Silver의 MERGE는 배치의 event_date 범위만 읽으므로
지난 날짜만 합치면 서로 부딪히지 않는다. 옛 파일은 지우지 않는다(--action=vacuum으로 따로).

2026-12-04 압축을 지정하지 않아 호가 표를 snappy로 다시 써 5.8배 커졌다(docs/14 T-017).
그래서 스트리밍과 같은 zstd를 여기서 고정하고, 쓰기 전 디스크 여유와 쓴 뒤 크기 증가를 본다.
"""

from __future__ import annotations

import argparse
import json
import re
import time
from datetime import date, datetime, timedelta, timezone

CODEC = "zstd"  # docker/compose.yml 스트리밍 앱과 같은 값
FLOOR = 20 << 30  # 쓰고 나서도 남겨 둘 실제 디스크 여유
LAYERS = ("bronze", "silver", "gold")
GROW = 1.5  # 합친 뒤 크기가 이 배수를 넘으면 압축이 바뀐 것으로 보고 실패


def cutoff(now: datetime) -> date:
    """이 날짜보다 앞선 파티션만 합친다. UTC 날짜가 바뀌고 1시간 동안은 전날도 남겨 둔다."""
    return (now.astimezone(timezone.utc) - timedelta(hours=1)).date()


def targets(dic, gold: bool = False) -> list[tuple[str, str]]:
    """(표 경로, 날짜 파티션 칸). 날짜로 나뉜 Bronze·Silver 표, gold=True면 날짜로 나뉜 Gold 표만.

    Gold는 일일 배치의 gold_recompute가 그날을 다시 만든 뒤에 따로 합친다(14 T-023: 삭제 벡터로
    매분 작은 파일·삭제 벡터가 쌓임). 그래서 첫 compact에는 넣지 않는다.
    """
    layers = ("gold",) if gold else ("bronze", "silver")
    out = []
    for table, cols in dic.items():
        layer = cols[0]["layer"]
        parts = [c["column"] for c in cols if c["key"] == "P"]
        if layer in layers and parts:
            out.append((f"{layer}/{table}", parts[0]))
    return out


def vacuum_targets(dic) -> list[tuple[str, None]]:
    """VACUUM 대상: 데이터 사전의 Bronze·Silver·Gold 표 전부(파티션 여부와 상관없음)."""
    return [(f"{c[0]['layer']}/{t}", None) for t, c in dic.items() if c[0]["layer"] in LAYERS]


OPS = {"optimize": "OPTIMIZE", "recompress": "WRITE"}


def own_versions(history: list[tuple[int, str]], v0: int, op: str) -> list[int]:
    """v0 뒤에 이 실행이 만든 커밋 버전(오름차순). 다른 작업(스트림 MERGE 등)은 뺀다."""
    return sorted(v for v, o in history if v > v0 and o == op)


def date_range(part: str, before: date, start: date | None) -> str:
    """합칠 날짜 조건. start가 없으면 before 앞의 모든 날짜(처음 따라잡기용)."""
    where = f"{part} < DATE'{before}'"
    return where if start is None else f"{part} >= DATE'{start}' AND {where}"


def stale_dates(files: list[str], part: str) -> list[str]:
    """zstd가 아닌 파일이 하나라도 있는 날짜 파티션."""
    out = set()
    for f in files:
        if f.endswith(f".{CODEC}.parquet"):
            continue
        m = re.search(rf"/{part}=(\d{{4}}-\d{{2}}-\d{{2}})/", f)
        if m:
            out.add(m.group(1))
    return sorted(out)


def grew(bytes_in: int, bytes_out: int) -> bool:
    return bytes_in > 0 and bytes_out > bytes_in * GROW


def room(remaining: int, nodes: int, need: int, replication: int) -> tuple[bool, int]:
    """(쓸 수 있나, 실제 여유). DataNode가 모두 한 디스크에 있다고 보고(09 3절) 나눈다.

    remaining은 DataNode 남은 공간의 합이라 같은 디스크를 nodes번 센 값이다.
    디스크가 따로여도 이 계산은 여유를 작게 보므로 안전한 쪽이다.
    """
    free = remaining // max(nodes, 1)
    return free >= need * replication + FLOOR, free


def vacuum_sql(path: str, hours: int, dry: bool) -> str:
    if hours < 0:
        raise ValueError("보존 시간은 0 이상")
    return f"VACUUM delta.`{path}` RETAIN {hours} HOURS" + (" DRY RUN" if dry else "")


RETENTION = "delta.deletedFileRetentionDuration"


def retention_value(hours: int) -> str:
    """이 Delta 버전은 VACUUM RETAIN(0 제외)을 무시하고 이 표 속성만 본다(14 T-019)."""
    if hours <= 0:
        raise ValueError("보존 속성은 1시간 이상")
    return f"interval {hours} hours"


def retention_ok(props: dict | None, hours: int) -> bool:
    """RETAIN 0은 Delta가 그대로 따르므로 속성을 보지 않는다."""
    if hours == 0:
        return True
    got = (props or {}).get(RETENTION, "")
    return " ".join(got.lower().split()) == retention_value(hours)


def retention_sql(path: str, hours: int) -> str:
    return (
        f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES ('{RETENTION}' = '{retention_value(hours)}')"
    )


DV = "delta.enableDeletionVectors"


def dv_sql(path: str) -> str:
    """MERGE가 그날 칸 파일을 통째로 다시 쓰지 않고 바뀐 행만 표시하게 한다(14 T-023, 09 M76)."""
    return f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES ('{DV}' = 'true')"


def dv_on(props: dict | None) -> bool:
    return str((props or {}).get(DV, "")).lower() == "true"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--lake", required=True)
    ap.add_argument("--contracts", default="/app/contracts")
    ap.add_argument("--before", type=date.fromisoformat, default=cutoff(datetime.now(timezone.utc)))
    ap.add_argument(
        "--from", dest="start", type=date.fromisoformat, help="이 날짜부터 (기본: 처음)"
    )
    ap.add_argument("--tables", default="", help="쉼표로 나눈 표 이름 (기본: 전부)")
    ap.add_argument("--gold", action="store_true", help="optimize: 날짜로 나뉜 Gold 표만")
    ap.add_argument(
        "--action",
        choices=("optimize", "recompress", "vacuum", "retention", "dv"),
        default="optimize",
        help="recompress: zstd 아닌 날짜를 zstd로, vacuum: 안 쓰는 파일 삭제, "
        "retention: 보존 표 속성 설정(메타데이터 커밋이라 저장 앱을 멈추고), "
        "dv: 날짜로 나뉜 Gold 표에 삭제 벡터 켜기(저장 앱을 멈추고)",
    )
    ap.add_argument("--retain-hours", type=int, help="vacuum 보존 시간 (vacuum이면 필수)")
    ap.add_argument(
        "--verify", action="store_true", help="합치기 전후의 건수와 모든 칸 해시를 비교"
    )
    a = ap.parse_args()
    only = set(filter(None, a.tables.split(","))) - {"all"}  # all: 표를 모두 고른다는 명시
    if a.action in ("vacuum", "retention") and (a.retain_hours is None or not a.tables):
        ap.error("vacuum·retention은 --retain-hours와 --tables가 필요합니다")

    import silver_stream as ss  # pyspark가 필요해 단위 시험에서는 읽지 않는다
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = SparkSession.builder.appName(f"upbit-compact-{a.action}").getOrCreate()
    spark.conf.set("spark.sql.parquet.compression.codec", CODEC)
    # 한 파일 목표 128MB. 80MB보다 작은 파일만 다시 합친다. 한 번에 한 묶음씩 한다
    for k, v in {"maxFileSize": 128 << 20, "minFileSize": 80 << 20, "maxThreads": 1}.items():
        spark.conf.set(f"spark.databricks.delta.optimize.{k}", str(v))
    # recompress: snappy 파일(한 시간 파티션에 하나, 약 560MB)을 쪼개지 않고 파일 하나로 다시 쓴다
    spark.conf.set("spark.sql.files.maxPartitionBytes", str(768 << 20))
    # 원문은 비슷한 JSON의 반복이라 압축 단위(페이지)를 1MB → 4MB로 키우면 작아진다
    hconf = spark.sparkContext._jsc.hadoopConfiguration()
    hconf.set("parquet.page.size", str(4 << 20))
    jvm = spark._jvm

    def hpath(p):
        return jvm.org.apache.hadoop.fs.Path(p)

    def size_of(fs, files) -> int:
        return sum(fs.getFileStatus(hpath(f)).getLen() for f in files)

    def check_room(fs, path, files) -> tuple[bool, dict]:
        need = size_of(fs, files)
        try:
            nodes = len(fs.getDataNodeStats())
        except Exception:  # HDFS가 아니면(시험용 로컬 폴더) 디스크 하나
            nodes = 1
        rep = fs.getDefaultReplication(hpath(path))
        ok, free = room(fs.getStatus().getRemaining(), nodes, need, rep)
        return ok, {"need": need, "replication": rep, "free": free}

    bad = 0
    dic = ss.read_dictionary(a.contracts)
    whole = a.action in ("vacuum", "retention")
    for name, part in vacuum_targets(dic) if whole else targets(dic, a.gold or a.action == "dv"):
        if only and name.split("/")[1] not in only:
            continue
        path = f"{a.lake}/delta/{name}"
        fs = hpath(path).getFileSystem(hconf)
        if not fs.exists(hpath(f"{path}/_delta_log")):  # 사전에만 있고 아직 안 만든 표
            continue
        where = date_range(part, a.before, a.start) if part else "전체"

        def total(version=None, path=path, where=where):
            r = spark.read.format("delta")
            r = r if version is None else r.option("versionAsOf", version)
            df = r.load(path).where(where)
            h = F.xxhash64(*sorted(df.columns)).cast("decimal(38,0)")
            return tuple(df.agg(F.count("*"), F.sum(h)).first())

        v0 = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()["version"]
        t = time.time()
        row = {"table": name, "action": a.action, "where": where}
        if a.action == "dv":
            props = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()["properties"]
            row["before"] = (props or {}).get(DV)
            row["set"] = not dv_on(props)
            if row["set"]:
                spark.sql(dv_sql(path))
            after = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()["properties"]
            row["after"] = (after or {}).get(DV)
            if not dv_on(after):
                bad += 1
            print(f"COMPACT {json.dumps(row)}", flush=True)
            continue
        if a.action == "retention":
            props = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()["properties"]
            row["before"] = (props or {}).get(RETENTION)
            row["set"] = not retention_ok(props, a.retain_hours)
            if row["set"]:
                spark.sql(retention_sql(path, a.retain_hours))
            print(f"COMPACT {json.dumps(row)}", flush=True)
            continue
        if a.action == "vacuum":
            props = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()["properties"]
            if not retention_ok(props, a.retain_hours):
                # 속성이 다르면 RETAIN이 무시되어 0개를 지운 채 PASS로 보인다(12-06 실측)
                print(
                    f"보존 속성 {props.get(RETENTION) if props else None} ≠ "
                    f"{a.retain_hours}시간: 저장 앱을 멈추고 --action=retention 먼저 ({name})"
                )
                bad += 1
                continue
            if a.retain_hours < 168:  # Delta 기본 7일 보호. 우리는 디스크 때문에 짧게 둔다(C-023)
                spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
            row["files"] = spark.sql(vacuum_sql(path, a.retain_hours, True)).count()
            spark.sql(vacuum_sql(path, a.retain_hours, False))
            row["seconds"] = round(time.time() - t, 1)
            print(f"COMPACT {json.dumps(row)}", flush=True)
            continue
        files = spark.read.format("delta").load(path).where(where).inputFiles()
        if a.action == "recompress":
            row["dates"], row["bytes_in"], row["bytes_out"] = [], 0, 0
            for d in stale_dates(files, part):
                cond = f"{part} = DATE'{d}'"
                day = spark.read.format("delta").load(path).where(cond)
                in_files = day.inputFiles()
                ok, info = check_room(fs, path, in_files)
                if not ok:
                    row["refused"] = {"date": d, **info}
                    bad += 1
                    break
                size = info["need"]
                (
                    day.write.format("delta")
                    .mode("overwrite")
                    .option("replaceWhere", cond)
                    .option("dataChange", "false")  # 스트림이 같은 데이터를 다시 읽지 않게
                    .save(path)
                )
                out = spark.read.format("delta").load(path).where(cond).inputFiles()
                out_size = size_of(fs, out)
                row["dates"].append(d)
                row["bytes_in"] += size
                row["bytes_out"] += out_size
                one = {"table": name, "date": d, "in": size, "out": out_size, "files": len(out)}
                print(f"RECOMPRESS {json.dumps(one)}", flush=True)
        else:
            small = [f for f in files if fs.getFileStatus(hpath(f)).getLen() < (80 << 20)]
            ok, info = check_room(fs, path, small)
            if not ok:
                row["refused"] = info
                bad += 1
                print(f"COMPACT {json.dumps(row)}", flush=True)
                break
            m = spark.sql(f"OPTIMIZE delta.`{path}` WHERE {where}").first()["metrics"]
            row.update(
                removed=m["numFilesRemoved"],
                added=m["numFilesAdded"],
                bytes_in=m["filesRemoved"]["totalSize"] if m["numFilesRemoved"] else 0,
                bytes_out=m["filesAdded"]["totalSize"] if m["numFilesAdded"] else 0,
            )
        row["seconds"] = round(time.time() - t, 1)
        if grew(row.get("bytes_in", 0), row.get("bytes_out", 0)):
            row["grew"] = True
            bad += 1
        if a.verify:
            # 스트림이 같은 표에 계속 쓰므로 "합치기 직전 vs 합친 버전"만 비교한다.
            # 12-06 실측: 최신과 비교하면 그사이 Silver MERGE로 달라짐.
            hist = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version", "operation")
            mine = own_versions([(r[0], r[1]) for r in hist.collect()], v0, OPS[a.action])
            if a.action == "optimize":  # 합친 것이 없으면 바뀐 파일도 없다
                x = total(mine[0] - 1) if mine else total(v0)
                y = total(mine[-1]) if mine else x
            else:
                x, y = total(v0), total()
            row["same"] = x == y
            row["rows"] = x[0]
            bad += x != y
        print(f"COMPACT {json.dumps(row)}", flush=True)
        if "refused" in row or row.get("grew"):
            break
    print("합치기:", "FAIL" if bad else "PASS")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
