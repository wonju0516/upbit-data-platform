"""일회성 조사: 데이터 사전에 있는 표 하나에 SQL을 돌린다(표 이름 t).

짐작으로 쓴 조사 스크립트가 없는 칸을 써서 실패한 일(12-16, 13 C-084)을 막는다.
- 표 경로는 데이터 사전(contracts/columns.tsv)의 계층·표 이름으로만 정한다
- SQL에 사전에 없는 칸 이름이 있으면 Spark를 띄우기 전에 거절하고 실제 칸 목록을 보여 준다
- 작업 표시(work_mark)를 켜고 끈다. 결과는 줄마다 `ROW {json}`

  python3 tools/probe_table.py --table feat_market_1m \
      --sql "SELECT to_date(minute_start) d, count(*) n FROM t GROUP BY 1 ORDER BY 1"
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LAKE = "hdfs://upbit/lake"
# 칸 이름이 아닌 낱말(SQL 예약어·자주 쓰는 타입). 함수는 뒤에 '('가 붙어 따로 거른다
WORDS = set(
    """select from where group by order having as and or not in is null case when then else end
    distinct limit asc desc between like rlike true false on join left right inner outer full
    union all with over partition rows range preceding following unbounded current row cast
    int bigint double decimal string date timestamp boolean interval day days hour hours minute
    minutes second seconds filter exists any some nulls first last t""".split()
)


def dictionary(path: Path = ROOT / "contracts" / "columns.tsv") -> dict[str, tuple[str, list[str]]]:
    """{표: (계층, [칸...])}."""
    out: dict[str, tuple[str, list[str]]] = {}
    with open(path, encoding="utf-8") as f:
        for r in csv.DictReader(f, delimiter="\t"):
            out.setdefault(r["table"], (r["layer"], []))[1].append(r["column"])
    return out


def unknown_columns(sql: str, columns: list[str]) -> list[str]:
    """SQL에 나오는 낱말 중 칸도 예약어도 별칭도 아닌 것. 순수 함수(단위 시험)."""
    s = re.sub(r"'(?:[^']|'')*'", " ", sql)  # 문자열·날짜 글자
    s = re.sub(r"--[^\n]*", " ", s)
    aliases = {a.lower() for a in re.findall(r"\bas\s+`?([A-Za-z_]\w*)", s, flags=re.I)}
    aliases |= {a.lower() for a in re.findall(r"\)\s+([A-Za-z_]\w*)\b", s)}  # f(x) 별칭
    # '칸 별칭' 꼴(AS 없이): 앞 낱말이 예약어가 아닐 때만(SELECT 칸, 은 별칭이 아님)
    pairs = re.findall(r"\b([A-Za-z_]\w*)\s+([A-Za-z_]\w*)\s*(?=,|\bfrom\b)", s, flags=re.I)
    aliases |= {b.lower() for a, b in pairs if a.lower() not in WORDS}
    known = {c.lower() for c in columns} | WORDS | aliases
    bad = []
    for m in re.finditer(r"`?([A-Za-z_]\w*)`?(\s*\()?", s):
        w, call = m.group(1), m.group(2)
        if call or w.lower() in known or w in bad:
            continue
        bad.append(w)
    return bad


def spark_main(table_path: str, sql: str) -> int:
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("probe-table").getOrCreate()
    spark.read.format("delta").load(table_path).createOrReplaceTempView("t")
    for r in spark.sql(sql).collect():
        print("ROW " + json.dumps(r.asDict(), default=str, ensure_ascii=False), flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--table", required=True, help="데이터 사전의 표 이름")
    ap.add_argument("--sql", required=True, help="표는 t로 부름")
    ap.add_argument("--in-spark", default="", help=argparse.SUPPRESS)
    a = ap.parse_args(argv)
    if a.in_spark:
        return spark_main(a.in_spark, a.sql)
    d = dictionary()
    if a.table not in d:
        print(
            f"거절: 데이터 사전에 없는 표 {a.table}. 있는 표: {', '.join(sorted(d))}",
            file=sys.stderr,
        )
        return 2
    layer, cols = d[a.table]
    bad = unknown_columns(a.sql, cols)
    if bad:
        print(f"거절: {a.table}에 없는 칸 {bad}\n있는 칸: {', '.join(cols)}", file=sys.stderr)
        return 2
    path = f"{LAKE}/delta/{layer}/{a.table}"
    print(f"표 {path}\n칸 {', '.join(cols)}", flush=True)
    mark = [sys.executable, str(ROOT / "tools" / "work_mark.py")]
    subprocess.run([*mark, "start", f"Claude: probe {a.table}"], capture_output=True)
    try:
        cmd = [
            "/usr/bin/docker", "run", "--rm", "--network", "docker_default", "--memory", "2g",
            "-e", "HADOOP_CONF_DIR=/opt/hadoop-conf", "-u", "0",
            "-v", f"{ROOT}/docker/hadoop:/opt/hadoop-conf:ro",
            "-v", f"{ROOT}/tools:/probe:ro", "-v", f"{ROOT}/contracts:/probe-contracts:ro",
            "--entrypoint", "/opt/spark/bin/spark-submit", "upbit-spark:local",
            "--master=local[2]", "--driver-memory=1g",
            "--conf=spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
            "--conf=spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
            "--conf=spark.sql.session.timeZone=UTC",
            "/probe/probe_table.py", "--table", a.table, "--sql", a.sql, "--in-spark", path,
        ]  # fmt: skip
        p = subprocess.run(cmd, capture_output=True, text=True, env={**os.environ})
        for line in p.stdout.splitlines():
            if line.startswith("ROW "):
                print(line, flush=True)
        if p.returncode != 0:
            err = [x for x in p.stderr.splitlines() if "Exception" in x or "Error" in x]
            tail = "\n".join(err[-3:])[:1500]
            print(f"실패(rc {p.returncode}): {tail}", file=sys.stderr)
        return p.returncode
    finally:
        subprocess.run([*mark, "stop"], capture_output=True)


if __name__ == "__main__":
    sys.exit(main())
