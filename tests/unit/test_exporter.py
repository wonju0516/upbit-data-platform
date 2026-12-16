import json
import os
import re
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "docker" / "monitor"))

try:
    import exporter as ex
except ModuleNotFoundError:
    ex = None  # confluent-kafka가 없는 환경


def values(out):
    return dict(line.rsplit(" ", 1) for line in out.lines if not line.startswith("#"))


@unittest.skipIf(ex is None, "confluent-kafka 없음")
class ExporterTest(unittest.TestCase):
    def test_labels_and_type_once(self):
        out = ex.Out()
        out.add("upbit_a", 1, topic="x")
        out.add("upbit_a", 2, topic="y")
        out.add("upbit_b_total", 3)
        self.assertEqual(
            out.lines,
            [
                "# TYPE upbit_a gauge",
                'upbit_a{topic="x"} 1',
                'upbit_a{topic="y"} 2',
                "# TYPE upbit_b_total counter",
                "upbit_b_total 3",
            ],
        )

    def test_both_gap_counts_only_time_b_also_missed(self):
        b = [
            {"msg_type": "orderbook", "gap_start_ms": 1_000, "gap_end_ms": 4_000},
            {"msg_type": "orderbook", "gap_start_ms": 3_000, "gap_end_ms": 6_000},  # 겹치는 기록
            {"msg_type": "ticker", "gap_start_ms": 0, "gap_end_ms": 99_000},  # 다른 종류
        ]
        self.assertEqual(ex.both_gap_ms("orderbook", 2_000, 10_000, b), 4_000)
        self.assertEqual(ex.both_gap_ms("orderbook", 7_000, 10_000, b), 0)  # B가 다 메움
        self.assertEqual(ex.both_gap_ms("trade", 0, 10_000, b), 0)

    def test_settle_waits_for_late_b_records(self):
        pending = [("orderbook", 0, 10_000), ("ticker", 50_000, 60_000)]
        b = [{"msg_type": "orderbook", "gap_start_ms": 5_000, "gap_end_ms": 8_000}]
        done, wait = ex.settle(pending, b, now_ms=200_000, settle_ms=180_000)
        self.assertEqual(done, [("orderbook", 0, 10_000, 3_000)])
        self.assertEqual(wait, [("ticker", 50_000, 60_000)])
        done, wait = ex.settle(wait, b, now_ms=240_000, settle_ms=180_000)
        self.assertEqual((done, wait), ([("ticker", 50_000, 60_000, 0)], []))

    def test_last_day_sums_only_gaps_that_ended_in_24h(self):
        day = 86_400_000
        settled = [
            ("orderbook", 0, 11_000, 11_000),  # 하루 넘게 지남: 빼기
            ("orderbook", day + 1_000, day + 5_000, 0),  # B가 다 메움
            ("orderbook", day + 9_000, day + 20_000, 2_000),
            ("ticker", day + 1_000, day + 2_000, 0),
        ]
        got = ex.last_day(settled, now_ms=day + 30_000)
        self.assertEqual(got["orderbook"], (15.0, 2.0, 1))
        self.assertEqual(got["ticker"], (1.0, 0.0, 1))
        self.assertNotIn("trade", got)

    def test_old_gaps_read_at_start_still_see_their_b_records(self):
        # exporter를 켜면 며칠 치 A·B 공백을 한꺼번에 읽는다. B 기록을 먼저 버리면
        # 지난 A 공백이 모두 "B가 다 메움"으로 잘못 세진다
        day = 86_400_000
        now = 10 * day
        pending = [("orderbook", now - 2 * day, now - 2 * day + 11_000)]
        b = [
            {
                "msg_type": "orderbook",
                "gap_start_ms": now - 2 * day,
                "gap_end_ms": now - 2 * day + 11_000,
            }
        ]
        done, wait = ex.settle(pending, b, now)
        self.assertEqual(done, [("orderbook", now - 2 * day, now - 2 * day + 11_000, 11_000)])
        self.assertEqual(ex.prune_b(b, wait, now), [])  # 계산 뒤에는 버려도 됨
        keep = ex.prune_b(b, [("ticker", now - 2 * day, now - 2 * day + 1)], now)
        self.assertEqual(keep, b)  # 아직 기다리는 A 공백이 있으면 남김

    def test_quarantine_rows_ignore_vacuum_and_optimize_commits(self):
        vacuum = "\n".join(
            [
                json.dumps({"commitInfo": {"operation": "VACUUM START"}}),
                json.dumps({"commitInfo": {"operation": "VACUUM END"}}),
            ]
        )
        optimize = json.dumps(
            {"add": {"dataChange": False, "stats": json.dumps({"numRecords": 500})}}
        )
        append = "\n".join(
            [
                json.dumps({"commitInfo": {"operation": "WRITE"}}),
                json.dumps({"add": {"dataChange": True, "stats": json.dumps({"numRecords": 3})}}),
                json.dumps({"add": {"dataChange": True, "stats": json.dumps({"numRecords": 2})}}),
            ]
        )
        self.assertEqual(ex.commit_rows(vacuum), 0)  # 14 T-030: vacuum에 격리 경보가 울렸음
        self.assertEqual(ex.commit_rows(optimize), 0)
        self.assertEqual(ex.commit_rows(append), 5)

    def test_quarantine_alert_counts_only_recent_rows(self):
        entries = [(5, 1_000), (0, 900_000), (7, 950_000)]  # (행 수, 커밋 시각)
        self.assertEqual(ex.recent_rows(entries, now_ms=1_000_000, window_ms=900_000), 7)
        self.assertEqual(ex.recent_rows([(0, 999_000)], now_ms=1_000_000, window_ms=900_000), 0)
        rules = (ROOT / "docker/monitor/grafana/provisioning/alerting/rules.yml").read_text(
            encoding="utf-8"
        )
        block = rules.split("uid: quarantine")[1].split("- uid:")[0]
        self.assertIn("upbit_quarantine_rows_15m > 0", block)
        self.assertNotIn("upbit_table_version", block)

    def test_short_planned_stop_is_not_sent_as_local_fault(self):
        rules = (ROOT / "docker/monitor/grafana/provisioning/alerting/rules.yml").read_text(
            encoding="utf-8"
        )
        block = rules.split("uid: ingest-reconnect")[1].split("- uid:")[0]
        self.assertNotIn('side=\\"LOCAL\\"}', block)  # 계획 정지도 LOCAL로 보내던 식
        self.assertEqual(block.count('reason!=\\"PLANNED_STOP\\"'), 2)
        self.assertIn("[3-9][0-9]", block)  # 30초 넘는 공백은 계획 정지여도 보냄

    def test_one_broken_source_does_not_hide_others(self):
        e = ex.Exporter()
        for name in ex.SOURCES:
            setattr(e, name, lambda out, n=name: out.add(f"upbit_test_{n}", 1))

        def broken(out):
            out.add("upbit_half", 1)
            raise OSError("읽기 실패")

        e.kafka = broken
        with mock.patch("builtins.print"):
            body = e.collect()
        self.assertIn('upbit_scrape_ok{source="kafka"} 0', body)
        self.assertIn('upbit_scrape_ok{source="hdfs"} 1', body)
        self.assertIn("upbit_test_spark 1", body)
        self.assertNotIn("upbit_half", body)

    def test_delta_log_listing_follows_all_pages(self):
        pages = [(["1.json", "2.json"], 1), (["3.json"], 0)]
        asked = []

        def webhdfs(path, op, startAfter):
            asked.append(startAfter)
            names, left = pages[len(asked) - 1]
            files = [{"pathSuffix": n} for n in names]
            listing = {"partialListing": {"FileStatuses": {"FileStatus": files}}}
            return json.dumps({"DirectoryListing": {**listing, "remainingEntries": left}})

        with mock.patch.object(ex, "webhdfs", webhdfs):
            got = [f["pathSuffix"] for f in ex.ls_after("/log", "0")]
        self.assertEqual((got, asked), (["1.json", "2.json", "3.json"], ["0", "2.json"]))

    def test_lag_is_end_minus_checkpoint(self):
        offsets = b'v1\n{}\n{"t":{"0":90,"1":45}}'
        with (
            mock.patch.object(ex, "ls", lambda p: [{"pathSuffix": "q"}]),
            mock.patch.object(ex, "newest_number", lambda p: 7),
            mock.patch.object(ex, "webhdfs", lambda p, op: offsets),
        ):
            out = ex.Out()
            ex.Exporter().lag(out, {("t", 0): (0, 100), ("t", 1): (0, 50)})
        self.assertEqual(
            values(out),
            {
                'upbit_kafka_consumer_lag{topic="t"}': "15",
                'upbit_kafka_consumer_lag_partition{topic="t",partition="0"}': "10",
                'upbit_kafka_consumer_lag_partition{topic="t",partition="1"}': "5",
            },
        )

    def test_ingest_lag_counts_realtime_only(self):
        def msg(source, stream_type, sent, got):
            p = {"timestamp": sent}
            if stream_type:
                p["stream_type"] = stream_type
            body = {"source": source, "received_at_ms": got, "payload": p}
            return mock.Mock(value=lambda: json.dumps(body))

        msgs = [
            msg("upbit_ws", "REALTIME", 1000, 1040),
            msg("upbit_ws", "REALTIME", 1000, 1060),
            msg("upbit_ws", "SNAPSHOT", 1000, 18_000_000),  # 재구독 직후 마지막 상태(몇 시간 전)
            msg("upbit_rest", None, 1000, 9_000_000),  # REST로 메운 체결
        ]
        e = ex.Exporter()
        e.ends = lambda: (None, {("upbit.trade.raw", 0): (0, 4), ("ops.ingest_gap", 0): (0, 0)})
        e.read = lambda parts, ends: msgs if parts and parts[0].topic == "upbit.trade.raw" else []
        out = ex.Out()
        e.stream(out)
        v = values(out)
        self.assertEqual(v['upbit_ingest_lag_ms{type="trade",quantile="p99"}'], "60")
        self.assertEqual(v['upbit_ingest_lag_ms{type="trade",quantile="p50"}'], "60")

    def test_last_gap_info_carries_cause(self):
        gaps = [
            {
                "msg_type": "trade",
                "gap_start_ms": 1,
                "gap_ms": 11000,
                "reason": "SILENCE",
                "fault_side": "UPBIT",
                "backfilled_trades": 10,
                "backfill_failed_markets": 0,
            },
            {
                "msg_type": "trade",
                "gap_start_ms": 2,
                "gap_ms": 1500,
                "reason": "CONN_LOST",
                "fault_side": "UNKNOWN",
                "backfilled_trades": 2670,
                "backfill_failed_markets": 0,
            },
            {
                "msg_type": "orderbook",
                "gap_start_ms": 3,
                "gap_ms": 3200,
                "reason": "SERVER_CLOSE",
                "fault_side": "UPBIT",
                "backfilled_trades": None,
            },
        ]
        msgs = [
            mock.Mock(value=lambda g=g: json.dumps(g), offset=lambda i=i: i)
            for i, g in enumerate(gaps)
        ]
        e = ex.Exporter()
        e.ends = lambda: (None, {("ops.ingest_gap", 0): (0, 3)})
        e.read = lambda parts, ends: msgs if parts and parts[0].topic == "ops.ingest_gap" else []
        out = ex.Out()
        e.stream(out)
        info = [x for x in out.lines if x.startswith("upbit_ingest_last_gap_info{")]
        self.assertEqual(len(info), 2)  # 종류마다 마지막 하나
        trade = next(x for x in info if 'type="trade"' in x)
        want = ('reason="CONN_LOST"', 'side="UNKNOWN"', 'gap_s="1.5"', 'backfilled="2670"')
        for part in (*want, 'at="01-01 09:00:00"'):  # 한국 시각
            self.assertIn(part, trade)
        book = next(x for x in info if 'type="orderbook"' in x)
        self.assertIn('backfilled="-"', book)
        self.assertIn('failed="-"', book)
        self.assertEqual(values(out)['upbit_ingest_gap_events_total{type="trade"}'], "2")

    def test_work_info(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "work.json"
            with mock.patch.object(ex, "WORK_FILE", str(f)):
                out = ex.Out()
                ex.Exporter().work(out)
                self.assertEqual(out.lines[-1], 'upbit_work_info{work="없음"} 1')
                f.write_text(json.dumps({"what": 'Claude: "verify.sh"', "since": 0}))
                out = ex.Out()
                ex.Exporter().work(out)
                self.assertIn(
                    "Claude:  verify.sh ", out.lines[-1]
                )  # 따옴표는 라벨을 깨지 않게 뺀다
                self.assertIn("(09:00부터)", out.lines[-1])  # 한국 시각
                f.write_text("{깨진")
                with self.assertRaises(ValueError):  # collect가 잡아 scrape_ok{source="work"}=0
                    ex.Exporter().work(out)

    def test_spark_reads_alive_master(self):
        pages = {
            "http://m1:8080/json/": json.dumps(
                {"status": "STANDBY", "workers": [], "activeapps": []}
            ),
            "http://m2:8080/json/": json.dumps(
                {"status": "ALIVE", "workers": [{"state": "ALIVE"}] * 2, "activeapps": [1]}
            ),
        }

        def fetch(url):
            if url not in pages:
                raise OSError("연결 안 됨")
            return pages[url]

        with (
            mock.patch.object(ex, "SPARK_MASTER", "http://m0:8080,http://m1:8080,http://m2:8080"),
            mock.patch.object(ex, "fetch", fetch),
        ):
            self.assertEqual(ex.Exporter().alive_master()["status"], "ALIVE")
            pages["http://m2:8080/json/"] = pages["http://m1:8080/json/"]
            with self.assertRaises(RuntimeError):  # 일하는 master가 없으면 scrape_ok=0
                ex.Exporter().alive_master()

    def recon(self, hours, **extra):
        day = {"date": "2026-11-30", "complete": True, "checked_at": 1, "market_hour_min": 0.5}
        zero = dict.fromkeys(("rounded", "diff", "missing", "gap_missing", "gap_minutes"), 0)
        day["hours"] = {h: {**zero, **v} for h, v in hours.items()}
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "2026-11-30.json").write_text(json.dumps({**day, **extra}))
            with mock.patch.object(ex, "RECON_DIR", d):
                out = ex.Out()
                ex.Exporter().recon(out)
        return values(out)

    def test_recon_ratio_excludes_gap_and_keeps_mismatch(self):
        v = self.recon({"0": {"official": 100, "match": 80, "gap_missing": 10, "missing": 10}})
        self.assertAlmostEqual(
            float(v['upbit_recon_ratio{date="2026-11-30",complete="예"}']), 80 / 90
        )
        self.assertEqual(v['upbit_recon_missing_minutes{date="2026-11-30",complete="예"}'], "10")

    def test_recon_mostly_gap_hour_is_gray(self):
        v = self.recon({"0": {"official": 100, "match": 10, "gap_missing": 90}})
        self.assertEqual(v['upbit_recon_hour_ratio{day="d0",slot="00"}'], "-1")

    def test_recon_mostly_gap_day_has_no_ratio(self):
        # 11-28처럼 하루 거의 전체가 공백: 한 시간만 판정돼도 하루 100%로 나가면 안 된다(T-051)
        v = self.recon(
            {
                "0": {"official": 4, "match": 4},
                "1": {"official": 126418, "match": 0, "gap_missing": 126418},
            }
        )
        self.assertNotIn('upbit_recon_ratio{date="2026-11-30",complete="예"}', v)
        self.assertNotIn('upbit_recon_last_ratio{date="2026-11-30"}', v)
        self.assertEqual(v['upbit_recon_hour_ratio{day="d0",slot="00"}'], "1.0")

    def test_recon_last_ratio_is_newest_day_only(self):
        v = self.recon({"0": {"official": 100, "match": 99}})
        self.assertAlmostEqual(float(v['upbit_recon_last_ratio{date="2026-11-30"}']), 0.99)

    def test_recon_ws_ratio_separate(self):
        h = {"official": 100, "match": 99, "ws_official": 10, "ws_match": 9, "ws_gap_missing": 0}
        v = self.recon({"0": h})
        self.assertAlmostEqual(
            float(v['upbit_recon_ws_ratio{date="2026-11-30",complete="예"}']), 0.9
        )
        self.assertEqual(v['upbit_recon_ws_judged_minutes{date="2026-11-30",complete="예"}'], "10")

    def test_recon_all_rest_day_has_no_ws_ratio(self):
        h = {"official": 100, "match": 100, "ws_official": 0, "ws_match": 0, "ws_gap_missing": 0}
        v = self.recon({"0": h})
        self.assertNotIn('upbit_recon_ws_ratio{date="2026-11-30",complete="예"}', v)
        self.assertEqual(v['upbit_recon_ws_judged_minutes{date="2026-11-30",complete="예"}'], "0")

    def test_old_recon_file_has_no_ws_metrics(self):
        v = self.recon({"0": {"official": 100, "match": 100}})
        self.assertFalse(any("ws_" in k for k in v))


class DailyBatchTest(unittest.TestCase):
    """일일 배치 완료 날짜(06 3절 14시 경보)."""

    OK = {"rc": 0, "FAIL": 0, "errors": 0}

    def daily(self, files):
        with tempfile.TemporaryDirectory() as d:
            for i, (name, body) in enumerate(files):
                p = Path(d) / name
                p.write_text(body if isinstance(body, str) else json.dumps(body))
                os.utime(p, (1000 + i, 1000 + i))
            with mock.patch.object(ex, "PROBES_DIR", d):
                out = ex.Out()
                ex.Exporter().daily(out)
        return values(out)

    def result_file(self, day, jobs, code=0, source="airflow", t="103000"):
        body = {"date": day, "jobs": jobs, "code": code}
        if source is not None:
            body["source"] = source
        return (f"checks_{day}_{t}.json", body)

    def test_same_jobs_as_dag(self):
        sys.path.insert(0, str(ROOT))
        from dags import daily_checks as dc

        self.assertEqual(ex.DAILY_JOBS, dc.JOBS)

    def test_no_label_named_job(self):
        # Prometheus가 붙이는 job 라벨과 겹치면 exported_job이 되어 경보 식이 값을 못 찾는다(T-051)
        out = ex.Out()
        with tempfile.TemporaryDirectory() as d:
            body = {"date": "2026-12-15", "jobs": {"recon": self.OK}, "code": 0}
            Path(d, "checks_2026-12-15_103000.json").write_text(json.dumps(body))
            with mock.patch.object(ex, "PROBES_DIR", d):
                ex.Exporter().daily(out)
        self.assertFalse(any("job=" in line for line in out.lines), out.lines)
        rules = (ROOT / "docker/monitor/grafana/provisioning/alerting/rules.yml").read_text(
            encoding="utf-8"
        )
        self.assertIn('upbit_daily_job_done_date_seconds{step=\\"recon\\"}', rules)
        self.assertNotIn("upbit_daily_job_done_date_seconds{job=", rules)

    def test_all_jobs_passed_is_completed(self):
        v = self.daily([self.result_file("2026-12-15", {j: self.OK for j in ex.DAILY_JOBS})])
        day = "1797292800"  # 2026-12-15 00:00 UTC
        self.assertEqual(v["upbit_daily_batch_completed_date_seconds"], day)
        self.assertEqual(v['upbit_daily_job_done_date_seconds{step="recon"}'], day)

    def test_one_job_missing_or_failed_is_not_completed(self):
        jobs = {j: self.OK for j in ex.DAILY_JOBS if j != "vacuum_daily"}
        v = self.daily([self.result_file("2026-12-15", jobs)])
        self.assertNotIn("upbit_daily_batch_completed_date_seconds", v)
        self.assertIn('upbit_daily_job_done_date_seconds{step="recon"}', v)
        bad = {**jobs, "vacuum_daily": {**self.OK, "rc": 1}}
        v = self.daily([self.result_file("2026-12-15", bad, code=1)])
        self.assertNotIn("upbit_daily_batch_completed_date_seconds", v)
        self.assertNotIn('upbit_daily_job_done_date_seconds{step="recon"}', v)  # 같은 실행 실패

    def test_manual_run_does_not_count(self):
        v = self.daily([self.result_file("2026-12-15", {"recon": self.OK}, source="manual")])
        self.assertNotIn('upbit_daily_job_done_date_seconds{step="recon"}', v)

    def test_old_result_without_source_counts(self):
        v = self.daily([self.result_file("2026-12-15", {"recon": self.OK}, source=None)])
        self.assertIn('upbit_daily_job_done_date_seconds{step="recon"}', v)

    def test_later_failure_overrides_earlier_pass(self):
        fail = {"recon": {**self.OK, "FAIL": 3}}
        v = self.daily(
            [
                self.result_file("2026-12-15", {"recon": self.OK}, t="103000"),
                self.result_file("2026-12-15", fail, code=1, t="120000"),
            ]
        )
        self.assertNotIn('upbit_daily_job_done_date_seconds{step="recon"}', v)

    def test_newest_passed_day_wins_and_bad_files_skipped(self):
        v = self.daily(
            [
                self.result_file("2026-12-14", {"recon": self.OK}),
                self.result_file("2026-12-15", {"recon": self.OK}),
                ("checks_2026-12-16_103000.json", "{not json"),
                (
                    "checks_2026-12-17_103000.json",
                    {"date": "2026-12-16", "jobs": {"recon": self.OK}},
                ),
                ("manual_2026-12-18.json", {"date": "2026-12-18", "jobs": {"recon": self.OK}}),
            ]
        )
        self.assertEqual(v['upbit_daily_job_done_date_seconds{step="recon"}'], "1797292800")

    def test_alert_windows_match_14_and_16_kst(self):
        # 대상 날짜 D(UTC 자정)에서 53시간 = D+2 05:00 UTC = D+2 14:00 KST. 그 전에는 울리지 않는다
        text = (ROOT / "docker/monitor/grafana/provisioning/alerting/rules.yml").read_text(
            encoding="utf-8"
        )
        for uid, hours in (("daily-recon-late", 53), ("daily-batch-incomplete", 55)):
            block = text.split(f"uid: {uid}\n", 1)[1].split("- uid:", 1)[0]
            self.assertIn(f"params: [{hours * 3600}]", block)
            self.assertIn("noDataState: Alerting", block)
        day = datetime(2026, 12, 15, tzinfo=timezone.utc)
        kst = timezone(timedelta(hours=9))
        self.assertEqual((day + timedelta(hours=53)).astimezone(kst).strftime("%d %H"), "17 14")


class NamesTest(unittest.TestCase):
    """대시보드와 경보가 실제로 내보내는 지표 이름만 쓰는지 본다."""

    def test_dashboard_and_alerts_use_existing_metrics(self):
        code = (ROOT / "docker/monitor/exporter.py").read_text(encoding="utf-8")
        made = set(re.findall(r'"(upbit_[a-z0-9_]+)"', code))
        # 노트북 화면 API가 내보내는 이름 (api/app.py /metrics)
        made |= {"upbit_serve_age_seconds"}
        self.assertIn("upbit_serve_age_seconds", (ROOT / "api/app.py").read_text(encoding="utf-8"))
        # PC 밖 감시기가 내보내는 이름 (docker/monitor/watcher.py)
        made |= set(
            re.findall(
                r"(upbit_watch_[a-z0-9_]+)",
                (ROOT / "docker/monitor/watcher.py").read_text(encoding="utf-8"),
            )
        )
        for key in ex.RECON_KEYS if ex else ():
            made.add(f"upbit_recon_{key.removesuffix('_minutes')}_minutes")
        for name in ("live_datanodes", "under_replicated_blocks", "missing_blocks"):
            made.add(f"upbit_hdfs_{name}")
        for name in ("corrupt_blocks", "capacity_bytes", "used_bytes", "remaining_bytes", "files"):
            made.add(f"upbit_hdfs_{name}")
        if not ex:
            self.skipTest("confluent-kafka 없음")
        for path in (
            "dashboards/pipeline.json",
            "docker/monitor/grafana/provisioning/alerting/rules.yml",
        ):
            text = (ROOT / path).read_text(encoding="utf-8")
            self.assertEqual(set(re.findall(r"upbit_[a-z0-9_]+", text)) - made, set(), path)

    def test_alert_count_panel_leaves_out_market_events(self):
        # 마켓 목록 바뀜은 Discord로 한 번 알리는 이벤트라
        # 24시간 울림 상태로 남아도 '지금 난 경보'에서 뺀다
        d = json.loads((ROOT / "dashboards/pipeline.json").read_text(encoding="utf-8"))

        def walk(ps):
            for p in ps:
                yield p
                yield from walk(p.get("panels", []))

        panel = next(p for p in walk(d["panels"]) if p.get("title") == "지금 난 경보")
        exprs = [t["expr"] for t in panel["targets"]]
        self.assertTrue(exprs)
        for e in exprs:
            # 경보 식(max_over_time 10분)과 같아야 만료 뒤 10분 거짓 숫자가 안 뜬다(12-15 검토)
            self.assertIn("count(max_over_time(upbit_market_change_info[10m])) or vector(0)", e)
            self.assertNotIn("count(upbit_market_change_info)", e)
            self.assertIn("clamp_min(", e)

    def test_urgent_rules_repeat_general_expression(self):
        text = (ROOT / "docker/monitor/grafana/provisioning/alerting/rules.yml").read_text(
            encoding="utf-8"
        )
        rules = dict(re.findall(r'uid: (\S+)\n.*?expr: ("(?:[^"\\]|\\.)*")', text, re.S))
        urgent = [u for u in rules if u.endswith("-urgent")]
        self.assertEqual(
            (len(rules), len(urgent)), (45, 13)
        )  # 12-06 HDFS 여유·대사 멈춤, 12-08 화면 표 멈춤(T-028), 12-10 마켓 목록·대사 건너뜀,
        # 12-15 운영 장치·마켓 목록 멈춤, 12-16 감시 대상 응답 없음·일일 배치 14시·16시
        for u in urgent:
            self.assertEqual(rules[u], rules[u.removesuffix("-urgent")], u)

    def test_templates_survive_missing_value(self):
        # 14 T-048: 값이 없을 때 $values.A.Value가 nil이라 메시지 틀이 깨졌다
        text = (ROOT / "docker/monitor/grafana/provisioning/alerting/rules.yml").read_text(
            encoding="utf-8"
        )
        self.assertNotIn("$values.A.Value", text)
        self.assertIn("{{ with $values.A }}", text)

    def test_monitor_targets_and_recon_stale_nodata(self):
        text = (ROOT / "docker/monitor/grafana/provisioning/alerting/rules.yml").read_text(
            encoding="utf-8"
        )
        block = text[text.index("uid: monitor-target-down") :][:1500]
        for job in ("containers", "watcher", "serve"):
            self.assertIn(job, block.split("expr:")[1].split("}}")[0])
        stale = text[text.index("uid: recon_stale") :][:300]
        # PC가 꺼져 지표가 없을 때 거짓으로 울렸다. PC 꺼짐은 pc-down이 알린다
        self.assertIn("noDataState: OK", stale)

    def test_batch_slow_rule(self):
        """1분 주기보다 오래 걸리는 배치가 5분 이어지면 알린다 (09 M51)."""
        text = (ROOT / "docker/monitor/grafana/provisioning/alerting/rules.yml").read_text(
            encoding="utf-8"
        )
        block = text[text.index("uid: batch-slow") : text.index("uid: table-stale")]
        self.assertIn('expr: "upbit_query_batch_seconds > 60"', block)
        self.assertIn("for: 5m", block)

    def test_reconnect_alert_sends_no_resolve(self):
        """끊겼다 다시 붙음은 이미 끝난 일이라 해결 메시지를 따로 보내지 않는다 (09 M49)."""
        text = (ROOT / "docker/monitor/grafana/provisioning/alerting/notify.yml").read_text(
            encoding="utf-8"
        )
        self.assertIn("disableResolveMessage: true", text)
        events = (
            "수집 연결 끊겼다 다시 붙음|격리 발생|스트리밍 앱 다시 시작됨"
            "|공식 캔들 대사 건너뜀 확인"
        )
        self.assertIn(f'"{events}"]], group_by', text)
        rules = (ROOT / "docker/monitor/grafana/provisioning/alerting/rules.yml").read_text(
            encoding="utf-8"
        )
        self.assertIn('title: "수집 연결 끊겼다 다시 붙음"', rules)  # 이름을 바꾸면 경로도 함께

    def test_repeat_intervals(self):
        """일반 경보는 하루 1번, 긴급은 1시간마다 다시 보낸다 (09 M89)."""
        text = (ROOT / "docker/monitor/grafana/provisioning/alerting/notify.yml").read_text(
            encoding="utf-8"
        )
        top = text[text.index("policies:") : text.index("routes:")]
        self.assertIn("repeat_interval: 24h", top)
        urgent = [ln for ln in text.splitlines() if "receiver: urgent" in ln]
        self.assertEqual(len(urgent), 1)
        self.assertIn("repeat_interval: 1h", urgent[0])

    def test_reconnect_and_lag_rules(self):
        """끊김은 10초에 바로, 다시 붙으면 원인·판정과 함께, 지연은 오래 크면 알린다 (09 M49)."""
        text = (ROOT / "docker/monitor/grafana/provisioning/alerting/rules.yml").read_text(
            encoding="utf-8"
        )
        rules = dict(re.findall(r'uid: (\S+)\n.*?expr: ("(?:[^"\\]|\\.)*")', text, re.S))
        rules = {k: v.replace('\\"', '"') for k, v in rules.items()}
        work = "* on() group_left(work) upbit_work_info"
        # 수집기는 10초에 다시 연결한다. Discord는 30초 넘게 다시 못 붙을 때만 (09 M89)
        self.assertIn("upbit_ingest_silence_seconds > 30", rules["ingest-silence"])
        self.assertNotIn("> 10", rules["ingest-silence"])
        self.assertNotIn("> 60", rules["ingest-silence"])
        gap = rules["ingest-reconnect"]
        self.assertIn("increase(upbit_ingest_gap_events_total[3m]) > 0", gap)
        self.assertIn("group_left(at, gap_s, reason, side, backfilled, failed)", gap)
        self.assertIn("upbit_ingest_last_gap_info", gap)
        # 30초 넘음 · 우리 쪽 · 보충 실패만 보낸다. 정보 없이 보내는 대체 식은 없다 (09 M89)
        # 우리 쪽 끊김은 보내되 짧은 계획 정지(PLANNED_STOP)는 장애가 아니라 뺀다(14 T-030)
        self.assertIn('upbit_ingest_last_gap_info{side="LOCAL", reason!="PLANNED_STOP"}', gap)
        self.assertIn('{gap_s=~"([3-9][0-9]|[1-9][0-9][0-9]+)[.][0-9]"}', gap)
        self.assertIn('{failed!~"0|-"}', gap)
        self.assertNotIn("or on(type) (increase(", gap)
        self.assertEqual(
            gap.count("group_left(at, gap_s"), gap.count('{side="LOCAL", reason!="PLANNED_STOP"}')
        )
        # 같은 순간 노트북(PC 밖)도 끊겼는지 붙인다 (09 M54)
        self.assertIn("group_left(outside)", gap)
        self.assertIn("upbit_watch_gap_events_total", gap)
        lag = rules["ingest-lag"]
        self.assertIn('upbit_ingest_lag_ms{quantile="p99"} > 3000', lag)
        # 진짜 지연 = 5분 창 중앙값 300ms 초과 (순간 튐은 울리지 않음, 09 지연 판단 기준)
        self.assertIn('quantile_over_time(0.5, upbit_ingest_lag_ms{quantile="p99"}[5m]) > 300', lag)
        for u in ("ingest-silence", "ingest-reconnect", "ingest-lag"):
            # 작업 표시나 끊김 기록이 없어도 경보가 사라지지 않게 원래 식을 "or"로 남긴다
            self.assertIn(work, rules[u], u)
            self.assertIn(" or on(type) ", rules[u], u)


@unittest.skipIf(ex is None, "confluent-kafka 없음")
class MarketGapTest(unittest.TestCase):
    """24시간 넘는 정지 동안 바뀐 마켓: 저장해 둔 마지막 목록과 비교.

    2026-12-14 재가동 때 KRW-MANTRA가 빠진 것을 못 잡았다.
    """

    H = 3_600_000

    def test_market_gone_during_stop_is_found(self):
        saved = {"KRW-BTC": [0, 10, False, "비트코인"], "KRW-MANTRA": [0, 10, False, "만트라"]}
        cur = {"KRW-BTC": [100, 200, False, "비트코인"]}
        self.assertEqual(
            ex.gap_changes(saved, cur, 300),
            [("KRW-MANTRA", "removed", "목록에서 빠짐(이유 모름)", 300, "만트라")],
        )

    def test_warning_then_gone_is_delisted_and_new_is_listed(self):
        saved = {"KRW-BTC": [0, 10, False, "비트코인"], "KRW-X": [0, 10, True, "엑스"]}
        cur = {"KRW-BTC": [100, 200, False, "비트코인"], "KRW-NEW": [100, 200, False, "새"]}
        got = {m: k for m, k, *_ in ex.gap_changes(saved, cur, 300)}
        self.assertEqual(got, {"KRW-X": "delisted", "KRW-NEW": "listed"})

    def test_same_list_or_missing_side_gives_nothing(self):
        same = {"KRW-BTC": [0, 10, False, "비트코인"]}
        self.assertEqual(ex.gap_changes(same, same, 300), [])
        self.assertEqual(ex.gap_changes({}, same, 300), [])
        self.assertEqual(ex.gap_changes(same, {}, 300), [])

    def test_present_keeps_only_last_list(self):
        seen = {"KRW-BTC": [0, 30 * self.H, False, ""], "KRW-OLD": [0, 1 * self.H, False, ""]}
        self.assertEqual(list(ex.present(seen)), ["KRW-BTC"])

    def test_broken_items_are_dropped_not_raised(self):
        # 12-15 후속 검토: 항목 모양이 깨지면 첫 수집이 예외로 죽었다
        import json
        import tempfile

        with tempfile.TemporaryDirectory() as d:
            path = f"{d}/markets.json"
            with open(path, "w") as f:
                json.dump(
                    {
                        "saved_ms": 1,
                        "markets": {},
                        "events": [
                            ["X", "removed", "-", "bad", "-"],
                            ["Y", "removed", "-", 5, "y"],
                        ],
                        "first": [["X", "removed"], ["Y", "removed", 7], 3],
                    },
                    f,
                )
            st = ex.load_market_state(path)
            self.assertEqual([e[0] for e in st["events"]], ["Y"])
            self.assertEqual(st["first"], [["Y", "removed", 7]])
            with open(path, "w") as f:
                json.dump({"saved_ms": 1, "markets": {}, "first": "깨짐"}, f)
            self.assertNotIn("first", ex.load_market_state(path))

    def test_seed_kept_until_market_list_is_read(self):
        # 첫 수집에서 목록이 비면 seed를 내리지 않는다
        # (내리면 다음 수집에 지난 24시간 변화가 새로 감)
        e = ex.Exporter()
        e.mk = {}
        e.mk_gap = []
        with (
            mock.patch.object(e, "ends", return_value=(None, {(ex.MARKET_TOPIC, 0): (0, 0)})),
            mock.patch.object(e, "consumer"),
        ):
            e.mk_next = 0
            e.markets(ex.Out())
        self.assertTrue(e.mk_seed)

    def test_state_roundtrip_and_broken_file(self):
        import tempfile

        with tempfile.TemporaryDirectory() as d:
            path = f"{d}/markets.json"
            self.assertIsNone(ex.load_market_state(path))
            ex.save_market_state(path, 5, {"KRW-BTC": [0, 5, False, "비트코인"]}, [])
            st = ex.load_market_state(path)
            self.assertEqual((st["saved_ms"], list(st["markets"])), (5, ["KRW-BTC"]))
            ex.save_market_state(path, 6, {}, [], {("KRW-X", "removed"): 7})
            self.assertEqual(ex.load_market_state(path)["first"], [["KRW-X", "removed", 7]])
            with open(path, "w") as f:
                f.write("{깨짐")
            self.assertIsNone(ex.load_market_state(path))

    def test_gap_events_become_labels(self):
        labels = ex.market_change_labels(
            {}, 0, 0, [("KRW-MANTRA", "removed", "목록에서 빠짐(이유 모름)", 0, "만트라")]
        )
        self.assertEqual(
            (labels[0]["market"], labels[0]["kind"], labels[0]["korean"]),
            ("KRW-MANTRA", "removed", "만트라"),
        )

    def test_exporter_compares_once_with_saved_list_before_window(self):
        import tempfile
        from unittest import mock

        with tempfile.TemporaryDirectory() as d:
            path = f"{d}/markets.json"
            saved = {
                "KRW-BTC": [0, 1000, False, "비트코인"],
                "KRW-MANTRA": [0, 1000, False, "만트라"],
            }
            ex.save_market_state(path, 1000, saved, [])
            e = ex.Exporter()
            e.mk_since = 100 * self.H
            e.mk = {"KRW-BTC": [101 * self.H, 102 * self.H, False, "비트코인"]}
            with mock.patch.object(ex, "MARKET_STATE", path):
                e.market_state(102 * self.H)
                self.assertEqual([g[0] for g in e.mk_gap], ["KRW-MANTRA"])
                e.mk["KRW-MANTRA"] = [102 * self.H, 102 * self.H, False, "만트라"]
                e.market_state(103 * self.H)  # 두 번째부터는 다시 비교하지 않음
                self.assertEqual([g[0] for g in e.mk_gap], ["KRW-MANTRA"])
            st = ex.load_market_state(path)
            self.assertEqual(st["saved_ms"], 103 * self.H)
            self.assertEqual([x[0] for x in st["events"]], ["KRW-MANTRA"])


class OpsTest(unittest.TestCase):
    """PC 운영 장치(frag-guard·메모리 기록) 파일이 낡거나 오류면 지표로(13 C-076, 14 T-040)."""

    def run_ops(self, files):
        import os
        import tempfile
        import time
        from unittest import mock

        with tempfile.TemporaryDirectory() as d:
            frag, mem = f"{d}/frag.json", f"{d}/win_mem.txt"
            for path, (text, age) in zip((frag, mem), files):
                if text is None:
                    continue
                with open(path, "w") as f:
                    f.write(text)
                os.utime(path, (time.time() - age, time.time() - age))
            out = ex.Out()
            with (
                mock.patch.object(ex, "FRAG_FILE", frag),
                mock.patch.object(ex, "WIN_MEM_FILE", mem),
            ):
                ex.Exporter().ops(out)
        return "\n".join(out.lines)

    def test_fresh_ok(self):
        text = self.run_ops([('{"ts": 1, "after": 40, "action": "ok"}', 5), ("x", 2)])
        self.assertIn('upbit_ops_file_age_seconds{file="frag"} 5', text)
        self.assertIn('upbit_frag_guard_error{file="frag"} 0', text)
        self.assertIn("upbit_frag_free_blocks 40", text)

    def test_error_and_missing_file(self):
        text = self.run_ops([('{"ts": 1, "error": "Permission denied"}', 1), (None, 0)])
        self.assertIn('upbit_frag_guard_error{file="frag"} 1', text)
        self.assertIn(f'upbit_ops_file_age_seconds{{file="win_mem"}} {ex.OPS_MISSING_S}', text)

    def test_win_mem_age_from_content(self):
        # 12-15 후속 검토: 파일만 새로 쓰고 내용이 깨지면 메모리 감시가 못 읽는데 정상으로 보였다
        import tempfile
        import time

        with tempfile.TemporaryDirectory() as d:
            p = f"{d}/w.txt"
            now = time.time()
            with open(p, "w") as f:
                f.write(f"{now - 7} 88")
            self.assertAlmostEqual(ex.file_age("win_mem", p, now), 7, delta=0.01)
            for bad in ("깨짐", f"{now} 0", f"{now} 101", ""):
                with open(p, "w") as f:
                    f.write(bad)
                self.assertEqual(ex.file_age("win_mem", p, now), ex.OPS_MISSING_S, bad)

    def test_win_mem_future_time_is_missing(self):
        # mem_guard는 5초 넘게 미래인 시각을 버리는데 exporter는 0초(정상)로 봐 경보가 안 났다
        import tempfile
        import time

        with tempfile.TemporaryDirectory() as d:
            p = f"{d}/w.txt"
            now = time.time()
            for t, want in ((now + 10, ex.OPS_MISSING_S), (now + 3, 0.0)):
                with open(p, "w") as f:
                    f.write(f"{t} 88")
                self.assertEqual(ex.file_age("win_mem", p, now), want, t - now)

    def test_broken_frag_is_error(self):
        self.assertIn(
            'upbit_frag_guard_error{file="frag"} 1', self.run_ops([("{깨짐", 1), ("x", 1)])
        )

    def test_rule_watches_ops_files(self):
        rules = (
            Path(__file__).resolve().parents[2]
            / "docker/monitor/grafana/provisioning/alerting/rules.yml"
        ).read_text(encoding="utf-8")
        self.assertIn("uid: ops-guard", rules)
        for expr in ('upbit_ops_file_age_seconds{file=\\"frag\\"}', "upbit_frag_guard_error"):
            self.assertIn(expr, rules)


class MarketChangeTest(unittest.TestCase):
    """업비트 마켓 목록이 바뀐 것을 알림용 지표로(BLUR 폐지·CPOOL→CLEAR 이름 변경 실측 모양)."""

    H = 3_600_000
    SINCE = 0
    NOW = 30 * H

    def kinds(self, seen):
        return {m: (k, t) for m, k, t, _ in ex.market_changes(seen, self.SINCE, self.NOW)}

    def test_removed_after_warning_is_delisted(self):
        seen = {
            "KRW-BTC": [0, self.NOW, False, "비트코인"],
            "KRW-BLUR": [0, 20 * self.H, True, "블러"],
        }
        self.assertEqual(self.kinds(seen), {"KRW-BLUR": ("delisted", "상장폐지(유의 종목이었음)")})

    def test_same_korean_name_appearing_is_rename(self):
        seen = {
            "KRW-BTC": [0, self.NOW, False, "비트코인"],
            "KRW-CPOOL": [0, 20 * self.H, False, "클리어풀"],
            "KRW-CLEAR": [21 * self.H, self.NOW, False, "클리어풀"],
        }
        self.assertEqual(self.kinds(seen), {"KRW-CPOOL": ("renamed", "이름 변경 → KRW-CLEAR")})

    def test_alert_shows_only_changes_in_last_hour(self):
        # 경보는 처음 한 번 Discord로 가면 충분하다.
        # 지난 변화가 새 변화와 한 통에 다시 섞이지 않게 1시간만 띄운다
        seen = {
            "KRW-BTC": [0, self.NOW, False, "비트코인"],
            "KRW-OLD": [25 * self.H, self.NOW, False, "옛"],
            "KRW-NEW": [self.NOW - 600_000, self.NOW, False, "새"],
        }
        labels = ex.market_change_labels(seen, 0, self.NOW)
        self.assertEqual([x["market"] for x in labels], ["KRW-NEW"])
        old = ex.market_change_labels(
            seen, 0, self.NOW, [("KRW-GAP", "listed", "새로 상장", self.NOW - 2 * self.H, "갭")]
        )
        self.assertNotIn("KRW-GAP", [x["market"] for x in old])

    def test_rename_time_is_when_new_code_appeared(self):
        # CPOOL 마지막 04:58, CLEAR 처음 06:22(84분 뒤).
        # 알아챈 때 이미 1시간 지난 일로 보이면 안 된다
        seen = {
            "KRW-BTC": [0, self.NOW, False, "비트코인"],
            "KRW-CPOOL": [0, self.NOW - 84 * 60_000, False, "클리어풀"],
            "KRW-CLEAR": [self.NOW - 60_000, self.NOW, False, "클리어풀"],
        }
        labels = ex.market_change_labels(seen, 0, self.NOW)
        self.assertEqual([(x["market"], x["kind"]) for x in labels], [("KRW-CPOOL", "renamed")])

    def test_change_seen_late_still_alerts_for_an_hour(self):
        # 12-15 검토: 수집이 2시간 멈췄다 돌아오면 빠진 마켓의 사건 시각(마지막 본 때)이 이미
        # 2시간 전이라 사건 시각으로 재면 한 번도 안 간다. 처음 알아챈 때부터 1시간 띄운다
        seen = {
            "KRW-BTC": [0, self.NOW, False, "비트코인"],
            "KRW-X": [0, self.NOW - 2 * self.H, False, "엑스"],
        }
        self.assertEqual(ex.market_change_labels(seen, 0, self.NOW), [])  # 예전 방식
        first = {}
        got = ex.market_change_labels(seen, 0, self.NOW, (), first)
        self.assertEqual([x["market"] for x in got], ["KRW-X"])
        self.assertEqual(first, {("KRW-X", "removed"): self.NOW})
        later = ex.market_change_labels(seen, 0, self.NOW + self.H - 1, (), first)
        self.assertEqual([x["market"] for x in later], ["KRW-X"])
        gone = ex.market_change_labels(seen, 0, self.NOW + self.H, (), first)
        self.assertEqual(gone, [])

    def test_seed_uses_event_time_so_restart_does_not_realert(self):
        # 저장된 first가 없는 첫 실행: 지난 24시간 변화가 모두 새로 가지 않게 사건 시각으로 둔다
        seen = {
            "KRW-BTC": [0, self.NOW, False, "비트코인"],
            "KRW-X": [0, self.NOW - 2 * self.H, False, "엑스"],
        }
        first = {}
        self.assertEqual(ex.market_change_labels(seen, 0, self.NOW, (), first, seed=True), [])
        self.assertEqual(first, {("KRW-X", "removed"): self.NOW - 2 * self.H})

    def test_first_drops_changes_out_of_window(self):
        first = {("KRW-OLD", "removed"): 1}
        ex.market_change_labels(
            {"KRW-BTC": [0, self.NOW, False, "비트코인"]}, 0, self.NOW, (), first
        )
        self.assertEqual(first, {})

    def test_other_change_of_same_market_is_not_hidden(self):
        # 같은 마켓의 옛 변화가 있어도 멈춘 동안 찾은 다른 종류의 변화는 따로 간다
        seen = {
            "KRW-BTC": [0, self.NOW, False, "비트코인"],
            "KRW-NEW": [25 * self.H, self.NOW, False, "새"],
        }
        extra = [("KRW-NEW", "removed", "목록에서 빠짐(이유 모름)", self.NOW, "새")]
        got = ex.market_change_labels(seen, 0, self.NOW, extra, {})
        self.assertIn(("KRW-NEW", "removed"), [(x["market"], x["kind"]) for x in got])

    def test_listed_then_removed_is_not_rename_to_itself(self):
        # 24시간 안에 상장했다 빠진 마켓은 gone·new 둘 다 — 자기와 짝지어 '이름 변경'이 됐다
        seen = {
            "KRW-BTC": [0, self.NOW, False, "비트코인"],
            "KRW-X": [25 * self.H, self.NOW - 20 * 60_000, False, "엑스"],
        }
        kinds = {(m, k) for m, k, *_ in ex.market_changes(seen, self.SINCE, self.NOW)}
        self.assertEqual(kinds, {("KRW-X", "removed"), ("KRW-X", "listed")})

    def test_removed_without_warning_is_unknown(self):
        seen = {
            "KRW-BTC": [0, self.NOW, False, "비트코인"],
            "KRW-X": [0, 20 * self.H, False, "엑스"],
        }
        self.assertEqual(self.kinds(seen)["KRW-X"][0], "removed")

    def test_new_market_after_window_start_is_listed(self):
        seen = {
            "KRW-BTC": [0, self.NOW, False, "비트코인"],
            "KRW-NEW": [25 * self.H, self.NOW, False, "새"],
        }
        self.assertEqual(self.kinds(seen), {"KRW-NEW": ("listed", "새로 상장")})

    def test_markets_seen_from_window_start_are_not_new(self):
        # exporter가 막 켜져 24시간 전부터 읽은 마켓은 '새로 상장'이 아니다
        seen = {"KRW-BTC": [60_000, self.NOW, False, "비트코인"]}
        self.assertEqual(self.kinds(seen), {})

    def test_first_list_after_long_stop_is_baseline(self):
        # 2026-12-14: 3일 넘게 멈췄다 켜자 창 안에 그 전 목록이 없어
        # 305개가 모두 '새로 상장'으로 울림(14 T-038)
        seen = {
            "KRW-BTC": [28 * self.H, self.NOW, False, "비트코인"],
            "KRW-ETH": [28 * self.H, self.NOW, False, "이더리움"],
        }
        self.assertEqual(self.kinds(seen), {})

    def test_market_listed_after_restart_baseline_is_still_listed(self):
        seen = {
            "KRW-BTC": [28 * self.H, self.NOW, False, "비트코인"],
            "KRW-NEW": [29 * self.H, self.NOW, False, "새"],
        }
        self.assertEqual(self.kinds(seen), {"KRW-NEW": ("listed", "새로 상장")})

    def test_one_or_two_missed_polls_are_not_removed(self):
        seen = {
            "KRW-BTC": [0, self.NOW, False, "비트코인"],
            "KRW-ETH": [0, self.NOW - 600_000, True, "이더"],
        }
        self.assertEqual(self.kinds(seen), {})

    def test_changes_older_than_a_day_are_not_reported(self):
        seen = {"KRW-BTC": [0, self.NOW, False, "비트코인"], "KRW-OLD": [0, 2 * self.H, True, "옛"]}
        self.assertEqual(self.kinds(seen), {})

    def test_change_labels_go_into_metric_line(self):
        # 라벨 이름이 Out.add의 인자(name)와 겹치면 지표 전체가 못 나간다(12-10 배포 때 실제로 남)
        seen = {
            "KRW-BTC": [0, self.NOW, False, "비트코인"],
            # 경보는 최근 1시간 변화만 내보내므로 30분 전에 빠진 것으로 둔다
            "KRW-BLUR": [0, self.NOW - 30 * 60_000, True, "블러"],
        }
        out = ex.Out()
        for labels in ex.market_change_labels(seen, self.SINCE, self.NOW):
            out.add("upbit_market_change_info", 1, **labels)
        line = [x for x in out.lines if not x.startswith("#")][0]
        self.assertIn('market="KRW-BLUR"', line)
        self.assertIn('korean="블러"', line)

    def test_empty_is_nothing(self):
        self.assertEqual(ex.market_changes({}, 0, self.NOW), [])


class MarketAlertRuleTest(unittest.TestCase):
    """마켓 목록 바뀜·대사 건너뜀 경보가 규칙에 있고 해결 메시지 없는 이벤트로 간다."""

    def test_rules_and_event_route(self):
        alerting = ROOT / "docker/monitor/grafana/provisioning/alerting"
        rules = (alerting / "rules.yml").read_text(encoding="utf-8")
        notify = (alerting / "notify.yml").read_text(encoding="utf-8")
        for title, expr in (
            ("마켓 목록 바뀜", "upbit_market_change_info"),
            ("공식 캔들 대사 건너뜀 확인", "upbit_recon_skipped_warn"),
        ):
            self.assertIn(f'title: "{title}"', rules)
            self.assertIn(expr, rules)
            self.assertIn(title, notify)

    def test_market_change_is_one_message_without_resolve(self):
        """마켓이 여러 개 바뀌어도 한 통(12-14 재가동 때 305통 따로 옴, 14 T-038)."""
        notify = (ROOT / "docker/monitor/grafana/provisioning/alerting/notify.yml").read_text(
            encoding="utf-8"
        )
        routes = [ln for ln in notify.splitlines() if ln.strip().startswith("- {receiver:")]
        market = [i for i, ln in enumerate(routes) if '"마켓 목록 바뀜"' in ln]
        self.assertEqual(len(market), 1)
        line = routes[market[0]]
        self.assertIn("receiver: general-event", line)  # 해결 메시지 없음
        self.assertIn("group_by: [alertname]}", line.replace(", repeat_interval: 24h", ""))
        # 처음 맞는 경로가 쓰이므로 다른 이벤트 경로보다 앞에 있고, 그 경로에는 없어야 한다
        others = [ln for ln in routes if "=~" in ln and "general-event" in ln]
        self.assertTrue(others and all("마켓 목록 바뀜" not in ln for ln in others))
        self.assertLess(market[0], routes.index(others[0]))


if __name__ == "__main__":
    unittest.main()
