"""ingest/producer.py의 순수 함수 테스트. 네트워크·Kafka를 쓰지 않는다."""

import argparse
import asyncio
import json
import sys
import tempfile
import time
import unittest
import unittest.mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ingest"))

import producer as pr  # noqa: E402

DAY = 86_400_000
# 2026-11-25 03:04:05 UTC
T = 1795575845000


class EnvelopeTest(unittest.TestCase):
    def test_payload_kept_byte_for_byte(self):
        raw = b'{"code":"KRW-BTC","sequential_id":17954866689740000,"trade_volume":6.681e-05}'
        out = pr.envelope("upbit_ws", "trade", "KRW-BTC", "producer-a", "c1", 123, raw)
        self.assertTrue(out.endswith(b',"payload":' + raw + b"}"))
        d = json.loads(out)
        self.assertEqual(d["payload"]["sequential_id"], 17954866689740000)
        self.assertEqual(
            {k: d[k] for k in ("source", "msg_type", "market", "producer_id", "connection_id")},
            {
                "source": "upbit_ws",
                "msg_type": "trade",
                "market": "KRW-BTC",
                "producer_id": "producer-a",
                "connection_id": "c1",
            },
        )
        self.assertEqual(d["received_at_ms"], 123)


class ClassifyFaultTest(unittest.TestCase):
    def c(self, reason, ext=True, up=True, pong=None, others=0):
        return pr.classify_fault(reason, ext, up, pong, others)

    def test_local_reasons(self):
        for r in ("PROCESS_RESTART", "PLANNED_STOP", "ERROR", "FORCED"):
            self.assertEqual(self.c(r), "LOCAL", r)

    def test_external_down_is_local(self):
        self.assertEqual(self.c("SILENCE", ext=False, up=False), "LOCAL")
        self.assertEqual(self.c("SERVER_CLOSE", ext=False), "LOCAL")

    def test_upbit_side(self):
        self.assertEqual(self.c("SERVER_CLOSE"), "UPBIT")
        self.assertEqual(self.c("SILENCE", pong=True), "UPBIT")
        self.assertEqual(self.c("CONN_LOST", up=False), "UPBIT")
        self.assertEqual(self.c("SILENCE", pong=False, others=2), "UPBIT")

    def test_unknown(self):
        self.assertEqual(self.c("SILENCE", pong=False), "UNKNOWN")
        self.assertEqual(self.c("CONN_LOST", ext=None, up=None), "UNKNOWN")


class TicksTest(unittest.TestCase):
    def day(self, ms):
        return pr.dt.datetime.fromtimestamp(ms / 1000, pr.dt.timezone.utc).date()

    def test_params_today(self):
        p = pr.ticks_params("KRW-BTC", self.day(T), "03:04:05", self.day(T), None)
        self.assertEqual(p, {"market": "KRW-BTC", "count": 500, "to": "03:04:05"})

    def test_params_days_ago_and_cursor(self):
        p = pr.ticks_params("KRW-BTC", self.day(T - DAY), None, self.day(T), 42)
        self.assertEqual(p, {"market": "KRW-BTC", "count": 500, "days_ago": 1, "cursor": 42})

    def test_params_count_from_last_trade_date(self):
        """오늘 아직 체결이 없는 마켓: 어제가 days_ago 0이다(2026-12-05 EURC·USDG, T-022)."""
        p = pr.ticks_params("KRW-EURC", self.day(T - DAY), None, self.day(T - DAY), None)
        self.assertNotIn("days_ago", p)
        p = pr.ticks_params("KRW-EURC", self.day(T - 2 * DAY), None, self.day(T - DAY), None)
        self.assertEqual(p["days_ago"], 1)

    def test_days_same_day(self):
        self.assertEqual(pr.utc_days(T, T + 16_000), [(self.day(T), "03:04:24")])

    def test_days_cross_utc_midnight(self):
        """한국 오전 9시(UTC 자정)를 걸친 공백은 전날도 물어야 한다."""
        mid = T - T % DAY
        got = pr.utc_days(mid - 8_000, mid + 8_000)
        self.assertEqual(got, [(self.day(mid), "00:00:11"), (self.day(mid - DAY), None)])

    def test_days_three_days(self):
        got = pr.utc_days(T - 2 * DAY, T)
        self.assertEqual([d for d, _ in got], [self.day(T - n * DAY) for n in range(3)])
        self.assertEqual([to for _, to in got][1:], [None, None])

    def test_days_margin_reaches_previous_day(self):
        mid = T - T % DAY
        self.assertEqual(len(pr.utc_days(mid + 500, mid + 9_000)), 2)

    def test_days_end_rounds_past_midnight(self):
        mid = T - T % DAY
        self.assertEqual(pr.utc_days(mid - 9_000, mid - 2_500), [(self.day(mid - 1), None)])

    def test_parse_rows_keeps_volume_text(self):
        # 14 T-024: float를 거치면 바뀌는 19자리 수량이 원문 그대로 남아야 한다
        body = b'[{"timestamp":1,"trade_volume":1139344262.29508196}, {"timestamp":2,"x":1}]'
        rows = pr.parse_rows(body)
        self.assertEqual(rows[0].raw, b'{"timestamp":1,"trade_volume":1139344262.29508196}')
        self.assertEqual(rows[1]["timestamp"], 2)
        old = json.dumps(json.loads(body)[0], separators=(",", ":")).encode()
        self.assertNotEqual(old, rows[0].raw)  # 고치기 전 경로는 값이 바뀜
        self.assertEqual(pr.row_bytes(rows[0]), rows[0].raw)
        self.assertEqual(pr.parse_rows(b" [ ] "), [])

    def test_parse_rows_rejects_broken_body(self):
        for bad in (b'{"a":1}', b"[1]", b"[{}", b"[{},]", b"[{} {}]", b"[,{}]", b"[{}] x"):
            with self.assertRaises(ValueError, msg=bad):
                pr.parse_rows(bad)

    def test_in_window_uses_margin(self):
        rows = [{"timestamp": t} for t in (997, 1000, 1500, 2000, 2003)] + [{"x": 1}]
        got = pr.in_window(rows, 1000, 2000, margin_ms=2)
        self.assertEqual([r["timestamp"] for r in got], [1000, 1500, 2000])

    def test_need_more(self):
        full = [{"timestamp": 5000 + i} for i in range(500)]
        self.assertTrue(pr.need_more(full, 1000, margin_ms=0))
        self.assertFalse(pr.need_more(full, 6000, margin_ms=0))
        self.assertFalse(pr.need_more(full[:10], 1000, margin_ms=0))


class GapRecordTest(unittest.TestCase):
    def test_trade_recoverable_and_fault(self):
        r = pr.gap_record("p", "c", "trade", 1000, 31000, "SERVER_CLOSE", probe_external_ok=True)
        self.assertEqual(r["gap_ms"], 30000)
        self.assertTrue(r["recoverable"])
        self.assertEqual(r["fault_side"], "UPBIT")

    def test_restart_cause_kept(self):
        r = pr.gap_record("p", None, "trade", 0, 1, "PROCESS_RESTART", restart_cause="HANG")
        self.assertEqual(r["restart_cause"], "HANG")
        self.assertIsNone(pr.gap_record("p", "c", "trade", 0, 1, "SILENCE")["restart_cause"])

    def test_orderbook_not_recoverable(self):
        r = pr.gap_record("p", "c", "orderbook", 0, 1, "PROCESS_RESTART")
        self.assertFalse(r["recoverable"])
        self.assertEqual(r["fault_side"], "LOCAL")


class IntervalTrackerTest(unittest.TestCase):
    def test_window_max_and_reset(self):
        it = pr.IntervalTracker(window_ms=1000)
        self.assertIsNone(it.add("trade", 0))
        it.add("trade", 300)
        it.reset("trade")  # 재연결: 그 사이 간격은 세지 않음
        it.add("trade", 900)
        done = it.add("trade", 1100)
        self.assertEqual(done, (0, "trade", 3, 300))


class SpoolTest(unittest.TestCase):
    def test_append_and_take(self):
        with tempfile.TemporaryDirectory() as d:
            s = pr.Spool(Path(d))
            s.append("t", b"KRW-BTC", b'{"a":"\xea\xb0\x80"}')
            s.append("t", None, b"{}")
            files = s.take()
            self.assertEqual(len(files), 1)
            rows = [json.loads(x) for x in files[0].read_text(encoding="utf-8").splitlines()]
            self.assertEqual(rows[0], {"topic": "t", "key": "KRW-BTC", "value": '{"a":"가"}'})
            self.assertIsNone(rows[1]["key"])
            self.assertEqual(list(Path(d).glob("*.jsonl")), [])
            self.assertEqual(s.take(), files)  # 못 보낸 .sending은 다음에 다시 가져감


class FakeSink:
    def __init__(self):
        self.out = []
        self.raw = []
        self.settled = 0

    def send(self, topic, key, value):
        self.out.append((topic, json.loads(value)))
        self.raw.append((topic, value))

    def settle(self):
        self.settled += 1

    def gaps(self):
        return [v for t, v in self.out if t == pr.GAP_TOPIC]


class GapSurvivesRestartTest(unittest.TestCase):
    """보충이 끝나기 전에 꺼져도 공백 기록이 남아야 한다."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.log, pr.log = pr.log, lambda *a: None
        self.addCleanup(setattr, pr, "log", self.log)

    def make(self):
        a = argparse.Namespace(
            data_dir=self.tmp.name, producer_id="p", drop_at=None, mute_at=None, silence_sec=10
        )
        c = pr.Collector(a, FakeSink(), ["KRW-BTC"])
        c._latest_date = lambda code: pr.dt.datetime.fromtimestamp(
            T / 1000, pr.dt.timezone.utc
        ).date()
        return c

    def state(self, **kw):
        (Path(self.tmp.name) / "p-state.json").write_text(json.dumps(kw), encoding="utf-8")

    @staticmethod
    def rows(*a):
        return [{"market": "KRW-BTC", "timestamp": T, "sequential_id": 1}]

    def recover(self, c, t):
        """체결을 다시 받은 순간. 보충은 시작만 하고 돌지 않은 채로 둔다."""
        c._spawn = lambda coro: coro.close()
        c.last_ms["trade"] = t
        c.on_recovered("trade", t)

    def test_unfinished_backfill_is_resumed(self):
        async def go():
            self.state(last_ms={"trade": T - 1000}, planned=False)
            c = self.make()
            self.recover(c, T + 1000)
            c.save_state()
            self.assertEqual(c.sink.gaps(), [])  # 여기서 강제 종료

            n = self.make()
            self.assertEqual(n.pending["trade"]["start"], T + 1000)
            self.assertEqual(len(n.backfilling), 1)
            n._ticks = self.rows
            n.resume_backfills()
            await asyncio.gather(*n.tasks)
            g = n.sink.gaps()
            self.assertEqual(len(g), 1)
            self.assertEqual((g[0]["gap_start_ms"], g[0]["gap_end_ms"]), (T - 1000, T + 1000))
            self.assertEqual((g[0]["reason"], g[0]["backfilled_trades"]), ("PROCESS_RESTART", 1))
            self.assertEqual(n.sink.settled, 1)
            self.assertEqual(self.make().backfilling, [])  # 끝나면 상태에서도 빠짐

        asyncio.run(go())

    def test_backfill_covers_delayed_trades(self):
        """끊기기 직전 데이터가 늦게 오다 끊기면, 받은 시각보다 앞선 체결도 빠져 있다 (09 M21)."""

        async def go():
            c = self.make()
            times = (T - 59_000, T - 3_000, T + 1_000, T - 63_000)
            c._ticks = lambda *a: [
                {"market": "KRW-BTC", "timestamp": t, "sequential_id": i}
                for i, t in enumerate(times)
            ]
            rec = pr.gap_record("p", None, "trade", T, T + 5_000, "SERVER_CLOSE")
            c.backfilling.append(rec)
            await c.backfill(rec)
            got = [v["payload"]["timestamp"] for t, v in c.sink.out if t == pr.TOPICS["trade"]]
            self.assertEqual(got, [T - 59_000, T - 3_000, T + 1_000])
            self.assertEqual(c.sink.gaps()[0]["gap_start_ms"], T)  # 기록은 그대로

        asyncio.run(go())

    def test_backfill_sends_rest_text_unchanged(self):
        async def go():
            c = self.make()
            body = (
                f'[{{"market":"KRW-BTT","timestamp":{T},"sequential_id":7,'
                '"trade_volume":1139344262.29508196}]'
            ).encode()
            c._ticks = lambda *a: pr.parse_rows(body)
            rec = pr.gap_record("p", None, "trade", T, T + 5_000, "SERVER_CLOSE")
            c.backfilling.append(rec)
            await c.backfill(rec)
            sent = [v for t, v in c.sink.raw if t == pr.TOPICS["trade"]]
            self.assertEqual(len(sent), 1)
            self.assertIn(b'"payload":' + body[1:-1] + b"}", sent[0])

        asyncio.run(go())

    def test_backfill_asks_days_from_last_trade_date(self):
        """오늘 체결이 없는 마켓은 어제를 days_ago 없이, 오늘은 묻지 않는다(T-022)."""

        async def go():
            c = self.make()
            today = pr.dt.datetime.fromtimestamp(T / 1000, pr.dt.timezone.utc).date()
            yday = today - pr.dt.timedelta(days=1)
            c._latest_date = lambda code: yday
            asked = []

            def ticks(code, day, to, latest, cursor):
                asked.append(pr.ticks_params(code, day, to, latest, cursor))
                return [{"timestamp": T - DAY, "sequential_id": 1, "trade_date_utc": str(day)}]

            c._ticks = ticks
            rec = pr.gap_record("p", None, "trade", T - 2 * DAY, T, "PLANNED_STOP")
            c.backfilling.append(rec)
            await c.backfill(rec)
            self.assertEqual([p.get("days_ago") for p in asked], [None, 1])
            self.assertEqual(c.sink.gaps()[0]["backfill_failed_markets"], 0)

        asyncio.run(go())

    def test_backfill_marks_shifted_day_as_failed(self):
        async def go():
            c = self.make()
            c._ticks = lambda *a: [
                {"timestamp": T, "sequential_id": 1, "trade_date_utc": "2000-01-01"}
            ]
            rec = pr.gap_record("p", None, "trade", T, T + 5_000, "SERVER_CLOSE")
            c.backfilling.append(rec)
            await c.backfill(rec)
            g = c.sink.gaps()[0]
            self.assertEqual((g["backfilled_trades"], g["backfill_failed_markets"]), (0, 1))

        asyncio.run(go())

    def test_backfill_latest_date_failure_counts_market(self):
        async def go():
            c = self.make()
            c._latest_date = lambda code: None
            rec = pr.gap_record("p", None, "trade", T, T + 5_000, "SERVER_CLOSE")
            c.backfilling.append(rec)
            await c.backfill(rec)
            self.assertEqual(c.sink.gaps()[0]["backfill_failed_markets"], 1)

        asyncio.run(go())

    def test_planned_stop_keeps_unfinished_backfill(self):
        async def go():
            self.state(last_ms={"trade": T - 1000}, planned=False)
            c = self.make()
            c._ticks = lambda *a: [][1]  # 부르면 예외: 보충이 끝나지 못한 상황
            c.last_ms["trade"] = T + 1000
            c.on_recovered("trade", T + 1000)
            await c.finish_tasks(timeout=5)
            c.save_state(planned=True)
            n = self.make()
            self.assertEqual(len(n.backfilling), 1)
            self.assertEqual(n.pending["trade"]["reason"], "PLANNED_STOP")

        asyncio.run(go())

    def test_slow_backfill_does_not_block_stop(self):
        async def go():
            c = self.make()

            async def slow():
                await asyncio.sleep(60)

            c._spawn(slow())
            await asyncio.wait_for(c.finish_tasks(timeout=0.05), timeout=5)
            self.assertFalse(c.tasks)

        asyncio.run(go())

    def test_gap_start_kept_until_first_message(self):
        """다시 켜진 뒤 아무것도 못 받고 또 꺼져도 처음 공백 시작을 잃지 않는다."""

        async def go():
            self.state(last_ms={"trade": T, "ticker": T + 5}, planned=False)
            c = self.make()
            c.last_ms["ticker"] = T + 9000
            c.on_recovered("ticker", T + 9000)
            c.save_state()
            n = self.make()
            self.assertEqual(n.pending["trade"]["start"], T)
            self.assertEqual(n.pending["ticker"]["start"], T + 9000)

        asyncio.run(go())

    def test_old_state_file_still_read(self):
        async def go():
            self.state(last_ms={"trade": T}, planned=True, cause=None)
            c = self.make()
            self.assertEqual(c.backfilling, [])
            self.assertEqual(c.pending["trade"]["reason"], "PLANNED_STOP")

        asyncio.run(go())


class SpoolKeepsUnsentFilesTest(unittest.TestCase):
    """버퍼 재전송 중 멈춘 뒤 같은 시간대에 새 버퍼가 생겨도 옛 파일을 덮어쓰지 않는다(14 T-015)."""

    def test_old_sending_file_survives_new_spool_same_hour(self):
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as d:
            s = pr.Spool(Path(d))
            s.append("t", b"k", b'{"a":1}')
            first = s.take()  # 재전송 시작 → .sending, 여기서 멈췄다고 본다
            s.append("t", b"k", b'{"a":2}')  # 재시작 뒤 같은 시간대에 새 버퍼
            second = s.take()
            files = sorted(Path(d).glob("*.sending"))
            self.assertEqual(len(files), 2)  # 둘 다 살아 있다
            lines = sorted(x.read_text() for x in files)
            self.assertIn('"value": "{\\"a\\":1}"', lines[0] + lines[1])
            self.assertIn('"value": "{\\"a\\":2}"', lines[0] + lines[1])
            self.assertTrue(set(first) <= set(second))  # 남은 옛 파일도 다시 가져간다
            s.append("t", b"k", b'{"a":3}')  # 또 멈췄다 다시 켜짐(같은 시간대 세 번째)
            s.take()
            self.assertEqual(len(list(Path(d).glob("*.sending"))), 3)


class ReplayKeepsFileUntilAckedTest(unittest.TestCase):
    def test_file_kept_when_flush_leaves_messages(self):
        import tempfile
        from pathlib import Path
        from unittest import mock

        with tempfile.TemporaryDirectory() as d:
            sink = pr.Sink.__new__(pr.Sink)
            sink.spool = pr.Spool(Path(d))
            sink.spool.append("t", b"k", b'{"a":1}')
            sink.p = mock.Mock()
            sink.p.flush.return_value = 1  # 1건 아직 미확인
            sink.send = mock.Mock()
            sink.last_ok = time.monotonic()
            sink.stop = mock.Mock()
            sink.stop.wait.side_effect = [False, True]
            sink._replay()
            self.assertEqual(len(list(Path(d).glob("*.sending"))), 1)  # 지우지 않음
            sink.p.flush.return_value = 0
            sink.stop.wait.side_effect = [False, True]
            sink._replay()
            self.assertEqual(len(list(Path(d).glob("*.sending"))), 0)  # 다 받은 뒤 지움


class TopicPrefixTest(unittest.TestCase):
    """시험용 두 번째 수집기: 앞붙이기는 보낼 때만, 버퍼에는 원래 이름(두 번 붙지 않게)."""

    def _sink(self, d, prefix):
        from unittest import mock

        sink = pr.Sink.__new__(pr.Sink)
        sink.prefix = prefix
        sink.spool = pr.Spool(Path(d))
        sink.p = mock.Mock()
        sink.fatal = False
        sink.failed = 0
        return sink

    def test_send_adds_prefix_once(self):
        with tempfile.TemporaryDirectory() as d:
            sink = self._sink(d, "test-b.")
            sink.send("upbit.trade.raw", "KRW-BTC", b"{}")
            self.assertEqual(sink.p.produce.call_args[0][0], "test-b.upbit.trade.raw")

    def test_default_is_operational_topic(self):
        with tempfile.TemporaryDirectory() as d:
            sink = pr.Sink.__new__(pr.Sink)  # 운영: 앞붙이기 없음(클래스 기본값)
            from unittest import mock

            sink.spool, sink.p, sink.fatal, sink.failed = pr.Spool(Path(d)), mock.Mock(), False, 0
            sink.send("upbit.trade.raw", None, b"{}")
            self.assertEqual(sink.p.produce.call_args[0][0], "upbit.trade.raw")

    def test_failed_delivery_spools_original_name(self):
        from unittest import mock

        with tempfile.TemporaryDirectory() as d:
            sink = self._sink(d, "test-b.")
            msg = mock.Mock()
            msg.topic.return_value, msg.key.return_value, msg.value.return_value = (
                "test-b.upbit.ticker.raw",
                b"k",
                b'{"a":1}',
            )
            sink._cb("err", msg)
            rows = [json.loads(x) for f in Path(d).glob("*") for x in f.read_text().splitlines()]
            self.assertEqual([r["topic"] for r in rows], ["upbit.ticker.raw"])

    def test_bad_prefix_rejected(self):
        for bad in ["Test.", "test-b", "a..", "../x.", "test b."]:
            with self.subTest(bad=bad), self.assertRaises(SystemExit):
                with unittest.mock.patch.object(pr, "http_get", side_effect=AssertionError):
                    pr.main(["--topic-prefix", bad])


class PongReasonTest(unittest.TestCase):
    """ping 확인이 예외로 비면 이유를 로그에 남긴다 (14 T-006)."""

    def test_exception_reason_is_logged(self):
        class Closed:
            async def ping(self):
                raise RuntimeError("connection closed 1006")

        seen = []
        old = pr.log
        pr.log = lambda *a: seen.append(" ".join(map(str, a)))
        try:
            got = asyncio.run(pr.Collector._pong(None, Closed()))
        finally:
            pr.log = old
        self.assertIsNone(got)
        self.assertTrue(any("RuntimeError" in x and "1006" in x for x in seen), seen)

    def test_timeout_is_false_not_none(self):
        class Slow:
            async def ping(self):
                return asyncio.get_running_loop().create_future()  # 응답 없음

        old = pr.asyncio.wait_for

        async def fast(w, timeout):
            raise asyncio.TimeoutError

        pr.asyncio.wait_for = fast
        try:
            self.assertIs(asyncio.run(pr.Collector._pong(None, Slow())), False)
        finally:
            pr.asyncio.wait_for = old


class PongTest(unittest.TestCase):
    def test_server_close_during_silence_is_raised(self):
        """침묵 중 ping 때 서버가 이미 1001로 닫았으면 예외를 올려 SERVER_CLOSE로(14 T-025)."""
        from websockets.exceptions import ConnectionClosed, ConnectionClosedOK
        from websockets.frames import Close

        class Ws:
            async def ping(self):
                c = Close(1001, "going away")
                raise ConnectionClosedOK(c, c, True)  # 받은 뒤 보냄(운영 로그와 같음)

        with self.assertRaises(ConnectionClosed) as cm:
            asyncio.run(pr.Collector._pong(None, Ws()))
        self.assertIsNotNone(cm.exception.rcvd)  # 호출한 곳이 rcvd로 SERVER_CLOSE를 고름

    def test_no_pong_in_time_is_false(self):
        class Ws:
            async def ping(self):
                return asyncio.get_running_loop().create_future()  # 응답이 오지 않음

        async def run():
            orig = asyncio.wait_for

            async def fast(aw, timeout):
                return await orig(aw, 0.01)

            asyncio.wait_for = fast
            try:
                return await pr.Collector._pong(None, Ws())
            finally:
                asyncio.wait_for = orig

        self.assertIs(asyncio.run(run()), False)


if __name__ == "__main__":
    unittest.main()
