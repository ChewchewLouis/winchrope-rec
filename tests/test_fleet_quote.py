"""多船并发报价编排（fleet_quote）端到端测试。

覆盖任务诉求：
- 多船线程并发分段提报时各自落账、各自出榜，现有评分入口不再出现锁冲突丢船；
- 分段幂等/冲突、中断后文件账本重启接续；
- 轮次终榜与同负载串行整批的排序、权重逐位一致；
- 发布时机策略给出系统裁决与中文缘由（早发预览 / 继续等待 / 齐套终榜 / 封存终榜）；
- 并发压测耗时与峰值内存相对串行整批均不超过 2 倍；
- HTTP RPC 路由与真实 ThreadingHTTPServer 并发冒烟。
"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.request
from http import HTTPStatus
from pathlib import Path

from winchrope_rec.fleet_quote.bench import FleetConcurrencyBench, generate_fleet_workload
from winchrope_rec.fleet_quote.contracts import (
    QuoteRoundClosed,
    QuoteSegmentConflict,
)
from winchrope_rec.http_api import WinchRpcDispatcher, make_winch_http_server
from winchrope_rec.pipeline import WinchRopeEngine


def _nominal_workload(ships: int = 6, segments: int = 2, per_segment: int = 8, seed: int = 77):
    return generate_fleet_workload(
        ships=ships,
        segments_per_ship=segments,
        offers_per_segment=per_segment,
        seed=seed,
        surge_extremes=False,
    )


class TestFleetQuoteHub(unittest.TestCase):
    def setUp(self) -> None:
        self.eng = WinchRopeEngine(dsn=":memory:")
        self.hub = self.eng.fleet

    def tearDown(self) -> None:
        self.eng.dispose()

    def test_concurrent_ships_each_lands_account_and_board(self) -> None:
        wl = _nominal_workload(ships=6, segments=2, per_segment=8)
        ships = [f"SHIP-{i:02d}" for i in range(6)]
        self.hub.create_round(
            round_id="R-CONC", epoch_version=1, expected_ships=ships, policy={"slice_size": 4}
        )
        errors: list[BaseException] = []

        def worker(idx: int) -> None:
            try:
                for job in wl.ship_jobs(idx):
                    self.hub.submit_segment(
                        "R-CONC", job.ship_id, job.segment_id, job.offers,
                        segment_seq=job.segment_seq, total_segments=job.total_segments,
                        ship_complete=job.ship_complete, include_board=False,
                    )
                    # 每段到达后都能取到该船当前榜（各自出榜，互不串扰）。
                    board = self.hub.build_ship_board("R-CONC", job.ship_id)
                    self.assertGreaterEqual(len(board.rows), 0)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])

        accounts = self.hub.list_accounts("R-CONC")
        self.assertEqual(set(accounts), set(ships))
        for sid, acc in accounts.items():
            self.assertEqual(acc.segment_count, 2, sid)
            self.assertEqual(acc.offer_count, 16, sid)
            self.assertTrue(acc.complete, sid)

        boards = self.hub.build_all_ship_boards("R-CONC")
        self.assertEqual(set(boards), set(ships))
        for sid, board in boards.items():
            self.assertGreater(len(board.rows), 0, f"{sid} 没有出榜")
            # 船榜行序必须满足全局同一确定性排序键。
            scores = [r["rounded_score"] for r in board.rows]
            self.assertEqual(scores, sorted(scores, reverse=True))

        settlement = self.hub.settle_round("R-CONC", slice_size=4)
        self.assertEqual(len(settlement.ship_boards), 6)
        for sid, board in settlement.ship_boards.items():
            self.assertGreater(len(board.rows), 0, f"终榜缺船 {sid}")
        eq = self.hub.compare_with_serial_batch("R-CONC", slice_size=4)
        self.assertTrue(eq.equivalent, eq.to_dict())
        self.assertTrue(eq.ranking_identical)
        self.assertEqual(eq.weight_max_drift, 0.0)
        self.assertEqual(eq.score_max_drift, 0.0)

    def test_segment_idempotent_replay_and_checksum_conflict(self) -> None:
        self.hub.create_round(round_id="R-IDEM", epoch_version=1)
        offers = _nominal_workload(ships=1, segments=1, per_segment=4).jobs[0].offers
        first = self.hub.submit_segment(
            "R-IDEM", "SHIP-00", "SEG-0", offers,
            segment_seq=0, total_segments=1, ship_complete=True, include_board=False,
        )
        self.assertFalse(first.duplicate)
        self.assertEqual(first.account.segment_count, 1)

        replay = self.hub.submit_segment(
            "R-IDEM", "SHIP-00", "SEG-0", offers,
            segment_seq=0, total_segments=1, ship_complete=True, include_board=False,
        )
        self.assertTrue(replay.duplicate)
        self.assertEqual(replay.segment["checksum"], first.segment["checksum"])
        self.assertEqual(self.hub.list_accounts("R-IDEM")["SHIP-00"].segment_count, 1)

        changed = [dict(o, match_label=0.11) for o in offers]
        with self.assertRaises(QuoteSegmentConflict):
            self.hub.submit_segment(
                "R-IDEM", "SHIP-00", "SEG-0", changed,
                segment_seq=0, total_segments=1, ship_complete=True, include_board=False,
            )

    def test_existing_score_entry_survives_concurrent_ships(self) -> None:
        """回归原始故障：并发调用现有 score_dispatch 曾出现 EpochLockError 导致缺船。"""
        wl = _nominal_workload(ships=6, segments=1, per_segment=10)
        boards: dict[int, list[str]] = {}
        errors: list[BaseException] = []

        def worker(idx: int) -> None:
            try:
                offers = wl.ship_jobs(idx)[0].offers
                out = self.eng.score_dispatch(
                    dispatch_id=f"legacy-conc-{idx}", raw_offers=offers,
                    epoch_version=1, slice_size=4,
                )
                boards[idx] = [r["rope_sku"] for r in out["recommendations"]]
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(set(boards), set(range(6)))
        for idx, skus in boards.items():
            self.assertGreater(len(skus), 0, f"ship {idx} missing board")


class TestRestartResume(unittest.TestCase):
    def test_interrupted_segments_resume_after_reopen_and_match_serial(self) -> None:
        wl = _nominal_workload(ships=3, segments=3, per_segment=8)
        ships = [f"SHIP-{i:02d}" for i in range(3)]
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "fleet.sqlite3"

            eng_a = WinchRopeEngine(dsn=db)
            try:
                hub_a = eng_a.fleet
                hub_a.create_round(round_id="R-RESTART", epoch_version=1, expected_ships=ships,
                                  policy={"slice_size": 4})
                # SHIP-00/01 全部分段到齐；SHIP-02 只到前两段后“中断”。
                for idx in (0, 1):
                    for job in wl.ship_jobs(idx):
                        hub_a.submit_segment(
                            "R-RESTART", job.ship_id, job.segment_id, job.offers,
                            segment_seq=job.segment_seq, total_segments=job.total_segments,
                            ship_complete=job.ship_complete, include_board=False,
                        )
                for job in wl.ship_jobs(2)[:2]:
                    hub_a.submit_segment(
                        "R-RESTART", job.ship_id, job.segment_id, job.offers,
                        segment_seq=job.segment_seq, total_segments=job.total_segments,
                        ship_complete=False, include_board=False,
                    )
                self.assertEqual(
                    hub_a.resume_round("R-RESTART").recovered_offers, 2 * 24 + 16
                )
            finally:
                eng_a.dispose()

            # 重启：新引擎/新编排层附着同一 SQLite 文件，接续已收报价。
            eng_b = WinchRopeEngine(dsn=db)
            try:
                hub_b = eng_b.fleet
                resume = hub_b.resume_round("R-RESTART")
                self.assertEqual(resume.recovered_segments, 8)
                self.assertEqual(resume.recovered_offers, 64)
                self.assertFalse(resume.settled)
                self.assertFalse(resume.accounts["SHIP-02"].complete)

                for job in wl.ship_jobs(2)[2:]:
                    out = hub_b.submit_segment(
                        "R-RESTART", job.ship_id, job.segment_id, job.offers,
                        segment_seq=job.segment_seq, total_segments=job.total_segments,
                        ship_complete=True, include_board=False,
                    )
                    self.assertFalse(out.duplicate)

                decision = hub_b.evaluate_publication("R-RESTART")
                self.assertEqual(decision.decision, "PUBLISH_FINAL")
                pub = hub_b.publish_due("R-RESTART")
                self.assertEqual(pub["decision"]["decision"], "PUBLISH_FINAL")

                eq = hub_b.compare_with_serial_batch("R-RESTART", slice_size=4)
                self.assertTrue(eq.equivalent, eq.to_dict())
                self.assertEqual(eq.weight_max_drift, 0.0)
                # 每船终榜行数与该船报价数一致（无涌浪隔离的良性负载）。
                settlement = hub_b.settle_round("R-RESTART")
                for sid, board in settlement.ship_boards.items():
                    self.assertEqual(len(board.rows), 24, sid)

                # 再次重启：终榜从持久化舰队终榜投影恢复，且结算幂等。
                eng_b.dispose()
                eng_c = WinchRopeEngine(dsn=db)
                try:
                    hub_c = eng_c.fleet
                    resumed = hub_c.resume_round("R-RESTART")
                    self.assertTrue(resumed.settled)
                    self.assertEqual(set(resumed.boards), set(ships))
                    self.assertEqual(
                        [r["rope_sku"] for r in resumed.boards["SHIP-01"].rows],
                        [r["rope_sku"] for r in settlement.ship_boards["SHIP-01"].rows],
                    )
                    again = hub_c.settle_round("R-RESTART")
                    self.assertTrue(again.replayed)
                    self.assertEqual(
                        again.fleet_board["ranking_signature"],
                        settlement.fleet_board["ranking_signature"],
                    )
                finally:
                    eng_c.dispose()
            finally:
                eng_b.dispose()

    def test_crash_between_checkpoint_and_board_snapshot_recovers(self) -> None:
        """检查点已提交但轮次终榜未落时，重启后结算走幂等重放并用锚定权重建榜单。"""
        wl = _nominal_workload(ships=2, segments=1, per_segment=6)
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "fleet.sqlite3"
            eng = WinchRopeEngine(dsn=db)
            try:
                hub = eng.fleet
                hub.create_round(round_id="R-CRASH", epoch_version=1,
                                 expected_ships=["SHIP-00", "SHIP-01"], policy={"slice_size": 4})
                offers = wl.all_offers
                for job in wl.jobs:
                    hub.submit_segment(
                        "R-CRASH", job.ship_id, job.segment_id, job.offers,
                        segment_seq=0, total_segments=1, ship_complete=True, include_board=False,
                    )
                # 直接用轮次终榜 dispatch_id 提交整批（模拟 score 成功、后续落榜前崩溃）。
                eng.score_dispatch(
                    dispatch_id="fleet-quote:R-CRASH:final",
                    raw_offers=offers, epoch_version=1, slice_size=4, expected_lock_gen=0,
                )
                self.assertEqual(hub.get_round_record("R-CRASH").status, "OPEN")

                settlement = hub.settle_round("R-CRASH", slice_size=4)
                self.assertTrue(settlement.replayed)
                eq = hub.compare_with_serial_batch("R-CRASH", slice_size=4)
                self.assertTrue(eq.equivalent, eq.to_dict())
            finally:
                eng.dispose()

    def test_late_segment_after_final_is_rejected(self) -> None:
        eng = WinchRopeEngine(dsn=":memory:")
        self.addCleanup(eng.dispose)
        hub = eng.fleet
        wl = _nominal_workload(ships=1, segments=1, per_segment=4)
        hub.create_round(round_id="R-CLOSED", epoch_version=1, expected_ships=["SHIP-00"])
        job = wl.jobs[0]
        hub.submit_segment("R-CLOSED", job.ship_id, job.segment_id, job.offers,
                          total_segments=1, ship_complete=True, include_board=False)
        hub.settle_round("R-CLOSED")
        with self.assertRaises(QuoteRoundClosed):
            hub.submit_segment("R-CLOSED", "SHIP-00", "LATE-SEG", job.offers, include_board=False)


class TestPublicationPolicy(unittest.TestCase):
    def setUp(self) -> None:
        self.eng = WinchRopeEngine(dsn=":memory:")
        self.hub = self.eng.fleet

    def tearDown(self) -> None:
        self.eng.dispose()

    def test_no_data_holds_with_reason(self) -> None:
        self.hub.create_round(round_id="R-EMPTY")
        dec = self.hub.evaluate_publication("R-EMPTY")
        self.assertEqual(dec.decision, "NO_DATA")
        self.assertTrue(dec.reason)
        self.assertEqual(dec.scope, "NONE")

    def test_single_complete_ship_gets_early_provisional_with_rationale(self) -> None:
        wl = _nominal_workload(ships=2, segments=2, per_segment=6)
        self.hub.create_round(round_id="R-EARLY", epoch_version=1,
                             policy={"early_provisional": True})
        for job in wl.ship_jobs(0):
            self.hub.submit_segment(
                "R-EARLY", job.ship_id, job.segment_id, job.offers,
                segment_seq=job.segment_seq, total_segments=job.total_segments,
                ship_complete=job.ship_complete, include_board=False,
            )
        dec = self.hub.evaluate_publication("R-EARLY")
        self.assertEqual(dec.decision, "PUBLISH_PROVISIONAL")
        self.assertEqual(dec.scope, "SHIP")
        self.assertEqual(dec.targets, ["SHIP-00"])
        self.assertIn("预览", dec.reason)
        self.assertIn("翻榜", dec.reason)
        self.assertGreaterEqual(dec.flip_risk, 0.0)

        pub = self.hub.publish_due("R-EARLY")
        self.assertEqual(pub["decision"]["decision"], "PUBLISH_PROVISIONAL")
        self.assertIn("SHIP-00", pub["boards"])
        stored = self.hub.get_board_dict("R-EARLY", "SHIP-00")
        self.assertEqual(stored["board_kind"], "PROVISIONAL")
        self.assertTrue(stored["publication"]["decision_code"])

    def test_streaming_incomplete_ships_hold(self) -> None:
        self.hub.create_round(round_id="R-STREAM")
        offers = _nominal_workload(ships=1, segments=1, per_segment=3).jobs[0].offers
        self.hub.submit_segment(
            "R-STREAM", "SHIP-00", "SEG-0", offers,
            segment_seq=0, total_segments=3, ship_complete=False, include_board=False,
        )
        dec = self.hub.evaluate_publication("R-STREAM")
        self.assertEqual(dec.decision, "HOLD")
        self.assertEqual(dec.reason_code, "SEGMENTS_STILL_ARRIVING")
        self.assertTrue(dec.reason)

    def test_manifest_complete_publishes_final_and_seal_forces_final(self) -> None:
        wl = _nominal_workload(ships=2, segments=1, per_segment=5)
        ships = ["SHIP-00", "SHIP-01"]
        self.hub.create_round(round_id="R-MANIFEST", expected_ships=ships)
        for job in wl.jobs:
            self.hub.submit_segment(
                "R-MANIFEST", job.ship_id, job.segment_id, job.offers,
                total_segments=1, ship_complete=True, include_board=False,
            )
        dec = self.hub.evaluate_publication("R-MANIFEST")
        self.assertEqual(dec.decision, "PUBLISH_FINAL")
        pub = self.hub.publish_due("R-MANIFEST")
        self.assertEqual(pub["decision"]["decision"], "PUBLISH_FINAL")
        self.assertIsNotNone(pub["settlement"])
        self.assertEqual(len(pub["settlement"]["ship_boards"]), 2)
        self.assertGreater(len(pub["settlement"]["fleet_board"]["rows"]), 0)

        # 封存部分到齐的轮次也立即出终榜（按封存快照）。
        wl2 = _nominal_workload(ships=1, segments=2, per_segment=4)
        self.hub.create_round(round_id="R-SEAL", expected_ships=["SHIP-00", "SHIP-99"])
        for job in wl2.ship_jobs(0)[:1]:
            self.hub.submit_segment(
                "R-SEAL", job.ship_id, job.segment_id, job.offers,
                segment_seq=0, total_segments=2, ship_complete=False, include_board=False,
            )
        self.hub.seal_round("R-SEAL")
        dec_seal = self.hub.evaluate_publication("R-SEAL")
        self.assertEqual(dec_seal.decision, "PUBLISH_FINAL")
        self.assertEqual(dec_seal.reason_code, "ROUND_SEALED_SETTLE_FINAL")


class TestConcurrencyBenchGate(unittest.TestCase):
    def test_bench_ratios_within_two_x_and_equivalent(self) -> None:
        report = FleetConcurrencyBench().run(
            ships=8, segments_per_ship=4, offers_per_segment=24,
            slice_size=8, timing_repeats=3,
        )
        d = report.to_dict()
        self.assertEqual(d["workload"]["total_offers"], 768)
        self.assertTrue(d["equivalence"]["equivalent"], d["equivalence"])
        self.assertTrue(d["gates"]["within_time_2x"], d["ratios"])
        self.assertTrue(d["gates"]["within_memory_2x"], d["ratios"])
        self.assertTrue(d["gates"]["within_two_x"], d)
        self.assertLessEqual(d["ratios"]["concurrent_intake_boards_over_serial"], 2.0)
        self.assertLessEqual(d["ratios"]["peak_memory_concurrent_over_serial"], 2.0)
        # 内存比值留有合理余量，避免实现退化为每船复制整套引擎。
        self.assertLess(d["ratios"]["peak_memory_concurrent_over_serial"], 2.0)


class TestFleetHttpApi(unittest.TestCase):
    def setUp(self) -> None:
        self.eng = WinchRopeEngine(dsn=":memory:")
        self.disp = WinchRpcDispatcher(self.eng)

    def tearDown(self) -> None:
        self.eng.dispose()

    def _post(self, uri: str, payload: dict) -> tuple[int, dict]:
        return self.disp.dispatch("POST", uri, json.dumps(payload).encode("utf-8"))

    def test_routes_registered_and_fleet_rpc_flow(self) -> None:
        code, routes = self.disp.dispatch("GET", "/routes")
        self.assertEqual(code, HTTPStatus.OK)
        uris = {r["uri"] for r in routes["routes"]}
        for uri in (
            "/rpc/winch/quote-round", "/rpc/winch/quote-segment", "/rpc/winch/ship-board",
            "/rpc/winch/quote-publish", "/rpc/winch/quote-settle", "/rpc/winch/quote-resume",
            "/rpc/winch/quote-verify", "/rpc/winch/fleet-bench",
        ):
            self.assertIn(uri, uris)

        ships = ["SHIP-00", "SHIP-01"]
        code, created = self._post("/rpc/winch/quote-round",
                                   {"round_id": "HTTP-R", "epoch_version": 1, "expected_ships": ships})
        self.assertEqual(code, HTTPStatus.OK, created)

        wl = _nominal_workload(ships=2, segments=1, per_segment=6)
        for job in wl.jobs:
            code, out = self._post("/rpc/winch/quote-segment", {
                "round_id": "HTTP-R", "ship_id": job.ship_id, "segment_id": job.segment_id,
                "offers": job.offers, "total_segments": 1, "ship_complete": True,
                "include_board": True,
            })
            self.assertEqual(code, HTTPStatus.OK, out)
            self.assertGreater(len(out["board"]["rows"]), 0)

        code, rnd = self.disp.dispatch("GET", "/rpc/winch/quote-round?round_id=HTTP-R")
        self.assertEqual(code, HTTPStatus.OK)
        self.assertEqual(len(rnd["accounts"]), 2)

        code, board_resp = self.disp.dispatch(
            "GET", "/rpc/winch/ship-board?round_id=HTTP-R&ship_id=SHIP-00"
        )
        self.assertEqual(code, HTTPStatus.OK)
        self.assertEqual(board_resp["board"]["ship_id"], "SHIP-00")
        self.assertIn("decision", board_resp["publication_decision"])
        self.assertEqual(board_resp["publication_decision"]["round_id"], "HTTP-R")

        code, pub = self._post("/rpc/winch/quote-publish", {"round_id": "HTTP-R"})
        self.assertEqual(code, HTTPStatus.OK, pub)
        self.assertEqual(pub["decision"]["decision"], "PUBLISH_FINAL")

        code, ver = self._post("/rpc/winch/quote-verify", {"round_id": "HTTP-R", "slice_size": 4})
        self.assertEqual(code, HTTPStatus.OK, ver)
        self.assertTrue(ver["equivalent"], ver)

        # 重启接续路由：已结算轮次经 /quote-resume 恢复各船终榜投影。
        code, resumed = self._post("/rpc/winch/quote-resume", {"round_id": "HTTP-R"})
        self.assertEqual(code, HTTPStatus.OK, resumed)
        self.assertTrue(resumed["settled"])
        self.assertEqual(set(resumed["boards"]), set(ships))

        # 分段 checksum 冲突映射为 409（在独立开放轮次上验证，避免终榜轮次的封闭拦截）。
        code, _created2 = self._post("/rpc/winch/quote-round", {"round_id": "HTTP-IDEM", "epoch_version": 1})
        self.assertEqual(code, HTTPStatus.OK, _created2)
        job0 = wl.jobs[0]
        code, ok_seg = self._post("/rpc/winch/quote-segment", {
            "round_id": "HTTP-IDEM", "ship_id": job0.ship_id, "segment_id": "SEG-CONF",
            "offers": job0.offers, "include_board": False,
        })
        self.assertEqual(code, HTTPStatus.OK, ok_seg)
        code, conflict = self._post("/rpc/winch/quote-segment", {
            "round_id": "HTTP-IDEM", "ship_id": job0.ship_id, "segment_id": "SEG-CONF",
            "offers": [dict(job0.offers[0], match_label=0.01)], "include_board": False,
        })
        self.assertEqual(code, HTTPStatus.CONFLICT)
        self.assertEqual(conflict["kind"], "QUOTE_SEGMENT_CONFLICT")

        # 已终榜轮次接收迟到分段映射为 409 QUOTE_ROUND_CLOSED。
        code, late = self._post("/rpc/winch/quote-segment", {
            "round_id": "HTTP-R", "ship_id": job0.ship_id, "segment_id": "LATE-1",
            "offers": job0.offers, "include_board": False,
        })
        self.assertEqual(code, HTTPStatus.CONFLICT)
        self.assertEqual(late["kind"], "QUOTE_ROUND_CLOSED")

        # 未知轮次/船榜映射为 404。
        code, missing = self.disp.dispatch("GET", "/rpc/winch/ship-board?round_id=NOPE&ship_id=X")
        self.assertEqual(code, HTTPStatus.NOT_FOUND)
        self.assertEqual(missing["kind"], "QUOTE_ROUND_NOT_FOUND")

    def test_threaded_http_server_concurrent_segment_posts(self) -> None:
        srv = make_winch_http_server(self.eng, listen_host="127.0.0.1", listen_port=0)
        port = srv.server_address[1]
        bg = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        bg.start()
        wl = _nominal_workload(ships=8, segments=1, per_segment=10)
        errors: list[str] = []

        def post_job(job) -> None:
            try:
                body = json.dumps({
                    "round_id": "HTTP-CONC", "ship_id": job.ship_id, "segment_id": job.segment_id,
                    "offers": job.offers, "total_segments": 1, "ship_complete": True,
                    "include_board": False,
                }).encode("utf-8")
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/rpc/winch/quote-segment",
                    data=body, headers={"Content-Type": "application/json"}, method="POST",
                )
                with urllib.request.urlopen(req, timeout=10) as resp:
                    self.assertEqual(resp.status, 200)
                    out = json.loads(resp.read().decode("utf-8"))
                    self.assertTrue(out["account"]["complete"])
            except BaseException as exc:  # noqa: BLE001
                errors.append(repr(exc))

        threads = [threading.Thread(target=post_job, args=(job,)) for job in wl.jobs]
        try:
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=30)
            self.assertEqual(errors, [])
            with urllib.request.urlopen(
                f"http://127.0.0.1:{port}/rpc/winch/quote-round?round_id=HTTP-CONC", timeout=5
            ) as resp:
                rnd = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(len(rnd["accounts"]), 8)
        finally:
            srv.shutdown()
            srv.server_close()
            bg.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
