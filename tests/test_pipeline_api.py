"""顶层引擎、HTTP RPC 服务与 CLI 端到端集成测试。"""

from __future__ import annotations

import argparse
import json
import threading
import unittest
from http import HTTPStatus
from urllib.request import urlopen

from winchrope_rec.cli import handle_bench, handle_demo, handle_fault_replay
from winchrope_rec.http_api import WinchRpcDispatcher, make_winch_http_server
from winchrope_rec.pipeline import WinchRopeEngine


class TestWinchRopePipelineAndApi(unittest.TestCase):
    def test_rpc_dispatch_healthz_routes_and_idempotent_score_batch(self) -> None:
        eng = WinchRopeEngine(dsn=":memory:")
        self.addCleanup(eng.dispose)
        disp = WinchRpcDispatcher(eng)

        c_h, health = disp.dispatch("GET", "/healthz")
        self.assertEqual(c_h, int(HTTPStatus.OK))
        self.assertTrue(health["healthy"])

        c_r, routes = disp.dispatch("GET", "/routes")
        self.assertEqual(c_r, int(HTTPStatus.OK))
        self.assertGreaterEqual(len(routes["routes"]), 5)

        sample = eng.read_sample_dispatch()
        raw = json.dumps(sample).encode("utf-8")
        c1, out1 = disp.dispatch("POST", "/rpc/winch/score-batch", raw)
        self.assertEqual(c1, int(HTTPStatus.OK))
        self.assertFalse(out1["replayed_token"])

        c2, out2 = disp.dispatch("POST", "/rpc/winch/score-batch", raw)
        self.assertEqual(c2, int(HTTPStatus.OK))
        self.assertTrue(out2["replayed_token"])
        self.assertEqual(out1["ckpt_tag"], out2["ckpt_tag"])

    def test_rpc_dispatch_verify_conflict_and_retract_voyage(self) -> None:
        eng = WinchRopeEngine(dsn=":memory:")
        self.addCleanup(eng.dispose)
        disp = WinchRpcDispatcher(eng)
        sample = eng.read_sample_dispatch()

        cv, ver = disp.dispatch("POST", "/rpc/winch/verify", json.dumps(sample).encode("utf-8"))
        self.assertEqual(cv, int(HTTPStatus.OK))
        self.assertTrue(ver["equivalent"])

        disp.dispatch("POST", "/rpc/winch/score-batch", json.dumps(sample).encode("utf-8"))
        stale = dict(sample)
        stale["dispatch_id"] = "disp-stale-lock"
        stale["expected_lock_gen"] = 0
        cc, err = disp.dispatch("POST", "/rpc/winch/score-batch", json.dumps(stale).encode("utf-8"))
        self.assertEqual(cc, int(HTTPStatus.CONFLICT))
        self.assertEqual(err["kind"], "EPOCH_LOCK_CONFLICT")

        cr, ret = disp.dispatch(
            "POST",
            "/rpc/winch/retract-voyage",
            json.dumps({"voyage_id": "VOY-PAC-01", "epoch_version": 1}).encode("utf-8"),
        )
        self.assertEqual(cr, int(HTTPStatus.OK))
        self.assertTrue(ret["retracted"])

    def test_rpc_dispatch_checkpoints_and_not_found(self) -> None:
        eng = WinchRopeEngine(dsn=":memory:")
        self.addCleanup(eng.dispose)
        disp = WinchRpcDispatcher(eng)

        c_cp, cp = disp.dispatch("GET", "/rpc/winch/checkpoints?epoch_version=1")
        self.assertEqual(c_cp, int(HTTPStatus.OK))
        self.assertEqual(cp["epoch_version"], 1)

        c_nf, _ = disp.dispatch("GET", "/rpc/winch/unknown")
        self.assertEqual(c_nf, int(HTTPStatus.NOT_FOUND))

    def test_cli_demo_and_fault_replay_pass(self) -> None:
        demo = handle_demo(argparse.Namespace(ledger_db=":memory:"))
        self.assertTrue(demo["five_mode_parity"]["equivalent"])
        self.assertTrue(demo["five_mode_parity"]["ranking_identical"])

        fault = handle_fault_replay(argparse.Namespace(ledger_db=":memory:"))
        self.assertTrue(fault["parity"]["equivalent"])
        self.assertTrue(fault["fault_recovery"]["lock_rejected"])
        self.assertTrue(fault["fault_recovery"]["pending_buffer_empty"])
        self.assertTrue(fault["fault_recovery"]["voyage_retracted"])

    def test_cli_bench_reports_throughput(self) -> None:
        res = handle_bench(argparse.Namespace(items=40, batches=3))
        self.assertEqual(res["stats"]["total_offers"], 120)
        self.assertGreater(res["stats"]["offers_per_sec"], 0.0)

    def test_ephemeral_rpc_http_server_smoke(self) -> None:
        eng = WinchRopeEngine(dsn=":memory:")
        srv = make_winch_http_server(eng, listen_host="127.0.0.1", listen_port=0)
        port = srv.server_address[1]
        bg = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        bg.start()
        try:
            with urlopen(f"http://127.0.0.1:{port}/healthz", timeout=2) as resp:
                self.assertEqual(resp.status, 200)
                data = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(data["healthy"])
        finally:
            srv.shutdown()
            srv.server_close()
            bg.join(timeout=2)
            eng.dispose()


if __name__ == "__main__":
    unittest.main()
