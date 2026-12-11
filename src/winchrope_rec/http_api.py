"""远洋绞车缆绳配型排序纯标准库 HTTP 诊断服务。"""

from __future__ import annotations

import json
import sqlite3
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from winchrope_rec.pipeline import WinchRopeEngine
from winchrope_rec.fleet_quote.contracts import (
    QuoteRoundClosed,
    QuoteRoundNotFound,
    QuoteSegmentConflict,
)
from winchrope_rec.fleet_quote.bench import FleetConcurrencyBench
from winchrope_rec.rope_accum.contracts import EpochBoundaryViolation
from winchrope_rec.vessel_ledger.contracts import EpochLockError

WINCH_ROUTES = (
    {"verb": "GET", "uri": "/healthz", "purpose": "健康探针与航次评分账本就绪状态"},
    {"verb": "GET", "uri": "/routes", "purpose": "返回已注册的诊断 RPC 路由清单"},
    {"verb": "GET", "uri": "/rpc/winch/checkpoints", "purpose": "查看激活评分版本、最新检查点与涌浪暂扣状态"},
    {"verb": "POST", "uri": "/rpc/winch/score-batch", "purpose": "执行多航次缆绳微批排序、涌浪裁决与检查点落盘"},
    {"verb": "POST", "uri": "/rpc/winch/retract-voyage", "purpose": "登记迟到恶劣海况航次撤回并失效旧检查点"},
    {"verb": "POST", "uri": "/rpc/winch/verify", "purpose": "运行五态批不变与重排等价对拍校验"},
    {"verb": "POST", "uri": "/rpc/winch/quote-round", "purpose": "创建多船并发报价轮次（可带预期船清单与发布策略）"},
    {"verb": "POST", "uri": "/rpc/winch/quote-segment", "purpose": "单船分段报价幂等落账并返回该船当前榜"},
    {"verb": "GET", "uri": "/rpc/winch/quote-round", "purpose": "查看报价轮次、各船账与最近发布记录"},
    {"verb": "GET", "uri": "/rpc/winch/ship-board", "purpose": "获取单船配型榜（终榜投影/预览/实时试算）与发布裁决缘由"},
    {"verb": "POST", "uri": "/rpc/winch/quote-seal", "purpose": "封存报价轮次，拒绝后续分段并可触发整批终榜"},
    {"verb": "POST", "uri": "/rpc/winch/quote-publish", "purpose": "由发布时机策略裁决并执行：终榜整批结算或单船预览发布"},
    {"verb": "POST", "uri": "/rpc/winch/quote-settle", "purpose": "沿用 score_dispatch 对全量报价做一次整批结算并投影各船终榜"},
    {"verb": "POST", "uri": "/rpc/winch/quote-resume", "purpose": "重启后从持久化分段接续船账、榜单与（可选）自动结算"},
    {"verb": "POST", "uri": "/rpc/winch/quote-verify", "purpose": "轮次结果与同负载串行整批的排序/权重一致性对账"},
    {"verb": "POST", "uri": "/rpc/winch/fleet-bench", "purpose": "多船并发压测 vs 串行整批的耗时/峰值内存 2x 闸门报告"},
)


class WinchRpcDispatcher:
    """无第三方依赖 HTTP 请求路由器，支持进程内直接 dispatch 与网络服务共享逻辑。"""

    def __init__(self, engine: WinchRopeEngine) -> None:
        self.engine = engine

    def dispatch(
        self,
        method: str,
        raw_url: str,
        body_bytes: bytes = b"",
    ) -> tuple[int, dict[str, Any]]:
        parsed = urlparse(raw_url)
        uri = parsed.path.rstrip("/") or "/"
        params = parse_qs(parsed.query)
        verb = method.upper()

        try:
            if verb == "GET" and uri == "/healthz":
                meta = self.engine.checkpoint_summary()
                return int(HTTPStatus.OK), {
                    "healthy": True,
                    "engine": "winchrope-rec",
                    "epoch_version": meta["epoch_version"],
                }

            if verb == "GET" and uri == "/routes":
                return int(HTTPStatus.OK), {"routes": list(WINCH_ROUTES)}

            if verb == "GET" and uri == "/rpc/winch/checkpoints":
                ev = int(params["epoch_version"][0]) if "epoch_version" in params else None
                return int(HTTPStatus.OK), self.engine.checkpoint_summary(epoch_version=ev)

            if verb == "POST" and uri == "/rpc/winch/score-batch":
                body = self._load_json_obj(body_bytes)
                disp_id = str(body.get("dispatch_id", "")).strip()
                offers = body.get("offers")
                if not disp_id or not isinstance(offers, list):
                    return int(HTTPStatus.BAD_REQUEST), {"error": "dispatch_id and offers list are required"}
                ev = int(body["epoch_version"]) if body.get("epoch_version") is not None else None
                slc = int(body.get("slice_size", 3))
                exp_gen = (
                    int(body["expected_lock_gen"])
                    if body.get("expected_lock_gen") is not None
                    else None
                )
                reply = self.engine.score_dispatch(
                    dispatch_id=disp_id,
                    raw_offers=offers,
                    epoch_version=ev,
                    slice_size=slc,
                    expected_lock_gen=exp_gen,
                )
                return int(HTTPStatus.OK), reply

            if verb == "POST" and uri == "/rpc/winch/retract-voyage":
                body = self._load_json_obj(body_bytes)
                vid = str(body.get("voyage_id", "")).strip()
                if not vid:
                    return int(HTTPStatus.BAD_REQUEST), {"error": "voyage_id is required"}
                ev = int(body["epoch_version"]) if body.get("epoch_version") is not None else None
                memo = str(body.get("memo", "late_voyage_retraction"))
                return int(HTTPStatus.OK), self.engine.retract_voyage_shard(vid, epoch_version=ev, memo=memo)

            if verb == "POST" and uri == "/rpc/winch/verify":
                body = self._load_json_obj(body_bytes)
                offers = body.get("offers")
                if not isinstance(offers, list):
                    return int(HTTPStatus.BAD_REQUEST), {"error": "offers list is required"}
                ev = int(body["epoch_version"]) if body.get("epoch_version") is not None else None
                return int(HTTPStatus.OK), self.engine.verify_five_modes(offers, epoch_version=ev)

            # ---------------- 多船并发报价编排（fleet_quote） ----------------
            if verb == "POST" and uri == "/rpc/winch/quote-round":
                body = self._load_json_obj(body_bytes)
                rec = self.engine.fleet.create_round(
                    round_id=body.get("round_id") or None,
                    epoch_version=int(body["epoch_version"]) if body.get("epoch_version") is not None else None,
                    expected_ships=body.get("expected_ships") or None,
                    policy=body.get("policy") or None,
                )
                return int(HTTPStatus.OK), rec.to_dict()

            if verb == "POST" and uri == "/rpc/winch/quote-segment":
                body = self._load_json_obj(body_bytes)
                rid = str(body.get("round_id", "")).strip()
                sid = str(body.get("ship_id", "")).strip()
                seg_id = str(body.get("segment_id", "")).strip()
                offers = body.get("offers")
                if not rid or not sid or not seg_id or not isinstance(offers, list):
                    return int(HTTPStatus.BAD_REQUEST), {
                        "error": "round_id, ship_id, segment_id and offers list are required"
                    }
                result = self.engine.fleet.submit_segment(
                    round_id=rid,
                    ship_id=sid,
                    segment_id=seg_id,
                    offers=offers,
                    segment_seq=int(body.get("segment_seq", 0)),
                    total_segments=(
                        int(body["total_segments"]) if body.get("total_segments") is not None else None
                    ),
                    ship_complete=bool(body.get("ship_complete", False)),
                    epoch_version=(
                        int(body["epoch_version"]) if body.get("epoch_version") is not None else None
                    ),
                    include_board=bool(body.get("include_board", True)),
                )
                return int(HTTPStatus.OK), result.to_dict()

            if verb == "GET" and uri == "/rpc/winch/quote-round":
                rid = str(params.get("round_id", [""])[0]).strip()
                if not rid:
                    return int(HTTPStatus.BAD_REQUEST), {"error": "round_id query param is required"}
                return int(HTTPStatus.OK), self.engine.fleet.get_round_dict(rid)

            if verb == "GET" and uri == "/rpc/winch/ship-board":
                rid = str(params.get("round_id", [""])[0]).strip()
                sid = str(params.get("ship_id", [""])[0]).strip()
                if not rid or not sid:
                    return int(HTTPStatus.BAD_REQUEST), {"error": "round_id and ship_id query params are required"}
                board = self.engine.fleet.get_board_dict(rid, sid)
                decision = self.engine.fleet.evaluate_publication(rid).to_dict()
                return int(HTTPStatus.OK), {"board": board, "publication_decision": decision}

            if verb == "POST" and uri == "/rpc/winch/quote-seal":
                body = self._load_json_obj(body_bytes)
                rid = str(body.get("round_id", "")).strip()
                if not rid:
                    return int(HTTPStatus.BAD_REQUEST), {"error": "round_id is required"}
                rec = self.engine.fleet.seal_round(rid)
                return int(HTTPStatus.OK), rec.to_dict()

            if verb == "POST" and uri == "/rpc/winch/quote-publish":
                body = self._load_json_obj(body_bytes)
                rid = str(body.get("round_id", "")).strip()
                if not rid:
                    return int(HTTPStatus.BAD_REQUEST), {"error": "round_id is required"}
                return int(HTTPStatus.OK), self.engine.fleet.publish_due(
                    rid,
                    now=float(body["now"]) if body.get("now") is not None else None,
                    force_final=bool(body.get("force_final", False)),
                )

            if verb == "POST" and uri == "/rpc/winch/quote-settle":
                body = self._load_json_obj(body_bytes)
                rid = str(body.get("round_id", "")).strip()
                if not rid:
                    return int(HTTPStatus.BAD_REQUEST), {"error": "round_id is required"}
                settlement = self.engine.fleet.settle_round(
                    rid,
                    dispatch_id=body.get("dispatch_id") or None,
                    slice_size=int(body["slice_size"]) if body.get("slice_size") is not None else None,
                )
                return int(HTTPStatus.OK), settlement.to_dict()

            if verb == "POST" and uri == "/rpc/winch/quote-resume":
                body = self._load_json_obj(body_bytes)
                rid = str(body.get("round_id", "")).strip()
                if not rid:
                    return int(HTTPStatus.BAD_REQUEST), {"error": "round_id is required"}
                report = self.engine.fleet.resume_round(
                    rid, auto_settle=bool(body.get("auto_settle", False))
                )
                return int(HTTPStatus.OK), report.to_dict()

            if verb == "POST" and uri == "/rpc/winch/quote-verify":
                body = self._load_json_obj(body_bytes)
                rid = str(body.get("round_id", "")).strip()
                if not rid:
                    return int(HTTPStatus.BAD_REQUEST), {"error": "round_id is required"}
                rep = self.engine.fleet.compare_with_serial_batch(
                    rid,
                    policy_file=body.get("policy_file") or None,
                    slice_size=int(body["slice_size"]) if body.get("slice_size") is not None else None,
                )
                return int(HTTPStatus.OK), rep.to_dict()

            if verb == "POST" and uri == "/rpc/winch/fleet-bench":
                body = self._load_json_obj(body_bytes)
                report = FleetConcurrencyBench().run(
                    ships=int(body.get("ships", 8)),
                    segments_per_ship=int(body.get("segments_per_ship", 4)),
                    offers_per_segment=int(body.get("offers_per_segment", 32)),
                    slice_size=int(body.get("slice_size", 8)),
                    timing_repeats=int(body.get("timing_repeats", 2)),
                )
                return int(HTTPStatus.OK), report.to_dict()

            return int(HTTPStatus.NOT_FOUND), {"error": f"unregistered route: {verb} {uri}"}
        except QuoteSegmentConflict as exc:
            return int(HTTPStatus.CONFLICT), {"error": str(exc), "kind": "QUOTE_SEGMENT_CONFLICT"}
        except QuoteRoundClosed as exc:
            return int(HTTPStatus.CONFLICT), {"error": str(exc), "kind": "QUOTE_ROUND_CLOSED"}
        except QuoteRoundNotFound as exc:
            return int(HTTPStatus.NOT_FOUND), {"error": str(exc), "kind": "QUOTE_ROUND_NOT_FOUND"}
        except EpochLockError as exc:
            return int(HTTPStatus.CONFLICT), {"error": str(exc), "kind": "EPOCH_LOCK_CONFLICT"}
        except (ValueError, KeyError, EpochBoundaryViolation, sqlite3.IntegrityError) as exc:
            return int(HTTPStatus.BAD_REQUEST), {"error": str(exc), "kind": "MALFORMED_REQUEST"}

    @staticmethod
    def _load_json_obj(body_bytes: bytes) -> dict[str, Any]:
        if not body_bytes:
            return {}
        val = json.loads(body_bytes.decode("utf-8"))
        if not isinstance(val, dict):
            raise ValueError("JSON payload must be a mapping")
        return val


def make_winch_http_server(
    engine: WinchRopeEngine,
    listen_host: str = "127.0.0.1",
    listen_port: int = 8000,
) -> ThreadingHTTPServer:
    dispatcher = WinchRpcDispatcher(engine)

    class _RpcHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self._serve("GET")

        def do_POST(self) -> None:
            self._serve("POST")

        def _serve(self, verb: str) -> None:
            nbytes = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(nbytes) if nbytes > 0 else b""
            status, payload = dispatcher.dispatch(verb, self.path, raw)
            blob = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(blob)))
            self.end_headers()
            self.wfile.write(blob)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    return ThreadingHTTPServer((listen_host, listen_port), _RpcHandler)
