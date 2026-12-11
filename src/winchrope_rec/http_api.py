"""远洋绞车缆绳配型排序纯标准库 HTTP 诊断服务。"""

from __future__ import annotations

import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from winchrope_rec.pipeline import WinchRopeEngine
from winchrope_rec.rope_accum.contracts import EpochBoundaryViolation
from winchrope_rec.vessel_ledger.contracts import EpochLockError

WINCH_ROUTES = (
    {"verb": "GET", "uri": "/healthz", "purpose": "健康探针与航次评分账本就绪状态"},
    {"verb": "GET", "uri": "/routes", "purpose": "返回已注册的诊断 RPC 路由清单"},
    {"verb": "GET", "uri": "/rpc/winch/checkpoints", "purpose": "查看激活评分版本、最新检查点与涌浪暂扣状态"},
    {"verb": "POST", "uri": "/rpc/winch/score-batch", "purpose": "执行多航次缆绳微批排序、涌浪裁决与检查点落盘"},
    {"verb": "POST", "uri": "/rpc/winch/retract-voyage", "purpose": "登记迟到恶劣海况航次撤回并失效旧检查点"},
    {"verb": "POST", "uri": "/rpc/winch/verify", "purpose": "运行五态批不变与重排等价对拍校验"},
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

            return int(HTTPStatus.NOT_FOUND), {"error": f"unregistered route: {verb} {uri}"}
        except EpochLockError as exc:
            return int(HTTPStatus.CONFLICT), {"error": str(exc), "kind": "EPOCH_LOCK_CONFLICT"}
        except (ValueError, KeyError, EpochBoundaryViolation) as exc:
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
