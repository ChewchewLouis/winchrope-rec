"""远洋抓斗绞车缆绳配型排序 CLI：支持 demo、bench、fault-replay 与 serve。"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Sequence

from winchrope_rec.http_api import make_winch_http_server
from winchrope_rec.pipeline import WinchRopeEngine
from winchrope_rec.vessel_ledger.contracts import EpochLockError


def handle_demo(args: argparse.Namespace) -> dict[str, object]:
    eng = WinchRopeEngine(dsn=args.ledger_db)
    try:
        sample = eng.read_sample_dispatch()
        scored = eng.score_dispatch(
            dispatch_id=str(sample["dispatch_id"]),
            raw_offers=list(sample["offers"]),
            epoch_version=int(sample["epoch_version"]),
            slice_size=3,
        )
        parity = eng.verify_five_modes(
            raw_offers=list(sample["offers"]),
            epoch_version=int(sample["epoch_version"]),
        )
        return {
            "task": "demo",
            "dispatch": {
                "dispatch_id": scored["dispatch_id"],
                "ckpt_tag": scored["ckpt_tag"],
                "top_3": scored["recommendations"][:3],
                "ranking_signature": scored["ranking_signature"],
                "verified": scored["verification"]["verified"],
            },
            "five_mode_parity": {
                "equivalent": parity["equivalent"],
                "ranking_identical": parity["ranking_identical"],
                "max_coef_drift": parity["max_coef_drift"],
            },
        }
    finally:
        eng.dispose()


def handle_bench(args: argparse.Namespace) -> dict[str, object]:
    eng = WinchRopeEngine(dsn=":memory:")
    try:
        stats = eng.verifier.measure_linear_benchmark(
            items_per_batch=args.items,
            batches=args.batches,
            epoch_version=1,
        )
        return {"task": "bench", "stats": stats.to_dict()}
    finally:
        eng.dispose()


def handle_fault_replay(args: argparse.Namespace) -> dict[str, object]:
    eng = WinchRopeEngine(dsn=":memory:")
    try:
        sample = eng.read_sample_dispatch()
        offers = list(sample["offers"])
        ev = int(sample["epoch_version"])

        parity = eng.verify_five_modes(offers, epoch_version=ev)
        big_offset = eng.feat.stable_series_moments(
            "breaking_load_offset", [1e9 + 0.5 * i for i in range(1, 9)]
        )
        tiny_scale = eng.feat.stable_series_moments(
            "tiny_torque", [1e-120 * i for i in range(1, 6)]
        )

        # 验证乐观锁冲突回滚无脏态 + 迟到航次撤回
        first = eng.score_dispatch("fault-disp-1", offers, epoch_version=ev, slice_size=2)
        lock_rejected = False
        try:
            eng.score_dispatch(
                "fault-disp-2",
                offers,
                epoch_version=ev,
                slice_size=2,
                expected_lock_gen=0,
            )
        except EpochLockError:
            lock_rejected = True
        pending_after = eng.accum.pending_snapshot()
        retracted = eng.retract_voyage_shard("VOY-PAC-01", epoch_version=ev, memo="late_typhoon_surge")

        return {
            "task": "fault-replay",
            "parity": {
                "equivalent": parity["equivalent"],
                "ranking_identical": parity["ranking_identical"],
                "max_coef_drift": parity["max_coef_drift"],
            },
            "extreme_moments": {
                "offset_mean": big_offset.mean,
                "offset_variance": round(big_offset.variance, 8),
                "tiny_scale_rescaled": tiny_scale.magnitude_rescaled,
            },
            "fault_recovery": {
                "first_lock_gen": first["lock_gen"],
                "lock_rejected": lock_rejected,
                "pending_buffer_empty": pending_after.pending_offers == 0,
                "voyage_retracted": retracted["retracted"],
            },
        }
    finally:
        eng.dispose()


def handle_serve(args: argparse.Namespace) -> None:
    eng = WinchRopeEngine(dsn=args.ledger_db)
    srv = make_winch_http_server(eng, listen_host=args.listen, listen_port=args.port)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
        eng.dispose()


def create_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="winchrope_rec.cli",
        description="远洋科考抓斗采样绞车缆绳配型排序诊断命令行",
    )
    parser.add_argument(
        "--ledger-db",
        default=os.environ.get("WINCHROPE_LEDGER_DB", ":memory:"),
        help="SQLite 账本文件路径（默认 :memory:）",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_demo = sub.add_parser("demo", help="执行样例航次配型排序与五态对拍")
    p_demo.set_defaults(handler=handle_demo)

    p_bench = sub.add_parser("bench", help="执行 O(N) 吞吐、P95 延迟与内存峰值评测")
    p_bench.add_argument("--items", type=int, default=100)
    p_bench.add_argument("--batches", type=int, default=6)
    p_bench.set_defaults(handler=handle_bench)

    p_fault = sub.add_parser("fault-replay", help="运行五态等价、大偏置稳定化与撤回故障重放")
    p_fault.set_defaults(handler=handle_fault_replay)

    p_serve = sub.add_parser("serve", help="启动标准库 HTTP 诊断服务")
    p_serve.add_argument("--listen", default="0.0.0.0")
    p_serve.add_argument("--port", type=int, default=8000)
    p_serve.set_defaults(handler=handle_serve)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    ns = create_cli_parser().parse_args(argv)
    result = ns.handler(ns)
    if result is not None:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
