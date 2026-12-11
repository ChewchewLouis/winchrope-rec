"""远洋抓斗绞车缆绳配型排序 CLI：支持 demo、bench、fault-replay 与 serve。"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Sequence

from winchrope_rec.fleet_quote.bench import FleetConcurrencyBench, generate_fleet_workload
from winchrope_rec.fleet_quote.contracts import QuoteRoundNotFound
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


def handle_fleet_bench(args: argparse.Namespace) -> dict[str, object]:
    report = FleetConcurrencyBench().run(
        ships=int(getattr(args, "ships", 8)),
        segments_per_ship=int(getattr(args, "segments", 4)),
        offers_per_segment=int(getattr(args, "per_segment", 32)),
        slice_size=int(getattr(args, "slice_size", 8)),
        timing_repeats=int(getattr(args, "repeats", 2)),
    )
    data = report.to_dict()
    if bool(getattr(args, "enforce", False)) and not report.within_two_x:
        print(json.dumps({"task": "fleet-bench", **data}, ensure_ascii=False, indent=2))
        raise SystemExit(1)
    return {"task": "fleet-bench", **data}


def handle_fleet_demo(args: argparse.Namespace) -> dict[str, object]:
    """端到端叙事：多船并发分段提报 -> 单船齐套先发预览（含缘由）-> 中断 -> 重启续跑 -> 齐套整批终榜等价。"""
    rid = "FLEET-DEMO-2026-001"
    workload = generate_fleet_workload(
        ships=4, segments_per_ship=3, offers_per_segment=8, seed=4242, surge_extremes=False
    )
    ship_ids = [f"SHIP-{i:02d}" for i in range(4)]

    owns_tmp = args.ledger_db in (":memory:", "")
    tmp_dir: tempfile.TemporaryDirectory[str] | None = None
    db_path = args.ledger_db
    if owns_tmp:
        tmp_dir = tempfile.TemporaryDirectory(prefix="winch-fleet-demo-")
        db_path = str(Path(tmp_dir.name) / "fleet_demo.sqlite3")

    timeline: list[dict[str, object]] = []
    eng_a = WinchRopeEngine(dsn=db_path)
    try:
        hub_a = eng_a.fleet
        hub_a.create_round(
            round_id=rid,
            epoch_version=1,
            expected_ships=ship_ids,
            policy={"early_provisional": True, "slice_size": 4},
        )

        # SHIP-00 的三段先到齐：系统决定立即发该船预览榜，避免等待全船队耽误备船。
        for job in workload.ship_jobs(0):
            hub_a.submit_segment(
                rid, job.ship_id, job.segment_id, job.offers,
                segment_seq=job.segment_seq, total_segments=job.total_segments,
                ship_complete=job.ship_complete, include_board=False,
            )
        early = hub_a.publish_due(rid)
        timeline.append({
            "phase": "ship0_complete_early_publish",
            "decision": early["decision"]["decision"],
            "reason_code": early["decision"]["reason_code"],
            "reason": early["decision"]["reason"],
            "flip_risk": early["decision"]["flip_risk"],
            "published_ships": list(early["boards"]),
        })

        # SHIP-01/02 全部分段并发到达；SHIP-03 只到前两段即“链路中断”。
        import threading

        errors: list[str] = []

        def burst(ship_index: int, *, complete_all: bool) -> None:
            try:
                jobs = workload.ship_jobs(ship_index)
                for job in jobs:
                    if not complete_all and job.segment_seq >= 2:
                        break  # 模拟第三段中断未达
                    hub_a.submit_segment(
                        rid, job.ship_id, job.segment_id, job.offers,
                        segment_seq=job.segment_seq, total_segments=job.total_segments,
                        ship_complete=job.ship_complete if complete_all else False,
                        include_board=False,
                    )
            except Exception as exc:  # noqa: BLE001
                errors.append(f"SHIP-{ship_index:02d}: {type(exc).__name__}: {exc}")

        threads = [
            threading.Thread(target=burst, args=(1,), kwargs={"complete_all": True}),
            threading.Thread(target=burst, args=(2,), kwargs={"complete_all": True}),
            threading.Thread(target=burst, args=(3,), kwargs={"complete_all": False}),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        if errors:
            raise RuntimeError("concurrent burst failed: " + "; ".join(errors))

        mid_decision = hub_a.evaluate_publication(rid)
        mid_pub = hub_a.publish_due(rid)
        timeline.append({
            "phase": "concurrent_burst_partial_fleet",
            "accounts": hub_a.get_round_dict(rid)["accounts"],
            "decision": mid_decision.decision,
            "reason_code": mid_decision.reason_code,
            "reason": mid_decision.reason,
            "flip_risk": mid_decision.flip_risk,
            "published_ships": list(mid_pub["boards"]),
        })
    finally:
        eng_a.dispose()

    # ---- 模拟进程重启：用同一 SQLite 文件重新打开引擎与编排层，接续已收报价 ----
    eng_b = WinchRopeEngine(dsn=db_path)
    try:
        hub_b = eng_b.fleet
        resume = hub_b.resume_round(rid)
        timeline.append({
            "phase": "restart_resume",
            "recovered_segments": resume.recovered_segments,
            "recovered_offers": resume.recovered_offers,
            "accounts": [a.to_dict() for a in resume.accounts.values()],
            "board_ships": sorted(resume.boards),
        })

        missing = [j for j in workload.ship_jobs(3) if j.segment_seq >= 2]
        for job in missing:
            hub_b.submit_segment(
                rid, job.ship_id, job.segment_id, job.offers,
                segment_seq=job.segment_seq, total_segments=job.total_segments,
                ship_complete=True, include_board=False,
            )

        final_decision = hub_b.evaluate_publication(rid)
        final_pub = hub_b.publish_due(rid)
        timeline.append({
            "phase": "all_ships_complete_final",
            "decision": final_decision.decision,
            "reason_code": final_decision.reason_code,
            "reason": final_decision.reason,
        })

        eq = hub_b.compare_with_serial_batch(rid)
        settlement = final_pub["settlement"]
        ship_summary = {
            sid: {
                "rows": len(board["rows"]),
                "top_rope_sku": board["top_rope_sku"],
                "ranking_signature": board["ranking_signature"],
            }
            for sid, board in settlement["ship_boards"].items()
        }
        bench = FleetConcurrencyBench().run(
            ships=8, segments_per_ship=4, offers_per_segment=24, slice_size=8, timing_repeats=2
        )
        bench_dict = bench.to_dict()
        return {
            "task": "fleet-demo",
            "db_path": db_path,
            "round_id": rid,
            "timeline": timeline,
            "final": {
                "decision": final_pub["decision"]["decision"],
                "fleet_signature": settlement["fleet_board"]["ranking_signature"],
                "fleet_rows": len(settlement["fleet_board"]["rows"]),
                "ship_boards": ship_summary,
                "equivalence": eq.to_dict(),
            },
            "perf_gate": {
                "total_offers": bench.total_offers,
                "ratios": bench_dict["ratios"],
                "gates": bench_dict["gates"],
            },
        }
    finally:
        eng_b.dispose()
        if tmp_dir is not None:
            tmp_dir.cleanup()


def handle_fleet_resume(args: argparse.Namespace) -> dict[str, object]:
    eng = WinchRopeEngine(dsn=args.ledger_db)
    try:
        report = eng.fleet.resume_round(args.round_id, auto_settle=args.auto_settle)
        return {"task": "fleet-resume", **report.to_dict()}
    except QuoteRoundNotFound as exc:
        return {"task": "fleet-resume", "error": str(exc), "round_id": args.round_id}
    finally:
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

    p_fbench = sub.add_parser("fleet-bench", help="多船并发报价压测：耗时/峰值内存相对串行整批的 2x 闸门")
    p_fbench.add_argument("--ships", type=int, default=8)
    p_fbench.add_argument("--segments", type=int, default=4, help="每船分段数")
    p_fbench.add_argument("--per-segment", type=int, default=32, help="每分段报价条数")
    p_fbench.add_argument("--slice-size", type=int, default=8)
    p_fbench.add_argument("--repeats", type=int, default=2, help="墙钟计时取最优的重复次数")
    p_fbench.add_argument("--enforce", action="store_true", help="未通过 2x 闸门时以非零码退出")
    p_fbench.set_defaults(handler=handle_fleet_bench)

    p_fdemo = sub.add_parser("fleet-demo", help="多船并发分段提报、早发预览、中断重启续跑与整批等价全流程演示")
    p_fdemo.set_defaults(handler=handle_fleet_demo)

    p_fresume = sub.add_parser("fleet-resume", help="从账本文件重启后接续指定报价轮次")
    p_fresume.add_argument("--round-id", required=True)
    p_fresume.add_argument("--auto-settle", action="store_true", help="齐套时自动执行整批终榜结算")
    p_fresume.set_defaults(handler=handle_fleet_resume)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    ns = create_cli_parser().parse_args(argv)
    result = ns.handler(ns)
    if result is not None:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
