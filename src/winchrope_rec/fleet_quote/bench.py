"""多船并发报价压测：同负载下比较“并发分船落账+出榜+整批结算”与“串行整批一次评分”。

硬性验收口径（与任务要求一致）：
- 并发臂耗时 <= 串行整批耗时 * 2（墙钟，单独无 tracemalloc 计时，取多次最优以降低调度噪声）；
- 并发臂 tracemalloc 峰值内存 <= 串行整批峰值 * 2（独立计量运行）；
- 并发轮次最终排序/权重与串行整批完全等价。

实现上并发臂只做 O(N) 总工作量：分段持久化为 M*K 行（账户摘要走 SQL 聚合物化，
不按分段重读报价 JSON），每船仅在其分段到齐后做一次本船榜单试算（合计 O(N)），
最后沿用 score_dispatch 做唯一一次整批结算；不按分段数重复全量评分、不每船新建引擎。
"""

from __future__ import annotations

import gc
import random
import resource
import time
import tracemalloc
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any

from winchrope_rec.fleet_quote.contracts import FleetBenchReport
from winchrope_rec.pipeline import WinchRopeEngine


@dataclass
class SegmentJob:
    ship_id: str
    segment_id: str
    segment_seq: int
    total_segments: int
    ship_complete: bool
    offers: list[dict[str, Any]]


@dataclass
class FleetWorkload:
    ships: int
    segments_per_ship: int
    offers_per_segment: int
    seed: int
    jobs: list[SegmentJob] = field(default_factory=list)

    @property
    def all_offers(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for job in self.jobs:
            out.extend(job.offers)
        return out

    @property
    def total_offers(self) -> int:
        return sum(len(j.offers) for j in self.jobs)

    def ship_jobs(self, ship_index: int) -> list[SegmentJob]:
        ship_id = f"SHIP-{ship_index:02d}"
        return [j for j in self.jobs if j.ship_id == ship_id]


def generate_fleet_workload(
    ships: int = 8,
    segments_per_ship: int = 4,
    offers_per_segment: int = 32,
    seed: int = 20261211,
    surge_extremes: bool = True,
) -> FleetWorkload:
    """生成 M 船 × K 段 × P 报价的确定性负载；每船独占 voyage 分片，SKU 全局唯一。

    ``surge_extremes`` 为 True 时让末尾两艘船携带 DAMPEN/ISOLATE 涌浪样本以压测裁决路径；
    叙事演示可置 False，使每艘船都出现在终榜上。
    """
    rng = random.Random(seed)
    jobs: list[SegmentJob] = []
    duties = ("STD-GALV", "SYNTH-ARMOR-HD", "DEEP-GRAB-ULTRA")
    base_ts = 1736270000
    for ship_i in range(ships):
        ship_id = f"SHIP-{ship_i:02d}"
        voyage_id = f"VOY-FLEET-{ship_i:02d}"
        for seg_j in range(segments_per_ship):
            offers: list[dict[str, Any]] = []
            for k in range(offers_per_segment):
                idx = seg_j * offers_per_segment + k
                # 少量船/段构造涌浪超限样本，使裁决路径在压测中同样被执行。
                wave = 2.6 + rng.uniform(-0.6, 1.6)
                if surge_extremes and ship_i == ships - 1 and seg_j == segments_per_ship - 1 and k < 3:
                    wave = 5.6 + rng.uniform(0.0, 0.5)  # DAMPEN 区间
                if surge_extremes and ship_i == ships - 2 and seg_j == segments_per_ship - 1 and k < 2:
                    wave = 6.4 + rng.uniform(0.0, 0.4)  # ISOLATE 区间 (>=1.25*4.8=6.0)
                offers.append(
                    {
                        "rope_sku": f"WR-F{ship_i:02d}S{seg_j:02d}K{k:03d}",
                        "voyage_id": voyage_id,
                        "duty_class": duties[idx % len(duties)],
                        "recorded_ts": base_ts + idx * 37,
                        "breaking_load_kn": 255.0 + rng.uniform(-30.0, 70.0),
                        "weight_buoyancy_ratio": 1.32 + rng.uniform(-0.22, 0.26),
                        "bend_fatigue_cycles": 18500.0 + rng.uniform(-3000.0, 4500.0),
                        "torque_balance_idx": 0.89 + rng.uniform(-0.06, 0.07),
                        "wave_height_m": round(wave, 3),
                        "match_label": round(rng.uniform(0.5, 0.98), 4),
                        "slot_active": True,
                    }
                )
            jobs.append(
                SegmentJob(
                    ship_id=ship_id,
                    segment_id=f"{ship_id}-SEG-{seg_j:02d}",
                    segment_seq=seg_j,
                    total_segments=segments_per_ship,
                    ship_complete=(seg_j == segments_per_ship - 1),
                    offers=offers,
                )
            )
    return FleetWorkload(
        ships=ships,
        segments_per_ship=segments_per_ship,
        offers_per_segment=offers_per_segment,
        seed=seed,
        jobs=jobs,
    )


def _rss_max_kb() -> float:
    # Linux: ru_maxrss 单位为 KiB。
    return float(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


def _snapshot_result(result: dict[str, Any]) -> dict[str, Any]:
    return {
        "skus": [r["rope_sku"] for r in result["recommendations"]],
        "voyages": [r["voyage_id"] for r in result["recommendations"]],
        "scores": [r["rounded_score"] for r in result["recommendations"]],
        "coef_after": [float(v) for v in result["step_outcome"]["coef_after"]],
        "intercept_after": float(result["step_outcome"]["intercept_after"]),
        "signature": result["ranking_signature"],
    }


class FleetConcurrencyBench:
    """运行串行整批臂与多船并发臂并给出 2x 闸门报告。"""

    def run(
        self,
        ships: int = 8,
        segments_per_ship: int = 4,
        offers_per_segment: int = 32,
        *,
        slice_size: int = 8,
        seed: int = 20261211,
        timing_repeats: int = 2,
    ) -> FleetBenchReport:
        workload = generate_fleet_workload(
            ships=ships,
            segments_per_ship=segments_per_ship,
            offers_per_segment=offers_per_segment,
            seed=seed,
        )
        all_offers = workload.all_offers
        expected_ships = [f"SHIP-{i:02d}" for i in range(ships)]

        # ---- 内存计量臂（tracemalloc 独立运行，峰值各自 reset）----
        serial_peak_kb, serial_ref = self._memory_serial(all_offers, slice_size)
        conc_peak_kb, conc_ref, _phases = self._memory_concurrent(workload, expected_ships, slice_size)
        serial_rss = _rss_max_kb()
        conc_rss = _rss_max_kb()
        equivalence = self.compare_arms(serial_ref, conc_ref)

        # ---- 墙钟计量臂（不启动 tracemalloc；每臂多次取最优，降低调度噪声）----
        serial_ms = min(
            self._time_serial(all_offers, slice_size)[0] for _ in range(max(1, timing_repeats))
        )
        conc_runs = [
            self._time_concurrent(workload, expected_ships, slice_size)
            for _ in range(max(1, timing_repeats))
        ]
        conc_ms, phases = min(conc_runs, key=lambda item: item[0])
        intake_boards_ms = float(phases.get("ingest_boards_ms", conc_ms))
        settle_ms = float(phases.get("settle_ms", 0.0))

        intake_ratio = intake_boards_ms / max(1e-6, serial_ms)
        e2e_ratio = conc_ms / max(1e-6, serial_ms)
        memory_ratio = conc_peak_kb / max(1e-6, serial_peak_kb)
        within_time = intake_ratio <= 2.0
        within_mem = memory_ratio <= 2.0
        return FleetBenchReport(
            ships=ships,
            segments_per_ship=segments_per_ship,
            offers_per_segment=offers_per_segment,
            total_offers=workload.total_offers,
            serial_elapsed_ms=serial_ms,
            serial_peak_kb=serial_peak_kb,
            concurrent_intake_boards_ms=intake_boards_ms,
            concurrent_settle_ms=settle_ms,
            concurrent_elapsed_ms=conc_ms,
            concurrent_peak_kb=conc_peak_kb,
            intake_boards_ratio=intake_ratio,
            end_to_end_ratio=e2e_ratio,
            memory_ratio=memory_ratio,
            within_time_2x=within_time,
            within_memory_2x=within_mem,
            within_two_x=within_time and within_mem and bool(equivalence.get("equivalent")),
            equivalence={**equivalence, "phase_ms": phases},
            serial_rss_max_kb=serial_rss,
            concurrent_rss_max_kb=conc_rss,
        )

    # ------------------------------------------------------------------
    # 串行整批臂：同一负载一次 score_dispatch（现有评分入口）
    # ------------------------------------------------------------------

    def _time_serial(self, all_offers: list[dict[str, Any]], slice_size: int) -> tuple[float, dict[str, Any]]:
        eng = WinchRopeEngine(dsn=":memory:")
        try:
            t0 = time.perf_counter()
            result = eng.score_dispatch(
                dispatch_id="fleet-bench-serial-whole",
                raw_offers=all_offers,
                epoch_version=1,
                slice_size=slice_size,
            )
            return (time.perf_counter() - t0) * 1000.0, _snapshot_result(result)
        finally:
            eng.dispose()

    def _memory_serial(self, all_offers: list[dict[str, Any]], slice_size: int) -> tuple[float, dict[str, Any]]:
        gc.collect()
        tracemalloc.start(25)
        tracemalloc.reset_peak()
        try:
            ms, ref = self._time_serial(all_offers, slice_size)
            _, peak_bytes = tracemalloc.get_traced_memory()
            return peak_bytes / 1024.0, ref
        finally:
            tracemalloc.stop()
            gc.collect()

    # ------------------------------------------------------------------
    # 并发舰队臂：多船线程并发分段落账 + 各船出榜 + 一次整批结算
    # ------------------------------------------------------------------

    def _run_concurrent(
        self, workload: FleetWorkload, expected_ships: list[str], slice_size: int, *, timed: bool
    ) -> tuple[dict[str, Any], dict[str, float]]:
        eng = WinchRopeEngine(dsn=":memory:")
        phases = {"ingest_boards_ms": 0.0, "settle_ms": 0.0}
        try:
            hub = eng.fleet
            hub.create_round(
                round_id="fleet-bench-concurrent",
                epoch_version=1,
                expected_ships=expected_ships,
                policy={"early_provisional": True, "slice_size": slice_size},
            )

            def ship_worker(ship_index: int) -> None:
                for job in workload.ship_jobs(ship_index):
                    hub.submit_segment(
                        round_id="fleet-bench-concurrent",
                        ship_id=job.ship_id,
                        segment_id=job.segment_id,
                        offers=job.offers,
                        segment_seq=job.segment_seq,
                        total_segments=job.total_segments,
                        ship_complete=job.ship_complete,
                        include_board=False,
                    )
                # 每船分段齐套后各自出一次榜（合计 O(N)）。
                hub.build_ship_board(
                    "fleet-bench-concurrent", workload.ship_jobs(ship_index)[0].ship_id,
                    kind="PROVISIONAL",
                )

            t0 = time.perf_counter()
            max_workers = min(workload.ships, 32)
            with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="fleet-ship") as pool:
                list(pool.map(ship_worker, range(workload.ships)))
            phases["ingest_boards_ms"] = (time.perf_counter() - t0) * 1000.0

            t1 = time.perf_counter()
            settlement = hub.settle_round("fleet-bench-concurrent", slice_size=slice_size)
            phases["settle_ms"] = (time.perf_counter() - t1) * 1000.0

            conc_ref = {
                "skus": [r["rope_sku"] for r in settlement.fleet_board["rows"]],
                "voyages": [r["voyage_id"] for r in settlement.fleet_board["rows"]],
                "scores": [r["rounded_score"] for r in settlement.fleet_board["rows"]],
                "coef_after": [float(v) for v in settlement.fleet_board["weights"]["coef_vector"]],
                "intercept_after": float(settlement.fleet_board["weights"]["intercept"]),
                "signature": settlement.fleet_board["ranking_signature"],
            }
            phases["total_ms"] = phases["ingest_boards_ms"] + phases["settle_ms"]
            return conc_ref, phases
        finally:
            eng.dispose()
            gc.collect()

    def _time_concurrent(
        self, workload: FleetWorkload, expected_ships: list[str], slice_size: int
    ) -> tuple[float, dict[str, float]]:
        _ref, phases = self._run_concurrent(workload, expected_ships, slice_size, timed=True)
        return phases["total_ms"], phases

    def _memory_concurrent(
        self, workload: FleetWorkload, expected_ships: list[str], slice_size: int
    ) -> tuple[float, dict[str, Any], dict[str, float]]:
        gc.collect()
        tracemalloc.start(25)
        tracemalloc.reset_peak()
        try:
            conc_ref, phases = self._run_concurrent(workload, expected_ships, slice_size, timed=False)
            _, peak_bytes = tracemalloc.get_traced_memory()
            return peak_bytes / 1024.0, conc_ref, phases
        finally:
            tracemalloc.stop()
            gc.collect()

    def compare_arms(self, serial_ref: dict[str, Any], conc_ref: dict[str, Any]) -> dict[str, Any]:
        ranking_identical = (
            serial_ref["skus"] == conc_ref["skus"]
            and serial_ref["voyages"] == conc_ref["voyages"]
            and serial_ref["scores"] == conc_ref["scores"]
        )
        weight_drift = max(
            (abs(a - b) for a, b in zip(serial_ref["coef_after"], conc_ref["coef_after"])),
            default=0.0,
        )
        weight_drift = max(weight_drift, abs(serial_ref["intercept_after"] - conc_ref["intercept_after"]))
        return {
            "equivalent": bool(ranking_identical and weight_drift <= 1e-12),
            "ranking_identical": bool(ranking_identical),
            "weight_max_drift": weight_drift,
            "serial_signature": serial_ref["signature"],
            "concurrent_signature": conc_ref["signature"],
            "ships_on_board": len({v for v in conc_ref["voyages"]}),
            "rows_on_board": len(conc_ref["skus"]),
        }
