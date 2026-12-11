"""M7 缆绳排序分值与推荐列表一致性对账、五态等价对拍与 O(N) 基准服务。"""

from __future__ import annotations

import math
import random
import time
import tracemalloc
from typing import Mapping, Sequence

from winchrope_rec.cruise_intake.contracts import CruiseBatchBundle
from winchrope_rec.cruise_intake.service import CruiseIntakeService
from winchrope_rec.drum_combine.contracts import FusedDrumRanking
from winchrope_rec.drum_combine.service import DrumCombineService
from winchrope_rec.rope_accum.contracts import RopeStepOutcome
from winchrope_rec.rope_accum.service import RopeAccumService
from winchrope_rec.surge_arbiter.contracts import SurgeArbiterReport
from winchrope_rec.tension_feat.service import TensionFeatService
from winchrope_rec.vessel_ledger.service import VesselLedgerService

from .contracts import (
    DispatchVerifyReport,
    FiveModeEquivalenceReport,
    ModeSnapshotRow,
    ThroughputBenchStats,
)


class MatchVerifyService:
    """核验五态重排与批大小等价性、批前批后账实一致性及 O(N) 线性扩展指标。"""

    def __init__(
        self,
        ledger: VesselLedgerService,
        intake: CruiseIntakeService,
        feat: TensionFeatService,
        combiner: DrumCombineService,
        accum: RopeAccumService,
    ) -> None:
        self._ledger = ledger
        self._intake = intake
        self._feat = feat
        self._combiner = combiner
        self._accum = accum

    def compare_five_modes(
        self,
        raw_offers: Sequence[Mapping[str, object]],
        epoch_version: int,
        tolerance: float = 1e-11,
        seed: int = 1312,
    ) -> FiveModeEquivalenceReport:
        original = [dict(o) for o in raw_offers]
        permuted = [dict(o) for o in raw_offers]
        random.Random(seed).shuffle(permuted)
        padded = self._intake.pad_empty_drum_slots(original, extra_slots=4)

        configs = (
            ("single_offer", original, 1),
            ("micro_slice_2", original, 2),
            ("full_dispatch", original, max(1, len(original) + 3)),
            ("shuffled_offers", permuted, 3),
            ("empty_slot_padded", padded, 3),
        )
        rows = [
            self._probe_mode(label, data, epoch_version, width)
            for label, data, width in configs
        ]
        baseline = rows[0]
        max_c_drift = 0.0
        max_l_drift = 0.0
        ranks_match = True
        for row in rows[1:]:
            for idx in range(4):
                max_c_drift = max(max_c_drift, abs(row.coef_after[idx] - baseline.coef_after[idx]))
            max_c_drift = max(max_c_drift, abs(row.intercept_after - baseline.intercept_after))
            max_l_drift = max(max_l_drift, abs(row.mean_loss - baseline.mean_loss))
            if (
                row.recommended_skus != baseline.recommended_skus
                or row.ranking_signature != baseline.ranking_signature
            ):
                ranks_match = False

        eq = (
            ranks_match
            and max_c_drift <= tolerance
            and max_l_drift <= tolerance
            and all(r.kept_offers == baseline.kept_offers for r in rows)
        )
        return FiveModeEquivalenceReport(
            epoch_version=epoch_version,
            tolerance=tolerance,
            equivalent=eq,
            ranking_identical=ranks_match,
            max_coef_drift=max_c_drift,
            max_loss_drift=max_l_drift,
            rows=rows,
        )

    def verify_dispatch(
        self,
        bundle: CruiseBatchBundle,
        fused: FusedDrumRanking,
        outcome: RopeStepOutcome,
        arbiter: SurgeArbiterReport,
    ) -> DispatchVerifyReport:
        dropped = (
            bundle.counters.inactive_slot_count
            + bundle.counters.future_ts_count
            + bundle.counters.expired_ts_count
            + bundle.counters.retracted_voyage_count
            + bundle.counters.corrupted_numeric_count
        )
        delta_norm = math.hypot(
            *[outcome.coef_after[i] - outcome.coef_before[i] for i in range(4)],
            outcome.intercept_after - outcome.intercept_before,
        )
        top_sku = fused.recommendations[0].rope_sku if fused.recommendations else ""
        warns: list[str] = []
        if not all(math.isfinite(c) for c in outcome.coef_after):
            warns.append("non_finite_model_coefficients")
        if outcome.epoch_version != bundle.epoch_version:
            warns.append("epoch_mismatch_outcome")
        if arbiter.epoch_version != bundle.epoch_version:
            warns.append("epoch_mismatch_arbiter")
        if not outcome.replayed_token and bundle.counters.kept_count > 0:
            expected_applied = sum(
                1
                for slc in bundle.slices
                for off in slc.offers
                if arbiter.sku_scale_map.get(off.rope_sku, 1.0) > 0.0
            )
            if outcome.applied_offers != expected_applied:
                warns.append(
                    f"offer_count_drift(applied={outcome.applied_offers},expected={expected_applied})"
                )

        return DispatchVerifyReport(
            dispatch_id=bundle.dispatch_id,
            epoch_version=bundle.epoch_version,
            ckpt_tag=outcome.ckpt_tag,
            kept_offers=bundle.counters.kept_count,
            dropped_offers=dropped,
            top_rope_sku=top_sku,
            mean_margin_loss=outcome.mean_loss,
            coef_delta_norm=delta_norm,
            verified=len(warns) == 0,
            warnings=warns,
        )

    def measure_linear_benchmark(
        self,
        items_per_batch: int = 100,
        batches: int = 6,
        epoch_version: int = 1,
    ) -> ThroughputBenchStats:
        spec = self._ledger.read_epoch_spec(epoch_version)
        samples = [
            self._generate_offers(items_per_batch, spec.horizon_ts, seed=500 + i)
            for i in range(batches)
        ]

        tracemalloc.start()
        batch_times: list[float] = []
        t_start = time.perf_counter()
        for idx, rows in enumerate(samples):
            bt = time.perf_counter()
            self._probe_mode(f"bench-{idx}", rows, spec.epoch_version, slice_size=16)
            batch_times.append((time.perf_counter() - bt) * 1000.0)
        elapsed_ms = max(1e-6, (time.perf_counter() - t_start) * 1000.0)
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        probe_n = max(32, items_per_batch)
        g1 = self._generate_offers(probe_n, spec.horizon_ts, seed=701)
        g2 = self._generate_offers(probe_n * 2, spec.horizon_ts, seed=702)
        s1 = time.perf_counter()
        self._probe_mode("lin-1x", g1, spec.epoch_version, 16)
        d1 = max(1e-6, time.perf_counter() - s1)
        s2 = time.perf_counter()
        self._probe_mode("lin-2x", g2, spec.epoch_version, 16)
        d2 = max(1e-6, time.perf_counter() - s2)

        batch_times.sort()
        p95_idx = min(len(batch_times) - 1, max(0, int(math.ceil(0.95 * len(batch_times))) - 1))
        total_offers = items_per_batch * batches
        return ThroughputBenchStats(
            items_per_batch=items_per_batch,
            batches=batches,
            total_offers=total_offers,
            elapsed_ms=round(elapsed_ms, 3),
            offers_per_sec=round(total_offers / (elapsed_ms / 1000.0), 1),
            p95_batch_ms=round(batch_times[p95_idx], 3),
            peak_kb=round(peak_bytes / 1024.0, 2),
            linear_ratio_2x=round(d2 / d1, 3),
        )

    def _probe_mode(
        self,
        label: str,
        rows: Sequence[Mapping[str, object]],
        epoch_version: int,
        slice_size: int,
    ) -> ModeSnapshotRow:
        bundle = self._intake.collect_cruise_batch(
            dispatch_id=f"probe-{label}",
            raw_offers=rows,
            epoch_version=epoch_version,
            slice_size=slice_size,
        )
        scaled_slices = self._feat.scale_bundle(bundle)
        weights = self._accum.fetch_model_weights(epoch_version)
        slice_fused = [
            self._combiner.combine_slices([slc], weights.coef_vector, weights.intercept)
            for slc in scaled_slices
        ]
        all_shards = [sh for item in slice_fused for sh in item.voyage_shards]
        global_fused = self._combiner.fuse_voyage_shards(epoch_version, all_shards)
        outcome = self._accum.simulate_sequence(
            fused_list=slice_fused,
            epoch_version=epoch_version,
            dispatch_id=f"probe-{label}",
            batch_checksum=f"chk-{label}",
        )
        return ModeSnapshotRow(
            mode_label=label,
            slice_count=len(bundle.slices),
            kept_offers=bundle.counters.kept_count,
            mean_loss=outcome.mean_loss,
            coef_after=list(outcome.coef_after),
            intercept_after=outcome.intercept_after,
            recommended_skus=[r.rope_sku for r in global_fused.recommendations],
            ranking_signature=global_fused.ranking_signature,
        )

    @staticmethod
    def _generate_offers(count: int, horizon_ts: int, seed: int) -> list[dict[str, object]]:
        rng = random.Random(seed)
        voyages = ("VOY-PAC-01", "VOY-IND-02", "VOY-ARC-03")
        duties = ("STD-GALV", "SYNTH-ARMOR-HD", "DEEP-GRAB-ULTRA")
        rows: list[dict[str, object]] = []
        for idx in range(count):
            rows.append(
                {
                    "rope_sku": f"WR-{seed:03d}-{idx:05d}",
                    "voyage_id": voyages[idx % len(voyages)],
                    "duty_class": duties[idx % len(duties)],
                    "recorded_ts": horizon_ts - 90 - (idx % 10800),
                    "breaking_load_kn": 255.0 + rng.uniform(-35.0, 75.0),
                    "weight_buoyancy_ratio": 1.32 + rng.uniform(-0.24, 0.28),
                    "bend_fatigue_cycles": 18500.0 + rng.uniform(-3200.0, 4800.0),
                    "torque_balance_idx": 0.89 + rng.uniform(-0.07, 0.08),
                    "wave_height_m": 2.8 + rng.uniform(-0.8, 1.4),
                    "match_label": round(rng.uniform(0.50, 0.98), 4),
                    "slot_active": True,
                }
            )
        return rows
