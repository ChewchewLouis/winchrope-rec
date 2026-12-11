"""M5 恶劣涌浪离群航次分片降权隔离与高载荷长尾配型保留服务。"""

from __future__ import annotations

import math
from typing import Sequence

from winchrope_rec.drum_combine.contracts import FusedDrumRanking, VoyageGradShard
from winchrope_rec.rope_accum.contracts import RopeStepOutcome
from winchrope_rec.vessel_ledger.contracts import ScoringEpochSpec, SurgeHoldRecord
from winchrope_rec.vessel_ledger.service import VesselLedgerService

from .contracts import SurgeArbiterReport, VoyageRiskDecision


class SurgeArbiterService:
    """识别涌浪超限航次并执行降权/隔离，同时保留高破断拉力长尾特种缆绳配型。"""

    def __init__(self, ledger: VesselLedgerService) -> None:
        self._ledger = ledger

    def arbitrate_ranking(
        self,
        fused: FusedDrumRanking,
        epoch_version: int,
        persist_holds: bool = True,
    ) -> SurgeArbiterReport:
        spec = self._ledger.read_epoch_spec(epoch_version)
        heavy_set = set(spec.heavy_duty_classes)

        isolated: list[str] = []
        dampened: list[str] = []
        preserved_skus: list[str] = []
        rejected_skus: list[str] = []
        voyage_scales: dict[str, float] = {}
        sku_scales: dict[str, float] = {}
        decisions: list[VoyageRiskDecision] = []

        for shard in sorted(fused.voyage_shards, key=lambda s: s.voyage_id):
            dec = self._evaluate_voyage(shard, spec)
            decisions.append(dec)
            voyage_scales[dec.voyage_id] = dec.scale_factor
            if dec.action == "ISOLATE":
                isolated.append(dec.voyage_id)
                if persist_holds:
                    self._ledger.record_surge_hold(
                        SurgeHoldRecord(
                            voyage_id=dec.voyage_id,
                            epoch_version=spec.epoch_version,
                            hold_kind="ISOLATE",
                            scale_factor=0.0,
                            retracted=False,
                            memo=dec.memo,
                        )
                    )
            elif dec.action == "DAMPEN":
                dampened.append(dec.voyage_id)
                if persist_holds:
                    self._ledger.record_surge_hold(
                        SurgeHoldRecord(
                            voyage_id=dec.voyage_id,
                            epoch_version=spec.epoch_version,
                            hold_kind="DAMPEN",
                            scale_factor=dec.scale_factor,
                            retracted=False,
                            memo=dec.memo,
                        )
                    )

        for row in sorted(fused.recommendations, key=lambda r: (r.voyage_id, r.rope_sku)):
            v_scale = voyage_scales.get(row.voyage_id, 1.0)
            if row.breaking_load_kn < spec.min_breaking_load_kn:
                rejected_skus.append(row.rope_sku)
                sku_scales[row.rope_sku] = 0.0
            elif row.duty_class in heavy_set and row.breaking_load_kn >= spec.min_breaking_load_kn * 1.45:
                # 恶劣涌浪未达硬隔离上限时，保留高载荷长尾特种缆绳全权重以防误删
                preserved_skus.append(row.rope_sku)
                if v_scale > 0.0:
                    sku_scales[row.rope_sku] = 1.0
                else:
                    sku_scales[row.rope_sku] = 0.0
            else:
                sku_scales[row.rope_sku] = v_scale

        approved = len(isolated) == 0 and len(rejected_skus) == 0
        return SurgeArbiterReport(
            epoch_version=spec.epoch_version,
            voyage_count=len(decisions),
            isolated_voyages=isolated,
            dampened_voyages=dampened,
            preserved_heavy_duty_skus=preserved_skus,
            rejected_understrength_skus=rejected_skus,
            voyage_scale_map=voyage_scales,
            sku_scale_map=sku_scales,
            voyage_decisions=decisions,
            dispatch_approved=approved,
        )

    def retract_late_voyage(
        self,
        voyage_id: str,
        epoch_version: int,
        memo: str = "late_sea_state_retraction",
    ) -> bool:
        """迟到恶劣海况报告到达后撤回对应航次并失效旧检查点。"""
        return self._ledger.retract_voyage(voyage_id=voyage_id, epoch_version=epoch_version, memo=memo)

    def verify_dispatch_gate(
        self,
        step_outcome: RopeStepOutcome,
        arbiter_report: SurgeArbiterReport,
    ) -> dict[str, object]:
        finite_ok = all(math.isfinite(c) for c in step_outcome.coef_after) and math.isfinite(
            step_outcome.intercept_after
        )
        return {
            "epoch_version": step_outcome.epoch_version,
            "ckpt_tag": step_outcome.ckpt_tag,
            "approved": finite_ok and arbiter_report.dispatch_approved,
            "finite_weights": finite_ok,
            "isolated_voyage_count": len(arbiter_report.isolated_voyages),
            "dampened_voyage_count": len(arbiter_report.dampened_voyages),
            "preserved_heavy_duty_count": len(arbiter_report.preserved_heavy_duty_skus),
        }

    @staticmethod
    def _evaluate_voyage(shard: VoyageGradShard, spec: ScoringEpochSpec) -> VoyageRiskDecision:
        limit = max(0.5, spec.surge_wave_limit_m)
        wave = shard.max_wave_height_m
        if wave >= limit * 1.25:
            return VoyageRiskDecision(
                voyage_id=shard.voyage_id,
                max_wave_height_m=wave,
                offer_count=shard.offer_count,
                action="ISOLATE",
                scale_factor=0.0,
                memo=f"extreme_surge_isolated(wave={wave:.2f}m,limit={limit:.2f}m)",
            )
        if wave > limit:
            excess = (wave - limit) / limit
            factor = round(max(0.25, 1.0 / (1.0 + 3.0 * excess)), 6)
            return VoyageRiskDecision(
                voyage_id=shard.voyage_id,
                max_wave_height_m=wave,
                offer_count=shard.offer_count,
                action="DAMPEN",
                scale_factor=factor,
                memo=f"surge_above_limit_dampened(wave={wave:.2f}m,factor={factor})",
            )
        return VoyageRiskDecision(
            voyage_id=shard.voyage_id,
            max_wave_height_m=wave,
            offer_count=shard.offer_count,
            action="PASS",
            scale_factor=1.0,
            memo="sea_state_nominal",
        )
