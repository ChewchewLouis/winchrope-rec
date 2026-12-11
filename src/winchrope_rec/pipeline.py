"""顶层配型排序引擎：串联 M6 航次账本与 M1-M5/M7 完成微批梯度累积与一致性验证。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Mapping, Sequence

from winchrope_rec.cruise_intake.service import CruiseIntakeService
from winchrope_rec.drum_combine.service import DrumCombineService
from winchrope_rec.match_verify.service import MatchVerifyService
from winchrope_rec.rope_accum.service import RopeAccumService
from winchrope_rec.surge_arbiter.service import SurgeArbiterService
from winchrope_rec.tension_feat.service import TensionFeatService
from winchrope_rec.vessel_ledger.contracts import ScoringEpochSpec
from winchrope_rec.vessel_ledger.service import VesselLedgerService


def resolve_data_folder() -> Path:
    return Path(__file__).resolve().parents[2] / "data"


class WinchRopeEngine:
    """编排多航次海况缆绳接入、特征缩放、精确梯度融合、涌浪裁决与检查点持久化。"""

    def __init__(
        self,
        dsn: str | Path = ":memory:",
        policy_file: str | Path | None = None,
    ) -> None:
        self.ledger = VesselLedgerService(dsn=dsn)
        self.intake = CruiseIntakeService(self.ledger)
        self.feat = TensionFeatService(self.ledger)
        self.combiner = DrumCombineService()
        self.accum = RopeAccumService(self.ledger)
        self.arbiter = SurgeArbiterService(self.ledger)
        self.verifier = MatchVerifyService(
            ledger=self.ledger,
            intake=self.intake,
            feat=self.feat,
            combiner=self.combiner,
            accum=self.accum,
        )
        if policy_file is not None:
            self.ledger.import_policy_file(policy_file)
        else:
            default_path = resolve_data_folder() / "winchrope_policy.json"
            if default_path.is_file():
                self.ledger.import_policy_file(default_path)

    def dispose(self) -> None:
        self.ledger.close()

    def install_epoch(self, spec: ScoringEpochSpec) -> ScoringEpochSpec:
        stored = self.ledger.put_epoch_spec(spec)
        self.accum.sync_epoch_generation(stored.epoch_version)
        return stored

    def score_dispatch(
        self,
        dispatch_id: str,
        raw_offers: Sequence[Mapping[str, object]],
        epoch_version: int | None = None,
        slice_size: int = 3,
        apply_surge_scales: bool = True,
        expected_lock_gen: int | None = None,
    ) -> dict[str, object]:
        spec = self.ledger.read_epoch_spec(epoch_version)
        self.accum.sync_epoch_generation(spec.epoch_version)
        offer_rows = [dict(r) for r in raw_offers]
        checksum = self.ledger.checksum_offers(offer_rows, spec.epoch_version)

        prior_tok = self.ledger.lookup_batch_token(dispatch_id)
        if prior_tok is not None and prior_tok.batch_checksum == checksum:
            replayed = self.accum.finalize_step(
                dispatch_id=dispatch_id,
                batch_checksum=checksum,
                epoch_version=spec.epoch_version,
                save_checkpoint=True,
            )
            return {
                "dispatch_id": dispatch_id,
                "epoch_version": spec.epoch_version,
                "replayed_token": True,
                "ckpt_tag": replayed.ckpt_tag,
                "lock_gen": replayed.lock_gen,
                "coef_after": list(replayed.coef_after),
                "intercept_after": replayed.intercept_after,
            }

        bundle = self.intake.collect_cruise_batch(
            dispatch_id=dispatch_id,
            raw_offers=offer_rows,
            epoch_version=spec.epoch_version,
            slice_size=slice_size,
        )
        scaled_slices = self.feat.scale_bundle(bundle)
        weights = self.accum.fetch_model_weights(spec.epoch_version)

        initial_fused = self.combiner.combine_slices(
            scaled_slices, weights.coef_vector, weights.intercept
        )
        arbiter_rep = self.arbiter.arbitrate_ranking(
            fused=initial_fused,
            epoch_version=spec.epoch_version,
            persist_holds=True,
        )
        v_scales = arbiter_rep.voyage_scale_map if apply_surge_scales else None
        s_scales = arbiter_rep.sku_scale_map if apply_surge_scales else None

        self.accum.purge_pending(spec.epoch_version)
        collected_shards = []
        for slc in scaled_slices:
            fused_part = self.combiner.combine_slices(
                slices=[slc],
                coef_vector=weights.coef_vector,
                intercept=weights.intercept,
                voyage_scale_overrides=v_scales,
                sku_scale_overrides=s_scales,
            )
            collected_shards.extend(fused_part.voyage_shards)
            self.accum.stage_ranking_batch(fused_part, strict_epoch=True)

        merged_final = self.combiner.fuse_voyage_shards(spec.epoch_version, collected_shards)
        step = self.accum.finalize_step(
            dispatch_id=dispatch_id,
            batch_checksum=checksum,
            epoch_version=spec.epoch_version,
            save_checkpoint=True,
            expected_lock_gen=expected_lock_gen,
        )
        gate_verdict = self.arbiter.verify_dispatch_gate(step, arbiter_rep)
        verify_rep = self.verifier.verify_dispatch(bundle, merged_final, step, arbiter_rep)

        return {
            "dispatch_id": dispatch_id,
            "epoch_version": spec.epoch_version,
            "replayed_token": step.replayed_token,
            "ckpt_tag": step.ckpt_tag,
            "lock_gen": step.lock_gen,
            "step_index": step.step_index,
            "counters": bundle.counters.to_dict(),
            "recommendations": [r.to_dict() for r in merged_final.recommendations],
            "ranking_signature": merged_final.ranking_signature,
            "step_outcome": step.to_dict(),
            "surge_arbiter": {
                "isolated_voyages": list(arbiter_rep.isolated_voyages),
                "dampened_voyages": list(arbiter_rep.dampened_voyages),
                "preserved_heavy_duty_skus": list(arbiter_rep.preserved_heavy_duty_skus),
                "rejected_understrength_skus": list(arbiter_rep.rejected_understrength_skus),
                "dispatch_approved": arbiter_rep.dispatch_approved,
            },
            "gate": gate_verdict,
            "verification": verify_rep.to_dict(),
        }

    def verify_five_modes(
        self,
        raw_offers: Sequence[Mapping[str, object]],
        epoch_version: int | None = None,
    ) -> dict[str, object]:
        spec = self.ledger.read_epoch_spec(epoch_version)
        rep = self.verifier.compare_five_modes(raw_offers, spec.epoch_version)
        return {
            "epoch_version": rep.epoch_version,
            "tolerance": rep.tolerance,
            "equivalent": rep.equivalent,
            "ranking_identical": rep.ranking_identical,
            "max_coef_drift": rep.max_coef_drift,
            "max_loss_drift": rep.max_loss_drift,
            "modes": [r.to_dict() for r in rep.rows],
        }

    def retract_voyage_shard(
        self,
        voyage_id: str,
        epoch_version: int | None = None,
        memo: str = "late_voyage_retraction",
    ) -> dict[str, object]:
        spec = self.ledger.read_epoch_spec(epoch_version)
        done = self.arbiter.retract_late_voyage(voyage_id, spec.epoch_version, memo=memo)
        self.accum.purge_pending(spec.epoch_version)
        return {
            "voyage_id": voyage_id,
            "epoch_version": spec.epoch_version,
            "retracted": done,
            "memo": memo,
        }

    def checkpoint_summary(self, epoch_version: int | None = None) -> dict[str, object]:
        spec = self.ledger.read_epoch_spec(epoch_version)
        head = self.ledger.head_checkpoint(spec.epoch_version)
        holds = self.ledger.list_surge_holds(spec.epoch_version)
        logs = self.ledger.recent_logs(limit=10)
        return {
            "epoch_version": spec.epoch_version,
            "fleet_profile": spec.fleet_profile,
            "horizon_ts": spec.horizon_ts,
            "head_checkpoint": None if head is None else head.to_dict(),
            "surge_holds": [h.to_dict() for h in holds],
            "recent_log_count": len(logs),
        }

    def read_sample_dispatch(self, batch_file: str | Path | None = None) -> dict[str, object]:
        target = Path(batch_file) if batch_file else resolve_data_folder() / "winchrope_batches.json"
        return json.loads(target.read_text(encoding="utf-8"))
