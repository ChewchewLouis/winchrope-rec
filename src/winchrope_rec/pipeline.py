"""顶层配型排序引擎：串联 M6 航次账本与 M1-M5/M7 完成微批梯度累积与一致性验证。"""

from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Mapping, Sequence

from winchrope_rec.cruise_intake.service import CruiseIntakeService
from winchrope_rec.drum_combine.service import DrumCombineService
from winchrope_rec.match_verify.service import MatchVerifyService
from winchrope_rec.rope_accum.contracts import RopeModelWeights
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
        self.dsn = str(dsn)
        self.policy_file = str(policy_file) if policy_file is not None else None
        # 现有评分入口的进程内串行闸：保护 RopeAccumService 的内存挂起梯度，
        # 并保证“取头部权重 -> 写检查点”之间不被并发调度穿插（账本另有 SQL 锁）。
        self._score_lock = threading.RLock()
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
        # 多船并发报价编排层（各自落账、各自出榜、分段续跑、发布时机裁决）。
        from winchrope_rec.fleet_quote.service import FleetQuoteHub

        self.fleet = FleetQuoteHub(self)
        # 语义别名：quote_hub.QuoteHub 与 engine.quote_hub 指向同一编排实例。
        self.quote_hub = self.fleet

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
        with self._score_lock:
            return self._score_dispatch_locked(
                dispatch_id=dispatch_id,
                raw_offers=raw_offers,
                epoch_version=epoch_version,
                slice_size=slice_size,
                apply_surge_scales=apply_surge_scales,
                expected_lock_gen=expected_lock_gen,
            )

    def _score_dispatch_locked(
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

        ranking = self._build_dispatch_ranking(
            dispatch_id=dispatch_id,
            offer_rows=offer_rows,
            spec=spec,
            slice_size=slice_size,
            apply_surge_scales=apply_surge_scales,
        )
        bundle = ranking["bundle"]
        weights = ranking["weights"]
        arbiter_rep = ranking["arbiter"]
        merged_final = ranking["merged"]

        self.accum.purge_pending(spec.epoch_version)
        for fused_part in ranking["slice_fused"]:
            self.accum.stage_ranking_batch(fused_part, strict_epoch=True)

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

    def _build_dispatch_ranking(
        self,
        dispatch_id: str,
        offer_rows: list[dict[str, object]],
        spec: ScoringEpochSpec,
        slice_size: int,
        apply_surge_scales: bool = True,
        weights: RopeModelWeights | None = None,
        persist_holds: bool = True,
    ) -> dict[str, object]:
        """现有评分入口的榜单构建段：接入 -> 版本缩放 -> 无尺度初审 -> 涌浪裁决 -> 带权分片融合。

        不触碰 RopeAccumService 的内存挂起缓冲与检查点，因此可被多船并发的只读预览安全复用；
        权威整批提交仍由 ``score_dispatch`` 在同一函数产物上完成梯度累积与步进落盘。
        """
        bundle = self.intake.collect_cruise_batch(
            dispatch_id=dispatch_id,
            raw_offers=offer_rows,
            epoch_version=spec.epoch_version,
            slice_size=slice_size,
        )
        scaled_slices = self.feat.scale_bundle(bundle)
        if weights is None:
            weights = self.accum.fetch_model_weights(spec.epoch_version)

        initial_fused = self.combiner.combine_slices(
            scaled_slices, weights.coef_vector, weights.intercept
        )
        arbiter_rep = self.arbiter.arbitrate_ranking(
            fused=initial_fused,
            epoch_version=spec.epoch_version,
            persist_holds=persist_holds,
        )
        v_scales = arbiter_rep.voyage_scale_map if apply_surge_scales else None
        s_scales = arbiter_rep.sku_scale_map if apply_surge_scales else None

        slice_fused: list[object] = []
        collected_shards = []
        for slc in scaled_slices:
            fused_part = self.combiner.combine_slices(
                slices=[slc],
                coef_vector=weights.coef_vector,
                intercept=weights.intercept,
                voyage_scale_overrides=v_scales,
                sku_scale_overrides=s_scales,
            )
            slice_fused.append(fused_part)
            collected_shards.extend(fused_part.voyage_shards)

        merged_final = self.combiner.fuse_voyage_shards(spec.epoch_version, collected_shards)
        return {
            "bundle": bundle,
            "scaled_slices": scaled_slices,
            "weights": weights,
            "arbiter": arbiter_rep,
            "slice_fused": slice_fused,
            "merged": merged_final,
        }

    def preview_ranking(
        self,
        raw_offers: Sequence[Mapping[str, object]],
        epoch_version: int | None = None,
        *,
        coef_vector: Sequence[float] | None = None,
        intercept: float | None = None,
        anchor_step_index: int = 0,
        anchor_lock_gen: int = 0,
        slice_size: int = 4,
        apply_surge_scales: bool = True,
        persist_holds: bool = False,
        dispatch_id: str = "fleet-preview",
    ) -> dict[str, object]:
        """多船并发场景下的只读配型榜试算：与 ``score_dispatch`` 榜单段完全同构，不写检查点/挂起梯度。

        传入轮次锚定权重（``coef_vector/intercept``）时，预览榜与该轮权威整批评分使用同一参数；
        不传则取当前评分版本头部权重（与旧入口行为一致）。
        """
        spec = self.ledger.read_epoch_spec(epoch_version)
        if coef_vector is None or intercept is None:
            head_weights = self.accum.fetch_model_weights(spec.epoch_version)
            coef_vector = head_weights.coef_vector if coef_vector is None else list(coef_vector)
            intercept = head_weights.intercept if intercept is None else float(intercept)
        weights = RopeModelWeights(
            epoch_version=spec.epoch_version,
            step_index=int(anchor_step_index),
            coef_vector=[float(v) for v in coef_vector],
            intercept=float(intercept),
            seen_offers=0,
            lock_gen=int(anchor_lock_gen),
        )
        ranking = self._build_dispatch_ranking(
            dispatch_id=dispatch_id,
            offer_rows=[dict(r) for r in raw_offers],
            spec=spec,
            slice_size=slice_size,
            apply_surge_scales=apply_surge_scales,
            weights=weights,
            persist_holds=persist_holds,
        )
        merged_final = ranking["merged"]
        arbiter_rep = ranking["arbiter"]
        bundle = ranking["bundle"]
        return {
            "epoch_version": spec.epoch_version,
            "dispatch_id": dispatch_id,
            "counters": bundle.counters.to_dict(),
            "recommendations": [r.to_dict() for r in merged_final.recommendations],
            "ranking_signature": merged_final.ranking_signature,
            "total_offers": merged_final.total_offers,
            "total_weight": merged_final.total_weight,
            "weights": {
                "epoch_version": weights.epoch_version,
                "step_index": weights.step_index,
                "lock_gen": weights.lock_gen,
                "coef_vector": list(weights.coef_vector),
                "intercept": weights.intercept,
            },
            "surge_arbiter": {
                "isolated_voyages": list(arbiter_rep.isolated_voyages),
                "dampened_voyages": list(arbiter_rep.dampened_voyages),
                "preserved_heavy_duty_skus": list(arbiter_rep.preserved_heavy_duty_skus),
                "rejected_understrength_skus": list(arbiter_rep.rejected_understrength_skus),
                "dispatch_approved": arbiter_rep.dispatch_approved,
            },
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
        with self._score_lock:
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

    # ------------------------------------------------------------------
    # 多船并发报价编排门面：全部委托给 fleet_quote.FleetQuoteHub
    # （沿用 score_dispatch / preview_ranking 现有评分入口，不另起评分核）
    # ------------------------------------------------------------------

    def create_quote_round(self, **kwargs: object) -> dict[str, object]:
        return self.fleet.create_round(**kwargs).to_dict()

    def submit_quote_segment(self, **kwargs: object) -> dict[str, object]:
        return self.fleet.submit_segment(**kwargs).to_dict()

    def get_quote_round(self, round_id: str) -> dict[str, object]:
        return self.fleet.get_round_dict(round_id)

    def get_ship_board(self, round_id: str, ship_id: str, *, persist: bool = False) -> dict[str, object]:
        return self.fleet.get_board_dict(round_id, ship_id, persist=persist)

    def evaluate_quote_publication(self, round_id: str) -> dict[str, object]:
        return self.fleet.evaluate_publication(round_id).to_dict()

    def publish_quote_due(self, round_id: str, **kwargs: object) -> dict[str, object]:
        return self.fleet.publish_due(round_id, **kwargs)

    def settle_quote_round(self, round_id: str, **kwargs: object) -> dict[str, object]:
        return self.fleet.settle_round(round_id, **kwargs).to_dict()

    def resume_quote_round(self, round_id: str, **kwargs: object) -> dict[str, object]:
        return self.fleet.resume_round(round_id, **kwargs).to_dict()

    def fleet_concurrency_bench(self, **kwargs: object) -> dict[str, object]:
        from winchrope_rec.fleet_quote.bench import FleetConcurrencyBench

        return FleetConcurrencyBench().run(**kwargs).to_dict()
