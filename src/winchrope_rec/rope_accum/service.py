"""M4 缆绳配型精排模型微批 math.fsum 精确累积、学习率衰减与版本代次隔离服务。"""

from __future__ import annotations

import hashlib
import math
from typing import Sequence

from winchrope_rec.drum_combine.contracts import FusedDrumRanking
from winchrope_rec.vessel_ledger.contracts import ScoringEpochSpec, VoyageCheckpoint
from winchrope_rec.vessel_ledger.service import VesselLedgerService

from .contracts import (
    EpochBoundaryViolation,
    PendingGradLedger,
    RopeModelWeights,
    RopeStepOutcome,
)

BASE_COEF_VECTOR = [0.32, 0.24, 0.26, 0.22]
BASE_INTERCEPT = 0.04


class RopeAccumService:
    """跨微批收集精确梯度项，按步进序号计算衰减学习率并执行确定性裁剪落盘。"""

    def __init__(
        self,
        ledger: VesselLedgerService,
        init_coef: Sequence[float] = BASE_COEF_VECTOR,
        init_intercept: float = BASE_INTERCEPT,
    ) -> None:
        self._ledger = ledger
        self._init_coef = [float(x) for x in init_coef]
        self._init_intercept = float(init_intercept)
        self._epoch_guard: int | None = None
        self._offer_count = 0
        self._w_terms: list[float] = []
        self._gc_terms: list[list[float]] = [[], [], [], []]
        self._gi_terms: list[float] = []
        self._loss_terms: list[float] = []

    def fetch_model_weights(self, epoch_version: int) -> RopeModelWeights:
        head = self._ledger.head_checkpoint(epoch_version)
        if head is None:
            return RopeModelWeights(
                epoch_version=epoch_version,
                step_index=0,
                coef_vector=list(self._init_coef),
                intercept=self._init_intercept,
                seen_offers=0,
                lock_gen=0,
            )
        return RopeModelWeights(
            epoch_version=head.epoch_version,
            step_index=head.step_index,
            coef_vector=list(head.coef_vector),
            intercept=head.intercept,
            seen_offers=head.seen_offers,
            lock_gen=head.lock_gen,
        )

    def purge_pending(self, epoch_version: int | None = None) -> None:
        self._epoch_guard = epoch_version
        self._offer_count = 0
        self._w_terms = []
        self._gc_terms = [[], [], [], []]
        self._gi_terms = []
        self._loss_terms = []

    def sync_epoch_generation(self, epoch_version: int) -> bool:
        """评分版本变化时强制清空旧代次挂起梯度，避免跨版本污染。"""
        if self._epoch_guard is not None and self._epoch_guard != epoch_version:
            self.purge_pending(epoch_version)
            return True
        if self._epoch_guard is None:
            self._epoch_guard = epoch_version
        return False

    def stage_ranking_batch(
        self,
        fused: FusedDrumRanking,
        strict_epoch: bool = True,
    ) -> PendingGradLedger:
        if self._epoch_guard is not None and self._epoch_guard != fused.epoch_version:
            if strict_epoch:
                raise EpochBoundaryViolation(
                    f"rope accumulator bound to epoch v{self._epoch_guard}, received v{fused.epoch_version}"
                )
            self.purge_pending(fused.epoch_version)
        self._epoch_guard = fused.epoch_version

        for shard in sorted(fused.voyage_shards, key=lambda s: (s.voyage_id, s.shard_sig)):
            if shard.offer_count <= 0 or not shard.weight_terms:
                continue
            self._offer_count += shard.offer_count
            self._w_terms.extend(shard.weight_terms)
            for idx in range(4):
                self._gc_terms[idx].extend(shard.grad_coef_terms[idx])
            self._gi_terms.extend(shard.grad_intercept_terms)
            self._loss_terms.extend(shard.loss_terms)
        return self.pending_snapshot()

    def pending_snapshot(self) -> PendingGradLedger:
        return PendingGradLedger(
            epoch_version=self._epoch_guard or 0,
            pending_offers=self._offer_count,
            weight_total=math.fsum(self._w_terms),
            grad_coef_sum=[math.fsum(self._gc_terms[i]) for i in range(4)],
            grad_intercept_sum=math.fsum(self._gi_terms),
            loss_total=math.fsum(self._loss_terms),
        )

    def finalize_step(
        self,
        dispatch_id: str,
        batch_checksum: str,
        epoch_version: int,
        save_checkpoint: bool = True,
        expected_lock_gen: int | None = None,
    ) -> RopeStepOutcome:
        if save_checkpoint:
            token = self._ledger.lookup_batch_token(dispatch_id)
            if token is not None and token.batch_checksum == batch_checksum:
                ckpt = self._ledger.load_checkpoint(token.ckpt_tag)
                if ckpt is not None:
                    self.purge_pending(epoch_version)
                    return self._replay_outcome(ckpt)

        spec = self._ledger.read_epoch_spec(epoch_version)
        weights = self.fetch_model_weights(epoch_version)
        if self._epoch_guard not in (None, 0, epoch_version):
            raise EpochBoundaryViolation(
                f"pending epoch v{self._epoch_guard} does not match commit v{epoch_version}"
            )

        outcome = self._compute_update(weights, spec, dispatch_id, batch_checksum)
        if save_checkpoint:
            lock_expect = weights.lock_gen if expected_lock_gen is None else expected_lock_gen
            ckpt = VoyageCheckpoint(
                ckpt_tag=outcome.ckpt_tag,
                epoch_version=epoch_version,
                lock_gen=lock_expect,
                step_index=outcome.step_index,
                coef_vector=list(outcome.coef_after),
                intercept=outcome.intercept_after,
                seen_offers=weights.seen_offers + outcome.applied_offers,
                batch_checksum=batch_checksum,
                valid_flag=True,
            )
            try:
                written = self._ledger.write_checkpoint(
                    ckpt=ckpt,
                    expected_lock_gen=lock_expect,
                    dispatch_id=dispatch_id,
                )
            except Exception:
                self.purge_pending(epoch_version)
                raise
            outcome.lock_gen = written.lock_gen
            outcome.step_index = written.step_index
            outcome.ckpt_tag = written.ckpt_tag

        self.purge_pending(epoch_version)
        return outcome

    def simulate_sequence(
        self,
        fused_list: Sequence[FusedDrumRanking],
        epoch_version: int,
        dispatch_id: str,
        batch_checksum: str,
    ) -> RopeStepOutcome:
        """无副作用模拟多微批累积结果，用于五态重排等价核验。"""
        self.purge_pending(epoch_version)
        for item in fused_list:
            self.stage_ranking_batch(item, strict_epoch=True)
        return self.finalize_step(
            dispatch_id=dispatch_id,
            batch_checksum=batch_checksum,
            epoch_version=epoch_version,
            save_checkpoint=False,
        )

    @staticmethod
    def decayed_learning_rate(base_lr: float, lr_decay: float, step_index: int) -> float:
        return base_lr / (1.0 + max(0.0, lr_decay) * max(0, step_index))

    def _compute_update(
        self,
        weights: RopeModelWeights,
        spec: ScoringEpochSpec,
        dispatch_id: str,
        batch_checksum: str,
    ) -> RopeStepOutcome:
        eff_lr = self.decayed_learning_rate(spec.base_lr, spec.lr_decay, weights.step_index)
        tot_w = math.fsum(self._w_terms)
        if self._offer_count <= 0 or tot_w <= 0.0:
            tag = hashlib.sha256(
                f"empty:{spec.epoch_version}:{weights.step_index}:{dispatch_id}".encode("utf-8")
            ).hexdigest()[:16]
            return RopeStepOutcome(
                epoch_version=spec.epoch_version,
                step_index=weights.step_index,
                ckpt_tag=f"voy-{tag}",
                lock_gen=weights.lock_gen,
                applied_offers=0,
                effective_lr=eff_lr,
                mean_loss=0.0,
                raw_grad_norm=0.0,
                clipped_grad_norm=0.0,
                was_clipped=False,
                coef_before=list(weights.coef_vector),
                coef_after=list(weights.coef_vector),
                intercept_before=weights.intercept,
                intercept_after=weights.intercept,
                replayed_token=False,
            )

        mean_gc = [math.fsum(self._gc_terms[i]) / tot_w for i in range(4)]
        mean_gi = math.fsum(self._gi_terms) / tot_w
        mean_loss = math.fsum(self._loss_terms) / tot_w

        raw_norm = math.hypot(*mean_gc, mean_gi)
        radius = max(1e-9, spec.clip_radius)
        if raw_norm > radius:
            scale = radius / raw_norm
            used_gc = [g * scale for g in mean_gc]
            used_gi = mean_gi * scale
            clipped_norm = math.hypot(*used_gc, used_gi)
            clipped = True
        else:
            used_gc = mean_gc
            used_gi = mean_gi
            clipped_norm = raw_norm
            clipped = False

        next_coef = [weights.coef_vector[i] - eff_lr * used_gc[i] for i in range(4)]
        next_int = weights.intercept - eff_lr * used_gi
        next_step = weights.step_index + 1
        digest = hashlib.sha256(
            f"e{spec.epoch_version}:s{next_step}:{dispatch_id}:{batch_checksum}".encode("utf-8")
        ).hexdigest()[:16]

        return RopeStepOutcome(
            epoch_version=spec.epoch_version,
            step_index=next_step,
            ckpt_tag=f"voy-{digest}",
            lock_gen=weights.lock_gen,
            applied_offers=self._offer_count,
            effective_lr=eff_lr,
            mean_loss=mean_loss,
            raw_grad_norm=raw_norm,
            clipped_grad_norm=clipped_norm,
            was_clipped=clipped,
            coef_before=list(weights.coef_vector),
            coef_after=next_coef,
            intercept_before=weights.intercept,
            intercept_after=next_int,
            replayed_token=False,
        )

    @staticmethod
    def _replay_outcome(ckpt: VoyageCheckpoint) -> RopeStepOutcome:
        return RopeStepOutcome(
            epoch_version=ckpt.epoch_version,
            step_index=ckpt.step_index,
            ckpt_tag=ckpt.ckpt_tag,
            lock_gen=ckpt.lock_gen,
            applied_offers=0,
            effective_lr=0.0,
            mean_loss=0.0,
            raw_grad_norm=0.0,
            clipped_grad_norm=0.0,
            was_clipped=False,
            coef_before=list(ckpt.coef_vector),
            coef_after=list(ckpt.coef_vector),
            intercept_before=ckpt.intercept,
            intercept_after=ckpt.intercept,
            replayed_token=True,
        )
