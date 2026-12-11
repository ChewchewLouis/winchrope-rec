"""M4 缆绳配型模型微批梯度累积与衰减步进契约定义。"""

from __future__ import annotations

from dataclasses import dataclass


class EpochBoundaryViolation(ValueError):
    """跨评分版本代次混入未对齐梯度分片时抛出。"""


@dataclass
class RopeModelWeights:
    """缆绳配型线性排序模型当前参数状态。"""

    epoch_version: int
    step_index: int
    coef_vector: list[float]
    intercept: float
    seen_offers: int
    lock_gen: int = 0


@dataclass
class PendingGradLedger:
    """尚未步进提交的精确梯度项缓冲快照。"""

    epoch_version: int
    pending_offers: int
    weight_total: float
    grad_coef_sum: list[float]
    grad_intercept_sum: float
    loss_total: float


@dataclass
class RopeStepOutcome:
    """完成一次裁剪与学习率衰减步进后的结果记录。"""

    epoch_version: int
    step_index: int
    ckpt_tag: str
    lock_gen: int
    applied_offers: int
    effective_lr: float
    mean_loss: float
    raw_grad_norm: float
    clipped_grad_norm: float
    was_clipped: bool
    coef_before: list[float]
    coef_after: list[float]
    intercept_before: float
    intercept_after: float
    replayed_token: bool = False

    def to_dict(self) -> dict[str, object]:
        return {
            "epoch_version": self.epoch_version,
            "step_index": self.step_index,
            "ckpt_tag": self.ckpt_tag,
            "lock_gen": self.lock_gen,
            "applied_offers": self.applied_offers,
            "effective_lr": self.effective_lr,
            "mean_loss": self.mean_loss,
            "raw_grad_norm": self.raw_grad_norm,
            "clipped_grad_norm": self.clipped_grad_norm,
            "was_clipped": self.was_clipped,
            "coef_before": list(self.coef_before),
            "coef_after": list(self.coef_after),
            "intercept_before": self.intercept_before,
            "intercept_after": self.intercept_after,
            "replayed_token": self.replayed_token,
        }
