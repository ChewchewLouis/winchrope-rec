"""M7 缆绳推荐一致性对账、五态等价对拍与基准评测契约定义。"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class ModeSnapshotRow:
    """单个微批运行模式下的推荐序列与参数步进快照。"""

    mode_label: str
    slice_count: int
    kept_offers: int
    mean_loss: float
    coef_after: list[float]
    intercept_after: float
    recommended_skus: list[str]
    ranking_signature: str

    def to_dict(self) -> dict[str, object]:
        return {
            "mode_label": self.mode_label,
            "slice_count": self.slice_count,
            "kept_offers": self.kept_offers,
            "mean_loss": self.mean_loss,
            "coef_after": list(self.coef_after),
            "intercept_after": self.intercept_after,
            "recommended_skus": list(self.recommended_skus),
            "ranking_signature": self.ranking_signature,
        }


@dataclass
class FiveModeEquivalenceReport:
    """五种批形态下的排序列表与梯度参数等价性对拍报告。"""

    epoch_version: int
    tolerance: float
    equivalent: bool
    ranking_identical: bool
    max_coef_drift: float
    max_loss_drift: float
    rows: list[ModeSnapshotRow] = field(default_factory=list)


@dataclass
class DispatchVerifyReport:
    """单次批次调度前后的推荐一致性与检查点账实对账报告。"""

    dispatch_id: str
    epoch_version: int
    ckpt_tag: str
    kept_offers: int
    dropped_offers: int
    top_rope_sku: str
    mean_margin_loss: float
    coef_delta_norm: float
    verified: bool
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return {
            "dispatch_id": self.dispatch_id,
            "epoch_version": self.epoch_version,
            "ckpt_tag": self.ckpt_tag,
            "kept_offers": self.kept_offers,
            "dropped_offers": self.dropped_offers,
            "top_rope_sku": self.top_rope_sku,
            "mean_margin_loss": self.mean_margin_loss,
            "coef_delta_norm": self.coef_delta_norm,
            "verified": self.verified,
            "warnings": list(self.warnings),
        }


@dataclass
class ThroughputBenchStats:
    """O(N) 吞吐、P95 批延迟与峰值内存统计。"""

    items_per_batch: int
    batches: int
    total_offers: int
    elapsed_ms: float
    offers_per_sec: float
    p95_batch_ms: float
    peak_kb: float
    linear_ratio_2x: float

    def to_dict(self) -> dict[str, object]:
        return {
            "items_per_batch": self.items_per_batch,
            "batches": self.batches,
            "total_offers": self.total_offers,
            "elapsed_ms": self.elapsed_ms,
            "offers_per_sec": self.offers_per_sec,
            "p95_batch_ms": self.p95_batch_ms,
            "peak_kb": self.peak_kb,
            "linear_ratio_2x": self.linear_ratio_2x,
        }
