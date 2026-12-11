"""M3 多航次分片排序梯度归约与推荐列表契约定义。"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class RecommendedRopeRow:
    """单条绞车缆绳配型排序打分结果。"""

    rope_sku: str
    voyage_id: str
    duty_class: str
    match_score: float
    rounded_score: float
    breaking_load_kn: float
    wave_height_m: float
    match_label: float
    applied_weight: float

    def to_dict(self) -> dict[str, object]:
        return {
            "rope_sku": self.rope_sku,
            "voyage_id": self.voyage_id,
            "duty_class": self.duty_class,
            "match_score": round(self.match_score, 8),
            "rounded_score": self.rounded_score,
            "breaking_load_kn": self.breaking_load_kn,
            "wave_height_m": self.wave_height_m,
        }


@dataclass
class VoyageGradShard:
    """单个航次海况分片经规范键 math.fsum 累加后的精确梯度项。"""

    voyage_id: str
    epoch_version: int
    offer_count: int
    weight_terms: list[float]
    grad_coef_terms: list[list[float]]
    grad_intercept_terms: list[float]
    loss_terms: list[float]
    max_wave_height_m: float
    scored_rows: list[RecommendedRopeRow] = field(default_factory=list)
    shard_sig: str = ""

    def total_weight(self) -> float:
        import math
        return math.fsum(self.weight_terms)


@dataclass
class FusedDrumRanking:
    """全部航次分片合并后的精确均值梯度、损失与稳定推荐序列。"""

    epoch_version: int
    total_offers: int
    total_weight: float
    mean_grad_coef: list[float]
    mean_grad_intercept: float
    mean_margin_loss: float
    voyage_shards: list[VoyageGradShard]
    recommendations: list[RecommendedRopeRow]
    ranking_signature: str
