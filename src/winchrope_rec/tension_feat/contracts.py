"""M2 缆绳物理特征版本化平移缩放契约定义。"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class AnchorScalerPlan:
    """绑定航次评分版本的特征平移与缩放宽度表。"""

    epoch_version: int
    shifts: list[float]
    widths: list[float]
    signs: list[float]
    zero_width_guarded: list[str] = field(default_factory=list)


@dataclass
class ScaledRopeOffer:
    """单条归一化后的缆绳配型特征向量与工况元数据。"""

    rope_sku: str
    voyage_id: str
    duty_class: str
    epoch_version: int
    feature_vec: list[float]
    breaking_load_kn: float
    wave_height_m: float
    match_label: float
    offer_weight: float = 1.0

    def canonical_pair(self) -> tuple[str, str]:
        return (self.voyage_id, self.rope_sku)


@dataclass
class ScaledRopeSlice:
    """单个微批切片对应的缩放特征输出。"""

    slice_id: int
    epoch_version: int
    plan: AnchorScalerPlan
    offers: list[ScaledRopeOffer]


@dataclass
class SeriesMomentSummary:
    """大偏置与极端量级免疫的单序列二阶矩摘要。"""

    metric_key: str
    valid_n: int
    mean: float
    variance: float
    stdev: float
    zero_var_fallback: bool
    magnitude_rescaled: bool
