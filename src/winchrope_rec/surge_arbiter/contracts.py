"""M5 恶劣涌浪离群航次裁决与高载荷长尾保护契约定义。"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class VoyageRiskDecision:
    """单个航次海况分片的涌浪风险降权/隔离裁决。"""

    voyage_id: str
    max_wave_height_m: float
    offer_count: int
    action: str  # PASS | DAMPEN | ISOLATE
    scale_factor: float
    memo: str


@dataclass
class SurgeArbiterReport:
    """全批次航次涌浪风控与高载荷长尾缆绳保留汇总。"""

    epoch_version: int
    voyage_count: int
    isolated_voyages: list[str] = field(default_factory=list)
    dampened_voyages: list[str] = field(default_factory=list)
    preserved_heavy_duty_skus: list[str] = field(default_factory=list)
    rejected_understrength_skus: list[str] = field(default_factory=list)
    voyage_scale_map: dict[str, float] = field(default_factory=dict)
    sku_scale_map: dict[str, float] = field(default_factory=dict)
    voyage_decisions: list[VoyageRiskDecision] = field(default_factory=list)
    dispatch_approved: bool = True
