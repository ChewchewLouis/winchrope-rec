"""M1 航次缆绳候选微批接入契约定义。"""

from __future__ import annotations

from dataclasses import dataclass

ROPE_METRIC_KEYS = (
    "breaking_load_kn",
    "weight_buoyancy_ratio",
    "bend_fatigue_cycles",
    "torque_balance_idx",
)


@dataclass
class RopeOffer:
    """单条科考航次抓斗采样绞车缆绳配型候选记录。"""

    rope_sku: str
    voyage_id: str
    duty_class: str
    recorded_ts: int
    breaking_load_kn: float
    weight_buoyancy_ratio: float
    bend_fatigue_cycles: float
    torque_balance_idx: float
    wave_height_m: float
    match_label: float
    slot_active: bool = True
    epoch_version: int = 1

    def canonical_tuple(self) -> tuple[str, str]:
        return (self.voyage_id, self.rope_sku)

    def raw_metrics(self) -> list[float]:
        return [
            self.breaking_load_kn,
            self.weight_buoyancy_ratio,
            self.bend_fatigue_cycles,
            self.torque_balance_idx,
        ]


@dataclass
class RopeSlice:
    """微批切分后的有效缆绳候选切片。"""

    slice_id: int
    epoch_version: int
    horizon_ts: int
    offers: list[RopeOffer]
    empty_tail_slots: int = 0


@dataclass
class CruiseFilterCounters:
    """航次接入阶段的掩码、时间窗与撤回剔除统计。"""

    incoming_count: int
    kept_count: int
    inactive_slot_count: int
    future_ts_count: int
    expired_ts_count: int
    retracted_voyage_count: int
    corrupted_numeric_count: int

    def to_dict(self) -> dict[str, int]:
        return {
            "incoming_count": self.incoming_count,
            "kept_count": self.kept_count,
            "inactive_slot_count": self.inactive_slot_count,
            "future_ts_count": self.future_ts_count,
            "expired_ts_count": self.expired_ts_count,
            "retracted_voyage_count": self.retracted_voyage_count,
            "corrupted_numeric_count": self.corrupted_numeric_count,
        }


@dataclass
class CruiseBatchBundle:
    """接入模块产出的规范排序微批切片集合。"""

    dispatch_id: str
    epoch_version: int
    horizon_ts: int
    slices: list[RopeSlice]
    counters: CruiseFilterCounters
