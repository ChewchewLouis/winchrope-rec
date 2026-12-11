"""M6 航次评分版本账本数据结构与异常契约。"""

from __future__ import annotations

from dataclasses import dataclass, field


class EpochLockError(RuntimeError):
    """航次检查点乐观锁序号冲突或回滚版本越界异常。"""

    def __init__(self, epoch_version: int, expected_gen: int, current_gen: int) -> None:
        self.epoch_version = epoch_version
        self.expected_gen = expected_gen
        self.current_gen = current_gen
        super().__init__(
            f"epoch v{epoch_version} lock mismatch: expected gen={expected_gen}, current gen={current_gen}"
        )


@dataclass
class ScoringEpochSpec:
    """缆绳配型排序版本策略配置。"""

    epoch_version: int
    fleet_profile: str
    horizon_ts: int
    window_depth_sec: int
    scaler_anchors: dict[str, dict[str, float]]
    base_lr: float
    lr_decay: float
    clip_radius: float
    surge_wave_limit_m: float
    min_breaking_load_kn: float
    heavy_duty_classes: list[str] = field(default_factory=list)


@dataclass
class VoyageCheckpoint:
    """已落盘的缆绳精排模型检查点快照。"""

    ckpt_tag: str
    epoch_version: int
    lock_gen: int
    step_index: int
    coef_vector: list[float]
    intercept: float
    seen_offers: int
    batch_checksum: str
    valid_flag: bool = True

    def to_dict(self) -> dict[str, object]:
        return {
            "ckpt_tag": self.ckpt_tag,
            "epoch_version": self.epoch_version,
            "lock_gen": self.lock_gen,
            "step_index": self.step_index,
            "coef_vector": list(self.coef_vector),
            "intercept": self.intercept,
            "seen_offers": self.seen_offers,
            "batch_checksum": self.batch_checksum,
            "valid_flag": self.valid_flag,
        }


@dataclass
class BatchIdempotencyToken:
    """批次幂等重放令牌。"""

    dispatch_id: str
    epoch_version: int
    batch_checksum: str
    ckpt_tag: str
    state: str


@dataclass
class SurgeHoldRecord:
    """恶劣涌浪降权或迟到航次撤回记录。"""

    voyage_id: str
    epoch_version: int
    hold_kind: str
    scale_factor: float
    retracted: bool
    memo: str

    def to_dict(self) -> dict[str, object]:
        return {
            "voyage_id": self.voyage_id,
            "epoch_version": self.epoch_version,
            "hold_kind": self.hold_kind,
            "scale_factor": self.scale_factor,
            "retracted": self.retracted,
            "memo": self.memo,
        }


@dataclass
class ParityLogEntry:
    """账本对账与操作日志行。"""

    log_id: int
    op_type: str
    epoch_version: int
    target_ref: str
    payload: dict[str, object]
