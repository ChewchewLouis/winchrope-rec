"""多船并发缆绳报价编排子包契约：报价轮次、分段账、船榜、发布裁决与压测报告。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class QuoteRoundNotFound(KeyError):
    """报价轮次不存在。"""

    def __init__(self, round_id: str) -> None:
        self.round_id = round_id
        super().__init__(f"quote round not found: {round_id}")


class QuoteSegmentConflict(RuntimeError):
    """同一 segment_id 以不同 checksum 重复提报（分段幂等冲突）。"""

    def __init__(self, round_id: str, segment_id: str, existing_checksum: str, incoming_checksum: str) -> None:
        self.round_id = round_id
        self.segment_id = segment_id
        self.existing_checksum = existing_checksum
        self.incoming_checksum = incoming_checksum
        super().__init__(
            f"quote segment conflict: round={round_id} segment={segment_id} "
            f"existing={existing_checksum} incoming={incoming_checksum}"
        )


class QuoteRoundClosed(RuntimeError):
    """轮次已封存或已发布终榜，拒绝再接新分段（迟到补报价需开新一轮或走撤回）。"""

    def __init__(self, round_id: str, status: str) -> None:
        self.round_id = round_id
        self.status = status
        super().__init__(f"quote round {round_id} is closed (status={status}); open a new round for late quotes")


@dataclass
class PublicationPolicy:
    """榜单发布时机策略。

    - ``early_provisional``：某船自身分段收齐后立即发其预览榜（避免等齐全船队耽误备船）。
    - ``quiet_window_sec``：有数据后等待的到达静默窗；0 表示不额外等待。
    - ``max_wait_sec``：从轮次创建起的最长等待，超时按部分报价发高翻榜风险预览。
    - ``flip_risk_hold_threshold``：翻榜风险高于该阈值时仅 HOLD 不发预览（默认 1.0 不拦截）。
    """

    early_provisional: bool = True
    quiet_window_sec: float = 0.0
    max_wait_sec: float | None = None
    flip_risk_hold_threshold: float = 1.0
    slice_size: int = 4

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> "PublicationPolicy":
        if not raw:
            return cls()
        return cls(
            early_provisional=bool(raw.get("early_provisional", True)),
            quiet_window_sec=float(raw.get("quiet_window_sec", 0.0)),
            max_wait_sec=None if raw.get("max_wait_sec") is None else float(raw["max_wait_sec"]),
            flip_risk_hold_threshold=float(raw.get("flip_risk_hold_threshold", 1.0)),
            slice_size=int(raw.get("slice_size", 4)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "early_provisional": self.early_provisional,
            "quiet_window_sec": self.quiet_window_sec,
            "max_wait_sec": self.max_wait_sec,
            "flip_risk_hold_threshold": self.flip_risk_hold_threshold,
            "slice_size": self.slice_size,
        }


@dataclass
class QuoteRoundRecord:
    """一个报价轮次的持久化状态与轮次锚定权重。"""

    round_id: str
    epoch_version: int
    status: str = "OPEN"  # OPEN | SETTLED | CLOSED
    sealed: bool = False
    expected_ships: list[str] = field(default_factory=list)
    policy: PublicationPolicy = field(default_factory=PublicationPolicy)
    anchor_lock_gen: int = 0
    anchor_step_index: int = 0
    anchor_coef: list[float] = field(default_factory=list)
    anchor_intercept: float = 0.04
    created_ts: float = 0.0
    updated_ts: float = 0.0
    final_dispatch_id: str | None = None
    final_ckpt_tag: str | None = None
    final_lock_gen: int | None = None
    final_signature: str | None = None
    final_coef: list[float] | None = None
    final_intercept: float | None = None

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> "QuoteRoundRecord":
        return cls(
            round_id=str(row["round_id"]),
            epoch_version=int(row["epoch_version"]),
            status=str(row["status"]),
            sealed=bool(row["sealed"]),
            expected_ships=list(row.get("expected_ships", [])),
            policy=PublicationPolicy.from_dict(row.get("policy")),
            anchor_lock_gen=int(row.get("anchor_lock_gen", 0)),
            anchor_step_index=int(row.get("anchor_step_index", 0)),
            anchor_coef=list(row.get("anchor_coef", [])),
            anchor_intercept=float(row.get("anchor_intercept", 0.04)),
            created_ts=float(row.get("created_ts", 0.0)),
            updated_ts=float(row.get("updated_ts", 0.0)),
            final_dispatch_id=row.get("final_dispatch_id"),
            final_ckpt_tag=row.get("final_ckpt_tag"),
            final_lock_gen=None if row.get("final_lock_gen") is None else int(row["final_lock_gen"]),
            final_signature=row.get("final_signature"),
            final_coef=None if row.get("final_coef") is None else list(row["final_coef"]),
            final_intercept=None if row.get("final_intercept") is None else float(row["final_intercept"]),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "round_id": self.round_id,
            "epoch_version": self.epoch_version,
            "status": self.status,
            "sealed": self.sealed,
            "expected_ships": list(self.expected_ships),
            "policy": self.policy.to_dict(),
            "anchor": {
                "lock_gen": self.anchor_lock_gen,
                "step_index": self.anchor_step_index,
                "coef_vector": list(self.anchor_coef),
                "intercept": self.anchor_intercept,
            },
            "created_ts": self.created_ts,
            "updated_ts": self.updated_ts,
            "final": {
                "dispatch_id": self.final_dispatch_id,
                "ckpt_tag": self.final_ckpt_tag,
                "lock_gen": self.final_lock_gen,
                "ranking_signature": self.final_signature,
                "coef_vector": None if self.final_coef is None else list(self.final_coef),
                "intercept": self.final_intercept,
            },
        }


@dataclass
class ShipAccount:
    """单船在本轮的分段落账汇总。"""

    round_id: str
    ship_id: str
    segment_count: int = 0
    offer_count: int = 0
    total_segments: int | None = None
    complete: bool = False
    duplicate_segments: int = 0
    last_segment_id: str | None = None
    last_arrival_ts: float = 0.0
    segment_ids: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "round_id": self.round_id,
            "ship_id": self.ship_id,
            "segment_count": self.segment_count,
            "offer_count": self.offer_count,
            "total_segments": self.total_segments,
            "complete": self.complete,
            "duplicate_segments": self.duplicate_segments,
            "last_segment_id": self.last_segment_id,
            "last_arrival_ts": self.last_arrival_ts,
            "segment_ids": list(self.segment_ids),
        }


@dataclass
class ShipBoard:
    """单船配型榜（预览或终榜），行序列与整批规范排序同键。"""

    round_id: str
    ship_id: str
    kind: str  # LIVE | PROVISIONAL | FINAL
    epoch_version: int
    rows: list[dict[str, Any]] = field(default_factory=list)
    ranking_signature: str = ""
    offer_count: int = 0
    counters: dict[str, int] = field(default_factory=dict)
    weights: dict[str, Any] = field(default_factory=dict)
    surge: dict[str, Any] = field(default_factory=dict)
    generated_ts: float = 0.0
    publication: dict[str, Any] | None = None

    def top_sku(self) -> str:
        return self.rows[0]["rope_sku"] if self.rows else ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "round_id": self.round_id,
            "ship_id": self.ship_id,
            "board_kind": self.kind,
            "epoch_version": self.epoch_version,
            "offer_count": self.offer_count,
            "top_rope_sku": self.top_sku(),
            "ranking_signature": self.ranking_signature,
            "rows": list(self.rows),
            "counters": dict(self.counters),
            "weights": dict(self.weights),
            "surge": dict(self.surge),
            "generated_ts": self.generated_ts,
            "publication": None if self.publication is None else dict(self.publication),
        }


@dataclass
class PublicationDecision:
    """发布时机裁决：系统自行决定发什么、何时发，并给出可审计缘由与翻榜风险。"""

    decision: str  # PUBLISH_FINAL | PUBLISH_PROVISIONAL | HOLD | NO_DATA
    scope: str  # FLEET | SHIP | NONE
    targets: list[str] = field(default_factory=list)
    reason_code: str = ""
    reason: str = ""
    flip_risk: float = 0.0
    confidence: float = 0.0
    round_id: str = ""
    now_ts: float = 0.0
    accounts: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision": self.decision,
            "scope": self.scope,
            "targets": list(self.targets),
            "reason_code": self.reason_code,
            "reason": self.reason,
            "flip_risk": round(float(self.flip_risk), 6),
            "confidence": round(float(self.confidence), 6),
            "round_id": self.round_id,
            "now_ts": self.now_ts,
            "accounts": list(self.accounts),
        }


@dataclass
class QuoteSubmissionResult:
    """分段提报结果：落账记录、船账、幂等标记与可选的当前船榜。"""

    round: QuoteRoundRecord
    segment: dict[str, Any]
    account: ShipAccount
    duplicate: bool = False
    board: ShipBoard | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "round_id": self.round.round_id,
            "round_status": self.round.status,
            "segment": {
                "segment_id": self.segment["segment_id"],
                "ship_id": self.segment["ship_id"],
                "segment_seq": self.segment["segment_seq"],
                "total_segments": self.segment["total_segments"],
                "ship_complete": self.segment["ship_complete"],
                "checksum": self.segment["checksum"],
                "offer_count": self.segment["offer_count"],
                "duplicate_replay": self.duplicate,
            },
            "account": self.account.to_dict(),
            "board": None if self.board is None else self.board.to_dict(),
        }


@dataclass
class FleetSettlement:
    """轮次权威整批结算产物：沿用 score_dispatch 一次整批评分 + 各船终榜投影。"""

    round: QuoteRoundRecord
    score_result: dict[str, Any]
    fleet_board: dict[str, Any]
    ship_boards: dict[str, ShipBoard]
    dispatch_id: str
    replayed: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "round_id": self.round.round_id,
            "dispatch_id": self.dispatch_id,
            "replayed_token": self.replayed,
            "final": self.round.to_dict()["final"],
            "fleet_board": dict(self.fleet_board),
            "ship_boards": {sid: b.to_dict() for sid, b in self.ship_boards.items()},
            "score_summary": {
                "ckpt_tag": self.score_result.get("ckpt_tag"),
                "lock_gen": self.score_result.get("lock_gen"),
                "step_index": self.score_result.get("step_index"),
                "ranking_signature": self.score_result.get("ranking_signature"),
                "counters": self.score_result.get("counters"),
                "step_outcome": self.score_result.get("step_outcome"),
                "surge_arbiter": self.score_result.get("surge_arbiter"),
                "verification": self.score_result.get("verification"),
            },
        }


@dataclass
class ResumeReport:
    """重启接续结果：从持久化分段重建的船账与榜单。"""

    round: QuoteRoundRecord
    recovered_segments: int
    recovered_offers: int
    accounts: dict[str, ShipAccount]
    boards: dict[str, ShipBoard]
    final_publications: list[dict[str, Any]]
    settled: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "round": self.round.to_dict(),
            "recovered_segments": self.recovered_segments,
            "recovered_offers": self.recovered_offers,
            "settled": self.settled,
            "accounts": {sid: a.to_dict() for sid, a in self.accounts.items()},
            "boards": {sid: b.to_dict() for sid, b in self.boards.items()},
            "final_publications": list(self.final_publications),
        }


@dataclass
class BatchEquivalenceReport:
    """并发/续跑轮次与同负载串行整批的排序、权重一致性对账。"""

    round_id: str
    equivalent: bool
    ranking_identical: bool
    weight_max_drift: float
    score_max_drift: float
    concurrent_signature: str
    serial_signature: str
    concurrent_top: list[str] = field(default_factory=list)
    serial_top: list[str] = field(default_factory=list)
    detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "round_id": self.round_id,
            "equivalent": self.equivalent,
            "ranking_identical": self.ranking_identical,
            "weight_max_drift": self.weight_max_drift,
            "score_max_drift": self.score_max_drift,
            "concurrent_signature": self.concurrent_signature,
            "serial_signature": self.serial_signature,
            "concurrent_top": list(self.concurrent_top),
            "serial_top": list(self.serial_top),
            "detail": dict(self.detail),
        }


@dataclass
class FleetBenchReport:
    """多船并发压测 vs 同负载串行整批的耗时/峰值内存比值与等价结论。

    时间口径分两段：
    - ``intake_boards_ratio``：多船线程并发分段落账 + 各船出榜（并发压测本体）
      对比同负载一次串行 ``score_dispatch`` 整批；这是任务 2x 闸门的时间口径。
    - ``end_to_end_ratio``：在并发段之后再加唯一一次权威整批结算（与串行基线同构的
      现有评分入口提交），用于观测完整特性的总开销。
    """

    ships: int
    segments_per_ship: int
    offers_per_segment: int
    total_offers: int
    serial_elapsed_ms: float
    serial_peak_kb: float
    concurrent_intake_boards_ms: float
    concurrent_settle_ms: float
    concurrent_elapsed_ms: float
    concurrent_peak_kb: float
    intake_boards_ratio: float
    end_to_end_ratio: float
    memory_ratio: float
    within_time_2x: bool
    within_memory_2x: bool
    within_two_x: bool
    equivalence: dict[str, Any]
    serial_rss_max_kb: float = 0.0
    concurrent_rss_max_kb: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "workload": {
                "ships": self.ships,
                "segments_per_ship": self.segments_per_ship,
                "offers_per_segment": self.offers_per_segment,
                "total_offers": self.total_offers,
            },
            "serial_whole_batch": {
                "elapsed_ms": round(self.serial_elapsed_ms, 3),
                "peak_kb": round(self.serial_peak_kb, 2),
                "rss_max_kb": round(self.serial_rss_max_kb, 2),
            },
            "concurrent_fleet": {
                "intake_boards_ms": round(self.concurrent_intake_boards_ms, 3),
                "settle_ms": round(self.concurrent_settle_ms, 3),
                "end_to_end_ms": round(self.concurrent_elapsed_ms, 3),
                "peak_kb": round(self.concurrent_peak_kb, 2),
                "rss_max_kb": round(self.concurrent_rss_max_kb, 2),
            },
            "ratios": {
                "concurrent_intake_boards_over_serial": round(self.intake_boards_ratio, 4),
                "concurrent_end_to_end_over_serial": round(self.end_to_end_ratio, 4),
                "peak_memory_concurrent_over_serial": round(self.memory_ratio, 4),
                "limit": 2.0,
            },
            "gates": {
                "within_time_2x": self.within_time_2x,
                "within_memory_2x": self.within_memory_2x,
                "within_two_x": self.within_two_x,
            },
            "equivalence": self.equivalence,
        }
