"""排序分值及推荐列表一致性对账、五态等价对拍与 O(N) 基准门面。"""

from .contracts import (
    DispatchVerifyReport,
    FiveModeEquivalenceReport,
    ModeSnapshotRow,
    ThroughputBenchStats,
)
from .service import MatchVerifyService

__all__ = [
    "DispatchVerifyReport",
    "FiveModeEquivalenceReport",
    "MatchVerifyService",
    "ModeSnapshotRow",
    "ThroughputBenchStats",
]
