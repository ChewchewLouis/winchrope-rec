"""多船并发报价编排的便捷别名模块。

主实现位于 :mod:`winchrope_rec.fleet_quote`；本模块仅提供面向“报价中心/quote hub”
命名习惯的再导出，便于不同入口按名称引用。
"""

from __future__ import annotations

from winchrope_rec.fleet_quote.bench import FleetConcurrencyBench, generate_fleet_workload
from winchrope_rec.fleet_quote.contracts import (
    FleetBenchReport,
    PublicationDecision,
    PublicationPolicy,
    QuoteRoundClosed,
    QuoteRoundNotFound,
    QuoteSegmentConflict,
    ShipBoard,
    ShipAccount,
)
from winchrope_rec.fleet_quote.publication import classify_publication
from winchrope_rec.fleet_quote.service import FleetQuoteHub

# 语义化别名
QuoteHub = FleetQuoteHub
FleetQuoteCoordinator = FleetQuoteHub

__all__ = [
    "FleetQuoteHub",
    "QuoteHub",
    "FleetQuoteCoordinator",
    "FleetConcurrencyBench",
    "FleetBenchReport",
    "generate_fleet_workload",
    "PublicationPolicy",
    "PublicationDecision",
    "classify_publication",
    "QuoteRoundNotFound",
    "QuoteRoundClosed",
    "QuoteSegmentConflict",
    "ShipAccount",
    "ShipBoard",
]
