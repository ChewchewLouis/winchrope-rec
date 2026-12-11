"""``winchrope_rec.fleet`` 别名模块：主实现见 :mod:`winchrope_rec.fleet_quote`。"""

from __future__ import annotations

from winchrope_rec.fleet_quote.bench import FleetConcurrencyBench, generate_fleet_workload
from winchrope_rec.fleet_quote.contracts import (
    FleetBenchReport,
    FleetSettlement,
    PublicationDecision,
    PublicationPolicy,
    QuoteRoundClosed,
    QuoteRoundNotFound,
    QuoteRoundRecord,
    QuoteSegmentConflict,
    QuoteSubmissionResult,
    ResumeReport,
    ShipAccount,
    ShipBoard,
)
from winchrope_rec.fleet_quote.publication import classify_publication
from winchrope_rec.fleet_quote.service import FleetQuoteHub

FleetService = FleetQuoteHub

__all__ = [
    "FleetQuoteHub",
    "FleetService",
    "FleetConcurrencyBench",
    "FleetBenchReport",
    "FleetSettlement",
    "generate_fleet_workload",
    "PublicationPolicy",
    "PublicationDecision",
    "classify_publication",
    "QuoteRoundRecord",
    "QuoteRoundNotFound",
    "QuoteRoundClosed",
    "QuoteSegmentConflict",
    "QuoteSubmissionResult",
    "ResumeReport",
    "ShipAccount",
    "ShipBoard",
]
