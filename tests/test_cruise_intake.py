"""M1 cruise_intake 单元测试：空档位掩码、未来时间窗拦截、撤回过滤与规范排序。"""

from __future__ import annotations

import math
import unittest

from winchrope_rec.cruise_intake.service import CruiseIntakeService
from winchrope_rec.vessel_ledger.contracts import ScoringEpochSpec
from winchrope_rec.vessel_ledger.service import VesselLedgerService


def _ledger() -> VesselLedgerService:
    svc = VesselLedgerService(":memory:")
    svc.put_epoch_spec(
        ScoringEpochSpec(
            epoch_version=1,
            fleet_profile="intake-fleet",
            horizon_ts=1736294400,
            window_depth_sec=7200,
            scaler_anchors={},
            base_lr=0.05,
            lr_decay=0.05,
            clip_radius=2.0,
            surge_wave_limit_m=4.8,
            min_breaking_load_kn=185.0,
            heavy_duty_classes=["DEEP-GRAB-ULTRA"],
        )
    )
    return svc


def _offer(sku: str, ts: int, voyage: str = "VOY-PAC-01", active: bool = True) -> dict[str, object]:
    return {
        "rope_sku": sku,
        "voyage_id": voyage,
        "duty_class": "SYNTH-ARMOR-HD",
        "recorded_ts": ts,
        "breaking_load_kn": 280.0,
        "weight_buoyancy_ratio": 1.22,
        "bend_fatigue_cycles": 20500.0,
        "torque_balance_idx": 0.92,
        "wave_height_m": 2.6,
        "match_label": 0.89,
        "slot_active": active,
    }


class TestCruiseIntakeService(unittest.TestCase):
    def test_future_and_expired_offers_are_dropped_by_horizon_window(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        intake = CruiseIntakeService(ledger)
        rows = [
            _offer("WR-OK-1", 1736294400),
            _offer("WR-OK-2", 1736290000),
            _offer("WR-FUTURE", 1736294401),
            _offer("WR-EXPIRED", 1736280000),
        ]
        bundle = intake.collect_cruise_batch("d-win", rows, epoch_version=1, slice_size=2)
        self.assertEqual(bundle.counters.kept_count, 2)
        self.assertEqual(bundle.counters.future_ts_count, 1)
        self.assertEqual(bundle.counters.expired_ts_count, 1)

    def test_empty_drum_slots_have_zero_contribution(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        intake = CruiseIntakeService(ledger)
        base = [_offer("WR-A", 1736292000), _offer("WR-B", 1736292100)]
        padded = intake.pad_empty_drum_slots(base, extra_slots=5)
        bundle = intake.collect_cruise_batch("d-pad", padded, epoch_version=1, slice_size=2)
        self.assertEqual(bundle.counters.kept_count, 2)
        self.assertEqual(bundle.counters.inactive_slot_count, 5)

    def test_retracted_voyage_offers_are_filtered_out(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        ledger.retract_voyage("VOY-STORM-9", epoch_version=1, memo="late_retract")
        intake = CruiseIntakeService(ledger)
        rows = [
            _offer("WR-KEEP", 1736292000, voyage="VOY-PAC-01"),
            _offer("WR-DROP", 1736292000, voyage="VOY-STORM-9"),
        ]
        bundle = intake.collect_cruise_batch("d-ret", rows, epoch_version=1, slice_size=2)
        self.assertEqual(bundle.counters.kept_count, 1)
        self.assertEqual(bundle.counters.retracted_voyage_count, 1)
        self.assertEqual(bundle.slices[0].offers[0].rope_sku, "WR-KEEP")

    def test_canonical_sorting_produces_same_order_for_permuted_inputs(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        intake = CruiseIntakeService(ledger)
        rows = [
            _offer("WR-Z", 1736292000, voyage="VOY-PAC-01"),
            _offer("WR-A", 1736292000, voyage="VOY-IND-02"),
            _offer("WR-B", 1736292000, voyage="VOY-PAC-01"),
        ]
        b1 = intake.collect_cruise_batch("d1", rows, epoch_version=1, slice_size=2)
        b2 = intake.collect_cruise_batch("d2", list(reversed(rows)), epoch_version=1, slice_size=2)
        skus_1 = [o.rope_sku for s in b1.slices for o in s.offers]
        skus_2 = [o.rope_sku for s in b2.slices for o in s.offers]
        self.assertEqual(skus_1, ["WR-A", "WR-B", "WR-Z"])
        self.assertEqual(skus_1, skus_2)

    def test_corrupted_non_finite_metrics_are_excluded(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        intake = CruiseIntakeService(ledger)
        bad = _offer("WR-NAN", 1736292000)
        bad["breaking_load_kn"] = math.nan
        bundle = intake.collect_cruise_batch("d-nan", [bad, _offer("WR-OK", 1736292000)], epoch_version=1)
        self.assertEqual(bundle.counters.corrupted_numeric_count, 1)
        self.assertEqual(bundle.counters.kept_count, 1)

    def test_invalid_slice_size_raises_value_error(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        intake = CruiseIntakeService(ledger)
        with self.assertRaises(ValueError):
            intake.collect_cruise_batch("d-bad", [], epoch_version=1, slice_size=0)


if __name__ == "__main__":
    unittest.main()
