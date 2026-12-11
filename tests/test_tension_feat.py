"""M2 tension_feat 单元测试：大偏置稳定矩、极端量级保护、零方差兜底与方向对齐。"""

from __future__ import annotations

import math
import unittest

from winchrope_rec.cruise_intake.service import CruiseIntakeService
from winchrope_rec.tension_feat.service import TensionFeatService
from winchrope_rec.vessel_ledger.contracts import ScoringEpochSpec
from winchrope_rec.vessel_ledger.service import VesselLedgerService


def _ledger(zero_width: bool = False) -> VesselLedgerService:
    svc = VesselLedgerService(":memory:")
    svc.put_epoch_spec(
        ScoringEpochSpec(
            epoch_version=1,
            fleet_profile="feat-fleet",
            horizon_ts=1736294400,
            window_depth_sec=86400,
            scaler_anchors={
                "breaking_load_kn": {"shift": 260.0, "width": 0.0 if zero_width else 45.0},
                "weight_buoyancy_ratio": {"shift": 1.35, "width": 0.25},
                "bend_fatigue_cycles": {"shift": 18000.0, "width": 3500.0},
                "torque_balance_idx": {"shift": 0.88, "width": 0.07},
            },
            base_lr=0.055,
            lr_decay=0.08,
            clip_radius=2.2,
            surge_wave_limit_m=4.8,
            min_breaking_load_kn=185.0,
            heavy_duty_classes=["DEEP-GRAB-ULTRA"],
        )
    )
    return svc


class TestTensionFeatService(unittest.TestCase):
    def test_huge_offset_series_computes_exact_variance_without_cancellation(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        feat = TensionFeatService(ledger)
        vals = [1e9 + 1.0, 1e9 + 2.0, 1e9 + 3.0, 1e9 + 4.0]
        summary = feat.stable_series_moments("breaking_load_kn", vals)
        self.assertAlmostEqual(summary.mean, 1e9 + 2.5, places=6)
        self.assertAlmostEqual(summary.variance, 1.25, places=9)
        self.assertFalse(summary.zero_var_fallback)

    def test_extreme_scales_rescale_safely_without_overflow(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        feat = TensionFeatService(ledger)
        hi = feat.stable_series_moments("hi_metric", [1e120, 2e120, 3e120])
        lo = feat.stable_series_moments("lo_metric", [1e-120, 2e-120, 3e-120])
        self.assertTrue(hi.magnitude_rescaled)
        self.assertTrue(math.isfinite(hi.mean))
        self.assertTrue(math.isfinite(hi.stdev))
        self.assertTrue(lo.magnitude_rescaled)
        self.assertTrue(math.isfinite(lo.mean))

    def test_zero_width_anchor_and_constant_series_fallback_to_unit_scale(self) -> None:
        ledger = _ledger(zero_width=True)
        self.addCleanup(ledger.close)
        feat = TensionFeatService(ledger)
        plan = feat.load_scaler_plan(1)
        self.assertIn("breaking_load_kn", plan.zero_width_guarded)
        self.assertEqual(plan.widths[0], 1.0)

        const = feat.stable_series_moments("flat", [260.0, 260.0, 260.0])
        self.assertTrue(const.zero_var_fallback)
        self.assertEqual(const.stdev, 1.0)

    def test_weight_buoyancy_ratio_is_sign_inverted_so_lighter_scores_higher(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        intake = CruiseIntakeService(ledger)
        feat = TensionFeatService(ledger)
        rows = [
            {
                "rope_sku": "WR-LIGHT",
                "voyage_id": "VOY-1",
                "recorded_ts": 1736290000,
                "breaking_load_kn": 260.0,
                "weight_buoyancy_ratio": 1.10,
                "bend_fatigue_cycles": 18000.0,
                "torque_balance_idx": 0.88,
                "match_label": 0.9,
            },
            {
                "rope_sku": "WR-HEAVY",
                "voyage_id": "VOY-1",
                "recorded_ts": 1736290000,
                "breaking_load_kn": 260.0,
                "weight_buoyancy_ratio": 1.60,
                "bend_fatigue_cycles": 18000.0,
                "torque_balance_idx": 0.88,
                "match_label": 0.6,
            },
        ]
        bundle = intake.collect_cruise_batch("d-sign", rows, epoch_version=1, slice_size=2)
        scaled = feat.scale_bundle(bundle)[0].offers
        by_sku = {o.rope_sku: o.feature_vec for o in scaled}
        self.assertGreater(by_sku["WR-LIGHT"][1], 0.0)
        self.assertLess(by_sku["WR-HEAVY"][1], 0.0)

    def test_versioned_scaling_is_invariant_to_slice_size(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        intake = CruiseIntakeService(ledger)
        feat = TensionFeatService(ledger)
        rows = [
            {
                "rope_sku": f"WR-{i}",
                "voyage_id": "VOY-1",
                "recorded_ts": 1736290000 + i * 30,
                "breaking_load_kn": 240.0 + 15.0 * i,
                "weight_buoyancy_ratio": 1.45 - 0.08 * i,
                "bend_fatigue_cycles": 16000.0 + 1500.0 * i,
                "torque_balance_idx": 0.85 + 0.02 * i,
                "match_label": 0.75,
            }
            for i in range(4)
        ]
        b1 = intake.collect_cruise_batch("d1", rows, epoch_version=1, slice_size=1)
        b4 = intake.collect_cruise_batch("d4", rows, epoch_version=1, slice_size=4)
        v1 = [o.feature_vec for s in feat.scale_bundle(b1) for o in s.offers]
        v4 = [o.feature_vec for s in feat.scale_bundle(b4) for o in s.offers]
        self.assertEqual(v1, v4)

    def test_safe_scale_values_masks_sentinels_and_non_finite(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        feat = TensionFeatService(ledger)
        out = feat.safe_scale_values([260.0, -8888.0, math.nan, 305.0], shift=260.0, width=45.0)
        self.assertEqual(out, [0.0, 0.0, 0.0, 1.0])

    def test_slice_epoch_mismatch_raises_value_error(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        spec1 = ledger.read_epoch_spec(1)
        ledger.put_epoch_spec(
            ScoringEpochSpec(
                epoch_version=2,
                fleet_profile="v2",
                horizon_ts=spec1.horizon_ts,
                window_depth_sec=spec1.window_depth_sec,
                scaler_anchors=spec1.scaler_anchors,
                base_lr=spec1.base_lr,
                lr_decay=spec1.lr_decay,
                clip_radius=spec1.clip_radius,
                surge_wave_limit_m=spec1.surge_wave_limit_m,
                min_breaking_load_kn=spec1.min_breaking_load_kn,
                heavy_duty_classes=spec1.heavy_duty_classes,
            )
        )
        intake = CruiseIntakeService(ledger)
        feat = TensionFeatService(ledger)
        bundle = intake.collect_cruise_batch(
            "d-m",
            [
                {
                    "rope_sku": "WR-1",
                    "voyage_id": "VOY-1",
                    "recorded_ts": 1736290000,
                    "breaking_load_kn": 260.0,
                    "weight_buoyancy_ratio": 1.35,
                    "bend_fatigue_cycles": 18000.0,
                    "torque_balance_idx": 0.88,
                    "match_label": 0.8,
                }
            ],
            epoch_version=1,
        )
        plan_v2 = feat.load_scaler_plan(2)
        with self.assertRaises(ValueError):
            feat.scale_slice(bundle.slices[0], plan_v2)


if __name__ == "__main__":
    unittest.main()
