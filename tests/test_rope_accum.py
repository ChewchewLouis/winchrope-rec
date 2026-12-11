"""M4 rope_accum 单元测试：微批累积等价、学习率衰减、版本代次隔离与冲突清理。"""

from __future__ import annotations

import math
import unittest

from winchrope_rec.cruise_intake.service import CruiseIntakeService
from winchrope_rec.drum_combine.service import DrumCombineService
from winchrope_rec.rope_accum.contracts import EpochBoundaryViolation
from winchrope_rec.rope_accum.service import RopeAccumService
from winchrope_rec.tension_feat.service import TensionFeatService
from winchrope_rec.vessel_ledger.contracts import EpochLockError, ScoringEpochSpec
from winchrope_rec.vessel_ledger.service import VesselLedgerService


def _ledger(clip_radius: float = 2.2) -> VesselLedgerService:
    svc = VesselLedgerService(":memory:")
    for ver in (1, 2):
        svc.put_epoch_spec(
            ScoringEpochSpec(
                epoch_version=ver,
                fleet_profile=f"accum-fleet-v{ver}",
                horizon_ts=1736294400,
                window_depth_sec=86400,
                scaler_anchors={
                    "breaking_load_kn": {"shift": 260.0, "width": 45.0},
                    "weight_buoyancy_ratio": {"shift": 1.35, "width": 0.25},
                    "bend_fatigue_cycles": {"shift": 18000.0, "width": 3500.0},
                    "torque_balance_idx": {"shift": 0.88, "width": 0.07},
                },
                base_lr=0.055,
                lr_decay=0.08,
                clip_radius=clip_radius,
                surge_wave_limit_m=4.8,
                min_breaking_load_kn=185.0,
                heavy_duty_classes=["DEEP-GRAB-ULTRA"],
            )
        )
    return svc


def _offers() -> list[dict[str, object]]:
    return [
        {
            "rope_sku": f"WR-S{i}",
            "voyage_id": f"VOY-{i % 3}",
            "duty_class": "SYNTH-ARMOR-HD",
            "recorded_ts": 1736280000 + i * 40,
            "breaking_load_kn": 235.0 + 18.0 * i,
            "weight_buoyancy_ratio": 1.48 - 0.07 * i,
            "bend_fatigue_cycles": 16200.0 + 1400.0 * i,
            "torque_balance_idx": 0.84 + 0.02 * i,
            "wave_height_m": 2.7,
            "match_label": 0.60 + 0.06 * i,
            "slot_active": True,
        }
        for i in range(6)
    ]


class TestRopeAccumService(unittest.TestCase):
    def test_single_micro_full_slices_yield_identical_coefficients(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        intake = CruiseIntakeService(ledger)
        feat = TensionFeatService(ledger)
        comb = DrumCombineService()
        accum = RopeAccumService(ledger)
        rows = _offers()
        w0 = accum.fetch_model_weights(1)

        outs = []
        for width in (1, 2, 6):
            bundle = intake.collect_cruise_batch(f"slc-{width}", rows, epoch_version=1, slice_size=width)
            scaled = feat.scale_bundle(bundle)
            fused_parts = [comb.combine_slices([s], w0.coef_vector, w0.intercept) for s in scaled]
            outs.append(accum.simulate_sequence(fused_parts, 1, f"slc-{width}", f"chk-{width}"))

        ref = outs[0]
        for cand in outs[1:]:
            for idx in range(4):
                self.assertAlmostEqual(ref.coef_after[idx], cand.coef_after[idx], places=12)
            self.assertAlmostEqual(ref.intercept_after, cand.intercept_after, places=12)
            self.assertAlmostEqual(ref.mean_loss, cand.mean_loss, places=12)

    def test_epoch_version_transition_purges_stale_pending_gradients(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        intake = CruiseIntakeService(ledger)
        feat = TensionFeatService(ledger)
        comb = DrumCombineService()
        accum = RopeAccumService(ledger)

        b1 = intake.collect_cruise_batch("d1", _offers()[:2], epoch_version=1, slice_size=2)
        f1 = comb.combine_slices(feat.scale_bundle(b1), [0.3, 0.2, 0.2, 0.2], 0.04)
        accum.stage_ranking_batch(f1)
        self.assertEqual(accum.pending_snapshot().pending_offers, 2)

        purged = accum.sync_epoch_generation(2)
        self.assertTrue(purged)
        self.assertEqual(accum.pending_snapshot().pending_offers, 0)
        self.assertEqual(accum.pending_snapshot().epoch_version, 2)

    def test_strict_epoch_violation_rejects_mixed_version_staging(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        intake = CruiseIntakeService(ledger)
        feat = TensionFeatService(ledger)
        comb = DrumCombineService()
        accum = RopeAccumService(ledger)

        f1 = comb.combine_slices(
            feat.scale_bundle(intake.collect_cruise_batch("d1", _offers()[:2], 1, 2)),
            [0.3, 0.2, 0.2, 0.2],
            0.04,
        )
        f2 = comb.combine_slices(
            feat.scale_bundle(intake.collect_cruise_batch("d2", _offers()[:2], 2, 2)),
            [0.3, 0.2, 0.2, 0.2],
            0.04,
        )
        accum.stage_ranking_batch(f1, strict_epoch=True)
        with self.assertRaises(EpochBoundaryViolation):
            accum.stage_ranking_batch(f2, strict_epoch=True)

    def test_learning_rate_decays_monotonically_across_committed_steps(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        intake = CruiseIntakeService(ledger)
        feat = TensionFeatService(ledger)
        comb = DrumCombineService()
        accum = RopeAccumService(ledger)

        b = intake.collect_cruise_batch("d-lr", _offers(), epoch_version=1, slice_size=6)
        scaled = feat.scale_bundle(b)
        w0 = accum.fetch_model_weights(1)
        accum.stage_ranking_batch(comb.combine_slices(scaled, w0.coef_vector, w0.intercept))
        s1 = accum.finalize_step("step-1", "chk-1", 1, save_checkpoint=True)

        w1 = accum.fetch_model_weights(1)
        accum.stage_ranking_batch(comb.combine_slices(scaled, w1.coef_vector, w1.intercept))
        s2 = accum.finalize_step("step-2", "chk-2", 1, save_checkpoint=True)
        self.assertGreater(s1.effective_lr, s2.effective_lr)
        self.assertAlmostEqual(s2.effective_lr, 0.055 / 1.08, places=9)

    def test_clip_radius_caps_gradient_norm_deterministically(self) -> None:
        ledger = _ledger(clip_radius=0.15)
        self.addCleanup(ledger.close)
        intake = CruiseIntakeService(ledger)
        feat = TensionFeatService(ledger)
        comb = DrumCombineService()
        accum = RopeAccumService(ledger)

        rows = _offers()
        rows[0]["breaking_load_kn"] = 600.0
        rows[0]["match_label"] = 0.0
        b = intake.collect_cruise_batch("d-clip", rows, epoch_version=1, slice_size=6)
        f = comb.combine_slices(feat.scale_bundle(b), [0.32, 0.24, 0.26, 0.22], 0.04)
        out = accum.simulate_sequence([f], 1, "d-clip", "chk-clip")
        self.assertTrue(out.was_clipped)
        self.assertAlmostEqual(out.clipped_grad_norm, 0.15, places=9)

    def test_lock_conflict_purges_dirty_pending_buffer(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        intake = CruiseIntakeService(ledger)
        feat = TensionFeatService(ledger)
        comb = DrumCombineService()
        accum = RopeAccumService(ledger)

        b = intake.collect_cruise_batch("d-1", _offers(), epoch_version=1, slice_size=3)
        scaled = feat.scale_bundle(b)
        w0 = accum.fetch_model_weights(1)
        for s in scaled:
            accum.stage_ranking_batch(comb.combine_slices([s], w0.coef_vector, w0.intercept))
        first = accum.finalize_step("d-1", "chk-1", 1, save_checkpoint=True)
        self.assertEqual(first.lock_gen, 1)

        for s in scaled:
            accum.stage_ranking_batch(comb.combine_slices([s], first.coef_after, first.intercept_after))
        with self.assertRaises(EpochLockError):
            accum.finalize_step("d-2", "chk-2", 1, save_checkpoint=True, expected_lock_gen=0)
        self.assertEqual(accum.pending_snapshot().pending_offers, 0)

    def test_empty_pending_step_is_finite_noop(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        accum = RopeAccumService(ledger)
        out = accum.finalize_step("d-empty", "chk-empty", 1, save_checkpoint=False)
        self.assertEqual(out.applied_offers, 0)
        self.assertEqual(out.coef_before, out.coef_after)
        self.assertTrue(all(math.isfinite(x) for x in out.coef_after))


if __name__ == "__main__":
    unittest.main()
