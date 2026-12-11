"""M5 surge_arbiter 单元测试：涌浪航次降权隔离、高载荷长尾保护与迟到航次撤回。"""

from __future__ import annotations

import unittest

from winchrope_rec.drum_combine.contracts import (
    FusedDrumRanking,
    RecommendedRopeRow,
    VoyageGradShard,
)
from winchrope_rec.rope_accum.contracts import RopeStepOutcome
from winchrope_rec.surge_arbiter.service import SurgeArbiterService
from winchrope_rec.vessel_ledger.contracts import ScoringEpochSpec
from winchrope_rec.vessel_ledger.service import VesselLedgerService


def _ledger() -> VesselLedgerService:
    svc = VesselLedgerService(":memory:")
    svc.put_epoch_spec(
        ScoringEpochSpec(
            epoch_version=1,
            fleet_profile="surge-pol",
            horizon_ts=1736294400,
            window_depth_sec=86400,
            scaler_anchors={},
            base_lr=0.055,
            lr_decay=0.08,
            clip_radius=2.2,
            surge_wave_limit_m=4.8,
            min_breaking_load_kn=185.0,
            heavy_duty_classes=["DEEP-GRAB-ULTRA", "SYNTH-ARMOR-HD"],
        )
    )
    return svc


def _fused(shards: list[VoyageGradShard], rows: list[RecommendedRopeRow]) -> FusedDrumRanking:
    return FusedDrumRanking(
        epoch_version=1,
        total_offers=len(rows),
        total_weight=float(len(rows)),
        mean_grad_coef=[0.1, 0.1, 0.1, 0.1],
        mean_grad_intercept=0.05,
        mean_margin_loss=0.4,
        voyage_shards=shards,
        recommendations=rows,
        ranking_signature="sig-test",
    )


class TestSurgeArbiterService(unittest.TestCase):
    def test_extreme_surge_voyage_is_isolated_and_persisted(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        arbiter = SurgeArbiterService(ledger)
        sh_calm = VoyageGradShard("VOY-CALM", 1, 1, [1.0], [[0.1], [0.1], [0.1], [0.1]], [0.1], [0.3], 2.5)
        sh_storm = VoyageGradShard("VOY-STORM", 1, 1, [1.0], [[0.1], [0.1], [0.1], [0.1]], [0.1], [0.3], 6.4)
        rows = [
            RecommendedRopeRow("WR-1", "VOY-CALM", "STD-GALV", 0.7, 0.7, 240.0, 2.5, 0.85, 1.0),
            RecommendedRopeRow("WR-2", "VOY-STORM", "STD-GALV", 0.5, 0.5, 240.0, 6.4, 0.65, 1.0),
        ]
        rep = arbiter.arbitrate_ranking(_fused([sh_calm, sh_storm], rows), epoch_version=1)
        self.assertIn("VOY-STORM", rep.isolated_voyages)
        self.assertEqual(rep.voyage_scale_map["VOY-STORM"], 0.0)
        self.assertFalse(rep.dispatch_approved)
        holds = ledger.list_surge_holds(1)
        self.assertEqual(len(holds), 1)
        self.assertEqual(holds[0].hold_kind, "ISOLATE")

    def test_heavy_duty_long_tail_rope_preserved_during_moderate_surge(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        arbiter = SurgeArbiterService(ledger)
        sh_mod = VoyageGradShard("VOY-SWELL", 1, 2, [1.0, 1.0], [[0.1], [0.1], [0.1], [0.1]], [0.1], [0.3], 5.3)
        rows = [
            RecommendedRopeRow("WR-STD", "VOY-SWELL", "STD-GALV", 0.6, 0.6, 220.0, 5.3, 0.7, 1.0),
            RecommendedRopeRow("WR-ULTRA", "VOY-SWELL", "DEEP-GRAB-ULTRA", 0.9, 0.9, 360.0, 5.3, 0.96, 1.0),
        ]
        rep = arbiter.arbitrate_ranking(_fused([sh_mod], rows), epoch_version=1)
        self.assertIn("VOY-SWELL", rep.dampened_voyages)
        self.assertLess(rep.sku_scale_map["WR-STD"], 1.0)
        self.assertIn("WR-ULTRA", rep.preserved_heavy_duty_skus)
        self.assertEqual(rep.sku_scale_map["WR-ULTRA"], 1.0)

    def test_understrength_rope_is_rejected_regardless_of_calm_sea(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        arbiter = SurgeArbiterService(ledger)
        sh = VoyageGradShard("VOY-CALM", 1, 1, [1.0], [[0.1], [0.1], [0.1], [0.1]], [0.1], [0.3], 1.8)
        row = RecommendedRopeRow("WR-WEAK", "VOY-CALM", "STD-GALV", 0.4, 0.4, 150.0, 1.8, 0.5, 1.0)
        rep = arbiter.arbitrate_ranking(_fused([sh], [row]), epoch_version=1)
        self.assertIn("WR-WEAK", rep.rejected_understrength_skus)
        self.assertEqual(rep.sku_scale_map["WR-WEAK"], 0.0)
        self.assertFalse(rep.dispatch_approved)

    def test_retract_late_voyage_marks_ledger_and_invalidates_checkpoint(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        arbiter = SurgeArbiterService(ledger)
        ok = arbiter.retract_late_voyage("VOY-LATE-09", epoch_version=1, memo="delayed_swell_sensor")
        self.assertTrue(ok)
        self.assertTrue(ledger.is_voyage_retracted("VOY-LATE-09", epoch_version=1))

    def test_verify_dispatch_gate_approves_nominal_run(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        arbiter = SurgeArbiterService(ledger)
        sh = VoyageGradShard("VOY-OK", 1, 1, [1.0], [[0.1], [0.1], [0.1], [0.1]], [0.1], [0.3], 2.2)
        row = RecommendedRopeRow("WR-OK", "VOY-OK", "SYNTH-ARMOR-HD", 0.8, 0.8, 290.0, 2.2, 0.9, 1.0)
        rep = arbiter.arbitrate_ranking(_fused([sh], [row]), epoch_version=1)
        step = RopeStepOutcome(
            epoch_version=1,
            step_index=1,
            ckpt_tag="voy-ok",
            lock_gen=1,
            applied_offers=1,
            effective_lr=0.055,
            mean_loss=0.35,
            raw_grad_norm=0.4,
            clipped_grad_norm=0.4,
            was_clipped=False,
            coef_before=[0.3, 0.2, 0.2, 0.2],
            coef_after=[0.29, 0.19, 0.19, 0.19],
            intercept_before=0.04,
            intercept_after=0.03,
        )
        gate = arbiter.verify_dispatch_gate(step, rep)
        self.assertTrue(gate["approved"])
        self.assertTrue(gate["finite_weights"])

    def test_empty_ranking_approves_cleanly(self) -> None:
        ledger = _ledger()
        self.addCleanup(ledger.close)
        arbiter = SurgeArbiterService(ledger)
        rep = arbiter.arbitrate_ranking(_fused([], []), epoch_version=1)
        self.assertEqual(rep.voyage_count, 0)
        self.assertTrue(rep.dispatch_approved)


if __name__ == "__main__":
    unittest.main()
