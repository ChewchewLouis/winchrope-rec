"""M3 drum_combine 单元测试：math.fsum 精确累积、乱序等价与同分确定性推荐排序。"""

from __future__ import annotations

import random
import unittest

from winchrope_rec.drum_combine.service import DrumCombineService
from winchrope_rec.tension_feat.contracts import (
    AnchorScalerPlan,
    ScaledRopeOffer,
    ScaledRopeSlice,
)


def _plan() -> AnchorScalerPlan:
    return AnchorScalerPlan(1, [260.0, 1.35, 18000.0, 0.88], [45.0, 0.25, 3500.0, 0.07], [1.0, -1.0, 1.0, 1.0])


def _offer(sku: str, voyage: str, vec: list[float], label: float, wave: float = 2.6) -> ScaledRopeOffer:
    return ScaledRopeOffer(
        rope_sku=sku,
        voyage_id=voyage,
        duty_class="SYNTH-ARMOR-HD",
        epoch_version=1,
        feature_vec=vec,
        breaking_load_kn=285.0,
        wave_height_m=wave,
        match_label=label,
    )


class TestDrumCombineService(unittest.TestCase):
    def test_tie_breaking_sorts_equal_score_skus_deterministically(self) -> None:
        svc = DrumCombineService()
        tied = [
            _offer("WR-SKU-C", "VOY-1", [0.4, 0.4, 0.4, 0.4], 0.85),
            _offer("WR-SKU-A", "VOY-1", [0.4, 0.4, 0.4, 0.4], 0.85),
            _offer("WR-SKU-B", "VOY-1", [0.4, 0.4, 0.4, 0.4], 0.85),
        ]
        coef = [0.3, 0.25, 0.25, 0.2]
        rng = random.Random(77)
        for _ in range(8):
            perm = list(tied)
            rng.shuffle(perm)
            fused = svc.combine_slices([ScaledRopeSlice(0, 1, _plan(), perm)], coef, 0.04)
            self.assertEqual([r.rope_sku for r in fused.recommendations], ["WR-SKU-A", "WR-SKU-B", "WR-SKU-C"])

    def test_fsum_voyage_combine_is_permutation_invariant(self) -> None:
        svc = DrumCombineService()
        items = [
            _offer("WR-1", "VOY-PAC-01", [0.5, 0.6, 0.8, 0.7], 0.92),
            _offer("WR-2", "VOY-IND-02", [-0.4, -0.7, -0.5, -0.6], 0.62),
            _offer("WR-3", "VOY-ARC-03", [1.4, 1.1, 1.5, 1.0], 0.96),
            _offer("WR-4", "VOY-PAC-01", [0.2, 0.1, 0.3, 0.2], 0.81),
        ]
        coef = [0.32, 0.24, 0.26, 0.22]
        f1 = svc.combine_slices([ScaledRopeSlice(0, 1, _plan(), items)], coef, 0.04)
        f2 = svc.combine_slices([ScaledRopeSlice(0, 1, _plan(), list(reversed(items)))], coef, 0.04)
        self.assertEqual(f1.mean_grad_coef, f2.mean_grad_coef)
        self.assertEqual(f1.mean_grad_intercept, f2.mean_grad_intercept)
        self.assertEqual(f1.mean_margin_loss, f2.mean_margin_loss)
        self.assertEqual(f1.ranking_signature, f2.ranking_signature)

    def test_fuse_voyage_shards_matches_single_slice_combine(self) -> None:
        svc = DrumCombineService()
        items = [
            _offer("WR-1", "VOY-PAC-01", [0.3, 0.2, 0.4, 0.1], 0.9),
            _offer("WR-2", "VOY-IND-02", [0.8, 0.5, 0.9, 0.6], 0.95),
            _offer("WR-3", "VOY-ARC-03", [-0.3, -0.2, -0.1, -0.4], 0.55),
        ]
        coef = [0.3, 0.2, 0.25, 0.2]
        direct = svc.combine_slices([ScaledRopeSlice(0, 1, _plan(), items)], coef, 0.04)
        remerged = svc.fuse_voyage_shards(1, list(reversed(direct.voyage_shards)))
        self.assertEqual(direct.mean_grad_coef, remerged.mean_grad_coef)
        self.assertEqual(direct.ranking_signature, remerged.ranking_signature)

    def test_zero_voyage_override_removes_isolated_voyage_contribution(self) -> None:
        svc = DrumCombineService()
        calm = _offer("WR-CALM", "VOY-CALM", [0.6, 0.4, 0.5, 0.3], 0.92, wave=2.1)
        storm = _offer("WR-STORM", "VOY-STORM", [-5.0, -5.0, -5.0, -5.0], 0.10, wave=7.5)
        coef = [0.32, 0.24, 0.26, 0.22]
        only_calm = svc.combine_slices([ScaledRopeSlice(0, 1, _plan(), [calm])], coef, 0.04)
        masked = svc.combine_slices(
            [ScaledRopeSlice(0, 1, _plan(), [calm, storm])],
            coef,
            0.04,
            voyage_scale_overrides={"VOY-STORM": 0.0},
        )
        self.assertEqual(only_calm.mean_grad_coef, masked.mean_grad_coef)
        self.assertEqual(masked.total_offers, 1)

    def test_extreme_margin_stays_finite_without_exp_overflow(self) -> None:
        svc = DrumCombineService()
        ext_pos = _offer("WR-POS", "VOY-1", [30.0, 30.0, 30.0, 30.0], 1.0)
        ext_neg = _offer("WR-NEG", "VOY-1", [-30.0, -30.0, -30.0, -30.0], 1.0)
        res = svc.combine_slices([ScaledRopeSlice(0, 1, _plan(), [ext_pos, ext_neg])], [1.0, 1.0, 1.0, 1.0], 0.0)
        self.assertGreater(res.mean_margin_loss, 0.0)
        self.assertLess(res.mean_margin_loss, 100.0)

    def test_recommendations_rank_higher_match_score_first(self) -> None:
        svc = DrumCombineService()
        weak = _offer("WR-WEAK", "VOY-1", [-0.8, -0.5, -0.6, -0.4], 0.55)
        strong = _offer("WR-STRONG", "VOY-2", [1.2, 0.9, 1.1, 0.8], 0.96)
        res = svc.combine_slices([ScaledRopeSlice(0, 1, _plan(), [weak, strong])], [0.3, 0.25, 0.25, 0.2], 0.0)
        self.assertEqual(res.recommendations[0].rope_sku, "WR-STRONG")
        self.assertEqual(res.recommendations[1].rope_sku, "WR-WEAK")


if __name__ == "__main__":
    unittest.main()
