"""M7 match_verify 单元测试：五态等价对拍、推荐列表一致对账与 O(N) 基准。"""

from __future__ import annotations

import unittest

from winchrope_rec.pipeline import WinchRopeEngine


class TestMatchVerifyService(unittest.TestCase):
    def test_five_mode_comparison_is_equivalent_for_weights_and_ranking(self) -> None:
        eng = WinchRopeEngine(dsn=":memory:")
        self.addCleanup(eng.dispose)
        sample = eng.read_sample_dispatch()
        rep = eng.verifier.compare_five_modes(
            raw_offers=list(sample["offers"]),
            epoch_version=int(sample["epoch_version"]),
            tolerance=1e-11,
        )
        self.assertTrue(rep.equivalent)
        self.assertTrue(rep.ranking_identical)
        self.assertEqual(len(rep.rows), 5)
        self.assertLessEqual(rep.max_coef_drift, 1e-11)
        self.assertLessEqual(rep.max_loss_drift, 1e-11)

    def test_empty_slot_padding_does_not_alter_kept_offer_count(self) -> None:
        eng = WinchRopeEngine(dsn=":memory:")
        self.addCleanup(eng.dispose)
        sample = eng.read_sample_dispatch()
        rep = eng.verifier.compare_five_modes(list(sample["offers"]), epoch_version=1)
        self.assertEqual({r.kept_offers for r in rep.rows}, {7})

    def test_verify_dispatch_confirms_pre_and_post_consistency(self) -> None:
        eng = WinchRopeEngine(dsn=":memory:")
        self.addCleanup(eng.dispose)
        sample = eng.read_sample_dispatch()
        out = eng.score_dispatch(
            dispatch_id="verify-disp-01",
            raw_offers=list(sample["offers"]),
            epoch_version=1,
            slice_size=3,
        )
        ver = out["verification"]
        assert isinstance(ver, dict)
        self.assertTrue(ver["verified"])
        self.assertEqual(ver["kept_offers"], 7)
        self.assertEqual(ver["dropped_offers"], 1)
        self.assertTrue(bool(ver["top_rope_sku"]))

    def test_verify_dispatch_catches_epoch_mismatch_warning(self) -> None:
        eng = WinchRopeEngine(dsn=":memory:")
        self.addCleanup(eng.dispose)
        sample = eng.read_sample_dispatch()
        bundle = eng.intake.collect_cruise_batch("err-d", list(sample["offers"]), 1, 4)
        scaled = eng.feat.scale_bundle(bundle)
        fused = eng.combiner.combine_slices(scaled, [0.32, 0.24, 0.26, 0.22], 0.04)
        arb = eng.arbiter.arbitrate_ranking(fused, 1)
        step = eng.accum.simulate_sequence([fused], 1, "err-d", "chk-e")
        step.epoch_version = 77
        ver = eng.verifier.verify_dispatch(bundle, fused, step, arb)
        self.assertFalse(ver.verified)
        self.assertIn("epoch_mismatch_outcome", ver.warnings)

    def test_linear_benchmark_measures_throughput_p95_and_memory(self) -> None:
        eng = WinchRopeEngine(dsn=":memory:")
        self.addCleanup(eng.dispose)
        stats = eng.verifier.measure_linear_benchmark(items_per_batch=30, batches=3, epoch_version=1)
        self.assertEqual(stats.total_offers, 90)
        self.assertGreater(stats.offers_per_sec, 0.0)
        self.assertGreater(stats.p95_batch_ms, 0.0)
        self.assertGreater(stats.peak_kb, 0.0)
        self.assertLess(stats.linear_ratio_2x, 6.0)

    def test_five_mode_parity_holds_for_tied_rope_offers(self) -> None:
        eng = WinchRopeEngine(dsn=":memory:")
        self.addCleanup(eng.dispose)
        tied = [
            {
                "rope_sku": f"WR-TIE-{suffix}",
                "voyage_id": "VOY-PAC-01",
                "duty_class": "SYNTH-ARMOR-HD",
                "recorded_ts": 1736280000,
                "breaking_load_kn": 260.0,
                "weight_buoyancy_ratio": 1.35,
                "bend_fatigue_cycles": 18000.0,
                "torque_balance_idx": 0.88,
                "wave_height_m": 2.4,
                "match_label": 0.85,
                "slot_active": True,
            }
            for suffix in ("Z", "A", "M")
        ]
        rep = eng.verifier.compare_five_modes(tied, epoch_version=1)
        self.assertTrue(rep.equivalent)
        self.assertEqual(rep.rows[0].recommended_skus, ["WR-TIE-A", "WR-TIE-M", "WR-TIE-Z"])


if __name__ == "__main__":
    unittest.main()
