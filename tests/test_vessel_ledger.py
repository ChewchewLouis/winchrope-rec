"""M6 vessel_ledger 单元测试：WAL 持久化、迟到航次撤回、乐观锁回滚与幂等令牌。"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from winchrope_rec.vessel_ledger.contracts import (
    EpochLockError,
    ScoringEpochSpec,
    SurgeHoldRecord,
    VoyageCheckpoint,
)
from winchrope_rec.vessel_ledger.service import VesselLedgerService


def _spec(ver: int = 1, horizon: int = 1736294400) -> ScoringEpochSpec:
    return ScoringEpochSpec(
        epoch_version=ver,
        fleet_profile=f"rv-fleet-v{ver}",
        horizon_ts=horizon,
        window_depth_sec=172800,
        scaler_anchors={
            "breaking_load_kn": {"shift": 260.0, "width": 45.0},
            "weight_buoyancy_ratio": {"shift": 1.35, "width": 0.25},
            "bend_fatigue_cycles": {"shift": 18000.0, "width": 3500.0},
            "torque_balance_idx": {"shift": 0.88, "width": 0.07},
        },
        base_lr=0.055,
        lr_decay=0.08,
        clip_radius=2.2,
        surge_wave_limit_m=4.8,
        min_breaking_load_kn=185.0,
        heavy_duty_classes=["DEEP-GRAB-ULTRA", "SYNTH-ARMOR-HD"],
    )


class TestVesselLedgerService(unittest.TestCase):
    def test_sqlite_wal_reopen_retains_epoch_and_checkpoint(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_file = Path(tmp) / "winch.sqlite3"
            svc = VesselLedgerService(db_file)
            svc.put_epoch_spec(_spec(1))
            ckpt = VoyageCheckpoint("voy-ck1", 1, 0, 1, [0.3, 0.2, 0.25, 0.2], 0.03, 7, "chk1")
            saved = svc.write_checkpoint(ckpt, expected_lock_gen=0, dispatch_id="disp-1")
            self.assertEqual(saved.lock_gen, 1)
            svc.close()

            reopened = VesselLedgerService(db_file)
            try:
                self.assertEqual(reopened.read_epoch_spec(1).fleet_profile, "rv-fleet-v1")
                head = reopened.head_checkpoint(1)
                self.assertIsNotNone(head)
                assert head is not None
                self.assertEqual(head.ckpt_tag, "voy-ck1")
                self.assertEqual(head.lock_gen, 1)
            finally:
                reopened.close()

    def test_late_voyage_retraction_invalidates_active_checkpoints(self) -> None:
        svc = VesselLedgerService(":memory:")
        self.addCleanup(svc.close)
        svc.put_epoch_spec(_spec(1))
        svc.write_checkpoint(
            VoyageCheckpoint("voy-pre", 1, 0, 1, [0.3, 0.2, 0.2, 0.2], 0.04, 5, "c1"),
            expected_lock_gen=0,
        )
        self.assertIsNotNone(svc.head_checkpoint(1))

        svc.retract_voyage("VOY-PAC-01", epoch_version=1, memo="late_storm_alert")
        self.assertTrue(svc.is_voyage_retracted("VOY-PAC-01", epoch_version=1))
        self.assertIsNone(svc.head_checkpoint(1))

    def test_optimistic_lock_rejects_stale_generation(self) -> None:
        svc = VesselLedgerService(":memory:")
        self.addCleanup(svc.close)
        svc.put_epoch_spec(_spec(1))
        svc.write_checkpoint(
            VoyageCheckpoint("voy-1", 1, 0, 1, [0.3, 0.2, 0.2, 0.2], 0.04, 5, "c1"), 0
        )
        with self.assertRaises(EpochLockError) as ctx:
            svc.write_checkpoint(
                VoyageCheckpoint("voy-2", 1, 0, 2, [0.3, 0.2, 0.2, 0.2], 0.04, 10, "c2"), 0
            )
        self.assertEqual(ctx.exception.current_gen, 1)

    def test_rollback_checkpoint_reverts_to_target_generation(self) -> None:
        svc = VesselLedgerService(":memory:")
        self.addCleanup(svc.close)
        svc.put_epoch_spec(_spec(1))
        c1 = svc.write_checkpoint(
            VoyageCheckpoint("voy-g1", 1, 0, 1, [0.31, 0.21, 0.21, 0.21], 0.04, 5, "c1"), 0
        )
        svc.write_checkpoint(
            VoyageCheckpoint("voy-g2", 1, 1, 2, [0.9, 0.9, 0.9, 0.9], 0.8, 10, "c2"), 1
        )
        reverted = svc.rollback_checkpoint(1, target_lock_gen=1, memo="corrupt_step")
        self.assertIsNotNone(reverted)
        assert reverted is not None
        self.assertEqual(reverted.ckpt_tag, c1.ckpt_tag)
        self.assertEqual(reverted.lock_gen, 1)

    def test_idempotency_token_lookup_and_checksum_determinism(self) -> None:
        svc = VesselLedgerService(":memory:")
        self.addCleanup(svc.close)
        svc.put_epoch_spec(_spec(1))
        sig_a = svc.checksum_offers([{"k": 1, "m": 2}], epoch_version=1)
        sig_b = svc.checksum_offers([{"m": 2, "k": 1}], epoch_version=1)
        self.assertEqual(sig_a, sig_b)

        svc.write_checkpoint(
            VoyageCheckpoint("voy-tok", 1, 0, 1, [0.3, 0.2, 0.2, 0.2], 0.04, 4, sig_a),
            expected_lock_gen=0,
            dispatch_id="disp-tok",
        )
        tok = svc.lookup_batch_token("disp-tok")
        self.assertIsNotNone(tok)
        assert tok is not None
        self.assertEqual(tok.ckpt_tag, "voy-tok")

    def test_surge_hold_and_parity_logs_persist_correctly(self) -> None:
        svc = VesselLedgerService(":memory:")
        self.addCleanup(svc.close)
        svc.put_epoch_spec(_spec(1))
        svc.record_surge_hold(SurgeHoldRecord("VOY-STORM", 1, "DAMPEN", 0.5, False, "wave=5.2m"))
        holds = svc.list_surge_holds(1)
        self.assertEqual(len(holds), 1)
        self.assertAlmostEqual(holds[0].scale_factor, 0.5)
        logs = svc.recent_logs(limit=10)
        self.assertEqual(logs[0].op_type, "SURGE_HOLD")

    def test_latest_epoch_spec_returns_highest_version(self) -> None:
        svc = VesselLedgerService(":memory:")
        self.addCleanup(svc.close)
        svc.put_epoch_spec(_spec(1, horizon=1736200000))
        svc.put_epoch_spec(_spec(2, horizon=1736300000))
        self.assertEqual(svc.read_epoch_spec().epoch_version, 2)
        self.assertEqual(svc.read_epoch_spec(1).horizon_ts, 1736200000)


if __name__ == "__main__":
    unittest.main()
