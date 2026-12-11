"""M6 基于 SQLite WAL 的航次评分版本、检查点快照、迟到撤回与回滚账本服务。"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Mapping, Sequence

from .contracts import (
    BatchIdempotencyToken,
    EpochLockError,
    ParityLogEntry,
    ScoringEpochSpec,
    SurgeHoldRecord,
    VoyageCheckpoint,
)

LEDGER_TABLES_SQL = """
CREATE TABLE IF NOT EXISTS scoring_epochs (
    epoch_version INTEGER PRIMARY KEY, fleet_profile TEXT NOT NULL,
    horizon_ts INTEGER NOT NULL, window_depth_sec INTEGER NOT NULL,
    scaler_anchors_json TEXT NOT NULL, base_lr REAL NOT NULL,
    lr_decay REAL NOT NULL, clip_radius REAL NOT NULL,
    surge_wave_limit_m REAL NOT NULL, min_breaking_load_kn REAL NOT NULL,
    heavy_duty_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS voyage_checkpoints (
    ckpt_tag TEXT PRIMARY KEY, epoch_version INTEGER NOT NULL,
    lock_gen INTEGER NOT NULL, step_index INTEGER NOT NULL,
    coef_json TEXT NOT NULL, intercept REAL NOT NULL,
    seen_offers INTEGER NOT NULL, batch_checksum TEXT NOT NULL,
    valid_flag INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS idempotent_batches (
    dispatch_id TEXT PRIMARY KEY, epoch_version INTEGER NOT NULL,
    batch_checksum TEXT NOT NULL, ckpt_tag TEXT NOT NULL, state TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS surge_holds (
    voyage_id TEXT NOT NULL, epoch_version INTEGER NOT NULL,
    hold_kind TEXT NOT NULL, scale_factor REAL NOT NULL,
    retracted INTEGER NOT NULL DEFAULT 0, memo TEXT NOT NULL,
    PRIMARY KEY (voyage_id, epoch_version)
);
CREATE TABLE IF NOT EXISTS parity_reports (
    log_id INTEGER PRIMARY KEY AUTOINCREMENT, op_type TEXT NOT NULL,
    epoch_version INTEGER NOT NULL, target_ref TEXT NOT NULL, payload_json TEXT NOT NULL
);
"""


class VesselLedgerService:
    """持久化科考航次评分版本、检查点乐观锁、幂等令牌与迟到撤回状态。"""

    def __init__(self, dsn: str | Path = ":memory:") -> None:
        self.dsn = str(dsn)
        self._conn = sqlite3.connect(self.dsn, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        if self.dsn != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._conn.executescript(LEDGER_TABLES_SQL)
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def put_epoch_spec(self, spec: ScoringEpochSpec) -> ScoringEpochSpec:
        with self._conn:
            self._conn.execute(
                """INSERT INTO scoring_epochs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(epoch_version) DO UPDATE SET
                    fleet_profile=excluded.fleet_profile, horizon_ts=excluded.horizon_ts,
                    window_depth_sec=excluded.window_depth_sec,
                    scaler_anchors_json=excluded.scaler_anchors_json,
                    base_lr=excluded.base_lr, lr_decay=excluded.lr_decay,
                    clip_radius=excluded.clip_radius,
                    surge_wave_limit_m=excluded.surge_wave_limit_m,
                    min_breaking_load_kn=excluded.min_breaking_load_kn,
                    heavy_duty_json=excluded.heavy_duty_json""",
                (
                    spec.epoch_version, spec.fleet_profile, spec.horizon_ts,
                    spec.window_depth_sec, json.dumps(spec.scaler_anchors, sort_keys=True),
                    spec.base_lr, spec.lr_decay, spec.clip_radius,
                    spec.surge_wave_limit_m, spec.min_breaking_load_kn,
                    json.dumps(list(spec.heavy_duty_classes)),
                ),
            )
            self._write_log("EPOCH_PUT", spec.epoch_version, spec.fleet_profile, {"horizon_ts": spec.horizon_ts})
        return spec

    def import_policy_file(self, path: str | Path) -> ScoringEpochSpec:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        return self.put_epoch_spec(
            ScoringEpochSpec(
                epoch_version=int(raw["epoch_version"]), fleet_profile=str(raw["fleet_profile"]),
                horizon_ts=int(raw["horizon_ts"]), window_depth_sec=int(raw["window_depth_sec"]),
                scaler_anchors=dict(raw["scaler_anchors"]), base_lr=float(raw["base_lr"]),
                lr_decay=float(raw["lr_decay"]), clip_radius=float(raw["clip_radius"]),
                surge_wave_limit_m=float(raw["surge_wave_limit_m"]),
                min_breaking_load_kn=float(raw["min_breaking_load_kn"]),
                heavy_duty_classes=list(raw["heavy_duty_classes"]),
            )
        )

    def read_epoch_spec(self, epoch_version: int | None = None) -> ScoringEpochSpec:
        sql = (
            "SELECT * FROM scoring_epochs ORDER BY epoch_version DESC LIMIT 1"
            if epoch_version is None
            else "SELECT * FROM scoring_epochs WHERE epoch_version = ?"
        )
        row = self._conn.execute(sql, () if epoch_version is None else (epoch_version,)).fetchone()
        if row is None:
            raise KeyError(f"scoring epoch not found: {epoch_version}")
        return ScoringEpochSpec(
            epoch_version=int(row["epoch_version"]), fleet_profile=str(row["fleet_profile"]),
            horizon_ts=int(row["horizon_ts"]), window_depth_sec=int(row["window_depth_sec"]),
            scaler_anchors=json.loads(row["scaler_anchors_json"]), base_lr=float(row["base_lr"]),
            lr_decay=float(row["lr_decay"]), clip_radius=float(row["clip_radius"]),
            surge_wave_limit_m=float(row["surge_wave_limit_m"]),
            min_breaking_load_kn=float(row["min_breaking_load_kn"]),
            heavy_duty_classes=list(json.loads(row["heavy_duty_json"])),
        )

    def head_checkpoint(self, epoch_version: int) -> VoyageCheckpoint | None:
        row = self._conn.execute(
            "SELECT * FROM voyage_checkpoints WHERE epoch_version = ? AND valid_flag = 1 "
            "ORDER BY lock_gen DESC LIMIT 1",
            (epoch_version,),
        ).fetchone()
        return None if row is None else self._to_checkpoint(row)

    def load_checkpoint(self, ckpt_tag: str) -> VoyageCheckpoint | None:
        row = self._conn.execute(
            "SELECT * FROM voyage_checkpoints WHERE ckpt_tag = ?", (ckpt_tag,)
        ).fetchone()
        return None if row is None else self._to_checkpoint(row)

    def write_checkpoint(
        self,
        ckpt: VoyageCheckpoint,
        expected_lock_gen: int,
        dispatch_id: str | None = None,
    ) -> VoyageCheckpoint:
        with self._conn:
            head = self.head_checkpoint(ckpt.epoch_version)
            cur_gen = 0 if head is None else head.lock_gen
            if cur_gen != expected_lock_gen:
                raise EpochLockError(ckpt.epoch_version, expected_lock_gen, cur_gen)
            saved = VoyageCheckpoint(
                ckpt_tag=ckpt.ckpt_tag, epoch_version=ckpt.epoch_version,
                lock_gen=cur_gen + 1, step_index=ckpt.step_index,
                coef_vector=list(ckpt.coef_vector), intercept=ckpt.intercept,
                seen_offers=ckpt.seen_offers, batch_checksum=ckpt.batch_checksum, valid_flag=True,
            )
            self._conn.execute(
                "INSERT INTO voyage_checkpoints VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)",
                (
                    saved.ckpt_tag, saved.epoch_version, saved.lock_gen, saved.step_index,
                    json.dumps(saved.coef_vector), saved.intercept, saved.seen_offers, saved.batch_checksum,
                ),
            )
            if dispatch_id:
                self._conn.execute(
                    "INSERT OR REPLACE INTO idempotent_batches VALUES (?, ?, ?, ?, 'DONE')",
                    (dispatch_id, saved.epoch_version, saved.batch_checksum, saved.ckpt_tag),
                )
            self._write_log(
                "CKPT_WRITE", saved.epoch_version, saved.ckpt_tag,
                {"lock_gen": saved.lock_gen, "step_index": saved.step_index},
            )
        return saved

    def rollback_checkpoint(
        self, epoch_version: int, target_lock_gen: int, memo: str = "rollback_requested"
    ) -> VoyageCheckpoint | None:
        with self._conn:
            head = self.head_checkpoint(epoch_version)
            cur_gen = 0 if head is None else head.lock_gen
            if target_lock_gen < 0 or target_lock_gen > cur_gen:
                raise EpochLockError(epoch_version, target_lock_gen, cur_gen)
            self._conn.execute(
                "UPDATE voyage_checkpoints SET valid_flag = 0 WHERE epoch_version = ? AND lock_gen > ?",
                (epoch_version, target_lock_gen),
            )
            self._write_log("CKPT_ROLLBACK", epoch_version, f"gen-{target_lock_gen}", {"prev_gen": cur_gen, "memo": memo})
        return self.head_checkpoint(epoch_version)

    def lookup_batch_token(self, dispatch_id: str) -> BatchIdempotencyToken | None:
        row = self._conn.execute("SELECT * FROM idempotent_batches WHERE dispatch_id = ?", (dispatch_id,)).fetchone()
        if row is None:
            return None
        return BatchIdempotencyToken(
            str(row["dispatch_id"]), int(row["epoch_version"]),
            str(row["batch_checksum"]), str(row["ckpt_tag"]), str(row["state"]),
        )

    def record_surge_hold(self, hold: SurgeHoldRecord) -> SurgeHoldRecord:
        with self._conn:
            self._conn.execute(
                """INSERT INTO surge_holds VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(voyage_id, epoch_version) DO UPDATE SET
                    hold_kind=excluded.hold_kind, scale_factor=excluded.scale_factor,
                    retracted=excluded.retracted, memo=excluded.memo""",
                (hold.voyage_id, hold.epoch_version, hold.hold_kind,
                 hold.scale_factor, 1 if hold.retracted else 0, hold.memo),
            )
            self._write_log("SURGE_HOLD", hold.epoch_version, hold.voyage_id, {"hold_kind": hold.hold_kind, "scale_factor": hold.scale_factor})
        return hold

    def retract_voyage(self, voyage_id: str, epoch_version: int, memo: str) -> bool:
        with self._conn:
            self._conn.execute(
                """INSERT INTO surge_holds VALUES (?, ?, 'RETRACTED', 0.0, 1, ?)
                ON CONFLICT(voyage_id, epoch_version) DO UPDATE SET
                    hold_kind='RETRACTED', scale_factor=0.0, retracted=1, memo=excluded.memo""",
                (voyage_id, epoch_version, memo),
            )
            self._conn.execute(
                "UPDATE voyage_checkpoints SET valid_flag = 0 WHERE epoch_version = ? AND valid_flag = 1",
                (epoch_version,),
            )
            self._write_log("VOYAGE_RETRACT", epoch_version, voyage_id, {"memo": memo})
        return True

    def is_voyage_retracted(self, voyage_id: str, epoch_version: int) -> bool:
        row = self._conn.execute(
            "SELECT retracted FROM surge_holds WHERE voyage_id = ? AND epoch_version = ?",
            (voyage_id, epoch_version),
        ).fetchone()
        return bool(row and int(row["retracted"]) == 1)

    def list_surge_holds(self, epoch_version: int) -> list[SurgeHoldRecord]:
        rows = self._conn.execute(
            "SELECT * FROM surge_holds WHERE epoch_version = ? ORDER BY voyage_id ASC", (epoch_version,)
        ).fetchall()
        return [
            SurgeHoldRecord(str(r["voyage_id"]), int(r["epoch_version"]), str(r["hold_kind"]),
                            float(r["scale_factor"]), bool(r["retracted"]), str(r["memo"]))
            for r in rows
        ]

    def recent_logs(self, limit: int = 20) -> list[ParityLogEntry]:
        rows = self._conn.execute("SELECT * FROM parity_reports ORDER BY log_id DESC LIMIT ?", (limit,)).fetchall()
        return [
            ParityLogEntry(int(r["log_id"]), str(r["op_type"]), int(r["epoch_version"]),
                           str(r["target_ref"]), json.loads(r["payload_json"]))
            for r in rows
        ]

    @staticmethod
    def checksum_offers(offers: Sequence[Mapping[str, object]], epoch_version: int) -> str:
        raw = json.dumps({"epoch": epoch_version, "offers": [dict(o) for o in offers]}, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]

    def _write_log(self, op_type: str, epoch_version: int, target_ref: str, payload: dict[str, object]) -> None:
        self._conn.execute(
            "INSERT INTO parity_reports (op_type, epoch_version, target_ref, payload_json) VALUES (?, ?, ?, ?)",
            (op_type, epoch_version, target_ref, json.dumps(payload, sort_keys=True)),
        )

    @staticmethod
    def _to_checkpoint(row: sqlite3.Row) -> VoyageCheckpoint:
        return VoyageCheckpoint(
            ckpt_tag=str(row["ckpt_tag"]), epoch_version=int(row["epoch_version"]),
            lock_gen=int(row["lock_gen"]), step_index=int(row["step_index"]),
            coef_vector=[float(v) for v in json.loads(row["coef_json"])],
            intercept=float(row["intercept"]), seen_offers=int(row["seen_offers"]),
            batch_checksum=str(row["batch_checksum"]), valid_flag=bool(row["valid_flag"]),
        )
