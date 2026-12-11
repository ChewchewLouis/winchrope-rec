"""M6 基于 SQLite WAL 的航次评分版本、检查点快照、迟到撤回与回滚账本服务。"""

from __future__ import annotations

import functools
import hashlib
import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, Mapping, Sequence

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
CREATE TABLE IF NOT EXISTS quote_rounds (
    round_id TEXT PRIMARY KEY, epoch_version INTEGER NOT NULL,
    status TEXT NOT NULL, sealed INTEGER NOT NULL DEFAULT 0,
    expected_ships_json TEXT NOT NULL DEFAULT '[]', policy_json TEXT NOT NULL DEFAULT '{}',
    anchor_lock_gen INTEGER NOT NULL DEFAULT 0, anchor_step_index INTEGER NOT NULL DEFAULT 0,
    anchor_coef_json TEXT NOT NULL DEFAULT '[]', anchor_intercept REAL NOT NULL DEFAULT 0.0,
    final_dispatch_id TEXT, final_ckpt_tag TEXT, final_lock_gen INTEGER,
    final_signature TEXT, final_coef_json TEXT, final_intercept REAL,
    created_ts REAL NOT NULL, updated_ts REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS quote_segments (
    round_id TEXT NOT NULL, segment_id TEXT NOT NULL, ship_id TEXT NOT NULL,
    segment_seq INTEGER NOT NULL DEFAULT 0, total_segments INTEGER,
    ship_complete INTEGER NOT NULL DEFAULT 0, checksum TEXT NOT NULL,
    offers_json TEXT NOT NULL, offer_count INTEGER NOT NULL DEFAULT 0,
    created_ts REAL NOT NULL, PRIMARY KEY (round_id, segment_id)
);
CREATE INDEX IF NOT EXISTS idx_quote_segments_ship ON quote_segments(round_id, ship_id, segment_seq);
CREATE TABLE IF NOT EXISTS quote_ship_accounts (
    round_id TEXT NOT NULL, ship_id TEXT NOT NULL,
    segment_count INTEGER NOT NULL DEFAULT 0, offer_count INTEGER NOT NULL DEFAULT 0,
    total_segments INTEGER, complete_flag INTEGER NOT NULL DEFAULT 0,
    last_segment_id TEXT, last_arrival_ts REAL NOT NULL DEFAULT 0.0,
    updated_ts REAL NOT NULL DEFAULT 0.0,
    PRIMARY KEY (round_id, ship_id)
);
CREATE TABLE IF NOT EXISTS board_publications (
    pub_id INTEGER PRIMARY KEY AUTOINCREMENT, round_id TEXT NOT NULL,
    scope TEXT NOT NULL, ship_id TEXT, kind TEXT NOT NULL,
    decision_code TEXT NOT NULL, reason TEXT NOT NULL, flip_risk REAL NOT NULL DEFAULT 0.0,
    ranking_signature TEXT, offer_count INTEGER NOT NULL DEFAULT 0,
    payload_json TEXT NOT NULL, created_ts REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_board_publications_round
    ON board_publications(round_id, scope, ship_id, kind, pub_id);
"""


def _synchronized(method: Any) -> Any:
    """序列化同一账本连接上的全部 SQL 访问（RLock 允许同线程嵌套调用）。"""

    @functools.wraps(method)
    def wrapper(self: "VesselLedgerService", *args: Any, **kwargs: Any) -> Any:
        with self.sql_lock:
            return method(self, *args, **kwargs)

    return wrapper


class VesselLedgerService:
    """持久化科考航次评分版本、检查点乐观锁、幂等令牌与迟到撤回状态。"""

    def __init__(self, dsn: str | Path = ":memory:") -> None:
        self.sql_lock = threading.RLock()
        self.dsn = str(dsn)
        self._conn = sqlite3.connect(self.dsn, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        if self.dsn != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA busy_timeout=8000;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._conn.executescript(LEDGER_TABLES_SQL)
        self._conn.commit()

    @_synchronized
    def close(self) -> None:
        self._conn.close()

    @_synchronized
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

    @_synchronized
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

    @_synchronized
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

    @_synchronized
    def head_checkpoint(self, epoch_version: int) -> VoyageCheckpoint | None:
        row = self._conn.execute(
            "SELECT * FROM voyage_checkpoints WHERE epoch_version = ? AND valid_flag = 1 "
            "ORDER BY lock_gen DESC LIMIT 1",
            (epoch_version,),
        ).fetchone()
        return None if row is None else self._to_checkpoint(row)

    @_synchronized
    def load_checkpoint(self, ckpt_tag: str) -> VoyageCheckpoint | None:
        row = self._conn.execute(
            "SELECT * FROM voyage_checkpoints WHERE ckpt_tag = ?", (ckpt_tag,)
        ).fetchone()
        return None if row is None else self._to_checkpoint(row)

    @_synchronized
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

    @_synchronized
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

    @_synchronized
    def lookup_batch_token(self, dispatch_id: str) -> BatchIdempotencyToken | None:
        row = self._conn.execute("SELECT * FROM idempotent_batches WHERE dispatch_id = ?", (dispatch_id,)).fetchone()
        if row is None:
            return None
        return BatchIdempotencyToken(
            str(row["dispatch_id"]), int(row["epoch_version"]),
            str(row["batch_checksum"]), str(row["ckpt_tag"]), str(row["state"]),
        )

    @_synchronized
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

    @_synchronized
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

    @_synchronized
    def is_voyage_retracted(self, voyage_id: str, epoch_version: int) -> bool:
        row = self._conn.execute(
            "SELECT retracted FROM surge_holds WHERE voyage_id = ? AND epoch_version = ?",
            (voyage_id, epoch_version),
        ).fetchone()
        return bool(row and int(row["retracted"]) == 1)

    @_synchronized
    def list_retracted_voyage_ids(self, epoch_version: int) -> list[str]:
        rows = self._conn.execute(
            "SELECT voyage_id FROM surge_holds WHERE epoch_version = ? AND retracted = 1 ORDER BY voyage_id",
            (epoch_version,),
        ).fetchall()
        return [str(r["voyage_id"]) for r in rows]

    @_synchronized
    def list_surge_holds(self, epoch_version: int) -> list[SurgeHoldRecord]:
        rows = self._conn.execute(
            "SELECT * FROM surge_holds WHERE epoch_version = ? ORDER BY voyage_id ASC", (epoch_version,)
        ).fetchall()
        return [
            SurgeHoldRecord(str(r["voyage_id"]), int(r["epoch_version"]), str(r["hold_kind"]),
                            float(r["scale_factor"]), bool(r["retracted"]), str(r["memo"]))
            for r in rows
        ]

    @_synchronized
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

    # ------------------------------------------------------------------
    # 多船并发报价轮次账本（fleet_quote 子包的持久化门面，SQL 仍收口在 M6）
    # ------------------------------------------------------------------

    @_synchronized
    def upsert_quote_round(self, record: dict[str, Any]) -> dict[str, Any]:
        now = float(record.get("updated_ts") or time.time())
        with self._conn:
            self._conn.execute(
                """INSERT INTO quote_rounds (
                    round_id, epoch_version, status, sealed, expected_ships_json, policy_json,
                    anchor_lock_gen, anchor_step_index, anchor_coef_json, anchor_intercept,
                    final_dispatch_id, final_ckpt_tag, final_lock_gen, final_signature,
                    final_coef_json, final_intercept, created_ts, updated_ts)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(round_id) DO UPDATE SET
                    status=excluded.status, sealed=excluded.sealed,
                    expected_ships_json=excluded.expected_ships_json, policy_json=excluded.policy_json,
                    updated_ts=excluded.updated_ts""",
                (
                    str(record["round_id"]), int(record["epoch_version"]), str(record["status"]),
                    1 if record.get("sealed") else 0,
                    json.dumps(list(record.get("expected_ships", [])), sort_keys=True),
                    json.dumps(dict(record.get("policy", {})), sort_keys=True),
                    int(record.get("anchor_lock_gen", 0)), int(record.get("anchor_step_index", 0)),
                    json.dumps(list(record.get("anchor_coef", [])), sort_keys=True),
                    float(record.get("anchor_intercept", 0.0)),
                    record.get("final_dispatch_id"), record.get("final_ckpt_tag"),
                    record.get("final_lock_gen"), record.get("final_signature"),
                    json.dumps(list(record["final_coef"])) if record.get("final_coef") is not None else None,
                    record.get("final_intercept"), float(record.get("created_ts", now)), now,
                ),
            )
        return self.get_quote_round(str(record["round_id"]))  # type: ignore[return-value]

    @_synchronized
    def get_quote_round(self, round_id: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM quote_rounds WHERE round_id = ?", (round_id,)
        ).fetchone()
        return None if row is None else self._quote_round_row(row)

    @_synchronized
    def seal_quote_round(self, round_id: str) -> dict[str, Any] | None:
        with self._conn:
            cur = self._conn.execute(
                "UPDATE quote_rounds SET sealed=1, updated_ts=? WHERE round_id=?",
                (time.time(), round_id),
            )
            if cur.rowcount == 0:
                return None
        return self.get_quote_round(round_id)

    @_synchronized
    def mark_quote_round_settled(self, round_id: str, settlement: dict[str, Any]) -> dict[str, Any] | None:
        with self._conn:
            cur = self._conn.execute(
                """UPDATE quote_rounds SET status='SETTLED', sealed=1,
                    final_dispatch_id=?, final_ckpt_tag=?, final_lock_gen=?, final_signature=?,
                    final_coef_json=?, final_intercept=?, updated_ts=?
                WHERE round_id=?""",
                (
                    settlement.get("dispatch_id"), settlement.get("ckpt_tag"),
                    settlement.get("lock_gen"), settlement.get("ranking_signature"),
                    json.dumps(list(settlement.get("coef_after", []))),
                    settlement.get("intercept_after"), time.time(), round_id,
                ),
            )
            if cur.rowcount == 0:
                return None
        return self.get_quote_round(round_id)

    @_synchronized
    def get_quote_segment(self, round_id: str, segment_id: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM quote_segments WHERE round_id=? AND segment_id=?",
            (round_id, segment_id),
        ).fetchone()
        return None if row is None else self._quote_segment_row(row)

    @_synchronized
    def insert_quote_segment(self, record: dict[str, Any]) -> dict[str, Any]:
        """插入分段并在同一事务内物化单船账摘要；主键冲突时抛出 sqlite3.IntegrityError。"""
        ts = float(record.get("created_ts", time.time()))
        with self._conn:
            self._conn.execute(
                """INSERT INTO quote_segments (
                    round_id, segment_id, ship_id, segment_seq, total_segments, ship_complete,
                    checksum, offers_json, offer_count, created_ts)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    str(record["round_id"]), str(record["segment_id"]), str(record["ship_id"]),
                    int(record.get("segment_seq", 0)),
                    None if record.get("total_segments") is None else int(record["total_segments"]),
                    1 if record.get("ship_complete") else 0, str(record["checksum"]),
                    json.dumps(list(record["offers"]), ensure_ascii=False),
                    int(record.get("offer_count", len(record.get("offers", [])))),
                    ts,
                ),
            )
            self._refresh_ship_account_locked(
                str(record["round_id"]), str(record["ship_id"]), ts
            )
        return {
            "round_id": str(record["round_id"]),
            "segment_id": str(record["segment_id"]),
            "ship_id": str(record["ship_id"]),
            "segment_seq": int(record.get("segment_seq", 0)),
            "total_segments": record.get("total_segments"),
            "ship_complete": bool(record.get("ship_complete")),
            "checksum": str(record["checksum"]),
            "offers": list(record["offers"]),
            "offer_count": int(record.get("offer_count", len(record.get("offers", [])))),
            "created_ts": ts,
        }

    def _refresh_ship_account_locked(self, round_id: str, ship_id: str, ts: float) -> None:
        """调用方必须已持有 sql_lock 且处于事务中。"""
        agg = self._conn.execute(
            """SELECT COUNT(*) AS seg_n, COALESCE(SUM(offer_count), 0) AS offer_n,
                      MAX(total_segments) AS total_seg, MAX(ship_complete) AS complete_flag,
                      MAX(created_ts) AS last_ts
               FROM quote_segments WHERE round_id=? AND ship_id=?""",
            (round_id, ship_id),
        ).fetchone()
        last_row = self._conn.execute(
            "SELECT segment_id FROM quote_segments WHERE round_id=? AND ship_id=? "
            "ORDER BY segment_seq DESC, rowid DESC LIMIT 1",
            (round_id, ship_id),
        ).fetchone()
        self._conn.execute(
            """INSERT INTO quote_ship_accounts (
                   round_id, ship_id, segment_count, offer_count, total_segments,
                   complete_flag, last_segment_id, last_arrival_ts, updated_ts)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(round_id, ship_id) DO UPDATE SET
                   segment_count=excluded.segment_count, offer_count=excluded.offer_count,
                   total_segments=excluded.total_segments, complete_flag=excluded.complete_flag,
                   last_segment_id=excluded.last_segment_id, last_arrival_ts=excluded.last_arrival_ts,
                   updated_ts=excluded.updated_ts""",
            (
                round_id, ship_id, int(agg["seg_n"]), int(agg["offer_n"]),
                None if agg["total_seg"] is None else int(agg["total_seg"]),
                int(agg["complete_flag"] or 0),
                None if last_row is None else str(last_row["segment_id"]),
                float(agg["last_ts"] or 0.0), ts,
            ),
        )

    @_synchronized
    def list_quote_segments(self, round_id: str, ship_id: str | None = None) -> list[dict[str, Any]]:
        if ship_id is None:
            rows = self._conn.execute(
                "SELECT * FROM quote_segments WHERE round_id=? ORDER BY ship_id ASC, segment_seq ASC, rowid ASC",
                (round_id,),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM quote_segments WHERE round_id=? AND ship_id=? ORDER BY segment_seq ASC, rowid ASC",
                (round_id, ship_id),
            ).fetchall()
        return [self._quote_segment_row(r) for r in rows]

    @_synchronized
    def refresh_quote_ship_account(self, round_id: str, ship_id: str, now: float | None = None) -> dict[str, Any]:
        """用 SQL 聚合（不读取 offers_json）重建单船账摘要，保证分段高频并发落账为 O(段) 而非 O(全量报价)。"""
        ts = float(now if now is not None else time.time())
        with self._conn:
            self._refresh_ship_account_locked(round_id, ship_id, ts)
        return self.get_quote_ship_account(round_id, ship_id)  # type: ignore[return-value]

    @_synchronized
    def get_quote_ship_account(self, round_id: str, ship_id: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM quote_ship_accounts WHERE round_id=? AND ship_id=?",
            (round_id, ship_id),
        ).fetchone()
        return None if row is None else self._quote_ship_account_row(row)

    @_synchronized
    def list_quote_ship_accounts(self, round_id: str) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM quote_ship_accounts WHERE round_id=? ORDER BY ship_id ASC", (round_id,)
        ).fetchall()
        return [self._quote_ship_account_row(r) for r in rows]

    @staticmethod
    def _quote_ship_account_row(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "round_id": str(row["round_id"]),
            "ship_id": str(row["ship_id"]),
            "segment_count": int(row["segment_count"]),
            "offer_count": int(row["offer_count"]),
            "total_segments": None if row["total_segments"] is None else int(row["total_segments"]),
            "complete_flag": bool(row["complete_flag"]),
            "last_segment_id": row["last_segment_id"],
            "last_arrival_ts": float(row["last_arrival_ts"]),
            "updated_ts": float(row["updated_ts"]),
        }

    @_synchronized
    def save_board_publication(self, publication: dict[str, Any]) -> int:
        with self._conn:
            cur = self._conn.execute(
                """INSERT INTO board_publications (
                    round_id, scope, ship_id, kind, decision_code, reason, flip_risk,
                    ranking_signature, offer_count, payload_json, created_ts)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    str(publication["round_id"]), str(publication["scope"]),
                    publication.get("ship_id"), str(publication["kind"]),
                    str(publication.get("decision_code", "")), str(publication.get("reason", "")),
                    float(publication.get("flip_risk", 0.0)), publication.get("ranking_signature"),
                    int(publication.get("offer_count", 0)),
                    json.dumps(publication.get("payload", {}), ensure_ascii=False, sort_keys=True),
                    float(publication.get("created_ts", time.time())),
                ),
            )
            return int(cur.lastrowid)

    @_synchronized
    def list_board_publications(
        self,
        round_id: str,
        scope: str | None = None,
        ship_id: str | None = None,
        kind: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM board_publications WHERE round_id=?"
        args: list[Any] = [round_id]
        if scope is not None:
            sql += " AND scope=?"
            args.append(scope)
        if ship_id is not None:
            sql += " AND ship_id=?"
            args.append(ship_id)
        if kind is not None:
            sql += " AND kind=?"
            args.append(kind)
        sql += " ORDER BY pub_id DESC LIMIT ?"
        args.append(int(limit))
        rows = self._conn.execute(sql, args).fetchall()
        return [self._board_publication_row(r) for r in rows]

    @staticmethod
    def _quote_round_row(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "round_id": str(row["round_id"]),
            "epoch_version": int(row["epoch_version"]),
            "status": str(row["status"]),
            "sealed": bool(row["sealed"]),
            "expected_ships": list(json.loads(row["expected_ships_json"])),
            "policy": dict(json.loads(row["policy_json"])),
            "anchor_lock_gen": int(row["anchor_lock_gen"]),
            "anchor_step_index": int(row["anchor_step_index"]),
            "anchor_coef": [float(v) for v in json.loads(row["anchor_coef_json"])],
            "anchor_intercept": float(row["anchor_intercept"]),
            "final_dispatch_id": row["final_dispatch_id"],
            "final_ckpt_tag": row["final_ckpt_tag"],
            "final_lock_gen": None if row["final_lock_gen"] is None else int(row["final_lock_gen"]),
            "final_signature": row["final_signature"],
            "final_coef": None if row["final_coef_json"] is None else [float(v) for v in json.loads(row["final_coef_json"])],
            "final_intercept": None if row["final_intercept"] is None else float(row["final_intercept"]),
            "created_ts": float(row["created_ts"]),
            "updated_ts": float(row["updated_ts"]),
        }

    @staticmethod
    def _quote_segment_row(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "round_id": str(row["round_id"]),
            "segment_id": str(row["segment_id"]),
            "ship_id": str(row["ship_id"]),
            "segment_seq": int(row["segment_seq"]),
            "total_segments": None if row["total_segments"] is None else int(row["total_segments"]),
            "ship_complete": bool(row["ship_complete"]),
            "checksum": str(row["checksum"]),
            "offers": list(json.loads(row["offers_json"])),
            "offer_count": int(row["offer_count"]),
            "created_ts": float(row["created_ts"]),
        }

    @staticmethod
    def _board_publication_row(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "pub_id": int(row["pub_id"]),
            "round_id": str(row["round_id"]),
            "scope": str(row["scope"]),
            "ship_id": row["ship_id"],
            "kind": str(row["kind"]),
            "decision_code": str(row["decision_code"]),
            "reason": str(row["reason"]),
            "flip_risk": float(row["flip_risk"]),
            "ranking_signature": row["ranking_signature"],
            "offer_count": int(row["offer_count"]),
            "payload": dict(json.loads(row["payload_json"])),
            "created_ts": float(row["created_ts"]),
        }
