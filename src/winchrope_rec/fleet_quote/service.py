"""FleetQuoteHub：多船并发报价编排层。

设计契约（对应任务诉求）：

1. **各自落账**：每个 ``(round_id, ship_id)`` 的分段报价以 ``segment_id`` 幂等落 SQLite
   （与航次账本同库、WAL、SQL 锁串行），分段可乱序、可重放、进程重启后完整接续。
2. **各自出榜**：每船用轮次锚定权重、经现有 ``WinchRopeEngine.preview_ranking``
   （与 ``score_dispatch`` 榜单段同一套 M1-M5 服务与计算序）出只读预览榜；
   并发线程之间不共享任何可变评分缓冲。
3. **整批等价**：轮次齐套/封存后，沿用现有评分入口 ``WinchRopeEngine.score_dispatch``
   对全部已收报价做唯一一次整批提交，得到权威舰队榜与权重步进；各船终榜是该整批榜单
   按船的确定性投影，因此排序、分值与权重和“同负载串行整批”逐位一致。
4. **发布时机自决**：``publication.classify_publication`` 依据齐套状态、分段声明、
   静默窗/超时与翻榜风险输出 PUBLISH_FINAL / PUBLISH_PROVISIONAL / HOLD 及中文缘由。
"""

from __future__ import annotations

import hashlib
import sqlite3
import threading
import time
import uuid
from typing import TYPE_CHECKING, Any, Mapping, Sequence

from winchrope_rec.drum_combine.service import SCORE_PRECISION
from winchrope_rec.fleet_quote.contracts import (
    BatchEquivalenceReport,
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
from winchrope_rec.fleet_quote.publication import (
    DECISION_FINAL,
    DECISION_PROVISIONAL,
    RoundPublicationView,
    classify_publication,
)

if TYPE_CHECKING:
    from winchrope_rec.pipeline import WinchRopeEngine

SHIP_SIGNATURE_PREFIX = "ship-board-v1"


class FleetQuoteHub:
    """多船并发报价、分段续跑、分船出榜与发布时机裁决的应用服务。"""

    def __init__(self, engine: "WinchRopeEngine") -> None:
        self.engine = engine
        self.ledger = engine.ledger
        self._settle_locks_guard = threading.Lock()
        self._settle_locks: dict[str, threading.RLock] = {}

    # ------------------------------------------------------------------
    # 轮次与船账
    # ------------------------------------------------------------------

    def _settle_lock(self, round_id: str) -> threading.RLock:
        with self._settle_locks_guard:
            lock = self._settle_locks.get(round_id)
            if lock is None:
                lock = threading.RLock()
                self._settle_locks[round_id] = lock
            return lock

    def create_round(
        self,
        round_id: str | None = None,
        epoch_version: int | None = None,
        expected_ships: Sequence[str] | None = None,
        policy: PublicationPolicy | dict[str, Any] | None = None,
        now: float | None = None,
    ) -> QuoteRoundRecord:
        spec = self.ledger.read_epoch_spec(epoch_version)
        ts = float(now if now is not None else time.time())
        rid = str(round_id or f"QR-{spec.epoch_version}-{uuid.uuid4().hex[:10]}")
        existing = self.ledger.get_quote_round(rid)
        if existing is not None:
            return QuoteRoundRecord.from_row(existing)

        policy_obj = policy if isinstance(policy, PublicationPolicy) else PublicationPolicy.from_dict(policy)
        anchor = self.engine.accum.fetch_model_weights(spec.epoch_version)
        record = QuoteRoundRecord(
            round_id=rid,
            epoch_version=spec.epoch_version,
            status="OPEN",
            sealed=False,
            expected_ships=[str(s) for s in (expected_ships or [])],
            policy=policy_obj,
            anchor_lock_gen=anchor.lock_gen,
            anchor_step_index=anchor.step_index,
            anchor_coef=list(anchor.coef_vector),
            anchor_intercept=anchor.intercept,
            created_ts=ts,
            updated_ts=ts,
        )
        row = self.ledger.upsert_quote_round(_round_row_dict(record))
        return QuoteRoundRecord.from_row(row or _round_row_dict(record))

    def get_round_record(self, round_id: str) -> QuoteRoundRecord:
        row = self.ledger.get_quote_round(round_id)
        if row is None:
            raise QuoteRoundNotFound(round_id)
        return QuoteRoundRecord.from_row(row)

    def get_round_dict(self, round_id: str) -> dict[str, Any]:
        record = self.get_round_record(round_id)
        accounts = self.list_accounts(round_id)
        pubs = self.ledger.list_board_publications(round_id, limit=100)
        return {
            "round": record.to_dict(),
            "accounts": [a.to_dict() for a in accounts.values()],
            "publications": pubs[:20],
        }

    def seal_round(self, round_id: str) -> QuoteRoundRecord:
        row = self.ledger.seal_quote_round(round_id)
        if row is None:
            raise QuoteRoundNotFound(round_id)
        return QuoteRoundRecord.from_row(row)

    def list_segments(self, round_id: str, ship_id: str | None = None) -> list[dict[str, Any]]:
        return self.ledger.list_quote_segments(round_id, ship_id)

    def list_accounts(self, round_id: str) -> dict[str, ShipAccount]:
        rows = self.ledger.list_quote_ship_accounts(round_id)
        if rows:
            return {str(r["ship_id"]): self._account_from_row(r) for r in rows}
        # 兜底：账户表尚未物化时（例如直接写过分段表）从分段聚合重建。
        segments = self.ledger.list_quote_segments(round_id)
        grouped: dict[str, list[dict[str, Any]]] = {}
        for seg in segments:
            grouped.setdefault(str(seg["ship_id"]), []).append(seg)
        accounts: dict[str, ShipAccount] = {}
        for ship_id, segs in grouped.items():
            total_values = [int(s["total_segments"]) for s in segs if s.get("total_segments") is not None]
            total = max(total_values) if total_values else None
            complete = any(bool(s["ship_complete"]) for s in segs) and (
                total is None or len(segs) >= total
            )
            accounts[ship_id] = ShipAccount(
                round_id=round_id, ship_id=ship_id, segment_count=len(segs),
                offer_count=sum(int(s["offer_count"]) for s in segs),
                total_segments=total, complete=complete,
                last_segment_id=str(segs[-1]["segment_id"]),
                last_arrival_ts=max(float(s["created_ts"]) for s in segs),
                segment_ids=[str(s["segment_id"]) for s in segs],
            )
        return accounts

    @staticmethod
    def _account_from_row(row: dict[str, Any]) -> ShipAccount:
        total = row.get("total_segments")
        received = int(row["segment_count"])
        complete_flag = bool(row.get("complete_flag"))
        complete = complete_flag and (total is None or received >= int(total))
        return ShipAccount(
            round_id=str(row["round_id"]),
            ship_id=str(row["ship_id"]),
            segment_count=received,
            offer_count=int(row["offer_count"]),
            total_segments=None if total is None else int(total),
            complete=complete,
            last_segment_id=row.get("last_segment_id"),
            last_arrival_ts=float(row.get("last_arrival_ts", 0.0)),
        )

    def all_offers(self, round_id: str) -> list[dict[str, Any]]:
        return self._offers_from_segments(self.ledger.list_quote_segments(round_id))

    @staticmethod
    def _offers_from_segments(segments: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
        offers: list[dict[str, Any]] = []
        for seg in segments:
            offers.extend(dict(o) for o in seg.get("offers", []))
        return offers

    def ship_offers(self, round_id: str, ship_id: str) -> list[dict[str, Any]]:
        offers: list[dict[str, Any]] = []
        for seg in self.ledger.list_quote_segments(round_id, ship_id):
            offers.extend(dict(o) for o in seg["offers"])
        return offers

    # ------------------------------------------------------------------
    # 分段提报（幂等落账，可并发、可中断重放）
    # ------------------------------------------------------------------

    def submit_segment(
        self,
        round_id: str,
        ship_id: str,
        segment_id: str,
        offers: Sequence[Mapping[str, Any]],
        *,
        segment_seq: int = 0,
        total_segments: int | None = None,
        ship_complete: bool = False,
        epoch_version: int | None = None,
        include_board: bool = True,
        now: float | None = None,
    ) -> QuoteSubmissionResult:
        if not isinstance(offers, Sequence) or isinstance(offers, (str, bytes)):
            raise ValueError("offers must be a list of offer mappings")
        offer_list = [dict(o) for o in offers]
        if not ship_id or not segment_id:
            raise ValueError("ship_id and segment_id are required")

        record = self.ledger.get_quote_round(round_id)
        if record is None:
            record_obj = self.create_round(round_id=round_id, epoch_version=epoch_version, now=now)
        else:
            record_obj = QuoteRoundRecord.from_row(record)
            if record_obj.status == "SETTLED" or record_obj.sealed:
                raise QuoteRoundClosed(round_id, record_obj.status)

        ev = record_obj.epoch_version
        checksum = self.ledger.checksum_offers(offer_list, ev)
        existing = self.ledger.get_quote_segment(round_id, segment_id)
        duplicate = False
        if existing is not None:
            if existing["checksum"] != checksum:
                raise QuoteSegmentConflict(round_id, segment_id, existing["checksum"], checksum)
            seg_row = existing
            duplicate = True
        else:
            payload = {
                "round_id": round_id,
                "segment_id": segment_id,
                "ship_id": ship_id,
                "segment_seq": int(segment_seq),
                "total_segments": total_segments,
                "ship_complete": bool(ship_complete),
                "checksum": checksum,
                "offers": offer_list,
                "offer_count": len(offer_list),
                "created_ts": float(now if now is not None else time.time()),
            }
            try:
                seg_row = self.ledger.insert_quote_segment(payload)
            except sqlite3.IntegrityError:
                # 并发同 segment_id 竞争：回读做幂等裁决。
                raced = self.ledger.get_quote_segment(round_id, segment_id)
                if raced is None:
                    raise
                if raced["checksum"] != checksum:
                    raise QuoteSegmentConflict(round_id, segment_id, raced["checksum"], checksum) from None
                seg_row = raced
                duplicate = True

        account_row = self.ledger.get_quote_ship_account(round_id, ship_id)
        if account_row is None:  # 兜底：旧路径/直接写入分段表时补物化
            account_row = self.ledger.refresh_quote_ship_account(round_id, ship_id)
        account = self._account_from_row(account_row)
        board = self.build_ship_board(round_id, ship_id) if include_board else None
        return QuoteSubmissionResult(
            round=record_obj, segment=seg_row, account=account, duplicate=duplicate, board=board
        )

    # ------------------------------------------------------------------
    # 分船出榜（只读、线程安全；与 score_dispatch 榜单段同构）
    # ------------------------------------------------------------------

    def build_ship_board(
        self,
        round_id: str,
        ship_id: str,
        *,
        kind: str = "LIVE",
        generated_ts: float | None = None,
    ) -> ShipBoard:
        record = self.get_round_record(round_id)
        segments = self.ledger.list_quote_segments(round_id, ship_id)
        ts = float(generated_ts if generated_ts is not None else time.time())
        if not segments:
            return ShipBoard(
                round_id=round_id, ship_id=ship_id, kind=kind,
                epoch_version=record.epoch_version, generated_ts=ts,
            )
        offers = self._offers_from_segments(segments)
        preview = self.engine.preview_ranking(
            offers,
            record.epoch_version,
            coef_vector=record.anchor_coef or None,
            intercept=record.anchor_intercept,
            anchor_step_index=record.anchor_step_index,
            anchor_lock_gen=record.anchor_lock_gen,
            slice_size=record.policy.slice_size,
            dispatch_id=f"fleet-preview:{round_id}:{ship_id}",
        )
        return ShipBoard(
            round_id=round_id,
            ship_id=ship_id,
            kind=kind,
            epoch_version=record.epoch_version,
            rows=preview["recommendations"],
            ranking_signature=preview["ranking_signature"],
            offer_count=int(preview["counters"].get("kept_count", len(offers))),
            counters=preview["counters"],
            weights=preview["weights"],
            surge=preview["surge_arbiter"],
            generated_ts=ts,
        )

    def build_all_ship_boards(self, round_id: str, *, kind: str = "LIVE") -> dict[str, ShipBoard]:
        accounts = self.list_accounts(round_id)
        return {sid: self.build_ship_board(round_id, sid, kind=kind) for sid in sorted(accounts)}

    def get_board_dict(self, round_id: str, ship_id: str, *, persist: bool = False) -> dict[str, Any]:
        record = self.get_round_record(round_id)
        if record.status == "SETTLED":
            fleet_pubs = self.ledger.list_board_publications(
                round_id, scope="FLEET", kind="FINAL", limit=1
            )
            if fleet_pubs:
                boards = self._project_final_ship_boards(round_id, dict(fleet_pubs[0]["payload"]))
                if ship_id in boards:
                    return boards[ship_id].to_dict()
        pubs = self.ledger.list_board_publications(
            round_id, scope="SHIP", ship_id=ship_id, kind="PROVISIONAL", limit=1
        )
        if pubs:
            return dict(pubs[0]["payload"])
        board = self.build_ship_board(round_id, ship_id, kind="LIVE")
        data = board.to_dict()
        if persist:
            self.ledger.save_board_publication(
                {
                    "round_id": round_id, "scope": "SHIP", "ship_id": ship_id, "kind": "LIVE",
                    "decision_code": "ON_DEMAND_LIVE", "reason": "按需实时试算，未落发布决策",
                    "flip_risk": 0.0, "ranking_signature": board.ranking_signature,
                    "offer_count": board.offer_count, "payload": data,
                }
            )
        return data

    # ------------------------------------------------------------------
    # 发布时机裁决与执行
    # ------------------------------------------------------------------

    def build_view(self, round_id: str, now: float | None = None) -> RoundPublicationView:
        record = self.get_round_record(round_id)
        accounts = self.list_accounts(round_id)
        pubs = self.ledger.list_board_publications(round_id, limit=200)
        last_sig: dict[str, str] = {}
        last_event = record.updated_ts
        for pub in pubs:
            sid = pub.get("ship_id")
            if pub["scope"] == "SHIP" and sid and sid not in last_sig and pub.get("ranking_signature"):
                last_sig[sid] = str(pub["ranking_signature"])
            last_event = max(last_event, float(pub["created_ts"]))
        for acc in accounts.values():
            last_event = max(last_event, acc.last_arrival_ts)
        return RoundPublicationView(
            round_id=round_id,
            now_ts=float(now if now is not None else time.time()),
            status=record.status,
            sealed=record.sealed,
            expected_ships=list(record.expected_ships),
            policy=record.policy,
            accounts=accounts,
            last_published_signatures=last_sig,
            last_event_ts=last_event,
        )

    def evaluate_publication(self, round_id: str, now: float | None = None) -> PublicationDecision:
        return classify_publication(self.build_view(round_id, now=now))

    def publish_due(self, round_id: str, *, now: float | None = None, force_final: bool = False) -> dict[str, Any]:
        """按策略执行一次发布：终榜走整批结算，预览榜逐船落发布记录，HOLD 只返回缘由。"""
        view = self.build_view(round_id, now=now)
        decision = classify_publication(view)
        if force_final:
            decision = PublicationDecision(
                decision=DECISION_FINAL, scope="FLEET",
                targets=sorted(view.accounts), reason_code="MANUAL_FORCE_FINAL",
                reason="调用方显式封存并要求立即整批终榜。", round_id=round_id,
                now_ts=view.now_ts, accounts=[a.to_dict() for a in view.accounts],
            )

        if decision.decision == DECISION_FINAL:
            settlement = self.settle_round(round_id)
            return {
                "decision": decision.to_dict(),
                "settlement": settlement.to_dict(),
                "boards": {sid: b.to_dict() for sid, b in settlement.ship_boards.items()},
                "publication_ids": [],
            }

        if decision.decision == DECISION_PROVISIONAL:
            boards: dict[str, ShipBoard] = {}
            pub_ids: list[int] = []
            risks: list[float] = []
            for ship_id in decision.targets:
                board = self.build_ship_board(round_id, ship_id, kind="PROVISIONAL")
                last_sig = view.last_published_signatures.get(ship_id)
                risk = self._observed_flip_risk(view.accounts[ship_id], board, last_sig)
                risks.append(risk)
                board.publication = {
                    "decision_code": decision.reason_code,
                    "reason": decision.reason,
                    "flip_risk": risk,
                    "published_at": time.time(),
                }
                pub_id = self.ledger.save_board_publication(
                    {
                        "round_id": round_id, "scope": "SHIP", "ship_id": ship_id,
                        "kind": "PROVISIONAL", "decision_code": decision.reason_code,
                        "reason": decision.reason, "flip_risk": risk,
                        "ranking_signature": board.ranking_signature,
                        "offer_count": board.offer_count, "payload": board.to_dict(),
                    }
                )
                pub_ids.append(pub_id)
                boards[ship_id] = board
            if risks:
                decision.flip_risk = round(max(decision.flip_risk, max(risks)), 6)
            return {
                "decision": decision.to_dict(),
                "settlement": None,
                "boards": {sid: b.to_dict() for sid, b in boards.items()},
                "publication_ids": pub_ids,
            }

        latest = self.ledger.list_board_publications(round_id, scope="SHIP", kind="PROVISIONAL", limit=50)
        return {
            "decision": decision.to_dict(),
            "settlement": None,
            "boards": {
                str(p["ship_id"]): dict(p["payload"])
                for p in latest
                if p.get("ship_id")
            },
            "publication_ids": [],
        }

    # ------------------------------------------------------------------
    # 权威整批结算：沿用现有 score_dispatch 入口一次评分 + 各船终榜投影
    # ------------------------------------------------------------------

    def settle_round(
        self,
        round_id: str,
        *,
        dispatch_id: str | None = None,
        expected_lock_gen: int | None = None,
        slice_size: int | None = None,
    ) -> FleetSettlement:
        with self._settle_lock(round_id):
            record = self.get_round_record(round_id)
            if record.status == "SETTLED" and record.final_ckpt_tag is not None:
                return self._load_settlement(round_id, record)

            segments = self.ledger.list_quote_segments(round_id)
            all_offers = self._offers_from_segments(segments)
            if not all_offers:
                raise ValueError(f"round {round_id} has no quotes to settle")
            ev = record.epoch_version
            use_slice = int(slice_size or record.policy.slice_size or 4)
            disp_id = dispatch_id or f"fleet-quote:{round_id}:final"
            lock_expect = record.anchor_lock_gen if expected_lock_gen is None else expected_lock_gen

            score_result = self.engine.score_dispatch(
                dispatch_id=disp_id,
                raw_offers=all_offers,
                epoch_version=ev,
                slice_size=use_slice,
                expected_lock_gen=lock_expect,
            )

            replayed = bool(score_result.get("replayed_token")) and "recommendations" not in score_result
            if replayed:
                # 崩溃恢复：检查点/幂等令牌已提交但榜单快照未落，用轮次锚定权重重算同构榜单。
                rebuilt = self.engine.preview_ranking(
                    all_offers,
                    ev,
                    coef_vector=record.anchor_coef or None,
                    intercept=record.anchor_intercept,
                    anchor_step_index=record.anchor_step_index,
                    anchor_lock_gen=record.anchor_lock_gen,
                    slice_size=use_slice,
                    dispatch_id=f"{disp_id}:rebuild",
                )
                rows = rebuilt["recommendations"]
                signature = rebuilt["ranking_signature"]
                counters = rebuilt["counters"]
                surge = rebuilt["surge_arbiter"]
                # 幂等重放返回的是已提交检查点的步进后权重（崩溃恢复时轮次行可能尚未更新）。
                coef_after = [float(v) for v in score_result.get("coef_after", record.anchor_coef)]
                intercept_after = float(score_result.get("intercept_after", record.anchor_intercept))
                lock_gen = int(score_result.get("lock_gen", record.anchor_lock_gen + 1))
                ckpt_tag = score_result.get("ckpt_tag")
            else:
                rows = list(score_result["recommendations"])
                signature = str(score_result["ranking_signature"])
                counters = dict(score_result.get("counters", {}))
                surge = dict(score_result.get("surge_arbiter", {}))
                step_outcome = dict(score_result.get("step_outcome", {}))
                coef_after = [float(v) for v in step_outcome.get("coef_after", score_result.get("coef_after", []))]
                intercept_after = float(
                    step_outcome.get("intercept_after", score_result.get("intercept_after", record.anchor_intercept))
                )
                lock_gen = int(score_result.get("lock_gen", record.anchor_lock_gen + 1))
                ckpt_tag = score_result.get("ckpt_tag")

            ship_map = self._build_ship_key_map(segments)
            accounts = self.list_accounts(round_id)
            final_weights = {
                "epoch_version": ev,
                "lock_gen": lock_gen,
                "coef_vector": coef_after,
                "intercept": intercept_after,
                "anchor_coef_vector": list(record.anchor_coef),
                "anchor_intercept": record.anchor_intercept,
            }
            fleet_board = {
                "round_id": round_id,
                "board_kind": "FINAL",
                "scope": "FLEET",
                "ship_id": None,
                "epoch_version": ev,
                "dispatch_id": disp_id,
                "ranking_signature": signature,
                "offer_count": counters.get("kept_count", len(all_offers)),
                "rows": rows,
                "counters": counters,
                "weights": final_weights,
                "surge": surge,
                "generated_ts": time.time(),
                "equivalence_note": "整批一次 score_dispatch 产物；各船终榜为本榜单按 ship_id 的确定性投影",
            }

            ship_boards: dict[str, ShipBoard] = {}
            grouped_rows: dict[str, list[dict[str, Any]]] = {sid: [] for sid in accounts}
            for row in rows:
                sid = ship_map.get((str(row["voyage_id"]), str(row["rope_sku"])))
                if sid is None:
                    continue
                grouped_rows.setdefault(sid, []).append(row)
            for sid in sorted(accounts):
                ship_rows = grouped_rows.get(sid, [])
                sig = self._signature_for_rows(ev, ship_rows)
                board = ShipBoard(
                    round_id=round_id, ship_id=sid, kind="FINAL", epoch_version=ev,
                    rows=ship_rows, ranking_signature=sig,
                    offer_count=accounts[sid].offer_count,
                    counters=counters, weights=final_weights, surge=surge,
                    generated_ts=time.time(),
                    publication={
                        "decision_code": "WHOLE_BATCH_FINAL_PROJECTION",
                        "reason": "整批终榜按船投影：排序键、分值与应用权重与整批评分完全一致",
                        "flip_risk": 0.0,
                    },
                )
                ship_boards[sid] = board

            settlement_meta = {
                "dispatch_id": disp_id,
                "ckpt_tag": ckpt_tag,
                "lock_gen": lock_gen,
                "ranking_signature": signature,
                "coef_after": coef_after,
                "intercept_after": intercept_after,
            }
            updated = self.ledger.mark_quote_round_settled(round_id, settlement_meta)
            record = QuoteRoundRecord.from_row(updated or self.ledger.get_quote_round(round_id) or {})

            self.ledger.save_board_publication({
                "round_id": round_id, "scope": "FLEET", "ship_id": None, "kind": "FINAL",
                "decision_code": "WHOLE_BATCH_SETTLEMENT",
                "reason": "全部已收报价经现有评分入口整批一次评分并落检查点，舰队终榜与权重即整批一致结果",
                "flip_risk": 0.0, "ranking_signature": signature,
                "offer_count": fleet_board["offer_count"], "payload": fleet_board,
            })
            # 各船终榜不重复落 payload：它们是舰队终榜按 (voyage_id, rope_sku)->ship_id
            # 的确定性投影，重启/查询时由同一份舰队终榜重建，避免双份序列化与潜在漂移。
            return FleetSettlement(
                round=record,
                score_result=score_result,
                fleet_board=fleet_board,
                ship_boards=ship_boards,
                dispatch_id=disp_id,
                replayed=replayed,
            )

    def _load_settlement(self, round_id: str, record: QuoteRoundRecord) -> FleetSettlement:
        fleet_pubs = self.ledger.list_board_publications(
            round_id, scope="FLEET", kind="FINAL", limit=1
        )
        fleet_board = dict(fleet_pubs[0]["payload"]) if fleet_pubs else {"round_id": round_id, "rows": []}
        ship_boards = self._project_final_ship_boards(round_id, fleet_board) if fleet_pubs else {}
        score_result = {
            "dispatch_id": record.final_dispatch_id,
            "ckpt_tag": record.final_ckpt_tag,
            "lock_gen": record.final_lock_gen,
            "ranking_signature": record.final_signature,
            "coef_after": record.final_coef,
            "intercept_after": record.final_intercept,
            "replayed_token": True,
        }
        return FleetSettlement(
            round=record, score_result=score_result, fleet_board=fleet_board,
            ship_boards=ship_boards, dispatch_id=record.final_dispatch_id or f"fleet-quote:{round_id}:final",
            replayed=True,
        )

    def _project_final_ship_boards(
        self, round_id: str, fleet_board: dict[str, Any]
    ) -> dict[str, ShipBoard]:
        """从唯一的舰队终榜投影出各船终榜（重启/查询路径与结算当次内存产物同构）。"""
        segments = self.ledger.list_quote_segments(round_id)
        ship_map = self._build_ship_key_map(segments)
        accounts = self.list_accounts(round_id)
        rows = list(fleet_board.get("rows", []))
        grouped: dict[str, list[dict[str, Any]]] = {sid: [] for sid in accounts}
        for row in rows:
            sid = ship_map.get((str(row.get("voyage_id", "")), str(row.get("rope_sku", ""))))
            if sid is not None:
                grouped.setdefault(sid, []).append(row)
        ev = int(fleet_board.get("epoch_version", 1))
        weights = dict(fleet_board.get("weights", {}))
        surge = dict(fleet_board.get("surge", {}))
        counters = dict(fleet_board.get("counters", {}))
        ts = float(fleet_board.get("generated_ts") or time.time())
        boards: dict[str, ShipBoard] = {}
        for sid in sorted(accounts):
            ship_rows = grouped.get(sid, [])
            boards[sid] = ShipBoard(
                round_id=round_id, ship_id=sid, kind="FINAL", epoch_version=ev,
                rows=ship_rows, ranking_signature=self._signature_for_rows(ev, ship_rows),
                offer_count=accounts[sid].offer_count, counters=counters, weights=weights,
                surge=surge, generated_ts=ts,
                publication={
                    "decision_code": "WHOLE_BATCH_FINAL_PROJECTION",
                    "reason": "该船终榜为整批规范排序的按船投影，行序/分值/权重与整批一致",
                    "flip_risk": 0.0,
                },
            )
        return boards

    # ------------------------------------------------------------------
    # 重启接续与整批等价对账
    # ------------------------------------------------------------------

    def resume_round(self, round_id: str, *, auto_settle: bool = False) -> ResumeReport:
        record = self.get_round_record(round_id)
        segments = self.ledger.list_quote_segments(round_id)
        recovered_offers = sum(int(s["offer_count"]) for s in segments)
        accounts = self.list_accounts(round_id)

        if record.status == "SETTLED":
            settlement = self._load_settlement(round_id, record)
            finals = self.ledger.list_board_publications(round_id, kind="FINAL", limit=50)
            return ResumeReport(
                round=record, recovered_segments=len(segments), recovered_offers=recovered_offers,
                accounts=accounts, boards=settlement.ship_boards,
                final_publications=finals, settled=True,
            )

        boards = self.build_all_ship_boards(round_id, kind="LIVE")
        report = ResumeReport(
            round=record, recovered_segments=len(segments), recovered_offers=recovered_offers,
            accounts=accounts, boards=boards, final_publications=[], settled=False,
        )
        if auto_settle:
            decision = self.evaluate_publication(round_id)
            if decision.decision == DECISION_FINAL:
                settlement = self.settle_round(round_id)
                report.settled = True
                report.boards = settlement.ship_boards
                report.round = settlement.round
                report.final_publications = self.ledger.list_board_publications(
                    round_id, kind="FINAL", limit=50
                )
        return report

    def compare_with_serial_batch(
        self,
        round_id: str,
        *,
        policy_file: str | None = None,
        slice_size: int | None = None,
    ) -> BatchEquivalenceReport:
        """在全新引擎上把本轮全部已收报价串行整批跑一遍，与轮次权威结果对账。"""
        from winchrope_rec.pipeline import WinchRopeEngine

        record = self.get_round_record(round_id)
        offers = self.all_offers(round_id)
        settlement = self.settle_round(round_id)
        concurrent_rows = settlement.fleet_board.get("rows", [])

        ref_engine = WinchRopeEngine(dsn=":memory:", policy_file=policy_file or self.engine.policy_file)
        try:
            serial = ref_engine.score_dispatch(
                dispatch_id=f"serial-reference:{round_id}",
                raw_offers=offers,
                epoch_version=record.epoch_version,
                slice_size=int(slice_size or record.policy.slice_size or 4),
            )
        finally:
            ref_engine.dispose()

        serial_rows = serial["recommendations"]
        c_keys = [(str(r["rope_sku"]), str(r["voyage_id"])) for r in concurrent_rows]
        s_keys = [(str(r["rope_sku"]), str(r["voyage_id"])) for r in serial_rows]
        ranking_identical = c_keys == s_keys
        score_drift = 0.0
        for cr, sr in zip(concurrent_rows, serial_rows):
            score_drift = max(score_drift, abs(float(cr["rounded_score"]) - float(sr["rounded_score"])))

        c_coef = [float(v) for v in settlement.fleet_board.get("weights", {}).get("coef_vector", [])]
        # fleet_board.weights 是步进后权重；串行结果取 step_outcome.coef_after。
        s_coef = [float(v) for v in serial["step_outcome"]["coef_after"]]
        weight_drift = max((abs(a - b) for a, b in zip(c_coef, s_coef)), default=0.0)
        c_int = float(settlement.fleet_board.get("weights", {}).get("intercept", 0.0))
        s_int = float(serial["step_outcome"]["intercept_after"])
        weight_drift = max(weight_drift, abs(c_int - s_int))

        equivalent = ranking_identical and weight_drift <= 1e-12 and score_drift <= 1e-12
        return BatchEquivalenceReport(
            round_id=round_id,
            equivalent=equivalent,
            ranking_identical=ranking_identical,
            weight_max_drift=weight_drift,
            score_max_drift=score_drift,
            concurrent_signature=str(settlement.fleet_board.get("ranking_signature", "")),
            serial_signature=str(serial["ranking_signature"]),
            concurrent_top=[k[0] for k in c_keys[:10]],
            serial_top=[k[0] for k in s_keys[:10]],
            detail={
                "concurrent_coef_after": c_coef,
                "serial_coef_after": s_coef,
                "concurrent_intercept_after": c_int,
                "serial_intercept_after": s_int,
                "serial_ckpt_tag": serial.get("ckpt_tag"),
                "concurrent_dispatch_id": settlement.dispatch_id,
            },
        )

    # ------------------------------------------------------------------
    # 辅助
    # ------------------------------------------------------------------

    @staticmethod
    def _build_ship_key_map(segments: Sequence[dict[str, Any]]) -> dict[tuple[str, str], str]:
        mapping: dict[tuple[str, str], str] = {}
        for seg in segments:
            sid = str(seg["ship_id"])
            for offer in seg.get("offers", []):
                key = (str(offer.get("voyage_id", "")), str(offer.get("rope_sku", "")))
                mapping.setdefault(key, sid)
        return mapping

    @staticmethod
    def _signature_for_rows(epoch_version: int, rows: Sequence[dict[str, Any]]) -> str:
        body = "|".join(f"{r['rope_sku']}:{float(r['rounded_score']):.{SCORE_PRECISION}f}" for r in rows)
        return hashlib.sha256(
            f"{SHIP_SIGNATURE_PREFIX}:e{epoch_version}|{len(rows)}|{body}".encode("utf-8")
        ).hexdigest()[:20]

    @staticmethod
    def _observed_flip_risk(account: ShipAccount, board: ShipBoard, last_signature: str | None) -> float:
        if last_signature is None:
            sig_factor = 0.5  # 首次发布，无历史榜可比
        elif last_signature == board.ranking_signature:
            sig_factor = 0.0
        else:
            sig_factor = 1.0
        completeness = 0.0 if account.complete else 0.6
        return round(min(1.0, 0.6 * sig_factor + 0.4 * completeness), 4)

    @staticmethod
    def _board_from_payload(payload: dict[str, Any], *, kind: str) -> ShipBoard:
        return ShipBoard(
            round_id=str(payload.get("round_id", "")),
            ship_id=str(payload.get("ship_id", "")),
            kind=kind,
            epoch_version=int(payload.get("epoch_version", 1)),
            rows=list(payload.get("rows", [])),
            ranking_signature=str(payload.get("ranking_signature", "")),
            offer_count=int(payload.get("offer_count", 0)),
            counters=dict(payload.get("counters", {})),
            weights=dict(payload.get("weights", {})),
            surge=dict(payload.get("surge", {})),
            generated_ts=float(payload.get("generated_ts", 0.0)),
            publication=payload.get("publication"),
        )


def _round_row_dict(record: QuoteRoundRecord) -> dict[str, Any]:
    return {
        "round_id": record.round_id,
        "epoch_version": record.epoch_version,
        "status": record.status,
        "sealed": record.sealed,
        "expected_ships": list(record.expected_ships),
        "policy": record.policy.to_dict(),
        "anchor_lock_gen": record.anchor_lock_gen,
        "anchor_step_index": record.anchor_step_index,
        "anchor_coef": list(record.anchor_coef),
        "anchor_intercept": record.anchor_intercept,
        "created_ts": record.created_ts,
        "updated_ts": record.updated_ts,
    }
