"""M1 多航次海况抓斗采样候选缆绳微批切分、空档位掩码与未来时间窗拦截服务。"""

from __future__ import annotations

import math
from typing import Iterable, Mapping

from winchrope_rec.vessel_ledger.contracts import ScoringEpochSpec
from winchrope_rec.vessel_ledger.service import VesselLedgerService

from .contracts import CruiseBatchBundle, CruiseFilterCounters, RopeOffer, RopeSlice

MAX_ABS_METRIC = 1e150


class CruiseIntakeService:
    """负责航次候选缆绳解析、空档位掩码屏蔽、时间窗截断、撤回剔除与微批切分。"""

    def __init__(self, ledger: VesselLedgerService) -> None:
        self._ledger = ledger

    def collect_cruise_batch(
        self,
        dispatch_id: str,
        raw_offers: Iterable[Mapping[str, object] | RopeOffer],
        epoch_version: int | None = None,
        slice_size: int = 4,
        horizon_override: int | None = None,
    ) -> CruiseBatchBundle:
        if slice_size < 1:
            raise ValueError("slice_size must be >= 1")
        spec = self._ledger.read_epoch_spec(epoch_version)
        horizon = spec.horizon_ts if horizon_override is None else int(horizon_override)
        floor_ts = horizon - spec.window_depth_sec
        # 撤回航次集合一次性加载（避免逐报价加锁查询 SQLite；语义与逐条 is_voyage_retracted 一致）。
        retracted_voyages = self._retracted_voyage_ids(spec.epoch_version)

        kept: list[RopeOffer] = []
        incoming = 0
        inactive_cnt = 0
        future_cnt = 0
        expired_cnt = 0
        retracted_cnt = 0
        corrupted_cnt = 0

        for item in raw_offers:
            incoming += 1
            offer = self._normalize_offer(item, spec.epoch_version)
            if not offer.slot_active or self._is_empty_slot(offer):
                inactive_cnt += 1
                continue
            if not self._values_finite(offer):
                corrupted_cnt += 1
                continue
            if offer.recorded_ts > horizon:
                future_cnt += 1
                continue
            if offer.recorded_ts < floor_ts:
                expired_cnt += 1
                continue
            if offer.voyage_id in retracted_voyages:
                retracted_cnt += 1
                continue
            kept.append(offer)

        kept.sort(key=lambda o: o.canonical_tuple())
        slices = self._chunk_offers(kept, spec, horizon, slice_size)
        counters = CruiseFilterCounters(
            incoming_count=incoming,
            kept_count=len(kept),
            inactive_slot_count=inactive_cnt,
            future_ts_count=future_cnt,
            expired_ts_count=expired_cnt,
            retracted_voyage_count=retracted_cnt,
            corrupted_numeric_count=corrupted_cnt,
        )
        return CruiseBatchBundle(
            dispatch_id=dispatch_id,
            epoch_version=spec.epoch_version,
            horizon_ts=horizon,
            slices=slices,
            counters=counters,
        )

    def pad_empty_drum_slots(
        self,
        offers: list[dict[str, object]],
        extra_slots: int,
    ) -> list[dict[str, object]]:
        """向原始候选列表注入未激活绞车空档位，用于验证严格零贡献隔离。"""
        out = [dict(row) for row in offers]
        for idx in range(extra_slots):
            out.append(
                {
                    "rope_sku": f"WR-EMPTY-{idx:03d}",
                    "voyage_id": "VOY-PAD",
                    "duty_class": "EMPTY",
                    "recorded_ts": 0,
                    "breaking_load_kn": -8888.0,
                    "weight_buoyancy_ratio": -99.0,
                    "bend_fatigue_cycles": 1e9,
                    "torque_balance_idx": -50.0,
                    "wave_height_m": 88.0,
                    "match_label": 0.0,
                    "slot_active": False,
                }
            )
        return out

    @staticmethod
    def _normalize_offer(
        item: Mapping[str, object] | RopeOffer,
        epoch_version: int,
    ) -> RopeOffer:
        if isinstance(item, RopeOffer):
            return RopeOffer(
                rope_sku=item.rope_sku,
                voyage_id=item.voyage_id,
                duty_class=item.duty_class,
                recorded_ts=item.recorded_ts,
                breaking_load_kn=item.breaking_load_kn,
                weight_buoyancy_ratio=item.weight_buoyancy_ratio,
                bend_fatigue_cycles=item.bend_fatigue_cycles,
                torque_balance_idx=item.torque_balance_idx,
                wave_height_m=item.wave_height_m,
                match_label=item.match_label,
                slot_active=item.slot_active,
                epoch_version=epoch_version,
            )
        return RopeOffer(
            rope_sku=str(item["rope_sku"]),
            voyage_id=str(item["voyage_id"]),
            duty_class=str(item.get("duty_class", "STD-GALV")),
            recorded_ts=int(item["recorded_ts"]),
            breaking_load_kn=float(item["breaking_load_kn"]),
            weight_buoyancy_ratio=float(item["weight_buoyancy_ratio"]),
            bend_fatigue_cycles=float(item["bend_fatigue_cycles"]),
            torque_balance_idx=float(item["torque_balance_idx"]),
            wave_height_m=float(item.get("wave_height_m", 2.5)),
            match_label=float(item["match_label"]),
            slot_active=bool(item.get("slot_active", True)),
            epoch_version=epoch_version,
        )

    @staticmethod
    def _is_empty_slot(offer: RopeOffer) -> bool:
        return offer.duty_class.upper() == "EMPTY" or offer.rope_sku.startswith("WR-EMPTY")

    def _retracted_voyage_ids(self, epoch_version: int) -> set[str]:
        """一次性取本版本已撤回航次集合；优先账本批量接口，兼容只提供逐条查询的账本实现。"""
        bulk = getattr(self._ledger, "list_retracted_voyage_ids", None)
        if callable(bulk):
            return {str(v) for v in bulk(epoch_version)}
        list_holds = getattr(self._ledger, "list_surge_holds", None)
        if callable(list_holds):
            return {str(h.voyage_id) for h in list_holds(epoch_version) if getattr(h, "retracted", False)}
        return set()

    @staticmethod
    def _values_finite(offer: RopeOffer) -> bool:
        nums = (
            offer.breaking_load_kn,
            offer.weight_buoyancy_ratio,
            offer.bend_fatigue_cycles,
            offer.torque_balance_idx,
            offer.wave_height_m,
            offer.match_label,
        )
        return all(math.isfinite(x) and abs(x) <= MAX_ABS_METRIC for x in nums)

    @staticmethod
    def _chunk_offers(
        kept: list[RopeOffer],
        spec: ScoringEpochSpec,
        horizon: int,
        slice_size: int,
    ) -> list[RopeSlice]:
        if not kept:
            return []
        slices: list[RopeSlice] = []
        for idx in range(0, len(kept), slice_size):
            batch = kept[idx : idx + slice_size]
            slices.append(
                RopeSlice(
                    slice_id=len(slices),
                    epoch_version=spec.epoch_version,
                    horizon_ts=horizon,
                    offers=batch,
                    empty_tail_slots=max(0, slice_size - len(batch)),
                )
            )
        return slices
