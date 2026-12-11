"""M2 缆绳破断拉力/自重比/弯曲疲劳/防扭系数版本化平移缩放与零方差保护服务。"""

from __future__ import annotations

import math
from typing import Sequence

from winchrope_rec.cruise_intake.contracts import (
    ROPE_METRIC_KEYS,
    CruiseBatchBundle,
    RopeOffer,
    RopeSlice,
)
from winchrope_rec.vessel_ledger.contracts import ScoringEpochSpec
from winchrope_rec.vessel_ledger.service import VesselLedgerService

from .contracts import (
    AnchorScalerPlan,
    ScaledRopeOffer,
    ScaledRopeSlice,
    SeriesMomentSummary,
)

WIDTH_EPS = 1e-12
Z_MAGNITUDE_CAP = 36.0
UPPER_RESCALE_EDGE = 1e55
LOWER_RESCALE_EDGE = 1e-55
BAD_SENTINELS = frozenset({-8888.0, -9999.0, 999999.0})
METRIC_SIGNS = (1.0, -1.0, 1.0, 1.0)


class TensionFeatService:
    """执行版本锚定平移缩放、方向对齐、零方差兜底与大偏置稳健统计。"""

    def __init__(self, ledger: VesselLedgerService) -> None:
        self._ledger = ledger

    def load_scaler_plan(self, epoch_version: int | None = None) -> AnchorScalerPlan:
        spec = self._ledger.read_epoch_spec(epoch_version)
        return self._compile_plan(spec)

    def scale_bundle(self, bundle: CruiseBatchBundle) -> list[ScaledRopeSlice]:
        spec = self._ledger.read_epoch_spec(bundle.epoch_version)
        plan = self._compile_plan(spec)
        return [self.scale_slice(slc, plan) for slc in bundle.slices]

    def scale_slice(self, slc: RopeSlice, plan: AnchorScalerPlan) -> ScaledRopeSlice:
        if slc.epoch_version != plan.epoch_version:
            raise ValueError(
                f"epoch mismatch between slice v{slc.epoch_version} and scaler v{plan.epoch_version}"
            )
        scaled = [self._encode_offer(offer, plan) for offer in slc.offers]
        return ScaledRopeSlice(
            slice_id=slc.slice_id,
            epoch_version=plan.epoch_version,
            plan=plan,
            offers=scaled,
        )

    def stable_series_moments(
        self,
        metric_key: str,
        raw_series: Sequence[float],
    ) -> SeriesMomentSummary:
        """采用首项平移 + 最大幅值缩放 + math.fsum 精确求矩，规避大数消去与上下溢。"""
        vals = [float(x) for x in raw_series if math.isfinite(x) and float(x) not in BAD_SENTINELS]
        n = len(vals)
        if n == 0:
            return SeriesMomentSummary(metric_key, 0, 0.0, 0.0, 1.0, True, False)

        sorted_vals = sorted(vals)
        base_shift = sorted_vals[0]
        shifted = [v - base_shift for v in sorted_vals]
        max_mag = max((abs(d) for d in shifted), default=0.0)
        if max_mag == 0.0:
            return SeriesMomentSummary(metric_key, n, base_shift, 0.0, 1.0, True, False)

        rescaled = max_mag > UPPER_RESCALE_EDGE or max_mag < LOWER_RESCALE_EDGE
        factor = max_mag if rescaled else 1.0
        unit_deltas = [d / factor for d in shifted]

        mean_unit = math.fsum(unit_deltas) / n
        residuals = [u - mean_unit for u in unit_deltas]
        var_unit = max(0.0, math.fsum(r * r for r in residuals) / n)
        std_unit = math.sqrt(var_unit)

        mean_val = base_shift + mean_unit * factor
        std_val = std_unit * factor
        if rescaled:
            var_val = 0.0 if factor > 1e140 else (std_val * std_val)
        else:
            var_val = var_unit

        fallback = (not math.isfinite(std_val)) or std_val <= WIDTH_EPS
        if fallback:
            std_val = 1.0
        return SeriesMomentSummary(
            metric_key=metric_key,
            valid_n=n,
            mean=mean_val,
            variance=var_val if math.isfinite(var_val) else 0.0,
            stdev=std_val,
            zero_var_fallback=fallback,
            magnitude_rescaled=rescaled,
        )

    def safe_scale_values(
        self,
        values: Sequence[float],
        shift: float,
        width: float,
    ) -> list[float]:
        """对输入浮点列表执行零宽度保护与哨兵值置零缩放。"""
        eff_w = abs(width) if (math.isfinite(width) and abs(width) > WIDTH_EPS) else 1.0
        out: list[float] = []
        for item in values:
            val = float(item)
            if (not math.isfinite(val)) or val in BAD_SENTINELS:
                out.append(0.0)
                continue
            out.append(self._safe_div(val - shift, eff_w))
        return out

    def _encode_offer(self, offer: RopeOffer, plan: AnchorScalerPlan) -> ScaledRopeOffer:
        raw = offer.raw_metrics()
        vec: list[float] = []
        for idx, val in enumerate(raw):
            if val in BAD_SENTINELS or not math.isfinite(val):
                vec.append(0.0)
            else:
                z = self._safe_div(val - plan.shifts[idx], plan.widths[idx]) * plan.signs[idx]
                vec.append(z)
        clamped_label = max(0.0, min(1.0, offer.match_label))
        return ScaledRopeOffer(
            rope_sku=offer.rope_sku,
            voyage_id=offer.voyage_id,
            duty_class=offer.duty_class,
            epoch_version=plan.epoch_version,
            feature_vec=vec,
            breaking_load_kn=offer.breaking_load_kn,
            wave_height_m=offer.wave_height_m,
            match_label=clamped_label,
            offer_weight=1.0,
        )

    @staticmethod
    def _compile_plan(spec: ScoringEpochSpec) -> AnchorScalerPlan:
        shifts: list[float] = []
        widths: list[float] = []
        guarded: list[str] = []
        for key in ROPE_METRIC_KEYS:
            anchor = spec.scaler_anchors.get(key, {})
            sh = float(anchor.get("shift", 0.0))
            wd = float(anchor.get("width", 1.0))
            if not math.isfinite(wd) or abs(wd) <= WIDTH_EPS:
                guarded.append(key)
                wd = 1.0
            shifts.append(sh)
            widths.append(abs(wd))
        return AnchorScalerPlan(
            epoch_version=spec.epoch_version,
            shifts=shifts,
            widths=widths,
            signs=list(METRIC_SIGNS),
            zero_width_guarded=guarded,
        )

    @staticmethod
    def _safe_div(num: float, den: float) -> float:
        if not math.isfinite(num) or not math.isfinite(den) or abs(den) <= WIDTH_EPS:
            return 0.0
        if abs(num) > UPPER_RESCALE_EDGE or abs(den) < LOWER_RESCALE_EDGE:
            mn, en = math.frexp(num)
            md, ed = math.frexp(den)
            diff_e = en - ed
            if diff_e > 70:
                return Z_MAGNITUDE_CAP if (mn * md) >= 0 else -Z_MAGNITUDE_CAP
            if diff_e < -70:
                return 0.0
            q = math.ldexp(mn / md, diff_e)
        else:
            q = num / den
        return max(-Z_MAGNITUDE_CAP, min(Z_MAGNITUDE_CAP, q))
