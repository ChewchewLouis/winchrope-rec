"""M3 多航次分片规范键排序 math.fsum 精确累积与确定性配型排序融合服务。"""

from __future__ import annotations

import hashlib
import math
from typing import Mapping, Sequence

from winchrope_rec.tension_feat.contracts import ScaledRopeOffer, ScaledRopeSlice

from .contracts import FusedDrumRanking, RecommendedRopeRow, VoyageGradShard

MARGIN_CLAMP = 40.0
SCORE_PRECISION = 8


class DrumCombineService:
    """按航次与缆绳编码规范排序，使用 math.fsum 精确合并平滑边际排序梯度与推荐列表。"""

    def combine_slices(
        self,
        slices: Sequence[ScaledRopeSlice],
        coef_vector: Sequence[float],
        intercept: float,
        voyage_scale_overrides: Mapping[str, float] | None = None,
        sku_scale_overrides: Mapping[str, float] | None = None,
    ) -> FusedDrumRanking:
        offers: list[ScaledRopeOffer] = []
        epoch_version = 1
        for slc in slices:
            epoch_version = slc.epoch_version
            offers.extend(slc.offers)

        offers.sort(key=lambda o: o.canonical_pair())
        v_over = voyage_scale_overrides or {}
        s_over = sku_scale_overrides or {}

        by_voyage: dict[str, list[ScaledRopeOffer]] = {}
        for off in offers:
            by_voyage.setdefault(off.voyage_id, []).append(off)

        shards = [
            self._reduce_voyage_shard(
                voyage_id=vid,
                epoch_version=epoch_version,
                items=by_voyage[vid],
                coef_vector=coef_vector,
                intercept=intercept,
                voyage_override=v_over.get(vid, 1.0),
                sku_overrides=s_over,
            )
            for vid in sorted(by_voyage)
        ]
        return self.fuse_voyage_shards(epoch_version=epoch_version, shards=shards)

    def fuse_voyage_shards(
        self,
        epoch_version: int,
        shards: Sequence[VoyageGradShard],
    ) -> FusedDrumRanking:
        ordered = sorted(shards, key=lambda s: (s.voyage_id, s.shard_sig))
        all_weights: list[float] = []
        all_gw: list[list[float]] = [[], [], [], []]
        all_gi: list[float] = []
        all_loss: list[float] = []
        all_rows: list[RecommendedRopeRow] = []
        tot_offers = 0

        for shard in ordered:
            tot_offers += shard.offer_count
            all_weights.extend(shard.weight_terms)
            for idx in range(4):
                all_gw[idx].extend(shard.grad_coef_terms[idx])
            all_gi.extend(shard.grad_intercept_terms)
            all_loss.extend(shard.loss_terms)
            all_rows.extend(shard.scored_rows)

        total_w = math.fsum(all_weights)
        denom = total_w if total_w > 0.0 else 1.0
        mean_gc = [math.fsum(all_gw[i]) / denom for i in range(4)]
        mean_gi = math.fsum(all_gi) / denom
        mean_loss = math.fsum(all_loss) / denom

        ranked = self.rank_recommendations(all_rows)
        sig_body = "|".join(f"{r.rope_sku}:{r.rounded_score:.8f}" for r in ranked)
        signature = hashlib.sha256(
            f"e{epoch_version}|{tot_offers}|{sig_body}".encode("utf-8")
        ).hexdigest()[:20]

        return FusedDrumRanking(
            epoch_version=epoch_version,
            total_offers=tot_offers,
            total_weight=total_w,
            mean_grad_coef=mean_gc,
            mean_grad_intercept=mean_gi,
            mean_margin_loss=mean_loss,
            voyage_shards=ordered,
            recommendations=ranked,
            ranking_signature=signature,
        )

    @staticmethod
    def rank_recommendations(rows: Sequence[RecommendedRopeRow]) -> list[RecommendedRopeRow]:
        """确定性成对排序融合：按量化匹配分降序、缆绳 SKU 升序与航次号升序消除同分抖动。"""
        return sorted(
            rows,
            key=lambda r: (-r.rounded_score, r.rope_sku, r.voyage_id),
        )

    def _reduce_voyage_shard(
        self,
        voyage_id: str,
        epoch_version: int,
        items: Sequence[ScaledRopeOffer],
        coef_vector: Sequence[float],
        intercept: float,
        voyage_override: float,
        sku_overrides: Mapping[str, float],
    ) -> VoyageGradShard:
        ordered = sorted(items, key=lambda o: o.canonical_pair())
        w_terms: list[float] = []
        gc_terms: list[list[float]] = [[], [], [], []]
        gi_terms: list[float] = []
        loss_terms: list[float] = []
        rows: list[RecommendedRopeRow] = []
        max_wave = 0.0

        for off in ordered:
            max_wave = max(max_wave, off.wave_height_m)
            eff_w = float(sku_overrides.get(off.rope_sku, off.offer_weight * voyage_override))
            if eff_w <= 0.0:
                continue
            score = math.fsum(
                [coef_vector[i] * off.feature_vec[i] for i in range(4)] + [intercept]
            )
            rounded = round(score, SCORE_PRECISION)
            y_sign = 2.0 * off.match_label - 1.0
            margin = 1.0 - y_sign * score
            loss_val, d_margin = self._smooth_margin_loss(margin)
            d_score = eff_w * d_margin * (-y_sign)

            w_terms.append(eff_w)
            for idx in range(4):
                gc_terms[idx].append(d_score * off.feature_vec[idx])
            gi_terms.append(d_score)
            loss_terms.append(eff_w * loss_val)

            rows.append(
                RecommendedRopeRow(
                    rope_sku=off.rope_sku,
                    voyage_id=off.voyage_id,
                    duty_class=off.duty_class,
                    match_score=score,
                    rounded_score=rounded,
                    breaking_load_kn=off.breaking_load_kn,
                    wave_height_m=off.wave_height_m,
                    match_label=off.match_label,
                    applied_weight=eff_w,
                )
            )

        ranked = self.rank_recommendations(rows)
        shard_sig = hashlib.sha256(
            f"{voyage_id}:{epoch_version}:{','.join(r.rope_sku for r in ranked)}".encode("utf-8")
        ).hexdigest()[:16]

        return VoyageGradShard(
            voyage_id=voyage_id,
            epoch_version=epoch_version,
            offer_count=len(ranked),
            weight_terms=w_terms,
            grad_coef_terms=gc_terms,
            grad_intercept_terms=gi_terms,
            loss_terms=loss_terms,
            max_wave_height_m=max_wave,
            scored_rows=ranked,
            shard_sig=shard_sig,
        )

    @staticmethod
    def _smooth_margin_loss(margin: float) -> tuple[float, float]:
        """数值稳定的平滑边际损失 softplus(margin) 及其导数 sigmoid(margin)。"""
        m = max(-MARGIN_CLAMP, min(MARGIN_CLAMP, margin))
        if m >= 0.0:
            em = math.exp(-m)
            loss = m + math.log1p(em)
            grad = 1.0 / (1.0 + em)
        else:
            ep = math.exp(m)
            loss = math.log1p(ep)
            grad = ep / (1.0 + ep)
        return (loss, grad)
