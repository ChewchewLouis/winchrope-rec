"""榜单发布时机裁决：在“等齐耽误备船”与“先发被补报价翻榜”之间由系统确定性决策并给出缘由。"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from .contracts import PublicationDecision, PublicationPolicy, ShipAccount

DECISION_FINAL = "PUBLISH_FINAL"
DECISION_PROVISIONAL = "PUBLISH_PROVISIONAL"
DECISION_HOLD = "HOLD"
DECISION_NO_DATA = "NO_DATA"


@dataclass
class RoundPublicationView:
    """裁决所需的轮次/船账快照（全部来自持久化账本，可在重启后重建）。"""

    round_id: str
    now_ts: float
    status: str = "OPEN"
    sealed: bool = False
    expected_ships: list[str] = field(default_factory=list)
    policy: PublicationPolicy = field(default_factory=PublicationPolicy)
    accounts: dict[str, ShipAccount] = field(default_factory=dict)
    last_published_signatures: dict[str, str] = field(default_factory=dict)
    last_event_ts: float = 0.0

    @property
    def total_offers(self) -> int:
        return sum(a.offer_count for a in self.accounts.values())

    def all_accounts_complete(self) -> bool:
        return bool(self.accounts) and all(a.complete for a in self.accounts.values())

    def manifest_satisfied(self) -> bool:
        if not self.expected_ships:
            return True
        return all(
            sid in self.accounts and self.accounts[sid].complete for sid in self.expected_ships
        )

    def all_quote_sources_complete(self) -> bool:
        return self.all_accounts_complete() and self.manifest_satisfied()


def classify_publication(view: RoundPublicationView) -> PublicationDecision:
    """纯函数裁决发布时机。

    优先级：已终榜 -> 齐套终榜 -> 超时兜底预览 -> 单船齐套早发预览 -> 静默窗/继续等待。
    所有分支都返回人可读的中文缘由与结构性翻榜风险，调用方据此落榜与审计。
    """
    policy = view.policy
    accounts = sorted(view.accounts.values(), key=lambda a: a.ship_id)
    account_dicts = [a.to_dict() for a in accounts]

    if view.status == "SETTLED":
        return PublicationDecision(
            decision=DECISION_FINAL, scope="FLEET", targets=[a.ship_id for a in accounts],
            reason_code="ROUND_FINAL_ALREADY_PUBLISHED", flip_risk=0.0, confidence=1.0,
            round_id=view.round_id, now_ts=view.now_ts, accounts=account_dicts,
            reason=(
                f"轮次 {view.round_id} 已通过现有评分入口完成整批一次评分并落检查点，"
                "舰队终榜与各船终榜均为整批规范排序的投影，排序与权重即整批结果，不再翻榜；"
                "迟到补报价需新开报价轮次或走迟到航次撤回流程。"
            ),
        )

    if not accounts or view.total_offers <= 0:
        return PublicationDecision(
            decision=DECISION_NO_DATA, scope="NONE", reason_code="NO_QUOTES_RECEIVED",
            reason="本轮尚未收到任何分段报价，无榜可发；系统保持落账等待，收到首段后自动建船账。",
            round_id=view.round_id, now_ts=view.now_ts, accounts=account_dicts,
        )

    complete_ships = [a.ship_id for a in accounts if a.complete]
    incomplete = [a for a in accounts if not a.complete]

    # 1) 轮次封存，或预期船清单（manifest）全部到齐且所有已出现船均齐套：发权威终榜。
    #    无 manifest 的开放轮次中，“当前已知船恰好齐套”不等于“全船队到齐”——并发到达
    #    存在时间差，此时只能走第 3 步单船预览，避免第一艘船齐套就误结整轮、挡住后续船。
    manifest_ready = (
        bool(view.expected_ships)
        and view.manifest_satisfied()
        and view.all_accounts_complete()
    )
    if view.sealed or manifest_ready:
        missing_manifest = [s for s in view.expected_ships if s not in view.accounts]
        if view.sealed and not view.all_quote_sources_complete():
            reason = (
                f"轮次 {view.round_id} 已被封存（sealed），不再接收新分段；"
                f"当前 {len(accounts)} 船 / {view.total_offers} 条报价，"
                f"未齐套船 {[a.ship_id for a in incomplete]}，预期未到船 {missing_manifest}。"
                "按封存快照走整批一次评分发布终榜，保证与同负载串行整批完全一致。"
            )
            code = "ROUND_SEALED_SETTLE_FINAL"
        else:
            reason = (
                f"预期船清单 {view.expected_ships} 已全部到齐，且当前 {len(accounts)} 艘船的"
                "分段报价均已收齐。此时等待收益为零而补报价翻榜风险已消除，系统立即沿用现有评分入口"
                "对全量报价做一次整批评分并发布舰队终榜与各船终榜，最终排序和模型权重与串行整批逐位一致。"
            )
            code = "ALL_SHIPS_COMPLETE_PUBLISH_FINAL"
        return PublicationDecision(
            decision=DECISION_FINAL, scope="FLEET", targets=[a.ship_id for a in accounts],
            reason_code=code, flip_risk=0.0, confidence=0.99,
            round_id=view.round_id, now_ts=view.now_ts, accounts=account_dicts, reason=reason,
        )

    # 2) 最长等待兜底：到点仍未齐套，先把已有数据发成高风险预览，避免备船无限等待。
    if policy.max_wait_sec is not None and view.now_ts - view.last_event_ts >= 0:
        age = view.now_ts - _created_or_last(view)
        if age >= policy.max_wait_sec:
            risk = _structural_flip_risk(accounts)
            return PublicationDecision(
                decision=DECISION_PROVISIONAL, scope="SHIP",
                targets=[a.ship_id for a in accounts],
                reason_code="MAX_WAIT_DEADLINE_PARTIAL_PREVIEW", flip_risk=risk,
                confidence=round(max(0.2, 1.0 - risk), 4),
                round_id=view.round_id, now_ts=view.now_ts, accounts=account_dicts,
                reason=(
                    f"已超过最长等待 {policy.max_wait_sec:.0f}s，仍有 {len(incomplete)} 艘船分段未齐"
                    f"（{[a.ship_id for a in incomplete]}）。为不耽误备船，系统先发布全部已收船的预览榜；"
                    f"当前结构性翻榜风险 {risk:.2f}，补报价到达后名次可能变化，全轮齐套将以整批终榜覆盖。"
                ),
            )

    # 3) 单船齐套：默认立即发该船预览榜（早发保备船），并明示翻榜风险。
    if policy.early_provisional and complete_ships:
        risk = _structural_flip_risk(accounts)
        if risk <= policy.flip_risk_hold_threshold:
            return PublicationDecision(
                decision=DECISION_PROVISIONAL, scope="SHIP", targets=complete_ships,
                reason_code="SHIP_SEGMENTS_COMPLETE_EARLY_PREVIEW", flip_risk=risk,
                confidence=round(0.75 - 0.25 * risk, 4),
                round_id=view.round_id, now_ts=view.now_ts, accounts=account_dicts,
                reason=(
                    f"船舶 {complete_ships} 自身分段已按序号/完成标记收齐，其配型榜已可确定性计算。"
                    "若等全船队齐套会拖延备船调度，系统选择先发这些船的【预览榜】：榜单使用轮次锚定权重与"
                    "现有评分入口，排序规则与整批一致；但其它船或该船后续补报价可能改变候选集与涌浪降权裁决，"
                    f"结构性翻榜风险评估为 {risk:.2f}。全轮齐套后系统自动发布【终榜】覆盖预览，"
                    "终榜排序与权重与同负载串行整批一致。"
                ),
            )
        return PublicationDecision(
            decision=DECISION_HOLD, scope="SHIP", targets=complete_ships,
            reason_code="FLIP_RISK_ABOVE_THRESHOLD_HOLD", flip_risk=risk, confidence=0.4,
            round_id=view.round_id, now_ts=view.now_ts, accounts=account_dicts,
            reason=(
                f"齐套船 {complete_ships} 的翻榜风险 {risk:.2f} 高于阈值 "
                f"{policy.flip_risk_hold_threshold:.2f}，此刻发布可能造成备船误配，系统暂不发布并继续续收。"
            ),
        )

    # 4) 静默窗：最近事件后等待 quiet_window，期间不发。
    if policy.quiet_window_sec > 0 and view.last_event_ts:
        idle = view.now_ts - view.last_event_ts
        if idle < policy.quiet_window_sec:
            return PublicationDecision(
                decision=DECISION_HOLD, scope="NONE",
                reason_code="QUIET_WINDOW_WAIT", flip_risk=_structural_flip_risk(accounts),
                confidence=0.3, round_id=view.round_id, now_ts=view.now_ts, accounts=account_dicts,
                reason=(
                    f"最近分段到达仅 {idle:.1f}s，未过 {policy.quiet_window_sec:.0f}s 静默窗；"
                    "卫星链路分段可能正在重组，立即出榜易被紧随的补报价翻榜，系统短暂等待。"
                ),
            )

    # 5) 仍在分段流式到达、无船齐套：继续落账，不发布。
    return PublicationDecision(
        decision=DECISION_HOLD, scope="NONE",
        reason_code="SEGMENTS_STILL_ARRIVING", flip_risk=_structural_flip_risk(accounts),
        confidence=0.25, round_id=view.round_id, now_ts=view.now_ts, accounts=account_dicts,
        reason=(
            f"已落账 {len(accounts)} 艘船、{view.total_offers} 条报价，但尚无船舶声明分段齐套"
            f"（未齐：{[a.ship_id for a in incomplete]}）。此时发布只反映残缺分片，"
            "补报价（尤其含更高涌浪采样或新缆绳）可能翻转名次；系统继续各自落账并续跑，"
            "待单船齐套即发该船预览、全轮齐套即发整批终榜。"
        ),
    )


def _created_or_last(view: RoundPublicationView) -> float:
    return min(
        [a.last_arrival_ts for a in view.accounts.values() if a.last_arrival_ts]
        + ([view.last_event_ts] if view.last_event_ts else [])
        + [view.now_ts],
    )


def _structural_flip_risk(accounts: list[ShipAccount]) -> float:
    """0..1 的结构性翻榜风险：分段声明缺口 + 未齐套船占比 + 无完成标记不确定性。"""
    if not accounts:
        return 1.0
    gaps: list[float] = []
    incomplete_ships = 0
    for acc in accounts:
        if acc.complete:
            if acc.total_segments:
                # 声明段数虽齐，卫星链路仍可能有补报价，保留 0.12 的基础翻榜不确定性。
                gaps.append(max(0.12, max(0.0, min(1.0, 1.0 - acc.segment_count / max(1, acc.total_segments)))))
            else:
                gaps.append(0.2)  # 有完成标记但未声明总段数，仍可能有补报
        else:
            incomplete_ships += 1
            if acc.total_segments:
                gaps.append(max(0.25, min(1.0, 1.0 - acc.segment_count / max(1, acc.total_segments))))
            else:
                gaps.append(0.6)
    ship_share = incomplete_ships / len(accounts)
    avg_gap = sum(gaps) / len(gaps)
    return round(min(1.0, 0.55 * avg_gap + 0.45 * ship_share), 4)


def current_ts() -> float:
    return time.time()
