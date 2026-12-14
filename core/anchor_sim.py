"""R45 左脚锚定 v2 纯函数模拟（回放/单测/引擎共用逻辑）。"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal, Optional

AnchorAction = Literal[
    "none",           # 未跌破，交回原流程
    "ignore_tol",     # 容忍带内，继续观察
    "reanchor",       # 重锚到新低
    "reset_deep",     # 累计续跌太深 → deep reset
    "reset_anchor",   # 超容忍带且无法重锚 → reset
    "term_hold",      # deep 触发但被 reclaim+hold 终止门拦住
]


@dataclass
class AnchorEpisodeState:
    anchor_price: float
    anchor0: float
    episode_low: float
    episode_low_ts: Optional[float] = None
    reanchor_count: int = 0
    alive: bool = True
    last_action: AnchorAction = "none"
    reset_reason: str = ""


@dataclass
class AnchorSimConfig:
    anchor_v2_enabled: bool = True
    anchor_break_tol: float = 0.01
    anchor_break_continue_depth: float = 0.03
    left_reanchor_enabled: bool = True
    anchor_reanchor_max: int = 5
    retrace_min: float = 0.0005
    anchor_deep_term_enabled: bool = True
    anchor_deep_reclaim_min: float = 0.005
    anchor_deep_hold_sec: float = 10.0


def deep_term_ok(
    *,
    price: float,
    trade_ts: float,
    episode_low: float,
    episode_low_ts: float,
    reclaim_3s: float | None,
    cfg: AnchorSimConfig,
) -> bool:
    """累计破深时：3s 收复 + 低点持住 → 暂不判飞刀。"""
    if not cfg.anchor_deep_term_enabled:
        return False
    if episode_low <= 0 or reclaim_3s is None:
        return False
    if reclaim_3s < cfg.anchor_deep_reclaim_min:
        return False
    if episode_low_ts is None or (trade_ts - episode_low_ts) < cfg.anchor_deep_hold_sec:
        return False
    # 持住：当前价不再低于 episode_low（允许 retrace_min 噪声）
    if price < episode_low * (1 - cfg.retrace_min):
        return False
    return True


def handle_anchor_break(
    st: AnchorEpisodeState,
    price: float,
    trade_ts: float,
    cfg: AnchorSimConfig,
    *,
    stage: str = "confirmed",
    reclaim_3s: float | None = None,
) -> tuple[AnchorAction, AnchorEpisodeState]:
    """模拟 engine._handle_anchor_break 决策（不含 side effect）。"""
    out = AnchorEpisodeState(
        anchor_price=st.anchor_price,
        anchor0=st.anchor0,
        episode_low=st.episode_low,
        episode_low_ts=st.episode_low_ts,
        reanchor_count=st.reanchor_count,
        alive=st.alive,
    )
    anchor = out.anchor_price
    if anchor <= 0 or not out.alive:
        return "none", out

    if not cfg.anchor_v2_enabled:
        if price < anchor * (1 - cfg.retrace_min):
            out.alive = False
            out.last_action = "reset_anchor"
            out.reset_reason = f"{stage}:anchor_broken"
            return out.last_action, out
        return "none", out

    if price >= anchor * (1 - cfg.retrace_min):
        return "none", out

    if out.episode_low <= 0 or price < out.episode_low:
        out.episode_low = price
        out.episode_low_ts = trade_ts

    break_cur = (anchor - price) / anchor
    break_orig = (out.anchor0 - price) / out.anchor0 if out.anchor0 > 0 else break_cur

    if break_orig >= cfg.anchor_break_continue_depth:
        if deep_term_ok(
            price=price,
            trade_ts=trade_ts,
            episode_low=out.episode_low,
            episode_low_ts=out.episode_low_ts,
            reclaim_3s=reclaim_3s,
            cfg=cfg,
        ):
            out.last_action = "term_hold"
            return "term_hold", out
        out.alive = False
        out.last_action = "reset_deep"
        out.reset_reason = f"{stage}:anchor_broken_deep"
        return "reset_deep", out

    if break_cur < cfg.anchor_break_tol:
        out.last_action = "ignore_tol"
        return "ignore_tol", out

    if not cfg.left_reanchor_enabled or out.reanchor_count >= cfg.anchor_reanchor_max:
        out.alive = False
        out.last_action = "reset_anchor"
        out.reset_reason = f"{stage}:anchor_broken"
        return "reset_anchor", out

    out.anchor_price = price
    out.reanchor_count += 1
    out.last_action = "reanchor"
    return "reanchor", out


@dataclass
class PriceTick:
    ts: float
    price: float
    reclaim_3s: float | None = None


@dataclass
class ReplayResult:
    scenario: str
    symbol: str
    candidate_id: str
    anchor0: float
    final_action: AnchorAction
    reset_reason: str
    reanchor_count: int
    survived: bool
    actual_reject: str
    mfe_pct: float | None
    ret15_pct: float | None
    notes: str = ""


def replay_price_path(
    *,
    scenario: str,
    symbol: str,
    candidate_id: str,
    anchor0: float,
    ticks: list[PriceTick],
    cfg: AnchorSimConfig,
    actual_reject: str = "",
    mfe_pct: float | None = None,
    ret15_pct: float | None = None,
) -> ReplayResult:
    st = AnchorEpisodeState(
        anchor_price=anchor0,
        anchor0=anchor0,
        episode_low=anchor0,
        episode_low_ts=ticks[0].ts if ticks else 0.0,
    )
    final_action: AnchorAction = "none"
    reset_reason = ""
    for tick in ticks:
        if tick.price < st.episode_low:
            st.episode_low = tick.price
            st.episode_low_ts = tick.ts
        action, st = handle_anchor_break(
            st, tick.price, tick.ts, cfg, reclaim_3s=tick.reclaim_3s,
        )
        final_action = action
        if not st.alive:
            reset_reason = st.reset_reason
            break
    return ReplayResult(
        scenario=scenario,
        symbol=symbol,
        candidate_id=candidate_id,
        anchor0=anchor0,
        final_action=final_action,
        reset_reason=reset_reason,
        reanchor_count=st.reanchor_count,
        survived=st.alive,
        actual_reject=actual_reject,
        mfe_pct=mfe_pct,
        ret15_pct=ret15_pct,
    )
