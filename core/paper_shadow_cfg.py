"""PAPER_SHADOW_* 影子 A∧B 模拟仓配置（研究旁路，禁止喂真钱 OMS）。"""
from __future__ import annotations

import os
from dataclasses import dataclass


def _env_bool(key: str, default: str) -> bool:
    raw = os.getenv(key, default)
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def _env_float(key: str, default: str) -> float:
    try:
        return float(os.getenv(key, default))
    except (TypeError, ValueError):
        return float(default)


def _env_int(key: str, default: str) -> int:
    try:
        return int(float(os.getenv(key, default)))
    except (TypeError, ValueError):
        return int(default)


@dataclass(frozen=True)
class PaperShadowConfig:
    """A∧B 通过后开本地模拟仓；永不 submit_order / 永不进 signal_queue。"""

    enabled: bool = False
    margin_usdt: float = 2.0
    max_positions: int = 10
    require_pre_left: bool = True
    skip_on_trap: bool = True
    # True=同币已有实盘仓仍可开纸仓（对照用）
    allow_when_live_open: bool = True
    cooldown_seconds: float = 300.0
    poll_interval_s: float = 2.0
    # 单仓最长挂多久（秒）；0=不限时，只靠止损/追踪/微峰
    max_hold_seconds: float = 0.0
    # 纸仓 A∧B 基座门槛（可与真钱 LIVE_* 解耦，便于放宽采样）
    a_min: float = 3.5
    b_min: float = 0.40
    # 本分钟振幅≥阈值 → 抬高 A/B 门槛（高波动更严，不禁入）
    amp_strict_enabled: bool = True
    amp_strict_min: float = 0.12
    amp_strict_a_min: float = 5.0
    amp_strict_b_min: float = 0.50
    # 纸仓专用左脚跌深下限。纸仓开启时：跌深∈[本值, CRASH_DEPTH_MIN) 可走左脚→确认→纸仓，
    # 但禁止进 signal_queue/OMS（engine._paper_depth_bypass）。
    crash_depth_min: float = 0.015


def load_paper_shadow_config() -> PaperShadowConfig:
    return PaperShadowConfig(
        enabled=_env_bool("PAPER_SHADOW_ABS_ENABLED", "false"),
        margin_usdt=_env_float("PAPER_SHADOW_MARGIN_USDT", "2.0"),
        max_positions=_env_int("PAPER_SHADOW_MAX_POSITIONS", "10"),
        require_pre_left=_env_bool("PAPER_SHADOW_REQUIRE_PRE_LEFT", "true"),
        skip_on_trap=_env_bool("PAPER_SHADOW_SKIP_ON_TRAP", "true"),
        allow_when_live_open=_env_bool("PAPER_SHADOW_ALLOW_WHEN_LIVE_OPEN", "true"),
        cooldown_seconds=_env_float("PAPER_SHADOW_COOLDOWN_SECONDS", "300"),
        poll_interval_s=_env_float("PAPER_SHADOW_POLL_INTERVAL_S", "2.0"),
        max_hold_seconds=_env_float("PAPER_SHADOW_MAX_HOLD_SECONDS", "0"),
        a_min=_env_float("PAPER_SHADOW_A_MIN", "3.5"),
        b_min=_env_float("PAPER_SHADOW_B_MIN", "0.40"),
        amp_strict_enabled=_env_bool("PAPER_SHADOW_AMP_STRICT_ENABLED", "false"),
        amp_strict_min=_env_float("PAPER_SHADOW_AMP_STRICT_MIN", "0.12"),
        amp_strict_a_min=_env_float("PAPER_SHADOW_AMP_STRICT_A_MIN", "5.0"),
        amp_strict_b_min=_env_float("PAPER_SHADOW_AMP_STRICT_B_MIN", "0.50"),
        crash_depth_min=_env_float("PAPER_SHADOW_CRASH_DEPTH_MIN", "0.015"),
    )


def effective_ab_mins(
    *,
    a_min: float,
    b_min: float,
    amp1: float | None,
    cfg: PaperShadowConfig | None = None,
) -> tuple[float, float, bool]:
    """返回 (a_eff, b_eff, amp_strict_applied)。amp1 缺失时不加严。"""
    pcfg = cfg or load_paper_shadow_config()
    a0 = float(a_min)
    b0 = float(b_min)
    if not pcfg.amp_strict_enabled or amp1 is None:
        return a0, b0, False
    if float(amp1) < float(pcfg.amp_strict_min):
        return a0, b0, False
    return (
        max(a0, float(pcfg.amp_strict_a_min)),
        max(b0, float(pcfg.amp_strict_b_min)),
        True,
    )


def paper_shadow_entry_ok(
    *,
    a_score: float,
    b_final: float,
    a_min: float,
    b_min: float,
    stage_pre_left: str | None,
    trap_hit: bool,
    amp1: float | None = None,
    cfg: PaperShadowConfig | None = None,
) -> tuple[bool, str]:
    """纯函数：是否允许按 A∧B 开纸仓。"""
    pcfg = cfg or load_paper_shadow_config()
    if not pcfg.enabled:
        return False, "disabled"
    if pcfg.require_pre_left and stage_pre_left != "liquidation_imbalance":
        return False, "pre_left_not_liq"
    a_eff, b_eff, amp_strict = effective_ab_mins(
        a_min=a_min, b_min=b_min, amp1=amp1, cfg=pcfg,
    )
    if float(a_score or 0.0) < a_eff:
        return False, "below_a_min_amp_strict" if amp_strict else "below_a_min"
    if float(b_final or 0.0) < b_eff:
        return False, "below_b_min_amp_strict" if amp_strict else "below_b_min"
    if pcfg.skip_on_trap and bool(trap_hit):
        return False, "trap_hit"
    return True, ""


def paper_crash_depth_gate(
    *,
    crash_depth: float,
    live_crash_depth_min: float,
    cfg: PaperShadowConfig | None = None,
) -> tuple[bool, bool, str]:
    """急跌深度门：是否继续状态机、是否只走纸仓（禁止 OMS）。

    Returns:
        allow_continue: False → 引擎应直接 return
        paper_depth_bypass: True → 可继续左脚/确认/纸仓，但不得 `signal_queue.put`
        reason: live_depth_ok | paper_depth_bypass | below_crash_depth | paper_disabled
    """
    pcfg = cfg or load_paper_shadow_config()
    depth = float(crash_depth or 0.0)
    live_min = float(live_crash_depth_min or 0.0)
    if depth >= live_min > 0:
        return True, False, "live_depth_ok"
    paper_min = float(getattr(pcfg, "crash_depth_min", 0.0) or 0.0)
    if pcfg.enabled and paper_min > 0 and depth >= paper_min:
        return True, True, "paper_depth_bypass"
    if not pcfg.enabled or paper_min <= 0:
        return False, False, "paper_disabled"
    return False, False, "below_crash_depth"


def paper_depth_blocks_live_enqueue(engine_state) -> bool:
    """`_emit_signal` 用：纸仓跌深旁路不得进 signal_queue / OMS。"""
    return bool(getattr(engine_state, "_paper_depth_bypass", False))
