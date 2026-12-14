"""真钱入场门：左脚认砸，右脚挡加多。旧 A/B 分只记账，默认不再当过门质量尺。

振幅加严参数归属 LIVE_AMP_*，不读 PAPER_SHADOW_AMP_*。
陷阱：只走 skip_on_trap 拒单，不把 SHADOW_DUAL_TRAP_MULT 掺进真钱 B。
"""
from __future__ import annotations

import math
import os
from dataclasses import dataclass
from typing import Any


def _env_bool(key: str, default: str) -> bool:
    raw = os.getenv(key, default)
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def _env_float(key: str, default: str) -> float:
    try:
        return float(os.getenv(key, default))
    except (TypeError, ValueError):
        return float(default)


def _finite_float(value: Any) -> float | None:
    try:
        if value is None or value == "":
            return None
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


@dataclass(frozen=True)
class LiveAbsConfig:
    a_min: float = 4.5
    b_min: float = 0.40
    require_pre_left: bool = True
    skip_on_trap: bool = True
    deep_drop_a_min: float = 5.0
    stack_exception_a_min: float = 5.0
    use_amp_strict: bool = True
    amp_strict_min: float = 0.10
    amp_strict_a_min: float = 6.0
    amp_strict_b_min: float = 0.55
    skip_confirm_hold: bool = True
    skip_shrink_gate: bool = True
    skip_buy_ratio_gate: bool = True
    # false=A/B 数字、振幅加严、同币加档不再挡真钱；true=恢复旧质量门。
    score_gate_enabled: bool = False
    reject_adding_longs: bool = True
    adding_longs_max_age_s: float = 1800.0


def load_live_abs_config() -> LiveAbsConfig:
    return LiveAbsConfig(
        a_min=_env_float("LIVE_A_MIN", "4.5"),
        b_min=_env_float("LIVE_B_MIN", "0.40"),
        require_pre_left=_env_bool("LIVE_ABS_REQUIRE_PRE_LEFT", "true"),
        skip_on_trap=_env_bool("LIVE_ABS_SKIP_ON_TRAP", "true"),
        deep_drop_a_min=_env_float("LIVE_DEEP_DROP_A_MIN", "5.0"),
        stack_exception_a_min=_env_float("LIVE_STACK_EXCEPTION_A_MIN", "5.0"),
        use_amp_strict=_env_bool("LIVE_ABS_USE_AMP_STRICT", "true"),
        amp_strict_min=_env_float("LIVE_AMP_STRICT_MIN", "0.10"),
        amp_strict_a_min=_env_float("LIVE_AMP_STRICT_A_MIN", "6.0"),
        amp_strict_b_min=_env_float("LIVE_AMP_STRICT_B_MIN", "0.55"),
        skip_confirm_hold=_env_bool("LIVE_ABS_SKIP_CONFIRM_HOLD", "true"),
        skip_shrink_gate=_env_bool("LIVE_ABS_SKIP_SHRINK_GATE", "true"),
        skip_buy_ratio_gate=_env_bool("LIVE_ABS_SKIP_BUY_RATIO_GATE", "true"),
        score_gate_enabled=_env_bool("LIVE_ABS_SCORE_GATE", "false"),
        reject_adding_longs=_env_bool("LIVE_REJECT_ADDING_LONGS", "true"),
        adding_longs_max_age_s=_env_float("LIVE_ADDING_LONGS_MAX_AGE_S", "1800"),
    )


def live_abs_from_config(cfg) -> LiveAbsConfig:
    return LiveAbsConfig(
        a_min=float(getattr(cfg, "live_a_min", 4.5) or 4.5),
        b_min=float(getattr(cfg, "live_b_min", 0.40) or 0.40),
        require_pre_left=bool(getattr(cfg, "live_abs_require_pre_left", True)),
        skip_on_trap=bool(getattr(cfg, "live_abs_skip_on_trap", True)),
        deep_drop_a_min=float(getattr(cfg, "live_deep_drop_a_min", 5.0) or 5.0),
        stack_exception_a_min=float(getattr(cfg, "live_stack_exception_a_min", 5.0) or 5.0),
        use_amp_strict=bool(getattr(cfg, "live_abs_use_amp_strict", True)),
        amp_strict_min=float(getattr(cfg, "live_amp_strict_min", 0.10) or 0.10),
        amp_strict_a_min=float(getattr(cfg, "live_amp_strict_a_min", 6.0) or 6.0),
        amp_strict_b_min=float(getattr(cfg, "live_amp_strict_b_min", 0.55) or 0.55),
        skip_confirm_hold=bool(getattr(cfg, "live_abs_skip_confirm_hold", True)),
        skip_shrink_gate=bool(getattr(cfg, "live_abs_skip_shrink_gate", True)),
        skip_buy_ratio_gate=bool(getattr(cfg, "live_abs_skip_buy_ratio_gate", True)),
        score_gate_enabled=bool(getattr(cfg, "live_abs_score_gate", False)),
        reject_adding_longs=bool(getattr(cfg, "live_reject_adding_longs", True)),
        adding_longs_max_age_s=(
            float(getattr(cfg, "live_adding_longs_max_age_s"))
            if getattr(cfg, "live_adding_longs_max_age_s", None) is not None
            else 1800.0
        ),
    )


def live_effective_ab_mins(
    *,
    amp1: float | None,
    cfg: LiveAbsConfig | None = None,
) -> tuple[float, float, bool]:
    """返回 (a_eff, b_eff, amp_strict_applied)。amp1 缺失时不加严。

    只给日志/快照用；score_gate_enabled=false 时真钱过门不读这两个数。
    """
    lcfg = cfg or load_live_abs_config()
    a0 = float(lcfg.a_min)
    b0 = float(lcfg.b_min)
    if not lcfg.use_amp_strict or amp1 is None:
        return a0, b0, False
    if float(amp1) < float(lcfg.amp_strict_min):
        return a0, b0, False
    return (
        max(a0, float(lcfg.amp_strict_a_min)),
        max(b0, float(lcfg.amp_strict_b_min)),
        True,
    )


def read_pool_crowd_ls_delta(state: Any, symbol: str) -> tuple[float | None, float | None]:
    """读现成 pool_crowd_cache，不新拉交易所。优先全局账户 24h Δ。"""
    cache = getattr(state, "pool_crowd_cache", None) if state is not None else None
    crowd = cache.get(symbol) if isinstance(cache, dict) else None
    if not isinstance(crowd, dict):
        return None, None
    delta = _finite_float(crowd.get("global_account_ls_delta_24h"))
    if delta is None:
        delta = _finite_float(crowd.get("top_trader_account_ls_delta_24h"))
    fetched = _finite_float(crowd.get("crowd_fetched_ts_s"))
    return delta, fetched


def live_adding_longs_ok(
    *,
    account_ls_delta_24h: float | None,
    crowd_fetched_ts_s: float | None = None,
    now_ts_s: float | None = None,
    cfg: LiveAbsConfig | None = None,
) -> tuple[bool, str]:
    """账户 24h 仍在加多则拒。缺数或过期 fail-open。"""
    lcfg = cfg or load_live_abs_config()
    if not lcfg.reject_adding_longs:
        return True, ""
    delta = _finite_float(account_ls_delta_24h)
    if delta is None:
        return True, ""
    max_age = float(lcfg.adding_longs_max_age_s or 0.0)
    fetched = _finite_float(crowd_fetched_ts_s)
    now = _finite_float(now_ts_s)
    if max_age > 0:
        if fetched is None or now is None:
            return True, ""
        if (now - fetched) > max_age:
            return True, ""
    if delta >= 0.0:
        return False, "right_longs_still_adding"
    return True, ""


def live_left_ok(
    *,
    a_score: float,
    stage_pre_left: str | None,
    amp1: float | None = None,
    cfg: LiveAbsConfig | None = None,
    extra_a_min: float = 0.0,
) -> tuple[bool, str]:
    lcfg = cfg or load_live_abs_config()
    if lcfg.require_pre_left and stage_pre_left != "liquidation_imbalance":
        return False, "pre_left_not_liq"
    if not lcfg.score_gate_enabled:
        return True, ""
    a_eff, _, amp_strict = live_effective_ab_mins(amp1=amp1, cfg=lcfg)
    extra = float(extra_a_min or 0.0)
    stacked = extra > a_eff + 1e-12
    a_eff = max(a_eff, extra)
    if float(a_score or 0.0) < a_eff:
        if stacked:
            return False, "below_a_min_reentry_stack"
        return False, "below_a_min_amp_strict" if amp_strict else "below_a_min"
    return True, ""


def live_confirm_b_ok(
    *,
    b_final: float,
    trap_hit: bool,
    amp1: float | None = None,
    cfg: LiveAbsConfig | None = None,
    extra_b_min: float = 0.0,
    account_ls_delta_24h: float | None = None,
    crowd_fetched_ts_s: float | None = None,
    now_ts_s: float | None = None,
) -> tuple[bool, str]:
    """右脚：挡加多 + 陷阱。旧 B 分仅在 score_gate_enabled 时挡。"""
    lcfg = cfg or load_live_abs_config()
    ok_ls, reason_ls = live_adding_longs_ok(
        account_ls_delta_24h=account_ls_delta_24h,
        crowd_fetched_ts_s=crowd_fetched_ts_s,
        now_ts_s=now_ts_s,
        cfg=lcfg,
    )
    if not ok_ls:
        return False, reason_ls
    if lcfg.score_gate_enabled:
        _, b_eff, amp_strict = live_effective_ab_mins(amp1=amp1, cfg=lcfg)
        extra = float(extra_b_min or 0.0)
        stacked = extra > b_eff + 1e-12
        b_eff = max(b_eff, extra)
        if float(b_final or 0.0) < b_eff:
            if stacked:
                return False, "below_b_min_reentry_stack"
            return False, "below_b_min_amp_strict" if amp_strict else "below_b_min"
    if lcfg.skip_on_trap and bool(trap_hit):
        return False, "trap_hit"
    return True, ""


def live_final_ab_ok(
    *,
    a_score: float,
    stage_pre_left: str | None,
    b_final: float,
    trap_hit: bool,
    amp1: float | None = None,
    cfg: LiveAbsConfig | None = None,
    extra_a_min: float = 0.0,
    extra_b_min: float = 0.0,
    account_ls_delta_24h: float | None = None,
    crowd_fetched_ts_s: float | None = None,
    now_ts_s: float | None = None,
) -> tuple[bool, str]:
    """最终确认点：认砸 + 挡加多（默认不再复核 A/B 数字）。"""
    lcfg = cfg or load_live_abs_config()
    ok_a, reason_a = live_left_ok(
        a_score=a_score,
        stage_pre_left=stage_pre_left,
        amp1=amp1,
        cfg=lcfg,
        extra_a_min=extra_a_min,
    )
    if not ok_a:
        return False, reason_a
    return live_confirm_b_ok(
        b_final=b_final,
        trap_hit=trap_hit,
        amp1=amp1,
        cfg=lcfg,
        extra_b_min=extra_b_min,
        account_ls_delta_24h=account_ls_delta_24h,
        crowd_fetched_ts_s=crowd_fetched_ts_s,
        now_ts_s=now_ts_s,
    )
