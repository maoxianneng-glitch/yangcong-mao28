"""R45 出场纯函数：追踪止损（直线+ATR基数）与自动半仓触发。

只做计算，不下单。executor / paper_shadow 共用，避免纸仓再跟丢实盘。
"""
from __future__ import annotations

from typing import Any, Callable, Optional


def _cfg_float(cfg: Any, name: str, default: float) -> float:
    try:
        v = getattr(cfg, name)
    except Exception:
        return float(default)
    if isinstance(v, bool) or v is None:
        return float(default)
    try:
        return float(v)
    except (TypeError, ValueError):
        return float(default)


def _cfg_bool(cfg: Any, name: str, default: bool) -> bool:
    try:
        v = getattr(cfg, name)
    except Exception:
        return default
    if isinstance(v, bool):
        return v
    return default


def r45_trailing_should_activate(cfg: Any, *, pnl: float) -> bool:
    """过窗后仍要浮盈达到 TRAILING_ACTIVATION_PCT 才武装追踪。"""
    act = _cfg_float(cfg, "trailing_activation_pct", 0.02)
    if act < 0:
        act = 0.0
    return float(pnl) >= act


def partial_fill_ok(*, actual_closed: float, requested: float = 0.0) -> bool:
    """半仓下单后必须看到仓位减少，才算减成。"""
    try:
        closed = float(actual_closed)
    except (TypeError, ValueError):
        return False
    if requested:
        try:
            if float(requested) <= 0:
                return False
        except (TypeError, ValueError):
            return False
    return closed > 0


def micro_peak_handed_to_trail(cfg: Any, *, peak_pnl: float) -> bool:
    """峰值涨到交接线后，微峰放手，改走斜率追踪。"""
    handoff = _cfg_float(cfg, "micro_peak_trail_handoff_pct", 0.06)
    if handoff <= 0:
        return False
    return float(peak_pnl) >= handoff


def _micro_peak_window_active(
    cfg: Any, *, opened_at: float, now: float,
) -> bool:
    """微峰时间窗：0=不限时；>0 才按入场后分钟数截止。"""
    window_min = _cfg_float(cfg, "micro_peak_tp_window_min", 0.0)
    if window_min <= 0:
        return True
    age_min = (float(now) - float(opened_at)) / 60.0
    return age_min <= window_min


def r45_trailing_deferred(
    cfg: Any, *, opened_at: float, now: float, peak_pnl: float = 0.0,
) -> bool:
    """没交接到斜率追踪前，微峰挡着追踪。窗=0 则一直挡到峰值摸到交接线。"""
    if micro_peak_handed_to_trail(cfg, peak_pnl=peak_pnl):
        return False
    if not _cfg_bool(cfg, "micro_peak_tp_enabled", True):
        return False
    return _micro_peak_window_active(cfg, opened_at=opened_at, now=now)


def should_micro_peak_close(
    cfg: Any,
    *,
    opened_at: float,
    now: float,
    entry_price: float,
    peak_price: float,
    current_price: float,
) -> bool:
    """已武装、未交接到追踪，且从峰值回撤够了 → 全平。默认不限时。"""
    if not _cfg_bool(cfg, "micro_peak_tp_enabled", True):
        return False
    if entry_price <= 0 or peak_price <= 0 or current_price <= 0:
        return False
    if not _micro_peak_window_active(cfg, opened_at=opened_at, now=now):
        return False
    peak_pnl = (float(peak_price) - float(entry_price)) / float(entry_price)
    if micro_peak_handed_to_trail(cfg, peak_pnl=peak_pnl):
        return False
    arm = _cfg_float(cfg, "micro_peak_tp_min_peak_pct", 0.015)
    if peak_pnl < arm:
        return False
    dd = (float(peak_price) - float(current_price)) / float(peak_price)
    dd_need = _cfg_float(cfg, "micro_peak_tp_drawdown_pct", 0.018)
    return dd >= dd_need


def should_stale_partial_close(
    cfg: Any,
    *,
    opened_at: float,
    now: float,
    peak_pnl: float,
    already_done: bool,
) -> bool:
    """入场后超时，峰值从没摸到门槛 → 减半仓。"""
    if already_done:
        return False
    if not _cfg_bool(cfg, "stale_partial_enabled", True):
        return False
    if not opened_at or now <= 0:
        return False
    window_min = _cfg_float(cfg, "stale_partial_window_min", 60.0)
    if window_min <= 0:
        return False
    age_min = (float(now) - float(opened_at)) / 60.0
    if age_min < window_min:
        return False
    gate = _cfg_float(cfg, "stale_partial_peak_pct", 0.02)
    return float(peak_pnl) < gate


def compute_r45_trail_pct(
    cfg: Any,
    *,
    peak_pnl: float,
    atr_pct: float,
) -> float:
    """相对新高允许回撤：max(这币ATR基数, 3%+13%×峰值)，封顶 20%。

    基数 = clamp(仓上 ATR, 3%, 6%)，不乘 1.8。直线追上基数后所有币通用。
    """
    start = _cfg_float(cfg, "trailing_min_pct", 0.03)
    trail_max = _cfg_float(cfg, "trailing_max_pct", 0.20)
    if trail_max <= start:
        trail_max = start + 1e-6
    atr_cap = _cfg_float(cfg, "profit_trail_atr_cap", 0.06)
    if atr_cap < start:
        atr_cap = start
    at_100 = _cfg_float(cfg, "profit_trail_at_100_pct", 0.16)
    slope = max(0.0, at_100 - start)
    raw_atr = float(atr_pct or start)
    base = min(atr_cap, max(start, raw_atr))
    line = start + slope * max(0.0, float(peak_pnl))
    trail_pct = max(base, line)
    return min(trail_max, max(start, trail_pct))


def compute_r45_trailing_stop(
    cfg: Any,
    *,
    entry_price: float,
    peak_price: float,
    current_stop: float,
    atr_pct: float,
) -> float:
    """已激活追踪后的新止损价：只上移，不回放。

    max(旧止损, 入场×(1-起点3%), 峰值×(1-回撤%), 入场×(1+峰值利润×keep))。
    """
    if entry_price <= 0 or peak_price <= 0:
        return float(current_stop or 0.0)
    peak_pnl = (peak_price - entry_price) / entry_price
    start = _cfg_float(cfg, "trailing_min_pct", 0.03)
    trail_pct = compute_r45_trail_pct(cfg, peak_pnl=peak_pnl, atr_pct=atr_pct)
    new_trail = peak_price * (1.0 - trail_pct)
    entry_floor = entry_price * (1.0 - start)
    if entry_floor > new_trail:
        new_trail = entry_floor

    lock_at = _cfg_float(cfg, "profit_lock_pct", 0.10)
    keep = _cfg_float(cfg, "profit_lock_keep", 0.50)
    if peak_pnl >= lock_at and keep > 0:
        profit_floor = entry_price * (1.0 + peak_pnl * keep)
        if profit_floor > new_trail:
            new_trail = profit_floor

    cur = float(current_stop or 0.0)
    if new_trail > cur:
        return new_trail
    return cur


def should_auto_partial_close(
    cfg: Any,
    *,
    entry_price: float,
    peak_price: float,
    current_price: float,
    already_done: bool,
) -> bool:
    if already_done:
        return False
    if not _cfg_bool(cfg, "auto_partial_enabled", True):
        return False
    if entry_price <= 0 or peak_price <= 0 or current_price <= 0:
        return False
    peak_pnl = (peak_price - entry_price) / entry_price
    dd = (peak_price - current_price) / peak_price
    peak_need = _cfg_float(cfg, "auto_partial_peak_pct", 0.12)
    dd_need = _cfg_float(cfg, "auto_partial_drawdown_pct", 0.05)
    return peak_pnl >= peak_need and dd >= dd_need


def stops_on_same_tick(local: float, seen: float, tick: float = 0.0) -> bool:
    """本地意图价与交易所活单价是否同一 tick 格。"""
    local_px = float(local or 0)
    seen_px = float(seen or 0)
    if local_px <= 0 or seen_px <= 0:
        return False
    if abs(local_px - seen_px) <= 1e-12:
        return True
    step = float(tick or 0)
    if step <= 0:
        text = f"{seen_px:.8f}".rstrip("0").rstrip(".")
        if "." in text:
            step = float(10 ** (-len(text.split(".")[1])))
        else:
            step = 1.0
    if step <= 0:
        return False
    return round(local_px / step) == round(seen_px / step)


def compute_manual_hold_stop(
    cfg: Any,
    *,
    entry_price: float,
    peak_price: float,
    current_stop: float,
    atr_pct: float,
) -> float:
    """手动仓止损：一点开就从入场-start% 起追踪，只上移。

    不用 R45 的入场-3% 地板（那会一上来把止损抬到 -3%）。
    回撤距离至少 start%（默认 6%），峰值更高时跟 R45 直线（可以更宽）。
    不在 +2% 强行保本：6% 追踪涨过约 +6.4% 会自己越过入场。
    峰值 +10% 起锁一半利润。不套微峰、不套 ATR 硬止损。
    用户已挂的更高止损当地板。
    """
    if entry_price <= 0 or peak_price <= 0:
        return float(current_stop or 0.0)
    start = _cfg_float(cfg, "manual_hold_trail_start_pct", 0.06)
    if start <= 0:
        start = 0.06
    peak_pnl = (peak_price - entry_price) / entry_price
    trail_pct = max(
        compute_r45_trail_pct(cfg, peak_pnl=peak_pnl, atr_pct=atr_pct),
        start,
    )
    new_trail = peak_price * (1.0 - trail_pct)
    floor = entry_price * (1.0 - start)
    if floor > new_trail:
        new_trail = floor

    lock_at = _cfg_float(cfg, "profit_lock_pct", 0.10)
    keep = _cfg_float(cfg, "profit_lock_keep", 0.50)
    if peak_pnl >= lock_at and keep > 0:
        profit_floor = entry_price * (1.0 + peak_pnl * keep)
        if profit_floor > new_trail:
            new_trail = profit_floor

    return max(float(new_trail or 0.0), float(current_stop or 0.0))


def manual_hold_should_activate(cfg: Any, *, peak_pnl: float) -> bool:
    """手动仓一点开就武装追踪（从入场-start% 起）。peak_pnl 保留兼容，不再当门槛。"""
    return True


def live_stop_loosened(
    *, live_stop: float, last_native_sl: float, tick: float = 0.0
) -> bool:
    """多头：活单明显低于 bot 上次挂的价 = 用户把止损放宽。"""
    live = float(live_stop or 0)
    last = float(last_native_sl or 0)
    if live <= 0 or last <= 0:
        return False
    if stops_on_same_tick(last, live, tick):
        return False
    return live < last


def should_raise_manual_stop(
    *,
    live_stop: float,
    desired: float,
    mark: float,
    entry: float,
    tick: float = 0.0,
    min_rel: float = 0.003,
    allow_lower: bool = False,
    force_replace: bool = False,
) -> bool:
    """默认只上移。重启追踪允许下移回入场-6%；加仓强制按总仓重挂（价可不变）。

    价已贴近或会立即触发则不挂，避免 -2021 市价兜底误平。
    """
    want = float(desired or 0)
    px = float(mark or 0)
    if want <= 0 or px <= 0:
        return False
    if want >= px * 0.998:
        return False
    live = float(live_stop or 0)
    if force_replace:
        return True
    if live <= 0:
        return True
    if allow_lower:
        if stops_on_same_tick(want, live, tick):
            return False
        return True
    if want <= live or stops_on_same_tick(want, live, tick):
        return False
    gap = (want - live) / max(float(entry or 0), 1e-9)
    step = float(tick or 0)
    return gap >= max(float(min_rel or 0), 0.0) or (step > 0 and (want - live) >= step * 0.99)


def can_split_partial(
    base_qty: float,
    price: float,
    ratio: float,
    *,
    min_amount: float = 0.0,
    min_notional: float = 0.0,
    round_amount: Optional[Callable[[float], float]] = None,
) -> tuple[bool, str]:
    """减仓后买卖两边都还要满足最小数量/名义价值。不满足则跳过，不改仓。"""
    if base_qty <= 0 or price <= 0:
        return False, "qty_or_price"
    if ratio <= 0 or ratio >= 1:
        return False, "ratio_invalid"
    raw = base_qty * ratio
    try:
        close_qty = float(round_amount(raw)) if round_amount is not None else raw
    except Exception:
        close_qty = raw
    remain = base_qty - close_qty
    if close_qty <= 0 or remain <= 0:
        return False, "qty_precision"
    if min_amount > 0 and (close_qty < min_amount or remain < min_amount):
        return False, "min_amount"
    if min_notional > 0:
        if close_qty * price < min_notional or remain * price < min_notional:
            return False, "min_notional"
    return True, ""
