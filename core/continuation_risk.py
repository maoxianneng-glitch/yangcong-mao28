"""R45 A/B 后入场风险门的纯判定。

三项风险独立判定：短窗持续下坠、相对当前有效锚点反弹过高、以及
24h 深跌同时 OI 上升。缺失或质量不合格不冒充命中，由调用方 fail-open
并记账。
"""
from __future__ import annotations

import math
from typing import Optional


def _finite(value: Optional[float]) -> Optional[float]:
    try:
        number = float(value) if value is not None else None
    except (TypeError, ValueError):
        return None
    if number is None or not math.isfinite(number):
        return None
    return number


_FALL_KEEP_S = 60.0


def metrics_from_trades(trades) -> dict:
    """用引擎已有逐笔队列算 5s/60s 涨跌和 CVD60，不依赖微观研究相机。

    窗口切法和 1 秒桶一致：以最后一笔所在整秒为右端，回看 N 个日历秒。
    60 秒窗跨度不足则 ``valid_window_60s=0``，调用方 fail-open。
    """
    empty = {
        "buy5": None,
        "imb5": None,
        "buy60": None,
        "fade": None,
        "input_valid": 0,
        "invalid_reason": "micro_60s_invalid",
        "max_gap_ms": None,
        "last_event_age_ms": None,
        "cvd_notional_60s_usdt": None,
        "price_change_5s_ratio": None,
        "price_change_60s_ratio": None,
        "trade_count_60s": 0,
        "valid_window_60s": 0,
        "frame_end_ts_ms": None,
        "_frame": {},
        "source": "engine_trades",
    }
    if not trades:
        return empty
    try:
        end_ts = float(trades[-1].get("timestamp") or 0.0)
    except (TypeError, ValueError, AttributeError):
        return empty
    if end_ts <= 0.0:
        return empty
    end_sec = int(end_ts)

    def _slice(seconds: int):
        cutoff_sec = end_sec - seconds + 1
        rows = [
            t for t in trades
            if int(float(t.get("timestamp") or 0.0)) >= cutoff_sec
        ]
        if not rows:
            return None, None, None, None, 0
        try:
            open_px = float(rows[0].get("price") or 0.0)
            close_px = float(rows[-1].get("price") or 0.0)
        except (TypeError, ValueError):
            return None, None, None, None, 0
        buy = 0.0
        sell = 0.0
        for row in rows:
            try:
                price = float(row.get("price") or 0.0)
                amount = float(row.get("amount") or 0.0)
            except (TypeError, ValueError):
                continue
            notional = price * amount
            side = str(row.get("side") or "").lower()
            if side == "buy":
                buy += notional
            elif side == "sell":
                sell += notional
        change = (close_px - open_px) / open_px if open_px > 0.0 else None
        total = buy + sell
        imb = (buy - sell) / total if total > 0.0 else None
        buy_ratio = buy / total if total > 0.0 else None
        return change, buy - sell, buy_ratio, imb, len(rows)

    change_5s, _, buy5, imb5, _n5 = _slice(5)
    change_60s, cvd_60s, buy60, imb60, n60 = _slice(60)
    try:
        span_s = end_ts - float(trades[0].get("timestamp") or 0.0)
    except (TypeError, ValueError):
        span_s = 0.0
    valid_60s = int(span_s >= 59.0 and n60 > 0 and change_60s is not None)
    out = dict(empty)
    out.update({
        "buy5": buy5,
        "imb5": imb5,
        "buy60": buy60,
        "fade": None,
        "input_valid": valid_60s,
        "invalid_reason": "" if valid_60s else "micro_60s_invalid",
        "cvd_notional_60s_usdt": cvd_60s,
        "price_change_5s_ratio": change_5s,
        "price_change_60s_ratio": change_60s,
        "trade_count_60s": n60,
        "valid_window_60s": valid_60s,
        "frame_end_ts_ms": int(end_ts * 1000.0),
    })
    return out


def evaluate_continuous_fall_gate(
    *,
    price_change_5s_ratio: Optional[float],
    price_change_60s_ratio: Optional[float],
    cvd_notional_60s_usdt: Optional[float],
    valid_window_60s: object,
) -> tuple[bool, str]:
    """5 秒、60 秒价格均下跌且 CVD60 为负时拒绝。"""
    if valid_window_60s not in (1, True, "1"):
        return False, "micro_60s_invalid"
    change_5s = _finite(price_change_5s_ratio)
    change_60s = _finite(price_change_60s_ratio)
    cvd_60s = _finite(cvd_notional_60s_usdt)
    if change_5s is None or change_60s is None or cvd_60s is None:
        return False, "micro_metrics_unavailable"
    if change_5s < 0.0 and change_60s < 0.0 and cvd_60s < 0.0:
        return True, "continuous_fall"
    return False, ""


def evaluate_anchor_bounce_gate(
    *,
    signal_price: Optional[float],
    anchor_price: Optional[float],
    bounce_max: float = 0.018,
) -> tuple[bool, str, Optional[float]]:
    """信号价相对当前有效锚点反弹达到上限时拒绝。"""
    price = _finite(signal_price)
    anchor = _finite(anchor_price)
    limit = _finite(bounce_max)
    if price is None or anchor is None or anchor <= 0.0 or limit is None:
        return False, "anchor_unavailable", None
    bounce = price / anchor - 1.0
    if bounce >= limit:
        return True, "anchor_bounce_too_high", bounce
    return False, "", bounce


def evaluate_continuation_risk_gate(
    *,
    drop_24h_ratio: Optional[float],
    oi_change_24h_ratio: Optional[float],
    oi_complete_24h: bool,
    crowd_age_s: Optional[float],
    drop_min: float = 0.10,
    oi_rise_min: float = 0.05,
    max_age_s: float = 1800.0,
) -> tuple[bool, str]:
    """返回 ``(是否硬拦, 原因)``。

    ``drop_24h_ratio`` 使用交易所 24h 涨跌幅语义：下跌为负数。
    ``drop_min`` 使用正数跌幅绝对值，例如 0.10 表示跌 10%。
    """
    if drop_24h_ratio is None or oi_change_24h_ratio is None:
        return False, "metrics_unavailable"
    if not math.isfinite(drop_24h_ratio) or not math.isfinite(oi_change_24h_ratio):
        return False, "metrics_unavailable"
    if not oi_complete_24h:
        return False, "oi_24h_incomplete"
    if crowd_age_s is None:
        return False, "crowd_age_unavailable"
    if not math.isfinite(crowd_age_s):
        return False, "crowd_age_unavailable"
    if crowd_age_s < 0 or crowd_age_s > max_age_s:
        return False, "crowd_stale"
    if drop_24h_ratio <= -drop_min and oi_change_24h_ratio >= oi_rise_min:
        return True, "deep_drop_with_oi_rise"
    return False, ""
