"""同币连开再低一档。

6 小时内的下一笔，信号价必须比上一笔成交价至少再低一截。
满窗口后的下一笔重新当第一笔。只判断，不写盘、不下单。
上一笔成交价由调用方从已成交账读入；拒单不改那一笔。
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


def decide_reentry_drop(
    *,
    last_price: Optional[float],
    last_ts: Optional[float],
    now_ts: float,
    price: Optional[float],
    window_s: float,
    min_drop: float,
) -> str:
    """返回 first / allow / block。

    first：窗口内没有上一笔成交，放行。
    allow：比上一笔成交价至少低 min_drop，放行。上一笔仍要等真正成交才改。
    block：还在窗口内，但没低够，拒绝。
    """
    now = _finite(now_ts)
    window = _finite(window_s)
    drop = _finite(min_drop)
    if now is None or window is None or window <= 0.0 or drop is None or drop <= 0.0:
        return "first"
    stamp = _finite(last_ts)
    prev = _finite(last_price)
    if stamp is None or prev is None or prev <= 0.0 or now - stamp >= window:
        return "first"
    px = _finite(price)
    if px is None or px <= 0.0:
        return "block"
    ceiling = prev * (1.0 - drop)
    if px <= ceiling + prev * 1e-12:
        return "allow"
    return "block"
