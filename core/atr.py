"""ATR 自适应回撤比例 —— R45 硬止损与影子出场模拟共用。"""
from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from core.config import Config

_ATR_PERIOD = 24


def calc_trailing_atr_pct(klines: list, cfg: "Config") -> float:
    """由 1h OHLCV 计算 trailing_atr_pct（已乘 trailing_atr_mult 并 clamp）。"""
    if len(klines) < 2:
        return cfg.trailing_min_pct

    trs: list[float] = []
    for i in range(1, len(klines)):
        h, low, prev_c = klines[i][2], klines[i][3], klines[i - 1][4]
        trs.append(max(h - low, abs(h - prev_c), abs(low - prev_c)))

    period = _ATR_PERIOD
    if len(trs) < period:
        atr = sum(trs) / len(trs)
    else:
        atr = sum(trs[:period]) / period
        for tr in trs[period:]:
            atr = (atr * (period - 1) + tr) / period

    last_close = klines[-1][4]
    if last_close <= 0:
        return cfg.trailing_min_pct

    atr_pct = (atr * cfg.trailing_atr_mult) / last_close
    return max(cfg.trailing_min_pct, min(cfg.trailing_max_pct, atr_pct))
