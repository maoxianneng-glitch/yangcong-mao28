"""
公用工具函数
"""
from __future__ import annotations
import time
import datetime
from collections import deque


def now_ts() -> float:
    """当前 Unix 时间戳（秒，浮点）— 用于记录事件时刻"""
    return time.time()


def mono_ts() -> float:
    """单调时钟（秒）— 用于计算时间间隔/冷却期，不受系统时钟调整影响"""
    return time.monotonic()


def ts_to_str(ts: float, fmt: str = "%Y-%m-%d %H:%M:%S") -> str:
    """Unix 时间戳转可读字符串"""
    return datetime.datetime.fromtimestamp(ts, tz=datetime.timezone.utc).strftime(fmt)


def pct_str(value: float, digits: int = 2) -> str:
    """将小数转百分比字符串，如 0.0123 → '+1.23%'"""
    return f"{value * 100:+.{digits}f}%"


def calc_window_stats(trades_deque: deque, since_ts: float = 0) -> dict[str, float]:
    """
    计算滚动窗口内的成交统计（可指定起始时间点）：
    - total_vol: 总成交额（USDT）
    - buy_vol:   主动买入额（USDT，side=='buy'）
    - sell_vol:  主动卖出额（USDT，side=='sell'）
    - cvd:       净主动买入 = buy_vol - sell_vol
    """
    total_vol = buy_vol = sell_vol = 0.0
    for trade in trades_deque:
        if since_ts and trade.get("timestamp", 0) < since_ts:
            continue
        vol_usdt = trade.get("price", 0) * trade.get("amount", 0)
        total_vol += vol_usdt
        side = trade.get("side")
        if side == "buy":
            buy_vol += vol_usdt
        elif side == "sell":
            sell_vol += vol_usdt
    return {
        "total_vol": total_vol,
        "buy_vol":   buy_vol,
        "sell_vol":  sell_vol,
        "cvd":       buy_vol - sell_vol,
    }
