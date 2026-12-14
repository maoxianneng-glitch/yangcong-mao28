"""同一只币 24 小时内的跟单下沿门。

第 1 笔照旧放行，并记下这一笔的时间。之后 24 小时内的信号，
信号价必须落在过去 60 秒高低区间的下沿以内，否则拒绝。
满 24 小时，下一笔重新当第 1 笔。

只判断，不写盘、不下单。60 秒高低不可用时由调用方 fail-open。
"""
from __future__ import annotations

import json
import math
import os
from pathlib import Path
from typing import Optional


def _finite(value: Optional[float]) -> Optional[float]:
    try:
        number = float(value) if value is not None else None
    except (TypeError, ValueError):
        return None
    if number is None or not math.isfinite(number):
        return None
    return number


def range_position(price: Optional[float], high: Optional[float], low: Optional[float]) -> Optional[float]:
    """信号价在高低区间的位置。0=贴着低点，1=贴着高点。高低分不开则无法判断。"""
    px = _finite(price)
    hi = _finite(high)
    lo = _finite(low)
    if px is None or hi is None or lo is None or hi <= lo:
        return None
    return (px - lo) / (hi - lo)


def range_position_from_trades(trades, price: Optional[float], window_s: float = 60.0) -> Optional[float]:
    """用引擎逐笔队列算 60 秒高低。右端对齐最后一笔所在整秒，跨度不足则无法判断。"""
    if not trades:
        return None
    try:
        end_ts = float(trades[-1].get("timestamp") or 0.0)
    except (TypeError, ValueError, AttributeError):
        return None
    if end_ts <= 0.0:
        return None
    seconds = int(window_s)
    if seconds <= 0:
        return None
    end_sec = int(end_ts)
    cutoff_sec = end_sec - seconds + 1
    rows = []
    for row in trades:
        try:
            ts = float(row.get("timestamp") or 0.0)
            px = float(row.get("price") or 0.0)
        except (TypeError, ValueError, AttributeError):
            continue
        if int(ts) >= cutoff_sec and px > 0.0:
            rows.append((ts, px))
    if len(rows) < 2:
        return None
    if rows[-1][0] - rows[0][0] < float(window_s) - 1.0:
        return None
    prices = [px for _, px in rows]
    return range_position(price, max(prices), min(prices))


def decide_followup_range(
    *,
    anchor_ts: Optional[float],
    now_ts: float,
    window_s: float,
    position: Optional[float],
    max_position: float,
) -> str:
    """返回 arm / allow / block / fail_open。

    arm：这一笔是窗口内第 1 笔，放行，调用方记下 now_ts。
    allow：跟单，且落在下沿以内，放行，锚不动。
    block：跟单，且超出下沿，拒绝，锚不动。
    fail_open：跟单，但 60 秒高低不可用，放行，锚不动。
    """
    now = _finite(now_ts)
    window = _finite(window_s)
    if now is None or window is None or window <= 0.0:
        return "fail_open"
    anchor = _finite(anchor_ts)
    if anchor is None or now - anchor >= window:
        return "arm"
    pos = _finite(position)
    if pos is None:
        return "fail_open"
    cap = _finite(max_position)
    if cap is None:
        return "fail_open"
    if pos <= cap:
        return "allow"
    return "block"


def merge_anchors(
    open_anchors: dict[str, float],
    signal_anchors: dict[str, float],
    now_ts: float,
    window_s: float,
) -> dict[str, float]:
    """开仓重放的锚优先。信号锚只在更早、或开仓锚已经过期时补上。"""
    now = _finite(now_ts)
    window = _finite(window_s)
    if now is None or window is None or window <= 0.0:
        return {}
    merged = {
        symbol: ts for symbol, ts in open_anchors.items()
        if _finite(ts) is not None and now - float(ts) < window
    }
    for symbol, raw in signal_anchors.items():
        ts = _finite(raw)
        if not symbol or ts is None or now - ts >= window:
            continue
        prev = merged.get(symbol)
        if prev is None or ts - prev >= window:
            merged[symbol] = ts
        elif ts < prev and prev - ts < window:
            merged[symbol] = ts
    return merged


def campaign_anchors(
    opens: list[tuple[str, float]],
    now_ts: float,
    window_s: float,
) -> dict[str, float]:
    """按开仓时间重放，得到此刻仍有效的第 1 笔时间。跟单开仓不改锚。"""
    now = _finite(now_ts)
    window = _finite(window_s)
    if now is None or window is None or window <= 0.0:
        return {}
    ordered = sorted(opens, key=lambda item: item[1])
    first: dict[str, float] = {}
    for symbol, ts in ordered:
        stamp = _finite(ts)
        if not symbol or stamp is None:
            continue
        prev = first.get(symbol)
        if prev is None or stamp - prev >= window:
            first[symbol] = stamp
    return {symbol: ts for symbol, ts in first.items() if now - ts < window}


def read_anchor_file(path: Path) -> dict[str, float]:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeError):
        return {}
    if not isinstance(raw, dict):
        return {}
    out: dict[str, float] = {}
    for symbol, ts in raw.items():
        stamp = _finite(ts)
        if isinstance(symbol, str) and symbol and stamp is not None:
            out[symbol] = stamp
    return out


def write_anchor_file(path: Path, anchors: dict[str, float]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(anchors, ensure_ascii=False, sort_keys=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(payload, encoding="utf-8")
    os.replace(tmp, path)


def load_open_rows(path: Path) -> list[tuple[str, float]]:
    rows: list[tuple[str, float]] = []
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return rows
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if item.get("action") != "open" or item.get("paper_trading") is True:
            continue
        symbol = item.get("symbol")
        ts = _finite(item.get("event_ts_s"))
        if isinstance(symbol, str) and symbol and ts is not None:
            rows.append((symbol, ts))
    return rows
