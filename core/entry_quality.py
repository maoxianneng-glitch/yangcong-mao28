"""R45 入场质量门：整段砸幅 + 微观接盘计分。

放行条件：5 分钟内「低点之前的最高价 → 低点」跌幅 ≥ dump_min，且七条微观信号命中数 ≥ score_min。
七条阈值取 A/B 门关闭前真钱单的中位数，口径与 paper_micro_events 信号快照一致。
纯本地内存计算，不做网络；缺砸幅（无秒桶）按不放行处理。
"""
from __future__ import annotations

import math
from typing import Any, Iterable, Optional

# (特征名, 方向, 阈值)。方向 ">" 表示大于阈值算命中，"<" 表示小于阈值算命中。
SCORE_RULES: tuple[tuple[str, str, float], ...] = (
    ("engine_crash_depth", ">", 0.02528),
    ("crash_first_to_entry_ratio", "<", -0.00762),
    ("idiosyncratic_60s_ratio", "<", -0.01167),
    ("trade_count_60s", ">", 3260.0),
    ("buy_top5_share_5s", "<", 0.3609),
    ("low_band_share_60s", "<", 0.30001),
    ("reclaim_3s_ratio", ">", 0.00377),
)

DUMP_WINDOW_S = 300
VALID_MODES = ("off", "observe", "block")


def _f(v: Any) -> Optional[float]:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def dump_before_low_ratio(buckets: Iterable[Any], *, end_sec: int,
                          window_s: int = DUMP_WINDOW_S) -> Optional[float]:
    """窗口内最低价，相对它之前（含同桶）最高价的跌幅，负数。无桶返回 None。"""
    cutoff = int(end_sec) - int(window_s) + 1
    rows = []
    for b in buckets:
        start = getattr(b, "start_ts_s", None)
        hi = _f(getattr(b, "high_price", None))
        lo = _f(getattr(b, "low_price", None))
        if start is None or int(start) < cutoff or int(start) > int(end_sec):
            continue
        if hi is None or lo is None or hi <= 0 or lo <= 0:
            continue
        rows.append((hi, lo))
    if not rows:
        return None
    low_i = min(range(len(rows)), key=lambda i: rows[i][1])
    high = max(hi for hi, _ in rows[: low_i + 1])
    return rows[low_i][1] / high - 1.0


def score_features(features: dict) -> tuple[int, list[str], list[str]]:
    """返回 (命中数, 命中项, 缺失项)。缺失项不计分。"""
    hits: list[str] = []
    missing: list[str] = []
    for name, op, th in SCORE_RULES:
        v = _f(features.get(name))
        if v is None:
            missing.append(name)
            continue
        if (op == ">" and v > th) or (op == "<" and v < th):
            hits.append(name)
    return len(hits), hits, missing


def evaluate_entry_quality(*, dump_ratio: Optional[float], features: dict,
                           dump_min: float, score_min: int) -> dict:
    """纯判定。返回 pass(bool)、reason、score、hits、missing。"""
    score, hits, missing = score_features(features)
    dump = _f(dump_ratio)
    reasons: list[str] = []
    if dump is None:
        reasons.append("dump_missing")
    elif dump > -abs(float(dump_min)):
        reasons.append("dump_too_shallow")
    if score < int(score_min):
        reasons.append("micro_score_low")
    return {
        "pass": not reasons,
        "reason": "|".join(reasons),
        "score": score,
        "hits": hits,
        "missing": missing,
        "dump_ratio": dump,
    }


def collect_entry_quality_features(state, symbol: str, es, *, price: float,
                                   frame: Optional[dict], now: float) -> tuple[Optional[float], dict]:
    """从引擎状态、微观观测器、急跌池元数据取齐特征。单项失败留空，不抛。"""
    features: dict[str, Optional[float]] = {name: None for name, _, _ in SCORE_RULES}
    features["engine_crash_depth"] = _f(getattr(es, "crash_depth", None))

    cmeta = (getattr(state, "crash_meta", None) or {}).get(symbol) or {}
    first_px = _f(cmeta.get("first_signal_px"))
    px = _f(price)
    if first_px and first_px > 0 and px and px > 0:
        features["crash_first_to_entry_ratio"] = px / first_px - 1.0

    frame = frame if isinstance(frame, dict) else {}
    features["trade_count_60s"] = _f(frame.get("trade_count_60s"))
    features["buy_top5_share_5s"] = _f(frame.get("buy_top5_share_5s"))
    features["reclaim_3s_ratio"] = _f(frame.get("reclaim_3s_ratio"))

    snap: dict[str, Any] = {
        "symbol": symbol,
        "missing": [],
        "price_change_60s_ratio": frame.get("price_change_60s_ratio"),
        "price_change_300s_ratio": frame.get("price_change_300s_ratio"),
        "episode_low": _f(getattr(es, "episode_low", None)),
    }
    try:
        from core.paper_shadow_micro import annotate_btc_residual, annotate_low_band_absorb
        annotate_btc_residual(snap, state, now=now)
        annotate_low_band_absorb(snap, state, symbol, now=now)
    except Exception:
        pass
    features["idiosyncratic_60s_ratio"] = _f(snap.get("idiosyncratic_60s_ratio"))
    features["low_band_share_60s"] = _f(snap.get("low_band_share_60s"))

    dump: Optional[float] = None
    observer = getattr(state, "microstructure_observer", None)
    series = getattr(observer, "series", None) if observer is not None else None
    item = series.get(symbol) if isinstance(series, dict) else None
    if item is not None and getattr(item, "last_event_ts_ms", 0):
        try:
            dump = dump_before_low_ratio(
                list(item.buckets), end_sec=int(item.last_event_ts_ms) // 1000,
            )
        except Exception:
            dump = None
    return dump, features
