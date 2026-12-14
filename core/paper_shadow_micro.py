"""纸仓开仓微观快照采集（只记账，不参与开仓门）。

P1：距低点时间/涨幅、确认延迟、CVD 短窗斜率、CVD60 转正持续、OI d15m、OBI/价差、数据覆盖
P2：爆量笔占比、买卖翻转次数、sweep 命中
P3：大户多空、基差、OI/市值；开仓 enrich 当场算 d5m/d15m。
24h 拥挤（多空/OI/资金费变化）进预选或急跌池就拉，开仓只从 pool_crowd_cache 抄，不在成交瞬间拉 1h×24。
"""
from __future__ import annotations

import json
import logging
import math
import os
import time
from collections import deque
from typing import Any, Optional

log = logging.getLogger("paper_shadow_micro")

_SNAPSHOT_SCHEMA = "paper_micro_snap_v3"
# v3 在 v2 基础上加：A/B 分项可用性（分得清「真算 0」和「没数据」）、过门冻结
# 证据 gate_*（快照是成交时才拍的，中间引擎可能已重算）、急跌首捕/最新分离。
# v2 的 crash_score / crash_drop_* / crash_to_entry_ratio 在 v3 里改名成
# crash_latest_* 与 crash_first_*——是破坏性改名，所以必须换版本号。
# 之后只加不改不删——每改一次 schema，之前攒的样本就得作废重来。

def _collector_fingerprint() -> str:
    """采集器自身指纹。

    交易的 code_version 不覆盖本文件，光靠它无法区分「同一份交易代码、
    不同采集口径」的两批样本。模块加载时算一次，不进快照热路径。
    """
    try:
        import hashlib
        with open(os.path.abspath(__file__), "rb") as fh:
            return hashlib.md5(fh.read()).hexdigest()[:12]
    except Exception:
        return ""


_COLLECTOR_FINGERPRINT = _collector_fingerprint()
_MICRO_WINDOWS: tuple[str, ...] = ("1s", "5s", "60s", "300s")
_DIST_WINDOWS: tuple[str, ...] = ("5s", "60s")


def _f(v: Any) -> Optional[float]:
    try:
        if v is None:
            return None
        return float(v)
    except (TypeError, ValueError):
        return None


# unix 毫秒 ~1.7e12；unix 秒 ~1.7e9。引擎 left_time / episode_low_ts 都是秒。
_UNIX_MS_FLOOR = 1e12
_BOOK_MAX_AGE_S = 8.0
_THIN_1S_COVERAGE_MS = 200.0
_BOOK_SNAP_KEYS: tuple[str, ...] = (
    "order_book_imbalance_top5_ratio",
    "bid_notional_top5_usdt", "ask_notional_top5_usdt",
    "order_book_imbalance_top20_ratio",
    "bid_notional_top20_usdt", "ask_notional_top20_usdt",
    "bid_top20_max_distance_ratio", "ask_top20_max_distance_ratio",
    "bid_level_count", "ask_level_count",
    "best_bid_price", "best_ask_price", "spread_ratio",
    "paper_buy_vwap_price", "paper_sell_vwap_price",
    "paper_buy_fill_ratio", "paper_sell_fill_ratio", "simulated_notional_usdt",
)
_P3_LOCAL_KEYS: tuple[str, ...] = (
    "top_trader_account_ls_ratio",
    "top_trader_position_ls_ratio",
    "global_account_ls_ratio",
    "top_trader_account_ls_ratio_latest_5m",
    "top_trader_position_ls_ratio_latest_5m",
    "global_account_ls_ratio_latest_5m",
    "ls_latest_5m_ts_s",
    "top_trader_account_ls_delta_24h",
    "top_trader_position_ls_delta_24h",
    "global_account_ls_delta_24h",
    "ls_account_vs_position_gap",
    "basis_ratio",
    "basis_ratio_latest",
    "basis_latest_ts_s",
    "basis_ratio_24h_ago",
    "basis_ratio_delta_24h",
    "oi_to_mcap_ratio",
    "oi_to_circulating_supply_ratio",
    "oi_to_quote_vol_24h_ratio",
    "oi_notional_usdt",
    "oi_change_24h_ratio",
    "oi_24h_current",
    "oi_notional_24h_current",
    "oi_notional_24h_ago",
    "oi_notional_change_24h_ratio",
    "taker_buy_volume_24h",
    "taker_sell_volume_24h",
    "taker_buy_sell_ratio_24h",
    "taker_buy_sell_ratio",
    "funding_rate",
    "funding_rate_history_current",
    "funding_rate_delta_24h",
    "funding_rate_max_24h",
    "funding_rate_24h_ago",
    "top_trader_account_ls_ratio_24h_ago",
    "top_trader_position_ls_ratio_24h_ago",
    "global_account_ls_ratio_24h_ago",
    "oi_24h_ago",
    "oi_bars_24h",
    "crowd_fetched_ts_s",
    "crowd_age_s",
    "crowd_fetch_ok",
    "crowd_endpoints_complete",
    "crowd_all_required_complete_24h",
    "crowd_bundle_id",
    "crowd_feature_version",
    "crowd_metric_status",
)
_THIN_1S_TRADE_COUNT = 2.0
# 近处结构：本波 / 微观窗 / 5m 摆动 / 24h。ATH、均线、多日摆动另算，离谱价不进最近支撑阻力。
_FAR_LEVEL_MULT = 3.0
_NEAR_LEVEL_SRC = frozenset({
    "episode_low", "anchor", "peak",
    "micro_60s_low", "micro_60s_high",
    "micro_300s_low", "micro_300s_high",
    "bar5m_swing_low", "bar5m_swing_high",
    "bar1h_swing_low", "bar1h_swing_high",
    "bar4h_swing_low", "bar4h_swing_high",
    "h24_max", "prior_day_high", "prior_day_low",
})
# 本地派生研究字段（只记账）。阈值一并落盘，改了常量历史句子才对得上。
_CVD60_AGE_WINDOW_S = 60
_KYLE_NOTIONAL_FLOOR_USDT = 1000.0
_LOW_BAND_RATIO = 0.003
_LOW_BAND_WINDOW_S = 60.0
_BTC_MICRO_SYMBOL = "BTC/USDT:USDT"


def _to_unix_s(ts: Any) -> Optional[float]:
    """引擎时间戳统一成 unix 秒。≥1e12 当成毫秒。"""
    v = _f(ts)
    if v is None or v <= 0:
        return None
    if v >= _UNIX_MS_FLOOR:
        return v / 1000.0
    return v


def _mark_missing(out: dict, key: str) -> None:
    miss = out.setdefault("missing", [])
    if key not in miss:
        miss.append(key)


def _clear_missing(out: dict, *keys: str) -> None:
    drop = set(keys)
    out["missing"] = [m for m in (out.get("missing") or []) if m not in drop]


def atomic_paper_book_snapshot(
    state, symbol: str, *, now: float | None = None,
    max_age_s: float = _BOOK_MAX_AGE_S,
    simulated_notional_usdt: float | None = None,
) -> dict[str, Any]:
    """纸仓和微观共用的原子盘口提供器；只取挂单墙的整帧盘口。"""
    observed_at = float(now if now is not None else time.time())
    book: dict[str, Any] = {}
    observer = getattr(state, "wall_ledger_observer", None) if state is not None else None
    get_atomic = getattr(observer, "atomic_book_snapshot", None)
    if callable(get_atomic):
        try:
            book = get_atomic(
                symbol, as_of_ts_s=observed_at, max_age_s=max_age_s,
                simulated_notional_usdt=simulated_notional_usdt,
            )
        except Exception:
            book = {}
    if (
        str((book or {}).get("book_status") or "") not in {"ok", "partial"}
        and not bool(getattr(observer, "enabled", False))
    ):
        # 盘口源关着：记成 disabled，下游按「不适用」处理，别和「源开着却取不到」混在一起。
        return {"book_status": "disabled", "book_stale": 1, "book_atomic": 0}
    return dict(book or {})


def apply_time_aligned_book(
    snap: dict, symbol: str, *, now: float, state=None,
    book_snapshot: dict | None = None,
) -> dict:
    """按快照时刻对齐盘口。过期/对不上就清空，禁止把帧上的开仓复印件留下。"""
    if not isinstance(snap, dict):
        return snap
    for key in _BOOK_SNAP_KEYS:
        snap[key] = None
    book = dict(book_snapshot or {})
    if not book:
        book = atomic_paper_book_snapshot(state, symbol, now=now)
    if not isinstance(book, dict):
        book = {}
    has_book = book.get("order_book_imbalance_top5_ratio") is not None or (
        book.get("best_bid_price") is not None and book.get("best_ask_price") is not None
    )
    stale = int(bool(book.get("book_stale"))) or int(not has_book)
    snap["book_stale"] = stale
    snap["book_atomic"] = int(bool(book.get("book_atomic"))) if not stale else 0
    snap["book_snapshot_id"] = str(book.get("book_snapshot_id") or "")
    snap["wall_scan_id"] = str(book.get("wall_scan_id") or "")
    snap["book_source"] = str(book.get("book_source") or "")
    snap["book_feature_version"] = str(book.get("book_feature_version") or "")
    snap["book_status"] = str(book.get("book_status") or ("stale" if stale else "partial"))
    snap["book_source_stage"] = str(book.get("book_source_stage") or "")
    snap["paper_execution_model"] = str(book.get("paper_execution_model") or "")
    snap["book_age_s"] = _f(book.get("book_age_s"))
    snap["book_observed_ts_s"] = _f(book.get("book_observed_ts_s"))
    if stale:
        for key in _BOOK_SNAP_KEYS:
            snap[key] = None
        if "obi" not in (snap.get("missing") or []):
            _mark_missing(snap, "obi")
        for key in (
            "bid_notional_top5_usdt", "ask_notional_top5_usdt", "spread_ratio",
        ):
            _mark_missing(snap, key)
        return snap
    for key in _BOOK_SNAP_KEYS:
        val = _f(book.get(key))
        if val is not None:
            snap[key] = val
    if snap.get("order_book_imbalance_top5_ratio") is not None:
        _clear_missing(snap, "obi")
    else:
        _mark_missing(snap, "obi")
    for key in (
        "bid_notional_top5_usdt", "ask_notional_top5_usdt", "spread_ratio",
    ):
        if snap.get(key) is None:
            _mark_missing(snap, key)
        else:
            _clear_missing(snap, key)
    return snap


def annotate_wall_summary(snap: dict, state, symbol: str, *, now: float) -> dict:
    """冻结挂单墙 episode 摘要；只读内存，缺失不影响纸仓或实盘。"""
    if not isinstance(snap, dict):
        return snap
    entry = _f(snap.get("mark_price")) or _f(snap.get("entry_price")) or 0.0
    observer = getattr(state, "wall_ledger_observer", None) if state is not None else None
    summary = None
    build = getattr(observer, "paper_wall_summary", None)
    if callable(build):
        try:
            summary = build(symbol, entry, now_s=now)
        except Exception as exc:
            log.debug("[%s] paper wall summary 失败: %s", symbol, exc)
    capture = getattr(observer, "start_raw_capture", None)
    if callable(capture):
        try:
            snap_kind = str(snap.get("snap_kind") or "paper_snapshot")
            post_s = 300.0 if snap_kind == "open" else (60.0 if snap_kind == "reject" else 30.0)
            capture(symbol, f"paper_{snap_kind}", event_ts_s=now, post_s=post_s)
        except Exception as exc:
            log.debug("[%s] paper wall raw capture 失败: %s", symbol, exc)
    if not isinstance(summary, dict):
        summary = {
            "schema": "paper_wall_summary_v2",
            "collected_ts_s": now,
            "symbol": symbol,
            "entry_price": entry,
            "input_valid": 0,
            "invalid_reason": "observer_unavailable",
        }
    snap["wall_summary"] = summary
    snap["wall_summary_schema"] = str(summary.get("schema") or "")
    snap["wall_feature_version"] = str(summary.get("feature_version") or "")
    snap["wall_summary_valid"] = int(bool(summary.get("input_valid")))
    snap["wall_bid_state"] = str(summary.get("bid_wall_state") or "")
    for key in (
        "bid_episode_count",
        "bid_pulled_notional_usdt",
        "bid_eaten_notional_usdt",
        "bid_mixed_notional_usdt",
        "bid_eat_share",
        "bid_replenish_count",
        "bid_pulled_on_approach_count",
    ):
        snap[f"wall_{key}"] = summary.get(key)
    nearest_bid = summary.get("nearest_bid_wall")
    if isinstance(nearest_bid, dict):
        snap["wall_nearest_bid_distance_ratio"] = nearest_bid.get("distance_ratio")
        snap["wall_nearest_bid_notional_usdt"] = nearest_bid.get("notional_usdt")
        snap["wall_nearest_bid_age_s"] = nearest_bid.get("age_s")
    else:
        snap["wall_nearest_bid_distance_ratio"] = None
        snap["wall_nearest_bid_notional_usdt"] = None
        snap["wall_nearest_bid_age_s"] = None
    if snap["wall_summary_valid"]:
        _clear_missing(snap, "wall_summary")
    else:
        _mark_missing(snap, "wall_summary")
    return snap


def annotate_input_quality(snap: dict) -> dict:
    """把 transport 断流与零成交拆开；逐笔间隔只描述流动性，不再判断流。"""
    if not isinstance(snap, dict):
        return snap
    reason = str(snap.get("invalid_reason") or "")
    connected = snap.get("stream_connected")
    if snap.get("invalid_reason") is None and connected is None:
        snap["stale_or_gap"] = None
        for w in _MICRO_WINDOWS:
            snap[f"valid_window_{w}"] = None
        _mark_missing(snap, "stale_or_gap")
        return snap
    snap["stale_or_gap"] = int(
        connected in {0, False}
        or reason in {"stale_or_gap", "stream_gap", "shadow_stream_gap"}
    )
    snap["zero_trade_window"] = int(reason == "zero_trades")
    _clear_missing(snap, "stale_or_gap")
    vw = snap.get("valid_windows") if isinstance(snap.get("valid_windows"), dict) else {}
    for w in _MICRO_WINDOWS:
        raw = vw.get(w)
        snap[f"valid_window_{w}"] = int(bool(raw)) if raw is not None else None
    return snap


def apply_local_p3_cache(snap: dict, state, ref_snap: dict | None = None) -> dict:
    """跟拍/出场用本地上次轮询填 P3。缺就进 missing，不当 0。"""
    if not isinstance(snap, dict):
        return snap
    kind = str(snap.get("snap_kind") or "")
    if not (kind.startswith("followup") or kind == "exit"):
        return snap
    src = ""
    payload: dict[str, Any] = {}
    cache = getattr(state, "paper_micro_p3_cache", None) if state is not None else None
    symbol = str(snap.get("symbol") or "")
    cached = cache.get(symbol) if isinstance(cache, dict) and symbol else None
    if isinstance(cached, dict) and cached:
        payload = cached
        src = "state_cache"
    elif isinstance(ref_snap, dict):
        payload = ref_snap
        src = "ref_snap"
    filled: list[str] = []
    now = _f(snap.get("collected_ts_s")) or time.time()
    for key in _P3_LOCAL_KEYS:
        if snap.get(key) is not None:
            continue
        val = payload.get(key) if isinstance(payload, dict) else None
        if val is None:
            _mark_missing(snap, key)
            continue
        snap[key] = val
        filled.append(key)
        _clear_missing(snap, key)
    snap["p3_from_cache"] = int(bool(filled))
    snap["p3_cache_src"] = src if filled else ""
    ts = _f(payload.get("_ts") if isinstance(payload, dict) else None)
    if ts is None and isinstance(payload, dict):
        ts = _f(payload.get("collected_ts_s"))
    snap["p3_cache_age_s"] = max(0.0, now - ts) if (filled and ts) else None
    return snap


def copy_micro_frame_windows(frame: dict, snap: dict) -> None:
    """把微观帧的四窗指标整套抄进快照。

    帧里 1s/5s/60s/300s 都算好了，之前只抄了 5s/60s 的一部分；
    价格变化和 flow imbalance 一个窗都没抄过。窗口字段缺失不记 missing
    （冷币天然可能空窗），数据可用性看 input_valid / valid_windows。
    """
    if not isinstance(frame, dict) or not isinstance(snap, dict):
        return
    for w in _MICRO_WINDOWS:
        for key in (
            f"price_change_{w}_ratio",
            f"aggressive_flow_imbalance_{w}_ratio",
            f"aggressive_buy_{w}_ratio",
            f"cvd_notional_{w}_usdt",
            f"aggressive_buy_notional_{w}_usdt",
            f"aggressive_sell_notional_{w}_usdt",
            f"trade_count_{w}",
            f"event_coverage_{w}_ms",
            f"high_price_{w}",
            f"low_price_{w}",
        ):
            snap[key] = _f(frame.get(key))
    for w in _DIST_WINDOWS:
        for key in (
            f"sell_trade_count_{w}",
            f"buy_trade_count_{w}",
            f"sell_max_notional_{w}_usdt",
            f"sell_top5_share_{w}",
            f"buy_max_notional_{w}_usdt",
            f"buy_top5_share_{w}",
        ):
            snap[key] = _f(frame.get(key))
    snap["trap_effort_buy_ratio"] = _f(frame.get("trap_effort_buy_ratio"))
    snap["trap_result_move"] = _f(frame.get("trap_result_move"))
    snap["micro_feature_version"] = str(frame.get("feature_version") or "")
    blank_unreliable_1s_window(snap)


def blank_unreliable_1s_window(snap: dict) -> None:
    """1s 窗覆盖不够时，买比/失衡会显示成 100% 买——那是空窗，不是真脉冲。"""
    if not isinstance(snap, dict):
        return
    cov = _f(snap.get("event_coverage_1s_ms"))
    cnt = _f(snap.get("trade_count_1s"))
    thin = False
    if cov is not None and cov < _THIN_1S_COVERAGE_MS:
        thin = True
    elif cnt is not None and cnt < _THIN_1S_TRADE_COUNT:
        thin = True
    snap["window_1s_unreliable"] = int(thin)
    if not thin:
        return
    for key in (
        "aggressive_buy_1s_ratio",
        "aggressive_flow_imbalance_1s_ratio",
        "cvd_notional_1s_usdt",
        "aggressive_buy_notional_1s_usdt",
        "aggressive_sell_notional_1s_usdt",
        "price_change_1s_ratio",
    ):
        snap[key] = None


# 引擎内部量：这单当初凭什么被选中。做归因时是核心自变量。
_ENGINE_STATE_FIELDS: tuple[str, ...] = (
    "vol_spike", "crash_depth", "bounce_speed", "cvd_ratio",
    "retrace_pct", "reanchor_count", "impact_score_A", "b_final",
    "signal_strength_S",
)


def collect_engine_internals(snap: dict, es) -> None:
    """抄 R45 状态机的判断依据。es 为空时全部留 None 并标 missing。"""
    if not isinstance(snap, dict):
        return
    for name in _ENGINE_STATE_FIELDS:
        val = _f(getattr(es, name, None)) if es is not None else None
        snap[f"engine_{name}"] = val
        if val is None:
            _mark_missing(snap, f"engine_{name}")
    status = getattr(es, "status", None) if es is not None else None
    snap["engine_status"] = str(getattr(status, "value", status) or "")

    # A 分项：引擎自己也是 _shadow_A_parts 优先、a_components 兜底（见 engine.py 归因处）
    a_parts = getattr(es, "_shadow_A_parts", None) if es is not None else None
    if not isinstance(a_parts, dict) or not a_parts:
        a_parts = getattr(es, "a_components", None) if es is not None else None
    snap["engine_a_components"] = dict(a_parts) if isinstance(a_parts, dict) else {}
    # B 分项此前一个都没记：只有总分 b_final，没法回答「B 是靠哪一项撑起来的」
    b_parts = getattr(es, "_shadow_b_parts", None) if es is not None else None
    snap["engine_b_components"] = dict(b_parts) if isinstance(b_parts, dict) else {}
    # 纸仓门吃的是 _shadow_b_final（trap 乘数已乘进去），实盘确认段吃的是 b_core
    # （trap 另走单独拒因），两边不是同一个数；es.b_final 还会被实盘确认段覆盖成
    # b_core，语义随执行顺序漂移。三个都记下来，分析时才分得清。
    snap["engine_b_core"] = _f(getattr(es, "_shadow_b_core", None)) if es is not None else None
    snap["engine_shadow_b_final"] = (
        _f(getattr(es, "_shadow_b_final", None)) if es is not None else None
    )
    snap["engine_trap_mult"] = (
        _f(getattr(es, "_shadow_trap_mult", None)) if es is not None else None
    )
    snap["engine_trap_hit"] = (
        int(bool(getattr(es, "_shadow_trap_hit", False))) if es is not None else None
    )
    # A 可用性：A 连 B 那套分母归一化都没有，缺项就是白扣分。
    # 不记就没法判断某笔 A 低是行情不够猛，还是 oi/g7 当时没取到。
    a_avail = getattr(es, "_shadow_a_avail", None) if es is not None else None
    if isinstance(a_avail, dict) and a_avail:
        snap["engine_a_present"] = dict(a_avail.get("present") or {})
        snap["engine_a_missing_inputs"] = list(a_avail.get("missing_inputs") or [])
        snap["engine_a_max_score_loss"] = _f(a_avail.get("max_score_loss"))
        snap["engine_a_reachable_max"] = _f(a_avail.get("reachable_max"))
    else:
        snap["engine_a_present"] = {}
        snap["engine_a_missing_inputs"] = []
        snap["engine_a_max_score_loss"] = None
        snap["engine_a_reachable_max"] = None
        _mark_missing(snap, "engine_a_present")

    # B 可用性：b_components 里「真算出 0」和「没数据记 0」长得一模一样，
    # 不配这一份就没法判断某笔 B 低是承接真的差，还是当时喂不进数。
    b_avail = getattr(es, "_shadow_b_avail", None) if es is not None else None
    if isinstance(b_avail, dict) and b_avail:
        snap["engine_b_avail"] = _f(b_avail.get("avail"))
        snap["engine_b_avail_full"] = _f(b_avail.get("avail_full"))
        snap["engine_b_present"] = dict(b_avail.get("present") or {})
        snap["engine_b_zeroed_in_denom"] = list(b_avail.get("zeroed_in_denom") or [])
        snap["engine_b_missing_weight_ratio"] = _f(b_avail.get("missing_weight_ratio"))
        snap["engine_b_absorb_mode"] = str(b_avail.get("absorb_mode") or "")
        snap["engine_b_flush"] = int(bool(b_avail.get("flush")))
        # 这两个引擎本来就算了却一直没存，白算
        snap["engine_b_book_src"] = str(b_avail.get("book_src") or "")
        snap["engine_b_oi_src"] = str(b_avail.get("oi_src") or "")
    else:
        for key in (
            "engine_b_avail", "engine_b_avail_full",
            "engine_b_missing_weight_ratio", "engine_b_flush",
        ):
            snap[key] = None
        snap["engine_b_present"] = {}
        snap["engine_b_zeroed_in_denom"] = []
        snap["engine_b_absorb_mode"] = ""
        snap["engine_b_book_src"] = ""
        snap["engine_b_oi_src"] = ""
        _mark_missing(snap, "engine_b_avail")

    if not snap["engine_a_components"]:
        _mark_missing(snap, "engine_a_components")
    if not snap["engine_b_components"]:
        _mark_missing(snap, "engine_b_components")

    # A/B 门槛一并存档：门槛会被热调，不存就无法还原「当时是过了还是没过」
    snap["paper_a_min"] = None
    snap["paper_b_min"] = None
    try:
        from core.paper_shadow_cfg import load_paper_shadow_config
        pcfg = load_paper_shadow_config()
        snap["paper_a_min"] = _f(getattr(pcfg, "a_min", None))
        snap["paper_b_min"] = _f(getattr(pcfg, "b_min", None))
    except Exception:
        _mark_missing(snap, "paper_ab_min")


def collect_pool_context(snap: dict, state, *, now: float) -> None:
    """双池上下文：这单是从预热池还是急跌池来的，进池时多急、在池里待了多久。

    池归属会随重排漂移，事后从库里还原不出来，只能在开仓这一刻抄下来。
    权威键是 pool_discovery_meta 的 `source`（warmup_pool / crash_pool /
    warmup_promoted_to_crash）；`discovery_source` 仅兼容读取。
    """
    if not isinstance(snap, dict):
        return
    symbol = str(snap.get("symbol") or "")
    meta = (getattr(state, "pool_discovery_meta", None) or {}).get(symbol) or {}
    src = str(meta.get("source") or meta.get("discovery_source") or "")
    snap["pool_source"] = src
    snap["pool_discovery_id"] = str(meta.get("discovery_id") or "")
    entered = _f(meta.get("entered_ts_s"))
    snap["pool_entered_ts_s"] = entered
    snap["pool_residence_s"] = (
        max(0.0, now - entered) if entered else None
    )
    snap["pool_warmup_rank"] = _f(meta.get("warmup_rank"))
    snap["pool_crash_rank"] = _f(meta.get("crash_rank"))
    snap["pool_engine_started_ts_s"] = _f(meta.get("engine_started_ts_s"))
    snap["pool_first_trade_coverage_s"] = _f(meta.get("first_trade_coverage_s"))
    # 晋级路径：source 被改写后就只剩终态，分不出「预热提上来的」和「直接急跌抓的」
    snap["pool_initial_source"] = str(meta.get("initial_source") or "")
    snap["pool_promoted_ts_s"] = _f(meta.get("promoted_ts_s"))
    promoted = _f(meta.get("promoted_ts_s"))
    snap["pool_promoted_age_s"] = max(0.0, now - promoted) if promoted else None
    snap["pool_promoted_from_warmup_rank"] = _f(meta.get("promoted_from_warmup_rank"))
    # source 是终态就说明晋级过。只看时间戳的话，旧版 meta（没有 promoted_ts_s）
    # 会被误标成「没晋级过」——把缺数据判成否，正是这套采集要避免的事。
    snap["pool_was_promoted"] = int(
        bool(promoted) or src == "warmup_promoted_to_crash"
    )
    if not src:
        _mark_missing(snap, "pool_source")

    # 当刻池籍：source 记的是入池那次的来源，之后可能已被重排
    crash_list = getattr(state, "crash_list", None) or []
    warmup_list = getattr(state, "warmup_list", None) or []
    watchlist = getattr(state, "watchlist", None) or []
    snap["pool_in_crash_now"] = int(symbol in crash_list)
    snap["pool_in_warmup_now"] = int(symbol in warmup_list)
    snap["pool_in_watchlist_now"] = int(symbol in watchlist)
    snap["pool_crash_size_now"] = len(crash_list)
    snap["pool_warmup_size_now"] = len(warmup_list)

    # 选择偏差：这单能被看到，是靠实力排进池，还是靠持仓保护被强制留下、
    # 或者只活在弹性影子池里。不记就没法判断样本是怎么被选出来的。
    pool_snap = getattr(state, "shadow_pool_snapshot", None)
    if isinstance(pool_snap, dict) and pool_snap:
        forced = pool_snap.get("forced") or []
        shadow_wl = pool_snap.get("shadow_elastic_watchlist") or []
        actual_wl = pool_snap.get("actual_watchlist") or []
        shadow_only = pool_snap.get("shadow_only_symbols") or []
        snap["pool_forced_now"] = int(symbol in forced)
        snap["pool_forced_count"] = float(len(forced))
        snap["pool_in_shadow_elastic_now"] = int(symbol in shadow_wl)
        snap["pool_in_actual_watchlist_now"] = int(symbol in actual_wl)
        snap["pool_shadow_only_now"] = int(symbol in shadow_only)
        snap["pool_borrowed_slot_count"] = _f(pool_snap.get("borrowed_slot_count"))
        snap["pool_snapshot_age_s"] = (
            max(0.0, now - float(pool_snap.get("evaluated_ts_s") or 0.0))
            if pool_snap.get("evaluated_ts_s") else None
        )
        eff = pool_snap.get("effective_config")
        snap["pool_effective_config"] = dict(eff) if isinstance(eff, dict) else {}
    else:
        for key in (
            "pool_forced_now", "pool_forced_count", "pool_in_shadow_elastic_now",
            "pool_in_actual_watchlist_now", "pool_shadow_only_now",
            "pool_borrowed_slot_count", "pool_snapshot_age_s",
        ):
            snap[key] = None
        snap["pool_effective_config"] = {}
        _mark_missing(snap, "pool_forced_now")

    # 急跌名单参数。注意 scanner._admit_crash 每次重复命中都会覆盖 score /
    # reason / drop_* / signal_px，所以这批是「最新一次命中」而非首捕；
    # 首捕值走 first_*，两者在多次命中的币上可能差很远，必须分开记。
    cmeta = (getattr(state, "crash_meta", None) or {}).get(symbol) or {}
    snap["crash_latest_score"] = _f(cmeta.get("score"))
    snap["crash_peak_score"] = _f(cmeta.get("peak_score"))
    snap["crash_latest_drop_1m"] = _f(cmeta.get("drop_1m"))
    snap["crash_latest_drop_3m"] = _f(cmeta.get("drop_3m"))
    snap["crash_latest_drop_24h"] = _f(cmeta.get("drop_24h"))
    snap["crash_latest_signal_px"] = _f(cmeta.get("signal_px"))
    snap["crash_latest_reason"] = str(cmeta.get("reason") or "")
    snap["crash_first_score"] = _f(cmeta.get("first_score"))
    snap["crash_first_drop_1m"] = _f(cmeta.get("first_drop_1m"))
    snap["crash_first_drop_3m"] = _f(cmeta.get("first_drop_3m"))
    snap["crash_first_drop_24h"] = _f(cmeta.get("first_drop_24h"))
    snap["crash_first_signal_px"] = _f(cmeta.get("first_signal_px"))
    snap["crash_first_reason"] = str(cmeta.get("first_reason") or "")
    snap["crash_hit_count"] = _f(cmeta.get("hit_count"))
    first_hit = _f(cmeta.get("first_hit"))
    snap["crash_first_hit_age_s"] = (
        max(0.0, now - first_hit) if first_hit else None
    )
    peak_ts = _f(cmeta.get("peak_score_ts"))
    snap["crash_peak_score_age_s"] = (
        max(0.0, now - peak_ts) if peak_ts else None
    )
    # 捕获价到入场价走了多少。首捕/最新各算一份：前者答「从抓住到进场跌了多深」，
    # 后者答「离最近一次急跌有多远」，用错会把入场时机判反。
    entry = _f(snap.get("entry_price"))
    first_px = _f(cmeta.get("first_signal_px"))
    latest_px = _f(cmeta.get("signal_px"))
    snap["crash_first_to_entry_ratio"] = (
        (entry - first_px) / first_px if (entry and first_px and first_px > 0) else None
    )
    snap["crash_latest_to_entry_ratio"] = (
        (entry - latest_px) / latest_px
        if (entry and latest_px and latest_px > 0) else None
    )


def collect_liquidation_context(snap: dict, state, symbol: str, *,
                                now: float) -> None:
    """真强平流窗口指标。纯读内存秒桶，无网络。

    这是快照里唯一能区分「强平砸盘」和「普通止损」的字段组，别和推断出来的
    stage 标签 liquidation_imbalance 混为一谈——那个是价量猜的，这个是真单子。
    流没起来时整组留空并记 missing，不要把「没订阅上」读成「没有强平」。
    """
    if not isinstance(snap, dict):
        return
    st = getattr(state, "liquidation_stream", None) if state is not None else None
    if st is None:
        _mark_missing(snap, "liquidation_stream")
        return
    try:
        from core.liquidation_stream import window_metrics
        snap.update(window_metrics(st, str(symbol or ""), now=now))
    except Exception:
        _mark_missing(snap, "liquidation_stream")


def collect_market_context(snap: dict, state, *, now: float) -> None:
    """大盘 regime + 广度 + 同刻并发候选 + 时间上下文。全部只读内存。

    广度走 market_regime_loop 的预聚合结果，不在开仓路径上遍历全市场。
    """
    if not isinstance(snap, dict):
        return
    regime = getattr(state, "market_regime", None) if state is not None else None
    regime = regime if isinstance(regime, dict) else {}
    snap["market_regime_label"] = str(regime.get("label") or "")
    snap["market_regime_risk"] = _f(regime.get("risk"))
    snap["market_regime_flush"] = (
        int(bool(regime.get("flush"))) if regime else None
    )
    snap["btc_24h_pct"] = _f(getattr(state, "btc_pct_change_24h", None))
    snap["btc_realtime_drop"] = _f(getattr(state, "btc_realtime_drop", None))
    if not regime:
        _mark_missing(snap, "market_regime")

    breadth = getattr(state, "market_breadth", None) if state is not None else None
    breadth = breadth if isinstance(breadth, dict) else {}
    for key in (
        "down_ratio", "down_3pct_ratio", "down_5pct_ratio", "median_24h_pct",
    ):
        snap[f"market_{key}"] = _f(breadth.get(key))
    snap["market_breadth_sample"] = _f(breadth.get("sample_count"))
    snap["market_breadth_age_s"] = (
        max(0.0, now - float(breadth["updated"]))
        if _f(breadth.get("updated")) else None
    )
    if snap.get("market_down_ratio") is None:
        _mark_missing(snap, "market_breadth")

    # 同刻拥挤度：全市场滚动信号日志 [(ts_sec, symbol)]
    events = getattr(state, "recent_signal_events", None) if state is not None else None
    if events is not None:
        try:
            rows = list(events)
        except Exception:
            rows = []
        sym = str(snap.get("symbol") or "")
        win_60 = [r for r in rows if _f(r[0]) is not None and now - float(r[0]) <= 60]
        win_300 = [r for r in rows if _f(r[0]) is not None and now - float(r[0]) <= 300]
        snap["concurrent_signal_symbols_60s"] = len({r[1] for r in win_60})
        snap["concurrent_signal_symbols_300s"] = len({r[1] for r in win_300})
        day = [
            r for r in rows
            if _f(r[0]) is not None and now - float(r[0]) <= 86400 and r[1] == sym
        ]
        snap["symbol_signal_count_24h"] = len(day)
    else:
        snap["concurrent_signal_symbols_60s"] = None
        snap["concurrent_signal_symbols_300s"] = None
        snap["symbol_signal_count_24h"] = None
        _mark_missing(snap, "concurrent_signals")

    snap["paper_open_position_count"] = len(
        getattr(state, "paper_shadow_positions", None) or {}
    )
    tm = time.gmtime(now)
    snap["utc_hour"] = tm.tm_hour
    snap["utc_weekday"] = tm.tm_wday
    # 资金费每 8 小时结算一次（00/08/16 UTC）
    mins = tm.tm_hour * 60 + tm.tm_min
    snap["minutes_to_funding"] = (480 - mins % 480) % 480


def collect_coin_profile(snap: dict, coin) -> None:
    """币种基础属性。冷门新币和主流币规律不同，不分层会互相污染。"""
    if not isinstance(snap, dict):
        return
    if coin is None:
        for key in (
            "listing_days", "vol_24h_usdt", "vol_30d_avg",
            "coin_pct_change_24h", "radar_score",
        ):
            snap[key] = None
        snap["newlow_level"] = ""
        _mark_missing(snap, "coin_profile")
        return
    ohlcv = getattr(coin, "ohlcv", None) or []
    snap["listing_days"] = len(ohlcv) if isinstance(ohlcv, (list, tuple)) else None
    snap["vol_24h_usdt"] = _f(getattr(coin, "vol_24h_usdt", None))
    snap["vol_30d_avg"] = _f(getattr(coin, "vol_30d_avg", None))
    snap["coin_pct_change_24h"] = _f(getattr(coin, "pct_change_24h", None))
    snap["radar_score"] = _f(getattr(coin, "score", None))
    level = getattr(coin, "level", None)
    snap["newlow_level"] = str(getattr(level, "value", level) or "")


def annotate_normalized(snap: dict) -> None:
    """币内归一化：绝对美元额跨币不可比，必须换成该币自己的相对量。

    没有这一层，任何阈值要么只对大币成立、要么只对小币成立。
    """
    if not isinstance(snap, dict):
        return
    buy60 = _f(snap.get("aggressive_buy_notional_60s_usdt")) or 0.0
    sell60 = _f(snap.get("aggressive_sell_notional_60s_usdt")) or 0.0
    buy300 = _f(snap.get("aggressive_buy_notional_300s_usdt")) or 0.0
    sell300 = _f(snap.get("aggressive_sell_notional_300s_usdt")) or 0.0
    flow60, flow300 = buy60 + sell60, buy300 + sell300
    # 60s 成交强度 vs 排除当前 60s 后、此前 4 分钟的平均每分钟强度。
    # 禁止把当前窗同时放进分子和基线，稀释真正的放量/缩量。
    prior_flow240 = max(0.0, flow300 - flow60)
    snap["flow_rate_vs_300s"] = (
        flow60 / (prior_flow240 / 4.0) if prior_flow240 > 0 else None
    )
    cnt60 = _f(snap.get("trade_count_60s")) or 0.0
    cnt300 = _f(snap.get("trade_count_300s")) or 0.0
    prior_count240 = max(0.0, cnt300 - cnt60)
    snap["trade_rate_vs_300s"] = (
        cnt60 / (prior_count240 / 4.0) if prior_count240 > 0 else None
    )
    vol24 = _f(snap.get("vol_24h_usdt"))
    # 这一分钟成交额占该币日均每分钟成交额的倍数
    snap["notional_to_vol24_rate"] = (
        flow60 / (vol24 / 1440.0) if vol24 and vol24 > 0 else None
    )
    cvd60 = _f(snap.get("cvd_notional_60s_usdt"))
    snap["cvd60_to_flow60_ratio"] = (
        cvd60 / flow60 if cvd60 is not None and flow60 > 0 else None
    )
    bid5 = _f(snap.get("bid_notional_top5_usdt"))
    ask5 = _f(snap.get("ask_notional_top5_usdt"))
    bid20 = _f(snap.get("bid_notional_top20_usdt"))
    ask20 = _f(snap.get("ask_notional_top20_usdt"))
    depth20 = (
        bid20 + ask20 if bid20 is not None and ask20 is not None else None
    )
    snap["bid_top5_to_flow60_ratio"] = (
        bid5 / flow60 if bid5 is not None and flow60 > 0 else None
    )
    snap["ask_top5_to_flow60_ratio"] = (
        ask5 / flow60 if ask5 is not None and flow60 > 0 else None
    )
    snap["book_top20_to_flow60_ratio"] = (
        depth20 / flow60 if depth20 is not None and flow60 > 0 else None
    )
    snap["bid_top5_to_top20_ratio"] = (
        bid5 / bid20 if bid5 is not None and bid20 and bid20 > 0 else None
    )
    snap["ask_top5_to_top20_ratio"] = (
        ask5 / ask20 if ask5 is not None and ask20 and ask20 > 0 else None
    )
    atr = _f(snap.get("atr_pct"))
    bounce = _f(snap.get("bounce_from_low_ratio"))
    snap["bounce_to_atr"] = (
        (bounce / atr) if (atr and atr > 0 and bounce is not None) else None
    )
    px = _f(snap.get("mark_price")) or _f(snap.get("entry_price"))
    sup = _f(snap.get("support_dist_ratio"))
    snap["support_dist_to_atr"] = (sup / atr) if (atr and atr > 0 and sup is not None) else None
    if px and px > 0 and atr and atr > 0:
        chg60 = _f(snap.get("price_change_60s_ratio"))
        snap["return_60s_to_atr"] = (chg60 / atr) if chg60 is not None else None
    else:
        snap["return_60s_to_atr"] = None
    spread = _f(snap.get("spread_ratio"))
    snap["spread_to_atr_ratio"] = (
        spread / atr if spread is not None and atr and atr > 0 else None
    )


def annotate_impact_liquidity(snap: dict) -> None:
    """60 秒冲击：Kyle λ = 涨跌 / 带符号成交额；Amihud = |涨跌| / 成交额。

    盘越薄数越大。CVD 太小除出来会炸，低于地板就空着。不进开平仓门。
    """
    if not isinstance(snap, dict):
        return
    snap["kyle_notional_floor_usdt"] = _KYLE_NOTIONAL_FLOOR_USDT
    chg = _f(snap.get("price_change_60s_ratio"))
    cvd = _f(snap.get("cvd_notional_60s_usdt"))
    buy = _f(snap.get("aggressive_buy_notional_60s_usdt")) or 0.0
    sell = _f(snap.get("aggressive_sell_notional_60s_usdt")) or 0.0
    flow = buy + sell
    kyle = None
    if chg is not None and cvd is not None and abs(cvd) >= _KYLE_NOTIONAL_FLOOR_USDT:
        kyle = chg / cvd
    snap["kyle_lambda_60s"] = kyle
    amihud = None
    if chg is not None and flow >= _KYLE_NOTIONAL_FLOOR_USDT:
        amihud = abs(chg) / flow
    snap["amihud_60s"] = amihud
    if kyle is None:
        _mark_missing(snap, "kyle_lambda_60s")
    else:
        _clear_missing(snap, "kyle_lambda_60s")
    if amihud is None:
        _mark_missing(snap, "amihud_60s")
    else:
        _clear_missing(snap, "amihud_60s")


def annotate_low_band_absorb(snap: dict, state, symbol: str, *, now: float) -> None:
    """本波低点附近那条带里的成交占比。不是 5 秒买比。

    1 秒桶只要最低价碰到低点带，整桶算进去。没桶或没低点就空着。
    """
    if not isinstance(snap, dict):
        return
    snap["low_band_ratio"] = _LOW_BAND_RATIO
    snap["low_band_window_s"] = _LOW_BAND_WINDOW_S
    ep_low = _f(snap.get("episode_low")) or _f(snap.get("gate_episode_low"))
    item = _observer_series(state, symbol)
    if ep_low is None or ep_low <= 0 or item is None:
        snap["low_band_notional_60s_usdt"] = None
        snap["low_band_share_60s"] = None
        _mark_missing(snap, "low_band_share_60s")
        return
    buckets = getattr(item, "buckets", None)
    if not buckets:
        snap["low_band_notional_60s_usdt"] = None
        snap["low_band_share_60s"] = None
        _mark_missing(snap, "low_band_share_60s")
        return
    cutoff = float(now) - _LOW_BAND_WINDOW_S
    hi = ep_low * (1.0 + _LOW_BAND_RATIO)
    near = 0.0
    tot = 0.0
    for b in buckets:
        start = _f(getattr(b, "start_ts_s", None))
        if start is None or start < cutoff:
            continue
        n = (
            (_f(getattr(b, "aggressive_buy_notional_usdt", None)) or 0.0)
            + (_f(getattr(b, "aggressive_sell_notional_usdt", None)) or 0.0)
        )
        tot += n
        low_px = _f(getattr(b, "low_price", None))
        if low_px is not None and low_px <= hi:
            near += n
    snap["low_band_notional_60s_usdt"] = near if tot > 0 else None
    snap["low_band_share_60s"] = (near / tot) if tot > 0 else None
    if snap["low_band_share_60s"] is None:
        _mark_missing(snap, "low_band_share_60s")
    else:
        _clear_missing(snap, "low_band_share_60s")


def annotate_cvd_price_divergent(snap: dict) -> None:
    """价在近 60 秒创新低、主动卖却没比前 4 分钟更猛 = 背离（卖压衰竭）。"""
    if not isinstance(snap, dict):
        return
    low60 = _f(snap.get("low_price_60s")) or _f(snap.get("micro_low_60s"))
    low300 = _f(snap.get("low_price_300s")) or _f(snap.get("micro_low_300s"))
    cvd60 = _f(snap.get("cvd_notional_60s_usdt"))
    cvd300 = _f(snap.get("cvd_notional_300s_usdt"))
    price_new_low = None
    if low60 is not None and low300 is not None and low300 > 0:
        price_new_low = int(low60 <= low300 * 1.0001)
    snap["price_new_low_60s_vs_300s"] = price_new_low
    accel = None
    if cvd60 is not None and cvd300 is not None:
        prior = cvd300 - cvd60
        prior_per_min = prior / 4.0
        accel = int(cvd60 < prior_per_min)
    snap["cvd_sell_accelerating_60s"] = accel
    divergent = None
    if price_new_low is not None and accel is not None:
        divergent = int(price_new_low == 1 and accel == 0)
    snap["cvd_price_divergent"] = divergent
    if divergent is None:
        _mark_missing(snap, "cvd_price_divergent")
    else:
        _clear_missing(snap, "cvd_price_divergent")


def _bucket_cvd_net(bucket) -> float:
    buy = _f(getattr(bucket, "aggressive_buy_notional_usdt", None)) or 0.0
    sell = _f(getattr(bucket, "aggressive_sell_notional_usdt", None)) or 0.0
    return buy - sell


def cvd60_sign_age_from_buckets(buckets, *, end_sec: int) -> tuple[
    Optional[float], Optional[int], str,
]:
    """滚动 60 秒 CVD 已连续为正多久。口径对齐 microstructure._window_metrics。

    返回 (age_s, censored, sign)。sign=pos|neg|zero|""。
    当前非正 → age=0、censored=0。历史不够走到翻号 → censored=1，age 是下限。
    """
    win = int(_CVD60_AGE_WINDOW_S)
    nets: dict[int, float] = {}
    for b in buckets or []:
        ts = int(getattr(b, "start_ts_s", 0) or 0)
        if ts <= 0:
            continue
        nets[ts] = _bucket_cvd_net(b)
    if not nets or end_sec <= 0:
        return None, None, ""
    oldest = min(nets)
    if end_sec < oldest:
        return None, None, ""
    n = end_sec - oldest + 1
    pref = [0.0] * (n + 1)
    for i, sec in enumerate(range(oldest, end_sec + 1)):
        pref[i + 1] = pref[i] + nets.get(sec, 0.0)

    def cvd60_at(t: int) -> Optional[float]:
        cutoff = t - win + 1
        if cutoff < oldest or t > end_sec or t < oldest:
            return None
        return pref[t - oldest + 1] - pref[cutoff - oldest]

    cur = cvd60_at(end_sec)
    if cur is None:
        return None, None, ""
    if cur > 0:
        sign = "pos"
        t = end_sec
        censored = 0
        while True:
            prev = cvd60_at(t - 1)
            if prev is None:
                censored = 1
                break
            if prev <= 0:
                break
            t -= 1
        return float(end_sec - t + 1), censored, sign
    if cur < 0:
        return 0.0, 0, "neg"
    return 0.0, 0, "zero"


def annotate_cvd60_sign_age(snap: dict, state, symbol: str) -> None:
    """CVD60 转正持续多久：刚翻正还是已经抬了一阵。只记账。"""
    if not isinstance(snap, dict):
        return
    snap["cvd60_age_window_s"] = float(_CVD60_AGE_WINDOW_S)
    item = _observer_series(state, symbol)
    buckets = getattr(item, "buckets", None) if item is not None else None
    last_ms = int(getattr(item, "last_event_ts_ms", 0) or 0) if item is not None else 0
    age, censored, sign = cvd60_sign_age_from_buckets(
        buckets, end_sec=last_ms // 1000 if last_ms > 0 else 0,
    )
    snap["cvd60_positive_age_s"] = age
    snap["cvd60_positive_age_censored"] = censored
    snap["cvd60_sign"] = sign
    if age is None:
        _mark_missing(snap, "cvd60_positive_age_s")
    else:
        _clear_missing(snap, "cvd60_positive_age_s")


def annotate_btc_residual(snap: dict, state, *, now: float) -> None:
    """山寨窗收益减 BTC 同期。跟大盘砸和自己清算不是一种动物。"""
    if not isinstance(snap, dict):
        return
    symbol = str(snap.get("symbol") or "")
    btc_60, src_60 = _btc_window_return(state, 60, now=now)
    btc_300, src_300 = _btc_window_return(state, 300, now=now)
    snap["btc_return_60s_ratio"] = btc_60
    snap["btc_return_300s_ratio"] = btc_300
    snap["btc_return_60s_src"] = src_60
    snap["btc_return_300s_src"] = src_300
    if symbol == _BTC_MICRO_SYMBOL:
        snap["idiosyncratic_60s_ratio"] = 0.0 if _f(snap.get("price_change_60s_ratio")) is not None else None
        snap["idiosyncratic_300s_ratio"] = 0.0 if _f(snap.get("price_change_300s_ratio")) is not None else None
        return
    alt60 = _f(snap.get("price_change_60s_ratio"))
    alt300 = _f(snap.get("price_change_300s_ratio"))
    snap["idiosyncratic_60s_ratio"] = (
        (alt60 - btc_60) if alt60 is not None and btc_60 is not None else None
    )
    snap["idiosyncratic_300s_ratio"] = (
        (alt300 - btc_300) if alt300 is not None and btc_300 is not None else None
    )
    if snap["idiosyncratic_60s_ratio"] is None:
        _mark_missing(snap, "idiosyncratic_60s_ratio")
    else:
        _clear_missing(snap, "idiosyncratic_60s_ratio")


def annotate_microprice_spread(snap: dict) -> None:
    """有效价差 / 微价格。报价点差会骗人；成交相对中间价才是滑点。"""
    if not isinstance(snap, dict):
        return
    bid = _f(snap.get("best_bid_price"))
    ask = _f(snap.get("best_ask_price"))
    last = _f(snap.get("mark_price")) or _f(snap.get("entry_price"))
    bid_n = _f(snap.get("bid_notional_top5_usdt"))
    ask_n = _f(snap.get("ask_notional_top5_usdt"))
    mid = None
    if bid is not None and ask is not None and bid > 0 and ask > bid:
        mid = 0.5 * (bid + ask)
    snap["quoted_mid_price"] = mid
    micro = None
    if (
        bid is not None and ask is not None and bid > 0 and ask > bid
        and bid_n is not None and ask_n is not None and (bid_n + ask_n) > 0
    ):
        micro = (ask * bid_n + bid * ask_n) / (bid_n + ask_n)
    elif mid is not None:
        micro = mid
    snap["microprice"] = micro
    if mid is not None and last is not None and mid > 0:
        snap["last_vs_mid_ratio"] = (last - mid) / mid
        snap["effective_spread_ratio"] = 2.0 * abs(last - mid) / mid
        _clear_missing(snap, "effective_spread_ratio")
    else:
        snap["last_vs_mid_ratio"] = None
        snap["effective_spread_ratio"] = None
        _mark_missing(snap, "effective_spread_ratio")
    if micro is not None and last is not None and micro > 0:
        snap["microprice_vs_last_ratio"] = last / micro - 1.0
    else:
        snap["microprice_vs_last_ratio"] = None


def _observer_series(state, symbol: str):
    observer = getattr(state, "microstructure_observer", None) if state is not None else None
    series = getattr(observer, "series", None) if observer is not None else None
    if not isinstance(series, dict):
        return None
    return series.get(str(symbol or ""))


def _btc_window_return(state, seconds: int, *, now: float) -> tuple[Optional[float], str]:
    """BTC 同期窗收益。优先微观桶（和山寨同一口径），没有再用当前分钟开盘跌幅。"""
    observer = getattr(state, "microstructure_observer", None) if state is not None else None
    item = _observer_series(state, _BTC_MICRO_SYMBOL)
    if item is not None and observer is not None:
        try:
            metrics, _valid = observer._window_metrics(item, int(seconds), float(now))
            chg = _f((metrics or {}).get("price_change_ratio"))
            if chg is not None:
                return chg, f"micro_{int(seconds)}s"
        except Exception:
            pass
    if int(seconds) == 60:
        drop = _f(getattr(state, "btc_realtime_drop", None) if state is not None else None)
        if drop is not None:
            return drop, "minute_open"
    return None, ""


def annotate_paper_local_research(snap: dict, *, state=None, symbol: str = "",
                                  now: float | None = None) -> dict:
    """第一批本地派生：冲击、低点带、CVD 背离、相对 BTC、有效价差。只记账。"""
    if not isinstance(snap, dict):
        return snap
    now_s = float(now if now is not None else time.time())
    sym = str(symbol or snap.get("symbol") or "")
    annotate_impact_liquidity(snap)
    annotate_low_band_absorb(snap, state, sym, now=now_s)
    annotate_cvd_price_divergent(snap)
    annotate_cvd60_sign_age(snap, state, sym)
    annotate_btc_residual(snap, state, now=now_s)
    annotate_microprice_spread(snap)
    return snap


def annotate_drop_shape(snap: dict, es, *, now: float) -> None:
    """这波是怎么跌下来的：急跌砸坑和阴跌慢磨，抄底成功率是两个物种。

    引擎把 left_time 和 episode_low_ts 都写成 unix 秒（同一 trade_ts）。
    旧代码把 left_time 当毫秒去除以 1000，会算出十几亿秒的假时长。
    """
    if not isinstance(snap, dict):
        return
    anchor0 = _f(getattr(es, "anchor0", None)) if es is not None else None
    anchor = _f(getattr(es, "anchor_price", None)) if es is not None else None
    if anchor0 is None:
        anchor0 = _f(snap.get("gate_anchor0"))
    if anchor is None:
        anchor = _f(snap.get("anchor_price")) or _f(snap.get("gate_anchor_price"))
    start_px = anchor0 or anchor
    low = _f(snap.get("episode_low")) or _f(snap.get("gate_episode_low"))
    low_ts = _to_unix_s(getattr(es, "episode_low_ts", None) if es is not None else None)
    if low_ts is None:
        low_ts = _to_unix_s(snap.get("episode_low_ts")) or _to_unix_s(
            snap.get("gate_episode_low_ts")
        )
    left_s = _to_unix_s(getattr(es, "left_time", None) if es is not None else None)
    if left_s is None:
        left_s = _to_unix_s(snap.get("left_time_unix_s")) or _to_unix_s(
            snap.get("gate_left_time")
        )
    drop = None
    if start_px and start_px > 0 and low and low > 0:
        drop = (low - start_px) / start_px
    snap["episode_drop_ratio"] = drop
    dur = None
    if left_s and left_s > 0 and low_ts and low_ts > 0:
        dur = max(0.0, low_ts - left_s)
    snap["episode_drop_duration_s"] = dur
    if drop is not None and dur and dur > 0:
        snap["episode_drop_speed_pct_per_min"] = drop * 100.0 / (dur / 60.0)
    else:
        snap["episode_drop_speed_pct_per_min"] = None
    if drop is None:
        _mark_missing(snap, "episode_drop_ratio")
    else:
        _clear_missing(snap, "episode_drop_ratio")


def _side_flip_count(hires, *, window_ms: int = 60_000) -> Optional[int]:
    if not hires:
        return None
    now_ms = hires[-1][0] if hires else 0
    cutoff = now_ms - window_ms
    sides = [s for t, _p, s, _n in hires if t >= cutoff and s in ("buy", "sell")]
    if len(sides) < 2:
        return 0 if sides else None
    flips = 0
    prev = sides[0]
    for s in sides[1:]:
        if s != prev:
            flips += 1
            prev = s
    return flips


PAPER_MICRO_FOLLOWUP_OFFSETS_S: tuple[int, ...] = (30, 60)
PAPER_MICRO_FOLLOWUP_GRACE_S = 20.0


def paper_research_lock(state, cfg=None) -> dict[str, Any]:
    """纸仓账本研究锁：code / trading_cfg_v1 / 纪元。失败留空，不挡开平仓。"""
    from core.naming import STRATEGY_R45
    from core.trading_caliber import TRADING_CFG_SCHEMA, trading_config_hash

    out: dict[str, Any] = {
        "strategy": STRATEGY_R45,
        "config_hash_schema": TRADING_CFG_SCHEMA,
        "config_hash": "",
        "code_version": "",
        "collection_started_ts_s": None,
    }
    try:
        from core.shadow import current_code_version
        out["code_version"] = str(current_code_version() or "")
    except Exception:
        pass
    if cfg is not None:
        try:
            out["config_hash"] = str(trading_config_hash(cfg, STRATEGY_R45) or "")
        except Exception:
            pass
    epoch = None
    store = getattr(state, "research_store", None) if state is not None else None
    cutover = getattr(store, "paper_micro_cutover_ts_s", None) if store is not None else None
    if callable(cutover):
        try:
            raw_cutover = cutover()
            if isinstance(raw_cutover, (int, float, str)) and not isinstance(
                raw_cutover, bool
            ):
                epoch = _f(raw_cutover)
        except Exception:
            epoch = None
    if epoch is None and state is not None:
        epoch = _f(getattr(state, "collection_started_ts_s", None))
    out["collection_started_ts_s"] = epoch
    return out


# 研究标签：OI 计分线沿用现网 oi_delta_min（默认 2%），不是新开平仓门。
# 主动买/卖只看 CVD 正负（谁吃单），0.5 只在缺 CVD 时当「买额是否过半」。
_OI_NOISE_ABS = 0.001
_FLOW_READ_SCHEMA = "paper_flow_read_v1"


def annotate_paper_flow_read(snap: dict, *, oi_delta_min: float = 0.02) -> dict:
    """给快照打「仓位怎么变」研究句。不进开平仓门。

    能标：近1分钟/5秒偏买还是偏卖，OI 相对现网计分线是去杠杆、加仓还是幅度不够。
    不能标：强平 vs 止损；新开多 vs 空头回补（缺爆仓流，主动买两种都长一样）。
    """
    if not isinstance(snap, dict):
        return {}
    bar = abs(float(oi_delta_min or 0.02))
    oi5 = _f(snap.get("oi_d5m"))
    oi15 = _f(snap.get("oi_d15m"))
    if oi15 is not None:
        oi_chg, oi_window = oi15, "15m"
    elif oi5 is not None:
        oi_chg, oi_window = oi5, "5m"
    else:
        oi_chg, oi_window = None, ""

    if oi_chg is None:
        oi_dir, oi_vs_bar = "unknown", "unknown"
    elif oi_chg <= -bar:
        oi_dir, oi_vs_bar = "down", "delever"
    elif oi_chg >= bar:
        oi_dir, oi_vs_bar = "up", "add_leverage"
    elif oi_chg < -_OI_NOISE_ABS:
        oi_dir, oi_vs_bar = "down", "below_bar"
    elif oi_chg > _OI_NOISE_ABS:
        oi_dir, oi_vs_bar = "up", "below_bar"
    else:
        oi_dir, oi_vs_bar = "flat", "below_bar"

    dump_1m = _flow_window_side(
        _f(snap.get("aggressive_buy_60s_ratio")),
        _f(snap.get("cvd_notional_60s_usdt")),
    )
    rebound_5s = _flow_window_side(
        _f(snap.get("aggressive_buy_5s_ratio")),
        _f(snap.get("cvd_notional_5s_usdt")),
    )

    dump_zh = {
        "still_sell": "近1分钟仍偏主动卖",
        "still_buy": "近1分钟已偏主动买",
        "mixed": "近1分钟买卖打架",
        "unknown": "近1分钟主动流缺",
    }[dump_1m]
    rebound_zh = {
        "still_sell": "近5秒仍偏主动卖",
        "still_buy": "近5秒翻成主动买",
        "mixed": "近5秒买卖打架",
        "unknown": "近5秒主动流缺",
    }[rebound_5s]
    if oi_vs_bar == "delever":
        oi_zh = f"{oi_window}仓位在减，过了现网OI计分线（去杠杆）"
    elif oi_vs_bar == "add_leverage":
        oi_zh = f"{oi_window}仓位在加，过了现网OI计分线（加杠杆接刀）"
    elif oi_dir == "down":
        oi_zh = f"{oi_window}仓位略减，不到现网OI计分线，谈不上洗仓"
    elif oi_dir == "up":
        oi_zh = f"{oi_window}仓位略增，不到现网OI计分线，不像洗完"
    elif oi_dir == "flat":
        oi_zh = f"{oi_window or 'OI'}几乎没动"
    else:
        oi_zh = "缺OI变化"

    rebound_vs_oi = "unknown"
    rebound_vs_oi_zh = "回升是新开多还是空头回补分不开"
    if rebound_5s == "still_buy" and oi_dir == "down":
        rebound_vs_oi = "cover_like"
        rebound_vs_oi_zh = "回升更像平仓回补（仓位在减），仍不是强平证据"
    elif rebound_5s == "still_buy" and oi_dir == "up":
        rebound_vs_oi = "new_long_like"
        rebound_vs_oi_zh = "回升更像有人在加仓，不像空头已经平完"
    elif rebound_5s == "still_buy" and oi_dir == "flat":
        rebound_vs_oi = "unresolved"
        rebound_vs_oi_zh = "回升有主动买，但OI没动，开平分不开"

    summary = "；".join([dump_zh, rebound_zh, oi_zh, rebound_vs_oi_zh])
    limit = (
        "无爆仓流，强平和止损分不开。"
        "主动买也分不开新开多和空头回补。"
        "只记账，不进开平仓门。"
    )
    snap["flow_read_schema"] = _FLOW_READ_SCHEMA
    snap["oi_flow_window"] = oi_window
    snap["oi_flow_change"] = oi_chg
    snap["oi_dir"] = oi_dir
    snap["oi_vs_score_bar"] = oi_vs_bar
    snap["dump_1m"] = dump_1m
    snap["rebound_5s"] = rebound_5s
    snap["rebound_vs_oi"] = rebound_vs_oi
    snap["liq_vs_stop"] = "unresolved"
    snap["flow_summary_zh"] = summary
    snap["flow_limit_zh"] = limit
    return snap


def _flow_window_side(buy_ratio: float | None, cvd: float | None) -> str:
    if cvd is None and buy_ratio is None:
        return "unknown"
    sellish = (cvd is not None and cvd < 0) or (
        cvd is None and buy_ratio is not None and buy_ratio < 0.5
    )
    buyish = (cvd is not None and cvd > 0) or (
        cvd is None and buy_ratio is not None and buy_ratio >= 0.5
    )
    if cvd is not None and buy_ratio is not None:
        if (cvd < 0 and buy_ratio >= 0.5) or (cvd > 0 and buy_ratio < 0.5):
            return "mixed"
    if sellish and not buyish:
        return "still_sell"
    if buyish and not sellish:
        return "still_buy"
    return "mixed"


_LEVELS_SCHEMA = "paper_levels_v1"
# 距位 <0.5% 只当「贴着」展示，不是开平仓门。
_LEVEL_TOUCH_RATIO = 0.005
_LEVEL_SOURCE_ZH = {
    "episode_low": "本波低点",
    "anchor": "左脚锚",
    "peak": "反弹高点",
    "h24_max": "24小时高",
    "micro_60s_low": "1分钟低",
    "micro_60s_high": "1分钟高",
    "micro_300s_low": "5分钟低",
    "micro_300s_high": "5分钟高",
    "bar5m_swing_low": "近1–2小时摆动低",
    "bar5m_swing_high": "近1–2小时摆动高",
    "bar1h_swing_low": "1小时摆动低",
    "bar1h_swing_high": "1小时摆动高",
    "bar4h_swing_low": "4小时摆动低",
    "bar4h_swing_high": "4小时摆动高",
    "prior_day_low": "昨低",
    "prior_day_high": "昨高",
    "day_swing_low": "近日摆动低",
    "day_swing_high": "近日摆动高",
    "low_7d": "7日低",
    "low_30d": "30日低",
    "high_90d": "90日高",
    "ma20": "20日均线",
    "atl": "历史低",
    "ath": "历史高",
}


def _swings_from_hl(pairs: list) -> tuple[list[float], list[float]]:
    highs: list[float] = []
    lows: list[float] = []
    n = len(pairs)
    if n < 3:
        return highs, lows
    for i in range(1, n - 1):
        try:
            lo, hi = float(pairs[i][0]), float(pairs[i][1])
            plo, phi = float(pairs[i - 1][0]), float(pairs[i - 1][1])
            nlo, nhi = float(pairs[i + 1][0]), float(pairs[i + 1][1])
        except (TypeError, ValueError, IndexError):
            continue
        if hi > 0 and hi >= phi and hi >= nhi:
            highs.append(hi)
        if lo > 0 and lo <= plo and lo <= nlo:
            lows.append(lo)
    return highs, lows


_HTF_SCHEMA = "paper_htf_levels_v1"
_HTF_4H_MS = 14_400_000
_HTF_SWING_KEEP = 8
_HTF_LOW_SRC = ("episode_low", "micro_low_300s", "micro_low_60s")


def ohlcv_to_hl(klines) -> list[tuple[int, float, float]]:
    """ccxt OHLCV → (open_ts_ms, low, high)，按时间正序。"""
    rows: list[tuple[int, float, float]] = []
    for row in klines or []:
        try:
            ts = int(row[0])
            hi = float(row[2])
            lo = float(row[3])
        except (TypeError, ValueError, IndexError):
            continue
        if ts < 0 or hi <= 0 or lo <= 0:
            continue
        rows.append((ts, lo, hi))
    rows.sort(key=lambda item: item[0])
    return rows


def aggregate_hl_by_bucket(
    bars: list[tuple[int, float, float]],
    bucket_ms: int,
    *,
    bars_per_bucket: int,
) -> list[tuple[float, float]]:
    """细周期 (ts, low, high) 合成更大周期。中间缺根的桶丢掉，末根允许未走完。"""
    if bucket_ms <= 0 or bars_per_bucket <= 0 or not bars:
        return []
    buckets: dict[int, list[tuple[float, float]]] = {}
    order: list[int] = []
    for ts, lo, hi in bars:
        key = ts - (ts % bucket_ms)
        if key not in buckets:
            buckets[key] = []
            order.append(key)
        buckets[key].append((lo, hi))
    out: list[tuple[float, float]] = []
    last_i = len(order) - 1
    for i, key in enumerate(order):
        rows = buckets[key]
        if i != last_i and len(rows) < bars_per_bucket:
            continue
        lows = [r[0] for r in rows if r[0] > 0]
        highs = [r[1] for r in rows if r[1] > 0]
        if lows and highs:
            out.append((min(lows), max(highs)))
    return out


def _blank_htf_fields(snap: dict) -> None:
    snap["htf_schema"] = _HTF_SCHEMA
    snap["bar1h_n"] = None
    snap["bar4h_n"] = None
    snap["bar1h_age_s"] = None
    for prefix in ("bar1h", "bar4h"):
        snap[f"{prefix}_swing_highs"] = []
        snap[f"{prefix}_swing_lows"] = []
        snap[f"{prefix}_swing_high"] = None
        snap[f"{prefix}_swing_low"] = None
        snap[f"{prefix}_support_price"] = None
        snap[f"{prefix}_support_dist_ratio"] = None
        snap[f"{prefix}_support_touch"] = None
        snap[f"{prefix}_resist_price"] = None
        snap[f"{prefix}_resist_dist_ratio"] = None
        snap[f"{prefix}_low_src"] = ""
        snap[f"{prefix}_low_nearest_price"] = None
        snap[f"{prefix}_low_dist_ratio"] = None
        snap[f"{prefix}_low_touch"] = None
        snap[f"{prefix}_pierced_and_reclaimed"] = None
        snap[f"{prefix}_reclaimed_level"] = None
        snap[f"{prefix}_pierce_depth_ratio"] = None


def _annotate_swing_context(
    snap: dict,
    *,
    prefix: str,
    px: float | None,
    dump_low: float | None,
    dump_src: str,
    swing_lows: list[float],
    swing_highs: list[float],
) -> None:
    """1h/4h 自己的距离，不跟 nearest support 抢。本波低点经常就是最近支撑。"""
    if px and px > 0:
        below = [p for p in swing_lows if p > 0 and p <= px]
        if below:
            sup = max(below)
            dist = (px - sup) / px
            snap[f"{prefix}_support_price"] = sup
            snap[f"{prefix}_support_dist_ratio"] = dist
            snap[f"{prefix}_support_touch"] = int(dist <= _LEVEL_TOUCH_RATIO)
        above = [p for p in swing_highs if p > 0 and p >= px]
        if above:
            res = min(above)
            dist = (res - px) / px
            snap[f"{prefix}_resist_price"] = res
            snap[f"{prefix}_resist_dist_ratio"] = dist
    if dump_low is None or dump_low <= 0 or not swing_lows:
        return
    snap[f"{prefix}_low_src"] = dump_src
    valid = [p for p in swing_lows if p > 0]
    if not valid:
        return
    near = min(valid, key=lambda p: abs(p - dump_low))
    snap[f"{prefix}_low_nearest_price"] = near
    snap[f"{prefix}_low_dist_ratio"] = (dump_low - near) / dump_low
    snap[f"{prefix}_low_touch"] = int(
        abs(dump_low - near) / dump_low <= _LEVEL_TOUCH_RATIO
    )
    ceiling = px if px and px > 0 else dump_low
    pierced = [p for p in valid if dump_low < p <= ceiling]
    snap[f"{prefix}_pierced_and_reclaimed"] = int(bool(pierced))
    if pierced:
        lvl = max(pierced)
        snap[f"{prefix}_reclaimed_level"] = lvl
        snap[f"{prefix}_pierce_depth_ratio"] = (lvl - dump_low) / lvl


def collect_htf_level_ingredients(snap: dict, coin_eng=None) -> None:
    """从引擎缓存的 1h K 线算 1h/4h 摆动。不做网络。"""
    if not isinstance(snap, dict):
        return
    _blank_htf_fields(snap)
    klines = getattr(coin_eng, "_htf_1h_klines", None) if coin_eng is not None else None
    fetched = _f(getattr(coin_eng, "_htf_1h_fetched_ts", None) if coin_eng is not None else None)
    if fetched and fetched > 0:
        snap["bar1h_age_s"] = max(0.0, time.time() - fetched)
    bars_1h = ohlcv_to_hl(klines)
    snap["bar1h_n"] = len(bars_1h)
    if not bars_1h:
        snap["bar4h_n"] = 0
        return
    hi_1h, lo_1h = _swings_from_hl([(lo, hi) for _ts, lo, hi in bars_1h])
    snap["bar1h_swing_highs"] = hi_1h[-_HTF_SWING_KEEP:]
    snap["bar1h_swing_lows"] = lo_1h[-_HTF_SWING_KEEP:]
    snap["bar1h_swing_high"] = hi_1h[-1] if hi_1h else None
    snap["bar1h_swing_low"] = lo_1h[-1] if lo_1h else None
    bars_4h = aggregate_hl_by_bucket(bars_1h, _HTF_4H_MS, bars_per_bucket=4)
    snap["bar4h_n"] = len(bars_4h)
    hi_4h, lo_4h = _swings_from_hl(bars_4h)
    snap["bar4h_swing_highs"] = hi_4h[-_HTF_SWING_KEEP:]
    snap["bar4h_swing_lows"] = lo_4h[-_HTF_SWING_KEEP:]
    snap["bar4h_swing_high"] = hi_4h[-1] if hi_4h else None
    snap["bar4h_swing_low"] = lo_4h[-1] if lo_4h else None


def annotate_htf_level_context(snap: dict) -> dict:
    """现价/本波低点相对 1h、4h 摆动的距离。只记账，不进开平仓门。"""
    if not isinstance(snap, dict):
        return {}
    snap["htf_schema"] = _HTF_SCHEMA
    px = _f(snap.get("mark_price")) or _f(snap.get("entry_price"))
    dump_low = None
    dump_src = ""
    for key in _HTF_LOW_SRC:
        dump_low = _f(snap.get(key))
        if dump_low is not None and dump_low > 0:
            dump_src = key
            break
        dump_low = None
    for prefix in ("bar1h", "bar4h"):
        _annotate_swing_context(
            snap,
            prefix=prefix,
            px=px,
            dump_low=dump_low,
            dump_src=dump_src,
            swing_lows=list(snap.get(f"{prefix}_swing_lows") or []),
            swing_highs=list(snap.get(f"{prefix}_swing_highs") or []),
        )
    return snap


def _nearest_below(px: float, cands: list[tuple[float, str]]) -> tuple[float | None, str]:
    below = [(p, src) for p, src in cands if p > 0 and p <= px]
    if not below:
        return None, ""
    p, src = max(below, key=lambda item: item[0])
    return p, src


def _nearest_above(px: float, cands: list[tuple[float, str]]) -> tuple[float | None, str]:
    above = [(p, src) for p, src in cands if p > 0 and p >= px]
    if not above:
        return None, ""
    p, src = min(above, key=lambda item: item[0])
    return p, src


def collect_paper_level_ingredients(
    snap: dict,
    *,
    es=None,
    coin_eng=None,
    coin=None,
) -> None:
    """从本地 engine / 日线 / 5m 缓冲抄结构位原料。不做网络。"""
    if not isinstance(snap, dict):
        return
    if es is not None:
        low = _f(getattr(es, "episode_low", None))
        if low is not None:
            snap["episode_low"] = low
        anc = _f(getattr(es, "anchor_price", None))
        if anc is not None:
            snap["anchor_price"] = anc
        peak = _f(getattr(es, "peak_price", None))
        if peak is not None:
            snap["episode_peak"] = peak
    if coin_eng is not None:
        snap["h24_max"] = _f(getattr(coin_eng, "_h24_max", None))
        raw_bars = getattr(coin_eng, "_db_bars", None)
        if isinstance(raw_bars, (list, tuple, deque)):
            bars = list(raw_bars)
        else:
            bars = []
        cur_l = _f(getattr(coin_eng, "_db_cur_low", None))
        cur_h = _f(getattr(coin_eng, "_db_cur_high", None))
        if cur_l and cur_h:
            bars = bars + [(cur_l, cur_h)]
        hi_sw, lo_sw = _swings_from_hl(bars)
        snap["bar5m_swing_highs"] = hi_sw[-6:]
        snap["bar5m_swing_lows"] = lo_sw[-6:]
        snap["bar5m_swing_high"] = hi_sw[-1] if hi_sw else None
        snap["bar5m_swing_low"] = lo_sw[-1] if lo_sw else None
    if coin is not None:
        snap["prior_day_high"] = None
        snap["prior_day_low"] = None
        ohlcv = getattr(coin, "ohlcv", None) or []
        if not isinstance(ohlcv, (list, tuple)):
            ohlcv = []
        if len(ohlcv) >= 2:
            prev = ohlcv[-2]
            try:
                snap["prior_day_high"] = _f(prev[2])
                snap["prior_day_low"] = _f(prev[3])
            except (TypeError, IndexError):
                pass
        day_pairs = []
        for row in ohlcv[-16:]:
            try:
                day_pairs.append((float(row[3]), float(row[2])))
            except (TypeError, ValueError, IndexError):
                continue
        d_hi, d_lo = _swings_from_hl(day_pairs)
        snap["day_swing_highs"] = d_hi[-4:]
        snap["day_swing_lows"] = d_lo[-4:]
        snap["day_swing_high"] = d_hi[-1] if d_hi else None
        snap["day_swing_low"] = d_lo[-1] if d_lo else None
        snap["low_7d"] = _f(getattr(coin, "low_7d", None))
        snap["low_30d"] = _f(getattr(coin, "low_30d", None))
        snap["high_90d"] = _f(getattr(coin, "high_90d", None))
        snap["ma20"] = _f(getattr(coin, "ma20", None))
        snap["atl"] = _f(getattr(coin, "atl", None))
        snap["ath"] = _f(getattr(coin, "ath", None))
    collect_htf_level_ingredients(snap, coin_eng)


_ROUND_SCHEMA = "paper_round_levels_v1"
_ROUND_LOW_SRC = ("episode_low", "micro_low_300s", "micro_low_60s")
_ROUND_TIER_RANK = {"major": 0, "mid": 1, "minor": 2}


def _sig10(val: float) -> float:
    """10 位有效数字，切掉 0.042000000000000003 这类步长乘法残渣。"""
    return float(f"{val:.10g}")


def _round_steps(px: float) -> tuple[float, float, float]:
    """按价格量级取三档步长：1 位有效数字 / 半档 / 2 位有效数字。

    0.042 的关口是 0.04 / 0.045 / 0.05，62437 的关口是 60000 / 62500 / 63000。
    币价横跨 6 个数量级，固定步长没法用，所以跟着 log10 走。
    """
    major = 10.0 ** math.floor(math.log10(px))
    return _sig10(major), _sig10(major / 2.0), _sig10(major / 10.0)


def _round_band(px: float, step: float) -> tuple[float, float]:
    k = math.floor(px / step)
    return _sig10(k * step), _sig10((k + 1) * step)


def compute_round_levels(px: float | None) -> list[tuple[float, str]]:
    """现价上下最近的整数关口，粗档优先标注（0.04 记 major 不记 minor）。"""
    if px is None or px <= 0 or not math.isfinite(px):
        return []
    major, mid, minor = _round_steps(px)
    seen: dict[float, str] = {}
    for step, tier in ((major, "major"), (mid, "mid"), (minor, "minor")):
        if step <= 0:
            continue
        for lvl in _round_band(px, step):
            if lvl > 0 and lvl not in seen:
                seen[lvl] = tier
    return sorted(seen.items())


def annotate_paper_round_levels(snap: dict) -> dict:
    """整数关口现场：进场贴哪个关口、这波下杀有没有刺穿关口再拉回。

    纯算术，不碰网络也不读库。只记账，不进开平仓门。
    """
    if not isinstance(snap, dict):
        return {}
    px = _f(snap.get("mark_price")) or _f(snap.get("entry_price"))
    snap["round_schema"] = _ROUND_SCHEMA
    for key in (
        "round_major_step", "round_minor_step",
        "round_below_price", "round_above_price",
        "round_nearest_price", "round_nearest_dist_ratio",
        "round_band_pos_ratio",
        "round_low_price", "round_low_nearest_price", "round_low_dist_ratio",
        "round_reclaimed_level", "round_pierce_depth_ratio",
    ):
        snap[key] = None
    snap["round_nearest_tier"] = ""
    snap["round_low_src"] = ""
    snap["round_low_nearest_tier"] = ""
    snap["round_reclaimed_tier"] = ""
    snap["round_touch"] = None
    snap["round_pierced_and_reclaimed"] = None

    levels = compute_round_levels(px)
    if not levels or px is None or px <= 0:
        return snap

    major, _mid, minor = _round_steps(px)
    snap["round_major_step"] = major
    snap["round_minor_step"] = minor
    # above 取严格大于：现价正好落在关口上时，上沿要是下一个关口，别退化成同一个价。
    below = [lvl for lvl, _t in levels if lvl <= px]
    above = [lvl for lvl, _t in levels if lvl > px]
    snap["round_below_price"] = max(below) if below else None
    snap["round_above_price"] = min(above) if above else None

    near_px, near_tier = min(levels, key=lambda item: abs(px - item[0]))
    snap["round_nearest_price"] = near_px
    snap["round_nearest_tier"] = near_tier
    # 正数=现价在关口上方。研究时看的是「贴多近」，方向也得留着。
    dist = (px - near_px) / px
    snap["round_nearest_dist_ratio"] = dist
    snap["round_touch"] = int(abs(dist) <= _LEVEL_TOUCH_RATIO)
    lo_b, hi_b = snap["round_below_price"], snap["round_above_price"]
    if lo_b and hi_b and hi_b > lo_b:
        snap["round_band_pos_ratio"] = (px - lo_b) / (hi_b - lo_b)

    low = None
    for key in _ROUND_LOW_SRC:
        low = _f(snap.get(key))
        if low is not None and low > 0:
            snap["round_low_src"] = key
            break
        low = None
    if low is None:
        return snap
    snap["round_low_price"] = low
    low_levels = compute_round_levels(low)
    if low_levels:
        l_px, l_tier = min(low_levels, key=lambda item: abs(low - item[0]))
        snap["round_low_nearest_price"] = l_px
        snap["round_low_nearest_tier"] = l_tier
        snap["round_low_dist_ratio"] = (low - l_px) / low
    # 「下杀刺穿整数又拉回」：本波最低点跌破了某个 ≤ 进场价的关口。
    # 刺穿多个时报最粗那档（0.04 比 0.042 有意义），同档取离现价最近的。
    pierced = sorted(
        ((lvl, tier) for lvl, tier in levels if low < lvl <= px),
        key=lambda item: (_ROUND_TIER_RANK.get(item[1], 9), -item[0]),
    )
    snap["round_pierced_and_reclaimed"] = int(bool(pierced))
    if pierced:
        lvl, tier = pierced[0]
        snap["round_reclaimed_level"] = lvl
        snap["round_reclaimed_tier"] = tier
        snap["round_pierce_depth_ratio"] = (lvl - low) / lvl
    return snap


def annotate_paper_levels(snap: dict) -> dict:
    """最近支撑/阻力。本地结构代理，不是盘口挂单墙。不进开平仓门。"""
    if not isinstance(snap, dict):
        return {}
    annotate_paper_round_levels(snap)
    annotate_htf_level_context(snap)
    px = _f(snap.get("mark_price")) or _f(snap.get("entry_price"))
    supports: list[tuple[float, str]] = []
    resists: list[tuple[float, str]] = []
    skipped_far: list[str] = []

    def add(price, src: str, *, as_support=True, as_resist=True) -> None:
        val = _f(price)
        if val is None or val <= 0:
            return
        if px and px > 0 and src not in _NEAR_LEVEL_SRC:
            if val > px * _FAR_LEVEL_MULT or val < px / _FAR_LEVEL_MULT:
                if src not in skipped_far:
                    skipped_far.append(src)
                return
        if as_support:
            supports.append((val, src))
        if as_resist:
            resists.append((val, src))

    add(snap.get("episode_low"), "episode_low")
    add(snap.get("anchor_price"), "anchor")
    add(snap.get("micro_low_60s"), "micro_60s_low", as_resist=False)
    add(snap.get("micro_high_60s"), "micro_60s_high", as_support=False)
    add(snap.get("micro_low_300s"), "micro_300s_low", as_resist=False)
    add(snap.get("micro_high_300s"), "micro_300s_high", as_support=False)
    for p in snap.get("bar5m_swing_lows") or []:
        add(p, "bar5m_swing_low")
    for p in snap.get("bar5m_swing_highs") or []:
        add(p, "bar5m_swing_high")
    add(snap.get("bar5m_swing_low"), "bar5m_swing_low")
    add(snap.get("bar5m_swing_high"), "bar5m_swing_high")
    for p in snap.get("bar1h_swing_lows") or []:
        add(p, "bar1h_swing_low", as_resist=False)
    for p in snap.get("bar1h_swing_highs") or []:
        add(p, "bar1h_swing_high", as_support=False)
    add(snap.get("bar1h_swing_low"), "bar1h_swing_low", as_resist=False)
    add(snap.get("bar1h_swing_high"), "bar1h_swing_high", as_support=False)
    for p in snap.get("bar4h_swing_lows") or []:
        add(p, "bar4h_swing_low", as_resist=False)
    for p in snap.get("bar4h_swing_highs") or []:
        add(p, "bar4h_swing_high", as_support=False)
    add(snap.get("bar4h_swing_low"), "bar4h_swing_low", as_resist=False)
    add(snap.get("bar4h_swing_high"), "bar4h_swing_high", as_support=False)
    add(snap.get("prior_day_low"), "prior_day_low")
    add(snap.get("prior_day_high"), "prior_day_high")
    for p in snap.get("day_swing_lows") or []:
        add(p, "day_swing_low")
    for p in snap.get("day_swing_highs") or []:
        add(p, "day_swing_high")
    add(snap.get("day_swing_low"), "day_swing_low")
    add(snap.get("day_swing_high"), "day_swing_high")
    add(snap.get("low_7d"), "low_7d", as_resist=False)
    add(snap.get("low_30d"), "low_30d", as_resist=False)
    add(snap.get("high_90d"), "high_90d", as_support=False)
    add(snap.get("ma20"), "ma20")
    add(snap.get("atl"), "atl", as_resist=False)
    add(snap.get("ath"), "ath", as_support=False)
    add(snap.get("h24_max"), "h24_max", as_support=False)
    add(snap.get("episode_peak"), "peak", as_support=False)

    snap["levels_schema"] = _LEVELS_SCHEMA
    snap["levels_skipped_far"] = list(skipped_far)
    if not px or px <= 0:
        snap["support_price"] = None
        snap["resistance_price"] = None
        snap["support_source"] = ""
        snap["resistance_source"] = ""
        snap["support_dist_ratio"] = None
        snap["resistance_dist_ratio"] = None
        snap["range_pos_ratio"] = None
        snap["levels_summary_zh"] = "缺现价，结构位算不了"
        snap["levels_limit_zh"] = "本地高低点代理，不是盘口墙。只记账，不进开平仓门。"
        return snap

    sup_px, sup_src = _nearest_below(px, supports)
    res_px, res_src = _nearest_above(px, resists)
    snap["support_price"] = sup_px
    snap["support_source"] = sup_src
    snap["resistance_price"] = res_px
    snap["resistance_source"] = res_src
    snap["support_dist_ratio"] = ((px - sup_px) / px) if sup_px else None
    snap["resistance_dist_ratio"] = ((res_px - px) / px) if res_px else None
    if sup_px and res_px and res_px > sup_px:
        snap["range_pos_ratio"] = (px - sup_px) / (res_px - sup_px)
    else:
        snap["range_pos_ratio"] = None

    def _fmt_px(val: float) -> str:
        if val >= 100:
            return f"{val:.2f}"
        if val >= 1:
            return f"{val:.4f}"
        return f"{val:.6f}".rstrip("0").rstrip(".")

    parts: list[str] = []
    if sup_px:
        dist = snap["support_dist_ratio"] or 0.0
        name = _LEVEL_SOURCE_ZH.get(sup_src, sup_src)
        if dist <= _LEVEL_TOUCH_RATIO:
            parts.append(f"贴着支撑 {name} {_fmt_px(sup_px)}")
        else:
            parts.append(f"下方支撑 {name} {_fmt_px(sup_px)}（距 {dist * 100:.2f}%）")
    else:
        parts.append("下方看不见近支撑")
    if res_px:
        dist = snap["resistance_dist_ratio"] or 0.0
        name = _LEVEL_SOURCE_ZH.get(res_src, res_src)
        if dist <= _LEVEL_TOUCH_RATIO:
            parts.append(f"贴着阻力 {name} {_fmt_px(res_px)}")
        else:
            parts.append(f"上方阻力 {name} {_fmt_px(res_px)}（距 {dist * 100:.2f}%）")
    else:
        parts.append("上方看不见近阻力")
    pos = snap["range_pos_ratio"]
    if pos is not None:
        if pos <= 0.25:
            parts.append("夹在区间偏低处")
        elif pos >= 0.75:
            parts.append("夹在区间偏高处")
        else:
            parts.append("夹在区间中部")
    snap["levels_summary_zh"] = "；".join(parts)
    snap["levels_limit_zh"] = (
        "用本波低点/24h高/5分钟摆动/1h与4h摆动/日线高低，不是盘口挂单墙。"
        "贴着=距位<0.5%，只展示。只记账，不进开平仓门。"
        "ATH/均线/多日摆动若离现价超过 3 倍则不进最近支撑阻力。"
    )
    return snap


def _resolve_episode_timing(es, ref_snap: dict | None) -> tuple[Optional[float], Optional[float], Optional[float]]:
    """引擎空闲时，用开仓快照 / 过门冻结把本波低点时间补回来。"""
    ref = ref_snap if isinstance(ref_snap, dict) else {}
    ep_low = _f(getattr(es, "episode_low", None) if es is not None else None)
    if ep_low is None:
        ep_low = _f(ref.get("episode_low")) or _f(ref.get("gate_episode_low"))
    ep_low_ts = _to_unix_s(
        getattr(es, "episode_low_ts", None) if es is not None else None
    )
    if ep_low_ts is None:
        ep_low_ts = _to_unix_s(ref.get("episode_low_ts")) or _to_unix_s(
            ref.get("gate_episode_low_ts")
        )
    left_s = _to_unix_s(getattr(es, "left_time", None) if es is not None else None)
    if left_s is None:
        left_s = _to_unix_s(ref.get("left_time_unix_s")) or _to_unix_s(
            ref.get("gate_left_time")
        )
    return ep_low, ep_low_ts, left_s


def restore_episode_from_gate(snap: dict, *, now: float | None = None) -> dict:
    """过门冻结的本波低点盖回成交快照。引擎当时可能已经 idle。"""
    if not isinstance(snap, dict):
        return snap
    has = any(
        snap.get(k) not in (None, "", 0, 0.0)
        for k in (
            "gate_episode_low", "gate_episode_low_ts", "gate_left_time",
            "episode_low", "episode_low_ts", "left_time_unix_s",
        )
    )
    if not has:
        return snap
    now_s = float(now if now is not None else time.time())
    ep_low = _f(snap.get("episode_low")) or _f(snap.get("gate_episode_low"))
    ep_low_ts = _to_unix_s(snap.get("episode_low_ts")) or _to_unix_s(
        snap.get("gate_episode_low_ts")
    )
    left_s = _to_unix_s(snap.get("left_time_unix_s")) or _to_unix_s(
        snap.get("gate_left_time")
    )
    anchor = _f(snap.get("anchor_price")) or _f(snap.get("gate_anchor_price"))
    peak = _f(snap.get("episode_peak")) or _f(snap.get("gate_episode_peak"))
    if ep_low:
        snap["episode_low"] = ep_low
    if ep_low_ts:
        snap["episode_low_ts"] = ep_low_ts
    if left_s:
        snap["left_time_unix_s"] = left_s
    if anchor:
        snap["anchor_price"] = anchor
    if peak:
        snap["episode_peak"] = peak
    ref_px = _f(snap.get("mark_price")) or _f(snap.get("entry_price"))
    if ep_low and ep_low > 0 and ref_px and ref_px > 0:
        snap["bounce_from_low_ratio"] = ref_px / ep_low - 1.0
        _clear_missing(snap, "bounce_from_low_ratio")
    if ep_low_ts and ep_low_ts > 0:
        snap["time_from_low_s"] = max(0.0, now_s - ep_low_ts)
        _clear_missing(snap, "time_from_low_s")
    if left_s and left_s > 0:
        snap["confirm_delay_from_left_s"] = max(0.0, now_s - left_s)
        _clear_missing(snap, "confirm_delay_from_left_s")
    annotate_drop_shape(snap, None, now=now_s)
    annotate_paper_levels(snap)
    return snap


def due_micro_followup_offsets(
    opened_at: float,
    now: float,
    already: dict | None = None,
    *,
    offsets: tuple[int, ...] = PAPER_MICRO_FOLLOWUP_OFFSETS_S,
    grace_s: float = PAPER_MICRO_FOLLOWUP_GRACE_S,
) -> list[int]:
    """还开着的纸仓，哪些跟拍点到期且尚未写过。

    超过 offset+grace 视为错过（重启晚到不补假 T+30）。
    """
    elapsed = float(now) - float(opened_at or 0.0)
    have = already if isinstance(already, dict) else {}
    out: list[int] = []
    for off in offsets:
        key = str(int(off))
        if key in have:
            continue
        if float(off) <= elapsed < float(off) + float(grace_s):
            out.append(int(off))
    return out


def _parse_valid_windows(raw: Any) -> dict:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
        except Exception:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _paper_frame_reason(kind: str) -> str:
    k = str(kind or "")
    if k.startswith("followup"):
        return "paper_shadow_followup"
    if k == "exit":
        return "paper_shadow_exit"
    if k == "reject":
        return "paper_shadow_reject"
    if k == "signal":
        return "live_signal_snapshot"
    return "paper_shadow_open"


def build_paper_micro_snapshot(
    state,
    symbol: str,
    *,
    entry_price: float,
    kind: str = "open",
    offset_s: float = 0.0,
    atr_pct: float | None = None,
    mark_price: float | None = None,
    cfg=None,
    ref_snap: dict | None = None,
    book_snapshot: dict | None = None,
    micro_frame: dict | None = None,
) -> dict:
    """同步快照：本地 state / micro observer / engine；不做网络。

    kind: signal | open | followup_30s | followup_60s | exit | reject。只记账，不参与开平仓。
    跟拍/出场用 mark_price 算距低点；开仓用 entry_price。
    引擎空闲时 ref_snap（开仓快照或过门冻结）把本波低点时间补回来。
    """
    now = time.time()
    ref_px = float(mark_price if mark_price and mark_price > 0 else entry_price or 0.0)
    snap: dict[str, Any] = {
        "schema": _SNAPSHOT_SCHEMA,
        "collector_fingerprint": _COLLECTOR_FINGERPRINT,
        "symbol": symbol,
        "collected_ts_s": now,
        "entry_price": float(entry_price or 0.0),
        "mark_price": ref_px if ref_px > 0 else None,
        "snap_kind": str(kind or "open"),
        "offset_s": float(offset_s or 0.0),
        "atr_pct": _f(atr_pct),
        "missing": [],
    }
    snap.update(paper_research_lock(state, cfg))

    es = (getattr(state, "engine_states", None) or {}).get(symbol)
    ep_low, ep_low_ts, left_s = _resolve_episode_timing(es, ref_snap)
    if ep_low and ep_low > 0:
        snap["episode_low"] = ep_low
    if ep_low_ts and ep_low_ts > 0:
        snap["episode_low_ts"] = ep_low_ts
    if left_s and left_s > 0:
        snap["left_time_unix_s"] = left_s
    if isinstance(ref_snap, dict):
        if snap.get("anchor_price") is None:
            anc = _f(ref_snap.get("anchor_price")) or _f(ref_snap.get("gate_anchor_price"))
            if anc:
                snap["anchor_price"] = anc
        if snap.get("episode_peak") is None:
            peak = _f(ref_snap.get("episode_peak")) or _f(ref_snap.get("gate_episode_peak"))
            if peak:
                snap["episode_peak"] = peak
    if ep_low and ep_low > 0 and ref_px > 0:
        snap["bounce_from_low_ratio"] = ref_px / ep_low - 1.0
    else:
        snap["bounce_from_low_ratio"] = None
        snap["missing"].append("bounce_from_low_ratio")
    if ep_low_ts and ep_low_ts > 0:
        snap["time_from_low_s"] = max(0.0, now - ep_low_ts)
    else:
        snap["time_from_low_s"] = None
        snap["missing"].append("time_from_low_s")
    if left_s and left_s > 0:
        snap["confirm_delay_from_left_s"] = max(0.0, now - left_s)
    else:
        snap["confirm_delay_from_left_s"] = None
        snap["missing"].append("confirm_delay_from_left_s")

    # 确认扛住：CoinEngine 上的 since（若引擎对象可取）
    confirm_since = None
    engines = getattr(state, "engines", None) or getattr(state, "coin_engines", None)
    mgr = getattr(state, "engine_manager", None) or getattr(state, "r45_manager", None)
    coin_eng = None
    r45 = getattr(state, "r45_engines", None) or {}
    if symbol in r45:
        coin_eng = r45.get(symbol)
    elif mgr is not None:
        coin_eng = (getattr(mgr, "engines", None) or {}).get(symbol)
    elif isinstance(engines, dict):
        coin_eng = engines.get(symbol)
    if coin_eng is not None:
        confirm_since = _f(getattr(coin_eng, "_confirm_ok_w_since_ms", None))
        try:
            hit, q = coin_eng._detect_sweep_reclaim(float(ref_px or entry_price))
            snap["sweep_reclaim_hit"] = int(bool(hit))
            snap["sweep_reclaim_quality"] = _f(q)
        except Exception:
            snap["sweep_reclaim_hit"] = None
            snap["sweep_reclaim_quality"] = None
            snap["missing"].append("sweep_reclaim")
    else:
        snap["sweep_reclaim_hit"] = None
        snap["sweep_reclaim_quality"] = None
        snap["missing"].append("sweep_reclaim")
    if confirm_since and confirm_since > 0:
        snap["confirm_hold_elapsed_ms"] = max(0.0, now * 1000.0 - confirm_since)
    else:
        # 纸仓开仓时常未走完「确认扛住」计时；记 missing 避免当成采集故障
        snap["confirm_hold_elapsed_ms"] = None
        snap["missing"].append("confirm_hold_elapsed_ms")

    # 微观帧
    frame = dict(micro_frame) if isinstance(micro_frame, dict) else None
    observer = getattr(state, "microstructure_observer", None)
    if frame is None and observer is not None:
        try:
            frame = observer.build_frame(
                symbol,
                _paper_frame_reason(kind),
            )
        except Exception as exc:
            log.debug("[%s] paper micro build_frame 失败: %s", symbol, exc)
            snap["missing"].append("micro_frame")
    if frame:
        copy_micro_frame_windows(frame, snap)
        frame_end_ms = _f(frame.get("frame_end_ts_ms"))
        snap["trade_frame_observed_ts_s"] = (
            frame_end_ms / 1000.0 if frame_end_ms is not None else None
        )
        buy5 = _f(frame.get("aggressive_buy_5s_ratio"))
        buy60 = _f(frame.get("aggressive_buy_60s_ratio"))
        cvd5 = _f(frame.get("cvd_notional_5s_usdt"))
        cvd60 = _f(frame.get("cvd_notional_60s_usdt"))
        snap["aggressive_buy_5s_ratio"] = buy5
        snap["aggressive_buy_60s_ratio"] = buy60
        snap["cvd_notional_5s_usdt"] = cvd5
        snap["cvd_notional_60s_usdt"] = cvd60
        # CVD 短窗斜率：5s CVD 相对 60s 平均强度（归一到每秒）
        if cvd5 is not None and cvd60 is not None:
            per_s_5 = cvd5 / 5.0
            per_s_60 = cvd60 / 60.0
            snap["cvd_slope_5s_vs_60s"] = per_s_5 - per_s_60
        else:
            snap["cvd_slope_5s_vs_60s"] = None
            snap["missing"].append("cvd_slope_5s_vs_60s")
        # 帧上 OBI 可能是开仓那一刻的，跟拍会复读开仓。盘口一律按 as_of 重取。
        snap["input_valid"] = int(frame.get("input_valid") or 0)
        snap["invalid_reason"] = str(frame.get("invalid_reason") or "")
        snap["event_coverage_60s_ms"] = _f(frame.get("event_coverage_60s_ms"))
        snap["event_coverage_300s_ms"] = _f(frame.get("event_coverage_300s_ms"))
        snap["last_event_age_ms"] = _f(frame.get("last_event_age_ms"))
        snap["reclaim_3s_ratio"] = _f(frame.get("reclaim_3s_ratio"))
        snap["sell_top5_share_60s"] = _f(frame.get("sell_top5_share_60s"))
        sell_max = _f(frame.get("sell_max_notional_60s_usdt"))
        buy_n = _f(frame.get("aggressive_buy_notional_60s_usdt")) or 0.0
        sell_n = _f(frame.get("aggressive_sell_notional_60s_usdt")) or 0.0
        tot = buy_n + sell_n
        snap["max_sell_trade_share_60s"] = (
            (sell_max / tot) if sell_max is not None and tot > 0 else None
        )
        if snap["max_sell_trade_share_60s"] is None:
            snap["missing"].append("max_sell_trade_share_60s")
        # 翻转次数
        item = getattr(observer, "series", {}).get(symbol) if observer else None
        hires = getattr(item, "hires", None) if item is not None else None
        snap["side_flip_count_60s"] = _side_flip_count(hires, window_ms=60_000)
        if snap["side_flip_count_60s"] is None:
            snap["missing"].append("side_flip_count_60s")
        snap["trap_hit_frame"] = int(frame.get("trap_hit") or 0)
        snap["eligibility_tier"] = frame.get("eligibility_tier")
        snap["subscription_age_s"] = _f(frame.get("subscription_age_s"))
        snap["max_gap_ms"] = _f(frame.get("max_gap_ms"))
        snap["stream_connected"] = frame.get("stream_connected")
        snap["last_stream_gap_ts_s"] = _f(frame.get("last_stream_gap_ts_s"))
        snap["valid_windows_json"] = str(frame.get("valid_windows_json") or "")
        snap["valid_windows"] = _parse_valid_windows(frame.get("valid_windows_json"))
        snap["sell_pressure_fading_60s_vs_300s_ratio"] = _f(
            frame.get("sell_pressure_fading_60s_vs_300s_ratio")
        )
        snap["aggressive_buy_notional_5s_usdt"] = _f(
            frame.get("aggressive_buy_notional_5s_usdt")
        )
        snap["aggressive_sell_notional_5s_usdt"] = _f(
            frame.get("aggressive_sell_notional_5s_usdt")
        )
        snap["aggressive_buy_notional_60s_usdt"] = _f(
            frame.get("aggressive_buy_notional_60s_usdt")
        )
        snap["aggressive_sell_notional_60s_usdt"] = _f(
            frame.get("aggressive_sell_notional_60s_usdt")
        )
        snap["trade_count_5s"] = _f(frame.get("trade_count_5s"))
        snap["trade_count_60s"] = _f(frame.get("trade_count_60s"))
        snap["micro_high_60s"] = _f(frame.get("high_price_60s"))
        snap["micro_low_60s"] = _f(frame.get("low_price_60s"))
        snap["micro_high_300s"] = _f(frame.get("high_price_300s"))
        snap["micro_low_300s"] = _f(frame.get("low_price_300s"))
        if snap["max_gap_ms"] is None:
            snap["missing"].append("max_gap_ms")
        if snap["subscription_age_s"] is None:
            snap["missing"].append("subscription_age_s")
        annotate_input_quality(snap)
    else:
        for k in (
            "aggressive_buy_5s_ratio", "aggressive_buy_60s_ratio",
            "cvd_slope_5s_vs_60s", "order_book_imbalance_top5_ratio",
            "input_valid", "invalid_reason", "event_coverage_60s_ms",
            "max_sell_trade_share_60s", "side_flip_count_60s",
        ):
            snap.setdefault(k, None)
        snap["stale_or_gap"] = None
        snap["valid_window_60s"] = None
        _mark_missing(snap, "stale_or_gap")

    # OI
    oi = (getattr(state, "oi_data", None) or {}).get(symbol) or {}
    snap["oi"] = _f(oi.get("oi"))
    snap["oi_d15m"] = _f(oi.get("d15m"))
    snap["oi_d5m"] = _f(oi.get("d5m"))
    if snap["oi_d15m"] is None:
        snap["missing"].append("oi_d15m")

    # 价差 / OBI：按本张快照时刻对齐。过期清空，不把帧上的开仓盘口当跟拍。
    apply_time_aligned_book(
        snap, symbol, now=now, state=state, book_snapshot=book_snapshot,
    )
    # 墙只存 episode 摘要，不把高频事件流水塞进纸仓记录。
    annotate_wall_summary(snap, state, symbol, now=now)

    # P3 占位（开仓网络补全在 enrich；跟拍/出场用本地上次轮询）
    for k in (
        "top_trader_account_ls_ratio",
        "top_trader_position_ls_ratio",
        "global_account_ls_ratio",
        "basis_ratio",
        "oi_to_mcap_ratio",
        "funding_rate",
    ):
        snap.setdefault(k, None)
    apply_local_p3_cache(snap, state, ref_snap)
    try:
        from core.pool_crowd import apply_pool_crowd_cache
        apply_pool_crowd_cache(snap, state, symbol, now=now)
    except Exception:
        pass

    # 资金费率（本地 history_data，弱相关但可记）
    coin = (getattr(state, "history_data", None) or {}).get(symbol)
    if coin is not None:
        snap["funding_rate"] = _f(getattr(coin, "funding_rate", None))
    if snap.get("funding_rate") is None:
        snap["missing"].append("funding_rate")

    collect_paper_level_ingredients(snap, es=es, coin_eng=coin_eng, coin=coin)
    annotate_paper_levels(snap)

    collect_engine_internals(snap, es)
    collect_pool_context(snap, state, now=now)
    collect_market_context(snap, state, now=now)
    collect_liquidation_context(snap, state, symbol, now=now)
    collect_coin_profile(snap, coin)
    annotate_drop_shape(snap, es, now=now)
    annotate_normalized(snap)
    annotate_paper_local_research(snap, state=state, symbol=symbol, now=now)

    bar = 0.02
    if cfg is not None:
        try:
            bar = float(getattr(cfg, "oi_delta_min", 0.02) or 0.02)
        except (TypeError, ValueError):
            bar = 0.02
    snap["oi_delta_min"] = bar
    # 生成中文句用到的阈值一并存档：改了常量而不存，历史句子含义会静默漂移
    snap["oi_noise_abs"] = _OI_NOISE_ABS
    snap["level_touch_ratio"] = _LEVEL_TOUCH_RATIO
    annotate_paper_flow_read(snap, oi_delta_min=bar)
    # 纸仓开仓常未走完「确认扛住」计时，缺失是设计如此，不是采集故障
    _clear_missing(snap, "confirm_hold_elapsed_ms")
    snap["confirm_hold_not_applicable"] = int(
        snap.get("confirm_hold_elapsed_ms") is None
    )
    return snap
