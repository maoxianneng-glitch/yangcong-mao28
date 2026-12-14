"""真钱微观相机：与纸仓同一本 v4 相册，book_source=live。

只记账，不参与开平仓、不下单。纸仓虚拟账由 `PAPER_SHADOW_ABS_ENABLED` 独立开关；关掉后本循环仍跟拍真钱。
"""
from __future__ import annotations

import copy
import logging
import math
import os
import time
from typing import Any, Optional

log = logging.getLogger("live_micro")

BOOK_SOURCE = "live"
# 观测台相册纪元名。不改 paper_micro_collection_v4_3，避免 ResearchStore 重建三张表。
ALBUM_VERSION = "live_micro_album_v1"
_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_PATH_FILE = os.path.join(_PROJECT_ROOT, "data", "live_micro_paths.json")
_ENTRY_DECISION_PATH_FILE = os.path.join(
    _PROJECT_ROOT, "data", "live_entry_decision_paths.json",
)

LIVE_GATE_REJECT_REASONS = frozenset({
    "below_a_min", "below_b_min",
    "below_a_min_amp_strict", "below_b_min_amp_strict",
    "below_a_min_reentry_stack", "below_b_min_reentry_stack",
    "trap_hit", "pre_left_not_liq",
    "right_longs_still_adding",
})


def _finite(value: Any) -> Optional[float]:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def summarize_entry_formation(
    trades,
    *,
    low_ts_s: float | None,
    decision_ts_s: float | None,
    low_price: float | None = None,
    decision_price: float | None = None,
) -> dict[str, Any]:
    """汇总 episode 低点到入场决策之间的逐笔形成过程。

    只描述已有成交，不做评分，也不以覆盖率决定放行。队列覆盖不完整时把首尾
    缺口原样写出，避免把“只看见后半段”误当完整反转。
    """
    low_ts = _finite(low_ts_s)
    decision_ts = _finite(decision_ts_s)
    start, end = low_ts, decision_ts
    window_valid = start is not None and end is not None and end >= start

    rows: list[tuple[float, float, float, str]] = []
    for item in trades or ():
        if not window_valid:
            break
        if not isinstance(item, dict):
            continue
        ts = _finite(item.get("timestamp"))
        price = _finite(item.get("price"))
        amount = _finite(item.get("amount"))
        if ts is None or price is None or amount is None or price <= 0 or amount <= 0:
            continue
        if start is not None and ts < start:
            continue
        if end is not None and ts > end:
            continue
        rows.append((ts, price, amount, str(item.get("side") or "").lower()))
    rows.sort(key=lambda row: row[0])

    buy = sum(price * amount for _, price, amount, side in rows if side == "buy")
    sell = sum(price * amount for _, price, amount, side in rows if side == "sell")
    known = buy + sell
    requested_span = (
        max(0.0, end - start)
        if window_valid else None
    )
    first_ts = rows[0][0] if rows else None
    last_ts = rows[-1][0] if rows else None
    observed_span = (
        max(0.0, last_ts - first_ts)
        if first_ts is not None and last_ts is not None else 0.0
    )
    coverage = None
    if requested_span is not None:
        coverage = (
            min(1.0, observed_span / requested_span)
            if requested_span > 0 else float(bool(rows))
        )
    low_px = _finite(low_price)
    decision_px = _finite(decision_price)
    return {
        "entry_evidence_contract": "live_entry_evidence_v2",
        "entry_formation_source": "engine_trades_q",
        "entry_formation_window_start_ts_s": start,
        "entry_formation_window_end_ts_s": end,
        "entry_formation_first_trade_ts_s": first_ts,
        "entry_formation_last_trade_ts_s": last_ts,
        "entry_formation_requested_span_s": requested_span,
        "entry_formation_observed_span_s": observed_span,
        "entry_formation_start_gap_s": (
            max(0.0, first_ts - start)
            if first_ts is not None and start is not None else None
        ),
        "entry_formation_end_gap_s": (
            max(0.0, end - last_ts)
            if last_ts is not None and end is not None else None
        ),
        "entry_formation_coverage_ratio": coverage,
        # 旧键兼容保留，明确它只是时间跨度，不能证明订阅连续或逐笔齐全。
        "entry_formation_coverage_basis": "first_to_last_trade_span_only",
        "entry_formation_span_ratio": coverage,
        "entry_formation_window_valid": int(window_valid),
        "entry_formation_stream_complete": None,
        "entry_formation_max_intertrade_gap_s": (
            max((b[0] - a[0] for a, b in zip(rows, rows[1:])), default=0.0)
            if rows else None
        ),
        "entry_formation_start_observed": int(bool(rows) and rows[0][0] == start),
        "entry_formation_unknown_side_count": sum(r[3] not in {'buy', 'sell'} for r in rows),
        "entry_formation_unknown_notional_usdt": sum(
            r[1] * r[2] for r in rows if r[3] not in {'buy', 'sell'}
        ),
        "entry_formation_trade_count": len(rows),
        "entry_formation_buy_notional_usdt": buy,
        "entry_formation_sell_notional_usdt": sell,
        "entry_formation_cvd_notional_usdt": buy - sell,
        "entry_formation_buy_ratio": buy / known if known > 0 else None,
        "entry_low_to_decision_elapsed_s": requested_span,
        "entry_low_to_decision_recovery_ratio": (
            decision_px / low_px - 1.0
            if low_px is not None and low_px > 0 and decision_px is not None
            else None
        ),
    }


def record_live_b_observation(
    engine_state,
    *,
    observed_ts_s: float,
    b_final: float,
    b_min: float,
) -> None:
    """记录 B 相对当拍有效门槛的位置；研究旁路，调用方必须 fail-open。"""
    if engine_state is None:
        return
    ts = _finite(observed_ts_s)
    score = _finite(b_final)
    threshold = _finite(b_min)
    if ts is None or score is None or threshold is None:
        return
    process = getattr(engine_state, "_live_b_process", None)
    if not isinstance(process, dict):
        process = {
            "count": 0,
            "pass_count": 0,
            "first_ts_s": ts,
            "first_pass_ts_s": None,
            "evaluations_before_first_pass": None,
            "fell_below_after_first_pass": 0,
            "min_observed": score,
            "max_observed": score,
        }
        engine_state._live_b_process = process
    process["count"] = int(process.get("count") or 0) + 1
    passed = score >= threshold
    if passed:
        process["pass_count"] = int(process.get("pass_count") or 0) + 1
        if process.get("first_pass_ts_s") is None:
            process["first_pass_ts_s"] = ts
            process["evaluations_before_first_pass"] = process["count"]
    elif process.get("first_pass_ts_s") is not None:
        process["fell_below_after_first_pass"] = 1
    process["last_ts_s"] = ts
    process["last_observed"] = score
    process["last_effective_min"] = threshold
    process["min_observed"] = min(float(process.get("min_observed", score)), score)
    process["max_observed"] = max(float(process.get("max_observed", score)), score)


def _summarize_live_b_observations(engine_state) -> dict[str, Any]:
    process = getattr(engine_state, "_live_b_process", None)
    if not isinstance(process, dict) or not int(process.get("count") or 0):
        return {
            "gate_b_observation_count": 0,
            "gate_b_first_pass_ts_s": None,
            "gate_b_evaluations_before_first_pass": None,
            "gate_b_fell_below_after_first_pass": None,
            "gate_b_min_observed": None,
            "gate_b_max_observed": None,
            "gate_b_last_observed": None,
        }
    return {
        "gate_b_observation_count": int(process.get("count") or 0),
        "gate_b_first_observed_ts_s": _finite(process.get("first_ts_s")),
        "gate_b_last_observed_ts_s": _finite(process.get("last_ts_s")),
        "gate_b_first_pass_ts_s": _finite(process.get("first_pass_ts_s")),
        "gate_b_evaluations_before_first_pass": process.get(
            "evaluations_before_first_pass"
        ),
        "gate_b_pass_count": int(process.get("pass_count") or 0),
        "gate_b_fell_below_after_first_pass": (
            int(bool(process.get("fell_below_after_first_pass")))
            if process.get("first_pass_ts_s") is not None else None
        ),
        "gate_b_min_observed": _finite(process.get("min_observed")),
        "gate_b_max_observed": _finite(process.get("max_observed")),
        "gate_b_last_observed": _finite(process.get("last_observed")),
        "gate_b_last_effective_min": _finite(process.get("last_effective_min")),
    }


def append_live_event(record: dict[str, Any], *, state=None, cfg=None) -> str:
    from core.paper_shadow import append_trade

    item = dict(record or {})
    item["book_source"] = BOOK_SOURCE
    item.setdefault("origin", "live_micro")
    return append_trade(item, state=state, cfg=cfg)


def freeze_live_signal_snapshot(
    *,
    state,
    symbol: str,
    engine_state,
    signal_price: float,
    signal_ts_s: float,
    gate_snapshot: dict | None,
    micro_metrics: dict | None = None,
    continuation_snapshot: dict | None = None,
    entry_formation: dict | None = None,
    cfg=None,
) -> dict[str, Any]:
    """冻结发信号前的本地微观证据；不联网、不写库、不参与放行。"""
    from core.paper_shadow_micro import build_paper_micro_snapshot

    started = time.time()
    metrics = micro_metrics if isinstance(micro_metrics, dict) else {}
    frame = metrics.get("_frame") if isinstance(metrics.get("_frame"), dict) else None
    snap = build_paper_micro_snapshot(
        state,
        symbol,
        entry_price=float(signal_price or 0.0),
        mark_price=float(signal_price or 0.0) or None,
        kind="signal",
        cfg=_cfg(cfg),
        ref_snap=gate_snapshot if isinstance(gate_snapshot, dict) else None,
        micro_frame=frame,
    )
    if not isinstance(snap, dict):
        return {}
    snap["snap_kind"] = "signal"
    snap["signal_contract"] = "live_signal_snapshot_v1"
    snap["signal_ts_s"] = float(signal_ts_s)
    snap["signal_capture_started_ts_s"] = started
    snap["signal_price"] = float(signal_price or 0.0)
    anchor = getattr(engine_state, "anchor_price", None)
    try:
        anchor = float(anchor) if anchor is not None else None
    except (TypeError, ValueError):
        anchor = None
    snap["signal_anchor_price"] = anchor
    snap["signal_bounce_from_anchor_ratio"] = (
        float(signal_price) / anchor - 1.0
        if anchor is not None and anchor > 0 and float(signal_price or 0.0) > 0
        else None
    )
    for source_key, target_key in (
        ("source", "signal_micro_source"),
        ("input_valid", "signal_micro_input_valid"),
        ("invalid_reason", "signal_micro_invalid_reason"),
        ("max_gap_ms", "signal_micro_max_gap_ms"),
        ("last_event_age_ms", "signal_micro_last_event_age_ms"),
        ("trade_count_60s", "signal_micro_trade_count_60s"),
        ("frame_end_ts_ms", "signal_micro_frame_end_ts_ms"),
    ):
        snap[target_key] = copy.deepcopy(metrics.get(source_key))
    if isinstance(entry_formation, dict):
        snap.update(copy.deepcopy(entry_formation))
    continuation = (
        continuation_snapshot if isinstance(continuation_snapshot, dict) else {}
    )
    for source_key, target_key in (
        ("gate_enabled", "signal_continuation_gate_enabled"),
        ("decision", "signal_continuation_decision"),
        ("reason", "signal_continuation_reason"),
        ("continuous_fall_mode", "signal_continuous_fall_mode"),
        ("continuous_fall_hit", "signal_continuous_fall_hit"),
        ("continuous_fall_reason", "signal_continuous_fall_reason"),
        ("price_change_5s_ratio", "signal_price_change_5s_ratio"),
        ("price_change_60s_ratio", "signal_price_change_60s_ratio"),
        ("cvd_notional_60s_usdt", "signal_cvd_notional_60s_usdt"),
        ("micro_valid_window_60s", "signal_micro_valid_window_60s"),
        ("anchor_bounce_mode", "signal_anchor_bounce_mode"),
        ("anchor_bounce_hit", "signal_anchor_bounce_hit"),
        ("anchor_bounce_reason", "signal_anchor_bounce_reason"),
        ("anchor_bounce_ratio", "signal_anchor_bounce_ratio"),
        ("anchor_bounce_max", "signal_anchor_bounce_max"),
        ("deep_drop_oi_mode", "signal_deep_drop_oi_mode"),
        ("structural_risk_hit", "signal_structural_risk_hit"),
        ("structural_risk_reason", "signal_structural_risk_reason"),
        ("hit_reasons", "signal_entry_risk_hit_reasons"),
        ("blocking_reasons", "signal_entry_risk_blocking_reasons"),
        ("observed_reasons", "signal_entry_risk_observed_reasons"),
        ("skipped_reasons", "signal_entry_risk_skipped_reasons"),
        ("drop_24h_ratio", "signal_drop_24h_ratio"),
        ("drop_min", "signal_drop_24h_min"),
        ("oi_change_24h_ratio", "signal_oi_change_24h_ratio"),
        ("oi_rise_min", "signal_oi_rise_min"),
        ("oi_complete_24h", "signal_oi_complete_24h"),
        ("crowd_age_s", "signal_crowd_age_s"),
        ("crowd_max_age_s", "signal_crowd_max_age_s"),
        ("crowd_bundle_id", "signal_crowd_bundle_id"),
    ):
        snap[target_key] = copy.deepcopy(continuation.get(source_key))
    _apply_live_gate_snapshot(snap, gate_snapshot)
    snap["signal_capture_completed_ts_s"] = time.time()
    return snap


def enqueue_live_signal_snapshot(
    *,
    state,
    symbol: str,
    candidate_id: str,
    discovery_id: str,
    signal_price: float,
    signal_ts_s: float,
    micro_snapshot: dict,
    impact_score_A: float = 0.0,
    b_final: float = 0.0,
    signal_strength_S: float = 0.0,
    cfg=None,
) -> str:
    """真钱信号已入队后，把冻结照片送入研究写队列；失败永远忽略。"""
    try:
        store = getattr(state, "research_store", None) if state is not None else None
        if store is None or not hasattr(store, "record_paper_micro_event"):
            return ""
        cid = str(candidate_id or "")
        if not cid or not isinstance(micro_snapshot, dict) or not micro_snapshot:
            return ""
        from core.paper_micro_v4 import build_event_row, paper_event_id
        from core.paper_shadow_micro import paper_research_lock

        event_id = paper_event_id(cid, "signal", book_source=BOOK_SOURCE)
        started = micro_snapshot.get("signal_capture_started_ts_s") or time.time()
        completed = micro_snapshot.get("signal_capture_completed_ts_s") or time.time()
        row = build_event_row({
            "event": "signal",
            "event_id": event_id,
            "symbol": symbol,
            "candidate_id": cid,
            "discovery_id": str(discovery_id or ""),
            "book_source": BOOK_SOURCE,
            "origin": "live_micro",
            "trigger_price": float(signal_price or 0.0),
            "impact_score_A": float(impact_score_A or 0.0),
            "b_final": float(b_final or 0.0),
            "signal_strength_S": float(signal_strength_S or 0.0),
            "micro_snapshot": dict(micro_snapshot),
            "event_ts_s": float(signal_ts_s),
            "gate_ts_s": float(signal_ts_s),
            "capture_started_ts_s": float(started),
            "capture_completed_ts_s": float(completed),
            "scheduled_offset_s": 0.0,
            "actual_offset_s": 0.0,
        }, lock=paper_research_lock(state, _cfg(cfg)))
        # buffered store 在这里仅 put_nowait；返回 0 表示异步入队，不是失败。
        store.record_paper_micro_event(row)
        _start_entry_decision_path(
            state,
            candidate_id=cid,
            symbol=symbol,
            reference_price=float(signal_price or 0.0),
            decision_ts_s=float(signal_ts_s),
            decision_kind="signal",
            source_event_id=event_id,
            discovery_id=str(discovery_id or ""),
        )
        return event_id
    except Exception as exc:
        log.debug("[%s] 真钱信号快照入队失败(忽略): %s", symbol, exc)
        return ""


def _cfg(cfg):
    if cfg is not None:
        return cfg
    try:
        from core.config import Config
        return Config()
    except Exception:
        return None


def _live_gate_reason(
    *,
    symbol: str,
    a_score: float,
    b_final: float,
    stage_pre_left: str | None,
    trap_hit: bool,
    amp1: float | None,
    state,
    cfg,
) -> str:
    from core.live_abs_cfg import (
        live_abs_from_config, live_left_ok, live_confirm_b_ok,
        read_pool_crowd_ls_delta,
    )

    live_abs = live_abs_from_config(cfg) if cfg is not None else None
    extra_a = extra_b = 0.0
    if state is not None and cfg is not None:
        try:
            extra_a, extra_b, _ = state.reentry_stack_extra_mins(symbol, cfg)
        except Exception:
            extra_a = extra_b = 0.0
    ok_a, reason_a = live_left_ok(
        a_score=a_score, stage_pre_left=stage_pre_left, amp1=amp1,
        cfg=live_abs, extra_a_min=extra_a,
    )
    if not ok_a:
        return reason_a
    ls_delta, crowd_fetched = read_pool_crowd_ls_delta(state, symbol)
    ok_b, reason_b = live_confirm_b_ok(
        b_final=b_final, trap_hit=trap_hit, amp1=amp1,
        cfg=live_abs, extra_b_min=extra_b,
        account_ls_delta_24h=ls_delta,
        crowd_fetched_ts_s=crowd_fetched,
        now_ts_s=time.time(),
    )
    if not ok_b:
        return reason_b
    return ""


def freeze_live_gate_snapshot(
    *,
    state,
    symbol: str,
    engine_state,
    a_score: float,
    b_final: float,
    amp1: float | None,
    cfg,
    gate_ts_s: float | None = None,
    decision: str = "",
    reject_reason: str = "",
    extra_a_min: float | None = None,
    extra_b_min: float | None = None,
    reentry_tier: int | None = None,
) -> dict[str, Any]:
    """冻结真钱 A∧B 当刻证据；只供研究相机，不参与放行。"""
    from core.live_abs_cfg import (
        live_abs_from_config, live_effective_ab_mins, read_pool_crowd_ls_delta,
    )

    live_abs = live_abs_from_config(cfg)
    base_a, base_b, amp_strict = live_effective_ab_mins(
        amp1=amp1, cfg=live_abs,
    )
    extra_a = float(extra_a_min or 0.0)
    extra_b = float(extra_b_min or 0.0)
    tier = int(reentry_tier or 0)
    if state is not None and extra_a_min is None and extra_b_min is None and reentry_tier is None:
        try:
            extra_a, extra_b, tier = state.reentry_stack_extra_mins(
                symbol, cfg,
            )
        except Exception:
            pass
    out: dict[str, Any] = {
        "gate_contract": "live_abs_gate_snapshot_v1",
        "gate_ts": float(gate_ts_s if gate_ts_s is not None else time.time()),
        "gate_decision": str(decision or ""),
        "gate_reject_reason": str(reject_reason or ""),
        "gate_a_score": float(a_score or 0.0),
        "gate_b_final": float(b_final or 0.0),
        "gate_a_min_base": float(live_abs.a_min),
        "gate_b_min_base": float(live_abs.b_min),
        "gate_a_min_effective": float(max(base_a, float(extra_a or 0.0))),
        "gate_b_min_effective": float(max(base_b, float(extra_b or 0.0))),
        "gate_amp1": float(amp1) if amp1 is not None else None,
        "gate_amp_strict_applied": int(bool(amp_strict)),
        "gate_reentry_extra_a_min": float(extra_a or 0.0),
        "gate_reentry_extra_b_min": float(extra_b or 0.0),
        "gate_reentry_tier": int(tier or 0),
        "live_deep_drop_a_min": float(live_abs.deep_drop_a_min),
        "live_stack_exception_a_min": float(live_abs.stack_exception_a_min),
        "live_amp_strict_min": float(live_abs.amp_strict_min),
        "live_amp_strict_a_min": float(live_abs.amp_strict_a_min),
        "live_amp_strict_b_min": float(live_abs.amp_strict_b_min),
        "gate_stage_pre_left": str(
            getattr(engine_state, "_shadow_stage_pre_left", "") or ""
        ),
        "gate_trap_hit": int(bool(getattr(engine_state, "_shadow_trap_hit", False))),
        "gate_score_gate_enabled": int(bool(live_abs.score_gate_enabled)),
        "gate_reject_adding_longs": int(bool(live_abs.reject_adding_longs)),
        "gate_account_ls_delta_24h": None,
        "gate_crowd_fetched_ts_s": None,
    }
    ls_delta, crowd_fetched = read_pool_crowd_ls_delta(state, symbol)
    out["gate_account_ls_delta_24h"] = ls_delta
    out["gate_crowd_fetched_ts_s"] = crowd_fetched
    out.update(_summarize_live_b_observations(engine_state))
    for attr, key in (
        ("_shadow_b_core", "gate_b_core"),
        ("_shadow_trap_mult", "gate_trap_mult"),
        ("_shadow_impact_A", "gate_impact_A"),
    ):
        value = getattr(engine_state, attr, None)
        try:
            out[key] = float(value) if value is not None else None
        except (TypeError, ValueError):
            out[key] = None
    for attr, key in (
        ("_shadow_A_parts", "gate_a_components"),
        ("_shadow_b_parts", "gate_b_components"),
        ("_shadow_a_avail", "gate_a_availability"),
        ("_shadow_b_avail", "gate_b_availability"),
    ):
        value = getattr(engine_state, attr, None)
        out[key] = copy.deepcopy(value) if isinstance(value, dict) else {}
    for attr, key in (
        ("episode_low", "gate_episode_low"),
        ("episode_low_ts", "gate_episode_low_ts"),
        ("left_time", "gate_left_time"),
        ("anchor_price", "gate_anchor_price"),
        ("peak_price", "gate_episode_peak"),
        ("anchor0", "gate_anchor0"),
    ):
        value = getattr(engine_state, attr, None)
        try:
            out[key] = float(value) if value is not None else None
        except (TypeError, ValueError):
            out[key] = None
    out["gate_episode_frozen"] = int(any(
        out.get(key) not in (None, 0, 0.0)
        for key in ("gate_episode_low", "gate_episode_low_ts", "gate_left_time")
    ))
    return out


# 这些字段回答的是「这单当初凭什么被选中」，属于信号时刻的性质。开仓快照是成交后
# 才拍的，那时 _shadow_clear_episode_cache() 已经把 es 上的影子缓存删了，同一个币
# 还可能已经跑进下一轮 episode——回读只会拿到空值或另一个候选的数。信号照片才是这
# 一笔的权威来源，有就以它为准。
_SIGNAL_ENGINE_FIELDS: tuple[str, ...] = (
    "engine_status",
    "engine_vol_spike", "engine_crash_depth", "engine_bounce_speed",
    "engine_cvd_ratio", "engine_retrace_pct", "engine_reanchor_count",
    "engine_impact_score_A", "engine_b_final", "engine_signal_strength_S",
    "engine_a_components", "engine_a_present", "engine_a_missing_inputs",
    "engine_a_max_score_loss", "engine_a_reachable_max",
    "engine_b_components", "engine_b_core", "engine_shadow_b_final",
    "engine_b_avail", "engine_b_avail_full", "engine_b_present",
    "engine_b_zeroed_in_denom", "engine_b_missing_weight_ratio",
    "engine_b_absorb_mode", "engine_b_flush",
    "engine_b_book_src", "engine_b_oi_src",
    "engine_trap_mult", "engine_trap_hit",
    "reference_price",
)


def _inherit_signal_engine_fields(snap: dict, signal_snap: dict | None) -> dict:
    """把引擎决策字段从信号照片搬进开仓照片。只搬 _SIGNAL_ENGINE_FIELDS，
    行情类字段仍用成交时刻的实测值（那些本来就该是成交时的样子）。"""
    if not isinstance(snap, dict) or not isinstance(signal_snap, dict) or not signal_snap:
        return snap
    inherited: list[str] = []
    for key in _SIGNAL_ENGINE_FIELDS:
        if key not in signal_snap:
            continue
        value = signal_snap[key]
        if value in (None, "", [], {}):
            continue
        snap[key] = copy.deepcopy(value) if isinstance(value, (dict, list)) else value
        inherited.append(key)
        try:
            snap.get("missing", []).remove(key)
        except (AttributeError, ValueError):
            pass
    snap["engine_fields_from_signal"] = sorted(inherited)
    return snap


def _exit_num(value: Any) -> Optional[float]:
    try:
        return None if value is None else float(value)
    except (TypeError, ValueError):
        return None


def _exit_decision_context(pos, *, entry_price: float, exit_price: float) -> dict:
    """开枪那一刻的风控现场。

    出场是路径决策，只记「哪条规则开的枪」没法复盘：同一个 micro_peak_tp
    在峰值 +1.6% 和 +7.4% 上的含义完全不同。峰值时间不在这里存——补了持仓
    全程的 1 秒路径之后可以从路径反推，不必动持仓持久化。
    """
    if pos is None:
        return {}
    out: dict = {}
    for key in (
        "peak_price", "trailing_stop_price", "trailing_atr_pct",
        "last_native_sl", "effective_leverage", "amount", "total_cost_usdt",
        "position_mult",
    ):
        out[f"exit_{key}"] = _exit_num(getattr(pos, key, None))
    for key in ("trailing_active", "partial_close_done", "user_managed"):
        value = getattr(pos, key, None)
        out[f"exit_{key}"] = None if value is None else int(bool(value))
    for key in ("risk_template", "position_origin", "entry_type", "discovery_source"):
        out[f"exit_{key}"] = str(getattr(pos, key, "") or "")

    entry = _exit_num(entry_price) or 0.0
    peak = out.get("exit_peak_price") or 0.0
    stop = out.get("exit_trailing_stop_price") or 0.0
    exit_px = _exit_num(exit_price) or 0.0
    # 出场归因的核心自变量：峰值赚了多少、最后落袋多少、中间漏了多少。
    if entry > 0:
        out["exit_peak_pnl_ratio"] = (peak - entry) / entry if peak > 0 else None
        out["exit_realized_pnl_ratio"] = (
            (exit_px - entry) / entry if exit_px > 0 else None
        )
        out["exit_trailing_stop_pnl_ratio"] = (
            (stop - entry) / entry if stop > 0 else None
        )
    peak_ratio = out.get("exit_peak_pnl_ratio")
    realized = out.get("exit_realized_pnl_ratio")
    out["exit_giveback_ratio"] = (
        peak_ratio - realized
        if peak_ratio is not None and realized is not None else None
    )
    # 出场价相对当时止损位的位置：判断是被止损扫掉还是主动平的。
    out["exit_px_vs_stop_ratio"] = (
        (exit_px - stop) / stop if stop > 0 and exit_px > 0 else None
    )
    opened = _exit_num(getattr(pos, "opened_at", None)) or 0.0
    out["exit_holding_s"] = max(0.0, time.time() - opened) if opened > 0 else None
    return out


def _apply_live_gate_snapshot(snap: dict, gate: dict | None) -> dict:
    if not isinstance(snap, dict):
        return snap
    # 共用 collector 会带纸仓门槛；真钱相册必须显式作废，避免分析时串尺子。
    snap["paper_thresholds_applicable"] = 0
    snap["paper_a_min"] = None
    snap["paper_b_min"] = None
    if (
        not isinstance(gate, dict)
        or not gate.get("gate_contract")
        or gate.get("gate_ts") in (None, "")
    ):
        snap["gate_frozen"] = 0
        snap["live_thresholds_frozen"] = 0
        return snap
    gate_values = {
        key: value for key, value in gate.items()
        if str(key).startswith(("gate_", "live_"))
    }
    drifted: list[str] = []
    for gate_key, current_key in (
        ("gate_a_score", "engine_impact_score_A"),
        ("gate_b_final", "engine_b_final"),
        ("gate_episode_low", "episode_low"),
        ("gate_left_time", "left_time_unix_s"),
    ):
        left, right = gate_values.get(gate_key), snap.get(current_key)
        if left is None or right is None:
            continue
        try:
            if abs(float(left) - float(right)) > max(1e-12, abs(float(left)) * 1e-9):
                drifted.append(current_key)
        except (TypeError, ValueError):
            if left != right:
                drifted.append(current_key)
    snap.update(copy.deepcopy(gate_values))
    snap["gate_frozen"] = 1
    snap["live_thresholds_frozen"] = 1
    snap["gate_drifted_fields"] = sorted(set(drifted))
    snap["gate_drifted"] = int(bool(drifted))
    try:
        from core.paper_shadow_micro import restore_episode_from_gate
        restore_episode_from_gate(snap)
    except Exception:
        pass
    return snap


def _annotate_live_fill_context(
    snap: dict,
    *,
    signal=None,
    signal_snap: dict | None = None,
    entry_price: float,
    fill_ts_s: float | None,
    execution_observed_ts_s: float,
) -> dict:
    """把信号价、冻结锚点和真实成交价放到同一把尺子上。"""
    if not isinstance(snap, dict):
        return snap
    source = signal_snap if isinstance(signal_snap, dict) else {}
    signal_price = _finite(source.get("signal_price"))
    if signal_price is None and signal is not None:
        signal_price = _finite(getattr(signal, "trigger_price", None))
    anchor = _finite(source.get("signal_anchor_price"))
    if anchor is None and signal is not None:
        anchor = _finite(getattr(signal, "anchor_price", None))
    bounce_max = _finite(source.get("signal_anchor_bounce_max"))
    fill_price = _finite(entry_price)
    bounce = (
        fill_price / anchor - 1.0
        if fill_price is not None and anchor is not None and anchor > 0 else None
    )
    exchange_fill_ts = _finite(fill_ts_s)
    snap.update({
        "entry_evidence_contract": "live_entry_evidence_v2",
        "fill_signal_price": signal_price,
        "fill_signal_anchor_price": anchor,
        "fill_entry_price": fill_price,
        "fill_vs_signal_ratio": (
            fill_price / signal_price - 1.0
            if fill_price is not None and signal_price is not None and signal_price > 0
            else None
        ),
        "fill_bounce_from_signal_anchor_ratio": bounce,
        "fill_anchor_bounce_max": bounce_max,
        "fill_exceeded_anchor_bounce_max": (
            int(bounce > bounce_max)
            if bounce is not None and bounce_max is not None else None
        ),
        "fill_exchange_ts_s": exchange_fill_ts,
        "fill_execution_observed_ts_s": _finite(execution_observed_ts_s),
        "fill_time_status": (
            "exchange_ts_known" if exchange_fill_ts is not None
            else "exchange_ts_missing"
        ),
    })
    return snap


def maybe_record_live_reject(
    state,
    *,
    symbol: str,
    candidate_id: str,
    price: float,
    a_score: float,
    b_final: float,
    s_score: float = 0.0,
    stage_pre_left: str | None = None,
    trap_hit: bool = False,
    amp1: float | None = None,
    discovery_id: str = "",
    engine_state=None,
    cfg=None,
) -> bool:
    """与纸仓入队同一拍：真钱 A∧B 不过则拍拒点。失败忽略。"""
    try:
        cid = str(candidate_id or "")
        if not cid or state is None:
            return False
        opened = getattr(state, "live_micro_opened_ids", None)
        if isinstance(opened, set) and cid in opened:
            return False
        rejected = getattr(state, "live_micro_rejected_ids", None)
        if not isinstance(rejected, set):
            rejected = set()
            state.live_micro_rejected_ids = rejected
        if cid in rejected:
            return False
        cfg = _cfg(cfg)
        reason = _live_gate_reason(
            symbol=symbol, a_score=a_score, b_final=b_final,
            stage_pre_left=stage_pre_left, trap_hit=trap_hit, amp1=amp1,
            state=state, cfg=cfg,
        )
        if not reason or reason not in LIVE_GATE_REJECT_REASONS:
            return False
        started = time.time()
        snap: dict = {}
        try:
            from core.paper_shadow_micro import build_paper_micro_snapshot
            snap = build_paper_micro_snapshot(
                state, symbol, entry_price=float(price or 0.0),
                kind="reject", mark_price=float(price or 0.0) or None, cfg=cfg,
            )
        except Exception as exc:
            log.debug("[%s] 真钱拒点快照失败(忽略): %s", symbol, exc)
            snap = {"snap_kind": "reject", "error": str(exc)}
        if isinstance(snap, dict):
            trades = (getattr(state, "trade_deques", None) or {}).get(symbol) or ()
            decision_ts = _finite(trades[-1].get("timestamp")) if trades else None
            snap.update(summarize_entry_formation(
                trades,
                low_ts_s=getattr(engine_state, "episode_low_ts", None),
                decision_ts_s=decision_ts,
                low_price=getattr(engine_state, "episode_low", None),
                decision_price=price,
            ))
            gate = freeze_live_gate_snapshot(
                state=state, symbol=symbol, engine_state=engine_state,
                a_score=a_score, b_final=b_final, amp1=amp1, cfg=cfg,
                gate_ts_s=started, decision="rejected", reject_reason=reason,
            )
            _apply_live_gate_snapshot(snap, gate)
            snap["reject_reason"] = reason
            snap["snap_kind"] = "reject"
            discovery_id = str(
                discovery_id or snap.get("pool_discovery_id") or ""
            )
        written = append_live_event({
            "event": "reject",
            "symbol": symbol,
            "candidate_id": cid,
            "reason": reason,
            "trigger_price": float(price or 0.0),
            "impact_score_A": float(a_score or 0.0),
            "b_final": float(b_final or 0.0),
            "signal_strength_S": float(s_score or 0.0),
            "discovery_id": str(discovery_id or ""),
            "micro_snapshot": snap,
            "event_ts_s": started,
            "capture_started_ts_s": started,
            "capture_completed_ts_s": time.time(),
            "scheduled_offset_s": 0.0,
            "actual_offset_s": 0.0,
        }, state=state, cfg=cfg)
        if not written:
            return False
        _start_entry_decision_path(
            state,
            candidate_id=cid,
            symbol=symbol,
            reference_price=float(price or 0.0),
            decision_ts_s=started,
            decision_kind="reject",
            source_event_id=written,
            discovery_id=str(discovery_id or ""),
        )
        rejected.add(cid)
        return True
    except Exception as exc:
        log.debug("真钱拒点记账失败(忽略): %s", exc)
        return False


def on_live_open(
    state,
    *,
    symbol: str,
    candidate_id: str,
    entry_price: float,
    signal=None,
    fill_source: str = "",
    cfg=None,
    atr_pct: float | None = None,
    discovery_id: str = "",
    impact_score_A: float = 0.0,
    b_final: float = 0.0,
    signal_strength_S: float = 0.0,
    fill_ts_s: float | None = None,
    execution_observed_ts_s: float | None = None,
    position_opened_ts_s: float | None = None,
) -> str:
    """真钱成交后拍开仓 + 建路径。失败返回空串，不影响仓位。"""
    try:
        cid = str(candidate_id or "")
        if not cid or state is None or float(entry_price or 0.0) <= 0:
            return ""
        opened = getattr(state, "live_micro_opened_ids", None)
        if not isinstance(opened, set):
            opened = set()
            state.live_micro_opened_ids = opened
        if cid in opened:
            return ""
        cfg = _cfg(cfg)
        if signal is not None:
            discovery_id = str(getattr(signal, "discovery_id", "") or discovery_id)
            impact_score_A = float(getattr(signal, "impact_score_A", 0.0) or impact_score_A)
            b_final = float(getattr(signal, "b_final", 0.0) or b_final)
            signal_strength_S = float(
                getattr(signal, "signal_strength_S", 0.0) or signal_strength_S
            )
        gate = getattr(signal, "gate_snapshot", None) if signal is not None else None
        from core.paper_micro_v4 import open_event_id, paper_event_id
        from core.paper_shadow_micro import build_paper_micro_snapshot
        from core.paper_shadow_path import new_path_track

        event_id = open_event_id(cid, book_source=BOOK_SOURCE)
        signal_snap = (
            getattr(signal, "signal_micro_snapshot", None)
            if signal is not None else None
        )
        source_event_id = (
            paper_event_id(cid, "signal", book_source=BOOK_SOURCE)
            if isinstance(signal_snap, dict) and signal_snap else ""
        )
        started = time.time()
        snap = build_paper_micro_snapshot(
            state, symbol, entry_price=float(entry_price), kind="open",
            mark_price=float(entry_price), cfg=cfg, atr_pct=atr_pct,
        )
        if isinstance(snap, dict):
            snap["snap_kind"] = "open"
            # 必须排在 gate 对账之前：漂移检查拿 gate 时刻的冻结值去比 snap 里的
            # 现值，回读来的现值属于已重置的 episode，比出来的「漂移」是假的。
            _inherit_signal_engine_fields(snap, signal_snap)
            _apply_live_gate_snapshot(snap, gate)
        observed_ts = float(execution_observed_ts_s or started)
        opened_ts = float(position_opened_ts_s or observed_ts)
        _annotate_live_fill_context(
            snap,
            signal=signal,
            signal_snap=signal_snap,
            entry_price=float(entry_price),
            fill_ts_s=fill_ts_s,
            execution_observed_ts_s=observed_ts,
        )
        written = append_live_event({
            "event": "open",
            "symbol": symbol,
            "candidate_id": cid,
            "discovery_id": discovery_id,
            "entry_price": float(entry_price),
            "impact_score_A": impact_score_A,
            "b_final": b_final,
            "signal_strength_S": signal_strength_S,
            "micro_snapshot": snap,
            "event_id": event_id,
            "source_event_id": source_event_id,
            "event_ts_s": started,
            "gate_ts_s": (gate or {}).get("gate_ts") if isinstance(gate, dict) else None,
            # 交易所未返回成交时间时必须留空，不能拿相机启动时间冒充。
            "fill_ts_s": fill_ts_s,
            "execution_observed_ts_s": observed_ts,
            "position_opened_ts_s": opened_ts,
            "fill_source": str(fill_source or "exchange"),
            "fill_model": "live_fill",
            "fill_fallback_used": 0,
            "scheduled_offset_s": 0.0,
            "actual_offset_s": 0.0,
        }, state=state, cfg=cfg)
        if not written:
            return ""
        opened.add(cid)
        paths = getattr(state, "live_micro_paths", None)
        if not isinstance(paths, dict):
            paths = {}
            state.live_micro_paths = paths
        track = new_path_track(
            symbol=symbol, candidate_id=cid,
            entry_price=float(entry_price), opened_at=opened_ts,
            track_until_exit=True,
        )
        track.update({
            "discovery_id": discovery_id,
            "atr_pct": float(atr_pct or 0.0),
            "micro_open_event_id": written,
            "micro_followups_done": [],
            "micro_snapshot": dict(snap) if isinstance(snap, dict) else {},
            "impact_score_A": impact_score_A,
            "b_final": b_final,
            "signal_strength_S": signal_strength_S,
            "execution_observed_ts_s": observed_ts,
        })
        paths[cid] = track
        _persist_live_paths(state)
        return written
    except Exception as exc:
        log.debug("[%s] 真钱开仓微观失败(忽略): %s", symbol, exc)
        return ""


def on_live_exit(
    state,
    *,
    symbol: str,
    candidate_id: str,
    entry_price: float,
    exit_price: float,
    reason: str,
    pnl_usdt: Optional[float] = None,
    pnl_pct: Optional[float] = None,
    fees_usdt: Optional[float] = None,
    cfg=None,
    discovery_id: str = "",
    impact_score_A: float = 0.0,
    b_final: float = 0.0,
    signal_strength_S: float = 0.0,
    fill_ts_s: float | None = None,
    execution_observed_ts_s: float | None = None,
    position_opened_ts_s: float | None = None,
    position=None,
    closed_amount: float | None = None,
    remaining_amount: float | None = None,
    is_final: bool = True,
    accounting_source: str = "estimated_or_unknown",
    leg_id: str = "",
) -> str:
    try:
        cid = str(candidate_id or "")
        if not cid or state is None:
            return ""
        cfg = _cfg(cfg)
        paths = getattr(state, "live_micro_paths", None)
        if not isinstance(paths, dict):
            paths = {}
            state.live_micro_paths = paths
        track = paths.get(cid) if isinstance(paths, dict) else None
        from core.paper_micro_v4 import open_event_id
        from core.paper_shadow_path import (
            new_path_track, path_track_to_snapshot, update_path_track,
        )

        open_id = ""
        if isinstance(track, dict):
            open_id = str(track.get("micro_open_event_id") or "")
            discovery_id = discovery_id or str(track.get("discovery_id") or "")
            impact_score_A = impact_score_A or float(track.get("impact_score_A") or 0.0)
            b_final = b_final or float(track.get("b_final") or 0.0)
            signal_strength_S = signal_strength_S or float(
                track.get("signal_strength_S") or 0.0
            )
        if not open_id:
            # event_id 是候选+book_source 的稳定函数；即使路径内存丢失，也能关联
            # 已存在的 open，而不是把 exit 留成孤儿。
            open_id = open_event_id(cid, book_source=BOOK_SOURCE)
        opened_ts = float(
            (track or {}).get("opened_at")
            or position_opened_ts_s
            or 0.0
        )
        if not isinstance(track, dict):
            track = new_path_track(
                symbol=symbol,
                candidate_id=cid,
                entry_price=float(entry_price or 0.0),
                opened_at=opened_ts or time.time(),
                track_until_exit=True,
            )
            track["path_reconstructed_at_exit"] = 1
            paths[cid] = track
        # 在副本上拍照：相机异常不能污染在途账或让下一次重复累计。
        track = copy.deepcopy(track)
        exit_observed = float(execution_observed_ts_s or time.time())
        if float(exit_price or 0.0) > 0:
            update_path_track(track, mark=float(exit_price), now=exit_observed)
            _advance_live_shadow_exit(
                state, track, mark=float(exit_price), now=exit_observed,
            )
        final_leg = bool(is_final)
        legs = track.get("live_exit_legs")
        if not isinstance(legs, list):
            legs = []
            track["live_exit_legs"] = legs
        if leg_id and any(item.get("leg_id") == leg_id for item in legs):
            return "already_recorded"
        leg_index = len(legs) + 1
        leg_closed = _finite(closed_amount)
        leg_remaining = _finite(remaining_amount)
        leg_pnl = _finite(pnl_usdt)
        leg_fees = _finite(fees_usdt)
        cumulative_pnl = sum(float(item.get("pnl_usdt") or 0.0) for item in legs)
        cumulative_fees = sum(float(item.get("fees_usdt") or 0.0) for item in legs)
        cumulative_closed = sum(float(item.get("closed_amount") or 0.0) for item in legs)
        if leg_pnl is not None:
            cumulative_pnl += leg_pnl
        if leg_fees is not None:
            cumulative_fees += leg_fees
        if leg_closed is not None:
            cumulative_closed += leg_closed
        prior_leg_missing = bool(
            final_leg
            and getattr(position, "partial_close_done", False)
            and not legs
        )
        current_leg_complete = all(
            value is not None
            for value in (leg_closed, leg_remaining, leg_pnl, leg_fees)
        )
        prior_legs_complete = all(
            all(item.get(key) is not None for key in (
                "closed_amount", "remaining_amount", "pnl_usdt", "fees_usdt",
            ))
            for item in legs
        )
        # 每次剩余量必须能与下一腿衔接；手动加仓/缺腿时不能只凭字段齐全打标签。
        quantities = legs + [{"closed_amount": leg_closed, "remaining_amount": leg_remaining}]
        quantity_chain_valid = all(
            _finite(a.get("remaining_amount")) is not None
            and _finite(b.get("closed_amount")) is not None
            and _finite(b.get("remaining_amount")) is not None
            and math.isclose(float(a["remaining_amount"]),
                             float(b["closed_amount"]) + float(b["remaining_amount"]),
                             rel_tol=1e-8, abs_tol=1e-10)
            for a, b in zip(quantities, quantities[1:])
        )
        cumulative_complete = int(
            final_leg
            and not bool(track.get("path_reconstructed_at_exit"))
            and not prior_leg_missing
            and prior_legs_complete
            and current_leg_complete
            and leg_remaining == 0
            and leg_closed > 0
            and quantity_chain_valid
        )
        leg = {
            "index": leg_index,
            "observed_ts_s": exit_observed,
            "exit_price": _finite(exit_price),
            "closed_amount": leg_closed,
            "remaining_amount": leg_remaining,
            "pnl_usdt": leg_pnl,
            "fees_usdt": leg_fees,
            "reason": str(reason or ""),
            "is_final": int(final_leg),
            "accounting_source": str(accounting_source),
            "leg_id": str(leg_id),
        }
        legs.append(leg)
        if not final_leg:
            # 部分平仓只进在途路径账，最终退出时合并进第五张照片；不额外拍第六张。
            paths[cid] = track
            if _persist_live_paths(state) is False:
                return ""
            return f"partial_leg_{leg_index}"
        previous_done = track.get("done")
        previous_closed_at = track.get("closed_at")
        previous_exit_reason = track.get("exit_reason")
        if final_leg:
            track["done"] = True
            track["closed_at"] = exit_observed
            track["exit_reason"] = str(reason or "")
        holding_path = path_track_to_snapshot(track)
        if not signal_strength_S:
            signal_strength_S = float(impact_score_A or 0.0) * float(b_final or 0.0)
        from core.paper_micro_v4 import flatten_snapshot
        from core.paper_shadow_micro import build_paper_micro_snapshot

        ref = flatten_snapshot(
            (track or {}).get("micro_snapshot") if isinstance(track, dict) else {}
        )
        started = time.time()
        snap = build_paper_micro_snapshot(
            state, symbol, entry_price=float(entry_price or 0.0),
            kind="exit", mark_price=float(exit_price or 0.0) or None,
            cfg=cfg, ref_snap=ref,
        )
        _apply_live_gate_snapshot(snap, ref)
        if isinstance(snap, dict):
            snap["exit_reason"] = str(reason or "")
            snap.update(_exit_decision_context(
                position,
                entry_price=float(entry_price or 0.0),
                exit_price=float(exit_price or 0.0),
            ))
            snap["atr_pct"] = snap.get("atr_pct") or ref.get("atr_pct")
            snap.update({
                "exit_leg_index": leg_index,
                "exit_is_final": int(final_leg),
                "exit_leg_closed_amount": leg_closed,
                "exit_remaining_amount": leg_remaining,
                "exit_leg_pnl_usdt": leg_pnl,
                "exit_leg_fees_usdt": leg_fees,
                "exit_cumulative_closed_amount": cumulative_closed,
                "exit_cumulative_pnl_usdt": cumulative_pnl,
                "exit_cumulative_fees_usdt": cumulative_fees,
                "exit_cumulative_complete": cumulative_complete,
            })
        accounting_status = (
            "exchange_verified" if all(
                item.get("accounting_source") == "exchange_verified" for item in legs
            ) else "estimated_or_unknown"
        )
        # 标准列是整笔结果；最后一腿和缺失时的已知小计仅留在明细，不冒充标签。
        total_pnl = cumulative_pnl if cumulative_complete else None
        total_fees = cumulative_fees if cumulative_complete else None
        notional = float(entry_price or 0) * cumulative_closed
        net_return = total_pnl / notional if total_pnl is not None and notional > 0 else None
        gross_return = (
            (total_pnl + total_fees) / notional
            if total_pnl is not None and total_fees is not None and notional > 0 else None
        )
        snap.update({"exit_legs": copy.deepcopy(legs),
                     "exit_accounting_status": accounting_status,
                     "exit_label_contract": "whole_trade_net_v2"})
        written = append_live_event({
            "event": "exit",
            "symbol": symbol,
            "candidate_id": cid,
            "discovery_id": discovery_id,
            "entry_price": float(entry_price or 0.0),
            "exit_price": float(exit_price or 0.0),
            "reason": str(reason or ""),
            "pnl_usdt": total_pnl,
            "pnl_return_ratio": gross_return,
            "gross_pnl_return_ratio": gross_return,
            "net_pnl_return_ratio": net_return,
            "net_pnl_usdt": total_pnl,
            "fees_usdt": total_fees,
            "exit_legs": copy.deepcopy(legs),
            "exit_accounting_status": accounting_status,
            "exit_label_contract": "whole_trade_net_v2",
            "closed_amount": leg_closed,
            "remaining_amount": leg_remaining,
            "exit_leg_index": leg_index,
            "exit_is_final": int(final_leg),
            "exit_cumulative_closed_amount": cumulative_closed,
            "exit_cumulative_pnl_usdt": cumulative_pnl,
            "exit_cumulative_fees_usdt": cumulative_fees,
            "exit_cumulative_complete": cumulative_complete,
            "impact_score_A": impact_score_A,
            "b_final": b_final,
            "signal_strength_S": signal_strength_S,
            "open_event_id": open_id,
            "holding_path": holding_path,
            "micro_exit_snapshot": snap,
            "event_ts_s": started,
            "capture_started_ts_s": started,
            "capture_completed_ts_s": time.time(),
            "fill_ts_s": fill_ts_s,
            "execution_observed_ts_s": exit_observed,
            "fill_source": str(accounting_source),
            "fill_model": "live_fill",
            "fill_fallback_used": int(accounting_source != "exchange_verified"),
            "scheduled_offset_s": 0.0,
            "actual_offset_s": max(0.0, exit_observed - opened_ts) if opened_ts else 0.0,
            "variant": "",
        }, state=state, cfg=cfg)
        if not written:
            if legs and legs[-1] is leg:
                legs.pop()
            if final_leg:
                track["done"] = previous_done
                track["closed_at"] = previous_closed_at
                track["exit_reason"] = previous_exit_reason
            return ""
        if written and isinstance(paths, dict):
            if final_leg:
                paths.pop(cid, None)
            _persist_live_paths(state)
        return written
    except Exception as exc:
        log.debug("[%s] 真钱出场微观失败(忽略): %s", symbol, exc)
        return ""


def _local_mark(state, symbol: str) -> float:
    from core.paper_shadow import _local_mark_for_path
    return float(_local_mark_for_path(state, symbol) or 0.0)


def _start_entry_decision_path(
    state,
    *,
    candidate_id: str,
    symbol: str,
    reference_price: float,
    decision_ts_s: float,
    decision_kind: str,
    source_event_id: str,
    discovery_id: str = "",
) -> None:
    """为 signal/reject 建独立价格轨迹；只做研究，不接交易判断。"""
    if state is None or not candidate_id or reference_price <= 0 or decision_ts_s <= 0:
        return
    from core.paper_shadow_path import new_path_track

    paths = getattr(state, "live_entry_decision_paths", None)
    if not isinstance(paths, dict):
        paths = {}
        state.live_entry_decision_paths = paths
    kind = "signal" if str(decision_kind) == "signal" else "reject"
    path_key = f"{candidate_id}|{kind}"
    if path_key in paths:
        return
    track = new_path_track(
        symbol=symbol,
        candidate_id=path_key,
        entry_price=float(reference_price),
        opened_at=float(decision_ts_s),
        track_until_exit=False,
    )
    track.update({
        "research_candidate_id": str(candidate_id),
        "path_origin_kind": kind,
        "source_event_id": str(source_event_id or ""),
        "discovery_id": str(discovery_id or ""),
    })
    paths[path_key] = track
    _persist_entry_decision_paths(state)


def _expire_entry_decision_path(track: dict, *, now: float) -> None:
    """窗口已过只封存真实样本，不能用恢复时的价格扩写历史。"""
    from core.paper_shadow_path import PATH_HORIZONS, PATH_MAX_HORIZON_S, horizon_lateness_tol

    if track.get("done") or track.get("track_until_exit"):
        return
    opened = _finite(track.get("opened_at"))
    if opened is None or now <= opened + PATH_MAX_HORIZON_S + horizon_lateness_tol(PATH_MAX_HORIZON_S):
        return
    returns = track.get("returns") or {}
    late = track.setdefault("late", [])
    for _, name in PATH_HORIZONS:
        if name not in returns and name not in late:
            late.append(name)
    track["done"] = True
    track["horizons_complete"] = True
    track["expired_without_resampling"] = True


def build_entry_decision_path_row(track: dict, *, store, now: float) -> dict:
    """从已提交的原始事件取锁；缺源或身份不一致时拒绝补交。"""
    from core.paper_micro_v4 import build_event_row
    from core.paper_shadow_path import path_track_to_snapshot

    if not track.get("done") or track.get("track_until_exit"):
        raise ValueError("entry_path_not_complete")
    source_id = str(track.get("source_event_id") or "")
    if not source_id:
        raise ValueError("entry_path_source_missing")
    sources = store.query_paper_micro_events(
        event_id=source_id, current_epoch=False, book_source="live", limit=1,
    )
    if len(sources) != 1:
        raise ValueError("entry_path_source_missing")
    source = sources[0]
    kind = str(track.get("path_origin_kind") or "")
    cid = str(track.get("research_candidate_id") or "")
    if (kind not in {"signal", "reject"} or not cid
            or source.get("event_id") != source_id
            or source.get("book_source") != "live"
            or source.get("event_kind") != kind
            or source.get("candidate_id") != cid
            or source.get("symbol") != track.get("symbol")
            or track.get("candidate_id") != f"{cid}|{kind}"):
        raise ValueError("entry_path_source_identity_mismatch")
    original_time = _finite(source.get("event_ts_s"))
    opened = _finite(track.get("opened_at"))
    price = _finite(source.get("reference_price"))
    entry = _finite(track.get("entry_price"))
    if (not original_time or opened is None or abs(original_time - opened) > .001
            or not price or price <= 0 or entry is None
            or abs(price - entry) > max(abs(price) * 1e-8, 1e-12)):
        raise ValueError("entry_path_source_reference_mismatch")
    lock = {key: source.get(key) for key in (
        "strategy", "config_hash_schema", "config_hash", "code_version", "collection_started_ts_s",
    )}
    epoch = _finite(lock["collection_started_ts_s"])
    if (lock["strategy"] not in {"r45", "radar"}
            or lock["config_hash_schema"] != "trading_cfg_v1"
            or not lock["config_hash"] or not lock["code_version"]
            or epoch is None or epoch <= 0):
        raise ValueError("entry_path_source_lock_incomplete")
    observed = _finite(track.get("last_sample_ts_s"))
    if observed is None:
        if int(track.get("sample_count") or 0) > 0:
            raise ValueError("entry_path_observation_time_missing")
        observed = original_time
    if observed < original_time or observed > now:
        raise ValueError("entry_path_observation_time_invalid")
    snap = path_track_to_snapshot(track)
    snap.update({
        "entry_path_contract": "live_decision_path_v1",
        "path_origin_kind": kind,
        "path_reference_event_id": source_id,
        "path_reference_event_ts_s": original_time,
        "path_observed_until_ts_s": observed,
        "path_submitted_ts_s": now,
        "path_expired_without_resampling": int(bool(track.get("expired_without_resampling"))),
    })
    if track.get("expired_without_resampling"):
        snap["path_quality_status"] = "partial" if track.get("sample_count") else "missing"
    return build_event_row({
        "event": "path_complete", "book_source": "live", "origin": "live_micro",
        "symbol": source["symbol"], "candidate_id": cid,
        "discovery_id": source.get("discovery_id") or "",
        "entry_price": entry, "source_event_id": source_id, "micro_snapshot": snap,
        "event_ts_s": observed, "capture_started_ts_s": observed,
        "capture_completed_ts_s": observed, "scheduled_offset_s": 3600.0,
        "actual_offset_s": observed - original_time, "variant": f"entry_decision_{kind}",
    }, lock=lock)


def record_entry_decision_path(track: dict, *, store, now: float) -> str:
    """正常研究写入 API；只有确认提交或同源幂等命中才可删缓存。"""
    row = build_entry_decision_path_row(track, store=store, now=now)
    written = store.record_paper_micro_event_confirmed(row)
    if int(written or 0) != 1:
        existing = store.query_paper_micro_events(
            event_id=row["event_id"], current_epoch=False, book_source="live", limit=1,
        )
        keys = ("source_event_id", "candidate_id", "event_kind", "event_ts_s", "strategy",
                "config_hash_schema", "config_hash", "code_version", "collection_started_ts_s")
        if not existing or any(existing[0].get(k) != row.get(k) for k in keys):
            raise RuntimeError("entry_path_not_committed_or_identity_conflict")
    return str(row["event_id"])


def _poll_entry_decision_paths(state, *, now: float, cfg=None) -> list[str]:
    from core.paper_shadow_path import update_path_track

    paths = getattr(state, "live_entry_decision_paths", None)
    if not isinstance(paths, dict) or not paths:
        return []
    finished: list[str] = []
    changed = False
    for path_key, track in list(paths.items()):
        if now < float(track.get("submit_retry_at_ts_s") or 0):
            continue
        try:
            _expire_entry_decision_path(track, now=now)
            if not track.get("done"):
                mark = _local_mark(state, str(track.get("symbol") or ""))
                if mark <= 0:
                    continue
                update_path_track(track, mark=mark, now=now)
            if not track.get("done"):
                continue
            # A previous attempt may have completed in memory but failed to persist.
            if not _entry_path_checkpoint_ready(state, path_key):
                continue  # Keep completed state until its background checkpoint is durable.
            record_entry_decision_path(track, store=getattr(state, "research_store", None), now=now)
            paths.pop(path_key, None)
            getattr(state, "_entry_checkpoint_tokens", {}).pop(path_key, None)
            finished.append(path_key)
            changed = True
        except Exception as exc:
            attempts = int(track.get("submit_attempts") or 0) + 1
            track["submit_attempts"] = attempts
            track["submit_retry_at_ts_s"] = now + min(300.0, 5.0 * 2 ** min(attempts - 1, 6))
            track["submit_last_error"] = str(exc)
            changed = True
            log.warning("[%s] 入场路径补交失败，保留缓存退避重试: %s", track.get("symbol"), exc)
    if changed:
        _persist_entry_decision_paths(state)
    return finished


def _capture_live_followups(state, track: dict, *, mark: float, now: float, cfg=None) -> None:
    from core.paper_micro_v4 import flatten_snapshot
    from core.paper_shadow_micro import build_paper_micro_snapshot, due_micro_followup_offsets

    done = {
        str(int(value)): True
        for value in (track.get("micro_followups_done") or [])
        if str(value).strip()
    }
    due = due_micro_followup_offsets(
        float(track.get("opened_at") or 0.0), now, done,
    )
    cid = str(track.get("candidate_id") or "")
    ref = flatten_snapshot(track.get("micro_snapshot") if isinstance(track.get("micro_snapshot"), dict) else {})
    for offset in due:
        started = time.time()
        try:
            snap = build_paper_micro_snapshot(
                state,
                str(track.get("symbol") or ""),
                entry_price=float(track.get("entry_price") or 0.0),
                kind=f"followup_{int(offset)}s",
                offset_s=float(offset),
                atr_pct=float(track.get("atr_pct") or 0.0) or None,
                mark_price=float(mark or 0.0) or None,
                cfg=cfg,
                ref_snap=ref,
            )
            _apply_live_gate_snapshot(snap, ref)
            event_id = append_live_event({
                "event": "micro_followup",
                "symbol": track.get("symbol"),
                "candidate_id": cid,
                "discovery_id": track.get("discovery_id"),
                "entry_price": track.get("entry_price"),
                "offset_s": int(offset),
                "mark_price": snap.get("mark_price"),
                "micro_snapshot": snap,
                "open_event_id": track.get("micro_open_event_id"),
                "event_ts_s": started,
                "capture_started_ts_s": started,
                "capture_completed_ts_s": time.time(),
                "scheduled_offset_s": float(offset),
                "actual_offset_s": max(
                    0.0, started - float(track.get("opened_at") or started),
                ),
            }, state=state, cfg=cfg)
            if event_id:
                done[str(int(offset))] = True
        except Exception as exc:
            log.debug("[%s] 真钱跟拍失败(忽略) T+%ss: %s", track.get("symbol"), offset, exc)
    track["micro_followups_done"] = sorted(int(key) for key in done)


def _advance_live_shadow_exit(state, track: dict, *, mark: float, now: float) -> None:
    """把真钱持仓价格喂给 P1 影子档；5s/15s 节流，绝不参与风控。"""
    store = getattr(state, "research_store", None)
    if store is None or not hasattr(store, "advance_position_shadow_exit"):
        return
    opened = float(track.get("opened_at") or 0.0)
    age = max(0.0, float(now) - opened) if opened else 0.0
    interval = 5.0 if age <= 3600.0 else 15.0
    last = float(track.get("last_shadow_exit_advance_ts_s") or 0.0)
    if last and float(now) - last < interval:
        return
    try:
        store.advance_position_shadow_exit(
            candidate_id=str(track.get("candidate_id") or ""),
            entry_price=float(track.get("entry_price") or 0.0),
            mark_price=float(mark or 0.0),
            opened_at_s=opened,
            event_ts_s=float(now),
        )
        track["last_shadow_exit_advance_ts_s"] = float(now)
    except Exception:
        pass


def poll_live_paths(state, *, now: float, cfg=None) -> list[str]:
    from core.paper_shadow_path import path_track_to_snapshot, update_path_track

    _poll_entry_decision_paths(state, now=now, cfg=cfg)
    paths = getattr(state, "live_micro_paths", None)
    if not isinstance(paths, dict) or not paths:
        return []
    finished: list[str] = []
    checkpointed = False
    for cid, track in list(paths.items()):
        try:
            px = _local_mark(state, str(track.get("symbol") or ""))
            followup_mark = float(
                px or track.get("last_mark") or track.get("entry_price") or 0.0
            )
            if followup_mark > 0:
                _capture_live_followups(
                    state, track, mark=followup_mark, now=now, cfg=cfg,
                )
            if px and px > 0:
                update_path_track(track, mark=px, now=now)
                _advance_live_shadow_exit(state, track, mark=px, now=now)
            if (
                bool(track.get("track_until_exit"))
                and bool(track.get("horizons_complete"))
                and not bool(track.get("path_checkpoint_written"))
            ):
                snap = path_track_to_snapshot(track)
                captured = time.time()
                written = append_live_event({
                    "event": "path_complete",
                    "symbol": track.get("symbol"),
                    "candidate_id": cid,
                    "discovery_id": track.get("discovery_id"),
                    "entry_price": track.get("entry_price"),
                    "open_event_id": track.get("micro_open_event_id"),
                    "micro_snapshot": snap,
                    "event_ts_s": captured,
                    "capture_started_ts_s": captured,
                    "capture_completed_ts_s": captured,
                    "scheduled_offset_s": 3600.0,
                    "actual_offset_s": max(
                        0.0, captured - float(track.get("opened_at") or captured),
                    ),
                }, state=state, cfg=cfg)
                if written:
                    track["path_checkpoint_written"] = True
                    checkpointed = True
                continue
            if not track.get("done"):
                continue
            snap = path_track_to_snapshot(track)
            captured = time.time()
            written = append_live_event({
                "event": "path_complete",
                "symbol": track.get("symbol"),
                "candidate_id": cid,
                "discovery_id": track.get("discovery_id"),
                "entry_price": track.get("entry_price"),
                "open_event_id": track.get("micro_open_event_id"),
                "micro_snapshot": snap,
                "event_ts_s": captured,
                "capture_started_ts_s": captured,
                "capture_completed_ts_s": captured,
                "scheduled_offset_s": 3600.0,
                "actual_offset_s": max(
                    0.0, captured - float(track.get("opened_at") or captured),
                ),
            }, state=state, cfg=cfg)
            if not written:
                continue
            paths.pop(cid, None)
            finished.append(cid)
        except Exception as exc:
            log.debug("[%s] 真钱路径推进失败(忽略): %s", track.get("symbol"), exc)
    if finished or checkpointed:
        _persist_live_paths(state)
    return finished


def restore_live_paths(state) -> None:
    try:
        from core.paper_shadow_path import load_paths
        state.live_micro_paths = load_paths(path=_PATH_FILE)
    except Exception as exc:
        log.debug("真钱路径恢复失败(忽略): %s", exc)
        state.live_micro_paths = {}
    try:
        from core.paper_shadow_path import load_paths
        state.live_entry_decision_paths = load_paths(path=_ENTRY_DECISION_PATH_FILE, retain_unsubmitted=True)
    except Exception as exc:
        log.debug("入场决策路径恢复失败(忽略): %s", exc)
        state.live_entry_decision_paths = {}


def _entry_path_checkpoint_ready(state, path_key):
    import asyncio
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return bool(_persist_entry_decision_paths(state))
    tokens = getattr(state, "_entry_checkpoint_tokens", None)
    if tokens is None:
        tokens = state._entry_checkpoint_tokens = {}
    writer = getattr(state, "live_path_writer", None)
    token = tokens.get(path_key)
    if writer is not None and token is not None:
        if writer.saved_versions["decision"] >= token:
            return True
        if not ("decision" in writer.failed and writer.idle.is_set()):
            return False
    if not _persist_entry_decision_paths(state):
        return False
    writer = state.live_path_writer
    tokens[path_key] = writer.versions["decision"]
    return False


def _request_path_checkpoint(state, name):
    import asyncio
    from core.paper_shadow_path import save_paths
    targets = {
        "live": (_PATH_FILE, lambda: getattr(state, "live_micro_paths", None) or {}),
        "decision": (_ENTRY_DECISION_PATH_FILE, lambda: getattr(state, "live_entry_decision_paths", None) or {}),
    }
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        path, provider = targets[name]
        return bool(save_paths(provider(), path=path))  # Offline callers remain synchronous.
    from core.path_writer import PathWriter
    writer = getattr(state, "live_path_writer", None)
    if writer is None:
        writer = state.live_path_writer = PathWriter(targets)
    return bool(writer.request(name))  # Accepted for checkpointing, not a durability ACK.


def _persist_live_paths(state) -> bool:
    try:
        return _request_path_checkpoint(state, "live")
    except Exception as exc:
        log.warning("真钱路径保存请求失败: %s", exc)
        return False


def _persist_entry_decision_paths(state) -> bool:
    try:
        return _request_path_checkpoint(state, "decision")
    except Exception as exc:
        log.warning("入场决策路径保存请求失败: %s", exc)
        return False


_last_live_path_persist = 0.0


def persist_live_paths_if_due(state, now: float, *, interval_s: float = 5.0) -> None:
    global _last_live_path_persist
    if now - _last_live_path_persist < interval_s:
        return
    _last_live_path_persist = now
    _persist_live_paths(state)
    _persist_entry_decision_paths(state)
