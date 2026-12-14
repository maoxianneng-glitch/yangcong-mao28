"""R45 fourth-crash admission. The executor still owns orders and positions."""
from __future__ import annotations

import asyncio
import hashlib
import logging
import math

from core.continuation_risk import (
    evaluate_anchor_bounce_gate, evaluate_continuation_risk_gate, evaluate_continuous_fall_gate,
)
from core.followup_range_gate import decide_followup_range, range_position
from core.live_abs_cfg import live_abs_from_config, live_adding_longs_ok, read_pool_crowd_ls_delta
from core.models import NewLowLevel, Signal
from core.reentry_drop_gate import decide_reentry_drop

RULE = "fourth_guarded_bottom_v1"
LIVE_INTERVAL_MIN = 45
QUOTE_MAX_AGE_S = 2.0
ENTRY_NOTIONAL_USDT = 20.0
log = logging.getLogger(__name__)


def fourth_mode(cfg) -> bool:
    return getattr(cfg, "live_r45_entry_source", "legacy") == "fourth"


def allow_source(cfg, signal) -> bool:
    return fourth_mode(cfg) == (getattr(signal, "entry_rule", "") == RULE)


def finite(value):
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


def config_conflicts(cfg) -> list[str]:
    if not fourth_mode(cfg):
        return []
    conflicts = []
    cap = finite(cfg.live_r45_fourth_margin_cap_usdt)
    if cap is None or cap <= 0:
        conflicts.append("LIVE_R45_FOURTH_MARGIN_CAP_USDT 必须显式设置为正数")
    if not cfg.dual_pool_enabled or not cfg.research_telemetry_enabled:
        conflicts.append("第四次入口需要双池和研究审计")
    if cfg.live_abs_score_gate or cfg.db_hard_gate or cfg.live_entry_quality_mode == "block":
        conflicts.append("第四次入口不能兼容要求旧形态或 A/B 分的硬门")
    if not (cfg.live_abs_skip_confirm_hold and cfg.live_abs_skip_shrink_gate and cfg.live_abs_skip_buy_ratio_gate):
        conflicts.append("第四次入口不能兼容旧确认、缩量或买盘的形态硬门")
    if cfg.btc_r45_assist_enabled and not cfg.soft_regime_gate_enabled:
        conflicts.append("硬 BTC 辅助依赖右脚，第四次入口未启用这一专用模板")
    return conflicts


def entry_policy(signal) -> dict | None:
    if getattr(signal, "entry_rule", "") != RULE:
        return None
    floor = finite(getattr(signal, "structure_floor", None))
    if floor is None or floor <= 0:
        raise ValueError("invalid_fourth_floor")
    result = {"rule": RULE, "floor": floor}
    atr = finite(getattr(signal, "entry_atr_pct", None))
    if atr is not None and atr > 0:
        result["atr_pct"] = atr
    return result


def stop_price(legacy_price, holder) -> float:
    policy = entry_policy(holder)
    return max(legacy_price, policy["floor"] * .99) if policy else legacy_price


class FourthMicroConfig:
    """The entry-rule version freezes this position's micro-peak policy."""

    micro_peak_tp_enabled = True
    micro_peak_tp_window_min = 0
    micro_peak_tp_min_peak_pct = .015
    micro_peak_tp_drawdown_pct = .025
    micro_peak_trail_handoff_pct = .06


def margin_size(cfg, signal, normal_margin, leverage):
    if getattr(signal, "entry_rule", "") == RULE:
        return min(normal_margin, cfg.live_r45_fourth_margin_cap_usdt, ENTRY_NOTIONAL_USDT / leverage)
    return normal_margin


def live_rejection(state, cfg, symbol, price, floor, flow, now_s):
    if not fourth_mode(cfg) or config_conflicts(cfg):
        return "fourth_config_unavailable"
    if (state.manual_entry_paused or symbol in cfg.manual_hold_set
            or symbol in state.positions or symbol in state.pending_open_symbols):
        return "fourth_symbol_unavailable"
    if state.fourth_entry_restricted(symbol, now_s):
        return "fourth_symbol_reduce_only"
    if not state.startup_ready or not state.market_feed_ok or symbol in state.market_feed_stale_symbols:
        return "fourth_feed_or_trading_not_ready"
    coin = state.history_data.get(symbol)
    if coin is None:
        return "fourth_missing_symbol_history"

    abs_cfg = live_abs_from_config(cfg)
    delta, crowd_ts = read_pool_crowd_ls_delta(state, symbol)
    allowed, reason = live_adding_longs_ok(account_ls_delta_24h=delta, crowd_fetched_ts_s=crowd_ts,
                                          now_ts_s=now_s, cfg=abs_cfg)
    if not allowed:
        return reason
    if cfg.trap_enabled and abs_cfg.skip_on_trap:
        if flow is None:
            return "fourth_trap_input_missing"
        if flow["buy_share"] >= cfg.trap_effort_ratio and price / floor - 1 <= cfg.trap_result_max:
            return "trap_confirmed"

    if cfg.live_continuation_risk_enabled:
        values = flow or {}
        fall, fall_reason = evaluate_continuous_fall_gate(
            price_change_5s_ratio=values.get("price_change_5s_ratio"),
            price_change_60s_ratio=values.get("price_change_60s_ratio"),
            cvd_notional_60s_usdt=(flow["buy_usdt"] - flow["sell_usdt"]) if flow else None,
            valid_window_60s=bool(flow),
        )
        bounce, bounce_reason, _ = evaluate_anchor_bounce_gate(
            signal_price=price, anchor_price=floor, bounce_max=cfg.live_continuation_risk_anchor_bounce_max,
        )
        crowd = state.pool_crowd_cache.get(symbol) or {}
        oi_ts = finite(crowd.get("crowd_fetched_ts_s"))
        oi_status = (crowd.get("crowd_metric_status") or {}).get("oi_amount") or {}
        deep, deep_reason = evaluate_continuation_risk_gate(
            drop_24h_ratio=finite(coin.pct_change_24h), oi_change_24h_ratio=finite(crowd.get("oi_change_24h_ratio")),
            oi_complete_24h=oi_status.get("complete_24h") in (True, 1, "1"),
            crowd_age_s=now_s - oi_ts if oi_ts is not None else None,
            drop_min=cfg.live_continuation_risk_drop24_min, oi_rise_min=cfg.live_continuation_risk_oi24_min,
            max_age_s=cfg.live_continuation_risk_max_age_s,
        )
        for mode, hit, detail in ((cfg.live_continuous_fall_mode, fall, fall_reason),
                                  (cfg.live_anchor_bounce_mode, bounce, bounce_reason),
                                  (cfg.live_deep_drop_oi_mode, deep, deep_reason)):
            if mode == "block" and (hit or detail):
                return detail
    if cfg.max_rally_from_low > 0 and price / floor - 1 > cfg.max_rally_from_low:
        return "fourth_max_rebound"
    return ""


def legacy_reentry_observations(state, cfg, symbol, price, flow, now_s):
    """Evaluate the old filters independently on actual entry history."""
    observations = {}
    recent = state.recent_entry_ts.get(symbol) or []
    last_ts = recent[-1] if recent else None
    if cfg.live_reentry_drop_enabled:
        observations["reentry_drop"] = decide_reentry_drop(
            last_price=state.last_entry_price.get(symbol), last_ts=last_ts, now_ts=now_s,
            price=price, window_s=cfg.live_reentry_drop_hours * 3600, min_drop=cfg.live_reentry_drop_min,
        )
    if cfg.live_followup_range_enabled:
        window = cfg.live_followup_range_hours * 3600
        anchor = state.followup_range_anchor.get(symbol)
        if not anchor:
            anchor = next((ts for ts in recent if 0 <= now_s - ts < window), None)
        observations["followup_range"] = decide_followup_range(
            anchor_ts=anchor, now_ts=now_s, window_s=window,
            position=range_position(price, flow["high"], flow["low"]) if flow else None,
            max_position=cfg.live_followup_range_max_pos,
        )
    return observations


def record_fourth_bbo(state, symbol, ticker, received_ms):
    info = ticker.get("info") or {}
    source_ms = finite(ticker.get("timestamp"))
    bid = finite(ticker.get("bid"))
    ask = finite(ticker.get("ask"))
    ask_qty = finite(ticker.get("askVolume") or info.get("A"))
    previous = state.fourth_entry_bbo.get(symbol)
    if (source_ms is None or not 0 <= received_ms - source_ms <= QUOTE_MAX_AGE_S * 1000
            or not bid or not ask or not 0 < bid <= ask or not ask_qty or ask_qty <= 0
            or previous and (source_ms < previous[0] or received_ms < previous[1])):
        state.fourth_entry_bbo.pop(symbol, None)
        return
    state.fourth_entry_bbo[symbol] = (int(source_ms), received_ms, bid, ask, ask_qty)


def fresh_fourth_bbo(state, symbol, now_s):
    row = state.fourth_entry_bbo.get(symbol)
    if row is None or not 0 <= now_s * 1000 - row[1] <= QUOTE_MAX_AGE_S * 1000:
        return None
    if not 0 <= now_s * 1000 - row[0] <= QUOTE_MAX_AGE_S * 1000:
        return None
    return row


def observe_live_candidate(owner, tape, cap, group_id, context):
    state, cfg = owner.state, owner.cfg
    floor = context["floor"]
    now_s = cap.at_ms / 1000
    reason = live_rejection(state, cfg, tape.symbol, cap.price, floor, cap.flow, now_s)
    if not reason and context["quote_gate"] != "above_floor":
        reason = "fourth_quote_" + context["quote_gate"]
    coin = state.history_data.get(tape.symbol)
    # Prices in the public mini-ticker include the trading day's 24h high.
    high = finite(state.radar_24h_highs.get(tape.symbol))
    if not reason and (not high or high < cap.price or not 0 <= now_s - state.radar_last_update_ts <= QUOTE_MAX_AGE_S):
        reason = "fourth_24h_high_unavailable"
    drop_24h = 1 - cap.price / high if high and high >= cap.price else None
    if not reason and (drop_24h < cfg.drop24h_entry_min or drop_24h > cfg.drop_cap):
        reason = "fourth_24h_drop_outside_limits"
    atr_ts, atr = state.fourth_atr_cache.get(tape.symbol, (0.0, 0.0))
    if not reason and not (0 <= now_s - atr_ts <= 1860 and atr > 0 and math.isfinite(atr)):
        reason = "fourth_atr_unavailable"
    if reason:
        return reason

    reentry = legacy_reentry_observations(state, cfg, tape.symbol, cap.price, cap.flow, now_s)
    context["legacy_reentry_filters"] = reentry
    instrument = tape.symbol.split("/")[0].lower()[:8]
    digest = hashlib.sha256(f"{tape.symbol}:{group_id}:{RULE}".encode()).hexdigest()[:16]
    candidate_id = f"r45_{instrument}_{digest}"
    signal = Signal(
        symbol=tape.symbol, trigger_price=cap.price, anchor_price=floor,
        cvd_ratio=cap.flow["buy_share"] if cap.flow else 0.0,
        level=coin.level or NewLowLevel.NONE, created_at=now_s,
        candidate_id=candidate_id, discovery_source="crash_pool", setup_type=RULE,
        drop_24h=drop_24h, entry_rule=RULE, structure_floor=floor, radar_capture_id=cap.id, entry_atr_pct=atr,
    )
    try:
        state.signal_queue.put_nowait(signal)
    except asyncio.QueueFull:
        return "signal_queue_full"
    try:
        state.research_store.record(
            symbol=signal.symbol, strategy_id="r45", direction="long", decision="emitted",
            candidate_id=candidate_id, signal_price=cap.price, setup_type=RULE, score_model=RULE,
            discovery_source="crash_pool", event_ts_s=now_s,
            drawdown_24h_ratio=drop_24h, metrics={
                "radar_capture_id": cap.id, "group_id": group_id, "floor": floor,
                "legacy_reentry_filters": reentry, "target_notional_usdt": ENTRY_NOTIONAL_USDT,
            },
            config_hash_str=owner.live_fingerprint(),
        )
    except Exception:
        log.exception("[%s] 第四次信号入队后研究记录失败", signal.symbol)
    return "fourth_live_enqueued"


def live_quote(state, cfg, signal, now_s, notional):
    """Revalidate at order time after any awaits. A consumed candidate cannot rearm."""
    if not fourth_mode(cfg) or getattr(state, "radar_fourth_shadow", None) is None:
        return None
    if not 0 <= now_s - signal.created_at <= QUOTE_MAX_AGE_S or not math.isfinite(notional) or notional <= 0:
        return None
    tape = state.radar_fourth_shadow.tapes.get(signal.symbol)
    if tape is None or tape.last_ms is None or not 0 <= now_s * 1000 - tape.last_ms <= QUOTE_MAX_AGE_S * 1000:
        return None
    path = next((p for p in tape.followups if p.gap_min == LIVE_INTERVAL_MIN and p.trigger.id == signal.radar_capture_id), None)
    if path is None or path.min_price < signal.structure_floor:
        return None
    if state.position_protection_blocked or state.manual_entry_paused or not state.startup_ready:
        return None
    # The executor owns this symbol's pending reservation; verify locks without
    # misclassifying that reservation as a competing entry.
    if (not state.market_feed_ok or signal.symbol in state.market_feed_stale_symbols
            or signal.symbol in state.positions or signal.symbol in cfg.manual_hold_set
            or state.fourth_entry_restricted(signal.symbol, now_s) or config_conflicts(cfg)):
        return None
    quote = fresh_fourth_bbo(state, signal.symbol, now_s)
    if quote is None:
        return None
    _, _, bid, ask, ask_qty = quote
    if not signal.structure_floor <= bid <= ask or ask * ask_qty < notional:
        return None
    if cfg.entry_spread_max > 0 and (ask - bid) / ((ask + bid) / 2) > cfg.entry_spread_max:
        return None
    limit = cfg.live_continuation_risk_anchor_bounce_max
    if cfg.live_continuation_risk_enabled and cfg.live_anchor_bounce_mode == "block" and ask / signal.structure_floor - 1 >= limit:
        return None
    if cfg.max_rally_from_low > 0 and ask / signal.structure_floor - 1 > cfg.max_rally_from_low:
        return None
    return ask
