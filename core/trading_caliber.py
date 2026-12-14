"""交易口径版配置指纹：按策略白名单哈希，避免运维/他策略字段污染研究版本。

schema=trading_cfg_v1。只影响研究隔离口径，不参与下单决策。
"""
from __future__ import annotations

import hashlib
import json
from typing import Any, Iterable

TRADING_CFG_SCHEMA = "trading_cfg_v1"
LEGACY_FULL_CFG_SCHEMA = "legacy_full_cfg"

# 全局排除（即便误入白名单也不参与哈希）
_GLOBAL_EXCLUDED: frozenset[str] = frozenset({
    "api_key", "api_secret", "tg_bot_token", "tg_chat_id", "tg_user_id",
    "log_file", "log_level", "tui_refresh_rate",
    "shadow_enabled", "research_telemetry_enabled",
    "research_microstructure_enabled",
    "research_microstructure_shadow_only_enabled",
    "research_microstructure_bucket_duration_s",
    "research_microstructure_frame_interval_s",
    "research_microstructure_periodic_enabled",
    "research_microstructure_periodic_retention_days",
    "research_microstructure_db_max_bytes",
    "research_write_queue_max",
    "research_wall_ledger_enabled",
    "research_wall_ledger_warmup_top",
    "dry_run",
    "use_testnet", "binance_hedge_mode", "manual_hold_symbols",
    "dq_warmup_sec", "dq_min_ticks", "dq_max_gap_ms", "dq_max_stale_ms",
})

# Scanner / 双池：雷达入池与 R45 宇宙共用
_POOL_FIELDS: frozenset[str] = frozenset({
    "scan_interval", "watchlist_size",
    "dual_pool_enabled", "warmup_size", "warmup_drop24h_min",
    "warmup_max_24h_gain", "warmup_max_90d_range_pos", "crash_size",
    "crash_drop_1m", "crash_drop_3m", "crash_hold_sec",
    "crash_low_7d_max_gap", "crash_replace_margin",
    "radar_exclude_bases", "min_listing_days", "min_volume_24h",
    "drop24h_entry_min", "drop_cap", "atl_threshold",
    "low90d_threshold", "low30d_threshold", "scan_concurrency",
    "window_large", "window_medium", "window_small",
    "vol_large_threshold", "vol_medium_threshold",
})

_R45_SIGNAL_FIELDS: frozenset[str] = frozenset({
    "live_r45_entry_source", "live_r45_fourth_margin_cap_usdt",
    "live_confirmation_policy", "live_confirmation_max_push_ratio",
    "live_confirmation_reclaim_ratio", "live_confirmation_filter_enabled",
    "retrace_min", "retrace_max", "min_bounce", "volume_shrink",
    "cvd_buy_ratio_min", "cooldown_seconds",
    "crash_volume_min", "crash_depth_min", "max_rally_from_low",
    "anchor_v2_enabled", "anchor_break_tol", "anchor_break_continue_depth",
    "left_reanchor_enabled", "anchor_reanchor_max",
    "anchor_deep_term_enabled", "anchor_deep_reclaim_min", "anchor_deep_hold_sec",
    "flush_bounce_min",
    "live_a_min", "live_b_min",
    "live_abs_require_pre_left", "live_abs_skip_on_trap",
    "live_deep_drop_a_min", "live_stack_exception_a_min",
    "live_abs_use_amp_strict",
    "live_amp_strict_min", "live_amp_strict_episode_min",
    "live_amp_strict_a_min", "live_amp_strict_b_min",
    "live_amp_strict_window_sec", "live_amp_strict_new_foot_drop",
    "live_amp_strict_max_entries", "live_amp_strict_unlock_sec",
    "reentry_stack_enabled", "reentry_stack_window_h", "reentry_stack_loss_pct",
    "reentry_stack_max_tier", "reentry_stack_a", "reentry_stack_b",
    "live_abs_skip_confirm_hold",
    "live_abs_skip_shrink_gate", "live_abs_skip_buy_ratio_gate",
    "live_abs_score_gate", "live_reject_adding_longs",
    "live_adding_longs_max_age_s",
    "live_breadth_gate_enabled", "live_breadth_max_down_ratio",
    "live_breadth_release_ratio", "live_breadth_step_pct",
    "live_breadth_max_age_s",
    "bounce_speed_min", "right_raise_min",
    "daily_new_low_filter", "daily_new_low_days", "daily_new_low_tolerance",
    "low_7d_elevated_ratio", "low_7d_elevated_near_low30_max_gap",
    "ma20_penalty",
    "soft_regime_gate_enabled",
    "position_mult_max", "oi_max_age_sec",
    "market_regime_enabled",
    "regime_flush_drop_min", "regime_grind_lookback_h",
    "regime_grind_drop", "regime_grind_flush_24h", "regime_decline_hi",
    "regime_decline_lo", "regime_strong_up",
    "oi_enabled", "oi_poll_sec", "oi_delta_min",
    "sweep_reclaim_enabled", "sweep_pierce_min", "sweep_reclaim_sec",
    "trap_enabled", "trap_effort_ratio", "trap_result_max",
    "confirm_hold_enabled", "confirm_hold_ms",
    "micro_input_valid_gate_enabled", "micro_input_valid_gate_mode",
    "micro_flow5_gate_enabled", "micro_flow5_gate_mode",
    "micro_fake_flip_gate_enabled", "micro_fake_flip_gate_mode",
    "flow5_buy_min", "flow5_imb_min", "fake_flip_buy60_max",
    "db_boost_max_drop24",
    "btc_r45_assist_enabled", "btc_r45_assist_window_ms",
    "btc_r45_assist_alt_drop_min", "btc_r45_assist_right_bounce_min",
    "btc_r45_assist_buy_ratio_min", "btc_r45_assist_a_min",
    "btc_r45_assist_vol_spike_min", "btc_r45_assist_hard_stop_pct",
    "btc_r45_assist_peak_tp_enabled", "btc_r45_assist_peak_tp_min_peak_pct",
    "btc_r45_assist_peak_tp_drawdown_pct",
    "dual_btc_drop_min",
    "btc_r45_independent_strong_enabled",
    "btc_r45_independent_strong_vol24_min",
    "btc_r45_independent_strong_drop24_min",
    "btc_r45_independent_strong_drop24_max",
    "btc_r45_independent_strong_a_min",
    "btc_r45_independent_strong_buy_ratio_min",
    "btc_r45_independent_strong_vol_spike_min",
    "deep_drop_confirm_enabled", "deep_drop_confirm_drop_min",
    "deep_drop_confirm_min_vol_spike",
    "deep_drop_confirm_min_buy_ratio",
    "live_continuation_risk_enabled",
    "live_continuous_fall_mode",
    "live_anchor_bounce_mode",
    "live_deep_drop_oi_mode",
    "live_continuation_risk_drop24_min",
    "live_continuation_risk_oi24_min",
    "live_continuation_risk_anchor_bounce_max",
    "live_continuation_risk_max_age_s",
    "live_entry_quality_mode",
    "live_entry_quality_dump_min",
    "live_entry_quality_score_min",
    "live_followup_range_enabled",
    "live_followup_range_hours",
    "live_followup_range_max_pos",
    "live_reentry_drop_enabled",
    "live_reentry_drop_hours",
    "live_reentry_drop_min",
    "flush_skip_volume_shrink_enabled",
    "same_symbol_stack_enabled", "stack_require_activated_enabled",
    "stack_exception_min_vol_spike",
    "double_bottom_5m_enabled", "db_hard_gate", "db_size_boost_mult",
    "db_low_tol", "db_neckline_min", "db_max_bars",
})

_R45_EXEC_RISK_FIELDS: frozenset[str] = frozenset({
    "leverage", "position_size_usdt", "max_positions",
    "taker_fee_rate",
    "margin_mode", "hard_stop_pct", "dynamic_hard_stop",
    "dhs_atr_mult", "dhs_floor_pct", "dhs_cap_pct",
    "trailing_activation_pct", "trailing_atr_mult", "trailing_min_pct",
    "trailing_max_pct", "trailing_update_native_pct",
    "profit_lock_pct", "profit_lock_keep",
    "auto_partial_enabled", "auto_partial_peak_pct",
    "auto_partial_drawdown_pct", "auto_partial_ratio",
    "profit_trail_at_100_pct", "profit_trail_atr_cap",
    "micro_peak_tp_enabled", "micro_peak_tp_window_min",
    "micro_peak_tp_min_peak_pct", "micro_peak_tp_drawdown_pct",
    "micro_peak_trail_handoff_pct", "stale_partial_enabled",
    "stale_partial_window_min", "stale_partial_peak_pct",
    "hard_cooldown_ms",
    "post_hs_guard_ms", "post_hs_vol_mult",
    "cb_losses", "cb_cooldown_ms",
    "entry_spread_max", "entry_volume_min",
    "quick_cb_window_sec", "quick_cb_threshold", "quick_cb_cooldown_sec",
    "risk_poll_interval",
    "portfolio_risk_mode", "portfolio_max_worst_loss_usdt",
    "portfolio_max_symbol_worst_loss_usdt", "portfolio_burst_window_s",
    "portfolio_burst_max_count", "portfolio_daily_loss_limit_usdt",
})


STRATEGY_WHITELISTS: dict[str, frozenset[str]] = {
    "r45": _POOL_FIELDS | _R45_SIGNAL_FIELDS | _R45_EXEC_RISK_FIELDS,
    "radar": _POOL_FIELDS,
}


def whitelist_for(strategy: str) -> frozenset[str]:
    key = (strategy or "r45").lower()
    return STRATEGY_WHITELISTS.get(key, STRATEGY_WHITELISTS["r45"])


def extract_trading_config(cfg: Any, strategy: str = "r45") -> dict[str, Any]:
    """抽取该策略交易口径字段（已扣全局排除）。"""
    allowed = whitelist_for(strategy) - _GLOBAL_EXCLUDED
    values: dict[str, Any] = {}
    for name in sorted(allowed):
        if not hasattr(cfg, name):
            continue
        values[name] = getattr(cfg, name, None)
    return values


def trading_config_hash(cfg: Any, strategy: str = "r45") -> str:
    """按策略白名单生成交易口径 config_hash（12 位 hex）。"""
    strategy_key = (strategy or "r45").lower()
    payload = {
        "schema": TRADING_CFG_SCHEMA,
        "strategy": strategy_key,
        "config": extract_trading_config(cfg, strategy_key),
    }
    raw = json.dumps(payload, sort_keys=True, default=str)
    return hashlib.sha1(raw.encode()).hexdigest()[:12]


def runtime_versions(cfg: Any, *, code_version: str,
                     strategies: Iterable[str] | None = None) -> dict[str, Any]:
    """供 dashboard 展示的当前运行版本快照。"""
    strat_list = list(strategies or ("r45", "radar"))
    return {
        "schema": TRADING_CFG_SCHEMA,
        "code_version": code_version,
        "by_strategy": {
            sid: trading_config_hash(cfg, sid) for sid in strat_list
        },
    }


def assert_whitelists_subset_of(cfg_names: Iterable[str]) -> list[str]:
    """开发/测试用：白名单字段若已从 Config 消失则返回缺失名。"""
    available = set(cfg_names)
    missing: list[str] = []
    for sid, fields in STRATEGY_WHITELISTS.items():
        for name in fields:
            if name not in available and name not in _GLOBAL_EXCLUDED:
                missing.append(f"{sid}:{name}")
    return sorted(missing)
