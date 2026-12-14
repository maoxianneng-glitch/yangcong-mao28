"""
集中配置管理 — 所有参数从 .env 加载 (最终调优版)
标记 [HOT] 的参数支持热调：修改 .env 后 30 秒内自动生效，无需重启

参数来源: R45 → R46(硬止损放宽) → R50a(放量15x) → R51c(极品仓8x)
         → R52a(跌幅封顶40%) → 自动迭代5项 → S2(放量评分) → F6(费率delta)
"""
from __future__ import annotations
import math
import os
import re
import logging
from dataclasses import dataclass, field
from pathlib import Path
from dotenv import load_dotenv

_ENV_PATH = Path(__file__).resolve().parent.parent / ".env"
# 必须 override：tmux/SSH/Cursor 等父进程可能带着「旧版已 export 的 BINANCE_*」，
# 若不覆盖，改 .env + 重启仍会连老账号（与磁盘 .env 不一致）。
load_dotenv(_ENV_PATH, override=True)

_LOG = logging.getLogger("config")

_ENV_ALIASES: dict[str, tuple[str, ...]] = {
    "PAPER_TRADING_ENABLED": ("DRY_RUN",),
    "RESEARCH_TELEMETRY_ENABLED": ("SHADOW_ENABLED",),
    "MAX_ENTRY_REBOUND_RATIO": ("MAX_RALLY_FROM_LOW",),
    "R45_MARGIN_BUDGET_USDT": ("POSITION_SIZE",),
    "R45_SIZE_MULTIPLIER_MAX": ("POSITION_MULT_MAX",),
}


def canonical_env_key(key: str) -> str:
    """把旧别名折成现网正式键；已经是正式键或无关键则原样返回。"""
    raw = (key or "").strip()
    if not raw:
        return raw
    if raw in _ENV_ALIASES:
        return raw
    for canon, aliases in _ENV_ALIASES.items():
        if raw in aliases:
            return canon
    return raw


def env_family_keys(key: str) -> tuple[str, ...]:
    """正式键 + 仍可能出现在 .env 里的旧别名，正式键在前。"""
    canon = canonical_env_key(key)
    out = [canon]
    for alias in _ENV_ALIASES.get(canon, ()):
        if alias not in out:
            out.append(alias)
    return tuple(out)


_R45_ASSIST_ENV_SUFFIXES = (
    "ASSIST_ENABLED", "ASSIST_WINDOW_MS", "ASSIST_ALT_DROP_MIN",
    "ASSIST_RIGHT_BOUNCE_MIN", "ASSIST_BUY_RATIO_MIN", "ASSIST_A_MIN",
    "ASSIST_VOL_SPIKE_MIN", "ASSIST_HARD_STOP_PCT", "ASSIST_PEAK_TP_ENABLED",
    "ASSIST_PEAK_TP_MIN_PEAK_PCT", "ASSIST_PEAK_TP_DRAWDOWN_PCT",
    "INDEPENDENT_STRONG_ENABLED",
    "INDEPENDENT_STRONG_VOL24_MIN", "INDEPENDENT_STRONG_DROP24_MIN",
    "INDEPENDENT_STRONG_DROP24_MAX", "INDEPENDENT_STRONG_A_MIN",
    "INDEPENDENT_STRONG_BUY_RATIO_MIN", "INDEPENDENT_STRONG_VOL_SPIKE_MIN",
)
for _suffix in _R45_ASSIST_ENV_SUFFIXES:
    _ENV_ALIASES[f"BTC_R45_{_suffix}"] = (f"BTC_YC4_{_suffix}",)
# A 门槛曾用 V4_MIN 命名；旧 env 仍可读
_ENV_ALIASES["BTC_R45_ASSIST_A_MIN"] = (
    "BTC_YC4_ASSIST_A_MIN",
    "BTC_R45_ASSIST_V4_MIN",
    "BTC_YC4_ASSIST_V4_MIN",
)
_ENV_ALIASES["BTC_R45_INDEPENDENT_STRONG_A_MIN"] = (
    "BTC_YC4_INDEPENDENT_STRONG_A_MIN",
    "BTC_R45_INDEPENDENT_STRONG_V4_MIN",
    "BTC_YC4_INDEPENDENT_STRONG_V4_MIN",
)

_CANONICAL_ATTR_TO_LEGACY = {
    "paper_trading_enabled": "dry_run",
    "research_telemetry_enabled": "shadow_enabled",
    "max_entry_rebound_ratio": "max_rally_from_low",
    "margin_budget_usdt": "position_size_usdt",
    "size_multiplier_max": "position_mult_max",
    # 存储字段已迁到 btc_r45_*；btc_yc4_* 仅作属性别名兼容
    **{
        f"btc_yc4_{suffix.lower()}": f"btc_r45_{suffix.lower()}"
        for suffix in _R45_ASSIST_ENV_SUFFIXES
    },
    # 旧 *_v4_min 属性名 → *_a_min
    "btc_r45_assist_v4_min": "btc_r45_assist_a_min",
    "btc_yc4_assist_v4_min": "btc_r45_assist_a_min",
    "btc_r45_independent_strong_v4_min": "btc_r45_independent_strong_a_min",
    "btc_yc4_independent_strong_v4_min": "btc_r45_independent_strong_a_min",
}


def _env_raw(key: str, default: str) -> str:
    canonical = os.getenv(key)
    aliases = [(name, os.getenv(name)) for name in _ENV_ALIASES.get(key, ())]
    aliases = [(name, value) for name, value in aliases if value is not None]
    if canonical is not None:
        conflicts = [name for name, value in aliases if value.strip() != canonical.strip()]
        if conflicts:
            _LOG.warning(
                "环境变量 %s 与旧别名 %s 冲突；按命名规则使用 %s",
                key, ",".join(conflicts), key,
            )
        return canonical
    if aliases:
        return aliases[0][1]
    return default


def _env_bool(key: str, default: str) -> bool:
    return _env_raw(key, default).strip().lower() in ("1", "true", "yes", "on")


def _env_int(key: str, default: str) -> int:
    raw = _env_raw(key, default)
    try:
        return int(raw.strip())
    except ValueError as e:
        raise ValueError(f"环境变量 {key} 必须为整数，当前值: {raw!r}") from e


def _env_float(key: str, default: str) -> float:
    raw = _env_raw(key, default)
    try:
        return float(raw.strip())
    except ValueError as e:
        raise ValueError(f"环境变量 {key} 必须为数字，当前值: {raw!r}") from e


# ── 热调参数映射表 ──────────────────────────────────────────────
# key: (env_var, type, default_str)
_HOT_PARAMS: dict[str, tuple[str, type, str]] = {
    "live_confirmation_filter_enabled": ("LIVE_CONFIRMATION_FILTER_ENABLED", bool, "true"),
    "position_size_usdt":          ("R45_MARGIN_BUDGET_USDT",     float, "3"),
    "leverage":                    ("LEVERAGE",                   int,   "10"),
    "max_positions":               ("MAX_POSITIONS",              int,   "30"),
    "trailing_activation_pct":     ("TRAILING_ACTIVATION_PCT",    float, "0.02"),
    "trailing_min_pct":            ("TRAILING_MIN_PCT",           float, "0.03"),
    "trailing_max_pct":            ("TRAILING_MAX_PCT",           float, "0.20"),
    "trailing_update_native_pct":  ("TRAILING_UPDATE_NATIVE_PCT", float, "0.003"),
    "crash_volume_min":            ("CRASH_VOLUME_MIN",           float, "15.0"),
    "crash_depth_min":             ("CRASH_DEPTH_MIN",            float, "0.015"),
    "volume_shrink":               ("VOLUME_SHRINK",              float, "0.45"),
    "cvd_buy_ratio_min":           ("CVD_BUY_RATIO_MIN",          float, "0.58"),
    "drop24h_entry_min":           ("DROP24H_ENTRY_MIN",          float, "0.06"),
    "drop_cap":                    ("DROP_CAP",                   float, "0.50"),
    "max_rally_from_low":          ("MAX_ENTRY_REBOUND_RATIO",    float, "0.0"),
    "watchlist_size":              ("WATCHLIST_SIZE",              int,   "50"),
    "dual_pool_enabled":           ("DUAL_POOL_ENABLED",          bool,  "true"),
    "warmup_size":                 ("WARMUP_SIZE",                int,   "35"),
    "warmup_drop24h_min":          ("WARMUP_DROP24H_MIN",         float, "0"),
    "warmup_max_24h_gain":         ("WARMUP_MAX_24H_GAIN",        float, "0"),
    "warmup_max_90d_range_pos":    ("WARMUP_MAX_90D_RANGE_POS",   float, "0"),
    "crash_size":                  ("CRASH_SIZE",                 int,   "15"),
    "crash_drop_1m":               ("CRASH_DROP_1M",              float, "0.015"),
    "crash_drop_3m":               ("CRASH_DROP_3M",              float, "0.03"),
    "crash_hold_sec":              ("CRASH_HOLD_SEC",             int,   "900"),
    "crash_low_7d_max_gap":        ("CRASH_LOW_7D_MAX_GAP",       float, "0.10"),
    "crash_replace_margin":        ("CRASH_REPLACE_MARGIN",       float, "1.2"),
    "radar_exclude_bases":         ("RADAR_EXCLUDE_BASES",        str,   "BTC,ETH,BNB,SOL,XRP"),
    "min_listing_days":            ("MIN_LISTING_DAYS",           int,   "45"),
    "scan_interval":               ("SCAN_INTERVAL",              int,   "600"),
    "margin_mode":                 ("MARGIN_MODE",                str,   "cross"),
    "min_volume_24h":              ("MIN_VOLUME_24H",             float, "5000000"),
    "cooldown_seconds":            ("COOLDOWN_SECONDS",           int,   "300"),
    "hard_stop_pct":               ("HARD_STOP_PCT",              float, "0.03"),
    "unarmed_hard_stop_window_min": ("UNARMED_HARD_STOP_WINDOW_MIN", float, "30"),
    "live_a_min":                  ("LIVE_A_MIN",                 float, "4.5"),
    "live_b_min":                  ("LIVE_B_MIN",                 float, "0.40"),
    "live_abs_require_pre_left":   ("LIVE_ABS_REQUIRE_PRE_LEFT",  bool,  "true"),
    "live_abs_skip_on_trap":       ("LIVE_ABS_SKIP_ON_TRAP",      bool,  "true"),
    "live_deep_drop_a_min":        ("LIVE_DEEP_DROP_A_MIN",       float, "5.0"),
    "live_stack_exception_a_min":  ("LIVE_STACK_EXCEPTION_A_MIN", float, "5.0"),
    "live_abs_use_amp_strict":     ("LIVE_ABS_USE_AMP_STRICT",    bool,  "true"),
    "live_amp_strict_min":         ("LIVE_AMP_STRICT_MIN",        float, "0.10"),
    "live_amp_strict_episode_min": ("LIVE_AMP_STRICT_EPISODE_MIN", float, "0.20"),
    "live_amp_strict_a_min":       ("LIVE_AMP_STRICT_A_MIN",      float, "6.0"),
    "live_amp_strict_b_min":       ("LIVE_AMP_STRICT_B_MIN",      float, "0.55"),
    "live_amp_strict_window_sec":  ("LIVE_AMP_STRICT_WINDOW_SEC", int,   "180"),
    "live_amp_strict_new_foot_drop": ("LIVE_AMP_STRICT_NEW_FOOT_DROP", float, "0.05"),
    "live_amp_strict_max_entries": ("LIVE_AMP_STRICT_MAX_ENTRIES", int, "2"),
    "live_amp_strict_unlock_sec":  ("LIVE_AMP_STRICT_UNLOCK_SEC",  int,   "86400"),
    "live_abs_skip_confirm_hold":  ("LIVE_ABS_SKIP_CONFIRM_HOLD", bool,  "true"),
    "live_abs_skip_shrink_gate":   ("LIVE_ABS_SKIP_SHRINK_GATE",  bool,  "true"),
    "live_abs_skip_buy_ratio_gate": ("LIVE_ABS_SKIP_BUY_RATIO_GATE", bool, "true"),
    "live_abs_score_gate":         ("LIVE_ABS_SCORE_GATE",         bool,  "false"),
    "live_reject_adding_longs":    ("LIVE_REJECT_ADDING_LONGS",    bool,  "true"),
    "live_adding_longs_max_age_s": ("LIVE_ADDING_LONGS_MAX_AGE_S", float, "1800"),
    "live_breadth_gate_enabled":   ("LIVE_BREADTH_GATE_ENABLED",   bool,  "true"),
    "live_breadth_max_down_ratio": ("LIVE_BREADTH_MAX_DOWN_RATIO", float, "0.60"),
    "live_breadth_release_ratio":  ("LIVE_BREADTH_RELEASE_RATIO",  float, "0.50"),
    "live_breadth_step_pct":       ("LIVE_BREADTH_STEP_PCT",       float, "0.05"),
    "live_breadth_max_age_s":      ("LIVE_BREADTH_MAX_AGE_S",      float, "180"),
    "bounce_speed_min":            ("BOUNCE_SPEED_MIN",           float, "0.0025"),
    "right_raise_min":             ("RIGHT_RAISE_MIN",            float, "0.002"),
    "ma20_penalty":                ("MA20_PENALTY",               float, "0"),
    "post_hs_guard_ms":            ("POST_HS_GUARD_MS",           int,   "7200000"),
    "post_hs_vol_mult":            ("POST_HS_VOL_MULT",           float, "2.0"),
    "cb_losses":                   ("CB_LOSSES",                  int,   "4"),
    "cb_cooldown_ms":              ("CB_COOLDOWN_MS",             int,   "86400000"),
    "profit_lock_pct":             ("PROFIT_LOCK_PCT",            float, "0.10"),
    "profit_lock_keep":            ("PROFIT_LOCK_KEEP",           float, "0.50"),
    "auto_partial_enabled":        ("AUTO_PARTIAL_ENABLED",       bool,  "true"),
    "auto_partial_peak_pct":       ("AUTO_PARTIAL_PEAK_PCT",      float, "0.12"),
    "auto_partial_drawdown_pct":   ("AUTO_PARTIAL_DRAWDOWN_PCT",  float, "0.05"),
    "auto_partial_ratio":          ("AUTO_PARTIAL_RATIO",         float, "0.5"),
    "profit_trail_at_100_pct":     ("PROFIT_TRAIL_AT_100_PCT",    float, "0.16"),
    "profit_trail_atr_cap":        ("PROFIT_TRAIL_ATR_CAP",       float, "0.06"),
    "dhs_atr_mult":                ("DHS_ATR_MULT",               float, "2.3"),
    "dhs_floor_pct":               ("DHS_FLOOR_PCT",              float, "0.035"),
    "dhs_cap_pct":                 ("DHS_CAP_PCT",                float, "0.06"),
    "log_level":                   ("LOG_LEVEL",                  str,   "INFO"),
    "daily_new_low_filter":        ("DAILY_NEW_LOW_FILTER",       bool,  "true"),
    "daily_new_low_tolerance":     ("DAILY_NEW_LOW_TOLERANCE",    float, "0.05"),
    "daily_new_low_days":          ("DAILY_NEW_LOW_DAYS",         int,   "7"),
    "low_7d_elevated_ratio":       ("LOW_7D_ELEVATED_RATIO",      float, "1.4"),
    "low_7d_elevated_near_low30_max_gap": (
        "LOW_7D_ELEVATED_NEAR_LOW30_MAX_GAP", float, "0.08"
    ),
    "reentry_stack_enabled":       ("REENTRY_STACK_ENABLED",      bool,  "true"),
    "reentry_stack_window_h":      ("REENTRY_STACK_WINDOW_H",     float, "36"),
    "reentry_stack_loss_pct":      ("REENTRY_STACK_LOSS_PCT",     float, "0.02"),
    "reentry_stack_max_tier":      ("REENTRY_STACK_MAX_TIER",     int,   "4"),
    "reentry_stack_a":             ("REENTRY_STACK_A",            str,   "5.0,5.5,6.0,6.5"),
    "reentry_stack_b":             ("REENTRY_STACK_B",            str,   "0.50,0.55,0.60,0.65"),
    "entry_spread_max":            ("ENTRY_SPREAD_MAX",           float, "0.03"),
    "entry_volume_min":            ("ENTRY_VOLUME_MIN",           float, "100000"),
    "quick_cb_window_sec":         ("QUICK_CB_WINDOW_SEC",        int,   "3600"),
    "quick_cb_threshold":          ("QUICK_CB_THRESHOLD",         int,   "2"),
    "quick_cb_cooldown_sec":       ("QUICK_CB_COOLDOWN_SEC",      int,   "7200"),
    # ── 影子度量 + 软门改造（重构第一阶段：砍门 / 评分拆分项 / 影子）──
    "shadow_enabled":              ("RESEARCH_TELEMETRY_ENABLED", bool,  "true"),
    "research_microstructure_enabled": (
        "RESEARCH_MICROSTRUCTURE_ENABLED", bool, "false"
    ),
    "research_microstructure_shadow_only_enabled": (
        "RESEARCH_MICROSTRUCTURE_SHADOW_ONLY_ENABLED", bool, "false"
    ),
    "research_microstructure_frame_interval_s": (
        "RESEARCH_MICROSTRUCTURE_FRAME_INTERVAL_S", int, "120"
    ),
    "research_microstructure_periodic_enabled": (
        "RESEARCH_MICROSTRUCTURE_PERIODIC_ENABLED", bool, "true"
    ),
    "research_write_queue_max": (
        "RESEARCH_WRITE_QUEUE_MAX", int, "20000"
    ),
    "research_wall_ledger_enabled": (
        "RESEARCH_WALL_LEDGER_ENABLED", bool, "true"
    ),
    "research_wall_ledger_warmup_top": (
        "RESEARCH_WALL_LEDGER_WARMUP_TOP", int, "12"
    ),
    # ── R45 W底微观门（硬拦已拆除：MODE=block 也不丢信号；仍参与热调与口径哈希）──
    "micro_input_valid_gate_enabled": (
        "MICRO_INPUT_VALID_GATE_ENABLED", bool, "false"
    ),
    "micro_input_valid_gate_mode": (
        "MICRO_INPUT_VALID_GATE_MODE", str, "observe"
    ),
    "micro_flow5_gate_enabled": (
        "MICRO_FLOW5_GATE_ENABLED", bool, "false"
    ),
    "micro_flow5_gate_mode": (
        "MICRO_FLOW5_GATE_MODE", str, "observe"
    ),
    "micro_fake_flip_gate_enabled": (
        "MICRO_FAKE_FLIP_GATE_ENABLED", bool, "false"
    ),
    "micro_fake_flip_gate_mode": (
        "MICRO_FAKE_FLIP_GATE_MODE", str, "observe"
    ),
    "flow5_buy_min":                 ("FLOW5_BUY_MIN",          float, "0.70"),
    "flow5_imb_min":                 ("FLOW5_IMB_MIN",          float, "0.30"),
    "fake_flip_buy60_max":           ("FAKE_FLIP_BUY60_MAX",    float, "0.40"),
    "soft_regime_gate_enabled":    ("SOFT_REGIME_GATE_ENABLED",   bool,  "true"),
    # ── 重构第二阶段：大盘状态 / OI / 信号增强分项 ──
    # 仓位乘数硬上限（防评分/大盘/W底放大叠乘失控）：不管多少个加成叠乘，最终乘数不得超过此值。
    "position_mult_max":           ("R45_SIZE_MULTIPLIER_MAX",    float, "10.0"),
    "oi_max_age_sec":              ("OI_MAX_AGE_SEC",             int,   "900"),
    "market_regime_enabled":       ("MARKET_REGIME_ENABLED",      bool,  "true"),
    "regime_flush_drop_min":       ("REGIME_FLUSH_DROP_MIN",      float, "0.008"),
    "regime_grind_lookback_h":     ("REGIME_GRIND_LOOKBACK_H",    int,   "168"),
    "regime_grind_drop":           ("REGIME_GRIND_DROP",          float, "0.05"),
    "regime_grind_flush_24h":      ("REGIME_GRIND_FLUSH_24H",     float, "0.10"),
    "regime_decline_hi":           ("REGIME_DECLINE_HI",          float, "0.05"),
    "regime_decline_lo":           ("REGIME_DECLINE_LO",          float, "0.12"),
    "regime_strong_up":            ("REGIME_STRONG_UP",           float, "0.03"),
    # OI 持仓量（⑤）
    "oi_enabled":                  ("OI_ENABLED",                 bool,  "true"),
    "oi_poll_sec":                 ("OI_POLL_SEC",                int,   "120"),
    "oi_delta_min":                ("OI_DELTA_MIN",               float, "0.02"),
    # 扫单收回（①）
    "sweep_reclaim_enabled":       ("SWEEP_RECLAIM_ENABLED",      bool,  "true"),
    "sweep_pierce_min":            ("SWEEP_PIERCE_MIN",           float, "0.003"),
    "sweep_reclaim_sec":           ("SWEEP_RECLAIM_SEC",          int,   "30"),
    # 陷阱识别（②，努力vs结果）
    "trap_enabled":                ("TRAP_ENABLED",               bool,  "true"),
    "trap_effort_ratio":           ("TRAP_EFFORT_RATIO",          float, "0.68"),
    "trap_result_max":             ("TRAP_RESULT_MAX",            float, "0.001"),
    # 确认扛 N 秒（③，交易所事件时间计时）
    "confirm_hold_enabled":        ("CONFIRM_HOLD_ENABLED",       bool,  "true"),
    "confirm_hold_ms":             ("CONFIRM_HOLD_MS",            int,   "3000"),
    # 数据质量仅作观测，不存在开关和信号拦截。
    "dq_warmup_sec":               ("DQ_WARMUP_SEC",              int,   "30"),
    "dq_min_ticks":                ("DQ_MIN_TICKS",               int,   "20"),
    "dq_max_gap_ms":               ("DQ_MAX_GAP_MS",              int,   "8000"),
    "dq_max_stale_ms":             ("DQ_MAX_STALE_MS",            int,   "8000"),
    # CVD 点火分项权重（买盘点火单列为评分项）
    "portfolio_risk_mode":         ("PORTFOLIO_RISK_MODE",        str,   "observe"),
    "portfolio_max_worst_loss_usdt": (
        "PORTFOLIO_MAX_WORST_LOSS_USDT", float, "0"
    ),
    "portfolio_max_symbol_worst_loss_usdt": (
        "PORTFOLIO_MAX_SYMBOL_WORST_LOSS_USDT", float, "0"
    ),
    "portfolio_burst_window_s":    ("PORTFOLIO_BURST_WINDOW_S",   float, "60"),
    "portfolio_burst_max_count":   ("PORTFOLIO_BURST_MAX_COUNT",  float, "0"),
    "portfolio_daily_loss_limit_usdt": (
        "PORTFOLIO_DAILY_LOSS_LIMIT_USDT", float, "0"
    ),
    # ── 影子出场双边成本（R45/雷达影子模拟共用；兼容旧键见 shadow.py）──
    "shadow_exit_cost_roundtrip":  ("SHADOW_EXIT_COST_ROUNDTRIP", float, "0.003"),
    # ── R45 左脚锚定 v2：三段锚破处理（容忍带/重锚/续跌reset）──
    "anchor_v2_enabled":           ("ANCHOR_V2_ENABLED",          bool,  "true"),
    "anchor_break_tol":            ("ANCHOR_BREAK_TOL",           float, "0.01"),
    "anchor_break_continue_depth": ("ANCHOR_BREAK_CONTINUE_DEPTH",float, "0.03"),
    "left_reanchor_enabled":       ("LEFT_REANCHOR_ENABLED",      bool,  "true"),
    "anchor_reanchor_max":         ("ANCHOR_REANCHOR_MAX",        int,   "5"),
    "anchor_deep_term_enabled":    ("ANCHOR_DEEP_TERM_ENABLED",   bool,  "true"),
    "anchor_deep_reclaim_min":     ("ANCHOR_DEEP_RECLAIM_MIN",    float, "0.005"),
    "anchor_deep_hold_sec":        ("ANCHOR_DEEP_HOLD_SEC",       float, "10"),
    "deep_drop_confirm_enabled":   ("DEEP_DROP_CONFIRM_ENABLED",  bool,  "true"),
    "deep_drop_confirm_drop_min":  ("DEEP_DROP_CONFIRM_DROP_MIN", float, "0.25"),
    "deep_drop_confirm_min_vol_spike": ("DEEP_DROP_CONFIRM_MIN_VOL_SPIKE", float, "25"),
    "deep_drop_confirm_min_buy_ratio": ("DEEP_DROP_CONFIRM_MIN_BUY_RATIO", float, "0.60"),
    "live_continuation_risk_enabled": ("LIVE_CONTINUATION_RISK_ENABLED", bool, "false"),
    "live_continuous_fall_mode": ("LIVE_CONTINUOUS_FALL_MODE", str, "observe"),
    "live_anchor_bounce_mode": ("LIVE_ANCHOR_BOUNCE_MODE", str, "observe"),
    "live_deep_drop_oi_mode": ("LIVE_DEEP_DROP_OI_MODE", str, "observe"),
    "live_continuation_risk_drop24_min": ("LIVE_CONTINUATION_RISK_DROP24_MIN", float, "0.10"),
    "live_continuation_risk_oi24_min": ("LIVE_CONTINUATION_RISK_OI24_MIN", float, "0.05"),
    "live_continuation_risk_anchor_bounce_max": ("LIVE_CONTINUATION_RISK_ANCHOR_BOUNCE_MAX", float, "0.018"),
    "live_continuation_risk_max_age_s": ("LIVE_CONTINUATION_RISK_MAX_AGE_S", float, "1800"),
    "live_entry_quality_mode": ("LIVE_ENTRY_QUALITY_MODE", str, "observe"),
    "live_entry_quality_dump_min": ("LIVE_ENTRY_QUALITY_DUMP_MIN", float, "0.05"),
    "live_entry_quality_score_min": ("LIVE_ENTRY_QUALITY_SCORE_MIN", int, "3"),
    "left_near_miss_enabled": ("LEFT_NEAR_MISS_ENABLED", bool, "false"),
    "left_near_miss_vol_min": ("LEFT_NEAR_MISS_VOL_MIN", float, "12.0"),
    "left_near_miss_depth_min": ("LEFT_NEAR_MISS_DEPTH_MIN", float, "0.012"),
    "live_followup_range_enabled": ("LIVE_FOLLOWUP_RANGE_ENABLED", bool, "true"),
    "live_followup_range_hours": ("LIVE_FOLLOWUP_RANGE_HOURS", float, "24"),
    "live_followup_range_max_pos": ("LIVE_FOLLOWUP_RANGE_MAX_POS", float, "0.35"),
    "live_reentry_drop_enabled": ("LIVE_REENTRY_DROP_ENABLED", bool, "true"),
    "live_reentry_drop_hours": ("LIVE_REENTRY_DROP_HOURS", float, "6"),
    "live_reentry_drop_min": ("LIVE_REENTRY_DROP_MIN", float, "0.05"),
    "flush_skip_volume_shrink_enabled": ("FLUSH_SKIP_VOLUME_SHRINK_ENABLED", bool, "true"),
    "same_symbol_stack_enabled":   ("SAME_SYMBOL_STACK_ENABLED",  bool,  "false"),
    "stack_require_activated_enabled": ("STACK_REQUIRE_ACTIVATED_ENABLED", bool, "true"),
    "stack_exception_min_vol_spike": ("STACK_EXCEPTION_MIN_VOL_SPIKE", float, "80"),

    # ── 微峰早期止盈 (Micro Peak TP) ────────────────────────────────
    # 浮盈 ≥1.5% 后从峰值回撤 ≥1.8% 全平；默认不限时，峰值 ≥6% 交斜率追踪
    "micro_peak_tp_enabled":       ("MICRO_PEAK_TP_ENABLED",      bool,  "true"),
    "micro_peak_tp_window_min":    ("MICRO_PEAK_TP_WINDOW_MIN",   int,   "0"),
    "micro_peak_tp_min_peak_pct":  ("MICRO_PEAK_TP_MIN_PEAK_PCT", float, "0.015"),
    "micro_peak_tp_drawdown_pct":  ("MICRO_PEAK_TP_DRAWDOWN_PCT", float, "0.018"),
    "micro_peak_trail_handoff_pct": ("MICRO_PEAK_TRAIL_HANDOFF_PCT", float, "0.06"),
    "stale_partial_enabled":       ("STALE_PARTIAL_ENABLED",      bool,  "true"),
    "stale_partial_window_min":    ("STALE_PARTIAL_WINDOW_MIN",   int,   "60"),
    "stale_partial_peak_pct":      ("STALE_PARTIAL_PEAK_PCT",     float, "0.02"),

    # ── R19 hardcd6h：抄底机制（仅作用 R45 抄底路径）──
    # ① W 底（5min K 线双底）仓位放大器
    "double_bottom_5m_enabled":    ("DOUBLE_BOTTOM_5M_ENABLED",   bool,  "false"),
    "db_hard_gate":                ("DB_HARD_GATE",               bool,  "false"),
    "db_size_boost_mult":          ("DB_SIZE_BOOST_MULT",         float, "2.0"),
    "db_low_tol":                  ("DB_LOW_TOL",                 float, "0.015"),
    "db_neckline_min":             ("DB_NECKLINE_MIN",            float, "0.01"),
    "db_max_bars":                 ("DB_MAX_BARS",                int,   "8"),
    # ③ 绝对硬冷却：同币亏损后强制拉黑 N 毫秒（0=禁用）
    "hard_cooldown_ms":            ("HARD_COOLDOWN_MS",           int,   "0"),
    # 手动持仓白名单（逗号分隔 symbol；bot 完全不接管/不止损/不告警，仅 /positions 展示）
    "manual_hold_symbols":         ("MANUAL_HOLD_SYMBOLS",        str,   ""),
    "manual_hold_trail_enabled":   ("MANUAL_HOLD_TRAIL_ENABLED",  bool,  "true"),
    "manual_hold_trail_start_pct": ("MANUAL_HOLD_TRAIL_START_PCT", float, "0.06"),
    # W底深跌封顶（仅作用 R45 抄底 W 底放大路径）：个币 24h 跌超此值不放大仓位（0=不限）
    "db_boost_max_drop24":            ("DB_BOOST_MAX_DROP24",            float, "0.0"),
    # 注：相对强度/慢磨/缓跌带/广度/时段/中段回撤 六门已下线，统一由 core/market_regime 大盘状态模块承接
    # ── BTC 辅助 R45（移植自 backtest_yc4 v2_liq_mid）：BTC 下杀开窗→山寨跟跌+右脚反弹才放行 ──
    "btc_r45_assist_enabled":             ("BTC_R45_ASSIST_ENABLED",             bool,  "false"),
    "btc_r45_assist_window_ms":           ("BTC_R45_ASSIST_WINDOW_MS",           int,   "480000"),
    "btc_r45_assist_alt_drop_min":        ("BTC_R45_ASSIST_ALT_DROP_MIN",        float, "0.02"),
    "btc_r45_assist_right_bounce_min":    ("BTC_R45_ASSIST_RIGHT_BOUNCE_MIN",    float, "0.003"),
    "btc_r45_assist_buy_ratio_min":       ("BTC_R45_ASSIST_BUY_RATIO_MIN",       float, "0.0"),
    "btc_r45_assist_a_min":               ("BTC_R45_ASSIST_A_MIN",               float, "0.0"),
    "btc_r45_assist_vol_spike_min":       ("BTC_R45_ASSIST_VOL_SPIKE_MIN",       float, "0.0"),
    "btc_r45_assist_hard_stop_pct":       ("BTC_R45_ASSIST_HARD_STOP_PCT",       float, "0.03"),
    "btc_r45_assist_peak_tp_enabled":     ("BTC_R45_ASSIST_PEAK_TP_ENABLED",     bool,  "true"),
    "btc_r45_assist_peak_tp_min_peak_pct":("BTC_R45_ASSIST_PEAK_TP_MIN_PEAK_PCT",float, "0.02"),
    "btc_r45_assist_peak_tp_drawdown_pct":("BTC_R45_ASSIST_PEAK_TP_DRAWDOWN_PCT",float, "0.015"),
    "dual_btc_drop_min":                  ("DUAL_BTC_DROP_MIN",                  float, "0.30"),
    # ── BTC 辅助·独立强信号旁路（无 BTC 窗口时，仅放行山寨自身极端单）──
    "btc_r45_independent_strong_enabled":       ("BTC_R45_INDEPENDENT_STRONG_ENABLED",       bool,  "false"),
    "btc_r45_independent_strong_vol24_min":     ("BTC_R45_INDEPENDENT_STRONG_VOL24_MIN",     float, "50000000"),
    "btc_r45_independent_strong_drop24_min":    ("BTC_R45_INDEPENDENT_STRONG_DROP24_MIN",    float, "0.20"),
    "btc_r45_independent_strong_drop24_max":    ("BTC_R45_INDEPENDENT_STRONG_DROP24_MAX",    float, "0.40"),
    "btc_r45_independent_strong_a_min":         ("BTC_R45_INDEPENDENT_STRONG_A_MIN",         float, "9.0"),
    "btc_r45_independent_strong_buy_ratio_min": ("BTC_R45_INDEPENDENT_STRONG_BUY_RATIO_MIN", float, "0.62"),
    "btc_r45_independent_strong_vol_spike_min": ("BTC_R45_INDEPENDENT_STRONG_VOL_SPIKE_MIN", float, "25.0"),

}


@dataclass
class Config:
    def __getattr__(self, name: str):
        legacy = _CANONICAL_ATTR_TO_LEGACY.get(name)
        if legacy:
            return object.__getattribute__(self, legacy)
        raise AttributeError(name)

    def __setattr__(self, name: str, value) -> None:
        object.__setattr__(self, _CANONICAL_ATTR_TO_LEGACY.get(name, name), value)

    # Startup-only: changes require an explicitly approved main-process restart.
    # QUALITY_PRICE filters original R45 confirmations; it cannot add entries.
    live_confirmation_policy: str = field(default_factory=lambda: os.getenv("LIVE_CONFIRMATION_POLICY", "LEGACY"))
    # Startup-only: the producer and the execution guard must switch together.
    live_r45_entry_source: str = field(default_factory=lambda: os.getenv("LIVE_R45_ENTRY_SOURCE", "legacy").strip().lower())
    live_r45_fourth_margin_cap_usdt: float = field(
        default_factory=lambda: _env_float("LIVE_R45_FOURTH_MARGIN_CAP_USDT", "0")
    )
    radar_fourth_shadow_enabled: bool = field(
        default_factory=lambda: _env_bool("RADAR_FOURTH_SHADOW_ENABLED", "false")
    )
    live_confirmation_filter_enabled: bool = field(default_factory=lambda: _env_bool("LIVE_CONFIRMATION_FILTER_ENABLED", "true"))  # [HOT] added-filter rollback only
    live_confirmation_max_push_ratio: float = field(default_factory=lambda: _env_float("LIVE_CONFIRMATION_MAX_PUSH_RATIO", "0.5"))
    live_confirmation_reclaim_ratio: float = field(default_factory=lambda: _env_float("LIVE_CONFIRMATION_RECLAIM_RATIO", "0.002"))

    # ── 交易所（重启生效）─────────────────────────────────────
    api_key:    str = field(default_factory=lambda: os.getenv("BINANCE_API_KEY", ""))
    api_secret: str = field(default_factory=lambda: os.getenv("BINANCE_API_SECRET", ""))
    use_testnet: bool = field(default_factory=lambda: _env_bool("USE_TESTNET", "true"))
    binance_hedge_mode: bool = field(
        default_factory=lambda: _env_bool("BINANCE_HEDGE_MODE", "false")
    )

    # ── Telegram（重启生效）────────────────────────────────────
    tg_bot_token: str = field(default_factory=lambda: os.getenv("TELEGRAM_BOT_TOKEN", ""))
    tg_chat_id:   str = field(default_factory=lambda: os.getenv("TELEGRAM_CHAT_ID", ""))
    # 指令授权主体与消息投递 chat 分离；群聊场景必须显式填操作员 user id。
    tg_user_id:   str = field(default_factory=lambda: os.getenv(
        "TELEGRAM_USER_ID", os.getenv("TELEGRAM_CHAT_ID", "")
    ))

    # ── 影子模式（重启生效）────────────────────────────────────
    # 缺省 true=模拟；要实盘必须在 .env 显式 PAPER_TRADING_ENABLED=false 或 DRY_RUN=false。
    dry_run: bool = field(default_factory=lambda: _env_bool("PAPER_TRADING_ENABLED", "true"))

    # ── Scanner 参数 ──────────────────────────────────────────
    scan_interval:        int   = field(default_factory=lambda: _env_int("SCAN_INTERVAL", "600"))                    # [HOT] 日线/费率/预热排名刷新，默认 600=10 分钟
    watchlist_size:       int   = field(default_factory=lambda: _env_int("WATCHLIST_SIZE", "50"))                    # [HOT]
    # 双池：预热(守株待兔) + 急跌(突发补位)；总额默认 35+15=50
    dual_pool_enabled:    bool  = field(default_factory=lambda: _env_bool("DUAL_POOL_ENABLED", "true"))             # [HOT]
    warmup_size:          int   = field(default_factory=lambda: _env_int("WARMUP_SIZE", "35"))                      # [HOT]
    warmup_drop24h_min:   float = field(default_factory=lambda: _env_float("WARMUP_DROP24H_MIN", "0"))             # [HOT] 预热池弱跌幅门；0=关闭
    warmup_max_24h_gain:  float = field(default_factory=lambda: _env_float("WARMUP_MAX_24H_GAIN", "0"))           # [HOT] 预热池24h涨幅上限；0=关闭。0.05=涨超5%不进
    warmup_max_90d_range_pos: float = field(
        default_factory=lambda: _env_float("WARMUP_MAX_90D_RANGE_POS", "0")
    )  # [HOT] 预热拒绝90日区间位置>此值；0=关闭。0.60=上沿60%以上视为高位
    crash_size:           int   = field(default_factory=lambda: _env_int("CRASH_SIZE", "15"))                       # [HOT]
    crash_drop_1m:        float = field(default_factory=lambda: _env_float("CRASH_DROP_1M", "0.015"))              # [HOT] 1分钟跌幅阈值（试运行）
    crash_drop_3m:        float = field(default_factory=lambda: _env_float("CRASH_DROP_3M", "0.03"))               # [HOT] 3分钟跌幅阈值（试运行）
    crash_hold_sec:       int   = field(default_factory=lambda: _env_int("CRASH_HOLD_SEC", "900"))                 # [HOT] 急跌名单最短观察秒数
    crash_low_7d_max_gap: float = field(default_factory=lambda: _env_float("CRASH_LOW_7D_MAX_GAP", "0.10"))       # [HOT] 急跌池距7日低上限（0=关闭）
    crash_replace_margin: float = field(default_factory=lambda: _env_float("CRASH_REPLACE_MARGIN", "1.2"))         # [HOT] 新币替换末位需高出的倍数
    radar_exclude_bases:  str   = field(default_factory=lambda: os.getenv("RADAR_EXCLUDE_BASES", "BTC,ETH,BNB,SOL,XRP"))  # [HOT] 不进入雷达双池的基础币
    min_listing_days:     int   = field(default_factory=lambda: _env_int("MIN_LISTING_DAYS", "45"))                 # [HOT] 预热/急跌宇宙最低上市天数；下一轮 scanner 生效
    min_volume_24h:       float = field(default_factory=lambda: _env_float("MIN_VOLUME_24H", "5000000"))             # [HOT]
    drop24h_entry_min:    float = field(default_factory=lambda: _env_float("DROP24H_ENTRY_MIN", "0.06"))            # [HOT]
    drop_cap:             float = field(default_factory=lambda: _env_float("DROP_CAP", "0.50"))                    # [HOT] 信号层+执行层深跌上限（雷达仍可观察）
    atl_threshold:        float = 0.05
    low90d_threshold:     float = 0.03
    low30d_threshold:     float = 0.02
    scan_concurrency:     int   = 5

    # ── 动态窗口（按流动性分层）────────────────────────────────
    window_large:          int   = 90
    window_medium:         int   = 45
    window_small:          int   = 25
    vol_large_threshold:   float = 500_000_000
    vol_medium_threshold:  float = 100_000_000

    # ── R45 状态机 — 微观形态 ─────────────────────────────────
    retrace_min:       float = 0.0005
    retrace_max:       float = 0.015
    min_bounce:        float = 0.006                                                                                 # R45: OPTIMIZED_CFG
    volume_shrink:     float = field(default_factory=lambda: _env_float("VOLUME_SHRINK", "0.45"))                    # [HOT]
    cvd_buy_ratio_min: float = field(default_factory=lambda: _env_float("CVD_BUY_RATIO_MIN", "0.58"))               # [HOT] R45→调优: 0.58
    cooldown_seconds:  int   = field(default_factory=lambda: _env_int("COOLDOWN_SECONDS", "300"))                    # [HOT]

    # ── R45 左脚锚定 ─────────────────────────────────────────
    crash_volume_min:  float = field(default_factory=lambda: _env_float("CRASH_VOLUME_MIN", "15.0"))                 # [HOT] R45→调优: 15.0
    crash_depth_min:   float = field(default_factory=lambda: _env_float("CRASH_DEPTH_MIN", "0.015"))                 # [HOT] 左脚急跌深度 1.5%
    max_rally_from_low: float = field(default_factory=lambda: _env_float("MAX_ENTRY_REBOUND_RATIO", "0.0"))          # [HOT] 防追涨(max_bounce_entry别名); 0=禁用

    # ── R45 左脚锚定 v2：三段锚破处理（修 0.05% 噪声锚破误杀 B2）─────
    anchor_v2_enabled:  bool  = field(default_factory=lambda: _env_bool("ANCHOR_V2_ENABLED", "true"))               # [HOT] 总开关; false=回退旧 0.05% 直接reset
    anchor_break_tol:   float = field(default_factory=lambda: _env_float("ANCHOR_BREAK_TOL", "0.01"))               # [HOT] 容忍带: 破当前锚<此值不reset(1%)
    anchor_break_continue_depth: float = field(default_factory=lambda: _env_float("ANCHOR_BREAK_CONTINUE_DEPTH", "0.03"))  # [HOT] 续跌深度: 累计破原锚≥此值直接reset(3%,真飞刀)
    left_reanchor_enabled: bool = field(default_factory=lambda: _env_bool("LEFT_REANCHOR_ENABLED", "true"))         # [HOT] 容忍带~续跌深度之间是否重锚到新低
    anchor_reanchor_max: int  = field(default_factory=lambda: _env_int("ANCHOR_REANCHOR_MAX", "5"))                 # [HOT] 单episode最大重锚次数(冗余安全阀;真正生效门是3%累计续跌reset)
    anchor_deep_term_enabled: bool = field(default_factory=lambda: _env_bool("ANCHOR_DEEP_TERM_ENABLED", "true"))  # [HOT] 累计破深时叠加 reclaim+hold 终止门，为真则暂不 deep reset
    anchor_deep_reclaim_min: float = field(default_factory=lambda: _env_float("ANCHOR_DEEP_RECLAIM_MIN", "0.005"))  # [HOT] 终止门: 3s收复幅度下限(0.5%)
    anchor_deep_hold_sec: float = field(default_factory=lambda: _env_float("ANCHOR_DEEP_HOLD_SEC", "10"))           # [HOT] 终止门: episode_low 后持住秒数

    # ── 影子出场双边成本（R45/雷达影子模拟共用）──
    shadow_exit_cost_roundtrip: float = field(default_factory=lambda: _env_float(
        "SHADOW_EXIT_COST_ROUNDTRIP",
        os.getenv("V_SHADOW_COST_ROUNDTRIP", "0.003"),
    ))  # [HOT] 双边成本；优先新键，缺省回落旧键

    flush_bounce_min:      float = 0.006                                                                                 # 深跌+暴力反弹跳过 W底缩量门的反弹下限（原 v_bounce_min；V反入场已移除）

    # ── 真钱入场门（默认：认砸 + 挡加多；旧 A/B 分只记账）──
    live_a_min:                float = field(default_factory=lambda: _env_float("LIVE_A_MIN", "4.5"))               # [HOT] 仅 LIVE_ABS_SCORE_GATE=true 时挡
    live_b_min:                float = field(default_factory=lambda: _env_float("LIVE_B_MIN", "0.40"))              # [HOT] 仅 LIVE_ABS_SCORE_GATE=true 时挡
    live_abs_require_pre_left: bool  = field(default_factory=lambda: _env_bool("LIVE_ABS_REQUIRE_PRE_LEFT", "true"))  # [HOT]
    live_abs_skip_on_trap:     bool  = field(default_factory=lambda: _env_bool("LIVE_ABS_SKIP_ON_TRAP", "true"))   # [HOT]
    live_deep_drop_a_min:      float = field(default_factory=lambda: _env_float("LIVE_DEEP_DROP_A_MIN", "5.0"))    # [HOT]
    live_stack_exception_a_min: float = field(default_factory=lambda: _env_float("LIVE_STACK_EXCEPTION_A_MIN", "5.0"))  # [HOT]
    live_abs_use_amp_strict:   bool  = field(default_factory=lambda: _env_bool("LIVE_ABS_USE_AMP_STRICT", "true"))  # [HOT]
    live_amp_strict_min:       float = field(default_factory=lambda: _env_float("LIVE_AMP_STRICT_MIN", "0.10"))    # [HOT] amp≥10% 才抬 A/B（仅 score_gate）
    live_amp_strict_episode_min: float = field(default_factory=lambda: _env_float("LIVE_AMP_STRICT_EPISODE_MIN", "0.20"))  # [HOT] 3m amp≥20% 才锁存整轮严格 episode
    live_amp_strict_a_min:     float = field(default_factory=lambda: _env_float("LIVE_AMP_STRICT_A_MIN", "6.0"))  # [HOT]
    live_amp_strict_b_min:     float = field(default_factory=lambda: _env_float("LIVE_AMP_STRICT_B_MIN", "0.55")) # [HOT]
    live_amp_strict_window_sec: int = field(default_factory=lambda: _env_int("LIVE_AMP_STRICT_WINDOW_SEC", "180"))  # [HOT] 高振幅回看窗；命中后锁存整轮瀑布，不绑 discovery
    live_amp_strict_new_foot_drop: float = field(default_factory=lambda: _env_float("LIVE_AMP_STRICT_NEW_FOOT_DROP", "0.05"))  # [HOT] 候选发射后新脚须再低5%
    live_amp_strict_max_entries: int = field(default_factory=lambda: _env_int("LIVE_AMP_STRICT_MAX_ENTRIES", "2"))  # [HOT] 单次急跌真实成交开仓上限
    live_amp_strict_unlock_sec: int = field(default_factory=lambda: _env_int("LIVE_AMP_STRICT_UNLOCK_SEC", "86400"))  # [HOT] 锁存/最后平仓起满此时长才解禁；0=旧的10%恢复结束
    live_abs_skip_confirm_hold: bool = field(default_factory=lambda: _env_bool("LIVE_ABS_SKIP_CONFIRM_HOLD", "true"))  # [HOT] 右脚过门后跳过 3s 确认扛住
    live_abs_skip_shrink_gate: bool = field(default_factory=lambda: _env_bool("LIVE_ABS_SKIP_SHRINK_GATE", "true"))  # [HOT] 缩量只进 B，不再硬拦
    live_abs_skip_buy_ratio_gate: bool = field(default_factory=lambda: _env_bool("LIVE_ABS_SKIP_BUY_RATIO_GATE", "true"))  # [HOT] 窗口买盘只进 B，不再砍 58%
    live_abs_score_gate: bool = field(default_factory=lambda: _env_bool("LIVE_ABS_SCORE_GATE", "false"))  # [HOT] false=A/B数字不当门
    live_reject_adding_longs: bool = field(default_factory=lambda: _env_bool("LIVE_REJECT_ADDING_LONGS", "true"))  # [HOT] 账户24h仍加多则拒
    live_adding_longs_max_age_s: float = field(default_factory=lambda: _env_float("LIVE_ADDING_LONGS_MAX_AGE_S", "1800"))  # [HOT] 拥挤缓存过期则放过
    live_breadth_gate_enabled: bool = field(default_factory=lambda: _env_bool("LIVE_BREADTH_GATE_ENABLED", "true"))  # [HOT] 24h跌幅广度超阈值则拒新开仓
    live_breadth_max_down_ratio: float = field(default_factory=lambda: _env_float("LIVE_BREADTH_MAX_DOWN_RATIO", "0.60"))  # [HOT] 严格大于此值才进入收绿回合
    live_breadth_release_ratio: float = field(default_factory=lambda: _env_float("LIVE_BREADTH_RELEASE_RATIO", "0.50"))  # [HOT] 回到此值及以下才结束回合并清锚
    live_breadth_step_pct: float = field(default_factory=lambda: _env_float("LIVE_BREADTH_STEP_PCT", "0.05"))  # [HOT] 回合内每一笔须比上一信号价再低这么多
    live_breadth_max_age_s: float = field(default_factory=lambda: _env_float("LIVE_BREADTH_MAX_AGE_S", "180"))  # [HOT] 广度快照超过此秒数则放过

    # ── R45 反弹速度 & 右脚抬高 ──────────────────────────────
    bounce_speed_min:  float = field(default_factory=lambda: _env_float("BOUNCE_SPEED_MIN", "0.0025"))               # [HOT]
    right_raise_min:   float = field(default_factory=lambda: _env_float("RIGHT_RAISE_MIN", "0.002"))                 # [HOT]

    # ── R45 日线新低过滤 ─────────────────────────────────────
    daily_new_low_filter:     bool = field(default_factory=lambda: _env_bool("DAILY_NEW_LOW_FILTER", "true"))         # [HOT] R45: 日线新低过滤开关
    daily_new_low_days:       int  = field(default_factory=lambda: _env_int("DAILY_NEW_LOW_DAYS", "7"))               # [HOT] R45: 新低回看天数（reload 后下一轮 scanner 刷新生效）
    daily_new_low_tolerance:  float = field(default_factory=lambda: _env_float("DAILY_NEW_LOW_TOLERANCE", "0.05"))    # [HOT] R45: 距7日新低容差
    low_7d_elevated_ratio: float = field(
        default_factory=lambda: _env_float("LOW_7D_ELEVATED_RATIO", "1.4")
    )  # [HOT] low_7d/low_90d 超过此值视为「高位7日低」；0=关闭抬升惩罚
    low_7d_elevated_near_low30_max_gap: float = field(
        default_factory=lambda: _env_float(
            "LOW_7D_ELEVATED_NEAR_LOW30_MAX_GAP", "0.08"
        )
    )  # [HOT] 抬升时现价距 low_30d 上限；0=关闭近30日低要求

    # ── R45 MA20 趋势惩罚 ────────────────────────────────────
    ma20_penalty:      float = field(default_factory=lambda: _env_float("MA20_PENALTY", "0"))                        # [HOT] 调优版: 关闭MA20惩罚

    # ── Executor 执行参数 ─────────────────────────────────────
    leverage:             int   = field(default_factory=lambda: _env_int("LEVERAGE", "10"))                          # [HOT]
    position_size_usdt:   float = field(default_factory=lambda: _env_float("R45_MARGIN_BUDGET_USDT", "3"))           # [HOT]
    max_positions:        int   = field(default_factory=lambda: _env_int("MAX_POSITIONS", "30"))                     # [HOT] R45→调优: 30
    # 币安 USDT-M 永续合约手续费率（VIP0: taker 0.05%, maker 0.02%）
    # 用于 PnL 精算与连亏统计；若使用 BNB 抵扣 10% 可相应下调
    taker_fee_rate:       float = field(default_factory=lambda: _env_float("TAKER_FEE_RATE", "0.0005"))


    # ── R45 风控 — 保证金模式（开仓前 set_margin_mode）──────────
    margin_mode:              str   = field(default_factory=lambda: os.getenv("MARGIN_MODE", "cross").strip().lower())  # [HOT] cross=全仓 isolated=逐仓
    hard_stop_pct:            float = field(default_factory=lambda: _env_float("HARD_STOP_PCT", "0.03"))             # [HOT] R45 静态回退值
    unarmed_hard_stop_window_min: float = field(default_factory=lambda: _env_float("UNARMED_HARD_STOP_WINDOW_MIN", "30"))  # [HOT] 未武装满 N 分钟收到 HARD_STOP_PCT；0=不收
    dynamic_hard_stop:        bool  = True                                                                           # R45: 启用 ATR 动态硬止损
    dhs_atr_mult:             float = field(default_factory=lambda: _env_float("DHS_ATR_MULT", "2.3"))               # [HOT] R53(v15a): 2.0→2.3 放宽 ATR 倍数，降低噪声硬损
    dhs_floor_pct:            float = field(default_factory=lambda: _env_float("DHS_FLOOR_PCT", "0.035"))            # [HOT] R53(v15a): 0.03→0.035 地板上移 0.5pct
    dhs_cap_pct:              float = field(default_factory=lambda: _env_float("DHS_CAP_PCT", "0.06"))               # [HOT] R53(v15a): 0.05→0.06 天花板上移，容忍更大 drawdown

    # ── R45 风控 — 追踪止损 ──────────────────────────────────
    trailing_activation_pct:    float = field(default_factory=lambda: _env_float("TRAILING_ACTIVATION_PCT", "0.02"))  # [HOT] R53(v15a): 0.0→0.02，浮盈 2% 才激活移动止损，抑制顶部反复打损
    trailing_atr_mult:          float = 1.5                                                                          # R45: atr_mult
    trailing_min_pct:           float = field(default_factory=lambda: _env_float("TRAILING_MIN_PCT", "0.03"))        # [HOT]
    trailing_max_pct:           float = field(default_factory=lambda: _env_float("TRAILING_MAX_PCT", "0.20"))        # [HOT]
    trailing_update_native_pct: float = field(default_factory=lambda: _env_float("TRAILING_UPDATE_NATIVE_PCT", "0.003"))  # [HOT]

    # ── R45 风控 — 盈利管理 ──────────────────────────────────
    profit_lock_pct:      float = field(default_factory=lambda: _env_float("PROFIT_LOCK_PCT", "0.10"))              # [HOT] 峰值浮盈达此值开始锁利润
    profit_lock_keep:     float = field(default_factory=lambda: _env_float("PROFIT_LOCK_KEEP", "0.50"))             # [HOT] 锁住峰值利润的比例
    auto_partial_enabled: bool  = field(default_factory=lambda: _env_bool("AUTO_PARTIAL_ENABLED", "true"))          # [HOT] 自动半仓
    auto_partial_peak_pct: float = field(default_factory=lambda: _env_float("AUTO_PARTIAL_PEAK_PCT", "0.12"))       # [HOT] 峰值浮盈门槛
    auto_partial_drawdown_pct: float = field(default_factory=lambda: _env_float("AUTO_PARTIAL_DRAWDOWN_PCT", "0.05"))  # [HOT] 从峰值回撤
    auto_partial_ratio:   float = field(default_factory=lambda: _env_float("AUTO_PARTIAL_RATIO", "0.5"))            # [HOT] 减仓比例
    profit_trail_at_100_pct: float = field(default_factory=lambda: _env_float("PROFIT_TRAIL_AT_100_PCT", "0.16"))   # [HOT] 峰值+100%时从高点回撤；与 min 组成直线
    profit_trail_atr_cap: float = field(default_factory=lambda: _env_float("PROFIT_TRAIL_ATR_CAP", "0.06"))         # [HOT] 仓上 ATR 基数上限

    # ── 微峰早期止盈 (Micro Peak TP) ─────────────────────────────
    # 默认不限时；1.5% 武装、回撤 1.8% 全平，峰值 6% 后交给斜率追踪
    micro_peak_tp_enabled:     bool  = field(default_factory=lambda: _env_bool("MICRO_PEAK_TP_ENABLED", "true"))     # [HOT] 开关
    micro_peak_tp_window_min:  int   = field(default_factory=lambda: _env_int("MICRO_PEAK_TP_WINDOW_MIN", "0"))      # [HOT] 0=不限时；>0=入场后 N 分钟内有效
    micro_peak_tp_min_peak_pct:float = field(default_factory=lambda: _env_float("MICRO_PEAK_TP_MIN_PEAK_PCT", "0.015"))# [HOT] 浮盈峰值阈值（armed 触发条件）
    micro_peak_tp_drawdown_pct:float = field(default_factory=lambda: _env_float("MICRO_PEAK_TP_DRAWDOWN_PCT", "0.018"))# [HOT] 从峰值回撤多少触发平仓
    micro_peak_trail_handoff_pct: float = field(default_factory=lambda: _env_float("MICRO_PEAK_TRAIL_HANDOFF_PCT", "0.06"))  # [HOT] 峰值达此值微峰放手、走斜率追踪
    stale_partial_enabled:     bool  = field(default_factory=lambda: _env_bool("STALE_PARTIAL_ENABLED", "true"))     # [HOT] 超时未弹到门槛则减半仓
    stale_partial_window_min:  float = field(default_factory=lambda: _env_float("STALE_PARTIAL_WINDOW_MIN", "60"))   # [HOT] 超时分钟数
    stale_partial_peak_pct:    float = field(default_factory=lambda: _env_float("STALE_PARTIAL_PEAK_PCT", "0.02"))   # [HOT] 这段时间峰值须达到，否则减半

    # ── R19 hardcd6h：抄底机制（仅作用 R45 抄底路径）────────────
    # 注：相对强度门已下线，改由 core/market_regime 大盘状态模块以连续风险分承接。
    # ② W 底（5min K 线双底反转）仓位放大器：命中 W 底则 position_mult ×db_size_boost_mult。
    #   db_hard_gate=false → 只放大不拒绝非 W 底单（保留全部成交）。
    double_bottom_5m_enabled:  bool  = field(default_factory=lambda: _env_bool("DOUBLE_BOTTOM_5M_ENABLED", "false"))    # [HOT] ② 总开关
    db_hard_gate:              bool  = field(default_factory=lambda: _env_bool("DB_HARD_GATE", "false"))                # [HOT] ② true=非 W 底直接拒；false=只打标记放大
    db_size_boost_mult:        float = field(default_factory=lambda: _env_float("DB_SIZE_BOOST_MULT", "2.0"))           # [HOT] ② W 底仓位放大倍数
    db_low_tol:                float = field(default_factory=lambda: _env_float("DB_LOW_TOL", "0.015"))                 # [HOT] ② 两底价格容差（1.5%）
    db_neckline_min:           float = field(default_factory=lambda: _env_float("DB_NECKLINE_MIN", "0.01"))             # [HOT] ② 颈线相对底部最小抬升（1%）
    db_max_bars:               int   = field(default_factory=lambda: _env_int("DB_MAX_BARS", "8"))                      # [HOT] ② 两底之间最多 N 根 5min bar
    # ③ 绝对硬冷却：任何亏损平仓后，同币 N 毫秒内绝对禁开（无评分豁免）。0=禁用。
    hard_cooldown_ms:          int   = field(default_factory=lambda: _env_int("HARD_COOLDOWN_MS", "0"))                 # [HOT] ③ 硬冷却时长（毫秒，21600000=6h）
    # 手动持仓白名单：逗号分隔（"BTC/USDT:USDT,ETH/USDT:USDT" 或简写 "BTC,ETH"）。
    # 命中 symbol：recover 不接管、orphan 不告警、R45 风控退出。
    # 另有独立保本/追踪/半仓：总开关 MANUAL_HOLD_TRAIL_ENABLED，每笔要在网页点「开追踪」。
    # 一点开从入场-start% 起挂保护并只上移；不在 +2% 强行保本。不含微峰。
    # Telegram 手动成交还会写入 data/manual_hold_extra.json，与本字段合并。
    manual_hold_symbols:       str   = field(default_factory=lambda: os.getenv("MANUAL_HOLD_SYMBOLS", "").strip())     # [HOT]
    manual_hold_trail_enabled: bool  = field(default_factory=lambda: _env_bool("MANUAL_HOLD_TRAIL_ENABLED", "true"))  # [HOT] 手动仓追踪功能总开关；每笔还要网页点开
    manual_hold_trail_start_pct: float = field(default_factory=lambda: _env_float("MANUAL_HOLD_TRAIL_START_PCT", "0.06"))  # [HOT] 一点开先挂在入场下方 6%

    # ── R45 风控 — 贤者时间 & 动态小黑屋 ─────────────────────
    post_hs_guard_ms:     int   = field(default_factory=lambda: _env_int("POST_HS_GUARD_MS", "7200000"))             # [HOT] R45: 硬止后 2 小时保护
    post_hs_vol_mult:     float = field(default_factory=lambda: _env_float("POST_HS_VOL_MULT", "2.0"))              # [HOT] R45: 保护期量能 x2
    cb_losses:            int   = field(default_factory=lambda: _env_int("CB_LOSSES", "4"))                          # [HOT] R45→调优: 连亏 4 次触发小黑屋
    cb_cooldown_ms:       int   = field(default_factory=lambda: _env_int("CB_COOLDOWN_MS", "86400000"))              # [HOT] R45: 小黑屋 24 小时

    # ── 同币再开仓限制（防止闪崩中"追涨"/反复打止损）───────────
    reentry_stack_enabled:   bool  = field(default_factory=lambda: _env_bool("REENTRY_STACK_ENABLED", "true"))      # [HOT] 36h 内亏≥阈值加档
    reentry_stack_window_h:  float = field(default_factory=lambda: _env_float("REENTRY_STACK_WINDOW_H", "36"))     # [HOT] 加档窗口（小时）
    reentry_stack_loss_pct:  float = field(default_factory=lambda: _env_float("REENTRY_STACK_LOSS_PCT", "0.02"))   # [HOT] 价格亏损≥此值才加档（0.02=2%）
    reentry_stack_max_tier:  int   = field(default_factory=lambda: _env_int("REENTRY_STACK_MAX_TIER", "4"))        # [HOT] 最多加到几档
    reentry_stack_a:         str   = field(default_factory=lambda: _env_raw("REENTRY_STACK_A", "5.0,5.5,6.0,6.5"))  # [HOT] 1-4 档 A
    reentry_stack_b:         str   = field(default_factory=lambda: _env_raw("REENTRY_STACK_B", "0.50,0.55,0.60,0.65"))  # [HOT] 1-4 档 B

    # ── 开仓瞬间盘口健康检查（方案 B：下单前实时 spread/vol）───
    entry_spread_max:        float = field(default_factory=lambda: _env_float("ENTRY_SPREAD_MAX", "0.03"))          # [HOT] 开仓瞬间价差 > 此值则拒绝，0=不启用
    entry_volume_min:        float = field(default_factory=lambda: _env_float("ENTRY_VOLUME_MIN", "100000"))        # [HOT] 开仓瞬间 24h 成交额 < 此值(U)则拒绝，0=不启用

    # ── 快速小黑屋（方案 D：短时连亏快速锁仓）──────────────────
    quick_cb_window_sec:     int   = field(default_factory=lambda: _env_int("QUICK_CB_WINDOW_SEC", "3600"))         # [HOT] 快速小黑屋检查窗口(秒)，默认 1h
    quick_cb_threshold:      int   = field(default_factory=lambda: _env_int("QUICK_CB_THRESHOLD", "2"))             # [HOT] 窗口内止损次数达到此值即锁仓，0=不启用
    quick_cb_cooldown_sec:   int   = field(default_factory=lambda: _env_int("QUICK_CB_COOLDOWN_SEC", "7200"))       # [HOT] 快速小黑屋锁定时长(秒)，默认 2h

    risk_poll_interval:   float = 0.5

    # ── BTC / 全场观察（不参与开仓准入）────────────────────────
    market_check_interval:  int   = 300

    # ── 影子度量 + 软门改造（重构阶段一）─────────────────────────
    # shadow_enabled：在决策点(信号发射)记录候选/拒因/分项/上下文到 SQLite，由打标协程盖前向收益。纯度量、不涉及交易。
    shadow_enabled:         bool  = field(default_factory=lambda: _env_bool("RESEARCH_TELEMETRY_ENABLED", "true")) # [HOT] 研究度量总开关
    # 微观研究完全旁路：默认关闭；实际池复用 Engine 成交流，影子独有币最多增加 15 个轻量订阅。
    research_microstructure_enabled: bool = field(
        default_factory=lambda: _env_bool("RESEARCH_MICROSTRUCTURE_ENABLED", "false")
    )
    research_microstructure_shadow_only_enabled: bool = field(
        default_factory=lambda: _env_bool(
            "RESEARCH_MICROSTRUCTURE_SHADOW_ONLY_ENABLED", "false"
        )
    )
    research_microstructure_bucket_duration_s: int = field(
        default_factory=lambda: _env_int(
            "RESEARCH_MICROSTRUCTURE_BUCKET_DURATION_S", "1"
        )
    )
    research_microstructure_frame_interval_s: int = field(
        default_factory=lambda: _env_int(
            "RESEARCH_MICROSTRUCTURE_FRAME_INTERVAL_S", "120"
        )
    )
    research_microstructure_periodic_enabled: bool = field(
        default_factory=lambda: _env_bool(
            "RESEARCH_MICROSTRUCTURE_PERIODIC_ENABLED", "true"
        )
    )  # [HOT] false=不写周期帧；事件帧/1s 桶仍采集，不进开单门
    research_microstructure_periodic_retention_days: int = field(
        default_factory=lambda: _env_int(
            "RESEARCH_MICROSTRUCTURE_PERIODIC_RETENTION_DAYS", "14"
        )
    )
    research_microstructure_db_max_bytes: int = field(
        default_factory=lambda: _env_int(
            "RESEARCH_MICROSTRUCTURE_DB_MAX_BYTES", "4294967296"
        )
    )
    research_write_queue_max: int = field(
        default_factory=lambda: _env_int("RESEARCH_WRITE_QUEUE_MAX", "20000")
    )
    research_wall_ledger_enabled: bool = field(
        default_factory=lambda: _env_bool("RESEARCH_WALL_LEDGER_ENABLED", "true")
    )  # [HOT] 挂单墙研究旁路；false=停订盘口、不再写 wall_events，不进开单门
    research_wall_ledger_warmup_top: int = field(
        default_factory=lambda: _env_int("RESEARCH_WALL_LEDGER_WARMUP_TOP", "12")
    )  # [HOT] 仅控制墙的预热覆盖预算；与雷达 WARMUP_SIZE 解耦
    # R45 W底微观门。默认关闭/observe；启用和值完全由既有 .env 决定。
    # 这些字段参与开仓拒因，因此不能只留在 .env 而不进入 Config。
    micro_input_valid_gate_enabled: bool = field(
        default_factory=lambda: _env_bool("MICRO_INPUT_VALID_GATE_ENABLED", "false")
    )
    micro_input_valid_gate_mode: str = field(
        default_factory=lambda: _env_raw("MICRO_INPUT_VALID_GATE_MODE", "observe").strip()
    )
    micro_flow5_gate_enabled: bool = field(
        default_factory=lambda: _env_bool("MICRO_FLOW5_GATE_ENABLED", "false")
    )
    micro_flow5_gate_mode: str = field(
        default_factory=lambda: _env_raw("MICRO_FLOW5_GATE_MODE", "observe").strip()
    )
    micro_fake_flip_gate_enabled: bool = field(
        default_factory=lambda: _env_bool("MICRO_FAKE_FLIP_GATE_ENABLED", "false")
    )
    micro_fake_flip_gate_mode: str = field(
        default_factory=lambda: _env_raw("MICRO_FAKE_FLIP_GATE_MODE", "observe").strip()
    )
    flow5_buy_min: float = field(
        default_factory=lambda: _env_float("FLOW5_BUY_MIN", "0.70")
    )
    flow5_imb_min: float = field(
        default_factory=lambda: _env_float("FLOW5_IMB_MIN", "0.30")
    )
    fake_flip_buy60_max: float = field(
        default_factory=lambda: _env_float("FAKE_FLIP_BUY60_MAX", "0.40")
    )
    # soft_regime_gate_enabled：把 BTC/大盘相关软门(相对强度/缓跌带/中段回撤/grind慢磨/广度/时段/BTC辅助无窗口)
    #   从"硬拒"改为"记录+放行(不阻断)"。BTC/全场灾难硬熔断也已彻底下线。
    #   置 false 可完全恢复旧硬门行为。
    soft_regime_gate_enabled: bool = field(default_factory=lambda: _env_bool("SOFT_REGIME_GATE_ENABLED", "true"))  # [HOT] 软门总开关

    # ── 重构阶段二：大盘状态 / OI / 信号增强分项 ────────────
    # 仓位乘数硬上限：regime×W底放大 等叠乘后的最终 position_mult 强制 clamp（评分三档加码已移除）。
    # 默认 10.0，兜底叠乘失控。
    position_mult_max:      float = field(default_factory=lambda: _env_float("R45_SIZE_MULTIPLIER_MAX", "10.0"))    # [HOT]
    # OI 数据最长有效期（秒）：超过此值的 OI 视为陈旧，评分侧强制按中性(0)处理，不用旧分持续生效。
    oi_max_age_sec:          int  = field(default_factory=lambda: _env_int("OI_MAX_AGE_SEC", "900"))                # [HOT]
    # 大盘状态模块（合并 相对强度/grind/缓跌带 → 状态标签 + 连续风险分；软门，不硬拒）
    market_regime_enabled:  bool  = field(default_factory=lambda: _env_bool("MARKET_REGIME_ENABLED", "true"))      # [HOT]
    regime_flush_drop_min:  float = field(default_factory=lambda: _env_float("REGIME_FLUSH_DROP_MIN", "0.008"))    # [HOT] BTC实时分钟跌幅≥此值判急跌踩踏
    regime_grind_lookback_h: int  = field(default_factory=lambda: _env_int("REGIME_GRIND_LOOKBACK_H", "168"))     # [HOT]
    regime_grind_drop:      float = field(default_factory=lambda: _env_float("REGIME_GRIND_DROP", "0.05"))         # [HOT]
    regime_grind_flush_24h: float = field(default_factory=lambda: _env_float("REGIME_GRIND_FLUSH_24H", "0.10"))    # [HOT]
    regime_decline_hi:      float = field(default_factory=lambda: _env_float("REGIME_DECLINE_HI", "0.05"))         # [HOT] 缓跌带上沿
    regime_decline_lo:      float = field(default_factory=lambda: _env_float("REGIME_DECLINE_LO", "0.12"))         # [HOT] 缓跌带下沿(深崩转踩踏)
    regime_strong_up:       float = field(default_factory=lambda: _env_float("REGIME_STRONG_UP", "0.03"))          # [HOT] BTC24h≥此值判强势

    # OI 持仓量（⑤）：轮询 fetchOpenInterestHistory，抄底时 OI 下降=去杠杆出清(加分)，OI上升=接飞刀(扣分)
    oi_enabled:             bool  = field(default_factory=lambda: _env_bool("OI_ENABLED", "true"))                 # [HOT]
    oi_poll_sec:            int   = field(default_factory=lambda: _env_int("OI_POLL_SEC", "120"))                  # [HOT] 轮询间隔
    oi_delta_min:           float = field(default_factory=lambda: _env_float("OI_DELTA_MIN", "0.02"))              # [HOT] OI变化判定阈值(2%)

    # 扫单收回 sweep & reclaim（①）：价格插破关键位后 N 秒内收回 → 优质左脚
    sweep_reclaim_enabled:  bool  = field(default_factory=lambda: _env_bool("SWEEP_RECLAIM_ENABLED", "true"))      # [HOT]
    sweep_pierce_min:       float = field(default_factory=lambda: _env_float("SWEEP_PIERCE_MIN", "0.003"))         # [HOT] 插破关键位最小幅度
    sweep_reclaim_sec:      int   = field(default_factory=lambda: _env_int("SWEEP_RECLAIM_SEC", "30"))             # [HOT] 收回时间窗

    # 陷阱识别 trap（②，努力vs结果）：买盘占比高但价格推不动 → 假反弹扣分
    trap_enabled:           bool  = field(default_factory=lambda: _env_bool("TRAP_ENABLED", "true"))               # [HOT]
    trap_effort_ratio:      float = field(default_factory=lambda: _env_float("TRAP_EFFORT_RATIO", "0.68"))         # [HOT] 买盘占比高门槛(努力)
    trap_result_max:        float = field(default_factory=lambda: _env_float("TRAP_RESULT_MAX", "0.001"))          # [HOT] 价格涨幅极小(结果差)

    # 确认扛 N 秒（③）：确认条件须在交易所事件时间上持续 N ms 才发信号（防单笔大单炸假突破）
    confirm_hold_enabled:   bool  = field(default_factory=lambda: _env_bool("CONFIRM_HOLD_ENABLED", "true"))       # [HOT]
    confirm_hold_ms:        int   = field(default_factory=lambda: _env_int("CONFIRM_HOLD_MS", "3000"))             # [HOT] 持续时长(ms)，用事件时间

    # 数据质量（④）：只写 cockpit 观测快照，不存在开关，也不决定是否发信号
    dq_warmup_sec:          int   = field(default_factory=lambda: _env_int("DQ_WARMUP_SEC", "30"))                 # [HOT] 预热时长
    dq_min_ticks:           int   = field(default_factory=lambda: _env_int("DQ_MIN_TICKS", "20"))                  # [HOT] 窗口内最小 tick 数
    dq_max_gap_ms:          int   = field(default_factory=lambda: _env_int("DQ_MAX_GAP_MS", "8000"))               # [HOT] 窗口内最大逐笔间隔(ms)
    dq_max_stale_ms:        int   = field(default_factory=lambda: _env_int("DQ_MAX_STALE_MS", "8000"))             # [HOT] 最近一笔距今最大陈旧(ms)

    # 跨策略组合风险（默认 observe；限额 0=未配置。enforce 才会在执行层挡新开仓）
    portfolio_risk_mode: str = field(
        default_factory=lambda: _env_raw("PORTFOLIO_RISK_MODE", "observe").strip().lower()
    )  # [HOT]
    portfolio_max_worst_loss_usdt: float = field(
        default_factory=lambda: _env_float("PORTFOLIO_MAX_WORST_LOSS_USDT", "0")
    )  # [HOT]
    portfolio_max_symbol_worst_loss_usdt: float = field(
        default_factory=lambda: _env_float("PORTFOLIO_MAX_SYMBOL_WORST_LOSS_USDT", "0")
    )  # [HOT]
    portfolio_burst_window_s: float = field(
        default_factory=lambda: _env_float("PORTFOLIO_BURST_WINDOW_S", "60")
    )  # [HOT]
    portfolio_burst_max_count: float = field(
        default_factory=lambda: _env_float("PORTFOLIO_BURST_MAX_COUNT", "0")
    )  # [HOT]
    portfolio_daily_loss_limit_usdt: float = field(
        default_factory=lambda: _env_float("PORTFOLIO_DAILY_LOSS_LIMIT_USDT", "0")
    )  # [HOT]

    # ── W底深跌封顶（保留：W底放大路径用）：W底放大仅在个币 24h 跌幅 ≤ 此值时生效；0=不限制 ──
    # 注：慢磨/缓跌带/广度/中段回撤 四门已下线，统一由 core/market_regime 大盘状态模块承接。
    db_boost_max_drop24: float = field(default_factory=lambda: _env_float("DB_BOOST_MAX_DROP24", "0.0"))  # [HOT]

    # ── BTC 辅助 R45（移植自 backtest_yc4 v2_liq_mid）：BTC 下杀开窗→山寨跟跌(armed)+右脚反弹(confirmed)才放行 R45 信号 ──
    # 窗口由 market_guard 实时检测 BTC 跌破 60s 高点≥dual_btc_drop_min% 开启；每币 cascade/armed/confirmed 由 engine 跟踪。
    btc_r45_assist_enabled: bool = field(default_factory=lambda: _env_bool("BTC_R45_ASSIST_ENABLED", "false"))  # [HOT] 总开关
    btc_r45_assist_window_ms: int = field(default_factory=lambda: _env_int("BTC_R45_ASSIST_WINDOW_MS", "480000"))  # [HOT] 下杀窗口时长(ms)
    btc_r45_assist_alt_drop_min: float = field(default_factory=lambda: _env_float("BTC_R45_ASSIST_ALT_DROP_MIN", "0.02"))  # [HOT] 山寨跟跌 arm 阈值
    btc_r45_assist_right_bounce_min: float = field(default_factory=lambda: _env_float("BTC_R45_ASSIST_RIGHT_BOUNCE_MIN", "0.003"))  # [HOT] 右脚反弹 confirm 阈值
    btc_r45_assist_buy_ratio_min: float = field(default_factory=lambda: _env_float("BTC_R45_ASSIST_BUY_RATIO_MIN", "0.0"))  # [HOT] 0=不限
    btc_r45_assist_a_min: float = field(default_factory=lambda: _env_float("BTC_R45_ASSIST_A_MIN", "0.0"))  # [HOT] 0=不限；旧 env BTC_R45_ASSIST_V4_MIN 仍可读
    btc_r45_assist_vol_spike_min: float = field(default_factory=lambda: _env_float("BTC_R45_ASSIST_VOL_SPIKE_MIN", "0.0"))  # [HOT] 0=不限
    btc_r45_assist_hard_stop_pct: float = field(default_factory=lambda: _env_float("BTC_R45_ASSIST_HARD_STOP_PCT", "0.03"))  # [HOT] 窗口内专属硬止损
    btc_r45_assist_peak_tp_enabled: bool = field(default_factory=lambda: _env_bool("BTC_R45_ASSIST_PEAK_TP_ENABLED", "true"))  # [HOT]
    btc_r45_assist_peak_tp_min_peak_pct: float = field(default_factory=lambda: _env_float("BTC_R45_ASSIST_PEAK_TP_MIN_PEAK_PCT", "0.02"))  # [HOT] 触发峰值止盈的最小峰值浮盈
    btc_r45_assist_peak_tp_drawdown_pct: float = field(default_factory=lambda: _env_float("BTC_R45_ASSIST_PEAK_TP_DRAWDOWN_PCT", "0.015"))  # [HOT] 从峰值回撤阈值
    dual_btc_drop_min: float = field(default_factory=lambda: _env_float("DUAL_BTC_DROP_MIN", "0.30"))  # [HOT] BTC 跌破 60s 高点≥此值(%)判下杀事件
    # 独立强信号旁路：无 BTC 窗口时，仅放行山寨自身足够极端的单。
    btc_r45_independent_strong_enabled: bool = field(default_factory=lambda: _env_bool("BTC_R45_INDEPENDENT_STRONG_ENABLED", "false"))  # [HOT]
    btc_r45_independent_strong_vol24_min: float = field(default_factory=lambda: _env_float("BTC_R45_INDEPENDENT_STRONG_VOL24_MIN", "50000000"))  # [HOT] 24h成交额下限(U)，默认对齐回测基线5000万
    btc_r45_independent_strong_drop24_min: float = field(default_factory=lambda: _env_float("BTC_R45_INDEPENDENT_STRONG_DROP24_MIN", "0.20"))  # [HOT] 默认对齐基线20%
    btc_r45_independent_strong_drop24_max: float = field(default_factory=lambda: _env_float("BTC_R45_INDEPENDENT_STRONG_DROP24_MAX", "0.40"))  # [HOT] 默认对齐基线40%（0=不设上限）
    btc_r45_independent_strong_a_min: float = field(default_factory=lambda: _env_float("BTC_R45_INDEPENDENT_STRONG_A_MIN", "9.0"))  # [HOT] 默认对齐基线9.0；旧 env *_V4_MIN 仍可读
    btc_r45_independent_strong_buy_ratio_min: float = field(default_factory=lambda: _env_float("BTC_R45_INDEPENDENT_STRONG_BUY_RATIO_MIN", "0.62"))  # [HOT]
    btc_r45_independent_strong_vol_spike_min: float = field(default_factory=lambda: _env_float("BTC_R45_INDEPENDENT_STRONG_VOL_SPIKE_MIN", "25.0"))  # [HOT]

    # ── 深跌确认 / 同币叠仓（A 门槛见 live_deep_drop_a_min / live_stack_exception_a_min）──
    deep_drop_confirm_enabled: bool = field(default_factory=lambda: _env_bool("DEEP_DROP_CONFIRM_ENABLED", "true"))  # [HOT] 24h 深跌时提高信号确认门槛
    deep_drop_confirm_drop_min: float = field(default_factory=lambda: _env_float("DEEP_DROP_CONFIRM_DROP_MIN", "0.25"))  # [HOT] 24h 跌幅达到此值才启用深跌确认
    deep_drop_confirm_min_vol_spike: float = field(default_factory=lambda: _env_float("DEEP_DROP_CONFIRM_MIN_VOL_SPIKE", "25"))  # [HOT]
    deep_drop_confirm_min_buy_ratio: float = field(default_factory=lambda: _env_float("DEEP_DROP_CONFIRM_MIN_BUY_RATIO", "0.60"))  # [HOT]
    live_continuation_risk_enabled: bool = field(default_factory=lambda: _env_bool("LIVE_CONTINUATION_RISK_ENABLED", "false"))  # [HOT] A/B 后入场风险总开关
    live_continuous_fall_mode: str = field(default_factory=lambda: _env_raw("LIVE_CONTINUOUS_FALL_MODE", "observe"))  # [HOT] observe/block
    live_anchor_bounce_mode: str = field(default_factory=lambda: _env_raw("LIVE_ANCHOR_BOUNCE_MODE", "observe"))  # [HOT] observe/block
    live_deep_drop_oi_mode: str = field(default_factory=lambda: _env_raw("LIVE_DEEP_DROP_OI_MODE", "observe"))  # [HOT] observe/block
    live_continuation_risk_drop24_min: float = field(default_factory=lambda: _env_float("LIVE_CONTINUATION_RISK_DROP24_MIN", "0.10"))  # [HOT] 正数绝对跌幅
    live_continuation_risk_oi24_min: float = field(default_factory=lambda: _env_float("LIVE_CONTINUATION_RISK_OI24_MIN", "0.05"))  # [HOT] 24h OI 最小增幅
    live_continuation_risk_anchor_bounce_max: float = field(default_factory=lambda: _env_float("LIVE_CONTINUATION_RISK_ANCHOR_BOUNCE_MAX", "0.018"))  # [HOT] 相对当前有效锚点最大反弹
    live_continuation_risk_max_age_s: float = field(default_factory=lambda: _env_float("LIVE_CONTINUATION_RISK_MAX_AGE_S", "1800"))  # [HOT] OI 缓存最长年龄
    live_entry_quality_mode: str = field(default_factory=lambda: _env_raw("LIVE_ENTRY_QUALITY_MODE", "observe"))  # [HOT] off/observe/block 入场质量门
    live_entry_quality_dump_min: float = field(default_factory=lambda: _env_float("LIVE_ENTRY_QUALITY_DUMP_MIN", "0.05"))  # [HOT] 5 分钟低点前最高价→低点 至少跌这么多
    live_entry_quality_score_min: int = field(default_factory=lambda: _env_int("LIVE_ENTRY_QUALITY_SCORE_MIN", "3"))  # [HOT] 七条微观信号至少命中几条
    left_near_miss_enabled: bool = field(default_factory=lambda: _env_bool("LEFT_NEAR_MISS_ENABLED", "false"))  # [HOT] 左脚差一点影子档，只记账
    left_near_miss_vol_min: float = field(default_factory=lambda: _env_float("LEFT_NEAR_MISS_VOL_MIN", "12.0"))  # [HOT] 差一点档放量下限（倍）
    left_near_miss_depth_min: float = field(default_factory=lambda: _env_float("LEFT_NEAR_MISS_DEPTH_MIN", "0.012"))  # [HOT] 差一点档跌深下限
    live_followup_range_enabled: bool = field(default_factory=lambda: _env_bool("LIVE_FOLLOWUP_RANGE_ENABLED", "true"))  # [HOT] 同币第2笔起卡60秒下沿
    live_followup_range_hours: float = field(default_factory=lambda: _env_float("LIVE_FOLLOWUP_RANGE_HOURS", "24"))  # [HOT] 第1笔之后这么多小时内生效
    live_followup_range_max_pos: float = field(default_factory=lambda: _env_float("LIVE_FOLLOWUP_RANGE_MAX_POS", "0.35"))  # [HOT] 下沿位置上限，0.35=35%
    live_reentry_drop_enabled: bool = field(default_factory=lambda: _env_bool("LIVE_REENTRY_DROP_ENABLED", "true"))  # [HOT] 同币窗口内再开必须比上一笔成交价更低
    live_reentry_drop_hours: float = field(default_factory=lambda: _env_float("LIVE_REENTRY_DROP_HOURS", "6"))  # [HOT] 连开再低的回看小时
    live_reentry_drop_min: float = field(default_factory=lambda: _env_float("LIVE_REENTRY_DROP_MIN", "0.05"))  # [HOT] 至少再低这么多。0.05=5%
    flush_skip_volume_shrink_enabled: bool = field(default_factory=lambda: _env_bool("FLUSH_SKIP_VOLUME_SHRINK_ENABLED", "true"))  # [HOT] flush型/重锚后跳过W底缩量门
    same_symbol_stack_enabled: bool = field(default_factory=lambda: _env_bool("SAME_SYMBOL_STACK_ENABLED", "false"))  # [HOT] 允许同币已有仓位时继续加仓
    stack_require_activated_enabled: bool = field(default_factory=lambda: _env_bool("STACK_REQUIRE_ACTIVATED_ENABLED", "true"))  # [HOT] 旧仓未激活 trailing 时要求强信号例外
    stack_exception_min_vol_spike: float = field(default_factory=lambda: _env_float("STACK_EXCEPTION_MIN_VOL_SPIKE", "80"))  # [HOT]

    # 注：R52a 微结构过滤器组（micro_filter/深跌无放量/评分死区/买占死区）已整体下线（长期关闭、被数据质量门+陷阱分项替代）。

    # ── TUI / 日志 ────────────────────────────────────────────
    tui_refresh_rate: float = 0.5
    log_file:         str   = "yangcong.log"
    log_level:        str   = field(default_factory=lambda: os.getenv("LOG_LEVEL", "INFO"))                          # [HOT]

    # ── 热调方法 ──────────────────────────────────────────────

    def reload_hot_params(self) -> list[str]:
        """
        重新读取 .env，更新所有 [HOT] 参数。
        返回变更描述列表（空 = 无变化）。
        仅影响新开仓/新信号，已有持仓不受影响。
        """
        load_dotenv(_ENV_PATH, override=True)
        changes: list[str] = []
        old_values: dict[str, object] = {}
        for attr, (env_key, typ, default) in _HOT_PARAMS.items():
            # 热加载必须与启动读取共用同一套兼容规则：新名优先、旧名回退、
            # 新旧冲突报警。否则只有 POSITION_SIZE 的旧配置会在
            # 首次热加载时被错误替换成新字段默认值 3/true。
            raw = _env_raw(env_key, default)
            try:
                if typ is bool:
                    new_val = raw.strip().lower() in ("1", "true", "yes", "on")
                elif typ is int:
                    new_val = int(raw.strip())
                elif typ is float:
                    new_val = float(raw.strip())
                else:
                    new_val = raw.strip()
            except (ValueError, AttributeError):
                # 解析失败要让用户看到，不能 silent continue（M5 修复）
                changes.append(f"⚠️ {env_key} 解析失败，沿用旧值: {raw!r}")
                continue
            old_val = getattr(self, attr)
            if old_val != new_val:
                old_values[attr] = old_val
                setattr(self, attr, new_val)
                changes.append(f"{env_key}: {old_val} → {new_val}")

        if changes:
            try:
                self._validate_hot_params()
            except ValueError as e:
                for attr, old_val in old_values.items():
                    setattr(self, attr, old_val)
                return [f"⚠️ 热调参数校验失败({e})，已回滚"]
        return changes

    def _validate_hot_params(self) -> None:
        """校验热调参数的合理性"""
        from core.entry_opt_live import live_filter_config
        live_filter_config(self)
        from core.radar_fourth_live import config_conflicts
        if self.live_r45_entry_source not in {"legacy", "fourth"}:
            raise ValueError("LIVE_R45_ENTRY_SOURCE 仅支持 legacy 或 fourth")
        conflicts = config_conflicts(self)
        if conflicts:
            raise ValueError("；".join(conflicts))
        self.margin_mode = (self.margin_mode or "cross").strip().lower()
        # 排除名单统一成大写、去空格、去重；只接受基础币简称，避免误写完整交易对。
        exclude_bases: list[str] = []
        for raw_base in str(self.radar_exclude_bases or "").split(","):
            base = raw_base.strip().upper()
            if not base:
                continue
            if not re.fullmatch(r"[A-Z0-9]{2,20}", base):
                raise ValueError(
                    "RADAR_EXCLUDE_BASES 只填基础币简称并用逗号分隔，"
                    f"当前非法值: {raw_base!r}"
                )
            if base not in exclude_bases:
                exclude_bases.append(base)
        self.radar_exclude_bases = ",".join(exclude_bases)
        if self.margin_mode not in ("cross", "isolated"):
            raise ValueError(f"MARGIN_MODE 必须是 cross 或 isolated，当前: {self.margin_mode!r}")
        if self.position_size_usdt <= 0:
            raise ValueError("POSITION_SIZE 必须 > 0")
        if self.drop24h_entry_min <= 0 or self.drop24h_entry_min >= 1:
            raise ValueError("drop24h_entry_min 必须在 0-1 之间")
        if self.drop_cap <= 0 or self.drop_cap >= 1:
            raise ValueError(f"drop_cap({self.drop_cap}) 须在 0-1 之间")
        if not (0 < self.live_breadth_max_down_ratio <= 1):
            raise ValueError(
                f"LIVE_BREADTH_MAX_DOWN_RATIO({self.live_breadth_max_down_ratio}) 须在 (0, 1]，0.60=60%"
            )
        if not (0 <= self.live_breadth_release_ratio < self.live_breadth_max_down_ratio):
            raise ValueError(
                "LIVE_BREADTH_RELEASE_RATIO 须 >= 0 且小于 LIVE_BREADTH_MAX_DOWN_RATIO"
            )
        if self.live_breadth_max_age_s < 0:
            raise ValueError("LIVE_BREADTH_MAX_AGE_S 须 >= 0")
        if not (0 < self.live_breadth_step_pct < 1):
            raise ValueError(
                f"LIVE_BREADTH_STEP_PCT({self.live_breadth_step_pct}) 须在 (0, 1)，0.05=再低5%"
            )
        if self.drop_cap <= self.drop24h_entry_min:
            raise ValueError(
                f"drop_cap({self.drop_cap}) 必须 > drop24h_entry_min({self.drop24h_entry_min})，"
                "否则所有候选币都会被过滤"
            )
        if self.max_positions < 1:
            raise ValueError("max_positions 必须 >= 1")
        if self.research_microstructure_bucket_duration_s != 1:
            raise ValueError("RESEARCH_MICROSTRUCTURE_BUCKET_DURATION_S 第一版只允许 1")
        if self.research_microstructure_frame_interval_s < 5:
            raise ValueError("RESEARCH_MICROSTRUCTURE_FRAME_INTERVAL_S 须 >= 5")
        if self.research_microstructure_periodic_retention_days < 1:
            raise ValueError("RESEARCH_MICROSTRUCTURE_PERIODIC_RETENTION_DAYS 须 >= 1")
        if self.research_microstructure_db_max_bytes < 10 * 1024 * 1024:
            raise ValueError("RESEARCH_MICROSTRUCTURE_DB_MAX_BYTES 须 >= 10MiB")
        if not (1 <= self.research_wall_ledger_warmup_top <= 200):
            raise ValueError("RESEARCH_WALL_LEDGER_WARMUP_TOP 须在 1-200 之间")
        for attr in (
            "micro_input_valid_gate_mode",
            "micro_flow5_gate_mode",
            "micro_fake_flip_gate_mode",
        ):
            mode = str(getattr(self, attr) or "observe").strip().lower()
            if mode not in {"observe", "block"}:
                raise ValueError(f"{attr} 只允许 observe 或 block，当前: {mode!r}")
            setattr(self, attr, mode)
        if not (0 <= self.flow5_buy_min <= 1):
            raise ValueError("FLOW5_BUY_MIN 须在 [0,1] 之间")
        if not (-1 <= self.flow5_imb_min <= 1):
            raise ValueError("FLOW5_IMB_MIN 须在 [-1,1] 之间")
        if not (0 <= self.fake_flip_buy60_max <= 1):
            raise ValueError("FAKE_FLIP_BUY60_MAX 须在 [0,1] 之间")
        if not (0 <= self.shadow_exit_cost_roundtrip <= 0.05):
            raise ValueError("SHADOW_EXIT_COST_ROUNDTRIP 须在 [0,0.05] 之间")
        if not (0 < self.anchor_break_tol < self.anchor_break_continue_depth <= 0.2):
            raise ValueError("ANCHOR_BREAK_TOL 须 >0 且 < ANCHOR_BREAK_CONTINUE_DEPTH ≤ 0.2")
        if not (0 <= self.anchor_deep_reclaim_min <= 0.2):
            raise ValueError("ANCHOR_DEEP_RECLAIM_MIN 须在 [0,0.2] 之间")
        if not (0 <= self.anchor_deep_hold_sec <= 120):
            raise ValueError("ANCHOR_DEEP_HOLD_SEC 须在 0-120 秒之间")
        if not (100 <= self.research_write_queue_max <= 200_000):
            raise ValueError("RESEARCH_WRITE_QUEUE_MAX 须在 100-200000 之间")
        if self.dual_pool_enabled:
            if self.warmup_size < 1 or self.crash_size < 1:
                raise ValueError("WARMUP_SIZE / CRASH_SIZE 必须 >= 1")
            if not (0 <= self.warmup_drop24h_min <= self.drop24h_entry_min):
                raise ValueError(
                    "WARMUP_DROP24H_MIN 必须在 0 与 DROP24H_ENTRY_MIN 之间"
                )
            if not (0 <= self.warmup_max_24h_gain < 1):
                raise ValueError(
                    "WARMUP_MAX_24H_GAIN 须在 [0,1) 之间（0=关闭）"
                )
            if not (0 <= self.warmup_max_90d_range_pos < 1):
                raise ValueError(
                    "WARMUP_MAX_90D_RANGE_POS 须在 [0,1) 之间（0=关闭）"
                )
            if self.warmup_size + self.crash_size > self.watchlist_size:
                raise ValueError(
                    f"WARMUP_SIZE({self.warmup_size})+CRASH_SIZE({self.crash_size}) "
                    f"不能超过 WATCHLIST_SIZE({self.watchlist_size})"
                )
            if not (0 < self.crash_drop_1m < 1) or not (0 < self.crash_drop_3m < 1):
                raise ValueError("CRASH_DROP_1M / CRASH_DROP_3M 须在 0-1 之间")
            if self.crash_hold_sec < 60:
                raise ValueError("CRASH_HOLD_SEC 须 >= 60")
            if self.crash_replace_margin < 1.0:
                raise ValueError("CRASH_REPLACE_MARGIN 须 >= 1.0")
            if not (0 <= self.crash_low_7d_max_gap < 1):
                raise ValueError("CRASH_LOW_7D_MAX_GAP 须在 0-1 之间（0=关闭过滤）")
        if self.leverage < 1 or self.leverage > 125:
            raise ValueError(f"LEVERAGE({self.leverage}) 不合理，须在 1-125 之间")
        if self.hard_stop_pct <= 0 or self.hard_stop_pct > 0.5:
            raise ValueError(f"hard_stop_pct({self.hard_stop_pct}) 须在 0-50% 之间")
        if self.trailing_activation_pct < 0:
            raise ValueError("trailing_activation_pct 必须 >= 0")
        if not (0 < self.manual_hold_trail_start_pct < 1):
            raise ValueError("manual_hold_trail_start_pct 须在 (0,1)")
        if not (0 < self.volume_shrink < 1):
            raise ValueError(f"volume_shrink({self.volume_shrink}) 须在 0-1 之间")
        if not (0.5 <= self.cvd_buy_ratio_min <= 1):
            raise ValueError(f"cvd_buy_ratio_min({self.cvd_buy_ratio_min}) 须在 0.5-1 之间")
        if self.reentry_stack_window_h < 0:
            raise ValueError("REENTRY_STACK_WINDOW_H 必须 >= 0")
        if not (0.0 < self.reentry_stack_loss_pct <= 0.50):
            raise ValueError("REENTRY_STACK_LOSS_PCT 须在 (0, 0.50]")
        if self.reentry_stack_max_tier < 0 or self.reentry_stack_max_tier > 8:
            raise ValueError("REENTRY_STACK_MAX_TIER 须在 0-8")
        if self.reentry_stack_enabled and self.reentry_stack_max_tier > 0:
            from core.reentry_stack import (
                DEFAULT_A_LADDER,
                DEFAULT_B_LADDER,
                validate_ladder,
            )
            validate_ladder(
                self.reentry_stack_a, DEFAULT_A_LADDER,
                n=self.reentry_stack_max_tier, upper=10.0,
                name="REENTRY_STACK_A",
            )
            validate_ladder(
                self.reentry_stack_b, DEFAULT_B_LADDER,
                n=self.reentry_stack_max_tier, upper=1.0,
                name="REENTRY_STACK_B",
            )
        if self.trailing_min_pct >= self.trailing_max_pct:
            raise ValueError(
                f"trailing_min_pct({self.trailing_min_pct}) 必须 < "
                f"trailing_max_pct({self.trailing_max_pct})"
            )
        if not (0.0 <= self.profit_lock_pct < 1.0):
            raise ValueError(f"PROFIT_LOCK_PCT({self.profit_lock_pct}) 须在 [0,1)")
        if not (0.0 < self.profit_lock_keep <= 1.0):
            raise ValueError(f"PROFIT_LOCK_KEEP({self.profit_lock_keep}) 须在 (0,1]")
        if not (0.0 < self.auto_partial_peak_pct < 1.0):
            raise ValueError("AUTO_PARTIAL_PEAK_PCT 须在 (0,1)")
        if not (0.0 < self.auto_partial_drawdown_pct < 1.0):
            raise ValueError("AUTO_PARTIAL_DRAWDOWN_PCT 须在 (0,1)")
        if not (0.0 < self.auto_partial_ratio < 1.0):
            raise ValueError("AUTO_PARTIAL_RATIO 须在 (0,1)")
        if self.unarmed_hard_stop_window_min < 0:
            raise ValueError("UNARMED_HARD_STOP_WINDOW_MIN 必须 >= 0（0=不收紧）")
        if self.micro_peak_tp_window_min < 0:
            raise ValueError("MICRO_PEAK_TP_WINDOW_MIN 必须 >= 0（0=不限时）")
        if not (0.0 < self.micro_peak_tp_min_peak_pct < 1.0):
            raise ValueError("MICRO_PEAK_TP_MIN_PEAK_PCT 须在 (0,1)")
        if not (0.0 < self.micro_peak_tp_drawdown_pct < 1.0):
            raise ValueError("MICRO_PEAK_TP_DRAWDOWN_PCT 须在 (0,1)")
        if self.micro_peak_trail_handoff_pct < 0 or self.micro_peak_trail_handoff_pct >= 1.0:
            raise ValueError("MICRO_PEAK_TRAIL_HANDOFF_PCT 须在 [0,1)")
        if (
            self.micro_peak_trail_handoff_pct > 0
            and self.micro_peak_trail_handoff_pct <= self.micro_peak_tp_min_peak_pct
        ):
            raise ValueError("MICRO_PEAK_TRAIL_HANDOFF_PCT 必须 > MICRO_PEAK_TP_MIN_PEAK_PCT")
        if self.stale_partial_window_min < 0:
            raise ValueError("STALE_PARTIAL_WINDOW_MIN 必须 >= 0")
        if not (0.0 < self.stale_partial_peak_pct < 1.0):
            raise ValueError("STALE_PARTIAL_PEAK_PCT 须在 (0,1)")
        if not (self.trailing_min_pct < self.profit_trail_at_100_pct <= self.trailing_max_pct):
            raise ValueError(
                "须满足 TRAILING_MIN_PCT < PROFIT_TRAIL_AT_100_PCT ≤ TRAILING_MAX_PCT"
            )
        if not (self.trailing_min_pct <= self.profit_trail_atr_cap <= self.trailing_max_pct):
            raise ValueError("PROFIT_TRAIL_ATR_CAP 须在 [TRAILING_MIN_PCT, TRAILING_MAX_PCT]")
        if self.dhs_floor_pct > self.dhs_cap_pct:
            raise ValueError(f"dhs_floor_pct({self.dhs_floor_pct}) 必须 <= dhs_cap_pct({self.dhs_cap_pct})")
        if self.cb_losses < 0:
            raise ValueError("cb_losses 必须 >= 0")
        if self.scan_interval < 60:
            raise ValueError("SCAN_INTERVAL 建议 >= 60 秒，避免 API 过载")
        if self.deep_drop_confirm_drop_min <= 0 or self.deep_drop_confirm_drop_min >= 1:
            raise ValueError("DEEP_DROP_CONFIRM_DROP_MIN 必须在 0-1 之间")
        if self.deep_drop_confirm_min_vol_spike < 0:
            raise ValueError("DEEP_DROP_CONFIRM_MIN_VOL_SPIKE 必须 >= 0")
        if not (0.0 <= self.deep_drop_confirm_min_buy_ratio <= 1.0):
            raise ValueError("DEEP_DROP_CONFIRM_MIN_BUY_RATIO 必须在 0-1 之间")
        for attr in (
            "live_continuous_fall_mode",
            "live_anchor_bounce_mode",
            "live_deep_drop_oi_mode",
        ):
            mode = str(getattr(self, attr) or "observe").strip().lower()
            if mode not in {"observe", "block"}:
                raise ValueError(f"{attr} 只允许 observe 或 block，当前: {mode!r}")
            setattr(self, attr, mode)
        if not (0.0 < self.live_continuation_risk_drop24_min < 1.0):
            raise ValueError("LIVE_CONTINUATION_RISK_DROP24_MIN 须在 (0,1) 之间")
        if not (0.0 <= self.live_continuation_risk_oi24_min <= 10.0):
            raise ValueError("LIVE_CONTINUATION_RISK_OI24_MIN 须在 [0,10] 之间")
        if not (0.0 < self.live_continuation_risk_anchor_bounce_max < 1.0):
            raise ValueError("LIVE_CONTINUATION_RISK_ANCHOR_BOUNCE_MAX 须在 (0,1) 之间")
        eq_mode = str(self.live_entry_quality_mode or "observe").strip().lower()
        if eq_mode not in {"off", "observe", "block"}:
            raise ValueError(f"LIVE_ENTRY_QUALITY_MODE 只允许 off/observe/block，当前: {eq_mode!r}")
        self.live_entry_quality_mode = eq_mode
        if not (0.0 < self.live_entry_quality_dump_min < 1.0):
            raise ValueError("LIVE_ENTRY_QUALITY_DUMP_MIN 须在 (0,1) 之间")
        if not (0 <= self.live_entry_quality_score_min <= 7):
            raise ValueError("LIVE_ENTRY_QUALITY_SCORE_MIN 须在 0-7 之间")
        if self.left_near_miss_vol_min <= 0:
            raise ValueError("LEFT_NEAR_MISS_VOL_MIN 必须 > 0")
        if not (0.0 < self.left_near_miss_depth_min < 1.0):
            raise ValueError("LEFT_NEAR_MISS_DEPTH_MIN 须在 (0,1) 之间")
        if self.live_followup_range_hours <= 0:
            raise ValueError("LIVE_FOLLOWUP_RANGE_HOURS 必须 > 0")
        if not (0.0 < self.live_followup_range_max_pos <= 1.0):
            raise ValueError("LIVE_FOLLOWUP_RANGE_MAX_POS 必须在 (0, 1] 之间")
        if self.live_reentry_drop_hours <= 0:
            raise ValueError("LIVE_REENTRY_DROP_HOURS 必须 > 0")
        if not (0.0 < self.live_reentry_drop_min < 1.0):
            raise ValueError("LIVE_REENTRY_DROP_MIN 须在 (0,1) 之间")
        if (
            self.live_continuation_risk_enabled
            and self.live_anchor_bounce_mode == "block"
            and self.max_rally_from_low > 0
        ):
            raise ValueError(
                "LIVE_ANCHOR_BOUNCE_MODE=block 时 MAX_ENTRY_REBOUND_RATIO 必须为 0，"
                "禁止两套信号价防追涨门同时生效"
            )
        if (
            not math.isfinite(self.live_continuation_risk_max_age_s)
            or self.live_continuation_risk_max_age_s < 60.0
        ):
            raise ValueError("LIVE_CONTINUATION_RISK_MAX_AGE_S 须 >= 60")
        if self.stack_exception_min_vol_spike < 0:
            raise ValueError("STACK_EXCEPTION_MIN_VOL_SPIKE 必须 >= 0")
        if not (0.0 <= self.live_a_min <= 10.0):
            raise ValueError(f"LIVE_A_MIN({self.live_a_min}) 须在 0-10 之间")
        if not (0.0 <= self.live_b_min <= 1.0):
            raise ValueError(f"LIVE_B_MIN({self.live_b_min}) 须在 0-1 之间")
        if (
            not math.isfinite(self.live_adding_longs_max_age_s)
            or self.live_adding_longs_max_age_s < 0.0
        ):
            raise ValueError("LIVE_ADDING_LONGS_MAX_AGE_S 须 >= 0")
        if not (0.0 <= self.live_deep_drop_a_min <= 10.0):
            raise ValueError(f"LIVE_DEEP_DROP_A_MIN({self.live_deep_drop_a_min}) 须在 0-10 之间")
        if not (0.0 <= self.live_stack_exception_a_min <= 10.0):
            raise ValueError(
                f"LIVE_STACK_EXCEPTION_A_MIN({self.live_stack_exception_a_min}) 须在 0-10 之间"
            )
        if not (0.0 <= self.live_amp_strict_min <= 1.0):
            raise ValueError(f"LIVE_AMP_STRICT_MIN({self.live_amp_strict_min}) 须在 0-1 之间")
        if not (0.0 <= self.live_amp_strict_episode_min <= 1.0):
            raise ValueError(
                f"LIVE_AMP_STRICT_EPISODE_MIN({self.live_amp_strict_episode_min}) 须在 0-1 之间"
            )
        if self.live_amp_strict_episode_min < self.live_amp_strict_min:
            raise ValueError(
                "LIVE_AMP_STRICT_EPISODE_MIN 必须 >= LIVE_AMP_STRICT_MIN，"
                "避免整轮锁存比 1 分钟即时加严更容易触发"
            )
        if not (0.0 <= self.live_amp_strict_a_min <= 10.0):
            raise ValueError(f"LIVE_AMP_STRICT_A_MIN({self.live_amp_strict_a_min}) 须在 0-10 之间")
        if not (0.0 <= self.live_amp_strict_b_min <= 1.0):
            raise ValueError(f"LIVE_AMP_STRICT_B_MIN({self.live_amp_strict_b_min}) 须在 0-1 之间")
        if not (60 <= self.live_amp_strict_window_sec <= 600):
            raise ValueError(
                f"LIVE_AMP_STRICT_WINDOW_SEC({self.live_amp_strict_window_sec}) 须在 60-600 秒之间"
            )
        if not (0.0 < self.live_amp_strict_new_foot_drop <= 0.20):
            raise ValueError(
                "LIVE_AMP_STRICT_NEW_FOOT_DROP 须在 (0,0.20] 之间"
            )
        if not (1 <= self.live_amp_strict_max_entries <= 20):
            raise ValueError(
                "LIVE_AMP_STRICT_MAX_ENTRIES 须在 1-20 之间"
            )
        if not (0 <= self.live_amp_strict_unlock_sec <= 7 * 86400):
            raise ValueError(
                "LIVE_AMP_STRICT_UNLOCK_SEC 须在 0-7 天之间（0=旧恢复结束）"
            )
        if not (1 <= self.daily_new_low_days <= 30):
            raise ValueError(
                f"DAILY_NEW_LOW_DAYS({self.daily_new_low_days}) 须在 1-30 之间"
            )
        if not (14 <= self.min_listing_days <= 180):
            raise ValueError(
                f"MIN_LISTING_DAYS({self.min_listing_days}) 须在 14-180 之间"
            )
        if self.low_7d_elevated_ratio < 0:
            raise ValueError("LOW_7D_ELEVATED_RATIO 必须 >= 0（0=关闭）")
        if not (0 <= self.low_7d_elevated_near_low30_max_gap < 1):
            raise ValueError(
                "LOW_7D_ELEVATED_NEAR_LOW30_MAX_GAP 须在 [0,1) 之间（0=关闭）"
            )
        # ── R19 hardcd6h 校验（相对强度门已下线，改由 market_regime 承接）──
        if self.db_size_boost_mult < 1.0:
            raise ValueError(
                f"DB_SIZE_BOOST_MULT({self.db_size_boost_mult}) 必须 >= 1.0"
            )
        if not (0 < self.db_low_tol < 1):
            raise ValueError(f"DB_LOW_TOL({self.db_low_tol}) 须在 0-1 之间")
        if self.db_neckline_min < 0:
            raise ValueError("DB_NECKLINE_MIN 必须 >= 0")
        if self.db_max_bars < 2:
            raise ValueError(f"DB_MAX_BARS({self.db_max_bars}) 必须 >= 2")
        if self.hard_cooldown_ms < 0:
            raise ValueError("HARD_COOLDOWN_MS 必须 >= 0（0=禁用）")
        # ── W底深跌封顶校验（慢磨/缓跌带/广度/中段回撤 四门已下线，改由 market_regime 承接）──
        if not (0 <= self.db_boost_max_drop24 < 1):
            raise ValueError(f"DB_BOOST_MAX_DROP24({self.db_boost_max_drop24}) 须在 [0,1)（0=不限制）")
        if self.btc_r45_assist_enabled:
            if self.btc_r45_assist_window_ms <= 0:
                raise ValueError(f"BTC_R45_ASSIST_WINDOW_MS({self.btc_r45_assist_window_ms}) 须 > 0")
            if not (0 <= self.btc_r45_assist_hard_stop_pct < 1):
                raise ValueError(f"BTC_R45_ASSIST_HARD_STOP_PCT({self.btc_r45_assist_hard_stop_pct}) 须在 [0,1)")
            if self.dual_btc_drop_min < 0:
                raise ValueError(f"DUAL_BTC_DROP_MIN({self.dual_btc_drop_min}) 须 >= 0")
        if self.btc_r45_independent_strong_enabled:
            if self.btc_r45_independent_strong_drop24_max > 0 and \
               self.btc_r45_independent_strong_drop24_max <= self.btc_r45_independent_strong_drop24_min:
                raise ValueError(
                    f"INDEPENDENT_STRONG DROP24_MAX({self.btc_r45_independent_strong_drop24_max}) "
                    f"须 > DROP24_MIN({self.btc_r45_independent_strong_drop24_min})（或=0 不设上限）"
                )
        # ── 重构阶段二：大盘状态 / OI / 5 项增强 校验 ──
        if self.position_mult_max < 1.0:
            raise ValueError(f"POSITION_MULT_MAX({self.position_mult_max}) 必须 >= 1.0")
        if self.oi_max_age_sec < 0:
            raise ValueError("OI_MAX_AGE_SEC 必须 >= 0")
        if self.market_regime_enabled:
            if not (0 < self.regime_decline_hi < self.regime_decline_lo < 1):
                raise ValueError(
                    f"REGIME_DECLINE 须满足 0 < HI({self.regime_decline_hi}) "
                    f"< LO({self.regime_decline_lo}) < 1"
                )
            if self.regime_grind_lookback_h < 48:
                raise ValueError("REGIME_GRIND_LOOKBACK_H 须 >= 48")
        if self.oi_enabled:
            if self.oi_poll_sec < 15:
                raise ValueError("OI_POLL_SEC 须 >= 15（防 API 过载）")
            if self.oi_delta_min <= 0:
                raise ValueError("OI_DELTA_MIN 必须 > 0")
        if self.sweep_reclaim_enabled:
            if not (0 < self.sweep_pierce_min < 1):
                raise ValueError("SWEEP_PIERCE_MIN 须在 0-1 之间")
            if self.sweep_reclaim_sec <= 0:
                raise ValueError("SWEEP_RECLAIM_SEC 必须 > 0")
        if self.trap_enabled:
            if not (0 < self.trap_effort_ratio <= 1):
                raise ValueError("TRAP_EFFORT_RATIO 须在 0-1 之间")
            if self.trap_result_max < 0:
                raise ValueError("TRAP_RESULT_MAX 必须 >= 0")
        if self.confirm_hold_enabled and self.confirm_hold_ms < 0:
            raise ValueError("CONFIRM_HOLD_MS 必须 >= 0")
        if self.dq_min_ticks < 0 or self.dq_max_gap_ms < 0 or self.dq_max_stale_ms < 0:
            raise ValueError("DQ_* 观测参数必须 >= 0")
        mode = str(self.portfolio_risk_mode or "observe").strip().lower()
        if mode not in {"observe", "enforce"}:
            raise ValueError("PORTFOLIO_RISK_MODE 须为 observe 或 enforce")
        self.portfolio_risk_mode = mode
        for key in (
            "portfolio_max_worst_loss_usdt",
            "portfolio_max_symbol_worst_loss_usdt",
            "portfolio_burst_window_s",
            "portfolio_burst_max_count",
            "portfolio_daily_loss_limit_usdt",
        ):
            if float(getattr(self, key) or 0) < 0:
                raise ValueError(f"{key} 必须 >= 0")

    def validate(self) -> None:
        """启动前校验必填项"""
        if not self.api_key or not self.api_secret:
            raise ValueError("BINANCE_API_KEY / BINANCE_API_SECRET 未配置，请检查 .env 文件")
        if not self.tg_bot_token or not self.tg_chat_id or not self.tg_user_id:
            raise ValueError(
                "TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID / TELEGRAM_USER_ID 未配置，请检查 .env 文件"
            )
        if not self.use_testnet:
            missing_pool_keys = [
                key for key in ("WATCHLIST_SIZE", "WARMUP_SIZE", "CRASH_SIZE")
                if os.getenv(key) is None
            ]
            if missing_pool_keys:
                raise ValueError(
                    "实盘必须显式配置池规模，禁止静默使用代码默认值: "
                    + ", ".join(missing_pool_keys)
                )
        if self.leverage < 1:
            raise ValueError("LEVERAGE 必须 >= 1")
        if self.position_size_usdt <= 0:
            raise ValueError("POSITION_SIZE 必须 > 0")
        if self.max_positions < 1:
            raise ValueError("max_positions 必须 >= 1")
        if self.tui_refresh_rate <= 0:
            raise ValueError("tui_refresh_rate 必须 > 0")
        if self.scan_interval < 1:
            raise ValueError("scan_interval 必须 >= 1")
        if not (0 < self.volume_shrink < 1):
            raise ValueError(f"volume_shrink({self.volume_shrink}) 须在 0-1 之间")
        if not (0.5 <= self.cvd_buy_ratio_min <= 1):
            raise ValueError(f"cvd_buy_ratio_min({self.cvd_buy_ratio_min}) 须在 0.5-1 之间")
        if self.drop24h_entry_min <= 0 or self.drop24h_entry_min >= 1:
            raise ValueError("drop24h_entry_min 必须在 0-1 之间")
        if self.drop_cap <= 0 or self.drop_cap >= 1:
            raise ValueError(f"drop_cap({self.drop_cap}) 须在 0-1 之间")
        if self.drop_cap <= self.drop24h_entry_min:
            raise ValueError(
                f"drop_cap({self.drop_cap}) 必须 > drop24h_entry_min({self.drop24h_entry_min})，"
                "否则所有候选币都会被过滤"
            )
        if self.trailing_min_pct >= self.trailing_max_pct:
            raise ValueError(
                f"trailing_min_pct({self.trailing_min_pct}) 必须 < "
                f"trailing_max_pct({self.trailing_max_pct})"
            )
        self._validate_hot_params()
        valid_levels = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        if self.log_level.upper() not in valid_levels:
            raise ValueError(f"log_level 必须是 {valid_levels} 之一，当前: {self.log_level!r}")

    def window_for_volume(self, vol_24h: float) -> int:
        """根据 24h 成交额返回对应的动态窗口秒数"""
        if vol_24h >= self.vol_large_threshold:
            return self.window_large
        elif vol_24h >= self.vol_medium_threshold:
            return self.window_medium
        else:
            return self.window_small

    @property
    def max_bounce_entry(self) -> float:
        """兼容属性: 实盘沿用旧 env 键名，但行为按 JIT 的 max_bounce_entry 执行。"""
        return self.max_rally_from_low

    def effective_hard_stop(self, trailing_atr_pct: float) -> float:
        """
        R45 动态硬止损: 从追踪 ATR% 反推原始 ATR%，再乘 dhs_atr_mult 并 clamp.
        trailing_atr_pct 已含 trailing_atr_mult，需先除以它得到 raw ATR%.
        """
        if not self.dynamic_hard_stop:
            return self.hard_stop_pct
        raw_atr = trailing_atr_pct / self.trailing_atr_mult if self.trailing_atr_mult > 0 else trailing_atr_pct
        return max(self.dhs_floor_pct, min(self.dhs_cap_pct, raw_atr * self.dhs_atr_mult))

    @property
    def manual_hold_set(self) -> set[str]:
        """env MANUAL_HOLD_SYMBOLS ∪ Telegram 手动成交 extra（不改 .env、不进哈希）。"""
        from core.manual_hold_registry import load_extra_symbols, parse_manual_hold_symbols
        return parse_manual_hold_symbols(self.manual_hold_symbols) | load_extra_symbols()


# ─────────────────────────────────────────────────────────────────────────────
# .env 写入工具（公共函数，core 与 services 共用）
# ─────────────────────────────────────────────────────────────────────────────

def update_env_kv(env_path: Path, key: str, new_value: str) -> bool:
    """原地改写 .env 中 KEY=... 这一行的值，保留行尾 # 注释。
    找到则替换，找不到则末尾追加；I/O 失败返回 False。

    若 key 是旧别名（如 POSITION_SIZE），写入正式键（R45_MARGIN_BUDGET_USDT），
    并同步文件里已有的旧别名行，避免「写了旧键、热加载仍读新键」看起来像没改。
    不主动追加缺失的旧别名，避免把双键冲突再写回去。

    放在 core.config 而非 services.bot，是为了让 core/executor.py 也能
    在不反向 import services 的前提下持久化关键开关（例如开关项）。
    """
    env_path = Path(env_path)
    try:
        text = env_path.read_text(encoding="utf-8")
    except Exception:
        return False

    def _repl(m: "re.Match[str]") -> str:
        prefix = m.group(1)
        value_with_gap = m.group(2)
        comment = m.group(3) or ""
        old_value = value_with_gap.rstrip()
        old_gap_len = len(value_with_gap) - len(old_value)
        if comment:
            new_gap_len = max(1, old_gap_len + len(old_value) - len(new_value))
            return f"{prefix}{new_value}{' ' * new_gap_len}{comment}".rstrip()
        return f"{prefix}{new_value}".rstrip()

    def _replace_one(src: str, env_key: str) -> tuple[str, int]:
        pattern = re.compile(
            rf"^(\s*{re.escape(env_key)}\s*=)([^#\n]*)(#.*)?$",
            re.MULTILINE,
        )
        return pattern.subn(_repl, src)

    canonical, *aliases = env_family_keys(key)
    new_text, n = _replace_one(text, canonical)
    if n == 0:
        if not new_text.endswith("\n"):
            new_text += "\n"
        new_text += f"{canonical}={new_value}\n"
    for alias in aliases:
        new_text, _n_alias = _replace_one(new_text, alias)

    try:
        tmp = env_path.with_suffix(env_path.suffix + ".tmp")
        tmp.write_text(new_text, encoding="utf-8")
        os.replace(tmp, env_path)
        return True
    except Exception:
        return False
