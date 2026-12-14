"""SHADOW_DUAL_* 影子双记配置（研究旁路，禁止覆盖真钱键）。"""
from __future__ import annotations

import os
from dataclasses import dataclass


# 加载 SHADOW_DUAL_* 时若误写成这些真钱键名，直接忽略并记警告（由调用方 log）。
# V4_SCORE_MIN：已废止的旧真钱评分门槛 env 名，仍列入黑名单以防影子配置误写。
_MONEY_KEY_BLACKLIST = frozenset({
    "V4_SCORE_MIN", "CRASH_VOLUME_MIN", "CRASH_DEPTH_MIN", "CVD_BUY_RATIO_MIN",
    "VOLUME_SHRINK", "WARMUP_SIZE", "CRASH_SIZE", "WATCHLIST_SIZE",
    "MIN_VOLUME_24H", "DROP24H_ENTRY_MIN", "CRASH_DROP_1M", "CRASH_DROP_3M",
    "DUAL_POOL_ENABLED", "DAILY_NEW_LOW_FILTER", "DAILY_NEW_LOW_TOLERANCE",
})


def _env_bool(key: str, default: str) -> bool:
    raw = os.getenv(key, default)
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def _env_float(key: str, default: str) -> float:
    try:
        return float(os.getenv(key, default))
    except (TypeError, ValueError):
        return float(default)


def _env_int(key: str, default: str) -> int:
    try:
        return int(float(os.getenv(key, default)))
    except (TypeError, ValueError):
        return int(default)


@dataclass(frozen=True)
class ShadowDualConfig:
    """影子双记配置；A/B 门槛仅研究对照，禁止喂真钱门。"""

    enabled: bool = True
    open_vs_24h_red_peak: float = 0.50
    cont_vs_peak: float = 0.25
    min_drop: float = 0.005
    cont_gap_min: int = 2
    silent_min: int = 45
    bounce_break: float = 0.020
    bounce_bars: int = 3
    esc_cont_hits: int = 2
    esc_cascade: int = 3
    low7_gap_max: float = 0.15
    low30_gap_max: float = 0.20
    dd24_block: float = 0.45
    fetch_1m_limit: int = 180
    refresh_sec: float = 120.0
    max_symbols_per_refresh: int = 80
    db_soft_cap_gb: float = 20.0
    db_warn_gb: float = 15.0
    default_validation_mode: str = "b"  # P1: b; c=replay; a=later
    a_min: float = 4.0
    b_min: float = 0.45
    trap_mult: float = 0.10
    abs_dual_enabled: bool = True  # P2 A/B/S 旁路
    micro_enrich_enabled: bool = True  # P3 帧加列


def money_key_blacklist_hits(environ: dict | None = None) -> list[str]:
    """若有人把真钱键误配进进程且名撞黑名单，返回命中列表（防御性检查）。"""
    env = environ if environ is not None else os.environ
    hits = []
    for key in _MONEY_KEY_BLACKLIST:
        # 只警告「用 SHADOW_DUAL_ 前缀伪装真钱」的怪异写法
        shadow_alias = f"SHADOW_DUAL_{key}"
        if shadow_alias in env:
            hits.append(shadow_alias)
    return hits


def load_shadow_dual_config() -> ShadowDualConfig:
    """从环境读取 SHADOW_DUAL_*；缺省即设计冻结值。"""
    mode = (os.getenv("SHADOW_DUAL_VALIDATION_MODE", "b") or "b").strip().lower()
    if mode not in {"a", "b", "c"}:
        mode = "b"
    return ShadowDualConfig(
        enabled=_env_bool("SHADOW_DUAL_ENABLED", "true"),
        open_vs_24h_red_peak=_env_float("SHADOW_DUAL_OPEN_RATIO", "0.50"),
        cont_vs_peak=_env_float("SHADOW_DUAL_CONT_RATIO", "0.25"),
        min_drop=_env_float("SHADOW_DUAL_MIN_DROP", "0.005"),
        cont_gap_min=_env_int("SHADOW_DUAL_CONT_GAP_MIN", "2"),
        silent_min=_env_int("SHADOW_DUAL_SILENT_MIN", "45"),
        bounce_break=_env_float("SHADOW_DUAL_BOUNCE_BREAK", "0.020"),
        bounce_bars=_env_int("SHADOW_DUAL_BOUNCE_BARS", "3"),
        esc_cont_hits=_env_int("SHADOW_DUAL_ESC_CONT", "2"),
        esc_cascade=_env_int("SHADOW_DUAL_ESC_CASCADE", "3"),
        low7_gap_max=_env_float("SHADOW_DUAL_LOW7_GAP", "0.15"),
        low30_gap_max=_env_float("SHADOW_DUAL_LOW30_GAP", "0.20"),
        dd24_block=_env_float("SHADOW_DUAL_DD24_BLOCK", "0.45"),
        fetch_1m_limit=_env_int("SHADOW_DUAL_FETCH_1M_LIMIT", "180"),
        refresh_sec=_env_float("SHADOW_DUAL_REFRESH_SEC", "120"),
        max_symbols_per_refresh=_env_int("SHADOW_DUAL_MAX_SYMBOLS", "80"),
        db_soft_cap_gb=_env_float("SHADOW_DUAL_DB_SOFT_CAP_GB", "20"),
        db_warn_gb=_env_float("SHADOW_DUAL_DB_WARN_GB", "15"),
        default_validation_mode=mode,
        a_min=_env_float("SHADOW_DUAL_A_MIN", "4.0"),
        b_min=_env_float("SHADOW_DUAL_B_MIN", "0.45"),
        trap_mult=_env_float("SHADOW_DUAL_TRAP_MULT", "0.10"),
        abs_dual_enabled=_env_bool("SHADOW_DUAL_ABS_ENABLED", "true"),
        micro_enrich_enabled=_env_bool("SHADOW_DUAL_MICRO_ENRICH", "true"),
    )
