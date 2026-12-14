"""双池观测口径；只暴露实际生效值，不参与选池计算。"""
from __future__ import annotations


def build_pool_effective_config(cfg) -> dict:
    return {
        "dual_pool_enabled": bool(getattr(cfg, "dual_pool_enabled", False)),
        "watchlist_size": int(getattr(cfg, "watchlist_size", 0) or 0),
        "warmup_size": int(getattr(cfg, "warmup_size", 0) or 0),
        "crash_size": int(getattr(cfg, "crash_size", 0) or 0),
        "crash_drop_1m_ratio": float(getattr(cfg, "crash_drop_1m", 0) or 0),
        "crash_drop_3m_ratio": float(getattr(cfg, "crash_drop_3m", 0) or 0),
        "crash_hold_s": int(getattr(cfg, "crash_hold_sec", 0) or 0),
        "crash_low_7d_max_gap_ratio": float(
            getattr(cfg, "crash_low_7d_max_gap", 0) or 0
        ),
        "crash_replace_margin_multiple": float(
            getattr(cfg, "crash_replace_margin", 0) or 0
        ),
        "drop24h_entry_min_ratio": float(getattr(cfg, "drop24h_entry_min", 0) or 0),
        "warmup_drop24h_min_ratio": float(
            getattr(cfg, "warmup_drop24h_min", 0) or 0
        ),
        "warmup_max_24h_gain_ratio": float(
            getattr(cfg, "warmup_max_24h_gain", 0) or 0
        ),
        "warmup_max_90d_range_pos": float(
            getattr(cfg, "warmup_max_90d_range_pos", 0) or 0
        ),
        "drop_cap_ratio": float(getattr(cfg, "drop_cap", 0) or 0),
        "daily_new_low_tolerance_ratio": float(
            getattr(cfg, "daily_new_low_tolerance", 0) or 0
        ),
        "min_volume_24h_usdt": float(getattr(cfg, "min_volume_24h", 0) or 0),
        "min_listing_days": int(getattr(cfg, "min_listing_days", 0) or 0),
    }
