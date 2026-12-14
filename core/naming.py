"""项目级正式命名与迁移工具。

这里只放稳定业务 ID 和纯命名转换，不放策略阈值或交易逻辑。
"""
from __future__ import annotations

import logging
from typing import Any, Mapping


log = logging.getLogger("naming")

STRATEGY_R45 = "r45"
STRATEGY_MANUAL = "manual"
STRATEGY_EXTERNAL = "external"
STRATEGY_RADAR = "radar"

STRATEGY_DISPLAY_NAMES = {
    STRATEGY_R45: "R45 抄底 LONG",
    STRATEGY_MANUAL: "手工仓位",
    STRATEGY_EXTERNAL: "外部订单/仓位",
    STRATEGY_RADAR: "Radar 急跌雷达",
}

_STRATEGY_ALIASES = {
    "yc4": STRATEGY_R45,
    "r45": STRATEGY_R45,
    "manual": STRATEGY_MANUAL,
    "external": STRATEGY_EXTERNAL,
    "radar": STRATEGY_RADAR,
}


def normalize_strategy_id(value: object, default: str = STRATEGY_EXTERNAL) -> str:
    """把旧策略名归一为稳定 ID；未知值保留，避免破坏外部扩展。"""
    raw = str(value or "").strip().lower()
    if not raw:
        return default
    return _STRATEGY_ALIASES.get(raw, raw)


def strategy_display_name(strategy_id: object) -> str:
    canonical = normalize_strategy_id(strategy_id)
    return STRATEGY_DISPLAY_NAMES.get(canonical, canonical.upper())


def prefer_canonical(
    values: Mapping[str, Any], canonical_name: str, *legacy_names: str,
    default: Any = None, context: str = "",
) -> Any:
    """新旧字段兼容读取：新名优先；有冲突时报警，禁止静默选择。"""
    canonical_present = canonical_name in values and values.get(canonical_name) is not None
    canonical_value = values.get(canonical_name) if canonical_present else None
    legacy_present = [name for name in legacy_names if name in values and values.get(name) is not None]
    if canonical_present:
        conflicts = [name for name in legacy_present if values.get(name) != canonical_value]
        if conflicts:
            prefix = f"{context}: " if context else ""
            log.warning(
                "%s正式字段 %s 与旧字段 %s 冲突；按规则使用正式字段",
                prefix, canonical_name, ",".join(conflicts),
            )
        return canonical_value
    if legacy_present:
        return values.get(legacy_present[0])
    return default
