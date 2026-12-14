"""R45 W底确认关卡纯函数（便于单测与回放）。"""
from __future__ import annotations


def should_skip_w_volume_shrink(
    *,
    enabled: bool,
    reanchor_count: int,
    drop_24h: float,
    bounce_from_anchor: float,
    bounce_speed: float,
    deep_drop_min: float,
    flush_bounce_min: float,
    bounce_speed_min: float,
) -> bool:
    """flush 型恢复不走 W底缩量门：重锚后基线失真，或深跌+暴力反弹。"""
    if not enabled:
        return False
    if reanchor_count >= 1:
        return True
    if (
        drop_24h >= deep_drop_min
        and bounce_from_anchor >= flush_bounce_min
        and bounce_speed >= bounce_speed_min
    ):
        return True
    return False
