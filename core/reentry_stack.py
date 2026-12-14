"""同币再开亏损加档：36h 内价格亏损≥阈值加一档，最多 N 档；盈利清零。"""
from __future__ import annotations

import math
from typing import Iterable, Mapping, Sequence


DEFAULT_A_LADDER = (5.0, 5.5, 6.0, 6.5)
DEFAULT_B_LADDER = (0.50, 0.55, 0.60, 0.65)


def parse_ladder(raw: str | None, default: Sequence[float], *, n: int) -> tuple[float, ...]:
    """解析梯子；长度不足补末档，过长截断，非法数字直接拒绝。"""
    n = max(1, int(n))
    vals: list[float] = []
    text = str(raw or "").strip()
    if text:
        for part in text.split(","):
            part = part.strip()
            if not part:
                raise ValueError("梯子包含空档")
            try:
                value = float(part)
            except ValueError as exc:
                raise ValueError(f"梯子包含非法数字: {part!r}") from exc
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"梯子档位必须是有限正数，当前: {part!r}")
            vals.append(value)
    if not vals:
        vals = [float(x) for x in default]
    if not vals or any(not math.isfinite(x) or x <= 0 for x in vals):
        raise ValueError("默认梯子必须包含有限正数")
    if len(vals) < n:
        vals.extend([vals[-1]] * (n - len(vals)))
    return tuple(vals[:n])


def validate_ladder(
    raw: str | None,
    default: Sequence[float],
    *,
    n: int,
    upper: float,
    name: str,
) -> tuple[float, ...]:
    """启动/热更校验：档位须递增且落在策略分数合法范围内。"""
    vals = parse_ladder(raw, default, n=n)
    if any(value > upper for value in vals):
        raise ValueError(f"{name} 每档须 <= {upper:g}，当前: {vals}")
    if any(right < left for left, right in zip(vals, vals[1:])):
        raise ValueError(f"{name} 必须按档位非递减，当前: {vals}")
    return vals


def compute_reentry_tier(
    events: Iterable[Mapping],
    *,
    now_ts: float,
    window_s: float,
    loss_pct_min: float,
    max_tier: int,
) -> int:
    """按时间正序走窗口内平仓：盈利清零；亏损≥loss_pct_min 加一档；更小亏损不变。"""
    if window_s <= 0 or max_tier <= 0 or loss_pct_min <= 0:
        return 0
    rows: list[tuple[float, float]] = []
    for ev in events:
        try:
            ts = float(ev.get("ts") or 0)
            pct = float(ev.get("pnl_pct"))
        except (TypeError, ValueError):
            continue
        if ts <= 0 or now_ts - ts > window_s:
            continue
        rows.append((ts, pct))
    rows.sort(key=lambda x: x[0])
    tier = 0
    cap = int(max_tier)
    thresh = -abs(float(loss_pct_min))
    for _, pct in rows:
        if pct > 0:
            tier = 0
        elif pct <= thresh:
            tier = min(cap, tier + 1)
    return tier


def mins_for_tier(
    tier: int,
    *,
    a_ladder: Sequence[float],
    b_ladder: Sequence[float],
) -> tuple[float, float]:
    """档 0 → (0, 0) 表示不加在底门上；档 k≥1 取梯子第 k 档。"""
    if tier <= 0 or not a_ladder or not b_ladder:
        return 0.0, 0.0
    i = min(int(tier), len(a_ladder), len(b_ladder)) - 1
    return float(a_ladder[i]), float(b_ladder[i])
