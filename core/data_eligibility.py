"""统一的数据资格快照。

该模块只做纯计算，不读取交易所、不修改策略状态。硬拦已拆除：Engine 仍写
cockpit 快照，但不再用本模块结论丢弃信号。
"""
from __future__ import annotations

import time
from dataclasses import asdict, dataclass, field
from typing import Iterable, Mapping, Optional


@dataclass(frozen=True)
class DataEligibilitySnapshot:
    symbol: str
    evaluated_ts_s: float
    eligible: bool
    primary_reason: str
    reasons: tuple[str, ...] = field(default_factory=tuple)
    blocking: bool = False
    warmup_age_s: float = 0.0
    warmup_required_s: float = 0.0
    tick_count: int = 0
    min_tick_count: int = 0
    last_trade_age_ms: Optional[float] = None
    max_stale_ms: float = 0.0
    max_gap_ms: float = 0.0
    allowed_max_gap_ms: float = 0.0

    def to_dict(self) -> dict:
        data = asdict(self)
        data["reasons"] = list(self.reasons)
        return data


def build_data_eligibility_snapshot(
    *,
    symbol: str,
    trades: Iterable[Mapping],
    first_trade_ts_s: float,
    cfg,
    evaluated_ts_s: Optional[float] = None,
) -> DataEligibilitySnapshot:
    """按现有 DQ 门的同一顺序计算结构化快照。

    ``timestamp`` 沿用 Engine 内部格式：Unix 秒。原因顺序保持
    warmup → low_ticks → stale → gap，确保迁移期间可逐条对账。
    """
    now_s = float(evaluated_ts_s if evaluated_ts_s is not None else time.time())
    rows = list(trades)
    warmup_required_s = float(getattr(cfg, "dq_warmup_sec", 0) or 0)
    min_tick_count = int(getattr(cfg, "dq_min_ticks", 0) or 0)
    max_stale_ms = float(getattr(cfg, "dq_max_stale_ms", 0) or 0)
    allowed_gap_ms = float(getattr(cfg, "dq_max_gap_ms", 0) or 0)
    warmup_age_s = max(0.0, now_s - float(first_trade_ts_s or 0.0))

    last_trade_age_ms: Optional[float] = None
    if rows:
        last_ts = float(rows[-1].get("timestamp", 0) or 0)
        if last_ts > 0:
            last_trade_age_ms = max(0.0, (now_s - last_ts) * 1000.0)

    observed_max_gap_ms = 0.0
    previous_ts: Optional[float] = None
    for trade in rows:
        trade_ts = float(trade.get("timestamp", 0) or 0)
        if previous_ts is not None and trade_ts > previous_ts:
            observed_max_gap_ms = max(observed_max_gap_ms, (trade_ts - previous_ts) * 1000.0)
        previous_ts = trade_ts

    reasons: list[str] = []
    if warmup_age_s < warmup_required_s:
        reasons.append("warmup")
    if len(rows) < min_tick_count:
        reasons.append("low_ticks")
    if last_trade_age_ms is not None and last_trade_age_ms > max_stale_ms:
        reasons.append("stale")
    if allowed_gap_ms > 0 and len(rows) >= 2 and observed_max_gap_ms > allowed_gap_ms:
        reasons.append("gap")

    return DataEligibilitySnapshot(
        symbol=symbol,
        evaluated_ts_s=now_s,
        eligible=not reasons,
        primary_reason=reasons[0] if reasons else "",
        reasons=tuple(reasons),
        blocking=False,
        warmup_age_s=warmup_age_s,
        warmup_required_s=warmup_required_s,
        tick_count=len(rows),
        min_tick_count=min_tick_count,
        last_trade_age_ms=last_trade_age_ms,
        max_stale_ms=max_stale_ms,
        max_gap_ms=observed_max_gap_ms,
        allowed_max_gap_ms=allowed_gap_ms,
    )
