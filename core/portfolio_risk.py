"""R45 组合风险快照与四道可配置风险门。

默认 ``observe``：计算“若执行会怎样”，只记录、不拦截。只有显式切换为
``enforce`` 且配置了对应上限（>0）时，调用方才可据此拒绝新增风险。
"""
from __future__ import annotations

import time
from dataclasses import asdict, dataclass, field
from typing import Optional


@dataclass(frozen=True)
class PlannedEntryRisk:
    strategy_id: str
    symbol: str
    margin_usdt: float
    leverage: float
    stop_loss_ratio: float

    @property
    def notional_usdt(self) -> float:
        return max(0.0, self.margin_usdt) * max(0.0, self.leverage)

    @property
    def worst_loss_usdt(self) -> float:
        return self.notional_usdt * max(0.0, self.stop_loss_ratio)


@dataclass(frozen=True)
class PortfolioRiskSnapshot:
    evaluated_ts_s: float
    mode: str
    action: str
    applied_action: str
    breach_codes: tuple[str, ...] = field(default_factory=tuple)
    position_count: int = 0
    pending_open_count: int = 0
    projected_position_count: int = 0
    total_margin_usdt: float = 0.0
    projected_margin_usdt: float = 0.0
    total_notional_usdt: float = 0.0
    projected_notional_usdt: float = 0.0
    worst_loss_usdt: float = 0.0
    projected_worst_loss_usdt: float = 0.0
    planned_worst_loss_usdt: float = 0.0
    symbol_projected_worst_loss_usdt: float = 0.0
    daily_loss_usdt: float = 0.0
    burst_entry_count: int = 0
    projected_burst_entry_count: int = 0
    strategy_margin_usdt: dict[str, float] = field(default_factory=dict)
    symbol_worst_loss_usdt: dict[str, float] = field(default_factory=dict)
    limits: dict[str, float] = field(default_factory=dict)
    planned_entry: Optional[dict] = None

    @property
    def blocks_new_risk(self) -> bool:
        return self.applied_action == "block"

    def to_dict(self) -> dict:
        data = asdict(self)
        data["breach_codes"] = list(self.breach_codes)
        data["blocks_new_risk"] = self.blocks_new_risk
        return data


@dataclass(frozen=True)
class PositionMark:
    """持仓展示/风险共用：真实数量×均价名义，不是计划保证金×杠杆。"""
    notional: float
    margin: float
    pnl_pct: float
    pnl_usdt: float


def position_mark_to_market(pos, cfg) -> PositionMark:
    """网页、Telegram、组合风险同一套：有数量和均价时名义=数量×均价。

    部分成交仓位的 ``total_cost_usdt`` 可能仍是计划预算；本函数只读估算，
    不回写持仓或历史成交账。
    """
    entry = float(getattr(pos, "entry_price", 0) or 0)
    px = float(getattr(pos, "current_price", 0) or entry or 0)
    amt = float(getattr(pos, "amount", 0) or 0)
    if amt <= 0:
        amt = float(getattr(pos, "quantity_base", 0) or 0)
    lev = float(getattr(pos, "effective_leverage", 0) or getattr(cfg, "leverage", 1) or 1)
    cost = float(getattr(pos, "total_cost_usdt", 0) or 0)
    if cost <= 0:
        cost = float(getattr(pos, "margin_committed_usdt", 0) or 0)
    if amt > 0 and entry > 0:
        notional = amt * entry
        cost = notional / lev if lev > 0 else cost
    else:
        notional = cost * lev if cost > 0 else amt * px
    if entry > 0 and px > 0 and amt > 0:
        pnl_pct = (px - entry) / entry
    else:
        pnl_pct = float(getattr(pos, "unrealized_pnl_pct", 0) or 0)
    return PositionMark(
        notional=notional,
        margin=cost,
        pnl_pct=pnl_pct,
        pnl_usdt=pnl_pct * notional if notional else 0.0,
    )


def _r45_position_risk(pos, cfg) -> tuple[float, float, float]:
    mark = position_mark_to_market(pos, cfg)
    entry = float(getattr(pos, "entry_price", 0) or 0)
    stop_price = float(getattr(pos, "last_native_sl", 0) or 0)
    if entry > 0 and stop_price > 0:
        stop_ratio = max(0.0, (entry - stop_price) / entry)
    else:
        stop_ratio = float(getattr(cfg, "hard_stop_pct", 0.03) or 0.03)
    return mark.margin, mark.notional, mark.notional * stop_ratio



def build_portfolio_risk_snapshot(state, cfg, planned: Optional[PlannedEntryRisk] = None,
                                  *, evaluated_ts_s: Optional[float] = None) -> PortfolioRiskSnapshot:
    now_s = float(evaluated_ts_s if evaluated_ts_s is not None else time.time())
    mode = str(getattr(cfg, "portfolio_risk_mode", "observe") or "observe").strip().lower()
    if mode not in {"observe", "enforce"}:
        mode = "observe"

    strategy_margin = {"r45": 0.0}
    symbol_worst: dict[str, float] = {}
    total_margin = total_notional = total_worst = 0.0
    for symbol, pos in dict(getattr(state, "positions", {}) or {}).items():
        margin, notional, worst = _r45_position_risk(pos, cfg)
        strategy_margin["r45"] += margin
        total_margin += margin
        total_notional += notional
        total_worst += worst
        symbol_worst[symbol] = symbol_worst.get(symbol, 0.0) + worst

    # 已提交但尚未成交/撤销的新增风险必须按最坏情况计入，不能只占一个
    # position_count 名额，否则并发挂单会绕过金额风险门。
    pending_risks = dict(getattr(state, "pending_entry_risk_by_key", {}) or {})
    for pending in pending_risks.values():
        try:
            strategy = str(pending.get("strategy_id") or "unknown")
            symbol = str(pending.get("symbol") or "")
            margin = max(0.0, float(pending.get("margin_usdt") or 0))
            leverage = max(0.0, float(pending.get("leverage") or 0))
            stop_ratio = max(0.0, float(pending.get("stop_loss_ratio") or 0))
        except (AttributeError, TypeError, ValueError):
            continue
        notional = margin * leverage
        worst = notional * stop_ratio
        strategy_margin[strategy] = strategy_margin.get(strategy, 0.0) + margin
        total_margin += margin
        total_notional += notional
        total_worst += worst
        if symbol:
            symbol_worst[symbol] = symbol_worst.get(symbol, 0.0) + worst

    position_count = len(getattr(state, "positions", {}) or {})
    pending_count = len(getattr(state, "pending_open_symbols", set()) or set())
    planned_margin = planned.margin_usdt if planned else 0.0
    planned_notional = planned.notional_usdt if planned else 0.0
    planned_worst = planned.worst_loss_usdt if planned else 0.0
    planned_symbol = planned.symbol if planned else ""
    projected_symbol_worst = symbol_worst.get(planned_symbol, 0.0) + planned_worst

    burst_window_s = max(0.0, float(getattr(cfg, "portfolio_burst_window_s", 60) or 0))
    global_entries = list(getattr(state, "portfolio_entry_ts_s", []) or [])
    if global_entries:
        recent_entries = sum(1 for ts in global_entries if now_s - float(ts) <= burst_window_s)
    else:
        # 兼容未重启的旧状态/恢复测试：没有全局序列时回退 R45 的 per-symbol 历史。
        recent_entries = 0
        for timestamps in (getattr(state, "recent_entry_ts", {}) or {}).values():
            recent_entries += sum(1 for ts in timestamps if now_s - float(ts) <= burst_window_s)
    projected_burst = recent_entries + (1 if planned else 0)
    daily_loss = max(
        float(getattr(state, "daily_loss_usdt", 0) or 0),
        max(0.0, -float(getattr(state, "daily_realized_pnl", 0) or 0)),
    )
    limits = {
        "max_worst_loss_usdt": float(getattr(cfg, "portfolio_max_worst_loss_usdt", 0) or 0),
        "max_symbol_worst_loss_usdt": float(getattr(cfg, "portfolio_max_symbol_worst_loss_usdt", 0) or 0),
        "burst_max_count": float(getattr(cfg, "portfolio_burst_max_count", 0) or 0),
        "daily_loss_limit_usdt": float(getattr(cfg, "portfolio_daily_loss_limit_usdt", 0) or 0),
    }
    projected_worst = total_worst + planned_worst
    breaches: list[str] = []
    if limits["max_worst_loss_usdt"] > 0 and projected_worst > limits["max_worst_loss_usdt"]:
        breaches.append("account_worst_loss")
    if (planned and limits["max_symbol_worst_loss_usdt"] > 0
            and projected_symbol_worst > limits["max_symbol_worst_loss_usdt"]):
        breaches.append("symbol_worst_loss")
    if limits["burst_max_count"] > 0 and projected_burst > limits["burst_max_count"]:
        breaches.append("burst_entries")
    if limits["daily_loss_limit_usdt"] > 0 and daily_loss >= limits["daily_loss_limit_usdt"]:
        breaches.append("daily_loss")

    action = "block" if breaches else "allow"
    applied_action = action if mode == "enforce" else "observe"
    return PortfolioRiskSnapshot(
        evaluated_ts_s=now_s,
        mode=mode,
        action=action,
        applied_action=applied_action,
        breach_codes=tuple(breaches),
        position_count=position_count,
        pending_open_count=pending_count,
        projected_position_count=position_count + pending_count + (1 if planned else 0),
        total_margin_usdt=total_margin,
        projected_margin_usdt=total_margin + planned_margin,
        total_notional_usdt=total_notional,
        projected_notional_usdt=total_notional + planned_notional,
        worst_loss_usdt=total_worst,
        projected_worst_loss_usdt=projected_worst,
        planned_worst_loss_usdt=planned_worst,
        symbol_projected_worst_loss_usdt=projected_symbol_worst,
        daily_loss_usdt=daily_loss,
        burst_entry_count=recent_entries,
        projected_burst_entry_count=projected_burst,
        strategy_margin_usdt=strategy_margin,
        symbol_worst_loss_usdt=symbol_worst,
        limits=limits,
        planned_entry=asdict(planned) if planned else None,
    )
