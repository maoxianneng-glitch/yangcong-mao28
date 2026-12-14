"""
模块三：R45 执行引擎 + 动态风控 (Executor)
职责：从信号队列消费信号，市价入场，持仓后启动 R45 风控协程
支持 PAPER_TRADING 模拟交易模式（不真实下单，虚拟记录盈亏）

R45 风控: 动态硬止损(ATR) + 微峰交接后直线追踪 + profit_lock + 贤者时间 + 小黑屋

未武装满独立时间窗（峰值浮盈未达门槛），将 ATR/DHS 硬止损收到 HARD_STOP_PCT。
"""
from __future__ import annotations
import asyncio
import json
import math
import re
import time
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Callable, Optional, TYPE_CHECKING, Tuple

import ccxt

from core.config import Config
from core.models import Position, Signal
from core.naming import prefer_canonical
from core.radar_fourth_live import (
    ENTRY_NOTIONAL_USDT as FOURTH_ENTRY_NOTIONAL_USDT, RULE as FOURTH_RULE,
    FourthMicroConfig, allow_source as allow_entry_source,
    entry_policy as fourth_entry_policy, finite, live_quote as fourth_live_quote,
    margin_size as fourth_margin_size, stop_price as fourth_stop_price,
)
from core.portfolio_risk import PlannedEntryRisk, build_portfolio_risk_snapshot
from core.oms import (
    get_bound_oms, get_order_intent_snapshot, oms_is_bound, order_fill_stats,
    OrderStateUnknown, cancel_all_orders, cancel_order, mark_order_unknown,
    observe_order, submit_order,
)
from core.r45_exit import (
    can_split_partial,
    compute_r45_trailing_stop,
    partial_fill_ok,
    r45_trailing_deferred,
    r45_trailing_should_activate,
    should_auto_partial_close,
    should_micro_peak_close,
    should_stale_partial_close,
    micro_peak_handed_to_trail,
)
from core.state import AppState
from services.utils import now_ts, ts_to_str, pct_str
from services.logger import get_logger

if TYPE_CHECKING:
    pass

log = get_logger("executor")

_TRADES_FILE = Path(__file__).resolve().parent.parent / "data" / "trades.jsonl"

# 残留仓位告警 Telegram 节流：每个 symbol 每 60s 最多 1 次，最多发 2 次
# 对账成功（无残留）后重置，无残留时 pop 出去
_RESIDUAL_NOTIFY_INTERVAL = 60.0
_RESIDUAL_NOTIFY_MAX = 2
_RESIDUAL_NOTIFY_STATE: dict[str, dict] = {}

# 止损替换必须 per-symbol 串行；已提交但交易所回读不确定的订单必须先对账，
# 禁止下一轮直接再挂一笔。只保存在进程内，重启时由现有启动对账接管。
_STOP_REPLACE_LOCKS: dict[str, asyncio.Lock] = {}
_PENDING_NATIVE_STOPS: dict[str, dict] = {}
# Binance 条件单有最终一致窗口，短时间读不到不能当没挂上。但超过这个时长还在
# 条件单里看不到，就必须放弃这条未决记录：否则它会把该币的止损永久钉在旧价位，
# 追踪再也抬不上去。
_PENDING_NATIVE_STOP_TTL_S = 90.0


def close_fill_ledger(
    *,
    amount: float,
    entry_price: float,
    mark_price: float,
    fill_price: float | None = None,
    close_fee_usdt: float | None = None,
    entry_fee_usdt: float | None = None,
    entry_amount: float | None = None,
    fee_rate: float = 0.0005,
    fill_source: str = "",
) -> dict:
    """平仓账：优先成交均价，手续费有成交回显就用，否则按 taker 估算。

    ``entry_fee_usdt`` 是整笔入场单的手续费，覆盖开仓时的全部数量。分批平仓时
    要按本腿平掉的比例摊，否则最后一腿会背下整个开仓费：总费用没错，但每腿
    PnL、日胜率和 daily_max_loss 都会被扭曲。``entry_amount`` 给的是入场成交
    数量，缺失时退回不摊（保持旧行为）。
    """
    qty = float(amount or 0.0)
    entry = float(entry_price or 0.0)
    mark = float(mark_price or 0.0)
    try:
        fill = float(fill_price) if fill_price not in (None, "") else None
    except (TypeError, ValueError):
        fill = None
    if fill is not None and fill <= 0:
        fill = None
    exit_price = fill if fill is not None else mark
    source = str(fill_source or "") or (
        "exchange_fill" if fill is not None else "local_mark"
    )

    def _fee(raw: object, px: float, share: float = 1.0) -> float:
        if raw is not None:
            try:
                value = float(raw)
            except (TypeError, ValueError):
                value = -1.0
            if value >= 0:
                return value * share
        # 按费率估算时数量已经是本腿的量，不再乘比例。
        return qty * float(px or 0.0) * float(fee_rate or 0.0)

    try:
        entry_qty = float(entry_amount) if entry_amount not in (None, "") else 0.0
    except (TypeError, ValueError):
        entry_qty = 0.0
    entry_fee_share = (
        min(1.0, qty / entry_qty) if entry_qty > 0 and qty > 0 else 1.0
    )

    if entry <= 0 or qty <= 0:
        return {
            "exit_price": exit_price,
            "pnl_pct": 0.0,
            "pnl_usdt": 0.0,
            "fees_usdt": 0.0,
            "exit_fill_source": source,
            "used_exchange_fill": fill is not None,
        }
    pnl_pct = (exit_price - entry) / entry
    fees_usdt = (
        _fee(entry_fee_usdt, entry, entry_fee_share)
        + _fee(close_fee_usdt, exit_price)
    )
    pnl_usdt = qty * (exit_price - entry) - fees_usdt
    return {
        "exit_price": exit_price,
        "pnl_pct": pnl_pct,
        "pnl_usdt": pnl_usdt,
        "fees_usdt": fees_usdt,
        "exit_fill_source": source,
        "used_exchange_fill": fill is not None,
    }


def _resolve_close_fill(
    exchange, state: AppState, symbol: str, pos, close_order,
) -> dict:
    stats = order_fill_stats(close_order) if close_order else {
        "avg": None, "filled": None, "fee_usdt": None,
    }
    source = "position_close" if stats.get("avg") else ""
    oms = get_bound_oms(exchange) or getattr(state, "oms", None)
    opened = float(getattr(pos, "opened_at", 0) or 0)
    if stats.get("avg") is None and oms is not None:
        getter = getattr(oms, "latest_filled_reduce_intent", None)
        snap = getter(symbol, since_ts=opened) if callable(getter) else None
        if snap:
            stats = {
                "avg": snap.get("fill_price"),
                "filled": snap.get("filled"),
                "fee_usdt": snap.get("fee_usdt"),
            }
            source = str(snap.get("role") or "reduce")
    entry_fee = None
    entry_amount = None
    if oms is not None:
        if getattr(pos, "entry_rule", "") == FOURTH_RULE:
            getter = getattr(oms, "fourth_recovery_intent", None)
            candidate_id = getattr(pos, "candidate_id", "")
            entry = getter(symbol, candidate_id) if callable(getter) and candidate_id else None
        else:
            getter = getattr(oms, "latest_filled_intent", None)
            entry = getter("r45", symbol, side="buy") if callable(getter) else None
        if entry:
            if entry.get("fee_usdt") is not None:
                entry_fee = entry.get("fee_usdt")
            else:
                entry_fee = order_fill_stats(entry.get("order")).get("fee_usdt")
            # 入场成交数量：分批平仓时用它把开仓手续费按比例摊到本腿。
            entry_amount = entry.get("filled")
            if entry_amount is None:
                entry_amount = order_fill_stats(entry.get("order")).get("filled")
    return {
        "fill_price": stats.get("avg"),
        "close_fee_usdt": stats.get("fee_usdt"),
        "entry_fee_usdt": entry_fee,
        "entry_amount": entry_amount,
        "fill_source": source,
        "filled": stats.get("filled"),
    }


def _record_trade(record: dict) -> None:
    try:
        # JSONL 新写正式字段，同时保留旧字段供现有报表读取。
        record = dict(record)
        record.setdefault("strategy_id", "r45")
        record.setdefault("quantity_base", record.get("amount"))
        record.setdefault("execution_method", record.get("entry_type"))
        record.setdefault("margin_committed_usdt", record.get("cost_usdt"))
        record.setdefault("size_multiplier", record.get("position_mult"))
        record.setdefault("paper_trading", record.get("dry_run"))
        record.setdefault("event_ts_s", record.get("ts"))
        _TRADES_FILE.parent.mkdir(parents=True, exist_ok=True)
        with open(_TRADES_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
    except Exception as e:
        log.debug(f"trades.jsonl 写入失败: {e}")


# Binance -4424 错误信息正则：解析"cannot exceed Nx leverage"中的 N
# 示例: "binance {"code":-4424,"msg":"Current symbol leverage cannot exceed 5x leverage."}"
_LEVERAGE_LIMIT_RE = re.compile(r"cannot exceed\s+(\d+)\s*x", re.IGNORECASE)

# ── 保证金模式 / 杠杆 设置缓存（避免每次开仓都打 set_margin_mode / set_leverage）─────
# 币安客服反馈：高频调用 marginType 接口会触发 -4192 "Cooling-off Period"，即使
# 实际模式没变（-4046 "No need to change"）也会被风控计入调用次数。
# 解法：per-symbol 记一次成功结果，后续开同一 symbol 直接跳过。
# 进程内存即可（重启时重新协商一次没问题）。
_MARGIN_DONE: dict[str, str] = {}              # symbol -> 已确认的保证金模式（cross/isolated）
_LEVERAGE_DONE: dict[str, tuple[int, int]] = {}  # symbol -> (请求杠杆, 实际杠杆)
_ENTRY_PREFLIGHT_LOCKS: dict[str, asyncio.Lock] = {}

# 快速入场固定合同：不做成一组可随手热调的参数，避免把钱路径复杂化。
_ENTRY_BOOK_MAX_AGE_S = 1.0
# 流动性核验可用稍旧的本地盘口，避免闪崩时 1s 过期就打 REST、卡满 30s。
_ENTRY_LIQ_BOOK_MAX_AGE_S = 5.0
_ENTRY_ORDER_STATUS_TIMEOUT_S = 0.8
_ENTRY_MARKET_RETRIES = 3
_ENTRY_SIGNAL_MAX_AGE_S = 30.0
_ENTRY_MARKET_DATA_UNSET = object()

_POSITION_PROTECTION_REASON = "R45 持仓缺少已确认的交易所原生止损"


def _position_actual_leverage(position: dict) -> float:
    """读取交易所 positionRisk 返回的实际杠杆；缺失/异常时返回 0。"""
    info = position.get("info") if isinstance(position.get("info"), dict) else {}
    try:
        leverage = float(position.get("leverage") or info.get("leverage") or 0)
    except (TypeError, ValueError):
        return 0.0
    return leverage if leverage > 0 else 0.0


def _mark_position_protection_failed(state: AppState, symbol: str) -> None:
    """原生止损未确认时立即关闭新增风险门。"""
    state.position_sync_ok = False
    state.startup_ready = False
    state.readiness_reason = f"{_POSITION_PROTECTION_REASON}: {symbol}"
    # 仅用于区分“止损补挂失败”与其它 NOT_READY 原因；补挂成功后仍需复核 OMS。
    state.position_protection_blocked = True


def _refresh_position_protection_gate(state: AppState, cfg: Config) -> bool:
    """所有托管仓均有已确认止损后，按 OMS 状态安全恢复 READY。"""
    if cfg.paper_trading_enabled:
        state.position_sync_ok = True
        return True
    protected = all(
        bool(getattr(pos, "native_sl_order_id", ""))
        and float(getattr(pos, "last_native_sl", 0.0) or 0.0) > 0
        for pos in state.positions.values()
    )
    state.position_sync_ok = protected
    if not protected:
        return False
    oms_gate_stuck = not bool(getattr(state, "startup_ready", True))
    if (
        not bool(getattr(state, "position_protection_blocked", False))
        and not oms_gate_stuck
    ):
        return True

    oms = getattr(state, "oms", None)
    if oms is None:
        return True
    try:
        metrics = oms.metrics()
        oms_safe = bool(
            int(metrics.get("unresolved") or 0) == 0
            and int(metrics.get("active_blocker_count") or 0) == 0
            and int(metrics.get("pending_fill_adoptions") or 0) == 0
            and bool(oms.last_reconcile_ok)
        )
    except Exception:
        oms_safe = False
    if oms_safe:
        state.startup_ready = True
        state.readiness_reason = ""
        state.position_protection_blocked = False
        log.warning("全部托管仓位的交易所原生止损已确认，交易就绪门恢复 READY")
    return True


async def _set_leverage_with_fallback(exchange, symbol: str, desired: int) -> tuple[int, str]:
    """尝试把杠杆设到 desired，若被币安风控限制（-4424）自动降级重试。

    返回 (实际生效杠杆, 备注)。失败时返回 (desired, 错误文本)，由调用方决定是否继续。
    备注非空表示发生了降级或失败，调用方可据此发 Telegram 告警。
    """
    try:
        await exchange.set_leverage(desired, symbol)
        return desired, ""
    except Exception as e:
        err = str(e)
        # 不是 -4424 / cooling-off 之类的可降级错误，直接抛出由上层处理
        if "-4424" not in err and "cannot exceed" not in err.lower():
            return desired, err

        m = _LEVERAGE_LIMIT_RE.search(err)
        if not m:
            return desired, err
        max_allowed = int(m.group(1))
        if max_allowed >= desired or max_allowed <= 0:
            return desired, err

        # 二次尝试：用币安允许的最大值
        try:
            await exchange.set_leverage(max_allowed, symbol)
            return max_allowed, f"被币安限到 {max_allowed}x（原 {desired}x）"
        except Exception as e2:
            return desired, f"降级到 {max_allowed}x 也失败: {e2}"


def _prime_entry_settings_cache(positions: list[dict], cfg: Config) -> None:
    """用启动时已经取得的 positionRisk 批量结果预热账户设置缓存，不新增 REST。"""
    desired_mode = str(getattr(cfg, "margin_mode", "cross") or "cross").lower()
    desired_mode = desired_mode if desired_mode in {"cross", "isolated"} else "cross"
    desired_leverage = int(getattr(cfg, "leverage", 1) or 1)
    for position in positions or []:
        symbol = str(position.get("symbol") or "")
        if not symbol:
            continue
        info = position.get("info") if isinstance(position.get("info"), dict) else {}
        raw_mode = str(
            position.get("marginMode")
            or position.get("marginType")
            or info.get("marginType")
            or ""
        ).strip().lower()
        if raw_mode == "crossed":
            raw_mode = "cross"
        if raw_mode == desired_mode:
            _MARGIN_DONE[symbol] = desired_mode
        try:
            actual_leverage = int(float(position.get("leverage") or info.get("leverage") or 0))
        except (TypeError, ValueError):
            actual_leverage = 0
        if actual_leverage == desired_leverage:
            _LEVERAGE_DONE[symbol] = (desired_leverage, actual_leverage)


async def prepare_entry_settings(
    exchange, state: AppState, cfg: Config, symbol: str,
    notify_fn: Optional[Callable] = None,
) -> tuple[bool, float, str]:
    """提前确认保证金模式与杠杆；同币串行且成功后缓存。"""
    if cfg.paper_trading_enabled:
        return True, float(cfg.leverage), ""
    lock = _ENTRY_PREFLIGHT_LOCKS.setdefault(symbol, asyncio.Lock())
    async with lock:
        name = symbol.replace("/USDT:USDT", "")
        margin_raw = (getattr(cfg, "margin_mode", None) or "cross").strip().lower()
        margin_mode = margin_raw if margin_raw in ("cross", "isolated") else "cross"
        margin_zh = "全仓" if margin_mode == "cross" else "逐仓"
        if _MARGIN_DONE.get(symbol) != margin_mode:
            try:
                await exchange.set_margin_mode(margin_mode, symbol)
                _MARGIN_DONE[symbol] = margin_mode
                state.evt("💰", f"{name} {margin_zh}模式 ✓")
                await asyncio.sleep(0.8)
            except Exception as exc:
                err = str(exc).lower()
                if "-4046" in err or "no need to change" in err:
                    _MARGIN_DONE[symbol] = margin_mode
                else:
                    return False, float(cfg.leverage), f"无法确认{margin_zh}保证金模式: {exc}"

        cached = _LEVERAGE_DONE.get(symbol)
        if cached is not None and cached[0] == cfg.leverage:
            return True, float(cached[1]), ""

        actual, note = await _set_leverage_with_fallback(exchange, symbol, cfg.leverage)
        if note and actual == cfg.leverage:
            return False, float(cfg.leverage), f"设置杠杆失败: {note}"
        _LEVERAGE_DONE[symbol] = (int(cfg.leverage), int(actual))
        if note and actual != cfg.leverage:
            state.evt("💰", f"{name} 杠杆降级为 {actual}x（原 {cfg.leverage}x）")
            log.warning(f"[{symbol}] 杠杆降级: {note}")
            _notify(
                state, notify_fn,
                f"⚠️ [{symbol}] 杠杆被币安风控限制\n"
                f"原计划 {cfg.leverage}x → 实际 {actual}x\n"
                f"仓位价值会按 {actual}x 计算。",
            )
        else:
            state.evt("💰", f"{name} 杠杆设置 {actual}x ✓")
        return True, float(actual), ""


def _hedge_long_params(cfg: Config) -> dict:
    if cfg.binance_hedge_mode:
        return {"positionSide": "LONG"}
    return {}


def _reduce_only_params(cfg: Config) -> dict:
    if cfg.binance_hedge_mode:
        return {}
    return {"reduceOnly": True}


def _notify(state: AppState, notify_fn, msg: str) -> None:
    """发送通知并注册任务到 background_tasks，防止异常静默丢失"""
    if notify_fn:
        t = asyncio.create_task(notify_fn(msg))
        state.track_background_task(t)


def _spawn_background(state: AppState, coro, name: str | None = None) -> asyncio.Task:
    t = asyncio.create_task(coro, name=name)
    state.track_background_task(t)
    return t


def _research_execution_stage(state: AppState, signal: Signal, stage: str,
                            decision: str, reason: str = "", **context) -> None:
    store = getattr(state, "research_store", None)
    candidate_id = getattr(signal, "candidate_id", "")
    if store is None or not candidate_id:
        return
    try:
        store.record_funnel_event(
            candidate_id=candidate_id, strategy="r45", symbol=signal.symbol,
            stage=stage, decision=decision, reason=reason, context=context,
            discovery_id=getattr(signal, "discovery_id", ""),
            discovery_source=getattr(signal, "discovery_source", ""),
        )
    except Exception:
        pass


def _research_entry_timing(
    state: AppState, signal: Signal, stage: str, *,
    event_ts_s: float | None = None, **context,
) -> None:
    """入场逐段时钟；旁路写失败不得改变交易流程。"""
    store = getattr(state, "research_store", None)
    candidate_id = str(getattr(signal, "candidate_id", "") or "")
    if store is None or not candidate_id or not hasattr(store, "link_execution_timing"):
        return
    try:
        store.link_execution_timing(
            candidate_id=candidate_id,
            stage=stage,
            event_ts_s=event_ts_s if event_ts_s is not None else now_ts(),
            context=context,
        )
    except Exception:
        pass


def _research_close_result(state: AppState, pos: Position, reason: str,
                         pnl_usdt: float | None, exit_price: float | None = None) -> None:
    store = getattr(state, "research_store", None)
    if store is None or not getattr(pos, "candidate_id", ""):
        return
    try:
        store.record_funnel_event(
            candidate_id=pos.candidate_id, strategy="r45", symbol=pos.symbol,
            stage="position_exit", decision="closed", reason=reason,
            context={"pnl_usdt": pnl_usdt, "exit_price": exit_price},
            discovery_id=getattr(pos, "discovery_id", ""),
            discovery_source=getattr(pos, "discovery_source", ""),
        )
        realized_return_ratio = None
        if exit_price is not None and pos.entry_price > 0:
            raw_return = (float(exit_price) - pos.entry_price) / pos.entry_price
            realized_return_ratio = raw_return if pos.side != "short" else -raw_return
        store.link_execution(
            candidate_id=pos.candidate_id, execution_status="CLOSED",
            exit_reason=reason, realized_pnl=pnl_usdt, exit_price=exit_price,
            realized_return_ratio=realized_return_ratio,
            execution_phase="exit",
        )
    except Exception:
        pass


def _research_position_opened(state: AppState, signal: Signal,
                              execution_method: str) -> None:
    store = getattr(state, "research_store", None)
    if store is None or not getattr(signal, "candidate_id", ""):
        return
    try:
        store.record_funnel_event(
            candidate_id=signal.candidate_id, strategy="r45", symbol=signal.symbol,
            stage="position_opened", decision="opened", reason=execution_method,
            discovery_id=getattr(signal, "discovery_id", ""),
            discovery_source=getattr(signal, "discovery_source", ""),
        )
        store.link_execution(
            candidate_id=signal.candidate_id, execution_status="OPENED",
            execution_method=execution_method, position_origin="strategy",
            execution_phase="entry",
        )
        _research_entry_timing(state, signal, "position_opened")
    except Exception:
        pass


def _live_micro_open(state: AppState, cfg, signal: Signal, entry_price: float,
                     entry_type: str, atr_pct: float | None = None,
                     execution_observed_ts_s: float | None = None,
                     position_opened_ts_s: float | None = None) -> None:
    try:
        from core.live_micro import on_live_open
        on_live_open(
            state,
            symbol=signal.symbol,
            candidate_id=str(getattr(signal, "candidate_id", "") or ""),
            entry_price=float(entry_price or 0.0),
            signal=signal,
            fill_source=str(entry_type or "exchange"),
            cfg=cfg,
            atr_pct=atr_pct,
            execution_observed_ts_s=execution_observed_ts_s,
            position_opened_ts_s=position_opened_ts_s,
        )
    except Exception:
        pass


def _live_micro_exit(state: AppState, cfg, pos, *, exit_price: float, reason: str,
                     pnl_usdt: float | None = None, pnl_pct: float | None = None,
                     fees_usdt: float | None = None,
                     closed_amount: float | None = None,
                     remaining_amount: float | None = None,
                     is_final: bool = True,
                     accounting_source: str = "estimated_or_unknown",
                     leg_id: str = "") -> None:
    if pos is None:
        return
    try:
        from core.live_micro import on_live_exit
        on_live_exit(
            state,
            symbol=str(getattr(pos, "symbol", "") or ""),
            candidate_id=str(getattr(pos, "candidate_id", "") or ""),
            entry_price=float(getattr(pos, "entry_price", 0.0) or 0.0),
            exit_price=float(exit_price or 0.0),
            reason=str(reason or ""),
            pnl_usdt=pnl_usdt,
            pnl_pct=pnl_pct,
            fees_usdt=fees_usdt,
            cfg=cfg,
            discovery_id=str(getattr(pos, "discovery_id", "") or ""),
            impact_score_A=float(getattr(pos, "impact_score_A", 0.0) or 0.0),
            b_final=float(getattr(pos, "b_final", 0.0) or 0.0),
            signal_strength_S=(
                float(getattr(pos, "impact_score_A", 0.0) or 0.0)
                * float(getattr(pos, "b_final", 0.0) or 0.0)
            ),
            execution_observed_ts_s=now_ts(),
            position_opened_ts_s=float(getattr(pos, "opened_at", 0.0) or 0.0),
            position=pos,
            closed_amount=(
                float(getattr(pos, "amount", 0.0) or 0.0)
                if closed_amount is None else float(closed_amount)
            ),
            remaining_amount=(
                0.0 if is_final and remaining_amount is None
                else remaining_amount
            ),
            is_final=is_final,
            accounting_source=accounting_source,
            leg_id=leg_id,
        )
    except Exception:
        pass


def _live_close_accounting_source(ledger, resolved) -> str:
    """只给研究账标注证据来源；坏字段不能中断已完成的平仓收尾。"""
    try:
        if not ledger.get("used_exchange_fill"):
            return "mark_price_and_fee_rate_estimate"
        if (resolved.get("close_fee_usdt") is not None
                and resolved.get("entry_fee_usdt") is not None
                and float(resolved.get("entry_amount") or 0) > 0):
            return "exchange_verified"
        return "exchange_price_fee_estimate"
    except Exception:
        return "estimated_or_unknown"


# ─────────────────────────────────────────────────────────────────────────────
# 启动恢复：从交易所拉取实际持仓，重建本地状态 + 风控协程
# ─────────────────────────────────────────────────────────────────────────────

def _recover_entry_meta_from_oms(state: AppState, symbol: str) -> dict:
    """从不可变 OMS 意图恢复 candidate 与最早可证明的入场时间。"""
    oms = getattr(state, "oms", None)
    if oms is None or not hasattr(oms, "latest_filled_intent"):
        return {}
    try:
        return oms.latest_filled_intent("r45", symbol, side="buy") or {}
    except Exception as exc:
        log.warning(f"[{symbol}] 启动恢复读 OMS 成交归属失败: {exc}")
        return {}


def _recover_fourth_policy(state, symbol, saved, entry_price, amount, *, candidate_id=""):
    persisted = getattr(state, "oms", None)
    lookup = getattr(persisted, "fourth_recovery_intent", None)
    saved_id = str(saved.get("candidate_id") or "")
    floor = finite(saved.get("structure_floor"))
    if saved.get("entry_rule") == FOURTH_RULE and floor and floor > 0:
        if not candidate_id or candidate_id == saved_id:
            return {"entry_rule": FOURTH_RULE, "structure_floor": floor}
    if not callable(lookup):
        return {}
    match = candidate_id or saved_id
    meta = lookup(symbol, match)
    if not meta:
        return {}
    policy = meta.get("entry_policy") or {}
    floor = finite(policy.get("floor"))
    if policy.get("rule") != FOURTH_RULE or not floor or floor <= 0:
        return {}
    if not match:
        # An unmatched historical intent must prove the recovered exchange position.
        old_fill = finite(meta.get("filled"))
        old_price = finite(meta.get("fill_price"))
        if (not old_fill or not old_price or abs(amount - old_fill) > old_fill * 1e-6
                or abs(entry_price - old_price) > old_price * 1e-6):
            return {}
        latest = _recover_entry_meta_from_oms(state, symbol)
        if (latest and latest.get("candidate_id") != meta.get("candidate_id")
                and float(latest.get("created_ts") or 0) > float(meta.get("created_ts") or 0)):
            return {}
        last_exit = persisted.latest_filled_reduce_intent(symbol)
        if last_exit and float(last_exit.get("created_ts") or 0) >= float(meta.get("created_ts") or 0):
            return {}
    return {"entry_rule": FOURTH_RULE, "structure_floor": floor}


def _recover_strict_fill_from_oms(state: AppState, symbol: str) -> str:
    """从已对账为 FILLED 的 OMS 意图恢复候选归属，并补记严格档成交次数。"""
    meta = _recover_entry_meta_from_oms(state, symbol)
    candidate_id = str(meta.get("candidate_id") or "")
    if candidate_id and state.record_recovered_strict_fill(symbol, candidate_id):
        return candidate_id
    # candidate 对不上当前/墓碑 episode 时不能猜归属。持仓恢复仍可单独读取
    # OMS 元数据，但严格档成交计数必须以 state 明确认领成功为准。
    return ""


async def recover_positions(exchange, state: AppState, cfg: Config,
                            notify_fn: Optional[Callable] = None) -> int:
    """
    启动时调用：查询交易所实际持仓，恢复到本地 state.positions，
    并为每个仓位启动风控协程。返回恢复的持仓数量。
    """
    if cfg.paper_trading_enabled:
        state.position_sync_ok = True
        return 0
    try:
        positions = await exchange.fetch_positions()
    except Exception as e:
        state.position_sync_ok = False
        log.error(f"恢复持仓：fetch_positions 失败: {e}")
        return 0

    # Research archival may reuse only this successful full account snapshot.
    # Include manual and short positions; local R45 emptiness is not account flatness.
    from core.path_archive import publish_account_snapshot
    publish_account_snapshot(state, positions)
    # fetch_positions 在币安 USDT-M 通常同时返回各交易对的 marginMode/leverage。
    # 复用这次启动查询填缓存，避免首个信号再重复 set_margin_mode/set_leverage。
    _prime_entry_settings_cache(positions, cfg)

    saved_meta = state.load_saved_positions(cfg)
    if saved_meta:
        log.info(f"♻️ 本地持仓元数据: {len(saved_meta)} 条记录")

    recovered = 0
    for p in positions:
        amt = abs(float(p.get("contracts", 0) or 0))
        if amt <= 0:
            continue
        side = (p.get("side") or "").lower()
        if side != "long":
            continue
        symbol = p.get("symbol", "")
        if not symbol or not symbol.endswith("USDT:USDT"):
            continue

        # 手动持仓白名单：bot 完全不接管（不挂止损 / 不启动风控），仅 /positions 展示
        if symbol in cfg.manual_hold_set:
            log.info(f"[{symbol}] 🖐 手动持仓白名单，跳过启动恢复（bot 不托管）")
            continue

        entry_price = float(p.get("entryPrice", 0) or 0)
        mark_price  = float(p.get("markPrice", 0) or entry_price)
        if entry_price <= 0:
            continue

        # ── 清理残留委托单（旧止损、未撤的限价单等）──────────
        try:
            await cancel_all_orders(exchange, symbol)
            log.info(f"[{symbol}] ♻️ 已清理残留委托单")
        except Exception as e:
            log.debug(f"[{symbol}] 清理残留委托(可忽略): {e}")

        atr_pct  = await _calc_atr_pct(exchange, symbol, cfg)

        # 从本地持久化数据补全元信息
        meta = saved_meta.get(symbol, {})
        recovered_entry_meta = _recover_entry_meta_from_oms(state, symbol)
        recovered_candidate_id = str(
            recovered_entry_meta.get("candidate_id") or ""
        )
        if recovered_candidate_id:
            state.record_recovered_strict_fill(symbol, recovered_candidate_id)
        recovered_opened_at = float(
            meta.get("opened_at")
            or recovered_entry_meta.get("created_ts")
            or now_ts()
        )

        exchange_leverage = _position_actual_leverage(p)
        try:
            saved_leverage = float(meta.get("effective_leverage", 0.0) or 0.0)
        except (TypeError, ValueError):
            saved_leverage = 0.0
        effective_leverage = exchange_leverage or saved_leverage or float(cfg.leverage)
        saved_margin = prefer_canonical(
            meta, "margin_committed_usdt", "total_cost_usdt",
            default=0.0, context=f"{symbol} 持仓恢复",
        )
        # 交易所回报存在时以真实杠杆重建风险敞口；仅在缺失时回退本地历史元数据。
        recovered_margin = (
            amt * entry_price / exchange_leverage
            if exchange_leverage > 0
            else saved_margin or (amt * entry_price / max(effective_leverage, 1.0))
        )

        position = Position(
            symbol          = symbol,
            side            = "long",
            entry_price     = entry_price,
            amount          = amt,
            entry_type      = "recovered",
            position_origin = "recovered",
            current_price   = mark_price,
            opened_at       = recovered_opened_at,
            peak_price      = max(entry_price, mark_price, meta.get("peak_price", 0)),
            trailing_atr_pct= meta.get("trailing_atr_pct", atr_pct),
            total_cost_usdt = recovered_margin,
            trailing_active = meta.get("trailing_active", False),
            trailing_stop_price = meta.get("trailing_stop_price", 0.0),
            last_native_sl  = meta.get("last_native_sl", 0.0),
            native_sl_order_id = meta.get("native_sl_order_id", ""),
            impact_score_A  = prefer_canonical(
                meta, "impact_score_A",
                default=0.0, context=f"{symbol} 持仓恢复",
            ),
            b_final         = prefer_canonical(
                meta, "b_final", default=0.0,
                context=f"{symbol} 持仓恢复",
            ),
            a_components    = meta.get("a_components") or {},
            position_mult   = prefer_canonical(
                meta, "size_multiplier", "position_mult", default=1.0,
                context=f"{symbol} 持仓恢复",
            ),
            risk_template   = meta.get("risk_template", ""),
            effective_leverage = effective_leverage,
            btc_assist_until_ms = meta.get("btc_assist_until_ms", 0),
            candidate_id    = meta.get("candidate_id", "") or recovered_candidate_id,
            discovery_id    = meta.get("discovery_id", ""),
            discovery_source= meta.get("discovery_source", ""),
            partial_close_done = bool(meta.get("partial_close_done", False)),
            partial_close_intent_key = str(
                meta.get("partial_close_intent_key", "") or ""
            ),
            **_recover_fourth_policy(state, symbol, meta, entry_price, amt),
        )

        async with state.lock:
            state.positions[symbol] = position
            state.save_positions()

        # 恢复时挂原生止损 (R45 动态硬止损)
        # 关键：若已保存的 last_native_sl / trailing_stop_price 高于初始硬止损，
        # 用更高的那个，避免重启后把已 trailing 上移的止损退回入场底价。
        _recovered_sl_id = None
        if not cfg.paper_trading_enabled:
            eff_hs = cfg.effective_hard_stop(atr_pct)
            hard_stop_default = fourth_stop_price(entry_price * (1 - eff_hs), position)
            saved_sl = max(
                float(meta.get("last_native_sl", 0.0) or 0.0),
                float(meta.get("trailing_stop_price", 0.0) or 0.0),
            )
            # 安全 buffer：保留的止损价不能贴/超过当前 mark（防止保存数据异常）
            if (position.entry_rule != FOURTH_RULE and saved_sl > 0
                    and mark_price > 0 and saved_sl >= mark_price * 0.999):
                log.warning(
                    f"[{symbol}] 保存的止损价 {saved_sl:.6f} ≥ 当前 mark "
                    f"{mark_price:.6f}*0.999，弃用回退到默认硬止损 {hard_stop_default:.6f}"
                )
                saved_sl = 0.0
            hard_stop = max(hard_stop_default, saved_sl)
            if saved_sl > 0 and hard_stop > hard_stop_default:
                log.info(
                    f"[{symbol}] 恢复时沿用已保存的更高止损 {hard_stop:.6f} "
                    f"(默认硬止损 {hard_stop_default:.6f})"
                )
            # Phase 1.6：启动恢复时止损用真实 qty (amt 已是 fetch_positions 返回值，
            # 这里其实就是真实 qty；保留对账逻辑以防未来 amt 被修改)
            if position.entry_rule == FOURTH_RULE and mark_price <= hard_stop:
                _mark_position_protection_failed(state, symbol)
                if await _close_position(exchange, state, cfg, symbol, mark_price, "hard_stop", notify_fn):
                    continue
            _recovered_sl_id = await _replace_native_stop_loss(exchange, symbol, amt, hard_stop, cfg)
            if _recovered_sl_id:
                async with state.lock:
                    if symbol in state.positions:
                        state.positions[symbol].last_native_sl = _exchange_price(
                            exchange, symbol, hard_stop
                        )
                        state.positions[symbol].native_sl_order_id = _recovered_sl_id
                        # trailing 状态原样保留：高于默认止损时维持 active
                        if hard_stop > hard_stop_default:
                            state.positions[symbol].trailing_active = True
                            state.positions[symbol].trailing_stop_price = hard_stop
                        state.save_positions()
            else:
                _mark_position_protection_failed(state, symbol)

        _spawn_background(
            state,
            _risk_monitor(exchange, state, cfg, symbol, notify_fn, _recovered_sl_id),
            name=f"risk_{symbol}",
        )

        name = symbol.replace("/USDT:USDT", "")
        pnl_pct = (mark_price - entry_price) / entry_price * 100
        log.info(
            f"[{symbol}] ♻️ 持仓恢复 | 入场:{entry_price:.6f} | "
            f"当前:{mark_price:.6f} | 浮盈:{pnl_pct:+.2f}% | ATR:{atr_pct*100:.1f}%"
        )
        state.evt("♻️", f"{name} 持仓恢复 入场:{entry_price:.6f} 浮盈:{pnl_pct:+.2f}%")
        recovered += 1

    if recovered:
        msg = f"♻️ 启动恢复：从交易所找回 {recovered} 个持仓，风控已接管"
        log.info(msg)
        _notify(state, notify_fn, msg)
    else:
        log.info("启动恢复：交易所无 LONG 持仓")

    # 仓位已平或迟到成交：即使当前没有持仓，也要把 OMS 成交补进活跃/墓碑计数。
    strict_symbols = set(state.strict_drop_episodes) | set(
        state.strict_drop_episode_tombstones
    )
    recovered_strict = False
    for symbol in strict_symbols:
        if _recover_strict_fill_from_oms(state, symbol):
            recovered_strict = True
    if recovered_strict:
        state.save_positions()

    _refresh_position_protection_gate(state, cfg)
    return recovered


# ─────────────────────────────────────────────────────────────────────────────
# 执行入口：信号消费循环
# ─────────────────────────────────────────────────────────────────────────────

async def executor_loop(exchange, state: AppState, cfg: Config,
                         notify_fn: Optional[Callable] = None, *,
                         market_data_exchange=_ENTRY_MARKET_DATA_UNSET) -> None:
    log.info(f"Executor 启动 | 模式: {'模拟交易(PAPER)' if cfg.paper_trading_enabled else '实盘'}，等待信号...")

    while True:
        try:
            signal: Signal = await state.signal_queue.get()
        except asyncio.CancelledError:
            break

        if not allow_entry_source(cfg, signal):
            _research_execution_stage(state, signal, "signal_queue", "rejected", "entry_source_mismatch")
            state.release_strict_candidate(signal.symbol, signal.candidate_id)
            continue

        _research_entry_timing(
            state, signal, "signal_queue_dequeued",
            queue_wait_ms=max(0.0, now_ts() - float(signal.created_at or 0.0)) * 1000.0,
        )

        if signal.symbol in cfg.manual_hold_set:
            log.info(f"[{signal.symbol}] 手动持仓白名单，丢弃 R45 信号（策略不接管）")
            state.release_strict_candidate(signal.symbol, signal.candidate_id)
            continue

        if state.manual_entry_paused:
            log.info(f"[{signal.symbol}] 系统暂停，信号丢弃")
            state.release_strict_candidate(signal.symbol, signal.candidate_id)
            continue

        # ── 当日统计重置（仅用于 TUI 展示，不做熔断）─────────────
        state.maybe_reset_daily()

        signal_age = now_ts() - signal.created_at
        if _entry_signal_expired(signal_age):
            log.info(f"[{signal.symbol}] 信号过时({signal_age:.0f}s > {_ENTRY_SIGNAL_MAX_AGE_S:.0f}s)，丢弃")
            _research_execution_stage(
                state, signal, "signal_queue", "rejected", "signal_expired",
                signal_age_s=signal_age,
            )
            state.release_strict_candidate(signal.symbol, signal.candidate_id)
            continue

        _spawn_guarded_open(
            exchange, state, cfg, signal, notify_fn,
            market_data_exchange=market_data_exchange,
        )


def _cached_entry_book(
    state: Optional[AppState], symbol: str, *, notional_usdt: float = 0.0,
    max_age_s: Optional[float] = None,
) -> dict:
    observer = getattr(state, "wall_ledger_observer", None) if state is not None else None
    snapshot = getattr(observer, "atomic_book_snapshot", None)
    if not callable(snapshot):
        return {}
    try:
        book = snapshot(
            symbol,
            max_age_s=(
                float(max_age_s) if max_age_s is not None else _ENTRY_BOOK_MAX_AGE_S
            ),
            simulated_notional_usdt=notional_usdt or None,
        )
    except Exception:
        return {}
    if str((book or {}).get("book_status") or "") not in {"ok", "partial"}:
        return {}
    if float((book or {}).get("best_bid_price") or 0) <= 0:
        return {}
    if float((book or {}).get("best_ask_price") or 0) <= 0:
        return {}
    return dict(book)


async def _check_entry_liquidity(
    exchange, symbol: str, cfg: Config, state: Optional[AppState] = None,
) -> tuple[bool, str]:
    """本地墙和内存成交额能算再拦；缺数据放行，热路径不再打 REST。

    有买卖价时价差 > entry_spread_max 仍拒；有 24h 量且低于门仍拒。
    问不到盘口不再当成不健康，避免闪崩时卡在 ticker 上把市价单也拦掉。
    """
    del exchange  # 入场核验不再走公开 REST。
    spread_max = getattr(cfg, "entry_spread_max", 0) or 0
    vol_min = getattr(cfg, "entry_volume_min", 0) or 0
    if spread_max <= 0 and vol_min <= 0:
        return True, ""
    book = _cached_entry_book(
        state, symbol, max_age_s=_ENTRY_LIQ_BOOK_MAX_AGE_S,
    )
    bid = float(book.get("best_bid_price") or 0)
    ask = float(book.get("best_ask_price") or 0)
    last = (bid + ask) / 2.0 if bid > 0 and ask > 0 else 0.0
    coin = state.history_data.get(symbol) if state is not None else None
    vol = float(getattr(coin, "vol_24h_usdt", 0) or 0)

    if spread_max > 0 and bid > 0 and ask > 0 and last > 0:
        spread = (ask - bid) / last
        if spread > spread_max:
            return False, f"盘口价差异常 {spread*100:.2f}% > {spread_max*100:.1f}%"
    if vol_min > 0 and vol > 0 and vol < vol_min:
        return False, f"24h 成交额骤降 {vol:,.0f}U < {vol_min:,.0f}U"
    return True, ""


class _EntryOpenReservation:
    """Event-loop-owned bookkeeping, released synchronously and idempotently."""
    def __init__(self, state, signal):
        self.state = state
        self.symbol = signal.symbol
        self.candidate_id = str(signal.candidate_id or "")
        self.key = (self.symbol, self.candidate_id)
        self.risk_key = f"r45:{self.symbol}"
        self.pending_risk = None

    @classmethod
    def claim(cls, state, signal):
        reservation = cls(state, signal)
        if reservation.key in state.entry_open_owners:
            return None
        state.entry_open_owners[reservation.key] = reservation
        return reservation

    def claim_pending(self, risk):
        self.pending_risk = risk
        self.state.pending_entry_risk_by_key[self.risk_key] = risk
        self.state.pending_open_symbols.add(self.symbol)

    def release(self):
        state = self.state
        if state.entry_open_owners.get(self.key) is not self:
            return
        # No awaits/I/O: a second cancellation cannot interrupt bookkeeping.
        # Object identity prevents an old task removing a replacement's risk.
        if (self.pending_risk is not None
                and state.pending_entry_risk_by_key.get(self.risk_key) is self.pending_risk):
            state.pending_entry_risk_by_key.pop(self.risk_key, None)
            state.pending_open_symbols.discard(self.symbol)
        state.release_strict_candidate(self.symbol, self.candidate_id)
        state.entry_open_owners.pop(self.key, None)


def _spawn_guarded_open(exchange, state, cfg, signal, notify_fn, *,
                        market_data_exchange=_ENTRY_MARKET_DATA_UNSET):
    # Claim before task creation, so cancel-before-first-turn has an owner too.
    reservation = _EntryOpenReservation.claim(state, signal)
    if reservation is None:
        return None
    coro = _guarded_open(exchange, state, cfg, signal, notify_fn,
                         market_data_exchange=market_data_exchange,
                         _reservation=reservation)
    try:
        task = _spawn_background(state, coro, name=f"open_{signal.symbol}")
    except BaseException:
        coro.close()
        reservation.release()
        raise
    def finished(done):
        reservation.release()
        if not done.cancelled():
            exc = done.exception()
            if exc is not None:
                log.error("[%s] 开仓任务异常结束 candidate=%s: %s",
                          signal.symbol, signal.candidate_id, exc,
                          exc_info=(type(exc), exc, exc.__traceback__))

    task.add_done_callback(finished)
    return task


async def _guarded_open(exchange, state: AppState, cfg: Config,
                         signal: Signal, notify_fn, *,
                         market_data_exchange=_ENTRY_MARKET_DATA_UNSET,
                         _reservation=None) -> None:
    reservation = _reservation or _EntryOpenReservation.claim(state, signal)
    if reservation is None:
        return
    try:
        await _open_reserved_candidate(exchange, state, cfg, signal, notify_fn,
            reservation, market_data_exchange=market_data_exchange)
    finally:
        reservation.release()


async def _open_reserved_candidate(exchange, state: AppState, cfg: Config,
                         signal: Signal, notify_fn, reservation, *,
                         market_data_exchange=_ENTRY_MARKET_DATA_UNSET) -> None:
    """pending_open_symbols + lock 防止突破 max_positions"""
    async with state.lock:
        if not allow_entry_source(cfg, signal):
            _research_execution_stage(state, signal, "executor_risk", "rejected", "entry_source_mismatch")
            return
        if getattr(signal, "entry_rule", "") == FOURTH_RULE and (
            signal.symbol in state.positions or signal.symbol in state.pending_open_symbols
            or state.fourth_entry_restricted(signal.symbol)
        ):
            _research_execution_stage(state, signal, "executor_risk", "rejected", "fourth_symbol_unavailable")
            return
        if signal.symbol in cfg.manual_hold_set:
            log.info(f"[{signal.symbol}] 手动持仓白名单，拒绝 R45 开仓（策略不接管）")
            return
        if getattr(signal, "entry_rule", "") == FOURTH_RULE:
            breadth_ok, breadth_reason = state.decide_breadth_ladder(
                signal.symbol, signal.trigger_price, cfg, observe_only=True,
            )
            _research_execution_stage(
                state, signal, "breadth_ladder", "observed", breadth_reason,
                would_block=not breadth_ok, down_ratio=state.market_breadth.get("down_ratio"),
            )
        else:
            breadth_ok, breadth_reason = state.decide_breadth_ladder(signal.symbol, signal.trigger_price, cfg)
            if not breadth_ok:
                log.info(f"[{signal.symbol}] 信号拒绝（收绿阶梯）：{breadth_reason}")
                state.evt(
                    "🚫",
                    f"{signal.symbol.replace('/USDT:USDT','')} 收绿阶梯：{breadth_reason}",
                )
                _research_execution_stage(
                    state, signal, "breadth_ladder", "rejected", breadth_reason,
                )
                return
        signal_drop_24h = float(getattr(signal, "drop_24h", 0.0) or 0.0)
        if cfg.drop_cap < 1.0 and signal_drop_24h > cfg.drop_cap:
            reason = (
                f"24h真实回撤 {signal_drop_24h*100:.1f}% > "
                f"封顶 {cfg.drop_cap*100:.1f}%"
            )
            log.warning(f"[{signal.symbol}] 信号拒绝（跌幅封顶）：{reason}")
            state.evt(
                "🚫",
                f"{signal.symbol.replace('/USDT:USDT','')} 跌幅封顶：{reason}",
            )
            _research_execution_stage(state, signal, "executor_risk", "rejected", "drop_cap")
            return
        strict_episode_id = str(getattr(signal, "strict_episode_id", "") or "")
        if strict_episode_id:
            strict_ok, strict_reason = state.strict_reserved_candidate_allowed(
                signal.symbol, strict_episode_id, signal.candidate_id, cfg,
            )
            if strict_ok and (
                signal.symbol in state.pending_open_symbols
                or signal.symbol in state.positions
            ):
                strict_ok, strict_reason = False, "strict_episode_symbol_busy"
            if not strict_ok:
                log.info(
                    f"[{signal.symbol}] 高振幅严格档信号拒绝：{strict_reason}"
                )
                _research_execution_stage(
                    state, signal, "strict_episode_gate", "rejected", strict_reason,
                )
                return
        ok, reason = state.can_open_position(signal.symbol, cfg.max_positions, cfg)
        if not ok:
            log.info(f"[{signal.symbol}] 信号拒绝：{reason}")
            _research_execution_stage(state, signal, "executor_risk", "rejected", reason)
            return
        existing_pos = state.positions.get(signal.symbol)
        if existing_pos and cfg.stack_require_activated_enabled and not existing_pos.trailing_active:
            # 弱叠仓例外：认 impact_score_A vs live_stack_exception_a_min。
            _gate_score = float(getattr(signal, "impact_score_A", 0.0) or 0.0)
            _need = float(getattr(cfg, "live_stack_exception_a_min", 5.0) or 5.0)
            strong_stack = (
                _gate_score >= _need
                or signal.vol_spike >= cfg.stack_exception_min_vol_spike
            )
            if not strong_stack:
                log.info(
                    f"[{signal.symbol}] 弱叠仓保护：旧仓未激活追踪止损，"
                    f"A={_gate_score:.1f} < {_need:.1f} "
                    f"且放量={signal.vol_spike:.1f}x < {cfg.stack_exception_min_vol_spike:.1f}x"
                )
                state.evt(
                    "🚫",
                    f"{signal.symbol.replace('/USDT:USDT','')} 弱叠仓保护：旧仓未激活 trailing",
                )
                _research_execution_stage(state, signal, "executor_risk", "rejected", "weak_stack")
                return
            log.warning(
                f"[{signal.symbol}] 弱叠仓保护例外通过：旧仓未激活 trailing，"
                f"A={_gate_score:.1f} 放量={signal.vol_spike:.1f}x"
            )
        ok2, reason2 = state.check_reentry_allowed(signal.symbol, signal.trigger_price, cfg)
        if not ok2:
            log.info(f"[{signal.symbol}] 信号拒绝（再开仓限制）：{reason2}")
            state.evt("🚫", f"{signal.symbol.replace('/USDT:USDT','')} 再开仓限制：{reason2}")
            _research_execution_stage(state, signal, "executor_risk", "rejected", reason2)
            return
        # 跨 R45/V34 的组合风险预演。默认 observe 只留痕；只有显式配置
        # PORTFOLIO_RISK_MODE=enforce 才在执行层拦截，Engine 信号生成不受影响。
        multiplier_limit = float(getattr(cfg, "position_mult_max", 0) or 0)
        effective_multiplier = (
            min(signal.position_mult, multiplier_limit)
            if multiplier_limit > 0 else signal.position_mult
        )
        stop_loss_ratio = float(getattr(cfg, "hard_stop_pct", 0.03) or 0.03)
        if bool(getattr(cfg, "dynamic_hard_stop", False)):
            stop_loss_ratio = max(
                stop_loss_ratio,
                float(getattr(cfg, "dhs_cap_pct", stop_loss_ratio) or stop_loss_ratio),
            )
        planned_risk = PlannedEntryRisk(
            strategy_id="r45",
            symbol=signal.symbol,
            margin_usdt=fourth_margin_size(
                cfg, signal, float(cfg.margin_budget_usdt) * float(effective_multiplier), cfg.leverage,
            ),
            leverage=float(cfg.leverage),
            stop_loss_ratio=stop_loss_ratio,
        )
        risk_snapshot = build_portfolio_risk_snapshot(state, cfg, planned_risk)
        risk_data = risk_snapshot.to_dict()
        state.portfolio_risk_snapshot = risk_data
        state.portfolio_risk_observations.append(risk_data)
        _research_execution_stage(
            state, signal, "portfolio_risk", risk_snapshot.applied_action,
            ",".join(risk_snapshot.breach_codes), snapshot=risk_data,
        )
        store = getattr(state, "research_store", None)
        if store is not None and getattr(signal, "candidate_id", ""):
            try:
                store.link_execution(
                    candidate_id=signal.candidate_id,
                    portfolio_risk_action=risk_snapshot.applied_action,
                    portfolio_risk=risk_data,
                )
            except Exception:
                pass
        if risk_snapshot.blocks_new_risk:
            risk_reason = "组合风险门: " + ",".join(risk_snapshot.breach_codes)
            log.warning(f"[{signal.symbol}] {risk_reason}")
            state.evt("🚫", f"{signal.symbol.replace('/USDT:USDT','')} {risk_reason}")
            return
        pending_risk = {
            "strategy_id": planned_risk.strategy_id,
            "symbol": planned_risk.symbol,
            "margin_usdt": planned_risk.margin_usdt,
            "leverage": planned_risk.leverage,
            "stop_loss_ratio": planned_risk.stop_loss_ratio,
        }
        reservation.claim_pending(pending_risk)
        _research_execution_stage(state, signal, "executor_risk", "passed")
        _research_entry_timing(state, signal, "executor_risk_passed")
    entry_market_data = (
        exchange
        if market_data_exchange is _ENTRY_MARKET_DATA_UNSET
        else market_data_exchange
    )
    # 方案 B: 盘口健康检查（锁外做，避免 fetch_ticker 阻塞 lock）
    liquidity_started = now_ts()
    _research_entry_timing(
        state, signal, "liquidity_check_started", event_ts_s=liquidity_started,
    )
    liq_ok, liq_reason = await _check_entry_liquidity(
        entry_market_data, signal.symbol, cfg, state,
    )
    _research_entry_timing(
        state, signal, "liquidity_check_completed",
        liquidity_ok=int(bool(liq_ok)),
        elapsed_ms=max(0.0, now_ts() - liquidity_started) * 1000.0,
    )
    if not liq_ok:
        log.warning(f"[{signal.symbol}] 信号拒绝（盘口异常）：{liq_reason}")
        state.evt("🚫", f"{signal.symbol.replace('/USDT:USDT','')} 盘口异常：{liq_reason}")
        _research_execution_stage(state, signal, "liquidity", "rejected", liq_reason)
        return
    try:
        await _open_position(
            exchange, state, cfg, signal, notify_fn,
            market_data_exchange=entry_market_data,
        )
    except asyncio.CancelledError:
        raise
    except Exception as e:
        # _open_position 主流程意外异常 → 应急接管：
        # 查交易所真实仓位，若已建仓则补建 Position + 补挂止损 + 启动风控
        log.exception(f"[{signal.symbol}] _open_position 异常，启动应急接管: {e}")
        state.evt("🚨", f"{signal.symbol.replace('/USDT:USDT','')} 入场异常 → 应急接管")
        try:
            adopted = await _emergency_adopt(
                exchange, state, cfg, signal.symbol, signal, notify_fn
            )
            if not adopted:
                _mark_position_protection_failed(state, signal.symbol)
        except Exception as ex:
            log.exception(f"[{signal.symbol}] 应急接管调用异常: {ex}")


# ─────────────────────────────────────────────────────────────────────────────
# 入场与异常后应急接管
# ─────────────────────────────────────────────────────────────────────────────

def _risk_monitor_running(state: AppState, symbol: str) -> bool:
    """检查该 symbol 的 _risk_monitor 协程是否已经在跑，避免应急接管重复启动"""
    task_name = f"risk_{symbol}"
    for t in state.background_tasks:
        if not t.done() and t.get_name() == task_name:
            return True
    return False


async def release_r45_to_manual(
    state: AppState, cfg: Config, symbol: str,
) -> Tuple[bool, str]:
    """把 R45 本地仓交给手动白名单。先写 extra 再 pop，避免孤儿扫描再接管。

    不撤止损、不平仓、不开追踪、不改 .env 的 MANUAL_HOLD_SYMBOLS。
    写 extra 失败则本地仓不动。确认时仓已平掉：不写 extra；若本拍刚写入则立刻回滚。
    """
    from core.manual_hold_registry import (
        add_manual_hold_symbol,
        load_extra_symbols,
        normalize_manual_symbol,
        remove_manual_hold_symbol,
    )
    from core.manual_hold_risk import set_trail_opt_in

    canon = normalize_manual_symbol(symbol)
    if not canon:
        return False, "标的无效"
    name = canon.replace("/USDT:USDT", "")
    if canon not in state.positions:
        if canon in load_extra_symbols():
            return True, f"{name} 已在手动白名单（本地无 R45 仓可交）"
        return True, f"{name} 仓已平掉，未写入手动白名单"
    env_before = cfg.manual_hold_symbols
    try:
        added = add_manual_hold_symbol(canon)
    except Exception as e:
        log.error("[%s] 改手动写 extra 失败，未交出本地仓: %s", canon, e)
        return False, f"白名单写入失败，未交出本地仓: {e}"
    if canon not in load_extra_symbols():
        return False, "白名单写入后仍读不到，未交出本地仓"
    async with state.lock:
        popped = state.positions.pop(canon, None) is not None
        if popped:
            state.save_positions()
    if not popped:
        if added:
            try:
                remove_manual_hold_symbol(canon)
            except Exception as e:
                log.error("[%s] 仓已平掉，回滚 extra 失败: %s", canon, e)
                return False, f"仓已平掉，但白名单回滚失败: {e}"
            log.warning("[%s] 改手动时仓已平掉，已从 extra 拿掉", canon)
            return True, f"{name} 仓已平掉，未写入手动白名单"
        return True, f"{name} 已在手动白名单（本地无 R45 仓可交）"
    try:
        set_trail_opt_in(canon, False)
    except Exception as e:
        log.warning("[%s] 改手动后关追踪标记失败: %s", canon, e)
    _refresh_position_protection_gate(state, cfg)
    if cfg.manual_hold_symbols != env_before:
        log.error("[%s] 改手动后 manual_hold_symbols 被改动，应保持原样", canon)
    log.warning("[%s] 已改手动：extra 已写，本地仓已交，追踪未开", canon)
    state.evt("🖐", f"{name} 已改手动，R45 退出托管")
    return True, (
        f"{name} 已改手动。R45 不再管这仓；已挂止损保留；追踪未开。"
    )


async def _emergency_adopt(exchange, state: AppState, cfg: Config,
                           symbol: str, signal: Optional[Signal],
                           notify_fn: Optional[Callable], *,
                           candidate_id: str = "", confirmed_fill: dict | None = None) -> bool:
    """
    _open_position 主流程异常退出后的应急接管：
    - 查交易所真实仓位
    - 有真实 LONG 仓：补建本地 Position（若缺）+ 撤旧条件单 + 补挂硬止损 + 启动 risk_monitor（若未启动）
    - 无真实仓位：只告警，并清理本地可能残留的 Position

    注意：全程被更高层 try/except 包裹，此函数内部任何异常也不得外抛。
    返回是否已经安全完成验仓；供 OMS 运行期决定能否重新打开 READY 门。
    """
    if cfg.paper_trading_enabled:
        return True
    if symbol in cfg.manual_hold_set:
        async with state.lock:
            if state.positions.pop(symbol, None) is not None:
                state.save_positions()
        log.warning(f"[{symbol}] 手动持仓白名单，跳过应急接管（不撤单、不平仓）")
        return True
    try:
        real_amt = 0.0
        real_entry = 0.0
        real_mark = 0.0
        real_leverage = 0.0
        try:
            positions = await exchange.fetch_positions([symbol])
        except Exception as e:
            log.error(f"[{symbol}] 应急接管 fetch_positions 失败: {e}")
            _notify(state, notify_fn,
                    f"🚨 {symbol} 入场流程异常且无法确认真实仓位，请立即在交易所人工检查！")
            return False

        for p in positions:
            if p.get("symbol") == symbol and (p.get("side") or "").lower() == "long":
                real_amt = abs(float(p.get("contracts", 0) or 0))
                real_entry = float(p.get("entryPrice", 0) or 0)
                real_mark = float(p.get("markPrice", 0) or real_entry)
                real_leverage = _position_actual_leverage(p)
                break

        if real_amt <= 0 or real_entry <= 0:
            if confirmed_fill is not None:
                oms = getattr(state, "oms", None)
                exit_fill = oms.latest_filled_reduce_intent(
                    symbol, since_ts=float(confirmed_fill.get("created_ts") or 0),
                ) if oms is not None else None
                acquired = order_fill_stats(confirmed_fill.get("order"))["filled"] or 0.0
                reduced = float((exit_fill or {}).get("filled") or 0)
                if acquired <= 0 or reduced < acquired:
                    log.warning(f"[{symbol}] 已有成交回报但持仓暂未同步，继续等待接管")
                    return False
            log.info(f"[{symbol}] 应急接管：交易所无真实 LONG 仓，安全退出")
            async with state.lock:
                state.positions.pop(symbol, None)
                state.save_positions()
            _notify(state, notify_fn, f"⚠️ {symbol} 入场流程异常但交易所无仓位，已安全清理")
            return True

        if symbol not in state.positions:
            try:
                atr_pct_local = await _calc_atr_pct(exchange, symbol, cfg)
            except Exception:
                atr_pct_local = cfg.trailing_min_pct
            position = Position(
                symbol          = symbol,
                side            = "long",
                entry_price     = real_entry,
                amount          = real_amt,
                entry_type      = "adopted",
                position_origin = "external",
                current_price   = real_entry,
                opened_at       = now_ts(),
                peak_price      = real_entry,
                trailing_atr_pct= atr_pct_local,
                total_cost_usdt = real_amt * real_entry / max(real_leverage or cfg.leverage, 1),
                impact_score_A  = signal.impact_score_A if signal else 0.0,
                b_final         = signal.b_final if signal else 0.0,
                a_components    = dict(getattr(signal, "a_components", None) or {}) if signal else {},
                position_mult   = signal.position_mult if signal else 1.0,
                risk_template   = getattr(signal, "risk_template", "") if signal else "",
                candidate_id    = (
                    getattr(signal, "candidate_id", "") if signal else candidate_id
                ),
                discovery_id    = getattr(signal, "discovery_id", "") if signal else "",
                discovery_source= getattr(signal, "discovery_source", "") if signal else "",
                effective_leverage = real_leverage or float(cfg.leverage),
                **({"entry_rule": signal.entry_rule, "structure_floor": signal.structure_floor}
                   if getattr(signal, "entry_rule", "") == FOURTH_RULE
                   else _recover_fourth_policy(state, symbol, {}, real_entry, real_amt,
                                               candidate_id=candidate_id)),
            )
            async with state.lock:
                state.positions[symbol] = position
                state.record_entry(
                    symbol,
                    real_entry,
                    candidate_id=(
                        getattr(signal, "candidate_id", "") if signal else candidate_id
                    ),
                    strict_episode_id=(
                        getattr(signal, "strict_episode_id", "") if signal else ""
                    ),
                    strict_foot_low=(
                        getattr(signal, "strict_foot_low", 0.0) if signal else 0.0
                    ),
                )
                state.save_positions()
            log.warning(
                f"[{symbol}] 应急接管：补建 Position amount={real_amt} entry={real_entry:.6f}"
            )
        else:
            # UNKNOWN 订单可能是对已有仓位的加仓。以交易所净仓为准同步本地
            # 数量/均价，避免 READY 恢复后继续按旧数量管理止损。
            async with state.lock:
                existing = state.positions[symbol]
                existing.amount = real_amt
                existing.entry_price = real_entry
                existing.current_price = real_entry
                existing.peak_price = max(float(existing.peak_price or 0), real_entry)
                adopted_leverage = real_leverage or float(
                    getattr(existing, "effective_leverage", 0.0) or cfg.leverage
                )
                existing.total_cost_usdt = real_amt * real_entry / max(adopted_leverage, 1)
                existing.effective_leverage = adopted_leverage
                if candidate_id and not getattr(existing, "candidate_id", ""):
                    existing.candidate_id = candidate_id
                if signal and not getattr(existing, "discovery_id", ""):
                    existing.discovery_id = getattr(signal, "discovery_id", "")
                    existing.discovery_source = getattr(signal, "discovery_source", "")
                state.save_positions()

        pos_ref = state.positions[symbol]
        eff_hs = cfg.effective_hard_stop(pos_ref.trailing_atr_pct or cfg.trailing_min_pct)
        hard_stop_price = fourth_stop_price(real_entry * (1 - eff_hs), pos_ref)
        saved_stop = max(
            float(getattr(pos_ref, "last_native_sl", 0) or 0),
            float(getattr(pos_ref, "trailing_stop_price", 0) or 0),
        )
        if saved_stop > 0 and (pos_ref.entry_rule == FOURTH_RULE or real_mark <= 0 or saved_stop < real_mark * 0.999):
            hard_stop_price = max(hard_stop_price, saved_stop)

        if pos_ref.entry_rule == FOURTH_RULE and real_mark and real_mark <= hard_stop_price:
            _mark_position_protection_failed(state, symbol)
            if await _close_position(exchange, state, cfg, symbol, real_mark, "hard_stop", notify_fn):
                return True
        sl_order_id = await _replace_native_stop_loss(exchange, symbol, real_amt, hard_stop_price, cfg)
        if sl_order_id:
            async with state.lock:
                if symbol in state.positions:
                    state.positions[symbol].last_native_sl = _exchange_price(
                        exchange, symbol, hard_stop_price
                    )
                    state.positions[symbol].native_sl_order_id = sl_order_id
                    state.save_positions()
            _refresh_position_protection_gate(state, cfg)
            log.warning(f"[{symbol}] 应急接管：补挂硬止损 @ {hard_stop_price:.6f}")
        else:
            log.error(f"[{symbol}] 🚨 应急接管：补挂止损失败，仓位仅靠轮询保护")
            _mark_position_protection_failed(state, symbol)

        if not _risk_monitor_running(state, symbol):
            _spawn_background(
                state,
                _risk_monitor(exchange, state, cfg, symbol, notify_fn, sl_order_id),
                name=f"risk_{symbol}",
            )
            log.warning(f"[{symbol}] 应急接管：启动 _risk_monitor")

        _notify(state, notify_fn,
                f"🛡️ {symbol} 入场流程异常但交易所已建仓\n"
                f"已自动接管：amount={real_amt} entry={real_entry:.6f}\n"
                f"硬止损 @ {hard_stop_price:.6f} (-{eff_hs*100:.1f}%)"
                + ("" if sl_order_id else "\n❗ 止损单挂失败，请立即人工检查！"))
        return bool(sl_order_id)
    except Exception as e:
        log.exception(f"[{symbol}] 应急接管本身也异常: {e}")
        _notify(state, notify_fn,
                f"🚨🚨 {symbol} 入场异常后应急接管也失败: {e}\n请立即人工介入！")
        return False


async def _open_position(exchange, state: AppState, cfg: Config,
                          signal: Signal,
                          notify_fn: Optional[Callable], *,
                          market_data_exchange=_ENTRY_MARKET_DATA_UNSET) -> None:
    symbol = signal.symbol
    if not allow_entry_source(cfg, signal):
        return
    is_fourth = getattr(signal, "entry_rule", "") == FOURTH_RULE
    if is_fourth and (finite(signal.entry_atr_pct) is None or signal.entry_atr_pct <= 0):
        return
    preflight_started = now_ts()
    _research_entry_timing(
        state, signal, "entry_preflight_started", event_ts_s=preflight_started,
    )
    # 防御性兜底 clamp（engine 侧已 clamp，这里是第二道防线，防未来其他路径直接构造 Signal 绕过）
    _pm_max = getattr(cfg, "position_mult_max", 0) or 0
    _eff_mult = min(signal.position_mult, _pm_max) if _pm_max > 0 else signal.position_mult
    if _eff_mult != signal.position_mult:
        log.warning(
            f"[{symbol}] ⚠️ executor 兜底仓位乘数封顶: {signal.position_mult:.2f}x → {_eff_mult:.1f}x"
        )
    async with state.lock:
        existing_position = state.positions.get(symbol)
        is_stack = existing_position is not None
        stack_old_amount = existing_position.amount if existing_position else 0.0
        stack_old_entry = existing_position.entry_price if existing_position else 0.0
    if is_fourth and is_stack:
        return
    action_label = "加仓" if is_stack else "入场"
    log.info(
        f"[{symbol}] R45 开始{action_label} | 触发价:{signal.trigger_price:.6f} "
        f"| A={signal.impact_score_A:.1f} B={signal.b_final:.3f} "
        f"S={signal.signal_strength_S:.1f} | 仓位{_eff_mult:.1f}x"
    )

    name = symbol.replace("/USDT:USDT", "")
    state.evt("💰", f"{name} 收到信号 → 开始{'模拟' if cfg.paper_trading_enabled else ''}{action_label}")

    # 左脚阶段已经后台预热；这里复用同一把 per-symbol 锁做最终确认。
    margin_raw = (getattr(cfg, "margin_mode", None) or "cross").strip().lower()
    margin_mode = margin_raw if margin_raw in ("cross", "isolated") else "cross"
    margin_zh = "全仓" if margin_mode == "cross" else "逐仓"
    preflight_ok, effective_leverage, preflight_reason = await prepare_entry_settings(
        exchange, state, cfg, symbol, notify_fn,
    )
    if not preflight_ok:
        log.error(f"[{symbol}] {preflight_reason}，拒绝本次开仓")
        state.evt("🚫", f"{name} {preflight_reason}")
        reason_code = (
            "margin_mode_unknown" if "保证金模式" in preflight_reason
            else "leverage_unknown"
        )
        _research_execution_stage(
            state, signal, "execution_preflight", "rejected", reason_code,
            error=preflight_reason,
        )
        return

    _research_entry_timing(
        state, signal, "entry_preflight_completed",
        elapsed_ms=max(0.0, now_ts() - preflight_started) * 1000.0,
        paper=int(bool(cfg.paper_trading_enabled)),
    )

    # ── 模拟交易模式：虚拟成交 ─────────────────────────────────────────
    position_size_usdt = fourth_margin_size(cfg, signal, cfg.margin_budget_usdt * _eff_mult, effective_leverage)
    if cfg.paper_trading_enabled:
        filled_amount, entry_price, entry_type = await _paper_fill(
            exchange, symbol, cfg, position_size_usdt, effective_leverage
        )
    else:
        signal_age = max(0.0, now_ts() - float(signal.created_at or 0.0))
        if _entry_signal_expired(signal_age):
            reason = (
                f"signal_expired_after_market_data:{signal_age:.3f}s>"
                f"{_ENTRY_SIGNAL_MAX_AGE_S:.3f}s"
            )
            log.info(f"[{symbol}] 行情等待后信号已过时，拒绝提交市价 | {reason}")
            _research_execution_stage(
                state, signal, "execution_preflight", "rejected", reason,
                signal_age_s=signal_age,
            )
            return
        # 合格信号直接市价；数量用本地卖一，没有就用信号价。不再先挂 IOC、
        # 也不再为询价打 REST。
        ioc_started = now_ts()
        _research_entry_timing(
            state, signal, "ioc_started", event_ts_s=ioc_started,
        )
        filled_amount, entry_price, entry_type = await _place_market_entry(
            exchange, state, symbol, cfg, position_size_usdt, effective_leverage,
            candidate_id=getattr(signal, "candidate_id", ""),
            signal_ts=signal.created_at,
            reference_price=signal.trigger_price,
            market_data_exchange=market_data_exchange,
            **({"fourth_signal": signal} if is_fourth else {}),
        )
        _research_entry_timing(
            state, signal, "ioc_completed",
            elapsed_ms=max(0.0, now_ts() - ioc_started) * 1000.0,
            filled_amount=float(filled_amount or 0.0),
            execution_method=entry_type,
        )

    if filled_amount == 0 or entry_price == 0:
        err = _LAST_ORDER_ERROR.pop(symbol, "")
        low = err.lower()
        if "-4192" in err or "cooling-off" in low or "cooling off" in low:
            reason = "币安冷静期 (-4192)：账户高频操作被风控限制，通常 15-60 分钟解除"
        elif "-4061" in err or "position side" in low:
            reason = "持仓模式不匹配 (-4061)：检查 BINANCE_HEDGE_MODE 与币安账户设置是否一致"
        elif "余额不足" in err or "insufficientfunds" in low or "-2018" in err or "-2019" in err:
            reason = "余额不足：请检查可用 USDT"
        elif "-1121" in err:
            reason = "交易对无效 (-1121)：可能已下架"
        elif "-4131" in err or "percent price" in low:
            reason = "价格偏离保护 (-4131)：最优价距离标记价过远"
        elif err:
            reason = f"下单异常: {err[:120]}"
        else:
            reason = "市价入场未成交"
        state.evt("💰", f"{name} ✗ 入场未成交 → 放弃")
        log.info(f"[{symbol}] 入场未成交，放弃 | {reason}")
        _notify(state, notify_fn, f"⚠️ [{symbol}] 入场失败\n原因: {reason}")
        _research_execution_stage(state, signal, "execution", "rejected", reason)
        return

    # 这里只知道“本进程已经观察到成交结果”的时刻；交易所真实 fill ts
    # 未被下单 helper 返回，研究账不得把这个值冒充真实成交时间。
    fill_observed_ts_s = now_ts()
    _research_entry_timing(
        state, signal, "fill_observed", event_ts_s=fill_observed_ts_s,
        execution_method=entry_type,
    )

    _research_execution_stage(
        state, signal, "execution", "filled", entry_type,
        fill_price=entry_price, filled_amount=filled_amount,
    )
    store = getattr(state, "research_store", None)
    if store is not None and getattr(signal, "candidate_id", ""):
        try:
            slippage_bps = (
                (entry_price - signal.trigger_price) / signal.trigger_price * 10000.0
                if signal.trigger_price > 0 else None
            )
            store.link_execution(
                candidate_id=signal.candidate_id, execution_status="FILLED",
                fill_price=entry_price, slippage_bps=slippage_bps,
                execution_method=entry_type, position_origin="strategy",
                execution_phase="entry",
                event_ts_s=fill_observed_ts_s,
            )
        except Exception:
            pass

    # ── 计算 ATR 自适应回撤比例 ──────────────────────────────────────
    atr_pct = signal.entry_atr_pct if is_fourth else await _calc_atr_pct(exchange, symbol, cfg)
    state.evt("💰", f"{name} ATR回撤:{atr_pct*100:.1f}% (自适应)")
    log.info(f"[{symbol}] ATR 自适应回撤比例: {atr_pct*100:.1f}%")

    # 本次已确认成交的实际保证金；预算只决定委托目标，不能当作成交账。
    entry_margin_usdt = filled_amount * entry_price / effective_leverage

    # ── 开仓后对账：确认交易所真实持仓 ────────────────────────────────
    if not cfg.paper_trading_enabled:
        expected_amount = filled_amount
        expected_entry = entry_price
        if is_stack:
            expected_amount = stack_old_amount + filled_amount
            if expected_amount > 0:
                expected_entry = (
                    stack_old_amount * stack_old_entry + filled_amount * entry_price
                ) / expected_amount
        filled_amount, entry_price = await _reconcile_position(
            exchange, state, symbol, expected_amount, expected_entry, notify_fn
        )
    elif is_stack:
        # 模拟交易没有交易所总仓位可对账，本地按成交数量做加权均价。
        total_amt = stack_old_amount + filled_amount
        if total_amt > 0:
            entry_price = (
                stack_old_amount * stack_old_entry + filled_amount * entry_price
            ) / total_amt
            filled_amount = total_amt

    # 对账结果是总仓位。加仓时重建总保证金，不能叠加计划预算，
    # 也不能把对账后的总仓位误当成本次新增成交。
    position_margin_usdt = filled_amount * entry_price / effective_leverage
    if not is_stack:
        entry_margin_usdt = position_margin_usdt

    if is_stack:
        async with state.lock:
            position = state.positions.get(symbol)
            if not position:
                raise RuntimeError(f"{symbol} 加仓时本地 Position 消失")
            old_amount = position.amount
            position.amount = filled_amount
            position.entry_price = entry_price
            position.current_price = entry_price
            position.peak_price = max(position.peak_price, entry_price)
            position.margin_committed_usdt = position_margin_usdt
            position.impact_score_A = max(position.impact_score_A, signal.impact_score_A)
            position.b_final = max(position.b_final, signal.b_final)
            if getattr(signal, "a_components", None):
                position.a_components = dict(signal.a_components)
            position.position_mult = max(position.position_mult, _eff_mult)
            if getattr(signal, "risk_template", "") and not position.risk_template:
                position.risk_template = signal.risk_template
            position.effective_leverage = effective_leverage
            if not position.trailing_atr_pct:
                position.trailing_atr_pct = atr_pct
            state.record_entry(
                symbol,
                entry_price,
                candidate_id=signal.candidate_id,
                strict_episode_id=signal.strict_episode_id,
                strict_foot_low=signal.strict_foot_low,
            )
            state.save_positions()
        _research_position_opened(state, signal, entry_type)

        sl_order_id = None
        eff_hs = cfg.effective_hard_stop(atr_pct)
        hard_stop_price = entry_price * (1 - eff_hs)
        stop_price = hard_stop_price
        async with state.lock:
            p_stop = state.positions.get(symbol)
            if p_stop and p_stop.trailing_active and p_stop.trailing_stop_price > 0:
                stop_price = p_stop.trailing_stop_price

        if not cfg.paper_trading_enabled:
            sl_order_id = await _replace_native_stop_loss(
                exchange, symbol, filled_amount, stop_price, cfg
            )
            if sl_order_id:
                async with state.lock:
                    if symbol in state.positions:
                        state.positions[symbol].last_native_sl = _exchange_price(
                            exchange, symbol, stop_price
                        )
                        state.positions[symbol].native_sl_order_id = sl_order_id
                        state.save_positions()
                _refresh_position_protection_gate(state, cfg)
                log.warning(
                    f"[{symbol}] R45加仓后止损重挂 | 总仓:{filled_amount:.6f} "
                    f"(原{old_amount:.6f}) | SL:{stop_price:.6f}"
                )
            else:
                log.error(f"[{symbol}] 🚨 R45加仓后止损重挂失败，请立即检查交易所")
                _mark_position_protection_failed(state, symbol)
                _notify(state, notify_fn, f"🚨 {symbol} 加仓成功但覆盖总仓位的止损重挂失败！")

        mode_tag = "🟡模拟" if cfg.paper_trading_enabled else "🟢"
        msg = (
            f"{mode_tag} R45加仓 | {symbol}\n"
            f"方向: LONG × {int(effective_leverage)}x ({margin_zh}) | 方式: {entry_type.upper()}\n"
            f"均价: {entry_price:.6f} | 总数量: {filled_amount:.4f}\n"
            f"本次成交保证金: {entry_margin_usdt:.2f} USDT ({_eff_mult:.1f}x)\n"
            f"A={signal.impact_score_A:.1f} B={signal.b_final:.3f} "
            f"S={signal.signal_strength_S:.1f} | 放量={signal.vol_spike:.1f}x | 急跌={signal.crash_depth*100:.2f}%\n"
            f"止损覆盖总仓位: {stop_price:.6f}"
        )
        state.evt("💰", f"{name} {mode_tag} R45加仓完成 总仓:{filled_amount:.4f} 均价:{entry_price:.6f}")
        log.trade(  # type: ignore[attr-defined]
            f"[{symbol}] {mode_tag} R45加仓 | 方式:{entry_type} | "
            f"均价:{entry_price:.6f} | 总数量:{filled_amount:.4f} | "
            f"A={signal.impact_score_A:.1f}"
        )
        _notify(state, notify_fn, msg)
        _record_trade({
            "action": "stack",
            "symbol": symbol,
            "entry_price": entry_price,
            "amount": filled_amount,
            "entry_type": entry_type,
            "cost_usdt": entry_margin_usdt,
            "leverage": effective_leverage,
            "impact_score_A": signal.impact_score_A,
            "b_final": signal.b_final,
            "signal_strength_S": signal.signal_strength_S,
            "position_mult": _eff_mult,
            "hard_stop_pct": eff_hs,
            "atr_pct": atr_pct,
            "signal_cvd_ratio": signal.cvd_ratio,
            "signal_vol_spike": signal.vol_spike,
            "signal_crash_depth": signal.crash_depth,
            "signal_level": signal.level.value if signal.level else None,
            "candidate_id": getattr(signal, "candidate_id", ""),
            "discovery_id": getattr(signal, "discovery_id", ""),
            "discovery_source": getattr(signal, "discovery_source", ""),
            "dry_run": cfg.paper_trading_enabled,
            "ts": now_ts(),
            "ts_str": ts_to_str(now_ts()),
        })
        if _risk_monitor_running(state, symbol):
            log.warning(f"[{symbol}] 同币加仓完成，沿用已有风控监控协程")
            state.evt("🛡️", f"{name} 同币加仓完成，沿用已有风控监控协程")
        else:
            log.critical(f"[{symbol}] 加仓后未发现已有风控协程，启动兜底监控")
            _spawn_background(
                state,
                _risk_monitor(exchange, state, cfg, symbol, notify_fn, sl_order_id),
                name=f"risk_{symbol}",
            )
        return

    # ── 建立持仓记录 (R45) ────────────────────────────────────────────
    position = Position(
        symbol          = symbol,
        side            = "long",
        entry_price     = entry_price,
        amount          = filled_amount,
        entry_type      = entry_type,
        position_origin = "strategy",
        current_price   = entry_price,
        opened_at       = now_ts(),
        peak_price      = entry_price,
        trailing_atr_pct= atr_pct,
        total_cost_usdt = position_margin_usdt,
        impact_score_A  = signal.impact_score_A,
        b_final         = signal.b_final,
        a_components    = dict(getattr(signal, "a_components", None) or {}),
        position_mult   = _eff_mult,
        risk_template   = getattr(signal, "risk_template", ""),
        effective_leverage = effective_leverage,
        btc_assist_until_ms = getattr(signal, "btc_assist_until_ms", 0),
        candidate_id    = getattr(signal, "candidate_id", ""),
        discovery_id    = getattr(signal, "discovery_id", ""),
        discovery_source= getattr(signal, "discovery_source", ""),
        entry_rule=getattr(signal, "entry_rule", ""),
        structure_floor=getattr(signal, "structure_floor", 0.0),
    )

    async with state.lock:
        state.positions[symbol] = position
        state.record_entry(
            symbol,
            entry_price,
            candidate_id=signal.candidate_id,
            strict_episode_id=signal.strict_episode_id,
            strict_foot_low=signal.strict_foot_low,
        )
        state.save_positions()
    _research_position_opened(state, signal, entry_type)

    sl_order_id = None

    if not cfg.paper_trading_enabled:
        # R45 动态硬止损 (ATR-based)
        eff_hs = cfg.effective_hard_stop(atr_pct)
        hard_stop_price = fourth_stop_price(entry_price * (1 - eff_hs), position)
        sl_order_id = await _replace_native_stop_loss(
            exchange, symbol, filled_amount, hard_stop_price, cfg
        )
        if sl_order_id:
            async with state.lock:
                if symbol in state.positions:
                    state.positions[symbol].last_native_sl = _exchange_price(
                        exchange, symbol, hard_stop_price
                    )
                    state.positions[symbol].native_sl_order_id = sl_order_id
                    state.save_positions()
            _refresh_position_protection_gate(state, cfg)
            state.evt("🛡️", f"{name} R45硬止损 @ {hard_stop_price:.6f} (-{eff_hs*100:.1f}%)")
            log.info(f"[{symbol}] R45硬止损挂单 | ID:{sl_order_id} | 价格:{hard_stop_price:.6f} | ATR止损:{eff_hs*100:.1f}%")
        else:
            log.error(f"[{symbol}] ⚠️ 硬止损挂单失败！仓位仅靠轮询保护")
            _mark_position_protection_failed(state, symbol)
            state.evt("🚨", f"{name} 硬止损挂单失败！请检查")
            _notify(state, notify_fn, f"🚨 {symbol} 开仓成功但硬止损挂单失败！\n请立即检查交易所挂单")
            if is_fourth and await _close_position(
                exchange, state, cfg, symbol, entry_price, "fourth_native_stop_missing", notify_fn
            ):
                return

    mode_tag = "🟡模拟" if cfg.paper_trading_enabled else "🟢"
    state.evt(
        "💰",
        f"{name} {mode_tag} R45开仓 {entry_type.upper()} @ {entry_price:.6f} "
        f"A={signal.impact_score_A:.1f}",
    )
    _eff_hs_for_log = cfg.effective_hard_stop(atr_pct)
    _hard_stop_for_log = fourth_stop_price(entry_price * (1 - _eff_hs_for_log), position)
    log.trade(  # type: ignore[attr-defined]
        f"[{symbol}] {mode_tag} R45开仓 | 方式:{entry_type} | "
        f"入场:{entry_price:.6f} | 数量:{filled_amount:.4f} | "
        f"止损:{_hard_stop_for_log:.6f} | A={signal.impact_score_A:.1f}"
    )

    level_str = signal.level.value if signal.level else "—"
    eff_hs = cfg.effective_hard_stop(atr_pct)
    lev_str = f"{int(effective_leverage)}x"
    if effective_leverage != cfg.leverage:
        lev_str += f"⚠降级(原{cfg.leverage}x)"
    notional_usdt = position_size_usdt * effective_leverage  # 含杠杆的名义价值
    hard_stop_show = fourth_stop_price(entry_price * (1 - eff_hs), position)
    notif_msg = (
        f"{mode_tag} 开仓 | {symbol.replace('/USDT:USDT','')} | 仓位: {notional_usdt:.0f} USDT\n"
        f"方向: LONG × {lev_str} ({margin_zh})\n"
        f"入场: {entry_price:.6f} | 现止损: {hard_stop_show:.6f}\n"
        f"R45硬止损: -{eff_hs*100:.1f}% (ATR动态) | 微峰交接后直线追踪\n"
        f"ATR基数: {atr_pct*100:.1f}%（夹到 {cfg.profit_trail_atr_cap*100:.0f}%）\n"
        f"新低级别: {level_str} | A: {signal.impact_score_A:.1f} "
        f"B: {signal.b_final:.3f} S: {signal.signal_strength_S:.1f}\n"
        f"买盘占比={signal.cvd_ratio*100:.1f}%\n"
        f"放量={signal.vol_spike:.1f}x | 急跌={signal.crash_depth*100:.2f}%"
    )
    _notify(state, notify_fn, notif_msg)

    _live_micro_open(
        state, cfg, signal, entry_price, entry_type, atr_pct,
        execution_observed_ts_s=fill_observed_ts_s,
        position_opened_ts_s=position.opened_at,
    )

    _record_trade({
        "action": "open",
        "symbol": symbol,
        "entry_price": entry_price,
        "amount": filled_amount,
        "entry_type": entry_type,
        "cost_usdt": entry_margin_usdt,
        "leverage": effective_leverage,
        "leverage_desired": cfg.leverage,
        "impact_score_A": signal.impact_score_A,
        "b_final": signal.b_final,
        "signal_strength_S": signal.signal_strength_S,
        "position_mult": _eff_mult,
        "hard_stop_pct": eff_hs,
        "atr_pct": atr_pct,
        "signal_cvd_ratio": signal.cvd_ratio,
        "signal_vol_spike": signal.vol_spike,
        "signal_crash_depth": signal.crash_depth,
        "signal_level": signal.level.value if signal.level else None,
        "candidate_id": getattr(signal, "candidate_id", ""),
        **({"entry_rule": signal.entry_rule, "structure_floor": signal.structure_floor} if is_fourth else {}),
        "discovery_id": getattr(signal, "discovery_id", ""),
        "discovery_source": getattr(signal, "discovery_source", ""),
        "dry_run": cfg.paper_trading_enabled,
        "ts": now_ts(),
        "ts_str": ts_to_str(now_ts()),
    })

    # ── 启动风控监控协程 ──────────────────────────────────────────────
    _spawn_background(
        state,
        _risk_monitor(exchange, state, cfg, symbol, notify_fn, sl_order_id),
        name=f"risk_{symbol}",
    )


# ─────────────────────────────────────────────────────────────────────────────
# 模拟交易模式：虚拟成交
# ─────────────────────────────────────────────────────────────────────────────

async def _paper_fill(exchange, symbol: str, cfg: Config,
                       position_size_usdt: float,
                       leverage: float | None = None) -> tuple[float, float, str]:
    """模拟交易：用当前盘口模拟成交，不实际下单。"""
    lev = leverage if leverage and leverage > 0 else cfg.leverage
    try:
        ob = await exchange.fetch_order_book(symbol, limit=5)
        if not ob["asks"]:
            return 0, 0, "paper"
        best_ask = ob["asks"][0][0]
        notional = position_size_usdt * lev
        amount   = float(exchange.amount_to_precision(symbol, notional / best_ask))
        log.info(f"[{symbol}] 🔮 模拟成交 {amount:.4f} @ {best_ask:.6f}")
        return amount, best_ask, "paper"
    except Exception as e:
        log.warning(f"[{symbol}] 模拟成交获取盘口失败: {e}")
        return 0, 0, "paper"


# ─────────────────────────────────────────────────────────────────────────────
# 交易所原生止损单
# ─────────────────────────────────────────────────────────────────────────────

async def _place_native_stop_loss(exchange, symbol: str, amount: float,
                                   stop_price: float, cfg: Config) -> str | None:
    """在交易所挂 reduce-only 止损市价单，返回 order_id，失败返回 None。
    create_order 成功即信任订单已存在；仅在明确拒绝时才返回 None。

    特殊处理：
    - -2021 "Order would immediately trigger"：stopPrice 已被当前价击穿，
      说明此刻本就该平仓。直接 reduce-only 市价平仓以消除裸奔窗口，
      由 _risk_monitor 下一轮 poll 负责完整 reconcile。
    """
    try:
        stop_price = float(exchange.price_to_precision(symbol, stop_price))
        amount = float(exchange.amount_to_precision(symbol, amount))
        if amount <= 0:
            log.warning(f"[{symbol}] 止损单数量精度处理后为 0，放弃")
            return None
        params = {
            "stopPrice": stop_price,
            "workingType": "MARK_PRICE",
            **_reduce_only_params(cfg),
            **_hedge_long_params(cfg),
        }
        order = await submit_order(
            exchange, symbol, "stop_market", "sell", amount, None,
            params=params,
            strategy="r45", role="protective_stop",
        )
        order_id = _conditional_order_id(order)
        if not order_id:
            _PENDING_NATIVE_STOPS[symbol] = {
                "order_id": "",
                "amount": amount,
                "stop_price": stop_price,
                "created_ts_s": time.time(),
            }
            log.critical(f"[{symbol}] 交易所已返回止损下单成功，但回包缺少订单 ID")
            return None
        log.info(f"[{symbol}] 交易所止损单已挂 | ID:{order_id} | 触发价:{stop_price:.6f}")
        return order_id
    except Exception as e:
        err_msg = str(e)
        if "-2021" in err_msg or "immediately trigger" in err_msg.lower():
            log.critical(
                f"[{symbol}] 止损单 -2021 被拒（价已穿透 {stop_price:.6f}）→ 立即市价平仓兜底"
            )
            # Phase 1.6：-2021 兜底平仓前用交易所真实 qty，避免用户加仓后漏平
            real_amt = await _get_exchange_amount(exchange, symbol)
            mkt_amt = amount if real_amt < 0 else (real_amt or amount)
            try:
                await submit_order(
                    exchange,
                    symbol, "market", "sell", mkt_amt,
                    params={
                        **_reduce_only_params(cfg),
                        **_hedge_long_params(cfg),
                    },
                    strategy="r45", role="emergency_close",
                )
                log.warning(
                    f"[{symbol}] -2021 兜底市价平仓已下单 qty={mkt_amt:.6f}"
                    f"{' (按交易所真实 qty)' if real_amt > 0 else ''}，等待 _risk_monitor 对账"
                )
            except Exception as mkt_e:
                mkt_err = str(mkt_e)
                if "-2022" in mkt_err or "ReduceOnly" in mkt_err:
                    log.info(f"[{symbol}] -2021 兜底平仓返回 ReduceOnly，仓位已被交易所平掉")
                else:
                    log.error(f"[{symbol}] -2021 兜底市价平仓失败: {mkt_e}")
            return None
        # Phase 1.6：挂止损数量 > 实际仓位时会返回 -2022/ReduceOnly
        # 对账取真实 qty 再试一次，若仍失败或无仓则返回 None
        if "-2022" in err_msg or "ReduceOnly" in err_msg:
            real_amt = await _get_exchange_amount(exchange, symbol)
            if real_amt <= 0:
                log.info(
                    f"[{symbol}] 挂止损 -2022 且交易所无仓（real={real_amt}），"
                    f"已无需止损保护"
                )
                return None
            try:
                retry_amt = float(exchange.amount_to_precision(symbol, real_amt))
                if retry_amt <= 0:
                    return None
                params = {
                    "stopPrice": stop_price,
                    "workingType": "MARK_PRICE",
                    **_reduce_only_params(cfg),
                    **_hedge_long_params(cfg),
                }
                order = await submit_order(
                    exchange,
                    symbol, "stop_market", "sell", retry_amt, None,
                    params=params,
                    strategy="r45", role="protective_stop",
                )
                order_id = _conditional_order_id(order)
                if not order_id:
                    _PENDING_NATIVE_STOPS[symbol] = {
                        "order_id": "",
                        "amount": retry_amt,
                        "stop_price": stop_price,
                        "created_ts_s": time.time(),
                    }
                    log.critical(f"[{symbol}] 止损重试回包缺少订单 ID")
                    return None
                log.warning(
                    f"[{symbol}] 挂止损 -2022 重试成功 | ID:{order_id} | "
                    f"qty: {amount:.6f} → {retry_amt:.6f} (按交易所真实仓位)"
                )
                return order_id
            except Exception as e2:
                log.error(f"[{symbol}] 挂止损 -2022 重试仍失败: {e2}")
                return None
        log.error(f"[{symbol}] 挂交易所止损单失败: {e}")
        return None


async def _cancel_symbol_stop_orders(
    exchange, symbol: str, cfg: Config, keep_order_id: str | None = None
) -> int:
    """取消该 symbol 所有条件委托（Algo Order），返回成功取消数。
    识别币安 -1003 IP 限速 / -4192 冷静期等 rate-limit 类错误并提级 WARNING。
    """
    cancelled = 0
    failures: list[str] = []
    try:
        open_orders = await exchange.fetch_open_orders(
            symbol, params={"conditional": True}
        )
        for o in open_orders:
            oid = _conditional_order_id(o)
            if keep_order_id and oid == str(keep_order_id):
                continue
            try:
                await cancel_order(
                    exchange,
                    oid, symbol, params={"conditional": True}
                )
                cancelled += 1
            except Exception as cxl_e:
                msg = str(cxl_e)
                failures.append(msg)
                if ("-1003" in msg or "-4192" in msg
                        or "too many" in msg.lower()
                        or "rate" in msg.lower()):
                    log.warning(
                        f"[{symbol}] 撤条件单遇限速/冷静期: {msg}（会被下一轮重试）"
                    )
        if cancelled:
            log.info(f"[{symbol}] 清理了 {cancelled} 笔旧条件委托")
        elif failures:
            log.warning(
                f"[{symbol}] 清理条件单全部失败 ({len(failures)} 次)，首个错误: {failures[0]}"
            )
    except Exception as e:
        msg = str(e)
        if ("-1003" in msg or "-4192" in msg
                or "too many" in msg.lower() or "rate" in msg.lower()):
            log.warning(f"[{symbol}] 查询条件单遇限速: {msg}")
        else:
            log.debug(f"[{symbol}] 清理旧条件委托查询失败: {e}")
    return cancelled


def _conditional_order_id(order: dict) -> str:
    if not isinstance(order, dict):
        return ""
    info = order.get("info") or {}
    return str(
        order.get("id")
        or info.get("orderId")
        or info.get("algoId")
        or ""
    )


def _conditional_order_matches(
    order: dict, order_id: str, amount: float, stop_price: float
) -> bool:
    """只有 ID、活动状态、价格和数量全部一致才算强确认。"""
    return _conditional_order_evidence(
        order, order_id, amount, stop_price, assume_open=False
    ) == "verified"


def _conditional_order_evidence(
    order: dict, order_id: str, amount: float, stop_price: float,
    *, assume_open: bool = False,
) -> str:
    """返回 verified/terminal/incomplete/mismatch/not_target。"""
    if _conditional_order_id(order) != str(order_id):
        return "not_target"
    status = str(order.get("status") or (order.get("info") or {}).get("algoStatus") or "").lower()
    if status in {"canceled", "cancelled", "closed", "expired", "rejected"}:
        return "terminal"
    if not status and not assume_open:
        return "incomplete"

    info = order.get("info") or {}
    try:
        actual_price = float(
            order.get("stopPrice")
            or order.get("triggerPrice")
            or info.get("stopPrice")
            or info.get("triggerPrice")
            or 0
        )
    except (TypeError, ValueError):
        actual_price = 0.0
    if actual_price <= 0:
        return "incomplete"
    price_tol = max(abs(stop_price) * 1e-6, 1e-12)
    if abs(actual_price - stop_price) > price_tol:
        return "mismatch"

    try:
        actual_amount = float(
            order.get("amount")
            or info.get("origQty")
            or info.get("quantity")
            or 0
        )
    except (TypeError, ValueError):
        actual_amount = 0.0
    if actual_amount <= 0:
        return "incomplete"
    amount_tol = max(abs(amount) * 1e-6, 1e-12)
    if abs(actual_amount - amount) > amount_tol:
        return "mismatch"
    return "verified"


async def _native_stop_verification_status(
    exchange, symbol: str, order_id: str, amount: float, stop_price: float
) -> str:
    """强确认止损；无法证明终态时一律 unknown，不猜测订单不存在。"""
    try:
        expected_amount = float(exchange.amount_to_precision(symbol, amount))
    except Exception:
        expected_amount = float(amount)
    try:
        expected_price = float(exchange.price_to_precision(symbol, stop_price))
    except Exception:
        expected_price = float(stop_price)

    direct_status = "unknown"
    try:
        try:
            order = await exchange.fetch_order(
                order_id, symbol, params={"conditional": True}
            )
        except TypeError:
            order = await exchange.fetch_order(order_id, symbol)
        if isinstance(order, dict):
            direct_status = _conditional_order_evidence(
                order, order_id, expected_amount, expected_price
            )
            if direct_status in {"verified", "terminal", "mismatch"}:
                return direct_status
    except Exception:
        pass

    try:
        orders = await exchange.fetch_open_orders(
            symbol, params={"conditional": True}
        )
    except Exception as exc:
        log.warning(f"[{symbol}] 新止损回读失败，保留旧止损不撤: {exc}")
        return direct_status if direct_status == "incomplete" else "unknown"
    for order in orders or []:
        if not isinstance(order, dict) or _conditional_order_id(order) != str(order_id):
            continue
        return _conditional_order_evidence(
            order, order_id, expected_amount, expected_price, assume_open=True
        )
    # open-orders 暂时看不到不能证明订单不存在；Binance 条件单存在最终一致窗口。
    return direct_status if direct_status in {"incomplete", "terminal"} else "unknown"


async def _find_unique_matching_open_stop(
    exchange, symbol: str, amount: float, stop_price: float
) -> str:
    """下单回包缺 ID 时，只在公开条件单中存在唯一强匹配才认领。"""
    try:
        expected_amount = float(exchange.amount_to_precision(symbol, amount))
    except Exception:
        expected_amount = float(amount)
    try:
        expected_price = float(exchange.price_to_precision(symbol, stop_price))
    except Exception:
        expected_price = float(stop_price)
    try:
        orders = await exchange.fetch_open_orders(
            symbol, params={"conditional": True}
        )
    except Exception:
        return ""
    matches: list[str] = []
    for order in orders or []:
        order_id = _conditional_order_id(order) if isinstance(order, dict) else ""
        if not order_id:
            continue
        if _conditional_order_evidence(
            order, order_id, expected_amount, expected_price, assume_open=True
        ) == "verified":
            matches.append(order_id)
    return matches[0] if len(matches) == 1 else ""


async def _pending_stop_absent_after_ttl(
    exchange, symbol: str, pending: dict, ttl_s: float,
) -> bool:
    """未决止损超过 TTL 且条件单里确实看不到它 → 判定没挂上，可以解除冻结。

    只有 fetch_open_orders 真的成功返回才敢下这个结论；读不到交易所时保持
    冻结，宁可止损停在旧价位，也不在盲区里再挂一笔。
    """
    created = float(pending.get("created_ts_s") or 0.0)
    if created <= 0 or (time.time() - created) < float(ttl_s):
        return False
    try:
        orders = await exchange.fetch_open_orders(
            symbol, params={"conditional": True}
        )
    except Exception as exc:
        log.warning(f"[{symbol}] 未决止损超时复查失败，保留旧止损不动: {exc}")
        return False
    pending_id = str(pending.get("order_id") or "")
    amount = float(pending.get("amount") or 0.0)
    stop_price = float(pending.get("stop_price") or 0.0)
    try:
        expected_amount = float(exchange.amount_to_precision(symbol, amount))
    except Exception:
        expected_amount = amount
    try:
        expected_price = float(exchange.price_to_precision(symbol, stop_price))
    except Exception:
        expected_price = stop_price
    for order in orders or []:
        if not isinstance(order, dict):
            continue
        order_id = _conditional_order_id(order)
        if pending_id:
            if order_id == pending_id:
                return False
            continue
        # 回包缺 ID 的那种未决单只能按数量/价格强匹配；有任何一笔像它就不撤记录。
        if _conditional_order_evidence(
            order, order_id, expected_amount, expected_price, assume_open=True
        ) == "verified":
            return False
    return True


async def _replace_native_stop_loss(
    exchange, symbol: str, amount: float, stop_price: float, cfg: Config
) -> str | None:
    """先挂并回读确认新止损，再撤旧止损；任何不确定都保留旧保护。"""
    lock = _STOP_REPLACE_LOCKS.setdefault(symbol, asyncio.Lock())
    async with lock:
        return await _replace_native_stop_loss_locked(
            exchange, symbol, amount, stop_price, cfg
        )


async def _replace_native_stop_loss_locked(
    exchange, symbol: str, amount: float, stop_price: float, cfg: Config
) -> str | None:
    effective_amount, amount_note = await _reconcile_before_stop_loss(
        exchange, symbol, amount
    )
    if amount_note == "empty":
        log.info(f"[{symbol}] 替换止损前确认交易所已无仓，跳过挂单")
        return None
    pending = _PENDING_NATIVE_STOPS.get(symbol)
    if pending:
        pending_id = str(pending["order_id"])
        if not pending_id:
            pending_id = await _find_unique_matching_open_stop(
                exchange, symbol,
                float(pending["amount"]), float(pending["stop_price"]),
            )
            if pending_id:
                pending["order_id"] = pending_id
        pending_status = (
            await _native_stop_verification_status(
                exchange,
                symbol,
                pending_id,
                float(pending["amount"]),
                float(pending["stop_price"]),
            )
            if pending_id else "unknown"
        )
        if pending_status == "verified":
            _PENDING_NATIVE_STOPS.pop(symbol, None)
            desired_amount = float(exchange.amount_to_precision(symbol, effective_amount))
            same_amount = math.isclose(float(pending["amount"]), desired_amount, rel_tol=1e-9)
            same_price = _exchange_price(exchange, symbol, pending["stop_price"]) == _exchange_price(
                exchange, symbol, stop_price,
            )
            if same_amount and same_price:
                await _cancel_symbol_stop_orders(exchange, symbol, cfg, keep_order_id=pending_id)
                return pending_id
            # The prior order is live, but it does not confirm this request.
            # Keep it on the exchange until the requested protection is verified.
        elif pending_status == "terminal":
            _PENDING_NATIVE_STOPS.pop(symbol, None)
        elif await _pending_stop_absent_after_ttl(
            exchange, symbol, pending, _PENDING_NATIVE_STOP_TTL_S
        ):
            log.warning(
                f"[{symbol}] 未决止损 ID:{pending['order_id'] or '-'} 超过 "
                f"{_PENDING_NATIVE_STOP_TTL_S:.0f}s 仍不在条件单中，"
                f"判定未挂上，解除冻结重新挂"
            )
            _PENDING_NATIVE_STOPS.pop(symbol, None)
        else:
            log.critical(
                f"[{symbol}] 尚有未决止损 ID:{pending['order_id']} "
                f"status={pending_status}，禁止重复挂单，旧止损继续保留"
            )
            return None

    new_order_id = await _place_native_stop_loss(
        exchange, symbol, effective_amount, stop_price, cfg
    )
    if not new_order_id:
        return None
    _PENDING_NATIVE_STOPS[symbol] = {
        "order_id": new_order_id,
        "amount": effective_amount,
        "stop_price": stop_price,
        "created_ts_s": time.time(),
    }
    verification_status = "unknown"
    for attempt in range(3):
        verification_status = await _native_stop_verification_status(
            exchange, symbol, new_order_id, effective_amount, stop_price
        )
        if verification_status in {"verified", "terminal", "mismatch"}:
            break
        if attempt < 2:
            await asyncio.sleep(0.2 * (attempt + 1))
    if verification_status != "verified":
        log.critical(
            f"[{symbol}] 新止损已提交但未能回读确认 ID:{new_order_id}，"
            f"status={verification_status}；旧止损保持不动，后续只对账不重复挂单"
        )
        if verification_status == "terminal":
            _PENDING_NATIVE_STOPS.pop(symbol, None)
        return None
    await _cancel_symbol_stop_orders(
        exchange, symbol, cfg, keep_order_id=new_order_id
    )
    _PENDING_NATIVE_STOPS.pop(symbol, None)
    return new_order_id


async def _cleanup_stop_orders_if_flat(
    exchange, symbol: str, cfg: Config, *, attempts: int = 3,
    delay_s: float = 0.25,
) -> tuple[bool, float]:
    """只有交易所确认仓位归零才清止损，避免成交确认前失去保护。"""
    last_amount = -1.0
    for attempt in range(max(1, attempts)):
        last_amount = await _get_exchange_amount(exchange, symbol)
        if last_amount == 0:
            await _cancel_symbol_stop_orders(exchange, symbol, cfg)
            _PENDING_NATIVE_STOPS.pop(symbol, None)
            return True, 0.0
        if attempt + 1 < max(1, attempts):
            await asyncio.sleep(max(0.0, delay_s))
    log.warning(
        f"[{symbol}] 平仓单已提交但仓位未确认归零 (real={last_amount})，保留现有止损"
    )
    return False, last_amount


# ─────────────────────────────────────────────────────────────────────────────
# Phase 1.6 修复：持仓规模对账辅助
#
# 动机：Phase 1.5 日志复盘发现 MAGMA/JCT 两起 CRITICAL 事件，根因是用户在
# 系统持仓期间手动加仓，系统止损/平仓仍按本地 qty 下单，用户加仓部分裸奔，
# 平仓 5 次失败后强制清理本地仓位，交易所残留孤儿仓位无止损保护。
# 以下辅助函数用于下单（挂止损 / 市价平仓）前以交易所真实 qty 为准。
# ─────────────────────────────────────────────────────────────────────────────

async def _get_exchange_amount(exchange, symbol: str) -> float:
    """查交易所 long 侧真实持仓数量。
    返回：>0 有仓；==0 无仓；<0 查询失败（调用方按需回退）。
    """
    try:
        positions = await exchange.fetch_positions([symbol])
    except Exception as e:
        log.warning(f"[{symbol}] 持仓对账查询失败: {e}")
        return -1.0
    for p in positions:
        if (p.get("symbol") == symbol
                and (p.get("side") or "").lower() == "long"):
            return abs(float(p.get("contracts", 0) or 0))
    return 0.0


async def _get_long_position_row(exchange, symbol: str) -> tuple[Optional[dict], str]:
    """查多头仓位行。成功返回 (row, "")；失败返回 (None, 原因)。"""
    try:
        positions = await exchange.fetch_positions([symbol])
    except Exception as e:
        return None, f"查仓失败: {e}"
    for p in positions or []:
        if p.get("symbol") == symbol and str(p.get("side") or "").lower() == "long":
            amt = abs(float(p.get("contracts") or 0) or 0)
            if amt > 0:
                return p, ""
    return None, "交易所已无此多头仓"


async def _force_flat_and_cleanup(exchange, state: AppState, cfg: Config,
                                   symbol: str, notify_fn,
                                   reason_tag: str) -> bool:
    """Phase 1.6：强制清理本地 position 之前的"最后一搏"。
    - 按交易所真实 qty 市价 reduce-only 全平
    - 交易所确认仓位归零后再撤条件单
    - 只有交易所确认归零才返回 True，失败/未知返回 False

    调用方仅在 True 时清理本地仓位；否则保留风控并退避重试。
    """
    name = symbol.replace("/USDT:USDT", "")
    real_amt = await _get_exchange_amount(exchange, symbol)
    if real_amt < 0:
        log.critical(
            f"[{symbol}] force_flat ({reason_tag})：查仓失败，不能确认已无仓；"
            "保留止损并请求人工介入"
        )
        state.evt("🚨", f"{name} 强清查仓失败，止损已保留")
        _notify(
            state, notify_fn,
            f"🚨🚨 {symbol} 强清前无法读取交易所仓位，止损未撤，请立即人工核对",
        )
        return False
    if real_amt == 0:
        log.warning(
            f"[{symbol}] force_flat ({reason_tag})：交易所已无仓 "
            f"(real={real_amt})，无需市价兜底"
        )
        return True
    try:
        flat_amt = float(exchange.amount_to_precision(symbol, real_amt))
    except Exception:
        flat_amt = real_amt
    if flat_amt <= 0:
        return False
    try:
        await submit_order(
            exchange,
            symbol, "market", "sell", flat_amt,
            params={**_reduce_only_params(cfg), **_hedge_long_params(cfg)},
            strategy="r45", role="emergency_close",
        )
        flat_confirmed, remaining = await _cleanup_stop_orders_if_flat(
            exchange, symbol, cfg
        )
        if not flat_confirmed:
            log.critical(
                f"[{symbol}] force_flat ({reason_tag}) 平仓已提交但未确认归零 "
                f"(real={remaining})，止损已保留"
            )
            state.evt("🚨", f"{name} 强清未确认归零，止损已保留")
            _notify(
                state, notify_fn,
                f"🚨 {symbol} 强清平仓已提交但未确认归零\n"
                f"残留/未知 qty: {remaining}\n止损未撤，请立即人工核对",
            )
            return False
        log.critical(
            f"[{symbol}] force_flat ({reason_tag}) 市价兜底全平成功 qty={flat_amt:.6f}"
        )
        state.evt("🛡️", f"{name} 强清前市价兜底全平 {flat_amt:.6f} 成功")
        _notify(state, notify_fn,
                f"🛡️ {symbol} 强清前市价兜底全平成功 qty={flat_amt:.6f}")
        return True
    except Exception as e:
        err = str(e)
        if "-2022" in err or "ReduceOnly" in err:
            log.warning(
                f"[{symbol}] force_flat ({reason_tag}) 收到 -2022/ReduceOnly，"
                f"不能据此确认归零，保留本地仓位与风控等待复核"
            )
            return False
        log.critical(
            f"[{symbol}] force_flat ({reason_tag}) 市价兜底全平失败 qty={flat_amt:.6f}: {e}"
        )
        state.evt("🚨", f"{name} 强清兜底失败！请立即人工介入")
        _notify(state, notify_fn,
                f"🚨🚨 {symbol} 强清前市价兜底全平失败！\n"
                f"残留 qty: {flat_amt:.6f}\n错误: {e}\n请立即在币安人工平仓")

    return False


async def _reconcile_before_stop_loss(
    exchange, symbol: str, local_amt: float
) -> tuple[float, str]:
    """挂止损前按交易所真实 qty 对账，返回 (effective_amt, note)。

    语义：
    - real > 0 且 > local × 1.05 → 用 real（保护用户加仓部分），note="expanded"
    - real > 0 且 <= local × 1.05 → 用 min(real, local)（避免 -2022，因交易所为准），note="ok"/"shrunk"
    - real == 0 → 返回 (0, "empty") 让上层跳过挂单
    - real == -1（查询失败）→ 回退 local，note="fallback"
    """
    real = await _get_exchange_amount(exchange, symbol)
    if real < 0:
        return local_amt, "fallback"
    if real == 0:
        return 0.0, "empty"
    if local_amt <= 0:
        return real, "expanded"
    if real > local_amt * 1.05:
        log.warning(
            f"[{symbol}] 挂止损前对账：交易所 {real:.6f} > 本地 {local_amt:.6f}，"
            f"用真实 qty 挂单以覆盖全量仓位（可能是用户手动加仓）"
        )
        return real, "expanded"
    if real < local_amt * 0.95:
        return min(real, local_amt), "shrunk"
    return min(real, local_amt), "ok"


async def _find_user_stop_order(exchange, symbol: str, amount: float,
                                 cfg: Config) -> tuple[str, float]:
    """
    查该 symbol 上是否有"可能由用户手动挂的 reduce-only 止损单"。

    用于用户在币安 UI 修改止损价（实际是撤+重建）之后，让 bot 识别并托管
    用户新挂的那张。匹配条件：
      - type 包含 stop（STOP_MARKET / STOP 等）
      - side == sell
      - reduceOnly == True  （对冲模式下 positionSide==LONG 视为 reduce-only）
      - 数量 ≈ 本地 position.amount（±10% 容差）

    返回 (order_id, stop_price)；找不到返回 ("", 0)。
    """
    try:
        orders = await exchange.fetch_open_orders(
            symbol, params={"conditional": True}
        )
    except Exception as e:
        log.debug(f"[{symbol}] 查询条件单失败: {e}")
        return "", 0.0

    best: tuple[str, float] = ("", 0.0)
    amt_tol = max(amount * 0.10, 1e-9)

    for o in orders:
        info = o.get("info", {}) or {}
        # 注意：fetch_open_orders(conditional=True) 返回的 Binance STOP_MARKET 条件单
        # 在 CCXT 里 type 字段常被映射为 "market"，origType 可能为 None。
        # 因此不能用 type 字段判定，改为"只要有 stopPrice > 0 就视为 stop 条件单"。
        side = (o.get("side") or info.get("side") or "").lower()
        if side != "sell":
            continue

        reduce_only = bool(
            o.get("reduceOnly")
            or info.get("reduceOnly")
            or (info.get("positionSide", "").upper() == "LONG" and cfg.binance_hedge_mode)
        )
        if not reduce_only:
            continue

        try:
            stop_p = float(
                o.get("stopPrice")
                or info.get("stopPrice")
                or o.get("triggerPrice")
                or info.get("triggerPrice")
                or 0
            )
        except (TypeError, ValueError):
            stop_p = 0.0
        if stop_p <= 0:
            # 没有触发价的 reduce-only sell 单不是止损条件单（可能是普通平仓单）
            continue

        try:
            o_amt = float(o.get("amount") or info.get("origQty") or 0)
        except (TypeError, ValueError):
            o_amt = 0.0
        # 放宽数量容差：原 10% 在高杠杆小额持仓时可能误判；改为 20%
        amt_tol_local = max(amount * 0.20, amt_tol)
        if o_amt <= 0 or abs(o_amt - amount) > amt_tol_local:
            continue

        oid = _conditional_order_id(o)
        # 选 stopPrice 最高的一张（更严的止损优先）
        if stop_p > best[1]:
            best = (str(oid), stop_p)

    return best


# ─────────────────────────────────────────────────────────────────────────────
# 仓位对账
# ─────────────────────────────────────────────────────────────────────────────

async def _reconcile_position(exchange, state: AppState, symbol: str,
                               expected_amount: float, expected_entry: float,
                               notify_fn) -> tuple[float, float]:
    """开仓后优先以交易所实际持仓为准，返回 (amount, entry_price)。"""
    try:
        positions = await exchange.fetch_positions([symbol])
        real_amt = 0.0
        real_entry = expected_entry
        for p in positions:
            if p.get("symbol") == symbol and p.get("side") == "long":
                real_amt = abs(float(p.get("contracts", 0) or 0))
                real_entry = float(p.get("entryPrice", 0) or expected_entry)
                break

        if real_amt <= 0:
            msg = (
                f"🚨 开仓后未查询到交易所真实持仓 | {symbol}\n"
                f"预期数量: {expected_amount:.4f} | 将回退到本地下单结果"
            )
            log.warning(msg)
            _notify(state, notify_fn, msg)
            state.evt("🚨", f"{symbol.replace('/USDT:USDT', '')} 开仓后未查到真实持仓，回退本地结果")
            return expected_amount, expected_entry

        if abs(real_amt - expected_amount) > expected_amount * 0.05:
            msg = (
                f"⚠️ 仓位对账异常 | {symbol}\n"
                f"预期: {expected_amount:.4f} @ {expected_entry:.6f}\n"
                f"实际: {real_amt:.4f} @ {real_entry:.6f}"
            )
            log.warning(msg)
            _notify(state, notify_fn, msg)
            state.evt(
                "⚠️",
                f"{symbol.replace('/USDT:USDT', '')} 仓位对账异常 "
                f"预期:{expected_amount:.4f} 实际:{real_amt:.4f}",
            )
        else:
            log.info(f"[{symbol}] 仓位对账一致 | 数量:{real_amt:.4f} | 均价:{real_entry:.6f}")
        return real_amt, real_entry
    except Exception as e:
        log.warning(f"[{symbol}] 仓位对账查询失败: {e}，回退到本地下单结果")
        return expected_amount, expected_entry


async def _reconcile_closed(exchange, state: AppState, symbol: str, notify_fn,
                             original_amount: float = 0.0) -> bool:
    """Only confirmed zero exposure permits removing the position and its protection."""
    try:
        positions = await exchange.fetch_positions([symbol])
        for p in positions:
            side = (p.get("side") or "").lower()
            if p.get("symbol") == symbol and side == "long":
                real_amt = abs(float(p.get("contracts", 0) or 0))
                if real_amt > 0:
                    msg = (
                        f"🚨 平仓后仍有残留仓位！{symbol}\n"
                        f"残留: {real_amt:.4f} | 请手动处理"
                    )
                    log.error(msg)
                    # Telegram 节流：每 60s 最多 1 次，最多 2 次（避免风控循环疯狂轰炸）
                    now = time.time()
                    st = _RESIDUAL_NOTIFY_STATE.setdefault(
                        symbol, {"count": 0, "last_ts": 0.0}
                    )
                    if (st["count"] < _RESIDUAL_NOTIFY_MAX
                            and (now - st["last_ts"]) >= _RESIDUAL_NOTIFY_INTERVAL):
                        _notify(state, notify_fn, msg)
                        st["count"] += 1
                        st["last_ts"] = now
                        log.warning(
                            f"[{symbol}] 残留告警已推送 Telegram "
                            f"({st['count']}/{_RESIDUAL_NOTIFY_MAX})"
                        )
                    else:
                        log.warning(
                            f"[{symbol}] 残留告警被节流 "
                            f"(count={st['count']}/{_RESIDUAL_NOTIFY_MAX}, "
                            f"elapsed={now - st['last_ts']:.0f}s) 仅记日志不推 TG"
                        )
                    state.evt("🚨", f"{symbol.replace('/USDT:USDT', '')} 平仓后残留仓位 {real_amt:.4f}！")
                    return False
        log.info(f"[{symbol}] 平仓对账确认：无残留仓位")
        # 对账确认无残留 → 重置该 symbol 的节流计数，下次真出现残留从头计数
        _RESIDUAL_NOTIFY_STATE.pop(symbol, None)
        return True
    except Exception as e:
        log.warning(f"[{symbol}] 平仓对账查询失败: {e}")
        return False


# ─────────────────────────────────────────────────────────────────────────────
# 入场下单
# ─────────────────────────────────────────────────────────────────────────────

_LAST_ORDER_ERROR: dict[str, str] = {}  # symbol -> 最近一次下单失败的错误文本（供通知层使用）


def _raw_order_terminal(order: dict, requested_amount: float) -> bool:
    status = str((order or {}).get("status") or "").strip().lower()
    if status in {
        "closed", "filled", "canceled", "cancelled", "expired",
        "expired_in_match", "rejected",
    }:
        return True
    filled = float((order or {}).get("filled") or 0.0)
    return requested_amount > 0 and filled >= requested_amount - 1e-12


async def _confirm_fast_entry_order(
    exchange, order: dict, symbol: str, requested_amount: float,
    fallback_price: float,
) -> tuple[float, float]:
    """只返回已确认终态的成交量；无法确认时把 OMS 置 UNKNOWN 并停止补单。"""
    final = dict(order or {})
    if not _raw_order_terminal(final, requested_amount):
        order_id = str(final.get("id") or "")
        if not order_id:
            reason = "下单响应无终态且缺少 exchange order id"
            mark_order_unknown(exchange, final, reason)
            raise OrderStateUnknown(reason)
        try:
            final = await asyncio.wait_for(
                exchange.fetch_order(order_id, symbol),
                timeout=_ENTRY_ORDER_STATUS_TIMEOUT_S,
            )
            observe_order(exchange, final)
        except Exception as exc:
            reason = f"订单 {order_id} 终态查询失败: {exc}"
            mark_order_unknown(exchange, order, reason)
            raise OrderStateUnknown(reason) from exc
        if not _raw_order_terminal(final, requested_amount):
            reason = f"订单 {order_id} 仍非终态 status={final.get('status')}"
            mark_order_unknown(exchange, final, reason)
            raise OrderStateUnknown(reason)

    filled = max(0.0, float(final.get("filled") or 0.0))
    avg = float(final.get("average") or final.get("price") or fallback_price or 0.0)
    return filled, avg


async def _fast_entry_best_ask(
    exchange, state: AppState, symbol: str, notional_usdt: float,
) -> float:
    del exchange  # 下单数量只用本地墙；没有就退回信号价。
    book = _cached_entry_book(state, symbol, notional_usdt=notional_usdt)
    return float(book.get("best_ask_price") or 0.0)


def _entry_signal_expired(signal_age_s: float) -> bool:
    """排队超过 30 秒的信号丢弃，避免对过期瀑布做市价追单。"""
    return float(signal_age_s or 0.0) > _ENTRY_SIGNAL_MAX_AGE_S


def _entry_signal_age_now(signal_ts: float | None) -> float:
    if signal_ts is None or float(signal_ts) <= 0.0:
        return 0.0
    return max(0.0, time.time() - float(signal_ts))


def _mark_stale_entry_signal(symbol: str, signal_ts: float | None) -> bool:
    """每次实际送单前复核；返回 True 表示不得再增加风险。"""
    age_s = _entry_signal_age_now(signal_ts)
    if not signal_ts or not _entry_signal_expired(age_s):
        return False
    _LAST_ORDER_ERROR[symbol] = (
        f"信号过时 {age_s:.3f}s > {_ENTRY_SIGNAL_MAX_AGE_S:.3f}s，未提交新订单"
    )
    return True


def _entry_error_is_nonretryable(exc: Exception) -> bool:
    text = str(exc).lower()
    return any(token in text for token in (
        "insufficient", "余额不足", "-2018", "-2019", "-4131", "-4192",
        "percent price", "price filter",
        "cooling-off", "cooling off", "-4061", "position side",
        "-1121", "invalid symbol", "交易就绪门关闭", "oms 未绑定",
    ))


def _remaining_entry_amount(exchange, symbol: str, target_amount: float,
                            total_filled: Decimal) -> float:
    """仅返回可下单余量；零/不足一个数量步长不再送入订单路径。"""
    remaining = Decimal(str(target_amount)) - total_filled
    if remaining <= 0:
        return 0.0
    try:
        return float(exchange.amount_to_precision(symbol, str(remaining)))
    except ccxt.InvalidOrder:
        # CCXT 对截断到 0 的数量会抛 InvalidOrder。只吞这一种尘量情形，
        # market/精度元数据错误或其它 InvalidOrder 仍交由原来的异常保护。
        market = exchange.market(symbol)
        rounded = exchange.decimal_to_precision(
            str(remaining), ccxt.TRUNCATE, market["precision"]["amount"],
            exchange.precisionMode, exchange.paddingMode,
        )
        if Decimal(rounded) == 0:
            return 0.0
        raise


async def _place_market_entry(
    exchange, state: AppState, symbol: str, cfg: Config,
    position_size_usdt: float, leverage: float | None = None,
    candidate_id: str = "", signal_ts: float | None = None,
    reference_price: float = 0.0,
    market_data_exchange=_ENTRY_MARKET_DATA_UNSET, *, fourth_signal: Signal | None = None,
) -> tuple[float, float, str]:
    """原 R45 使用原盘口口径。第四次在提交前用新鲜盘口及成交路径再次校验。

    不再先挂 IOC、不再为询价打 REST。冷静期/余额不足等明确失败不重试。
    """
    lev = leverage if leverage and leverage > 0 else cfg.leverage
    notional = max(0.0, float(position_size_usdt) * float(lev))
    if fourth_signal is not None:
        notional = min(notional, FOURTH_ENTRY_NOTIONAL_USDT)
    _LAST_ORDER_ERROR.pop(symbol, None)
    entry_market_data = (
        exchange
        if market_data_exchange is _ENTRY_MARKET_DATA_UNSET
        else market_data_exchange
    )
    if _mark_stale_entry_signal(symbol, signal_ts):
        return 0.0, 0.0, "market"
    if fourth_signal is not None:
        size_px = fourth_live_quote(state, cfg, fourth_signal, now_ts(), notional)
        if size_px is None:
            _LAST_ORDER_ERROR[symbol] = "fourth_quote_or_floor_unavailable"
            return 0.0, 0.0, "market"
    else:
        size_px = await _fast_entry_best_ask(entry_market_data, state, symbol, notional)
        if size_px <= 0:
            size_px = float(reference_price or 0.0)
    if size_px <= 0 or notional <= 0:
        _LAST_ORDER_ERROR[symbol] = "无法取得有效入场价格或名义仓位为 0"
        return 0.0, 0.0, "market"

    target_amount = float(exchange.amount_to_precision(symbol, notional / size_px))
    if target_amount <= 0:
        _LAST_ORDER_ERROR[symbol] = "入场数量精度处理后为 0"
        return 0.0, 0.0, "market"
    if fourth_signal is not None:
        order_notional = target_amount * size_px
        if not math.isfinite(order_notional) or order_notional > notional + 1e-9:
            _LAST_ORDER_ERROR[symbol] = "fourth_order_size_exceeds_notional"
            return 0.0, 0.0, "market"
        min_amount, min_notional = _market_mins(exchange, symbol, market_order=True)
        if target_amount < min_amount or order_notional + 1e-9 < min_notional:
            _LAST_ORDER_ERROR[symbol] = "fourth_order_below_market_minimum"
            return 0.0, 0.0, "market"

    base_key = candidate_id or f"r45:{symbol}:{int((signal_ts or time.time()) * 1000)}"
    total_filled = Decimal("0")
    total_cost = 0.0

    retries = 1 if fourth_signal is not None else _ENTRY_MARKET_RETRIES
    for attempt in range(1, retries + 1):
        remaining = _remaining_entry_amount(exchange, symbol, target_amount, total_filled)
        if remaining <= 0:
            break
        if _mark_stale_entry_signal(symbol, signal_ts):
            break
        try:
            # 禁止 wait_for 取消在途 submit_order：超时取消会留下 SUBMITTING，
            # 且 CCXT 限速队列里的请求仍可能发出。
            order = await submit_order(
                exchange, symbol, "market", "buy", remaining, None,
                params=_hedge_long_params(cfg),
                strategy="r45", role="entry_market", candidate_id=candidate_id,
                idempotency_key=f"{base_key}:market:{attempt}",
                signal_ts=signal_ts,
                **({"entry_policy": fourth_entry_policy(fourth_signal)} if fourth_signal is not None else {}),
            )
            filled, avg = await _confirm_fast_entry_order(
                exchange, order, symbol, remaining, size_px,
            )
        except OrderStateUnknown:
            raise
        except Exception as exc:
            _LAST_ORDER_ERROR[symbol] = str(exc)
            if fourth_signal is not None and "-4106" in str(exc):
                state.restrict_fourth_entry(symbol)
            log.warning(f"[{symbol}] 市价第{attempt}笔明确失败: {exc}")
            if _entry_error_is_nonretryable(exc):
                break
            continue

        accepted_fill = min(remaining, max(0.0, filled))
        total_filled += Decimal(str(accepted_fill))
        total_cost += accepted_fill * avg
        log.info(
            f"[{symbol}] 市价第{attempt}笔成交 "
            f"{accepted_fill:.8f}/{remaining:.8f} @ {avg:.8f}"
        )

    if total_filled <= 0:
        return 0.0, 0.0, "market"
    avg_price = total_cost / float(total_filled) if total_cost > 0 else size_px
    if _remaining_entry_amount(exchange, symbol, target_amount, total_filled) > 0:
        log.error(
            f"[{symbol}] 快速入场仅确认成交 {total_filled:.8f}/{target_amount:.8f}；"
            "后续仅按已确认仓位接管"
        )
    else:
        _LAST_ORDER_ERROR.pop(symbol, None)
    return float(total_filled), avg_price, "market"


# ─────────────────────────────────────────────────────────────────────────────
# ATR 自适应波动率计算
# ─────────────────────────────────────────────────────────────────────────────

from core.atr import calc_trailing_atr_pct


def resolve_r45_live_hard_stop_pct(
    *,
    dhs_pct: float,
    hard_stop_pct: float,
    age_min: Optional[float],
    unarmed_window_min: float,
    peak_pnl: float,
    arm_min_pct: float,
) -> Tuple[float, bool]:
    """入场超过未武装窗、峰值从没到武装线 → 收到固定 HARD_STOP_PCT。

    返回 (生效比例, 是否因未武装而收紧)。只收紧不放宽。
    与微峰是否限时无关。unarmed_window_min<=0 则不因时间收紧。
    """
    dhs = float(dhs_pct or 0.0)
    fixed = float(hard_stop_pct or 0.0)
    if (
        float(unarmed_window_min) > 0
        and age_min is not None
        and float(age_min) > float(unarmed_window_min)
        and float(peak_pnl) < float(arm_min_pct)
        and 0 < fixed < dhs
    ):
        return fixed, True
    return dhs, False


def _long_native_sl_price(
    trailing_active: bool, trail_px: float, hard_px: float
) -> float:
    """多头交易所止损：追踪与硬止损谁更近（价更高）用谁。"""
    if trailing_active and trail_px > 0 and hard_px > 0:
        return max(float(trail_px), float(hard_px))
    if trailing_active and trail_px > 0:
        return float(trail_px)
    return float(hard_px or 0.0)


def _guess_price_tick(price: float) -> float:
    """从已挂出的价反推最小跳动。交易所返回的 stopPrice 通常已按 tick 取整。"""
    px = float(price or 0)
    if px <= 0:
        return 0.0
    text = f"{px:.8f}".rstrip("0").rstrip(".")
    if "." not in text:
        return 1.0
    decimals = len(text.split(".")[1])
    if decimals <= 0:
        return 1.0
    return float(10 ** (-decimals))


def _infer_price_tick(exchange, symbol: str) -> float:
    """合约价格最小跳动。优先 tickSize / precision，拿不到返回 0。"""
    try:
        markets = getattr(exchange, "markets", None) or {}
        market = markets.get(symbol) or {}
        info = market.get("info") or {}
        for filt in info.get("filters") or []:
            if str(filt.get("filterType") or "").upper() != "PRICE_FILTER":
                continue
            tick = float(filt.get("tickSize") or 0)
            if tick > 0:
                return tick
        prec = (market.get("precision") or {}).get("price")
        if isinstance(prec, (int, float)):
            prec_f = float(prec)
            if 0 < prec_f < 1:
                return prec_f
            if prec_f >= 0 and float(prec_f).is_integer():
                return float(10 ** (-int(prec_f)))
        min_px = float(((market.get("limits") or {}).get("price") or {}).get("min") or 0)
        if 0 < min_px < 1:
            return min_px
    except Exception:
        return 0.0
    return 0.0


def _exchange_price(exchange, symbol: str, price: float) -> float:
    """按交易所精度取整，写入 last_native_sl 时与挂单价对齐。"""
    px = float(price or 0)
    if px <= 0:
        return px
    try:
        quantized = float(exchange.price_to_precision(symbol, px))
        return quantized if quantized > 0 else px
    except Exception:
        return px


def _native_sl_prices_equivalent(
    local: float, seen: float, tick: float = 0.0
) -> bool:
    """本地意图价 vs 交易所活单价：落到同一 tick 格视为同一张单，不是用户改价。"""
    local_px = float(local or 0)
    seen_px = float(seen or 0)
    if local_px <= 0 or seen_px <= 0:
        return False
    if abs(local_px - seen_px) <= 1e-12:
        return True
    step = float(tick or 0)
    if step <= 0:
        step = _guess_price_tick(seen_px)
    if step <= 0:
        return False
    return round(local_px / step) == round(seen_px / step)


def _native_sl_looks_user_edited(
    local: float, seen: float, tick: float = 0.0
) -> bool:
    """活单相对本地记忆价是否像用户改过。tick 取整差不算改过。"""
    if float(local or 0) <= 0 or float(seen or 0) <= 0:
        return False
    return not _native_sl_prices_equivalent(local, seen, tick)


def _market_mins(exchange, symbol: str, *, market_order: bool = False) -> tuple[float, float]:
    """(min_amount, min_notional)；缺字段当 0=不拦。"""
    try:
        markets = getattr(exchange, "markets", None) or {}
        limits = (markets.get(symbol) or {}).get("limits") or {}
        market_min = (limits.get("market") or {}).get("min") if market_order else None
        min_amt = float(market_min or (limits.get("amount") or {}).get("min") or 0)
        min_cost = float((limits.get("cost") or {}).get("min") or 0)
        return max(0.0, min_amt), max(0.0, min_cost)
    except Exception:
        return 0.0, 0.0


async def _calc_atr_pct(exchange, symbol: str, cfg: Config) -> float:
    """拉取近 24 根小时线，计算 ATR 并转换为价格百分比。"""
    try:
        klines = await exchange.fetch_ohlcv(symbol, "1h", limit=25)
        return calc_trailing_atr_pct(klines, cfg)
    except Exception as e:
        log.warning(f"[{symbol}] ATR 计算失败，使用最小值: {e}")
        return cfg.trailing_min_pct


# ─────────────────────────────────────────────────────────────────────────────
# R45 动态风控协程
# ─────────────────────────────────────────────────────────────────────────────

async def _risk_monitor(exchange, state: AppState, cfg: Config,
                         symbol: str,
                         notify_fn: Optional[Callable],
                         sl_order_id: str | None = None) -> None:
    """R45 风控协程: 动态硬止损(ATR) + 过窗追踪(须先到激活浮盈) + 锁利 + 自动半仓"""
    name = symbol.replace("/USDT:USDT", "")
    init_pos = state.positions.get(symbol)
    atr_pct = init_pos.trailing_atr_pct if init_pos else cfg.trailing_min_pct
    _sl_cancel_fails = 0
    _sl_check_counter = 0
    _SL_CHECK_INTERVAL = 30
    _last_sl_attempt: float = 0.0
    _SL_COOLDOWN = 30.0
    _pos_check_counter = 0
    _POS_CHECK_INTERVAL = 120          # 每 120 轮(≈60秒) 验仓一次
    _close_fails = 0                   # 连续 _close_position 失败次数
    _CLOSE_FAILS_MAX = 5               # 连续失败上限，到达后强制清理本地 position
    _ticker_fails = 0                  # 连续 fetch_ticker 失败次数（用于裸奔告警）
    _TICKER_FAIL_ALERT = 10            # 连续失败 >= 此值时 CRITICAL + TG（≈poll_interval × 10 秒裸奔）
    _partial_retry_at = 0.0            # 自动半仓失败后冷却
    _entry_price_snap = init_pos.entry_price if init_pos else 0
    eff_hs = cfg.effective_hard_stop(atr_pct)
    hard_stop_price = fourth_stop_price((_entry_price_snap * (1 - eff_hs)), init_pos) if _entry_price_snap else 0
    micro_cfg = FourthMicroConfig() if getattr(init_pos, "entry_rule", "") == FOURTH_RULE else cfg
    _post_micro_hs_logged = False      # 微峰未武装收紧只打一次主日志
    _mptp_win = (
        "不限时" if float(micro_cfg.micro_peak_tp_window_min) <= 0
        else f"{micro_cfg.micro_peak_tp_window_min}m"
    )
    _mptp_tag = (
        f" | 微峰TP:on/{_mptp_win}/"
        f"{micro_cfg.micro_peak_tp_min_peak_pct*100:.1f}%/"
        f"{micro_cfg.micro_peak_tp_drawdown_pct*100:.1f}%"
        f"→{micro_cfg.micro_peak_trail_handoff_pct*100:.0f}%追踪"
        if micro_cfg.micro_peak_tp_enabled else " | 微峰TP:off"
    )
    log.info(
        f"[{symbol}] R45 风控启动 | 硬止损:{hard_stop_price:.6f}(-{eff_hs*100:.1f}%) | "
        f"微峰至交接线后直线追踪 ATR基数:{atr_pct*100:.1f}%"
        + _mptp_tag
        + (" (模拟交易)" if cfg.paper_trading_enabled else "")
    )

    async def _exit_if_manual() -> bool:
        if symbol not in cfg.manual_hold_set:
            return False
        async with state.lock:
            state.positions.pop(symbol, None)
            state.save_positions()
        _refresh_position_protection_gate(state, cfg)
        log.warning(
            f"[{symbol}] 已切换为手动持仓，R45 风控退出"
            "（不撤单、不平仓）"
        )
        state.evt("🖐", f"{name} 已切换为手动持仓，自动风控退出")
        return True

    while symbol in state.positions:
        try:
            if await _exit_if_manual():
                return
            await asyncio.sleep(cfg.risk_poll_interval)
            if await _exit_if_manual():
                return

            position = state.positions.get(symbol)
            if not position:
                break

            try:
                ticker = await exchange.fetch_ticker(symbol)
                current_price = ticker.get("last", position.current_price)
                if _ticker_fails > 0:
                    log.info(f"[{symbol}] 风控 fetch_ticker 恢复（之前连续失败 {_ticker_fails} 次）")
                _ticker_fails = 0
            except Exception as e:
                _ticker_fails += 1
                # 前几次 debug 免噪音；达到阈值则 CRITICAL + TG
                if _ticker_fails >= _TICKER_FAIL_ALERT:
                    if _ticker_fails == _TICKER_FAIL_ALERT:
                        log.critical(
                            f"[{symbol}] 🚨 风控 fetch_ticker 连续失败 {_ticker_fails} 次，"
                            f"仓位实际裸奔！err={e}"
                        )
                        state.evt("🚨", f"{name} fetch_ticker 连续失败 {_ticker_fails}+ 次，仓位裸奔")
                        _notify(state, notify_fn,
                                f"🚨 {symbol} 价格获取失败连续 {_ticker_fails} 次\n"
                                f"风控暂时无法触发止损，请检查网络/API\n错误: {e}")
                else:
                    log.debug(f"[{symbol}] 风控 fetch_ticker 失败({_ticker_fails}): {e}")
                continue

            if not current_price or current_price <= 0:
                continue

            async with state.lock:
                pos = state.positions.get(symbol)
                if not pos:
                    break
                pos.current_price      = current_price
                pos.unrealized_pnl_pct = (current_price - pos.entry_price) / pos.entry_price
                if current_price > pos.peak_price:
                    pos.peak_price = current_price
                atr_pct = pos.trailing_atr_pct
                _entry_price = pos.entry_price
                _amount = pos.amount
                _peak_price = pos.peak_price
                _trailing_active = pos.trailing_active
                _trailing_stop_price = pos.trailing_stop_price
                _last_native_sl = pos.last_native_sl
                _opened_at = pos.opened_at
                _user_managed = bool(pos.user_managed)
                if pos.native_sl_order_id and pos.native_sl_order_id != sl_order_id:
                    log.warning(
                        f"[{symbol}] 风控接管新的止损单 ID: "
                        f"{sl_order_id or 'None'} → {pos.native_sl_order_id}"
                    )
                    sl_order_id = pos.native_sl_order_id

            if getattr(pos, "partial_close_intent_key", ""):
                adopted_partial = await _resume_partial_close_if_needed(
                    exchange, state, cfg, symbol, notify_fn, float(current_price),
                )
                if adopted_partial:
                    async with state.lock:
                        adopted_pos = state.positions.get(symbol)
                        if adopted_pos:
                            _amount = adopted_pos.amount

            pnl_pct = (current_price - _entry_price) / _entry_price

            # 开仓/恢复时原生止损首次挂单失败，或验活确认旧单已死亡时，持续补挂。
            # 放在 BTC assist 的提前 continue 之前，保证任何风险模板都不会跳过修复。
            initial_hard_stop_price = fourth_stop_price(
                _entry_price * (1 - cfg.effective_hard_stop(atr_pct)), pos,
            )
            if getattr(pos, "entry_rule", "") == FOURTH_RULE:
                initial_hard_stop_price = max(initial_hard_stop_price, _last_native_sl)
            if (
                not cfg.paper_trading_enabled
                and not _user_managed
                and not sl_order_id
                and initial_hard_stop_price > 0
                and (time.monotonic() - _last_sl_attempt) >= _SL_COOLDOWN
            ):
                _last_sl_attempt = time.monotonic()
                repair_target = _long_native_sl_price(
                    _trailing_active, _trailing_stop_price, initial_hard_stop_price
                )
                repair_amt, repair_note = await _reconcile_before_stop_loss(
                    exchange, symbol, _amount
                )
                repair_id = None
                if repair_note != "empty":
                    repair_id = await _replace_native_stop_loss(
                        exchange, symbol, repair_amt, repair_target, cfg
                    )
                if repair_id:
                    sl_order_id = repair_id
                    remembered_sl = _exchange_price(exchange, symbol, repair_target)
                    async with state.lock:
                        repair_pos = state.positions.get(symbol)
                        if repair_pos:
                            repair_pos.last_native_sl = remembered_sl
                            repair_pos.native_sl_order_id = repair_id
                            state.save_positions()
                    _last_native_sl = remembered_sl
                    _refresh_position_protection_gate(state, cfg)
                    state.evt("🛡️", f"{name} 原生止损补挂成功 @ {remembered_sl:.6f}")
                elif repair_note != "empty":
                    _mark_position_protection_failed(state, symbol)

            # ── BTC 辅助 R45：下杀窗口内专属风控（移植自 backtest simulator）──────
            # 窗口内用专属硬止损 + 峰值回撤止盈，且不走原 trailing/微峰/硬止损；
            # 窗口结束（now > assist_until）视为 BTC 企稳，自动 fall-through 交回原 R45 流程。
            _assist_until = getattr(pos, "btc_assist_until_ms", 0)
            # 「急跌踩踏」标准入场模板独立于 btc_r45_assist_enabled 开关生效：
            # 该开关默认 false，若只靠它，flush 模板授予的窗口专属风控永远不会触发（形同虚设）。
            _is_flush_template = getattr(pos, "risk_template", "") == "flush"
            if ((cfg.btc_r45_assist_enabled or _is_flush_template) and _assist_until > 0
                    and int(time.time() * 1000) <= _assist_until):
                a_hs = cfg.btc_r45_assist_hard_stop_pct
                if a_hs > 0 and pnl_pct <= -a_hs:
                    log.warning(
                        f"[{symbol}] BTC辅助硬止损 | 入场:{_entry_price:.6f} "
                        f"当前:{current_price:.6f} 亏损:{pnl_pct*100:.2f}% (-{a_hs*100:.1f}%)"
                    )
                    state.evt("🛑", f"{name} BTC辅助硬止损 {pnl_pct*100:.1f}%")
                    closed = await _close_position(
                        exchange, state, cfg, symbol, current_price, "hard_stop", notify_fn,
                    )
                    if closed:
                        break
                    _close_fails += 1
                    if _close_fails >= _CLOSE_FAILS_MAX:
                        if await _force_flat_and_cleanup(
                            exchange, state, cfg, symbol, notify_fn, "hard_stop"
                        ):
                            async with state.lock:
                                state.positions.pop(symbol, None)
                                state.save_positions()
                            break
                    await asyncio.sleep(min(3 * _close_fails, 15))
                    continue
                if (cfg.btc_r45_assist_peak_tp_enabled and _peak_price > _entry_price):
                    a_peak_pnl = (_peak_price - _entry_price) / _entry_price
                    if a_peak_pnl >= cfg.btc_r45_assist_peak_tp_min_peak_pct:
                        a_dd = (_peak_price - current_price) / _peak_price
                        if a_dd >= cfg.btc_r45_assist_peak_tp_drawdown_pct:
                            log.warning(
                                f"[{symbol}] BTC辅助峰值止盈 | peak:{_peak_price:.6f}"
                                f"(+{a_peak_pnl*100:.2f}%) 回撤:{a_dd*100:.2f}%"
                            )
                            state.evt("🎯", f"{name} BTC辅助峰值止盈 (peak+{a_peak_pnl*100:.1f}% 回撤{a_dd*100:.1f}%)")
                            closed = await _close_position(
                                exchange, state, cfg, symbol, current_price,
                                "btc_assist_peak_tp", notify_fn,
                            )
                            if closed:
                                break
                            _close_fails += 1
                            if _close_fails >= _CLOSE_FAILS_MAX:
                                if await _force_flat_and_cleanup(
                                    exchange, state, cfg, symbol, notify_fn,
                                    "btc_assist_peak_tp",
                                ):
                                    async with state.lock:
                                        state.positions.pop(symbol, None)
                                        state.save_positions()
                                    break
                            await asyncio.sleep(min(3 * _close_fails, 15))
                            continue
                # 窗口内 BTC 尚未企稳：不走原 trailing/微峰/硬止损，本轮结束
                continue

            # ── R45 动态硬止损；未武装满 N 分钟则收到 HARD_STOP_PCT（与微峰是否限时无关）─
            dhs_pct = cfg.effective_hard_stop(atr_pct)
            _age_min = (
                (now_ts() - _opened_at) / 60.0 if _opened_at else None
            )
            _peak_pnl = (
                (_peak_price - _entry_price) / _entry_price
                if _entry_price > 0 else 0.0
            )
            eff_hs, hs_tightened = resolve_r45_live_hard_stop_pct(
                dhs_pct=dhs_pct,
                hard_stop_pct=cfg.hard_stop_pct,
                age_min=_age_min,
                unarmed_window_min=float(cfg.unarmed_hard_stop_window_min),
                peak_pnl=_peak_pnl,
                arm_min_pct=float(micro_cfg.micro_peak_tp_min_peak_pct),
            )
            hard_stop_price = fourth_stop_price(_entry_price * (1 - eff_hs), pos) if _entry_price > 0 else 0.0
            if getattr(pos, "entry_rule", "") == FOURTH_RULE:
                hard_stop_price = max(hard_stop_price, _last_native_sl)
            if hs_tightened and not _post_micro_hs_logged:
                _post_micro_hs_logged = True
                log.info(
                    f"[{symbol}] 未武装满 {cfg.unarmed_hard_stop_window_min:.0f}m → 硬止损收紧 "
                    f"{dhs_pct*100:.1f}% → {eff_hs*100:.1f}% @ {hard_stop_price:.6f} "
                    f"(age={_age_min:.1f}m peak_pnl={_peak_pnl*100:.2f}%)"
                )
                state.evt(
                    "🛡️",
                    f"{name} 未武装，硬止损收至 {eff_hs*100:.1f}%",
                )
            # 收紧后若交易所止损仍停在更宽档，补挂到「硬止损/追踪谁近用谁」
            if (
                hs_tightened
                and not cfg.paper_trading_enabled
                and not _user_managed
                and hard_stop_price > 0
                and _entry_price > 0
            ):
                _desired_sl = _long_native_sl_price(
                    _trailing_active, _trailing_stop_price, hard_stop_price
                )
                _gap = (
                    (_desired_sl - _last_native_sl) / _entry_price
                    if _last_native_sl > 0 else 1.0
                )
                _now_mono = time.monotonic()
                if (
                    _desired_sl > 0
                    and _gap >= max(0.0005, float(cfg.trailing_update_native_pct) * 0.5)
                    and (_now_mono - _last_sl_attempt) >= min(_SL_COOLDOWN, 5.0)
                ):
                    _last_sl_attempt = _now_mono
                    sl_amt, sl_note = await _reconcile_before_stop_loss(
                        exchange, symbol, _amount
                    )
                    if sl_note != "empty":
                        new_sl_id = await _replace_native_stop_loss(
                            exchange, symbol, sl_amt, _desired_sl, cfg
                        )
                        if new_sl_id:
                            sl_order_id = new_sl_id
                            remembered_sl = _exchange_price(exchange, symbol, _desired_sl)
                            async with state.lock:
                                if symbol in state.positions:
                                    state.positions[symbol].last_native_sl = remembered_sl
                                    state.positions[symbol].native_sl_order_id = new_sl_id
                                    state.save_positions()
                            _last_native_sl = remembered_sl
                            _refresh_position_protection_gate(state, cfg)
                            log.info(
                                f"[{symbol}] 收紧后同步交易所止损 → {remembered_sl:.6f}"
                            )

            if (hard_stop_price > 0 and current_price <= hard_stop_price
                    and (getattr(pos, "entry_rule", "") != FOURTH_RULE or not sl_order_id)):
                log.warning(
                    f"[{symbol}] R45硬止损触发 | 入场:{_entry_price:.6f} "
                    f"当前:{current_price:.6f} 止损:{hard_stop_price:.6f} "
                    f"亏损:{pnl_pct*100:.2f}% ATR止损:{eff_hs*100:.1f}%"
                    + (" (微峰未武装收紧)" if hs_tightened else "")
                )
                closed = await _close_position(
                    exchange, state, cfg, symbol, current_price,
                    f"hard_stop",
                    notify_fn,
                )
                if closed:
                    break
                _close_fails += 1
                if _close_fails >= _CLOSE_FAILS_MAX:
                    if await _force_flat_and_cleanup(
                        exchange, state, cfg, symbol, notify_fn, "hard_stop"
                    ):
                        async with state.lock:
                            state.positions.pop(symbol, None)
                            state.save_positions()
                        break
                # 有退避，避免 1 秒级疯狂重试打爆 API
                await asyncio.sleep(min(3 * _close_fails, 15))
                continue

            # ── 微峰止盈：1.5% 武装、1.8% 回撤全平；默认不限时，峰值 ≥6% 交追踪 ──
            if should_micro_peak_close(
                micro_cfg,
                opened_at=float(_opened_at or 0.0),
                now=now_ts(),
                entry_price=_entry_price,
                peak_price=_peak_price,
                current_price=current_price,
            ):
                age_min = (now_ts() - _opened_at) / 60.0 if _opened_at else 0.0
                peak_pnl = (
                    (_peak_price - _entry_price) / _entry_price
                    if _entry_price > 0 else 0.0
                )
                cur_dd_from_peak = (
                    (_peak_price - current_price) / _peak_price
                    if _peak_price > 0 else 0.0
                )
                lock_pct = peak_pnl - micro_cfg.micro_peak_tp_drawdown_pct
                log.warning(
                    f"[{symbol}] 🎯 微峰止盈触发 | age:{age_min:.1f}m | "
                    f"peak:{_peak_price:.6f}(+{peak_pnl*100:.2f}%) | "
                    f"current:{current_price:.6f} | "
                    f"回撤:{cur_dd_from_peak*100:.2f}% | 锁定:+{lock_pct*100:.2f}%"
                )
                state.evt(
                    "🎯",
                    f"{name} 微峰止盈 +{lock_pct*100:.1f}% "
                    f"(peak +{peak_pnl*100:.1f}% 回撤 {cur_dd_from_peak*100:.1f}%)",
                )
                closed = await _close_position(
                    exchange, state, cfg, symbol, current_price,
                    "micro_peak_tp", notify_fn,
                )
                if closed:
                    break
                _close_fails += 1
                if _close_fails >= _CLOSE_FAILS_MAX:
                    if await _force_flat_and_cleanup(
                        exchange, state, cfg, symbol, notify_fn, "micro_peak_tp"
                    ):
                        async with state.lock:
                            state.positions.pop(symbol, None)
                            state.save_positions()
                        break
                await asyncio.sleep(min(3 * _close_fails, 15))
                continue

            # ── 一小时峰值从没到 2%：减半仓（与追踪是否激活无关）──
            if (
                not _user_managed
                and time.monotonic() >= _partial_retry_at
                and symbol in state.positions
            ):
                p_stale = state.positions.get(symbol)
                already_stale = bool(
                    p_stale and getattr(p_stale, "partial_close_done", False)
                )
                if p_stale and should_stale_partial_close(
                    cfg,
                    opened_at=float(_opened_at or 0.0),
                    now=now_ts(),
                    peak_pnl=float(_peak_pnl or 0.0),
                    already_done=already_stale,
                ):
                    min_amt, min_cost = _market_mins(exchange, symbol)
                    ratio = float(getattr(cfg, "auto_partial_ratio", 0.5) or 0.5)

                    def _round_amt_stale(q, _ex=exchange, _sym=symbol):
                        return float(_ex.amount_to_precision(_sym, q))

                    ok_split, skip_why = can_split_partial(
                        float(_amount), current_price, ratio,
                        min_amount=min_amt, min_notional=min_cost,
                        round_amount=_round_amt_stale,
                    )
                    if not ok_split:
                        log.info(f"[{symbol}] 超时减半跳过：{skip_why}")
                        _partial_retry_at = time.monotonic() + 30.0
                    else:
                        ok_half, half_msg = await close_position_manual(
                            exchange, state, cfg, symbol, ratio, notify_fn,
                            reason="超时减半",
                        )
                        if ok_half:
                            async with state.lock:
                                p_after = state.positions.get(symbol)
                                if p_after:
                                    _amount = p_after.amount
                            log.info(
                                f"[{symbol}] 超时减半 | age>={cfg.stale_partial_window_min:.0f}m "
                                f"peak={_peak_pnl*100:.2f}% < {cfg.stale_partial_peak_pct*100:.1f}%"
                            )
                            state.evt(
                                "✂️",
                                f"{name} 超时减半 "
                                f"(1h 峰值 +{_peak_pnl*100:.1f}% 未到 {cfg.stale_partial_peak_pct*100:.0f}%)",
                            )
                        else:
                            _partial_retry_at = time.monotonic() + 30.0
                            log.warning(f"[{symbol}] 超时减半失败: {half_msg}")

            # ── R45 追踪止损：微峰挡着时不跑；涨到 6%（或限时窗过完）才接手 ──
            if r45_trailing_deferred(
                micro_cfg,
                opened_at=float(_opened_at or 0.0),
                now=now_ts(),
                peak_pnl=float(_peak_pnl or 0.0),
            ):
                pass
            elif not _trailing_active:
                trail_price: float | None = None
                peak_snap = 0.0
                handoff = micro_peak_handed_to_trail(
                    micro_cfg, peak_pnl=float(_peak_pnl or 0.0),
                )
                if handoff or r45_trailing_should_activate(cfg, pnl=float(pnl_pct or 0.0)):
                    async with state.lock:
                        p2 = state.positions.get(symbol)
                        if p2 and not p2.trailing_active:
                            peak_snap = p2.peak_price
                            trail_price = compute_r45_trailing_stop(
                                cfg,
                                entry_price=_entry_price,
                                peak_price=peak_snap or _peak_price,
                                current_stop=float(p2.trailing_stop_price or 0.0),
                                atr_pct=atr_pct,
                            )
                            p2.trailing_active = True
                            p2.trailing_stop_price = trail_price
                            _trailing_active = True
                            _trailing_stop_price = trail_price
                            state.save_positions()
                if trail_price is not None:
                    state.evt(
                        "📈",
                        f"{name} R45追踪接手 浮盈:{pnl_pct*100:.2f}% "
                        f"止损:{trail_price:.6f}",
                    )
                    log.info(
                        f"[{symbol}] R45追踪接手 | 峰值:{peak_snap:.6f} | "
                        f"止损:{trail_price:.6f}"
                    )
                    if current_price <= trail_price:
                        closed = await _close_position(
                            exchange, state, cfg, symbol,
                            current_price, "trailing_stop", notify_fn,
                        )
                        if closed:
                            break
            else:
                # R45 追踪: max(ATR基数, 直线) + lock（只上移）
                new_trail = compute_r45_trailing_stop(
                    cfg,
                    entry_price=_entry_price,
                    peak_price=_peak_price,
                    current_stop=_trailing_stop_price,
                    atr_pct=atr_pct,
                )
                if new_trail > _trailing_stop_price:
                    async with state.lock:
                        p_upd = state.positions.get(symbol)
                        if p_upd:
                            p_upd.trailing_stop_price = new_trail
                            _trailing_stop_price = new_trail
                            state.save_positions()
                    log.debug(f"[{symbol}] R45追踪上移 → {new_trail:.6f}")

                async with state.lock:
                    p_check = state.positions.get(symbol)
                    if not p_check:
                        break
                    _trailing_stop_price = p_check.trailing_stop_price

                # 自动半仓先于追踪全平：减不成不打已减仓，本拍减成了就先不追平
                did_partial = False
                if (
                    not _user_managed
                    and time.monotonic() >= _partial_retry_at
                    and symbol in state.positions
                ):
                    p_half = state.positions.get(symbol)
                    already = bool(p_half and getattr(p_half, "partial_close_done", False))
                    if p_half and should_auto_partial_close(
                        cfg,
                        entry_price=_entry_price,
                        peak_price=_peak_price,
                        current_price=current_price,
                        already_done=already,
                    ):
                        min_amt, min_cost = _market_mins(exchange, symbol)
                        ratio = float(getattr(cfg, "auto_partial_ratio", 0.5) or 0.5)
                        def _round_amt(q, _ex=exchange, _sym=symbol):
                            return float(_ex.amount_to_precision(_sym, q))
                        ok_split, skip_why = can_split_partial(
                            float(_amount), current_price, ratio,
                            min_amount=min_amt, min_notional=min_cost,
                            round_amount=_round_amt,
                        )
                        if not ok_split:
                            log.info(f"[{symbol}] 自动半仓跳过：{skip_why}")
                            _partial_retry_at = time.monotonic() + 30.0
                        else:
                            ok_half, half_msg = await close_position_manual(
                                exchange, state, cfg, symbol, ratio, notify_fn,
                                reason="自动半仓",
                            )
                            if ok_half:
                                did_partial = True
                                async with state.lock:
                                    p_after = state.positions.get(symbol)
                                    if p_after:
                                        _amount = p_after.amount
                            else:
                                _partial_retry_at = time.monotonic() + 30.0
                                log.warning(f"[{symbol}] 自动半仓失败: {half_msg}")

                if current_price <= _trailing_stop_price and not did_partial:
                    closed = await _close_position(
                        exchange, state, cfg, symbol,
                        current_price,
                        f"trailing_stop",
                        notify_fn
                    )
                    if closed:
                        break
                    _close_fails += 1
                    if _close_fails >= _CLOSE_FAILS_MAX:
                        if await _force_flat_and_cleanup(
                            exchange, state, cfg, symbol, notify_fn, "trailing"
                        ):
                            async with state.lock:
                                state.positions.pop(symbol, None)
                                state.save_positions()
                            break
                    await asyncio.sleep(min(3 * _close_fails, 15))
                    continue

                # 更新交易所原生止损单（先挂后撤，避免裸奔窗口）
                # user_managed=True 时完全尊重用户止损，bot 不自动上移
                _now = time.monotonic()
                _user_managed = False
                async with state.lock:
                    p_flag = state.positions.get(symbol)
                    if p_flag:
                        _user_managed = p_flag.user_managed
                if _user_managed:
                    pass  # 已接管，跳过所有 trailing 止损上移逻辑
                elif (not cfg.paper_trading_enabled and _trailing_stop_price > _last_native_sl
                        and (_trailing_stop_price - _last_native_sl) / _entry_price
                        >= cfg.trailing_update_native_pct
                        and (_now - _last_sl_attempt) >= _SL_COOLDOWN):
                    _last_sl_attempt = _now
                    old_sl_id = sl_order_id
                    _trail_target = _long_native_sl_price(
                        True, _trailing_stop_price, hard_stop_price
                    )
                    # Phase 1.6：挂新止损前对账交易所真实 qty，覆盖用户加仓部分
                    sl_amt, sl_note = await _reconcile_before_stop_loss(
                        exchange, symbol, _amount
                    )
                    if sl_note == "empty":
                        log.warning(
                            f"[{symbol}] trailing 更新止损前对账：交易所已无仓，跳过挂单"
                        )
                        new_sl_id = None
                    else:
                        new_sl_id = await _replace_native_stop_loss(
                            exchange, symbol, sl_amt, _trail_target, cfg
                        )
                    if new_sl_id:
                        sl_order_id = new_sl_id
                        remembered_sl = _exchange_price(exchange, symbol, _trail_target)
                        async with state.lock:
                            if symbol in state.positions:
                                state.positions[symbol].last_native_sl = remembered_sl
                                state.positions[symbol].native_sl_order_id = new_sl_id
                                state.save_positions()
                        _last_native_sl = remembered_sl
                        _refresh_position_protection_gate(state, cfg)
                        state.evt("🛡️", f"{name} R45止损上移 → {remembered_sl:.6f}")
                        _sl_cancel_fails = 0
                    else:
                        _sl_cancel_fails += 1
                        if _sl_cancel_fails >= 3:
                            log.critical(f"[{symbol}] 止损挂单连续失败{_sl_cancel_fails}次")
                            state.evt("🚨", f"{name} 止损上移连续失败！")
                            _notify(state, notify_fn, f"🚨 {symbol} 止损上移连续失败，请检查交易所")
                            _sl_cancel_fails = 0

            # ── 定期检查止损单存活 ───────────────────────────────
            _sl_check_counter += 1
            if (not cfg.paper_trading_enabled and sl_order_id
                    and _sl_check_counter >= _SL_CHECK_INTERVAL):
                _sl_check_counter = 0
                try:
                    sl_check = await exchange.fetch_order(
                        sl_order_id, symbol, params={"conditional": True}
                    )
                    observe_order(exchange, sl_check)
                    sl_status = (sl_check.get("status") or "").lower()
                    info = sl_check.get("info", {}) or {}
                    _sl_tick = _infer_price_tick(exchange, symbol)

                    if sl_status in ("canceled", "expired", "rejected"):
                        # 原 bot 止损单已死 → 先看是否是"用户改价"导致的撤单
                        # （币安 UI 修改条件单本质是撤旧+建新）
                        # 注意：有时币安 fetch_order 会对仍存活的条件单返回 canceled
                        # 状态（接口抖动），所以 _find_user_stop_order 还承担"自救":
                        # 如果能查到一张 reduce-only stop（即便是 bot 自己之前挂的），
                        # 直接收养、不再撤+挂，避免反复刷单触发币安冷静期 (-4192)。
                        user_id, user_price = await _find_user_stop_order(
                            exchange, symbol, _amount, cfg
                        )
                        if user_id and user_price > 0:
                            # 若收养到的就是我们"认为已死"的那张 ID，说明是接口误报
                            # → 只需刷新本地引用，不走用户改价通知路径
                            # 价只差 tick 取整（如 0.32242 挂成 0.322）也视为同一张单
                            if user_id == sl_order_id or _native_sl_prices_equivalent(
                                _last_native_sl, user_price, _sl_tick
                            ):
                                log.debug(
                                    f"[{symbol}] SL 状态误报（接口返回 {sl_status}，实际仍存活 "
                                    f"@ {user_price:.6f} ID:{user_id}），跳过重挂"
                                )
                                sl_order_id = user_id
                                _last_native_sl = user_price
                                _refresh_position_protection_gate(state, cfg)
                                continue
                            # 托管用户的新止损单：进入 user_managed 模式，bot 不再自动上移
                            sl_order_id = user_id
                            _last_native_sl = user_price
                            async with state.lock:
                                p_u = state.positions.get(symbol)
                                if p_u:
                                    p_u.last_native_sl = user_price
                                    p_u.native_sl_order_id = user_id
                                    p_u.trailing_stop_price = user_price
                                    p_u.trailing_active = True
                                    p_u.user_managed = True
                                    _trailing_stop_price = user_price
                                    _trailing_active = True
                                    state.save_positions()
                            _refresh_position_protection_gate(state, cfg)
                            log.warning(
                                f"[{symbol}] 检测到用户手动挂的止损单 → 托管并进入 USER_MANAGED 模式 @ {user_price:.6f}"
                            )
                            state.evt("🛡️", f"{name} 用户接管止损 @ {user_price:.6f}")
                            _notify(state, notify_fn,
                                f"🛡️ {symbol} 止损已交给你管理\n"
                                f"当前止损 @ {user_price:.6f}\n"
                                f"bot 不再自动上移，直到你撤单后 bot 才会恢复 trailing")
                        else:
                            # 没有用户单 → 用户撤了自己的单没新挂 → 清除 user_managed，bot 恢复接管
                            sl_order_id = None
                            was_user_managed = False
                            async with state.lock:
                                p_clr = state.positions.get(symbol)
                                if p_clr:
                                    was_user_managed = bool(p_clr.user_managed)
                                    p_clr.native_sl_order_id = ""
                                    if p_clr.user_managed:
                                        p_clr.user_managed = False
                                    state.save_positions()
                                if was_user_managed:
                                    log.warning(
                                        f"[{symbol}] 用户止损单消失且未重挂 → 退出 USER_MANAGED，bot 恢复 trailing"
                                    )
                                    state.evt("🔄", f"{name} 用户撤单 → bot 恢复 trailing")
                                    _notify(state, notify_fn,
                                        f"🔄 {symbol} 检测到你撤了止损单且没有重新挂\n"
                                        f"bot 已恢复自动 trailing 管理")
                            _mark_position_protection_failed(state, symbol)
                            # 走原来的补挂路径：追踪与硬止损谁近（更高）用谁
                            sl_price = _long_native_sl_price(
                                _trailing_active, _trailing_stop_price, hard_stop_price
                            )
                            # 同价防抖：目标价和上次已挂价只差 tick 取整，且距上次挂单不久 → 跳过
                            # 避免接口误报 canceled 导致的无效刷单，防止触发币安 -4192 冷静期
                            now_mono = time.monotonic()
                            same_price = _native_sl_prices_equivalent(
                                sl_price, _last_native_sl, _sl_tick
                            )
                            if same_price and (now_mono - _last_sl_attempt) < 300.0:
                                log.debug(
                                    f"[{symbol}] SL 重挂冷却中（目标 {sl_price:.6f} ≈ 现有 "
                                    f"{_last_native_sl:.6f}，距上次 {now_mono - _last_sl_attempt:.1f}s），跳过"
                                )
                                sl_price = 0  # 让下面的分支跳过
                            if sl_price > 0:
                                _last_sl_attempt = now_mono
                                new_id = await _replace_native_stop_loss(
                                    exchange, symbol, _amount, sl_price, cfg
                                )
                                if new_id:
                                    sl_order_id = new_id
                                    remembered_sl = _exchange_price(
                                        exchange, symbol, sl_price
                                    )
                                    async with state.lock:
                                        p_sl = state.positions.get(symbol)
                                        if p_sl:
                                            p_sl.last_native_sl = remembered_sl
                                            p_sl.native_sl_order_id = new_id
                                            state.save_positions()
                                    _last_native_sl = remembered_sl
                                    _refresh_position_protection_gate(state, cfg)
                                    state.evt("🛡️", f"{name} 止损单自动补挂 @ {remembered_sl:.6f}")
                                else:
                                    sl_order_id = None
                                    async with state.lock:
                                        p_failed = state.positions.get(symbol)
                                        if p_failed:
                                            p_failed.native_sl_order_id = ""
                                            state.save_positions()
                                    _mark_position_protection_failed(state, symbol)
                                    state.evt("🚨", f"{name} 止损单补挂失败！")
                    else:
                        # 订单还活着 → 检测 stopPrice 是否被用户"原位修改"
                        # （少数 API 路径支持，或 partial fill 后的重挂）
                        try:
                            real_stop = float(
                                sl_check.get("stopPrice") or info.get("stopPrice") or 0
                            )
                        except (TypeError, ValueError):
                            real_stop = 0.0
                        if _native_sl_looks_user_edited(
                            _last_native_sl, real_stop, _sl_tick
                        ):
                            # 用户原位改价：进入 user_managed 模式，bot 不再自动上移
                            _last_native_sl = real_stop
                            async with state.lock:
                                p_m = state.positions.get(symbol)
                                if p_m:
                                    p_m.last_native_sl = real_stop
                                    p_m.native_sl_order_id = sl_order_id or p_m.native_sl_order_id
                                    p_m.trailing_stop_price = real_stop
                                    p_m.trailing_active = True
                                    p_m.user_managed = True
                                    _trailing_stop_price = real_stop
                                    _trailing_active = True
                                    state.save_positions()
                            _refresh_position_protection_gate(state, cfg)
                            log.warning(
                                f"[{symbol}] 止损单被修改 → 采纳 {real_stop:.6f} 并进入 USER_MANAGED 模式"
                            )
                            state.evt("🛡️", f"{name} 用户接管止损 @ {real_stop:.6f}")
                            _notify(state, notify_fn,
                                f"🛡️ {symbol} 止损已交给你管理\n"
                                f"当前止损 @ {real_stop:.6f}\n"
                                f"bot 不再自动上移，直到你撤单后 bot 才会恢复 trailing")
                except Exception as e:
                    log.debug(f"[{symbol}] 止损单验活异常: {e}")

            # ── 定期验仓：检测外部平仓/交易所止损触发 ─────────────────
            if not cfg.paper_trading_enabled:
                _pos_check_counter += 1
                if _pos_check_counter >= _POS_CHECK_INTERVAL:
                    _pos_check_counter = 0
                    try:
                        real_positions = await exchange.fetch_positions([symbol])
                        real_amt = 0.0
                        for p in real_positions:
                            if p.get("symbol") == symbol and (p.get("side") or "").lower() == "long":
                                real_amt = abs(float(p.get("contracts", 0) or 0))
                        if real_amt <= 0:
                            closed_pos = state.positions.get(symbol)
                            if closed_pos is None:
                                break
                            resolved = _resolve_close_fill(exchange, state, symbol, closed_pos, None)
                            if not math.isclose(float(resolved.get("filled") or 0), _amount, rel_tol=1e-6):
                                resolved = {}
                            ledger = close_fill_ledger(
                                amount=_amount, entry_price=_entry_price, mark_price=current_price,
                                fill_price=resolved.get("fill_price"), close_fee_usdt=resolved.get("close_fee_usdt"),
                                entry_fee_usdt=resolved.get("entry_fee_usdt"), entry_amount=resolved.get("entry_amount"),
                                fee_rate=cfg.taker_fee_rate, fill_source=resolved.get("fill_source", ""),
                            )
                            exit_price, pnl_pct_final, pnl_usdt = (ledger[key] for key in ("exit_price", "pnl_pct", "pnl_usdt"))
                            accounting_source = _live_close_accounting_source(ledger, resolved)
                            verified = accounting_source == "exchange_verified"
                            price_confirmed = bool(ledger["used_exchange_fill"])
                            pnl_label = "成交净额" if verified else "估算盈亏"
                            log.warning(
                                f"[{symbol}] 验仓发现仓位已不存在（外部平仓/交易所止损触发）"
                                f" | 记账价:{exit_price:.6f} | {pnl_label}:{pnl_usdt:.2f}U"
                            )
                            state.evt("👻", f"{name} 检测到外部平仓，清理本地状态")
                            _notify(state, notify_fn,
                                f"👻 {symbol} 仓位已被外部平仓\n"
                                f"记账价: {exit_price:.6f}\n"
                                f"{pnl_label}: {pnl_usdt:.2f}U\n"
                                f"已自动清理本地状态")
                            _record_trade({
                                "action": "close", "symbol": symbol,
                                "entry_price": _entry_price, "exit_price": exit_price,
                                "amount": _amount, "pnl_pct": round(pnl_pct_final, 6),
                                "pnl_usdt": round(pnl_usdt, 4),
                                "fees_usdt": round(ledger["fees_usdt"], 6),
                                "reason": "external_close", "estimated": not verified,
                                "accounting_source": accounting_source, "exit_fill_source": ledger["exit_fill_source"],
                                "dry_run": False, "ts": now_ts(), "ts_str": ts_to_str(now_ts()),
                                "candidate_id": getattr(closed_pos, "candidate_id", ""),
                                "discovery_id": getattr(closed_pos, "discovery_id", ""),
                                "discovery_source": getattr(closed_pos, "discovery_source", ""),
                            })
                            _research_close_result(
                                state, closed_pos, "external_close", pnl_usdt if verified else None,
                                exit_price if price_confirmed else None,
                            )
                            _live_micro_exit(
                                state, cfg, closed_pos, exit_price=exit_price, reason="external_close",
                                pnl_usdt=pnl_usdt, pnl_pct=pnl_pct_final, fees_usdt=ledger["fees_usdt"],
                                accounting_source=accounting_source,
                            )
                            async with state.lock:
                                state.maybe_reset_daily()
                                state.positions.pop(symbol, None)
                                if verified:
                                    state.record_exit(symbol, pnl_usdt, "external_close", cfg, pnl_pct=pnl_pct_final)
                                    state.daily_total_count += 1
                                    state.daily_realized_pnl += pnl_usdt
                                    if pnl_usdt >= 0:
                                        state.daily_win_count += 1
                                    else:
                                        state.daily_loss_count += 1
                                        state.daily_loss_usdt += abs(pnl_usdt)
                                        state.daily_max_loss = max(state.daily_max_loss, abs(pnl_usdt))
                                state.trade_history.append({
                                    "pnl_usdt": pnl_usdt, "pnl_pct": pnl_pct_final,
                                    "symbol": symbol, "ts": now_ts(), "estimated": not verified,
                                })
                                if len(state.trade_history) > 50:
                                    state.trade_history = state.trade_history[-50:]
                                state.save_positions()
                            _refresh_position_protection_gate(state, cfg)
                            break
                    except Exception as e:
                        log.debug(f"[{symbol}] 验仓查询失败: {e}")

        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.exception(f"[{symbol}] R45 风控循环异常 (本轮跳过，继续监控): {e}")
            try:
                await asyncio.sleep(cfg.risk_poll_interval)
            except Exception:
                pass
    log.info(f"[{symbol}] R45 风控监控结束")


async def _close_position(exchange, state: AppState, cfg: Config,
                           symbol: str, current_price: float,
                           reason: str, notify_fn) -> bool:
    """R45 平仓 + 风控状态回写 (loss_streak / cb / post_hs)"""
    async with state.lock:
        if symbol in state.closing_symbols:
            log.warning(f"[{symbol}] 平仓已在进行中，拒绝并发二次平仓 ({reason})")
            return False
        pos = state.positions.get(symbol)
        if not pos:
            return True
        state.closing_symbols.add(symbol)
        amount = pos.amount
        entry_price = pos.entry_price
        cost_base = pos.total_cost_usdt if pos.total_cost_usdt > 0 else cfg.margin_budget_usdt
    try:
        return await _close_position_body(
            exchange, state, cfg, symbol, current_price, reason, notify_fn,
            amount=amount, entry_price=entry_price, cost_base=cost_base, pos=pos,
        )
    finally:
        async with state.lock:
            state.closing_symbols.discard(symbol)


async def _close_position_body(exchange, state: AppState, cfg: Config,
                               symbol: str, current_price: float,
                               reason: str, notify_fn, *,
                               amount: float, entry_price: float,
                               cost_base: float, pos) -> bool:
    """平仓主体；由 _close_position 加互斥后调用。"""
    pnl_pct  = (current_price - entry_price) / entry_price
    # 直接按 amount × 价差算（amount 已是真实成交数量，自动反映了实际生效的杠杆）
    # 扣除手续费：开仓 + 平仓双边 taker（Maker 入场时略偏保守，但差异很小）
    fee_rate = getattr(cfg, "taker_fee_rate", 0.0005) or 0.0005
    fees_usdt = amount * (entry_price + current_price) * fee_rate
    pnl_usdt = amount * (current_price - entry_price) - fees_usdt

    trade_record = {
        "action": "close", "symbol": symbol,
        "entry_price": entry_price, "exit_price": current_price,
        "amount": amount, "cost_usdt": cost_base,
        "pnl_pct": round(pnl_pct, 6), "pnl_usdt": round(pnl_usdt, 4),
        "reason": reason, "dry_run": cfg.paper_trading_enabled,
        "impact_score_A": pos.impact_score_A,
        "b_final": pos.b_final,
        "signal_strength_S": float(pos.impact_score_A or 0.0) * float(pos.b_final or 0.0),
        "position_mult": pos.position_mult,
        "hold_seconds": round(now_ts() - (pos.opened_at or 0)),
        "peak_price": pos.peak_price,
        "trailing_active": pos.trailing_active,
        "candidate_id": getattr(pos, "candidate_id", ""),
        "discovery_id": getattr(pos, "discovery_id", ""),
        "discovery_source": getattr(pos, "discovery_source", ""),
        "ts": now_ts(), "ts_str": ts_to_str(now_ts()),
    }

    if cfg.paper_trading_enabled:
        icon = "🔮"
        log.trade(  # type: ignore[attr-defined]
            f"[{symbol}] {icon} R45模拟平仓 | 原因:{reason} | "
            f"入场:{entry_price:.6f} → 平仓:{current_price:.6f} | "
            f"盈亏:{pnl_pct*100:+.2f}% ({pnl_usdt:+.2f}U)"
        )
        state.evt("🔮", f"{symbol.replace('/USDT:USDT', '')} 模拟平仓 {reason} {pnl_pct*100:+.2f}%")
        _record_trade(trade_record)
        _research_close_result(state, pos, reason, pnl_usdt, current_price)
        _live_micro_exit(
            state, cfg, pos, exit_price=current_price, reason=reason,
            pnl_usdt=pnl_usdt, pnl_pct=pnl_pct, fees_usdt=fees_usdt,
        )
        async with state.lock:
            state.maybe_reset_daily()
            state.positions.pop(symbol, None)
            state.record_exit(symbol, pnl_usdt, reason, cfg, pnl_pct=pnl_pct)
            state.daily_total_count += 1
            state.daily_realized_pnl += pnl_usdt
            if pnl_usdt >= 0:
                state.daily_win_count += 1
            else:
                state.daily_loss_count += 1
                state.daily_loss_usdt += abs(pnl_usdt)
                state.daily_max_loss = max(state.daily_max_loss, abs(pnl_usdt))
            state.trade_history.append({
                "pnl_usdt": pnl_usdt, "pnl_pct": pnl_pct,
                "symbol": symbol, "ts": now_ts(),
            })
            if len(state.trade_history) > 50:
                state.trade_history = state.trade_history[-50:]
            state.save_positions()
        return True
    else:
        _MAX_CLOSE_RETRIES = 20
        close_order = None
        for _retry in range(_MAX_CLOSE_RETRIES):
            # Phase 1.6：每轮下单前对账交易所真实 qty，用 max(local, real) 平仓
            # 避免用户手动加仓后只平本地部分 qty，循环对账失败 5 次强清本地
            close_amt = amount
            real_amt_pre = await _get_exchange_amount(exchange, symbol)
            if real_amt_pre == 0:
                log.info(f"[{symbol}] 下单前对账：交易所已无仓，跳过市价平仓")
                break
            if real_amt_pre > 0:
                try:
                    close_amt = float(exchange.amount_to_precision(symbol, real_amt_pre))
                except Exception:
                    close_amt = real_amt_pre
                if close_amt <= 0:
                    log.warning(f"[{symbol}] 残仓 {real_amt_pre:.8f} 无法按合约精度平掉，保留仓位和止损")
                    return False
            try:
                close_order = await submit_order(
                    exchange,
                    symbol, "market", "sell", close_amt,
                    params={**_reduce_only_params(cfg), **_hedge_long_params(cfg)},
                    strategy="r45", role="position_close",
                    candidate_id=getattr(pos, "candidate_id", ""),
                )
                # 用实际下单数量更新 amount，保证 dust 判定准确
                amount = close_amt
                break
            except OrderStateUnknown:
                # OMS owns this intent until its exchange result is reconciled.
                log.warning(f"[{symbol}] 平仓结果未确认，等待 OMS 对账并保留保护")
                return False
            except Exception as e:
                err_msg = str(e)
                if "-2022" in err_msg or "ReduceOnly" in err_msg:
                    # 不再盲目 break → 先复核交易所真实仓位
                    # 若真实 amt 0 或 dust，则确实已平；若仍有较大 amt，用真实 amt 再试一次
                    try:
                        positions_chk = await exchange.fetch_positions([symbol])
                        real_amt = 0.0
                        for p_chk in positions_chk:
                            if (p_chk.get("symbol") == symbol
                                    and (p_chk.get("side") or "").lower() == "long"):
                                real_amt = abs(float(p_chk.get("contracts", 0) or 0))
                                break
                    except Exception as chk_e:
                        log.warning(f"[{symbol}] -2022 后复核持仓失败: {chk_e}")
                        real_amt = -1.0

                    if real_amt < 0:
                        log.warning(f"[{symbol}] -2022 且复核失败，保留仓位与止损")
                        return False
                    if real_amt == 0:
                        log.warning(
                            f"[{symbol}] -2022 ReduceOnly被拒，交易所真实仓位={real_amt:.6f} "
                            f"(本地 amount={amount:.6f}) → 视为已平"
                        )
                        break
                    # 用交易所实际的剩余仓位再试一次。
                    log.warning(
                        f"[{symbol}] -2022 但真实仓位仍有 {real_amt:.6f}(本地 {amount:.6f})"
                        f"→ 用真实数量重试"
                    )
                    try:
                        real_amt_p = float(exchange.amount_to_precision(symbol, real_amt))
                        if real_amt_p <= 0:
                            return False
                        close_order = await submit_order(
                            exchange,
                            symbol, "market", "sell", real_amt_p,
                            params={**_reduce_only_params(cfg), **_hedge_long_params(cfg)},
                            strategy="r45", role="position_close",
                            candidate_id=getattr(pos, "candidate_id", ""),
                        )
                        amount = real_amt_p
                        break
                    except OrderStateUnknown:
                        log.warning(f"[{symbol}] 残仓平仓结果未确认，等待 OMS 对账并保留保护")
                        return False
                    except Exception as e2:
                        e2_msg = str(e2)
                        if "-2022" in e2_msg or "ReduceOnly" in e2_msg:
                            log.warning(f"[{symbol}] 真实数量重试仍 -2022，继续查交易所仓位")
                            break
                        log.error(f"[{symbol}] 真实数量重试失败: {e2}")
                        # 继续下一轮 retry 循环
                        if _retry < _MAX_CLOSE_RETRIES - 1:
                            await asyncio.sleep(min(2 ** _retry, 10))
                            continue
                log.error(f"[{symbol}] 平仓下单失败(第{_retry+1}/{_MAX_CLOSE_RETRIES}次): {e}")
                if _retry == _MAX_CLOSE_RETRIES - 1:
                    # 全部重试失败：确保仍有交易所止损保护；不要先撤现有条件单。
                    safety_notice = ""
                    try:
                        pos_now = state.positions.get(symbol)
                        if pos_now:
                            eff_hs = cfg.effective_hard_stop(
                                pos_now.trailing_atr_pct or cfg.trailing_min_pct
                            )
                            safety_sl = pos_now.last_native_sl or (entry_price * (1 - eff_hs))
                            real_amt = await _get_exchange_amount(exchange, symbol)
                            safety_amt = real_amt if real_amt > 0 else amount
                            existing_id, existing_price = await _find_user_stop_order(
                                exchange, symbol, safety_amt, cfg
                            )
                            if existing_id and existing_price > 0:
                                log.warning(
                                    f"[{symbol}] 平仓重试失败，保留现有兜底止损 "
                                    f"ID:{existing_id} @ {existing_price:.6f}"
                                )
                                safety_notice = f"\n✅ 已保留现有兜底止损 @ {existing_price:.6f}"
                                async with state.lock:
                                    if symbol in state.positions:
                                        state.positions[symbol].last_native_sl = existing_price
                                        state.positions[symbol].native_sl_order_id = existing_id
                                        state.save_positions()
                            else:
                                recover_id = await _place_native_stop_loss(
                                    exchange, symbol, safety_amt, safety_sl, cfg
                                )
                                if recover_id:
                                    log.warning(
                                        f"[{symbol}] 平仓重试失败，已补挂兜底止损 @ {safety_sl:.6f}"
                                    )
                                    async with state.lock:
                                        if symbol in state.positions:
                                            state.positions[symbol].last_native_sl = _exchange_price(
                                                exchange, symbol, safety_sl
                                            )
                                            state.positions[symbol].native_sl_order_id = recover_id
                                            state.save_positions()
                                    state.evt(
                                        "🛡️",
                                        f"{symbol.replace('/USDT:USDT','')} 平仓失败 → 已补挂兜底止损 @ {safety_sl:.6f}",
                                    )
                                    safety_notice = f"\n✅ 已补挂兜底止损 @ {safety_sl:.6f}"
                                else:
                                    safety_notice = "\n❗ 兜底止损补挂也失败，请立即人工处理！"
                    except Exception as ex:
                        log.error(f"[{symbol}] 兜底止损补挂异常: {ex}")
                        safety_notice = f"\n❗ 兜底止损补挂异常: {ex}"
                    state.evt("🚨", f"{symbol.replace('/USDT:USDT', '')} 平仓{_MAX_CLOSE_RETRIES}次全部失败!")
                    _notify(state, notify_fn,
                        f"🚨🚨 平仓失败 | {symbol}\n已重试{_MAX_CLOSE_RETRIES}次\n请立即人工处理！"
                        f"{safety_notice}")
                    return False
                await asyncio.sleep(min(2 ** _retry, 10))

        flat_ok = await _reconcile_closed(
            exchange, state, symbol, notify_fn, original_amount=amount
        )
        if flat_ok:
            try:
                await _cancel_symbol_stop_orders(exchange, symbol, cfg)
            except Exception as e:
                log.warning(f"[{symbol}] 平仓确认后清理条件单异常: {e}")
            fee_rate = getattr(cfg, "taker_fee_rate", 0.0005) or 0.0005
            resolved = _resolve_close_fill(
                exchange, state, symbol, pos, close_order,
            )
            ledger = close_fill_ledger(
                amount=amount,
                entry_price=entry_price,
                mark_price=current_price,
                fill_price=resolved.get("fill_price"),
                close_fee_usdt=resolved.get("close_fee_usdt"),
                entry_fee_usdt=resolved.get("entry_fee_usdt"),
                entry_amount=resolved.get("entry_amount"),
                fee_rate=fee_rate,
                fill_source=str(resolved.get("fill_source") or ""),
            )
            current_price = float(ledger["exit_price"] or current_price)
            pnl_pct = float(ledger["pnl_pct"])
            pnl_usdt = float(ledger["pnl_usdt"])
            fees_usdt = float(ledger["fees_usdt"])
            trade_record["exit_price"] = current_price
            trade_record["pnl_pct"] = round(pnl_pct, 6)
            trade_record["pnl_usdt"] = round(pnl_usdt, 4)
            trade_record["fees_usdt"] = round(fees_usdt, 6)
            trade_record["exit_fill_source"] = ledger["exit_fill_source"]
            trade_record["accounting_source"] = _live_close_accounting_source(ledger, resolved)
            trade_record["estimated"] = trade_record["accounting_source"] != "exchange_verified"
            if ledger.get("used_exchange_fill"):
                log.info(
                    f"[{symbol}] 平仓账用成交均价 {current_price:.6f} "
                    f"source={ledger['exit_fill_source']} 净={pnl_usdt:+.4f}U"
                )
            else:
                log.warning(
                    f"[{symbol}] 平仓账未取到成交均价，仍用本地价 {current_price:.6f}"
                )
            icon = "🟢" if pnl_usdt > 0 else "🔴"
            _record_trade(trade_record)
            _research_close_result(state, pos, reason, pnl_usdt, current_price)
            _live_micro_exit(
                state, cfg, pos, exit_price=current_price, reason=reason,
                pnl_usdt=pnl_usdt, pnl_pct=pnl_pct, fees_usdt=fees_usdt,
                closed_amount=amount,
                accounting_source=_live_close_accounting_source(ledger, resolved),
            )
            log.trade(  # type: ignore[attr-defined]
                f"[{symbol}] {icon} R45平仓 | 原因:{reason} | "
                f"入场:{entry_price:.6f} → 平仓:{current_price:.6f} | "
                f"盈亏:{pnl_pct*100:+.2f}% ({pnl_usdt:+.2f}U)"
            )
            msg = (
                f"{icon} R45平仓 | {symbol}\n"
                f"原因: {reason}\n"
                f"入场: {entry_price:.6f} → 平仓: {current_price:.6f}\n"
                f"盈亏: {pct_str(pnl_pct)} ({pnl_usdt:+.2f} USDT)"
            )
            _notify(state, notify_fn, msg)

            async with state.lock:
                state.maybe_reset_daily()
                state.positions.pop(symbol, None)
                state.record_exit(symbol, pnl_usdt, reason, cfg, pnl_pct=pnl_pct)
                state.daily_total_count += 1
                state.daily_realized_pnl += pnl_usdt
                if pnl_usdt >= 0:
                    state.daily_win_count += 1
                else:
                    state.daily_loss_count += 1
                    state.daily_loss_usdt += abs(pnl_usdt)
                    state.daily_max_loss = max(state.daily_max_loss, abs(pnl_usdt))
                state.trade_history.append({
                    "pnl_usdt": pnl_usdt, "pnl_pct": pnl_pct,
                    "symbol": symbol, "ts": now_ts(),
                })
                if len(state.trade_history) > 50:
                    state.trade_history = state.trade_history[-50:]
                state.save_positions()
            _refresh_position_protection_gate(state, cfg)
            return True
        else:
            log.error(f"[{symbol}] 平仓后对账未确认无仓")
            state.evt("🚨", f"{symbol.replace('/USDT:USDT', '')} 对账未确认空仓")
            return False


async def _clear_partial_close_intent(
    state: AppState, symbol: str, intent_key: str,
) -> None:
    async with state.lock:
        pos = state.positions.get(symbol)
        if pos and getattr(pos, "partial_close_intent_key", "") == intent_key:
            pos.partial_close_intent_key = ""
            state.save_positions()


async def _finalize_partial_close(
    state: AppState, cfg: Config, symbol: str, *, intent_key: str,
    real_after: float, actual_closed: float, cur_price: float,
    ratio: float, reason: str | None, notify_fn=None,
    fill_confirmed: bool = False,
) -> tuple[bool, str]:
    """只在交易所仓位已确认减少后更新本地持仓和账本。"""
    async with state.lock:
        pos = state.positions.get(symbol)
        if pos is None:
            return False, "本地持仓已不存在"
        saved_key = str(getattr(pos, "partial_close_intent_key", "") or "")
        if saved_key != intent_key:
            if pos.partial_close_done and not saved_key:
                return True, "部分平仓已接管"
            return False, "部分平仓幂等键不匹配，拒绝落账"

        local_before = float(pos.amount or 0.0)
        observed_reduction = max(0.0, local_before - float(real_after))
        closed_for_ledger = (
            min(float(actual_closed), observed_reduction)
            if observed_reduction > 0
            else float(actual_closed) if fill_confirmed else 0.0
        )
        if not partial_fill_ok(actual_closed=closed_for_ledger):
            return False, "交易所仓位未确认减少，未标记已减仓"

        entry_price = float(pos.entry_price or 0.0)
        cost_base = (
            float(pos.total_cost_usdt)
            if float(pos.total_cost_usdt or 0.0) > 0
            else float(cfg.margin_budget_usdt)
        )
        candidate_id = str(getattr(pos, "candidate_id", "") or "")
        discovery_id = str(getattr(pos, "discovery_id", "") or "")
        discovery_source = str(getattr(pos, "discovery_source", "") or "")
        opened_at = float(pos.opened_at or 0.0)

        fee_rate = getattr(cfg, "taker_fee_rate", 0.0005) or 0.0005
        # 本腿要背两侧费用：按比例摊到的开仓费 + 自己的平仓费。原来乘 0.5 只记了
        # 约一侧，差额被推给最后一腿，全仓总费用对得上但每腿 PnL 是歪的。
        fees_usdt = closed_for_ledger * (entry_price + cur_price) * fee_rate
        pnl_pct = (cur_price - entry_price) / entry_price if entry_price else 0.0
        pnl_usdt = closed_for_ledger * (cur_price - entry_price) - fees_usdt

        pos.amount = float(real_after)
        pos.partial_close_done = True
        pos.partial_close_intent_key = ""
        if local_before > 0 and observed_reduction > 0:
            pos.total_cost_usdt = max(
                0.0, cost_base * min(1.0, float(real_after) / local_before)
            )

        state.maybe_reset_daily()
        state.daily_total_count += 1
        state.daily_realized_pnl += pnl_usdt
        if pnl_usdt >= 0:
            state.daily_win_count += 1
        else:
            state.daily_loss_count += 1
            state.daily_loss_usdt += abs(pnl_usdt)
            state.daily_max_loss = max(state.daily_max_loss, abs(pnl_usdt))
        state.save_positions()

    cost_closed = cost_base * (
        closed_for_ledger / max(local_before, 1e-12)
    )
    _record_trade({
        "action": "close",
        "symbol": symbol,
        "entry_price": entry_price,
        "exit_price": cur_price,
        "amount": closed_for_ledger,
        "cost_usdt": cost_closed,
        "pnl_pct": round(pnl_pct, 6),
        "pnl_usdt": round(pnl_usdt, 4),
        "reason": reason or f"手动按钮 半仓×{ratio:.0%}",
        "dry_run": cfg.paper_trading_enabled,
        "hold_seconds": round(now_ts() - opened_at) if opened_at else 0,
        "candidate_id": candidate_id,
        "discovery_id": discovery_id,
        "discovery_source": discovery_source,
        "ts": now_ts(),
        "ts_str": ts_to_str(now_ts()),
    })
    _live_micro_exit(
        state, cfg, pos,
        exit_price=cur_price,
        reason=reason or f"手动按钮 半仓×{ratio:.0%}",
        pnl_usdt=pnl_usdt,
        pnl_pct=pnl_pct,
        fees_usdt=fees_usdt,
        closed_amount=closed_for_ledger,
        remaining_amount=real_after,
        is_final=False,
        accounting_source="mark_price_and_fee_rate_estimate",
        leg_id=intent_key,
    )

    icon = "🟢" if pnl_usdt > 0 else "🔴"
    short = symbol.replace("/USDT:USDT", "")
    tag = reason or "手动半仓"
    log.trade(  # type: ignore[attr-defined]
        f"[{symbol}] {icon} R45半仓 | {tag} | 平 {closed_for_ledger:.4f} @ {cur_price:.6f} | "
        f"剩余:{real_after:.4f} | 盈亏:{pnl_pct*100:+.2f}% ({pnl_usdt:+.2f}U)"
    )
    state.evt("✂️", f"{short} {tag} {ratio:.0%} pnl:{pnl_usdt:+.2f}U")
    _notify(
        state, notify_fn,
        f"{icon} {tag} | {short}\n"
        f"平 {closed_for_ledger:.4f} @ {cur_price:.6f}（剩余 {real_after:.4f}）\n"
        f"本笔盈亏: {pnl_pct*100:+.2f}% ({pnl_usdt:+.2f} USDT)",
    )
    return True, (
        f"已平 {closed_for_ledger:.4f}，剩余 {real_after:.4f}"
        f"（pnl {pnl_usdt:+.2f}U）"
    )


def _confirmed_partial_fill_qty(fill: dict) -> float:
    """只读取交易所/OMS 已保存的明确成交量，不根据目标量猜成交。"""
    order = fill.get("order") or {}
    try:
        filled = float(order.get("filled") or 0.0)
    except (TypeError, ValueError):
        filled = 0.0
    if filled > 0:
        return filled
    if str(fill.get("status") or "") == "FILLED":
        try:
            return max(0.0, float(fill.get("amount") or 0.0))
        except (TypeError, ValueError):
            return 0.0
    return 0.0


async def _adopt_resolved_partial_close(
    exchange, state: AppState, cfg: Config, fill: dict,
    notify_fn=None, current_price: float = 0.0,
) -> bool:
    """OMS 已确认部分平仓成交后，以交易所仓位真值接管本地状态。"""
    symbol = str(fill.get("symbol") or "")
    intent_key = str(fill.get("idempotency_key") or "")
    if not symbol or not intent_key:
        return False

    async with state.lock:
        pos = state.positions.get(symbol)
        if pos is None:
            return True
        saved_key = str(getattr(pos, "partial_close_intent_key", "") or "")
        if pos.partial_close_done and not saved_key:
            return True
        if saved_key != intent_key:
            return False
        local_amt = float(pos.amount or 0.0)
        entry_price = float(pos.entry_price or 0.0)

    real_after = await _get_exchange_amount(exchange, symbol)
    if real_after < 0:
        return False
    observed_reduction = max(0.0, local_amt - real_after)
    requested = float(fill.get("amount") or 0.0)
    confirmed_fill = _confirmed_partial_fill_qty(fill)
    if observed_reduction > 0:
        actual_closed = min(
            observed_reduction,
            confirmed_fill or requested or observed_reduction,
        )
    else:
        # 重启恢复可能已经先把 pos.amount 对齐成 real_after；此时只认 OMS
        # 保存的明确 filled/FILLED 证据，绝不拿 requested 自行推算成交。
        actual_closed = confirmed_fill
    if not partial_fill_ok(actual_closed=actual_closed, requested=requested):
        return False

    order = fill.get("order") or {}
    cur_price = float(
        current_price
        or order.get("average")
        or order.get("price")
        or 0.0
    )
    if cur_price <= 0:
        try:
            ticker = await exchange.fetch_ticker(symbol)
            cur_price = float(ticker.get("last") or ticker.get("close") or 0.0)
        except Exception:
            cur_price = entry_price
    ok, _ = await _finalize_partial_close(
        state, cfg, symbol,
        intent_key=intent_key,
        real_after=real_after,
        actual_closed=actual_closed,
        cur_price=cur_price or entry_price,
        ratio=(
            actual_closed / (real_after + actual_closed)
            if (real_after + actual_closed) > 0 else 0.0
        ),
        reason="OMS恢复部分平仓",
        notify_fn=notify_fn,
        fill_confirmed=confirmed_fill > 0,
    )
    return ok


async def _resume_partial_close_if_needed(
    exchange, state: AppState, cfg: Config, symbol: str,
    notify_fn=None, current_price: float = 0.0,
) -> bool:
    """风控循环恢复已提交的部分平仓；绝不在这里创建新订单。"""
    async with state.lock:
        pos = state.positions.get(symbol)
        intent_key = str(
            getattr(pos, "partial_close_intent_key", "") or ""
        ) if pos else ""
    if not intent_key:
        return False
    fill = get_order_intent_snapshot(exchange, intent_key)
    if not fill:
        return False
    status = str(fill.get("status") or "")
    if (
        status in {"CANCELED", "REJECTED", "EXPIRED", "IGNORED"}
        and _confirmed_partial_fill_qty(fill) <= 0
    ):
        await _clear_partial_close_intent(state, symbol, intent_key)
        return False
    if (
        status not in {"ACKED", "PARTIALLY_FILLED", "FILLED"}
        and _confirmed_partial_fill_qty(fill) <= 0
    ):
        return False
    return await _adopt_resolved_partial_close(
        exchange, state, cfg, fill, notify_fn, current_price,
    )


async def close_position_manual(
    exchange, state: AppState, cfg: Config,
    symbol: str, ratio: float, notify_fn=None,
    reason: str | None = None,
) -> tuple[bool, str]:
    """Telegram 按钮手动平仓入口；自动半仓也走这里。

    参数 ratio:
      - 1.0 → 全平（直接走 _close_position）
      - 0.5（或其它 < 1）→ 半仓：reduce-only 平 amount × ratio，更新本地 amount，
        不撤旧 SL（reduce-only sell qty 超量 Binance 会自动按剩余仓位平），后续
        trailing 触发时自然按新 amount 重挂止损。
    reason: 默认手动按钮；自动半仓传「自动半仓」。

    返回 (ok: bool, message: str)。
    """
    if symbol not in state.positions:
        return False, "本地无此持仓"

    ratio = max(0.01, min(1.0, float(ratio)))

    # 全平：复用现有 _close_position，逻辑完备
    if ratio >= 0.999:
        # 当前价快照（用 ticker 取，不依赖 risk_monitor 的 current_price）
        try:
            ticker = await exchange.fetch_ticker(symbol)
            cur_price = float(ticker.get("last") or ticker.get("close") or 0)
        except Exception as e:
            return False, f"取行情失败: {e}"
        if cur_price <= 0:
            return False, "行情价无效"
        close_reason = reason or "手动按钮 全仓"
        ok = await _close_position(
            exchange, state, cfg, symbol, cur_price,
            close_reason, notify_fn=notify_fn,
        )
        return ok, ("已全平" if ok else "平仓失败，请查日志")

    # ── 半仓 / 部分平仓 ──
    async with state.lock:
        pos = state.positions.get(symbol)
        if not pos:
            return False, "本地无此持仓"
        local_amt = float(pos.amount or 0.0)
        entry_price = float(pos.entry_price or 0.0)
        intent_key = str(getattr(pos, "partial_close_intent_key", "") or "")
        if not intent_key:
            intent_key = f"r45:partial:{uuid.uuid4().hex}"
            pos.partial_close_intent_key = intent_key
            if state.save_positions() is False:
                pos.partial_close_intent_key = ""
                return False, "部分平仓幂等键持久化失败，未下单"

    if not cfg.paper_trading_enabled and not oms_is_bound(exchange):
        await _clear_partial_close_intent(state, symbol, intent_key)
        return False, "实盘 OMS 未绑定，拒绝部分平仓"

    previous = get_order_intent_snapshot(exchange, intent_key)
    if previous:
        previous_status = str(previous.get("status") or "")
        if previous_status in {"ACKED", "PARTIALLY_FILLED", "FILLED"}:
            adopted = await _adopt_resolved_partial_close(
                exchange, state, cfg, previous, notify_fn,
            )
            return (
                (True, "已按交易所仓位接管此前部分平仓")
                if adopted else
                (False, f"此前部分平仓 {previous_status}，等待交易所仓位确认")
            )
        if previous_status in {"SUBMITTING", "UNKNOWN"}:
            return False, f"此前部分平仓 {previous_status}，等待 OMS 对账"
        if previous_status in {"CANCELED", "REJECTED", "EXPIRED", "IGNORED"}:
            if _confirmed_partial_fill_qty(previous) > 0:
                adopted = await _adopt_resolved_partial_close(
                    exchange, state, cfg, previous, notify_fn,
                )
                return (
                    (True, "已接管此前订单的明确部分成交")
                    if adopted else
                    (False, "此前订单有部分成交，等待交易所仓位确认")
                )
            await _clear_partial_close_intent(state, symbol, intent_key)
            return False, f"此前部分平仓已明确 {previous_status}，下轮可安全重试"

    # 用交易所真实 qty 作为基数，防止本地与交易所失配（参考 _close_position 同款保护）
    real_amt = await _get_exchange_amount(exchange, symbol)
    if real_amt <= 0:
        if previous is None:
            await _clear_partial_close_intent(state, symbol, intent_key)
        return False, f"交易所已无仓 (real={real_amt})"

    # 下单前先把本地数量收敛到本次已确认的交易所真值。这样无论本地偏大
    # 还是偏小，后续“实际减少量”都只比较同一把交易所基线。
    async with state.lock:
        current_pos = state.positions.get(symbol)
        if current_pos is None:
            return False, "本地持仓已不存在"
        if getattr(current_pos, "partial_close_intent_key", "") != intent_key:
            return False, "部分平仓幂等键已变化，未下单"
        if abs(float(current_pos.amount or 0.0) - real_amt) > 1e-12:
            log.warning(
                f"[{symbol}] 部分平仓前数量校准 "
                f"local={float(current_pos.amount or 0.0):.6f} → real={real_amt:.6f}"
            )
            current_pos.amount = real_amt
            state.save_positions()
        local_amt = real_amt

    try:
        close_qty = float(exchange.amount_to_precision(symbol, real_amt * ratio))
    except Exception:
        close_qty = real_amt * ratio
    if close_qty <= 0:
        if previous is None:
            await _clear_partial_close_intent(state, symbol, intent_key)
        return False, "目标平仓数量精度处理后为 0"

    # 当前价
    try:
        ticker = await exchange.fetch_ticker(symbol)
        cur_price = float(ticker.get("last") or ticker.get("close") or 0)
    except Exception:
        cur_price = entry_price
    if cur_price <= 0:
        cur_price = entry_price

    # reduce-only 市价平掉 close_qty
    try:
        await submit_order(
            exchange,
            symbol, "market", "sell", close_qty,
            params={**_reduce_only_params(cfg), **_hedge_long_params(cfg)},
            strategy="r45", role="partial_close",
            candidate_id=getattr(pos, "candidate_id", ""),
            idempotency_key=intent_key,
        )
    except OrderStateUnknown as e:
        log.warning(f"[{symbol}] 部分平仓状态未知，保留幂等键等待 OMS 对账: {e}")
        return False, "订单状态未知，已锁定幂等键等待 OMS 对账"
    except Exception as e:
        err = str(e)
        failed = get_order_intent_snapshot(exchange, intent_key)
        failed_status = str((failed or {}).get("status") or "")
        if failed_status in {"CANCELED", "REJECTED", "EXPIRED", "IGNORED"}:
            await _clear_partial_close_intent(state, symbol, intent_key)
        if "-2022" in err or "ReduceOnly" in err:
            log.warning(f"[{symbol}] 半仓 -2022/ReduceOnly: {e}")
            return False, f"-2022 ReduceOnly（交易所 qty 已变）: {e}"
        log.error(f"[{symbol}] 半仓下单失败: {e}", exc_info=True)
        return False, f"下单失败: {e}"

    # 给交易所一点时间结算，再复核真实仓位
    await asyncio.sleep(0.4)
    real_after = await _get_exchange_amount(exchange, symbol)
    if real_after < 0:
        log.critical(
            f"[{symbol}] 部分平仓已提交但查仓失败，保留幂等键等待 OMS/验仓恢复"
        )
        return False, "下单后查仓失败，未落账；已保留幂等键等待恢复"
    actual_closed = max(0.0, real_amt - real_after)
    if not partial_fill_ok(actual_closed=actual_closed, requested=close_qty):
        log.warning(
            f"[{symbol}] 半仓下单后仓位未减少 "
            f"base={real_amt:.6f} after={real_after:.6f} req={close_qty:.6f}"
        )
        return False, "下单后仓位未减少，未标记已减仓"
    return await _finalize_partial_close(
        state, cfg, symbol,
        intent_key=intent_key,
        real_after=real_after,
        actual_closed=actual_closed,
        cur_price=cur_price,
        ratio=ratio,
        reason=reason,
        notify_fn=notify_fn,
    )


async def close_all_positions(exchange, state: AppState, cfg: Config,
                               notify_fn=None) -> None:
    # 先暂停系统，阻止新信号开仓，再逐个平仓
    async with state.lock:
        state.manual_entry_paused = True

    symbols = list(state.positions.keys())
    if not symbols:
        log.info("无持仓，无需平仓")
        _notify(
            state, notify_fn,
            "🛑 当前无持仓，仅冻结新单\n"
            "R45: state.manual_entry_paused=true（发送 /resume 恢复）"
        )
        return

    log.warning(f"/stop_all 触发，平仓 R45={len(symbols)} 个: {symbols}")

    # M2 修复：聚合 ok/fail 结果，最终通知按真实情况发，避免"失败也广播全平成功"
    r45_ok: list[str] = []
    r45_fail: list[str] = []
    for symbol in symbols:
        pos = state.positions.get(symbol)
        if not pos:
            continue
        try:
            ticker = await exchange.fetch_ticker(symbol)
            price  = ticker.get("last", pos.entry_price)
        except Exception:
            price = pos.entry_price
        # 关键：不要在 _close_position 之前撤所有挂单，那样会先撤掉原生止损 →
        # "裸奔几百毫秒到几秒"。_close_position 内部走市价 reduce-only 平仓，
        # 平仓后 _reconcile_closed 确认 flat 才会清条件单（ID 上限不会撑爆）。
        # 这里只额外清理"非条件类的限价 / 跟单单"等，不影响保护性条件单。
        try:
            open_orders = await exchange.fetch_open_orders(symbol)
            for o in open_orders or []:
                otype = (o.get("type") or "").lower()
                info_type = str(o.get("info", {}).get("type") or "").lower()
                if "stop" in otype or "stop" in info_type or "take_profit" in otype or "take_profit" in info_type:
                    continue  # 保护性条件单留给 _close_position 善后
                oid = o.get("id")
                if oid:
                    try:
                        await cancel_order(exchange, oid, symbol)
                    except Exception:
                        pass
        except Exception:
            pass
        try:
            ok = await _close_position(
                exchange, state, cfg, symbol, price, "手动全平 /stop_all", notify_fn
            )
        except Exception as e:
            log.error(f"[R45] /stop_all 平 {symbol} 异常: {e}", exc_info=True)
            ok = False
        (r45_ok if ok else r45_fail).append(symbol.replace("/USDT:USDT", ""))

    # ── 真实结果通知（M2 修复）──
    r45_total = len(symbols)
    all_ok = not r45_fail
    head = "🛑 全平已完成" if all_ok else "⚠️ 全平部分失败 — 需人工介入"
    lines = [head]
    if r45_total:
        lines.append(f"R45: 成功 {len(r45_ok)}/{r45_total}" +
                     (f"（失败: {', '.join(r45_fail)}）" if r45_fail else ""))
    lines.append("R45: 发送 /resume 恢复")
    log.warning(" | ".join(lines))
    _notify(state, notify_fn, "\n".join(lines))


# ─────────────────────────────────────────────────────────────────────────────
# Phase 1.6：孤儿仓位周期扫描
# 场景：_risk_monitor 强制清理本地 position 后，交易所可能残留小仓位；用户手动
# 开仓也可能绕过 bot。每 N 分钟对账 fetch_positions vs state.positions，
# 发现差异立即挂兜底止损 + TG 告警。
# ─────────────────────────────────────────────────────────────────────────────

async def orphan_scanner_loop(exchange, state: AppState, cfg: Config,
                               notify_fn=None) -> None:
    """周期扫描交易所实际 long 仓位 vs 本地 state.positions，
    接管任何本地未记录的孤儿仓位（补挂 ATR 兜底止损 + TG 告警）。
    """
    if cfg.paper_trading_enabled:
        log.info("孤儿扫描：模拟交易模式已禁用")
        return

    interval_sec = int(getattr(cfg, "orphan_scan_interval_sec", 300) or 300)
    log.info(f"孤儿仓位扫描启动，间隔 {interval_sec}s")

    # 首次启动延迟 60s，避免与 recover_positions 的首次运行抢 API
    await asyncio.sleep(60)

    while True:
        try:
            try:
                positions = await exchange.fetch_positions()
            except Exception as e:
                log.warning(f"孤儿扫描 fetch_positions 失败: {e}")
                await asyncio.sleep(interval_sec)
                continue

            # 与主下单流程互斥：pending_open_symbols 里的币正在 _open_position
            # 走 maker / 等成交，本地 state.positions 还没写入 → 不是真孤儿
            async with state.lock:
                local_symbols = set(state.positions.keys())
                pending = set(state.pending_open_symbols)
            orphans: list[tuple[str, float, float, float]] = []

            for p in positions:
                amt = abs(float(p.get("contracts", 0) or 0))
                if amt <= 0:
                    continue
                side = (p.get("side") or "").lower()
                if side != "long":
                    continue
                symbol = p.get("symbol", "")
                if not symbol or not symbol.endswith("USDT:USDT"):
                    continue
                # 手动持仓白名单：bot 完全不接管（不告警 / 不挂止损 / 不弹窗）
                if symbol in cfg.manual_hold_set:
                    continue
                entry_price = float(p.get("entryPrice", 0) or 0)
                mark_price = float(p.get("markPrice", 0) or entry_price)
                if entry_price <= 0:
                    continue

                if symbol in pending:
                    log.info(
                        f"[{symbol}] 孤儿扫描跳过：主流程正在开仓中 "
                        f"(qty:{amt:.6f} entry:{entry_price:.6f})"
                    )
                    continue

                if symbol in local_symbols:
                    # 本地有记录：检查 qty 失配（外部加仓 / maker 部分成交未撤剩余 bug）
                    local_amt = state.positions[symbol].amount
                    if amt > local_amt * 1.05:
                        log.warning(
                            f"[{symbol}] 孤儿扫描：交易所 {amt:.6f} > 本地 "
                            f"{local_amt:.6f}，疑似用户加仓（由 _risk_monitor 下次"
                            f"挂止损时自动对账覆盖）"
                        )
                        # ★ 兜底同步：将本地 amount/entry 修正为交易所真实值，避免
                        # 平仓时按错误的本地 amount 计算 PnL（实损益 ≠ 账本损益），
                        # 同时让 5min 一次的孤儿扫描不再持续刷 warning。
                        # 不撤交易所端的多余持仓 —— 那部分既然交易所有就让它走正常
                        # 风控（止损单已在 _risk_monitor 用真实 qty 重挂以覆盖全量）。
                        synced_amt = amt
                        synced_entry = entry_price if entry_price > 0 else None
                        old_amt = local_amt
                        old_entry = None
                        async with state.lock:
                            p_sync = state.positions.get(symbol)
                            if p_sync is not None:
                                old_entry = p_sync.entry_price
                                p_sync.amount = synced_amt
                                if synced_entry and synced_entry > 0:
                                    p_sync.entry_price = synced_entry
                                state.save_positions()
                        log.warning(
                            f"[{symbol}] 本地 amount 已兜底同步：{old_amt:.6f} → {synced_amt:.6f}"
                            + (f"，entry: {old_entry:.6f} → {synced_entry:.6f}"
                               if synced_entry and old_entry and abs(synced_entry - old_entry) > 1e-9
                               else "")
                        )
                        state.evt(
                            "⚠️",
                            f"{symbol.replace('/USDT:USDT', '')} 仓位失配已同步 "
                            f"({old_amt:.2f}→{synced_amt:.2f})",
                        )
                    continue

                # 本地无记录 → 孤儿仓位
                orphans.append((symbol, amt, entry_price, mark_price))

            for symbol, amt, entry_price, mark_price in orphans:
                name = symbol.replace("/USDT:USDT", "")
                log.critical(
                    f"[{symbol}] 🚨 发现孤儿仓位 | qty:{amt:.6f} | "
                    f"entry:{entry_price:.6f} | mark:{mark_price:.6f}"
                )
                state.evt(
                    "🚨",
                    f"{name} 发现孤儿仓位 qty:{amt:.4f} entry:{entry_price:.6f}",
                )

                if _recover_fourth_policy(state, symbol, {}, entry_price, amt):
                    # Proven OMS origin: recover the position's original entry policy,
                    # even after switching the entry producer back to legacy.
                    if not await _emergency_adopt(exchange, state, cfg, symbol, None, notify_fn):
                        _mark_position_protection_failed(state, symbol)
                    continue

                # 检查是否已有止损单（用户可能自己挂了，或上次强清前的残留）
                try:
                    existing_sl_id, existing_sl_price = await _find_user_stop_order(
                        exchange, symbol, amt, cfg
                    )
                except Exception as e:
                    log.warning(f"[{symbol}] 孤儿扫描查条件单失败: {e}")
                    existing_sl_id, existing_sl_price = "", 0.0

                if existing_sl_id and existing_sl_price > 0:
                    log.warning(
                        f"[{symbol}] 孤儿仓位已有止损单 "
                        f"ID:{existing_sl_id} @ {existing_sl_price:.6f}，暂不接管"
                    )
                    _notify(state, notify_fn,
                            f"🚨 发现孤儿仓位 {symbol}\n"
                            f"qty: {amt:.4f} | entry: {entry_price:.6f}\n"
                            f"⚠️ 已存在止损单 @ {existing_sl_price:.6f}，未强制接管\n"
                            f"请在币安核对后 /resume 或手动处理")
                    continue

                # 无止损 → 立刻挂 ATR 兜底止损（不接管为本地 position，由用户决定）
                try:
                    atr_pct = await _calc_atr_pct(exchange, symbol, cfg)
                    eff_hs = cfg.effective_hard_stop(atr_pct)
                    safety_sl = entry_price * (1 - eff_hs)
                    sl_id = await _place_native_stop_loss(
                        exchange, symbol, amt, safety_sl, cfg
                    )
                    if sl_id:
                        log.critical(
                            f"[{symbol}] 孤儿仓位已挂兜底止损 | "
                            f"ID:{sl_id} | 止损价:{safety_sl:.6f} ({eff_hs*100:.1f}%)"
                        )
                        _notify(state, notify_fn,
                                f"🛡️ 孤儿仓位已托管兜底止损 | {symbol}\n"
                                f"qty: {amt:.4f}\n"
                                f"entry: {entry_price:.6f} → SL: {safety_sl:.6f} "
                                f"({eff_hs*100:.1f}%)\n"
                                f"⚠️ 未自动接管 Position，请手动在 UI 确认/清理\n"
                                f"（系统仅兜底止损，不参与 trailing）")
                    else:
                        log.critical(f"[{symbol}] 孤儿仓位挂兜底止损失败！")
                        _notify(state, notify_fn,
                                f"🚨🚨 孤儿仓位 {symbol} 挂兜底止损失败！\n"
                                f"qty: {amt:.4f} | 请立即人工处理")
                except Exception as e:
                    log.error(f"[{symbol}] 孤儿仓位处理异常: {e}")
        except asyncio.CancelledError:
            log.info("孤儿扫描任务取消")
            break
        except Exception as e:
            log.exception(f"孤儿扫描主循环异常: {e}")

        await asyncio.sleep(interval_sec)


# ═══════════════════════════════════════════════════════════════════════
# 手动持仓（MANUAL_HOLD_SYMBOLS）专用操作入口
# bot 平时不托管这些仓；以下函数仅在用户从网页/Telegram 主动点按钮时调用，
# 直接对交易所下单，不读写 state.positions（避免与托管逻辑串味）。
# 当前仅支持多头（LONG）手动仓：市价加减仓、限价买、逐仓加保证金、挂/撤止损。
# ═══════════════════════════════════════════════════════════════════════

async def manual_add_position(
    exchange, cfg: Config, symbol: str, usdt_notional: float,
    idempotency_key: str = "",
) -> tuple[bool, str]:
    """手动多头加仓：按名义价值 usdt_notional(USDT) 市价买入。
    返回 (ok, message)。不写 state.positions。"""
    try:
        ticker = await exchange.fetch_ticker(symbol)
        price = float(ticker.get("last") or ticker.get("close") or 0)
    except Exception as e:
        return False, f"取行情失败: {e}"
    if price <= 0:
        return False, "行情价无效"
    try:
        amount = float(exchange.amount_to_precision(symbol, usdt_notional / price))
    except Exception:
        amount = usdt_notional / price
    if amount <= 0:
        return False, "加仓数量精度处理后为 0（名义价值过小）"
    try:
        await submit_order(
            exchange,
            symbol, "market", "buy", amount,
            params={**_hedge_long_params(cfg)},
            strategy="manual", role="manual_add",
            idempotency_key=idempotency_key,
        )
    except Exception as e:
        log.error(f"[{symbol}] 手动加仓失败: {e}", exc_info=True)
        return False, f"加仓下单失败: {e}"
    log.warning(f"[{symbol}] 手动加仓 {usdt_notional:.0f}U ≈ {amount} @ {price:.2f}")
    return True, f"已加仓 ≈{amount} ({usdt_notional:.0f}U @ {price:.2f})"


async def manual_close_notional(
    exchange, cfg: Config, symbol: str, usdt_notional: float,
    idempotency_key: str = "",
) -> tuple[bool, str]:
    """手动多头按名义价值平仓：reduce-only 市价平掉约 usdt_notional(USDT) 的仓位。
    若剩余仓位不足该名义价值，则全平并撤掉该币止损单。返回 (ok, message)。"""
    real_amt = await _get_exchange_amount(exchange, symbol)
    if real_amt <= 0:
        return False, f"交易所已无此仓 (real={real_amt})"
    try:
        ticker = await exchange.fetch_ticker(symbol)
        price = float(ticker.get("last") or ticker.get("close") or 0)
    except Exception as e:
        return False, f"取行情失败: {e}"
    if price <= 0:
        return False, "行情价无效"
    want_qty = usdt_notional / price
    is_full = want_qty >= real_amt
    close_qty = real_amt if is_full else want_qty
    try:
        close_qty = float(exchange.amount_to_precision(symbol, close_qty))
    except Exception:
        pass
    if close_qty <= 0:
        return False, "平仓数量精度处理后为 0（名义价值过小）"
    try:
        await submit_order(
            exchange,
            symbol, "market", "sell", close_qty,
            params={**_reduce_only_params(cfg), **_hedge_long_params(cfg)},
            strategy="manual", role="manual_close",
            idempotency_key=idempotency_key,
        )
    except Exception as e:
        err = str(e)
        if "-2022" in err or "ReduceOnly" in err:
            return False, f"-2022 ReduceOnly（仓位已变，请刷新 /positions）: {e}"
        log.error(f"[{symbol}] 手动按名义平仓失败: {e}", exc_info=True)
        return False, f"平仓下单失败: {e}"
    if is_full:
        flat_confirmed, _remaining = await _cleanup_stop_orders_if_flat(
            exchange, symbol, cfg
        )
    log.warning(
        f"[{symbol}] 手动平仓 {usdt_notional:.0f}U ≈ {close_qty} @ {price:.2f}"
        f"{' (剩余不足→全平)' if is_full else ''}"
    )
    if is_full and flat_confirmed:
        tail = "（剩余不足，已确认全平并撤止损）"
    elif is_full:
        tail = "（全平单已提交，尚未确认归零，止损已保留）"
    else:
        tail = f"（≈{usdt_notional:.0f}U @ {price:.2f}）"
    return True, f"已平 {close_qty}{tail}"


async def manual_close_position(
    exchange, cfg: Config, symbol: str,
) -> tuple[bool, str]:
    """手动多头全平：按交易所真实数量 reduce-only 市价卖出，并撤掉止损单。"""
    real_amt = await _get_exchange_amount(exchange, symbol)
    if real_amt <= 0:
        return False, f"交易所已无此仓 (real={real_amt})"
    try:
        close_qty = float(exchange.amount_to_precision(symbol, real_amt))
    except Exception:
        close_qty = real_amt
    if close_qty <= 0:
        return False, "平仓数量精度处理后为 0"
    try:
        await submit_order(
            exchange,
            symbol, "market", "sell", close_qty,
            params={**_reduce_only_params(cfg), **_hedge_long_params(cfg)},
            strategy="manual", role="manual_close",
        )
    except Exception as e:
        err = str(e)
        if "-2022" in err or "ReduceOnly" in err:
            return False, f"-2022 ReduceOnly（仓位已变，请刷新 /positions）: {e}"
        log.error(f"[{symbol}] 手动全平失败: {e}", exc_info=True)
        return False, f"全平下单失败: {e}"
    flat_confirmed, remaining = await _cleanup_stop_orders_if_flat(
        exchange, symbol, cfg
    )
    if not flat_confirmed:
        return True, (
            f"全平单已提交 {close_qty}，但尚未确认仓位归零 "
            f"(real={remaining})，止损已保留"
        )
    log.warning(f"[{symbol}] 手动全平 {close_qty}")
    return True, f"已全平 {close_qty}，止损单已撤"


async def manual_set_stop(
    exchange, cfg: Config, symbol: str, stop_price: float,
) -> tuple[bool, str]:
    """给手动多头仓挂/换交易所原生止损单（reduce-only stop_market）。
    会先撤掉该 symbol 旧条件单，避免叠加。返回 (ok, message)。"""
    real_amt = await _get_exchange_amount(exchange, symbol)
    if real_amt <= 0:
        return False, f"交易所已无此仓 (real={real_amt})"
    oid = await _replace_native_stop_loss(
        exchange, symbol, real_amt, stop_price, cfg
    )
    if oid:
        log.warning(f"[{symbol}] 手动止损已挂 @ {stop_price:.6f} ID={oid}")
        return True, f"止损已挂 @ {stop_price:.2f}"
    return False, "止损单挂失败（价已穿透或被拒，请查日志）"


async def manual_cancel_stop(
    exchange, cfg: Config, symbol: str,
) -> tuple[bool, str]:
    """撤销手动仓在交易所的全部条件单（止损单）。返回 (ok, message)。"""
    try:
        n = await _cancel_symbol_stop_orders(exchange, symbol, cfg)
        return True, f"已撤销 {n} 个条件单"
    except Exception as e:
        return False, f"撤单失败: {e}"


async def manual_add_isolated_margin(
    exchange, cfg: Config, symbol: str, margin_usdt: float,
) -> tuple[bool, str]:
    """向逐仓多头仓划入保证金（不是加仓）。全仓拒绝。返回 (ok, message)。"""
    try:
        amount = round(float(margin_usdt), 2)
    except (TypeError, ValueError):
        return False, "保证金额无效"
    if amount < 1:
        return False, "保证金至少 1U"
    pos, err = await _get_long_position_row(exchange, symbol)
    if pos is None:
        return False, err
    from core.manual_hold_view import position_margin_meta
    mode, wallet = position_margin_meta(pos)
    if mode == "cross":
        return False, "这是全仓，只有逐仓才能加保证金"
    if mode != "isolated":
        return False, "无法确认保证金模式（只有逐仓才能加）"
    params = dict(_hedge_long_params(cfg))
    try:
        await exchange.add_margin(symbol, amount, params)
    except Exception as e:
        log.error(f"[{symbol}] 加保证金失败: {e}", exc_info=True)
        return False, f"加保证金失败: {e}"
    extra = f"，加前逐仓钱包约 {wallet:.2f}U" if wallet else ""
    log.warning(f"[{symbol}] 手动加保证金 {amount:.2f}U{extra}")
    return True, f"已加保证金 {amount:.2f}U{extra}"


async def manual_limit_buy(
    exchange, cfg: Config, symbol: str, usdt_notional: float, limit_price: float,
    idempotency_key: str = "",
) -> tuple[bool, str]:
    """手动多头限价买入：按名义价值挂 GTC 限价单。不是市价加仓。"""
    try:
        ticker = await exchange.fetch_ticker(symbol)
        mark = float(ticker.get("last") or ticker.get("close") or 0)
    except Exception as e:
        return False, f"取行情失败: {e}"
    try:
        price = float(exchange.price_to_precision(symbol, limit_price))
    except Exception:
        try:
            price = float(limit_price)
        except (TypeError, ValueError):
            return False, "限价无效"
    if price <= 0:
        return False, "限价必须大于 0"
    if mark > 0 and price > mark * 1.20:
        return False, (
            f"限价 {price:g} 高于现价 {mark:g} 超过 20%，"
            "会立刻吃单，请改价或用市价加仓"
        )
    try:
        amount = float(exchange.amount_to_precision(symbol, usdt_notional / price))
    except Exception:
        amount = usdt_notional / price
    if amount <= 0:
        return False, "数量精度处理后为 0（名义价值过小）"
    try:
        await submit_order(
            exchange,
            symbol, "limit", "buy", amount, price,
            params={**_hedge_long_params(cfg), "timeInForce": "GTC"},
            strategy="manual", role="manual_add",
            idempotency_key=idempotency_key,
        )
    except Exception as e:
        log.error(f"[{symbol}] 手动限价买失败: {e}", exc_info=True)
        return False, f"限价买下单失败: {e}"
    log.warning(
        f"[{symbol}] 手动限价买 {usdt_notional:.0f}U ≈ {amount} @ {price:g}"
        f"{'（≥现价，可能立刻成交）' if mark > 0 and price >= mark else ''}"
    )
    tail = "（限价≥现价，可能立刻成交）" if mark > 0 and price >= mark else ""
    return True, f"已挂限价买 ≈{amount} @ {price:g}（{usdt_notional:.0f}U）{tail}"
