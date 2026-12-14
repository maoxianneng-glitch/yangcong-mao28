"""手动持仓只读视图：强平价、挂单摘要、网页快照（不托管、不下单）。

口径对齐独立项目 手动持仓工具 的持仓展示；yangcong 仅用于
MANUAL_HOLD_SYMBOLS 白名单。无持仓但有挂单时也会展示（仅委托）。
网页读 data/manual_hold.json，dashboard 不连交易所。
"""
from __future__ import annotations

import asyncio
import json
import os
import time
from pathlib import Path
from typing import Optional

import logging

from core.manual_hold_registry import whitelist_source

log = logging.getLogger("manual-hold-view")

_ROOT = Path(__file__).resolve().parent.parent
_SNAP_PATH = _ROOT / "data" / "manual_hold.json"
_TRADES_PATH = _ROOT / "data" / "trades.jsonl"
_REFRESH_SEC = 15.0
R45_OPEN_SLOTS = 10


def trades_path() -> Path:
    raw = (os.getenv("MANUAL_HOLD_TRADES_PATH") or "").strip()
    return Path(raw) if raw else _TRADES_PATH


def recent_r45_opened_symbols(
    path: Optional[Path] = None,
    *,
    limit: int = R45_OPEN_SLOTS,
) -> list[str]:
    """trades.jsonl 里 R45 开过的仓，最近的在前，去重，最多 limit 个。

    不含模拟盘。给网页 extra 区 10 个名额点 + 加入手动白名单。
    """
    from core.manual_hold_registry import normalize_manual_symbol

    take = max(0, int(limit))
    if take <= 0:
        return []
    p = path or trades_path()
    try:
        lines = p.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return []
    except OSError as e:
        log.warning("读 trades.jsonl 失败 %s: %s", p, e)
        return []
    out: list[str] = []
    seen: set[str] = set()
    for line in reversed(lines):
        raw = line.strip()
        if not raw:
            continue
        try:
            row = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if not isinstance(row, dict):
            continue
        if str(row.get("action") or "") not in ("open", "stack"):
            continue
        if row.get("dry_run") or row.get("paper_trading"):
            continue
        sid = str(row.get("strategy_id") or "r45").strip().lower()
        if sid != "r45":
            continue
        sym = normalize_manual_symbol(str(row.get("symbol") or ""))
        if not sym or sym in seen:
            continue
        seen.add(sym)
        out.append(sym)
        if len(out) >= take:
            break
    return out


def liquidation_price_value(position: dict) -> Optional[float]:
    """从 ccxt fetch_positions 单行提取强平价；无效则 None。"""
    info = position.get("info") or {}
    raw = (
        position.get("liquidationPrice")
        or info.get("liquidationPrice")
        or info.get("liqPrice")
    )
    if raw in (None, "", "0", 0, 0.0):
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    return val if val > 0 else None


def liquidation_price_text(position: dict) -> str:
    """从 ccxt fetch_positions 单行提取强平价展示文案。"""
    val = liquidation_price_value(position)
    if val is None:
        raw_info = (position.get("info") or {})
        raw = (
            position.get("liquidationPrice")
            or raw_info.get("liquidationPrice")
            or raw_info.get("liqPrice")
        )
        if raw not in (None, "", "0", 0, 0.0):
            return str(raw)
        return "-"
    return f"{val:.8g}"


def _order_stop_price(order: dict) -> Optional[float]:
    info = order.get("info") or {}
    raw = (
        order.get("stopPrice")
        or order.get("triggerPrice")
        or info.get("stopPrice")
        or info.get("triggerPrice")
    )
    if raw in (None, "", 0, "0"):
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    return val if val > 0 else None


def _order_limit_price(order: dict) -> Optional[float]:
    info = order.get("info") or {}
    raw = order.get("price") or info.get("price") or info.get("avgPrice")
    if raw in (None, "", 0, "0"):
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    return val if val > 0 else None


def _order_amount(order: dict) -> Optional[float]:
    """开仓委托优先剩余量，避免改价按原始张数重挂。"""
    info = order.get("info") or {}

    def _num(raw: object) -> Optional[float]:
        if raw in (None, ""):
            return None
        try:
            return float(raw)
        except (TypeError, ValueError):
            return None

    remaining = _num(order.get("remaining"))
    if remaining is None:
        remaining = _num(info.get("remaining"))
    if remaining is not None:
        return remaining if remaining > 1e-12 else None
    orig = (
        _num(order.get("amount"))
        or _num(info.get("origQty"))
        or _num(info.get("quantity"))
        or _num(info.get("qty"))
    )
    filled = _num(order.get("filled"))
    if filled is None:
        filled = _num(info.get("executedQty")) or 0.0
    if orig is not None:
        left = orig - (filled or 0.0)
        if left > 1e-12:
            return left
        return None
    return None


def _algo_to_order(algo: dict, symbol: str) -> dict:
    """把 fapi openAlgoOrders 行收成与 ccxt order 相近的结构。"""
    trigger = algo.get("triggerPrice") or algo.get("price")
    try:
        trigger_f = float(trigger) if trigger not in (None, "") else None
    except (TypeError, ValueError):
        trigger_f = None
    try:
        qty = float(algo.get("quantity") or 0) or None
    except (TypeError, ValueError):
        qty = None
    return {
        "id": str(algo.get("algoId") or algo.get("clientAlgoId") or ""),
        "symbol": symbol,
        "side": (algo.get("side") or "").lower(),
        "type": (algo.get("orderType") or algo.get("algoType") or "algo").lower(),
        "stopPrice": trigger_f,
        "triggerPrice": trigger_f,
        "price": None,
        "amount": qty,
        "info": algo,
    }


def format_open_orders_summary(
    conditional_orders: list[dict],
    open_orders: list[dict],
    *,
    max_items: int = 6,
) -> str:
    """一行摘要：止损条件单 + 普通挂单。"""
    parts: list[str] = []
    for o in conditional_orders:
        sp = _order_stop_price(o)
        if sp is not None:
            parts.append(f"止损@{sp:.8g}")
        else:
            parts.append("条件单")
    for o in open_orders:
        sp = _order_stop_price(o)
        if sp is not None:
            parts.append(f"止损@{sp:.8g}")
            continue
        side = (o.get("side") or "").lower()
        side_cn = {"buy": "买", "sell": "卖"}.get(side, side or "?")
        px = _order_limit_price(o)
        amt = _order_amount(o)
        if px is not None and amt is not None:
            parts.append(f"限价{side_cn}@{px:.8g}×{amt:g}")
        elif px is not None:
            parts.append(f"限价{side_cn}@{px:.8g}")
        else:
            typ = (o.get("type") or "挂单").lower()
            parts.append(typ)
    if not parts:
        return "无"
    if len(parts) > max_items:
        shown = parts[:max_items]
        return " / ".join(shown) + f" …+{len(parts) - max_items}"
    return " / ".join(parts)


def _market_id(exchange, symbol: str) -> str:
    try:
        return str(exchange.market_id(symbol))
    except Exception:
        return symbol.replace("/USDT:USDT", "USDT").replace("/", "")


def _order_type_blob(order: dict) -> str:
    info = order.get("info") or {}
    parts = [
        order.get("type"),
        info.get("type"),
        info.get("orderType"),
        info.get("algoType"),
        info.get("origType"),
    ]
    return " ".join(str(p or "") for p in parts).lower()


def _order_is_take_profit(order: dict) -> bool:
    blob = _order_type_blob(order)
    return "take_profit" in blob or "takeprofit" in blob or "tp" == blob.strip()


def _order_is_protective_stop(order: dict, *, position_side: Optional[str]) -> bool:
    """保护性止损：STOP/STOP_MARKET，且方向对冲持仓；排除止盈。"""
    if _order_is_take_profit(order):
        return False
    blob = _order_type_blob(order)
    has_stop = (
        "stop" in blob
        or _order_stop_price(order) is not None
    )
    if not has_stop:
        return False
    side = str(order.get("side") or "").lower()
    pos = (position_side or "").lower()
    if pos == "long":
        return side == "sell"
    if pos == "short":
        return side == "buy"
    return True


async def fetch_open_algo_orders(exchange) -> tuple[list[dict], Optional[str]]:
    """全量 Algo 一次。失败返回 ([], 错误文案)。"""
    if not hasattr(exchange, "fapiPrivateGetOpenAlgoOrders"):
        return [], None
    try:
        rows = await exchange.fapiPrivateGetOpenAlgoOrders({}) or []
        return list(rows), None
    except Exception as e:
        log.warning("openAlgoOrders 全量失败: %s", e)
        return [], str(e)


def _merge_algo_orders(
    conditional: list[dict],
    algo_rows: list[dict],
    *,
    symbol: str,
    market_id: str,
) -> list[dict]:
    existing = {str(o.get("id")) for o in conditional if o.get("id")}
    out = list(conditional)
    for algo in algo_rows:
        if str(algo.get("symbol") or "") != market_id:
            continue
        mapped = _algo_to_order(algo, symbol)
        aid = str(mapped.get("id") or "")
        if aid and aid in existing:
            continue
        out.append(mapped)
        if aid:
            existing.add(aid)
    return out


async def fetch_symbol_open_orders(
    exchange,
    symbol: str,
    *,
    algo_rows: Optional[list[dict]] = None,
) -> tuple[list[dict], list[dict]]:
    """返回 (条件单含 Algo, 普通挂单)。失败侧为空。可传入已拉好的 algo_rows 避免重复全量。"""
    cond, plain, _err, _incomplete = await fetch_symbol_open_orders_result(
        exchange, symbol, algo_rows=algo_rows,
    )
    return cond, plain


async def fetch_symbol_open_orders_result(
    exchange,
    symbol: str,
    *,
    algo_rows: Optional[list[dict]] = None,
    algo_error: Optional[str] = None,
) -> tuple[list[dict], list[dict], Optional[str], bool]:
    """返回 (条件单, 普通挂单, 条件/挂单错误, Algo是否不全)。"""
    errors: list[str] = []
    incomplete = False
    conditional: list[dict] = []
    plain: list[dict] = []
    try:
        conditional = list(
            await exchange.fetch_open_orders(symbol, params={"conditional": True})
            or []
        )
    except Exception as e:
        log.warning("[%s] conditional open orders 失败: %s", symbol, e)
        errors.append(f"条件单:{e}")
        conditional = []
    try:
        plain = list(await exchange.fetch_open_orders(symbol) or [])
    except Exception as e:
        log.warning("[%s] plain open orders 失败: %s", symbol, e)
        errors.append(f"挂单:{e}")
        plain = []

    if algo_rows is None:
        fetched, fetch_err = await fetch_open_algo_orders(exchange)
        algo_rows = fetched
        algo_error = fetch_err
    if algo_error:
        incomplete = True
    else:
        mid = _market_id(exchange, symbol)
        conditional = _merge_algo_orders(
            conditional, algo_rows or [], symbol=symbol, market_id=mid,
        )

    cond_ids = {str(o.get("id")) for o in conditional if o.get("id")}
    if cond_ids:
        plain = [o for o in plain if str(o.get("id")) not in cond_ids]
    err = "; ".join(errors) if errors else None
    return conditional, plain, err, incomplete


def build_manual_position_lines(
    position: dict,
    *,
    orders_summary: str,
) -> list[str]:
    """有仓时的手动仓展示行。"""
    sym = position.get("symbol") or ""
    nm = sym.replace("/USDT:USDT", "")
    amt = abs(float(position.get("contracts") or 0) or 0)
    pside = (position.get("side") or "").upper() or "?"
    entry = float(position.get("entryPrice") or 0)
    mark = float(position.get("markPrice") or entry or 0)
    upnl = position.get("unrealizedPnl")
    pnl_u = f"{float(upnl):+.2f} U" if upnl is not None else "—"
    if entry > 0 and mark > 0:
        raw_chg = (mark - entry) / entry * 100
        chg = raw_chg if pside == "LONG" else -raw_chg
        pnl_pct = f"{chg:+.2f}%"
    else:
        pnl_pct = "—"
    liq = liquidation_price_text(position)
    return [
        f"\n{nm} ({pside}) 🖐手动",
        f"  入场: {entry:.6f} | 现价: {mark:.6f}",
        f"  名义: {amt * mark:.0f}U (数量 {amt}) | 浮盈: {pnl_pct} ({pnl_u})",
        f"  强平: {liq} | 委托: {orders_summary}",
    ]


def build_manual_orders_only_lines(
    symbol: str,
    *,
    orders_summary: str,
    order_count: int,
) -> list[str]:
    """无持仓、仅有挂单时的展示行。"""
    nm = symbol.replace("/USDT:USDT", "")
    return [
        f"\n{nm} 🖐手动（仅挂单，无持仓）",
        f"  委托 {order_count} 笔: {orders_summary}",
    ]


def _finite(raw, default: Optional[float] = None) -> Optional[float]:
    if raw in (None, ""):
        return default
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return default
    return val


def position_margin_meta(position: dict) -> tuple[Optional[str], Optional[float]]:
    """从 ccxt 持仓行读保证金模式和逐仓钱包。全仓没有可加的 isolated wallet。"""
    if not isinstance(position, dict):
        return None, None
    info = position.get("info") if isinstance(position.get("info"), dict) else {}
    raw_mode = (
        position.get("marginMode")
        or info.get("marginType")
        or info.get("marginMode")
        or ""
    )
    mode = str(raw_mode).lower().strip()
    if "isolated" in mode:
        mode = "isolated"
    elif "cross" in mode:
        mode = "cross"
    else:
        mode = None
    wallet = None
    for raw in (
        info.get("isolatedWallet"),
        position.get("isolatedWallet"),
        info.get("isolatedMargin"),
        position.get("collateral"),
        position.get("initialMargin"),
        info.get("positionInitialMargin"),
    ):
        val = _finite(raw)
        if val is not None and val > 0:
            wallet = val
            break
    return mode, wallet


def _order_reduce_only(order: dict) -> bool:
    info = order.get("info") or {}
    for raw in (order.get("reduceOnly"), info.get("reduceOnly")):
        if raw in (True, "true", "True", "TRUE"):
            return True
    return False


def serialize_open_order(order: dict, *, kind: str) -> dict:
    """挂单结构化，供网页展开；kind=algo|plain。"""
    oid = order.get("id") or (order.get("info") or {}).get("orderId") or ""
    return {
        "id": str(oid) if oid else "",
        "kind": kind,
        "side": str(order.get("side") or "").lower(),
        "type": str(order.get("type") or "").lower(),
        "stop_price": _order_stop_price(order),
        "limit_price": _order_limit_price(order),
        "amount": _order_amount(order),
        "reduce_only": _order_reduce_only(order),
    }


def build_manual_hold_item(
    symbol: str,
    *,
    env_symbols: set[str],
    extra_symbols: set[str],
    position: Optional[dict],
    conditional_orders: list[dict],
    open_orders: list[dict],
    orders_error: Optional[str] = None,
    orders_incomplete: bool = False,
) -> dict:
    """单币只读行：有仓 / 仅挂单 / 空闲。"""
    cond_rows = [serialize_open_order(o, kind="algo") for o in conditional_orders]
    plain_rows = [serialize_open_order(o, kind="plain") for o in open_orders]
    order_count = len(cond_rows) + len(plain_rows)
    summary = format_open_orders_summary(conditional_orders, open_orders)
    name = symbol.replace("/USDT:USDT", "")
    source = whitelist_source(symbol, env_symbols, extra_symbols)
    in_whitelist = source in ("env", "extra", "both")
    orders_ok = not orders_error
    pos_side = str(position.get("side") or "").lower() if position is not None else None
    has_stop = any(
        _order_is_protective_stop(o, position_side=pos_side)
        for o in list(conditional_orders) + list(open_orders)
    )
    if has_stop:
        stop_flag: Optional[bool] = True
    elif not orders_ok or orders_incomplete:
        stop_flag = None
    else:
        stop_flag = False
    summary_out = summary if orders_ok else f"委托查询失败: {orders_error}"
    base = {
        "symbol": symbol,
        "name": name,
        "source": source,
        "in_whitelist": in_whitelist,
        "has_stop_order": stop_flag,
        "orders_ok": orders_ok,
        "orders_error": orders_error,
        "orders_incomplete": bool(orders_incomplete),
        "order_count": order_count,
        "orders_summary": summary_out,
        "conditional_orders": cond_rows,
        "open_orders": plain_rows,
    }
    if position is not None:
        amt = abs(float(position.get("contracts") or 0) or 0)
        side = pos_side or "?"
        entry = float(position.get("entryPrice") or 0)
        mark = float(position.get("markPrice") or entry or 0)
        upnl = _finite(position.get("unrealizedPnl"))
        if entry > 0 and mark > 0:
            raw_chg = (mark - entry) / entry
            pnl_pct = raw_chg if side == "long" else -raw_chg
        else:
            pnl_pct = None
        lev = _finite(position.get("leverage"))
        notional = amt * mark if mark > 0 else 0.0
        liq = liquidation_price_value(position)
        margin_mode, isolated_wallet = position_margin_meta(position)
        return {
            **base,
            "status": "position",
            "side": side,
            "contracts": amt,
            "entry": entry or None,
            "mark": mark or None,
            "notional": notional,
            "leverage": lev,
            "pnl_usdt": upnl,
            "pnl_pct": pnl_pct,
            "liquidation_price": liq,
            "margin_mode": margin_mode,
            "isolated_wallet_usdt": isolated_wallet,
        }
    status = "orders_only" if order_count > 0 else "idle"
    return {
        **base,
        "status": status,
        "side": None,
        "contracts": 0.0,
        "entry": None,
        "mark": None,
        "notional": 0.0,
        "leverage": None,
        "pnl_usdt": None,
        "pnl_pct": None,
        "liquidation_price": None,
        "margin_mode": None,
        "isolated_wallet_usdt": None,
    }


def _pick_position(rows: list[dict], symbol: str) -> Optional[dict]:
    chosen = None
    for p in rows:
        if (p.get("symbol") or "") != symbol:
            continue
        amt = abs(float(p.get("contracts") or 0) or 0)
        if amt <= 0:
            continue
        if chosen is None or str(p.get("side") or "").lower() == "long":
            chosen = p
    return chosen


def _unpack_orders(raw) -> tuple[list[dict], list[dict], Optional[str], bool]:
    if raw is None:
        return [], [], None, False
    if isinstance(raw, dict):
        return (
            list(raw.get("conditional") or []),
            list(raw.get("plain") or []),
            raw.get("error"),
            bool(raw.get("incomplete")),
        )
    if len(raw) >= 4:
        return list(raw[0]), list(raw[1]), raw[2], bool(raw[3])
    if len(raw) == 3:
        return list(raw[0]), list(raw[1]), raw[2], False
    return list(raw[0]), list(raw[1]), None, False


def assemble_manual_hold_snapshot(
    *,
    env_symbols: set[str],
    extra_symbols: set[str],
    exchange_positions: list[dict],
    orders_by_symbol: dict,
    ts: Optional[float] = None,
    dry_run: bool = False,
    error: Optional[str] = None,
    note: Optional[str] = None,
) -> dict:
    """纯函数：只编白名单币。"""
    whitelist = set(env_symbols) | set(extra_symbols)
    items = []
    for sym in sorted(whitelist):
        cond, plain, oerr, incomplete = _unpack_orders(orders_by_symbol.get(sym))
        items.append(build_manual_hold_item(
            sym,
            env_symbols=env_symbols,
            extra_symbols=extra_symbols,
            position=_pick_position(exchange_positions, sym),
            conditional_orders=cond,
            open_orders=plain,
            orders_error=oerr,
            orders_incomplete=incomplete,
        ))
    pos_n = sum(1 for i in items if i["status"] == "position")
    orders_n = sum(1 for i in items if i["status"] == "orders_only")
    idle_n = sum(1 for i in items if i["status"] == "idle")
    notional = sum(float(i.get("notional") or 0) for i in items)
    upnl = sum(float(i["pnl_usdt"]) for i in items if i.get("pnl_usdt") is not None)
    no_stop = sum(
        1 for i in items
        if i["status"] == "position" and i.get("has_stop_order") is False
    )
    return {
        "ok": error is None,
        "ts": float(ts if ts is not None else time.time()),
        "dry_run": bool(dry_run),
        "error": error,
        "note": note,
        "env_symbols": sorted(env_symbols),
        "extra_symbols": sorted(extra_symbols),
        "whitelist": sorted(whitelist),
        "items": items,
        "totals": {
            "whitelist": len(whitelist),
            "positions": pos_n,
            "orders_only": orders_n,
            "idle": idle_n,
            "notional": round(notional, 4),
            "pnl_usdt": round(upnl, 4),
            "no_stop": no_stop,
        },
    }


def snapshot_path() -> Path:
    raw = (os.getenv("MANUAL_HOLD_SNAPSHOT_PATH") or "").strip()
    return Path(raw) if raw else _SNAP_PATH


def write_manual_hold_snapshot(payload: dict, path: Optional[Path] = None) -> None:
    p = path or snapshot_path()
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = Path(str(p) + ".tmp")
    tmp.write_text(
        json.dumps(payload, ensure_ascii=False, default=str) + "\n",
        encoding="utf-8",
    )
    os.replace(tmp, p)


def load_manual_hold_snapshot(path: Optional[Path] = None) -> Optional[dict]:
    p = path or snapshot_path()
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, json.JSONDecodeError, TypeError, ValueError) as e:
        log.warning("手动持仓快照读失败 %s: %s", p, e)
        return None
    return raw if isinstance(raw, dict) else None


def extra_occupancy(
    extra_symbols: set[str],
    exchange_positions: list[dict],
    orders_by_symbol: dict,
) -> tuple[set[str], set[str]]:
    """extra 里哪些有仓、哪些应留下（有仓 / 有挂单 / 委托查不清）。"""
    held: set[str] = set()
    keep: set[str] = set()
    for sym in extra_symbols:
        if _pick_position(exchange_positions, sym) is not None:
            held.add(sym)
            keep.add(sym)
            continue
        cond, plain, oerr, incomplete = _unpack_orders(orders_by_symbol.get(sym))
        if oerr or incomplete or cond or plain:
            keep.add(sym)
    return held, keep


def _prune_idle_extra(
    *,
    env_symbols: set[str],
    extra_symbols: set[str],
    exchange_positions: list[dict],
    orders_by_symbol: dict,
) -> set[str]:
    if not extra_symbols:
        return extra_symbols
    from core.manual_hold_registry import load_extra_symbols, sync_extra_after_snapshot

    held, keep = extra_occupancy(extra_symbols, exchange_positions, orders_by_symbol)
    removed = sync_extra_after_snapshot(
        held_symbols=held,
        keep_symbols=keep,
        env_symbols=env_symbols,
    )
    if not removed:
        return extra_symbols
    return load_extra_symbols()


async def collect_manual_hold_snapshot(exchange, cfg, state=None) -> dict:
    """查交易所白名单仓+挂单。失败抛给调用方，避免覆盖上一份好快照。"""
    from core.manual_hold_registry import load_extra_symbols, parse_manual_hold_symbols

    env_symbols = parse_manual_hold_symbols(getattr(cfg, "manual_hold_symbols", "") or "")
    extra_symbols = load_extra_symbols()
    whitelist = env_symbols | extra_symbols
    if getattr(cfg, "dry_run", False):
        return assemble_manual_hold_snapshot(
            env_symbols=env_symbols,
            extra_symbols=extra_symbols,
            exchange_positions=[],
            orders_by_symbol={},
            dry_run=True,
            note="模拟盘不查交易所手动仓",
        )
    if not whitelist:
        return assemble_manual_hold_snapshot(
            env_symbols=env_symbols,
            extra_symbols=extra_symbols,
            exchange_positions=[],
            orders_by_symbol={},
            note="白名单为空",
        )
    ex_pos = list(await exchange.fetch_positions() or [])
    from core.path_archive import publish_account_snapshot
    publish_account_snapshot(state, ex_pos)
    algo_rows, algo_err = await fetch_open_algo_orders(exchange)
    orders_by_symbol: dict = {}
    for sym in sorted(whitelist):
        cond, plain, oerr, incomplete = await fetch_symbol_open_orders_result(
            exchange, sym, algo_rows=algo_rows, algo_error=algo_err,
        )
        orders_by_symbol[sym] = {
            "conditional": cond,
            "plain": plain,
            "error": oerr,
            "incomplete": incomplete,
        }
    note = "Algo 全量失败，止损覆盖可能不全" if algo_err else None
    extra_symbols = _prune_idle_extra(
        env_symbols=env_symbols,
        extra_symbols=extra_symbols,
        exchange_positions=ex_pos,
        orders_by_symbol=orders_by_symbol,
    )
    payload = assemble_manual_hold_snapshot(
        env_symbols=env_symbols,
        extra_symbols=extra_symbols,
        exchange_positions=ex_pos,
        orders_by_symbol=orders_by_symbol,
        note=note,
    )
    try:
        from core.manual_hold_risk import load_tracks, overlay_risk
        tracks = load_tracks()
        enabled = bool(getattr(cfg, "manual_hold_trail_enabled", True))
        payload["items"] = [
            overlay_risk(item, tracks.get(item.get("symbol")), feature_on=enabled)
            for item in payload.get("items") or []
        ]
        payload["trail_enabled"] = enabled
    except Exception:
        payload["trail_enabled"] = bool(getattr(cfg, "manual_hold_trail_enabled", True))
    return payload


async def manual_hold_loop(exchange, state, cfg, notify_fn=None) -> None:
    """消费网页命令（约 0.3s），并每 15s 刷新只读快照。快照不堵住命令消费。"""
    from core.manual_hold_cmd import drain_commands
    from core.manual_hold_risk import _RISK_INTERVAL_S, tick_manual_hold_risk

    log.info("手动持仓快照/命令服务启动 → %s", snapshot_path())
    last_snap = 0.0
    last_risk = 0.0
    snap_task: Optional[asyncio.Task] = None
    risk_task: Optional[asyncio.Task] = None

    async def _refresh_snapshot() -> None:
        payload = await collect_manual_hold_snapshot(exchange, cfg, state=state)
        await asyncio.to_thread(write_manual_hold_snapshot, payload)

    while True:
        try:
            await drain_commands(exchange, cfg, state)
        except asyncio.CancelledError:
            if snap_task is not None:
                snap_task.cancel()
            if risk_task is not None:
                risk_task.cancel()
            raise
        except Exception as e:
            log.warning("手动持仓命令消费失败: %s", e)
        now = time.time()
        if risk_task is not None and risk_task.done():
            try:
                risk_task.result()
                last_risk = now
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("手动仓风控一拍失败: %s", e)
                last_risk = now
            risk_task = None
        if risk_task is None and now - last_risk >= _RISK_INTERVAL_S:
            risk_task = asyncio.create_task(
                tick_manual_hold_risk(exchange, cfg, state, notify_fn),
                name="manual-hold-risk",
            )
        if snap_task is not None and snap_task.done():
            try:
                snap_task.result()
                last_snap = now
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("手动持仓快照刷新失败: %s", e)
                last_snap = now
            snap_task = None
        if snap_task is None and now - last_snap >= _REFRESH_SEC:
            snap_task = asyncio.create_task(_refresh_snapshot(), name="manual-hold-snapshot")
        await asyncio.sleep(0.3)
