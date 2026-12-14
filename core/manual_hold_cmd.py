"""网页手动持仓命令队列。

dashboard 只入队、不连交易所；主进程消费后调用 executor 现有
manual_add_position / close / set_stop / cancel_stop / add_margin / limit_buy。
不改 R45 托管路径，不写 state.positions。
"""
from __future__ import annotations

import json
import logging
import os
import time
import uuid
from pathlib import Path
from typing import Any, Optional

log = logging.getLogger("manual-hold-cmd")

_ROOT = Path(__file__).resolve().parent.parent
_DEFAULT_DIR = _ROOT / "data" / "manual_hold_cmd"

ADD_NOTIONAL_DEFAULT = 100.0
ADD_NOTIONAL_MIN = 10.0
ADD_NOTIONAL_MAX = 50_000.0
ADD_MARGIN_DEFAULT = 20.0
ADD_MARGIN_MIN = 1.0
ADD_MARGIN_MAX = 50_000.0
STEP_NOTIONAL_MAJOR_USDT = 1000.0
STEP_NOTIONAL_ALT_USDT = 100.0
STEP_NOTIONAL_MAJORS = frozenset({"BTCUSDT", "SPCXUSDT", "BTC", "SPCX"})
STOP_PCTS = (0.02, 0.03, 0.05, 0.08, 0.10)
ACTIONS = frozenset({
    "add", "reduce", "close", "stop", "stop_cancel", "order_cancel", "order_reprice",
    "trail", "add_margin", "limit_buy",
})
CONFIRM = {
    "add": "ADD",
    "reduce": "REDUCE",
    "close": "CLOSE_ALL",
    "stop": "STOP",
    "stop_cancel": "STOP_CANCEL",
    "order_cancel": "ORDER_CANCEL",
    "order_reprice": "ORDER_REPRICE",
    "trail": "TRAIL",
    "add_margin": "ADD_MARGIN",
    "limit_buy": "LIMIT_BUY",
}


def cmd_root() -> Path:
    raw = (os.getenv("MANUAL_HOLD_CMD_DIR") or "").strip()
    return Path(raw) if raw else _DEFAULT_DIR


def _inbox() -> Path:
    return cmd_root() / "inbox"


def _processing() -> Path:
    return cmd_root() / "processing"


def _done() -> Path:
    return cmd_root() / "done"


def ensure_dirs() -> None:
    for p in (_inbox(), _processing(), _done()):
        p.mkdir(parents=True, exist_ok=True)


def _manual_hold_short(symbol: str) -> str:
    return (symbol or "").replace("/USDT:USDT", "USDT").replace("/", "").upper()


def target_leverage(symbol: str) -> Optional[int]:
    short = _manual_hold_short(symbol)
    if short == "BTCUSDT":
        return 100
    if short == "SPCXUSDT":
        return 75
    return None


def step_notional_usdt(symbol: str) -> float:
    """手动仓固定加减仓名义：BTC/SPCX=1000U，其余山寨=100U。"""
    if _manual_hold_short(symbol) in STEP_NOTIONAL_MAJORS:
        return STEP_NOTIONAL_MAJOR_USDT
    return STEP_NOTIONAL_ALT_USDT


def action_catalog(*, include_confirm: bool = False) -> dict:
    out = {
        "enabled": True,
        "add_notional_usdt": ADD_NOTIONAL_DEFAULT,
        "add_notional_min": ADD_NOTIONAL_MIN,
        "add_notional_max": ADD_NOTIONAL_MAX,
        "step_notional_major_usdt": STEP_NOTIONAL_MAJOR_USDT,
        "step_notional_alt_usdt": STEP_NOTIONAL_ALT_USDT,
        "step_notional_majors": ["BTC", "SPCX"],
        "stop_pcts": list(STOP_PCTS),
        "add_margin_usdt": ADD_MARGIN_DEFAULT,
        "add_margin_min": ADD_MARGIN_MIN,
        "add_margin_max": ADD_MARGIN_MAX,
        "confirm_required": True,
        "note": "网页主操作台。命令由主进程执行，dashboard 不连交易所。BTC/SPCX 默认加减 1000U，山寨 100U。保证金只加逐仓；限价买不是市价加仓。追踪要每笔自己点开：从入场-6%起只上移，无微峰。",
    }
    # 确认口令不再对匿名 GET 下发；前端写死同口令，POST 仍校验。
    if include_confirm:
        out["confirm"] = {**CONFIRM, "whitelist_add": "WHITELIST_ADD"}
    return out


_IDEMPOTENCY_WINDOW_S = 5.0


def _fingerprint(payload: dict) -> str:
    parts = [
        str(payload.get("action") or ""),
        str(payload.get("symbol") or ""),
        str(payload.get("notional_usdt") or ""),
        str(payload.get("stop_pct") or ""),
        str(payload.get("stop_price") or ""),
        str(payload.get("order_id") or ""),
        str(payload.get("new_price") or ""),
        str(payload.get("kind") or ""),
        str(payload.get("enabled") or ""),
        str(payload.get("margin_usdt") or ""),
        str(payload.get("limit_price") or ""),
    ]
    return "|".join(parts)


def _recent_duplicate(fingerprint: str, *, now: float) -> Optional[dict]:
    """近窗口内同指纹命令视为重复点击/重试。"""
    ensure_dirs()
    for folder in (_inbox(), _processing(), _done()):
        for path in folder.glob("*.json"):
            cmd = _read_json(path)
            if not isinstance(cmd, dict):
                continue
            created = float(cmd.get("created_ts") or 0)
            if now - created > _IDEMPOTENCY_WINDOW_S:
                continue
            if _fingerprint(cmd) == fingerprint:
                return cmd
    return None


def enqueue_command(body: dict, *, whitelist: set[str]) -> dict:
    """校验并写入 inbox。成功返回 {ok, id, status:queued}。"""
    from core.manual_hold_registry import normalize_manual_symbol

    action = str(body.get("action") or "").strip().lower()
    if action not in ACTIONS:
        return {"ok": False, "error": "不支持的操作"}
    confirm = str(body.get("confirm") or "").strip()
    if confirm != CONFIRM[action]:
        return {"ok": False, "error": "确认口令不匹配"}
    symbol = normalize_manual_symbol(str(body.get("symbol") or ""))
    if not symbol:
        return {"ok": False, "error": "标的为空"}
    if symbol not in whitelist:
        return {"ok": False, "error": "不在手动持仓白名单"}

    client_request_id = str(body.get("client_request_id") or "").strip()
    if client_request_id and (
        not _safe_cmd_id(client_request_id) or len(client_request_id) > 80
    ):
        return {"ok": False, "error": "client_request_id 无效"}

    payload: dict[str, Any] = {
        "id": client_request_id or uuid.uuid4().hex,
        "action": action,
        "symbol": symbol,
        "confirm": confirm,
        "created_ts": time.time(),
        "source": "web",
    }
    if client_request_id:
        payload["client_request_id"] = client_request_id
    if action in ("add", "reduce"):
        raw_notional = body.get("notional_usdt", step_notional_usdt(symbol))
        if raw_notional in (None, ""):
            raw_notional = step_notional_usdt(symbol)
        try:
            notional = float(raw_notional)
        except (TypeError, ValueError):
            return {"ok": False, "error": "名义价值无效"}
        if notional < ADD_NOTIONAL_MIN or notional > ADD_NOTIONAL_MAX:
            return {
                "ok": False,
                "error": f"名义须在 {ADD_NOTIONAL_MIN:.0f}–{ADD_NOTIONAL_MAX:.0f}U",
            }
        payload["notional_usdt"] = round(notional, 4)
    if action == "add_margin":
        raw_margin = body.get("margin_usdt", ADD_MARGIN_DEFAULT)
        if raw_margin in (None, ""):
            raw_margin = ADD_MARGIN_DEFAULT
        try:
            margin = float(raw_margin)
        except (TypeError, ValueError):
            return {"ok": False, "error": "保证金额无效"}
        if margin < ADD_MARGIN_MIN or margin > ADD_MARGIN_MAX:
            return {
                "ok": False,
                "error": f"保证金须在 {ADD_MARGIN_MIN:.0f}–{ADD_MARGIN_MAX:.0f}U",
            }
        payload["margin_usdt"] = round(margin, 2)
    if action == "limit_buy":
        raw_notional = body.get("notional_usdt", step_notional_usdt(symbol))
        if raw_notional in (None, ""):
            raw_notional = step_notional_usdt(symbol)
        try:
            notional = float(raw_notional)
        except (TypeError, ValueError):
            return {"ok": False, "error": "名义价值无效"}
        if notional < ADD_NOTIONAL_MIN or notional > ADD_NOTIONAL_MAX:
            return {
                "ok": False,
                "error": f"名义须在 {ADD_NOTIONAL_MIN:.0f}–{ADD_NOTIONAL_MAX:.0f}U",
            }
        try:
            limit_price = float(body.get("limit_price"))
        except (TypeError, ValueError):
            return {"ok": False, "error": "限价无效"}
        if limit_price <= 0:
            return {"ok": False, "error": "限价必须大于 0"}
        payload["notional_usdt"] = round(notional, 4)
        payload["limit_price"] = limit_price
    if action == "close":
        expect = symbol.replace("/USDT:USDT", "")
        typed = str(body.get("confirm_name") or "").strip().upper()
        if typed != expect:
            return {"ok": False, "error": f"全平请输入标的简称 {expect}"}
        payload["confirm_name"] = typed
    if action == "stop":
        stop_pct = body.get("stop_pct")
        stop_price = body.get("stop_price")
        if stop_pct not in (None, ""):
            try:
                pct = float(stop_pct)
            except (TypeError, ValueError):
                return {"ok": False, "error": "止损百分比无效"}
            matched = None
            for allowed in STOP_PCTS:
                if abs(pct - allowed) < 1e-9:
                    matched = allowed
                    break
            if matched is None:
                return {"ok": False, "error": "止损档只支持 2/3/5/8/10%"}
            payload["stop_pct"] = matched
        elif stop_price not in (None, ""):
            try:
                price = float(stop_price)
            except (TypeError, ValueError):
                return {"ok": False, "error": "止损价格无效"}
            if price <= 0:
                return {"ok": False, "error": "止损价格必须大于 0"}
            payload["stop_price"] = price
        else:
            return {"ok": False, "error": "挂止损需要百分比档或自定义价格"}
    if action == "trail":
        raw_en = body.get("enabled")
        if isinstance(raw_en, str):
            enabled = raw_en.strip().lower() in ("1", "true", "yes", "on")
        elif raw_en is None:
            return {"ok": False, "error": "开追踪需要 enabled"}
        else:
            enabled = bool(raw_en)
        payload["enabled"] = enabled
    if action in ("order_cancel", "order_reprice"):
        order_id = str(body.get("order_id") or "").strip()
        if not _safe_cmd_id(order_id) or len(order_id) > 80:
            return {"ok": False, "error": "委托单号无效"}
        kind = str(body.get("kind") or "plain").strip().lower()
        if kind not in ("algo", "plain"):
            return {"ok": False, "error": "委托类型无效"}
        payload["order_id"] = order_id
        payload["kind"] = kind
    if action == "order_reprice":
        try:
            new_price = float(body.get("new_price"))
        except (TypeError, ValueError):
            return {"ok": False, "error": "新价格无效"}
        if new_price <= 0:
            return {"ok": False, "error": "新价格必须大于 0"}
        payload["new_price"] = new_price

    ensure_dirs()
    # 幂等：同 client_request_id 已存在，或近 5s 同指纹，直接返回已有命令
    if client_request_id:
        for folder in (_inbox(), _processing(), _done()):
            existing = _read_json(folder / f"{client_request_id}.json")
            if existing:
                return {
                    "ok": True,
                    "id": client_request_id,
                    "status": str(existing.get("status") or "queued"),
                    "symbol": symbol,
                    "action": action,
                    "deduped": True,
                    "message": "重复请求已忽略，返回已有命令",
                }
    dup = _recent_duplicate(_fingerprint(payload), now=float(payload["created_ts"]))
    if dup is not None:
        return {
            "ok": True,
            "id": str(dup.get("id") or ""),
            "status": str(dup.get("status") or "queued"),
            "symbol": symbol,
            "action": action,
            "deduped": True,
            "message": "5 秒内相同操作已入队，勿重复点击",
        }

    _write_json(_inbox() / f"{payload['id']}.json", payload)
    log.warning("手动仓网页命令入队 %s %s %s", payload["id"][:8], action, symbol)
    return {"ok": True, "id": payload["id"], "status": "queued", "symbol": symbol, "action": action}


def _write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(
        json.dumps(payload, ensure_ascii=False, default=str) + "\n",
        encoding="utf-8",
    )
    os.replace(tmp, path)


def _read_json(path: Path) -> Optional[dict]:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, json.JSONDecodeError, TypeError, ValueError) as e:
        log.warning("命令文件读失败 %s: %s", path, e)
        return None
    return raw if isinstance(raw, dict) else None


def _safe_cmd_id(cmd_id: str) -> bool:
    return bool(cmd_id) and "/" not in cmd_id and ".." not in cmd_id


def read_result(cmd_id: str) -> Optional[dict]:
    if not _safe_cmd_id(cmd_id):
        return None
    return _read_json(_done() / f"{cmd_id}.json")


def peek_command(cmd_id: str) -> Optional[dict]:
    """queued / running / done，给 dashboard 查询，不连交易所。"""
    if not _safe_cmd_id(cmd_id):
        return None
    done = _read_json(_done() / f"{cmd_id}.json")
    if done is not None:
        return {**done, "status": done.get("status") or ("done" if done.get("ok") else "error")}
    running = _read_json(_processing() / f"{cmd_id}.json")
    if running is not None:
        return {**running, "ok": True, "status": "running", "message": "主进程正在执行"}
    queued = _read_json(_inbox() / f"{cmd_id}.json")
    if queued is not None:
        return {**queued, "ok": True, "status": "queued", "message": "已入队，等待主进程"}
    return None


def wait_result(cmd_id: str, *, timeout_s: float = 20.0, poll_s: float = 0.2) -> Optional[dict]:
    deadline = time.time() + max(0.5, timeout_s)
    while time.time() < deadline:
        got = read_result(cmd_id)
        if got is not None:
            return got
        time.sleep(poll_s)
    return None


def _fail(cmd: dict, message: str) -> dict:
    out = {
        **cmd,
        "ok": False,
        "status": "error",
        "message": message,
        "finished_ts": time.time(),
    }
    _write_json(_done() / f"{cmd['id']}.json", out)
    return out


def _ok(cmd: dict, message: str) -> dict:
    out = {
        **cmd,
        "ok": True,
        "status": "done",
        "message": message,
        "finished_ts": time.time(),
    }
    _write_json(_done() / f"{cmd['id']}.json", out)
    return out


def _order_already_gone(err: BaseException) -> bool:
    text = str(err)
    lowered = text.lower()
    return any(code in text for code in ("-2011", "-2013", "-2026")) or any(
        msg in lowered for msg in ("unknown order", "does not exist", "not found")
    )


def _order_match_id(order: dict, order_id: str) -> bool:
    info = order.get("info") or {}
    for raw in (order.get("id"), info.get("orderId"), info.get("algoId"), info.get("clientAlgoId")):
        if raw is not None and str(raw) == order_id:
            return True
    return False


async def _lookup_open_order(exchange, symbol: str, order_id: str, kind: str) -> Optional[dict]:
    from core.manual_hold_view import fetch_symbol_open_orders

    cond, plain = await fetch_symbol_open_orders(exchange, symbol)
    pools = (("algo", cond), ("plain", plain)) if kind == "algo" else (("plain", plain), ("algo", cond))
    for label, rows in pools:
        for order in rows:
            if _order_match_id(order, order_id):
                found = dict(order)
                found["_kind"] = label
                return found
    return None


async def _cancel_open_order(exchange, symbol: str, order_id: str, *, conditional: bool) -> tuple[str, str]:
    """返回 (canceled|gone|error, message)。第一种接口 -2011 时再试另一种，避免误判已成交。"""
    from core.oms import cancel_order

    flags = (True, False) if conditional else (False, True)
    last_err = ""
    saw_gone = False
    for use_cond in flags:
        try:
            await cancel_order(
                exchange, order_id, symbol,
                params={"conditional": True} if use_cond else None,
            )
            return "canceled", "已撤销"
        except Exception as e:
            if _order_already_gone(e):
                saw_gone = True
                continue
            last_err = str(e)
    if saw_gone and not last_err:
        return "gone", "单已不存在（可能已成交或已撤）"
    return "error", last_err or "撤单失败"


async def _place_replaced_order(exchange, cfg, symbol: str, order: dict, new_price: float, cmd_id: str) -> tuple[bool, str]:
    from core.executor import _hedge_long_params, _reduce_only_params
    from core.manual_hold_view import _order_amount, _order_stop_price
    from core.oms import submit_order

    side = str(order.get("side") or "").lower()
    if side not in ("buy", "sell"):
        return False, "原单方向未知，无法改价"
    amount = _order_amount(order)
    if amount is None or amount <= 0:
        return False, "原单剩余数量无效，无法改价"
    try:
        amount = float(exchange.amount_to_precision(symbol, amount))
        new_price = float(exchange.price_to_precision(symbol, new_price))
    except Exception:
        pass
    if amount <= 0 or new_price <= 0:
        return False, "精度处理后数量或价格为 0"
    is_stop = _order_stop_price(order) is not None or "stop" in str(order.get("type") or "").lower()
    info = order.get("info") or {}
    reduce_only = bool(
        order.get("reduceOnly")
        or info.get("reduceOnly") in (True, "true", "True")
    )
    params = dict(_hedge_long_params(cfg))
    if reduce_only or (is_stop and side == "sell"):
        params.update(_reduce_only_params(cfg))
    key = f"web-manual-reprice:{cmd_id}"
    try:
        if is_stop:
            params["stopPrice"] = new_price
            params.setdefault("workingType", "MARK_PRICE")
            await submit_order(
                exchange, symbol, "stop_market", side, amount, None,
                params=params,
                strategy="manual", role="manual_add",
                idempotency_key=key,
            )
            return True, f"已改止损触发价 @ {new_price:g}"
        await submit_order(
            exchange, symbol, "limit", side, amount, new_price,
            params=params,
            strategy="manual", role="manual_add",
            idempotency_key=key,
        )
        return True, f"已改限价 @ {new_price:g}"
    except Exception as e:
        return False, f"新单失败，旧单未动，请到交易所核对: {e}"


async def execute_command(exchange, cfg, state, cmd: dict) -> dict:
    """主进程执行一条命令。复用 executor 现有手动入口。"""
    from core.executor import (
        manual_add_isolated_margin,
        manual_add_position,
        manual_cancel_stop,
        manual_close_notional,
        manual_close_position,
        manual_limit_buy,
        manual_set_stop,
    )
    from core.manual_hold_registry import parse_manual_hold_symbols, load_extra_symbols
    from services.bot import _manual_new_risk_rejection

    action = str(cmd.get("action") or "")
    symbol = str(cmd.get("symbol") or "")
    whitelist = parse_manual_hold_symbols(getattr(cfg, "manual_hold_symbols", "") or "") | load_extra_symbols()
    if symbol not in whitelist:
        return _fail(cmd, "执行时已不在手动持仓白名单")
    if getattr(cfg, "dry_run", False) or getattr(cfg, "paper_trading_enabled", False):
        return _fail(cmd, "模拟/纸交易模式拒绝实盘手动操作")

    try:
        if action == "add":
            try:
                notional = float(cmd.get("notional_usdt"))
            except (TypeError, ValueError):
                return _fail(cmd, "加仓名义价值无效")
            if notional < ADD_NOTIONAL_MIN or notional > ADD_NOTIONAL_MAX:
                return _fail(cmd, "加仓名义价值超出范围")
            lev = target_leverage(symbol) or float(getattr(cfg, "leverage", 1) or 1)
            rejection = _manual_new_risk_rejection(state, cfg, symbol, notional, lev)
            if rejection:
                return _fail(cmd, rejection)
            if target_leverage(symbol):
                try:
                    await exchange.set_leverage(int(target_leverage(symbol)), symbol)
                except Exception as e:
                    log.warning("[%s] 网页加仓设杠杆失败(继续下单): %s", symbol, e)
            ok, info = await manual_add_position(
                exchange, cfg, symbol, notional,
                idempotency_key=f"web-manual-add:{cmd['id']}",
            )
            return _ok(cmd, info) if ok else _fail(cmd, info)
        if action == "add_margin":
            try:
                margin = float(cmd.get("margin_usdt"))
            except (TypeError, ValueError):
                return _fail(cmd, "保证金额无效")
            if margin < ADD_MARGIN_MIN or margin > ADD_MARGIN_MAX:
                return _fail(cmd, "保证金额超出范围")
            ok, info = await manual_add_isolated_margin(exchange, cfg, symbol, margin)
            return _ok(cmd, info) if ok else _fail(cmd, info)
        if action == "limit_buy":
            try:
                notional = float(cmd.get("notional_usdt"))
                limit_price = float(cmd.get("limit_price"))
            except (TypeError, ValueError):
                return _fail(cmd, "限价买名义或价格无效")
            if notional < ADD_NOTIONAL_MIN or notional > ADD_NOTIONAL_MAX:
                return _fail(cmd, "限价买名义价值超出范围")
            if limit_price <= 0:
                return _fail(cmd, "限价必须大于 0")
            lev = target_leverage(symbol) or float(getattr(cfg, "leverage", 1) or 1)
            rejection = _manual_new_risk_rejection(state, cfg, symbol, notional, lev)
            if rejection:
                return _fail(cmd, rejection)
            if target_leverage(symbol):
                try:
                    await exchange.set_leverage(int(target_leverage(symbol)), symbol)
                except Exception as e:
                    log.warning("[%s] 网页限价买设杠杆失败(继续下单): %s", symbol, e)
            ok, info = await manual_limit_buy(
                exchange, cfg, symbol, notional, limit_price,
                idempotency_key=f"web-manual-limit-buy:{cmd['id']}",
            )
            return _ok(cmd, info) if ok else _fail(cmd, info)
        if action == "reduce":
            try:
                notional = float(cmd.get("notional_usdt"))
            except (TypeError, ValueError):
                return _fail(cmd, "减仓名义价值无效")
            if notional < ADD_NOTIONAL_MIN or notional > ADD_NOTIONAL_MAX:
                return _fail(cmd, "减仓名义价值超出范围")
            ok, info = await manual_close_notional(
                exchange, cfg, symbol, notional,
                idempotency_key=f"web-manual-reduce:{cmd['id']}",
            )
            return _ok(cmd, info) if ok else _fail(cmd, info)
        if action == "close":
            ok, info = await manual_close_position(exchange, cfg, symbol)
            return _ok(cmd, info) if ok else _fail(cmd, info)
        if action == "stop":
            stop_price = cmd.get("stop_price")
            if stop_price in (None, ""):
                pct = float(cmd.get("stop_pct") or 0)
                ticker = await exchange.fetch_ticker(symbol)
                price = float(ticker.get("last") or ticker.get("close") or 0)
                if price <= 0:
                    return _fail(cmd, "取价失败，止损未挂")
                stop_price = price * (1.0 - pct)
            stop_price = float(stop_price)
            if stop_price <= 0:
                return _fail(cmd, "止损价格无效")
            ticker = await exchange.fetch_ticker(symbol)
            mark = float(ticker.get("last") or ticker.get("close") or 0)
            if mark > 0 and stop_price >= mark:
                return _fail(cmd, f"止损价 {stop_price:.6g} 必须低于现价 {mark:.6g}")
            ok, info = await manual_set_stop(exchange, cfg, symbol, stop_price)
            return _ok(cmd, info) if ok else _fail(cmd, info)
        if action == "stop_cancel":
            ok, info = await manual_cancel_stop(exchange, cfg, symbol)
            if not ok:
                return _fail(cmd, info)
            from core.manual_hold_risk import load_tracks, set_trail_opt_in
            opted = bool((load_tracks().get(symbol) or {}).get("opt_in"))
            if opted:
                set_trail_opt_in(symbol, False)
                info = f"{info}；已关追踪以免再挂止损"
            return _ok(cmd, info)
        if action == "trail":
            from core.manual_hold_risk import set_trail_opt_in
            raw_en = cmd.get("enabled")
            if isinstance(raw_en, str):
                enabled = raw_en.strip().lower() in ("1", "true", "yes", "on")
            else:
                enabled = bool(raw_en)
            set_trail_opt_in(symbol, enabled)
            if enabled:
                return _ok(
                    cmd,
                    "已开启追踪。从入场-6%重新计算，只上移；加仓止损按总仓一笔挂。",
                )
            return _ok(cmd, "已关闭自动追踪。已挂止损保留，bot 不再改单、也不平半仓。")
        if action in ("order_cancel", "order_reprice"):
            order_id = str(cmd.get("order_id") or "")
            kind = str(cmd.get("kind") or "plain")
            found = await _lookup_open_order(exchange, symbol, order_id, kind)
            if found is None:
                return _fail(cmd, "交易所已找不到这张单（可能已成交或已撤）")
            conditional = found.get("_kind") == "algo"
            if action == "order_reprice":
                new_price = float(cmd.get("new_price"))
                from core.manual_hold_view import _order_limit_price, _order_stop_price
                old_px = _order_stop_price(found) or _order_limit_price(found)
                if old_px is not None and abs(float(old_px) - new_price) < 1e-12:
                    return _fail(cmd, "新价格和原价一样")
                is_stop = _order_stop_price(found) is not None or "stop" in str(found.get("type") or "").lower()
                if is_stop and str(found.get("side") or "").lower() == "sell":
                    ticker = await exchange.fetch_ticker(symbol)
                    mark = float(ticker.get("last") or ticker.get("close") or 0)
                    if mark > 0 and new_price >= mark:
                        return _fail(cmd, f"止损价 {new_price:.6g} 必须低于现价 {mark:.6g}")
                # 先挂新再撤旧：新单失败时旧止损仍在，避免裸奔。
                # reduce_only 止损不会双开仓位。
                placed_ok, placed_info = await _place_replaced_order(
                    exchange, cfg, symbol, found, new_price, str(cmd.get("id") or ""),
                )
                if not placed_ok:
                    return _fail(cmd, f"新单未挂上，旧单未动: {placed_info}")
                status, info = await _cancel_open_order(
                    exchange, symbol, order_id, conditional=conditional,
                )
                if status == "error":
                    return _ok(
                        cmd,
                        f"{placed_info}；旧单撤失败请人工核对: {info}",
                    )
                return _ok(cmd, f"{placed_info}；旧单已撤")
            status, info = await _cancel_open_order(
                exchange, symbol, order_id, conditional=conditional,
            )
            if status == "error":
                return _fail(cmd, info)
            if action == "order_cancel":
                return _ok(cmd, info)
            return _fail(cmd, f"未知操作 {action}")
    except Exception as e:
        log.exception("[%s] 网页手动命令 %s 异常", symbol, action)
        return _fail(cmd, str(e))
    return _fail(cmd, f"未知操作 {action}")


def claim_one() -> Optional[tuple[Path, dict]]:
    ensure_dirs()
    ranked: list[tuple[float, Path]] = []
    for path in _inbox().glob("*.json"):
        cmd = _read_json(path)
        ranked.append((float((cmd or {}).get("created_ts") or 0), path))
    ranked.sort(key=lambda item: (item[0], item[1].name))
    for _ts, path in ranked:
        dest = _processing() / path.name
        try:
            os.rename(path, dest)
        except FileNotFoundError:
            continue
        except OSError as e:
            log.warning("认领命令失败 %s: %s", path, e)
            continue
        cmd = _read_json(dest)
        if not cmd or not cmd.get("id"):
            try:
                dest.unlink()
            except OSError:
                pass
            continue
        age = time.time() - float(cmd.get("created_ts") or 0)
        if age > 180:
            _fail(cmd, "命令过期未执行")
            try:
                dest.unlink()
            except OSError:
                pass
            continue
        return dest, cmd
    return None


def _abandon_stale_processing() -> None:
    """主进程崩溃留下的 processing 不重试，避免重复下单。"""
    ensure_dirs()
    for path in list(_processing().glob("*.json")):
        cmd = _read_json(path)
        if cmd and cmd.get("id"):
            _fail(cmd, "上次执行中断，未重试（防重复下单）")
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        except OSError:
            pass


async def drain_commands(exchange, cfg, state, *, limit: int = 8) -> int:
    """认领并执行排队命令。中断的 processing 文件不重试，避免重复下单。"""
    ensure_dirs()
    _abandon_stale_processing()
    n = 0
    while n < limit:
        claimed = claim_one()
        if claimed is None:
            break
        proc_path, cmd = claimed
        try:
            await execute_command(exchange, cfg, state, cmd)
        finally:
            try:
                proc_path.unlink()
            except FileNotFoundError:
                pass
            except OSError:
                pass
        n += 1
    return n
