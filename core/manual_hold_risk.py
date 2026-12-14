"""手动持仓从入场-6% 起追踪 / 半仓。

不进 state.positions，不跑微峰止盈，不挂 ATR 硬止损。
一点开就从入场下方 start%（默认 6%）挂保护并只上移；
不在 +2% 强行保本。用户把止损往下改则停手（user_managed）。
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from pathlib import Path
from typing import Any, Callable, Optional

from core.r45_exit import (
    can_split_partial,
    compute_manual_hold_stop,
    live_stop_loosened,
    should_auto_partial_close,
    should_raise_manual_stop,
)

log = logging.getLogger("manual-hold-risk")

_ROOT = Path(__file__).resolve().parent.parent
_STATE_PATH = _ROOT / "data" / "manual_hold_risk.json"
_ATR_TTL_S = 600.0
_RISK_INTERVAL_S = 2.0

_atr_cache: dict[str, tuple[float, float]] = {}


def state_path() -> Path:
    raw = (os.getenv("MANUAL_HOLD_RISK_PATH") or "").strip()
    return Path(raw) if raw else _STATE_PATH


def load_tracks(path: Optional[Path] = None) -> dict[str, dict]:
    p = path or state_path()
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    tracks = raw.get("tracks") if isinstance(raw, dict) else None
    if not isinstance(tracks, dict):
        return {}
    out: dict[str, dict] = {}
    for sym, row in tracks.items():
        if isinstance(row, dict) and str(sym):
            out[str(sym)] = dict(row)
    return out


def save_tracks(tracks: dict[str, dict], path: Optional[Path] = None) -> None:
    p = path or state_path()
    p.parent.mkdir(parents=True, exist_ok=True)
    payload = {"ts": time.time(), "tracks": tracks}
    tmp = Path(str(p) + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, p)


def overlay_risk(item: dict, track: Optional[dict], *, feature_on: bool) -> dict:
    row = dict(item)
    t = track or {}
    opted = bool(feature_on) and bool(t.get("opt_in"))
    row["trail_enabled"] = opted
    row["trail_active"] = opted and bool(t.get("trailing_active"))
    row["breakeven_on"] = opted and bool(t.get("trailing_active"))
    row["partial_close_done"] = opted and bool(t.get("partial_close_done"))
    row["user_managed"] = opted and bool(t.get("user_managed"))
    sl = float(t.get("last_native_sl") or 0)
    row["trail_stop"] = sl if opted and sl > 0 else None
    return row


def _empty_track() -> dict:
    return {
        "opt_in": False,
        "peak_price": 0.0,
        "trailing_active": False,
        "user_managed": False,
        "partial_close_done": False,
        "force_reset": False,
        "last_native_sl": 0.0,
        "native_sl_order_id": "",
        "atr_pct": 0.0,
        "opened_at": 0.0,
        "last_amount": 0.0,
        "last_mark": 0.0,
        "last_entry": 0.0,
        "last_upnl": 0.0,
        "realized_usdt": 0.0,
        "pnl_booked_usdt": 0.0,
        "adds": 0,
    }


def set_trail_opt_in(symbol: str, enabled: bool) -> dict:
    """每笔仓自己点开/点关。关的时候不撤已挂止损。

    再打开会从入场-6% 重新算峰值和止损（允许把已挂止损下移回起点）。
    加仓/已实现盈亏记在同一笔上，不因开关追踪拆单。
    """
    sym = str(symbol or "")
    tracks = load_tracks()
    prev = tracks.get(sym) or {}
    if not enabled:
        st = {**_empty_track(), **prev}
        st["opt_in"] = False
        st["trailing_active"] = False
        st["force_reset"] = False
        st["user_managed"] = False
    else:
        st = _empty_track()
        st["opt_in"] = True
        st["trailing_active"] = True
        st["force_reset"] = True
        st["realized_usdt"] = float(prev.get("realized_usdt") or 0)
        st["pnl_booked_usdt"] = float(prev.get("pnl_booked_usdt") or 0)
        st["adds"] = int(prev.get("adds") or 0)
        st["last_amount"] = float(prev.get("last_amount") or 0)
        st["last_mark"] = float(prev.get("last_mark") or 0)
        st["last_entry"] = float(prev.get("last_entry") or 0)
        st["last_upnl"] = float(prev.get("last_upnl") or 0)
        st["opened_at"] = float(prev.get("opened_at") or 0)
        st["partial_close_done"] = bool(prev.get("partial_close_done"))
    tracks[sym] = st
    save_tracks(tracks)
    log.warning("[%s] 手动仓追踪 %s", sym, "开(从-6%重算)" if enabled else "关")
    return st


def decide_manual_hold_tick(
    cfg: Any,
    *,
    entry: float,
    mark: float,
    amount: float,
    live_stop: float,
    live_stop_id: str,
    atr_pct: float,
    tick: float,
    track: dict,
) -> dict:
    """纯决策：返回下一拍要做的事。不下单。"""
    entry_px = float(entry or 0)
    mark_px = float(mark or 0)
    live = float(live_stop or 0)
    st = {**_empty_track(), **(track or {})}
    force_reset = bool(st.get("force_reset"))
    prev_amt = float(st.get("last_amount") or 0)
    size_up = prev_amt > 0 and float(amount or 0) > prev_amt * 1.01
    if force_reset:
        st["peak_price"] = entry_px
        st["last_native_sl"] = 0.0
        st["user_managed"] = False
        st["force_reset"] = False
    peak = max(float(st.get("peak_price") or 0), entry_px, 0.0 if force_reset else mark_px)
    if not force_reset:
        peak = max(peak, mark_px)
    st["peak_price"] = peak
    if entry_px > 0 and float(st.get("opened_at") or 0) <= 0:
        st["opened_at"] = time.time()
    if size_up:
        st["adds"] = int(st.get("adds") or 0) + 1
    st["last_amount"] = float(amount or 0)
    st["last_mark"] = mark_px
    st["last_entry"] = entry_px

    out = {
        "track": st,
        "desired_stop": float(st.get("last_native_sl") or 0),
        "raise_stop": False,
        "replace_stop": False,
        "do_partial": False,
        "skip_reason": "",
    }
    if entry_px <= 0 or mark_px <= 0 or amount <= 0:
        out["skip_reason"] = "no_pos"
        return out
    if not st.get("opt_in"):
        out["skip_reason"] = "opt_in_off"
        return out

    if (not force_reset) and live_stop_loosened(
        live_stop=live,
        last_native_sl=float(st.get("last_native_sl") or 0),
        tick=tick,
    ):
        st["user_managed"] = True
        st["last_native_sl"] = live
        if live_stop_id:
            st["native_sl_order_id"] = live_stop_id
        out["skip_reason"] = "user_managed"
        out["track"] = st
        return out

    if st.get("user_managed") and not force_reset:
        if live <= 0:
            st["user_managed"] = False
        else:
            out["skip_reason"] = "user_managed"
            out["track"] = st
            return out

    st["trailing_active"] = True

    desired = compute_manual_hold_stop(
        cfg,
        entry_price=entry_px,
        peak_price=peak,
        current_stop=0.0 if force_reset else max(live, float(st.get("last_native_sl") or 0)),
        atr_pct=float(atr_pct or st.get("atr_pct") or 0),
    )
    out["desired_stop"] = desired
    min_rel = float(getattr(cfg, "trailing_update_native_pct", 0.003) or 0.003)
    out["raise_stop"] = should_raise_manual_stop(
        live_stop=live,
        desired=desired,
        mark=mark_px,
        entry=entry_px,
        tick=tick,
        min_rel=min_rel,
        allow_lower=force_reset,
        force_replace=size_up and not force_reset,
    )
    out["replace_stop"] = bool(size_up and not force_reset)
    out["do_partial"] = should_auto_partial_close(
        cfg,
        entry_price=entry_px,
        peak_price=peak,
        current_price=mark_px,
        already_done=bool(st.get("partial_close_done")),
    )
    out["track"] = st
    return out


async def _atr_pct(exchange, symbol: str, cfg: Any) -> float:
    now = time.time()
    hit = _atr_cache.get(symbol)
    if hit and now - hit[0] < _ATR_TTL_S:
        return hit[1]
    from core.executor import _calc_atr_pct
    from core.config import Config
    pct = await _calc_atr_pct(exchange, symbol, cfg if isinstance(cfg, Config) else cfg)
    _atr_cache[symbol] = (now, float(pct or 0))
    return float(pct or 0)


def _emit(state, notify_fn, cat: str, msg: str, tg: str = "") -> None:
    log.warning(msg)
    if state is not None:
        try:
            state.evt(cat, msg)
        except Exception:
            pass
    if notify_fn and tg:
        try:
            asyncio.create_task(notify_fn(tg))
        except Exception:
            pass


async def tick_manual_hold_risk(
    exchange,
    cfg,
    state=None,
    notify_fn: Optional[Callable] = None,
) -> None:
    if not bool(getattr(cfg, "manual_hold_trail_enabled", True)):
        return
    if bool(getattr(cfg, "dry_run", False)) or bool(
        getattr(cfg, "paper_trading_enabled", False)
    ):
        return
    from core.executor import (
        _find_user_stop_order,
        _get_exchange_amount,
        _infer_price_tick,
        _market_mins,
        manual_close_notional,
        manual_set_stop,
    )
    from core.manual_hold_registry import load_extra_symbols, parse_manual_hold_symbols

    env_symbols = parse_manual_hold_symbols(getattr(cfg, "manual_hold_symbols", "") or "")
    whitelist = env_symbols | load_extra_symbols()
    if not whitelist:
        return

    try:
        positions = list(await exchange.fetch_positions() or [])
    except Exception as e:
        log.debug("手动仓风控拉仓失败: %s", e)
        return

    longs: dict[str, dict] = {}
    for p in positions:
        sym = str(p.get("symbol") or "")
        if sym not in whitelist:
            continue
        if str(p.get("side") or "").lower() != "long":
            continue
        amt = abs(float(p.get("contracts") or 0) or 0)
        if amt <= 0:
            continue
        longs[sym] = p

    tracks = load_tracks()
    dirty = False
    from core.manual_hold_pnl import append_manual_event

    def _note(kind: str, sym: str, price: float, pnl: float = 0, amount: float = 0, adds: int = 0) -> None:
        try:
            append_manual_event(
                kind=kind, symbol=sym, price=price, pnl_usdt=pnl,
                amount=amount, adds=adds,
            )
        except Exception as e:
            log.warning("[%s] 手动仓%s记账失败: %s", sym, "加仓" if kind == "add" else "平仓", e)

    def _book_slice(st: dict, sym: str, entry: float, mark: float, closed_qty: float) -> None:
        if closed_qty <= 0 or entry <= 0:
            return
        slice_pnl = closed_qty * (mark - entry)
        st["realized_usdt"] = float(st.get("realized_usdt") or 0) + slice_pnl
        st["pnl_booked_usdt"] = float(st.get("pnl_booked_usdt") or 0) + slice_pnl
        _note("close", sym, mark, slice_pnl, amount=closed_qty)

    for sym in list(tracks):
        if sym in longs:
            if int((tracks.get(sym) or {}).get("missing_seen") or 0):
                tracks[sym]["missing_seen"] = 0
                dirty = True
            continue
        st = tracks.get(sym) or {}
        seen = int(st.get("missing_seen") or 0) + 1
        st["missing_seen"] = seen
        tracks[sym] = st
        dirty = True
        if seen < 2:
            log.info("[%s] 手动仓本拍没看到仓，先不销账 (%s/2)", sym, seen)
            continue
        tracks.pop(sym, None)
        entry = float(st.get("last_entry") or 0)
        mark = float(st.get("last_mark") or 0)
        if entry > 0:
            total = float(st.get("realized_usdt") or 0) + float(st.get("last_upnl") or 0)
            booked = float(st.get("pnl_booked_usdt") or 0)
            _note("close", sym, mark or entry, total - booked, adds=int(st.get("adds") or 0))
        if sym not in env_symbols:
            try:
                from core.manual_hold_registry import remove_manual_hold_symbol
                if remove_manual_hold_symbol(sym):
                    log.info("[%s] extra 无仓，已移出手动白名单", sym)
            except Exception as e:
                log.warning("[%s] extra 平仓移出失败: %s", sym, e)

    for sym, pos in longs.items():
        track = tracks.get(sym) or _empty_track()
        entry = float(pos.get("entryPrice") or 0)
        mark = float(pos.get("markPrice") or pos.get("entryPrice") or 0)
        amount = abs(float(pos.get("contracts") or 0) or 0)
        upnl = pos.get("unrealizedPnl")
        try:
            track["last_upnl"] = float(upnl or 0)
        except (TypeError, ValueError):
            track["last_upnl"] = 0.0
        if not track.get("opt_in"):
            prev_amt = float(track.get("last_amount") or 0)
            if prev_amt > 0 and amount > prev_amt * 1.01:
                track["adds"] = int(track.get("adds") or 0) + 1
                _note("add", sym, mark or entry, amount=amount, adds=int(track["adds"]))
            elif prev_amt > 0 and amount < prev_amt * 0.99:
                _book_slice(track, sym, entry, mark, prev_amt - amount)
            track["last_amount"] = amount
            track["last_mark"] = mark
            track["last_entry"] = entry
            tracks[sym] = track
            dirty = True
            continue
        tick = _infer_price_tick(exchange, sym)
        live_id, live_px = await _find_user_stop_order(exchange, sym, amount, cfg)
        atr = await _atr_pct(exchange, sym, cfg)
        track["atr_pct"] = atr
        decision = decide_manual_hold_tick(
            cfg,
            entry=entry,
            mark=mark,
            amount=amount,
            live_stop=live_px,
            live_stop_id=live_id,
            atr_pct=atr,
            tick=tick,
            track=track,
        )
        st = decision["track"]
        prev_amt = float(track.get("last_amount") or 0)
        if int(st.get("adds") or 0) > int(track.get("adds") or 0):
            _note("add", sym, mark or entry, amount=amount, adds=int(st.get("adds") or 0))
        name = sym.replace("/USDT:USDT", "")

        if decision["do_partial"]:
            min_amt, min_cost = _market_mins(exchange, sym)
            ratio = float(getattr(cfg, "auto_partial_ratio", 0.5) or 0.5)

            def _round(q, _ex=exchange, _sym=sym):
                return float(_ex.amount_to_precision(_sym, q))

            ok_split, why = can_split_partial(
                amount, mark, ratio,
                min_amount=min_amt, min_notional=min_cost,
                round_amount=_round,
            )
            if not ok_split:
                log.info("[%s] 手动仓半仓跳过：%s", sym, why)
            else:
                notional = amount * mark * ratio
                attempt = int(st.get("partial_attempt") or 0)
                half_key = f"manual_half_{sym}" if attempt <= 0 else f"manual_half_{sym}_{attempt}"
                ok, info = await manual_close_notional(
                    exchange, cfg, sym, notional,
                    idempotency_key=half_key,
                )
                if ok:
                    await asyncio.sleep(0.4)
                    remain = await _get_exchange_amount(exchange, sym)
                    if remain < 0:
                        log.warning("[%s] 手动仓半仓后查仓失败，先不标已减仓", sym)
                    else:
                        closed_qty = max(0.0, amount - float(remain))
                        if closed_qty > 0:
                            _book_slice(st, sym, entry, mark, closed_qty)
                            if amount > 0:
                                st["last_upnl"] = float(st.get("last_upnl") or 0) * (float(remain) / amount)
                            st["last_amount"] = float(remain)
                            st["partial_close_done"] = True
                            st["partial_zero_seen"] = 0
                            _emit(
                                state, notify_fn, "✂️",
                                f"{name} 手动仓自动半仓 {info}",
                                tg=f"✂️ {sym} 手动仓自动平半仓\n{info}",
                            )
                            if remain > 0 and decision["desired_stop"] > 0:
                                decision["raise_stop"] = True
                        else:
                            zeros = int(st.get("partial_zero_seen") or 0) + 1
                            st["partial_zero_seen"] = zeros
                            log.warning("[%s] 手动仓半仓回成功但仓位没少 (%s/2)", sym, zeros)
                            if zeros >= 2:
                                st["partial_attempt"] = attempt + 1
                                st["partial_zero_seen"] = 0
                else:
                    log.warning("[%s] 手动仓半仓失败: %s", sym, info)
                    if "幂等订单已终止" in str(info):
                        st["partial_attempt"] = attempt + 1
                        st["partial_zero_seen"] = 0
                prev_amt = 0.0

        if decision["raise_stop"] and decision["desired_stop"] > 0:
            want = float(decision["desired_stop"])
            ok, info = await manual_set_stop(exchange, cfg, sym, want)
            if ok:
                st["last_native_sl"] = want
                live_id2, live_px2 = await _find_user_stop_order(exchange, sym, amount, cfg)
                if live_id2:
                    st["native_sl_order_id"] = live_id2
                    if live_px2 > 0:
                        st["last_native_sl"] = live_px2
                tag = "保本" if want >= entry * 0.999 else "追踪"
                peak_now = float(st.get("peak_price") or 0)
                _emit(
                    state, notify_fn, "🛡️",
                    f"{name} 手动仓{tag}止损 → {st['last_native_sl']:.6f} 峰值 {peak_now:.6f}",
                )
            else:
                log.warning("[%s] 手动仓上移止损失败: %s", sym, info)

        if (
            prev_amt > 0
            and amount < prev_amt * 0.99
            and not decision.get("do_partial")
        ):
            _book_slice(st, sym, entry, mark, prev_amt - amount)
        if live_id and not st.get("native_sl_order_id"):
            st["native_sl_order_id"] = live_id
        if live_px > 0 and float(st.get("last_native_sl") or 0) <= 0:
            st["last_native_sl"] = live_px
        tracks[sym] = st
        dirty = True

    if dirty:
        save_tracks(tracks)


