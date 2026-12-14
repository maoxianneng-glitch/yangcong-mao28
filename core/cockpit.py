"""
观测台只读快照 — 由主进程定时写入 data/cockpit.json。
网页/dashboard 读取轻量心跳及按需相册缓存，不连交易所、不碰交易逻辑。
"""
from __future__ import annotations

import asyncio
import copy
from types import SimpleNamespace
import json
import os
import time
from typing import TYPE_CHECKING

from services.logger import get_logger
from core.http_transport import exchange_ws_health
from core.pool_observation import build_pool_effective_config
from core.portfolio_risk import build_portfolio_risk_snapshot, position_mark_to_market
from core.entry_opt_diagnostics import confirmation_input_health

if TYPE_CHECKING:
    from core.config import Config
    from core.state import AppState

log = get_logger("cockpit")

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_SNAP_PATH = os.path.join(_PROJECT_ROOT, "data", "cockpit.json")
_SNAP_TMP = _SNAP_PATH + ".tmp"


def _runtime_versions_for_cockpit(cfg: "Config") -> dict:
    """主进程写入的交易口径/代码指纹，供 dashboard 对齐，避免双进程漂移。"""
    try:
        from core.research import config_hash, current_code_version
        from core.trading_caliber import TRADING_CFG_SCHEMA

        code = current_code_version()
        return {
            "ok": True,
            "error": None,
            "schema": TRADING_CFG_SCHEMA,
            "code_version": code,
            "by_strategy": {
                sid: config_hash(cfg, sid)
                for sid in ("r45", "radar")
            },
            "source": "main",
            "ts": time.time(),
        }
    except Exception as exc:  # noqa: BLE001
        return {
            "ok": False,
            "error": str(exc),
            "schema": "trading_cfg_v1",
            "code_version": "",
            "by_strategy": {},
            "source": "main",
            "ts": time.time(),
        }


def _sym_name(sym: str) -> str:
    return sym.replace("/USDT:USDT", "")


def _pool_mark_price(state: "AppState", symbol: str, engine_price: float = 0.0) -> float:
    """预热/急跌池展示价：引擎成交价 → 雷达 miniTicker → 日线收盘。"""
    px = float(engine_price or 0.0)
    if px > 0:
        return px
    px = float(getattr(state, "radar_prices", {}).get(symbol, 0.0) or 0.0)
    if px > 0:
        return px
    coin = state.history_data.get(symbol)
    ohlcv = getattr(coin, "ohlcv", None) if coin is not None else None
    if ohlcv:
        try:
            return float(ohlcv[-1][4] or 0.0)
        except (IndexError, TypeError, ValueError):
            return 0.0
    return 0.0


def _crash_trigger_px(meta: dict) -> float:
    """急跌进池触发价：首捕 first_signal_px；旧记录没有则退回最新 signal_px。"""
    first = float(meta.get("first_signal_px", 0) or 0)
    if first > 0:
        return first
    return float(meta.get("signal_px", 0) or 0)


def _manual_hold_snapshot() -> dict:
    """读 sidecar；失败不挡 cockpit。"""
    try:
        from core.manual_hold_view import load_manual_hold_snapshot
        raw = load_manual_hold_snapshot()
    except Exception:
        raw = None
    if not isinstance(raw, dict):
        return {
            "ok": False,
            "items": [],
            "totals": {
                "whitelist": 0, "positions": 0, "orders_only": 0,
                "idle": 0, "notional": 0.0, "pnl_usdt": 0.0, "no_stop": 0,
            },
        }
    totals = raw.get("totals") if isinstance(raw.get("totals"), dict) else {}
    return {
        "ok": bool(raw.get("ok", True)),
        "ts": raw.get("ts"),
        "dry_run": bool(raw.get("dry_run")),
        "error": raw.get("error"),
        "note": raw.get("note"),
        "whitelist": list(raw.get("whitelist") or []),
        "items": list(raw.get("items") or []),
        "totals": {
            "whitelist": int(totals.get("whitelist") or 0),
            "positions": int(totals.get("positions") or 0),
            "orders_only": int(totals.get("orders_only") or 0),
            "idle": int(totals.get("idle") or 0),
            "notional": float(totals.get("notional") or 0),
            "pnl_usdt": float(totals.get("pnl_usdt") or 0),
            "no_stop": int(totals.get("no_stop") or 0),
        },
    }


def _album_ledger(
    *, book_source: str, store=None, since_event_ts: float | None = None,
) -> dict:
    """同一本 v4 相册按 book_source 抽开/平/拒。失败返回空账。"""
    try:
        from core.paper_shadow import (
            load_recent_close_trades,
            load_recent_open_trades,
            load_recent_reject_outcomes,
            summarize_close_trades,
        )
    except Exception:
        return {
            "recent_opens": [], "recent_closes": [],
            "recent_reject_outcomes": [],
            "close_count": 0, "win_count": 0, "net_win_count": 0,
            "realized_pnl_usdt": 0.0, "net_realized_pnl_usdt": 0.0,
        }
    recent: list[dict] = []
    try:
        for row in load_recent_open_trades(
            limit=12, store=store, book_source=book_source,
        ):
            recent.append({
                "candidate_id": str(row.get("candidate_id") or ""),
                "symbol": str(row.get("symbol") or ""),
                "entry_price": float(row.get("entry_price") or 0),
                "impact_score_A": float(row.get("impact_score_A") or 0),
                "b_final": float(row.get("b_final") or 0),
                "opened_at": float(row.get("ts") or 0),
                "micro_snapshot": (
                    row.get("micro_snapshot")
                    if isinstance(row.get("micro_snapshot"), dict)
                    else {}
                ),
            })
    except Exception:
        recent = []
    recent_closes: list[dict] = []
    try:
        for row in load_recent_close_trades(
            limit=20, store=store, book_source=book_source,
        ):
            try:
                pnl_ratio = float(row.get("pnl_return_ratio"))
            except (TypeError, ValueError):
                pnl_ratio = None
            recent_closes.append({
                "candidate_id": str(row.get("candidate_id") or ""),
                "symbol": str(row.get("symbol") or ""),
                "entry_price": float(row.get("entry_price") or 0),
                "exit_price": float(row.get("exit_price") or 0),
                "pnl_pct": pnl_ratio,
                "pnl_usdt": row.get("pnl_usdt"),
                "gross_pnl_return_ratio": row.get("gross_pnl_return_ratio"),
                "net_pnl_return_ratio": row.get("net_pnl_return_ratio"),
                "net_pnl_usdt": row.get("net_pnl_usdt"),
                "fees_usdt": row.get("fees_usdt"),
                "exit_label_contract": row.get("exit_label_contract"),
                "exit_cumulative_complete": row.get("exit_cumulative_complete"),
                "exit_accounting_status": row.get("exit_accounting_status"),
                "fill_source": str(row.get("fill_source") or ""),
                "fill_model": str(row.get("fill_model") or ""),
                "fill_fallback_used": bool(row.get("fill_fallback_used")),
                "fill_book_snapshot_id": str(row.get("fill_book_snapshot_id") or ""),
                "reason": str(row.get("reason") or ""),
                "hold_seconds": float(row.get("hold_seconds") or 0),
                "impact_score_A": float(row.get("impact_score_A") or 0),
                "b_final": float(row.get("b_final") or 0),
                "closed_at": float(row.get("ts") or 0),
                "micro_snapshot": (
                    row.get("micro_snapshot")
                    if isinstance(row.get("micro_snapshot"), dict) else {}
                ),
                "micro_followups": (
                    row.get("micro_followups")
                    if isinstance(row.get("micro_followups"), dict) else {}
                ),
                "micro_exit_snapshot": (
                    row.get("micro_exit_snapshot")
                    if isinstance(row.get("micro_exit_snapshot"), dict) else {}
                ),
                "code_version": str(row.get("code_version") or ""),
                "config_hash": str(row.get("config_hash") or ""),
            })
    except Exception:
        recent_closes = []
    recent_reject_outcomes: list[dict] = []
    try:
        for row in load_recent_reject_outcomes(
            limit=20, store=store, book_source=book_source,
        ):
            outcome = (
                row.get("outcome_snapshot")
                if isinstance(row.get("outcome_snapshot"), dict) else {}
            )
            try:
                from core.paper_micro_v4 import flatten_snapshot
                outcome_view = flatten_snapshot(outcome)
            except Exception:
                outcome_view = outcome
            recent_reject_outcomes.append({
                "candidate_id": str(row.get("candidate_id") or ""),
                "symbol": str(row.get("symbol") or ""),
                "reject_reason": str(row.get("reject_reason") or ""),
                "rejected_at": float(row.get("rejected_at") or 0.0),
                "completed_at": float(row.get("ts") or 0.0),
                "reject_snapshot": (
                    row.get("reject_snapshot")
                    if isinstance(row.get("reject_snapshot"), dict) else {}
                ),
                "outcome_snapshot": outcome,
                "return_60s_ratio": outcome_view.get("forward_return_60s_ratio"),
                "return_60s_atr": outcome_view.get("forward_return_60s_atr"),
                "mfe_ratio": outcome_view.get("max_favorable_excursion_ratio"),
                "mae_ratio": outcome_view.get("max_adverse_excursion_ratio"),
                "coverage_ratio": outcome_view.get("post_coverage_ratio"),
            })
    except Exception:
        recent_reject_outcomes = []
    realized = {
        "close_count": 0, "win_count": 0, "realized_pnl_usdt": 0.0,
        "net_realized_pnl_usdt": 0.0, "net_win_count": 0,
    }
    try:
        realized = summarize_close_trades(
            store=store, book_source=book_source, since_event_ts=since_event_ts,
        )
    except Exception:
        pass
    return {
        "recent_opens": recent,
        "recent_closes": recent_closes,
        "recent_reject_outcomes": recent_reject_outcomes,
        "close_count": int(realized.get("close_count") or 0),
        "labeled_close_count": int(realized.get("labeled_close_count") or 0),
        "unlabeled_close_count": int(realized.get("unlabeled_close_count") or 0),
        "win_count": int(realized.get("win_count") or 0),
        "net_win_count": int(
            realized.get("net_win_count")
            if realized.get("net_win_count") is not None
            else realized.get("win_count") or 0
        ),
        "realized_pnl_usdt": float(realized.get("realized_pnl_usdt") or 0.0),
        "net_realized_pnl_usdt": float(realized.get("net_realized_pnl_usdt") or 0.0),
    }


def _default_research_store():
    """观测台无 state 时只读打开研究库。合同版本未变则不会重建三张表。"""
    from core.shadow import ResearchStore

    return ResearchStore(buffered_writes=False)


def build_live_micro_album(state=None, store=None) -> dict:
    """真钱微观相册。只记账，不是第二套盈亏账。dashboard 也可无 state 直读库。"""
    paper_store = store
    if paper_store is None and state is not None:
        paper_store = getattr(state, "research_store", None)
    if paper_store is None:
        try:
            paper_store = _default_research_store()
        except Exception:
            paper_store = None
    return _build_live_micro_album(state=state, paper_store=paper_store)


def _build_live_micro_album(state=None, paper_store=None) -> dict:
    album_since = 0.0
    if paper_store is not None and hasattr(paper_store, "paper_micro_album_epoch_ts_s"):
        try:
            album_since = float(paper_store.paper_micro_album_epoch_ts_s() or 0.0)
        except Exception:
            album_since = 0.0
    ledger = _album_ledger(
        book_source="live", store=paper_store,
        since_event_ts=album_since if album_since > 0 else None,
    )
    if album_since > 0:
        def _ts(row: dict, *keys: str) -> float:
            for key in keys:
                try:
                    val = float(row.get(key) or 0.0)
                except (TypeError, ValueError):
                    continue
                if val > 0:
                    return val
            return 0.0
        ledger["recent_opens"] = [
            row for row in (ledger.get("recent_opens") or [])
            if _ts(row, "opened_at") >= album_since
        ]
        ledger["recent_closes"] = [
            row for row in (ledger.get("recent_closes") or [])
            if _ts(row, "closed_at") >= album_since
        ]
        ledger["recent_reject_outcomes"] = [
            row for row in (ledger.get("recent_reject_outcomes") or [])
            if _ts(row, "completed_at", "rejected_at") >= album_since
        ]
    rows = []
    try:
        from core.paper_shadow import load_candidate_followups, micro_snapshot_for_candidate
    except Exception:
        load_candidate_followups = None  # type: ignore[assignment]
        micro_snapshot_for_candidate = None  # type: ignore[assignment]
    paths = {}
    oms_by_cid: dict = {}
    if state is not None:
        raw = getattr(state, "live_micro_paths", None)
        if isinstance(raw, dict):
            paths = raw
        for pos in (getattr(state, "positions", None) or {}).values():
            cid = str(getattr(pos, "candidate_id", "") or "")
            if cid:
                oms_by_cid[cid] = pos

    def _row(cid: str, *, track=None, pos=None) -> dict:
        track = track if isinstance(track, dict) else {}
        micro = {}
        if micro_snapshot_for_candidate is not None:
            micro = micro_snapshot_for_candidate(
                cid, store=paper_store, book_source="live",
            ) or {}
        if not isinstance(micro, dict) or not micro:
            micro = track.get("micro_snapshot") or {}
        followups = {}
        if load_candidate_followups is not None:
            followups = load_candidate_followups(
                cid, store=paper_store, book_source="live",
            ) or {}
        entry = float(
            (getattr(pos, "entry_price", 0) if pos is not None else 0)
            or track.get("entry_price") or 0
        )
        current = float(
            (getattr(pos, "current_price", 0) if pos is not None else 0)
            or track.get("last_price") or track.get("entry_price") or entry
        )
        pnl_pct = 0.0
        pnl_usdt = 0.0
        margin = 0.0
        lev = 0.0
        if pos is not None:
            pnl_pct = float(getattr(pos, "unrealized_pnl_pct", 0) or 0)
            if pnl_pct > 1 or pnl_pct < -1:
                pnl_pct = pnl_pct / 100.0
            if entry > 0 and current > 0:
                pnl_pct = (current - entry) / entry
            margin = float(getattr(pos, "total_cost_usdt", 0) or 0)
            lev = float(getattr(pos, "effective_leverage", 0) or 0)
            notional = margin * lev if margin and lev else 0.0
            pnl_usdt = pnl_pct * notional if notional else 0.0
        return {
            "candidate_id": cid,
            "symbol": str(
                (getattr(pos, "symbol", "") if pos is not None else "")
                or track.get("symbol") or ""
            ),
            "entry_price": entry,
            "current_price": current,
            "pnl_pct": pnl_pct,
            "pnl_usdt": pnl_usdt,
            "margin_usdt": margin,
            "leverage": lev,
            "impact_score_A": float(
                (getattr(pos, "impact_score_A", 0) if pos is not None else 0)
                or track.get("impact_score_A") or 0
            ),
            "b_final": float(
                (getattr(pos, "b_final", 0) if pos is not None else 0)
                or track.get("b_final") or 0
            ),
            "opened_at": float(
                (getattr(pos, "opened_at", 0) if pos is not None else 0)
                or track.get("opened_at") or 0
            ),
            "trailing_active": bool(getattr(pos, "trailing_active", False)) if pos is not None else False,
            "micro_snapshot": micro if isinstance(micro, dict) else {},
            "micro_followups": followups,
        }

    seen: set[str] = set()
    for cid, track in list(paths.items()):
        key = str(cid)
        if not key:
            continue
        try:
            rows.append(_row(key, track=track, pos=oms_by_cid.get(key)))
            seen.add(key)
        except Exception:
            continue
    for cid, pos in oms_by_cid.items():
        if cid in seen:
            continue
        try:
            rows.append(_row(cid, pos=pos))
        except Exception:
            continue
    v4_health: dict = {}
    metadata_reader = getattr(paper_store, "paper_micro_contract_metadata", None)
    if metadata_reader is None:
        metadata_reader = getattr(paper_store, "paper_micro_health", None)
    if callable(metadata_reader):
        try:
            shared_health = metadata_reader()
            for key in (
                "schema", "collection_contract_version",
                "previous_contract_version", "last_contract_reset_ts_s",
                "cutover_ts_s",
            ):
                if key in shared_health:
                    v4_health[key] = shared_health[key]
        except Exception as exc:
            v4_health.setdefault("last_error", str(exc))
    if paper_store is not None and hasattr(paper_store, "paper_micro_kind_counts"):
        try:
            kinds = paper_store.paper_micro_kind_counts(
                book_source="live",
                since_event_ts=album_since if album_since > 0 else None,
            )
            v4_health["event_kinds"] = kinds
            v4_health["event_count"] = int(sum(kinds.values()))
            v4_health["book_source"] = "live"
        except Exception:
            pass
    if paper_store is not None and hasattr(paper_store, "paper_micro_bar_count"):
        try:
            v4_health["bar_1s_count"] = int(
                paper_store.paper_micro_bar_count(
                    book_source="live",
                    since_event_ts=album_since if album_since > 0 else None,
                )
            )
        except Exception:
            pass
    if paper_store is not None and hasattr(paper_store, "paper_micro_bar_quality"):
        try:
            v4_health.update(paper_store.paper_micro_bar_quality(
                book_source="live",
                since_event_ts=album_since if album_since > 0 else None,
            ))
        except Exception:
            pass
    try:
        from core.live_micro import ALBUM_VERSION
        album_ver = ALBUM_VERSION
    except Exception:
        album_ver = "live_micro_album_v1"
    if paper_store is not None and hasattr(paper_store, "paper_micro_album_version"):
        try:
            stored = str(paper_store.paper_micro_album_version() or "")
            if stored:
                album_ver = stored
        except Exception:
            pass
    v4_health["album_version"] = album_ver
    if paper_store is not None and hasattr(paper_store, "health"):
        try:
            writer = paper_store.health()
            v4_health.update({
                "research_writer_dropped": int(writer.get("dropped") or 0),
                "research_writer_write_failures": int(writer.get("write_failures") or 0),
                "research_writer_last_error": str(writer.get("last_error") or ""),
            })
        except Exception as exc:
            v4_health.setdefault("research_writer_last_error", str(exc))
    return {
        "schema": "paper_micro_event_v4",
        "book_source": "live",
        "cutover_ts_s": v4_health.get("cutover_ts_s"),
        "health": v4_health,
        "path_count": len(rows),
        "open_count": len(rows),
        "positions": rows,
        **ledger,
    }


def _liquidation_stream_health(state: "AppState", now: float) -> dict:
    """强平流健康度。没有这个就分不清「真没强平」和「掉线了」。"""
    st = getattr(state, "liquidation_stream", None)
    if st is None:
        return {"attached": False}
    try:
        last_msg = float(getattr(st, "last_message_ts_s", 0.0) or 0.0)
        started = float(getattr(st, "stream_started_ts_s", 0.0) or 0.0)
        return {
            "attached": True,
            "connected": bool(getattr(st, "connected", False)),
            "age_sec": round(now - last_msg, 1) if last_msg else None,
            "uptime_sec": round(now - started, 1) if started else None,
            "total_events": int(getattr(st, "total_events", 0) or 0),
            "dropped_events": int(getattr(st, "dropped_events", 0) or 0),
            "gap_count": int(getattr(st, "gap_count", 0) or 0),
            "tracked_symbols": len(getattr(st, "buckets", None) or {}),
        }
    except Exception as exc:
        return {"attached": True, "error": str(exc)}


def _ladder_live_quotes(state: "AppState", *, observe_only=False) -> dict:
    """阶梯上每个币的现价和 24h 涨跌幅。只给观测台，不参与开仓。"""
    ladder = getattr(state, "fourth_breadth_ladder" if observe_only else "breadth_ladder", None) or {}
    symbols = ladder.get("symbols") if isinstance(ladder, dict) else None
    if not isinstance(symbols, dict):
        return {}
    engines = getattr(state, "engine_states", None) or {}
    history = getattr(state, "history_data", None) or {}
    out: dict[str, dict] = {}
    for sym in symbols:
        es = engines.get(sym)
        engine_px = float(getattr(es, "current_price", 0) or 0) if es is not None else 0.0
        price = _pool_mark_price(state, str(sym), engine_px)
        item: dict = {}
        if price > 0:
            item["price"] = price
        coin = history.get(sym)
        if coin is not None:
            try:
                item["change_24h"] = float(getattr(coin, "pct_change_24h", 0) or 0)
            except (TypeError, ValueError):
                pass
        if item:
            out[str(sym)] = item
    return out


def _breadth_snapshot(state: "AppState", cfg: "Config", now: float) -> dict:
    """收绿阶梯只读视图。开仓仍走 state.decide_breadth_ladder，这里不改锚。"""
    from core.market_regime import attach_breadth_quotes, breadth_view
    from core.radar_fourth_live import fourth_mode

    observe_only = fourth_mode(cfg)
    view = breadth_view(
        getattr(state, "market_breadth", None),
        getattr(state, "fourth_breadth_ladder" if observe_only else "breadth_ladder", None),
        enabled=bool(getattr(cfg, "live_breadth_gate_enabled", True)),
        enter_ratio=float(getattr(cfg, "live_breadth_max_down_ratio", 0.60) or 0.60),
        release_ratio=float(getattr(cfg, "live_breadth_release_ratio", 0.50) or 0.50),
        step_pct=float(getattr(cfg, "live_breadth_step_pct", 0.05) or 0.05),
        max_age_s=float(getattr(cfg, "live_breadth_max_age_s", 180) or 180),
        now=now,
    )
    view["observe_only"] = observe_only
    return attach_breadth_quotes(view, _ladder_live_quotes(state, observe_only=observe_only))


def build_snapshot(state: "AppState", cfg: "Config", *, live_micro_album=None) -> dict:
    now = time.time()
    portfolio_risk = build_portfolio_risk_snapshot(
        state, cfg, evaluated_ts_s=now
    ).to_dict()
    state.portfolio_risk_snapshot = portfolio_risk
    positions = []
    worst_total = 0.0
    sl_ok = 0
    for sym, pos in state.positions.items():
        entry = float(pos.entry_price or 0)
        px = float(pos.current_price or entry or 0)
        amt = float(pos.amount or 0)
        lev = float(pos.effective_leverage or cfg.leverage or 1)
        # 以持仓的真实数量/均价算入场名义金额，兼容旧版本把计划预算
        # 留在 cost 中的部分成交仓位；只修快照，不回写持仓或历史成交账。
        mark = position_mark_to_market(pos, cfg)
        notional = mark.notional
        cost = mark.margin
        pnl_pct = mark.pnl_pct
        sl = float(pos.last_native_sl or 0)
        has_sl = bool(pos.native_sl_order_id) or sl > 0
        if has_sl:
            sl_ok += 1
        # 最坏亏损粗估：到止损价；无止损按硬止损%
        if has_sl and entry > 0 and sl > 0:
            worst = abs(min(0.0, (sl - entry) / entry)) * notional
        else:
            worst = float(cfg.hard_stop_pct or 0.03) * notional
        worst_total += worst
        dist_sl = ((sl - px) / px) if (sl > 0 and px > 0) else None
        danger = 0
        if not has_sl:
            danger += 100
        if dist_sl is not None and dist_sl > -0.01:
            danger += 40
        if getattr(pos, "user_managed", False):
            danger += 10
        positions.append({
            "symbol": sym,
            "name": _sym_name(sym),
            "entry": entry,
            "price": px,
            "amount": amt,
            "quantity_base": amt,
            "pnl_pct": pnl_pct,
            "pnl_usdt": mark.pnl_usdt,
            "notional": notional,
            "margin": cost,
            "margin_committed_usdt": cost,
            "leverage": lev,
            "has_native_sl": has_sl,
            "native_sl": sl or None,
            "native_sl_id": pos.native_sl_order_id or "",
            "dist_to_sl": dist_sl,
            "worst_loss_usdt": worst,
            "trailing_active": bool(pos.trailing_active),
            "trailing_stop": float(pos.trailing_stop_price or 0) or None,
            "opened_at": float(pos.opened_at or 0),
            "impact_score_A": float(getattr(pos, "impact_score_A", 0) or 0),
            "b_final": float(getattr(pos, "b_final", 0) or 0),
            "signal_strength_S": float(getattr(pos, "impact_score_A", 0) or 0) * float(getattr(pos, "b_final", 0) or 0),
            "position_mult": float(pos.position_mult or 1),
            "size_multiplier": float(pos.size_multiplier or 1),
            "risk_template": pos.risk_template or "",
            "user_managed": bool(getattr(pos, "user_managed", False)),
            "entry_type": pos.entry_type or "",
            "execution_method": pos.execution_method or "",
            "position_origin": pos.position_origin or "strategy",
            "candidate_id": getattr(pos, "candidate_id", ""),
            "discovery_id": getattr(pos, "discovery_id", ""),
            "discovery_source": getattr(pos, "discovery_source", ""),
            "danger": danger,
        })
    positions.sort(key=lambda p: (-p["danger"], p.get("dist_to_sl") if p.get("dist_to_sl") is not None else 9))

    engines = {}
    engine_ages = []
    for sym, es in state.engine_states.items():
        st = getattr(es, "status", None)
        engines[sym] = {
            "status": getattr(st, "value", str(st or "空闲等待")),
            "anchor": getattr(es, "anchor_price", None),
            "impact_score_A": float(getattr(es, "impact_score_A", 0) or 0),
            "b_final": float(getattr(es, "b_final", 0) or 0),
            "signal_strength_S": float(getattr(es, "signal_strength_S", 0) or 0),
            "price": float(getattr(es, "current_price", 0) or 0),
        }
        updated_at = float(getattr(es, "updated_at", 0) or 0)
        if updated_at:
            engine_ages.append(max(0.0, now - updated_at))

    crash = []
    for sym in state.crash_list:
        meta = state.crash_meta.get(sym, {})
        in_position = sym in state.positions or sym in getattr(state, "pending_open_symbols", set())
        crash.append({
            "symbol": sym,
            "name": _sym_name(sym),
            "score": float(meta.get("score", 0) or 0),
            "crash_severity_score": float(meta.get("score", 0) or 0),
            "reason": meta.get("reason", ""),
            "drop_1m": float(meta.get("drop_1m", 0) or 0),
            "drop_3m": float(meta.get("drop_3m", 0) or 0),
            "drop_24h": float(meta.get("drop_24h", 0) or 0),
            "until": float(meta.get("until", 0) or 0),
            "in_position": bool(in_position),
            "price": _pool_mark_price(
                state, sym, float((engines.get(sym) or {}).get("price") or 0)
            ),
            "signal_px": float(meta.get("signal_px", 0) or 0),
            "first_signal_px": float(meta.get("first_signal_px", 0) or 0),
            "trigger_px": _crash_trigger_px(meta),
            "engine": engines.get(sym),
        })

    warmup = []
    for sym in state.warmup_list:
        coin = state.history_data.get(sym)
        discovery = state.pool_discovery_meta.get(sym) or {}
        in_position = sym in state.positions or sym in getattr(state, "pending_open_symbols", set())
        warmup.append({
            "symbol": sym,
            "name": _sym_name(sym),
            "score": float(getattr(coin, "score", 0) or 0) if coin else 0,
            "drop_24h": float(getattr(coin, "pct_change_24h", 0) or 0) if coin else 0,
            "vol": float(getattr(coin, "vol_24h_usdt", 0) or 0) if coin else 0,
            "in_position": bool(in_position),
            "price": _pool_mark_price(
                state, sym, float((engines.get(sym) or {}).get("price") or 0)
            ),
            "engine": engines.get(sym),
            "discovery_id": discovery.get("discovery_id", ""),
            "discovery_source": discovery.get("source", "warmup_pool"),
            "warmup_rank": discovery.get("warmup_rank"),
        })

    for item in crash:
        discovery = state.pool_discovery_meta.get(item["symbol"]) or {}
        item.update({
            "discovery_id": discovery.get("discovery_id", ""),
            "discovery_source": discovery.get("source", "crash_pool"),
            "crash_rank": discovery.get("crash_rank"),
        })

    shadow_elastic = []
    actual_symbols = set(state.watchlist)
    for sym in state.shadow_elastic_watchlist:
        coin = state.history_data.get(sym)
        discovery = state.pool_discovery_meta.get(sym) or {}
        shadow_elastic.append({
            "symbol": sym,
            "name": _sym_name(sym),
            "shadow_only": sym not in actual_symbols,
            "discovery_id": discovery.get("discovery_id", ""),
            "discovery_source": discovery.get("source", ""),
            "warmup_rank": discovery.get("warmup_rank"),
            "crash_rank": discovery.get("crash_rank"),
            "score": float(getattr(coin, "score", 0) or 0) if coin else 0,
        })

    pool_effective_config = build_pool_effective_config(cfg)
    pool_shadow = dict(state.shadow_pool_snapshot or {})
    if not pool_shadow:
        pool_shadow = {
            "mode": "shadow_only",
            "actual_watchlist": list(state.watchlist),
            "shadow_elastic_watchlist": list(state.shadow_elastic_watchlist),
            "borrowed_slot_count": max(
                0, len(state.shadow_elastic_watchlist) - len(state.watchlist)
            ),
            "effective_config": pool_effective_config,
        }

    n_pos = len(positions)
    radar_age = (now - state.radar_last_update_ts) if state.radar_last_update_ts else None
    oms_metrics = {}
    if getattr(state, "oms", None) is not None:
        try:
            oms_metrics = state.oms.metrics()
        except Exception as exc:
            oms_metrics = {"error": str(exc)}
    microstructure_health = {
        "enabled": False, "running": False, "observed_symbol_count": 0,
        "actual_symbol_count": 0, "shadow_only_symbol_count": 0,
    }
    observer = getattr(state, "microstructure_observer", None)
    if observer is not None:
        try:
            microstructure_health = observer.health()
        except Exception as exc:
            microstructure_health = {
                **microstructure_health, "last_error": str(exc),
            }
    wall_ledger_health = {
        "enabled": False, "running": False, "observed_symbol_count": 0,
    }
    wall_obs = getattr(state, "wall_ledger_observer", None)
    if wall_obs is not None:
        try:
            wall_ledger_health = wall_obs.health()
        except Exception as exc:
            wall_ledger_health = {**wall_ledger_health, "last_error": str(exc)}
    research_writer_health = {}
    research_store = getattr(state, "research_store", None)
    if research_store is not None and hasattr(research_store, "health"):
        try:
            research_writer_health = research_store.health()
        except Exception as exc:
            research_writer_health = {"last_error": str(exc)}
    uncovered = [p["symbol"] for p in positions if not p["has_native_sl"]]
    manual_hold = _manual_hold_snapshot()
    confirmation_audit = None
    confirmation_writer = getattr(state, "entry_opt_writer", None)
    if confirmation_writer is not None:
        try:
            confirmation_audit = confirmation_writer.health()
        except Exception as exc:
            confirmation_audit = {"health_error": type(exc).__name__}
    engine_stale = bool(engine_ages and max(engine_ages) > 30)
    alerts = []
    confirmation_enabled = (getattr(cfg, "live_confirmation_policy", "LEGACY") != "LEGACY"
                            and bool(getattr(cfg, "live_confirmation_filter_enabled", True)))
    try:
        confirmation_inputs = confirmation_input_health(
            getattr(state, "entry_opt_filter", None), state.watchlist,
            enabled=confirmation_enabled)
    except Exception as exc:
        confirmation_inputs = {"state": "error", "error": type(exc).__name__}
    confirmation_diagnostics = getattr(state, "entry_opt_diagnostics", None)
    confirmation_evaluation = (confirmation_diagnostics.health()
                               if confirmation_diagnostics is not None else None)
    confirmation_input_attention = confirmation_inputs["state"] not in ("disabled", "idle", "ready")
    confirmation_attention = confirmation_input_attention
    if confirmation_enabled and confirmation_evaluation:
        confirmation_attention |= bool(confirmation_evaluation["outcomes"]["error"])
    if confirmation_input_attention:
        alerts.append({"severity": "warning", "code": "CONFIRMATION_INPUT_" +
                       confirmation_inputs["state"].upper(), **confirmation_inputs})
    if confirmation_evaluation and confirmation_evaluation["outcomes"]["error"]:
        alerts.append({"severity": "warning", "code": "CONFIRMATION_EVALUATION_ERROR",
                       "count": confirmation_evaluation["outcomes"]["error"],
                       "last_error": confirmation_evaluation["last_error"]})
    path_writer = getattr(state, "live_path_writer", None)
    path_writer_health = path_writer.health() if path_writer is not None else None
    if path_writer_health and path_writer_health["errors"]:
        alerts.append({"severity": "warning", "code": "RESEARCH_PATH_WRITE_ERROR",
                       "count": path_writer_health["errors"],
                       "last_error": path_writer_health["last_error"]})
    if getattr(cfg, "live_confirmation_policy", "LEGACY") != "LEGACY":
        if confirmation_audit is None or confirmation_audit.get("health_error"):
            alerts.append({"severity": "warning", "code": "CONFIRMATION_AUDIT_UNAVAILABLE"})
        else:
            for field, code in (("errors", "CONFIRMATION_AUDIT_ERROR"),
                                ("dropped", "CONFIRMATION_AUDIT_DROPPED")):
                if confirmation_audit.get(field, 0):
                    alerts.append({"severity": "warning", "code": code,
                                   "count": confirmation_audit[field]})
            if not confirmation_audit.get("running"):
                alerts.append({"severity": "warning", "code": "CONFIRMATION_AUDIT_STOPPED"})
            if confirmation_audit.get("queue_depth", 0) >= max(
                    1, confirmation_audit.get("queue_capacity", 1024) * .8):
                alerts.append({"severity": "warning", "code": "CONFIRMATION_AUDIT_BACKLOG"})
    if not state.startup_ready:
        alerts.append({"severity": "critical", "code": "NOT_READY", "message": state.readiness_reason})
    if uncovered:
        alerts.append({"severity": "critical", "code": "STOP_UNCOVERED", "symbols": uncovered})
    if manual_hold.get('ok') and 0 <= now-float(manual_hold.get('ts') or 0) <= 60:
        manual_uncovered = [item.get('symbol') for item in manual_hold.get('items', [])
                            if item.get('status') == 'position' and not item.get('has_stop_order')
                            and not item.get('orders_error')]
        if manual_uncovered:
            alerts.append(dict(severity='warning', code='MANUAL_STOP_UNCOVERED',
                               symbols=manual_uncovered))
    if int(oms_metrics.get("unresolved") or 0) > 0:
        alerts.append({"severity": "critical", "code": "OMS_UNRESOLVED", "count": oms_metrics["unresolved"]})
    if int(oms_metrics.get("active_blocker_count") or 0) > 0:
        alerts.append({
            "severity": "critical", "code": "OMS_BLOCKED",
            "count": oms_metrics["active_blocker_count"],
            "orders": oms_metrics.get("active_blockers") or [],
        })
    if int(oms_metrics.get("pending_fill_adoptions") or 0) > 0:
        alerts.append({
            "severity": "critical", "code": "OMS_FILL_ADOPTION_PENDING",
            "count": oms_metrics["pending_fill_adoptions"],
        })
    if radar_age is not None and radar_age > 30:
        alerts.append({"severity": "warning", "code": "RADAR_STALE", "age_sec": round(radar_age, 1)})
    if engine_stale:
        alerts.append({"severity": "warning", "code": "ENGINE_STALE", "age_sec": round(max(engine_ages), 1)})
    if not bool(getattr(state, "market_feed_ok", True)):
        alerts.append({
            "severity": "critical",
            "code": "MARKET_FEED_DOWN",
            "reason": getattr(state, "market_feed_reason", "") or "公共行情未就绪",
        })
    stale_feed_symbols = sorted(
        getattr(state, "market_feed_stale_symbols", None) or ()
    )
    if stale_feed_symbols:
        alerts.append({
            "severity": "warning",
            "code": "MARKET_FEED_SHARD_STALE",
            "count": len(stale_feed_symbols),
            "symbols": stale_feed_symbols[:12],
        })
    ws_transport = {}
    for role, exchange in (getattr(state, "ws_exchanges", None) or {}).items():
        if exchange is None:
            continue
        try:
            ws_transport[str(role)] = exchange_ws_health(exchange)
        except Exception as exc:
            ws_transport[str(role)] = {"error": f"{type(exc).__name__}: {exc}"}
    ws_transport["unsubscribe"] = dict(
        getattr(state, "ws_unsubscribe_metrics", None) or {}
    )
    feed = getattr(state, "trade_feed", None)
    if feed is not None and hasattr(feed, "health"):
        try:
            ws_transport["trade_feed"] = feed.health()
        except Exception as exc:
            ws_transport["trade_feed"] = {"error": f"{type(exc).__name__}: {exc}"}
    return {
        "ts": now,
        "pid": os.getpid(),
        "paper_trading_enabled": bool(cfg.paper_trading_enabled),
        "dry_run": bool(cfg.paper_trading_enabled),
        "manual_entry_paused": bool(state.manual_entry_paused),
        "paused": bool(state.manual_entry_paused),
        "startup_ready": bool(state.startup_ready),
        "trading_ready": bool(state.startup_ready),
        "readiness_reason": state.readiness_reason or "",
        "market_feed_ok": bool(getattr(state, "market_feed_ok", True)),
        "market_feed_reason": getattr(state, "market_feed_reason", "") or "",
        "market_feed_stale_symbols": sorted(
            getattr(state, "market_feed_stale_symbols", None) or ()
        ),
        "btc_pct_24h": float(state.btc_pct_change_24h or 0),
        "btc_realtime_drop": float(state.btc_realtime_drop or 0),
        "regime": dict(state.market_regime or {}),
        "breadth": _breadth_snapshot(state, cfg, now),
        "liquidation_stream": _liquidation_stream_health(state, now),
        "radar_active": bool(state.radar_active),
        "radar_coin_count": int(state.radar_coin_count or 0),
        "radar_alerts": int(state.radar_alerts or 0),
        "radar_last_alert": state.radar_last_alert or "",
        "data_freshness": {
            "radar_age_sec": round(radar_age, 1) if radar_age is not None else None,
            "engine_oldest_age_sec": round(max(engine_ages), 1) if engine_ages else None,
            "engine_freshest_age_sec": round(min(engine_ages), 1) if engine_ages else None,
        },
        "ws_transport": ws_transport,
        "r45_entry_source": getattr(cfg, "live_r45_entry_source", "legacy"),
        "radar_fourth_shadow": (
            state.radar_fourth_shadow.status()
            if getattr(state, "radar_fourth_shadow", None) is not None
            else {"mode": "off"}
        ),
        "event_loop": dict(getattr(state, "event_loop_health", None) or {}),
        "memory_maintenance": (state.memory_maintenance.health()
                               if getattr(state, 'memory_maintenance', None) is not None else None),
        "data_eligibility": {
            "symbols": dict(state.data_eligibility_by_symbol or {}),
            "mismatch_count": int(state.data_eligibility_mismatch_count or 0),
        },
        "research_microstructure": microstructure_health,
        "research_wall_ledger": wall_ledger_health,
        "research_writer": research_writer_health,
        "research_path_writer": path_writer_health,
        "research_path_archival": getattr(state, 'research_path_archival', None),
        "queues": {
            "r45_signals": state.signal_queue.qsize(),
            "r45_pending_open": len(state.pending_open_symbols),
            "r45_strict_inflight": len(state.strict_signal_inflight),
            "r45_open_tasks": len(state.entry_open_owners),
            "background_tasks": len(state.background_tasks),
            "paper_shadow_queue": (
                state.paper_shadow_queue.qsize()
                if getattr(state, "paper_shadow_queue", None) is not None else 0
            ),
        },
        "live_micro": (build_live_micro_album(state) if live_micro_album is None else live_micro_album),
        "manual_hold": manual_hold,
        "oms": oms_metrics,
        "runtime_versions": _runtime_versions_for_cockpit(cfg),
        "confirmation_filter": {
            "policy": getattr(cfg, "live_confirmation_policy", "LEGACY"),
            "enabled": bool(getattr(cfg, "live_confirmation_filter_enabled", True))
                       and getattr(cfg, "live_confirmation_policy", "LEGACY") != "LEGACY",
            "health": (state.entry_opt_filter.health()
                       if getattr(state, "entry_opt_filter", None) is not None else None),
            "audit": confirmation_audit,
            "inputs": confirmation_inputs,
            "evaluation": confirmation_evaluation,
        },
        "alerts": alerts,
        "dual_pool": bool(getattr(cfg, "dual_pool_enabled", False)),
        "warmup_size": int(getattr(cfg, "warmup_size", 35)),
        "crash_size": int(getattr(cfg, "crash_size", 15)),
        "watchlist_size": int(cfg.watchlist_size),
        "watchlist": list(state.watchlist),
        "warmup": warmup,
        "crash": crash,
        "pool_effective_config": pool_effective_config,
        "pool_shadow": pool_shadow,
        "shadow_elastic": shadow_elastic,
        "positions": positions,
        "sl_coverage": {"ok": sl_ok, "total": n_pos},
        "risk": {
            "position_count": n_pos,
            "max_positions": int(cfg.max_positions),
            "total_notional": sum(p["notional"] for p in positions),
            "total_margin": sum(p["margin"] for p in positions),
            "worst_loss_usdt": worst_total,
            "daily_realized": float(state.daily_realized_pnl or 0),
            "daily_unrealized": sum(p["pnl_usdt"] for p in positions),
            "daily_win": int(state.daily_win_count or 0),
            "daily_total": int(state.daily_total_count or 0),
            "daily_loss_count": int(state.daily_loss_count or 0),
            "loss_streak": dict(state.loss_streak or {}),
            "cb_until": dict(state.cb_until or {}),
            "hard_cd_until": dict(state.hard_cd_until or {}),
            "post_hs_until": dict(state.post_hs_until or {}),
            "portfolio": portfolio_risk,
        },
        "healthy": bool(
            state.startup_ready
            and not confirmation_attention
            and bool(getattr(state, "market_feed_ok", True))
            and not state.manual_entry_paused
            and (n_pos == 0 or sl_ok == n_pos)
            and int(oms_metrics.get("unresolved") or 0) == 0
            and int(oms_metrics.get("active_blocker_count") or 0) == 0
            and int(oms_metrics.get("pending_fill_adoptions") or 0) == 0
            and not (radar_age is not None and radar_age > 30)
            and not engine_stale
        ),
    }


def write_snapshot(snap: dict) -> None:
    os.makedirs(os.path.dirname(_SNAP_PATH), exist_ok=True)
    with open(_SNAP_TMP, "w") as f:
        json.dump(snap, f, ensure_ascii=False, default=str)
    os.replace(_SNAP_TMP, _SNAP_PATH)


def read_live_album(db_path: str, frozen_state, writer_health: dict) -> dict:
    from core.research_reader import ResearchAlbumReader
    started = time.time()
    with ResearchAlbumReader(db_path, writer_health) as reader:
        album = _build_live_micro_album(state=frozen_state, paper_store=reader)
    album.update(snapshot_ts_s=started, snapshot_error="", snapshot_duration_ms=round((time.time()-started)*1000, 1))
    return album


async def collect_live_album(state) -> dict:
    """在事件循环复制少量内存状态；数据库统计使用独立只读连接。"""
    store = getattr(state, "research_store", None)
    if store is None or not getattr(store, "db_path", None):
        raise RuntimeError("research store unavailable for live micro album")
    position_fields = (
        "candidate_id", "symbol", "entry_price", "current_price", "unrealized_pnl_pct",
        "total_cost_usdt", "effective_leverage", "impact_score_A", "b_final", "opened_at", "trailing_active",
    )
    frozen_paths = {}
    for cid, track in list((getattr(state, "live_micro_paths", None) or {}).items()):
        frozen_paths[cid] = copy.deepcopy(track)
        await asyncio.sleep(0)
    frozen = SimpleNamespace(
        live_micro_paths=frozen_paths,
        positions={key: SimpleNamespace(**{name: getattr(pos, name, None) for name in position_fields})
                   for key, pos in (getattr(state, "positions", None) or {}).items()},
    )
    health = store.health() if hasattr(store, "health") else {}
    return await asyncio.to_thread(read_live_album, store.db_path, frozen, health)


# ponytail: 相册全表统计在百万条 1 秒 K 上要数秒。快照仍 5 秒写一次，统计 60 秒才重算。升级路径：写入时累加，不要再扫全表。
_ALBUM_REFRESH_S = 60.0


async def live_album_loop(state, cfg) -> None:
    """Only an open album page requests heavy research reads; failures back off."""
    from core.album_cache import album_requested, album_summary, read_album, write_album
    directory = os.path.dirname(_SNAP_PATH)
    cached = await asyncio.to_thread(read_album, directory)
    state.live_micro_album_summary = album_summary(cached or {
        'book_source': 'live', 'snapshot_ts_s': None, 'snapshot_error': 'not_requested'})
    next_attempt = 0.0
    retry_s = 15.0
    while True:
        now = time.time()
        if now >= next_attempt and album_requested(directory, now=now):
            try:
                album = await collect_live_album(state)
                await asyncio.to_thread(write_album, directory, album)
                state.live_micro_album_summary = album_summary(album)
                next_attempt = time.time() + _ALBUM_REFRESH_S
                retry_s = 15.0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                state.live_micro_album_summary = {
                    **state.live_micro_album_summary, 'snapshot_error': str(exc)}
                next_attempt = time.time() + retry_s
                retry_s = min(retry_s * 2, 300.0)
                log.warning('按需相册刷新失败，保留上次结果并退避重试: %s', exc)
        await asyncio.sleep(2)


async def cockpit_loop(state: "AppState", cfg: "Config") -> None:
    """快照每 5 秒。微观相册的全表统计按 _ALBUM_REFRESH_S，避免把 CPU 打满。"""
    log.info(f"cockpit 快照服务启动 → {_SNAP_PATH}")
    while True:
        try:
            album = getattr(state, 'live_micro_album_summary', None) or {
                'storage': 'separate_v1', 'book_source': 'live',
                'snapshot_ts_s': None, 'snapshot_error': 'not_requested'}
            snap = build_snapshot(state, cfg, live_micro_album=album)
            await asyncio.to_thread(write_snapshot, snap)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning(f"cockpit 快照写入失败: {e}")
        await asyncio.sleep(5)
