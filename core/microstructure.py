"""R45 微观研究采集。

该模块只做研究观测：实际池复用 Engine 已接收的成交；影子独有币只订阅成交并
维护固定长度的 1 秒桶。它不创建 CoinEngine、不计算 V4/V5、不写 signal_queue。
所有持久化都在后台批量执行，实时成交回调只更新有界内存。
"""
from __future__ import annotations

import asyncio
import json
import math
import os
import shutil
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Optional

from services.logger import get_logger
from core.http_transport import (
    abandon_cancelled_tasks, discard_unused_stream_caches,
    is_stream_subscription_limit_error, prepare_trade_lifecycle,
    reconnect_delay_s, safe_unwatch_trades, watch_trades_with_lifecycle,
)
from core.research import config_hash as research_config_hash

log = get_logger("microstructure-research")

_WINDOWS: tuple[tuple[int, str], ...] = (
    (1, "1s"),
    (5, "5s"),
    (60, "60s"),
    (300, "300s"),
)
_FEATURE_VERSION = "microstructure_v2"   # v2: 加逐笔分位(大单vs碎单) + 亚秒 snapback
_DIST_WINDOWS: tuple[int, ...] = (5, 60)  # 逐笔分布只在 flush 相关窗口算
_HIRES_MS = 60_000       # side_flip_count_60s 必须真的覆盖 60 秒
_HIRES_MAXLEN = 3000     # 亚秒环最大条数（有界内存）
_TOPK = 5                # 每桶每侧保留最大 K 笔（估 top-K 占比/极值）
_EVENT_DEDUPE_S = 5.0
_FLUSH_INTERVAL_S = 5.0
_RETENTION_CHECK_INTERVAL_S = 86_400.0
_MIN_FREE_DISK_BYTES = 5 * 1024 * 1024 * 1024
_BASELINE_FRAME_INTERVAL_S = 120
_ACTIVE_FRAME_INTERVAL_S = 10
_PAPER_BAR_RETENTION_S = 30 * 86_400
# 开仓 episode 的 1 秒路径原本固定录 300 秒就停，而真钱单中位持仓 1.76 小时、
# P90 是 15 小时——出场策略（越赚越亏、小赚平成亏）根本没法离线回放验证。
# 持仓期间把窗口往前滚，平仓后再多录一分钟收尾。
# 上限 24h：实测 152 笔/月的分布下覆盖 96% 的单子，30 天留存稳态约 641MiB
# （库上限 4GiB）。若日后体积吃紧，把 600 秒之后降到 5 秒一根可省 5 倍。
_PAPER_OPEN_EPISODE_MAX_S = 24 * 3600.0
_PAPER_OPEN_EPISODE_TAIL_S = 60.0


@dataclass(slots=True)
class TradeBucket:
    """单个事件时间秒桶；不保留原始逐笔。"""

    start_ts_s: int
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    aggressive_buy_notional_usdt: float = 0.0
    aggressive_sell_notional_usdt: float = 0.0
    # 基础币数量（张数）；
    # 避免同一币种自己跟自己历史比时被价格趋势(尤其持续下跌)系统性污染比值。
    aggressive_buy_qty: float = 0.0
    aggressive_sell_qty: float = 0.0
    trade_count: int = 0
    first_event_ts_ms: int = 0
    last_event_ts_ms: int = 0
    max_gap_ms: int = 0
    # v2: 逐笔分布（大单 vs 碎单）
    buy_trade_count: int = 0
    sell_trade_count: int = 0
    buy_top_notionals: list = field(default_factory=list)   # 本桶买侧最大 K 笔（降序）
    sell_top_notionals: list = field(default_factory=list)  # 本桶卖侧最大 K 笔（降序）

    @staticmethod
    def _push_topk(arr: list, val: float) -> None:
        """维护降序 top-K（K=_TOPK），O(K)。"""
        if len(arr) < _TOPK:
            arr.append(val)
            arr.sort(reverse=True)
        elif val > arr[-1]:
            arr[-1] = val
            arr.sort(reverse=True)

    def add(self, *, event_ts_ms: int, price: float, notional_usdt: float,
            side: str, gap_ms: int, qty: float = 0.0) -> None:
        if self.trade_count == 0:
            self.open_price = self.high_price = self.low_price = self.close_price = price
            self.first_event_ts_ms = event_ts_ms
        else:
            self.high_price = max(self.high_price, price)
            self.low_price = min(self.low_price, price)
            self.close_price = price
        if side == "buy":
            self.aggressive_buy_notional_usdt += notional_usdt
            self.aggressive_buy_qty += qty
            self.buy_trade_count += 1
            self._push_topk(self.buy_top_notionals, notional_usdt)
        elif side == "sell":
            self.aggressive_sell_notional_usdt += notional_usdt
            self.aggressive_sell_qty += qty
            self.sell_trade_count += 1
            self._push_topk(self.sell_top_notionals, notional_usdt)
        self.trade_count += 1
        self.last_event_ts_ms = event_ts_ms
        self.max_gap_ms = max(self.max_gap_ms, max(0, gap_ms))


@dataclass
class SymbolMicrostructure:
    symbol: str
    pool_membership: str
    subscription_started_ts_s: float
    buckets: deque[TradeBucket] = field(default_factory=lambda: deque(maxlen=300))
    last_event_ts_ms: int = 0
    quality_invalid_until_ts_s: float = 0.0
    last_gap_reason: str = ""
    last_stream_gap_ts_s: float = 0.0
    stream_connected: bool = True
    out_of_order_count: int = 0
    duplicate_count: int = 0
    discovery_id: str = ""
    candidate_id: str = ""
    pool_source: str = ""
    seen_trade_keys: set[tuple] = field(default_factory=set)
    seen_trade_order: deque[tuple] = field(default_factory=deque)
    # v2: 亚秒价格环 (event_ts_ms, price)，用于 snapback/reclaim
    hires: deque = field(default_factory=lambda: deque(maxlen=_HIRES_MAXLEN))

    def reset_after_gap(self, reason: str, now_s: float) -> None:
        self.buckets.clear()
        self.hires.clear()
        self.last_event_ts_ms = 0
        self.subscription_started_ts_s = now_s
        self.quality_invalid_until_ts_s = now_s + 300.0
        self.last_gap_reason = reason or "stream_gap"
        self.last_stream_gap_ts_s = now_s
        self.stream_connected = False
        self.seen_trade_keys.clear()
        self.seen_trade_order.clear()


class MicrostructureResearchObserver:
    """固定内存、fail-open 的成交微观观测器。"""

    def __init__(self, state, cfg, store=None) -> None:
        self.state = state
        self.cfg = cfg
        self.store = store
        self.series: dict[str, SymbolMicrostructure] = {}
        self.shadow_tasks: dict[str, asyncio.Task] = {}
        self._shadow_exchange = None
        self.periodic_pending: dict[str, dict] = {}
        self.event_pending: deque[dict] = deque()
        self.last_event_frame_ts: dict[tuple[str, str], float] = {}
        self.last_periodic_capture_ts_s = 0.0
        self.last_periodic_capture_by_symbol: dict[str, float] = {}
        self.last_flush_ts_s = 0.0
        self.last_retention_ts_s = 0.0
        self.last_storage_guard_ts_s = 0.0
        self.observed_membership: dict[str, str] = {}
        self.started_ts_s = time.time()
        self.frames_written = 0
        self.paper_bar_rows_enqueued = 0
        self.paper_episode_write_failures = 0
        self.paper_episodes: dict[str, dict] = {}
        self.paper_episode_recovered = 0
        self.paper_episode_completed = 0
        self.paper_reject_outcomes_written = 0
        self.periodic_frames_coalesced = 0
        self.event_frames_dropped = 0
        self.trade_events_ingested = 0
        self.trade_events_dropped = 0
        self.trade_events_drop_reasons = dict(duplicate=0, out_of_order=0, invalid=0, exception=0)
        self.write_failures = 0
        self.shadow_reconnects = 0
        self.shadow_unsubscribe_ok = 0
        self.shadow_unsubscribe_failed = 0
        self.last_write_duration_ms = 0.0
        self.last_error = ""
        self.periodic_persistence_paused = False
        self.periodic_pause_reason = ""
        self.all_persistence_paused = False
        self.all_pause_reason = ""
        self.running = False
        self._restore_paper_episodes()
    @property
    def enabled(self) -> bool:
        return bool(
            getattr(self.cfg, "research_telemetry_enabled", False)
            and getattr(self.cfg, "research_microstructure_enabled", False)
            and self.store is not None
        )

    def _ensure_series(self, symbol: str, pool_membership: str) -> SymbolMicrostructure:
        item = self.series.get(symbol)
        if item is None:
            item = SymbolMicrostructure(
                symbol=symbol,
                pool_membership=pool_membership,
                subscription_started_ts_s=time.time(),
            )
            self.series[symbol] = item
        else:
            item.pool_membership = pool_membership
        return item

    @staticmethod
    def _trade_key(trade: dict) -> tuple:
        trade_id = trade.get("id")
        if trade_id not in (None, ""):
            return ("id", str(trade_id))
        return (
            "raw", trade.get("timestamp"), trade.get("price"),
            trade.get("amount"), trade.get("side"),
        )

    def ingest_trade(self, symbol: str, trade: dict, *,
                     pool_membership: str = "actual",
                     deduplicate: bool = False) -> bool:
        """O(1) 内存更新；从不等待或写数据库。"""
        if not self.enabled:
            return False
        try:
            event_ts_ms = int(float(trade.get("timestamp") or 0))
            price = float(trade.get("price") or 0)
            amount = float(trade.get("amount") or 0)
            side = str(trade.get("side") or "").lower()
            if event_ts_ms <= 0 or not math.isfinite(price) or not math.isfinite(amount) or price <= 0 or amount < 0:
                self.trade_events_dropped += 1
                self.trade_events_drop_reasons["invalid"] += 1
                return False

            item = self._ensure_series(symbol, pool_membership)
            item.stream_connected = True
            if deduplicate:
                key = self._trade_key(trade)
                if key in item.seen_trade_keys:
                    item.duplicate_count += 1
                    self.trade_events_dropped += 1
                    self.trade_events_drop_reasons["duplicate"] += 1
                    return False
                if len(item.seen_trade_order) >= 3000:
                    old = item.seen_trade_order.popleft()
                    item.seen_trade_keys.discard(old)
                item.seen_trade_order.append(key)
                item.seen_trade_keys.add(key)

            if item.last_event_ts_ms and event_ts_ms < item.last_event_ts_ms:
                item.out_of_order_count += 1
                item.quality_invalid_until_ts_s = max(
                    item.quality_invalid_until_ts_s, time.time() + 300.0
                )
                item.last_gap_reason = "out_of_order"
                self.trade_events_dropped += 1
                self.trade_events_drop_reasons["out_of_order"] += 1
                return False

            event_sec = event_ts_ms // 1000
            gap_ms = event_ts_ms - item.last_event_ts_ms if item.last_event_ts_ms else 0
            if not item.buckets or item.buckets[-1].start_ts_s != event_sec:
                item.buckets.append(TradeBucket(
                    start_ts_s=event_sec,
                    open_price=price,
                    high_price=price,
                    low_price=price,
                    close_price=price,
                ))
            bucket = item.buckets[-1]
            bucket.add(
                event_ts_ms=event_ts_ms,
                price=price,
                notional_usdt=price * amount,
                side=side,
                gap_ms=gap_ms,
                qty=amount,
            )
            item.last_event_ts_ms = event_ts_ms
            cutoff_sec = event_sec - 299
            while item.buckets and item.buckets[0].start_ts_s < cutoff_sec:
                item.buckets.popleft()
            # v2: 亚秒环（有界；按时间裁剪最近 _HIRES_MS）
            # (event_ts_ms, price, side, notional_usdt) —— side/notional 供亚秒 delta 用
            item.hires.append((event_ts_ms, price, side, price * amount))
            hires_cutoff = event_ts_ms - _HIRES_MS
            while item.hires and item.hires[0][0] < hires_cutoff:
                item.hires.popleft()
            self.trade_events_ingested += 1
            return True
        except Exception as exc:
            self.trade_events_dropped += 1
            self.trade_events_drop_reasons["exception"] += 1
            self.last_error = f"ingest:{exc}"
            return False

    def mark_stream_gap(self, symbol: str, reason: str = "stream_gap") -> None:
        if not self.enabled:
            return
        item = self._ensure_series(
            symbol, "actual" if symbol in set(self.state.watchlist) else "shadow_only"
        )
        item.reset_after_gap(reason, time.time())
        self.capture_event(symbol, "stream_gap")

    def _window_metrics(self, item: SymbolMicrostructure, seconds: int,
                        now_s: float) -> tuple[dict, bool]:
        empty = {
            "price_change_ratio": None,
            "high_price": None,
            "low_price": None,
            "aggressive_buy_notional_usdt": 0.0,
            "aggressive_sell_notional_usdt": 0.0,
            "aggressive_buy_ratio": None,
            "cvd_notional_usdt": 0.0,
            "aggressive_flow_imbalance_ratio": None,
            "trade_count": 0,
            "event_coverage_ms": 0,
        }
        subscription_age_s = max(0.0, now_s - item.subscription_started_ts_s)
        transport_valid = (
            item.stream_connected
            and subscription_age_s >= seconds
            and now_s >= item.quality_invalid_until_ts_s
        )
        if not item.buckets or item.last_event_ts_ms <= 0:
            return empty, transport_valid
        end_sec = item.last_event_ts_ms // 1000
        cutoff = end_sec - seconds + 1
        buckets = [b for b in item.buckets if b.start_ts_s >= cutoff]
        if not buckets:
            return empty, False
        buy = sum(b.aggressive_buy_notional_usdt for b in buckets)
        sell = sum(b.aggressive_sell_notional_usdt for b in buckets)
        total = buy + sell
        first = buckets[0]
        last = buckets[-1]
        open_price = first.open_price
        close_price = last.close_price
        valid = transport_valid
        return {
            "price_change_ratio": (
                (close_price - open_price) / open_price if open_price > 0 else None
            ),
            "high_price": max(b.high_price for b in buckets),
            "low_price": min(b.low_price for b in buckets),
            "aggressive_buy_notional_usdt": buy,
            "aggressive_sell_notional_usdt": sell,
            "aggressive_buy_ratio": buy / total if total > 0 else None,
            "cvd_notional_usdt": buy - sell,
            "aggressive_flow_imbalance_ratio": (
                (buy - sell) / total if total > 0 else None
            ),
            "trade_count": sum(b.trade_count for b in buckets),
            "event_coverage_ms": max(
                0, last.last_event_ts_ms - first.first_event_ts_ms
            ),
        }, valid

    def _distribution_metrics(self, item: SymbolMicrostructure,
                              seconds: int) -> dict:
        """v2: 逐笔分布（大单 vs 碎单）。空窗返回 None/0。

        买侧与卖侧对称：接盘是几笔大单在扫，还是一堆碎单在接，两者含义不同。
        """
        empty = {
            "sell_trade_count": 0, "buy_trade_count": 0,
            "sell_max_notional": None, "sell_top5_share": None,
            "buy_max_notional": None, "buy_top5_share": None,
        }
        if not item.buckets or item.last_event_ts_ms <= 0:
            return empty
        end_sec = item.last_event_ts_ms // 1000
        cutoff = end_sec - seconds + 1
        buckets = [b for b in item.buckets if b.start_ts_s >= cutoff]
        if not buckets:
            return empty
        sell_cnt = sum(b.sell_trade_count for b in buckets)
        buy_cnt = sum(b.buy_trade_count for b in buckets)
        sell_total = sum(b.aggressive_sell_notional_usdt for b in buckets)
        buy_total = sum(b.aggressive_buy_notional_usdt for b in buckets)

        def _side_topk(attr: str, total: float) -> tuple[Optional[float], Optional[float]]:
            # 合并各桶 top-K，取全窗 top-5
            merged: list[float] = []
            for b in buckets:
                merged.extend(getattr(b, attr))
            merged.sort(reverse=True)
            top1 = merged[0] if merged else None
            share = (sum(merged[:_TOPK]) / total) if total > 0 else None
            return top1, share

        sell_max, sell_top5_share = _side_topk("sell_top_notionals", sell_total)
        buy_max, buy_top5_share = _side_topk("buy_top_notionals", buy_total)
        return {
            "sell_trade_count": sell_cnt,
            "buy_trade_count": buy_cnt,
            "sell_max_notional": sell_max,
            "sell_top5_share": sell_top5_share,
            "buy_max_notional": buy_max,
            "buy_top5_share": buy_top5_share,
        }

    def _hires_reclaim(self, item: SymbolMicrostructure) -> dict:
        """v2: 亚秒 snapback。取最近 3 秒内的最低点，算其后的最大收回幅度。"""
        empty = {"reclaim_3s_ratio": None, "reclaim_hires_low": None}
        h = item.hires
        if not h:
            return empty
        now_ms = item.last_event_ts_ms
        w3 = []
        # ingest_trade rejects out-of-order events; stop at the first old trade.
        for t, p, _s, _n in reversed(h):
            if t < now_ms - 3000:
                break
            if p > 0:
                w3.append((t, p))
        w3.reverse()  # Keep earliest-low tie handling identical to the old scan.
        if len(w3) < 2:
            return empty
        low_i = min(range(len(w3)), key=lambda i: w3[i][1])
        low_p = w3[low_i][1]
        max_after = max((p for _, p in w3[low_i:]), default=low_p)
        reclaim = (max_after - low_p) / low_p if low_p > 0 else None
        return {"reclaim_3s_ratio": reclaim, "reclaim_hires_low": low_p}

    def _context(self, symbol: str) -> tuple[str, str, str, str]:
        discovery = self.state.pool_discovery_meta.get(symbol) or {}
        item = self.series.get(symbol)
        discovery_id = str(
            discovery.get("discovery_id")
            or self.state.research_discovery_ids.get(symbol, "")
            or (item.discovery_id if item else "")
        )
        candidate_id = str(self.state.research_candidate_ids.get(symbol, ""))
        pool_source = str(
            discovery.get("source") or (item.pool_source if item else "")
        )
        if symbol in set(self.state.watchlist):
            membership = "actual"
        elif symbol in set(self.state.shadow_elastic_watchlist):
            membership = "shadow_only"
        else:
            membership = item.pool_membership if item else "shadow_only"
        if item is not None:
            item.discovery_id = discovery_id
            item.candidate_id = candidate_id
            item.pool_source = pool_source
        return discovery_id, candidate_id, pool_source, membership

    def build_frame(self, symbol: str, frame_reason: str,
                    *, recorded_ts_s: Optional[float] = None) -> dict:
        now_s = float(recorded_ts_s if recorded_ts_s is not None else time.time())
        discovery_id, candidate_id, pool_source, membership = self._context(symbol)
        item = self._ensure_series(symbol, membership)
        engine = self.state.engine_states.get(symbol)
        engine_status = getattr(engine, "status", None)
        if hasattr(engine_status, "name"):
            engine_stage = str(engine_status.name).lower()
        elif engine_status:
            engine_stage = str(engine_status)
        else:
            engine_stage = "shadow_only" if membership == "shadow_only" else "idle"

        frame = {
            "symbol": symbol,
            "discovery_id": discovery_id or None,
            "candidate_id": candidate_id or None,
            "pool_source": pool_source,
            "pool_membership": membership,
            "engine_stage": engine_stage,
            "frame_reason": frame_reason,
            "frame_end_ts_ms": int(item.last_event_ts_ms or now_s * 1000),
            "recorded_ts_s": now_s,
            "valid_windows_json": "{}",
            "input_valid": 0,
            "invalid_reason": "",
            "subscription_age_s": max(0.0, now_s - item.subscription_started_ts_s),
            "last_event_age_ms": (
                max(0, int(now_s * 1000) - item.last_event_ts_ms)
                if item.last_event_ts_ms else None
            ),
            "max_gap_ms": max((b.max_gap_ms for b in item.buckets), default=0),
            "stream_connected": int(bool(item.stream_connected)),
            "last_stream_gap_ts_s": float(item.last_stream_gap_ts_s or 0.0) or None,
            "feature_version": _FEATURE_VERSION,
        }
        valid_windows: dict[str, bool] = {}
        metrics_by_suffix: dict[str, dict] = {}
        for seconds, suffix in _WINDOWS:
            metrics, valid = self._window_metrics(item, seconds, now_s)
            metrics_by_suffix[suffix] = metrics
            valid_windows[suffix] = valid
            frame.update({
                f"price_change_{suffix}_ratio": metrics["price_change_ratio"],
                f"high_price_{suffix}": metrics["high_price"],
                f"low_price_{suffix}": metrics["low_price"],
                f"aggressive_buy_notional_{suffix}_usdt": metrics[
                    "aggressive_buy_notional_usdt"
                ],
                f"aggressive_sell_notional_{suffix}_usdt": metrics[
                    "aggressive_sell_notional_usdt"
                ],
                f"aggressive_buy_{suffix}_ratio": metrics[
                    "aggressive_buy_ratio"
                ],
                f"cvd_notional_{suffix}_usdt": metrics["cvd_notional_usdt"],
                f"aggressive_flow_imbalance_{suffix}_ratio": metrics[
                    "aggressive_flow_imbalance_ratio"
                ],
                f"trade_count_{suffix}": metrics["trade_count"],
                f"event_coverage_{suffix}_ms": metrics["event_coverage_ms"],
            })

        imbalance_60s = metrics_by_suffix["60s"]["aggressive_flow_imbalance_ratio"]
        imbalance_300s = metrics_by_suffix["300s"]["aggressive_flow_imbalance_ratio"]
        frame["sell_pressure_fading_60s_vs_300s_ratio"] = (
            imbalance_60s - imbalance_300s
            if imbalance_60s is not None and imbalance_300s is not None else None
        )
        # v2: 逐笔分布（大单 vs 碎单）— 只在 5s/60s 窗
        for seconds in _DIST_WINDOWS:
            suffix = f"{seconds}s"
            dist = self._distribution_metrics(item, seconds)
            frame[f"sell_trade_count_{suffix}"] = dist["sell_trade_count"]
            frame[f"buy_trade_count_{suffix}"] = dist["buy_trade_count"]
            frame[f"sell_max_notional_{suffix}_usdt"] = dist["sell_max_notional"]
            frame[f"sell_top5_share_{suffix}"] = dist["sell_top5_share"]
            frame[f"buy_max_notional_{suffix}_usdt"] = dist["buy_max_notional"]
            frame[f"buy_top5_share_{suffix}"] = dist["buy_top5_share"]
        # v2: 亚秒 snapback
        reclaim = self._hires_reclaim(item)
        frame["reclaim_3s_ratio"] = reclaim["reclaim_3s_ratio"]
        frame["valid_windows_json"] = json.dumps(valid_windows, separators=(",", ":"))
        frame["input_valid"] = int(valid_windows.get("300s", False))
        if not item.stream_connected or now_s < item.quality_invalid_until_ts_s:
            frame["invalid_reason"] = item.last_gap_reason or "quality_warmup"
        elif frame["subscription_age_s"] < 300:
            frame["invalid_reason"] = "warmup_300s"
        elif not item.last_event_ts_ms:
            frame["invalid_reason"] = "zero_trades"
        self._enrich_frame_p3(frame, symbol, engine)
        return frame

    def _enrich_frame_p3(self, frame: dict, symbol: str, engine) -> None:
        """P3：eligibility / trap 快照 / 可选盘口稀疏；失败不影响帧主字段。"""
        try:
            from core.shadow_abs import micro_eligibility_tier
            from core.shadow_dual_cfg import load_shadow_dual_config
            dual = load_shadow_dual_config()
            if not dual.micro_enrich_enabled:
                return
            frame["eligibility_tier"] = micro_eligibility_tier(
                input_valid=int(frame.get("input_valid") or 0),
                invalid_reason=str(frame.get("invalid_reason") or ""),
                subscription_age_s=frame.get("subscription_age_s"),
            )
            buy_r = frame.get("aggressive_buy_60s_ratio")
            trap_hit = 0
            trap_move = None
            if engine is not None and buy_r is not None:
                try:
                    anchor = float(getattr(engine, "anchor_price", 0) or 0)
                    # EngineState may be nested
                    if hasattr(engine, "anchor_price"):
                        anchor = float(engine.anchor_price or 0)
                    px = None
                    for key in ("high_price_1s", "low_price_1s"):
                        if frame.get(key):
                            px = float(frame[key])
                            break
                    if anchor > 0 and px is not None:
                        trap_move = (px - anchor) / anchor
                        cfg = self.cfg
                        if getattr(cfg, "trap_enabled", False):
                            if (float(buy_r) >= float(cfg.trap_effort_ratio)
                                    and trap_move <= float(cfg.trap_result_max)):
                                trap_hit = 1
                except Exception:
                    pass
            frame["trap_effort_buy_ratio"] = buy_r
            frame["trap_result_move"] = trap_move
            frame["trap_hit"] = trap_hit
            # 帧上不挂盘口；快照要盘口时按快照时刻走 atomic_paper_book_snapshot。
            obi = None
            frame["order_book_imbalance_top5_ratio"] = obi
            snap = {
                "eligibility_tier": frame.get("eligibility_tier"),
                "input_valid": frame.get("input_valid"),
                "invalid_reason": frame.get("invalid_reason"),
                "sell_fade": frame.get("sell_pressure_fading_60s_vs_300s_ratio"),
                "reclaim_3s": frame.get("reclaim_3s_ratio"),
                "buy_60s": buy_r,
                "obi": obi,
            }
            frame["feature_snapshot_json"] = json.dumps(
                snap, ensure_ascii=False, separators=(",", ":"),
            )
        except Exception:
            frame.setdefault("eligibility_tier", "degraded")
            frame.setdefault("trap_hit", 0)

    def capture_event(self, symbol: str, frame_reason: str) -> None:
        if not self.enabled or self.all_persistence_paused:
            return
        now_s = time.time()
        key = (symbol, frame_reason)
        if now_s - self.last_event_frame_ts.get(key, 0.0) < _EVENT_DEDUPE_S:
            return
        self.last_event_frame_ts[key] = now_s
        frame = self.build_frame(symbol, frame_reason, recorded_ts_s=now_s)
        max_events = 1000
        if len(self.event_pending) >= max_events:
            self.event_pending.popleft()
            self.event_frames_dropped += 1
        self.event_pending.append(frame)

    def capture_periodic(self, symbol: str) -> None:
        if not self.enabled or self.periodic_persistence_paused:
            return
        if not getattr(self.cfg, "research_microstructure_periodic_enabled", True):
            return
        if symbol in self.periodic_pending:
            self.periodic_frames_coalesced += 1
        self.periodic_pending[symbol] = self.build_frame(symbol, "periodic")

    @staticmethod
    def _paper_bar_row(item: SymbolMicrostructure, bucket: TradeBucket, episode: dict) -> dict:
        return {
            "event_id": str(episode.get("event_id") or ""),
            "candidate_id": str(episode.get("candidate_id") or ""),
            "discovery_id": str(episode.get("discovery_id") or ""),
            "symbol": item.symbol,
            "episode_kind": str(episode.get("episode_kind") or ""),
            "episode_event_ts_s": float(episode.get("event_ts_s") or 0.0),
            "bucket_ts_s": int(bucket.start_ts_s),
            "open_price": float(bucket.open_price),
            "high_price": float(bucket.high_price),
            "low_price": float(bucket.low_price),
            "close_price": float(bucket.close_price),
            "aggressive_buy_notional_usdt": float(bucket.aggressive_buy_notional_usdt),
            "aggressive_sell_notional_usdt": float(bucket.aggressive_sell_notional_usdt),
            "aggressive_buy_qty": float(bucket.aggressive_buy_qty),
            "aggressive_sell_qty": float(bucket.aggressive_sell_qty),
            "trade_count": int(bucket.trade_count),
            "buy_trade_count": int(bucket.buy_trade_count),
            "sell_trade_count": int(bucket.sell_trade_count),
            "buy_top5_notional_usdt": sum(bucket.buy_top_notionals[:5]) or None,
            "sell_top5_notional_usdt": sum(bucket.sell_top_notionals[:5]) or None,
            "buy_max_notional_usdt": bucket.buy_top_notionals[0] if bucket.buy_top_notionals else None,
            "sell_max_notional_usdt": bucket.sell_top_notionals[0] if bucket.sell_top_notionals else None,
            "first_event_ts_ms": int(bucket.first_event_ts_ms or 0) or None,
            "last_event_ts_ms": int(bucket.last_event_ts_ms or 0) or None,
            "max_gap_ms": int(bucket.max_gap_ms or 0),
            "has_trade": 1,
            "feed_status": "connected",
            "stream_gap_flag": 0,
            "source_feature_version": _FEATURE_VERSION,
            "recorded_ts_s": time.time(),
        }

    @staticmethod
    def _paper_empty_bar_row(
        item: SymbolMicrostructure | None,
        bucket_ts_s: int,
        episode: dict,
        *,
        previous_close: float | None,
    ) -> dict:
        subscription_started = (
            float(item.subscription_started_ts_s) if item is not None else float("inf")
        )
        invalid_until = (
            float(item.quality_invalid_until_ts_s) if item is not None else float("inf")
        )
        if item is None or bucket_ts_s < int(subscription_started):
            feed_status = "unobserved"
        elif bucket_ts_s < int(math.ceil(invalid_until)):
            feed_status = "disconnected"
        else:
            feed_status = "connected"
        fallback = float(previous_close or episode.get("reference_price") or 0.0)
        return {
            "event_id": str(episode.get("event_id") or ""),
            "candidate_id": str(episode.get("candidate_id") or ""),
            "discovery_id": str(episode.get("discovery_id") or ""),
            "symbol": str(episode.get("symbol") or ""),
            "episode_kind": str(episode.get("episode_kind") or ""),
            "episode_event_ts_s": float(episode.get("event_ts_s") or 0.0),
            "bucket_ts_s": int(bucket_ts_s),
            "open_price": fallback,
            "high_price": fallback,
            "low_price": fallback,
            "close_price": fallback,
            "aggressive_buy_notional_usdt": 0.0,
            "aggressive_sell_notional_usdt": 0.0,
            "aggressive_buy_qty": 0.0,
            "aggressive_sell_qty": 0.0,
            "trade_count": 0,
            "buy_trade_count": 0,
            "sell_trade_count": 0,
            "buy_top5_notional_usdt": None,
            "sell_top5_notional_usdt": None,
            "buy_max_notional_usdt": None,
            "sell_max_notional_usdt": None,
            "first_event_ts_ms": None,
            "last_event_ts_ms": None,
            "max_gap_ms": 0,
            "has_trade": 0,
            "feed_status": feed_status,
            "stream_gap_flag": int(feed_status == "disconnected"),
            "source_feature_version": _FEATURE_VERSION,
            "recorded_ts_s": time.time(),
        }

    def _paper_rows_for_range(
        self,
        item: SymbolMicrostructure | None,
        episode: dict,
        lower: int,
        upper: int,
    ) -> list[dict]:
        if upper < lower:
            return []
        buckets = {
            int(bucket.start_ts_s): bucket
            for bucket in (item.buckets if item is not None else ())
            if lower <= int(bucket.start_ts_s) <= upper
        }
        previous_close: float | None = None
        if item is not None:
            prior = [b for b in item.buckets if int(b.start_ts_s) < lower]
            if prior:
                previous_close = float(prior[-1].close_price)
        rows: list[dict] = []
        for bucket_ts_s in range(int(lower), int(upper) + 1):
            bucket = buckets.get(bucket_ts_s)
            if bucket is not None:
                row = self._paper_bar_row(item, bucket, episode)
                previous_close = float(bucket.close_price)
            else:
                row = self._paper_empty_bar_row(
                    item, bucket_ts_s, episode, previous_close=previous_close,
                )
            rows.append(row)
        return rows

    def _write_paper_bars(self, rows: list[dict]) -> None:
        if not rows or self.store is None or not hasattr(self.store, "record_paper_micro_bars"):
            return
        try:
            self.store.record_paper_micro_bars(rows)
            self.paper_bar_rows_enqueued += len(rows)
        except Exception as exc:
            self.paper_episode_write_failures += 1
            self.last_error = f"paper_bars:{exc}"

    @staticmethod
    def _episode_store_row(episode: dict) -> dict:
        event_ts = float(episode.get("event_ts_s") or 0.0)
        end_ts = int(float(episode.get("end_ts_s") or event_ts))
        return {
            "candidate_id": str(episode.get("candidate_id") or ""),
            "discovery_id": str(episode.get("discovery_id") or ""),
            "symbol": str(episode.get("symbol") or ""),
            "episode_kind": str(episode.get("episode_kind") or ""),
            "event_id": str(episode.get("event_id") or ""),
            "collection_started_ts_s": episode.get("collection_started_ts_s"),
            "normalizer_json": json.dumps(
                episode.get("normalizers") or {}, separators=(",", ":"),
            ),
            "event_ts_s": event_ts,
            "reference_price": episode.get("reference_price"),
            "expected_start_ts_s": int(event_ts) - 300,
            "expected_end_ts_s": end_ts,
            "last_written_ts_s": int(episode.get("last_written_ts_s") or 0),
            "status": "active",
            "restart_count": int(episode.get("restart_count") or 0),
            "created_ts_s": float(episode.get("created_ts_s") or time.time()),
        }

    def _persist_paper_episode(self, episode: dict) -> None:
        record = getattr(self.store, "record_paper_micro_episode", None)
        if not callable(record):
            return
        try:
            record(self._episode_store_row(episode))
            episode["last_persisted_ts_s"] = time.time()
        except Exception as exc:
            self.paper_episode_write_failures += 1
            self.last_error = f"paper_episode:{exc}"

    def _restore_paper_episodes(self) -> None:
        load = getattr(self.store, "load_active_paper_micro_episodes", None)
        if not callable(load):
            return
        try:
            for row in load():
                event_id = str(row.get("event_id") or "")
                if not event_id:
                    continue
                try:
                    normalizers = json.loads(row.get("normalizer_json") or "{}")
                except (TypeError, ValueError, json.JSONDecodeError):
                    normalizers = {}
                if not isinstance(normalizers, dict):
                    normalizers = {}
                episode = {
                    "candidate_id": str(row.get("candidate_id") or ""),
                    "discovery_id": str(row.get("discovery_id") or ""),
                    "symbol": str(row.get("symbol") or ""),
                    "episode_kind": str(row.get("episode_kind") or "open"),
                    "event_id": str(row.get("event_id") or ""),
                    "collection_started_ts_s": row.get("collection_started_ts_s"),
                    "normalizers": normalizers,
                    "event_ts_s": float(row.get("event_ts_s") or 0.0),
                    "reference_price": row.get("reference_price"),
                    "end_ts_s": float(row.get("expected_end_ts_s") or 0.0),
                    "last_written_ts_s": int(row.get("last_written_ts_s") or 0),
                    "restart_count": int(row.get("restart_count") or 0) + 1,
                    "book_source": str(normalizers.get("_book_source") or "paper"),
                    "created_ts_s": float(row.get("created_ts_s") or time.time()),
                    "last_persisted_ts_s": 0.0,
                }
                self.paper_episodes[event_id] = episode
                self._persist_paper_episode(episode)
                self.paper_episode_recovered += 1
        except Exception as exc:
            self.paper_episode_write_failures += 1
            self.last_error = f"paper_episode_restore:{exc}"

    def start_paper_episode(
        self,
        *,
        candidate_id: str,
        discovery_id: str,
        symbol: str,
        event_kind: str,
        event_ts_s: float,
        event_id: str = "",
        reference_price: float | None = None,
        normalizers: dict | None = None,
        book_source: str = "paper",
    ) -> None:
        """冻结 T-300s，并继续采 reject:+60s / open:持仓全程（见 _extend_open_episode）。

        只写研究库。
        """
        cid = str(candidate_id or "")
        episode_id = str(event_id or "")
        if not self.enabled or not cid or not episode_id or not symbol:
            return
        existing = self.paper_episodes.get(episode_id)
        if existing is not None:
            return
        episode_status = getattr(self.store, "paper_micro_episode_status", None)
        if callable(episode_status) and event_id:
            try:
                if str(episode_status(str(event_id)) or "") in {
                    "active", "completed",
                }:
                    return
            except Exception:
                pass
        event_ts = float(event_ts_s or time.time())
        collection_started_ts_s = None
        cutover = getattr(self.store, "paper_micro_cutover_ts_s", None)
        if callable(cutover):
            try:
                collection_started_ts_s = float(cutover())
            except (TypeError, ValueError):
                collection_started_ts_s = None
        post_s = 60.0 if str(event_kind) == "reject" else 300.0
        normalizer_keys = (
            "atr_pct", "vol_24h_usdt", "aggressive_buy_notional_60s_usdt",
            "aggressive_sell_notional_60s_usdt", "trade_count_60s",
            "bid_notional_top5_usdt", "ask_notional_top5_usdt",
            "bid_notional_top20_usdt", "ask_notional_top20_usdt",
        )
        normalizer_values = {
            key: (normalizers or {}).get(key) for key in normalizer_keys
            if (normalizers or {}).get(key) is not None
        }
        book_src = str(book_source or "paper").strip() or "paper"
        normalizer_values["_book_source"] = book_src
        episode = {
            "candidate_id": cid,
            "discovery_id": str(discovery_id or ""),
            "symbol": str(symbol),
            "episode_kind": str(event_kind or "open"),
            "event_id": episode_id,
            "collection_started_ts_s": collection_started_ts_s,
            "normalizers": normalizer_values,
            "event_ts_s": event_ts,
            "reference_price": (
                float(reference_price) if reference_price is not None else None
            ),
            "end_ts_s": event_ts + post_s,
            "last_written_ts_s": int(event_ts) - 301,
            "restart_count": 0,
            "book_source": str(book_source or "paper").strip() or "paper",
            "created_ts_s": time.time(),
            "last_persisted_ts_s": 0.0,
        }
        item = self.series.get(symbol)
        lower = int(event_ts) - 300
        upper = int(event_ts) - 1  # 当前秒尚未闭合，下一轮再 upsert 最终值。
        rows = self._paper_rows_for_range(item, episode, lower, upper)
        if rows:
            episode["last_written_ts_s"] = max(row["bucket_ts_s"] for row in rows)
        self.paper_episodes[episode_id] = episode
        self._write_paper_bars(rows)
        self._persist_paper_episode(episode)

    def _episode_rows(
        self, item, episode: dict, overlay_rows: list[dict] | None = None,
    ) -> list[dict]:
        event_id = str(episode.get("event_id") or "")
        event_ts = int(float(episode.get("event_ts_s") or 0.0))
        end_ts = int(float(episode.get("end_ts_s") or event_ts))
        merged: dict[int, dict] = {}
        query = getattr(self.store, "query_paper_micro_bars", None)
        if callable(query):
            try:
                for row in query(event_id, start_ts_s=event_ts, end_ts_s=end_ts):
                    merged[int(row.get("bucket_ts_s") or 0)] = dict(row)
            except Exception:
                pass
        if item is not None:
            for bucket in item.buckets:
                if event_ts <= bucket.start_ts_s <= end_ts:
                    row = self._paper_bar_row(item, bucket, episode)
                    merged[int(row["bucket_ts_s"])] = row
        # ResearchStore 可能启用异步写。完成同一轮刚生成的末尾秒时，直接叠加
        # 本轮内存行，避免 outcome 查询抢在 writer commit 前面而永久漏 T+60。
        for row in overlay_rows or []:
            merged[int(row.get("bucket_ts_s") or 0)] = dict(row)
        return [merged[key] for key in sorted(merged)]

    def _reject_outcome(
        self, item, episode: dict, overlay_rows: list[dict] | None = None,
    ) -> dict:
        event_ts_exact = float(episode.get("event_ts_s") or 0.0)
        event_ts = int(event_ts_exact)
        end_ts = int(float(episode.get("end_ts_s") or event_ts))
        reference = float(episode.get("reference_price") or 0.0)
        rows = self._episode_rows(item, episode, overlay_rows=overlay_rows)
        by_ts = {int(row.get("bucket_ts_s") or 0): row for row in rows}
        post_start_ts = int(math.ceil(event_ts_exact))
        post_rows = [
            row for row in rows
            if int(row.get("bucket_ts_s") or 0) >= post_start_ts
        ]
        usable_post_rows = [
            row for row in post_rows if str(row.get("feed_status") or "connected") == "connected"
        ]

        def forward(offset: int) -> tuple[Optional[float], Optional[float]]:
            row = by_ts.get(event_ts + int(offset))
            if str((row or {}).get("feed_status") or "connected") != "connected":
                return None, None
            close = float((row or {}).get("close_price") or 0.0)
            observed_ms = float((row or {}).get("last_event_ts_ms") or 0.0)
            actual_offset = (
                observed_ms / 1000.0 - event_ts_exact if observed_ms > 0 else None
            )
            return (
                close / reference - 1.0 if reference > 0 and close > 0 else None,
                actual_offset,
            )

        highs = [float(row.get("high_price") or 0.0) for row in usable_post_rows]
        lows = [float(row.get("low_price") or 0.0) for row in usable_post_rows]
        expected = max(0, end_ts - post_start_ts + 1)
        ret10, actual10 = forward(10)
        ret30, actual30 = forward(30)
        ret60, actual60 = forward(60)
        mfe = max(highs) / reference - 1.0 if reference > 0 and highs else None
        mae = min(lows) / reference - 1.0 if reference > 0 and lows else None
        normalizers = dict(episode.get("normalizers") or {})
        atr_pct = float(normalizers.get("atr_pct") or 0.0)

        def by_atr(value: Optional[float]) -> Optional[float]:
            return value / atr_pct if value is not None and atr_pct > 0 else None

        bucket_seconds = sorted(
            int(row.get("bucket_ts_s") or 0) for row in usable_post_rows
        )
        max_missing_gap = 0
        previous = post_start_ts - 1
        for bucket_ts in bucket_seconds:
            max_missing_gap = max(max_missing_gap, bucket_ts - previous - 1)
            previous = bucket_ts
        max_missing_gap = max(max_missing_gap, end_ts - previous)
        return {
            "schema": "paper_reject_outcome_v1",
            "symbol": str(episode.get("symbol") or ""),
            "snap_kind": "reject_outcome",
            "outcome_direction": "long",
            "source_event_ts_s": event_ts_exact,
            "post_window_start_bucket_ts_s": post_start_ts,
            "event_boundary_bucket_excluded": int(post_start_ts > event_ts),
            "reference_price": reference or None,
            "forward_return_10s_ratio": ret10,
            "forward_return_30s_ratio": ret30,
            "forward_return_60s_ratio": ret60,
            "forward_return_10s_actual_offset_s": actual10,
            "forward_return_30s_actual_offset_s": actual30,
            "forward_return_60s_actual_offset_s": actual60,
            "atr_pct_at_reject": atr_pct or None,
            "forward_return_10s_atr": by_atr(ret10),
            "forward_return_30s_atr": by_atr(ret30),
            "forward_return_60s_atr": by_atr(ret60),
            "max_favorable_excursion_ratio": mfe,
            "max_adverse_excursion_ratio": mae,
            "max_favorable_excursion_atr": by_atr(mfe),
            "max_adverse_excursion_atr": by_atr(mae),
            "post_bar_count": len(usable_post_rows),
            "post_trade_bar_count": sum(
                int(row.get("has_trade") or 0) for row in usable_post_rows
            ),
            "post_zero_trade_bar_count": sum(
                int(not bool(row.get("has_trade"))) for row in usable_post_rows
            ),
            "post_disconnected_bar_count": sum(
                int(str(row.get("feed_status") or "") == "disconnected")
                for row in post_rows
            ),
            "post_unobserved_bar_count": sum(
                int(str(row.get("feed_status") or "") == "unobserved")
                for row in post_rows
            ),
            "post_expected_bar_count": expected,
            "post_coverage_ratio": len(usable_post_rows) / expected if expected else None,
            "post_max_missing_gap_s": max_missing_gap,
            "restart_count": int(episode.get("restart_count") or 0),
        }

    def _complete_paper_episode(
        self, item, episode: dict, now_s: float,
        overlay_rows: list[dict] | None = None,
    ) -> None:
        cid = str(episode.get("candidate_id") or "")
        event_id = str(episode.get("event_id") or "")
        outcome: dict = {}
        if str(episode.get("episode_kind") or "") == "reject":
            outcome = self._reject_outcome(
                item, episode, overlay_rows=overlay_rows,
            )
            try:
                from core.paper_shadow import append_trade
                outcome_event_id = append_trade({
                    "event": "reject_outcome",
                    "candidate_id": cid,
                    "discovery_id": str(episode.get("discovery_id") or ""),
                    "symbol": str(episode.get("symbol") or ""),
                    "book_source": str(episode.get("book_source") or "paper"),
                    "reference_price": episode.get("reference_price"),
                    "source_event_id": str(episode.get("event_id") or ""),
                    "micro_snapshot": outcome,
                    "event_ts_s": now_s,
                    "capture_started_ts_s": now_s,
                    "capture_completed_ts_s": now_s,
                    "scheduled_offset_s": 60.0,
                    "actual_offset_s": max(
                        0.0, now_s - float(episode.get("event_ts_s") or now_s),
                    ),
                }, state=self.state, cfg=self.cfg)
                if outcome_event_id:
                    self.paper_reject_outcomes_written += 1
                else:
                    self.paper_episode_write_failures += 1
            except Exception as exc:
                self.paper_episode_write_failures += 1
                self.last_error = f"paper_reject_outcome:{exc}"
        complete = getattr(self.store, "complete_paper_micro_episode", None)
        if callable(complete):
            try:
                complete(event_id, outcome=outcome)
            except Exception as exc:
                self.paper_episode_write_failures += 1
                self.last_error = f"paper_episode_complete:{exc}"
        self.paper_episode_completed += 1

    def _extend_open_episode(self, episode: dict, now_s: float) -> None:
        """持仓还开着就把 1 秒路径窗口往前滚，让整段持仓都能离线回放。

        只滚 open 段：reject 段的 60 秒前瞻窗口是它自己的判定口径，不能动。
        窗口只增不减，所以平仓再快也保底留着原来的 300 秒。
        """
        if str(episode.get("episode_kind") or "") != "open":
            return
        event_ts = float(episode.get("event_ts_s") or 0.0)
        if event_ts <= 0:
            return
        hard_end = event_ts + _PAPER_OPEN_EPISODE_MAX_S
        if now_s >= hard_end:
            return
        symbol = str(episode.get("symbol") or "")
        positions = getattr(self.state, "positions", None) or {}
        if symbol not in positions:
            return
        target = min(hard_end, now_s + _PAPER_OPEN_EPISODE_TAIL_S)
        if target > float(episode.get("end_ts_s") or 0.0):
            episode["end_ts_s"] = target

    def _capture_paper_episode_bars(self, now_s: float) -> None:
        rows: list[dict] = []
        rows_by_event: dict[str, list[dict]] = {}
        completed: list[str] = []
        closed_upper = int(now_s) - 1
        for event_id, episode in list(self.paper_episodes.items()):
            item = self.series.get(str(episode.get("symbol") or ""))
            self._extend_open_episode(episode, now_s)
            upper = min(closed_upper, int(float(episode.get("end_ts_s") or 0.0)))
            last = int(episode.get("last_written_ts_s") or 0)
            if upper > last:
                selected = self._paper_rows_for_range(item, episode, last + 1, upper)
                rows.extend(selected)
                rows_by_event.setdefault(event_id, []).extend(selected)
                episode["last_written_ts_s"] = upper
                if now_s - float(episode.get("last_persisted_ts_s") or 0.0) >= 5.0:
                    self._persist_paper_episode(episode)
            if now_s >= float(episode.get("end_ts_s") or 0.0) + 2.0:
                completed.append(event_id)
        self._write_paper_bars(rows)
        for event_id in completed:
            episode = self.paper_episodes.pop(event_id, None)
            if episode is not None:
                item = self.series.get(str(episode.get("symbol") or ""))
                self._complete_paper_episode(
                    item, episode, now_s,
                    overlay_rows=rows_by_event.get(event_id),
                )

    def _active_sampling(self, symbol: str) -> bool:
        if any(ep.get("symbol") == symbol for ep in self.paper_episodes.values()):
            return True
        engine = (getattr(self.state, "engine_states", None) or {}).get(symbol)
        status = getattr(engine, "status", None) if engine is not None else None
        if hasattr(status, "name"):
            value = str(status.name).lower()
        else:
            value = str(status or "").lower()
        return value not in {"", "idle", "shadow_only", "none"}

    def _pending_count(self) -> int:
        return len(self.event_pending) + len(self.periodic_pending)

    def _discard_event_pending(self) -> int:
        """一次性计数后清空，调用方不得再按旧长度重复累加。"""
        dropped = len(self.event_pending)
        if dropped:
            self.event_frames_dropped += dropped
            self.event_pending.clear()
        return dropped

    def _take_batch(self, limit: int = 100) -> list[dict]:
        frames: list[dict] = []
        while self.event_pending and len(frames) < limit:
            frames.append(self.event_pending.popleft())
        if len(frames) < limit:
            for symbol in list(self.periodic_pending):
                if len(frames) >= limit:
                    break
                frames.append(self.periodic_pending.pop(symbol))
        return frames

    def _restore_failed_batch(self, frames: list[dict]) -> None:
        for frame in frames:
            if frame.get("frame_reason") == "periodic":
                self.periodic_pending[frame["symbol"]] = frame
            elif len(self.event_pending) < 1000:
                self.event_pending.appendleft(frame)
            else:
                self.event_frames_dropped += 1

    async def flush(self, *, force: bool = False) -> int:
        if not self.enabled or self._pending_count() == 0:
            return 0
        if self.all_persistence_paused:
            self._discard_event_pending()
            self.periodic_pending.clear()
            return 0
        now_s = time.time()
        if not force and self._pending_count() < 100 and now_s - self.last_flush_ts_s < _FLUSH_INTERVAL_S:
            return 0
        total = 0
        while self._pending_count() and (force or total < 100):
            batch = self._take_batch(100)
            if not batch:
                break
            started = time.perf_counter()
            try:
                written = await asyncio.to_thread(
                    self.store.record_microstructure_frames, batch
                )
            except Exception as exc:
                self.write_failures += 1
                self.last_error = f"write:{exc}"
                self._restore_failed_batch(batch)
                log.warning(f"微观研究批量写入失败（不影响交易）: {exc}")
                break
            self.last_write_duration_ms = (time.perf_counter() - started) * 1000
            self.frames_written += int(written or 0)
            total += int(written or 0)
            if not force:
                break
        self.last_flush_ts_s = now_s
        return total

    async def before_actual_engine_start(self, symbol: str) -> None:
        """升入实际池前先取消影子订阅，防止短暂双订阅。"""
        if not self.enabled:
            return
        task = self.shadow_tasks.pop(symbol, None)
        if task is not None:
            await abandon_cancelled_tasks([task])
            await self._unwatch_shadow(symbol)
        self._ensure_series(symbol, "actual").pool_membership = "actual"

    async def _unwatch_shadow(self, symbol: str, exchange=None) -> bool:
        exchange = exchange or self._shadow_exchange
        if exchange is None:
            return False
        self.mark_stream_gap(symbol, "shadow_unsubscribe")
        ok, error = await safe_unwatch_trades(exchange, symbol)
        metrics = self.state.ws_unsubscribe_metrics
        key = "ok" if ok else "failed"
        metrics[key] = int(metrics.get(key, 0)) + 1
        if ok:
            self.shadow_unsubscribe_ok += 1
        else:
            self.shadow_unsubscribe_failed += 1
            self.last_error = f"shadow_unsubscribe:{symbol}:{error}"
            log.warning(f"[{symbol}] 研究 watch_trades 显式退订失败: {error}")
        return ok

    async def _stop_shadow_symbols(self, symbols, exchange=None) -> None:
        symbols = list(symbols)
        tasks = []
        for symbol in symbols:
            task = self.shadow_tasks.pop(symbol, None)
            if task is not None:
                task.cancel()
                tasks.append(task)
        if tasks:
            await abandon_cancelled_tasks(tasks)
        if symbols:
            await asyncio.gather(
                *(self._unwatch_shadow(symbol, exchange) for symbol in symbols),
                return_exceptions=True,
            )

    async def _shadow_watch_loop(self, exchange, symbol: str) -> None:
        retry_count = 0
        self._ensure_series(symbol, "shadow_only")
        while self.enabled and symbol not in set(self.state.watchlist):
            try:
                trades = await watch_trades_with_lifecycle(
                    exchange, symbol, on_gap=self.mark_stream_gap,
                )
                retry_count = 0
                self._ensure_series(symbol, "shadow_only").stream_connected = True
                for trade in trades or []:
                    self.ingest_trade(
                        symbol, trade,
                        pool_membership="shadow_only", deduplicate=True,
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if is_stream_subscription_limit_error(exc):
                    lifecycle = prepare_trade_lifecycle(exchange)
                    if lifecycle is not None:
                        try:
                            await lifecycle.recycle_trade_sockets()
                        except Exception as recycle_exc:
                            log.warning(
                                "研究侧成交流账本退役失败: %s: %s",
                                type(recycle_exc).__name__, recycle_exc,
                            )
                retry_count += 1
                self.shadow_reconnects += 1
                self.last_error = (
                    f"shadow_stream:{symbol}:{type(exc).__name__}:{exc}"
                )
                self.mark_stream_gap(symbol, "shadow_stream_gap")
                await asyncio.sleep(reconnect_delay_s(retry_count))

    async def _reconcile_membership(self, exchange) -> None:
        if not self.enabled:
            await self._stop_shadow_symbols(list(self.shadow_tasks), exchange)
            self._discard_event_pending()
            self.periodic_pending.clear()
            self.series.clear()
            self.observed_membership.clear()
            self._drop_unused_stream_caches(exchange)
            return

        actual = list(dict.fromkeys(self.state.watchlist or []))
        actual_set = set(actual)
        shadow_enabled = bool(getattr(
            self.cfg, "research_microstructure_shadow_only_enabled", False
        ))
        # R45 影子预热/急跌池共用一套逐笔 transport，按 symbol 去重。
        shared_shadow_symbols = []
        if shadow_enabled:
            shared_shadow_symbols.extend(
                self.state.shadow_elastic_watchlist or []
            )
        episode_symbols = [
            str(ep.get("symbol") or "")
            for ep in self.paper_episodes.values()
            if ep.get("symbol")
        ]
        shared_shadow_symbols.extend(episode_symbols)
        shadow_only = [
            symbol
            for symbol in dict.fromkeys(shared_shadow_symbols)
            if symbol not in actual_set
        ]
        targets = set(shadow_only)

        # 必须先停掉已升入实际池或已离开影子池的订阅。
        leaving = [
            symbol for symbol in list(self.shadow_tasks) if symbol not in targets
        ]
        if leaving:
            await self._stop_shadow_symbols(leaving, exchange)

        current_membership = {symbol: "actual" for symbol in actual}
        current_membership.update({symbol: "shadow_only" for symbol in shadow_only})
        for symbol in episode_symbols:
            if symbol not in actual_set:
                current_membership[symbol] = "paper_episode"
        previous = dict(self.observed_membership)
        for symbol, membership in current_membership.items():
            self._ensure_series(symbol, membership)
            if previous.get(symbol) != membership:
                self.capture_event(symbol, "pool_entered")
        for symbol in set(previous) - set(current_membership):
            self.capture_event(symbol, "pool_exited")
        self.observed_membership = current_membership

        for symbol in shadow_only:
            if exchange is None:
                self.mark_stream_gap(symbol, "research_exchange_unavailable")
            elif symbol not in self.shadow_tasks:
                self.shadow_tasks[symbol] = asyncio.create_task(
                    self._shadow_watch_loop(exchange, symbol),
                    name=f"micro_shadow_{symbol}",
                )

        # 离池且没有待落事件的桶直接释放；有界内存不随历史标的增长。
        keep = set(current_membership) | set(self.periodic_pending)
        keep.update(frame.get("symbol", "") for frame in self.event_pending)
        for symbol in list(self.series):
            if symbol not in keep:
                self.series.pop(symbol, None)
                self.last_periodic_capture_by_symbol.pop(symbol, None)
        self._drop_unused_stream_caches(exchange)

    def _drop_unused_stream_caches(self, exchange) -> None:
        if exchange is None:
            return
        dropped = discard_unused_stream_caches(exchange, self.shadow_tasks)
        if dropped:
            log.info("研究侧丢掉 %s 个离池成交/盘口缓存", dropped)

    async def _update_storage_guard(self) -> None:
        if not self.store:
            return
        try:
            db_path = self.store.db_path
            physical_db_bytes = sum(
                os.path.getsize(path) if os.path.exists(path) else 0
                for path in (db_path, f"{db_path}-wal", f"{db_path}-shm")
            )
            usage = self.store.database_usage()
            logical_db_bytes = int(usage.get("logical_used_bytes") or physical_db_bytes)
            free_bytes = shutil.disk_usage(os.path.dirname(db_path)).free
            max_bytes = int(getattr(
                self.cfg, "research_microstructure_db_max_bytes", 4_294_967_296
            ) or 0)
            reasons = []
            if max_bytes > 0 and logical_db_bytes >= max_bytes:
                reasons.append("db_size_limit")
            # SHADOW_DUAL 软顶：仅暂停 periodic，事件帧保留
            try:
                soft_hit = bool(getattr(self.store, "_shadow_db_soft_cap_hit", False))
                if not soft_hit and hasattr(self.store, "_refresh_emergency_disk_guard"):
                    self.store._refresh_emergency_disk_guard()
                    soft_hit = bool(getattr(self.store, "_shadow_db_soft_cap_hit", False))
                if soft_hit:
                    reasons.append("shadow_db_soft_cap")
            except Exception:
                pass
            low_disk = free_bytes < _MIN_FREE_DISK_BYTES
            if low_disk:
                reasons.append("disk_free_below_5gib")
            was_paused = self.periodic_persistence_paused
            self.periodic_persistence_paused = bool(reasons)
            self.periodic_pause_reason = ",".join(reasons)
            was_all_paused = self.all_persistence_paused
            self.all_persistence_paused = low_disk
            self.all_pause_reason = "disk_free_below_5gib" if low_disk else ""
            self.store.set_emergency_write_pause(self.all_pause_reason)
            if self.periodic_persistence_paused and not was_paused:
                log.error(
                    "微观研究持久化受限：%s",
                    self.periodic_pause_reason,
                )
            if self.all_persistence_paused and not was_all_paused:
                self._discard_event_pending()
                self.periodic_pending.clear()
                log.critical("磁盘剩余低于 5GiB，已暂停全部研究写入（OMS/交易不受影响）")
        except Exception as exc:
            self.last_error = f"storage_guard:{exc}"

    async def _run_retention(self) -> None:
        days = max(1, int(getattr(
            self.cfg, "research_microstructure_periodic_retention_days", 14
        ) or 14))
        cutoff = time.time() - days * 86_400
        for _ in range(200):
            try:
                deleted = await asyncio.to_thread(
                    self.store.delete_old_periodic_microstructure_frames,
                    cutoff, 5000,
                )
            except Exception as exc:
                self.last_error = f"retention:{exc}"
                return
            if int(deleted or 0) < 5000:
                break
            await asyncio.sleep(0.1)
        try:
            for _ in range(200):
                deleted = await asyncio.to_thread(
                    self.store.delete_old_paper_micro_bars,
                    time.time() - _PAPER_BAR_RETENTION_S,
                    5000,
                )
                if int(deleted or 0) < 5000:
                    break
                await asyncio.sleep(0.05)
        except Exception as exc:
            self.last_error = f"paper_bar_retention:{exc}"
        try:
            await asyncio.to_thread(self.store.checkpoint_wal)
        except Exception:
            pass

    def health(self) -> dict:
        valid_count = 0
        now_s = time.time()
        for symbol in self.observed_membership:
            try:
                item = self.series.get(symbol)
                if item is not None:
                    _, valid = self._window_metrics(item, 300, now_s)
                    valid_count += int(valid)
            except Exception:
                pass
        return {
            "enabled": self.enabled,
            "running": self.running,
            "feature_version": _FEATURE_VERSION,
            "observed_symbol_count": len(self.observed_membership),
            "actual_symbol_count": sum(
                1 for v in self.observed_membership.values() if v == "actual"
            ),
            "shadow_only_symbol_count": len(self.shadow_tasks),
            "valid_symbol_count": valid_count,
            "trade_events_ingested": self.trade_events_ingested,
            "trade_events_dropped": self.trade_events_dropped,
            "trade_events_drop_reasons": dict(self.trade_events_drop_reasons),
            "trade_events_rejected_nonduplicate": self.trade_events_dropped - self.trade_events_drop_reasons["duplicate"],
            "frames_written": self.frames_written,
            "baseline_frame_interval_s": _BASELINE_FRAME_INTERVAL_S,
            "active_frame_interval_s": _ACTIVE_FRAME_INTERVAL_S,
            "active_sampling_symbol_count": sum(
                int(self._active_sampling(symbol)) for symbol in self.observed_membership
            ),
            "paper_episode_count": len(self.paper_episodes),
            "paper_bar_rows_enqueued": self.paper_bar_rows_enqueued,
            "paper_episode_write_failures": self.paper_episode_write_failures,
            "paper_episode_recovered": self.paper_episode_recovered,
            "paper_episode_completed": self.paper_episode_completed,
            "paper_reject_outcomes_written": self.paper_reject_outcomes_written,
            "pending_periodic_count": len(self.periodic_pending),
            "pending_event_count": len(self.event_pending),
            "periodic_frames_coalesced": self.periodic_frames_coalesced,
            "event_frames_dropped": self.event_frames_dropped,
            "write_failures": self.write_failures,
            "shadow_reconnects": self.shadow_reconnects,
            "shadow_unsubscribe_ok": self.shadow_unsubscribe_ok,
            "shadow_unsubscribe_failed": self.shadow_unsubscribe_failed,
            "last_write_duration_ms": round(self.last_write_duration_ms, 3),
            "periodic_enabled": bool(
                getattr(self.cfg, "research_microstructure_periodic_enabled", True)
            ),
            "periodic_persistence_paused": self.periodic_persistence_paused,
            "periodic_pause_reason": self.periodic_pause_reason,
            "all_persistence_paused": self.all_persistence_paused,
            "all_pause_reason": self.all_pause_reason,
            "last_error": self.last_error,
        }

    async def run(self, exchange) -> None:
        self.running = True
        self._shadow_exchange = exchange
        log.info("微观研究采集协程启动（默认旁路，不参与交易决策）")
        try:
            while True:
                now_s = time.time()
                await self._reconcile_membership(exchange)
                if self.enabled:
                    periodic_on = bool(getattr(
                        self.cfg, "research_microstructure_periodic_enabled", True
                    ))
                    if periodic_on:
                        configured = max(5, int(getattr(
                            self.cfg, "research_microstructure_frame_interval_s",
                            _BASELINE_FRAME_INTERVAL_S,
                        ) or _BASELINE_FRAME_INTERVAL_S))
                        baseline_interval = max(_BASELINE_FRAME_INTERVAL_S, configured)
                        for symbol in list(self.observed_membership):
                            interval = (
                                _ACTIVE_FRAME_INTERVAL_S
                                if self._active_sampling(symbol)
                                else baseline_interval
                            )
                            last = self.last_periodic_capture_by_symbol.get(symbol, 0.0)
                            if now_s - last >= interval:
                                self.capture_periodic(symbol)
                                self.last_periodic_capture_by_symbol[symbol] = now_s
                        self.last_periodic_capture_ts_s = now_s
                    self._capture_paper_episode_bars(now_s)
                    if self._pending_count() >= 100 or now_s - self.last_flush_ts_s >= _FLUSH_INTERVAL_S:
                        await self.flush()
                    if now_s - self.last_storage_guard_ts_s >= 60.0:
                        await self._update_storage_guard()
                        self.last_storage_guard_ts_s = now_s
                    if now_s - self.last_retention_ts_s >= _RETENTION_CHECK_INTERVAL_S:
                        await self._run_retention()
                        self.last_retention_ts_s = now_s
                await asyncio.sleep(1 if self.enabled else 5)
        except asyncio.CancelledError:
            raise
        finally:
            # 取消订阅前先把内存里已经闭合的 episode 秒桶冲到研究库；
            # 否则一次正常重启也会在边界凭空丢最后几秒。
            try:
                self._capture_paper_episode_bars(time.time())
                for episode in self.paper_episodes.values():
                    self._persist_paper_episode(episode)
            except Exception as exc:
                self.paper_episode_write_failures += 1
                self.last_error = f"paper_episode_shutdown:{exc}"
            await self._stop_shadow_symbols(list(self.shadow_tasks), exchange)
            try:
                await self.flush(force=True)
            except Exception:
                pass
            self.running = False
            self._shadow_exchange = None


async def microstructure_research_loop(exchange, state, cfg) -> None:
    observer = getattr(state, "microstructure_observer", None)
    if observer is None:
        observer = MicrostructureResearchObserver(
            state, cfg, getattr(state, "research_store", None)
        )
        state.microstructure_observer = observer
    await observer.run(exchange)
