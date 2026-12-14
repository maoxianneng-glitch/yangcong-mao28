"""
模块二：R45 微观状态机引擎 (Micro-Engine)

对 watchlist 中每个币种并发听逐笔成交：左脚评分 → 确认门（缩量/买盘/微观等）
→ 信号入队。研究漏斗写入 `shadow.db`（R45 度量，非已移除的 v_reversal_shadow）。
"""
from __future__ import annotations
import asyncio
import json
import time
from collections import deque
from datetime import datetime, timezone

from core.config import Config
from core.anchor_sim import AnchorEpisodeState, AnchorSimConfig, handle_anchor_break
from core.atr import calc_trailing_atr_pct
from core.trade_amplitude import TradeAmplitudeIndex
from core.confirm_gates import should_skip_w_volume_shrink
from core.continuation_risk import (
    _FALL_KEEP_S,
    evaluate_anchor_bounce_gate,
    evaluate_continuation_risk_gate,
    evaluate_continuous_fall_gate,
    metrics_from_trades,
)
from core.micro_flow_gates import (
    evaluate_micro_fake_flip_gate,
    evaluate_micro_flow5_gate,
    evaluate_micro_input_valid_gate,
    normalize_gate_mode,
)
from core.data_eligibility import build_data_eligibility_snapshot
from core.http_transport import abandon_cancelled_tasks
from core.models import EngineState, EngineStatus, Signal, NewLowLevel
from core.market_regime import NORMAL as _REGIME_NORMAL
from core.research import config_hash as research_config_hash, new_candidate_id
from core.state import AppState
from services.utils import calc_window_stats, now_ts, mono_ts
from services.logger import get_logger

log = get_logger("engine")

# ATR / 24h 高点继续只用这个窗口，和改之前同一口径。
_H24_ATR_KLINES = 25
# 同一根 REST 多拿几天 1h，给快照合成 4h 结构位。不另发请求。
_HTF_1H_LIMIT = 168


def atr_window_klines(klines) -> list:
    """trailing_atr_pct 只看最近 25 根。多出来的 1h 不得进 ATR。"""
    rows = [k for k in (klines or []) if k]
    try:
        rows.sort(key=lambda k: int(k[0]))
    except (TypeError, ValueError, IndexError):
        pass
    if not rows:
        return []
    return rows[-_H24_ATR_KLINES:]


# ─────────────────────────────────────────────────────────────────────────────
# 单币状态机 (R45 版)
# ─────────────────────────────────────────────────────────────────────────────

class CoinEngine:
    """
    每个监控币种独立运行一个 CoinEngine 实例。
    内部维护 trades_deque（时间窗口内的逐笔成交）。
    R45 状态机: IDLE → LEFT_FOOT → RIGHT_FOOT → CONFIRMED
    """

    _H24_REFRESH_SECONDS = 1800  # 每 30 分钟重新拉 1h K 线刷新 h24_max
    _STARTUP_REST_TIMEOUT_SECONDS = 15.0

    def __init__(self, symbol: str, cfg: Config, state: AppState):
        self.symbol   = symbol
        self.cfg      = cfg
        self.state    = state
        self.es       = EngineState(symbol=symbol, updated_at=now_ts())
        self.trades_q: deque = deque()
        self._amp_index = TradeAmplitudeIndex()
        # 连跌门专用 60s 成交；不拉长策略窗，也不走微观研究相机。
        self._fall_trades_q: deque = deque()
        self._last_trade_event_ts: float = 0.0
        # 高振幅严格档使用独立的 3 分钟价格窗；一旦命中，按币锁存
        # 整次瀑布，不绑 Scanner discovery，出池再进/重启也不清零。
        self._strict_amp_q: deque = deque()
        # 单调队列：队首分别是窗口内最高/最低价，避免逐笔重扫整个 3 分钟窗。
        self._strict_amp_max_q: deque = deque()
        self._strict_amp_min_q: deque = deque()
        self._strict_recovery_started_ts: float = 0.0
        # 占位前的发射字段原像；信号最终没入队时用它把脚位退回去。
        self._strict_reserve_undo: tuple | None = None
        self._last_strict_persist_mono: float = 0.0
        self._last_strict_reject_log: float = 0.0
        self._last_strict_oms_error_log: float = 0.0
        self._cooldown_until: float = 0.0
        self._first_trade_ts: float = 0.0
        self._last_gate_log: float = 0.0
        self._last_score_reject_log: float = 0.0
        self._last_score_research_ts_s: float = 0.0
        self._last_research_reject_reason: str = ""
        # 左脚差一点影子档（core/left_near_miss.py）：只记账，不碰 self.es
        self._near_miss_ep = None
        self._tasks: list[asyncio.Task] = []
        self._exchange = None
        self._h24_max: float = 0.0  # 24h 滚动最高价（精确版）
        self._trailing_atr_pct: float = 0.0  # 1h ATR 快照，供研究出场模拟 ATR 止损档
        # 最近约 7 天 1h K 线缓存。快照只读，W 底 reset 不清。
        self._htf_1h_klines: list = []
        self._htf_1h_fetched_ts: float = 0.0
        self._tot_vol:  float = 0.0
        self._buy_vol:  float = 0.0
        self._sell_vol: float = 0.0
        # R19② W 底检测：5min K 线 (low, high) 滚动缓冲（最近 ~20 根，足够覆盖 db_max_bars）
        self._db_bars: deque = deque(maxlen=20)
        self._db_bucket: int = 0      # 当前进行中 5min bar 的桶号（int(ts_sec // 300)）
        self._db_cur_low: float = 0.0
        self._db_cur_high: float = 0.0
        # ── BTC 辅助 R45 每币上下文（复刻 backtest_r45 BTCYc4AssistContext）──
        # BTC 下杀开窗后跟踪该币：跟跌(armed)→右脚反弹(confirmed)，决定 R45 信号是否放行。
        self._assist_seen_event: int = 0       # 已处理的 BTC 事件 ts(ms)，去重识别新窗口
        self._assist_window_until: int = 0      # 本币当前跟踪窗口结束(ms)
        self._assist_pre: float = 0.0           # 窗口起点该币价格
        self._assist_run_min: float = 0.0       # 窗口内该币最低价
        self._assist_armed: bool = False        # 该币已跟跌≥alt_drop_min
        self._assist_confirmed: bool = False    # armed 后右脚反弹≥right_bounce_min
        self._assist_last_price: float = 0.0
        # ③ 确认扛 N 秒：W底确认条件首次全满足的交易所事件时间(ms)；条件中断则清零。
        self._confirm_ok_w_since_ms: float = 0.0
        # 急跌币补录与实时流可能有少量重叠，用成交 id/特征去重，防止成交量被算两遍。
        self._seen_trade_keys: set[tuple] = set()
        self._seen_trade_order: deque = deque()
        self._seen_trade_limit: int = 3000

    def _research_candidate_id(self) -> str:
        cid = self.state.research_candidate_ids.get(self.symbol, "")
        if not cid:
            cid = new_candidate_id("r45", self.symbol)
            self.state.research_candidate_ids[self.symbol] = cid
        return cid

    def _research_discovery(self) -> tuple[str, str, dict]:
        """读取 Scanner 建立的入池发现；不在 Engine 内新建，避免改变选池职责。"""
        meta = self.state.pool_discovery_meta.get(self.symbol) or {}
        discovery_id = str(
            meta.get("discovery_id")
            or self.state.research_discovery_ids.get(self.symbol, "")
        )
        return discovery_id, str(meta.get("source") or ""), meta

    def _strict_episode_id(self) -> str:
        return self.state.current_strict_episode_id(self.symbol)

    def _record_strict_amp_price(self, trade_ts: float, price: float) -> None:
        px = float(price)
        if px <= 0:
            return
        ts = float(trade_ts)
        self._strict_amp_q.append((ts, px))
        # 逐笔只维护单调队列；窗口的 max/min 与全窗重扫结果一致。
        mx = self._strict_amp_max_q
        while mx and mx[-1][1] <= px:
            mx.pop()
        mx.append((ts, px))
        mn = self._strict_amp_min_q
        while mn and mn[-1][1] >= px:
            mn.pop()
        mn.append((ts, px))

    def _strict_amp_evict(self, cutoff: float) -> None:
        for q in (
            self._strict_amp_q, self._strict_amp_max_q, self._strict_amp_min_q,
        ):
            while q and q[0][0] < cutoff:
                q.popleft()

    def _strict_recent_amplitude(self, event_ts: float) -> float | None:
        cutoff = float(event_ts) - float(self.cfg.live_amp_strict_window_sec)
        self._strict_amp_evict(cutoff)
        if len(self._strict_amp_q) < 2:
            return None
        base = self._strict_amp_q[0][1]
        if base <= 0:
            return None
        return (self._strict_amp_max_q[0][1] - self._strict_amp_min_q[0][1]) / base

    def _strict_episode_active(self) -> bool:
        if not bool(self.cfg.live_abs_use_amp_strict):
            return False
        return self.state.strict_drop_latched(self.symbol)

    def _strict_symbol_busy(self) -> bool:
        return (
            self.symbol in self.state.strict_signal_inflight
            or self.symbol in self.state.pending_open_symbols
            or self.symbol in self.state.positions
        )

    def _strict_recovery_window_confirmed(
        self, event_ts: float, price: float,
    ) -> bool:
        """重启后重新观察满整窗，且整窗价格都站在本轮低点+10%之上。"""
        window_s = float(self.cfg.live_amp_strict_window_sec)
        row = self.state.strict_drop_episodes.get(self.symbol) or {}
        low = float(row.get("episode_low") or 0.0)
        if low <= 0:
            self._strict_recovery_started_ts = 0.0
            return False
        recovery = float(self.cfg.live_amp_strict_min)
        threshold = low * (1.0 + recovery)
        if float(price) < threshold:
            self._strict_recovery_started_ts = 0.0
            return False
        if (
            self._strict_recovery_started_ts <= 0
            or float(event_ts) < self._strict_recovery_started_ts
        ):
            self._strict_recovery_started_ts = float(event_ts)
            return False
        if float(event_ts) - self._strict_recovery_started_ts < window_s:
            return False
        prices = [
            float(px) for ts, px in self._strict_amp_q
            if float(ts) >= self._strict_recovery_started_ts and float(px) > 0
        ]
        if len(prices) < 2:
            return False
        return min(prices) >= threshold

    def _strict_oms_entry_busy(self) -> bool:
        """自然结束前读 OMS；实盘缺接口/查询异常一律按仍有订单处理。"""
        if bool(getattr(self.cfg, "paper_trading_enabled", False)):
            return False
        oms = getattr(self.state, "oms", None)
        query = getattr(oms, "has_unresolved_new_risk_intent", None)
        if query is None:
            busy = True
            reason = "OMS unavailable"
        else:
            try:
                return bool(query("r45", self.symbol, side="buy"))
            except Exception as exc:
                busy = True
                reason = str(exc)
        now = now_ts()
        if now - self._last_strict_oms_error_log >= 30.0:
            self._last_strict_oms_error_log = now
            log.error(
                "[%s] 严格档结束无法确认 OMS 买单状态，保持锁存: %s",
                self.symbol, reason,
            )
        return busy

    def _update_strict_episode(self, event_ts: float, price: float) -> None:
        if not bool(self.cfg.live_abs_use_amp_strict):
            return
        dirty = self.state.observe_strict_drop_episode(
            self.symbol, event_ts_s=event_ts, price=price,
        )
        amplitude = self._strict_recent_amplitude(event_ts)
        newly = False
        episode_min = float(self.cfg.live_amp_strict_episode_min)
        if amplitude is not None and amplitude >= episode_min:
            episode_id = self._strict_episode_id() or (
                f"strict:{self.symbol}:{int(event_ts * 1000)}"
            )
            window_low = min(
                (px for _, px in self._strict_amp_q if px > 0),
                default=price,
            )
            newly = self.state.latch_strict_drop_episode(
                self.symbol,
                episode_id,
                amplitude=amplitude,
                event_ts_s=event_ts,
                price=window_low,
            )
            dirty = True
        unlock_s = float(getattr(self.cfg, "live_amp_strict_unlock_sec", 0) or 0)
        ttl_ready = False
        if self._strict_episode_active() and not newly:
            row = self.state.strict_drop_episodes.get(self.symbol) or {}
            anchor = max(
                float(row.get("latched_ts") or 0.0),
                float(row.get("last_exit_ts") or 0.0),
            )
            ttl_ready = (
                unlock_s > 0 and anchor > 0
                and float(event_ts) - anchor >= unlock_s
            )
        amp_quiet = amplitude is None or amplitude < episode_min
        consider_end = (
            self._strict_episode_active()
            and not newly
            and (ttl_ready or (unlock_s <= 0 and amp_quiet))
        )
        if consider_end:
            recovery_confirmed = (
                False
                if ttl_ready
                else self._strict_recovery_window_confirmed(event_ts, price)
            )
            ending_snapshot = dict(
                self.state.strict_drop_episodes.get(self.symbol) or {}
            )
            tombstones_snapshot = [
                dict(item) for item in self.state.strict_drop_episode_tombstones.get(
                    self.symbol, []
                )
            ]
            ended = self.state.maybe_end_strict_drop_episode(
                self.symbol,
                event_ts_s=event_ts,
                price=price,
                cfg=self.cfg,
                symbol_busy=self._strict_symbol_busy(),
                recovery_window_confirmed=recovery_confirmed,
                external_order_busy=(
                    self._strict_oms_entry_busy()
                    if (ttl_ready or recovery_confirmed)
                    else False
                ),
            )
            if ended:
                name = self.symbol.replace("/USDT:USDT", "")
                try:
                    persisted = self.state.save_positions()
                except Exception:
                    persisted = False
                if persisted is False:
                    # 结束证据没落盘就不得降档；当前进程也恢复旧 episode。
                    if ending_snapshot:
                        self.state.strict_drop_episodes[self.symbol] = ending_snapshot
                    if tombstones_snapshot:
                        self.state.strict_drop_episode_tombstones[
                            self.symbol
                        ] = tombstones_snapshot
                    else:
                        self.state.strict_drop_episode_tombstones.pop(
                            self.symbol, None,
                        )
                    log.error(
                        "[%s] 严格档结束持久化失败，保持锁存",
                        self.symbol,
                    )
                    return
                self._strict_recovery_started_ts = 0.0
                if ttl_ready:
                    hours = unlock_s / 3600.0
                    log.info(
                        "[%s] 🔓 高振幅严格档 %.0fh 解禁 | price=%.8f",
                        self.symbol, hours, price,
                    )
                    self.state.evt(
                        "🔓", f"{name} 高振幅严格档已满 {hours:.0f}h，解禁",
                    )
                else:
                    log.info(
                        "[%s] 🔓 高振幅瀑布周期结束 | price=%.8f",
                        self.symbol, price,
                    )
                    self.state.evt("🔓", f"{name} 高振幅瀑布已恢复，严格档结束")
                self._last_strict_persist_mono = mono_ts()
                return
        if newly:
            # 恢复计时必须跟着新 episode 从零起算。留着上一轮的起点会让
            # 「整窗价格都站在低点+10%之上」这一检查提前用旧起点过关，
            # 本轮低点一滑出 3 分钟振幅窗就可能早解锁严格档。
            self._strict_recovery_started_ts = 0.0
            # 可能先按普通档认到左脚，随后 3 分钟振幅才跨过 episode 门槛。
            # 此时必须作废旧 A，不能只在后面把 B 抬高。
            if self.es.status != EngineStatus.IDLE:
                latest_price = self._strict_amp_q[-1][1] if self._strict_amp_q else 0.0
                self._reset(
                    "strict_episode:latched_requalify", latest_price, event_ts,
                )
            name = self.symbol.replace("/USDT:USDT", "")
            log.warning(
                "[%s] 🔒 高振幅严格档锁存 | 3m振幅=%.2f%% 门槛=%.2f%% episode=%s",
                self.symbol, amplitude * 100, episode_min * 100, episode_id,
            )
            self.state.evt(
                "🔒",
                f"{name} 高振幅{amplitude*100:.1f}% → 整次急跌按严格档",
            )
            self.state.save_positions()
            self._last_strict_persist_mono = mono_ts()
        elif dirty and mono_ts() - self._last_strict_persist_mono >= 30.0:
            # 最低价/最后高振幅时间也要落盘，但不在逐笔路径每笔写文件。
            self.state.save_positions()
            self._last_strict_persist_mono = mono_ts()

    def _raw_trade_amplitude(self, event_ts):
        if self._amp_index.matches(self.trades_q):
            return self._amp_index.amplitude(event_ts)
        # External/legacy fixtures may replace or seed the deque directly.
        from core.paper_shadow import amp1_from_trades
        return amp1_from_trades(self.trades_q, now_ts=event_ts)

    def _live_amp_for_gate(self, event_ts: float) -> float | None:
        amp1 = self._raw_trade_amplitude(event_ts)
        if self._strict_episode_active():
            strict_min = float(self.cfg.live_amp_strict_min)
            return max(float(amp1 or 0.0), strict_min)
        return amp1

    def _reserve_strict_candidate_durable(
        self, episode_id: str, candidate_id: str, foot_low: float,
    ) -> tuple[bool, str]:
        undo = self.state.snapshot_strict_emit_state(self.symbol, episode_id)
        ok, reason = self.state.reserve_strict_candidate(
            self.symbol, episode_id, candidate_id, foot_low, self.cfg,
        )
        if not ok:
            return False, reason
        self._strict_reserve_undo = (episode_id, candidate_id, undo)
        # 候选入队到 fill 之间也可能崩溃。已消费的脚要先落盘，
        # 持久化失败时 fail-closed，不把信号送进 Executor。
        try:
            persisted = self.state.save_positions()
        except Exception:
            persisted = False
        if persisted is False:
            self._rollback_strict_candidate(candidate_id, persist=False)
            return False, "strict_episode_persist_failed"
        self._last_strict_persist_mono = mono_ts()
        return True, ""

    def _rollback_strict_candidate(
        self, candidate_id: str, *, persist: bool,
    ) -> None:
        """占位成功但信号没进队列时，把脚位和 inflight 一起退回去。"""
        undo = getattr(self, "_strict_reserve_undo", None)
        self._strict_reserve_undo = None
        self.state.release_strict_candidate(self.symbol, candidate_id)
        if not undo:
            return
        episode_id, reserved_cid, snapshot = undo
        if str(reserved_cid or "") != str(candidate_id or ""):
            return
        restored = self.state.restore_strict_emit_state(
            self.symbol, episode_id, snapshot, candidate_id,
        )
        if not restored or not persist:
            return
        # 占位已经落过盘，回滚也必须落盘，否则重启后这个脚仍算已发射。
        try:
            if self.state.save_positions() is False:
                raise RuntimeError("save_positions returned False")
            self._last_strict_persist_mono = mono_ts()
        except Exception as exc:
            log.error(
                "[%s] 严格档脚位回滚未能落盘，重启后该脚仍会被当已发射: %s",
                self.symbol, exc,
            )

    def _update_discovery_observation(self, **fields) -> None:
        discovery_id, discovery_source, meta = self._research_discovery()
        if not discovery_id or not meta:
            return
        for key, value in fields.items():
            if value is not None:
                meta[key] = value
        store = getattr(self.state, "research_store", None)
        if store is None or not self.cfg.research_telemetry_enabled:
            return
        try:
            store.link_discovery(
                discovery_id=discovery_id,
                discovery_source=discovery_source,
                warmup_rank=meta.get("warmup_rank"),
                crash_rank=meta.get("crash_rank"),
                engine_started_ts_s=meta.get("engine_started_ts_s"),
                first_trade_coverage_s=meta.get("first_trade_coverage_s"),
                pool_residence_duration_s=max(
                    0.0, time.time() - float(meta.get("entered_ts_s") or time.time())
                ),
            )
        except Exception:
            pass

    def _research_stage(self, stage: str, decision: str, reason: str = "", **context) -> None:
        store = getattr(self.state, "research_store", None)
        if store is None or not self.cfg.research_telemetry_enabled:
            return
        try:
            if decision == "rejected":
                self._last_research_reject_reason = f"{stage}:{reason or 'rejected'}"
            discovery_id, discovery_source, _ = self._research_discovery()
            store.record_funnel_event(
                candidate_id=self._research_candidate_id(), strategy="r45",
                symbol=self.symbol, stage=stage, decision=decision,
                reason=reason, context=context,
                discovery_id=discovery_id, discovery_source=discovery_source,
            )
        except Exception:
            pass

    def _micro_capture(self, frame_reason: str) -> None:
        """只入有界研究队列；异常必须与交易状态机隔离。"""
        observer = getattr(self.state, "microstructure_observer", None)
        if observer is not None:
            try:
                observer.capture_event(self.symbol, frame_reason)
            except Exception:
                pass
        wall = getattr(self.state, "wall_ledger_observer", None)
        capture = getattr(wall, "request_raw_capture", None)
        if callable(capture) and frame_reason in {
            "left_foot", "right_foot", "signal_confirmed",
            "signal_emitted", "signal_queue_rejected", "paper_depth_bypass",
        }:
            try:
                capture(
                    self.symbol,
                    f"r45_{frame_reason}",
                    post_s=300.0 if frame_reason == "left_foot" else 60.0,
                )
            except Exception:
                pass

    # ── 启动：REST 预热 + 登记公共行情 ──────────────────────────────
    async def start(self, exchange) -> None:
        log.info(f"[{self.symbol}] R45 Engine 启动")
        self._exchange = exchange
        self._update_discovery_observation(engine_started_ts_s=time.time())
        try:
            await asyncio.wait_for(
                self._init_h24_max(exchange),
                timeout=self._STARTUP_REST_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError:
            log.warning(
                f"[{self.symbol}] h24_max 初始化超过 "
                f"{self._STARTUP_REST_TIMEOUT_SECONDS:.0f}s，回退ticker"
            )
        # 预热池本来就会持续积累成交；只有临时加入的急跌币需要补回刚才的现场。
        if self.symbol in self.state.crash_meta:
            try:
                await asyncio.wait_for(
                    self._backfill_recent_trades(exchange),
                    timeout=self._STARTUP_REST_TIMEOUT_SECONDS,
                )
            except asyncio.TimeoutError:
                log.warning(
                    f"[{self.symbol}] 急跌成交补录超过 "
                    f"{self._STARTUP_REST_TIMEOUT_SECONDS:.0f}s，转实时预热"
                )
        async with self.state.lock:
            self.state.engine_states[self.symbol] = self.es
            self.state.trade_deques[self.symbol] = self.trades_q
        self._micro_capture("engine_started")
        self._tasks = [
            asyncio.create_task(self._h24_refresh_loop(exchange), name=f"h24_{self.symbol}"),
        ]
        feed = getattr(self.state, "trade_feed", None)
        if feed is not None and hasattr(feed, "register_engine"):
            feed.register_engine(self)
        else:
            log.warning(f"[{self.symbol}] 无公共行情监督器，本币不接逐笔")

    async def stop(self) -> None:
        log.info(f"[{self.symbol}] R45 Engine 停止")
        cid = self.state.research_candidate_ids.get(self.symbol, "")
        if cid:
            if self.es.current_price > 0:
                self._record_research(
                    self.es.current_price, time.time(), "engine_removed", self.es,
                    0.0, [], decision="rejected", reject_reason="engine_removed:watchlist_removed",
                    candidate_id=cid,
                )
            self._research_stage("engine_removed", "closed", "watchlist_removed")
            self.state.research_candidate_ids.pop(self.symbol, None)
            self._last_research_reject_reason = ""
        self._micro_capture("engine_removed")
        self._near_miss_end("engine_removed")
        feed = getattr(self.state, "trade_feed", None)
        if feed is not None and hasattr(feed, "unregister_engine"):
            try:
                feed.unregister_engine(self.symbol, self)
            except Exception:
                pass
        await abandon_cancelled_tasks(self._tasks)
        self._tasks.clear()
        self._exchange = None
        async with self.state.lock:
            self.state.engine_states.pop(self.symbol, None)
            self.state.trade_deques.pop(self.symbol, None)

    def ingest_live_trade(self, trade: dict) -> None:
        try:
            self._on_trade(trade)
        except Exception as e:
            log.warning(
                f"[{self.symbol}] _on_trade 处理异常: {e}",
                exc_info=True,
            )

    def handle_stream_gap(self, reason: str = "stream_gap") -> None:
        self.trades_q.clear()
        self._amp_index.clear()
        self._fall_trades_q.clear()
        self._last_trade_event_ts = 0.0
        self._tot_vol = self._buy_vol = self._sell_vol = 0.0
        self._first_trade_ts = 0.0
        self._near_miss_end("stream_gap")
        observer = getattr(self.state, "microstructure_observer", None)
        if observer is not None:
            try:
                observer.mark_stream_gap(self.symbol, "actual_stream_gap")
            except Exception:
                pass
        self._reset("stream_gap")

    def _remember_trade(self, trade: dict) -> bool:
        """记录成交唯一键；已见过返回 False。"""
        trade_id = trade.get("id")
        if trade_id not in (None, ""):
            key = ("id", str(trade_id))
        else:
            key = (
                "raw",
                trade.get("timestamp"),
                trade.get("price"),
                trade.get("amount"),
                trade.get("side"),
            )
        if key in self._seen_trade_keys:
            return False
        if len(self._seen_trade_order) >= self._seen_trade_limit:
            old = self._seen_trade_order.popleft()
            self._seen_trade_keys.discard(old)
        self._seen_trade_order.append(key)
        self._seen_trade_keys.add(key)
        return True

    async def _backfill_recent_trades(self, exchange) -> None:
        """急跌币启动时补最近约 1~3 分钟成交，只预热状态，不在回放中发信号。"""
        lookback_sec = int(max(60, self.cfg.dq_warmup_sec + 10, self._get_window()))
        lookback_sec = min(180, lookback_sec)
        since_ms = int((time.time() - lookback_sec) * 1000)
        try:
            trades = await exchange.fetch_trades(
                self.symbol, since=since_ms, limit=1000
            )
        except Exception as exc:
            log.debug(f"[{self.symbol}] 急跌成交补录失败，继续实时预热: {exc}")
            return
        if not trades:
            return
        trades = sorted(trades, key=lambda t: float(t.get("timestamp") or 0))
        ingested = 0
        oldest_event_ts = 0.0
        newest_event_ts = 0.0
        for trade in trades:
            raw_ts = float(trade.get("timestamp") or 0)
            if raw_ts <= 0:
                continue
            if self._on_trade(trade, evaluate=False):
                event_ts = raw_ts / 1000.0
                oldest_event_ts = oldest_event_ts or event_ts
                newest_event_ts = event_ts
                ingested += 1
        if not ingested:
            return
        # 让热身时间按真实成交覆盖计算；覆盖不够时，原有数据质量门仍会继续等待。
        self._first_trade_ts = min(now_ts(), oldest_event_ts)
        coverage = max(0.0, newest_event_ts - oldest_event_ts)
        self._update_discovery_observation(first_trade_coverage_s=coverage)
        log.info(
            f"[{self.symbol}] 急跌成交补录 {ingested} 笔，覆盖 {coverage:.1f}s，接入实时流"
        )

    def _ingest_1h_klines(self, klines) -> None:
        """同一批 1h：ATR/h24 用最近 25 根；全文缓存给快照 1h/4h 结构位。"""
        rows = [k for k in (klines or []) if k]
        try:
            rows.sort(key=lambda k: int(k[0]))
        except (TypeError, ValueError, IndexError):
            rows = list(klines or [])
        self._htf_1h_klines = rows
        self._htf_1h_fetched_ts = time.time()
        atr_rows = atr_window_klines(rows)
        now_ms = int(time.time() * 1000)
        cutoff = now_ms - 86_400_000
        highs = [k[2] for k in rows if k and k[0] >= cutoff]
        if highs:
            self._h24_max = max(highs)
        elif not rows:
            self._h24_max = 0.0
        self._trailing_atr_pct = calc_trailing_atr_pct(atr_rows, self.cfg)
        if getattr(self.cfg, "live_r45_entry_source", "legacy") == "fourth" and len(atr_rows) >= 25:
            self.state.fourth_atr_cache[self.symbol] = (self._htf_1h_fetched_ts, self._trailing_atr_pct)

    # ── h24_max: 24h 滚动最高价（精确版，JIT 的 h24_arr 实盘等价物）────
    async def _init_h24_max(self, exchange) -> None:
        """启动时拉 1h K 线初始化 h24_max、ATR，并缓存给结构位快照。"""
        try:
            klines = await exchange.fetch_ohlcv(
                self.symbol, '1h', limit=_HTF_1H_LIMIT
            )
            self._ingest_1h_klines(klines)
            log.debug(
                f"[{self.symbol}] h24_max={self._h24_max:.6f} "
                f"({len(self._htf_1h_klines)} 1h) "
                f"atr={self._trailing_atr_pct*100:.1f}%"
            )
        except Exception as e:
            log.warning(f"[{self.symbol}] h24_max 初始化失败(回退ticker): {e}")

    async def _h24_refresh_loop(self, exchange) -> None:
        """每 30 分钟重新拉 1h K 线，刷新 h24_max（淘汰过期高点）"""
        fourth = getattr(self.cfg, "live_r45_entry_source", "legacy") == "fourth"
        next_regular = time.monotonic() + self._H24_REFRESH_SECONDS
        while True:
            try:
                await asyncio.sleep(60 if fourth else self._H24_REFRESH_SECONDS)
                if fourth and time.monotonic() < next_regular:
                    shadow = self.state.radar_fourth_shadow
                    cached_since, _ = self.state.fourth_atr_cache.get(self.symbol, (0.0, 0.0))
                    if shadow is None or not shadow.wants_quote(self.symbol) or time.time() - cached_since < 1740:
                        continue
                next_regular = time.monotonic() + self._H24_REFRESH_SECONDS
                klines = await exchange.fetch_ohlcv(
                    self.symbol, '1h', limit=_HTF_1H_LIMIT
                )
                self._ingest_1h_klines(klines)
            except asyncio.CancelledError:
                break
            except Exception as e:
                log.debug(f"[{self.symbol}] h24_max 刷新失败: {e}")

    def _get_drop_24h(self, price: float) -> float:
        """精确 24h 跌幅 = (h24_max - price) / h24_max，与 JIT 的 dr 语义一致"""
        h24 = self._h24_max
        if h24 <= 0:
            coin = self.state.history_data.get(self.symbol)
            if coin and coin.pct_change_24h < 0:
                return abs(coin.pct_change_24h)
            return 0.0
        if price >= h24:
            return 0.0
        return (h24 - price) / h24

    # ── 逐笔事件处理 ─────────────────────────────────────────────────
    def _on_trade(self, trade: dict, *, evaluate: bool = True) -> bool:
        ts    = trade.get("timestamp", 0) / 1000.0
        price = trade.get("price", 0.0)
        amount= trade.get("amount", 0.0)
        side  = trade.get("side", "")

        if not price or price <= 0 or not ts:
            return False
        # WS 重连/补发可能夹入“未见过但更旧”的成交。队列、成交量和 5m 桶都按
        # 时间单调递增维护，乱序写入会让旧量无法从队首淘汰，并把 W 底桶倒退。
        if self._last_trade_event_ts and ts < self._last_trade_event_ts:
            log.debug(
                f"[{self.symbol}] 忽略乱序成交: {ts:.3f} < "
                f"{self._last_trade_event_ts:.3f}"
            )
            return False
        if not self._remember_trade(trade):
            return False
        self._last_trade_event_ts = ts

        if self._first_trade_ts == 0.0:
            self._first_trade_ts = now_ts()

        if price > self._h24_max:
            self._h24_max = price

        # R19② 维护 5min K 线 (low, high) 缓冲，供 W 底检测（ts 为秒；空桶不补，符合逐笔语义）
        bucket = int(ts // 300)
        if self._db_bucket == 0:
            self._db_bucket = bucket
            self._db_cur_low = price
            self._db_cur_high = price
        elif bucket != self._db_bucket:
            self._db_bars.append((self._db_cur_low, self._db_cur_high))
            self._db_bucket = bucket
            self._db_cur_low = price
            self._db_cur_high = price
        else:
            if price < self._db_cur_low:
                self._db_cur_low = price
            if price > self._db_cur_high:
                self._db_cur_high = price

        record = {"timestamp": ts, "price": price, "amount": amount, "side": side}
        self.trades_q.append(record)
        self._amp_index.append(record)
        self._fall_trades_q.append(record)
        fall_cutoff = ts - _FALL_KEEP_S
        fq = self._fall_trades_q
        while fq and fq[0].get("timestamp", 0) < fall_cutoff:
            fq.popleft()
        self._record_strict_amp_price(ts, price)
        vol_usdt = price * amount
        self._tot_vol += vol_usdt
        if side == "buy":
            self._buy_vol += vol_usdt
        elif side == "sell":
            self._sell_vol += vol_usdt

        window = self._get_window()
        # 队列里存的是交易所成交事件时间，淘汰基准也必须用事件时间。
        # 用本地墙上时钟会让有效窗口被「本地时钟 − 事件时间」压缩（网络延迟 +
        # 处理排队），而 vol_rate 仍按名义 window 相除，放量倍数被系统性低估，
        # 循环越卡低估越多。这里与 _fall_trades_q 的事件时间口径对齐。
        cutoff = ts - window
        tq = self.trades_q
        while tq and tq[0].get("timestamp", 0) < cutoff:
            old = tq.popleft()
            self._amp_index.popleft(old)
            ovol = old.get("price", 0.0) * old.get("amount", 0.0)
            self._tot_vol -= ovol
            oside = old.get("side")
            if oside == "buy":
                self._buy_vol -= ovol
            elif oside == "sell":
                self._sell_vol -= ovol
        if self._tot_vol < 0: self._tot_vol = 0.0
        if self._buy_vol < 0: self._buy_vol = 0.0
        if self._sell_vol < 0: self._sell_vol = 0.0

        # 旁路微观研究只更新固定长度内存桶，不等待、不写库。
        observer = getattr(self.state, "microstructure_observer", None)
        if observer is not None:
            try:
                observer.ingest_trade(
                    self.symbol, trade,
                    pool_membership="actual", deduplicate=False,
                )
            except Exception:
                pass

        if evaluate:
            self._tick(price, ts, window)
            if self._near_miss_ep is not None:
                self._near_miss_feed(price, ts)

        self.es.current_price = price
        self.es.updated_at    = now_ts()
        return True

    # ── 核心状态机 Tick (R45) ────────────────────────────────────────
    def _tick(self, price: float, trade_ts: float, window: int) -> None:
        # BTC 辅助 R45：每 tick 喂价，跟踪 BTC 下杀窗口内该币 cascade/armed/confirmed（不受冷却影响）
        self._feed_assist(price, int(trade_ts * 1000))
        self._update_strict_episode(trade_ts, price)

        # 高振幅急跌不允许同币并发候选：信号已入队、正在开仓或已有持仓时，
        # Engine 层直接停止该币状态机，不依赖 Executor 事后拒单。
        if self._strict_episode_active() and self._strict_symbol_busy():
            if self.es.status != EngineStatus.IDLE:
                self._reset_state_only()
            return

        # _emit_signal 同步执行完必回 IDLE；逐笔开头还是 CONFIRMED，说明上次发射中途抛了异常。
        # 不动严格档占位：异常可能发生在入队之后，占位由 Executor 释放。
        if self.es.status == EngineStatus.CONFIRMED:
            log.warning(f"[{self.symbol}] 状态机停在 CONFIRMED（上次发射异常），复位到 IDLE")
            self.state.research_candidate_ids.pop(self.symbol, None)
            self._reset_state_only()

        if mono_ts() < self._cooldown_until:
            return

        # R45: per-coin 小黑屋检查
        now_ms = int(time.time() * 1000)
        sym_cb = self.state.cb_until.get(self.symbol, 0) if isinstance(self.state.cb_until, dict) else 0
        if sym_cb > 0 and now_ms < sym_cb:
            return
        # R19③ 绝对硬冷却：提前拦截，避免状态机在拉黑期内空转推进（executor 端也会再拒一次）
        sym_hard_cd = self.state.hard_cd_until.get(self.symbol, 0) if isinstance(self.state.hard_cd_until, dict) else 0
        if sym_hard_cd > 0 and now_ms < sym_hard_cd:
            return

        es = self.es
        stats = {
            "total_vol": self._tot_vol,
            "buy_vol":   self._buy_vol,
            "sell_vol":  self._sell_vol,
            "cvd":       self._buy_vol - self._sell_vol,
        }

        # R45: drop_24h 前置过滤 — 精确版 (h24_max - price) / h24_max
        drop_24h = self._get_drop_24h(price)

        if getattr(self.cfg, "live_r45_entry_source", "legacy") == "fourth":
            return

        if es.status == EngineStatus.IDLE:
            if drop_24h < self.cfg.drop24h_entry_min:
                return
            # 雷达可以继续观察极端暴跌，但信号层必须执行真实跌幅封顶。
            # executor 还会用 Signal.drop_24h 再检查一次，避免热调/并发绕过。
            if self.cfg.drop_cap < 1.0 and drop_24h > self.cfg.drop_cap:
                return
            self._check_left_foot(price, stats, window, trade_ts, drop_24h)

        elif es.status == EngineStatus.LEFT_FOOT:
            self._check_right_foot(price, stats, window, trade_ts)

        elif es.status == EngineStatus.RIGHT_FOOT:
            self._check_confirmed(price, stats, trade_ts)

    # ── ④ 数据质量：只记账，不再硬拦 ─────────────────────────────
    def _data_quality_reason(self) -> str | None:
        """质量门已拆除。仍写 cockpit 快照（gate 视为关闭），永不拒信号。"""
        evaluated_ts_s = time.time()
        c = self.cfg
        snapshot = build_data_eligibility_snapshot(
            symbol=self.symbol,
            trades=self.trades_q,
            first_trade_ts_s=self._first_trade_ts,
            cfg=c,
            evaluated_ts_s=evaluated_ts_s,
        )
        data = snapshot.to_dict()
        self.state.data_eligibility_by_symbol[self.symbol] = data
        return None

    def _read_micro_signal_metrics(self) -> dict | None:
        """优先用微观相机；相机关着时用引擎 60s 成交窗，口径对齐 1 秒桶。"""
        observer = getattr(self.state, "microstructure_observer", None)
        if observer is not None and getattr(observer, "enabled", False):
            try:
                frame = observer.build_frame(self.symbol, "micro_gate_snapshot")
            except Exception as e:
                log.warning(f"[{self.symbol}] micro_gate build_frame 失败，改用引擎成交窗: {e}")
                frame = None
            if isinstance(frame, dict):
                try:
                    valid_windows = json.loads(frame.get("valid_windows_json") or "{}")
                except (TypeError, ValueError, json.JSONDecodeError):
                    valid_windows = {}
                return {
                    "buy5": frame.get("aggressive_buy_5s_ratio"),
                    "imb5": frame.get("aggressive_flow_imbalance_5s_ratio"),
                    "buy60": frame.get("aggressive_buy_60s_ratio"),
                    "fade": frame.get("sell_pressure_fading_60s_vs_300s_ratio"),
                    "input_valid": frame.get("input_valid"),
                    "invalid_reason": frame.get("invalid_reason") or "",
                    "max_gap_ms": frame.get("max_gap_ms"),
                    "last_event_age_ms": frame.get("last_event_age_ms"),
                    "cvd_notional_60s_usdt": frame.get("cvd_notional_60s_usdt"),
                    "price_change_5s_ratio": frame.get("price_change_5s_ratio"),
                    "price_change_60s_ratio": frame.get("price_change_60s_ratio"),
                    "trade_count_60s": frame.get("trade_count_60s"),
                    "valid_window_60s": int(bool(valid_windows.get("60s"))),
                    "frame_end_ts_ms": frame.get("frame_end_ts_ms"),
                    # 仅供同拍研究相机复用；不进入门判断。
                    "_frame": dict(frame),
                    "source": "microstructure",
                }
        return metrics_from_trades(getattr(self, "_fall_trades_q", None) or ())

    def _micro_flow_gates_should_block(
        self,
        price: float,
        trade_ts: float,
        entry_type: str,
        es: EngineState,
        regime_flags: list,
        candidate_id: str,
        name: str,
    ) -> bool:
        """M1/M2/H2 观察门。硬拦已拆除：永远返回 False（继续 emit）。

        开关全关 → 零行为。缺帧 / 缺指标 fail-open。只写 funnel，MODE=block 也不丢信号。
        """
        cfg = self.cfg
        h2_on = bool(getattr(cfg, "micro_input_valid_gate_enabled", False))
        m1_on = bool(getattr(cfg, "micro_flow5_gate_enabled", False))
        m2_on = bool(getattr(cfg, "micro_fake_flip_gate_enabled", False))
        if not h2_on and not m1_on and not m2_on:
            return False

        metrics = getattr(es, "_live_signal_micro_metrics", None)
        if not isinstance(metrics, dict):
            metrics = self._read_micro_signal_metrics()
        if metrics is None:
            log.info(f"[{self.symbol}] micro_gate 读不到指标，fail-open 放行")
            return False
        es._live_signal_micro_metrics = metrics

        buy5 = metrics.get("buy5")
        imb5 = metrics.get("imb5")
        buy60 = metrics.get("buy60")
        fade = metrics.get("fade")
        input_valid = metrics.get("input_valid")
        invalid_reason = metrics.get("invalid_reason") or ""
        ctx = {
            "buy5": buy5, "imb5": imb5, "fade": fade, "buy60": buy60,
            "input_valid": input_valid, "invalid_reason": invalid_reason,
            "max_gap_ms": metrics.get("max_gap_ms"),
            "last_event_age_ms": metrics.get("last_event_age_ms"),
        }

        if h2_on:
            triggered, reason = evaluate_micro_input_valid_gate(
                input_valid=input_valid if input_valid is None else int(input_valid),
                invalid_reason=invalid_reason,
            )
            if reason == "metrics_unavailable":
                log.info(f"[{self.symbol}] micro_input_valid 缺 input_valid，observe fail-open")
                triggered = False
            if triggered:
                self._research_stage("micro_input_valid", "observe_reject", reason, **ctx)
                log.info(
                    f"[{self.symbol}] micro_input_valid observe_reject {reason} "
                    f"input_valid={input_valid} max_gap_ms={ctx.get('max_gap_ms')} (hard block removed)"
                )

        if m1_on:
            triggered, reason = evaluate_micro_flow5_gate(
                buy5=buy5 if buy5 is None else float(buy5),
                imb5=imb5 if imb5 is None else float(imb5),
                buy_min=float(getattr(cfg, "flow5_buy_min", 0.70)),
                imb_min=float(getattr(cfg, "flow5_imb_min", 0.30)),
            )
            if reason == "metrics_unavailable":
                log.info(f"[{self.symbol}] micro_flow5_gate 缺字段，fail-open")
            elif triggered:
                self._research_stage(
                    "micro_flow5_gate", "observe_reject", reason, **ctx,
                )
                log.info(
                    f"[{self.symbol}] micro_flow5_gate observe_reject {reason} "
                    f"buy5={buy5} imb5={imb5} (hard block removed)"
                )

        if m2_on:
            triggered, reason = evaluate_micro_fake_flip_gate(
                buy5=buy5 if buy5 is None else float(buy5),
                imb5=imb5 if imb5 is None else float(imb5),
                fade=fade if fade is None else float(fade),
                buy60=buy60 if buy60 is None else float(buy60),
                buy_min=float(getattr(cfg, "flow5_buy_min", 0.70)),
                imb_min=float(getattr(cfg, "flow5_imb_min", 0.30)),
                buy60_max=float(getattr(cfg, "fake_flip_buy60_max", 0.40)),
                fade_max=0.0,
            )
            if reason == "metrics_unavailable":
                log.info(f"[{self.symbol}] micro_fake_flip_gate 缺字段，fail-open")
            elif triggered:
                self._research_stage(
                    "micro_fake_flip_gate", "observe_reject", reason, **ctx,
                )
                log.info(
                    f"[{self.symbol}] micro_fake_flip_gate observe_reject {reason} "
                    f"buy5={buy5} imb5={imb5} fade={fade} buy60={buy60} (hard block removed)"
                )

        return False

    def _continuation_risk_should_block(
        self,
        price: float,
        trade_ts: float,
        entry_type: str,
        es: EngineState,
        regime_flags: list,
        candidate_id: str,
        name: str,
    ) -> bool:
        """A/B 通过后的三项独立风险策略；单项缺测时 fail-open。"""
        cfg = self.cfg
        if not bool(getattr(cfg, "live_continuation_risk_enabled", False)):
            es._live_continuation_risk_snapshot = {
                "gate_enabled": 0,
                "decision": "disabled",
                "reason": "",
            }
            return False

        fall_mode = str(getattr(
            cfg, "live_continuous_fall_mode", "observe",
        ) or "observe").strip().lower()
        anchor_mode = str(getattr(
            cfg, "live_anchor_bounce_mode", "observe",
        ) or "observe").strip().lower()
        structural_mode = str(getattr(
            cfg, "live_deep_drop_oi_mode", "observe",
        ) or "observe").strip().lower()

        metrics = self._read_micro_signal_metrics()
        if isinstance(metrics, dict):
            es._live_signal_micro_metrics = metrics
        fall_blocked, fall_reason = evaluate_continuous_fall_gate(
            price_change_5s_ratio=(metrics or {}).get("price_change_5s_ratio"),
            price_change_60s_ratio=(metrics or {}).get("price_change_60s_ratio"),
            cvd_notional_60s_usdt=(metrics or {}).get("cvd_notional_60s_usdt"),
            valid_window_60s=(metrics or {}).get("valid_window_60s"),
        )

        anchor_max = float(getattr(
            cfg, "live_continuation_risk_anchor_bounce_max", 0.018,
        ))
        anchor_blocked, anchor_reason, anchor_bounce = evaluate_anchor_bounce_gate(
            signal_price=price,
            anchor_price=es.anchor_price,
            bounce_max=anchor_max,
        )

        coin = (getattr(self.state, "history_data", None) or {}).get(self.symbol)
        raw_drop = getattr(coin, "pct_change_24h", None) if coin is not None else None
        try:
            drop_24h = float(raw_drop) if raw_drop is not None else None
        except (TypeError, ValueError):
            drop_24h = None

        cache = getattr(self.state, "pool_crowd_cache", None)
        crowd = cache.get(self.symbol) if isinstance(cache, dict) else None
        crowd = crowd if isinstance(crowd, dict) else {}
        raw_oi = crowd.get("oi_change_24h_ratio")
        try:
            oi_change_24h = float(raw_oi) if raw_oi is not None else None
        except (TypeError, ValueError):
            oi_change_24h = None
        oi_status = (crowd.get("crowd_metric_status") or {}).get("oi_amount") or {}
        oi_complete_24h = oi_status.get("complete_24h") in (1, True, "1")
        fetched_ts = crowd.get("crowd_fetched_ts_s")
        try:
            crowd_age_s = max(0.0, now_ts() - float(fetched_ts)) if fetched_ts else None
        except (TypeError, ValueError):
            crowd_age_s = None

        drop_min = float(getattr(cfg, "live_continuation_risk_drop24_min", 0.10))
        oi_min = float(getattr(cfg, "live_continuation_risk_oi24_min", 0.05))
        max_age_s = float(getattr(cfg, "live_continuation_risk_max_age_s", 1800.0))
        structural_blocked, structural_reason = evaluate_continuation_risk_gate(
            drop_24h_ratio=drop_24h,
            oi_change_24h_ratio=oi_change_24h,
            oi_complete_24h=oi_complete_24h,
            crowd_age_s=crowd_age_s,
            drop_min=drop_min,
            oi_rise_min=oi_min,
            max_age_s=max_age_s,
        )
        components = (
            ("continuous_fall", fall_mode, fall_blocked, fall_reason),
            ("anchor_bounce", anchor_mode, anchor_blocked, anchor_reason),
            ("deep_drop_oi", structural_mode, structural_blocked, structural_reason),
        )
        hit_reasons = [reason for _, _, hit, reason in components if hit]
        blocking_reasons = [
            reason for _, mode, hit, reason in components
            if hit and mode == "block"
        ]
        observed_reasons = [
            reason for _, mode, hit, reason in components
            if hit and mode == "observe"
        ]
        skipped_reasons = [
            reason for _, _, hit, reason in components if not hit and reason
        ]
        blocked = bool(blocking_reasons)
        reason = (
            "|".join(blocking_reasons)
            if blocked else "|".join(observed_reasons or skipped_reasons)
        )
        context = {
            "gate_enabled": 1,
            "continuous_fall_mode": fall_mode,
            "continuous_fall_hit": int(fall_blocked),
            "continuous_fall_reason": fall_reason,
            "price_change_5s_ratio": (metrics or {}).get("price_change_5s_ratio"),
            "price_change_60s_ratio": (metrics or {}).get("price_change_60s_ratio"),
            "cvd_notional_60s_usdt": (metrics or {}).get("cvd_notional_60s_usdt"),
            "micro_input_valid": (metrics or {}).get("input_valid"),
            "micro_valid_window_60s": (metrics or {}).get("valid_window_60s"),
            "anchor_bounce_mode": anchor_mode,
            "anchor_bounce_hit": int(anchor_blocked),
            "anchor_bounce_reason": anchor_reason,
            "anchor_price": es.anchor_price,
            "signal_price": price,
            "anchor_bounce_ratio": anchor_bounce,
            "anchor_bounce_max": anchor_max,
            "deep_drop_oi_mode": structural_mode,
            "structural_risk_hit": int(structural_blocked),
            "structural_risk_reason": structural_reason,
            "hit_reasons": hit_reasons,
            "blocking_reasons": blocking_reasons,
            "observed_reasons": observed_reasons,
            "skipped_reasons": skipped_reasons,
            "drop_24h_ratio": drop_24h,
            "drop_24h_source": "history_data",
            "drop_min": drop_min,
            "oi_change_24h_ratio": oi_change_24h,
            "oi_rise_min": oi_min,
            "oi_complete_24h": int(oi_complete_24h),
            "crowd_age_s": crowd_age_s,
            "crowd_max_age_s": max_age_s,
            "crowd_bundle_id": crowd.get("crowd_bundle_id"),
        }
        es._live_continuation_risk_snapshot = {
            **context,
            "decision": (
                "rejected" if blocked else (
                    "observed" if observed_reasons else (
                        "skipped" if skipped_reasons else "passed"
                    )
                )
            ),
            "reason": str(reason or ""),
        }

        for component, mode, hit, component_reason in components:
            if hit:
                component_decision = "rejected" if mode == "block" else "observe_reject"
            elif component_reason:
                component_decision = "skipped"
            else:
                component_decision = "passed"
            self._research_stage(
                f"continuation_risk_{component}",
                component_decision,
                component_reason,
                mode=mode,
            )

        if not blocked and observed_reasons:
            self._research_stage(
                "continuation_risk", "observe_reject", reason, **context,
            )
            log.info(
                "[%s] 入场风险观察命中但不拦截 reason=%s",
                self.symbol, reason,
            )
            return False
        if skipped_reasons and not blocked:
            self._research_stage("continuation_risk", "skipped", reason, **context)
            log.info(
                "[%s] 入场风险门部分数据不可用，未命中则沿用原策略放行 reason=%s",
                self.symbol, reason,
            )
            return False
        if not blocked:
            self._research_stage("continuation_risk", "passed", "", **context)
            return False

        log.info(
            "[%s] ❌ 入场风险硬拦: reason=%s 反弹=%s 5s=%s 60s=%s CVD60=%s "
            "24h=%s OI24h=%s",
            self.symbol, reason, anchor_bounce,
            (metrics or {}).get("price_change_5s_ratio"),
            (metrics or {}).get("price_change_60s_ratio"),
            (metrics or {}).get("cvd_notional_60s_usdt"), drop_24h, oi_change_24h,
        )
        self.state.evt(
            "🚫",
            f"{name} 入场风险✗ {reason}",
        )
        self._record_research(
            price, trade_ts, entry_type, es, 0.0, regime_flags,
            decision="rejected",
            reject_reason=f"continuation_risk:{reason}",
            candidate_id=candidate_id,
        )
        self._research_stage("continuation_risk", "rejected", reason, **context)
        self.state.research_candidate_ids.pop(self.symbol, None)
        self._reset_state_only()
        return True

    def _entry_quality_should_block(
        self,
        price: float,
        trade_ts: float,
        entry_type: str,
        es: EngineState,
        regime_flags: list,
        candidate_id: str,
        name: str,
    ) -> bool:
        """砸幅 + 七条微观计分。block 才拒单；缺砸幅按不放行。"""
        cfg = self.cfg
        mode = str(getattr(cfg, "live_entry_quality_mode", "observe") or "observe").strip().lower()
        if mode == "off":
            return False
        from core.entry_quality import (
            collect_entry_quality_features, evaluate_entry_quality,
        )

        dump_min = float(getattr(cfg, "live_entry_quality_dump_min", 0.05))
        score_min = int(getattr(cfg, "live_entry_quality_score_min", 3))
        metrics = getattr(es, "_live_signal_micro_metrics", None)
        if not isinstance(metrics, dict) or not isinstance(metrics.get("_frame"), dict):
            metrics = self._read_micro_signal_metrics()
            if isinstance(metrics, dict):
                es._live_signal_micro_metrics = metrics
        frame = (metrics or {}).get("_frame") if isinstance(metrics, dict) else None
        try:
            dump, features = collect_entry_quality_features(
                self.state, self.symbol, es, price=price, frame=frame, now=now_ts(),
            )
        except Exception as exc:
            log.warning(f"[{self.symbol}] 入场质量门取数失败: {exc}")
            dump, features = None, {}
        result = evaluate_entry_quality(
            dump_ratio=dump, features=features,
            dump_min=dump_min, score_min=score_min,
        )
        context = {
            "mode": mode,
            "dump_ratio": result["dump_ratio"],
            "dump_min": dump_min,
            "score": result["score"],
            "score_min": score_min,
            "hits": result["hits"],
            "missing": result["missing"],
            "frame_present": int(isinstance(frame, dict)),
            **{f"f_{k}": v for k, v in features.items()},
        }
        dump_txt = "NA" if result["dump_ratio"] is None else f"{result['dump_ratio'] * 100:.2f}%"
        if result["pass"]:
            self._research_stage("entry_quality", "passed", "", **context)
            log.info(
                "[%s] 入场质量✓ 砸幅=%s 微观=%d/%d",
                self.symbol, dump_txt, result["score"], score_min,
            )
            return False
        reason = result["reason"]
        self._entry_quality_track_reject(candidate_id, price, mode, result)
        if mode != "block":
            self._research_stage("entry_quality", "observe_reject", reason, **context)
            log.info(
                "[%s] 入场质量观察命中但不拦截 reason=%s 砸幅=%s 微观=%d/%d",
                self.symbol, reason, dump_txt, result["score"], score_min,
            )
            return False
        log.info(
            "[%s] ❌ 入场质量硬拦: reason=%s 砸幅=%s(需≤-%.1f%%) 微观=%d/%d 命中=%s",
            self.symbol, reason, dump_txt, dump_min * 100,
            result["score"], score_min, ",".join(result["hits"]),
        )
        self.state.evt(
            "🚫",
            f"{name} 入场质量✗ 砸幅{dump_txt} 微观{result['score']}/{score_min}",
        )
        self._record_research(
            price, trade_ts, entry_type, es, 0.0, regime_flags,
            decision="rejected",
            reject_reason=f"entry_quality:{reason}",
            candidate_id=candidate_id,
        )
        self._research_stage("entry_quality", "rejected", reason, **context)
        self.state.research_candidate_ids.pop(self.symbol, None)
        self._reset_state_only()
        return True

    def _entry_quality_track_reject(self, candidate_id: str, price: float,
                                    mode: str, result: dict) -> None:
        """入场质量门不过的真信号跟 1 小时价格；只记账，失败忽略。"""
        try:
            from core.left_near_miss import persist_paths, start_path
            if start_path(
                self.state, key=f"{candidate_id}|eq", kind="eq_blocked",
                symbol=self.symbol, price=price,
                record={
                    "candidate_id": candidate_id, "symbol": self.symbol,
                    "signal_price": price, "eq_mode": mode,
                    "eq_reason": result.get("reason"), "eq_score": result.get("score"),
                    "eq_dump": result.get("dump_ratio"), "eq_hits": result.get("hits"),
                },
            ):
                persist_paths(self.state, force=True)
        except Exception as exc:
            log.debug(f"[{self.symbol}] 入场质量拦单轨迹失败(忽略): {exc}")

    # ── 左脚差一点影子档：只记账，不碰 self.es、不进队列 ──────────────
    def _near_miss_probe(self, price: float, trade_ts: float, vol_ratio: float,
                         crash_depth: float | None, stage_pre: str | None,
                         live_vol_min: float, drop_24h: float) -> None:
        cfg = self.cfg
        if self._near_miss_ep is not None or not getattr(cfg, "left_near_miss_enabled", False):
            return
        try:
            near_vol = float(cfg.left_near_miss_vol_min)
            if vol_ratio is None or vol_ratio < near_vol:
                return
            if crash_depth is None:
                window_high = max(t["price"] for t in self.trades_q)
                crash_depth = (window_high - price) / window_high if window_high > 0 else 0.0
            near_depth = float(cfg.left_near_miss_depth_min)
            if crash_depth < near_depth:
                return
            from core.shadow_abs import compute_stage_pre_left, pre_left_params_at_depth
            from core.live_abs_cfg import live_abs_from_config
            from core.left_near_miss import NearMissEpisode, classify_near_miss
            if stage_pre is None:
                stage_pre = compute_stage_pre_left(
                    self._shadow_left_feat(price, vol_ratio, crash_depth),
                    pre_left_params_at_depth(cfg.crash_depth_min),
                )
            misses = classify_near_miss(
                vol_ratio=vol_ratio, depth=crash_depth, pre_left=stage_pre,
                live_vol_min=float(live_vol_min), live_depth_min=float(cfg.crash_depth_min),
                near_vol_min=near_vol, near_depth_min=near_depth,
                require_pre_left=live_abs_from_config(cfg).require_pre_left,
            )
            if not misses:
                return
            import uuid
            name = self.symbol.replace("/USDT:USDT", "").lower()
            self._near_miss_ep = NearMissEpisode(
                symbol=self.symbol,
                episode_id=f"nm_{name}_{uuid.uuid4().hex[:16]}",
                price=price, ts=trade_ts,
                info={
                    "misses": misses, "vol_ratio": vol_ratio, "crash_depth": crash_depth,
                    "pre_left": stage_pre, "drop_24h": drop_24h,
                    "live_vol_min": float(live_vol_min),
                    "live_depth_min": float(cfg.crash_depth_min),
                },
            )
        except Exception as exc:
            log.debug(f"[{self.symbol}] 差一点档起点失败(忽略): {exc}")
            self._near_miss_ep = None

    def _near_miss_feed(self, price: float, trade_ts: float) -> None:
        ep = self._near_miss_ep
        if ep is None:
            return
        try:
            if self.es.status != EngineStatus.IDLE:
                self._near_miss_end("superseded_by_live")
                return
            from core.left_near_miss import ShadowParams
            cfg = self.cfg
            params = ShadowParams(
                min_bounce=cfg.min_bounce, bounce_speed_min=cfg.bounce_speed_min,
                retrace_min=cfg.retrace_min, retrace_max=cfg.retrace_max,
                right_raise_min=cfg.right_raise_min, anchor=self._anchor_sim_cfg(),
            )
            out = ep.step(
                price, trade_ts, params,
                strict_active=self._strict_episode_active(),
                reclaim_3s=self._current_reclaim_3s,
            )
        except Exception as exc:
            log.debug(f"[{self.symbol}] 差一点档推进失败(忽略): {exc}")
            self._near_miss_ep = None
            return
        if out == "signal":
            self._near_miss_signal(ep, price, trade_ts)
        elif out.startswith("end:"):
            self._near_miss_end(out[4:])

    def _near_miss_signal(self, ep, price: float, trade_ts: float) -> None:
        self._near_miss_ep = None
        try:
            from types import SimpleNamespace
            from core.entry_quality import (
                collect_entry_quality_features, evaluate_entry_quality,
            )
            from core.left_near_miss import persist_paths, start_path
            from core.live_abs_cfg import read_pool_crowd_ls_delta
            cfg = self.cfg
            metrics = self._read_micro_signal_metrics()
            frame = metrics.get("_frame") if isinstance(metrics, dict) else None
            es_like = SimpleNamespace(
                crash_depth=ep.info.get("crash_depth"), episode_low=ep.anchor.episode_low,
            )
            dump, features = collect_entry_quality_features(
                self.state, self.symbol, es_like, price=price, frame=frame, now=now_ts(),
            )
            verdict = evaluate_entry_quality(
                dump_ratio=dump, features=features,
                dump_min=float(getattr(cfg, "live_entry_quality_dump_min", 0.05)),
                score_min=int(getattr(cfg, "live_entry_quality_score_min", 3)),
            )
            ls_delta, _ = read_pool_crowd_ls_delta(self.state, self.symbol)
            record = {
                **ep.summary(),
                "signal_price": price, "signal_ts_s": trade_ts,
                "eq_pass": int(bool(verdict["pass"])), "eq_reason": verdict["reason"],
                "eq_score": verdict["score"], "eq_dump": dump, "eq_hits": verdict["hits"],
                "account_ls_delta_24h": ls_delta,
                "has_position": int(self.symbol in (getattr(self.state, "positions", None) or {})),
            }
            if start_path(self.state, key=ep.episode_id, kind="near_miss",
                          symbol=self.symbol, price=price, record=record):
                persist_paths(self.state, force=True)
            log.info(
                f"[{self.symbol}] 👻差一点档影子信号 price={price:.8f} "
                f"misses={','.join(ep.info.get('misses') or [])} "
                f"入场质量={'过' if verdict['pass'] else '不过'}（只记账，不下单）"
            )
        except Exception as exc:
            log.debug(f"[{self.symbol}] 差一点档信号记账失败(忽略): {exc}")

    def _near_miss_end(self, reason: str) -> None:
        ep = self._near_miss_ep
        if ep is None:
            return
        self._near_miss_ep = None
        try:
            from core.left_near_miss import append_record
            append_record({"event": "episode_end", "reason": reason, "end_ts_s": time.time(),
                           **ep.summary()})
        except Exception:
            pass

    def _followup_range_anchors(self, now_ts_s: float, window_s: float) -> dict:
        """第 1 笔时间。进程启动时用成交账和上次记下的信号锚对齐，避免重启后把跟单当第 1 笔。"""
        state = self.state
        anchors = getattr(state, "followup_range_anchor", None)
        if not isinstance(anchors, dict):
            anchors = {}
            state.followup_range_anchor = anchors
        if getattr(state, "followup_range_seeded", False):
            return anchors
        from pathlib import Path

        from core.followup_range_gate import (
            campaign_anchors,
            load_open_rows,
            merge_anchors,
            read_anchor_file,
        )
        root = Path(__file__).resolve().parent.parent
        store = root / "data" / "followup_range_anchor.json"
        seeded = merge_anchors(
            campaign_anchors(load_open_rows(root / "data" / "trades.jsonl"), now_ts_s, window_s),
            read_anchor_file(store),
            now_ts_s,
            window_s,
        )
        anchors.clear()
        anchors.update(seeded)
        state.followup_range_seeded = True
        return anchors

    def _followup_range_position(self, price: float) -> float | None:
        """信号价在过去 60 秒高低区间的位置。相机有高低就用相机，否则用引擎 60 秒成交。"""
        from core.followup_range_gate import range_position, range_position_from_trades

        es = self.es
        metrics = getattr(es, "_live_signal_micro_metrics", None)
        if not isinstance(metrics, dict):
            metrics = self._read_micro_signal_metrics()
            if isinstance(metrics, dict):
                es._live_signal_micro_metrics = metrics
        frame = (metrics or {}).get("_frame") if isinstance(metrics, dict) else None
        if isinstance(frame, dict):
            valid = metrics.get("valid_window_60s") if isinstance(metrics, dict) else 0
            if valid in (1, True, "1"):
                pos = range_position(
                    price,
                    frame.get("high_price_60s") or frame.get("micro_high_60s"),
                    frame.get("low_price_60s") or frame.get("micro_low_60s"),
                )
                if pos is not None:
                    return pos
        return range_position_from_trades(
            getattr(self, "_fall_trades_q", None) or (),
            price,
        )

    def _followup_range_decision(self, price: float, trade_ts: float) -> str:
        cfg = self.cfg
        if not bool(getattr(cfg, "live_followup_range_enabled", False)):
            return "off"
        window_s = float(getattr(cfg, "live_followup_range_hours", 24) or 24) * 3600.0
        max_pos = float(getattr(cfg, "live_followup_range_max_pos", 0.35) or 0.35)
        from core.followup_range_gate import decide_followup_range

        anchors = self._followup_range_anchors(trade_ts, window_s)
        return decide_followup_range(
            anchor_ts=anchors.get(self.symbol),
            now_ts=trade_ts,
            window_s=window_s,
            position=self._followup_range_position(price),
            max_position=max_pos,
        )

    def _followup_range_arm(self, trade_ts: float) -> None:
        window_s = float(getattr(self.cfg, "live_followup_range_hours", 24) or 24) * 3600.0
        anchors = self._followup_range_anchors(trade_ts, window_s)
        anchors[self.symbol] = float(trade_ts)
        log.info(
            "[%s] 跟单下沿记下第1笔，之后 %.0f 小时内下一笔须在下沿 %.0f%%",
            self.symbol,
            float(getattr(self.cfg, "live_followup_range_hours", 24) or 24),
            float(getattr(self.cfg, "live_followup_range_max_pos", 0.35) or 0.35) * 100,
        )
        fresh = {
            symbol: ts for symbol, ts in anchors.items()
            if trade_ts - float(ts) < window_s
        }
        anchors.clear()
        anchors.update(fresh)
        from pathlib import Path

        from core.followup_range_gate import write_anchor_file

        store = Path(__file__).resolve().parent.parent / "data" / "followup_range_anchor.json"
        try:
            write_anchor_file(store, dict(anchors))
        except OSError as exc:
            log.warning("[%s] 跟单下沿锚写入失败: %s", self.symbol, exc)

    def _followup_range_should_block(
        self,
        price: float,
        trade_ts: float,
        entry_type: str,
        es: EngineState,
        regime_flags: list,
        candidate_id: str,
        name: str,
    ) -> bool:
        """跟单超出 60 秒下沿则拒绝。第 1 笔、开关关闭、高低不可用都不拦。"""
        decision = self._followup_range_decision(price, trade_ts)
        self._followup_range_pending = decision
        if decision in ("off", "arm", "allow", "fail_open"):
            if decision == "fail_open":
                log.info("[%s] 跟单下沿 60 秒高低不可用，这一笔照旧放行", self.symbol)
                self._research_stage("followup_range_bottom", "skipped", "range_unavailable")
            return False
        max_pos = float(getattr(self.cfg, "live_followup_range_max_pos", 0.35) or 0.35)
        pos = self._followup_range_position(price)
        log.info(
            "[%s] ❌ 跟单下沿硬拦: 24小时内第2笔起须在下沿 %.0f%% 以内，当前 %.0f%%",
            self.symbol, max_pos * 100, (pos or 0.0) * 100,
        )
        self.state.evt("🚫", f"{name} 跟单下沿✗ {((pos or 0.0) * 100):.0f}%")
        self._record_research(
            price, trade_ts, entry_type, es, 0.0, regime_flags,
            decision="rejected",
            reject_reason="followup_range_bottom",
            candidate_id=candidate_id,
        )
        self._research_stage(
            "followup_range_bottom", "rejected", "above_bottom",
            range_pos=pos, max_pos=max_pos,
        )
        self.state.research_candidate_ids.pop(self.symbol, None)
        self._reset_state_only()
        return True

    def _reentry_drop_should_block(
        self,
        price: float,
        trade_ts: float,
        entry_type: str,
        es: EngineState,
        regime_flags: list,
        candidate_id: str,
        name: str,
    ) -> bool:
        """6 小时内再开，信号价须比上一笔成交价至少再低一截。没有上一笔则放行。"""
        cfg = self.cfg
        if not bool(getattr(cfg, "live_reentry_drop_enabled", False)):
            return False
        from core.reentry_drop_gate import decide_reentry_drop

        window_s = float(getattr(cfg, "live_reentry_drop_hours", 6) or 6) * 3600.0
        min_drop = float(getattr(cfg, "live_reentry_drop_min", 0.05) or 0.05)
        prices = getattr(self.state, "last_entry_price", None)
        times = getattr(self.state, "recent_entry_ts", None)
        last_px = prices.get(self.symbol) if isinstance(prices, dict) else None
        seq = times.get(self.symbol) if isinstance(times, dict) else None
        last_ts = seq[-1] if isinstance(seq, list) and seq else None
        decision = decide_reentry_drop(
            last_price=last_px,
            last_ts=last_ts,
            now_ts=trade_ts,
            price=price,
            window_s=window_s,
            min_drop=min_drop,
        )
        if decision != "block":
            return False
        prev = float(last_px or 0.0)
        gap = (prev - float(price)) / prev if prev > 0 else 0.0
        log.info(
            "[%s] ❌ 连开再低硬拦: %.0f小时内须比上一笔成交价再低 %.1f%%，"
            "上一笔=%.8f 这一笔=%.8f 实际低了 %.2f%%",
            self.symbol,
            window_s / 3600.0,
            min_drop * 100,
            prev,
            float(price),
            gap * 100,
        )
        self.state.evt(
            "🚫",
            f"{name} 连开没再低 {min_drop * 100:.0f}%",
        )
        self._record_research(
            price, trade_ts, entry_type, es, 0.0, regime_flags,
            decision="rejected",
            reject_reason="reentry_drop",
            candidate_id=candidate_id,
        )
        self._research_stage(
            "reentry_drop", "rejected", "not_lower",
            last_price=prev, price=float(price), drop=gap, min_drop=min_drop,
        )
        self.state.research_candidate_ids.pop(self.symbol, None)
        self._reset_state_only()
        return True

    # ── ③ 确认扛 N 秒（用交易所事件时间计时）────────────────────────
    def _confirm_hold_ok(self, trade_ts: float, which: str) -> bool:
        """确认条件全满足后，需在交易所事件时间上持续 confirm_hold_ms 才放行。

        which 仅保留 "w"（W底）；历史调用若传其它值按 W底计时器处理。
        首次满足只记起点返回 False（继续等）；条件中断须由调用方显式清零。
        """
        cfg = self.cfg
        if not cfg.confirm_hold_enabled or cfg.confirm_hold_ms <= 0:
            return True
        now_ms = trade_ts * 1000
        since = self._confirm_ok_w_since_ms
        if since <= 0:
            self._confirm_ok_w_since_ms = now_ms
            self._micro_capture("confirm_hold_started")
            return False
        return (now_ms - since) >= cfg.confirm_hold_ms

    def _clear_confirm_hold(self, which: str = "w") -> None:
        """保持原清零语义，同时旁路记录确认条件被打断。"""
        if self._confirm_ok_w_since_ms > 0:
            self._micro_capture("confirm_hold_interrupted")
        self._confirm_ok_w_since_ms = 0.0

    # ── ① 扫单收回 sweep & reclaim ─────────────────────────────────
    def _detect_sweep_reclaim(self, price: float) -> tuple[bool, float]:
        """价格在窗口内插破关键位(7日低/近5min结构低)后又收回 → 优质左脚。返回 (命中, 质量0~1)。"""
        cfg = self.cfg
        if not cfg.sweep_reclaim_enabled or not self.trades_q:
            return False, 0.0
        last_ts = self.trades_q[-1].get("timestamp", 0)
        win_start = last_ts - cfg.sweep_reclaim_sec
        recent = [t for t in self.trades_q if t.get("timestamp", 0) >= win_start]
        if len(recent) < 5:
            return False, 0.0
        wlow = min(t.get("price", 0.0) for t in recent if t.get("price", 0.0) > 0)
        if wlow <= 0:
            return False, 0.0
        levels: list[float] = []
        coin = self.state.history_data.get(self.symbol)
        if coin and coin.low_7d > 0:
            levels.append(coin.low_7d)
        if self._db_bars:
            bar_lows = [lo for lo, hi in self._db_bars if lo > 0]
            if bar_lows:
                levels.append(min(bar_lows))
        hit = False
        quality = 0.0
        for key in levels:
            if key <= 0:
                continue
            if wlow < key * (1.0 - cfg.sweep_pierce_min) and price > key:
                pierce_depth = (key - wlow) / key
                q = min(1.0, pierce_depth / max(cfg.sweep_pierce_min, 1e-9))
                hit = True
                quality = max(quality, q)
        return hit, quality

    # ── ② 陷阱识别 trap（努力 vs 结果）──────────────────────────────
    def _detect_trap(self, buy_ratio: float, result_move: float) -> bool:
        """买盘占比高(努力大)但价格几乎不涨(结果差) → 假反弹/诱多，抄底应扣分。"""
        cfg = self.cfg
        if not cfg.trap_enabled:
            return False
        return buy_ratio >= cfg.trap_effort_ratio and result_move <= cfg.trap_result_max

    # ── A/B/S：真钱 A∧B 门（常开，无 S 门槛）+ 研究双记 ───────────────
    def _shadow_dual_enabled(self) -> bool:
        try:
            from core.shadow_dual_cfg import load_shadow_dual_config
            dual = load_shadow_dual_config()
            return bool(dual.enabled and dual.abs_dual_enabled
                        and self.cfg.research_telemetry_enabled)
        except Exception:
            return False

    def _shadow_dual_cfg(self):
        from core.shadow_dual_cfg import load_shadow_dual_config
        return load_shadow_dual_config()

    def _shadow_left_feat(self, price: float, spike_ratio: float, crash_depth: float) -> dict:
        coin = self.state.history_data.get(self.symbol)
        g7 = None
        if coin and getattr(coin, "low_7d", 0) and coin.low_7d > 0 and price > 0:
            g7 = price / coin.low_7d - 1.0
        oi = self.state.oi_data.get(self.symbol) or {}
        oi_chg = oi.get("d15m")
        if oi_chg is not None:
            try:
                oi_chg = float(oi_chg)
            except (TypeError, ValueError):
                oi_chg = None
        oi_chg_3h = oi.get("d3h")
        if oi_chg_3h is not None:
            try:
                oi_chg_3h = float(oi_chg_3h)
            except (TypeError, ValueError):
                oi_chg_3h = None
        # depth60：若有 episode 高点用更大窗跌深，否则与 depth3 同值
        depth60 = crash_depth
        try:
            if self.trades_q:
                high60 = max(t["price"] for t in self.trades_q)
                if high60 > 0:
                    depth60 = max(crash_depth, (high60 - price) / high60)
        except Exception:
            pass
        return {
            "depth3": float(crash_depth or 0.0),
            "depth60": float(depth60 or 0.0),
            "volx": float(spike_ratio or 0.0),
            "oi_chg": oi_chg,
            # 只落库供口径对照：标定脚本 calib_step2_preleft_A 用的是 3h OI
            # 变化，而 oi_chg 喂的是 d15m（实测 3h 波动约为 15m 的 5 倍）。
            # 打分函数只读已知 key，这一项不参与 A 分与 stage 判定。
            "oi_chg_3h": oi_chg_3h,
            "perp_lead": None,  # 现网无稳定现货-永续领先序列
            "g7": g7,
            "passed_live_vol_gate": True,
            "passed_live_depth_gate": True,
        }

    def _shadow_record_left(
        self,
        *,
        price: float,
        trade_ts: float,
        spike_ratio: float,
        crash_depth: float,
        a_score: float,
        a_parts: dict,
        live_passed: bool,
        score_need: float,
    ) -> None:
        if not self._shadow_dual_enabled():
            return
        try:
            from core.shadow_abs import (
                SHADOW_SCORE_MODEL, compute_impact_A, compute_stage_pre_left,
                pre_left_params_at_depth,
            )
            dual = self._shadow_dual_cfg()
            feat = self._shadow_left_feat(price, spike_ratio, crash_depth)
            stage = compute_stage_pre_left(
                feat, pre_left_params_at_depth(self.cfg.crash_depth_min),
            )
            # 与左脚硬门同口径再算一遍，保证落库与门控一致
            a_score, a_parts = compute_impact_A(feat)
            pre_pass = stage == "liquidation_imbalance"
            a_pass = a_score >= float(dual.a_min)
            candidate_id = self._research_candidate_id()
            # 先缓存，避免后续 funnel 异常导致确认阶段 A 丢失、S 被写成 0
            self.es._shadow_stage_pre_left = stage  # type: ignore[attr-defined]
            self.es._shadow_impact_A = a_score  # type: ignore[attr-defined]
            self.es._shadow_A_parts = a_parts  # type: ignore[attr-defined]
            self.es._shadow_candidate_id = candidate_id  # type: ignore[attr-defined]
            try:
                from core.shadow_abs import impact_A_availability
                self.es._shadow_a_avail = impact_A_availability(feat)  # type: ignore[attr-defined]
            except Exception:
                pass
            # 左脚通过时提前落一行，便于中途对照；emit 再 UPDATE ABS
            if live_passed:
                self._record_research(
                    price, trade_ts, "left_foot", self.es, 0.0, [],
                    decision="open", reject_reason="",
                    candidate_id=candidate_id, base_score_override=a_score,
                    base_components_override=a_parts,
                    volume_rate_multiple_override=spike_ratio,
                    left_leg_drawdown_ratio_override=crash_depth,
                )
            store = getattr(self.state, "research_store", None)
            if store is not None:
                store.update_shadow_abs(
                    candidate_id=candidate_id,
                    stage_pre_left=stage,
                    stage_prob_status="unavailable",
                    impact_score_A=a_score,
                    impact_A_components=a_parts,
                    shadow_score_model=SHADOW_SCORE_MODEL,
                    a_availability=getattr(self.es, "_shadow_a_avail", None),
                    merge_metrics={
                        "shadow_abs": {
                            "a_min": dual.a_min,
                            "pre_left_pass": pre_pass,
                            "a_pass": a_pass,
                            "live_left_pass": live_passed,
                            "live_a_need": score_need,
                            "feat": {
                                k: feat.get(k)
                                for k in (
                                    "depth3", "depth60", "volx",
                                    "oi_chg", "oi_chg_3h", "g7",
                                )
                            },
                        }
                    },
                )
            # 注意：context 禁止用键名 stage/decision/reason，否则与 _research_stage 形参冲突
            self._research_stage(
                "shadow_pre_left",
                "pass" if pre_pass else "reject",
                "" if pre_pass else stage,
                pre_left_label=stage, A=a_score,
            )
            self._research_stage(
                "shadow_impact_A",
                "pass" if a_pass else "reject",
                "" if a_pass else "below_a_min",
                A=a_score, a_min=dual.a_min, parts=a_parts,
            )
        except Exception as exc:
            log.debug(f"[{self.symbol}] 影子左脚双记跳过: {exc}")

    def _shadow_clear_episode_cache(self) -> None:
        """episode 重置时清掉影子旁路缓存，避免跨候选串味。"""
        for attr in (
            "_shadow_stage_pre_left", "_shadow_stage_post_left", "_shadow_impact_A",
            "_shadow_A_parts", "_shadow_a_avail",
            "_shadow_candidate_id", "_shadow_b_core", "_shadow_b_parts",
            "_shadow_b_avail",
            "_shadow_trap_hit", "_shadow_trap_mult", "_shadow_b_final", "_shadow_S",
            "_shadow_last_left_rate", "_shadow_last_right_rate", "_shadow_last_flush_skip",
            "_shadow_last_buy_ratio",
            "_live_b_process",
        ):
            if hasattr(self.es, attr):
                try:
                    delattr(self.es, attr)
                except Exception:
                    setattr(self.es, attr, None)
        self._last_shadow_b_ts = 0.0

    def _shadow_resolve_A(self, candidate_id: str = "") -> float:
        """确认/emit 时取 A：先内存缓存，再回读该 candidate 已落库的 impact_score_A。"""
        cached = getattr(self.es, "_shadow_impact_A", None)
        try:
            if cached is not None and float(cached) > 0:
                return float(cached)
        except (TypeError, ValueError):
            pass
        cid = candidate_id or self.state.research_candidate_ids.get(self.symbol) or ""
        store = getattr(self.state, "research_store", None)
        if store is None or not cid:
            return 0.0
        try:
            getter = getattr(store, "get_impact_score_A", None)
            a = float(getter(cid) or 0.0) if callable(getter) else 0.0
            if a > 0:
                self.es._shadow_impact_A = a  # type: ignore[attr-defined]
                return a
        except Exception:
            pass
        return 0.0

    def _shadow_record_right(self, price: float) -> None:
        if not self._shadow_dual_enabled():
            return
        try:
            stage_pre = getattr(self.es, "_shadow_stage_pre_left", None)
            # 右脚后允许更新 post；禁止改 pre
            post = stage_pre if stage_pre in {
                "liquidation_imbalance", "continuation", "unknown",
            } else "unknown"
            # 结构右脚成立时，若有扫收/反弹信息可记 absorption/recovery 仅在 post
            bounce = 0.0
            if self.es.anchor_price and self.es.peak_price:
                bounce = (self.es.peak_price - self.es.anchor_price) / self.es.anchor_price
            if bounce >= max(0.01, self.cfg.min_bounce):
                post = "recovery" if bounce >= 0.03 else "absorption"
            self.es._shadow_stage_post_left = post  # type: ignore[attr-defined]
            store = getattr(self.state, "research_store", None)
            cid = self.state.research_candidate_ids.get(self.symbol) or ""
            if store is not None and cid:
                from core.shadow_abs import SHADOW_SCORE_MODEL
                store.update_shadow_abs(
                    candidate_id=cid,
                    stage_post_left=post,
                    shadow_score_model=SHADOW_SCORE_MODEL,
                )
        except Exception as exc:
            log.debug(f"[{self.symbol}] 影子右脚双记跳过: {exc}")

    def _shadow_record_confirm_B(
        self,
        *,
        price: float,
        buy_ratio: float,
        left_rate: float,
        right_rate: float,
        flush_skip: bool,
        force: bool = False,
    ) -> bool:
        """返回本轮真钱 B/陷阱是否刷新成功；研究失败不改变成功结果。"""
        live_need = True  # ABS 常开：确认段始终算 B（真钱门 + 影子双记）
        shadow_need = self._shadow_dual_enabled()
        if not shadow_need and not live_need:
            return False
        now = time.time()
        last = float(getattr(self, "_last_shadow_b_ts", 0.0) or 0.0)
        prev_s = getattr(self.es, "_shadow_S", None)
        # 若上次因 A 丢失写成 S=0，允许在 A 恢复后刷新，不被 15s 节流挡住
        stale_zero_s = prev_s is not None and float(prev_s or 0.0) == 0.0
        # 买盘刚过硬门 / 发信号：必须重算，避免沿用「买盘不足」时的旧 B
        if (
            not force
            and now - last < 15.0
            and getattr(self.es, "_shadow_b_final", None) is not None
            and not stale_zero_s
        ):
            return False
        self._last_shadow_b_ts = now
        # 旧缓存不能代表本轮确认。计算失败时保持无效，调用方必须拒绝本拍。
        self.es._shadow_b_core = None  # type: ignore[attr-defined]
        self.es._shadow_b_final = None  # type: ignore[attr-defined]
        self.es._shadow_trap_hit = True  # type: ignore[attr-defined]
        live_ready = False
        try:
            from core.shadow_abs import (
                SHADOW_SCORE_MODEL, b_core_availability, compute_B_core,
                compute_B_final, compute_S,
            )
            shrink = (right_rate / left_rate) if left_rate > 0 else None
            sell_fade = None
            sweep = None
            book = None
            book_src = "missing"
            frame = None
            observer = getattr(self.state, "microstructure_observer", None)
            # build_frame 是相机里唯一没有 enabled 守卫的入口。相机关掉时这里
            # 本来也只能拿到空帧，没必要在确认这一刻的热路径上付这个代价。
            if observer is not None and getattr(observer, "enabled", False):
                try:
                    frame = observer.build_frame(self.symbol, "shadow_b_probe")
                    sell_fade = frame.get("sell_pressure_fading_60s_vs_300s_ratio")
                    if sell_fade is not None:
                        # 映射到 0-1：负值裁 0，正值按 0.3 封顶
                        sell_fade = max(0.0, min(1.0, float(sell_fade) / 0.3))
                    reclaim = frame.get("reclaim_3s_ratio")
                    if reclaim is not None:
                        sweep = max(0.0, min(1.0, float(reclaim) / 0.01))
                    obi = frame.get("order_book_imbalance_top5_ratio")
                    if obi is not None:
                        book = max(0.0, min(1.0, (float(obi) + 1.0) / 2.0))
                        book_src = "micro_frame"
                except Exception:
                    frame = None
            # OI 吸收代理：15m OI 回升且价未深破（缺序列则保持空，可诊断）
            oi_absorb = None
            oi_src = "missing"
            try:
                oi = self.state.oi_data.get(self.symbol) or {}
                d15 = oi.get("d15m")
                if d15 is not None:
                    # 去杠杆后回补：d15m 转正给小分；仅作 0~1 软特征，缺则空
                    oi_absorb = max(0.0, min(1.0, (float(d15) + 0.02) / 0.04))
                    oi_src = "oi_d15m"
            except Exception:
                oi_absorb = None
            crowd = None  # 现网无稳定拥挤度序列；显式记 missing
            feat = {
                "buy_r": buy_ratio,
                "shrink": shrink,
                "sell_fade": sell_fade,
                "sweep": sweep,
                "book": book,
                "oi_absorb": oi_absorb,
                "crowd": crowd,
            }
            b_core, b_parts = compute_B_core(feat, flush=bool(flush_skip))
            anchor = self.es.anchor_price or 0.0
            result_move = (price - anchor) / anchor if anchor > 0 else 0.0
            trap_hit = self._detect_trap(buy_ratio, result_move)
            # 真钱结果成对发布；之后的影子打分/落库失败不影响本轮有效结果。
            self.es._shadow_b_core = b_core  # type: ignore[attr-defined]
            self.es._shadow_trap_hit = trap_hit  # type: ignore[attr-defined]
            live_ready = True
            try:
                from core.live_micro import record_live_b_observation
                from core.live_abs_cfg import live_abs_from_config, live_effective_ab_mins
                _, observed_b_min, _ = live_effective_ab_mins(
                    amp1=self._live_amp_for_gate(now), cfg=live_abs_from_config(self.cfg),
                )
                _, observed_extra_b, _ = self.state.reentry_stack_extra_mins(self.symbol, self.cfg)
                record_live_b_observation(
                    self.es,
                    observed_ts_s=(float(self.trades_q[-1]['timestamp']) if self.trades_q else now),
                    b_final=b_core, b_min=max(observed_b_min, observed_extra_b),
                )
            except Exception:
                pass  # 只记录已算出的 B；失败不影响刷新成功或真钱门。
            dual = self._shadow_dual_cfg()
            b_final, tmult = compute_B_final(
                b_core, trap_hit=trap_hit, trap_mult=dual.trap_mult, regime_mult=1.0,
            )
            cid = self._research_candidate_id()
            a_score = self._shadow_resolve_A(cid)
            s_score = compute_S(a_score, b_final)
            self.es._shadow_b_parts = b_parts  # type: ignore[attr-defined]
            # 纯记录：b_parts 把「真算出 0」和「没数据记 0」写成同一个 0.0，
            # 不另存可用性就没法还原这一分是几项撑起来的。不参与打分。
            # 必须排在 _shadow_b_core 赋值之后并自带兜底：真钱确认门读的就是
            # _shadow_b_core，绝不能让一个记账功能把它抛没了。
            try:
                b_avail = b_core_availability(feat, flush=bool(flush_skip))
                b_avail["book_src"] = book_src
                b_avail["oi_src"] = oi_src
                self.es._shadow_b_avail = b_avail  # type: ignore[attr-defined]
            except Exception as avail_exc:
                self.es._shadow_b_avail = None  # type: ignore[attr-defined]
                log.debug(f"[{self.symbol}] B 可用性记账跳过: {avail_exc}")
            self.es._shadow_trap_mult = tmult  # type: ignore[attr-defined]
            self.es._shadow_b_final = b_final  # type: ignore[attr-defined]
            self.es._shadow_S = s_score  # type: ignore[attr-defined]
            self.es._shadow_last_left_rate = float(left_rate)  # type: ignore[attr-defined]
            self.es._shadow_last_right_rate = float(right_rate)  # type: ignore[attr-defined]
            self.es._shadow_last_flush_skip = bool(flush_skip)  # type: ignore[attr-defined]
            self.es._shadow_last_buy_ratio = float(buy_ratio)  # type: ignore[attr-defined]
            # 真钱 ABS 只需内存缓存 B；研究落库仍要求影子双记开启
            if not shadow_need:
                return True
            b_pass = b_final >= float(dual.b_min)
            store = getattr(self.state, "research_store", None)
            if store is not None:
                store.update_shadow_abs(
                    candidate_id=cid,
                    b_core=b_core,
                    b_components=b_parts,
                    trap_hit=trap_hit,
                    trap_mult=tmult,
                    regime_mult=1.0,
                    b_final=b_final,
                    signal_strength_S=s_score,
                    shadow_score_model=SHADOW_SCORE_MODEL,
                    a_availability=getattr(self.es, "_shadow_a_avail", None),
                    b_availability=getattr(self.es, "_shadow_b_avail", None),
                    merge_metrics={
                        "shadow_abs_b": {
                            "b_min": dual.b_min,
                            "b_pass": b_pass,
                            "trap_effort_buy_ratio": buy_ratio,
                            "trap_result_move": result_move,
                            "trap_hit": bool(trap_hit),
                            "live_buy_min": self.cfg.cvd_buy_ratio_min,
                            "live_shrink": self.cfg.volume_shrink,
                            "A_used": a_score,
                            "inputs": {
                                "book_src": book_src,
                                "oi_src": oi_src,
                                "crowd_src": "unavailable",
                                "sell_fade_missing": sell_fade is None,
                                "sweep_missing": sweep is None,
                                "book_missing": book is None,
                                "oi_absorb_missing": oi_absorb is None,
                            },
                        }
                    },
                )
            self._research_stage(
                "shadow_trap",
                "flagged" if trap_hit else "clear",
                "trap" if trap_hit else "",
                buy_ratio=buy_ratio, result_move=result_move, trap_mult=tmult,
            )
            self._research_stage(
                "shadow_b_gate",
                "pass" if b_pass else "reject",
                "" if b_pass else "below_b_min",
                b_final=b_final, b_min=dual.b_min, S=s_score, A=a_score,
            )
            # 旁路：A∧B 过门 → 本地影子纸仓队列（不进 signal_queue / OMS）
            try:
                from core.paper_shadow import try_enqueue_paper_shadow
                from core.paper_shadow_cfg import load_paper_shadow_config
                stage_pre = getattr(self.es, "_shadow_stage_pre_left", None)
                _pcfg = load_paper_shadow_config()
                try_enqueue_paper_shadow(
                    self.state,
                    symbol=self.symbol,
                    candidate_id=cid,
                    price=price,
                    a_score=a_score,
                    b_final=b_final,
                    s_score=s_score,
                    a_min=float(_pcfg.a_min),
                    b_min=float(_pcfg.b_min),
                    stage_pre_left=stage_pre,
                    trap_hit=bool(trap_hit),
                    buy_ratio=float(buy_ratio or 0.0),
                    amp1=self._raw_trade_amplitude(now),
                    engine_state=self.es,
                )
            except Exception as paper_exc:
                log.debug(f"[{self.symbol}] 影子纸仓入队跳过: {paper_exc}")
        except Exception as exc:
            if live_ready:
                log.debug(f"[{self.symbol}] 影子确认 B 双记跳过: {exc}")
            else:
                log.warning(f"[{self.symbol}] 真钱 B 刷新失败，本次确认拒绝: {exc}")
        return live_ready

    def _shadow_flush_on_emit(self, candidate_id: str, price: float) -> None:
        """发信号时强制用当前买盘重算 B/S 并落库（避免沿用买盘不足时的旧快照）。"""
        # ABS 常开：始终刷新内存 B/S；研究落库仍由 _shadow_record_confirm_B 内 dual 门控
        store = getattr(self.state, "research_store", None)
        try:
            from core.shadow_abs import compute_S
            es = self.es
            buy = float(es.cvd_ratio or getattr(es, "_shadow_last_buy_ratio", 0.0) or 0.0)
            left = getattr(es, "_shadow_last_left_rate", None)
            right = getattr(es, "_shadow_last_right_rate", None)
            flush_skip = bool(getattr(es, "_shadow_last_flush_skip", False))
            if left is not None and right is not None and float(left) > 0 and buy > 0:
                self._shadow_record_confirm_B(
                    price=price,
                    buy_ratio=buy,
                    left_rate=float(left),
                    right_rate=float(right),
                    flush_skip=flush_skip,
                    force=True,
                )
            if store is None or not candidate_id:
                return
            # 再回填一次：保证 A 回读后的 S=A×B 写入（即使上面 B 重算因 dual 关闭跳过）
            b_final = getattr(es, "_shadow_b_final", None)
            a_score = self._shadow_resolve_A(candidate_id)
            s_score = getattr(es, "_shadow_S", None)
            if b_final is not None and a_score > 0:
                s_score = compute_S(a_score, float(b_final))
                es._shadow_S = s_score  # type: ignore[attr-defined]
            if b_final is None and s_score is None:
                return
            store.update_shadow_abs(
                candidate_id=candidate_id,
                stage_pre_left=getattr(es, "_shadow_stage_pre_left", None),
                stage_post_left=getattr(es, "_shadow_stage_post_left", None),
                impact_score_A=a_score if a_score > 0 else getattr(es, "_shadow_impact_A", None),
                impact_A_components=getattr(es, "_shadow_A_parts", None),
                b_core=getattr(es, "_shadow_b_core", None),
                b_components=getattr(es, "_shadow_b_parts", None),
                trap_hit=getattr(es, "_shadow_trap_hit", None),
                trap_mult=getattr(es, "_shadow_trap_mult", None),
                regime_mult=1.0,
                b_final=b_final,
                signal_strength_S=s_score,
                a_availability=getattr(es, "_shadow_a_avail", None),
                b_availability=getattr(es, "_shadow_b_avail", None),
                merge_metrics={
                    "shadow_abs_b": {
                        "emit_flush": True,
                        "buy_ratio_used": buy,
                        "A_used": a_score,
                        "force_recompute": bool(
                            left is not None and right is not None and float(left) > 0 and buy > 0
                        ),
                    }
                },
            )
        except Exception as exc:
            log.debug(f"[{self.symbol}] 影子 emit 回填跳过: {exc}")

    # ── 状态一：IDLE → LEFT_FOOT (R45) ──────────────────────────────
    def _check_left_foot(self, price: float, stats: dict, window: int,
                         trade_ts: float, drop_24h: float) -> None:
        if not self.trades_q:
            return
        if now_ts() - self._first_trade_ts < 30:
            return

        cfg = self.cfg
        name = self.symbol.replace("/USDT:USDT", "")

        if self._strict_episode_active():
            ok_strict, strict_reason = self.state.strict_candidate_allowed(
                self.symbol, self._strict_episode_id(), price, cfg,
            )
            if not ok_strict:
                now = now_ts()
                if now - self._last_strict_reject_log >= 5.0:
                    self._last_strict_reject_log = now
                    log.info(
                        "[%s] 高振幅严格档不认该脚 | price=%.8f reason=%s",
                        self.symbol, price, strict_reason,
                    )
                return

        # 注：相对强度/缓跌带/中段回撤死亡带/时段 四门已下线，统一由 core/market_regime 大盘状态模块承接。

        # R45 日线新低过滤
        coin = self.state.history_data.get(self.symbol)
        if cfg.daily_new_low_filter and coin and coin.low_7d > 0:
            if price > coin.low_7d * (1.0 + cfg.daily_new_low_tolerance):
                return

        # 放量确认
        vol_24h = coin.vol_24h_usdt if coin else 0
        vol_rate = stats["total_vol"] / max(1.0, window)
        baseline_rate = vol_24h / 86400.0

        # R45 per-coin 贤者时间: 量能门槛翻倍
        now_ms = int(time.time() * 1000)
        sym_phs = self.state.post_hs_until.get(self.symbol, 0) if isinstance(self.state.post_hs_until, dict) else 0
        in_post_hs = sym_phs > 0 and now_ms < sym_phs
        eff_crash_vol = cfg.crash_volume_min
        if in_post_hs:
            eff_crash_vol *= cfg.post_hs_vol_mult

        if baseline_rate > 0 and vol_rate < baseline_rate * eff_crash_vol:
            if self._near_miss_ep is None and getattr(cfg, "left_near_miss_enabled", False):
                self._near_miss_probe(
                    price, trade_ts, vol_rate / baseline_rate, None, None,
                    eff_crash_vol, drop_24h,
                )
            return

        # 急跌确认。真钱用 CRASH_DEPTH_MIN；纸仓可用更浅的 PAPER_SHADOW_CRASH_DEPTH_MIN
        # 旁路继续走左脚→确认→纸仓入队，但 _emit_signal 禁止进 signal_queue/OMS。
        window_high = max(t["price"] for t in self.trades_q)
        crash_depth = (window_high - price) / window_high if window_high > 0 else 0
        paper_depth_bypass = False
        if crash_depth < cfg.crash_depth_min:
            try:
                from core.paper_shadow_cfg import (
                    load_paper_shadow_config,
                    paper_crash_depth_gate,
                )
                pcfg = load_paper_shadow_config()
                allow, paper_depth_bypass, _reason = paper_crash_depth_gate(
                    crash_depth=crash_depth,
                    live_crash_depth_min=float(cfg.crash_depth_min),
                    cfg=pcfg,
                )
                if not allow:
                    if baseline_rate > 0:
                        self._near_miss_probe(
                            price, trade_ts, vol_rate / baseline_rate, crash_depth, None,
                            eff_crash_vol, drop_24h,
                        )
                    return
                if paper_depth_bypass:
                    log.info(
                        "[%s] 纸仓跌深旁路 | depth=%.2f%% paper_min=%.2f%% live_min=%.2f%% "
                        "（不进 OMS）",
                        self.symbol,
                        crash_depth * 100,
                        float(pcfg.crash_depth_min) * 100,
                        float(cfg.crash_depth_min) * 100,
                    )
            except Exception:
                return
        self.es._paper_depth_bypass = paper_depth_bypass  # type: ignore[attr-defined]

        spike_ratio = vol_rate / max(baseline_rate, 1e-9)

        # ABS 左脚硬门：认砸（pre_left）；A 分默认只记账，放量/跌深已过
        from core.live_abs_cfg import (
            live_abs_from_config, live_left_ok, live_effective_ab_mins,
        )
        from core.shadow_abs import (
            compute_impact_A, compute_stage_pre_left, pre_left_params_at_depth,
        )

        live_abs = live_abs_from_config(cfg)
        feat = self._shadow_left_feat(price, spike_ratio, crash_depth)
        a_score, a_parts = compute_impact_A(feat)
        # 放行跌深与 CRASH_DEPTH_MIN 同一个数。A 分公式仍用自己的分档，不跟这道走。
        stage_pre = compute_stage_pre_left(
            feat, pre_left_params_at_depth(cfg.crash_depth_min),
        )
        amp1 = self._live_amp_for_gate(now_ts())
        self.es._shadow_stage_pre_left = stage_pre  # type: ignore[attr-defined]
        self.es._shadow_impact_A = a_score  # type: ignore[attr-defined]
        self.es._shadow_A_parts = a_parts  # type: ignore[attr-defined]
        self.es.impact_score_A = a_score
        self.es.a_components = dict(a_parts)
        # 纯记录：a_components 分不出「真算 0」和「没数据记 0」。这条在真钱左脚
        # 硬门路径上且外层无 try，异常必须就地吞掉，不许影响左脚判定。
        try:
            from core.shadow_abs import impact_A_availability
            self.es._shadow_a_avail = impact_A_availability(feat)  # type: ignore[attr-defined]
        except Exception:
            self.es._shadow_a_avail = None  # type: ignore[attr-defined]

        extra_a, _, reentry_tier = self.state.reentry_stack_extra_mins(
            self.symbol, cfg,
        )
        ok, reason = live_left_ok(
            a_score=a_score, stage_pre_left=stage_pre, amp1=amp1, cfg=live_abs,
            extra_a_min=extra_a,
        )
        if not ok:
            _name = self.symbol.replace("/USDT:USDT", "")
            score_reject_ts_s = now_ts()
            a_eff, _, _ = live_effective_ab_mins(amp1=amp1, cfg=live_abs)
            a_eff = max(a_eff, extra_a)
            if score_reject_ts_s - self._last_score_reject_log >= 5.0:
                self._last_score_reject_log = score_reject_ts_s
                log.info(
                    f"[{_name}] ❌ ABS左脚不足 A={a_score:.1f} need≥{a_eff:.1f} "
                    f"score_gate={int(live_abs.score_gate_enabled)} "
                    f"pre={stage_pre} reason={reason} reentry_tier={reentry_tier}"
                )
            if score_reject_ts_s - self._last_score_research_ts_s >= 60.0:
                self._last_score_research_ts_s = score_reject_ts_s
                candidate_id = self._research_candidate_id()
                self._record_research(
                    price, trade_ts, "left_score", self.es, 0.0, [],
                    decision="rejected", reject_reason=f"left_score:{reason}",
                    candidate_id=candidate_id, base_score_override=a_score,
                    base_components_override=a_parts,
                    volume_rate_multiple_override=spike_ratio,
                    left_leg_drawdown_ratio_override=crash_depth,
                )
                self._research_stage(
                    "left_score", "rejected", reason,
                    score=a_score, required=a_eff, drop_24h=drop_24h,
                    vol_spike=spike_ratio, A=a_score, pre_left=stage_pre,
                    reentry_tier=reentry_tier, extra_a=extra_a,
                )
                self._shadow_record_left(
                    price=price, trade_ts=trade_ts, spike_ratio=spike_ratio,
                    crash_depth=crash_depth, a_score=a_score,
                    a_parts=a_parts, live_passed=False,
                    score_need=a_eff,
                )
                self.state.research_candidate_ids.pop(self.symbol, None)
                self._last_research_reject_reason = ""
            if baseline_rate > 0:
                self._near_miss_probe(
                    price, trade_ts, spike_ratio, crash_depth, stage_pre,
                    eff_crash_vol, drop_24h,
                )
            return

        es = self.es
        es.anchor_price = price
        es.peak_price   = price
        es.anchor0      = price          # v2: 原始锚价（累计破幅基准）
        es.episode_low  = price          # v2: episode 最低价
        es.episode_low_ts = trade_ts     # v2
        es.reanchor_count = 0            # v2
        es.left_vol     = stats["total_vol"]
        es.left_time    = trade_ts
        es._left_mono   = mono_ts()
        es.vol_spike    = spike_ratio
        es.crash_depth  = crash_depth
        es.impact_score_A = a_score
        es.a_components = dict(a_parts)
        es.status       = EngineStatus.LEFT_FOOT
        abs_need = max(live_effective_ab_mins(amp1=amp1, cfg=live_abs)[0], extra_a)
        self._research_stage(
            "left_foot", "passed", "", score=a_score,
            vol_spike=spike_ratio, crash_depth=crash_depth,
            A=a_score, pre_left=stage_pre,
        )
        self._shadow_record_left(
            price=price, trade_ts=trade_ts, spike_ratio=spike_ratio,
            crash_depth=crash_depth, a_score=a_score,
            a_parts=a_parts, live_passed=True,
            score_need=abs_need,
        )
        self._micro_capture("left_foot")

        # 左脚到最终确认之间提前完成保证金/杠杆协商；正式入场仍会用同一把
        # per-symbol 锁复核，预热失败不会绕过执行器的 fail-closed 门。
        prepare_entry = getattr(self.state, "entry_preflight_prepare", None)
        if callable(prepare_entry) and not self.cfg.paper_trading_enabled:
            async def _prewarm_entry_settings() -> None:
                try:
                    ok, _, reason = await prepare_entry(self.symbol)
                    if not ok:
                        log.warning(f"[{self.symbol}] 左脚入场设置预热失败: {reason}")
                except Exception as exc:
                    log.warning(f"[{self.symbol}] 左脚入场设置预热异常: {exc}")

            task = asyncio.create_task(
                _prewarm_entry_settings(), name=f"entry_prewarm_{self.symbol}",
            )
            self.state.track_background_task(task)

        self.state.evt(
            "🔍",
            f"{name} 🦶左脚锚定 价格={price:.6f} "
            f"放量={spike_ratio:.1f}x 跌幅={crash_depth*100:.2f}% "
            f"A={a_score:.1f} pre={stage_pre}"
        )
        log.info(
            f"[{self.symbol}] 🦶左脚锚定 | 价格={price:.6f} | "
            f"放量={spike_ratio:.1f}x | 跌幅={crash_depth*100:.2f}% | "
            f"A={a_score:.1f} (需{abs_need:.1f}) pre={stage_pre}"
        )

    def _current_reclaim_3s(self) -> float | None:
        observer = getattr(self.state, "microstructure_observer", None)
        if observer is None:
            return None
        item = observer.series.get(self.symbol)
        if item is None:
            return None
        try:
            return observer._hires_reclaim(item).get("reclaim_3s_ratio")
        except Exception:
            return None

    def _anchor_sim_cfg(self) -> AnchorSimConfig:
        cfg = self.cfg
        return AnchorSimConfig(
            anchor_v2_enabled=cfg.anchor_v2_enabled,
            anchor_break_tol=cfg.anchor_break_tol,
            anchor_break_continue_depth=cfg.anchor_break_continue_depth,
            left_reanchor_enabled=cfg.left_reanchor_enabled,
            anchor_reanchor_max=cfg.anchor_reanchor_max,
            retrace_min=cfg.retrace_min,
            anchor_deep_term_enabled=cfg.anchor_deep_term_enabled,
            anchor_deep_reclaim_min=cfg.anchor_deep_reclaim_min,
            anchor_deep_hold_sec=cfg.anchor_deep_hold_sec,
        )

    def _anchor_state_from_es(self) -> AnchorEpisodeState:
        es = self.es
        anchor = es.anchor_price or 0.0
        st = AnchorEpisodeState(
            anchor_price=anchor,
            anchor0=es.anchor0 or anchor,
            episode_low=es.episode_low if es.episode_low is not None else anchor,
            episode_low_ts=es.episode_low_ts,
            reanchor_count=int(es.reanchor_count),
        )
        return st

    # ── 左脚锚定 v2：统一的"锚破处理"（容忍带 / 重锚 / 续跌reset）──────
    def _handle_anchor_break(self, price: float, trade_ts: float, stage: str) -> bool:
        """跌破锚价时的三段处理。
        返回 True = 已处理(episode 已 reset 或已重锚/已忽略)，调用方应 return；
        返回 False = 未跌破当前锚，交回调用方原流程。
        """
        es = self.es
        if (es.anchor_price or 0.0) <= 0:
            return False

        sim_st = self._anchor_state_from_es()
        action, new_st = handle_anchor_break(
            sim_st,
            price,
            trade_ts,
            self._anchor_sim_cfg(),
            stage=stage,
            reclaim_3s=self._current_reclaim_3s(),
        )
        if action == "none":
            return False

        es.episode_low = new_st.episode_low
        es.episode_low_ts = new_st.episode_low_ts

        if action == "ignore_tol":
            return True

        name = self.symbol.replace("/USDT:USDT", "")

        if action == "term_hold":
            self.state.evt(
                "🔍",
                f"{name} ⏸ 累计破深但 reclaim+hold 成立 → 暂不飞刀重置",
            )
            return True

        if action in ("reset_deep", "reset_anchor"):
            if action == "reset_deep":
                break_orig = ((es.anchor0 or es.anchor_price) - price) / (es.anchor0 or es.anchor_price)
                self.state.evt(
                    "🔍",
                    f"{name} ✗ 累计破{break_orig*100:.2f}%"
                    f"(≥{self.cfg.anchor_break_continue_depth*100:.0f}%) → 飞刀重置",
                )
            self._reset(new_st.reset_reason, price, trade_ts)
            return True

        # 普通档可继承已算好的左脚分数重锚；高振幅严格档不继承。
        # 新低点回到 IDLE，下一 tick 必须从头重算 A≥6.0，之后 B也重算。
        if action == "reanchor" and self._strict_episode_active():
            self._reset("strict_episode:reanchor_requalify", price, trade_ts)
            return True

        # reanchor
        old_anchor = es.anchor_price or 0.0
        break_cur = (old_anchor - price) / old_anchor if old_anchor > 0 else 0.0
        anchor0 = es.anchor0 or old_anchor
        break_orig = (anchor0 - price) / anchor0 if anchor0 > 0 else break_cur
        es.anchor_price = new_st.anchor_price
        es.peak_price = new_st.anchor_price
        es.reanchor_count = new_st.reanchor_count
        prev_left_vol = es.left_vol
        reanchor_stats = calc_window_stats(self.trades_q)
        es.left_vol = reanchor_stats["total_vol"]
        es.status = EngineStatus.LEFT_FOOT
        self._clear_confirm_hold("w")
        self._micro_capture("reanchor")
        log.info(
            f"[{self.symbol}] 🔩重锚 #{es.reanchor_count} | 新锚={price:.6f} | "
            f"破当前={break_cur*100:.2f}% | 累计={break_orig*100:.2f}% | "
            f"episode_low={es.episode_low:.6f} | left_vol刷新"
            f" {prev_left_vol or 0:.0f}→{es.left_vol:.0f}"
        )
        return True

    # ── 状态二：LEFT_FOOT → RIGHT_FOOT (R45) ────────────────────────
    def _check_right_foot(self, price: float, stats: dict, window: int,
                          trade_ts: float) -> None:
        es = self.es
        cfg = self.cfg
        anchor = es.anchor_price

        if not anchor or anchor <= 0:
            self._reset("right_foot:invalid_anchor", price, trade_ts)
            return

        if price > es.peak_price:
            es.peak_price = price

        # R45 超时: 30 分钟 (1800s), JIT 里 status==1 超时是 1800000ms
        left_mono = getattr(es, '_left_mono', es.left_time or 0)
        if mono_ts() - left_mono > 1800:
            name = self.symbol.replace("/USDT:USDT", "")
            self.state.evt("🔍", f"{name} ⏰ 左脚超时(1800s) → 重置")
            self._reset("right_foot:timeout", price, trade_ts)
            return

        # 跌破检查必须早于 min_bounce。否则一路连跌且没有先反弹时，
        # 旧左脚会直接 return，深破处理根本走不到。
        if price < anchor * (1 - cfg.retrace_min):
            if self._handle_anchor_break(price, trade_ts, "right_foot"):
                return

        bounce = (es.peak_price - anchor) / anchor
        if bounce < cfg.min_bounce:
            return

        # R45 反弹速度检查
        if cfg.bounce_speed_min > 0:
            elapsed_s = mono_ts() - left_mono
            if elapsed_s > 0:
                bounce_speed = bounce / elapsed_s * 60.0
                es.bounce_speed = bounce_speed
                need_speed = cfg.bounce_speed_min
                if bounce_speed < need_speed:
                    return

        # 右脚区间判断
        retrace = (price - anchor) / anchor
        if cfg.retrace_min <= retrace <= cfg.retrace_max:
            es.retrace_pct = retrace * 100
            es.status      = EngineStatus.RIGHT_FOOT
            self._micro_capture("right_foot")
            self._shadow_record_right(price)
            name = self.symbol.replace("/USDT:USDT", "")
            self.state.evt("🔍", f"{name} 🦵右脚回踩 回踩:{retrace*100:.3f}% 反弹:{bounce*100:.2f}%")
            log.info(
                f"[{self.symbol}] 🦵右脚回踩 | 锚定:{anchor:.6f} | "
                f"当前:{price:.6f} | 回踩:{retrace*100:.3f}% | 反弹:{bounce*100:.2f}%"
            )


    # ── 状态三：RIGHT_FOOT → CONFIRMED (R45) ────────────────────────
    def _check_confirmed(self, price: float, stats: dict, trade_ts: float) -> None:
        es  = self.es
        cfg = self.cfg

        if not es.anchor_price or es.anchor_price <= 0 or es.left_vol is None:
            self._reset("confirmed:invalid_state", price, trade_ts)
            return
        if es.left_vol <= 0:
            self._reset("confirmed:empty_left_volume", price, trade_ts)
            return

        # R45 超时: 右脚阶段总共 1 小时 (3600000ms)
        left_mono = getattr(es, '_left_mono', es.left_time or 0)
        if left_mono and (mono_ts() - left_mono > 3600):
            name = self.symbol.replace("/USDT:USDT", "")
            self.state.evt("🔍", f"{name} ⏰ 右脚超时(3600s) → 重置")
            self._reset("confirmed:timeout", price, trade_ts)
            return

        # 跌破锚定 → 假双底 / 续跌 / 重锚（v2 三段处理）
        if price < es.anchor_price * (1 - cfg.retrace_min):
            if self._handle_anchor_break(price, trade_ts, "confirmed"):
                return

        # R45 右脚抬高确认
        if cfg.right_raise_min > 0:
            if price < es.anchor_price * (1 + cfg.right_raise_min):
                self._clear_confirm_hold("w")  # 确认条件中断 → 重置扛N秒计时
                return

        # 关卡一：缩量
        # Bug-S1 修复：right_vol 来自 calc_window_stats(trades_q, since_ts=left_time)，
        # 但 trades_q 已被 evict_old_trades 限制在最近 window 秒内，所以 right_vol
        # 实际只含 min(right_elapsed, window) 秒的数据。分母必须与分子尺度一致，
        # 否则 right_elapsed ≫ window 时 right_rate 被系统性低估，缩量关卡形同虚设。
        right_stats = calc_window_stats(self.trades_q, since_ts=es.left_time or 0)
        right_vol = right_stats["total_vol"]
        name = self.symbol.replace("/USDT:USDT", "")
        right_elapsed = max(1.0, mono_ts() - left_mono)
        coin = self.state.history_data.get(self.symbol)
        vol_24h = coin.vol_24h_usdt if coin else 0
        window = self._get_window()
        left_rate = es.left_vol / max(1.0, window)
        right_effective_dur = min(right_elapsed, float(window))
        right_rate = right_vol / max(right_effective_dur, 1.0)

        now = now_ts()
        can_log = (now - self._last_gate_log) >= 5.0
        anchor = es.anchor_price or 0.0
        bounce_pct = (
            ((es.peak_price or price) - anchor) / anchor * 100.0 if anchor > 0 else 0.0
        )

        if right_elapsed < 5.0:
            return

        from core.live_abs_cfg import (
            live_abs_from_config, live_effective_ab_mins, live_final_ab_ok,
            read_pool_crowd_ls_delta,
        )
        live_abs = live_abs_from_config(cfg)

        skip_volume_shrink = self._should_skip_w_volume_shrink(price)
        shrink_fail = (
            not skip_volume_shrink
            and left_rate > 0
            and right_rate >= left_rate * cfg.volume_shrink
        )
        if shrink_fail and not live_abs.skip_shrink_gate:
            self._clear_confirm_hold("w")  # 确认条件中断 → 重置扛N秒计时
            if can_log:
                self._last_gate_log = now
                log.info(f"[{self.symbol}] ①缩量✗ 左:{left_rate:.0f}/s 右:{right_rate:.0f}/s")
            self._research_stage(
                "volume_shrink", "rejected", "right_volume_too_high",
                left_rate=left_rate, right_rate=right_rate,
            )
            return

        if can_log:
            if live_abs.skip_shrink_gate and shrink_fail:
                log.info(
                    f"[{self.symbol}] ①缩量⏭ B分接管 "
                    f"左:{left_rate:.0f}/s 右:{right_rate:.0f}/s"
                )
            elif skip_volume_shrink:
                log.info(
                    f"[{self.symbol}] ①缩量⏭ flush型跳过 "
                    f"(重锚{es.reanchor_count}次 反弹{bounce_pct:.2f}%)"
                )
            else:
                log.info(f"[{self.symbol}] ①缩量✓ 左:{left_rate:.0f}/s 右:{right_rate:.0f}/s")
        if live_abs.skip_shrink_gate and shrink_fail:
            shrink_reason = "abs_b_owns_shrink"
        elif skip_volume_shrink:
            shrink_reason = "flush_skip"
        else:
            shrink_reason = ""
        self._research_stage(
            "volume_shrink",
            "skipped" if (live_abs.skip_shrink_gate and shrink_fail) else "passed",
            shrink_reason,
            left_rate=left_rate, right_rate=right_rate,
            flush_skip=skip_volume_shrink,
        )

        # 关卡二：CVD 点火（硬砍可关；买盘比例仍写入 B）
        buy_vol = right_stats["buy_vol"]
        sell_vol = right_stats["sell_vol"]
        total_aggr = buy_vol + sell_vol
        buy_ratio = buy_vol / total_aggr if total_aggr > 0 else 0.5
        es.cvd_ratio = buy_ratio

        buy_fail = buy_ratio < cfg.cvd_buy_ratio_min
        if buy_fail and not live_abs.skip_buy_ratio_gate:
            self._clear_confirm_hold("w")  # 确认条件中断 → 重置扛N秒计时
            if can_log:
                self._last_gate_log = now
                self.state.evt("🔍", f"{name} ②买盘占比✗ {buy_ratio*100:.1f}% < {cfg.cvd_buy_ratio_min*100:.0f}%")
                log.info(f"[{self.symbol}] ②买盘占比✗ {buy_ratio*100:.1f}%")
            self._research_stage(
                "buy_ratio", "rejected", "below_min",
                buy_ratio=buy_ratio, required=cfg.cvd_buy_ratio_min,
            )
            self._shadow_record_confirm_B(
                price=price, buy_ratio=buy_ratio,
                left_rate=left_rate, right_rate=right_rate,
                flush_skip=skip_volume_shrink,
            )
            return

        if can_log:
            self._last_gate_log = now
            if buy_fail and live_abs.skip_buy_ratio_gate:
                log.info(
                    f"[{self.symbol}] ②买盘⏭ B分接管 "
                    f"{buy_ratio*100:.1f}% < {cfg.cvd_buy_ratio_min*100:.0f}%"
                )
            else:
                self.state.evt("🔍", f"{name} ②买盘✓ 占比{buy_ratio*100:.1f}%")
                log.info(f"[{self.symbol}] ②买盘✓ 占比:{buy_ratio*100:.1f}%")
        self._research_stage(
            "buy_ratio",
            "skipped" if (buy_fail and live_abs.skip_buy_ratio_gate) else "passed",
            "abs_b_owns_buy" if (buy_fail and live_abs.skip_buy_ratio_gate) else "",
            buy_ratio=buy_ratio, required=cfg.cvd_buy_ratio_min,
        )
        b_refreshed = self._shadow_record_confirm_B(
            price=price, buy_ratio=buy_ratio,
            left_rate=left_rate, right_rate=right_rate,
            flush_skip=skip_volume_shrink,
            force=True,
        )
        if not b_refreshed:
            self._clear_confirm_hold("w")
            self._research_stage(
                "live_abs_b_gate", "rejected", "b_refresh_failed",
            )
            return
        amp1 = self._live_amp_for_gate(now)
        b_core = getattr(es, "_shadow_b_core", None)
        b_final = float(
            b_core if b_core is not None else getattr(es, "_shadow_b_final", 0.0) or 0.0
        )
        trap_hit = bool(getattr(es, "_shadow_trap_hit", False))
        extra_a, extra_b, reentry_tier = self.state.reentry_stack_extra_mins(
            self.symbol, cfg,
        )
        # 最终门再认一次砸、并挡加多。score_gate 打开时才用当前重入档复核 A/B 数字。
        a_final = float(
            getattr(es, "_shadow_impact_A", 0.0) or es.impact_score_A or 0.0
        )
        stage_pre_final = str(getattr(es, "_shadow_stage_pre_left", "") or "")
        a_eff, b_eff, _ = live_effective_ab_mins(amp1=amp1, cfg=live_abs)
        a_eff = max(a_eff, extra_a)
        b_eff = max(b_eff, extra_b)
        ls_delta, crowd_fetched = read_pool_crowd_ls_delta(self.state, self.symbol)
        ok_b, reason_b = live_final_ab_ok(
            a_score=a_final,
            stage_pre_left=stage_pre_final,
            b_final=b_final,
            trap_hit=trap_hit,
            amp1=amp1,
            cfg=live_abs,
            extra_a_min=extra_a,
            extra_b_min=extra_b,
            account_ls_delta_24h=ls_delta,
            crowd_fetched_ts_s=crowd_fetched,
            now_ts_s=now,
        )
        if not ok_b:
            self._clear_confirm_hold("w")
            if can_log:
                self._last_gate_log = now
                log.info(
                    f"[{self.symbol}] ❌ ABS最终门不足 "
                    f"A={a_final:.1f}/{a_eff:.1f} B={b_final:.3f}/{b_eff:.3f} "
                    f"score_gate={int(live_abs.score_gate_enabled)} "
                    f"ls_d24h={ls_delta} reason={reason_b} reentry_tier={reentry_tier}"
                )
            self._research_stage(
                "live_abs_b_gate", "rejected", reason_b,
                A=a_final, a_min=a_eff, b_final=b_final, b_min=b_eff,
                trap_hit=trap_hit, reentry_tier=reentry_tier,
                extra_a=extra_a, extra_b=extra_b,
                score_gate=int(live_abs.score_gate_enabled),
                account_ls_delta_24h=ls_delta,
            )
            return
        # 后续到 signal_queue 前没有 await；把本次原子复核的 tier 冻住，研究相机
        # 不再自行重读一次，避免“门按一档、快照写另一档”。
        es._live_gate_extra_a = extra_a  # type: ignore[attr-defined]
        es._live_gate_extra_b = extra_b  # type: ignore[attr-defined]
        es._live_gate_reentry_tier = reentry_tier  # type: ignore[attr-defined]
        self._research_stage(
            "live_abs_b_gate", "passed", "",
            A=a_final, b_final=b_final, trap_hit=trap_hit,
            reentry_tier=reentry_tier, extra_a=extra_a, extra_b=extra_b,
            score_gate=int(live_abs.score_gate_enabled),
            account_ls_delta_24h=ls_delta,
        )
        es.b_final = b_final

        # 旧防追涨兼容门；配置校验禁止它与 continuation anchor block 同时生效。
        if cfg.max_bounce_entry > 0:
            entry_bounce = (price - es.anchor_price) / es.anchor_price if es.anchor_price > 0 else 0.0
            if entry_bounce > cfg.max_bounce_entry:
                self._clear_confirm_hold("w")  # 确认条件中断 → 重置扛N秒计时
                if can_log:
                    self._last_gate_log = now
                    log.info(f"[{self.symbol}] ③追涨✗ 涨幅:{entry_bounce*100:.1f}%")
                self._research_stage(
                    "max_bounce", "rejected", "entry_bounce_too_high",
                    entry_bounce=entry_bounce, maximum=cfg.max_bounce_entry,
                )
                return

        # 注：R52a 微结构过滤器组已整体下线（长期关闭，由数据质量门 + ABS 陷阱门承接）。

        _dd_score = float(
            getattr(es, "_shadow_impact_A", 0.0) or es.impact_score_A or 0.0
        )
        if not self._passes_deep_drop_confirm(
            price, _dd_score, es.vol_spike, buy_ratio, "W底",
        ):
            self._clear_confirm_hold("w")
            return

        # ③ 确认扛 N 秒：默认在真钱 B 同 tick 过门后跳过，避免下一笔成交把 B/缩量/买盘闪灭拖到 1h 超时
        if not live_abs.skip_confirm_hold and not self._confirm_hold_ok(trade_ts, "w"):
            if can_log:
                log.info(f"[{self.symbol}] ⏳确认扛住中… 已持续{(trade_ts*1000-self._confirm_ok_w_since_ms):.0f}/{cfg.confirm_hold_ms}ms")
            return
        if live_abs.skip_confirm_hold:
            self._research_stage(
                "confirm_hold", "passed", "abs_b_first_pass_skip",
            )

        # 全部通过 → 确认信号
        self._emit_signal(price, trade_ts, entry_type="W底")

    def _should_skip_w_volume_shrink(self, price: float) -> bool:
        es = self.es
        cfg = self.cfg
        anchor = es.anchor_price or 0.0
        bounce = (
            ((es.peak_price or price) - anchor) / anchor if anchor > 0 else 0.0
        )
        return should_skip_w_volume_shrink(
            enabled=cfg.flush_skip_volume_shrink_enabled,
            reanchor_count=int(es.reanchor_count),
            drop_24h=self._get_drop_24h(price),
            bounce_from_anchor=bounce,
            bounce_speed=es.bounce_speed,
            deep_drop_min=cfg.deep_drop_confirm_drop_min,
            flush_bounce_min=cfg.flush_bounce_min,
            bounce_speed_min=cfg.bounce_speed_min,
        )

    def _passes_deep_drop_confirm(
        self,
        price: float,
        score: float,
        vol_spike: float,
        buy_ratio: float,
        entry_type: str,
    ) -> bool:
        """深跌确认：24h 深跌时，A 分、放量、买盘须同时达标。"""
        cfg = self.cfg
        if not cfg.deep_drop_confirm_enabled:
            return True

        drop_24h = self._get_drop_24h(price)
        if drop_24h < cfg.deep_drop_confirm_drop_min:
            return True

        score_need = float(getattr(cfg, "live_deep_drop_a_min", 5.0) or 5.0)
        score_label = "A"

        ok = (
            score >= score_need
            and vol_spike >= cfg.deep_drop_confirm_min_vol_spike
            and buy_ratio >= cfg.deep_drop_confirm_min_buy_ratio
        )
        name = self.symbol.replace("/USDT:USDT", "")
        if ok:
            log.info(
                f"[{self.symbol}] 深跌确认✓ {entry_type} | "
                f"drop24h={drop_24h*100:.1f}% {score_label}={score:.1f} "
                f"vol={vol_spike:.1f}x buy={buy_ratio*100:.1f}%"
            )
            return True

        self.state.evt(
            "🚫",
            f"{name} 深跌确认✗ {entry_type} "
            f"跌幅{drop_24h*100:.1f}% {score_label}={score:.1f} "
            f"放量={vol_spike:.1f}x 买盘={buy_ratio*100:.1f}%",
        )
        log.info(
            f"[{self.symbol}] 深跌确认✗ {entry_type} | "
            f"drop24h={drop_24h*100:.1f}% "
            f"{score_label} {score:.1f}/{score_need:.1f}, "
            f"vol {vol_spike:.1f}/{cfg.deep_drop_confirm_min_vol_spike:.1f}x, "
            f"buy {buy_ratio*100:.1f}/{cfg.deep_drop_confirm_min_buy_ratio*100:.1f}%"
        )
        return False

    # ── R19② W 底（5min 双底）检测 ───────────────────────────────────
    def _check_double_bottom(self, price: float) -> bool:
        """5min K 线双底（W 底）检测。

        说明：服务器无 backtest_r45 参考实现，本方法按 env 参数自行实现标准双底，
        逻辑合理但细节口径可能与回测略有偏差（已与用户确认采用此自实现方案）。

        判定：在最近 db_max_bars 跨度内找两个相近的底（价差 ≤ db_low_tol），
        两底之间存在颈线高点（相对较高底抬升 ≥ db_neckline_min），且当前价不低于
        第二个底（已在右侧回升），即视为 W 底。返回 True=命中。
        """
        cfg = self.cfg
        bars = list(self._db_bars)
        if self._db_cur_low > 0:
            bars.append((self._db_cur_low, self._db_cur_high))
        n = len(bars)
        if n < 3:
            return False
        lows = [b[0] for b in bars]
        highs = [b[1] for b in bars]
        max_bars = cfg.db_max_bars
        for i in range(n - 1):
            lo_i = lows[i]
            if lo_i <= 0:
                continue
            for j in range(i + 1, min(i + 1 + max_bars, n)):
                lo_j = lows[j]
                if lo_j <= 0:
                    continue
                if abs(lo_j - lo_i) / lo_i > cfg.db_low_tol:
                    continue
                # 颈线 = 两底之间（含两底所在 bar）的最高点
                mid_high = max(highs[i:j + 1])
                base = max(lo_i, lo_j)
                if base <= 0:
                    continue
                if (mid_high - base) / base < cfg.db_neckline_min:
                    continue
                # 当前价不低于第二个底（已在右侧回升）才算有效双底
                if price < lo_j:
                    continue
                return True
        return False

    # ── BTC 辅助 R45 ─────────────────────────────────────────────────
    def _feed_assist(self, price: float, ts_ms: int) -> None:
        """每 tick 喂价：BTC 下杀开窗后跟踪该币 cascade/armed/confirmed。复刻 backtest BTCYc4AssistContext.feed。"""
        cfg = self.cfg
        if not cfg.btc_r45_assist_enabled:
            self._assist_last_price = price
            return
        ev = self.state.btc_assist_event_ts
        # 新 BTC 下杀事件 → 以该币当前价为基准开窗
        if ev > self._assist_seen_event and ts_ms <= self.state.btc_assist_window_until:
            self._assist_seen_event = ev
            self._assist_pre = self._assist_last_price if self._assist_last_price > 0 else price
            self._assist_run_min = price
            self._assist_armed = cfg.btc_r45_assist_alt_drop_min <= 0
            self._assist_confirmed = False
            self._assist_window_until = self.state.btc_assist_window_until
        # 窗口内更新 cascade / armed / confirmed
        if self._assist_window_until > 0 and ts_ms <= self._assist_window_until:
            if price < self._assist_run_min or self._assist_run_min <= 0:
                self._assist_run_min = price
            if self._assist_pre > 0:
                if (not self._assist_armed
                        and price <= self._assist_pre * (1.0 - cfg.btc_r45_assist_alt_drop_min)):
                    self._assist_armed = True
                if (self._assist_armed and self._assist_run_min > 0
                        and price >= self._assist_run_min * (1.0 + cfg.btc_r45_assist_right_bounce_min)):
                    self._assist_confirmed = True
        self._assist_last_price = price

    def _assist_reject_reason(self, ts_ms: int, buy_ratio: float,
                              impact_score_A: float, vol_spike: float) -> str:
        """复刻 backtest BTCYc4AssistContext.reject_reason。空串=放行。"""
        cfg = self.cfg
        if self._assist_window_until <= 0 or ts_ms > self._assist_window_until:
            return "btc_r45_no_window"
        if not self._assist_armed:
            return "btc_r45_alt_drop"
        if not self._assist_confirmed:
            return "btc_r45_right_bounce"
        if cfg.btc_r45_assist_buy_ratio_min > 0 and buy_ratio < cfg.btc_r45_assist_buy_ratio_min:
            return "btc_r45_buy_ratio"
        if cfg.btc_r45_assist_a_min > 0 and impact_score_A < cfg.btc_r45_assist_a_min:
            return "btc_r45_a"
        if cfg.btc_r45_assist_vol_spike_min > 0 and vol_spike < cfg.btc_r45_assist_vol_spike_min:
            return "btc_r45_vol_spike"
        return ""

    def _independent_strong_allowed(self, drop_24h: float, impact_score_A: float,
                                    buy_ratio: float, vol_spike: float,
                                    vol_24h_usdt: float) -> bool:
        """无 BTC 下杀窗口时，仅放行山寨自身足够极端的独立强信号。复刻 backtest _btc_independent_strong_allowed。"""
        cfg = self.cfg
        if not cfg.btc_r45_independent_strong_enabled:
            return False
        if vol_24h_usdt < cfg.btc_r45_independent_strong_vol24_min:
            return False
        if drop_24h < cfg.btc_r45_independent_strong_drop24_min:
            return False
        if (cfg.btc_r45_independent_strong_drop24_max > 0
                and drop_24h >= cfg.btc_r45_independent_strong_drop24_max):
            return False
        if impact_score_A < cfg.btc_r45_independent_strong_a_min:
            return False
        if buy_ratio < cfg.btc_r45_independent_strong_buy_ratio_min:
            return False
        if vol_spike < cfg.btc_r45_independent_strong_vol_spike_min:
            return False
        return True

    # ── 发射信号 ─────────────────────────────────────────────────────
    def _emit_signal(self, price: float, trade_ts: float, entry_type: str = "") -> None:
        if getattr(self.cfg, "live_r45_entry_source", "legacy") == "fourth":
            return
        es  = self.es
        cfg = self.cfg
        name = self.symbol.replace("/USDT:USDT", "")
        candidate_id = self._research_candidate_id()
        amp1 = self._live_amp_for_gate(trade_ts)
        # "V反"→v_reversal 仅兼容历史研究记录展示；实盘入场路径已移除。
        setup_type = {"V反": "v_reversal", "W底": "double_bottom"}.get(
            entry_type, entry_type.strip().lower()
        )
        regime_flags: list[str] = []  # 软门改造：本次候选命中的软门条件（记入研究，供归因）
        # 每次 emit 独立冻结，禁止复用上一个 episode 的研究上下文。
        es._live_signal_micro_metrics = None
        es._live_continuation_risk_snapshot = None
        self._followup_range_pending = "off"

        # ── ④ 数据质量：只写快照，硬拦已拆除 ──
        self._data_quality_reason()

        # ── A/B 后入场风险门：三项模式独立；block 才拒单，observe 只记账 ──
        if setup_type == "double_bottom":
            # The original gate may reset the formation before audit runs.
            confirmation_known_low = es.episode_low or es.anchor_price
            price_context = self._confirmation_price_context(confirmation_known_low)
            continuation_blocked = self._continuation_risk_should_block(
                price, trade_ts, entry_type, es, regime_flags, candidate_id, name,
            )
            self._confirmation_continuation_audit(candidate_id, trade_ts,
                                                 price, confirmation_known_low,
                                                 price_context=price_context)
            if continuation_blocked:
                return

        # ── 微观观察门 H2/M1/M2：仅 W底；硬拦已拆除，只记账 ──
        if setup_type == "double_bottom":
            self._micro_flow_gates_should_block(
                price, trade_ts, entry_type, es, regime_flags, candidate_id, name,
            )

        # ── 入场质量门：5 分钟砸幅够深 且 微观接盘计分够，才放行 ──
        if setup_type == "double_bottom" and self._entry_quality_should_block(
            price, trade_ts, entry_type, es, regime_flags, candidate_id, name,
        ):
            return

        # R19② W 底放大器：检测 5min 双底；db_hard_gate=true 时非 W 底直接拒，
        # 默认 false 时只打标记、放大仓位，保留全部成交。
        is_w_bottom = False
        if cfg.double_bottom_5m_enabled:
            is_w_bottom = self._check_double_bottom(price)
            if cfg.db_hard_gate and not is_w_bottom:
                log.info(f"[{self.symbol}] ❌ W底硬门: 非双底形态，拒绝 {entry_type} 信号")
                self.state.evt("🚫", f"{name} W底硬门✗ 非双底 {entry_type}")
                self._record_research(
                    price, trade_ts, entry_type, es, 0.0, regime_flags,
                    decision="rejected", reject_reason="double_bottom:not_w_bottom",
                    candidate_id=candidate_id,
                )
                self._research_stage("double_bottom", "rejected", "not_w_bottom")
                self._cooldown_until = mono_ts() + cfg.cooldown_seconds
                self.state.research_candidate_ids.pop(self.symbol, None)
                self._reset_state_only()
                return

        # 24h 跌幅广度阶梯在 executor 调 decide_breadth_ladder，不在这里重算。

        # BTC 辅助 R45 门（移植自 backtest v2_liq_mid）：开关开时，R45 信号必须落在 BTC 下杀窗口内
        # 且该币 cascade+右脚反弹达标，否则只放行"独立强信号"。放行后仓位带 assist_until 走窗口内专属风控。
        assist_until_ms = 0
        if cfg.btc_r45_assist_enabled:
            _ts_ms = int(trade_ts * 1000)
            _br = self._buy_vol / self._tot_vol if self._tot_vol > 0 else 0.0
            _vspike = float(es.vol_spike or 0.0)
            _a = float(
                getattr(es, "_shadow_impact_A", 0.0) or es.impact_score_A or 0.0
            )
            _reason = self._assist_reject_reason(_ts_ms, _br, _a, _vspike)
            if _reason == "btc_r45_no_window":
                _drop24 = self._get_drop_24h(price)
                _coin = self.state.history_data.get(self.symbol)
                _vol24 = _coin.vol_24h_usdt if _coin else 0.0
                if not self._independent_strong_allowed(_drop24, _a, _br, _vspike, _vol24):
                    if not cfg.soft_regime_gate_enabled:
                        log.info(f"[{self.symbol}] ❌ BTC辅助门: 无BTC下杀窗口且非独立强信号")
                        self.state.evt("🚫", f"{name} BTC辅助门✗ 无窗口")
                        self._record_research(
                            price, trade_ts, entry_type, es, 0.0, regime_flags,
                            decision="rejected", reject_reason="btc_assist:no_window",
                            candidate_id=candidate_id,
                        )
                        self._research_stage("btc_assist", "rejected", "no_window")
                        self.state.research_candidate_ids.pop(self.symbol, None)
                        self._reset_state_only()
                        return
                    # 软门：无窗口不阻断，但也不给窗口专属风控（assist_until_ms=0，走普通风控）
                    regime_flags.append("assist_no_window")
                    log.debug(f"[{self.symbol}] 软门·BTC辅助无窗口(放行) drop24={_drop24*100:.1f}%")
                else:
                    log.info(
                        f"[{self.symbol}] ✅ 独立强信号旁路放行 "
                        f"(无BTC窗口 drop24={_drop24*100:.1f}% A={_a:.1f})"
                    )
            elif _reason:
                if not cfg.soft_regime_gate_enabled:
                    log.info(f"[{self.symbol}] ❌ BTC辅助门: {_reason}")
                    self.state.evt("🚫", f"{name} BTC辅助门✗ {_reason}")
                    self._record_research(
                        price, trade_ts, entry_type, es, 0.0, regime_flags,
                        decision="rejected", reject_reason=f"btc_assist:{_reason}",
                        candidate_id=candidate_id,
                    )
                    self._research_stage("btc_assist", "rejected", _reason)
                    self.state.research_candidate_ids.pop(self.symbol, None)
                    self._reset_state_only()
                    return
                regime_flags.append(f"assist_{_reason}")
                log.debug(f"[{self.symbol}] 软门·BTC辅助(放行) {_reason}")
            else:
                assist_until_ms = int(self._assist_window_until)
                log.info(f"[{self.symbol}] ✅ BTC辅助门放行 (窗口内 cascade+右脚达标, until={assist_until_ms})")

        # ── 急跌踩踏模板：只认大盘 flush ──
        risk_template = ""
        if (cfg.market_regime_enabled
                and self.state.market_regime.get("flush") and assist_until_ms <= 0):
            assist_until_ms = int(trade_ts * 1000) + int(cfg.btc_r45_assist_window_ms)
            risk_template = "flush"
            regime_flags.append("flush_template")
            log.info(f"[{self.symbol}] 🌊 急跌踩踏模板：授予窗口专属风控 until={assist_until_ms}")

        from core.shadow_abs import compute_S
        a_live = float(
            getattr(es, "_shadow_impact_A", 0.0) or es.impact_score_A or 0.0
        )
        # 真钱 B = b_core（不掺 SHADOW_DUAL_TRAP_MULT）；研究旁路仍可写带 trap 的 _shadow_b_final
        _b_core = getattr(es, "_shadow_b_core", None)
        b_live = float(
            _b_core if _b_core is not None
            else (getattr(es, "_shadow_b_final", 0.0) or es.b_final or 0.0)
        )
        a_parts = dict(
            getattr(es, "_shadow_A_parts", None) or es.a_components or {}
        )
        s_live = compute_S(a_live, b_live) if (a_live > 0 and b_live > 0) else 0.0
        regime_size_factor = 1.0
        es.impact_score_A = a_live
        es.b_final = b_live
        es.signal_strength_S = s_live
        es.a_components = a_parts

        es.status = EngineStatus.CONFIRMED
        self._micro_capture("signal_confirmed")
        self.state.evt(
            "⚡",
            f"{name} ✅ {entry_type}信号确认！A={a_live:.1f} B={b_live:.3f} S={s_live:.2f}",
        )

        coin = self.state.history_data.get(self.symbol)
        coin_level = coin.level if coin else NewLowLevel.NONE

        # 仓位：已移除评分三档加码；基准 ×1，仅保留 W 底放大（regime_size_factor=1.0）。
        position_mult = 1.0 * regime_size_factor
        if is_w_bottom and cfg.db_size_boost_mult > 1.0:
            _drop24 = self._get_drop_24h(price)
            if cfg.db_boost_max_drop24 <= 0 or _drop24 <= cfg.db_boost_max_drop24:
                position_mult *= cfg.db_size_boost_mult
                log.info(
                    f"[{self.symbol}] 🅦 W底放大: ×{cfg.db_size_boost_mult:.1f} → position_mult={position_mult:.1f}"
                )
            else:
                log.info(
                    f"[{self.symbol}] 🅦 W底放大封顶: 个币24h跌{_drop24*100:.1f}% "
                    f"> {cfg.db_boost_max_drop24*100:.0f}%，不放大"
                )

        # 硬上限 clamp：regime × W底放大 叠乘后不超过 position_mult_max。
        _pm_max = getattr(cfg, "position_mult_max", 0) or 0
        if _pm_max > 0 and position_mult > _pm_max:
            log.warning(f"[{self.symbol}] ⚠️ 仓位乘数硬上限触发: {position_mult:.2f}x → 封顶 {_pm_max:.1f}x")
            position_mult = _pm_max

        discovery_id, discovery_source, _ = self._research_discovery()
        strict_episode_id = self._strict_episode_id() if self._strict_episode_active() else ""
        strict_foot_low = float(
            es.episode_low or es.anchor_price or price
        ) if strict_episode_id else 0.0
        gate_snapshot = {}
        try:
            from core.live_micro import freeze_live_gate_snapshot
            gate_snapshot = freeze_live_gate_snapshot(
                state=self.state,
                symbol=self.symbol,
                engine_state=es,
                a_score=a_live,
                b_final=b_live,
                amp1=amp1,
                cfg=cfg,
                gate_ts_s=trade_ts,
                decision="passed",
                extra_a_min=getattr(es, "_live_gate_extra_a", None),
                extra_b_min=getattr(es, "_live_gate_extra_b", None),
                reentry_tier=getattr(es, "_live_gate_reentry_tier", None),
            )
        except Exception:
            # 研究相机失败绝不能挡真钱信号。
            gate_snapshot = {}
        signal_micro_snapshot = {}
        try:
            from core.live_micro import (
                freeze_live_signal_snapshot,
                summarize_entry_formation,
            )
            micro_metrics = getattr(es, "_live_signal_micro_metrics", None)
            if not isinstance(micro_metrics, dict):
                micro_metrics = self._read_micro_signal_metrics()
            entry_formation = summarize_entry_formation(
                self.trades_q,
                low_ts_s=es.episode_low_ts or es.left_time,
                decision_ts_s=trade_ts,
                low_price=es.episode_low or es.anchor_price,
                decision_price=price,
            )
            signal_micro_snapshot = freeze_live_signal_snapshot(
                state=self.state,
                symbol=self.symbol,
                engine_state=es,
                signal_price=price,
                signal_ts_s=trade_ts,
                gate_snapshot=gate_snapshot,
                micro_metrics=micro_metrics,
                continuation_snapshot=getattr(
                    es, "_live_continuation_risk_snapshot", None,
                ),
                entry_formation=entry_formation,
                cfg=cfg,
            )
        except Exception:
            # 研究相机失败绝不能挡真钱信号。
            signal_micro_snapshot = {}
        signal = Signal(
            symbol        = self.symbol,
            trigger_price = price,
            anchor_price  = es.anchor_price or price,
            cvd_ratio     = es.cvd_ratio,
            level         = coin_level,
            created_at    = now_ts(),
            vol_spike     = es.vol_spike,
            crash_depth   = es.crash_depth,
            position_mult = position_mult,
            risk_template = risk_template,
            btc_assist_until_ms = assist_until_ms,
            drop_24h      = self._get_drop_24h(price),
            candidate_id  = candidate_id,
            discovery_id  = discovery_id,
            discovery_source = discovery_source,
            setup_type    = setup_type,
            impact_score_A = a_live,
            b_final = b_live,
            signal_strength_S = s_live,
            a_components = dict(a_parts),
            gate_snapshot = gate_snapshot,
            signal_micro_snapshot = signal_micro_snapshot,
            strict_episode_id = strict_episode_id,
            strict_foot_low = strict_foot_low,
        )
        queued = True
        signal_enqueued_ts_s: float | None = None
        from core.paper_shadow_cfg import paper_depth_blocks_live_enqueue
        if paper_depth_blocks_live_enqueue(es):
            queued = False
            log.info(
                "[%s] 纸仓跌深旁路跳过真钱入队 | depth=%.2f%% A=%.1f B=%.3f",
                self.symbol,
                float(es.crash_depth or 0.0) * 100,
                float(a_live or 0.0),
                float(b_live or 0.0),
            )
        else:
            strict_ok, strict_reason = True, ""
            if strict_episode_id:
                strict_ok, strict_reason = self._reserve_strict_candidate_durable(
                    strict_episode_id,
                    candidate_id,
                    strict_foot_low,
                )
            if not strict_ok:
                queued = False
                log.info(
                    "[%s] 高振幅严格档候选拒绝 | foot=%.8f reason=%s",
                    self.symbol, strict_foot_low, strict_reason,
                )
                self._record_research(
                    price, trade_ts, entry_type, es, position_mult, regime_flags,
                    decision="rejected",
                    reject_reason=f"strict_episode:{strict_reason}",
                    candidate_id=candidate_id,
                    base_score_override=a_live,
                    base_components_override=a_parts,
                )
                self._research_stage(
                    "strict_episode_gate", "rejected", strict_reason,
                    foot_low=strict_foot_low,
                )
                self.state.research_candidate_ids.pop(self.symbol, None)
                self._reset_state_only()
                return
            if self._followup_range_should_block(
                price, trade_ts, entry_type, es, regime_flags, candidate_id, name,
            ):
                self._rollback_strict_candidate(candidate_id, persist=True)
                return
            if self._reentry_drop_should_block(
                price, trade_ts, entry_type, es, regime_flags, candidate_id, name,
            ):
                self._rollback_strict_candidate(candidate_id, persist=True)
                return
            # All original gates have passed. Never wait, re-time or replace Signal.
            if self._confirmation_quality_should_block(price, trade_ts, candidate_id):
                self._rollback_strict_candidate(candidate_id, persist=True)
                return
            try:
                self.state.signal_queue.put_nowait(signal)
                signal_enqueued_ts_s = now_ts()
                if self._followup_range_pending == "arm":
                    self._followup_range_arm(trade_ts)
                # 信号已交给 Executor，脚位就算真消费了，没什么可回滚。
                self._strict_reserve_undo = None
                try:
                    from core.live_micro import enqueue_live_signal_snapshot
                    enqueue_live_signal_snapshot(
                        state=self.state,
                        symbol=self.symbol,
                        candidate_id=candidate_id,
                        discovery_id=discovery_id,
                        signal_price=price,
                        signal_ts_s=trade_ts,
                        micro_snapshot=signal_micro_snapshot,
                        impact_score_A=a_live,
                        b_final=b_live,
                        signal_strength_S=s_live,
                        cfg=cfg,
                    )
                except Exception:
                    # 已入队的真钱信号不受研究写入影响。
                    pass
            except asyncio.QueueFull:
                queued = False
                # 信号没进队列，占位写下的脚位必须退回，否则同价位要等再跌一档。
                self._rollback_strict_candidate(candidate_id, persist=True)
                # 信号队列积压（>=50 个未消费）意味着 executor 严重拖后腿
                # 升级为 CRITICAL + state.evt，便于 TUI/日志排查
                log.critical(
                    f"[{self.symbol}] 🚨 信号队列已满(maxsize=50)，丢弃 "
                    f"A={a_live:.1f} B={b_live:.3f} 信号！"
                    f"executor 消费异常，检查是否有阻塞"
                )
                self.state.evt(
                    "🚨",
                    f"{name} 信号队列满！丢弃信号 A={a_live:.1f}，executor 可能阻塞",
                )

        # 名义价值 = 本金 × 实际杠杆 × position_mult（与 executor 开仓时口径一致）
        _notional_usdt = cfg.margin_budget_usdt * position_mult * cfg.leverage
        log.trade(  # type: ignore[attr-defined]
            f"[{self.symbol}] ✅ {entry_type}信号确认 | 触发价:{price:.6f} | "
            f"锚定:{es.anchor_price:.6f} | A={a_live:.1f} B={b_live:.3f} S={s_live:.2f} | "
            f"仓位:{_notional_usdt:.0f} USDT"
        )

        # ── 研究度量：在发射决策点记录候选（含软门标记/分项评分/上下文），供打标协程盖前向收益 ──
        if queued:
            _emit_decision, _emit_reason = "", ""
        elif getattr(es, "_paper_depth_bypass", False):
            _emit_decision, _emit_reason = "paper_only", "paper_depth_bypass"
        else:
            _emit_decision, _emit_reason = "rejected", "signal_queue_full"
        self._record_research(
            price, trade_ts, entry_type, es, position_mult, regime_flags,
            decision=_emit_decision,
            reject_reason=_emit_reason,
            candidate_id=candidate_id,
            base_score_override=a_live,
            base_components_override=a_parts,
        )
        if queued:
            try:
                store = getattr(self.state, "research_store", None)
                if store is not None and hasattr(store, "link_execution_timing"):
                    store.link_execution_timing(
                        candidate_id=candidate_id,
                        stage="signal_enqueued",
                        event_ts_s=float(signal_enqueued_ts_s or now_ts()),
                        context={
                            "queue_size_after": self.state.signal_queue.qsize(),
                            "signal_created_local_ts_s": float(signal.created_at),
                            "source_event_ts_s": float(trade_ts),
                        },
                    )
            except Exception:
                pass
        self._shadow_flush_on_emit(candidate_id, price)
        self._research_stage(
            "signal_emitted" if queued else (
                "paper_depth_bypass" if getattr(es, "_paper_depth_bypass", False)
                else "signal_queue"
            ),
            "passed" if queued else (
                "paper_only" if getattr(es, "_paper_depth_bypass", False) else "rejected"
            ),
            "" if queued else _emit_reason,
            setup_type=setup_type,
            A=a_live, B=b_live, S=s_live,
        )
        self._micro_capture(
            "signal_emitted" if queued else (
                "paper_depth_bypass" if getattr(es, "_paper_depth_bypass", False)
                else "signal_queue_rejected"
            )
        )
        self.state.research_candidate_ids.pop(self.symbol, None)

        self._cooldown_until = mono_ts() + cfg.cooldown_seconds
        self._reset_state_only()

    def _confirmation_price_context(self, known_trade_low):
        context = dict(decision_ms=int(now_ts()*1000), snapshot=None, error=None)
        if getattr(self.cfg, "live_confirmation_policy", "LEGACY") == "LEGACY":
            return context
        try:
            live = getattr(self.state, "entry_opt_filter", None)
            if live is None:
                context["error"] = "confirmation_filter_unavailable"
            else:
                context["snapshot"] = live.price_snapshot(
                    self.symbol, known_trade_low, context["decision_ms"])
        except Exception as exc:
            context["error"] = type(exc).__name__
        return context

    def _confirmation_continuation_audit(self, candidate_id: str, trade_ts: float,
                                        signal_price=None, known_trade_low=None,
                                        price_context=None) -> None:
        if getattr(self.cfg, "live_confirmation_policy", "LEGACY") == "LEGACY":
            return
        try:
            live = getattr(self.state, "entry_opt_filter", None)
            writer = getattr(self.state, "entry_opt_writer", None)
            if live is None or writer is None:
                return
            raw = dict(getattr(self.es, "_live_continuation_risk_snapshot", None) or {})
            metrics = getattr(self.es, "_live_signal_micro_metrics", None) or {}
            from core.entry_opt_audit import continuation_record
            context = price_context or self._confirmation_price_context(known_trade_low)
            writer.publish(continuation_record(self.cfg, live, symbol=self.symbol,
                candidate_id=candidate_id, trade_ts=trade_ts, decision_ms=int(now_ts()*1000),
                signal_price=signal_price, known_trade_low=known_trade_low,
                legacy_result=raw, metrics=metrics,
                price_snapshot=context["snapshot"], price_error=context["error"]))
        except Exception:
            # Diagnostic failure never changes the original continuation gate.
            pass

    def _confirmation_quality_should_block(self, price: float, trade_ts: float,
                                          candidate_id: str) -> bool:
        policy = getattr(self.cfg, "live_confirmation_policy", "LEGACY")
        if policy == "LEGACY" or not getattr(self.cfg, "live_confirmation_filter_enabled", True):
            return False
        from core.entry_opt_diagnostics import confirmation_diagnostics
        diagnostics = confirmation_diagnostics(self.state)
        attempt = diagnostics.begin(self.symbol, candidate_id, int(now_ts()*1000))
        reason = "confirmation_filter_unavailable"
        snapshot = None
        selected = False
        fallback = False
        status = "error"
        try:
            from core.entry_opt_router import route_entry
            live = getattr(self.state, "entry_opt_filter", None)
            if live is not None:
                # c* is local decision time. Exchange trade time is retained separately.
                snapshot = live.evaluate(self.symbol, candidate_id,
                                         self.es.episode_low or self.es.anchor_price,
                                         attempt["decision_ms"])
                native = snapshot["legacy"]
                if (native.get("candidate_id") != candidate_id
                        or native.get("decision_ms") != attempt["decision_ms"]):
                    raise ValueError("native confirmation identity mismatch")
                row = next(r for r in snapshot["quality"] if r["model_id"] == policy)
                allowed = route_entry(policy, native, snapshot["quality"],
                                      {"authorized_live": True,
                                       "allow_price_data_fallback": True}) is not None
                reason, status = row["reason"], row["status"]
                selected = allowed
                fallback = allowed and status == "unknown"
        except Exception as exc:
            reason = "confirmation_filter_error:" + type(exc).__name__
        diagnostics.finish(attempt, status, reason, selected=selected, fallback=fallback)
        # Audit failures must not turn a computed allow into a rejection.
        try:
            from core.entry_opt_audit import confirmation_record, confirmation_failure_record
            writer = getattr(self.state, "entry_opt_writer", None)
            if writer is not None:
                if snapshot is not None and status != "error":
                    record = confirmation_record(snapshot, self.cfg, symbol=self.symbol,
                        trade_ts=trade_ts, signal_price=price, policy=policy, selected=selected,
                        attempt_id=attempt["attempt_id"], fallback=fallback)
                else:
                    record = confirmation_failure_record(attempt, self.cfg,
                        trade_ts=trade_ts, signal_price=price, policy=policy, reason=reason)
                writer.publish(record)
            self._research_stage("confirmation_quality", "fallback" if fallback else
                                 ("passed" if selected else "rejected"),
                                 reason, policy=policy, filter_status=status,
                                 legacy_fallback=fallback,
                                 decision_id=snapshot["legacy"]["decision_id"] if snapshot else None,
                                 evidence=snapshot["evidence"] if snapshot else None)
        except Exception:
            pass
        if selected:
            if fallback:
                evidence = snapshot.get("evidence") or {}
                log.info("[%s] 确认价格资料不足，沿用原R45 policy=%s reason=%s "
                         "details=%s missing_ms=%s invalid_ms=%s",
                         self.symbol, policy, reason, evidence.get("price_quality_reasons"),
                         evidence.get("price_window_missing_ms"),
                         evidence.get("price_window_invalid_ms"))
            return False
        self._record_research(price, trade_ts, "W底", self.es, 0.0, [],
                              decision="rejected", reject_reason="confirmation_quality:"+reason,
                              candidate_id=candidate_id)
        log.info("[%s] 确认价格过滤拒绝 policy=%s reason=%s", self.symbol, policy, reason)
        self.state.research_candidate_ids.pop(self.symbol, None)
        self._reset_state_only()
        return True

    def _research_metrics(self, price: float, es: EngineState) -> dict:
        st = self.state
        metrics = {
            "data_eligibility": dict(
                st.data_eligibility_by_symbol.get(self.symbol) or {}
            ),
        }
        ep_low = float(es.episode_low or es.anchor_price or 0.0)
        sig_px = float(price)
        if ep_low > 0 and sig_px > 0:
            metrics["episode_low"] = ep_low
            metrics["bottom_distance"] = sig_px / ep_low - 1.0
        if self._trailing_atr_pct > 0:
            metrics["trailing_atr_pct"] = round(self._trailing_atr_pct, 6)
        return metrics

    def _record_research(self, price, trade_ts, entry_type, es, position_mult,
                       regime_flags: list, decision: str = "",
                       reject_reason: str = "", candidate_id: str = "",
                       base_score_override: float | None = None,
                       base_components_override: dict | None = None,
                       volume_rate_multiple_override: float | None = None,
                       left_leg_drawdown_ratio_override: float | None = None) -> None:
        """把决策点候选写入研究表（fail-open，任何异常都不影响交易）。

        decision 为空时按发射口径（emitted/paper_trading）；传 "rejected" 则记录被拦候选。
        base_score_override / base_components_override：经 shadow 映射写入研究库评分列。
        """
        cfg = self.cfg
        store = getattr(self.state, "research_store", None)
        if store is None or not cfg.research_telemetry_enabled:
            return
        try:
            drop_24h = self._get_drop_24h(price)
            buy_ratio = self._buy_vol / self._tot_vol if self._tot_vol > 0 else 0.0
            flags = list(regime_flags)
            # 大盘环境软标记统一由 market_regime 承接（相对强度/慢磨/缓跌带/中段回撤/时段 六门已下线）
            st = self.state
            _reg = st.market_regime or {}
            if _reg.get("label") and _reg.get("label") != _REGIME_NORMAL:
                flags.append(f"regime:{_reg.get('label')}")
            _oi = st.oi_data.get(self.symbol) or {}
            _oi_d15 = _oi.get("d15m")
            btc_regime = (
                f"btc24h={st.btc_pct_change_24h*100:.1f}%,"
                f"regime={_reg.get('label','?')},risk={_reg.get('risk',0)}"
                + (f",oi15m={_oi_d15*100:.1f}%" if _oi_d15 is not None else "")
            )
            _decision = decision or (
                "paper_trading" if cfg.paper_trading_enabled else "emitted"
            )
            discovery_id, discovery_source, discovery = self._research_discovery()
            entered_ts_s = float(discovery.get("entered_ts_s") or 0.0) or None
            a_score = float(
                base_score_override if base_score_override is not None
                else es.impact_score_A or 0.0
            )
            a_parts = dict(
                base_components_override if base_components_override is not None
                else es.a_components or {}
            )
            s_score = float(es.signal_strength_S or 0.0) or None
            store.record(
                symbol=self.symbol,
                strategy_id="r45",
                direction="long",
                decision=_decision,
                signal_price=float(price),
                reject_reason=reject_reason,
                regime_flags=flags,
                setup_type={"V反": "v_reversal", "W底": "double_bottom"}.get(
                    entry_type, entry_type.strip().lower()
                ),
                score_model="a_b_s_v1",
                impact_score_A=a_score,
                signal_strength_S=s_score,
                a_components=a_parts,
                metrics=self._research_metrics(price, es),
                drawdown_24h_ratio=float(drop_24h),
                volume_rate_multiple=float(
                    volume_rate_multiple_override
                    if volume_rate_multiple_override is not None else es.vol_spike or 0.0
                ),
                aggressive_buy_ratio=float(buy_ratio),
                left_leg_drawdown_ratio=float(
                    left_leg_drawdown_ratio_override
                    if left_leg_drawdown_ratio_override is not None else es.crash_depth or 0.0
                ),
                size_multiplier=float(position_mult),
                config_hash_str=research_config_hash(cfg, "r45"),
                btc_regime=btc_regime,
                candidate_id=candidate_id or self._research_candidate_id(),
                discovery_id=discovery_id,
                discovery_source=discovery_source,
                pool_entered_ts_s=entered_ts_s,
                engine_started_ts_s=discovery.get("engine_started_ts_s"),
                first_trade_coverage_s=discovery.get("first_trade_coverage_s"),
                pool_residence_duration_s=(
                    max(0.0, time.time() - entered_ts_s) if entered_ts_s else None
                ),
                warmup_rank=discovery.get("warmup_rank"),
                crash_rank=discovery.get("crash_rank"),
                was_in_actual_watchlist=self.symbol in self.state.watchlist,
                was_in_shadow_elastic_watchlist=(
                    self.symbol in self.state.shadow_elastic_watchlist
                ),
                event_ts_s=float(trade_ts),
                abs_evaluated=True,
            )
        except Exception as e:
            log.debug(f"[{self.symbol}] 研究记录跳过: {e}")

    # ── 辅助：重置状态机 ──────────────────────────────────────────────
    def _reset_state_fields(self) -> None:
        es = self.es
        es.status       = EngineStatus.IDLE
        es.anchor_price = None
        es.peak_price   = None
        es.left_vol     = None
        es.left_time    = None
        es.retrace_pct  = None
        es.cvd          = 0.0
        es.cvd_ratio    = 0.0
        es.vol_spike    = 0.0
        es.crash_depth  = 0.0
        es.impact_score_A = 0.0
        es.b_final = 0.0
        es.signal_strength_S = 0.0
        es.a_components = {}
        es.bounce_speed = 0.0
        es.episode_low    = None   # v2
        es.episode_low_ts = None   # v2
        es.reanchor_count = 0      # v2
        es.anchor0        = None   # v2
        es._paper_depth_bypass = False  # type: ignore[attr-defined]
        es._live_gate_extra_a = None  # type: ignore[attr-defined]
        es._live_gate_extra_b = None  # type: ignore[attr-defined]
        es._live_gate_reentry_tier = None  # type: ignore[attr-defined]
        self._confirm_ok_w_since_ms = 0.0
        self._shadow_clear_episode_cache()

    def _reset(self, reason: str = "", event_price: float | None = None,
               event_ts_s: float | None = None) -> None:
        self._micro_capture("state_reset")
        cid = self.state.research_candidate_ids.get(self.symbol, "")
        if cid:
            reject_reason = reason or self._last_research_reject_reason or "state_machine_reset"
            terminal_price = float(event_price or self.es.current_price or 0.0)
            terminal_ts_s = float(event_ts_s or time.time())
            if terminal_price > 0:
                self._record_research(
                    terminal_price, terminal_ts_s,
                    getattr(self.es.status, "name", "state_reset").lower(),
                    self.es, 0.0, [], decision="rejected",
                    reject_reason=reject_reason, candidate_id=cid,
                )
            self._research_stage(
                "episode_reset", "rejected", reject_reason,
                previous_status=getattr(self.es.status, "value", str(self.es.status)),
            )
            self.state.research_candidate_ids.pop(self.symbol, None)
            self._last_research_reject_reason = ""
        self._reset_state_fields()

    def _reset_state_only(self) -> None:
        self._last_research_reject_reason = ""
        self._reset_state_fields()

    def _get_window(self) -> int:
        coin = self.state.history_data.get(self.symbol)
        return coin.window_sec if coin else self.cfg.window_medium


# ─────────────────────────────────────────────────────────────────────────────
# Engine 管理器：动态增删 watchlist 中的币种
# ─────────────────────────────────────────────────────────────────────────────

async def engine_manager_loop(exchange, state: AppState, cfg: Config,
                              notify_fn=None) -> None:
    active_engines: dict[str, CoinEngine] = {}
    state.r45_engines = active_engines  # 供纸仓微观快照读 confirm/sweep（只读）
    log.info("R45 Engine 管理器启动，等待 watchlist 就绪...")

    while True:
        try:
            await asyncio.wait_for(state.watchlist_event.wait(), timeout=30)
            state.watchlist_event.clear()
        except asyncio.TimeoutError:
            pass

        if state.manual_entry_paused:
            continue

        current_watchlist = set(state.watchlist)
        active_set        = set(active_engines.keys())

        added   = current_watchlist - active_set
        removed = active_set - current_watchlist

        if not added and not removed:
            continue

        # 先停消费者并尽力退订离池币；并行停，避免一只卡死整池切换。
        if removed:
            stopping = [(sym, active_engines.pop(sym)) for sym in removed]
            results = await asyncio.gather(
                *(engine.stop() for _sym, engine in stopping),
                return_exceptions=True,
            )
            for (sym, _engine), result in zip(stopping, results):
                if isinstance(result, BaseException):
                    log.warning(
                        "[%s] R45 Engine 停止异常: %s: %s",
                        sym, type(result).__name__, result,
                    )
                name = sym.replace("/USDT:USDT", "")
                state.evt("🔍", f"{name} R45 Engine 已停止")
                log.info(f"[{sym}] R45 Engine 已停止")

        # Binance REST 抖动时单个币不能把整个 Engine 管理器串行卡住。
        start_sem = asyncio.Semaphore(3)

        async def start_one(sym: str):
            async with start_sem:
                observer = getattr(state, "microstructure_observer", None)
                if observer is not None:
                    try:
                        await observer.before_actual_engine_start(sym)
                    except Exception:
                        pass
                engine = CoinEngine(sym, cfg, state)
                await engine.start(exchange)
                return sym, engine

        results = await asyncio.gather(
            *(start_one(sym) for sym in sorted(added)),
            return_exceptions=True,
        )
        started_added: set[str] = set()
        for result in results:
            if isinstance(result, BaseException):
                log.error(
                    "R45 Engine 启动失败，下一轮重试: %s: %s",
                    type(result).__name__, result,
                )
                continue
            sym, engine = result
            active_engines[sym] = engine
            started_added.add(sym)
            name = sym.replace("/USDT:USDT", "")
            state.evt("🔍", f"{name} R45 Engine 已启动")
            log.info(f"[{sym}] R45 Engine 已启动")

        if added or removed:
            names = [s.replace("/USDT:USDT", "") for s in sorted(current_watchlist)]
            add_names = [s.replace("/USDT:USDT", "") for s in started_added]
            rm_names  = [s.replace("/USDT:USDT", "") for s in removed]
            parts = [f"📋 监控列表更新 ({len(names)}个)"]
            if add_names:
                parts.append(f"➕ 新增: {', '.join(add_names)}")
            if rm_names:
                parts.append(f"➖ 移除: {', '.join(rm_names)}")
            log.info(" | ".join(parts))
