"""
BTC 观察器 (原 Market Guard)
职责：实时监听 BTC 逐笔成交，计算当前分钟内实时跌幅，供驾驶舱 / 辅助窗口使用。
      硬拦已拆除：不再因 BTC 跌幅或全场中位数冻结新开仓。
      仍每 5 分钟拉全场 ticker 记中位数（仅观察）。
"""
from __future__ import annotations
import asyncio
import statistics
import time
from collections import deque
from typing import TYPE_CHECKING

from core.config import Config
from core.http_transport import fetch_tickers_shared
from core.state import AppState
from services.logger import get_logger

if TYPE_CHECKING:
    pass

log = get_logger("market_guard")

BTC_SYMBOL = "BTC/USDT:USDT"


async def market_guard_loop(exchange, state: AppState, cfg: Config,
                             notify_fn=None) -> None:
    """
    BTC 观察主协程，同时启动：
    1. BTC 实时 tick 监听（跌幅展示 + R45 辅助窗口）
    2. 全场中位数检查（每 5 分钟，只记账）
    """
    log.info("Market Guard 启动（观察，不冻结新开仓），开始监听 BTC 实时行情...")

    await asyncio.gather(
        _btc_tick_guard(exchange, state, cfg, notify_fn),
        _market_median_guard(exchange, state, cfg, notify_fn),
    )


class BtcTickGuard:
    """消费公共行情里的 BTC 逐笔；不自己开 WebSocket。"""

    ASSIST_LOOKBACK_MS = 60_000
    ASSIST_COOLDOWN_MS = 15 * 60_000

    def __init__(self, state: AppState, cfg: Config):
        self.state = state
        self.cfg = cfg
        self.current_minute = -1
        self.minute_open = 0.0
        self.last_heartbeat = 0.0
        self.btc_px_60s: deque = deque()
        self.last_assist_event_ms = -10 ** 18

    def handle_stream_gap(self, reason: str = "stream_gap") -> None:
        return

    def ingest_live_trade(self, trade: dict) -> None:
        price = trade.get("price", 0.0)
        ts_ms = trade.get("timestamp", 0)
        if not price or not ts_ms:
            return
        state = self.state
        cfg = self.cfg

        if cfg.btc_r45_assist_enabled:
            while self.btc_px_60s and self.btc_px_60s[0][0] < ts_ms - self.ASSIST_LOOKBACK_MS:
                self.btc_px_60s.popleft()
            roll_high = max((p for _, p in self.btc_px_60s), default=0.0)
            if roll_high > 0:
                a_drop = (price - roll_high) / roll_high
                if (a_drop <= -cfg.dual_btc_drop_min / 100.0
                        and ts_ms - self.last_assist_event_ms >= self.ASSIST_COOLDOWN_MS):
                    self.last_assist_event_ms = ts_ms
                    win_until = ts_ms + int(cfg.btc_r45_assist_window_ms)
                    state.btc_assist_event_ts = ts_ms
                    state.btc_assist_window_until = win_until
                    state.evt(
                        "🎯",
                        f"BTC下杀事件 跌破60s高{a_drop*100:.2f}% "
                        f"开窗{cfg.btc_r45_assist_window_ms//1000}s",
                    )
                    log.info(
                        f"BTC 辅助下杀事件 | 跌破60s高点 {a_drop*100:.2f}% "
                        f"(阈值 -{cfg.dual_btc_drop_min:.2f}%) | 窗口至 {win_until}"
                    )
            self.btc_px_60s.append((ts_ms, price))

        minute_now = ts_ms // 60000
        if minute_now != self.current_minute:
            if self.current_minute >= 0 and self.minute_open > 0:
                last_change = (price - self.minute_open) / self.minute_open
                if abs(last_change) > 0.10:
                    log.warning(
                        f"BTC 分钟涨跌幅 {last_change*100:.2f}% 异常，"
                        f"不计入观察序列 | open={self.minute_open:.2f} close≈{price:.2f}"
                    )
            self.current_minute = minute_now
            self.minute_open = price
            state.btc_minute_open = price
            return

        if self.minute_open > 0 and price > 0:
            realtime_drop = (price - self.minute_open) / self.minute_open
            if realtime_drop < -0.10:
                log.warning(
                    f"BTC 单分钟跌幅 {realtime_drop*100:.2f}% 超出合理范围，"
                    f"疑似脏数据，本次忽略 | minute_open={self.minute_open:.2f} "
                    f"price={price:.2f}"
                )
                return
            state.btc_realtime_drop = realtime_drop
            state.btc_drop_history.append(realtime_drop)
            now_mono = time.monotonic()
            if now_mono - self.last_heartbeat >= 30:
                self.last_heartbeat = now_mono
                state.evt("💓", f"BTC ${price:,.0f} 分钟涨跌:{realtime_drop*100:+.3f}% 观察")


async def _btc_tick_guard(exchange, state: AppState, cfg: Config,
                           notify_fn=None) -> None:
    """
    实时监听 BTC 逐笔成交：
    - 记录每分钟第一笔价格作为"当前分钟开盘价"
    - 实时计算当前分钟内的跌幅（只写 state，不熔断）
    """
    guard = BtcTickGuard(state, cfg)
    feed = getattr(state, "trade_feed", None)
    if feed is not None and hasattr(feed, "register_consumer"):
        feed.register_consumer(BTC_SYMBOL, guard)
        try:
            while True:
                await asyncio.sleep(3600)
        except asyncio.CancelledError:
            raise
        finally:
            try:
                feed.unregister_consumer(BTC_SYMBOL, guard)
            except Exception:
                pass
        return

    retry_count = 0
    while True:
        try:
            trades = await exchange.watch_trades(BTC_SYMBOL)
            retry_count = 0
            for trade in trades or []:
                guard.ingest_live_trade(trade)
        except asyncio.CancelledError:
            break
        except Exception as e:
            retry_count += 1
            log.warning(f"BTC tick 监听异常(第{retry_count}次): {e}")
            if retry_count >= 5:
                log.error("BTC tick 监听连续失败，Market Guard 降级运行")
                await asyncio.sleep(30)
                retry_count = 0
            else:
                await asyncio.sleep(2 ** min(retry_count, 4))


async def _market_median_guard(exchange, state: AppState, cfg: Config,
                                notify_fn=None) -> None:
    """
    每 5 分钟拉一次全场 ticker，
    计算所有合约币种 24h 涨跌幅的中位数（只记账，不冻结）。
    """
    _shell_fails = 0
    while True:
        try:
            await asyncio.sleep(cfg.market_check_interval)
        except asyncio.CancelledError:
            raise

        try:
            await _market_median_guard_iter(exchange, state, cfg, notify_fn)
            _shell_fails = 0
        except asyncio.CancelledError:
            raise
        except Exception as e:
            _shell_fails += 1
            log.error(
                f"全场中位数巡检异常 (第 {_shell_fails} 次): {e}",
                exc_info=True,
            )
            # 连续 5 次失败 → 退避更久，避免 spam
            if _shell_fails >= 5:
                await asyncio.sleep(min(30 * _shell_fails, 600))


async def _market_median_guard_iter(exchange, state: AppState, cfg: Config,
                                     notify_fn=None) -> None:
    """单轮全场中位数巡检（拆分自 _market_median_guard）

    所有外部调用都集中在这里，外壳负责异常 / 退避 / 重启。
    硬拦已拆除：本函数只产生日志观测。
    """
    try:
        tickers = await fetch_tickers_shared(exchange, state)
    except Exception as e:
        log.warning(f"全场中位数检查 fetch_tickers 失败: {e}")
        return

    changes = []
    for sym, t in tickers.items():
        if not sym.endswith(":USDT"):
            continue
        pct = t.get("percentage")
        if pct is not None:
            try:
                changes.append(float(pct) / 100)
            except (TypeError, ValueError):
                pass

    if len(changes) < 10:
        return

    median_change = statistics.median(changes)
    log.debug(f"全场中位数 24h 变化: {median_change*100:.1f}%（观察，不冻结）")

# 注：BTC 慢磨阴跌守护（btc_grind_guard_loop）已下线，慢磨判断改由 core/market_regime 大盘状态模块承接（v5）。
