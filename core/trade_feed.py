"""实盘公共逐笔监督器：合并订阅、统一重建、传输熔断。

不改 W 底公式或阈值。只决定行情怎么到 Engine，以及行情坏了时是否允许新开仓。
平仓、保护止损仍走带密钥的交易客户端。
"""
from __future__ import annotations

import asyncio
import hashlib
import time
from collections import defaultdict
from typing import Any, Awaitable, Callable, Optional

from core.http_transport import (
    TRADE_WATCH_PARAMS,
    abandon_cancelled_tasks,
    discard_unused_stream_caches,
    is_stream_subscription_limit_error,
    reconnect_delay_s,
    prepare_trade_lifecycle,
    watch_trades_for_symbols_with_lifecycle,
    safe_unwatch_trades_for_symbols,
    stop_trade_lifecycle,
    wait_or_abandon,
)
from services.logger import get_logger

log = get_logger("trade_feed")

SHARD_COUNT = 4
SUBSCRIBE_STAGGER_S = 0.25
MEMBERSHIP_DEBOUNCE_S = 6.0
REBUILD_WARMUP_S = 30.0
CLIENT_CLOSE_TIMEOUT_S = 3.0
# 一个 shard 上有十几个币，聚合起来这么久没有任何成交只可能是订阅被悄悄丢了：
# 连接还活着所以不抛异常，watch 却永远不再返回，这个 shard 的币会在没有行情的
# 情况下继续被判定可开仓。判定门槛按 shard 上的币数放宽——币少时冷门币真的可能
# 几分钟没成交，不能把行情稀疏误判成失联。
SHARD_STALE_S = 90.0
SHARD_STALE_REFERENCE_SYMBOLS = 8
# 退订失败会留下一条没有订阅者的旧连接。偶发可以忍，连续失败就得换客户端，
# 否则 WS 流上限会被泄漏的连接吃满。
SHARD_UNWATCH_FAIL_LIMIT = 3


def shard_index(symbol: str, shard_count: int) -> int:
    digest = hashlib.md5(str(symbol).encode("utf-8")).hexdigest()
    return int(digest, 16) % max(1, int(shard_count))


def partition_symbols(symbols, shard_count: int) -> dict[int, tuple[str, ...]]:
    grouped: dict[int, list[str]] = defaultdict(list)
    for symbol in sorted({str(item) for item in symbols if item}):
        grouped[shard_index(symbol, shard_count)].append(symbol)
    return {idx: tuple(items) for idx, items in grouped.items()}


class TradeFeedSupervisor:
    def __init__(
        self,
        state,
        cfg=None,
        exchange=None,
        *,
        client_factory: Optional[Callable[[], Awaitable[Any]]] = None,
        shard_count: int = SHARD_COUNT,
        debounce_s: float = MEMBERSHIP_DEBOUNCE_S,
        warmup_s: float = REBUILD_WARMUP_S,
        stagger_s: float = SUBSCRIBE_STAGGER_S,
    ) -> None:
        self.state = state
        self.cfg = cfg
        self.exchange = exchange
        self._client_factory = client_factory
        self.shard_count = max(1, int(shard_count))
        self._debounce_s = max(0.0, float(debounce_s))
        self._warmup_s = max(0.0, float(warmup_s))
        self._stagger_s = max(0.0, float(stagger_s))
        self._consumers: dict[str, list[Any]] = {}
        self._observers: dict[str, list[Any]] = {}
        self._dirty = asyncio.Event()
        self._rebuild_lock = asyncio.Lock()
        self._rebuilding = False
        self._tripped = False
        self._require_warmup = False
        self._warmup_since: float | None = None
        self.generation = 0
        self._rebuild_attempts = 0
        self._shard_symbols: dict[int, tuple[str, ...]] = {}
        self._shard_tasks: dict[int, asyncio.Task] = {}
        # 健康必须按 shard 记。只看一个全局标志时，任意一个 shard 出数据就会
        # 解除熔断，另一个没有行情的 shard 的币也跟着放开开仓。
        self._shard_healthy: dict[int, bool] = {}
        self._shard_last_dispatch: dict[int, float] = {}
        self._shard_unwatch_fails: dict[int, int] = {}
        self._last_dispatch_mono = 0.0
        self._last_fault = ""
        self._publish_client()
        self._publish_stale_symbols()

    def health(self) -> dict[str, Any]:
        subscribed = sum(len(symbols) for symbols in self._shard_symbols.values())
        last_age = None
        if self._last_dispatch_mono:
            last_age = round(time.monotonic() - self._last_dispatch_mono, 3)
        return {
            "ok": bool(getattr(self.state, "market_feed_ok", False)),
            "reason": str(getattr(self.state, "market_feed_reason", "") or ""),
            "healthy": self._all_shards_healthy(),
            "generation": self.generation,
            "shard_count": self.shard_count,
            "healthy_shards": sorted(
                shard_id for shard_id, ok in self._shard_healthy.items() if ok
            ),
            "consumer_count": len(self._consumers),
            "subscription_count": subscribed,
            "stale_symbol_count": len(
                getattr(self.state, "market_feed_stale_symbols", ()) or ()
            ),
            "rebuild_attempts": self._rebuild_attempts,
            "last_dispatch_age_s": last_age,
            "last_fault": self._last_fault,
            "has_market_client": self.exchange is not None,
        }

    def _active_shards(self) -> list[int]:
        return [
            shard_id for shard_id, symbols in self._shard_symbols.items() if symbols
        ]

    def _all_shards_healthy(self) -> bool:
        active = self._active_shards()
        if not active:
            return False
        if set(self._consumers) - {
            symbol for symbols in self._shard_symbols.values() for symbol in symbols
        }:
            return False
        return all(self._shard_healthy.get(shard_id) for shard_id in active)

    def _publish_stale_symbols(self) -> None:
        """把没有在线订阅的币单独标出来，只挡这些币的新开仓。

        之前任意一个 shard 出问题就全局熔断：实测 5 小时里禁开仓累计 392 秒，
        其中多数只是普通成员变化，其余几十个币的行情一直是好的。逐币标记之后，
        坏掉的 shard 仍然 fail-closed，好的 shard 不再被连坐。
        """
        assigned: set[str] = set()
        stale: set[str] = set()
        for shard_id, symbols in self._shard_symbols.items():
            assigned.update(symbols)
            if self._shard_healthy.get(shard_id):
                continue
            stale.update(symbols)
        # 还没被分配到任何 shard 的消费者同样收不到行情。
        stale.update(set(self._consumers) - assigned)
        # 整体换绑而不是先 clear 再 update：读侧只会看到旧集合或新集合，
        # 不会撞上「清空了还没填」那一瞬间而误判成没有币被挡。
        self.state.market_feed_stale_symbols = stale

    def register_engine(self, engine) -> None:
        self.register_consumer(getattr(engine, "symbol", ""), engine)

    def unregister_engine(self, symbol: str, engine=None) -> None:
        self.unregister_consumer(symbol, engine)

    def register_consumer(self, symbol: str, consumer) -> None:
        symbol = str(symbol or "")
        if not symbol or consumer is None:
            return
        bucket = self._consumers.setdefault(symbol, [])
        if consumer not in bucket:
            bucket.append(consumer)
        # 注册到 shard 真的订上之间有一段去抖窗口，这段时间该币没有行情，
        # 必须立刻标成 stale，否则窗口内它会被当成可开仓。
        self._publish_stale_symbols()
        self._dirty.set()

    def unregister_consumer(self, symbol: str, consumer=None) -> None:
        symbol = str(symbol or "")
        bucket = self._consumers.get(symbol) or []
        if consumer is None:
            self._consumers.pop(symbol, None)
        else:
            remaining = [item for item in bucket if item is not consumer]
            if remaining:
                self._consumers[symbol] = remaining
            else:
                self._consumers.pop(symbol, None)
        if bucket and symbol not in self._consumers:
            self._notify_stream_gap_for((symbol,), "subscription_ended")
        self._publish_stale_symbols()
        self._dirty.set()

    def register_observer(self, symbol: str, observer) -> None:
        """Attach a passive observer without changing subscriptions or feed health."""
        observers = self._observers.setdefault(symbol, [])
        if observer not in observers:
            observers.append(observer)

    def unregister_observer(self, symbol: str, observer) -> None:
        remaining = [item for item in self._observers.get(symbol, ()) if item is not observer]
        if remaining:
            self._observers[symbol] = remaining
        else:
            self._observers.pop(symbol, None)

    async def run(self) -> None:
        if self.exchange is None:
            self._trip("公共行情客户端不可用")
        else:
            self._trip("公共行情尚未接通")
        self._dirty.set()
        try:
            while True:
                try:
                    # Python 3.10 wait_for may swallow an outer cancellation
                    # when the event completes in the same turn. Keep shutdown
                    # cancellation observable even on an already-ready event.
                    await wait_or_abandon(self._dirty.wait(), 1.0)
                except TimeoutError:
                    pass
                self._dirty.clear()
                if self._debounce_s:
                    await asyncio.sleep(self._debounce_s)
                    self._dirty.clear()
                if self.exchange is None:
                    await self._recycle_client()
                await self._apply_membership()
                await self._check_stale_shards()
        except asyncio.CancelledError:
            await self._shutdown_shards()
            raise

    def _stale_threshold_s(self, shard_id: int) -> float:
        """成交间隔大致与 shard 上的币数成反比，门槛也照着放宽。"""
        count = len(self._shard_symbols.get(shard_id) or ())
        if count <= 0:
            return SHARD_STALE_S
        scale = max(1.0, SHARD_STALE_REFERENCE_SYMBOLS / count)
        return SHARD_STALE_S * scale

    async def _check_stale_shards(self) -> None:
        """连接活着但整个 shard 不再出数据时，主动重建而不是无限等下去。

        watch 永远不返回就永远不抛异常，光靠异常路径发现不了这种静默失联。
        """
        if self._rebuilding or not self._shard_symbols:
            return
        now = time.monotonic()
        for shard_id in self._active_shards():
            # 只看曾经出过数据的 shard：从没出过数据是订阅失败，那条路径会抛异常，
            # 而且它的币已经被标成 stale 不能开仓，不必再靠这里兜。
            if not self._shard_healthy.get(shard_id):
                continue
            last = self._shard_last_dispatch.get(shard_id) or 0.0
            if not last or now - last < self._stale_threshold_s(shard_id):
                continue
            self._shard_healthy[shard_id] = False
            self._publish_stale_symbols()
            log.warning(
                "公共行情 shard-%s 上 %s 个币已 %.0fs 无成交，判定静默失联并重建",
                shard_id, len(self._shard_symbols.get(shard_id) or ()), now - last,
            )
            if self._has_healthy_sibling(shard_id):
                symbols = self._shard_symbols[shard_id]
                self._notify_stream_gap_for(symbols, "actual_stream_gap")
                await self._restart_shard(shard_id, symbols, symbols)
            else:
                await self._request_rebuild(f"shard_{shard_id}:stale")
            return

    def _has_healthy_sibling(self, shard_id: int) -> bool:
        return any(other != shard_id and self._shard_healthy.get(other)
                   for other in self._active_shards())

    async def _apply_membership(self) -> None:
        if self._rebuilding:
            return
        desired = partition_symbols(self._consumers, self.shard_count)
        for shard_id in range(self.shard_count):
            new_symbols = desired.get(shard_id, ())
            old_symbols = self._shard_symbols.get(shard_id, ())
            if new_symbols == old_symbols and shard_id in self._shard_tasks:
                task = self._shard_tasks[shard_id]
                if not task.done():
                    continue
            restarted = await self._restart_shard(shard_id, old_symbols, new_symbols)
            if restarted is False:
                # Retain the old membership until its ACK is observed. Other
                # shards continue normally and this shard remains stale.
                continue
            if self._rebuilding:
                return
            self._shard_symbols[shard_id] = new_symbols
            self._publish_stale_symbols()
            if new_symbols and self._stagger_s:
                await asyncio.sleep(self._stagger_s)
        self._drop_unused_stream_caches()

    def _live_cache_keep_symbols(self) -> set[str]:
        keep = set(self._consumers)
        for symbols in self._shard_symbols.values():
            keep.update(symbols)
        return keep

    def _drop_unused_stream_caches(self) -> None:
        if self.exchange is None or self._rebuilding:
            return
        dropped = discard_unused_stream_caches(
            self.exchange, self._live_cache_keep_symbols(),
        )
        if dropped:
            log.info("公共行情丢掉 %s 个离池成交/盘口缓存", dropped)

    async def _restart_shard(
        self,
        shard_id: int,
        old_symbols: tuple[str, ...],
        new_symbols: tuple[str, ...],
    ) -> bool:
        task = self._shard_tasks.pop(shard_id, None)
        if task is not None:
            await abandon_cancelled_tasks([task])
        was_healthy = bool(self._shard_healthy.get(shard_id))
        lifecycle = prepare_trade_lifecycle(self.exchange)
        if old_symbols and not (lifecycle and lifecycle.is_retired(old_symbols)):
            # 合并订阅的 stream 由 symbol 集合决定，成员一变整条流必须重开，
            # 这些币在重开期间一定断档。不通知消费者的话，engine 会把断档前后的
            # 成交当成一个连续窗口继续算放量和振幅。
            self._shard_healthy[shard_id] = False
            self._publish_stale_symbols()
            if was_healthy:
                self._notify_stream_gap_for(old_symbols, "actual_stream_gap")
            ok, error = await safe_unwatch_trades_for_symbols(
                self.exchange, list(old_symbols),
            )
            metrics = getattr(self.state, "ws_unsubscribe_metrics", None)
            if isinstance(metrics, dict):
                key = "ok" if ok else "failed"
                metrics[key] = int(metrics.get(key, 0)) + 1
            if ok:
                self._shard_unwatch_fails.pop(shard_id, None)
            else:
                fails = int(self._shard_unwatch_fails.get(shard_id, 0)) + 1
                self._shard_unwatch_fails[shard_id] = fails
                self._last_fault = f"shard_{shard_id}:unwatch_failed:{error}"
                if lifecycle is not None:
                    if fails >= SHARD_UNWATCH_FAIL_LIMIT and not lifecycle.is_retired(old_symbols):
                        await lifecycle.retire(old_symbols)
                    if not lifecycle.is_retired(old_symbols):
                        log.warning(
                            "shard-%s 退订未确认(%s)，等待 ACK 或有界连接重建: %s",
                            shard_id, fails, error,
                        )
                        return False
                    self._shard_unwatch_fails.pop(shard_id, None)
                elif fails >= SHARD_UNWATCH_FAIL_LIMIT:
                    log.warning(
                        "shard-%s 连续 %s 次退订失败，整组重建: %s",
                        shard_id, fails, error,
                    )
                    self._shard_unwatch_fails.pop(shard_id, None)
                    await self._request_rebuild(f"unwatch_failed:{error}")
                    return False
                # 单次退订失败只留下一条无订阅者的旧连接，本 shard 自己重订即可。
                # 以前这里直接整组重建，会顺带清空另外几十个正常币的成交窗口。
                log.warning(
                    "shard-%s 批量退订失败(%s/%s)，只重订本 shard: %s",
                    shard_id, fails, SHARD_UNWATCH_FAIL_LIMIT, error,
                )
        else:
            self._shard_healthy[shard_id] = False
        if not new_symbols or self.exchange is None:
            self._shard_last_dispatch.pop(shard_id, None)
            return True
        self._shard_last_dispatch[shard_id] = time.monotonic()
        self._shard_tasks[shard_id] = asyncio.create_task(
            self._shard_loop(shard_id, list(new_symbols), self.generation),
            name=f"trade_feed_shard_{shard_id}",
        )
        return True

    def _on_transport_gap(self, symbol: str, reason: str) -> None:
        for shard_id, symbols in self._shard_symbols.items():
            if symbol in symbols:
                was_healthy = bool(self._shard_healthy.get(shard_id))
                self._shard_healthy[shard_id] = False
                if was_healthy:
                    self._notify_stream_gap_for(symbols, "actual_stream_gap")
        self._publish_stale_symbols()

    async def _shard_loop(
        self, shard_id: int, symbols: list[str], generation: int,
    ) -> None:
        while generation == self.generation:
            if self.exchange is None:
                await self._request_rebuild("no_market_client")
                return
            try:
                trades = await watch_trades_for_symbols_with_lifecycle(
                    self.exchange, symbols, params=dict(TRADE_WATCH_PARAMS),
                    on_gap=self._on_transport_gap,
                )
                self._on_watch_ok(shard_id)
                self._dispatch(trades, shard_id)
            except asyncio.CancelledError:
                return
            except Exception as exc:
                log.warning(
                    "公共行情 shard-%s 异常(%s): %s",
                    shard_id, type(exc).__name__, exc,
                )
                # 先把本 shard 的币标成没有行情，重建期间它们必须 fail-closed。
                was_healthy = bool(self._shard_healthy.get(shard_id))
                self._shard_healthy[shard_id] = False
                self._publish_stale_symbols()
                # 本地 8 桶账满时 sibling 重订只会往满账上继续加。必须换客户端。
                if (
                    is_stream_subscription_limit_error(exc)
                    or not self._has_healthy_sibling(shard_id)
                ):
                    await self._request_rebuild(
                        f"shard_{shard_id}:{type(exc).__name__}:{exc}"
                    )
                    return
                self._last_fault = f"shard_{shard_id}:{type(exc).__name__}:{exc}"
                if was_healthy:
                    self._notify_stream_gap_for(symbols, "actual_stream_gap")
                # The membership supervisor will retire/re-subscribe only
                # this shard. Healthy siblings keep their tasks and windows.
                await asyncio.sleep(reconnect_delay_s(1))
                self._dirty.set()
                return

    def _dispatch(self, trades, shard_id: int | None = None) -> None:
        if not trades:
            return
        self._last_dispatch_mono = time.monotonic()
        if shard_id is not None:
            self._shard_last_dispatch[shard_id] = self._last_dispatch_mono
        for trade in trades:
            if not isinstance(trade, dict):
                continue
            symbol = str(trade.get("symbol") or "")
            consumers = list(self._consumers.get(symbol) or ())
            if consumers:
                consumers.extend(self._observers.get(symbol, ()))
            for consumer in consumers:
                ingest = getattr(consumer, "ingest_live_trade", None)
                if not callable(ingest):
                    continue
                try:
                    ingest(trade)
                except Exception as exc:
                    log.warning(
                        "[%s] 公共行情分发失败: %s: %s",
                        symbol, type(exc).__name__, exc,
                    )

    def _on_watch_ok(self, shard_id: int) -> None:
        now = time.monotonic()
        self._shard_last_dispatch[shard_id] = now
        if not self._shard_healthy.get(shard_id):
            self._shard_healthy[shard_id] = True
            self._publish_stale_symbols()
        if not self._tripped:
            return
        if self._require_warmup:
            if self._warmup_since is None:
                self._warmup_since = now
            if now - self._warmup_since < self._warmup_s:
                return
        self._clear_trip()

    async def _request_rebuild(self, reason: str) -> None:
        async with self._rebuild_lock:
            if self._rebuilding:
                return
            self._rebuilding = True
            try:
                await self._rebuild(reason)
            finally:
                self._rebuilding = False

    async def _rebuild(self, reason: str) -> None:
        self._last_fault = str(reason or "rebuild")
        self._trip(f"公共行情重建中: {self._last_fault}")
        self.generation += 1
        self._require_warmup = True
        self._warmup_since = None
        self._notify_stream_gap("actual_stream_gap")
        current = asyncio.current_task()
        others = [
            task for task in self._shard_tasks.values()
            if task is not current
        ]
        self._shard_tasks.clear()
        self._shard_symbols.clear()
        self._shard_healthy.clear()
        self._shard_last_dispatch.clear()
        self._publish_stale_symbols()
        await abandon_cancelled_tasks(others)
        self._rebuild_attempts += 1
        delay = reconnect_delay_s(self._rebuild_attempts)
        log.warning(
            "公共行情整组重建 #%s，%.1fs 后重连 | %s",
            self._rebuild_attempts, delay, self._last_fault,
        )
        await asyncio.sleep(delay)
        await self._recycle_client()
        self._dirty.set()

    def _notify_stream_gap(self, reason: str) -> None:
        self._notify_stream_gap_for(self._consumers.keys(), reason)

    def _notify_stream_gap_for(self, symbols, reason: str) -> None:
        seen: list[Any] = []
        for symbol in symbols:
            key = str(symbol or "")
            targets = (*self._consumers.get(key, ()), *self._observers.get(key, ()))
            for consumer in targets:
                if any(consumer is item for item in seen):
                    continue
                seen.append(consumer)
                handler = getattr(consumer, "handle_stream_gap", None)
                if not callable(handler):
                    continue
                try:
                    handler(reason)
                except Exception:
                    pass

    async def _recycle_client(self) -> None:
        if self._client_factory is None:
            # 没有工厂就换不出新客户端，关掉现有的只会让自己彻底没有行情。
            return
        old = self.exchange
        try:
            replacement = await self._client_factory()
        except Exception as exc:
            replacement = None
            log.error("公共行情客户端重建失败: %s: %s", type(exc).__name__, exc)
        if replacement is not None:
            self.exchange = replacement
            self._publish_client()
            await self._close_quiet(old)
            return
        # 造不出新客户端时不能把已经关掉的旧对象再挂回去：它的 watch 会立刻抛
        # 异常，触发下一轮重建，滚成重建风暴。没有可用客户端就保持 None 维持熔断，
        # 等下一轮 run() 再试。
        await self._close_quiet(old)
        self.exchange = None
        self._publish_client()
        self._trip("公共行情客户端不可用")

    async def _close_quiet(self, exchange) -> None:
        if exchange is None:
            return
        await stop_trade_lifecycle(exchange)
        closer = getattr(exchange, "close", None)
        if not callable(closer):
            return
        try:
            result = closer()
            if asyncio.iscoroutine(result) or isinstance(result, asyncio.Future):
                await wait_or_abandon(result, CLIENT_CLOSE_TIMEOUT_S)
            return
        except Exception as exc:
            log.warning("公共行情旧客户端关闭未完成: %s: %s", type(exc).__name__, exc)
        # CCXT closes WS first. A timeout there skips its owned HTTP session,
        # connector and proxy cleanup, eventually warning from __del__.
        # This client has already been retired; never close a borrowed session.
        if not bool(getattr(exchange, "own_session", False)):
            return

        async def release_owned_http():
            session = getattr(exchange, "session", None)
            if session is not None:
                await session.close()
                if getattr(exchange, "session", None) is session:
                    exchange.session = None
            for name in ("close_connector", "close_proxy_sessions"):
                cleanup = getattr(exchange, name, None)
                if callable(cleanup):
                    result = cleanup()
                    if asyncio.iscoroutine(result) or isinstance(result, asyncio.Future):
                        await result

        try:
            await wait_or_abandon(release_owned_http(), CLIENT_CLOSE_TIMEOUT_S)
        except Exception as exc:
            log.warning("公共行情旧客户端 HTTP 资源释放失败: %s: %s", type(exc).__name__, exc)

    async def _shutdown_shards(self) -> None:
        self.generation += 1
        tasks = list(self._shard_tasks.values())
        self._shard_tasks.clear()
        await abandon_cancelled_tasks(tasks)
        await stop_trade_lifecycle(self.exchange)

    def _publish_client(self) -> None:
        exchanges = getattr(self.state, "ws_exchanges", None)
        if isinstance(exchanges, dict):
            exchanges["market"] = self.exchange

    def _trip(self, reason: str) -> None:
        was_ok = bool(getattr(self.state, "market_feed_ok", True))
        self._tripped = True
        self.state.market_feed_ok = False
        self.state.market_feed_reason = str(reason or "公共行情不可用")
        if was_ok:
            self.state.evt("⚠️", "公共行情熔断，暂停新开仓")
            log.warning("公共行情熔断，暂停新开仓 | %s", self.state.market_feed_reason)

    def _clear_trip(self) -> None:
        was_tripped = self._tripped
        self._tripped = False
        self._require_warmup = False
        self._warmup_since = None
        self._rebuild_attempts = 0
        self.state.market_feed_ok = True
        self.state.market_feed_reason = ""
        if was_tripped:
            self.state.evt("✅", "公共行情恢复，重新允许开仓")
            log.info("公共行情恢复，重新允许开仓")
