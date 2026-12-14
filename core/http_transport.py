"""HTTP/WebSocket 传输层的进程级安全配置。"""
from __future__ import annotations

import asyncio
import contextvars
import random
from weakref import WeakSet
from collections import deque
from typing import Any

from services.logger import get_logger

log = get_logger("http_transport")


BINANCE_FUTURE_WS_STREAM_LIMIT = 8
WS_UNSUBSCRIBE_TIMEOUT_S = 3.0
WS_TASK_CANCEL_TIMEOUT_S = 0.5
WS_UNSUBSCRIBE_RECOVERY_S = 9.0
WS_CLIENT_RETIRE_TIMEOUT_S = 3.0
TRADE_STREAM_NAME = "trade"
TRADE_WATCH_PARAMS = {"name": TRADE_STREAM_NAME}
TRADE_STREAM_HASH_PREFIX = "multipleTrades"
STREAM_SUBSCRIPTION_LIMIT_MARK = "reached the limit of subscriptions by stream"
# CCXT 4.5.52 stream() 只在新 hash 入账；退订 ACK 不减。un_watch 若走
# 另一组币会再加一笔（ccxt#28150）。退订路径用这个 ContextVar 把增量打成 0。
_UNSUB_STREAM = contextvars.ContextVar("yc_unsub_stream", default=False)


def trade_stream_hash(symbols) -> str:
    items = [str(symbol) for symbol in (symbols or ()) if symbol]
    if not items:
        return ""
    return TRADE_STREAM_HASH_PREFIX + "::" + ",".join(items)


def is_trade_stream_hash(subscription_hash) -> bool:
    return str(subscription_hash or "").startswith(TRADE_STREAM_HASH_PREFIX)


def is_stream_subscription_limit_error(exc: BaseException) -> bool:
    return STREAM_SUBSCRIPTION_LIMIT_MARK in str(exc or "")


def _drain_abandoned_task(task: asyncio.Task) -> None:
    try:
        error = task.exception()
    except (asyncio.CancelledError, asyncio.InvalidStateError):
        return
    if error is not None:
        log.warning("已放弃的传输任务结束异常: %s: %s", type(error).__name__, error)


async def wait_or_abandon(awaitable, timeout_s: float):
    """到期立刻放弃，不等底层 HTTP/WS 取消完成。

    asyncio.wait_for 在超时时会继续等 ccxt/aiohttp 真正取消，现网常拖到 30–70s。
    """
    if isinstance(awaitable, asyncio.Task):
        task = awaitable
    elif asyncio.iscoroutine(awaitable):
        task = asyncio.create_task(awaitable)
    else:
        async def _await_it():
            return await awaitable
        task = asyncio.create_task(_await_it())
    try:
        await asyncio.wait({task}, timeout=max(0.0, float(timeout_s)))
        if task.done():
            return task.result()
        task.cancel()
        task.add_done_callback(_drain_abandoned_task)
        raise TimeoutError()
    except asyncio.CancelledError:
        task.add_done_callback(_drain_abandoned_task)
        task.cancel()
        raise


async def abandon_cancelled_tasks(tasks, timeout_s: float | None = None) -> None:
    """发出取消后只等一小会；没结束的任务丢到后台，不挡住池切换。"""
    items = [task for task in tasks if task is not None]
    if not items:
        return
    for task in items:
        task.cancel()
    limit = WS_TASK_CANCEL_TIMEOUT_S if timeout_s is None else float(timeout_s)
    try:
        await wait_or_abandon(
            asyncio.gather(*items, return_exceptions=True),
            limit,
        )
    except TimeoutError:
        return


class TradeTransportReset(RuntimeError):
    """The old physical socket was retired; a watcher must await its replacement."""


class _BinanceTradeLifecycle:
    """Instance-local adapter for CCXT Pro trade futures (verified with 4.5.52).

    The installed Future.race detaches losing/cancelled leaves. Keep a consumer
    on each trade leaf, and retain an unsubscribe until its actual wire ACK.
    Never patch Client/Future classes or the event-loop exception handler.
    """

    def __init__(self, exchange):
        self.exchange = exchange
        self.pending: dict[tuple, asyncio.Task] = {}
        self.observed = WeakSet()
        self.retiring = WeakSet()
        self.routes = {}
        self.gap_handlers = {}
        self.retired_symbols = set()
        self.expiry = {}
        self.reset_lock = asyncio.Lock()
        self.resetting_clients = set()
        # hash -> {"stream": "0", "n": 3}；只记成交流，对齐 ccxt#29563。
        self._stream_charges: dict[str, dict[str, Any]] = {}
        self.ledger_charges = 0
        self.ledger_refunds = 0
        self._watch_multiple = exchange.watch_multiple
        exchange.watch_multiple = self.watch_multiple
        self._native_stream = exchange.stream
        exchange.stream = self.stream
        self._native_un_watch_trades_for_symbols = exchange.un_watch_trades_for_symbols
        exchange.un_watch_trades_for_symbols = self.un_watch_trades_for_symbols

    def observe(self, future):
        if future in self.observed:
            return
        self.observed.add(future)
        future.add_done_callback(self.consume)

    def consume(self, future):
        from ccxt.base.errors import UnsubscribeError

        if future.cancelled():
            return
        error = future.exception()
        if error is None:
            return
        if isinstance(error, UnsubscribeError) and future in self.retiring:
            log.debug("已领取退订结束的 trade future: %s", error)
        else:
            # Reading the leaf exception does not change the race result: the
            # watcher still receives it. Orphaned siblings are observable too.
            log.warning("CCXT trade future 失败: %s: %s", type(error).__name__, error)

    def _stream_mapping(self):
        options = getattr(self.exchange, "options", None) or {}
        mapping = options.get("streamBySubscriptionsHash")
        return mapping if isinstance(mapping, dict) else None

    def _stream_counts(self):
        options = getattr(self.exchange, "options", None) or {}
        counts = options.get("numSubscriptionsByStream")
        return counts if isinstance(counts, dict) else None

    def stream(self, type, subscription_hash, num_subscriptions=1):
        """包一层 CCXT stream()：新成交组合才入账；退订增量强制为 0。"""
        if not is_trade_stream_hash(subscription_hash):
            return self._native_stream(type, subscription_hash, num_subscriptions)
        mapping = self._stream_mapping()
        existing = mapping.get(subscription_hash) if mapping is not None else None
        if _UNSUB_STREAM.get():
            try:
                result = self._native_stream(type, subscription_hash, 0)
            except Exception:
                if existing is None:
                    mapping = self._stream_mapping()
                    if mapping is not None:
                        mapping.pop(subscription_hash, None)
                raise
            # 没订过的名单不要留下 0 贡献幽灵 hash，否则下次真订这组不再入账。
            if existing is None:
                mapping = self._stream_mapping()
                if mapping is not None:
                    mapping.pop(subscription_hash, None)
            return result
        n = int(num_subscriptions or 0)
        try:
            result = self._native_stream(type, subscription_hash, n)
        except Exception:
            if existing is None:
                mapping = self._stream_mapping()
                if mapping is not None:
                    mapping.pop(subscription_hash, None)
            raise
        if existing is None and n > 0:
            self._stream_charges[subscription_hash] = {
                "stream": str(result),
                "n": n,
            }
            self.ledger_charges += 1
        return result

    async def un_watch_trades_for_symbols(self, symbols, params=None):
        token = _UNSUB_STREAM.set(True)
        try:
            return await self._native_un_watch_trades_for_symbols(
                symbols, params or {},
            )
        finally:
            _UNSUB_STREAM.reset(token)

    def refund_stream_hash(self, subscription_hash: str) -> bool:
        key = str(subscription_hash or "")
        if not key:
            return False
        charge = self._stream_charges.pop(key, None)
        mapping = self._stream_mapping()
        if mapping is not None:
            mapping.pop(key, None)
        if charge is None:
            return False
        counts = self._stream_counts()
        if counts is not None:
            stream = str(charge.get("stream") or "")
            n = int(charge.get("n") or 0)
            current = int(counts.get(stream, 0) or 0)
            counts[stream] = max(0, current - n)
        self.ledger_refunds += 1
        return True

    def refund_stream_hashes_for_clients(self, clients) -> int:
        stream_ids = set()
        for client in clients or ():
            url = str(getattr(client, "url", "") or "")
            if not url:
                continue
            stream_ids.add(url.rsplit("/", 1)[-1].split("?")[0])
        refunded = 0
        for hash_key, charge in list(self._stream_charges.items()):
            if str(charge.get("stream") or "") in stream_ids:
                if self.refund_stream_hash(hash_key):
                    refunded += 1
        return refunded

    def reset_stream_ledger(self) -> None:
        mapping = self._stream_mapping()
        if mapping is not None:
            mapping.clear()
        counts = self._stream_counts()
        if counts is not None:
            counts.clear()
        options = getattr(self.exchange, "options", None)
        if isinstance(options, dict):
            options["streamIndex"] = -1
        self._stream_charges.clear()

    async def recycle_trade_sockets(self) -> None:
        """研究侧共用 REST 客户端：只退役成交 WS 并清账，不换整个 exchange。"""
        wanted = list(self.routes)
        if wanted:
            await self.retire(wanted)
        self.reset_stream_ledger()
        log.warning("公共成交流账本已清零，退役 %s 个成交路由", len(wanted))

    def watch_multiple(self, url, message_hashes, message=None,
                       subscribe_hashes=None, subscription=None):
        is_trade = bool(message_hashes) and all(
            str(key).startswith(("trade::", "unsubscribe:trade:"))
            for key in message_hashes
        )
        if not is_trade:
            return self._watch_multiple(url, message_hashes, message,
                                        subscribe_hashes, subscription)
        unsubscribe = bool(subscription and subscription.get("unsubscribe"))
        current = (self.exchange.clients or {}).get(url)
        if current in self.resetting_clients:
            raise TradeTransportReset("trade socket retirement in progress")
        if not unsubscribe:
            symbols = [key[len("trade::"):] for key in message_hashes]
            if any(set(symbols).intersection(key[0]) for key in self.pending):
                raise TradeTransportReset("trade unsubscribe pending; wait before rewatch")
        ack = False
        if unsubscribe:
            subscription = dict(subscription)
            original_method = subscription.get("method")

            def on_ack(client, response, metadata):
                nonlocal ack
                ack = (str(response.get("id")) == str(metadata["id"])
                       and "result" in response and response["result"] is None
                       and "error" not in response)
                if original_method is not None:
                    original_method(client, response, metadata)

            subscription["method"] = on_ack
        result = self._watch_multiple(url, message_hashes, message,
                                      subscribe_hashes, subscription)
        client = self.exchange.clients[url]
        leaves = {key: client.futures[key] for key in message_hashes
                  if key in client.futures}
        for future in leaves.values():
            self.observe(future)
        if not unsubscribe:
            for symbol in symbols:
                self.routes[symbol] = client
                self.retired_symbols.discard(symbol)
            return result

        async def wait_ack():
            try:
                await result
                if not ack:
                    raise RuntimeError("trade unsubscribe completed without matching ACK")
                # Native unwatch races leaves; the whole batch must resolve.
                await asyncio.gather(*leaves.values())
                for symbol in subscription.get("symbols", ()):
                    if self.routes.get(symbol) is client:
                        self.routes.pop(symbol, None)
                        self.gap_handlers.pop(symbol, None)
                self.refund_stream_hash(
                    trade_stream_hash(subscription.get("symbols") or ()),
                )
                return True
            finally:
                # An error/cancellation must not leave unsubscribe markers that
                # suppress the next send. Identity checks protect newer requests.
                for key, future in leaves.items():
                    if client.subscriptions.get(key) is subscription:
                        del client.subscriptions[key]
                    if client.futures.get(key) is future:
                        del client.futures[key]
                        future.cancel()

        return wait_ack()

    async def unwatch(self, symbols, params, timeout_s):
        async with self.reset_lock:
            if self.is_retired(symbols):
                raise TradeTransportReset("trade socket already retired (not an ACK)")
        key = (tuple(symbols), params.get("name", TRADE_STREAM_NAME))
        task = self.pending.get(key)
        if task is None:
            # The watch task may already be cancelled. Adopt its remaining
            # leaves before ACK's clean_unsubscription rejects them.
            for client in list((self.exchange.clients or {}).values()):
                for symbol in symbols:
                    future = client.futures.get("trade::" + symbol)
                    if future is not None:
                        self.retiring.add(future)
                        self.observe(future)
            task = asyncio.create_task(
                self.exchange.un_watch_trades_for_symbols(symbols, params=params),
                name="trade_unsubscribe_ack",
            )
            self.pending[key] = task
            task.add_done_callback(self.consume)
            deadline = WS_UNSUBSCRIBE_RECOVERY_S

            async def expire():
                await asyncio.sleep(deadline)
                if self.pending.get(key) is task and not task.done():
                    await self.retire(symbols)

            timer = asyncio.create_task(expire(), name="trade_unsubscribe_deadline")
            timer.add_done_callback(self.consume)
            self.expiry[task] = timer
            task.add_done_callback(self.cancel_expiry)
        # A timeout bounds the caller, NOT the ACK owner. Retrying the same
        # membership awaits this request. Starting a new watch before ACK would
        # allow a late native clean_unsubscription to delete the new watch.
        await asyncio.wait({task}, timeout=max(0.1, timeout_s))
        if not task.done():
            raise TimeoutError("trade unsubscribe ACK pending")
        if self.pending.get(key) is task:
            self.pending.pop(key, None)
        if task.cancelled():
            raise TradeTransportReset("trade socket retired while awaiting ACK")
        return task.result()

    def cancel_expiry(self, task):
        timer = self.expiry.pop(task, None)
        if timer is not None:
            timer.cancel()

    def is_retired(self, symbols):
        return bool(symbols) and set(symbols).issubset(self.retired_symbols)

    def mark_gap(self, symbols):
        for symbol in symbols:
            handler = self.gap_handlers.get(symbol)
            if handler is not None:
                handler(symbol, "trade_transport_reset")

    async def before_watch(self, symbols, on_gap):
        while True:
            async with self.reset_lock:
                if on_gap is not None:
                    self.gap_handlers.update(dict.fromkeys(symbols, on_gap))
            pending = [(key, task) for key, task in self.pending.items()
                       if set(symbols).intersection(key[0])]
            if not pending:
                return
            self.mark_gap(symbols)
            for key, task in pending:
                # Cancellation of a watch must not cancel the ACK owner.
                await asyncio.wait({task})
                if task.cancelled():
                    continue  # retirement holds reset_lock until the socket is closed
                error = task.exception()
                if error is not None:
                    await self.retire(key[0])
                if self.pending.get(key) is task:
                    self.pending.pop(key, None)

    async def retire(self, symbols):
        """Bounded physical reset, including every subscriber sharing that socket.

        No ACK is fabricated. Old metadata and callbacks are quarantined before
        a replacement may use the same URL, so late ACK/close cannot touch it.
        """
        async with self.reset_lock:
            wanted = set(symbols)
            clients = set((self.exchange.clients or {}).values())
            clients.update(self.routes[s] for s in wanted if s in self.routes)
            clients = {c for c in clients if
                       any(self.routes.get(s) is c or "trade::" + s in c.subscriptions
                           or "unsubscribe:trade:" + s in c.subscriptions for s in wanted)}
            affected = set(wanted)
            for client in clients:
                affected.update(s for s, c in self.routes.items() if c is client)
                affected.update(key[len("trade::"):] for key in client.subscriptions
                                if str(key).startswith("trade::"))
            self.mark_gap(affected)  # synchronous: invalidate before waking any waiter
            self.resetting_clients.update(clients)
            log.warning("退订未确认，退役 %s 条公共 WS，影响 %s 个币", len(clients), len(affected))
            tasks = []
            current = asyncio.current_task()
            for key, task in list(self.pending.items()):
                if affected.intersection(key[0]):
                    self.pending.pop(key, None)
                    timer = self.expiry.pop(task, None)
                    if timer is not None and timer is not current:
                        tasks.append(timer)
                    tasks.append(task)
            for client in clients:
                client.error = TradeTransportReset("public trade socket retired")
                # This is a retired generation, not a global exception filter.
                def retired_callback(*_):
                    log.debug("忽略已退役 WS 的迟到回调")
                client.on_message_callback = retired_callback
                client.on_close_callback = retired_callback
                client.on_error_callback = retired_callback
                for future in client.futures.values():
                    self.observe(future)
                client.reject(client.error)
                client.subscriptions.clear()
                client.rejections.clear()
            await abandon_cancelled_tasks(tasks)
            for client in clients:
                closed = False
                try:
                    await wait_or_abandon(client.close(), WS_CLIENT_RETIRE_TIMEOUT_S)
                    closed = client.closed()
                except Exception as exc:
                    log.warning("公共 WS 关闭未完成，尝试 abort: %s: %s", type(exc).__name__, exc)
                if not closed:
                    # Inspected installed aiohttp: the WS writer owns its TCP
                    # transport. Abort only that transport, never shared HTTP.
                    writer = getattr(getattr(client, "connection", None), "_writer", None)
                    transport = getattr(writer, "transport", None)
                    if transport is None:
                        raise RuntimeError("cannot retire trade socket: no owned transport")
                    transport.abort()
                    if not transport.is_closing():
                        raise RuntimeError("trade transport abort did not close socket")
                if (self.exchange.clients or {}).get(client.url) is client:
                    del self.exchange.clients[client.url]
                self.resetting_clients.discard(client)
            for symbol in affected:
                self.routes.pop(symbol, None)
                self.exchange.trades.pop(symbol, None)
            self.retired_symbols.update(affected)
            self.refund_stream_hashes_for_clients(clients)
            if not isinstance(symbols, (set, dict)):
                self.refund_stream_hash(trade_stream_hash(list(symbols)))

    async def stop(self):
        tasks = list(self.pending.values()) + list(self.expiry.values())
        self.pending.clear()
        self.expiry.clear()
        await abandon_cancelled_tasks(tasks)


def prepare_trade_lifecycle(exchange):
    """Adapt real Binance Pro instances only; leave other transports untouched."""
    from ccxt.pro.binance import binance

    if not isinstance(exchange, binance):
        return None
    lifecycle = getattr(exchange, "_yc_trade_lifecycle", None)
    if lifecycle is None:
        lifecycle = _BinanceTradeLifecycle(exchange)
        exchange._yc_trade_lifecycle = lifecycle
    return lifecycle


async def watch_trades_with_lifecycle(exchange, symbol, *, on_gap=None):
    return await _watch_with_lifecycle(exchange, [symbol], on_gap=on_gap, single=True)


async def watch_trades_for_symbols_with_lifecycle(exchange, symbols, *, params=None, on_gap=None):
    return await _watch_with_lifecycle(exchange, symbols, params=params, on_gap=on_gap)


async def _watch_with_lifecycle(exchange, symbols, *, params=None, on_gap=None, single=False):
    lifecycle = prepare_trade_lifecycle(exchange)
    while True:
        if lifecycle is not None:
            await lifecycle.before_watch(symbols, on_gap)
        try:
            if single:
                return await exchange.watch_trades(symbols[0])
            return await exchange.watch_trades_for_symbols(symbols, params=dict(params or {}))
        except TradeTransportReset:
            if lifecycle is None:
                raise
            # Siblings sharing the retired socket rewatch here after reset_lock
            # releases. Their health stays false until actual trades arrive.


async def stop_trade_lifecycle(exchange):
    lifecycle = getattr(exchange, "_yc_trade_lifecycle", None)
    if lifecycle is not None:
        await lifecycle.stop()


async def safe_unwatch_trades(
    exchange: Any,
    symbol: str,
    *,
    timeout_s: float | None = None,
) -> tuple[bool, str]:
    """尽力显式退订；失败不得卡住 Engine/研究池的成员切换。"""
    if prepare_trade_lifecycle(exchange) is not None:
        return await safe_unwatch_trades_for_symbols(exchange, [symbol], timeout_s=timeout_s)
    unwatch = getattr(exchange, "un_watch_trades", None)
    if not callable(unwatch):
        return False, "un_watch_trades unsupported"
    limit = WS_UNSUBSCRIBE_TIMEOUT_S if timeout_s is None else float(timeout_s)
    try:
        result = unwatch(symbol)
        if asyncio.iscoroutine(result) or isinstance(result, asyncio.Future):
            await wait_or_abandon(result, max(0.1, limit))
        return True, ""
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"


async def safe_unwatch_trades_for_symbols(
    exchange: Any,
    symbols: list[str],
    *,
    timeout_s: float | None = None,
    params: dict[str, Any] | None = None,
) -> tuple[bool, str]:
    """批量退订逐笔；调用有时限，真实 Binance ACK 由专属任务继续接收。"""
    wanted = [str(symbol) for symbol in symbols if symbol]
    if not wanted:
        return True, ""
    unwatch = getattr(exchange, "un_watch_trades_for_symbols", None)
    limit = WS_UNSUBSCRIBE_TIMEOUT_S if timeout_s is None else float(timeout_s)
    watch_params = dict(TRADE_WATCH_PARAMS if params is None else params)
    try:
        lifecycle = prepare_trade_lifecycle(exchange)
        if lifecycle is not None:
            await lifecycle.unwatch(wanted, watch_params, limit)
            return True, ""
        if callable(unwatch):
            result = unwatch(wanted, params=watch_params)
            if asyncio.iscoroutine(result) or isinstance(result, asyncio.Future):
                await wait_or_abandon(result, max(0.1, limit))
            return True, ""
        for symbol in wanted:
            ok, error = await safe_unwatch_trades(
                exchange, symbol, timeout_s=limit,
            )
            if not ok:
                return False, error
        return True, ""
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"


def force_aiohttp_threaded_resolver() -> None:
    """让本进程后续创建的 aiohttp connector 使用 ThreadedResolver。

    aiohttp 在安装 aiodns 后会默认选择 AsyncResolver，进而启用
    pycares/c-ares 原生事件线程。交易主进程显式切回线程解析，避免原生
    DNS 回调异常时连带冻结 Python 主事件循环。
    """
    from aiohttp import connector as connector_module
    from aiohttp import resolver as resolver_module

    resolver_module.DefaultResolver = resolver_module.ThreadedResolver
    # TCPConnector 在模块导入时复制了 DefaultResolver 名称，必须同步更新。
    connector_module.DefaultResolver = resolver_module.ThreadedResolver


def binance_future_options() -> dict[str, Any]:
    """返回主/研究客户端共用的 Binance USDT-M 连接分片配置。

    CCXT Pro 默认把不同订阅哈希轮询摊到 50 条 future WS。现网只有几十个
    symbol，8 条分片足够把单连接负载保持在低位，同时显著减少心跳和重连风暴。
    """
    return {
        "defaultType": "future",
        "streamLimits": {"future": BINANCE_FUTURE_WS_STREAM_LIMIT},
    }


_STREAM_CACHE_ATTRS = ("trades", "orderbooks")


def discard_unused_stream_caches(exchange: Any, keep_symbols) -> int:
    """丢掉已经不在订阅集合里的逐笔/盘口缓存。

    CCXT 退订成功后默认仍留着每个币最多 1000 笔成交。池子一抖，离池币的
    ArrayCache 会一直挂在进程里。这里只 pop 字典项，不关连接、不改订阅。
    仍在看的币原样保留，避免整片重订时把还要接着用的缓存也打掉。
    """
    keep = {str(symbol) for symbol in (keep_symbols or ()) if symbol}
    dropped = 0
    for attr in _STREAM_CACHE_ATTRS:
        store = getattr(exchange, attr, None)
        if not isinstance(store, dict):
            continue
        for symbol in list(store):
            if symbol in keep:
                continue
            store.pop(symbol, None)
            dropped += 1
    return dropped


def reconnect_delay_s(attempt: int, *, cap_s: float = 60.0) -> float:
    """指数退避加等抖动，避免同一物理 WS 上的订阅同时抢连。"""
    attempt = max(1, int(attempt))
    cap = min(float(cap_s), float(2 ** min(attempt, 16)))
    return random.uniform(cap * 0.5, cap)


def exchange_ws_health(exchange: Any) -> dict[str, Any]:
    """只暴露计数，不暴露可能含 listenKey 的 WS URL。"""
    clients = getattr(exchange, "clients", None) or {}
    categories = {"public": 0, "private_or_other": 0}
    subscriptions = 0
    pending_futures = 0
    open_clients = 0
    for url, client in list(clients.items()):
        category = "public" if "/public/" in str(url) else "private_or_other"
        categories[category] += 1
        subscriptions += len(getattr(client, "subscriptions", None) or {})
        pending_futures += len(getattr(client, "futures", None) or {})
        try:
            is_closed = bool(client.closed())
        except Exception:
            is_closed = False
        if not is_closed:
            open_clients += 1
    options = getattr(exchange, "options", None) or {}
    stream_limits = options.get("streamLimits") or {}
    return {
        "client_count": len(clients),
        "open_client_count": open_clients,
        "public_client_count": categories["public"],
        "private_or_other_client_count": categories["private_or_other"],
        "subscription_count": subscriptions,
        "pending_future_count": pending_futures,
        "future_stream_limit": stream_limits.get("future"),
    }


async def event_loop_lag_loop(state: Any, *, interval_s: float = 1.0) -> None:
    """持续记录事件循环调度延迟；纯观测，不参与交易门。"""
    interval_s = max(0.01, float(interval_s))
    recent_ms: deque[tuple[float, float]] = deque()
    loop = asyncio.get_running_loop()
    while True:
        started = loop.time()
        await asyncio.sleep(interval_s)
        now = loop.time()
        lag_ms = max(0.0, (now - started - interval_s) * 1000.0)
        recent_ms.append((now, lag_ms))
        while recent_ms and recent_ms[0][0] <= now - 60.0:
            recent_ms.popleft()
        ordered = sorted(value for _, value in recent_ms)
        p95_index = max(0, int(len(ordered) * 0.95) - 1)
        state.event_loop_health = {
            "lag_ms": round(lag_ms, 3),
            "lag_p95_60s_ms": round(ordered[p95_index], 3),
            "lag_max_60s_ms": round(max(ordered), 3),
            "sample_count_60s": len(ordered),
        }


async def fetch_tickers_shared(
    exchange: Any,
    state: Any,
    *,
    ttl_s: float = 20.0,
) -> dict:
    """同一 exchange 的全市场 ticker 短缓存 + single-flight。

    只用于公共市场快照；下单、订单和仓位查询不得接入此缓存。
    """
    cache = getattr(state, "market_rest_cache", None)
    if cache is None:
        cache = {"lock": asyncio.Lock(), "by_exchange": {}}
        state.market_rest_cache = cache
    key = id(exchange)
    now = asyncio.get_running_loop().time()
    entry = cache["by_exchange"].get(key)
    if entry is not None and now - entry[0] <= max(0.0, ttl_s):
        return entry[1]
    async with cache["lock"]:
        now = asyncio.get_running_loop().time()
        entry = cache["by_exchange"].get(key)
        if entry is not None and now - entry[0] <= max(0.0, ttl_s):
            return entry[1]
        tickers = await exchange.fetch_tickers()
        cache["by_exchange"][key] = (now, tickers)
        return tickers
