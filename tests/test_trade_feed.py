import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from ccxt.base.errors import BadRequest

from core.http_transport import STREAM_SUBSCRIPTION_LIMIT_MARK
from core.state import AppState
from core.trade_feed import TradeFeedSupervisor, partition_symbols, shard_index


class _Consumer:
    def __init__(self, symbol):
        self.symbol = symbol
        self.trades = []
        self.gaps = []

    def ingest_live_trade(self, trade):
        self.trades.append(trade)

    def handle_stream_gap(self, reason):
        self.gaps.append(reason)


class _FakeMarket:
    def __init__(
        self,
        *,
        fail_once=False,
        silent_symbols=(),
        unwatch_ok=True,
        watch_error=None,
        watch_error_symbols=(),
        watch_error_after=0,
    ):
        self.watch_calls = []
        self.unwatch_calls = []
        self.close_calls = 0
        # 每个 shard 按自己的 symbol 集合等一条队列，这样多 shard 测试里
        # 成交不会被投到另一个 shard 上。
        self._queues: dict[frozenset, asyncio.Queue] = {}
        self._fail_once = fail_once
        # 连接活着、订阅却再也不推数据：watch 永远挂住，既不返回也不抛异常。
        self._silent_symbols = set(silent_symbols)
        self._unwatch_ok = unwatch_ok
        self._watch_error = watch_error
        self._watch_error_symbols = set(watch_error_symbols or ())
        self._watch_error_after = int(watch_error_after or 0)
        self.yc_transport_role = "market_public"
        self.trades = {}
        self.orderbooks = {}

    async def watch_trades_for_symbols(self, symbols, since=None, limit=None, params=None):
        self.watch_calls.append((tuple(symbols), dict(params or {})))
        if self._watch_error is not None:
            this_matches = (
                not self._watch_error_symbols
                or bool(self._watch_error_symbols & set(symbols))
            )
            if this_matches:
                matching = [
                    items for items, _ in self.watch_calls
                    if not self._watch_error_symbols
                    or (self._watch_error_symbols & set(items))
                ]
                if len(matching) > self._watch_error_after:
                    raise self._watch_error
        if self._fail_once:
            self._fail_once = False
            raise TimeoutError("Connection timeout")
        if self._silent_symbols & set(symbols):
            await asyncio.Event().wait()
        key = frozenset(symbols)
        queue = self._queues.get(key)
        if queue is None:
            queue = self._queues[key] = asyncio.Queue()
        return await queue.get()

    async def un_watch_trades_for_symbols(self, symbols, params=None):
        self.unwatch_calls.append(tuple(symbols))
        if not self._unwatch_ok:
            raise TimeoutError("unwatch timeout")
        return True

    async def close(self):
        self.close_calls += 1

    def push(self, trades):
        symbols = {str(trade.get("symbol") or "") for trade in trades}
        for key, queue in self._queues.items():
            if key & symbols:
                queue.put_nowait(trades)


async def _wait_until(predicate, timeout_s=1.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while loop.time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not met")


class TradeFeedTests(unittest.IsolatedAsyncioTestCase):
    def test_partition_is_stable(self):
        symbols = [f"{i}/USDT:USDT" for i in range(20)]
        first = partition_symbols(symbols, 4)
        second = partition_symbols(list(reversed(symbols)), 4)
        self.assertEqual(first, second)
        self.assertEqual(shard_index("AAA/USDT:USDT", 4), shard_index("AAA/USDT:USDT", 4))

    async def test_combined_subscribe_keeps_trade_stream_name(self):
        state = AppState()
        market = _FakeMarket()
        feed = TradeFeedSupervisor(
            state, SimpleNamespace(), market,
            shard_count=1, debounce_s=0.01, warmup_s=0.0, stagger_s=0.0,
        )
        for symbol in ("AAA/USDT:USDT", "BBB/USDT:USDT", "CCC/USDT:USDT"):
            feed.register_consumer(symbol, _Consumer(symbol))
        task = asyncio.create_task(feed.run())
        try:
            await _wait_until(lambda: bool(market.watch_calls))
            symbols, params = market.watch_calls[0]
            self.assertEqual(params.get("name"), "trade")
            self.assertEqual(set(symbols), {"AAA/USDT:USDT", "BBB/USDT:USDT", "CCC/USDT:USDT"})
            self.assertEqual(len(market.watch_calls), 1)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_dispatch_and_circuit_block_new_entries(self):
        state = AppState()
        state.startup_ready = True
        cfg = SimpleNamespace(
            paper_trading_enabled=True,
            same_symbol_stack_enabled=False,
        )
        market = _FakeMarket()
        feed = TradeFeedSupervisor(
            state, cfg, market,
            shard_count=1, debounce_s=0.01, warmup_s=0.0, stagger_s=0.0,
        )
        consumer = _Consumer("AAA/USDT:USDT")
        feed.register_consumer(consumer.symbol, consumer)
        task = asyncio.create_task(feed.run())
        try:
            await _wait_until(lambda: bool(market.watch_calls))
            self.assertFalse(state.market_feed_ok)
            allowed, reason = state.can_open_position(consumer.symbol, 5, cfg)
            self.assertFalse(allowed)
            self.assertIn("公共行情", reason)
            market.push([{
                "symbol": consumer.symbol, "id": "1",
                "price": 1.0, "amount": 1.0, "timestamp": 1_000,
            }])
            await _wait_until(lambda: bool(consumer.trades) and state.market_feed_ok)
            allowed, reason = state.can_open_position(consumer.symbol, 5, cfg)
            self.assertTrue(allowed)
            self.assertEqual(consumer.trades[0]["id"], "1")
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_group_fault_rebuilds_once_and_skips_dead_unwatch(self):
        state = AppState()
        first = _FakeMarket(fail_once=True)
        second = _FakeMarket()
        created = {"n": 0}

        async def factory():
            created["n"] += 1
            return second

        feed = TradeFeedSupervisor(
            state, SimpleNamespace(), first,
            client_factory=factory,
            shard_count=1, debounce_s=0.01, warmup_s=0.0, stagger_s=0.0,
        )
        consumer = _Consumer("AAA/USDT:USDT")
        feed.register_consumer(consumer.symbol, consumer)
        with patch("core.trade_feed.reconnect_delay_s", return_value=0.01):
            task = asyncio.create_task(feed.run())
            try:
                await _wait_until(lambda: created["n"] >= 1 and bool(second.watch_calls))
                self.assertGreaterEqual(first.close_calls, 1)
                self.assertEqual(first.unwatch_calls, [])
                self.assertTrue(consumer.gaps)
                self.assertIs(feed.exchange, second)
                self.assertEqual(state.ws_exchanges.get("market"), second)
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task

    async def test_healthy_membership_change_unwatches_once(self):
        state = AppState()
        market = _FakeMarket()
        feed = TradeFeedSupervisor(
            state, SimpleNamespace(), market,
            shard_count=1, debounce_s=0.01, warmup_s=0.0, stagger_s=0.0,
        )
        aaa = _Consumer("AAA/USDT:USDT")
        bbb = _Consumer("BBB/USDT:USDT")
        feed.register_consumer(aaa.symbol, aaa)
        feed.register_consumer(bbb.symbol, bbb)
        task = asyncio.create_task(feed.run())
        try:
            await _wait_until(lambda: bool(market.watch_calls))
            market.push([{
                "symbol": aaa.symbol, "id": "1",
                "price": 1.0, "amount": 1.0, "timestamp": 1_000,
            }])
            await _wait_until(lambda: state.market_feed_ok)
            market.trades = {
                aaa.symbol: ["live"],
                bbb.symbol: ["leave"],
                "OLD/USDT:USDT": ["stale"],
            }
            feed.unregister_consumer(bbb.symbol, bbb)
            await _wait_until(lambda: bool(market.unwatch_calls))
            self.assertEqual(len(market.unwatch_calls), 1)
            self.assertEqual(set(market.unwatch_calls[0]), {aaa.symbol, bbb.symbol})
            await _wait_until(lambda: "OLD/USDT:USDT" not in market.trades)
            self.assertIn(aaa.symbol, market.trades)
            self.assertNotIn(bbb.symbol, market.trades)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task


class ShardIsolationTests(unittest.IsolatedAsyncioTestCase):
    """AAA 落在 shard-1、BBB 落在 shard-0，用它们把两个 shard 分开验证。"""

    AAA = "AAA/USDT:USDT"
    BBB = "BBB/USDT:USDT"
    CCC = "CCC/USDT:USDT"

    def setUp(self):
        self.cfg = SimpleNamespace(
            paper_trading_enabled=True,
            same_symbol_stack_enabled=False,
        )

    def _make(self, market, **kwargs):
        state = AppState()
        state.startup_ready = True
        feed = TradeFeedSupervisor(
            state, self.cfg, market,
            shard_count=2, debounce_s=0.01, warmup_s=0.0, stagger_s=0.0,
            **kwargs,
        )
        return state, feed

    def _can_open(self, state, symbol):
        allowed, _ = state.can_open_position(symbol, 5, self.cfg)
        return allowed

    async def test_silent_shard_still_blocks_its_own_symbols(self):
        """一个 shard 出数据不能替另一个没有行情的 shard 解除开仓限制。"""
        market = _FakeMarket(silent_symbols={self.BBB})
        state, feed = self._make(market)
        aaa, bbb = _Consumer(self.AAA), _Consumer(self.BBB)
        feed.register_consumer(aaa.symbol, aaa)
        feed.register_consumer(bbb.symbol, bbb)
        task = asyncio.create_task(feed.run())
        try:
            await _wait_until(lambda: len(market.watch_calls) >= 2)
            market.push([{
                "symbol": self.AAA, "id": "1",
                "price": 1.0, "amount": 1.0, "timestamp": 1_000,
            }])
            await _wait_until(lambda: bool(aaa.trades) and state.market_feed_ok)
            # 有行情的币放开，静默 shard 上的币仍然 fail-closed。
            self.assertTrue(self._can_open(state, self.AAA))
            self.assertFalse(self._can_open(state, self.BBB))
            self.assertIn(self.BBB, state.market_feed_stale_symbols)
            self.assertNotIn(self.AAA, state.market_feed_stale_symbols)
            self.assertFalse(feed.health()["healthy"])
            self.assertEqual(feed.health()["healthy_shards"], [1])
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_membership_change_leaves_the_other_shard_alone(self):
        """shard-1 换成员时，shard-0 的币不该被断档也不该被禁开仓。"""
        market = _FakeMarket()
        state, feed = self._make(market)
        aaa, bbb = _Consumer(self.AAA), _Consumer(self.BBB)
        feed.register_consumer(aaa.symbol, aaa)
        feed.register_consumer(bbb.symbol, bbb)
        task = asyncio.create_task(feed.run())
        try:
            await _wait_until(lambda: len(market.watch_calls) >= 2)
            for symbol in (self.AAA, self.BBB):
                market.push([{
                    "symbol": symbol, "id": "1",
                    "price": 1.0, "amount": 1.0, "timestamp": 1_000,
                }])
            await _wait_until(lambda: bool(aaa.trades) and bool(bbb.trades))
            await _wait_until(lambda: feed.health()["healthy"])
            generation = feed.generation
            ccc = _Consumer(self.CCC)
            feed.register_consumer(ccc.symbol, ccc)
            await _wait_until(lambda: bool(market.unwatch_calls))
            # 退订的是 shard-1 的旧集合，shard-0 完全没被碰。
            self.assertEqual(set(market.unwatch_calls[0]), {self.AAA})
            self.assertEqual(aaa.gaps, ["actual_stream_gap"])
            self.assertEqual(bbb.gaps, [])
            self.assertFalse(self._can_open(state, self.AAA))
            self.assertTrue(self._can_open(state, self.BBB))
            # 不是整组重建，代次不变。
            self.assertEqual(feed.generation, generation)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_single_unwatch_failure_does_not_reset_the_group(self):
        market = _FakeMarket(unwatch_ok=False)
        state, feed = self._make(market)
        aaa, bbb = _Consumer(self.AAA), _Consumer(self.BBB)
        feed.register_consumer(aaa.symbol, aaa)
        feed.register_consumer(bbb.symbol, bbb)
        task = asyncio.create_task(feed.run())
        try:
            await _wait_until(lambda: len(market.watch_calls) >= 2)
            for symbol in (self.AAA, self.BBB):
                market.push([{
                    "symbol": symbol, "id": "1",
                    "price": 1.0, "amount": 1.0, "timestamp": 1_000,
                }])
            await _wait_until(lambda: feed.health()["healthy"])
            generation = feed.generation
            feed.register_consumer(self.CCC, _Consumer(self.CCC))
            await _wait_until(lambda: bool(market.unwatch_calls))
            await _wait_until(lambda: len(market.watch_calls) >= 3)
            # 退订超时只是留下一条旧连接，不该把另外那个 shard 的窗口也清掉。
            self.assertEqual(feed.generation, generation)
            self.assertEqual(bbb.gaps, [])
            self.assertTrue(self._can_open(state, self.BBB))
            self.assertEqual(market.close_calls, 0)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_subscription_limit_rebuilds_even_with_healthy_sibling(self):
        market = _FakeMarket()
        replacement = _FakeMarket()
        created = {"n": 0}

        async def factory():
            created["n"] += 1
            return replacement

        state, feed = self._make(market, client_factory=factory)
        aaa, bbb = _Consumer(self.AAA), _Consumer(self.BBB)
        feed.register_consumer(aaa.symbol, aaa)
        feed.register_consumer(bbb.symbol, bbb)
        with patch("core.trade_feed.reconnect_delay_s", return_value=0.01):
            task = asyncio.create_task(feed.run())
            try:
                await _wait_until(lambda: len(market.watch_calls) >= 2)
                for symbol in (self.AAA, self.BBB):
                    market.push([{
                        "symbol": symbol, "id": "1",
                        "price": 1.0, "amount": 1.0, "timestamp": 1_000,
                    }])
                await _wait_until(lambda: feed.health()["healthy"])
                generation = feed.generation
                market._watch_error = BadRequest(
                    "binance " + STREAM_SUBSCRIPTION_LIMIT_MARK,
                )
                market._watch_error_symbols = {self.AAA}
                market._watch_error_after = 0
                market.push([{
                    "symbol": self.AAA, "id": "2",
                    "price": 1.0, "amount": 1.0, "timestamp": 2_000,
                }])
                await _wait_until(lambda: created["n"] >= 1, timeout_s=3.0)
                self.assertGreater(feed.generation, generation)
                self.assertFalse(state.market_feed_ok)
                self.assertIn("limit of subscriptions by stream", feed._last_fault)
                self.assertGreaterEqual(market.close_calls, 1)
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task

    async def test_timeout_with_healthy_sibling_does_not_rebuild(self):
        market = _FakeMarket()
        state, feed = self._make(market)
        aaa, bbb = _Consumer(self.AAA), _Consumer(self.BBB)
        feed.register_consumer(aaa.symbol, aaa)
        feed.register_consumer(bbb.symbol, bbb)
        with patch("core.trade_feed.reconnect_delay_s", return_value=0.01):
            task = asyncio.create_task(feed.run())
            try:
                await _wait_until(lambda: len(market.watch_calls) >= 2)
                for symbol in (self.AAA, self.BBB):
                    market.push([{
                        "symbol": symbol, "id": "1",
                        "price": 1.0, "amount": 1.0, "timestamp": 1_000,
                    }])
                await _wait_until(lambda: feed.health()["healthy"])
                generation = feed.generation
                market._watch_error = TimeoutError("Connection timeout")
                market._watch_error_symbols = {self.AAA}
                market._watch_error_after = 0
                market.push([{
                    "symbol": self.AAA, "id": "2",
                    "price": 1.0, "amount": 1.0, "timestamp": 2_000,
                }])
                await _wait_until(
                    lambda: "TimeoutError" in feed._last_fault,
                    timeout_s=3.0,
                )
                self.assertEqual(feed.generation, generation)
                self.assertEqual(market.close_calls, 0)
                self.assertTrue(self._can_open(state, self.BBB))
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task


class StaleShardWatchdogTests(unittest.IsolatedAsyncioTestCase):
    def _feed(self, market, **kwargs):
        state = AppState()
        return state, TradeFeedSupervisor(
            state, SimpleNamespace(), market,
            shard_count=1, debounce_s=0.01, warmup_s=0.0, stagger_s=0.0,
            **kwargs,
        )

    def test_threshold_relaxes_when_the_shard_has_few_symbols(self):
        from core.trade_feed import SHARD_STALE_S

        _, feed = self._feed(_FakeMarket())
        feed._shard_symbols[0] = tuple(f"S{i}/USDT:USDT" for i in range(16))
        feed._shard_symbols[1] = ("LONELY/USDT:USDT",)
        # 币多时用基准门槛，币少时放宽，避免把行情稀疏误判成失联。
        self.assertAlmostEqual(feed._stale_threshold_s(0), SHARD_STALE_S)
        self.assertGreater(feed._stale_threshold_s(1), SHARD_STALE_S * 4)

    async def test_silent_shard_is_rebuilt_instead_of_waiting_forever(self):
        market = _FakeMarket()
        replacement = _FakeMarket()
        created = {"n": 0}

        async def factory():
            created["n"] += 1
            return replacement

        state, feed = self._feed(market, client_factory=factory)
        consumer = _Consumer("AAA/USDT:USDT")
        feed.register_consumer(consumer.symbol, consumer)
        with patch("core.trade_feed.reconnect_delay_s", return_value=0.01), \
                patch("core.trade_feed.SHARD_STALE_S", 0.0):
            task = asyncio.create_task(feed.run())
            try:
                await _wait_until(lambda: bool(market.watch_calls))
                market.push([{
                    "symbol": consumer.symbol, "id": "1",
                    "price": 1.0, "amount": 1.0, "timestamp": 1_000,
                }])
                await _wait_until(lambda: bool(consumer.trades))
                # 之后再没有任何成交，看门狗应该判定失联并换客户端。
                await _wait_until(lambda: created["n"] >= 1, timeout_s=3.0)
                self.assertFalse(state.market_feed_ok)
                self.assertIn("stale", feed._last_fault)
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task


class ClientRecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_failed_factory_does_not_reuse_the_closed_client(self):
        state = AppState()
        first = _FakeMarket(fail_once=True)

        async def factory():
            raise RuntimeError("no client")

        feed = TradeFeedSupervisor(
            state, SimpleNamespace(), first,
            client_factory=factory,
            shard_count=1, debounce_s=0.01, warmup_s=0.0, stagger_s=0.0,
        )
        feed.register_consumer("AAA/USDT:USDT", _Consumer("AAA/USDT:USDT"))
        with patch("core.trade_feed.reconnect_delay_s", return_value=0.01):
            task = asyncio.create_task(feed.run())
            try:
                await _wait_until(lambda: first.close_calls >= 1)
                # 关掉的客户端不能再挂回去，否则 watch 立刻抛错滚成重建风暴。
                await _wait_until(lambda: feed.exchange is None)
                self.assertIsNone(state.ws_exchanges.get("market"))
                self.assertFalse(state.market_feed_ok)
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task


if __name__ == "__main__":
    unittest.main()
