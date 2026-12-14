import asyncio
import time
from collections import defaultdict
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import ccxt.pro as ccxtpro

from core.entry_opt_live import LiveEntryFilter, confirmation_quote_loop
from entry_opt_helpers import feed_price_reaction


class PublicClient:
    def __init__(self):
        self.options = {}
        self.clients = {}
        self.queues = defaultdict(asyncio.Queue)
        self.started = set()
        self.unsubscribed = set()
        self.closed = False

    async def watch_bids_asks(self, symbols):
        self.started.update(symbols)
        value = await self.queues[symbols[0]].get()
        if isinstance(value, Exception):
            raise value
        return value

    async def watch_multi_ticker_helper(self, method, channel, symbols, params, isUnsubscribe):
        if method != 'watchBidsAsks' or channel != 'bookTicker' or not isUnsubscribe:
            raise AssertionError('unexpected adapter request')
        self.unsubscribed.update(symbols)
        return True

    async def close(self):
        self.closed = True


async def until(predicate, timeout=3):
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError('subscription update did not complete')
        await asyncio.sleep(.01)


class MembershipTests(unittest.IsolatedAsyncioTestCase):
    def context(self):
        cfg = SimpleNamespace(live_confirmation_policy='QUALITY_PRICE')
        live = LiveEntryFilter(cfg)
        state = SimpleNamespace(watchlist=['A'], entry_opt_filter=live)
        return cfg, live, state

    async def test_fourth_quotes_wait_for_candidates_and_isolate_failed_shard(self):
        from core.trade_feed import shard_index

        cfg = SimpleNamespace(live_r45_entry_source='fourth')
        first = 'A'
        sibling = next(f'B{i}' for i in range(20) if shard_index(f'B{i}', 4) != shard_index(first, 4))
        wanted = set()
        shadow = SimpleNamespace(quote_symbols=wanted.copy, wants_quote=wanted.__contains__)
        state = SimpleNamespace(radar_fourth_shadow=shadow, fourth_entry_bbo={})
        clients = []

        def factory():
            client = PublicClient()
            clients.append(client)
            return client

        task = asyncio.create_task(confirmation_quote_loop(state, cfg, factory))
        try:
            await until(lambda: hasattr(state, 'fourth_quote_streams'))
            self.assertEqual(clients, [])
            self.assertTrue(all(stats['resets'] == 0 for stats in state.fourth_quote_streams.values()))
            wanted.update((first, sibling))
            await until(lambda: len(clients) == 2 and all(client.started for client in clients))
            by_symbol = {next(iter(client.started)): client for client in clients}
            for symbol, client in by_symbol.items():
                stamp = int(time.time() * 1000)
                client.queues[symbol].put_nowait({symbol: {
                    'bid': 100, 'ask': 101, 'askVolume': 1, 'timestamp': stamp,
                }})
            await until(lambda: len(state.fourth_entry_bbo) == 2)
            sibling_quote = state.fourth_entry_bbo[sibling]
            by_symbol[first].queues[first].put_nowait(RuntimeError('physical socket failed'))
            await until(lambda: by_symbol[first].closed)
            self.assertNotIn(first, state.fourth_entry_bbo)
            self.assertEqual(state.fourth_entry_bbo[sibling], sibling_quote)
            self.assertFalse(by_symbol[sibling].closed)
            self.assertEqual(state.fourth_quote_streams[shard_index(first, 4)]['faults'], 1)
            self.assertEqual(state.fourth_quote_streams[shard_index(sibling, 4)]['faults'], 0)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_add_remove_preserves_unchanged_symbol_evidence(self):
        cfg, live, state = self.context()
        clients = []

        def factory():
            client = PublicClient()
            clients.append(client)
            return client

        task = asyncio.create_task(confirmation_quote_loop(state, cfg, factory))
        try:
            await until(lambda: clients and 'A' in clients[0].started)
            feed_price_reaction(live)
            self.assertEqual(live.evaluate('A', 'before', '100', 22000)['quality'][0]['status'], 'selected')
            state.watchlist = ['A', 'B']
            await until(lambda: 'B' in clients[0].started)
            self.assertEqual(live.evaluate('A', 'after-add', '100', 22000)['quality'][0]['status'], 'selected')
            self.assertEqual(live.evaluate('B', 'new', '100', 22000)['quality'][0]['status'], 'unknown')
            state.watchlist = ['A']
            await until(lambda: 'B' in clients[0].unsubscribed)
            self.assertEqual(live.evaluate('A', 'after-remove', '100', 22000)['quality'][0]['status'], 'selected')
            self.assertEqual(len(clients), 1)
            self.assertFalse(clients[0].closed)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertTrue(clients[0].closed)
        self.assertEqual(live.series, {})

    async def test_real_stream_error_invalidates_history(self):
        cfg, live, state = self.context()
        client = PublicClient()
        task = asyncio.create_task(confirmation_quote_loop(state, cfg, lambda: client))
        try:
            await until(lambda: 'A' in client.started)
            live.ingest_quote('A', 100, 101, 22000, 22000)
            client.queues['A'].put_nowait(RuntimeError('physical socket failed'))
            await until(lambda: live.last_error == 'RuntimeError')
            self.assertEqual(live.series, {})
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_retired_consumer_cannot_feed_a_readded_symbol(self):
        # An abandoned external await may finish after its symbol has re-entered.
        class SlowCancellationClient(PublicClient):
            def __init__(self):
                super().__init__()
                self.calls = defaultdict(int)
                self.release = asyncio.Event()
                self.cancelled = asyncio.Event()
                self.returned = asyncio.Event()

            async def watch_bids_asks(self, symbols):
                symbol = symbols[0]
                self.started.add(symbol)
                self.calls[symbol] += 1
                if symbol == 'B' and self.calls[symbol] == 1:
                    while not self.release.is_set():
                        try:
                            await self.release.wait()
                        except asyncio.CancelledError:
                            self.cancelled.set()
                    self.returned.set()
                    return {'B': dict(bid=100, ask=101, timestamp=22000)}
                return await self.queues[symbol].get()

        cfg, live, state = self.context()
        state.watchlist = ['A', 'B']
        client = SlowCancellationClient()
        task = asyncio.create_task(confirmation_quote_loop(state, cfg, lambda: client))
        with patch('core.entry_opt_live.time.time', return_value=22):
            try:
                await until(lambda: client.calls['B'] == 1)
                state.watchlist = ['A']
                await until(lambda: 'B' in client.unsubscribed)
                self.assertTrue(client.cancelled.is_set())
                state.watchlist = ['A', 'B']
                await until(lambda: client.calls['B'] >= 2)
                client.release.set()
                await until(client.returned.is_set)
                await asyncio.sleep(.05)
                self.assertNotIn('B', live.series)
            finally:
                client.release.set()
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task


class NativeAdapterTests(unittest.IsolatedAsyncioTestCase):
    async def test_ccxt_incremental_routing_and_bookkeeping_are_bounded(self):
        # Exercise the installed helper and stream allocator, fake only network I/O.
        import core.entry_opt_live as live_module
        self.assertTrue(hasattr(live_module, 'BinanceQuoteSubscriptions'))
        exchange = ccxtpro.binanceusdm({'newUpdates': True})
        symbols = [f'M{i}/USDT:USDT' for i in range(251)]
        markets = [dict(id=f'M{i}USDT', symbol=s, base=f'M{i}', quote='USDT',
                        settle='USDT', type='swap', spot=False, swap=True,
                        future=False, linear=True, inverse=False, active=True,
                        contract=True, lowercaseId=f'm{i}usdt')
                   for i, s in enumerate(symbols)]
        exchange.set_markets(markets)
        requests, wire_active = [], set()

        async def wire(url, hashes, message, *args):
            requests.append((url, dict(message)))
            if message['method'] == 'UNSUBSCRIBE':
                wire_active.difference_update(message['params'])
                return True
            wire_active.update(message['params'])
            return {'symbol': next(s for s in symbols if s.split('/')[0].lower() == message['params'][0].split('@')[0][:-4])}

        exchange.watch_multiple = wire
        adapter = live_module.BinanceQuoteSubscriptions(exchange)
        try:
            await exchange.watch_bids_asks([symbols[0]])
            for symbol in symbols[1:]:
                await exchange.watch_bids_asks([symbol])
                await adapter.unsubscribe([symbol])
            self.assertEqual(wire_active, {'m0usdt@bookTicker'})
            self.assertEqual(len({url for url, _ in requests}), 1)
            self.assertEqual(sum(exchange.options['numSubscriptionsByStream'].values()), 1)
            self.assertEqual(len(exchange.options['streamBySubscriptionsHash']), 1)
        finally:
            await exchange.close()
