import asyncio
import unittest

import ccxt.pro as ccxtpro
from ccxt.base.errors import BadRequest

from core.http_transport import (
    is_stream_subscription_limit_error,
    prepare_trade_lifecycle,
    trade_stream_hash,
)


def _count(exchange, stream_id):
    counts = exchange.options.get("numSubscriptionsByStream") or {}
    return int(counts.get(str(stream_id), 0) or 0)


def _mapped(exchange, subscription_hash):
    mapping = exchange.options.get("streamBySubscriptionsHash") or {}
    return subscription_hash in mapping


class _FakeWsClient:
    def __init__(self, url):
        self.url = url
        self.subscriptions = {}
        self.futures = {}
        self.rejections = {}
        self.error = None
        self.on_message_callback = None
        self.on_close_callback = None
        self.on_error_callback = None
        self._closed = False

    async def close(self):
        self._closed = True

    def closed(self):
        return self._closed

    def reject(self, error):
        self.error = error


class StreamLedgerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.exchange = ccxtpro.binanceusdm({
            "options": {
                "defaultType": "future",
                "streamLimits": {"future": 8},
                "subscriptionLimitByStream": {"future": 8},
            },
        })
        self.lifecycle = prepare_trade_lifecycle(self.exchange)

    async def asyncTearDown(self):
        closer = getattr(self.exchange, "close", None)
        if callable(closer):
            await closer()

    def test_same_set_churn_refunds_and_recharges(self):
        symbols = ["AAA/USDT:USDT", "BBB/USDT:USDT"]
        hash_key = trade_stream_hash(symbols)
        stream_id = self.exchange.stream("future", hash_key, 2)
        self.assertEqual(_count(self.exchange, stream_id), 2)
        self.assertEqual(
            self.exchange.stream("future", hash_key, 2),
            stream_id,
        )
        self.assertEqual(_count(self.exchange, stream_id), 2)

        self.assertTrue(self.lifecycle.refund_stream_hash(hash_key))
        self.assertEqual(_count(self.exchange, stream_id), 0)
        self.assertFalse(_mapped(self.exchange, hash_key))
        self.assertEqual(self.lifecycle.ledger_refunds, 1)

        again = self.exchange.stream("future", hash_key, 2)
        self.assertEqual(_count(self.exchange, again), 2)
        self.assertEqual(self.lifecycle.ledger_charges, 2)

    async def test_mismatched_unwatch_does_not_charge_or_refund_original(self):
        watched = trade_stream_hash(["AAA/USDT:USDT", "BBB/USDT:USDT"])
        stream_id = self.exchange.stream("future", watched, 2)

        async def fake_unwatch(symbols, params=None):
            self.exchange.stream("future", trade_stream_hash(symbols), len(symbols))
            return True

        self.lifecycle._native_un_watch_trades_for_symbols = fake_unwatch
        await self.exchange.un_watch_trades_for_symbols(["ZZZ/USDT:USDT"])

        self.assertEqual(_count(self.exchange, stream_id), 2)
        self.assertTrue(_mapped(self.exchange, watched))
        self.assertFalse(_mapped(
            self.exchange, trade_stream_hash(["ZZZ/USDT:USDT"]),
        ))
        self.assertFalse(self.lifecycle.refund_stream_hash(
            trade_stream_hash(["ZZZ/USDT:USDT"]),
        ))
        self.assertEqual(_count(self.exchange, stream_id), 2)

    async def test_unsub_context_does_not_zero_a_parallel_watch(self):
        gate = asyncio.Event()
        watched = trade_stream_hash(["AAA/USDT:USDT"])
        extra = trade_stream_hash(["BBB/USDT:USDT"])

        async def fake_unwatch(symbols, params=None):
            await gate.wait()
            self.exchange.stream("future", trade_stream_hash(symbols), 1)
            return True

        self.lifecycle._native_un_watch_trades_for_symbols = fake_unwatch
        task = asyncio.create_task(
            self.exchange.un_watch_trades_for_symbols(["AAA/USDT:USDT"]),
        )
        await asyncio.sleep(0)
        stream_id = self.exchange.stream("future", extra, 1)
        gate.set()
        await task
        self.assertEqual(_count(self.exchange, stream_id), 1)
        self.assertTrue(_mapped(self.exchange, extra))
        self.assertFalse(_mapped(self.exchange, watched))

    def test_limit_error_does_not_leave_ghost_hash(self):
        self.exchange.options["streamLimits"]["future"] = 1
        self.exchange.options["subscriptionLimitByStream"]["future"] = 2
        first = trade_stream_hash(["AAA/USDT:USDT"])
        ghost = trade_stream_hash(["BBB/USDT:USDT"])
        self.exchange.stream("future", first, 2)
        with self.assertRaises(BadRequest) as raised:
            self.exchange.stream("future", ghost, 1)
        self.assertTrue(is_stream_subscription_limit_error(raised.exception))
        self.assertTrue(_mapped(self.exchange, first))
        self.assertFalse(_mapped(self.exchange, ghost))

    async def test_retire_refunds_hashes_on_that_stream(self):
        hash_key = trade_stream_hash(["AAA/USDT:USDT"])
        stream_id = self.exchange.stream("future", hash_key, 1)
        client = _FakeWsClient(
            f"wss://fstream.binance.com/public/ws/{stream_id}",
        )
        client.subscriptions["trade::AAA/USDT:USDT"] = object()
        self.exchange.clients = {client.url: client}
        self.exchange.trades = {"AAA/USDT:USDT": ["keep"]}
        self.lifecycle.routes["AAA/USDT:USDT"] = client

        await self.lifecycle.retire(["AAA/USDT:USDT"])
        self.assertEqual(_count(self.exchange, stream_id), 0)
        self.assertFalse(_mapped(self.exchange, hash_key))
        self.assertEqual(self.lifecycle._stream_charges, {})
        self.assertTrue(client._closed)

    async def test_recycle_clears_ledger_without_clients(self):
        hash_key = trade_stream_hash(["AAA/USDT:USDT"])
        stream_id = self.exchange.stream("future", hash_key, 3)
        self.assertEqual(_count(self.exchange, stream_id), 3)
        await self.lifecycle.recycle_trade_sockets()
        self.assertFalse(_mapped(self.exchange, hash_key))
        self.assertEqual(self.lifecycle._stream_charges, {})
        self.assertEqual(_count(self.exchange, stream_id), 0)

    def test_non_trade_hashes_are_not_tracked(self):
        stream_id = self.exchange.stream("future", "orderbook::AAA/USDT:USDT", 1)
        self.assertEqual(_count(self.exchange, stream_id), 1)
        self.assertEqual(self.lifecycle._stream_charges, {})
        self.assertEqual(self.lifecycle.ledger_charges, 0)


if __name__ == "__main__":
    unittest.main()
