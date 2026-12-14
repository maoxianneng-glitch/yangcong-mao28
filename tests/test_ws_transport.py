import asyncio
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from core.engine import CoinEngine
from core.http_transport import (
    BINANCE_FUTURE_WS_STREAM_LIMIT,
    binance_future_options,
    discard_unused_stream_caches,
    exchange_ws_health,
    event_loop_lag_loop,
    fetch_tickers_shared,
    reconnect_delay_s,
    safe_unwatch_trades,
    safe_unwatch_trades_for_symbols,
)
from core.state import AppState
from services.logger import redact_sensitive


class WsTransportTests(unittest.IsolatedAsyncioTestCase):
    def test_unused_stream_caches_are_dropped_but_live_symbols_kept(self):
        exchange = SimpleNamespace(
            trades={
                "AAA/USDT:USDT": ["keep"],
                "BBB/USDT:USDT": ["stale"],
            },
            orderbooks={
                "AAA/USDT:USDT": {"bids": []},
                "OLD/USDT:USDT": {"bids": []},
            },
        )
        dropped = discard_unused_stream_caches(exchange, ["AAA/USDT:USDT"])
        self.assertEqual(dropped, 2)
        self.assertEqual(list(exchange.trades), ["AAA/USDT:USDT"])
        self.assertEqual(list(exchange.orderbooks), ["AAA/USDT:USDT"])
        self.assertEqual(
            discard_unused_stream_caches(exchange, ["AAA/USDT:USDT"]),
            0,
        )

    def test_binance_future_streams_are_bounded(self):
        options = binance_future_options()
        self.assertEqual(options["defaultType"], "future")
        self.assertEqual(
            options["streamLimits"]["future"],
            BINANCE_FUTURE_WS_STREAM_LIMIT,
        )

    def test_reconnect_delay_has_equal_jitter_and_cap(self):
        with patch("core.http_transport.random.uniform", return_value=7.5) as uniform:
            self.assertEqual(reconnect_delay_s(4), 7.5)
        uniform.assert_called_once_with(8.0, 16.0)

        with patch("core.http_transport.random.uniform", return_value=45.0) as uniform:
            self.assertEqual(reconnect_delay_s(20), 45.0)
        uniform.assert_called_once_with(30.0, 60.0)

    async def test_safe_unwatch_is_bounded(self):
        exchange = SimpleNamespace(un_watch_trades=AsyncMock(return_value=True))
        ok, error = await safe_unwatch_trades(exchange, "AAA/USDT:USDT")
        self.assertTrue(ok)
        self.assertEqual(error, "")
        exchange.un_watch_trades.assert_awaited_once_with("AAA/USDT:USDT")

        async def never_returns(_symbol):
            await asyncio.sleep(3600)

        ok, error = await safe_unwatch_trades(
            SimpleNamespace(un_watch_trades=never_returns),
            "AAA/USDT:USDT",
            timeout_s=0.01,
        )
        self.assertFalse(ok)
        self.assertIn("TimeoutError", error)

    async def test_hung_unwatch_fails_closed_without_waiting_for_ws_cancel(self):
        class HangUnwatch:
            async def un_watch_trades(self, _symbol):
                try:
                    await asyncio.sleep(30)
                except asyncio.CancelledError:
                    await asyncio.sleep(5)
                    raise

        started = time.monotonic()
        ok, error = await safe_unwatch_trades(
            HangUnwatch(), "AAA/USDT:USDT", timeout_s=0.2,
        )
        elapsed = time.monotonic() - started
        self.assertFalse(ok)
        self.assertIn("TimeoutError", error)
        self.assertLess(elapsed, 1.0)

    async def test_engine_stop_abandons_hung_h24_without_unwatch(self):
        async def hang_h24():
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                await asyncio.sleep(5)
                raise

        state = AppState()
        unregister = Mock()
        state.trade_feed = SimpleNamespace(unregister_engine=unregister)
        engine = CoinEngine(
            "AAA/USDT:USDT",
            SimpleNamespace(window_medium=45),
            state,
        )
        engine._exchange = object()
        engine._tasks = [asyncio.create_task(hang_h24())]
        started = time.monotonic()
        with patch("core.http_transport.WS_TASK_CANCEL_TIMEOUT_S", 0.05):
            await engine.stop()
        elapsed = time.monotonic() - started
        self.assertLess(elapsed, 1.5)
        self.assertEqual(state.ws_unsubscribe_metrics["failed"], 0)
        self.assertEqual(engine._tasks, [])
        unregister.assert_called_once_with("AAA/USDT:USDT", engine)

    def test_health_never_exposes_ws_urls(self):
        class Client:
            subscriptions = {"trade::AAA": object()}
            futures = {"trade::AAA": object()}

            @staticmethod
            def closed():
                return False

        secret_url = "wss://fstream.binance.com/ws/SECRET_LISTEN_KEY"
        exchange = SimpleNamespace(
            clients={secret_url: Client()},
            options={"streamLimits": {"future": 8}},
        )
        health = exchange_ws_health(exchange)
        self.assertEqual(health["client_count"], 1)
        self.assertEqual(health["subscription_count"], 1)
        self.assertNotIn("SECRET", repr(health))

    async def test_engine_stop_unregisters_feed_without_unwatch(self):
        state = AppState()
        exchange = SimpleNamespace(un_watch_trades=AsyncMock(return_value=True))
        unregister = Mock()
        state.trade_feed = SimpleNamespace(unregister_engine=unregister)
        engine = CoinEngine(
            "AAA/USDT:USDT",
            SimpleNamespace(window_medium=45),
            state,
        )
        engine._exchange = exchange
        await engine.stop()
        exchange.un_watch_trades.assert_not_called()
        unregister.assert_called_once_with("AAA/USDT:USDT", engine)
        self.assertEqual(state.ws_unsubscribe_metrics["ok"], 0)
        self.assertEqual(state.ws_unsubscribe_metrics["failed"], 0)

    async def test_batch_unwatch_uses_trade_stream_name(self):
        exchange = SimpleNamespace(un_watch_trades_for_symbols=AsyncMock(return_value=True))
        ok, error = await safe_unwatch_trades_for_symbols(
            exchange, ["AAA/USDT:USDT", "BBB/USDT:USDT"],
        )
        self.assertTrue(ok)
        self.assertEqual(error, "")
        exchange.un_watch_trades_for_symbols.assert_awaited_once()
        args, kwargs = exchange.un_watch_trades_for_symbols.await_args
        self.assertEqual(args[0], ["AAA/USDT:USDT", "BBB/USDT:USDT"])
        self.assertEqual(kwargs["params"]["name"], "trade")

    async def test_event_loop_lag_is_observable_only(self):
        state = AppState()
        task = asyncio.create_task(event_loop_lag_loop(state, interval_s=0.01))
        await asyncio.sleep(0.04)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertIn("lag_ms", state.event_loop_health)
        self.assertGreaterEqual(state.event_loop_health["sample_count_60s"], 1)

    def test_log_redaction_covers_binance_credentials(self):
        raw = (
            "GET /positionRisk?timestamp=1&signature=abc123 "
            "listenKey=private-key X-MBX-APIKEY: api-key "
            "wss://fstream.binance.com/ws/socket-secret"
        )
        redacted = redact_sensitive(raw)
        for secret in ("abc123", "private-key", "api-key", "socket-secret"):
            self.assertNotIn(secret, redacted)
        self.assertEqual(redacted.count("REDACTED"), 4)

    async def test_public_tickers_are_singleflight_and_short_cached(self):
        entered = asyncio.Event()

        async def fetch():
            entered.set()
            await asyncio.sleep(0.01)
            return {"AAA/USDT:USDT": {"last": 1.0}}

        exchange = SimpleNamespace(fetch_tickers=AsyncMock(side_effect=fetch))
        state = AppState()
        first, second = await asyncio.gather(
            fetch_tickers_shared(exchange, state),
            fetch_tickers_shared(exchange, state),
        )
        await entered.wait()
        self.assertIs(first, second)
        self.assertEqual(exchange.fetch_tickers.await_count, 1)
        third = await fetch_tickers_shared(exchange, state)
        self.assertIs(first, third)
        self.assertEqual(exchange.fetch_tickers.await_count, 1)


if __name__ == "__main__":
    unittest.main()
