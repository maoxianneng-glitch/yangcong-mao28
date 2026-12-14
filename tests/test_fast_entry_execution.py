import asyncio
import os
import sqlite3
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from core.executor import (
    _ENTRY_BOOK_MAX_AGE_S,
    _ENTRY_LIQ_BOOK_MAX_AGE_S,
    _ENTRY_ORDER_STATUS_TIMEOUT_S,
    _ENTRY_PREFLIGHT_LOCKS,
    _LEVERAGE_DONE,
    _MARGIN_DONE,
    _cached_entry_book,
    _check_entry_liquidity,
    _entry_signal_expired,
    _place_market_entry,
    prepare_entry_settings,
)
from core.oms import OrderManager, OrderStateUnknown, bind_oms, unbind_oms
from core.state import AppState
from entry_execution_helpers import entry_config as _cfg, entry_state as _state


SYMBOL = "AAA/USDT:USDT"


class _AgeAwareBookObserver:
    """1s 内过期、3s 内仍可用：模拟闪崩时挂单墙稍旧但仍有 bid/ask。"""

    def __init__(self):
        self.calls = []

    def atomic_book_snapshot(self, symbol, max_age_s=1.0, **_kwargs):
        assert symbol == SYMBOL
        age = float(max_age_s)
        self.calls.append(age)
        if age < 3.0:
            return {"book_status": "stale", "book_stale": 1}
        return {
            "book_status": "ok",
            "best_bid_price": 9.99,
            "best_ask_price": 10.0,
        }


class _HangTicker:
    """模拟 aiohttp 取消很慢：忽略 CancelledError 再睡一会儿。"""

    async def fetch_ticker(self, _symbol):
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await asyncio.sleep(5)
            raise
        return {}

    async def fetch_order_book(self, *_args, **_kwargs):
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await asyncio.sleep(5)
            raise
        return {}


class _FastExchange:
    def __init__(self, fetch_order_error=None):
        self.fetch_order_error = fetch_order_error
        self.margin_calls = 0
        self.leverage_calls = 0

    def amount_to_precision(self, _symbol, amount):
        return f"{float(amount):.6f}"

    def price_to_precision(self, _symbol, price):
        return f"{float(price):.6f}"

    async def fetch_order_book(self, *_args, **_kwargs):
        raise AssertionError("fresh wall-ledger book should avoid REST")

    async def fetch_ticker(self, *_args, **_kwargs):
        raise AssertionError("fresh caches should avoid REST")

    async def fetch_order(self, order_id, _symbol):
        if self.fetch_order_error:
            raise self.fetch_order_error
        return {"id": order_id, "status": "closed", "filled": 0}

    async def set_margin_mode(self, _mode, _symbol):
        self.margin_calls += 1

    async def set_leverage(self, _leverage, _symbol):
        self.leverage_calls += 1


class _OmsFastExchange(_FastExchange):
    def __init__(self, responses):
        super().__init__()
        self.responses = list(responses)
        self.created = []

    async def create_order(self, symbol, order_type, side, amount, price=None, params=None):
        params = dict(params or {})
        self.created.append((symbol, order_type, side, amount, price, params))
        response = dict(self.responses.pop(0))
        response.update({
            "symbol": symbol, "type": order_type, "side": side,
            "amount": amount, "clientOrderId": params.get("clientOrderId", ""),
        })
        return response


class _PublicMarketExchange:
    def __init__(self):
        self.book_calls = 0

    async def fetch_order_book(self, *_args, **_kwargs):
        self.book_calls += 1
        return {"bids": [[9.99, 100.0]], "asks": [[10.0, 100.0]]}

    async def fetch_ticker(self, *_args, **_kwargs):
        return {
            "last": 10.0, "bid": 9.99, "ask": 10.0,
            "quoteVolume": 1_000_000,
        }


class FastEntryExecutionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        _MARGIN_DONE.clear()
        _LEVERAGE_DONE.clear()
        _ENTRY_PREFLIGHT_LOCKS.clear()

    async def test_cached_book_and_volume_avoid_entry_rest_calls(self):
        ok, reason = await _check_entry_liquidity(
            _FastExchange(), SYMBOL, _cfg(), _state(),
        )
        self.assertTrue(ok, reason)

    async def test_liq_uses_5s_book_while_ioc_pricing_stays_on_1s(self):
        observer = _AgeAwareBookObserver()
        state = AppState()
        state.wall_ledger_observer = observer
        state.history_data[SYMBOL] = SimpleNamespace(vol_24h_usdt=1_000_000)
        ok, reason = await _check_entry_liquidity(
            _FastExchange(), SYMBOL, _cfg(), state,
        )
        self.assertTrue(ok, reason)
        self.assertEqual({}, _cached_entry_book(state, SYMBOL))
        self.assertGreaterEqual(max(observer.calls), _ENTRY_LIQ_BOOK_MAX_AGE_S)
        self.assertEqual(1.0, _ENTRY_BOOK_MAX_AGE_S)

    async def test_hung_ticker_is_ignored_and_entry_liq_fails_open(self):
        started = time.monotonic()
        ok, reason = await _check_entry_liquidity(
            _HangTicker(), SYMBOL, _cfg(), AppState(),
        )
        elapsed = time.monotonic() - started
        self.assertTrue(ok, reason)
        self.assertLess(elapsed, 1.0)

    def test_order_status_wait_stays_bounded(self):
        self.assertEqual(0.8, _ENTRY_ORDER_STATUS_TIMEOUT_S)
        self.assertEqual(5.0, _ENTRY_LIQ_BOOK_MAX_AGE_S)

    async def test_missing_public_market_client_does_not_block_entry(self):
        state = AppState()
        state.history_data[SYMBOL] = SimpleNamespace(vol_24h_usdt=1_000_000)
        ok, reason = await _check_entry_liquidity(None, SYMBOL, _cfg(), state)
        self.assertTrue(ok, reason)

    async def test_local_wide_spread_still_rejects(self):
        state = AppState()
        state.wall_ledger_observer = SimpleNamespace(
            atomic_book_snapshot=lambda *_args, **_kwargs: {
                "book_status": "ok",
                "best_bid_price": 9.0,
                "best_ask_price": 10.0,
            }
        )
        state.history_data[SYMBOL] = SimpleNamespace(vol_24h_usdt=1_000_000)
        ok, reason = await _check_entry_liquidity(_FastExchange(), SYMBOL, _cfg(), state)
        self.assertFalse(ok)
        self.assertIn("盘口价差异常", reason)

    async def test_entry_settings_are_cached_after_prewarm(self):
        exchange = _FastExchange()
        with patch("core.executor.asyncio.sleep", new=AsyncMock()):
            first = await prepare_entry_settings(exchange, _state(), _cfg(), SYMBOL)
            second = await prepare_entry_settings(exchange, _state(), _cfg(), SYMBOL)
        self.assertEqual((True, 1.0, ""), first)
        self.assertEqual(first, second)
        self.assertEqual(1, exchange.margin_calls)
        self.assertEqual(1, exchange.leverage_calls)

    async def test_partial_market_only_replenishes_remaining_amount(self):
        submitted = AsyncMock(side_effect=[
            {"id": "m-1", "status": "expired", "filled": 4.0, "average": 10.0},
            {"id": "m-2", "status": "closed", "filled": 6.0, "average": 10.1},
        ])
        with patch("core.executor.submit_order", new=submitted):
            filled, average, method = await _place_market_entry(
                _FastExchange(), _state(), SYMBOL, _cfg(), 100,
                candidate_id="cand-1", reference_price=10,
            )
        self.assertEqual(10.0, filled)
        self.assertAlmostEqual(10.06, average)
        self.assertEqual("market", method)
        self.assertEqual([10.0, 6.0], [call.args[4] for call in submitted.await_args_list])
        self.assertEqual(
            ["cand-1:market:1", "cand-1:market:2"],
            [call.kwargs["idempotency_key"] for call in submitted.await_args_list],
        )
        self.assertTrue(all(call.args[2] == "market" for call in submitted.await_args_list))

    async def test_public_market_client_is_not_used_for_entry_pricing(self):
        state = AppState()
        public = _PublicMarketExchange()
        submitted = AsyncMock(return_value={
            "id": "m-public", "status": "closed", "filled": 10.0,
            "average": 10.0,
        })
        with patch("core.executor.submit_order", new=submitted):
            filled, _, method = await _place_market_entry(
                _FastExchange(), state, SYMBOL, _cfg(), 100,
                candidate_id="cand-public", reference_price=10,
                market_data_exchange=public,
            )
        self.assertEqual(10.0, filled)
        self.assertEqual("market", method)
        self.assertEqual(0, public.book_calls)
        submitted.assert_awaited_once()

    async def test_missing_book_uses_signal_price_for_market_size(self):
        public = _PublicMarketExchange()
        public.fetch_order_book = AsyncMock(side_effect=TimeoutError())
        submitted = AsyncMock(return_value={
            "id": "m-signal", "status": "closed", "filled": 10.0, "average": 10.0,
        })
        with patch("core.executor.submit_order", new=submitted):
            filled, _, method = await _place_market_entry(
                _FastExchange(), AppState(), SYMBOL, _cfg(), 100,
                candidate_id="cand-no-fresh-book", reference_price=10,
                market_data_exchange=public,
            )
        self.assertEqual(10.0, filled)
        self.assertEqual("market", method)
        submitted.assert_awaited_once()
        self.assertEqual("market", submitted.await_args.args[2])
        public.fetch_order_book.assert_not_awaited()

    async def test_signal_expiring_during_market_wait_is_not_submitted(self):
        submitted = AsyncMock()
        with patch("core.executor.submit_order", new=submitted):
            filled, _, method = await _place_market_entry(
                _FastExchange(), _state(), SYMBOL, _cfg(), 100,
                candidate_id="cand-stale-after-wait", reference_price=10,
                signal_ts=time.time() - 31.0,
            )
        self.assertEqual(0.0, filled)
        self.assertEqual("market", method)
        submitted.assert_not_awaited()

    async def test_aged_signal_under_30s_still_submits_market(self):
        submitted = AsyncMock(return_value={
            "id": "m-aged", "status": "closed", "filled": 10.0, "average": 10.1,
        })
        with patch("core.executor.submit_order", new=submitted):
            filled, _, method = await _place_market_entry(
                _FastExchange(), _state(), SYMBOL, _cfg(), 100,
                candidate_id="cand-aged", reference_price=10,
                signal_ts=time.time() - 6.0,
            )
        self.assertEqual(10.0, filled)
        self.assertEqual("market", method)
        submitted.assert_awaited_once()
        self.assertEqual("market", submitted.await_args.args[2])

    async def test_signal_expiring_after_partial_fill_does_not_market_chase(self):
        submitted = AsyncMock(return_value={
            "id": "m-partial", "status": "expired", "filled": 2.0,
            "average": 10.0,
        })
        with (
            patch("core.executor.submit_order", new=submitted),
            patch(
                "core.executor._mark_stale_entry_signal",
                side_effect=[False, False, True],
            ),
        ):
            filled, average, method = await _place_market_entry(
                _FastExchange(), _state(), SYMBOL, _cfg(), 100,
                candidate_id="cand-partial-stale", reference_price=10,
                signal_ts=time.time(),
            )
        self.assertEqual(2.0, filled)
        self.assertEqual(10.0, average)
        self.assertEqual("market", method)
        submitted.assert_awaited_once()

    async def test_remaining_amount_retries_market(self):
        submitted = AsyncMock(side_effect=[
            {"id": "m-1", "status": "expired", "filled": 2.0, "average": 10.0},
            {"id": "m-2", "status": "closed", "filled": 8.0, "average": 10.2},
        ])
        with patch("core.executor.submit_order", new=submitted):
            filled, average, method = await _place_market_entry(
                _FastExchange(), _state(), SYMBOL, _cfg(), 100,
                candidate_id="cand-2", reference_price=10,
            )
        self.assertEqual(10.0, filled)
        self.assertAlmostEqual(10.16, average)
        self.assertEqual("market", method)
        calls = submitted.await_args_list
        self.assertEqual([10.0, 8.0], [call.args[4] for call in calls])
        self.assertEqual("market", calls[1].args[2])
        self.assertEqual("entry_market", calls[1].kwargs["role"])

    async def test_cooling_off_does_not_market_chase(self):
        submitted = AsyncMock(side_effect=RuntimeError(
            "binance {\"code\":-4192,\"msg\":\"Cooling-off period\"}"
        ))
        with patch("core.executor.submit_order", new=submitted):
            filled, _, method = await _place_market_entry(
                _FastExchange(), _state(), SYMBOL, _cfg(), 100,
                candidate_id="cand-cool", reference_price=10,
            )
        self.assertEqual(0.0, filled)
        self.assertEqual("market", method)
        self.assertEqual(1, submitted.await_count)
        self.assertEqual("market", submitted.await_args.args[2])

    async def test_percent_price_rejection_does_not_retry(self):
        submitted = AsyncMock(side_effect=RuntimeError(
            'binance {"code":-4131,"msg":"The counterparty best price does not meet PERCENT_PRICE filter limit"}'
        ))
        with patch("core.executor.submit_order", new=submitted):
            filled, _, method = await _place_market_entry(
                _FastExchange(), _state(), SYMBOL, _cfg(), 100,
                candidate_id="cand-percent-price", reference_price=10,
            )
        self.assertEqual(0.0, filled)
        self.assertEqual("market", method)
        self.assertEqual(1, submitted.await_count)
        self.assertEqual("market", submitted.await_args.args[2])

    async def test_partial_then_cooling_off_keeps_fill_without_retry(self):
        submitted = AsyncMock(side_effect=[
            {"id": "m-1", "status": "expired", "filled": 4.0, "average": 10.0},
            RuntimeError("Cooling-off Period -4192"),
        ])
        with patch("core.executor.submit_order", new=submitted):
            filled, average, method = await _place_market_entry(
                _FastExchange(), _state(), SYMBOL, _cfg(), 100,
                candidate_id="cand-partial-cool", reference_price=10,
            )
        self.assertEqual(4.0, filled)
        self.assertAlmostEqual(10.0, average)
        self.assertEqual("market", method)
        self.assertEqual(2, submitted.await_count)
        self.assertTrue(all(call.args[2] == "market" for call in submitted.await_args_list))

    async def test_in_flight_submit_is_not_cancelled_after_deadline(self):
        cancelled = False

        async def slow_submit(*_args, **_kwargs):
            nonlocal cancelled
            try:
                await asyncio.sleep(0.2)
            except asyncio.CancelledError:
                cancelled = True
                raise
            return {"id": "ioc-slow", "status": "closed", "filled": 10.0, "average": 10.0}

        with (
            patch("core.executor.submit_order", new=slow_submit),
        ):
            filled, _, method = await _place_market_entry(
                _FastExchange(), _state(), SYMBOL, _cfg(), 100,
                candidate_id="cand-slow", reference_price=10,
            )
        self.assertFalse(cancelled)
        self.assertEqual(10.0, filled)
        self.assertEqual("market", method)

    def test_stale_signal_over_30s_is_expired(self):
        self.assertFalse(_entry_signal_expired(30.0))
        self.assertTrue(_entry_signal_expired(30.1))
        self.assertTrue(_entry_signal_expired(261.6))

    async def test_unknown_ioc_state_stops_before_any_replenishment(self):
        submitted = AsyncMock(return_value={
            "id": "ioc-unknown", "clientOrderId": "client-1",
            "status": "open", "filled": 0.0,
        })
        marked_unknown = Mock()
        with (
            patch("core.executor.submit_order", new=submitted),
            patch("core.executor.mark_order_unknown", new=marked_unknown),
        ):
            with self.assertRaises(OrderStateUnknown):
                await _place_market_entry(
                    _FastExchange(OSError("query timed out")), _state(), SYMBOL,
                    _cfg(), 100, candidate_id="cand-3", reference_price=10,
                )
        self.assertEqual(1, submitted.await_count)
        marked_unknown.assert_called_once()

    async def test_market_fill_is_valid_through_real_oms(self):
        exchange = _OmsFastExchange([
            {"id": "market-1", "status": "closed", "filled": 10.0, "average": 10.2},
        ])
        state = _state()
        state.startup_ready = True
        state.readiness_reason = ""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = os.path.join(tmp, "oms.db")
            oms = OrderManager(db_path, state=state)
            bind_oms(exchange, oms)
            try:
                filled, _, method = await _place_market_entry(
                    exchange, state, SYMBOL, _cfg(), 100,
                    candidate_id="cand-real-oms", reference_price=10,
                )
                self.assertEqual(10.0, filled)
                self.assertEqual("market", method)
                self.assertEqual([10.0], [call[3] for call in exchange.created])
                conn = sqlite3.connect(db_path)
                rows = conn.execute(
                    "SELECT role,status FROM order_intents ORDER BY created_ts"
                ).fetchall()
                conn.close()
                self.assertEqual([("entry_market", "FILLED")], rows)
            finally:
                unbind_oms(exchange)
                oms.close()


if __name__ == "__main__":
    unittest.main()
