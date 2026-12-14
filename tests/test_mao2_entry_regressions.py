import asyncio
import os
import sqlite3
import tempfile
import unittest
import ccxt
from decimal import Decimal
from unittest.mock import AsyncMock, Mock, patch

from core.executor import (
    _ENTRY_PREFLIGHT_LOCKS,
    _LEVERAGE_DONE,
    _MARGIN_DONE,
    _check_entry_liquidity,
    _entry_signal_expired,
    _place_market_entry,
    prepare_entry_settings,
)
from core.oms import OrderManager, OrderStateUnknown, bind_oms, unbind_oms
from entry_execution_helpers import entry_config as _cfg, entry_state as _state


SYMBOL = "AAA/USDT:USDT"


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


class _StrictPrecisionExchange(_FastExchange):
    """真实 CCXT 数量精度，纯本地 market；禁止任何网络请求。"""
    def __init__(self, step=0.1):
        super().__init__()
        self.precision = ccxt.binanceusdm()
        self.precision.set_markets([{
            "id": "AAAUSDT", "symbol": SYMBOL, "base": "AAA", "quote": "USDT",
            "spot": False, "swap": True, "linear": True, "contract": True,
            "settle": "USDT", "contractSize": 1,
            "precision": {"amount": step, "price": 0.00001},
        }])
        self.precisionMode = self.precision.precisionMode
        self.paddingMode = self.precision.paddingMode
        self.decimal_to_precision = self.precision.decimal_to_precision
        self.market = self.precision.market

    def amount_to_precision(self, symbol, amount):
        return self.precision.amount_to_precision(symbol, amount)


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

    async def test_real_precision_full_market_fill_returns_without_replenishment(self):
        exchange = _StrictPrecisionExchange()
        with self.assertRaises(ccxt.InvalidOrder):
            exchange.amount_to_precision(SYMBOL, 0)
        submitted = AsyncMock(return_value={
            "id": "full", "status": "closed", "filled": 951.4, "average": 0.02104,
        })
        with (
            patch("core.executor.submit_order", submitted),
            patch("core.executor._fast_entry_best_ask", AsyncMock(return_value=0.02104)),
        ):
            filled, average, method = await _place_market_entry(
                exchange, _state(), SYMBOL, _cfg(), 951.4 * 0.02104,
                candidate_id="aevo-full",
            )
        self.assertEqual(951.4, filled)
        self.assertAlmostEqual(0.02104, average)
        self.assertEqual("market", method)
        submitted.assert_awaited_once()

    async def test_real_precision_market_fill_returns_without_zero_conversion(self):
        submitted = AsyncMock(side_effect=[
            {"id": "m1", "status": "expired", "filled": 4.0, "average": 10.0},
            {"id": "m2", "status": "closed", "filled": 6.0, "average": 10.2},
        ])
        with patch("core.executor.submit_order", submitted):
            filled, average, method = await _place_market_entry(
                _StrictPrecisionExchange(), _state(), SYMBOL, _cfg(), 100,
                candidate_id="full-market",
            )
        self.assertEqual(10.0, filled)
        self.assertAlmostEqual(10.12, average)
        self.assertEqual("market", method)
        self.assertEqual([10.0, 6.0], [c.args[4] for c in submitted.await_args_list])

    async def test_sub_step_dust_keeps_confirmed_fill_without_extra_order(self):
        submitted = AsyncMock(return_value={
            "id": "dust", "status": "expired", "filled": 9.999999999, "average": 10,
        })
        with patch("core.executor.submit_order", submitted):
            filled, average, method = await _place_market_entry(
                _StrictPrecisionExchange(), _state(), SYMBOL, _cfg(), 100,
                candidate_id="dust",
            )
        self.assertEqual(9.999999999, filled)
        self.assertEqual(10, average)
        self.assertEqual("market", method)
        submitted.assert_awaited_once()

    async def test_decimal_fills_do_not_lose_an_orderable_step(self):
        submitted = AsyncMock(side_effect=[
            {"id": "m1", "status": "expired", "filled": 0.1, "average": 10},
            {"id": "m2", "status": "expired", "filled": 0.2, "average": 10},
            {"id": "m3", "status": "closed", "filled": 0.2, "average": 10},
        ])
        with patch("core.executor.submit_order", submitted):
            filled, _, _ = await _place_market_entry(
                _StrictPrecisionExchange(), _state(), SYMBOL, _cfg(), 5,
                candidate_id="decimal",
            )
        self.assertEqual(0.5, filled)
        self.assertEqual([0.5, 0.4, 0.2], [c.args[4] for c in submitted.await_args_list])

    def test_non_dust_precision_error_is_not_swallowed(self):
        from core.executor import _remaining_entry_amount
        exchange = _StrictPrecisionExchange()
        exchange.amount_to_precision = Mock(side_effect=ccxt.InvalidOrder("precision failure"))
        with self.assertRaisesRegex(ccxt.InvalidOrder, "precision failure"):
            _remaining_entry_amount(exchange, SYMBOL, 10.0, Decimal("4"))

    async def test_unknown_after_partial_fill_never_retries(self):
        submitted = AsyncMock(side_effect=[
            {"id": "partial", "status": "expired", "filled": 4.0, "average": 10.0},
            {"id": "unknown", "status": "open", "filled": 1.0},
        ])
        with (
            patch("core.executor.submit_order", submitted),
            patch("core.executor.mark_order_unknown", Mock()) as marked,
        ):
            with self.assertRaises(OrderStateUnknown):
                await _place_market_entry(
                    _FastExchange(OSError("query timed out")), _state(), SYMBOL,
                    _cfg(), 100, candidate_id="partial-unknown",
                )
        self.assertEqual(2, submitted.await_count)
        self.assertTrue(all(c.args[2] == "market" for c in submitted.await_args_list))
        marked.assert_called_once()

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

    async def test_cooling_off_does_not_retry(self):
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
            return {"id": "m-slow", "status": "closed", "filled": 10.0, "average": 10.0}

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

    async def test_unknown_market_state_stops_before_any_replenishment(self):
        submitted = AsyncMock(return_value={
            "id": "m-unknown", "clientOrderId": "client-1",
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
        precision = _StrictPrecisionExchange()
        exchange.amount_to_precision = precision.amount_to_precision
        exchange.market = precision.market
        exchange.decimal_to_precision = precision.decimal_to_precision
        exchange.precisionMode = precision.precisionMode
        exchange.paddingMode = precision.paddingMode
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
