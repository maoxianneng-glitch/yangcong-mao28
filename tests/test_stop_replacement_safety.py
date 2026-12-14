from __future__ import annotations

import time
import unittest
from unittest.mock import AsyncMock, patch

from core.config import Config
from core.executor import (
    _PENDING_NATIVE_STOPS,
    _PENDING_NATIVE_STOP_TTL_S,
    _conditional_order_matches,
    _cleanup_stop_orders_if_flat,
    _pending_stop_absent_after_ttl,
    _place_native_stop_loss,
    _reconcile_closed,
    _replace_native_stop_loss,
    manual_set_stop,
)
from core.state import AppState


SYMBOL = "SAFE/USDT:USDT"


class _Exchange:
    def __init__(self) -> None:
        self.fetch_positions = AsyncMock(return_value=[{
            "symbol": SYMBOL,
            "side": "long",
            "contracts": 2.0,
        }])
        self.fetch_order = AsyncMock(return_value={
            "id": "new-stop",
            "status": "open",
            "side": "sell",
            "amount": 2.0,
            "stopPrice": 9.0,
        })
        self.fetch_open_orders = AsyncMock(return_value=[
            {"id": "old-stop", "amount": 2.0, "stopPrice": 8.0},
            {"id": "new-stop", "amount": 2.0, "stopPrice": 9.0},
        ])

    @staticmethod
    def amount_to_precision(_symbol, amount):
        return str(amount)

    @staticmethod
    def price_to_precision(_symbol, price):
        return str(price)


class StopReplacementSafetyTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        _PENDING_NATIVE_STOPS.clear()
        self.exchange = _Exchange()
        self.cfg = Config()

    async def test_confirmed_previous_stop_does_not_satisfy_new_amount_and_price(self) -> None:
        _PENDING_NATIVE_STOPS[SYMBOL] = {"order_id": "old-stop", "amount": 1, "stop_price": 8,
                                         "created_ts_s": time.time()}
        place = AsyncMock(return_value="new-stop")
        verify = AsyncMock(return_value="verified")
        with patch("core.executor._place_native_stop_loss", new=place), patch(
            "core.executor._native_stop_verification_status", new=verify
        ), patch("core.executor._cancel_symbol_stop_orders", new=AsyncMock()) as cancel:
            result = await _replace_native_stop_loss(self.exchange, SYMBOL, 2, 9, self.cfg)
        self.assertEqual(result, "new-stop")
        self.assertEqual([c.args[-2:] for c in verify.await_args_list], [(1., 8.), (2., 9)])
        place.assert_awaited_once_with(self.exchange, SYMBOL, 2., 9, self.cfg)
        cancel.assert_awaited_once_with(self.exchange, SYMBOL, self.cfg, keep_order_id="new-stop")

    async def test_nonzero_residual_is_never_reconciled_as_flat(self) -> None:
        self.exchange.fetch_positions.return_value = [{"symbol": SYMBOL, "side": "long", "contracts": .015}]
        self.assertFalse(await _reconcile_closed(self.exchange, AppState(), SYMBOL, None, original_amount=1))

    def tearDown(self) -> None:
        _PENDING_NATIVE_STOPS.clear()

    async def test_places_verifies_then_cancels_old_stop(self) -> None:
        events: list[str] = []

        async def place(*_args, **_kwargs):
            events.append("place")
            return "new-stop"

        async def fetch_order(*_args, **_kwargs):
            events.append("verify")
            return {
                "id": "new-stop", "status": "open",
                "amount": 2.0, "stopPrice": 9.0,
            }

        async def cancel(*_args, **_kwargs):
            events.append("cancel-old")
            return {"id": "old-stop", "status": "canceled"}

        self.exchange.fetch_order.side_effect = fetch_order
        with patch(
            "core.executor._place_native_stop_loss", new=place
        ), patch("core.executor.cancel_order", new=cancel):
            order_id = await _replace_native_stop_loss(
                self.exchange, SYMBOL, 2.0, 9.0, self.cfg
            )

        self.assertEqual("new-stop", order_id)
        self.assertEqual(["place", "verify", "cancel-old"], events)

    async def test_place_failure_never_cancels_old_stop(self) -> None:
        with patch(
            "core.executor._place_native_stop_loss",
            new=AsyncMock(return_value=None),
        ), patch("core.executor.cancel_order", new=AsyncMock()) as cancel:
            order_id = await _replace_native_stop_loss(
                self.exchange, SYMBOL, 2.0, 9.0, self.cfg
            )

        self.assertIsNone(order_id)
        cancel.assert_not_awaited()

    async def test_unverified_new_stop_keeps_old_stop(self) -> None:
        self.exchange.fetch_order.side_effect = RuntimeError("not visible yet")
        self.exchange.fetch_open_orders.return_value = [{
            "id": "old-stop", "amount": 2.0, "stopPrice": 8.0,
        }]
        with patch(
            "core.executor._place_native_stop_loss",
            new=AsyncMock(return_value="new-stop"),
        ), patch("core.executor.cancel_order", new=AsyncMock()) as cancel:
            order_id = await _replace_native_stop_loss(
                self.exchange, SYMBOL, 2.0, 9.0, self.cfg
            )

        self.assertIsNone(order_id)
        cancel.assert_not_awaited()

    async def test_unverified_new_stop_is_not_submitted_again(self) -> None:
        self.exchange.fetch_order.side_effect = RuntimeError("not visible yet")
        self.exchange.fetch_open_orders.return_value = [{
            "id": "old-stop", "amount": 2.0, "stopPrice": 8.0,
        }]
        place = AsyncMock(return_value="new-stop")
        with patch("core.executor._place_native_stop_loss", new=place), patch(
            "core.executor.cancel_order", new=AsyncMock()
        ):
            first = await _replace_native_stop_loss(
                self.exchange, SYMBOL, 2.0, 9.0, self.cfg
            )
            second = await _replace_native_stop_loss(
                self.exchange, SYMBOL, 2.0, 9.0, self.cfg
            )

        self.assertIsNone(first)
        self.assertIsNone(second)
        self.assertEqual(place.await_count, 1)

    async def test_pending_stop_is_retried_after_ttl_when_never_visible(self) -> None:
        """未决记录不能永久冻结止损：超过 TTL 且条件单里确实没有它就重新挂。"""
        self.exchange.fetch_order.side_effect = RuntimeError("not visible yet")
        self.exchange.fetch_open_orders.return_value = [{
            "id": "old-stop", "amount": 2.0, "stopPrice": 8.0,
        }]
        place = AsyncMock(return_value="new-stop")
        with patch("core.executor._place_native_stop_loss", new=place), patch(
            "core.executor.cancel_order", new=AsyncMock()
        ):
            first = await _replace_native_stop_loss(
                self.exchange, SYMBOL, 2.0, 9.0, self.cfg
            )
            self.assertIsNone(first)
            self.assertEqual(place.await_count, 1)
            # 把未决记录调到 TTL 之外，模拟最终一致窗口已经过去
            _PENDING_NATIVE_STOPS[SYMBOL]["created_ts_s"] = (
                time.time() - _PENDING_NATIVE_STOP_TTL_S - 1.0
            )
            second = await _replace_native_stop_loss(
                self.exchange, SYMBOL, 2.0, 9.0, self.cfg
            )

        self.assertIsNone(second)
        self.assertEqual(place.await_count, 2)

    async def test_expired_pending_stays_frozen_when_orders_unreadable(self) -> None:
        """读不到交易所时宁可让止损停在旧价位，也不在盲区里再挂一笔。"""
        pending = {
            "order_id": "new-stop", "amount": 2.0, "stop_price": 9.0,
            "created_ts_s": time.time() - _PENDING_NATIVE_STOP_TTL_S - 1.0,
        }
        self.exchange.fetch_open_orders.side_effect = RuntimeError("rest down")
        self.assertFalse(await _pending_stop_absent_after_ttl(
            self.exchange, SYMBOL, pending, _PENDING_NATIVE_STOP_TTL_S
        ))

    async def test_fresh_pending_is_never_treated_as_absent(self) -> None:
        pending = {
            "order_id": "new-stop", "amount": 2.0, "stop_price": 9.0,
            "created_ts_s": time.time(),
        }
        self.exchange.fetch_open_orders.return_value = []
        self.assertFalse(await _pending_stop_absent_after_ttl(
            self.exchange, SYMBOL, pending, _PENDING_NATIVE_STOP_TTL_S
        ))

    async def test_expired_pending_still_present_is_not_dropped(self) -> None:
        pending = {
            "order_id": "new-stop", "amount": 2.0, "stop_price": 9.0,
            "created_ts_s": time.time() - _PENDING_NATIVE_STOP_TTL_S - 1.0,
        }
        self.exchange.fetch_open_orders.return_value = [
            {"id": "new-stop", "amount": 2.0, "stopPrice": 9.0},
        ]
        self.assertFalse(await _pending_stop_absent_after_ttl(
            self.exchange, SYMBOL, pending, _PENDING_NATIVE_STOP_TTL_S
        ))

    async def test_expired_pending_without_id_needs_strong_match(self) -> None:
        """回包缺 ID 的未决单只能按数量/价格强匹配；像它就不撤记录。"""
        pending = {
            "order_id": "", "amount": 2.0, "stop_price": 9.0,
            "created_ts_s": time.time() - _PENDING_NATIVE_STOP_TTL_S - 1.0,
        }
        self.exchange.fetch_open_orders.return_value = [
            {"id": "someone-else", "status": "open",
             "amount": 2.0, "stopPrice": 9.0},
        ]
        self.assertFalse(await _pending_stop_absent_after_ttl(
            self.exchange, SYMBOL, pending, _PENDING_NATIVE_STOP_TTL_S
        ))
        self.exchange.fetch_open_orders.return_value = [
            {"id": "unrelated", "status": "open",
             "amount": 7.0, "stopPrice": 3.0},
        ]
        self.assertTrue(await _pending_stop_absent_after_ttl(
            self.exchange, SYMBOL, pending, _PENDING_NATIVE_STOP_TTL_S
        ))

    async def test_place_accepts_algo_id_from_raw_response(self) -> None:
        with patch("core.executor.submit_order", new=AsyncMock(return_value={
            "info": {"algoId": "algo-stop"},
        })):
            order_id = await _place_native_stop_loss(
                self.exchange, SYMBOL, 2.0, 9.0, self.cfg
            )
        self.assertEqual(order_id, "algo-stop")

    async def test_missing_id_response_adopts_unique_matching_open_stop(self) -> None:
        self.exchange.fetch_order.side_effect = RuntimeError("use open orders")
        self.exchange.fetch_open_orders.return_value = [
            {"id": "old-stop", "status": "open", "amount": 2.0, "stopPrice": 8.0},
            {"info": {"algoId": "adopted-stop", "algoStatus": "NEW",
                      "origQty": "2", "triggerPrice": "9"}},
        ]
        submit = AsyncMock(return_value={"info": {}})
        with patch("core.executor.submit_order", new=submit), patch(
            "core.executor.cancel_order", new=AsyncMock()
        ):
            first = await _replace_native_stop_loss(
                self.exchange, SYMBOL, 2.0, 9.0, self.cfg
            )
            second = await _replace_native_stop_loss(
                self.exchange, SYMBOL, 2.0, 9.0, self.cfg
            )
        self.assertIsNone(first)
        self.assertEqual(second, "adopted-stop")
        self.assertEqual(submit.await_count, 1)

    def test_missing_price_or_amount_is_not_strong_confirmation(self) -> None:
        self.assertFalse(_conditional_order_matches(
            {"id": "new-stop", "status": "open", "amount": 2.0},
            "new-stop", 2.0, 9.0,
        ))
        self.assertFalse(_conditional_order_matches(
            {"id": "new-stop", "status": "open", "stopPrice": 9.0},
            "new-stop", 2.0, 9.0,
        ))
        self.assertFalse(_conditional_order_matches(
            {"id": "new-stop", "amount": 2.0, "stopPrice": 9.0},
            "new-stop", 2.0, 9.0,
        ))

    async def test_cleanup_refuses_to_cancel_before_flat_confirmation(self) -> None:
        with patch("core.executor.cancel_order", new=AsyncMock()) as cancel:
            confirmed, remaining = await _cleanup_stop_orders_if_flat(
                self.exchange, SYMBOL, self.cfg, attempts=2, delay_s=0
            )

        self.assertFalse(confirmed)
        self.assertEqual(2.0, remaining)
        cancel.assert_not_awaited()

    async def test_cleanup_cancels_only_after_exchange_reports_zero(self) -> None:
        self.exchange.fetch_positions.side_effect = [
            [{"symbol": SYMBOL, "side": "long", "contracts": 2.0}],
            [],
        ]
        with patch("core.executor.cancel_order", new=AsyncMock()) as cancel:
            confirmed, remaining = await _cleanup_stop_orders_if_flat(
                self.exchange, SYMBOL, self.cfg, attempts=2, delay_s=0
            )

        self.assertTrue(confirmed)
        self.assertEqual(0.0, remaining)
        self.assertEqual(2, cancel.await_count)

    async def test_manual_stop_uses_atomic_replacement(self) -> None:
        with patch(
            "core.executor._replace_native_stop_loss",
            new=AsyncMock(return_value="new-stop"),
        ) as replace:
            ok, message = await manual_set_stop(
                self.exchange, self.cfg, SYMBOL, 9.0
            )

        self.assertTrue(ok, message)
        replace.assert_awaited_once_with(
            self.exchange, SYMBOL, 2.0, 9.0, self.cfg
        )


if __name__ == "__main__":
    unittest.main()
